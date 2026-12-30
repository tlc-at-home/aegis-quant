//! Unified Aegis Quant v2.0 Execution Engine (`aegis-execution::engine`).
//!
//! Coordinates:
//! - 1-Second High-Frequency Priority Surveillance Loop (`PriorityMonitor`)
//! - 3-Second Full-Exchange 150+ Perp Market Watcher (`MarketWatcher`)
//! - 1-Second Maker Limit Chaser & Order-to-Open Capital Lifecycle (`OrderChaser`)
//! - Multi-Sleeve S1/S2/S3 Signal Evaluation & Risk-Tier Allocator (`aegis-signals`, `aegis-risk`)
//! - Dynamic Cutover & Live Hyperliquid Exchange Reconciliation (`CutoverReconciler`)
//! - Unlocked 60-Second Auxiliary Ledger Sync (`AuxiliarySyncWorker`) & Bounded Alert Dispatch (`AlertDispatchWorker`)

use crate::close_ladder::{
    cancel_batch_response_ok, collect_coin_non_trigger_cancels,
    place_passive_reduce_only_close_order, submit_reduce_only_close_ladder, PassiveClosePlacement,
    PendingPassiveClose, ReduceOnlyCloseLadderRequest, DEFAULT_PASSIVE_CLOSE_REST_SEC,
};
use crate::http_client::{
    endpoints_are_loopback, market_data_endpoint_is_loopback, HyperliquidHttpClient,
    L2BookDepthSnapshot, OpenOrdersSnapshot,
};
use crate::lock_guard::acquire_execution_lock;
use crate::market_watcher::{MarketScanReport, MarketWatcher};
use crate::order_chaser::{
    cap_order_notional_by_walk_cost, EntryUrgency, NewWorkingOrderRequest, OrderChaser,
};
use crate::priority_monitor::{PriorityMonitor, PriorityTickReport};
use crate::reconcile::{
    AuxiliarySyncWorker, CutoverReconcileReport, CutoverReconciler, AUX_SYNC_INTERVAL_MS,
};
use crate::signing::{build_scale_order_wires, build_twap_order_wire, snap_to_lot, CancelWire};
use crate::ws_client::{
    build_ws_subscription_set_from_db, has_explicit_loopback_ws_url, should_enable_ws_manager,
    HyperliquidWsManager, WsStateCache, WsSubscriptionSet, WsTimingConfig,
};
use aegis_alerts::{
    format_auto_deleverage_alert_html, format_cap_epoch_warning_alert_html,
    format_cutover_reconcile_html, format_daily_drawdown_halt_alert_html,
    format_drawdown_tier_alert_html, format_position_closed_html, format_ruin_halt_alert_html,
    format_run_mode_alert_html, format_s5_dd_brake_alert_html, is_alert_event_enabled,
    resolve_five_sleeve_weights, AlertContext, AlertEngine, AutoDeleverageAlert,
    CapEpochWarningAlert, CutoverReconcileAlert, DailyDrawdownHaltAlert, DrawdownTierAlert,
    PositionClosedAlert, RuinHaltAlert, RunModeAlert, S5DrawdownBrakeAlert,
};
use aegis_core::{
    compute_atr, extract_hl_oid, is_hip3_tradfi_coin, normalize_hyperliquid_symbol, now_ms,
    parse_hl_f64, round_dp, timeframe_to_ms, AegisError, ClosedPositionView, ConfigMap,
    ExchangeAsset, ExecutionMode, HeldAssetView, OhlcvBar, OrderSide, OrderedAssetView,
    PortfolioSnapshot, PositionRecord, PositionStatus, Result, TradingRunMode,
};
use aegis_db::{DatabaseManager, SignalUpsertInput, SnapshotInsertInput, WorkingOrderInput};
use aegis_risk::{
    compute_atr_from_bars_with_floor, compute_covariance_matrix_30d, evaluate_graduated_drawdown,
    extract_carry_pair_group_id, DrawdownTier, RiskEngine, EXIT_REASON_CARRY_PEER_STOPPED,
};
use aegis_signals::{
    compute_portfolio_ewma_vol, effective_early_loser_threshold, AllocatorConfig,
    HeldPositionContext, PortfolioCycleContext, SignalCycleOutput, SignalEngine,
    SleeveRollingPerformance, SleeveSignalInput, ACTION_CLOSE, ACTION_COOLDOWN_BLOCKED,
    ACTION_FLIP, ACTION_INCREASE, ACTION_OPEN_LONG, ACTION_OPEN_SHORT, ACTION_REDUCE,
    TRIGGER_CARRY_PAIR, TRIGGER_CHOP_CARRY_RV_PAIR, TRIGGER_TRADFI_REV_CARRY,
};
use parking_lot::{Mutex, ReentrantMutex};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

static GLOBAL_EXECUTION_LOCK: OnceLock<Arc<ReentrantMutex<()>>> = OnceLock::new();

pub fn execution_lock() -> &'static Arc<ReentrantMutex<()>> {
    GLOBAL_EXECUTION_LOCK.get_or_init(|| Arc::new(ReentrantMutex::new(())))
}

pub(crate) fn is_live_exchange_active(db: &DatabaseManager, cfg: &ConfigMap) -> bool {
    cfg.execution_mode().is_live_or_testnet()
        && (!db.is_ephemeral_test_db()
            || endpoints_are_loopback(cfg)
            || has_explicit_loopback_ws_url(cfg))
}

/// Returns `true` when public read-only live market data (Hyperliquid `/info` & Market WS)
/// should be polled: `LIVE`/`TESTNET`, plus `PAPER` when `paper_market_data_source` is live,
/// gated by the ephemeral-test-DB loopback guard.
pub fn is_live_market_data_active(db: &DatabaseManager, cfg: &ConfigMap) -> bool {
    let feed_enabled = match cfg.execution_mode() {
        ExecutionMode::Live | ExecutionMode::Testnet => true,
        ExecutionMode::Paper => cfg.paper_market_data_source().is_live_feed(),
    };
    feed_enabled
        && (!db.is_ephemeral_test_db()
            || market_data_endpoint_is_loopback(cfg)
            || has_explicit_loopback_ws_url(cfg))
}

/// Resolves required `(fetch_limit, query_limit)` for `4h` OHLCV bars based on active strategy horizons.
///
/// Preserves legacy `(72, 96)` when running fast S1 with no correlation-cluster or HIP-3 TradFi
/// features enabled; otherwise scales dynamically (`>= (200, 224)`, `(204, 228)` at 30d lookback,
/// clamped safely up to 180d).
pub fn required_4h_candle_limits(cfg: &ConfigMap) -> (usize, usize) {
    let horizon_mode = cfg
        .get_str("s1_momentum_horizon_mode", "fast")
        .trim()
        .to_ascii_lowercase();
    let is_fast_s1 = horizon_mode.is_empty() || horizon_mode == "fast";
    let corr_div = cfg.get_bool("enable_correlation_cluster_diversification", false);
    let corr_cap = cfg.get_f64("corr_cluster_max_corr_threshold", 0.0);
    let carry_corr = cfg.get_f64("carry_min_pair_correlation", 0.0);
    let hip3_tradfi = cfg.get_bool("enable_hip3_xyz_tradfi", false);

    if is_fast_s1
        && !corr_div
        && (!corr_cap.is_finite() || corr_cap <= 0.0)
        && (!carry_corr.is_finite() || carry_corr <= 0.0)
        && !hip3_tradfi
    {
        return (72, 96);
    }

    let corr_days = cfg.get_i64("corr_cluster_lookback_days", 30).clamp(5, 180) as usize;
    let fetch = 200usize.max(corr_days * 6 + 24).min(1_120);
    let query = (fetch + 24).min(1_152);
    (fetch, query)
}

pub(crate) fn normalize_signal_timeframe(raw: &str) -> String {
    let tf = raw.trim().to_ascii_lowercase();
    if timeframe_to_ms(&tf).is_some() {
        tf
    } else {
        "4h".to_string()
    }
}

/// Resolves `(timeframe, query_limit, atr_period, scale_mult)` matching signal stop scale (`P0-1`).
pub(crate) fn atr_params_for_timeframe(
    signal_tf_raw: &str,
    wall_clock_norm: bool,
) -> (String, usize, usize, f64) {
    let tf = normalize_signal_timeframe(signal_tf_raw);
    if tf == "1h" && wall_clock_norm {
        (tf, 72, 56, 2.0)
    } else {
        (tf, 24, 14, 1.0)
    }
}

pub(crate) const TRADFI_ATR_FLOOR_PCT: f64 = 0.0010;

pub(crate) fn compute_scaled_atr_from_bars(
    bars: &[OhlcvBar],
    period: usize,
    scale_mult: f64,
    ref_px: f64,
    default_stop_pct: f64,
) -> Option<f64> {
    if bars.len() < 2 {
        return None;
    }
    let safe_ref = if ref_px.is_finite() {
        ref_px.max(1e-8)
    } else {
        1.0
    };
    let mult = if scale_mult.is_finite() && scale_mult > 0.0 {
        scale_mult
    } else {
        1.0
    };
    let fallback_pct = default_stop_pct.max(0.005) / 2.2;
    let raw = compute_atr(
        bars,
        period,
        safe_ref,
        Some(0.004 / mult),
        Some(fallback_pct / mult),
    );
    Some((raw * mult).max(safe_ref * 0.004))
}

/// Computes wall-clock scaled ATR with either crypto's `40 bps` floor or HIP-3 TradFi's `10 bps`
/// floor (`0.0010 / scale_mult` via [`compute_atr_from_bars_with_floor`]).
pub(crate) fn compute_scaled_atr_from_bars_with_tradfi(
    bars: &[OhlcvBar],
    period: usize,
    scale_mult: f64,
    ref_px: f64,
    default_stop_pct: f64,
    is_tradfi: bool,
) -> Option<f64> {
    if !is_tradfi {
        return compute_scaled_atr_from_bars(bars, period, scale_mult, ref_px, default_stop_pct);
    }
    if bars.len() < 2 {
        return None;
    }
    let safe_ref = if ref_px.is_finite() {
        ref_px.max(1e-8)
    } else {
        1.0
    };
    let mult = if scale_mult.is_finite() && scale_mult > 0.0 {
        scale_mult
    } else {
        1.0
    };
    let scaled_default_pct = if default_stop_pct.is_finite() {
        default_stop_pct / mult
    } else {
        0.020 / mult
    };
    let raw = compute_atr_from_bars_with_floor(
        bars,
        period,
        safe_ref,
        scaled_default_pct,
        TRADFI_ATR_FLOOR_PCT / mult,
    );
    Some((raw * mult).max(safe_ref * TRADFI_ATR_FLOOR_PCT))
}

/// Computes signal-matched ATR purely from local DB bars (strictly safe inside `acquire_execution_lock()`).
#[allow(dead_code)]
pub(crate) fn resolve_signal_matched_atr_from_db(
    db: &DatabaseManager,
    asset_id: i64,
    cfg: &ConfigMap,
    ref_px: f64,
    default_stop_pct: f64,
) -> Option<f64> {
    resolve_signal_matched_atr_from_db_with_tradfi(
        db,
        asset_id,
        cfg,
        ref_px,
        default_stop_pct,
        false,
    )
}

/// TradFi-aware variant of [`resolve_signal_matched_atr_from_db`]: applies the `10 bps` TradFi ATR
/// floor when `is_tradfi` is `true` while preserving crypto's `40 bps` floor when `false`.
pub(crate) fn resolve_signal_matched_atr_from_db_with_tradfi(
    db: &DatabaseManager,
    asset_id: i64,
    cfg: &ConfigMap,
    ref_px: f64,
    default_stop_pct: f64,
    is_tradfi: bool,
) -> Option<f64> {
    let signal_tf = cfg.get_str("signal_timeframe", "4h");
    let wall_clock_norm = cfg.get_bool("wall_clock_normalize_indicators", true);
    let (atr_tf, query_limit, period, scale_mult) =
        atr_params_for_timeframe(&signal_tf, wall_clock_norm);
    let bars = db
        .get_ohlcv_bars(asset_id, &atr_tf, query_limit)
        .unwrap_or_default();
    compute_scaled_atr_from_bars_with_tradfi(
        &bars,
        period,
        scale_mult,
        ref_px,
        default_stop_pct,
        is_tradfi,
    )
}

/// Computes signal-matched ATR strictly unlocked, fetching/synthesizing bars when `< 16` local bars exist.
pub(crate) fn resolve_signal_matched_atr_unlocked(
    db: &DatabaseManager,
    http: &HyperliquidHttpClient,
    asset_opt: Option<&ExchangeAsset>,
    asset_id: i64,
    cfg: &ConfigMap,
    ref_px: f64,
    default_stop_pct: f64,
) -> Option<f64> {
    let is_tradfi = asset_opt.is_some_and(|a| is_hip3_tradfi_coin(&a.coin));
    resolve_signal_matched_atr_unlocked_with_tradfi(
        db,
        http,
        asset_opt,
        asset_id,
        cfg,
        ref_px,
        default_stop_pct,
        is_tradfi,
    )
}

/// TradFi-aware variant of [`resolve_signal_matched_atr_unlocked`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_signal_matched_atr_unlocked_with_tradfi(
    db: &DatabaseManager,
    http: &HyperliquidHttpClient,
    asset_opt: Option<&ExchangeAsset>,
    asset_id: i64,
    cfg: &ConfigMap,
    ref_px: f64,
    default_stop_pct: f64,
    is_tradfi: bool,
) -> Option<f64> {
    let signal_tf = cfg.get_str("signal_timeframe", "4h");
    let wall_clock_norm = cfg.get_bool("wall_clock_normalize_indicators", true);
    let (atr_tf, query_limit, period, scale_mult) =
        atr_params_for_timeframe(&signal_tf, wall_clock_norm);
    let mut bars = db
        .get_ohlcv_bars(asset_id, &atr_tf, query_limit)
        .unwrap_or_default();
    if bars.len() < 16 {
        let looked_up_asset;
        let asset_ref = match asset_opt {
            Some(a) => Some(a),
            None => {
                looked_up_asset = db.get_asset_by_id(asset_id).ok().flatten();
                looked_up_asset.as_ref()
            }
        };
        if let Some(asset) = asset_ref {
            let mut fetch_asset = asset.clone();
            if fetch_asset.mark_price <= 0.0 && ref_px.is_finite() && ref_px > 0.0 {
                fetch_asset.mark_price = ref_px;
            }
            if fetch_asset.mark_price > 0.0 {
                let use_live_candles = is_live_market_data_active(db, cfg);
                let min_fetch = if atr_tf == "4h" {
                    required_4h_candle_limits(cfg).0
                } else {
                    72
                };
                let bar_inputs = MarketWatcher::fetch_or_synthesize_bars_for_db(
                    db,
                    http,
                    &fetch_asset,
                    &atr_tf,
                    query_limit.max(min_fetch),
                    use_live_candles,
                    cfg,
                );
                if !bar_inputs.is_empty() {
                    let _ = db.upsert_ohlcv_bars(&bar_inputs);
                    bars = db
                        .get_ohlcv_bars(asset_id, &atr_tf, query_limit)
                        .unwrap_or_default();
                }
            }
        }
    }
    compute_scaled_atr_from_bars_with_tradfi(
        &bars,
        period,
        scale_mult,
        ref_px,
        default_stop_pct,
        is_tradfi,
    )
}

pub(crate) fn resolve_effective_base_equity_usdc_for_db(
    db: &DatabaseManager,
    cfg: &ConfigMap,
) -> f64 {
    if let Some(live_base) =
        ExecutionEngine::resolve_live_base_equity_usdc(cfg, db.is_ephemeral_test_db())
    {
        return live_base;
    }
    let seed_eq = cfg.get_f64("initial_paper_equity_usdc", 10_000.0);
    let closed_realized_pnl: f64 = db.sum_realized_pnl_usdc().unwrap_or(0.0);
    let open_unbooked_ff: f64 = db.sum_open_unbooked_fees_funding_usdc().unwrap_or(0.0);
    (seed_eq + closed_realized_pnl + open_unbooked_ff).max(100.0)
}

pub const MAX_L2_DEPTH_CHECKS_PER_REBALANCE: usize = 6;
pub const CAP_ENFORCEMENT_TOLERANCE_MULT: f64 = 1.03;
const AUTO_DELEVERAGE_CONFIRM_WINDOW_MS: i64 = 30_000;
const AUTO_DELEVERAGE_EQUITY_FRESH_MS: i64 = 20_000;
const DEFAULT_MIN_L2_DEPTH_MULT: f64 = 1.5;

fn is_benign_closed_or_cancelled_race(err: &AegisError) -> bool {
    let s = err.to_string();
    s.contains("status is 'CLOSED'") || s.contains("status is 'CANCELLED'")
}
const DEFAULT_MIN_L2_DEPTH_USDC: f64 = 150.0;

struct EntryGateThresholds {
    max_spread_bps: f64,
    max_oracle_deviation_pct: f64,
    max_mark_mid_bps: f64,
    min_l2_depth_mult: f64,
    min_l2_depth_usdc: f64,
}

#[derive(Debug, Default)]
struct DeleverageConfirmState {
    first_breach_ts_ms: Option<i64>,
    last_tick_ts_ms: Option<i64>,
    consecutive_ticks: usize,
}

impl DeleverageConfirmState {
    fn reset(&mut self) {
        self.first_breach_ts_ms = None;
        self.last_tick_ts_ms = None;
        self.consecutive_ticks = 0;
    }

    fn record_breach_tick(&mut self, ts_ms: i64) -> usize {
        let within_window = self
            .first_breach_ts_ms
            .is_some_and(|first| ts_ms.saturating_sub(first) <= AUTO_DELEVERAGE_CONFIRM_WINDOW_MS);
        if within_window {
            self.consecutive_ticks = self.consecutive_ticks.saturating_add(1);
        } else {
            self.first_breach_ts_ms = Some(ts_ms);
            self.consecutive_ticks = 1;
        }
        self.last_tick_ts_ms = Some(ts_ms);
        self.consecutive_ticks
    }
}

struct InFlightIdGuard {
    set: Arc<Mutex<HashSet<i64>>>,
    id: i64,
}

impl InFlightIdGuard {
    fn try_acquire(set: &Arc<Mutex<HashSet<i64>>>, id: i64) -> Option<Self> {
        let mut guard = set.lock();
        if guard.insert(id) {
            Some(Self {
                set: Arc::clone(set),
                id,
            })
        } else {
            None
        }
    }
}

impl Drop for InFlightIdGuard {
    fn drop(&mut self) {
        self.set.lock().remove(&self.id);
    }
}

/// Bounded asynchronous alert queue worker (`sync_channel(64)`) replacing unbounded
/// per-close `std::thread::spawn` dispatches (`R14-L5`).
pub struct AlertDispatchWorker;

impl AlertDispatchWorker {
    /// Spawns a single persistent alert dispatch worker backed by a bounded `sync_channel(64)`
    /// that exits cleanly as soon as all `SyncSender` clones are dropped.
    pub fn spawn(alerts: AlertEngine) -> (SyncSender<usize>, JoinHandle<()>) {
        let (tx, rx) = mpsc::sync_channel::<usize>(64);
        let handle =
            std::thread::spawn(
                move || {
                    while Self::drain_once(&alerts, &rx, Duration::from_secs(5)) {}
                },
            );
        (tx, handle)
    }

    /// Waits up to `timeout` for a wakeup signal and drains queued alerts, returning `false`
    /// once the channel disconnects.
    pub fn drain_once(alerts: &AlertEngine, rx: &Receiver<usize>, timeout: Duration) -> bool {
        match rx.recv_timeout(timeout) {
            Ok(initial_batch) => {
                let mut batch = initial_batch;
                while let Ok(extra) = rx.try_recv() {
                    batch = batch.max(extra);
                }
                let _ = alerts.poll_pending_queue(batch.clamp(1, 32));
                true
            }
            Err(RecvTimeoutError::Timeout) => {
                let _ = alerts.poll_pending_queue(8);
                true
            }
            Err(RecvTimeoutError::Disconnected) => false,
        }
    }
}

/// Validates asset oracle sanity and mark/mid vs oracle deviation fail-closed prior to
/// consuming an `l2Book` REST weight (`P0-Liq`).
pub fn passes_entry_oracle_deviation_gate(
    asset: &ExchangeAsset,
    max_entry_oracle_deviation_pct: f64,
) -> std::result::Result<(), String> {
    let max_dev = if max_entry_oracle_deviation_pct.is_finite() {
        max_entry_oracle_deviation_pct.clamp(0.001, 0.25)
    } else {
        0.015
    };
    if !asset.oracle_price.is_finite() || asset.oracle_price <= 0.0 {
        return Err("ENTRY_ORACLE_UNAVAILABLE".to_string());
    }
    let oracle = asset.oracle_price;
    let mid = if asset.mid_price.is_finite() && asset.mid_price > 0.0 {
        asset.mid_price
    } else if asset.mark_price.is_finite() && asset.mark_price > 0.0 {
        asset.mark_price
    } else {
        return Err("ENTRY_MID_PRICE_UNAVAILABLE".to_string());
    };
    let mid_dev = (mid - oracle).abs() / oracle;
    if !mid_dev.is_finite() || mid_dev > max_dev {
        return Err(format!(
            "ENTRY_MID_ORACLE_DEVIATION: mid={mid:.6}, oracle={oracle:.6}, dev={:.2}% > max={:.2}%",
            mid_dev * 100.0,
            max_dev * 100.0
        ));
    }
    if !asset.mark_price.is_finite() || asset.mark_price <= 0.0 {
        return Err("ENTRY_MARK_PRICE_UNAVAILABLE".to_string());
    }
    let mark_dev = (asset.mark_price - oracle).abs() / oracle;
    if !mark_dev.is_finite() || mark_dev > max_dev {
        return Err(format!(
            "ENTRY_MARK_ORACLE_DEVIATION: mark={:.6}, oracle={oracle:.6}, dev={:.2}% > max={:.2}%",
            asset.mark_price,
            mark_dev * 100.0,
            max_dev * 100.0
        ));
    }
    Ok(())
}

/// Validates mark-vs-mid dislocation against `max_entry_mark_mid_bps` prior to L2 checks (`0.0` disables).
pub fn passes_entry_mark_mid_gate(
    asset: &ExchangeAsset,
    max_mark_mid_bps: f64,
) -> std::result::Result<(), String> {
    if !max_mark_mid_bps.is_finite() || max_mark_mid_bps <= 0.0 {
        return Ok(());
    }
    if !asset.mark_price.is_finite() || asset.mark_price <= 0.0 {
        return Err("ENTRY_MARK_PRICE_UNAVAILABLE".to_string());
    }
    if !asset.mid_price.is_finite() || asset.mid_price <= 0.0 {
        return Err("ENTRY_MID_PRICE_UNAVAILABLE".to_string());
    }
    let mark_mid_bps = ((asset.mark_price - asset.mid_price).abs() / asset.mid_price) * 10_000.0;
    if !mark_mid_bps.is_finite() || mark_mid_bps > max_mark_mid_bps {
        return Err(format!(
            "ENTRY_MARK_MID_DEVIATION: mark={:.6}, mid={:.6}, dev={:.2}bps > max={:.2}bps",
            asset.mark_price, asset.mid_price, mark_mid_bps, max_mark_mid_bps
        ));
    }
    Ok(())
}
/// (`min_depth_mult` default `1.5`, `min_depth_usdc` default `$150`) (`P0-Liq`).
pub fn passes_entry_l2_liquidity_gate_with_thresholds(
    book: &L2BookDepthSnapshot,
    target_notional_usdc: f64,
    max_spread_bps: f64,
    min_depth_mult: f64,
    min_depth_usdc: f64,
) -> std::result::Result<(), String> {
    let eff_max_spread = if max_spread_bps.is_finite() {
        max_spread_bps.max(1.0)
    } else {
        20.0
    };
    if !book.best_bid.is_finite()
        || !book.best_ask.is_finite()
        || !book.spread_bps.is_finite()
        || book.best_bid <= 0.0
        || book.best_ask < book.best_bid
    {
        return Err("L2_BOOK_INVALID_BBO".to_string());
    }
    if book.spread_bps > eff_max_spread {
        return Err(format!(
            "ENTRY_SPREAD_TOO_WIDE: spread={:.2}bps > max={:.2}bps",
            book.spread_bps, eff_max_spread
        ));
    }
    let eff_notional = if target_notional_usdc.is_finite() && target_notional_usdc > 0.0 {
        target_notional_usdc
    } else {
        0.0
    };
    let eff_mult = if min_depth_mult.is_finite() && min_depth_mult >= 0.0 {
        min_depth_mult
    } else {
        DEFAULT_MIN_L2_DEPTH_MULT
    };
    let eff_floor = if min_depth_usdc.is_finite() && min_depth_usdc >= 0.0 {
        min_depth_usdc
    } else {
        DEFAULT_MIN_L2_DEPTH_USDC
    };
    let min_side_depth = (eff_notional * eff_mult).max(eff_floor);
    if !book.bid_depth_15bps_usdc.is_finite()
        || !book.ask_depth_15bps_usdc.is_finite()
        || book.bid_depth_15bps_usdc < min_side_depth
        || book.ask_depth_15bps_usdc < min_side_depth
    {
        return Err(format!(
            "ENTRY_L2_DEPTH_TOO_THIN: bid_15bps=${:.2}, ask_15bps=${:.2} < min_side=${:.2}",
            book.bid_depth_15bps_usdc, book.ask_depth_15bps_usdc, min_side_depth
        ));
    }
    Ok(())
}

/// Default-threshold entry L2 liquidity gate (`1.5x` notional, `$150` floor).
pub fn passes_entry_l2_liquidity_gate(
    book: &L2BookDepthSnapshot,
    target_notional_usdc: f64,
    max_spread_bps: f64,
) -> std::result::Result<(), String> {
    passes_entry_l2_liquidity_gate_with_thresholds(
        book,
        target_notional_usdc,
        max_spread_bps,
        DEFAULT_MIN_L2_DEPTH_MULT,
        DEFAULT_MIN_L2_DEPTH_USDC,
    )
}

/// Returns whether a held position is eligible for automated cap-epoch deleveraging (`R14-H1`).
/// Partitioned active asset counts separating native crypto slots from HIP-3 TradFi slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct PartitionedSlotCounts {
    pub crypto: usize,
    pub tradfi: usize,
}

/// Counts distinct active `asset_id`s across `OPEN` holdings and non-cancelled `WORKING` orders,
/// partitioned into native crypto vs HIP-3 TradFi pools via [`is_hip3_tradfi_coin`].
pub(crate) fn count_partitioned_active_assets(
    held_slice: &[HeldAssetView],
    ord_slice: &[OrderedAssetView],
    cancelled: &HashSet<i64>,
) -> PartitionedSlotCounts {
    let mut crypto_ids: HashSet<i64> = HashSet::new();
    let mut tradfi_ids: HashSet<i64> = HashSet::new();
    for h in held_slice {
        if is_hip3_tradfi_coin(&h.symbol) {
            tradfi_ids.insert(h.asset_id);
        } else {
            crypto_ids.insert(h.asset_id);
        }
    }
    for o in ord_slice {
        if !cancelled.contains(&o.position_id) {
            if is_hip3_tradfi_coin(&o.symbol) {
                tradfi_ids.insert(o.asset_id);
            } else {
                crypto_ids.insert(o.asset_id);
            }
        }
    }
    PartitionedSlotCounts {
        crypto: crypto_ids.len(),
        tradfi: tradfi_ids.len(),
    }
}

/// Counts `OPEN` holdings partitioned into native crypto vs HIP-3 TradFi pools.
pub(crate) fn count_partitioned_open_positions(
    held_slice: &[HeldAssetView],
) -> PartitionedSlotCounts {
    let mut crypto = 0usize;
    let mut tradfi = 0usize;
    for h in held_slice {
        if is_hip3_tradfi_coin(&h.symbol) {
            tradfi += 1;
        } else {
            crypto += 1;
        }
    }
    PartitionedSlotCounts { crypto, tradfi }
}

/// Returns whether a candidate order/holding should be cancelled/closed during cap enforcement.
#[inline]
pub(crate) fn is_pool_deleverage_target(
    is_tradfi: bool,
    counts: PartitionedSlotCounts,
    max_crypto: usize,
    max_tradfi: usize,
    over_gross: bool,
) -> bool {
    over_gross
        || if is_tradfi {
            counts.tradfi > max_tradfi
        } else {
            counts.crypto > max_crypto
        }
}

/// Returns `true` when the target pool (`crypto` vs `tradfi`) has an open entry slot.
#[inline]
pub(crate) fn has_partitioned_entry_slot(
    is_tradfi: bool,
    counts: PartitionedSlotCounts,
    max_crypto: usize,
    max_tradfi: usize,
) -> bool {
    if is_tradfi {
        counts.tradfi < max_tradfi
    } else {
        counts.crypto < max_crypto
    }
}

/// Legacy pre-cap positions remain excluded ONLY from `AUTO_DELEVERAGE_RISK_CAP` liquidation;
/// they ALWAYS remain counted in total exposure, `max_open_positions`, sizing, and 24h drawdown.
pub(crate) fn is_deleverage_eligible_holding(h: &HeldAssetView, cap_epoch_ms: i64) -> bool {
    cap_epoch_ms <= 0 || h.opened_at_ms.unwrap_or(h.created_at_ms) >= cap_epoch_ms
}

/// Returns whether a resting working order is eligible for automated cap-epoch cancellation (`R14-H1`).
pub(crate) fn is_deleverage_eligible_order(o: &OrderedAssetView, cap_epoch_ms: i64) -> bool {
    cap_epoch_ms <= 0 || o.created_at_ms >= cap_epoch_ms
}

/// Inspects `risk_capital_cap_updated_at_ms` at startup/reconcile and returns warning strings
/// whenever the cap epoch lies in the future or open holdings pre-date it (`R14-H1`).
pub fn validate_cap_epoch_on_startup(
    cfg: &ConfigMap,
    held: &[HeldAssetView],
    now_ms_val: i64,
) -> Vec<String> {
    if !cfg.execution_mode().is_live_or_testnet() {
        return Vec::new();
    }
    let cap_epoch_ms = cfg.get_i64("risk_capital_cap_updated_at_ms", 0);
    if cap_epoch_ms <= 0 {
        return Vec::new();
    }
    let mut warnings = Vec::new();
    if cap_epoch_ms > now_ms_val + 60_000 {
        let msg = format!(
            "risk_capital_cap_updated_at_ms ({cap_epoch_ms}) is in the future relative to now_ms ({now_ms_val}); all existing positions would be excluded from AUTO_DELEVERAGE_RISK_CAP"
        );
        tracing::warn!(cap_epoch_ms = cap_epoch_ms, now_ms = now_ms_val, "{msg}");
        warnings.push(msg);
    }
    let excluded_symbols: Vec<String> = held
        .iter()
        .filter(|h| !is_deleverage_eligible_holding(h, cap_epoch_ms))
        .map(|h| format!("{}#{}", h.symbol, h.position_id))
        .collect();
    if !excluded_symbols.is_empty() {
        let msg = format!(
            "{} open position(s) pre-date risk_capital_cap_updated_at_ms ({cap_epoch_ms}) and are excluded from auto-deleverage (still counted in risk caps): {}",
            excluded_symbols.len(),
            excluded_symbols.join(", ")
        );
        tracing::warn!(
            cap_epoch_ms = cap_epoch_ms,
            excluded_count = excluded_symbols.len(),
            "{msg}"
        );
        warnings.push(msg);
    }
    warnings
}

/// DB-backed wrapper invoked at cutover/reconcile phase 1 (`R14-H1`). Does not acquire `execution_lock()`.
pub(crate) fn validate_cap_epoch_with_db(
    db: &DatabaseManager,
    cfg: &ConfigMap,
    emit_alert: bool,
) -> Result<Vec<String>> {
    let held = db.get_assets_held()?;
    let warnings = validate_cap_epoch_on_startup(cfg, &held, now_ms());
    if emit_alert && !warnings.is_empty() && is_alert_event_enabled(cfg, "CAP_EPOCH_WARNING") {
        let alerts = AlertEngine::new(db.clone());
        let cap_epoch_ms = if cfg.execution_mode().is_live_or_testnet() {
            cfg.get_i64("risk_capital_cap_updated_at_ms", 0)
        } else {
            0
        };
        let excluded_positions: Vec<String> = if cap_epoch_ms > 0 {
            held.iter()
                .filter(|h| !is_deleverage_eligible_holding(h, cap_epoch_ms))
                .map(|h| format!("{}#{}", h.symbol, h.position_id))
                .collect()
        } else {
            Vec::new()
        };
        let alert = CapEpochWarningAlert {
            cap_epoch_ms,
            excluded_positions,
            warnings: warnings.clone(),
            timestamp_ms: now_ms(),
            ctx: Some(AlertContext::from_config(cfg)),
        };
        let html = format_cap_epoch_warning_alert_html(&alert);
        let payload = serde_json::to_value(&alert).ok();
        let _ = alerts.enqueue_html_alert("CAP_EPOCH_WARNING", "WARNING", &html, payload.as_ref());
    }
    Ok(warnings)
}

#[allow(clippy::too_many_arguments)]
#[inline]
pub(crate) fn evaluate_signal_exit_early_loser_bypass(
    h: &HeldAssetView,
    rebalance_now: i64,
    is_chop_pos: bool,
    is_carry_pos: bool,
    early_loser_enabled: bool,
    tradfi_early_loser_enabled: bool,
    early_loser_r0_mult: f64,
    early_loser_max_loss_pct: f64,
    early_loser_min_hold_ms: i64,
) -> (i64, i64, bool) {
    let epoch_ms = h.opened_at_ms.unwrap_or(h.created_at_ms);
    let held_ms = rebalance_now.saturating_sub(epoch_ms);
    let frac_upnl = held_position_fractional_pnl(h);
    let entry_r0_pct = if h.entry_r0.is_finite()
        && h.entry_r0 > 0.0
        && h.entry_price.is_finite()
        && h.entry_price > 0.0
    {
        h.entry_r0 / h.entry_price
    } else {
        0.0
    };
    let loser_thresh = effective_early_loser_threshold(
        entry_r0_pct,
        early_loser_r0_mult,
        early_loser_max_loss_pct,
    );
    let is_tradfi_pos = !is_chop_pos && !is_carry_pos && is_hip3_tradfi_coin(&h.symbol);
    let eff_early_loser = if is_tradfi_pos {
        tradfi_early_loser_enabled
    } else {
        early_loser_enabled
    };
    let bypass_for_loser = !is_chop_pos
        && !is_carry_pos
        && eff_early_loser
        && frac_upnl <= loser_thresh
        && held_ms >= early_loser_min_hold_ms;
    (epoch_ms, held_ms, bypass_for_loser)
}

const S5_DD_COOLDOWN_MS: i64 = 7 * 86_400_000;

/// Computes cumulative Sleeve 5 (HIP-3 TradFi) PnL in USDC across held TradFi positions
/// (`unrealized + funding + partial realized - fees`) and recent closed TradFi rows
/// (`realized_pnl_usdc`, which already nets close-time fees and accrued funding).
pub(crate) fn compute_s5_sleeve_total_pnl(
    held: &[HeldAssetView],
    closed: &[ClosedPositionView],
    chop_pids: &HashSet<i64>,
    carry_pids: &HashSet<i64>,
) -> f64 {
    let finite = |v: f64| if v.is_finite() { v } else { 0.0 };
    let open_pnl: f64 = held
        .iter()
        .filter(|h| {
            !chop_pids.contains(&h.position_id)
                && !carry_pids.contains(&h.position_id)
                && is_hip3_tradfi_coin(&h.symbol)
        })
        .map(|h| {
            finite(h.unrealized_pnl_usdc)
                + finite(h.funding_accrued_usdc)
                + finite(h.realized_pnl_usdc)
                - finite(h.fees_paid_usdc)
        })
        .sum();
    let closed_pnl: f64 = closed
        .iter()
        .filter(|c| is_hip3_tradfi_coin(&c.symbol))
        .map(|c| finite(c.realized_pnl_usdc))
        .sum();
    open_pnl + closed_pnl
}

/// Evaluates Sleeve 5 (HIP-3 TradFi) drawdown brake matching `settlement.rs` 1:1.
/// Clears cooldown and resets `high_watermark` to `s5_total_pnl` once 7 days (`604_800_000 ms`)
/// elapse; halts new TradFi entries for 7 days when drawdown reaches `eff_equity * max_dd_pct`.
pub(crate) fn evaluate_s5_sleeve_dd_brake(
    s5_total_pnl: f64,
    eff_equity: f64,
    max_dd_pct: f64,
    now_ms: i64,
    state: &mut (f64, Option<i64>),
) -> bool {
    let finite_pnl = if s5_total_pnl.is_finite() {
        Some(s5_total_pnl)
    } else {
        None
    };
    if let Some(until) = state.1 {
        if now_ms >= until {
            state.1 = None;
            state.0 = finite_pnl.unwrap_or(0.0);
        } else {
            return true;
        }
    }
    let Some(pnl) = finite_pnl else {
        return false;
    };
    if !state.0.is_finite() {
        state.0 = 0.0;
    }
    state.0 = state.0.max(pnl);
    if max_dd_pct.is_finite()
        && max_dd_pct > 0.0
        && eff_equity.is_finite()
        && eff_equity > 0.0
        && (state.0 - pnl) >= (eff_equity * max_dd_pct)
    {
        state.1 = Some(now_ms.saturating_add(S5_DD_COOLDOWN_MS));
        return true;
    }
    false
}

fn held_position_fractional_pnl(h: &HeldAssetView) -> f64 {
    if h.mark_price.is_finite()
        && h.mark_price > 0.0
        && h.entry_price.is_finite()
        && h.entry_price > 0.0
        && (h.mark_price - h.entry_price).abs() > 1e-12
    {
        if let Ok(side) = OrderSide::parse(&h.side) {
            return ((h.mark_price - h.entry_price) / h.entry_price) * side.sign();
        }
    }
    if h.unrealized_pnl_pct.is_finite() {
        h.unrealized_pnl_pct / 100.0
    } else {
        0.0
    }
}

/// Evaluates whether a held position's estimated net exit PnL (mark-to-market unrealized PnL
/// plus accrued funding minus paid fees and estimated taker exit fee) clears the profit threshold
/// `entry_notional * min_net_profit_pct` (and is strictly positive).
pub fn signal_exit_passes_profit_gate(
    h: &HeldAssetView,
    min_net_profit_pct: f64,
    taker_fee_bps: f64,
) -> (bool, f64, f64) {
    let live_upnl = if h.entry_price.is_finite()
        && h.entry_price > 0.0
        && h.mark_price.is_finite()
        && h.mark_price > 0.0
        && h.quantity.is_finite()
        && h.quantity > 0.0
    {
        match OrderSide::parse(&h.side) {
            Ok(OrderSide::Long) => (h.mark_price - h.entry_price) * h.quantity,
            Ok(OrderSide::Short) => (h.entry_price - h.mark_price) * h.quantity,
            Err(err) => {
                tracing::error!(
                    position_id = h.position_id,
                    symbol = %h.symbol,
                    side = %h.side,
                    error = %err,
                    "Invalid OrderSide in signal_exit_passes_profit_gate; failing closed"
                );
                return (false, 0.0, 0.0);
            }
        }
    } else if h.unrealized_pnl_usdc.is_finite() {
        h.unrealized_pnl_usdc
    } else {
        0.0
    };

    let entry_notional = if h.entry_price.is_finite()
        && h.entry_price > 0.0
        && h.quantity.is_finite()
        && h.quantity > 0.0
    {
        (h.entry_price * h.quantity)
            .abs()
            .max(h.committed_notional_usdc.abs())
    } else {
        h.committed_notional_usdc.abs()
    };
    let exit_notional = if h.mark_price.is_finite()
        && h.mark_price > 0.0
        && h.quantity.is_finite()
        && h.quantity > 0.0
    {
        (h.mark_price * h.quantity).abs()
    } else {
        entry_notional
    };

    let fee_rate = if taker_fee_bps.is_finite() {
        taker_fee_bps.clamp(0.0, 100.0) / 10_000.0
    } else {
        0.00045
    };
    let est_exit_fee = exit_notional * fee_rate;
    let funding = if h.funding_accrued_usdc.is_finite() {
        h.funding_accrued_usdc
    } else {
        0.0
    };
    let fees_paid = if h.fees_paid_usdc.is_finite() {
        h.fees_paid_usdc.max(0.0)
    } else {
        0.0
    };
    let net_exit_pnl_usdc = live_upnl + funding - fees_paid - est_exit_fee;
    let min_pct = if min_net_profit_pct.is_finite() {
        min_net_profit_pct.clamp(0.0, 0.50)
    } else {
        0.0025
    };
    let min_required_profit_usdc = entry_notional * min_pct;
    let allowed = net_exit_pnl_usdc.is_finite()
        && net_exit_pnl_usdc > 0.0
        && net_exit_pnl_usdc >= min_required_profit_usdc;
    (allowed, net_exit_pnl_usdc, min_required_profit_usdc)
}

/// Computes effective gross notional committed/pending for a resting `WORKING` order (`v_assets_ordered`),
/// accounting for both `limit_price * requested_quantity` and `reserved_margin_usdc * target_leverage_mult` (`R14-W2`).
pub fn working_order_notional_usdc(o: &OrderedAssetView, target_leverage_mult: f64) -> f64 {
    let lev = if target_leverage_mult.is_finite() && target_leverage_mult > 0.0 {
        target_leverage_mult
    } else {
        1.0
    };
    let px_qty = if o.limit_price.is_finite()
        && o.limit_price > 0.0
        && o.requested_quantity.is_finite()
        && o.requested_quantity > 0.0
    {
        o.limit_price * o.requested_quantity
    } else {
        0.0
    };
    let margin_notional = if o.reserved_margin_usdc.is_finite() && o.reserved_margin_usdc > 0.0 {
        o.reserved_margin_usdc * lev
    } else {
        0.0
    };
    px_qty.max(margin_notional).max(0.0)
}

/// Unified active exposure and stop-risk heat summary across both `OPEN` positions (`v_assets_held`)
/// and live resting `WORKING` orders (`v_assets_ordered`, including `INCREASE` scale-ins) (`R14-W2`).
#[derive(Debug, Clone, Default)]
pub struct ActiveExposureAndHeat {
    pub open_notional_usdc: f64,
    pub working_notional_usdc: f64,
    pub total_gross_notional_usdc: f64,
    pub open_stop_risk_usdc: f64,
    pub working_stop_risk_usdc: f64,
    pub total_stop_risk_usdc: f64,
    pub gross_by_asset_usdc: HashMap<i64, f64>,
    pub signed_notional_by_asset_usdc: HashMap<i64, f64>,
    pub stop_risk_by_asset: HashMap<i64, f64>,
    pub tradfi_asset_ids: HashSet<i64>,
}

impl ActiveExposureAndHeat {
    /// Collects stop risks restricted to the candidate's sleeve class (`TradFi` vs `crypto`) plus
    /// `prosp_stop_risk`, preventing S5 TradFi entries from colliding with crypto stop-risk heat.
    pub fn partitioned_heat_risks(&self, is_tradfi: bool, prosp_stop_risk: f64) -> Vec<f64> {
        let mut heat_risks: Vec<f64> = self
            .stop_risk_by_asset
            .iter()
            .filter(|(aid, _)| self.tradfi_asset_ids.contains(aid) == is_tradfi)
            .map(|(_, &risk_usdc)| risk_usdc)
            .collect();
        heat_risks.push(prosp_stop_risk);
        heat_risks
    }

    /// Returns signed active exposure only for non-TradFi (crypto) assets so HIP-3 TradFi
    /// positions remain isolated from crypto's empirical 30d covariance sigma gate.
    pub fn crypto_signed_exposures(&self) -> HashMap<i64, f64> {
        self.signed_notional_by_asset_usdc
            .iter()
            .filter(|(aid, _)| !self.tradfi_asset_ids.contains(aid))
            .map(|(&aid, &notional)| (aid, notional))
            .collect()
    }
}

/// Returns `true` when `sig` carries a `CAPITULATION_FLUSH` trigger AND Sleeve 3 has non-zero weight
/// (`|w_s3_event_reversion| > 1e-6`), preventing disabled S3 (budget `0.0`) from boosting S1 entries
/// or forcing IOC escalation (`v3.2.0`).
#[inline]
pub(crate) fn is_active_s3_capitulation_flush(sig: &SleeveSignalInput) -> bool {
    sig.event_trigger.as_deref() == Some("CAPITULATION_FLUSH")
        && sig.w_s3_event_reversion.abs() > 1e-6
}

/// Computes deterministic entry-ordering priority for rebalance candidates (`v3.2.0`).
#[inline]
pub(crate) fn compute_rebalance_candidate_priority(
    sig: &SleeveSignalInput,
    is_confirmed_flip: bool,
    is_chop_hedge: bool,
    is_carry_hedge: bool,
) -> i32 {
    ((is_confirmed_flip as i32) * 2)
        + ((is_chop_hedge as i32) * 2)
        + ((is_carry_hedge as i32) * 2)
        + ((is_active_s3_capitulation_flush(sig) && sig.s1_mom_score > 0.0) as i32)
}

/// Returns `true` when a rebalance candidate requires high-urgency entry execution
/// (`ChaseToIoc`, bypassing passive TWAP / scale-order routing).
#[inline]
pub(crate) fn is_high_urgency_rebalance_entry(
    sig: &SleeveSignalInput,
    is_confirmed_flip: bool,
    is_chop_hedge_leg: bool,
    is_carry_hedge_leg: bool,
) -> bool {
    is_confirmed_flip
        || is_chop_hedge_leg
        || is_carry_hedge_leg
        || sig.rebalance_action == ACTION_FLIP
        || sig.event_trigger.as_deref() == Some("LIVE_BREAKOUT_SURGE")
        || is_active_s3_capitulation_flush(sig)
}

/// Resolves `EntryUrgency` for a rebalance candidate, keeping disabled-S3 `CAPITULATION_FLUSH`
/// entries in `EntryUrgency::MakerOnly` when `maker_first_low_urgency` is enabled (`v3.2.0`).
#[inline]
pub(crate) fn resolve_rebalance_entry_urgency(
    sig: &SleeveSignalInput,
    maker_first_low_urgency: bool,
    is_confirmed_flip: bool,
    is_chop_hedge_leg: bool,
    is_carry_hedge_leg: bool,
) -> EntryUrgency {
    let is_high_urgency_entry = is_high_urgency_rebalance_entry(
        sig,
        is_confirmed_flip,
        is_chop_hedge_leg,
        is_carry_hedge_leg,
    );
    if maker_first_low_urgency && !is_high_urgency_entry {
        EntryUrgency::MakerOnly
    } else {
        EntryUrgency::ChaseToIoc
    }
}

/// Computes active gross exposure, per-asset exposure, and portfolio stop-risk heat counting both
/// `OPEN` positions and live resting `WORKING` orders (`R14-W2`).
pub fn compute_active_exposure_and_heat(
    held: &[HeldAssetView],
    ordered: &[OrderedAssetView],
    target_leverage_mult: f64,
    default_stop_pct: f64,
    exclude_working_position_id: Option<i64>,
) -> ActiveExposureAndHeat {
    compute_active_exposure_and_heat_with_db(
        None,
        held,
        ordered,
        target_leverage_mult,
        default_stop_pct,
        exclude_working_position_id,
    )
}

/// DB-enriched variant of [`compute_active_exposure_and_heat`] that also reads exact stored
/// `protective_stop_px` on resting `WORKING` rows when `db_opt` is provided (`R14-W2`).
pub fn compute_active_exposure_and_heat_with_db(
    db_opt: Option<&DatabaseManager>,
    held: &[HeldAssetView],
    ordered: &[OrderedAssetView],
    target_leverage_mult: f64,
    default_stop_pct: f64,
    exclude_working_position_id: Option<i64>,
) -> ActiveExposureAndHeat {
    compute_active_exposure_and_heat_with_catastrophe(
        db_opt,
        held,
        ordered,
        target_leverage_mult,
        default_stop_pct,
        exclude_working_position_id,
        false,
    )
}

/// Catastrophe-stop-aware variant of [`compute_active_exposure_and_heat_with_db`]:
/// when `use_canonical_entry_r0` is `true` (`signal_first_catastrophe_stop_enabled`), caps per-unit
/// stop risk at the position's canonical `entry_r0` so the 30% catastrophe floor does not inflate
/// portfolio heat calculations while preserving tighter ratcheted stops.
pub fn compute_active_exposure_and_heat_with_catastrophe(
    db_opt: Option<&DatabaseManager>,
    held: &[HeldAssetView],
    ordered: &[OrderedAssetView],
    target_leverage_mult: f64,
    default_stop_pct: f64,
    exclude_working_position_id: Option<i64>,
    use_canonical_entry_r0: bool,
) -> ActiveExposureAndHeat {
    let eff_default_stop = if default_stop_pct.is_finite() {
        default_stop_pct.max(0.005)
    } else {
        0.025
    };
    let mut out = ActiveExposureAndHeat::default();
    let mut open_stop_pct_by_asset: HashMap<i64, f64> = HashMap::new();

    for h in held {
        if is_hip3_tradfi_coin(&h.symbol) || is_hip3_tradfi_coin(&h.coin) {
            out.tradfi_asset_ids.insert(h.asset_id);
        }
        let notional = if h.committed_notional_usdc.is_finite() && h.committed_notional_usdc > 0.0 {
            h.committed_notional_usdc
        } else if h.entry_price.is_finite()
            && h.entry_price > 0.0
            && h.quantity.is_finite()
            && h.quantity > 0.0
        {
            (h.entry_price * h.quantity).abs()
        } else {
            0.0
        };
        out.open_notional_usdc += notional;
        *out.gross_by_asset_usdc.entry(h.asset_id).or_insert(0.0) += notional;
        if let Ok(side) = OrderSide::parse(&h.side) {
            *out.signed_notional_by_asset_usdc
                .entry(h.asset_id)
                .or_insert(0.0) += notional * side.sign();
        }
        let risk_per_unit = if h.protective_stop_px.is_finite()
            && h.protective_stop_px > 0.0
            && h.entry_price.is_finite()
            && h.entry_price > 0.0
        {
            let raw_dist = (h.entry_price - h.protective_stop_px).abs();
            let dist = if use_canonical_entry_r0 && h.entry_r0.is_finite() && h.entry_r0 > 0.0 {
                raw_dist.min(h.entry_r0)
            } else {
                raw_dist
            };
            open_stop_pct_by_asset.insert(h.asset_id, (dist / h.entry_price).max(0.005));
            dist
        } else {
            h.entry_price.max(0.0) * eff_default_stop
        };
        let open_risk = (risk_per_unit * h.quantity.max(0.0)).max(0.0);
        out.open_stop_risk_usdc += open_risk;
        *out.stop_risk_by_asset.entry(h.asset_id).or_insert(0.0) += open_risk;
    }

    for o in ordered {
        if exclude_working_position_id == Some(o.position_id) {
            continue;
        }
        if is_hip3_tradfi_coin(&o.symbol) || is_hip3_tradfi_coin(&o.coin) {
            out.tradfi_asset_ids.insert(o.asset_id);
        }
        let notional = working_order_notional_usdc(o, target_leverage_mult);
        out.working_notional_usdc += notional;
        *out.gross_by_asset_usdc.entry(o.asset_id).or_insert(0.0) += notional;
        if let Ok(side) = OrderSide::parse(&o.side) {
            *out.signed_notional_by_asset_usdc
                .entry(o.asset_id)
                .or_insert(0.0) += notional * side.sign();
        }
        let stored_stop_pct = db_opt
            .and_then(|db| db.get_position_by_id(o.position_id).ok().flatten())
            .filter(|p| p.protective_stop_px.is_finite() && p.protective_stop_px > 0.0)
            .and_then(|p| {
                let ref_px = if o.limit_price.is_finite() && o.limit_price > 0.0 {
                    o.limit_price
                } else {
                    p.entry_price
                };
                (ref_px > 0.0).then(|| {
                    let raw_dist = (ref_px - p.protective_stop_px).abs();
                    let dist =
                        if use_canonical_entry_r0 && p.entry_r0.is_finite() && p.entry_r0 > 0.0 {
                            raw_dist.min(p.entry_r0)
                        } else {
                            raw_dist
                        };
                    let pct = (dist / ref_px).max(0.005);
                    if use_canonical_entry_r0
                        && !is_hip3_tradfi_coin(&o.symbol)
                        && !is_hip3_tradfi_coin(&o.coin)
                    {
                        pct.min(eff_default_stop.max(0.05))
                    } else {
                        pct
                    }
                })
            });
        let stop_pct = stored_stop_pct
            .or_else(|| open_stop_pct_by_asset.get(&o.asset_id).copied())
            .unwrap_or(eff_default_stop);
        let working_risk = (notional * stop_pct).max(0.0);
        out.working_stop_risk_usdc += working_risk;
        *out.stop_risk_by_asset.entry(o.asset_id).or_insert(0.0) += working_risk;
    }

    out.total_gross_notional_usdc = out.open_notional_usdc + out.working_notional_usdc;
    out.total_stop_risk_usdc = out.open_stop_risk_usdc + out.working_stop_risk_usdc;
    out
}

/// Anchor prices & timestamps extracted from `order_audit` and `OrderChaser` for an active `OPEN` epoch (`R14-W2`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PositionScaleAnchors {
    pub latest_scale_in_price: Option<f64>,
    pub latest_scale_in_at_ms: Option<i64>,
    pub latest_scale_or_trim_price: Option<f64>,
    pub latest_scale_or_trim_at_ms: Option<i64>,
}

/// Resolves the latest `SCALE_IN` and `PARTIAL_CLOSE` fill anchors for `open_position_id` since `open_epoch_start_ms` (`R14-W2`).
pub fn resolve_position_scale_anchors(
    db: &DatabaseManager,
    chaser: Option<&OrderChaser>,
    open_position_id: i64,
    open_epoch_start_ms: i64,
) -> PositionScaleAnchors {
    let mut out = PositionScaleAnchors::default();
    let min_ts = open_epoch_start_ms.saturating_sub(1_000);
    let parent_tag_colon = format!("into #{open_position_id}:");
    let parent_tag_end = format!("into #{open_position_id}");

    if let Ok(audits) = db.list_recent_order_audits(500) {
        for a in audits {
            if a.created_at_ms < min_ts {
                continue;
            }
            let reason_str = a.reason.as_str();
            let is_parent_scale_in =
                a.position_id == open_position_id && reason_str.contains("SCALE_IN_MERGED");
            let is_child_scale_in = a.to_state.eq_ignore_ascii_case("SCALE_IN_MERGED")
                && (reason_str.contains(&parent_tag_colon)
                    || reason_str.ends_with(&parent_tag_end));
            let is_scale_in = is_parent_scale_in || is_child_scale_in;
            let is_partial_close = a.position_id == open_position_id
                && a.to_state.eq_ignore_ascii_case("PARTIAL_CLOSE");
            if !is_scale_in && !is_partial_close {
                continue;
            }
            let px = if a.avg_fill_price.is_finite() && a.avg_fill_price > 0.0 {
                a.avg_fill_price
            } else if a.limit_price.is_finite() && a.limit_price > 0.0 {
                a.limit_price
            } else {
                continue;
            };
            if is_scale_in
                && out
                    .latest_scale_in_at_ms
                    .is_none_or(|ts| a.created_at_ms > ts)
            {
                out.latest_scale_in_price = Some(px);
                out.latest_scale_in_at_ms = Some(a.created_at_ms);
            }
            if out
                .latest_scale_or_trim_at_ms
                .is_none_or(|ts| a.created_at_ms > ts)
            {
                out.latest_scale_or_trim_price = Some(px);
                out.latest_scale_or_trim_at_ms = Some(a.created_at_ms);
            }
        }
    }

    if let Some((mem_px, mem_ts)) = chaser.and_then(|c| c.latest_scale_in_anchor(open_position_id))
    {
        if mem_ts >= min_ts && mem_px.is_finite() && mem_px > 0.0 {
            if out.latest_scale_in_at_ms.is_none_or(|ts| mem_ts >= ts) {
                out.latest_scale_in_price = Some(mem_px);
                out.latest_scale_in_at_ms = Some(mem_ts);
            }
            if out.latest_scale_or_trim_at_ms.is_none_or(|ts| mem_ts >= ts) {
                out.latest_scale_or_trim_price = Some(mem_px);
                out.latest_scale_or_trim_at_ms = Some(mem_ts);
            }
        }
    }

    out
}

/// Computes minimum fractional price spacing required between same-side `INCREASE` scale-ins (`R14-W2`):
/// `max(2.0 * round_trip_cost_pct, scale_in_min_atr_mult * atr_pct, scale_in_min_spacing_bps / 10_000.0)`.
pub fn compute_min_scale_in_spacing_pct(
    cfg: &ConfigMap,
    ref_price: f64,
    atr_opt: Option<f64>,
) -> f64 {
    let (raw_maker_bps, taker_bps, rebate_bps) = cfg.effective_fee_rates_bps();
    let maker_bps = raw_maker_bps - rebate_bps;
    let round_trip_cost_pct = (maker_bps + taker_bps).max(0.0) / 10_000.0;
    let atr_mult = cfg.get_f64("scale_in_min_atr_mult", 0.25).clamp(0.0, 5.0);
    let floor_pct = cfg
        .get_f64("scale_in_min_spacing_bps", 15.0)
        .clamp(0.0, 500.0)
        / 10_000.0;
    let atr_pct = match atr_opt {
        Some(atr) if atr.is_finite() && atr > 0.0 && ref_price.is_finite() && ref_price > 0.0 => {
            atr / ref_price
        }
        _ => 0.0,
    };
    (2.0 * round_trip_cost_pct)
        .max(atr_mult * atr_pct)
        .max(floor_pct)
}

/// Evaluates whether `candidate_price` clears the minimum scale-in spacing from both `entry_price`
/// and the most recent `SCALE_IN` / `PARTIAL_CLOSE` fill price (`R14-W2`).
pub fn evaluate_scale_in_spacing_gate(
    entry_price: f64,
    anchors: &PositionScaleAnchors,
    candidate_price: f64,
    min_spacing_pct: f64,
) -> std::result::Result<(), String> {
    if !candidate_price.is_finite() || candidate_price <= 0.0 {
        return Err("SCALE_IN_INVALID_CANDIDATE_PRICE".to_string());
    }
    let req_pct = if min_spacing_pct.is_finite() {
        min_spacing_pct.max(0.0)
    } else {
        0.0015
    };
    if entry_price.is_finite() && entry_price > 0.0 {
        let dist = (candidate_price - entry_price).abs() / entry_price;
        if dist + 1e-12 < req_pct {
            return Err(format!(
                "SCALE_IN_SPACING_TOO_CLOSE_TO_ENTRY: dist={:.2}bps < min={:.2}bps (px={candidate_price:.6}, entry={entry_price:.6})",
                dist * 10_000.0,
                req_pct * 10_000.0
            ));
        }
    }
    if let Some(last_px) = anchors
        .latest_scale_or_trim_price
        .filter(|p| p.is_finite() && *p > 0.0)
    {
        let dist = (candidate_price - last_px).abs() / last_px;
        if dist + 1e-12 < req_pct {
            return Err(format!(
                "SCALE_IN_SPACING_TOO_CLOSE_TO_LAST_FILL: dist={:.2}bps < min={:.2}bps (px={candidate_price:.6}, last_fill={last_px:.6})",
                dist * 10_000.0,
                req_pct * 10_000.0
            ));
        }
    }
    Ok(())
}

/// DB + `OrderChaser` guard preventing `INCREASE` scale-in submission when `candidate_price`
/// falls within `compute_min_scale_in_spacing_pct` of `open_pos.entry_price` or latest `SCALE_IN` / `PARTIAL_CLOSE` (`R14-W2`).
pub fn check_scale_in_spacing_for_open_position(
    db: &DatabaseManager,
    chaser: &OrderChaser,
    open_pos: &PositionRecord,
    candidate_price: f64,
    atr_opt: Option<f64>,
    cfg: &ConfigMap,
) -> Result<()> {
    let epoch_ms = open_pos.opened_at_ms.unwrap_or(open_pos.created_at_ms);
    let anchors = resolve_position_scale_anchors(db, Some(chaser), open_pos.id, epoch_ms);
    let min_spacing_pct = compute_min_scale_in_spacing_pct(cfg, candidate_price, atr_opt);
    evaluate_scale_in_spacing_gate(
        open_pos.entry_price,
        &anchors,
        candidate_price,
        min_spacing_pct,
    )
    .map_err(AegisError::Validation)
}

/// Evaluates breakeven-plus hysteresis & `scale_in_reduce_cooldown_sec` flip cooldown on non-emergency `ACTION_REDUCE` trims (`R14-W2`).
/// Urgent risk/cap/deleverage/early-loser reductions pass `urgent_bypass = true` and are permitted unconditionally.
pub fn evaluate_reduce_hysteresis_gate(
    side: OrderSide,
    entry_price: f64,
    trim_price: f64,
    anchors: &PositionScaleAnchors,
    now_ts_ms: i64,
    cfg: &ConfigMap,
    urgent_bypass: bool,
) -> std::result::Result<(), String> {
    if urgent_bypass {
        return Ok(());
    }
    if !entry_price.is_finite()
        || entry_price <= 0.0
        || !trim_price.is_finite()
        || trim_price <= 0.0
    {
        return Err("REDUCE_HYSTERESIS_INVALID_PRICE".to_string());
    }
    let cooldown_sec = cfg
        .get_i64("scale_in_reduce_cooldown_sec", 900)
        .clamp(0, 86_400);
    if cooldown_sec > 0 {
        if let Some(last_scale_ms) = anchors.latest_scale_in_at_ms {
            let elapsed_ms = now_ts_ms.saturating_sub(last_scale_ms);
            if elapsed_ms < cooldown_sec * 1000 {
                return Err(format!(
                    "REDUCE_SCALE_IN_COOLDOWN: elapsed={}s < min={}s",
                    elapsed_ms / 1000,
                    cooldown_sec
                ));
            }
        }
    }
    let (raw_maker_bps, taker_bps, rebate_bps) = cfg.effective_fee_rates_bps();
    let maker_bps = raw_maker_bps - rebate_bps;
    let net_edge_bps = cfg
        .get_f64("reduce_min_net_edge_bps", 8.0)
        .clamp(0.0, 500.0);
    let min_edge_pct = ((maker_bps + taker_bps).max(0.0) + net_edge_bps) / 10_000.0;

    let entry_edge = ((trim_price - entry_price) / entry_price) * side.sign();
    if entry_edge + 1e-12 < min_edge_pct {
        return Err(format!(
            "REDUCE_BELOW_AVG_ENTRY_HYSTERESIS: edge={:.2}bps < min={:.2}bps",
            entry_edge * 10_000.0,
            min_edge_pct * 10_000.0
        ));
    }
    if let Some(scale_px) = anchors
        .latest_scale_in_price
        .filter(|p| p.is_finite() && *p > 0.0)
    {
        let scale_edge = ((trim_price - scale_px) / scale_px) * side.sign();
        if scale_edge + 1e-12 < min_edge_pct {
            return Err(format!(
                "REDUCE_BELOW_LAST_SCALE_IN_HYSTERESIS: edge={:.2}bps < min={:.2}bps",
                scale_edge * 10_000.0,
                min_edge_pct * 10_000.0
            ));
        }
    }
    Ok(())
}

/// Funding-aware exit timing disposition for non-urgent signal `ACTION_CLOSE` / `ACTION_REDUCE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FundingExitTimingAction {
    ProceedNormal,
    DeferForFavorableFunding,
    AccelerateImmediateIoc,
}

/// Evaluates funding-aware exit timing for a non-urgent signal exit (`ACTION_CLOSE` / `ACTION_REDUCE`).
/// Strictly skipped (`ProceedNormal`) for urgent exits (SL, TP, early-loser, flip, emergency).
pub fn evaluate_funding_exit_timing(
    side: OrderSide,
    funding_rate_hourly: f64,
    now_ms_val: i64,
    defer_window_sec: i64,
    defer_min_rate_hourly: f64,
    is_urgent_exit: bool,
) -> FundingExitTimingAction {
    if is_urgent_exit || !funding_rate_hourly.is_finite() {
        return FundingExitTimingAction::ProceedNormal;
    }
    let ms_to_settlement = 3_600_000_i64 - now_ms_val.rem_euclid(3_600_000);
    let signed_funding = side.sign() * funding_rate_hourly;
    if ms_to_settlement <= 300_000 && signed_funding >= 0.0003 {
        return FundingExitTimingAction::AccelerateImmediateIoc;
    }
    let min_rate = if defer_min_rate_hourly.is_finite() {
        defer_min_rate_hourly.max(0.0)
    } else {
        0.0001
    };
    let window_ms = defer_window_sec.clamp(0, 3_600) * 1000;
    if window_ms > 0 && ms_to_settlement <= window_ms && signed_funding <= -min_rate {
        return FundingExitTimingAction::DeferForFavorableFunding;
    }
    FundingExitTimingAction::ProceedNormal
}

/// Evaluates the v2.2 funding hold-cost vs expected gross-edge gate for fresh directional S1/S2 entries.
///
/// Rejects (`false`) when `expected_adverse_hourly * hold_hours > 0.5 * expected_gross_edge_pct`,
/// where `expected_gross_edge_pct = (tp_dist_frac * 0.44 - stop_dist_frac * 0.56).max(0.0018)`.
pub fn passes_funding_hold_cost_gate(
    side: OrderSide,
    expected_hourly_funding: f64,
    hold_hours: f64,
    tp_dist_frac: f64,
    stop_dist_frac: f64,
) -> bool {
    if !expected_hourly_funding.is_finite() || !hold_hours.is_finite() || hold_hours <= 0.0 {
        return true;
    }
    let expected_adverse_hourly = (side.sign() * expected_hourly_funding).max(0.0);
    if expected_adverse_hourly <= 0.0 {
        return true;
    }
    let tp = if tp_dist_frac.is_finite() {
        tp_dist_frac.max(0.0)
    } else {
        0.0
    };
    let sl = if stop_dist_frac.is_finite() {
        stop_dist_frac.max(0.0)
    } else {
        0.0
    };
    let expected_gross_edge_pct = (tp * 0.44 - sl * 0.56).max(0.0018);
    expected_adverse_hourly * hold_hours <= 0.5 * expected_gross_edge_pct + 1e-12
}

/// Counts active (`OPEN` + `WORKING`) `TRIGGER_CARRY_PAIR` long and short legs.
pub fn count_active_carry_legs(
    held: &[HeldAssetView],
    ordered: &[OrderedAssetView],
    carry_pids: &HashSet<i64>,
) -> (usize, usize) {
    if carry_pids.is_empty() {
        return (0, 0);
    }
    let mut longs = 0usize;
    let mut shorts = 0usize;
    for h in held {
        if !carry_pids.contains(&h.position_id) {
            continue;
        }
        match OrderSide::parse(&h.side) {
            Ok(OrderSide::Long) => longs += 1,
            Ok(OrderSide::Short) => shorts += 1,
            Err(_) => {}
        }
    }
    for o in ordered {
        if !carry_pids.contains(&o.position_id) {
            continue;
        }
        match OrderSide::parse(&o.side) {
            Ok(OrderSide::Long) => longs += 1,
            Ok(OrderSide::Short) => shorts += 1,
            Err(_) => {}
        }
    }
    (longs, shorts)
}

/// Returns `true` when `sig` is a `TRIGGER_CARRY_PAIR` leg on the opposite side of an imbalanced
/// active carry book (`long_count != short_count`).
pub fn is_carry_hedge_leg_signal(
    sig: &SleeveSignalInput,
    active_carry_long_count: usize,
    active_carry_short_count: usize,
) -> bool {
    if sig.event_trigger.as_deref() != Some(TRIGGER_CARRY_PAIR) {
        return false;
    }
    if sig.target_weight > 0.0 {
        active_carry_short_count > active_carry_long_count
    } else if sig.target_weight < 0.0 {
        active_carry_long_count > active_carry_short_count
    } else {
        false
    }
}

/// Returns `true` when enough portfolio slots remain (`active + working_placed + 2 <= max_open_positions`)
/// to open the first leg of a new two-legged delta-neutral carry pair.
#[inline]
pub fn has_capacity_for_new_carry_pair(
    active_asset_count: usize,
    working_placed: usize,
    max_open_positions: usize,
) -> bool {
    active_asset_count
        .saturating_add(working_placed)
        .saturating_add(2)
        <= max_open_positions
}

/// Finds `OPEN` `TRIGGER_CARRY_PAIR` position IDs that remain unhedged beyond `max_hold_hours`.
///
/// Matches the oldest `min(longs, shorts)` legs chronologically as hedged pairs so newly opened
/// unpaired legs never prematurely close an older hedged pair; any surplus unpaired `OPEN` leg
/// whose age meets or exceeds `max_hold_hours` is returned for auto-close.
pub fn find_stale_unhedged_carry_leg_ids(
    held: &[HeldAssetView],
    ordered: &[OrderedAssetView],
    carry_pids: &HashSet<i64>,
    now: i64,
    max_hold_hours: f64,
) -> Vec<i64> {
    if carry_pids.is_empty() || !max_hold_hours.is_finite() || max_hold_hours <= 0.0 {
        return Vec::new();
    }
    let max_hold_ms = (max_hold_hours * 3_600_000.0).round() as i64;
    if max_hold_ms <= 0 {
        return Vec::new();
    }
    let mut long_legs: Vec<(i64, i64, bool)> = Vec::new();
    let mut short_legs: Vec<(i64, i64, bool)> = Vec::new();

    for h in held {
        if !carry_pids.contains(&h.position_id) {
            continue;
        }
        let epoch_ms = h.opened_at_ms.unwrap_or(h.created_at_ms);
        match OrderSide::parse(&h.side) {
            Ok(OrderSide::Long) => long_legs.push((epoch_ms, h.position_id, true)),
            Ok(OrderSide::Short) => short_legs.push((epoch_ms, h.position_id, true)),
            Err(_) => {}
        }
    }
    for o in ordered {
        if !carry_pids.contains(&o.position_id) {
            continue;
        }
        match OrderSide::parse(&o.side) {
            Ok(OrderSide::Long) => long_legs.push((o.created_at_ms, o.position_id, false)),
            Ok(OrderSide::Short) => short_legs.push((o.created_at_ms, o.position_id, false)),
            Err(_) => {}
        }
    }

    if long_legs.len() == short_legs.len() {
        return Vec::new();
    }
    let paired_count = long_legs.len().min(short_legs.len());
    let surplus = if long_legs.len() > short_legs.len() {
        &mut long_legs
    } else {
        &mut short_legs
    };
    surplus.sort_by_key(|&(ts, pid, _)| (ts, pid));

    let mut stale_ids = Vec::new();
    for &(epoch_ms, pid, is_open) in surplus.iter().skip(paired_count) {
        if is_open && epoch_ms > 0 && now.saturating_sub(epoch_ms) >= max_hold_ms {
            stale_ids.push(pid);
        }
    }
    stale_ids
}

/// Computes realized annualized portfolio EWMA volatility from recent `PortfolioSnapshot` rows
/// by bucketing uncapped equity onto `bar_hours` intervals over the trailing `span_days` window.
pub fn compute_realized_portfolio_vol_from_snapshots(
    snapshots: &[PortfolioSnapshot],
    bar_hours: f64,
    span_days: f64,
) -> Option<f64> {
    if snapshots.len() < 11
        || !bar_hours.is_finite()
        || bar_hours <= 0.0
        || !span_days.is_finite()
        || span_days <= 0.0
    {
        return None;
    }
    let bucket_ms = (bar_hours * 3_600_000.0).round() as i64;
    if bucket_ms <= 0 {
        return None;
    }
    let max_ts = snapshots.iter().map(|s| s.created_at_ms).max().unwrap_or(0);
    if max_ts <= 0 {
        return None;
    }
    let lookback_ms = ((span_days * 1.5).max(span_days) * 86_400_000.0).round() as i64;
    let cutoff_ms = max_ts.saturating_sub(lookback_ms);

    let mut buckets: BTreeMap<i64, (i64, f64)> = BTreeMap::new();
    for snap in snapshots {
        if snap.created_at_ms < cutoff_ms || snap.created_at_ms <= 0 {
            continue;
        }
        let eq = if snap.uncapped_equity_usdc.is_finite() && snap.uncapped_equity_usdc > 0.0 {
            snap.uncapped_equity_usdc
        } else if snap.total_equity_usdc.is_finite() && snap.total_equity_usdc > 0.0 {
            snap.total_equity_usdc
        } else {
            continue;
        };
        let b_idx = snap.created_at_ms.div_euclid(bucket_ms);
        buckets
            .entry(b_idx)
            .and_modify(|prev| {
                if snap.created_at_ms >= prev.0 {
                    *prev = (snap.created_at_ms, eq);
                }
            })
            .or_insert((snap.created_at_ms, eq));
    }
    if buckets.len() < 11 {
        return None;
    }

    let mut returns = Vec::with_capacity(buckets.len().saturating_sub(1));
    let mut prev: Option<(i64, f64)> = None;
    for (_, (ts, eq)) in buckets {
        if let Some((prev_ts, prev_eq)) = prev {
            let dt_ms = ts.saturating_sub(prev_ts);
            if dt_ms > 0 && prev_eq > 0.0 {
                let gap_bars = ((dt_ms as f64) / (bucket_ms as f64)).max(0.5);
                let raw_ret = (eq / prev_eq) - 1.0;
                if raw_ret.is_finite() {
                    returns.push(raw_ret / gap_bars.sqrt());
                }
            }
        }
        prev = Some((ts, eq));
    }
    compute_portfolio_ewma_vol(&returns, bar_hours, span_days)
}

/// Aggregates rolling daily per-sleeve returns (`[S1, S2, S3, S4]`) from recently closed positions.
pub fn compute_sleeve_rolling_performance_from_closed(
    closed_positions: &[PositionRecord],
    carry_position_ids: &HashSet<i64>,
    now: i64,
    lookback_days: u32,
    equity_scale_usdc: f64,
) -> Option<SleeveRollingPerformance> {
    if closed_positions.is_empty() || lookback_days == 0 {
        return None;
    }
    let denom = if equity_scale_usdc.is_finite() && equity_scale_usdc > 100.0 {
        equity_scale_usdc
    } else {
        10_000.0
    };
    let cutoff_ms = now.saturating_sub((lookback_days as i64) * 86_400_000);
    let mut daily_maps: [BTreeMap<i64, f64>; 4] = [
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
    ];

    for pos in closed_positions {
        let Some(closed_ms) = pos.closed_at_ms else {
            continue;
        };
        if closed_ms < cutoff_ms || !pos.realized_pnl_usdc.is_finite() {
            continue;
        }
        if pos.exit_reason.as_deref() == Some("SCALE_IN_MERGED") {
            continue;
        }
        let day_bucket = closed_ms.div_euclid(86_400_000);
        let ret = pos.realized_pnl_usdc / denom;
        if !ret.is_finite() {
            continue;
        }
        if carry_position_ids.contains(&pos.id) {
            *daily_maps[3].entry(day_bucket).or_insert(0.0) += ret;
            continue;
        }
        let w1 = pos.s1_weight_contrib.abs();
        let w2 = pos.s2_weight_contrib.abs();
        let w3 = pos.s3_weight_contrib.abs();
        let sum_w = w1 + w2 + w3;
        if sum_w <= 1e-9 {
            continue;
        }
        if w1 > 1e-9 {
            *daily_maps[0].entry(day_bucket).or_insert(0.0) += ret * (w1 / sum_w);
        }
        if w2 > 1e-9 {
            *daily_maps[1].entry(day_bucket).or_insert(0.0) += ret * (w2 / sum_w);
        }
        if w3 > 1e-9 {
            *daily_maps[2].entry(day_bucket).or_insert(0.0) += ret * (w3 / sum_w);
        }
    }

    let s1: Vec<f64> = daily_maps[0].values().copied().collect();
    let s2: Vec<f64> = daily_maps[1].values().copied().collect();
    let s3: Vec<f64> = daily_maps[2].values().copied().collect();
    let s4: Vec<f64> = daily_maps[3].values().copied().collect();
    let perf = SleeveRollingPerformance::from_daily_returns([&s1, &s2, &s3, &s4], lookback_days);
    if perf.observations.iter().any(|&obs| obs >= 2) {
        Some(perf)
    } else {
        None
    }
}

/// Identifies the weakest sleeve index (`0=S1, 1=S2, 2=S3, 3=S4`) by rolling Sharpe ratio.
/// Prefers sleeves with `>= 2` daily observations; returns `None` when no sleeve has performance history.
pub fn identify_weakest_sleeve(perf: Option<&SleeveRollingPerformance>) -> Option<usize> {
    let p = perf?;
    let mut best_idx: Option<usize> = None;
    let mut worst_sharpe = f64::INFINITY;
    for i in 0..4 {
        if p.observations[i] >= 2 && p.sharpe[i].is_finite() && p.sharpe[i] < worst_sharpe {
            worst_sharpe = p.sharpe[i];
            best_idx = Some(i);
        }
    }
    best_idx
}

/// Returns the dominant sleeve index (`0=S1, 1=S2, 2=S3, 3=S4`) for a signal candidate.
pub fn dominant_sleeve_index(sig: &SleeveSignalInput) -> usize {
    if sig.event_trigger.as_deref() == Some(TRIGGER_CARRY_PAIR) {
        return 3;
    }
    let weights = [
        sig.w_s1_carry_mom.abs(),
        sig.w_s2_trend_breakout.abs(),
        sig.w_s3_event_reversion.abs(),
    ];
    let mut best_idx = 0usize;
    let mut best_val = weights[0];
    for (idx, &val) in weights.iter().enumerate().skip(1) {
        if val > best_val {
            best_val = val;
            best_idx = idx;
        }
    }
    best_idx
}

/// Applies the graduated drawdown tier multiplier and Tier-2 weakest-sleeve freeze onto `AllocatorConfig`.
pub fn apply_graduated_drawdown_to_allocator_config(
    alloc_cfg: &mut AllocatorConfig,
    tier: DrawdownTier,
    weakest_sleeve: Option<usize>,
) {
    let mult = tier.gross_multiplier();
    if mult < 1.0 {
        let orig_max_gross = alloc_cfg.max_gross_leverage_x;
        let orig_max_single = alloc_cfg.max_single_asset_weight;
        if alloc_cfg.tradfi_sleeve.enabled && !tier.halts_new_entries() {
            alloc_cfg.max_gross_leverage_x = ((orig_max_gross * mult)
                + alloc_cfg.tradfi_sleeve.budget)
                .min(orig_max_gross)
                .max(0.0);
            alloc_cfg.max_single_asset_weight = (orig_max_single * mult)
                .max(
                    alloc_cfg
                        .tradfi_sleeve
                        .max_single_weight
                        .min(orig_max_single),
                )
                .max(0.0);
        } else {
            alloc_cfg.max_gross_leverage_x = (orig_max_gross * mult).max(0.0);
            alloc_cfg.max_single_asset_weight = (orig_max_single * mult).max(0.0);
        }
    }
    if tier.halts_new_entries() {
        alloc_cfg.enable_dynamic_sleeve_allocation = false;
        alloc_cfg.s1_carry_mom_budget = 0.0;
        alloc_cfg.s2_trend_breakout_budget = 0.0;
        alloc_cfg.s3_event_reversion_budget = 0.0;
        alloc_cfg.carry_sleeve.budget = 0.0;
        alloc_cfg.carry_sleeve.enabled = false;
        alloc_cfg.tradfi_sleeve.budget = 0.0;
        alloc_cfg.tradfi_sleeve.enabled = false;
    } else if tier.freeze_weakest_sleeve() {
        if let Some(idx) = weakest_sleeve {
            alloc_cfg.enable_dynamic_sleeve_allocation = false;
            match idx {
                0 => alloc_cfg.s1_carry_mom_budget = 0.0,
                1 => alloc_cfg.s2_trend_breakout_budget = 0.0,
                2 => alloc_cfg.s3_event_reversion_budget = 0.0,
                3 => {
                    alloc_cfg.carry_sleeve.budget = 0.0;
                    alloc_cfg.carry_sleeve.enabled = false;
                }
                _ => {}
            }
        }
    }
}

/// Returns `true` when live equity falls below `min_buffer_mult * maint_margin_usdc` (default `3.0x`).
pub fn is_maintenance_margin_buffer_breached(
    live_equity_usdc: f64,
    maint_margin_usdc: f64,
    min_buffer_mult: f64,
) -> bool {
    let mult = if min_buffer_mult.is_finite() {
        min_buffer_mult.clamp(1.5, 10.0)
    } else {
        3.0
    };
    live_equity_usdc.is_finite()
        && maint_margin_usdc.is_finite()
        && live_equity_usdc > 0.0
        && maint_margin_usdc > 0.0
        && live_equity_usdc < mult * maint_margin_usdc
}

/// Sorts eligible holdings descending by estimated Hyperliquid maintenance margin
/// (`committed_notional_usdc / (2 * max_leverage)`), breaking ties by committed notional descending.
pub fn sort_holdings_for_liq_buffer_deleverage(
    eligible_held: &mut [HeldAssetView],
    max_leverage_by_asset: &HashMap<i64, f64>,
) {
    let est_mm = |h: &HeldAssetView| -> f64 {
        let max_lev = max_leverage_by_asset
            .get(&h.asset_id)
            .copied()
            .filter(|v| v.is_finite() && *v >= 1.0)
            .unwrap_or(10.0);
        h.committed_notional_usdc.max(0.0) / (2.0 * max_lev)
    };
    eligible_held.sort_by(|a, b| {
        est_mm(b).total_cmp(&est_mm(a)).then_with(|| {
            b.committed_notional_usdc
                .total_cmp(&a.committed_notional_usdc)
        })
    });
}

/// Evaluates empirical 30-day portfolio covariance volatility on a candidate entry.
///
/// - Approves full `(candidate_qty, candidate_notional)` if resulting portfolio sigma is within
///   `risk.limits.max_portfolio_sigma_pct`, or if the candidate strictly reduces existing sigma (hedge).
/// - Scales down the candidate using `covariance_scale_factor` / exact quadratic ceiling when breached.
/// - Returns `Err` when the existing portfolio is already at/above the sigma ceiling or scaling
///   reduces the order below `risk.limits.min_order_notional_usdc`.
#[allow(clippy::too_many_arguments)]
pub fn apply_covariance_sigma_gate<B: AsRef<[OhlcvBar]>>(
    risk: &RiskEngine,
    sizing_equity: f64,
    active_signed_exposures: &HashMap<i64, f64>,
    candidate_asset_id: i64,
    candidate_side: OrderSide,
    candidate_qty: f64,
    candidate_limit_px: f64,
    lot_step_size: f64,
    sz_decimals: u32,
    bars_by_asset: &HashMap<i64, B>,
) -> std::result::Result<(f64, f64), String> {
    if !sizing_equity.is_finite()
        || sizing_equity <= 0.0
        || !candidate_qty.is_finite()
        || candidate_qty <= 0.0
        || !candidate_limit_px.is_finite()
        || candidate_limit_px <= 0.0
    {
        return Err("INVALID_COVARIANCE_INPUTS".to_string());
    }
    let mut id_set: HashSet<i64> = active_signed_exposures.keys().copied().collect();
    id_set.insert(candidate_asset_id);
    let mut asset_ids: Vec<i64> = id_set.into_iter().collect();
    asset_ids.sort_unstable();
    let cand_idx = asset_ids
        .iter()
        .position(|&id| id == candidate_asset_id)
        .ok_or_else(|| "CANDIDATE_ID_MISSING".to_string())?;

    let cov = compute_covariance_matrix_30d(
        bars_by_asset,
        &asset_ids,
        risk.limits.portfolio_risk_correlation,
    );
    let base_exposures: Vec<f64> = asset_ids
        .iter()
        .map(|id| {
            let v = active_signed_exposures.get(id).copied().unwrap_or(0.0);
            if v.is_finite() {
                v
            } else {
                0.0
            }
        })
        .collect();
    let cand_notional = candidate_qty * candidate_limit_px;
    let mut proposed = base_exposures.clone();
    proposed[cand_idx] += cand_notional * candidate_side.sign();

    if risk
        .check_portfolio_covariance_sigma(sizing_equity, &proposed, &cov)
        .is_ok()
    {
        return Ok((candidate_qty, round_dp(cand_notional, 4)));
    }

    let current_sigma = risk.compute_portfolio_sigma(sizing_equity, &base_exposures, &cov);
    let proposed_sigma = risk.compute_portfolio_sigma(sizing_equity, &proposed, &cov);
    if proposed_sigma + 1e-9 < current_sigma {
        return Ok((candidate_qty, round_dp(cand_notional, 4)));
    }

    let max_sigma = if risk.limits.max_portfolio_sigma_pct.is_finite()
        && risk.limits.max_portfolio_sigma_pct > 0.0
    {
        risk.limits.max_portfolio_sigma_pct
    } else {
        0.55
    };
    if current_sigma >= max_sigma - 1e-9 {
        return Err(format!(
            "COVARIANCE_SIGMA_AT_CEILING: current={current_sigma:.4} >= max={max_sigma:.4}"
        ));
    }

    let mut scale = risk.covariance_scale_factor(proposed_sigma);
    let w_cand = (cand_notional * candidate_side.sign()) / sizing_equity;
    let a = w_cand * w_cand * cov[cand_idx][cand_idx];
    let mut b = 0.0;
    for (j, &e_j) in base_exposures.iter().enumerate() {
        b += 2.0 * w_cand * (e_j / sizing_equity) * cov[cand_idx][j];
    }
    let c = current_sigma * current_sigma - max_sigma * max_sigma;
    if a.is_finite() && a > 1e-18 && b.is_finite() && c.is_finite() && c < 0.0 {
        let disc = (b * b - 4.0 * a * c).max(0.0);
        let exact_t = ((-b + disc.sqrt()) / (2.0 * a)).clamp(0.0, 1.0);
        if exact_t.is_finite() {
            scale = scale.min(exact_t);
        }
    }

    let scaled_qty = snap_to_lot(candidate_qty * scale, lot_step_size, sz_decimals, true);
    let scaled_notional = round_dp(scaled_qty * candidate_limit_px, 4);
    if scaled_qty <= 0.0 || scaled_notional < risk.limits.min_order_notional_usdc {
        return Err(format!(
            "COVARIANCE_SIGMA_SCALED_BELOW_MIN: proposed_sigma={proposed_sigma:.4}, scale={scale:.4}, notional={scaled_notional:.2}"
        ));
    }

    let mut scaled_exposures = base_exposures;
    scaled_exposures[cand_idx] += scaled_notional * candidate_side.sign();
    risk.check_portfolio_covariance_sigma(sizing_equity, &scaled_exposures, &cov)
        .map_err(|e| e.to_string())?;
    Ok((scaled_qty, scaled_notional))
}

/// Returns `true` when a live entry qualifies for laddered passive ALO scale-order routing.
pub fn should_route_scale_order_entry(
    enable_scale_order_entries: bool,
    is_high_urgency_entry: bool,
    is_chop_sig: bool,
    is_carry_sig: bool,
    w_s2_trend_breakout: f64,
    target_notional_usdc: f64,
    min_order_notional_usdc: f64,
) -> bool {
    enable_scale_order_entries
        && !is_high_urgency_entry
        && !is_chop_sig
        && !is_carry_sig
        && w_s2_trend_breakout.is_finite()
        && w_s2_trend_breakout.abs() > 1e-6
        && target_notional_usdc.is_finite()
        && min_order_notional_usdc.is_finite()
        && target_notional_usdc >= 2.0 * min_order_notional_usdc.max(10.0)
}

fn resolve_carry_pair_group_id(
    asset_id: i64,
    side: OrderSide,
    partner_id_opt: Option<i64>,
    all_held: &[HeldAssetView],
    all_ordered: &[OrderedAssetView],
    carry_pids: &HashSet<i64>,
    now_ms: i64,
) -> String {
    let partner_group = partner_id_opt.and_then(|partner_id| {
        all_held
            .iter()
            .filter(|h| {
                h.asset_id == partner_id
                    && carry_pids.contains(&h.position_id)
                    && OrderSide::parse(&h.side).is_ok_and(|s| s != side)
            })
            .map(|h| h.client_order_id.as_str())
            .chain(
                all_ordered
                    .iter()
                    .filter(|o| {
                        o.asset_id == partner_id
                            && carry_pids.contains(&o.position_id)
                            && OrderSide::parse(&o.side).is_ok_and(|s| s != side)
                    })
                    .map(|o| o.client_order_id.as_str()),
            )
            .find_map(extract_carry_pair_group_id)
    });
    if let Some(group) = partner_group {
        return group.to_string();
    }
    if let Some(partner_id) = partner_id_opt {
        let (lo, hi) = if asset_id <= partner_id {
            (asset_id, partner_id)
        } else {
            (partner_id, asset_id)
        };
        return format!("{lo}x{hi}-{}", now_ms / 1000);
    }

    let mut counts_by_group: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    for h in all_held
        .iter()
        .filter(|h| carry_pids.contains(&h.position_id))
    {
        if let (Some(g), Ok(s)) = (
            extract_carry_pair_group_id(&h.client_order_id),
            OrderSide::parse(&h.side),
        ) {
            let e = counts_by_group.entry(g).or_default();
            match s {
                OrderSide::Long => e.0 += 1,
                OrderSide::Short => e.1 += 1,
            }
        }
    }
    for o in all_ordered
        .iter()
        .filter(|o| carry_pids.contains(&o.position_id))
    {
        if let (Some(g), Ok(s)) = (
            extract_carry_pair_group_id(&o.client_order_id),
            OrderSide::parse(&o.side),
        ) {
            let e = counts_by_group.entry(g).or_default();
            match s {
                OrderSide::Long => e.0 += 1,
                OrderSide::Short => e.1 += 1,
            }
        }
    }
    if let Some((group, _)) = counts_by_group.into_iter().find(|&(_, (l, s))| match side {
        OrderSide::Long => l == 0 && s == 1,
        OrderSide::Short => s == 0 && l == 1,
    }) {
        return group.to_string();
    }

    format!("{asset_id}x0-{}", now_ms / 1000)
}

/// Returns `true` when a live entry should route through Hyperliquid's native `twapOrder` L1 endpoint
/// instead of standard single-shot `OrderChaser` passive/IOC execution.
#[allow(clippy::too_many_arguments)]
pub fn should_route_twap_entry(
    enable_twap_execution: bool,
    should_use_twap: bool,
    target_notional_usdc: f64,
    twap_min_notional_usdc: f64,
    entry_urgency: EntryUrgency,
    is_high_urgency_entry: bool,
    is_chop_sig: bool,
    is_carry_sig: bool,
    has_private_key: bool,
) -> bool {
    if !enable_twap_execution
        || !should_use_twap
        || is_high_urgency_entry
        || is_chop_sig
        || is_carry_sig
        || !has_private_key
        || !target_notional_usdc.is_finite()
        || target_notional_usdc <= 0.0
    {
        return false;
    }
    let min_notional = if twap_min_notional_usdc.is_finite() {
        twap_min_notional_usdc.max(100.0)
    } else {
        50_000.0
    };
    target_notional_usdc + 1e-9 >= min_notional
        || (target_notional_usdc + 1e-9 >= 2_500.0 && entry_urgency != EntryUrgency::MakerOnly)
}

/// Report returned by [`ExecutionEngine::run_cutover_reconciliation`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CutoverFullReport {
    pub market_scan: MarketScanReport,
    pub reconcile: CutoverReconcileReport,
    pub signals_evaluated: usize,
    pub snapshot: PortfolioSnapshot,
    pub alert_status: String,
}

/// Summary of rebalance orders placed or positions closed during a signal rebalance pass.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RebalanceExecutionReport {
    pub working_orders_placed: usize,
    pub positions_closed: usize,
    pub placed_position_ids: Vec<i64>,
    pub closed_position_ids: Vec<i64>,
    pub cooldown_blocked_count: usize,
    pub cooldown_blocked_symbols: Vec<String>,
}

/// Combined telemetry report from a single end-to-end execution cycle (`run_single_cycle`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionCycleReport {
    pub cycle_at_ms: i64,
    pub market_scan: MarketScanReport,
    pub priority_tick: PriorityTickReport,
    pub signals_evaluated: usize,
    pub rebalance: RebalanceExecutionReport,
    pub snapshot: PortfolioSnapshot,
}

/// Result of a manual position close or working order cancellation (`POST /api/v1/positions/close`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManualCloseReport {
    pub position_id: i64,
    pub asset_id: i64,
    pub symbol: String,
    pub previous_status: String,
    pub final_status: String,
    pub exit_price: Option<f64>,
    pub realized_pnl_usdc: f64,
    pub released_reserved_usdc: f64,
    pub cooldown_inserted_sec: i64,
    pub reason: String,
}

/// Request to transition the platform between graduated `TradingRunMode` states.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunModeTransitionRequest {
    pub mode: TradingRunMode,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub flatten_open_positions: bool,
    #[serde(default)]
    pub cooldown_seconds: Option<i64>,
}

/// Result returned after persisting and enforcing a `TradingRunMode` transition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunModeTransitionReport {
    pub previous_mode: String,
    pub effective_mode: String,
    pub requested_mode: String,
    pub fallback_to_halted: bool,
    pub working_orders_cancelled: usize,
    pub open_positions_closed: usize,
    pub remaining_open_positions: usize,
    pub remaining_working_orders: usize,
    pub realized_pnl_usdc: f64,
    pub cooldown_applied_sec: i64,
    pub reason: String,
    pub updated_at_ms: i64,
}

struct OpenPositionCloseOutcome {
    exit_px: f64,
    closed_qty: f64,
    fee_usdc: f64,
    close_eoid_opt: Option<String>,
    exchange_close_unfilled: bool,
}

fn weakest_sleeve_label(idx_opt: Option<usize>) -> Option<String> {
    match idx_opt {
        Some(0) => Some("S1 Carry".to_string()),
        Some(1) => Some("S2 Trend".to_string()),
        Some(2) => Some("S3 Event".to_string()),
        Some(3) => Some("S4 Carry Pairs".to_string()),
        _ => None,
    }
}

pub(crate) fn evaluate_drawdown_tier_transition_alert(
    prev_tier: DrawdownTier,
    next_tier: DrawdownTier,
    uncapped_eq: f64,
    next_wm: f64,
    weakest_sleeve_idx: Option<usize>,
    cfg: &ConfigMap,
    timestamp_ms: i64,
) -> Option<(&'static str, DrawdownTierAlert, String)> {
    if prev_tier == next_tier {
        return None;
    }
    let drawdown_pct = if next_wm.is_finite() && next_wm > 0.0 && uncapped_eq.is_finite() {
        (((next_wm - uncapped_eq) / next_wm) * 100.0).max(0.0)
    } else {
        0.0
    };
    let frozen_sleeve = if next_tier.freeze_weakest_sleeve() {
        weakest_sleeve_label(weakest_sleeve_idx)
    } else {
        None
    };
    let severity = match next_tier {
        DrawdownTier::Normal => "INFO",
        DrawdownTier::Tier1HalfGross | DrawdownTier::Tier2QuarterGrossFreezeWeakest => "WARNING",
        DrawdownTier::Tier3Halted => "CRITICAL",
    };
    let alert = DrawdownTierAlert {
        previous_tier: prev_tier.as_str().to_string(),
        new_tier: next_tier.as_str().to_string(),
        gross_multiplier: next_tier.gross_multiplier(),
        uncapped_equity_usdc: uncapped_eq,
        high_watermark_usdc: next_wm,
        drawdown_pct,
        frozen_sleeve,
        timestamp_ms,
        ctx: Some(AlertContext::from_config(cfg)),
    };
    let html = format_drawdown_tier_alert_html(&alert);
    Some((severity, alert, html))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_s5_dd_brake_transition_alert(
    prev_halted: &mut bool,
    halted: bool,
    s5_total_pnl_usdc: f64,
    high_watermark_usdc: f64,
    max_drawdown_pct: f64,
    effective_equity_usdc: f64,
    cooldown_until_ms: Option<i64>,
    cfg: &ConfigMap,
    timestamp_ms: i64,
) -> Option<(&'static str, S5DrawdownBrakeAlert, String)> {
    if *prev_halted == halted {
        return None;
    }
    *prev_halted = halted;
    let drawdown_usdc = if high_watermark_usdc.is_finite() && s5_total_pnl_usdc.is_finite() {
        (high_watermark_usdc - s5_total_pnl_usdc).max(0.0)
    } else {
        0.0
    };
    let drawdown_pct_of_equity = if effective_equity_usdc.is_finite() && effective_equity_usdc > 0.0
    {
        (drawdown_usdc / effective_equity_usdc) * 100.0
    } else {
        0.0
    };
    let alert = S5DrawdownBrakeAlert {
        tripped: halted,
        s5_total_pnl_usdc,
        high_watermark_usdc,
        drawdown_usdc,
        drawdown_pct_of_equity,
        max_drawdown_pct: max_drawdown_pct * 100.0,
        effective_equity_usdc,
        cooldown_until_ms,
        timestamp_ms,
        ctx: Some(AlertContext::from_config(cfg)),
    };
    let severity = if halted { "WARNING" } else { "INFO" };
    let html = format_s5_dd_brake_alert_html(&alert);
    Some((severity, alert, html))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_daily_dd_halt_transition_alert(
    prev_halted: &mut bool,
    tripped: bool,
    drawdown_pct: f64,
    max_daily_drawdown_pct: f64,
    peak_24h_equity_usdc: f64,
    latest_equity_usdc: f64,
    basis: &str,
    cfg: &ConfigMap,
    timestamp_ms: i64,
) -> Option<(&'static str, DailyDrawdownHaltAlert, String)> {
    if *prev_halted == tripped {
        return None;
    }
    *prev_halted = tripped;
    let alert = DailyDrawdownHaltAlert {
        recovered: !tripped,
        drawdown_pct,
        max_daily_drawdown_pct,
        peak_24h_equity_usdc,
        latest_equity_usdc,
        basis: basis.to_string(),
        timestamp_ms,
        ctx: Some(AlertContext::from_config(cfg)),
    };
    let severity = if tripped { "CRITICAL" } else { "INFO" };
    let html = format_daily_drawdown_halt_alert_html(&alert);
    Some((severity, alert, html))
}

/// Primary Aegis Quant v2.0 Execution Engine.
#[derive(Clone)]
pub struct ExecutionEngine {
    pub db: DatabaseManager,
    pub http: HyperliquidHttpClient,
    pub watcher: MarketWatcher,
    pub chaser: OrderChaser,
    pub priority_monitor: PriorityMonitor,
    pub reconciler: CutoverReconciler,
    pub aux_sync: AuxiliarySyncWorker,
    pub alerts: AlertEngine,
    pub ws_cache: Arc<WsStateCache>,
    pub illiquid_close_backoff_ms: Arc<Mutex<HashMap<i64, i64>>>,
    pub in_flight_position_ops: Arc<Mutex<HashSet<i64>>>,
    pub in_flight_entry_assets: Arc<Mutex<HashSet<i64>>>,
    deleverage_confirm_state: Arc<Mutex<DeleverageConfirmState>>,
    signal_engine: Arc<Mutex<SignalEngine>>,
    drawdown_tier: Arc<Mutex<DrawdownTier>>,
    s5_dd_state: Arc<Mutex<(f64, Option<i64>)>>,
    s5_dd_halted_prev: Arc<Mutex<bool>>,
    daily_dd_halted_prev: Arc<Mutex<bool>>,
    weakest_sleeve_idx: Arc<Mutex<Option<usize>>>,
    alert_wakeup_tx: Option<SyncSender<usize>>,
    ws_sub_tx: Arc<tokio::sync::watch::Sender<WsSubscriptionSet>>,
}

impl ExecutionEngine {
    pub fn new(db: DatabaseManager) -> Self {
        Self::with_timeout(db, 8)
    }

    pub fn with_timeout(db: DatabaseManager, timeout_sec: u64) -> Self {
        let ws_cache = Arc::new(WsStateCache::new());
        let (ws_sub_tx_raw, _ws_sub_rx) = tokio::sync::watch::channel(WsSubscriptionSet::default());
        let ws_sub_tx = Arc::new(ws_sub_tx_raw);

        let http = HyperliquidHttpClient::new(timeout_sec).with_ws_cache(Arc::clone(&ws_cache));
        let alerts = AlertEngine::new(db.clone());
        let watcher = MarketWatcher::new(db.clone(), http.clone())
            .with_ws_cache(Arc::clone(&ws_cache))
            .with_ws_subscriptions(Arc::clone(&ws_sub_tx));
        let in_flight_position_ops = Arc::new(Mutex::new(HashSet::new()));
        let in_flight_entry_assets = Arc::new(Mutex::new(HashSet::new()));

        let (alert_wakeup_tx, chaser, priority_monitor) = if !db.is_ephemeral_test_db() {
            let (tx, _worker) = AlertDispatchWorker::spawn(alerts.clone());
            let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone())
                .with_alert_wakeup(tx.clone())
                .with_ws_cache(Arc::clone(&ws_cache));
            let priority_monitor =
                PriorityMonitor::new(db.clone(), http.clone(), chaser.clone(), alerts.clone())
                    .with_alert_wakeup(tx.clone())
                    .with_ws_cache(Arc::clone(&ws_cache));
            (Some(tx), chaser, priority_monitor)
        } else {
            let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone())
                .with_ws_cache(Arc::clone(&ws_cache));
            let priority_monitor =
                PriorityMonitor::new(db.clone(), http.clone(), chaser.clone(), alerts.clone())
                    .with_ws_cache(Arc::clone(&ws_cache));
            (None, chaser, priority_monitor)
        };

        let reconciler = CutoverReconciler::new(db.clone(), http.clone())
            .with_in_flight_position_ops(Arc::clone(&in_flight_position_ops))
            .with_ws_cache(Arc::clone(&ws_cache));
        let aux_sync =
            AuxiliarySyncWorker::new(db.clone(), http.clone()).with_ws_cache(Arc::clone(&ws_cache));

        Self {
            db,
            http,
            watcher,
            chaser,
            priority_monitor,
            reconciler,
            aux_sync,
            alerts,
            ws_cache,
            illiquid_close_backoff_ms: Arc::new(Mutex::new(HashMap::new())),
            in_flight_position_ops,
            in_flight_entry_assets,
            deleverage_confirm_state: Arc::new(Mutex::new(DeleverageConfirmState::default())),
            signal_engine: Arc::new(Mutex::new(SignalEngine::default())),
            drawdown_tier: Arc::new(Mutex::new(DrawdownTier::Normal)),
            s5_dd_state: Arc::new(Mutex::new((0.0, None))),
            s5_dd_halted_prev: Arc::new(Mutex::new(false)),
            daily_dd_halted_prev: Arc::new(Mutex::new(false)),
            weakest_sleeve_idx: Arc::new(Mutex::new(None)),
            alert_wakeup_tx,
            ws_sub_tx,
        }
    }

    /// Evaluates the graduated drawdown state machine against `uncapped_eq`, updating
    /// `self.drawdown_tier` and persisting `drawdown_high_watermark_usdc` in `system_config`
    /// whenever the high-watermark advances. Emits `DRAWDOWN_TIER_CHANGED` strictly on state transition.
    fn sync_graduated_drawdown_state(
        &self,
        cfg: &ConfigMap,
        uncapped_eq: f64,
    ) -> (DrawdownTier, f64) {
        let stored_wm = cfg.get_f64("drawdown_high_watermark_usdc", 0.0);
        let tier1_pct = cfg.get_f64("drawdown_tier1_pct", 0.05).clamp(0.01, 0.50);
        let tier2_pct = cfg.get_f64("drawdown_tier2_pct", 0.10).clamp(0.02, 0.75);
        let tier3_pct = cfg
            .get_f64("max_daily_drawdown_pct", 0.15)
            .clamp(0.01, 0.90);
        let (prev_tier, next_tier, next_wm) = {
            let mut tier_guard = self.drawdown_tier.lock();
            let prev = *tier_guard;
            let (next, wm) = evaluate_graduated_drawdown(
                uncapped_eq,
                stored_wm,
                prev,
                tier1_pct,
                tier2_pct,
                tier3_pct,
            );
            *tier_guard = next;
            (prev, next, wm)
        };
        if next_wm.is_finite() && next_wm > 0.0 && (next_wm - stored_wm).abs() > 1e-4 {
            let _ = self.db.set_config_value(
                "drawdown_high_watermark_usdc",
                &format!("{next_wm:.4}"),
                None,
            );
        }
        if prev_tier != next_tier && is_alert_event_enabled(cfg, "DRAWDOWN_TIER_CHANGED") {
            let weakest = *self.weakest_sleeve_idx.lock();
            if let Some((severity, alert, html)) = evaluate_drawdown_tier_transition_alert(
                prev_tier,
                next_tier,
                uncapped_eq,
                next_wm,
                weakest,
                cfg,
                now_ms(),
            ) {
                let payload = serde_json::to_value(&alert).ok();
                self.enqueue_non_blocking_alert(
                    "DRAWDOWN_TIER_CHANGED",
                    severity,
                    &html,
                    payload.as_ref(),
                );
            }
        }
        (next_tier, next_wm)
    }

    #[allow(clippy::too_many_arguments)]
    fn sync_s5_dd_brake_alert(
        &self,
        cfg: &ConfigMap,
        halted: bool,
        s5_total_pnl_usdc: f64,
        high_watermark_usdc: f64,
        max_drawdown_pct: f64,
        effective_equity_usdc: f64,
        cooldown_until_ms: Option<i64>,
        timestamp_ms: i64,
    ) -> bool {
        let transition_opt = {
            let mut prev_guard = self.s5_dd_halted_prev.lock();
            evaluate_s5_dd_brake_transition_alert(
                &mut prev_guard,
                halted,
                s5_total_pnl_usdc,
                high_watermark_usdc,
                max_drawdown_pct,
                effective_equity_usdc,
                cooldown_until_ms,
                cfg,
                timestamp_ms,
            )
        };
        if let Some((severity, alert, html)) = transition_opt {
            if is_alert_event_enabled(cfg, "S5_DD_BRAKE") {
                let payload = serde_json::to_value(&alert).ok();
                self.enqueue_non_blocking_alert("S5_DD_BRAKE", severity, &html, payload.as_ref());
            }
            true
        } else {
            false
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn sync_daily_drawdown_halt_alert(
        &self,
        cfg: &ConfigMap,
        tripped: bool,
        drawdown_pct: f64,
        max_daily_drawdown_pct: f64,
        peak_24h_equity_usdc: f64,
        latest_equity_usdc: f64,
        basis: &str,
        timestamp_ms: i64,
    ) -> bool {
        let transition_opt = {
            let mut prev_guard = self.daily_dd_halted_prev.lock();
            evaluate_daily_dd_halt_transition_alert(
                &mut prev_guard,
                tripped,
                drawdown_pct,
                max_daily_drawdown_pct,
                peak_24h_equity_usdc,
                latest_equity_usdc,
                basis,
                cfg,
                timestamp_ms,
            )
        };
        if let Some((severity, alert, html)) = transition_opt {
            if is_alert_event_enabled(cfg, "DAILY_DRAWDOWN_HALT") {
                let payload = serde_json::to_value(&alert).ok();
                self.enqueue_non_blocking_alert(
                    "DAILY_DRAWDOWN_HALT",
                    severity,
                    &html,
                    payload.as_ref(),
                );
            }
            true
        } else {
            false
        }
    }

    /// Returns the currently tracked graduated drawdown tier.
    pub fn current_drawdown_tier(&self) -> DrawdownTier {
        *self.drawdown_tier.lock()
    }

    /// Returns whether the Sleeve 5 drawdown brake is currently tracked as halted.
    pub fn current_s5_dd_halted(&self) -> bool {
        *self.s5_dd_halted_prev.lock()
    }

    /// Returns whether the 24h daily drawdown breaker is currently tracked as halted.
    pub fn current_daily_dd_halted(&self) -> bool {
        *self.daily_dd_halted_prev.lock()
    }

    pub fn ws_cache(&self) -> &Arc<WsStateCache> {
        &self.ws_cache
    }

    pub fn ws_subscription_sender(&self) -> &Arc<tokio::sync::watch::Sender<WsSubscriptionSet>> {
        &self.ws_sub_tx
    }

    fn wake_alert_worker(&self, batch: usize) {
        if let Some(ref tx) = self.alert_wakeup_tx {
            let _ = tx.try_send(batch);
        }
    }

    fn enqueue_non_blocking_alert(
        &self,
        event_type: &str,
        severity: &str,
        html_message: &str,
        payload: Option<&Value>,
    ) -> &'static str {
        let status =
            match self
                .alerts
                .enqueue_html_alert(event_type, severity, html_message, payload)
            {
                Ok(_) => "ENQUEUED",
                Err(err) => {
                    tracing::warn!(
                        event_type = event_type,
                        error = %err,
                        "Failed to enqueue non-blocking HTML alert"
                    );
                    "ENQUEUE_FAILED"
                }
            };
        if !self.db.is_ephemeral_test_db() {
            self.wake_alert_worker(8);
        }
        status
    }

    fn is_illiquid_close_backed_off(&self, position_id: i64, now: i64) -> bool {
        self.illiquid_close_backoff_ms
            .lock()
            .get(&position_id)
            .is_some_and(|&ts| now.saturating_sub(ts) < 180_000)
    }

    fn cancel_coin_exchange_orders(
        &self,
        asset: &ExchangeAsset,
        wallet: &str,
        pk: &str,
        cfg: &ConfigMap,
        include_triggers: bool,
    ) {
        if wallet.trim().is_empty() {
            return;
        }
        let open_orders_opt = self
            .ws_cache
            .get_fresh_open_orders()
            .filter(|s| s.metadata_complete)
            .or_else(|| self.http.fetch_open_orders_with_metadata(wallet, cfg).ok());
        if let Some(snap) = open_orders_opt {
            let cancels: Vec<CancelWire> = if include_triggers {
                snap.orders
                    .iter()
                    .filter_map(|ord| {
                        let c = ord.get("coin").and_then(Value::as_str).unwrap_or("").trim();
                        if c.eq_ignore_ascii_case(&asset.coin) {
                            extract_hl_oid(ord).map(|o| CancelWire {
                                a: asset.asset_index,
                                o,
                            })
                        } else {
                            None
                        }
                    })
                    .collect()
            } else {
                collect_coin_non_trigger_cancels(&snap, asset, None)
            };
            if !cancels.is_empty() {
                let _ = self
                    .http
                    .cancel_orders_batch(cancels, pk, Some(&self.db), cfg);
            }
        }
    }

    /// Executes the full v2.0 cutover sequence strictly unlocked (`R14-H2`):
    /// 1. Discovers and seeds perpetual assets (`metaAndAssetCtxs`).
    /// 2. Seeds 1h/4h OHLCV candle series for core/event eligible assets.
    /// 3. Runs unlocked startup auxiliary sync (`extraAgents`, `userFees`, `userFunding` backfill).
    /// 4. Dynamically reconciles live Hyperliquid `clearinghouseState`, `openOrders`, and `userFillsByTime`.
    /// 5. Runs unlocked post-reconcile auxiliary views (`portfolio`, `vaultDetails`).
    /// 6. Computes multi-sleeve signals, records `PortfolioSnapshot`, and enqueues the Cutover alert non-blockingly.
    pub fn run_cutover_reconciliation(
        &self,
        close_legacy_positions: bool,
    ) -> Result<CutoverFullReport> {
        let cfg = self.db.load_config()?;
        let market_scan = self.watcher.run_3s_exchange_scan()?;
        let (fetch_4h, _) = required_4h_candle_limits(&cfg);
        let _ = self.watcher.refresh_bars_for_eligible_assets(
            35,
            fetch_4h,
            market_scan.live_exchange_connected,
            &cfg,
        );
        let _ = self.aux_sync.sync_startup_before_reconcile();

        let reconcile = self
            .reconciler
            .run_cutover_reconciliation(close_legacy_positions)?;
        self.close_or_cancel_reconciled_carry_peers(&reconcile.carry_peer_close_ids);
        let _ = self.aux_sync.sync_post_reconcile_views();

        let post_reconcile_cfg = self.db.load_config()?;
        let signal_out = self.evaluate_and_persist_signals(
            self.resolve_effective_base_equity_usdc(&post_reconcile_cfg),
        )?;
        let snapshot = self.record_portfolio_snapshot(None, Some(&signal_out))?;

        let mariadb_ver = self
            .db
            .server_version()
            .unwrap_or_else(|_| "13.0.2-MariaDB".to_string());
        let held_after = self.db.get_assets_held().unwrap_or_default();
        let exchange_assets = self.db.list_exchange_assets().unwrap_or_default();
        let tradfi_markets = exchange_assets
            .iter()
            .filter(|a| is_hip3_tradfi_coin(&a.coin) || is_hip3_tradfi_coin(&a.symbol))
            .count();
        let crypto_markets = exchange_assets.len().saturating_sub(tradfi_markets);
        let open_counts = count_partitioned_open_positions(&held_after);
        let crypto_cap = post_reconcile_cfg.get_usize("max_open_positions", 6).max(1);
        let tradfi_enabled = post_reconcile_cfg.get_bool("enable_hip3_xyz_tradfi", false);
        let tradfi_cap = (tradfi_enabled || open_counts.tradfi > 0).then(|| {
            post_reconcile_cfg
                .get_usize("tradfi_max_positions", 3)
                .max(1)
        });
        let cutover_alert = CutoverReconcileAlert {
            execution_mode: post_reconcile_cfg.execution_mode().as_str().to_string(),
            mariadb_version: mariadb_ver,
            risk_tier: post_reconcile_cfg.risk_tier(),
            leverage_multiplier: Some(post_reconcile_cfg.target_leverage_multiplier()),
            discovered_perps: market_scan.total_assets_upserted,
            cancelled_legacy_orders: reconcile.stale_orders_cancelled,
            closed_legacy_positions: reconcile.legacy_positions_closed
                + reconcile.legacy_positions_adopted,
            total_equity_usdc: snapshot.total_equity_usdc,
            available_cash_usdc: snapshot.available_cash_usdc,
            timestamp_ms: now_ms(),
            crypto_open: Some(open_counts.crypto),
            crypto_cap: Some(crypto_cap),
            tradfi_open: Some(open_counts.tradfi),
            tradfi_cap,
            crypto_markets: (!exchange_assets.is_empty()).then_some(crypto_markets),
            tradfi_markets: (!exchange_assets.is_empty()).then_some(tradfi_markets),
            drawdown_tier: Some(self.current_drawdown_tier().as_str().to_string()),
            ctx: Some(AlertContext::from_config(&post_reconcile_cfg)),
        };
        let html = format_cutover_reconcile_html(&cutover_alert);
        let payload = serde_json::to_value(&cutover_alert).ok();
        let alert_status = self
            .enqueue_non_blocking_alert("CUTOVER_RECONCILED", "INFO", &html, payload.as_ref())
            .to_string();

        Ok(CutoverFullReport {
            market_scan,
            reconcile,
            signals_evaluated: signal_out.signals.len(),
            snapshot,
            alert_status,
        })
    }

    /// Evaluates all alpha sleeves (`S1 Carry-Momentum`, `S2 Trend-Breakout`, `S3 Event-Reversion`,
    /// `S4 Delta-Neutral Carry`) with asymmetric [`HeldPositionContext`] and [`PortfolioCycleContext`]
    /// across `exchange_assets`, persists `sleeve_signals`, and returns [`SignalCycleOutput`]
    /// without holding `execution_lock()` over candle fetches.
    pub fn evaluate_and_persist_signals(&self, base_equity_usdc: f64) -> Result<SignalCycleOutput> {
        let (
            cfg,
            assets,
            held,
            ordered,
            cooldowns,
            chop_pids,
            carry_pids,
            recent_snapshots,
            recent_closed,
            recent_audits,
        ) = {
            let _exec_guard = acquire_execution_lock();
            (
                self.db.load_config()?,
                self.db.list_exchange_assets()?,
                self.db.get_assets_held()?,
                self.db.get_assets_ordered()?,
                self.db.get_assets_in_cooldown()?,
                self.db
                    .list_active_chop_position_ids(TRIGGER_CHOP_CARRY_RV_PAIR)
                    .unwrap_or_default(),
                self.db
                    .list_active_chop_position_ids(TRIGGER_CARRY_PAIR)
                    .unwrap_or_default(),
                self.db.list_portfolio_snapshots(1_000).unwrap_or_default(),
                self.db.list_closed_positions(500).unwrap_or_default(),
                self.db.list_recent_order_audits(500).unwrap_or_default(),
            )
        };

        let eq = base_equity_usdc.max(100.0);
        let held_contexts = build_held_position_contexts_with_triggers(
            &held,
            &ordered,
            eq,
            cfg.target_leverage_multiplier(),
            &chop_pids,
            &carry_pids,
        )?;

        let signal_tf = normalize_signal_timeframe(&cfg.get_str("signal_timeframe", "4h"));
        let is_1h_tf = signal_tf == "1h";
        let (fetch_4h, query_4h) = required_4h_candle_limits(&cfg);
        let query_limit = if is_1h_tf { 320 } else { query_4h };
        let fetch_limit = if is_1h_tf { 320 } else { fetch_4h };
        let use_live_candles = is_live_market_data_active(&self.db, &cfg);
        let warmup_now = now_ms();
        let mut bars_by_asset: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for asset in &assets {
            if !(asset.is_core_eligible || asset.is_event_eligible || asset.is_priority_watched) {
                continue;
            }
            let mut bars = self
                .db
                .get_ohlcv_bars(asset.id, &signal_tf, query_limit)
                .unwrap_or_default();
            let needs_extended_4h_warmup = !is_1h_tf
                && fetch_4h > 72
                && bars.len() < fetch_4h
                && (!use_live_candles
                    || self
                        .watcher
                        .is_candle_sync_due_for_asset(asset.id, &signal_tf, warmup_now));
            let needs_fetch = bars.len() < 16
                || (is_1h_tf && use_live_candles && bars.len() < 320)
                || needs_extended_4h_warmup;
            if needs_fetch && asset.mark_price > 0.0 {
                let bar_inputs = self.watcher.fetch_or_synthesize_bars(
                    asset,
                    &signal_tf,
                    fetch_limit,
                    use_live_candles,
                    &cfg,
                );
                if !bar_inputs.is_empty() {
                    let _ = self.db.upsert_ohlcv_bars(&bar_inputs);
                }
                if use_live_candles {
                    self.watcher
                        .mark_candle_synced(asset.id, &signal_tf, warmup_now);
                }
                let refreshed = self
                    .db
                    .get_ohlcv_bars(asset.id, &signal_tf, query_limit)
                    .unwrap_or_default();
                if !refreshed.is_empty() {
                    bars = refreshed;
                }
            }
            if bars.len() < 16 && !is_1h_tf {
                let fallback_1h = self
                    .db
                    .get_ohlcv_bars(asset.id, "1h", 96)
                    .unwrap_or_default();
                if fallback_1h.len() > bars.len() {
                    bars = fallback_1h;
                }
            }
            if !bars.is_empty() {
                bars_by_asset.insert(asset.id, bars);
            }
        }

        let cycle_now = now_ms();
        let tf_hours = (timeframe_to_ms(&signal_tf).unwrap_or(14_400_000) as f64) / 3_600_000.0;
        let realized_portfolio_vol =
            compute_realized_portfolio_vol_from_snapshots(&recent_snapshots, tf_hours, 30.0);
        let lookback_days = cfg
            .get_i64("dynamic_sleeve_lookback_days", 90)
            .clamp(14, 365) as u32;
        let mut historical_carry_pids = carry_pids.clone();
        for audit in &recent_audits {
            if audit.from_state == "NEW" && audit.reason == TRIGGER_CARRY_PAIR {
                historical_carry_pids.insert(audit.position_id);
            }
        }
        let sleeve_performance = compute_sleeve_rolling_performance_from_closed(
            &recent_closed,
            &historical_carry_pids,
            cycle_now,
            lookback_days,
            eq,
        );
        let weakest_sleeve = identify_weakest_sleeve(sleeve_performance.as_ref());
        *self.weakest_sleeve_idx.lock() = weakest_sleeve;

        let uncapped_eq = self
            .compute_ruin_halt_uncapped_equity(&cfg, &held)
            .unwrap_or(eq);
        let (dd_tier, _) = self.sync_graduated_drawdown_state(&cfg, uncapped_eq);

        let portfolio_ctx = PortfolioCycleContext {
            realized_portfolio_vol,
            sleeve_performance,
            venue_predicted_funding_by_asset: self
                .watcher
                .cached_predicted_fundings_by_asset(&assets),
            now_ms: Some(cycle_now),
            has_live_oracle_premium: true,
        };

        let output = {
            let mut sig_engine = self.signal_engine.lock();
            let mut alloc_cfg = AllocatorConfig::from_config_map(&cfg);
            apply_graduated_drawdown_to_allocator_config(&mut alloc_cfg, dd_tier, weakest_sleeve);
            sig_engine.config = alloc_cfg;
            for asset in &assets {
                if asset.open_interest_usdc.is_finite() && asset.open_interest_usdc > 0.0 {
                    sig_engine.record_open_interest(asset.id, cycle_now, asset.open_interest_usdc);
                }
            }
            sig_engine.evaluate_cycle_with_portfolio_context(
                &assets,
                &bars_by_asset,
                &held_contexts,
                &cooldowns,
                &portfolio_ctx,
            )
        };

        let active_asset_ids: HashSet<i64> = held
            .iter()
            .map(|h| h.asset_id)
            .chain(ordered.iter().map(|o| o.asset_id))
            .collect();
        let asset_by_id: HashMap<i64, &ExchangeAsset> = assets.iter().map(|a| (a.id, a)).collect();

        let mut signal_inputs: Vec<SignalUpsertInput> = Vec::with_capacity(output.signals.len());
        let mut prio_updates: Vec<(i64, bool)> = Vec::new();
        for sig in &output.signals {
            signal_inputs.push(SignalUpsertInput {
                asset_id: sig.asset_id,
                mark_price: sig.mark_price,
                day_volume_usdc: sig.day_volume_usdc,
                funding_rate_hourly: sig.funding_rate_hourly,
                annualized_vol: sig.annualized_vol,
                market_beta: sig.market_beta,
                s1_mom_score: sig.s1_mom_score,
                s1_carry_score: sig.s1_carry_score,
                s2_trend_alignment: sig.s2_trend_alignment,
                s2_vol_surge_ratio: sig.s2_vol_surge_ratio,
                s3_funding_zscore: sig.s3_funding_zscore,
                s3_flush_atr_mult: sig.s3_flush_atr_mult,
                w_s1_carry_mom: sig.w_s1_carry_mom,
                w_s2_trend_breakout: sig.w_s2_trend_breakout,
                w_s3_event_reversion: sig.w_s3_event_reversion,
                raw_combined_weight: sig.raw_combined_weight,
                target_weight: sig.target_weight,
                current_weight: sig.current_weight,
                delta_weight: sig.delta_weight,
                event_trigger: sig.event_trigger.clone(),
                rebalance_action: sig.rebalance_action.clone(),
            });

            if sig.event_trigger.is_some() {
                if !asset_by_id
                    .get(&sig.asset_id)
                    .is_some_and(|a| a.is_priority_watched)
                {
                    prio_updates.push((sig.asset_id, true));
                }
            } else if !active_asset_ids.contains(&sig.asset_id) {
                if let Some(a) = asset_by_id.get(&sig.asset_id) {
                    let day_chg = if a.prev_day_price > 0.0 {
                        ((a.mark_price - a.prev_day_price) / a.prev_day_price).abs()
                    } else {
                        0.0
                    };
                    if a.is_priority_watched
                        && a.funding_rate_hourly.abs() < 0.0004
                        && day_chg < 0.08
                    {
                        prio_updates.push((sig.asset_id, false));
                    }
                }
            }
        }

        {
            let _exec_guard = acquire_execution_lock();
            self.db.upsert_sleeve_signals_batch(&signal_inputs)?;
            let _ = self.db.set_assets_priority_watch_batch(&prio_updates);
        }

        Ok(output)
    }

    /// Resolves the live/testnet base equity override (`Some(usdc)`) if active, or `None` to use paper equity.
    pub fn resolve_live_base_equity_usdc(
        cfg: &aegis_core::ConfigMap,
        is_ephemeral_test_db: bool,
    ) -> Option<f64> {
        if !cfg.execution_mode().is_live_or_testnet() {
            return None;
        }
        let cap_eq = cfg.get_f64("risk_capital_cap_usdc", 0.0);
        if let Some(live_eq) = cfg.synced_live_equity_usdc() {
            return Some(if cap_eq >= 10.0 {
                live_eq.min(cap_eq)
            } else {
                live_eq
            });
        }
        let has_wallet = !cfg.get_str("wallet_address", "").trim().is_empty();
        if has_wallet && !is_ephemeral_test_db && cap_eq >= 10.0 {
            return Some(cap_eq);
        }
        None
    }

    /// Resolves the active base portfolio equity in USDC.
    pub fn resolve_effective_base_equity_usdc(&self, cfg: &aegis_core::ConfigMap) -> f64 {
        resolve_effective_base_equity_usdc_for_db(&self.db, cfg)
    }

    fn compute_ruin_halt_uncapped_equity(
        &self,
        cfg: &ConfigMap,
        held: &[HeldAssetView],
    ) -> Option<f64> {
        if cfg.execution_mode().is_live_or_testnet() {
            let live_eq = cfg.get_f64("live_exchange_equity_usdc", 0.0);
            let synced_at = cfg.get_i64("live_exchange_equity_synced_at_ms", 0);
            if synced_at > 0 || live_eq > 0.0 {
                return Some(live_eq.max(0.0));
            }
            if let Ok(snap) = self.db.get_latest_portfolio_snapshot() {
                if snap.uncapped_equity_usdc > 0.0 {
                    return Some(snap.uncapped_equity_usdc);
                }
                if snap.total_equity_usdc > 0.0 {
                    return Some(snap.total_equity_usdc);
                }
            }
            None
        } else {
            let seed_eq = cfg.get_f64("initial_paper_equity_usdc", 10_000.0);
            let closed_realized_pnl: f64 = self.db.sum_realized_pnl_usdc().unwrap_or(0.0);
            let open_unbooked_ff: f64 = self
                .db
                .sum_open_unbooked_fees_funding_usdc()
                .unwrap_or(0.0);
            let total_upnl: f64 = held
                .iter()
                .map(|h| {
                    if h.unrealized_pnl_usdc.is_finite() {
                        h.unrealized_pnl_usdc
                    } else {
                        0.0
                    }
                })
                .sum();
            Some(seed_eq + closed_realized_pnl + open_unbooked_ff + total_upnl)
        }
    }

    fn snapshot_cap_state(&self) -> Result<(ConfigMap, Vec<OrderedAssetView>, Vec<HeldAssetView>)> {
        let _exec_guard = acquire_execution_lock();
        Ok((
            self.db.load_config()?,
            self.db.get_assets_ordered()?,
            self.db.get_assets_held()?,
        ))
    }

    /// Enforces `max_open_positions` (default `6`) and the hard gross-leverage ceiling
    /// (`base_equity_usdc * min(target_leverage_multiplier, max_gross_leverage_x)`) over **ALL**
    /// open positions and working orders (`R14-H1`).
    /// - `WORKING` cancellations on eligible orders (`is_deleverage_eligible_order`) execute immediately.
    /// - `OPEN` liquidations (`AUTO_DELEVERAGE_RISK_CAP`) require `auto_deleverage_confirm_ticks` (`2`)
    ///   consecutive ticks within 30s, triggering an unlocked equity refresh on Tick 1 and verifying
    ///   `< 20s` equity freshness on Tick 2 (`P0-Risk`) with symmetric `1.03` tolerance (`R14-M11`).
    pub fn enforce_leverage_and_position_caps(&self) -> Result<Vec<ManualCloseReport>> {
        let (mut cfg, mut all_ordered, mut all_held) = self.snapshot_cap_state()?;
        let cap_epoch_ms = if cfg.execution_mode().is_live_or_testnet() {
            cfg.get_i64("risk_capital_cap_updated_at_ms", 0)
        } else {
            0
        };
        let mut closed_reports = Vec::new();

        // 0. v2.2 3x Maintenance-Margin Liquidation Buffer emergency protection
        let live_eq_for_mm = cfg.get_f64("live_exchange_equity_usdc", 0.0);
        let maint_margin_usdc = cfg.get_f64("live_exchange_maintenance_margin_usdc", 0.0);
        let min_mm_buffer_mult = cfg
            .get_f64("min_maintenance_margin_buffer_mult", 3.0)
            .clamp(1.5, 10.0);
        if is_maintenance_margin_buffer_breached(
            live_eq_for_mm,
            maint_margin_usdc,
            min_mm_buffer_mult,
        ) {
            let ratio = live_eq_for_mm / maint_margin_usdc.max(1e-9);
            let msg = format!(
                "CRITICAL: Live equity ${live_eq_for_mm:.2} below {min_mm_buffer_mult:.2}x maintenance margin ${maint_margin_usdc:.2} (buffer={ratio:.2}x); triggering AUTO_DELEVERAGE_LIQ_BUFFER"
            );
            tracing::error!(
                live_equity_usdc = live_eq_for_mm,
                maintenance_margin_usdc = maint_margin_usdc,
                min_buffer_mult = min_mm_buffer_mult,
                buffer_ratio_x = ratio,
                "{msg}"
            );
            let details = json!({
                "event": "AUTO_DELEVERAGE_LIQ_BUFFER",
                "live_equity_usdc": live_eq_for_mm,
                "maintenance_margin_usdc": maint_margin_usdc,
                "min_maintenance_margin_buffer_mult": min_mm_buffer_mult,
                "buffer_ratio_x": ratio,
            });
            let _ =
                self.db
                    .log_telemetry("CRITICAL", "execution.engine", &msg, Some(details.clone()));

            // Cancel eligible WORKING orders immediately so no new margin commits
            for o in all_ordered
                .iter()
                .filter(|o| is_deleverage_eligible_order(o, cap_epoch_ms))
            {
                if self.in_flight_position_ops.lock().contains(&o.position_id) {
                    continue;
                }
                if let Ok(rep) = self.close_or_cancel_position(
                    o.position_id,
                    "AUTO_DELEVERAGE_LIQ_BUFFER",
                    Some(900),
                ) {
                    if rep.final_status != "OPEN" && rep.final_status != "WORKING" {
                        closed_reports.push(rep);
                    }
                }
            }

            // Close highest-margin eligible OPEN holdings until buffer is restored
            let max_lev_by_asset: HashMap<i64, f64> = self
                .db
                .list_exchange_assets()
                .unwrap_or_default()
                .into_iter()
                .map(|a| (a.id, a.max_leverage))
                .collect();
            let total_committed_mm: f64 = all_held
                .iter()
                .map(|h| h.committed_notional_usdc.max(0.0))
                .sum();
            let mut liq_eligible: Vec<HeldAssetView> = all_held
                .iter()
                .filter(|h| is_deleverage_eligible_holding(h, cap_epoch_ms))
                .cloned()
                .collect();
            sort_holdings_for_liq_buffer_deleverage(&mut liq_eligible, &max_lev_by_asset);

            let check_ts = now_ms();
            let mut est_maint_margin = maint_margin_usdc;
            for h in &liq_eligible {
                if !is_maintenance_margin_buffer_breached(
                    live_eq_for_mm,
                    est_maint_margin,
                    min_mm_buffer_mult,
                ) {
                    break;
                }
                if self.is_illiquid_close_backed_off(h.position_id, check_ts)
                    || self.in_flight_position_ops.lock().contains(&h.position_id)
                {
                    continue;
                }
                if let Ok(rep) = self.close_or_cancel_position(
                    h.position_id,
                    "AUTO_DELEVERAGE_LIQ_BUFFER",
                    Some(900),
                ) {
                    if rep.final_status == "CLOSED" {
                        let mm_share = if total_committed_mm > 1e-6 {
                            maint_margin_usdc
                                * (h.committed_notional_usdc.max(0.0) / total_committed_mm)
                        } else {
                            est_maint_margin
                        };
                        est_maint_margin = (est_maint_margin - mm_share).max(0.0);
                        closed_reports.push(rep);
                    }
                }
            }

            if is_alert_event_enabled(&cfg, "AUTO_DELEVERAGE_LIQ_BUFFER") {
                let working_cancelled = closed_reports
                    .iter()
                    .filter(|r| r.final_status == "CANCELLED")
                    .count();
                let open_closed = closed_reports
                    .iter()
                    .filter(|r| r.final_status == "CLOSED")
                    .count();
                let affected_symbols: Vec<String> =
                    closed_reports.iter().map(|r| r.symbol.clone()).collect();
                let adl_alert = AutoDeleverageAlert {
                    trigger_kind: "AUTO_DELEVERAGE_LIQ_BUFFER".to_string(),
                    live_equity_usdc: live_eq_for_mm,
                    threshold_usdc: maint_margin_usdc * min_mm_buffer_mult,
                    maintenance_margin_usdc: Some(maint_margin_usdc),
                    buffer_ratio_x: Some(ratio),
                    min_buffer_mult: Some(min_mm_buffer_mult),
                    working_cancelled,
                    open_closed,
                    affected_symbols,
                    detail: format!(
                        "Buffer {ratio:.2}x < {min_mm_buffer_mult:.2}x maintenance margin"
                    ),
                    timestamp_ms: now_ms(),
                    ctx: Some(AlertContext::from_config(&cfg)),
                };
                let html = format_auto_deleverage_alert_html(&adl_alert);
                let payload = serde_json::to_value(&adl_alert).unwrap_or(details);
                self.enqueue_non_blocking_alert(
                    "AUTO_DELEVERAGE_LIQ_BUFFER",
                    "CRITICAL",
                    &html,
                    Some(&payload),
                );
            }

            if !closed_reports.is_empty() {
                let (fresh_cfg, fresh_ord, fresh_held) = self.snapshot_cap_state()?;
                cfg = fresh_cfg;
                all_ordered = fresh_ord;
                all_held = fresh_held;
            }
        }

        let max_open_positions = cfg.get_usize("max_open_positions", 6).max(1);
        let tradfi_max_positions = cfg.get_usize("tradfi_max_positions", 3).max(1);
        let base_equity_usdc = self.resolve_effective_base_equity_usdc(&cfg);
        let max_gross_lev = cfg.get_f64("max_gross_leverage_x", 2.50).clamp(0.20, 5.00);
        let eff_lev_cap = cfg.target_leverage_multiplier().min(max_gross_lev);
        let max_gross_notional = base_equity_usdc * eff_lev_cap;
        let max_gross_with_tol = max_gross_notional * CAP_ENFORCEMENT_TOLERANCE_MULT;
        let min_hold_ms = cfg.get_i64("min_position_hold_sec", 300).max(0) * 1000;
        let confirm_ticks = cfg
            .get_usize("auto_deleverage_confirm_ticks", 2)
            .clamp(1, 5);

        let target_lev_mult = cfg.target_leverage_multiplier();
        let mut current_committed: f64 = all_held.iter().map(|h| h.committed_notional_usdc).sum();
        let mut current_reserved: f64 = all_ordered
            .iter()
            .map(|o| working_order_notional_usdc(o, target_lev_mult))
            .sum();
        let mut cancelled_order_ids: HashSet<i64> = HashSet::new();
        let mut active_counts =
            count_partitioned_active_assets(&all_held, &all_ordered, &cancelled_order_ids);

        // 1. Cancel eligible WORKING orders immediately when partitioned slot cap or gross exposure exceeds cap
        if active_counts.crypto > max_open_positions
            || active_counts.tradfi > tradfi_max_positions
            || (current_committed + current_reserved) > max_gross_with_tol
        {
            for o in all_ordered
                .iter()
                .filter(|o| is_deleverage_eligible_order(o, cap_epoch_ms))
            {
                let over_gross = (current_committed + current_reserved) > max_gross_with_tol;
                if active_counts.crypto <= max_open_positions
                    && active_counts.tradfi <= tradfi_max_positions
                    && !over_gross
                {
                    break;
                }
                if !is_pool_deleverage_target(
                    is_hip3_tradfi_coin(&o.symbol),
                    active_counts,
                    max_open_positions,
                    tradfi_max_positions,
                    over_gross,
                ) {
                    continue;
                }
                if self.in_flight_position_ops.lock().contains(&o.position_id) {
                    continue;
                }
                if let Ok(rep) = self.close_or_cancel_position(
                    o.position_id,
                    "AUTO_DELEVERAGE_WORKING_CANCEL",
                    Some(300),
                ) {
                    if rep.final_status != "OPEN" && rep.final_status != "WORKING" {
                        current_reserved = (current_reserved
                            - working_order_notional_usdc(o, target_lev_mult))
                        .max(0.0);
                        cancelled_order_ids.insert(o.position_id);
                        active_counts = count_partitioned_active_assets(
                            &all_held,
                            &all_ordered,
                            &cancelled_order_ids,
                        );
                        closed_reports.push(rep);
                    }
                }
            }
        }

        // Re-check breach after WORKING cancellations (counting ALL holdings + remaining orders)
        let (mut cfg, all_ordered_after, held_after) = if !closed_reports.is_empty() {
            self.snapshot_cap_state()?
        } else {
            (cfg, all_ordered, all_held)
        };
        all_held = held_after;
        let max_open_positions = cfg.get_usize("max_open_positions", 6).max(1);
        let tradfi_max_positions = cfg.get_usize("tradfi_max_positions", 3).max(1);
        let post_lev_mult = cfg.target_leverage_multiplier();
        current_committed = all_held.iter().map(|h| h.committed_notional_usdc).sum();
        current_reserved = all_ordered_after
            .iter()
            .map(|o| working_order_notional_usdc(o, post_lev_mult))
            .sum();
        let mut open_counts = count_partitioned_open_positions(&all_held);
        let live_active = is_live_exchange_active(&self.db, &cfg);
        let mut max_gross_notional = self.resolve_effective_base_equity_usdc(&cfg)
            * cfg.target_leverage_multiplier().min(max_gross_lev);
        let mut max_gross_with_tol = max_gross_notional * CAP_ENFORCEMENT_TOLERANCE_MULT;

        let over_open_cap = open_counts.crypto > max_open_positions
            || open_counts.tradfi > tradfi_max_positions
            || (current_committed + current_reserved) > max_gross_with_tol;

        if !over_open_cap {
            self.deleverage_confirm_state.lock().reset();
            if !closed_reports.is_empty() {
                let _ = self.record_portfolio_snapshot(None, None);
            }
            return Ok(closed_reports);
        }

        // 2. P0-Risk 2-Tick Confirmation + Fresh Equity Verification before closing OPEN holdings
        let tick_now = now_ms();
        let consec = self
            .deleverage_confirm_state
            .lock()
            .record_breach_tick(tick_now);

        if consec < confirm_ticks {
            if live_active {
                let _ = self.reconciler.refresh_equity_snapshot(&cfg);
            }
            if !closed_reports.is_empty() {
                let _ = self.record_portfolio_snapshot(None, None);
            }
            return Ok(closed_reports);
        }

        if live_active && confirm_ticks > 1 {
            let synced_at = cfg.get_i64("live_exchange_equity_synced_at_ms", 0);
            if synced_at <= 0
                || tick_now.saturating_sub(synced_at) > AUTO_DELEVERAGE_EQUITY_FRESH_MS
            {
                let _ = self.reconciler.refresh_equity_snapshot(&cfg);
                let (fresh_cfg, fresh_ordered, fresh_held) = self.snapshot_cap_state()?;
                let fresh_synced_at = fresh_cfg.get_i64("live_exchange_equity_synced_at_ms", 0);
                if fresh_synced_at <= 0
                    || now_ms().saturating_sub(fresh_synced_at) > AUTO_DELEVERAGE_EQUITY_FRESH_MS
                {
                    tracing::warn!(
                        "Deferring AUTO_DELEVERAGE_RISK_CAP: live exchange equity could not be refreshed within 20s"
                    );
                    if !closed_reports.is_empty() {
                        let _ = self.record_portfolio_snapshot(None, None);
                    }
                    return Ok(closed_reports);
                }
                cfg = fresh_cfg;
                all_held = fresh_held;
                let fresh_lev_mult = cfg.target_leverage_multiplier();
                current_committed = all_held.iter().map(|h| h.committed_notional_usdc).sum();
                current_reserved = fresh_ordered
                    .iter()
                    .map(|o| working_order_notional_usdc(o, fresh_lev_mult))
                    .sum();
                open_counts = count_partitioned_open_positions(&all_held);
                max_gross_notional = self.resolve_effective_base_equity_usdc(&cfg)
                    * cfg.target_leverage_multiplier().min(max_gross_lev);
                max_gross_with_tol = max_gross_notional * CAP_ENFORCEMENT_TOLERANCE_MULT;
            }
        }

        if open_counts.crypto <= max_open_positions
            && open_counts.tradfi <= tradfi_max_positions
            && (current_committed + current_reserved) <= max_gross_with_tol
        {
            self.deleverage_confirm_state.lock().reset();
            if !closed_reports.is_empty() {
                let _ = self.record_portfolio_snapshot(None, None);
            }
            return Ok(closed_reports);
        }

        // 3. Close ONLY eligible holdings (`is_deleverage_eligible_holding`) with symmetric tolerance
        let check_ts = now_ms();
        let mut eligible_held: Vec<HeldAssetView> = all_held
            .into_iter()
            .filter(|h| is_deleverage_eligible_holding(h, cap_epoch_ms))
            .collect();

        let is_young = |h: &HeldAssetView| -> bool {
            min_hold_ms > 0
                && check_ts.saturating_sub(h.opened_at_ms.unwrap_or(h.created_at_ms)) < min_hold_ms
        };
        let has_older_crypto = eligible_held
            .iter()
            .any(|h| !is_hip3_tradfi_coin(&h.symbol) && !is_young(h));
        let has_older_tradfi = eligible_held
            .iter()
            .any(|h| is_hip3_tradfi_coin(&h.symbol) && !is_young(h));
        let has_older_any = has_older_crypto || has_older_tradfi;

        eligible_held.sort_by(|a, b| {
            let a_young = is_young(a);
            let b_young = is_young(b);
            a_young.cmp(&b_young).then_with(|| {
                let a_align = a.latest_target_weight
                    * OrderSide::parse(&a.side).map(|s| s.sign()).unwrap_or(0.0);
                let b_align = b.latest_target_weight
                    * OrderSide::parse(&b.side).map(|s| s.sign()).unwrap_or(0.0);
                a_align.total_cmp(&b_align).then_with(|| {
                    b.committed_notional_usdc
                        .total_cmp(&a.committed_notional_usdc)
                })
            })
        });

        for h in &eligible_held {
            let over_gross = (current_committed + current_reserved) > max_gross_with_tol;
            if open_counts.crypto <= max_open_positions
                && open_counts.tradfi <= tradfi_max_positions
                && !over_gross
            {
                break;
            }
            let h_is_tradfi = is_hip3_tradfi_coin(&h.symbol);
            if !is_pool_deleverage_target(
                h_is_tradfi,
                open_counts,
                max_open_positions,
                tradfi_max_positions,
                over_gross,
            ) {
                continue;
            }
            let has_older_candidate = if over_gross {
                has_older_any
            } else if h_is_tradfi {
                has_older_tradfi
            } else {
                has_older_crypto
            };
            if is_young(h) && has_older_candidate {
                continue;
            }
            if self.is_illiquid_close_backed_off(h.position_id, check_ts)
                || self.in_flight_position_ops.lock().contains(&h.position_id)
            {
                continue;
            }
            let deleverage_cd = if h.latest_target_weight
                * OrderSide::parse(&h.side).map(|s| s.sign()).unwrap_or(0.0)
                < 0.0
            {
                0
            } else {
                900
            };
            if let Ok(rep) = self.close_or_cancel_position(
                h.position_id,
                "AUTO_DELEVERAGE_RISK_CAP",
                Some(deleverage_cd),
            ) {
                if rep.final_status == "CLOSED" {
                    current_committed = (current_committed - h.committed_notional_usdc).max(0.0);
                    if h_is_tradfi {
                        open_counts.tradfi = open_counts.tradfi.saturating_sub(1);
                    } else {
                        open_counts.crypto = open_counts.crypto.saturating_sub(1);
                    }
                    closed_reports.push(rep);
                }
            }
        }

        if open_counts.crypto <= max_open_positions
            && open_counts.tradfi <= tradfi_max_positions
            && (current_committed + current_reserved) <= max_gross_with_tol
        {
            self.deleverage_confirm_state.lock().reset();
        }

        if !closed_reports.is_empty() {
            let _ = self.record_portfolio_snapshot(None, None);
        }

        Ok(closed_reports)
    }

    fn close_open_position_passive_first(
        &self,
        position_id: i64,
        reason: &str,
        cooldown_seconds: Option<i64>,
        min_limit_px_floor_or_cap: Option<f64>,
    ) -> Result<Option<ManualCloseReport>> {
        if self
            .priority_monitor
            .passive_closes
            .get(position_id)
            .is_some()
        {
            return Ok(None);
        }
        let in_flight_guard =
            match InFlightIdGuard::try_acquire(&self.in_flight_position_ops, position_id) {
                Some(g) => g,
                None => return Ok(None),
            };
        let (pos, asset, fresh_cfg) = {
            let _exec_guard = acquire_execution_lock();
            let Some(pos) = self.db.get_position_by_id(position_id)? else {
                return Ok(None);
            };
            if PositionStatus::parse(&pos.status) != PositionStatus::Open {
                return Ok(None);
            }
            let asset = self.db.get_asset_by_id(pos.asset_id)?.ok_or_else(|| {
                AegisError::Database(format!("Asset #{} not found", pos.asset_id))
            })?;
            let cfg = self.db.load_config()?;
            (pos, asset, cfg)
        };

        let passive_rest_sec = fresh_cfg
            .get_i64("passive_close_rest_sec", DEFAULT_PASSIVE_CLOSE_REST_SEC)
            .clamp(0, 120);
        let is_live_exchange = is_live_exchange_active(&self.db, &fresh_cfg);
        if passive_rest_sec <= 0 {
            drop(in_flight_guard);
            return self
                .close_or_cancel_position(position_id, reason, cooldown_seconds)
                .map(Some);
        }

        let _side = OrderSide::parse(&pos.side)?;
        let mark_px = if asset.mark_price > 0.0 {
            asset.mark_price
        } else {
            pos.current_price.max(pos.entry_price)
        };
        let (raw_maker_bps, _, rebate_bps) = fresh_cfg.effective_fee_rates_bps();
        let maker_fee_bps = raw_maker_bps - rebate_bps;
        let cd_sec = cooldown_seconds.unwrap_or(300).max(0);

        if !is_live_exchange {
            let fee = round_dp(
                mark_px * pos.filled_quantity * (maker_fee_bps / 10_000.0),
                4,
            );
            let realized = {
                let _exec_guard = acquire_execution_lock();
                let r = self.db.close_position(position_id, mark_px, fee, reason)?;
                if cd_sec > 0 {
                    let _ = self.db.insert_asset_cooldown(
                        asset.id,
                        "MANUAL",
                        &format!("Passive signal close cooldown: {reason}"),
                        cd_sec,
                    );
                }
                r
            };
            let _ = self.record_portfolio_snapshot(None, None);
            return Ok(Some(ManualCloseReport {
                position_id,
                asset_id: asset.id,
                symbol: asset.symbol,
                previous_status: pos.status,
                final_status: "CLOSED".to_string(),
                exit_price: Some(mark_px),
                realized_pnl_usdc: realized,
                released_reserved_usdc: 0.0,
                cooldown_inserted_sec: cd_sec,
                reason: reason.to_string(),
            }));
        }

        let pk = fresh_cfg.get_str("private_key", "");
        let wallet = fresh_cfg.get_str("wallet_address", "");
        if pk.trim().is_empty() || wallet.trim().is_empty() {
            return Ok(None);
        }
        let ch_state = if let Some(ws_ch) = self.ws_cache.get_fresh_clearinghouse_state() {
            ws_ch
        } else {
            match self.http.fetch_clearinghouse_state(&wallet, &fresh_cfg) {
                Ok(st) => st,
                Err(_) => return Ok(None),
            }
        };
        let mut live_szi = 0.0;
        if let Some(arr) = ch_state.get("assetPositions").and_then(Value::as_array) {
            for item in arr {
                let p = item.get("position").unwrap_or(item);
                let c = p.get("coin").and_then(Value::as_str).unwrap_or("").trim();
                if c.eq_ignore_ascii_case(&asset.coin) {
                    live_szi = parse_hl_f64(p.get("szi"));
                    break;
                }
            }
        }
        if live_szi.abs() <= 1e-9 {
            drop(in_flight_guard);
            return self
                .close_or_cancel_position(position_id, reason, cooldown_seconds)
                .map(Some);
        }

        let l2_bbo = self.ws_cache.get_fresh_l2_bbo(&asset.coin).or_else(|| {
            self.http
                .fetch_l2_book(&asset.coin, &fresh_cfg)
                .ok()
                .flatten()
        });
        let cloid_prefix = format!("v2-sigclose-alo-{}", pos.id);
        match place_passive_reduce_only_close_order(
            &self.http,
            Some(&self.db),
            &pk,
            &fresh_cfg,
            &asset,
            pos.id,
            live_szi,
            mark_px,
            l2_bbo,
            maker_fee_bps,
            min_limit_px_floor_or_cap,
            &cloid_prefix,
        ) {
            Ok(PassiveClosePlacement::Filled {
                fill_px,
                filled_qty,
                fee_usdc,
                eoid,
            }) => {
                let lot = asset.lot_step_size.max(1e-8);
                let rem = snap_to_lot(
                    (live_szi.abs() - filled_qty).max(0.0),
                    asset.lot_step_size,
                    asset.sz_decimals,
                    true,
                );
                if rem <= lot * 0.5 || rem <= 1e-9 {
                    self.cancel_coin_exchange_orders(&asset, &wallet, &pk, &fresh_cfg, true);
                    let realized = {
                        let _exec_guard = acquire_execution_lock();
                        if let Some(ref e) = eoid {
                            let oid_num = e.strip_prefix("hl-").unwrap_or(e.as_str());
                            let coid =
                                format!("hl-closed-{}-{oid_num}", asset.coin.to_ascii_lowercase());
                            let _ = self
                                .db
                                .set_position_closed_exchange_ids(position_id, &coid, e);
                        }
                        let r = self.db.close_position(
                            position_id,
                            round_dp(fill_px, 6),
                            round_dp(fee_usdc, 4),
                            reason,
                        )?;
                        if cd_sec > 0 {
                            let _ = self.db.insert_asset_cooldown(
                                asset.id,
                                "MANUAL",
                                &format!("Passive signal close cooldown: {reason}"),
                                cd_sec,
                            );
                        }
                        r
                    };
                    let _ = self.record_portfolio_snapshot(None, None);
                    return Ok(Some(ManualCloseReport {
                        position_id,
                        asset_id: asset.id,
                        symbol: asset.symbol,
                        previous_status: pos.status,
                        final_status: "CLOSED".to_string(),
                        exit_price: Some(round_dp(fill_px, 6)),
                        realized_pnl_usdc: realized,
                        released_reserved_usdc: 0.0,
                        cooldown_inserted_sec: cd_sec,
                        reason: reason.to_string(),
                    }));
                }
                {
                    let _exec_guard = acquire_execution_lock();
                    let _ = self.db.record_partial_position_exit(
                        position_id,
                        filled_qty,
                        rem,
                        round_dp(fill_px, 6),
                        round_dp(fee_usdc, 4),
                        reason,
                    );
                }
                drop(in_flight_guard);
                self.close_or_cancel_position(position_id, reason, cooldown_seconds)
                    .map(Some)
            }
            Ok(PassiveClosePlacement::Resting {
                oid,
                eoid,
                cloid,
                limit_px,
            }) => {
                self.priority_monitor
                    .passive_closes
                    .insert(PendingPassiveClose {
                        position_id: pos.id,
                        asset_id: asset.id,
                        oid,
                        eoid,
                        cloid,
                        limit_px,
                        initial_limit_px: limit_px,
                        initial_qty: live_szi.abs(),
                        last_open_abs_qty: live_szi.abs(),
                        placed_at_ms: now_ms(),
                        exit_reason: reason.to_string(),
                        is_tp: false,
                        is_partial_reduce: false,
                        min_limit_px_floor_or_cap,
                        cooldown_sec_override: Some(cd_sec),
                        reprice_count: 0,
                    });
                Ok(None)
            }
            Ok(PassiveClosePlacement::Rejected(_)) | Err(_) => {
                drop(in_flight_guard);
                self.close_or_cancel_position(position_id, reason, cooldown_seconds)
                    .map(Some)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reduce_open_position_partial(
        &self,
        position_id: i64,
        sig: &SleeveSignalInput,
        base_equity_usdc: f64,
        is_urgent_reduce: bool,
        accelerate_ioc: bool,
        anchors: &PositionScaleAnchors,
    ) -> Result<Option<ManualCloseReport>> {
        let skip_passive_rest = is_urgent_reduce || accelerate_ioc;
        if !skip_passive_rest
            && self
                .priority_monitor
                .passive_closes
                .get(position_id)
                .is_some()
        {
            return Ok(None);
        }
        let in_flight_guard =
            match InFlightIdGuard::try_acquire(&self.in_flight_position_ops, position_id) {
                Some(g) => g,
                None => return Ok(None),
            };
        let (pos, asset, fresh_cfg) = {
            let _exec_guard = acquire_execution_lock();
            let Some(pos) = self.db.get_position_by_id(position_id)? else {
                return Ok(None);
            };
            if PositionStatus::parse(&pos.status) != PositionStatus::Open {
                return Ok(None);
            }
            let asset = self.db.get_asset_by_id(pos.asset_id)?.ok_or_else(|| {
                AegisError::Database(format!("Asset #{} not found", pos.asset_id))
            })?;
            let cfg = self.db.load_config()?;
            (pos, asset, cfg)
        };

        let side = OrderSide::parse(&pos.side)?;
        let mark_px = if asset.mark_price > 0.0 {
            asset.mark_price
        } else {
            pos.current_price.max(pos.entry_price)
        };
        if !mark_px.is_finite() || mark_px <= 0.0 || pos.filled_quantity <= 1e-9 {
            return Ok(None);
        }
        let eff_equity = if fresh_cfg.execution_mode().is_live_or_testnet() {
            self.resolve_effective_base_equity_usdc(&fresh_cfg)
        } else {
            base_equity_usdc.max(100.0)
        };
        let cur_abs_w = if sig.current_weight.abs() > 1e-6 {
            sig.current_weight.abs()
        } else {
            (pos.filled_quantity * mark_px) / eff_equity.max(100.0)
        };
        let desired_abs_w = if sig.target_weight.signum() * side.sign() > 0.0 {
            sig.target_weight.abs()
        } else {
            0.0
        };
        if cur_abs_w <= 1e-6 || desired_abs_w >= cur_abs_w {
            return Ok(None);
        }
        let reduce_frac = if sig.delta_weight.abs() > 1e-6 && sig.current_weight.abs() > 1e-6 {
            (sig.delta_weight.abs() / sig.current_weight.abs()).clamp(0.0, 1.0)
        } else {
            ((cur_abs_w - desired_abs_w) / cur_abs_w).clamp(0.0, 1.0)
        };
        let snapped_reduce = snap_to_lot(
            pos.filled_quantity * reduce_frac,
            asset.lot_step_size,
            asset.sz_decimals,
            true,
        );
        let min_notional = fresh_cfg.get_f64("min_order_notional_usdc", 12.0).max(10.0);
        if !snapped_reduce.is_finite()
            || snapped_reduce <= 0.0
            || snapped_reduce * mark_px < min_notional
        {
            return Ok(None);
        }
        let (raw_maker_bps, taker_fee_bps, rebate_bps) = fresh_cfg.effective_fee_rates_bps();
        let maker_fee_bps = raw_maker_bps - rebate_bps;
        let passive_rest_sec = fresh_cfg
            .get_i64("passive_close_rest_sec", DEFAULT_PASSIVE_CLOSE_REST_SEC)
            .clamp(0, 120);
        let enforce_strict_hysteresis = fresh_cfg.execution_mode().is_live_or_testnet()
            || fresh_cfg.get_bool("profit_gate_signal_exits", false);
        let min_hysteresis_px = (!is_urgent_reduce && enforce_strict_hysteresis).then(|| {
            let net_edge_bps = fresh_cfg
                .get_f64("reduce_min_net_edge_bps", 8.0)
                .clamp(0.0, 500.0);
            let min_edge_pct = ((maker_fee_bps + taker_fee_bps).max(0.0) + net_edge_bps) / 10_000.0;
            match side {
                OrderSide::Long => {
                    let base_px = anchors
                        .latest_scale_in_price
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .map_or(pos.entry_price, |s| pos.entry_price.max(s));
                    base_px * (1.0 + min_edge_pct)
                }
                OrderSide::Short => {
                    let base_px = anchors
                        .latest_scale_in_price
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .map_or(pos.entry_price, |s| pos.entry_price.min(s));
                    (base_px * (1.0 - min_edge_pct)).max(asset.tick_size.max(1e-8))
                }
            }
        });

        let remaining_qty = snap_to_lot(
            (pos.filled_quantity - snapped_reduce).max(0.0),
            asset.lot_step_size,
            asset.sz_decimals,
            true,
        );
        if remaining_qty <= 1e-9 || remaining_qty * mark_px < min_notional {
            drop(in_flight_guard);
            if !skip_passive_rest && passive_rest_sec > 0 {
                return self.close_open_position_passive_first(
                    position_id,
                    ACTION_REDUCE,
                    Some(0),
                    min_hysteresis_px,
                );
            }
            let full_rep = self.close_or_cancel_position(position_id, ACTION_REDUCE, Some(0))?;
            return Ok(Some(full_rep));
        }

        let is_live_exchange = is_live_exchange_active(&self.db, &fresh_cfg);
        let (closed_qty, partial_exit_px, partial_fee, last_eoid) = if is_live_exchange {
            let pk = fresh_cfg.get_str("private_key", "");
            let wallet = fresh_cfg.get_str("wallet_address", "");
            if pk.trim().is_empty() || wallet.trim().is_empty() {
                return Ok(None);
            }
            let live_szi = if side == OrderSide::Long {
                snapped_reduce
            } else {
                -snapped_reduce
            };
            let l2_bbo = self.ws_cache.get_fresh_l2_bbo(&asset.coin).or_else(|| {
                self.http
                    .fetch_l2_book(&asset.coin, &fresh_cfg)
                    .ok()
                    .flatten()
            });

            // R14-W2: Non-emergency ACTION_REDUCE posts strictly passive ALO maker order first
            // unless funding-aware exit timing accelerates to ImmediateIoc!
            let mut passive_immediate_fill: Option<(f64, f64, f64, Option<String>)> = None;
            if !skip_passive_rest && passive_rest_sec > 0 {
                let alo_prefix = format!("v2-reduce-alo-{}", pos.id);
                match place_passive_reduce_only_close_order(
                    &self.http,
                    Some(&self.db),
                    &pk,
                    &fresh_cfg,
                    &asset,
                    pos.id,
                    live_szi,
                    mark_px,
                    l2_bbo,
                    maker_fee_bps,
                    min_hysteresis_px,
                    &alo_prefix,
                ) {
                    Ok(PassiveClosePlacement::Filled {
                        fill_px,
                        filled_qty,
                        fee_usdc,
                        eoid,
                    }) => {
                        passive_immediate_fill = Some((
                            filled_qty.min(pos.filled_quantity),
                            round_dp(fill_px, 6),
                            round_dp(fee_usdc, 4),
                            eoid,
                        ));
                    }
                    Ok(PassiveClosePlacement::Resting {
                        oid,
                        eoid,
                        cloid,
                        limit_px,
                    }) => {
                        self.priority_monitor
                            .passive_closes
                            .insert(PendingPassiveClose {
                                position_id: pos.id,
                                asset_id: asset.id,
                                oid,
                                eoid,
                                cloid,
                                limit_px,
                                initial_limit_px: limit_px,
                                initial_qty: snapped_reduce,
                                last_open_abs_qty: pos.filled_quantity,
                                placed_at_ms: now_ms(),
                                exit_reason: ACTION_REDUCE.to_string(),
                                is_tp: false,
                                is_partial_reduce: true,
                                min_limit_px_floor_or_cap: min_hysteresis_px,
                                cooldown_sec_override: Some(120),
                                reprice_count: 0,
                            });
                        return Ok(None);
                    }
                    Ok(PassiveClosePlacement::Rejected(_)) | Err(_) => {
                        // Fall through to IOC ladder only when exchange rejected both passive ALO quotes
                    }
                }
            }

            if let Some(filled_tuple) = passive_immediate_fill {
                filled_tuple
            } else {
                let open_orders_snap = self
                    .ws_cache
                    .get_fresh_open_orders()
                    .filter(|s| s.metadata_complete)
                    .or_else(|| {
                        self.http
                            .fetch_open_orders_with_metadata(&wallet, &fresh_cfg)
                            .ok()
                    });
                let cloid_prefix = format!("v2-reduce-{}", pos.id);
                let ladder_req = ReduceOnlyCloseLadderRequest {
                    asset: &asset,
                    position_id: Some(pos.id),
                    live_szi,
                    pre_close_position_abs_qty: Some(pos.filled_quantity),
                    reference_mark_px: mark_px,
                    l2_bbo,
                    taker_fee_bps,
                    cloid_prefix: &cloid_prefix,
                    max_slippage_pct: None,
                    allow_passive_fallback: false,
                    existing_open_orders: open_orders_snap.as_ref(),
                };
                match submit_reduce_only_close_ladder(
                    &self.http,
                    Some(&self.db),
                    &pk,
                    &fresh_cfg,
                    &ladder_req,
                ) {
                    Ok(res) if res.filled_qty > 1e-9 => {
                        let exit_px = res
                            .vwap_fill_price
                            .filter(|&p| p.is_finite() && p > 0.0)
                            .unwrap_or(mark_px);
                        (
                            res.filled_qty.min(pos.filled_quantity),
                            round_dp(exit_px, 6),
                            round_dp(res.total_fee_usdc, 4),
                            res.last_fill_eoid,
                        )
                    }
                    Ok(_) => return Ok(None),
                    Err(err) => {
                        tracing::warn!(
                            position_id = pos.id,
                            symbol = %asset.symbol,
                            error = %err,
                            "ACTION_REDUCE close ladder failed; keeping existing position size"
                        );
                        return Ok(None);
                    }
                }
            }
        } else {
            let eff_fee_bps = if !is_urgent_reduce && passive_rest_sec > 0 {
                maker_fee_bps
            } else {
                taker_fee_bps
            };
            let fee = round_dp(mark_px * snapped_reduce * (eff_fee_bps / 10_000.0), 4);
            (snapped_reduce, round_dp(mark_px, 6), fee, None)
        };

        let actual_rem = snap_to_lot(
            (pos.filled_quantity - closed_qty).max(0.0),
            asset.lot_step_size,
            asset.sz_decimals,
            true,
        );
        if actual_rem <= 1e-9 {
            let realized = {
                let _exec_guard = acquire_execution_lock();
                if let Some(ref eoid) = last_eoid {
                    let oid_num = eoid.strip_prefix("hl-").unwrap_or(eoid.as_str());
                    let coid = format!("hl-closed-{}-{oid_num}", asset.coin.to_ascii_lowercase());
                    let _ = self
                        .db
                        .set_position_closed_exchange_ids(position_id, &coid, eoid);
                }
                self.db
                    .close_position(position_id, partial_exit_px, partial_fee, ACTION_REDUCE)?
            };
            return Ok(Some(ManualCloseReport {
                position_id,
                asset_id: asset.id,
                symbol: asset.symbol,
                previous_status: pos.status,
                final_status: "CLOSED".to_string(),
                exit_price: Some(partial_exit_px),
                realized_pnl_usdc: realized,
                released_reserved_usdc: 0.0,
                cooldown_inserted_sec: 0,
                reason: ACTION_REDUCE.to_string(),
            }));
        }

        {
            let _exec_guard = acquire_execution_lock();
            let _ = self.db.record_partial_position_exit(
                position_id,
                closed_qty,
                actual_rem,
                partial_exit_px,
                partial_fee,
                ACTION_REDUCE,
            )?;
            let _ = self.db.insert_asset_cooldown(
                asset.id,
                "PARTIAL_REDUCE_GUARD",
                &format!("Partial reduce cooldown guard for position #{position_id}"),
                120,
            );
            let _ = self.db.log_telemetry(
                "INFO",
                "execution.engine",
                &format!(
                    "Position #{position_id} ({}) partially reduced by {closed_qty:.6} -> remaining {actual_rem:.6} @ {partial_exit_px:.4}",
                    asset.symbol
                ),
                None,
            );
        }

        let _ = self.chaser.ensure_exchange_tpsl_orders_with_snapshot(
            position_id,
            &asset,
            side,
            actual_rem,
            partial_exit_px,
            pos.protective_stop_px,
            pos.take_profit_px,
            pos.protective_stop_oid.as_deref(),
            pos.take_profit_oid.as_deref(),
            is_live_exchange,
            is_live_exchange,
            None,
            &fresh_cfg,
        );
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn process_signal_exits_unlocked(
        &self,
        signal_out: &SignalCycleOutput,
        cfg: &ConfigMap,
        held: &[HeldAssetView],
        base_equity_usdc: f64,
        rebalance_now: i64,
        urgent_portfolio_reduce: bool,
        report: &mut RebalanceExecutionReport,
    ) -> Result<HashSet<i64>> {
        let run_mode = cfg.trading_run_mode();
        if !run_mode.allows_signal_exits() {
            return Ok(HashSet::new());
        }
        let is_drain_mode = !run_mode.allows_new_entries();
        let min_hold_ms = cfg.get_i64("min_position_hold_sec", 300).max(0) * 1000;
        let early_loser_min_hold_ms = cfg
            .get_i64("early_loser_min_hold_sec", 120)
            .clamp(60, 14_400)
            * 1000;
        let early_loser_enabled = cfg.get_bool("early_loser_invalidation_enabled", true);
        let tradfi_early_loser_enabled =
            cfg.get_bool("tradfi_early_loser_invalidation_enabled", true);
        let early_loser_r0_mult = cfg.get_f64("early_loser_r0_mult", 0.25).clamp(0.05, 1.0);
        let early_loser_max_loss_pct = cfg
            .get_f64("early_loser_max_loss_pct", 0.009)
            .clamp(0.003, 0.10);
        let profit_gate_signal_exits = cfg.get_bool("profit_gate_signal_exits", false);
        let enable_scale_in_out_rebalance = cfg.get_bool("enable_scale_in_out_rebalance", true);
        let signal_exit_min_net_profit_pct = cfg
            .get_f64("signal_exit_min_net_profit_pct", 0.0025)
            .clamp(0.0, 0.50);
        let taker_fee_bps = cfg.effective_fee_rates_bps().1;
        let passive_rest_sec = cfg
            .get_i64("passive_close_rest_sec", DEFAULT_PASSIVE_CLOSE_REST_SEC)
            .clamp(0, 120);
        let max_single_w = cfg
            .get_f64("max_single_asset_weight", 0.35)
            .clamp(0.05, 2.0);
        let enforce_strict_reduce_hysteresis =
            cfg.execution_mode().is_live_or_testnet() || profit_gate_signal_exits;
        let funding_exit_timing_enabled = cfg.get_bool("funding_exit_timing_enabled", true);
        let funding_exit_defer_window_sec = cfg
            .get_i64("funding_exit_defer_window_sec", 900)
            .clamp(0, 3_600);
        let funding_entry_defer_min_rate = cfg
            .get_f64("funding_entry_defer_min_rate_hourly", 0.0001)
            .clamp(0.0, 0.05);
        let (chop_pids, carry_pids) = if held.is_empty() {
            (HashSet::new(), HashSet::new())
        } else {
            (
                self.db
                    .list_active_chop_position_ids(TRIGGER_CHOP_CARRY_RV_PAIR)
                    .unwrap_or_default(),
                self.db
                    .list_active_chop_position_ids(TRIGGER_CARRY_PAIR)
                    .unwrap_or_default(),
            )
        };
        let mut flipped_symbols: HashSet<i64> = HashSet::new();

        for sig in &signal_out.signals {
            let is_reduce = enable_scale_in_out_rebalance && sig.rebalance_action == ACTION_REDUCE;
            if sig.rebalance_action != ACTION_CLOSE
                && sig.rebalance_action != ACTION_FLIP
                && !is_reduce
            {
                continue;
            }
            let Some(h) = held.iter().find(|x| x.asset_id == sig.asset_id) else {
                continue;
            };
            let is_chop_pos = chop_pids.contains(&h.position_id);
            let is_carry_pos = carry_pids.contains(&h.position_id);
            let (epoch_ms, held_ms, bypass_for_loser) = evaluate_signal_exit_early_loser_bypass(
                h,
                rebalance_now,
                is_chop_pos,
                is_carry_pos,
                early_loser_enabled,
                tradfi_early_loser_enabled,
                early_loser_r0_mult,
                early_loser_max_loss_pct,
                early_loser_min_hold_ms,
            );
            if min_hold_ms > 0 && held_ms < min_hold_ms && !bypass_for_loser && !is_carry_pos {
                continue;
            }
            if report.closed_position_ids.contains(&h.position_id)
                || self.is_illiquid_close_backed_off(h.position_id, rebalance_now)
                || self.in_flight_position_ops.lock().contains(&h.position_id)
            {
                continue;
            }

            let is_event_urgent = sig.event_trigger.as_deref().is_some_and(|e| {
                e.contains("INELIGIBLE")
                    || e.contains("DELEVERAGE")
                    || e.contains("SHOCK")
                    || e.contains("BREAKER")
            });
            let is_over_single_cap =
                sig.current_weight.abs() > max_single_w * CAP_ENFORCEMENT_TOLERANCE_MULT;
            let is_urgent_exit = sig.rebalance_action == ACTION_FLIP
                || bypass_for_loser
                || urgent_portfolio_reduce
                || is_event_urgent
                || is_over_single_cap;

            let mut accelerate_ioc = false;
            if funding_exit_timing_enabled
                && !is_urgent_exit
                && !is_carry_pos
                && sig.rebalance_action != ACTION_FLIP
            {
                if let Ok(side) = OrderSide::parse(&h.side) {
                    match evaluate_funding_exit_timing(
                        side,
                        sig.funding_rate_hourly,
                        rebalance_now,
                        funding_exit_defer_window_sec,
                        funding_entry_defer_min_rate,
                        is_urgent_exit,
                    ) {
                        FundingExitTimingAction::DeferForFavorableFunding => {
                            tracing::debug!(
                                position_id = h.position_id,
                                symbol = %h.symbol,
                                side = side.as_str(),
                                funding_rate_hourly = sig.funding_rate_hourly,
                                "Deferring non-urgent signal exit before favorable UTC :00 funding settlement"
                            );
                            continue;
                        }
                        FundingExitTimingAction::AccelerateImmediateIoc => {
                            tracing::debug!(
                                position_id = h.position_id,
                                symbol = %h.symbol,
                                side = side.as_str(),
                                funding_rate_hourly = sig.funding_rate_hourly,
                                "Accelerating non-urgent signal exit to ImmediateIoc before adverse UTC :00 funding"
                            );
                            accelerate_ioc = true;
                        }
                        FundingExitTimingAction::ProceedNormal => {}
                    }
                }
            }

            if !is_urgent_exit
                && !accelerate_ioc
                && self
                    .priority_monitor
                    .passive_closes
                    .get(h.position_id)
                    .is_some()
            {
                continue;
            }

            if is_reduce {
                let Ok(side) = OrderSide::parse(&h.side) else {
                    continue;
                };
                let trim_px = if sig.mark_price > 0.0 {
                    sig.mark_price
                } else {
                    h.mark_price
                };
                let anchors = resolve_position_scale_anchors(
                    &self.db,
                    Some(&self.chaser),
                    h.position_id,
                    epoch_ms,
                );
                if enforce_strict_reduce_hysteresis {
                    if let Err(reason) = evaluate_reduce_hysteresis_gate(
                        side,
                        h.entry_price,
                        trim_px,
                        &anchors,
                        rebalance_now,
                        cfg,
                        is_urgent_exit,
                    ) {
                        tracing::debug!(
                            position_id = h.position_id,
                            symbol = %h.symbol,
                            reason = %reason,
                            "Holding open position: non-emergency ACTION_REDUCE suppressed by W2 hysteresis/cooldown"
                        );
                        continue;
                    }
                } else if !is_urgent_exit {
                    let entry_edge = if h.entry_price > 0.0 {
                        ((trim_px - h.entry_price) / h.entry_price) * side.sign()
                    } else {
                        0.0
                    };
                    let scale_underwater = anchors
                        .latest_scale_in_price
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .is_some_and(|spx| (((trim_px - spx) / spx) * side.sign()) < -1e-9);
                    if entry_edge < -1e-9 || scale_underwater {
                        continue;
                    }
                }

                match self.reduce_open_position_partial(
                    h.position_id,
                    sig,
                    base_equity_usdc,
                    is_urgent_exit,
                    accelerate_ioc,
                    &anchors,
                ) {
                    Ok(Some(full_rep)) => {
                        if full_rep.final_status != "OPEN" {
                            report.positions_closed += 1;
                            report.closed_position_ids.push(full_rep.position_id);
                        }
                    }
                    Ok(None) => {}
                    Err(e) if is_benign_closed_or_cancelled_race(&e) => {
                        tracing::debug!(
                            position_id = h.position_id,
                            symbol = %h.symbol,
                            error = %e,
                            "Skipping benign already-closed/cancelled race during ACTION_REDUCE"
                        );
                    }
                    Err(e) => return Err(e),
                }
                continue;
            }

            // R14-M10: PROFIT_GATE only applies to CLOSE when explicitly enabled; FLIP and CARRY_PAIR are exempt.
            if profit_gate_signal_exits && !is_carry_pos && sig.rebalance_action == ACTION_CLOSE {
                let (passes_profit_gate, net_exit_pnl_usdc, min_required_profit_usdc) =
                    signal_exit_passes_profit_gate(
                        h,
                        signal_exit_min_net_profit_pct,
                        taker_fee_bps,
                    );
                if !passes_profit_gate {
                    tracing::debug!(
                        position_id = h.position_id,
                        symbol = %h.symbol,
                        action = %sig.rebalance_action,
                        net_exit_pnl_usdc = net_exit_pnl_usdc,
                        min_required_profit_usdc = min_required_profit_usdc,
                        "Holding open position: signal CLOSE blocked by profit gate"
                    );
                    continue;
                }
            }
            let chop_cd = if chop_pids.contains(&h.position_id) {
                cfg.get_i64("chop_exit_cooldown_sec", 300).clamp(0, 86_400)
            } else {
                0
            };
            let close_cd = if sig.rebalance_action == ACTION_FLIP && !is_drain_mode {
                Some(0)
            } else {
                Some(300_i64.max(chop_cd))
            };
            if sig.rebalance_action == ACTION_CLOSE
                && !is_urgent_exit
                && !accelerate_ioc
                && passive_rest_sec > 0
            {
                match self.close_open_position_passive_first(
                    h.position_id,
                    &sig.rebalance_action,
                    close_cd,
                    None,
                ) {
                    Ok(Some(close_res)) => {
                        if close_res.final_status != "OPEN" {
                            report.positions_closed += 1;
                            report.closed_position_ids.push(close_res.position_id);
                        }
                    }
                    Ok(None) => {}
                    Err(e) if is_benign_closed_or_cancelled_race(&e) => {
                        tracing::debug!(
                            position_id = h.position_id,
                            symbol = %h.symbol,
                            error = %e,
                            "Skipping benign already-closed/cancelled race during passive signal CLOSE"
                        );
                    }
                    Err(e) => return Err(e),
                }
                continue;
            }
            let close_res =
                match self.close_or_cancel_position(h.position_id, &sig.rebalance_action, close_cd)
                {
                    Ok(res) => res,
                    Err(e) if is_benign_closed_or_cancelled_race(&e) => {
                        tracing::debug!(
                            position_id = h.position_id,
                            symbol = %h.symbol,
                            error = %e,
                            "Skipping benign already-closed/cancelled race during signal close"
                        );
                        continue;
                    }
                    Err(e) => return Err(e),
                };
            if close_res.final_status != "OPEN" {
                report.positions_closed += 1;
                report.closed_position_ids.push(close_res.position_id);
                if sig.rebalance_action == ACTION_FLIP
                    && !is_drain_mode
                    && close_res.final_status == "CLOSED"
                {
                    flipped_symbols.insert(sig.asset_id);
                }
            }
        }

        Ok(flipped_symbols)
    }

    fn record_cooldown_blocked(report: &mut RebalanceExecutionReport, symbol: &str) {
        report.cooldown_blocked_count += 1;
        if !report.cooldown_blocked_symbols.iter().any(|s| s == symbol) {
            report.cooldown_blocked_symbols.push(symbol.to_string());
        }
    }

    fn check_live_entry_gates_unlocked(
        &self,
        asset: &ExchangeAsset,
        target_notional_usdc: f64,
        thresholds: EntryGateThresholds,
        cfg: &ConfigMap,
        l2_depth_checks: &mut usize,
    ) -> std::result::Result<L2BookDepthSnapshot, bool> {
        if let Err(reason) =
            passes_entry_oracle_deviation_gate(asset, thresholds.max_oracle_deviation_pct)
        {
            tracing::debug!(
                symbol = %asset.symbol,
                reason = %reason,
                "Skipping candidate due to pre-L2 oracle deviation gate"
            );
            return Err(false);
        }
        if let Err(reason) = passes_entry_mark_mid_gate(asset, thresholds.max_mark_mid_bps) {
            tracing::debug!(
                symbol = %asset.symbol,
                reason = %reason,
                "Skipping candidate due to pre-L2 mark-mid deviation gate"
            );
            return Err(false);
        }
        let book_res = if let Some(ws_book) = self.ws_cache.get_fresh_l2_book_depth(&asset.coin) {
            Ok(Some(ws_book))
        } else {
            if *l2_depth_checks >= MAX_L2_DEPTH_CHECKS_PER_REBALANCE {
                tracing::debug!(
                    checked = *l2_depth_checks,
                    "Reached per-cycle L2 depth check cap; deferring remaining candidates"
                );
                return Err(true);
            }
            *l2_depth_checks += 1;
            self.http.fetch_l2_book_depth(&asset.coin, cfg)
        };
        match book_res {
            Ok(Some(book)) => {
                if let Err(reason) = passes_entry_l2_liquidity_gate_with_thresholds(
                    &book,
                    target_notional_usdc,
                    thresholds.max_spread_bps,
                    thresholds.min_l2_depth_mult,
                    thresholds.min_l2_depth_usdc,
                ) {
                    tracing::debug!(
                        symbol = %asset.symbol,
                        reason = %reason,
                        "Skipping candidate due to thin/wide L2 book"
                    );
                    return Err(false);
                }
                let l2_mid = (book.best_bid + book.best_ask) * 0.5;
                let max_dev = thresholds.max_oracle_deviation_pct.clamp(0.001, 0.25);
                if !asset.oracle_price.is_finite()
                    || asset.oracle_price <= 0.0
                    || !l2_mid.is_finite()
                    || ((l2_mid - asset.oracle_price).abs() / asset.oracle_price) > max_dev
                {
                    tracing::debug!(
                        symbol = %asset.symbol,
                        l2_mid = l2_mid,
                        oracle = asset.oracle_price,
                        "Skipping candidate due to L2 mid vs oracle deviation"
                    );
                    return Err(false);
                }
                Ok(book)
            }
            Ok(None) => {
                tracing::debug!(
                    symbol = %asset.symbol,
                    reason = "EMPTY_L2_BOOK",
                    "Skipping candidate due to empty L2 book"
                );
                Err(false)
            }
            Err(err) => {
                tracing::debug!(
                    symbol = %asset.symbol,
                    error = %err,
                    "Skipping candidate due to transient L2 book fetch error"
                );
                Err(false)
            }
        }
    }

    /// Executes portfolio rebalance actions (`CLOSE`, `REDUCE`, `FLIP`, `OPEN_LONG`, `OPEN_SHORT`, `INCREASE`)
    /// strictly unlocked across HTTP IO (`R14-H2`) while enforcing full-exposure risk caps (`R14-H1`),
    /// ruin halt (`R14-M12`), full-24h uncapped drawdown (`P1-Acct`), early loser bypass (`P1-Strat`),
    /// fail-closed cooldown/active-position checks (`R14-L12`), and oracle+L2 entry gates (`P0-Liq`).
    pub fn execute_signal_rebalance(
        &self,
        signal_out: &SignalCycleOutput,
        base_equity_usdc: f64,
    ) -> Result<RebalanceExecutionReport> {
        self.execute_signal_rebalance_at(signal_out, base_equity_usdc, None)
    }

    pub fn execute_signal_rebalance_at(
        &self,
        signal_out: &SignalCycleOutput,
        base_equity_usdc: f64,
        now_override_ms: Option<i64>,
    ) -> Result<RebalanceExecutionReport> {
        let mut report = RebalanceExecutionReport::default();

        let init_mode = self.db.load_config()?.trading_run_mode();
        if !init_mode.allows_signal_exits() {
            return Ok(report);
        }

        // 0. Enforce leverage & max_open_positions caps first (unlocked; 2-tick confirm on OPEN)
        if let Ok(deleveraged) = self.enforce_leverage_and_position_caps() {
            for r in deleveraged {
                if r.final_status != "OPEN" {
                    report.positions_closed += 1;
                    report.closed_position_ids.push(r.position_id);
                }
            }
        }

        let rebalance_now = now_override_ms.unwrap_or_else(now_ms);

        // 1. Handle CLOSE, REDUCE, or FLIP on currently OPEN holdings (always allowed even under Ruin Halt / DD)
        let (cfg_exit, held_for_exits, ordered_for_exits, peak_latest_exit) = {
            let _exec_guard = acquire_execution_lock();
            let dd_window_start = rebalance_now - 86_400_000;
            (
                self.db.load_config()?,
                self.db.get_assets_held()?,
                self.db.get_assets_ordered()?,
                self.db
                    .get_peak_and_latest_uncapped_equity_since(dd_window_start)?,
            )
        };
        let eff_eq_exit = if cfg_exit.execution_mode().is_live_or_testnet() {
            self.resolve_effective_base_equity_usdc(&cfg_exit)
        } else {
            base_equity_usdc.max(100.0)
        };
        let min_eq_halt_exit = cfg_exit
            .get_f64("min_equity_halt_usdc", 50.0)
            .clamp(0.0, 1_000_000.0);
        let ruin_halted_pre = min_eq_halt_exit > 0.0
            && self
                .compute_ruin_halt_uncapped_equity(&cfg_exit, &held_for_exits)
                .is_some_and(|eq| !eq.is_finite() || eq < min_eq_halt_exit);
        let max_dd_exit = cfg_exit
            .get_f64("max_daily_drawdown_pct", 0.15)
            .clamp(0.01, 0.90);
        let dd_tripped_pre = peak_latest_exit.is_some_and(|(pk, lat)| {
            pk.is_finite()
                && lat.is_finite()
                && pk > 0.0
                && lat > 0.0
                && ((pk - lat) / pk) >= max_dd_exit
        });
        let max_gross_lev_exit = cfg_exit
            .get_f64("max_gross_leverage_x", 2.50)
            .clamp(0.20, 5.00);
        let eff_lev_exit = cfg_exit
            .target_leverage_multiplier()
            .min(max_gross_lev_exit);
        let exp_exit = compute_active_exposure_and_heat(
            &held_for_exits,
            &ordered_for_exits,
            cfg_exit.target_leverage_multiplier(),
            cfg_exit
                .get_f64("protective_stop_default_pct", 0.025)
                .max(0.005),
            None,
        );
        let over_gross_cap_pre = exp_exit.total_gross_notional_usdc
            > eff_eq_exit * eff_lev_exit * CAP_ENFORCEMENT_TOLERANCE_MULT;
        let urgent_portfolio_reduce = ruin_halted_pre || dd_tripped_pre || over_gross_cap_pre;

        let flipped_symbols = self.process_signal_exits_unlocked(
            signal_out,
            &cfg_exit,
            &held_for_exits,
            base_equity_usdc,
            rebalance_now,
            urgent_portfolio_reduce,
            &mut report,
        )?;

        // 1B. Auto-close unhedged Sleeve 4 CARRY_PAIR legs older than carry_unhedged_max_hold_hours
        let mut closed_unhedged_carry_assets: HashSet<i64> = HashSet::new();
        let carry_unhedged_max_hold_hours = cfg_exit
            .get_f64("carry_unhedged_max_hold_hours", 2.0)
            .clamp(0.0, 72.0);
        if carry_unhedged_max_hold_hours > 0.0 && !held_for_exits.is_empty() {
            let carry_pids_pre = self
                .db
                .list_active_chop_position_ids(TRIGGER_CARRY_PAIR)
                .unwrap_or_default();
            let stale_unhedged_ids = find_stale_unhedged_carry_leg_ids(
                &held_for_exits,
                &ordered_for_exits,
                &carry_pids_pre,
                rebalance_now,
                carry_unhedged_max_hold_hours,
            );
            for pid in stale_unhedged_ids {
                if report.closed_position_ids.contains(&pid)
                    || self.is_illiquid_close_backed_off(pid, rebalance_now)
                    || self.in_flight_position_ops.lock().contains(&pid)
                {
                    continue;
                }
                tracing::warn!(
                    position_id = pid,
                    max_hold_hours = carry_unhedged_max_hold_hours,
                    "Auto-closing stale unhedged CARRY_PAIR leg"
                );
                match self.close_or_cancel_position(pid, "CARRY_UNHEDGED_TIMEOUT", Some(300)) {
                    Ok(close_res) if close_res.final_status != "OPEN" => {
                        report.positions_closed += 1;
                        report.closed_position_ids.push(close_res.position_id);
                        if let Some(aid) = held_for_exits
                            .iter()
                            .find(|h| h.position_id == pid)
                            .map(|h| h.asset_id)
                            .or_else(|| {
                                ordered_for_exits
                                    .iter()
                                    .find(|o| o.position_id == pid)
                                    .map(|o| o.asset_id)
                            })
                        {
                            closed_unhedged_carry_assets.insert(aid);
                        }
                    }
                    Ok(_) => {}
                    Err(e) if is_benign_closed_or_cancelled_race(&e) => {}
                    Err(e) => return Err(e),
                }
            }
        }

        // 2. Short DB snapshot of ALL holdings/orders & gate parameters for new entries
        let (
            cfg,
            all_held,
            all_ordered,
            assets,
            last_entry_ms_opt,
            peak_latest_uncapped,
            chop_pids,
            carry_pids,
        ) = {
            let _exec_guard = acquire_execution_lock();
            let c = self.db.load_config()?;
            let h = self.db.get_assets_held()?;
            let o = self.db.get_assets_ordered()?;
            let a = self.db.list_exchange_assets()?;
            let last_entry = self.db.last_position_entry_timestamp_ms().ok().flatten();
            let dd_window_start = rebalance_now - 86_400_000;
            let dd_stats = self
                .db
                .get_peak_and_latest_uncapped_equity_since(dd_window_start)?;
            let (chop_ids, carry_ids) = if h.is_empty() && o.is_empty() {
                (HashSet::new(), HashSet::new())
            } else {
                (
                    self.db
                        .list_active_chop_position_ids(TRIGGER_CHOP_CARRY_RV_PAIR)
                        .unwrap_or_default(),
                    self.db
                        .list_active_chop_position_ids(TRIGGER_CARRY_PAIR)
                        .unwrap_or_default(),
                )
            };
            (c, h, o, a, last_entry, dd_stats, chop_ids, carry_ids)
        };

        if !cfg.trading_run_mode().allows_new_entries() {
            return Ok(report);
        }

        let eff_equity = if cfg.execution_mode().is_live_or_testnet() {
            self.resolve_effective_base_equity_usdc(&cfg)
        } else {
            base_equity_usdc.max(100.0)
        };

        if all_held
            .iter()
            .any(|h| self.is_illiquid_close_backed_off(h.position_id, rebalance_now))
        {
            return Ok(report);
        }

        // Block risk-increasing entries whenever live equity breaches the maintenance-margin buffer
        let live_eq_mm = cfg.get_f64("live_exchange_equity_usdc", 0.0);
        let maint_margin_mm = cfg.get_f64("live_exchange_maintenance_margin_usdc", 0.0);
        let min_mm_mult = cfg
            .get_f64("min_maintenance_margin_buffer_mult", 3.0)
            .clamp(1.5, 10.0);
        if is_maintenance_margin_buffer_breached(live_eq_mm, maint_margin_mm, min_mm_mult) {
            tracing::warn!(
                live_equity_usdc = live_eq_mm,
                maintenance_margin_usdc = maint_margin_mm,
                min_buffer_mult = min_mm_mult,
                "Blocking new entries: live equity below maintenance-margin liquidation buffer"
            );
            return Ok(report);
        }

        // Ruin Halt (`R14-M12`): block all new entries & emit CRITICAL alert if uncapped equity < min_equity_halt_usdc
        let min_equity_halt_usdc = cfg
            .get_f64("min_equity_halt_usdc", 50.0)
            .clamp(0.0, 1_000_000.0);
        let uncapped_eq_opt = self.compute_ruin_halt_uncapped_equity(&cfg, &all_held);
        if min_equity_halt_usdc > 0.0 {
            if let Some(uncapped_eq) = uncapped_eq_opt {
                if !uncapped_eq.is_finite() || uncapped_eq < min_equity_halt_usdc {
                    tracing::error!(
                        uncapped_equity_usdc = uncapped_eq,
                        min_equity_halt_usdc = min_equity_halt_usdc,
                        "RUIN_HALT triggered: uncapped equity fell below min_equity_halt_usdc; halting all new entries"
                    );
                    let alert = RuinHaltAlert {
                        uncapped_equity_usdc: uncapped_eq,
                        min_equity_halt_usdc,
                        open_positions: all_held.len(),
                        working_orders: all_ordered.len(),
                        timestamp_ms: now_ms(),
                        ctx: Some(AlertContext::from_config(&cfg)),
                    };
                    let html = format_ruin_halt_alert_html(&alert);
                    let payload = serde_json::to_value(&alert).ok();
                    self.enqueue_non_blocking_alert(
                        "RUIN_HALT",
                        "CRITICAL",
                        &html,
                        payload.as_ref(),
                    );
                    return Ok(report);
                }
            }
        }

        // v2.2 Graduated Drawdown State Machine (Tier 0=1.0x / Tier 1=0.50x / Tier 2=0.25x+freeze / Tier 3=0.0x)
        let (dd_tier, dd_watermark) =
            self.sync_graduated_drawdown_state(&cfg, uncapped_eq_opt.unwrap_or(eff_equity));
        if dd_tier.halts_new_entries() {
            tracing::warn!(
                tier = dd_tier.as_str(),
                watermark_usdc = dd_watermark,
                "Graduated drawdown Tier 3 tripped; halting all new entries"
            );
            return Ok(report);
        }
        let dd_gross_mult = dd_tier.gross_multiplier();
        let frozen_weakest_sleeve = if dd_tier.freeze_weakest_sleeve() {
            *self.weakest_sleeve_idx.lock()
        } else {
            None
        };

        let max_open_positions = cfg.get_usize("max_open_positions", 6).max(1);
        let tradfi_max_positions = cfg.get_usize("tradfi_max_positions", 3).max(1);
        let hip3_tradfi_enabled = cfg.get_bool("enable_hip3_xyz_tradfi", false);
        let s5_dd_halted = if hip3_tradfi_enabled {
            let max_s5_dd_pct = cfg
                .get_f64("tradfi_sleeve_max_drawdown_pct", 0.05)
                .clamp(0.0, 0.50);
            let s5_closed = self
                .db
                .list_recent_closed_positions_view(5_000)
                .unwrap_or_default();
            let s5_total_pnl =
                compute_s5_sleeve_total_pnl(&all_held, &s5_closed, &chop_pids, &carry_pids);
            let (halted, s5_peak, s5_cooldown_until) = {
                let mut s5_state = self.s5_dd_state.lock();
                let h = evaluate_s5_sleeve_dd_brake(
                    s5_total_pnl,
                    eff_equity,
                    max_s5_dd_pct,
                    rebalance_now,
                    &mut s5_state,
                );
                (h, s5_state.0, s5_state.1)
            };
            if halted {
                tracing::warn!(
                    s5_total_pnl_usdc = s5_total_pnl,
                    eff_equity_usdc = eff_equity,
                    tradfi_sleeve_max_drawdown_pct = max_s5_dd_pct,
                    "Sleeve 5 TradFi drawdown brake active; halting new TradFi entries (crypto S1 unaffected)"
                );
            }
            self.sync_s5_dd_brake_alert(
                &cfg,
                halted,
                s5_total_pnl,
                s5_peak,
                max_s5_dd_pct,
                eff_equity,
                s5_cooldown_until,
                rebalance_now,
            );
            halted
        } else {
            *self.s5_dd_halted_prev.lock() = false;
            false
        };
        let min_entry_interval_sec = cfg.get_i64("min_entry_interval_sec", 150).max(0);
        let enable_scale_in_out_rebalance = cfg.get_bool("enable_scale_in_out_rebalance", true);
        let empty_cancelled = HashSet::new();
        let active_counts =
            count_partitioned_active_assets(&all_held, &all_ordered, &empty_cancelled);
        let has_tradfi_signal = hip3_tradfi_enabled
            || signal_out
                .signals
                .iter()
                .any(|s| s.event_trigger.as_deref() == Some(TRIGGER_TRADFI_REV_CARRY));
        let tradfi_has_slots =
            has_tradfi_signal && !s5_dd_halted && active_counts.tradfi < tradfi_max_positions;
        if active_counts.crypto >= max_open_positions
            && !tradfi_has_slots
            && (!enable_scale_in_out_rebalance || all_held.is_empty())
        {
            return Ok(report);
        }

        // Full 24h uncapped daily drawdown breaker (`R14-H1`, `P1-Acct`)
        let max_dd_pct = cfg
            .get_f64("max_daily_drawdown_pct", 0.15)
            .clamp(0.01, 0.90);
        if let Some((peak_24h, latest_equity)) = peak_latest_uncapped {
            if peak_24h.is_finite()
                && latest_equity.is_finite()
                && peak_24h > 0.0
                && latest_equity > 0.0
            {
                let dd_pct = (peak_24h - latest_equity) / peak_24h;
                let tripped = dd_pct >= max_dd_pct;
                self.sync_daily_drawdown_halt_alert(
                    &cfg,
                    tripped,
                    dd_pct.max(0.0) * 100.0,
                    max_dd_pct * 100.0,
                    peak_24h,
                    latest_equity,
                    "UNCAPPED_WALLET_EQUITY",
                    rebalance_now,
                );
                if tripped {
                    tracing::warn!(
                        latest_equity = latest_equity,
                        peak_24h = peak_24h,
                        drawdown_pct = dd_pct * 100.0,
                        max_daily_drawdown_pct = max_dd_pct * 100.0,
                        "Daily uncapped drawdown breaker tripped; halting new entries"
                    );
                    return Ok(report);
                }
            }
        }

        let signal_tf = normalize_signal_timeframe(&cfg.get_str("signal_timeframe", "4h"));
        let max_entries_per_bar = cfg.get_usize("max_entries_per_bar", 0);
        if max_entries_per_bar > 0 {
            let bar_ms = timeframe_to_ms(&signal_tf).unwrap_or(14_400_000);
            let bar_start_ms = rebalance_now - rebalance_now.rem_euclid(bar_ms);
            let entries_this_bar = self.db.count_entries_since(bar_start_ms).unwrap_or(0);
            if entries_this_bar >= max_entries_per_bar {
                tracing::info!(
                    entries_this_bar = entries_this_bar,
                    max_entries_per_bar = max_entries_per_bar,
                    bar_start_ms = bar_start_ms,
                    "Bar entry cap reached; halting new rebalance entries for current bar"
                );
                return Ok(report);
            }
        }

        let risk = RiskEngine::from_config_map(&cfg);
        let target_mult = cfg.target_leverage_multiplier();
        let active_chop_net_notional_usdc: f64 = all_held
            .iter()
            .filter(|h| chop_pids.contains(&h.position_id))
            .filter_map(|h| {
                let side = OrderSide::parse(&h.side).ok()?;
                let notional =
                    if h.committed_notional_usdc.is_finite() && h.committed_notional_usdc > 0.0 {
                        h.committed_notional_usdc
                    } else if h.entry_price.is_finite()
                        && h.entry_price > 0.0
                        && h.quantity.is_finite()
                        && h.quantity > 0.0
                    {
                        (h.entry_price * h.quantity).abs()
                    } else {
                        0.0
                    };
                Some(notional * side.sign())
            })
            .sum::<f64>()
            + all_ordered
                .iter()
                .filter(|o| chop_pids.contains(&o.position_id))
                .filter_map(|o| {
                    let side = OrderSide::parse(&o.side).ok()?;
                    Some(working_order_notional_usdc(o, target_mult) * side.sign())
                })
                .sum::<f64>();
        let (active_carry_long_count, active_carry_short_count) =
            count_active_carry_legs(&all_held, &all_ordered, &carry_pids);
        let is_chop_signal = |sig: &SleeveSignalInput| -> bool {
            sig.event_trigger.as_deref() == Some(TRIGGER_CHOP_CARRY_RV_PAIR)
        };
        let is_chop_hedge_signal = |sig: &SleeveSignalInput| -> bool {
            if !is_chop_signal(sig) {
                return false;
            }
            let sig_dir = if sig.target_weight >= 0.0 { 1.0 } else { -1.0 };
            active_chop_net_notional_usdc * sig_dir <= -0.5 * risk.limits.min_order_notional_usdc
        };
        let is_carry_signal = |sig: &SleeveSignalInput| -> bool {
            sig.event_trigger.as_deref() == Some(TRIGGER_CARRY_PAIR)
        };
        let is_carry_hedge_signal = |sig: &SleeveSignalInput| -> bool {
            is_carry_hedge_leg_signal(sig, active_carry_long_count, active_carry_short_count)
        };
        let has_hedge_candidate = signal_out.signals.iter().any(|sig| {
            let is_entry_action = sig.rebalance_action == ACTION_OPEN_LONG
                || sig.rebalance_action == ACTION_OPEN_SHORT
                || sig.rebalance_action == ACTION_FLIP
                || (enable_scale_in_out_rebalance && sig.rebalance_action == ACTION_INCREASE);
            is_entry_action && (is_chop_hedge_signal(sig) || is_carry_hedge_signal(sig))
        });

        let entry_interval_blocked = min_entry_interval_sec > 0
            && last_entry_ms_opt.is_some_and(|last_entry_ms| {
                rebalance_now.saturating_sub(last_entry_ms) < min_entry_interval_sec * 1000
            });
        if entry_interval_blocked && flipped_symbols.is_empty() && !has_hedge_candidate {
            return Ok(report);
        }

        let ledger = risk.evaluate_ledger_from_views(eff_equity, &all_held, &all_ordered);
        let unscaled_lev_cap = target_mult.min(risk.limits.max_gross_leverage_x);
        let eff_lev_cap = unscaled_lev_cap * dd_gross_mult;
        let max_allowed_gross_notional = eff_equity * eff_lev_cap;
        let unscaled_max_gross_notional = eff_equity * unscaled_lev_cap;
        let active_exp = compute_active_exposure_and_heat_with_catastrophe(
            Some(&self.db),
            &all_held,
            &all_ordered,
            target_mult,
            risk.limits.protective_stop_default_pct,
            None,
            risk.limits.signal_first_catastrophe_stop_enabled,
        );
        if active_exp.total_gross_notional_usdc >= max_allowed_gross_notional
            && (!tradfi_has_slots
                || active_exp.total_gross_notional_usdc >= unscaled_max_gross_notional)
        {
            return Ok(report);
        }
        let enforce_slot_spread_weight_cap = cfg.get_bool("enforce_slot_spread_weight_cap", false);
        let compute_max_per_pos_weight = |lev_cap: f64, gross_mult: f64| -> f64 {
            let base = risk.limits.max_single_asset_weight * gross_mult;
            if enforce_slot_spread_weight_cap {
                ((lev_cap / (max_open_positions as f64)) * 1.25).min(base)
            } else {
                base
            }
        };
        let max_per_pos_weight = compute_max_per_pos_weight(eff_lev_cap, dd_gross_mult);
        let unscaled_max_per_pos_weight = compute_max_per_pos_weight(unscaled_lev_cap, 1.0);

        let asset_map: HashMap<i64, ExchangeAsset> =
            assets.into_iter().map(|a| (a.id, a)).collect();

        let mut candidate_signals = signal_out.signals.clone();
        candidate_signals.sort_by(|a, b| {
            let a_prio = compute_rebalance_candidate_priority(
                a,
                a.rebalance_action == ACTION_FLIP && flipped_symbols.contains(&a.asset_id),
                is_chop_hedge_signal(a),
                is_carry_hedge_signal(a),
            );
            let b_prio = compute_rebalance_candidate_priority(
                b,
                b.rebalance_action == ACTION_FLIP && flipped_symbols.contains(&b.asset_id),
                is_chop_hedge_signal(b),
                is_carry_hedge_signal(b),
            );
            b_prio
                .cmp(&a_prio)
                .then_with(|| b.target_weight.abs().total_cmp(&a.target_weight.abs()))
        });

        let is_live_exchange = is_live_exchange_active(&self.db, &cfg);
        let is_live_market_data = is_live_market_data_active(&self.db, &cfg);
        if is_live_exchange && cfg.get_str("private_key", "").trim().is_empty() {
            tracing::error!(
                "private_key is empty/missing in live mode; refusing to place new rebalance orders"
            );
            return Ok(report);
        }
        let max_entry_spread_bps = cfg.get_f64("max_entry_spread_bps", 20.0).max(1.0);
        let max_entry_oracle_deviation_pct = cfg
            .get_f64("max_entry_oracle_deviation_pct", 0.015)
            .clamp(0.001, 0.25);
        let max_entry_mark_mid_bps = cfg
            .get_f64("max_entry_mark_mid_bps", 40.0)
            .clamp(0.0, 500.0);
        let min_l2_depth_mult = cfg
            .get_f64("min_entry_l2_depth_mult", DEFAULT_MIN_L2_DEPTH_MULT)
            .max(0.0);
        let min_l2_depth_usdc = cfg
            .get_f64("min_entry_l2_depth_usdc", DEFAULT_MIN_L2_DEPTH_USDC)
            .max(0.0);
        let maker_first_low_urgency = cfg.get_bool("maker_first_low_urgency_entries", true);
        let funding_entry_timing_enabled = cfg.get_bool("funding_entry_timing_enabled", true);
        let funding_entry_defer_min_rate = cfg
            .get_f64("funding_entry_defer_min_rate_hourly", 0.0001)
            .clamp(0.0, 0.05);
        let funding_entry_defer_window_sec = cfg
            .get_i64("funding_entry_defer_window_sec", 900)
            .clamp(0, 3600);
        let max_adverse_funding = cfg
            .get_f64("max_adverse_entry_funding_rate_hourly", 0.0003)
            .clamp(0.0, 0.05);
        let enable_funding_hold_cost_gate = cfg.get_bool("enable_funding_hold_cost_gate", true);
        let expected_directional_hold_hours = cfg
            .get_f64("expected_directional_hold_hours", 4.0)
            .clamp(1.0, 168.0);
        let walk_cost_impact_coeff_bps = cfg
            .get_f64("walk_cost_impact_coeff_bps", 8.0)
            .clamp(0.0, 100.0);
        let enable_twap_execution = cfg.get_bool("enable_twap_execution", true);
        let twap_min_notional_usdc = cfg
            .get_f64("twap_min_notional_usdc", 50_000.0)
            .clamp(100.0, 1e9);
        let twap_min_depth_fraction = cfg
            .get_f64("twap_min_depth_fraction", 0.05)
            .clamp(0.005, 1.0);
        let twap_duration_minutes =
            cfg.get_i64("twap_duration_minutes", 15).clamp(5, 10_080) as u32;
        let twap_randomize = cfg.get_bool("twap_randomize", true);
        let enable_scale_order_entries = cfg.get_bool("enable_scale_order_entries", true);
        let cached_predicted_fundings = self.watcher.cached_predicted_fundings();
        let cov_bar_limit = if signal_tf == "1h" { 720 } else { 180 };
        let mut cov_bars_by_asset: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for &aid in active_exp.signed_notional_by_asset_usdc.keys() {
            if active_exp.tradfi_asset_ids.contains(&aid) {
                continue;
            }
            let bars = self
                .db
                .get_ohlcv_bars(aid, &signal_tf, cov_bar_limit)
                .unwrap_or_default();
            if !bars.is_empty() {
                cov_bars_by_asset.insert(aid, bars);
            }
        }
        let mut l2_depth_checks: usize = 0;

        // 3. Place at most 1 new WORKING order per cycle under per-asset in-flight guard (`R14-H2`, `R14-L12`, `R14-W2`)
        for sig in &candidate_signals {
            if report.working_orders_placed >= 1 {
                break;
            }
            let Some(asset) = asset_map.get(&sig.asset_id) else {
                continue;
            };
            if sig.rebalance_action == ACTION_COOLDOWN_BLOCKED {
                Self::record_cooldown_blocked(&mut report, &asset.symbol);
                continue;
            }
            let is_scale_in_action =
                enable_scale_in_out_rebalance && sig.rebalance_action == ACTION_INCREASE;
            if sig.rebalance_action != ACTION_OPEN_LONG
                && sig.rebalance_action != ACTION_OPEN_SHORT
                && sig.rebalance_action != ACTION_FLIP
                && !is_scale_in_action
            {
                continue;
            }
            let is_chop_sig = is_chop_signal(sig);
            let is_chop_hedge_leg = is_chop_hedge_signal(sig);
            let is_carry_sig = is_carry_signal(sig);
            let is_carry_hedge_leg = is_carry_hedge_signal(sig);
            let is_tradfi_sig = !is_chop_sig
                && !is_carry_sig
                && (sig.event_trigger.as_deref() == Some(TRIGGER_TRADFI_REV_CARRY)
                    || is_hip3_tradfi_coin(&asset.coin));
            if is_tradfi_sig && s5_dd_halted {
                continue;
            }
            if !is_scale_in_action
                && !has_partitioned_entry_slot(
                    is_tradfi_sig,
                    active_counts,
                    max_open_positions,
                    tradfi_max_positions,
                )
            {
                continue;
            }
            let is_confirmed_flip =
                sig.rebalance_action == ACTION_FLIP && flipped_symbols.contains(&sig.asset_id);
            if !is_scale_in_action && is_carry_sig {
                let partner_id_opt = signal_out
                    .carry_partner_by_asset
                    .get(&sig.asset_id)
                    .copied();
                if closed_unhedged_carry_assets.contains(&sig.asset_id)
                    || partner_id_opt.is_some_and(|pid| closed_unhedged_carry_assets.contains(&pid))
                {
                    continue;
                }
                if !is_carry_hedge_leg {
                    let Some(partner_id) = partner_id_opt else {
                        continue;
                    };
                    let sig_sign = if sig.target_weight > 0.0 {
                        1.0
                    } else if sig.target_weight < 0.0 {
                        -1.0
                    } else {
                        0.0
                    };
                    let partner_active_opposite = sig_sign != 0.0
                        && (all_held.iter().any(|h| {
                            h.asset_id == partner_id
                                && carry_pids.contains(&h.position_id)
                                && OrderSide::parse(&h.side)
                                    .ok()
                                    .is_some_and(|s| s.sign() * sig_sign < 0.0)
                        }) || all_ordered.iter().any(|o| {
                            o.asset_id == partner_id
                                && carry_pids.contains(&o.position_id)
                                && OrderSide::parse(&o.side)
                                    .ok()
                                    .is_some_and(|s| s.sign() * sig_sign < 0.0)
                        }));
                    if !partner_active_opposite {
                        if !has_capacity_for_new_carry_pair(
                            active_counts.crypto,
                            0,
                            max_open_positions,
                        ) {
                            continue;
                        }
                        if !asset_map.contains_key(&partner_id)
                            || all_held.iter().any(|h| h.asset_id == partner_id)
                            || all_ordered.iter().any(|o| o.asset_id == partner_id)
                        {
                            continue;
                        }
                        let partner_signal_openable = signal_out.signals.iter().any(|p| {
                            p.asset_id == partner_id
                                && p.rebalance_action != ACTION_COOLDOWN_BLOCKED
                                && (p.rebalance_action == ACTION_OPEN_LONG
                                    || p.rebalance_action == ACTION_OPEN_SHORT)
                                && p.event_trigger.as_deref() == Some(TRIGGER_CARRY_PAIR)
                                && sig.target_weight * p.target_weight < 0.0
                        });
                        if !partner_signal_openable {
                            continue;
                        }
                        match self.db.is_asset_in_cooldown(partner_id) {
                            Ok(false) => {}
                            Ok(true) => continue,
                            Err(err) => {
                                tracing::error!(
                                    asset_id = asset.id,
                                    partner_asset_id = partner_id,
                                    error = %err,
                                    "is_asset_in_cooldown DB check for carry partner failed; failing closed"
                                );
                                continue;
                            }
                        }
                    }
                }
            }
            if let Some(weakest_idx) = frozen_weakest_sleeve {
                if !is_carry_hedge_leg
                    && !is_chop_hedge_leg
                    && !is_tradfi_sig
                    && !is_confirmed_flip
                    && dominant_sleeve_index(sig) == weakest_idx
                {
                    tracing::debug!(
                        symbol = %asset.symbol,
                        weakest_sleeve = weakest_idx,
                        "Graduated drawdown Tier 2: blocking entry from frozen weakest sleeve"
                    );
                    continue;
                }
            }
            if entry_interval_blocked
                && !is_confirmed_flip
                && !is_chop_hedge_leg
                && !is_carry_hedge_leg
            {
                continue;
            }
            if is_scale_in_action && all_ordered.iter().any(|o| o.asset_id == asset.id) {
                continue;
            }

            // R14-L12: Fail closed on DB errors when checking cooldown or active position
            match self.db.is_asset_in_cooldown(asset.id) {
                Ok(true) => {
                    Self::record_cooldown_blocked(&mut report, &asset.symbol);
                    continue;
                }
                Ok(false) => {}
                Err(err) => {
                    tracing::error!(
                        asset_id = asset.id,
                        symbol = %asset.symbol,
                        error = %err,
                        "is_asset_in_cooldown DB check failed; failing closed"
                    );
                    continue;
                }
            }
            let (existing_open_weight_opt, scale_in_open_pos_opt): (
                Option<f64>,
                Option<PositionRecord>,
            ) = match self.db.list_active_positions_for_asset(asset.id) {
                Ok(active_rows) => {
                    if is_scale_in_action {
                        if active_rows.len() != 1 {
                            continue;
                        }
                        let open_row = &active_rows[0];
                        if PositionStatus::parse(&open_row.status) != PositionStatus::Open {
                            continue;
                        }
                        if self
                            .priority_monitor
                            .passive_closes
                            .get(open_row.id)
                            .is_some()
                        {
                            continue;
                        }
                        let Ok(open_side) = OrderSide::parse(&open_row.side) else {
                            continue;
                        };
                        if open_side.sign() * sig.target_weight <= 0.0 {
                            continue;
                        }
                        let asset_signed_notional = active_exp
                            .signed_notional_by_asset_usdc
                            .get(&asset.id)
                            .copied()
                            .unwrap_or_else(|| {
                                open_row.filled_quantity * asset.mark_price * open_side.sign()
                            });
                        let computed_w = asset_signed_notional / eff_equity.max(100.0);
                        let eff_cur_w = if computed_w.abs() > sig.current_weight.abs() {
                            computed_w
                        } else if sig.current_weight.abs() > 1e-9 {
                            sig.current_weight
                        } else {
                            computed_w
                        };
                        (Some(eff_cur_w), Some(open_row.clone()))
                    } else if !active_rows.is_empty() {
                        continue;
                    } else {
                        (None, None)
                    }
                }
                Err(err) => {
                    tracing::error!(
                        asset_id = asset.id,
                        symbol = %asset.symbol,
                        error = %err,
                        "list_active_positions_for_asset DB check failed; failing closed"
                    );
                    continue;
                }
            };

            let Some(_entry_guard) =
                InFlightIdGuard::try_acquire(&self.in_flight_entry_assets, asset.id)
            else {
                continue;
            };

            let scoped_risk_storage;
            let eff_risk: &RiskEngine = if is_chop_sig {
                scoped_risk_storage = RiskEngine::new(risk.limits.for_chop_carry_rv());
                &scoped_risk_storage
            } else if is_carry_sig {
                scoped_risk_storage = RiskEngine::new(risk.limits.for_carry_pair());
                &scoped_risk_storage
            } else if is_tradfi_sig {
                scoped_risk_storage = RiskEngine::new(risk.limits.for_tradfi_sleeve());
                &scoped_risk_storage
            } else {
                &risk
            };
            let atr_opt = if is_chop_sig || is_carry_sig {
                None
            } else {
                resolve_signal_matched_atr_unlocked_with_tradfi(
                    &self.db,
                    &self.http,
                    Some(asset),
                    asset.id,
                    &cfg,
                    asset.mark_price,
                    eff_risk.limits.protective_stop_default_pct,
                    is_tradfi_sig,
                )
            };

            if let Some(ref open_row) = scale_in_open_pos_opt {
                let candidate_px = if asset.mid_price > 0.0 {
                    asset.mid_price
                } else if asset.mark_price > 0.0 {
                    asset.mark_price
                } else {
                    sig.mark_price
                };
                if let Err(err) = check_scale_in_spacing_for_open_position(
                    &self.db,
                    &self.chaser,
                    open_row,
                    candidate_px,
                    atr_opt,
                    &cfg,
                ) {
                    tracing::debug!(
                        position_id = open_row.id,
                        symbol = %asset.symbol,
                        error = %err,
                        "Skipping ACTION_INCREASE scale-in due to minimum price spacing guard"
                    );
                    continue;
                }
            }

            let eff_dd_mult = if is_tradfi_sig { 1.0 } else { dd_gross_mult };
            let eff_max_per_pos_weight = if is_tradfi_sig {
                unscaled_max_per_pos_weight
            } else {
                max_per_pos_weight
            };
            let eff_max_gross_notional = if is_tradfi_sig {
                unscaled_max_gross_notional
            } else {
                max_allowed_gross_notional
            };
            let capped_target_weight = (sig.target_weight * eff_dd_mult)
                .clamp(-eff_max_per_pos_weight, eff_max_per_pos_weight);
            let effective_current_weight = if is_confirmed_flip {
                0.0
            } else if is_scale_in_action {
                existing_open_weight_opt.unwrap_or(sig.current_weight)
            } else {
                sig.current_weight
            };
            let mut plan = eff_risk.size_working_order_from_weights(
                asset,
                capped_target_weight,
                effective_current_weight,
                sig.w_s1_carry_mom,
                sig.w_s2_trend_breakout,
                sig.w_s3_event_reversion,
                &ledger,
                atr_opt,
            );
            if !plan.approved {
                continue;
            }

            let existing_asset_gross = if is_confirmed_flip {
                0.0
            } else {
                active_exp
                    .gross_by_asset_usdc
                    .get(&asset.id)
                    .copied()
                    .unwrap_or(0.0)
            };
            let sizing_equity = ledger.total_equity_usdc.max(eff_equity);
            if existing_asset_gross + plan.target_notional_usdc
                > sizing_equity * eff_max_per_pos_weight + 1e-2
            {
                continue;
            }

            if active_exp.total_gross_notional_usdc + plan.target_notional_usdc
                > eff_max_gross_notional + 1e-2
            {
                continue;
            }

            let ref_entry_px = if asset.mid_price > 0.0 {
                asset.mid_price
            } else {
                asset.mark_price
            };
            let prosp_stop_risk = if eff_risk.limits.signal_first_catastrophe_stop_enabled
                && !is_chop_sig
                && !is_carry_sig
                && !is_tradfi_sig
                && ref_entry_px > 0.0
            {
                aegis_risk::resolve_stop_distance(
                    ref_entry_px,
                    atr_opt,
                    asset.tick_size,
                    &eff_risk.limits,
                ) * plan.requested_quantity
            } else if plan.protective_stop_px > 0.0 && ref_entry_px > 0.0 {
                (ref_entry_px - plan.protective_stop_px).abs() * plan.requested_quantity
            } else {
                plan.target_notional_usdc * eff_risk.limits.protective_stop_default_pct
            };
            let heat_risks = active_exp.partitioned_heat_risks(is_tradfi_sig, prosp_stop_risk);
            if eff_risk
                .check_portfolio_heat_and_gross_at_fill_with_risks(
                    sizing_equity,
                    active_exp.total_gross_notional_usdc + plan.target_notional_usdc,
                    &heat_risks,
                )
                .is_err()
            {
                continue;
            }

            // v2.2 Empirical 30-day Covariance Portfolio Sigma Gate (isolated to crypto assets;
            // S5 TradFi candidates bypass and do not enter crypto's covariance exposures/bars)
            if !is_tradfi_sig {
                if let std::collections::hash_map::Entry::Vacant(e) =
                    cov_bars_by_asset.entry(asset.id)
                {
                    let bars = self
                        .db
                        .get_ohlcv_bars(asset.id, &signal_tf, cov_bar_limit)
                        .unwrap_or_default();
                    if !bars.is_empty() {
                        e.insert(bars);
                    }
                }
                if !cov_bars_by_asset.is_empty() {
                    let mut cov_signed_exposures = active_exp.crypto_signed_exposures();
                    if is_confirmed_flip {
                        cov_signed_exposures.remove(&asset.id);
                    }
                    match apply_covariance_sigma_gate(
                        eff_risk,
                        sizing_equity,
                        &cov_signed_exposures,
                        asset.id,
                        plan.side,
                        plan.requested_quantity,
                        plan.limit_price,
                        asset.lot_step_size,
                        asset.sz_decimals,
                        &cov_bars_by_asset,
                    ) {
                        Ok((approved_qty, approved_notional)) => {
                            if approved_qty + 1e-12 < plan.requested_quantity
                                && plan.requested_quantity > 1e-12
                            {
                                let ratio =
                                    (approved_qty / plan.requested_quantity).clamp(0.0, 1.0);
                                plan.requested_quantity = approved_qty;
                                plan.target_notional_usdc = approved_notional;
                                plan.reserved_margin_usdc =
                                    round_dp(plan.reserved_margin_usdc * ratio, 4);
                                plan.portfolio_weight = round_dp(plan.portfolio_weight * ratio, 4);
                                plan.s1_weight_contrib =
                                    round_dp(plan.s1_weight_contrib * ratio, 4);
                                plan.s2_weight_contrib =
                                    round_dp(plan.s2_weight_contrib * ratio, 4);
                                plan.s3_weight_contrib =
                                    round_dp(plan.s3_weight_contrib * ratio, 4);
                            }
                        }
                        Err(reason) => {
                            tracing::debug!(
                                symbol = %asset.symbol,
                                reason = %reason,
                                "Blocking candidate due to empirical 30d portfolio covariance sigma cap"
                            );
                            continue;
                        }
                    }
                }
            }

            // Compute fractional TP and stop distances for hold-cost & walk-cost gates
            let tp_dist_frac = if plan.take_profit_px > 0.0 && plan.limit_price > 0.0 {
                (plan.take_profit_px - plan.limit_price).abs() / plan.limit_price
            } else {
                plan.tp_distance_pct / 100.0
            };
            let stop_dist_frac = if eff_risk.limits.signal_first_catastrophe_stop_enabled
                && !is_chop_sig
                && !is_carry_sig
                && !is_tradfi_sig
                && plan.limit_price > 0.0
            {
                aegis_risk::resolve_stop_distance(
                    plan.limit_price,
                    atr_opt,
                    asset.tick_size,
                    &eff_risk.limits,
                ) / plan.limit_price
            } else if plan.protective_stop_px > 0.0 && plan.limit_price > 0.0 {
                (plan.limit_price - plan.protective_stop_px).abs() / plan.limit_price
            } else {
                plan.stop_distance_pct / 100.0
            };

            let is_fresh_directional_s1_s2 = !is_scale_in_action
                && !is_confirmed_flip
                && !is_chop_sig
                && !is_carry_sig
                && sig.w_s3_event_reversion.abs() < 1e-6
                && (sig.w_s1_carry_mom.abs() > 1e-6 || sig.w_s2_trend_breakout.abs() > 1e-6);

            // v2.2 Hold-Cost vs Gross-Edge Gate on fresh directional S1/S2 entries
            if enable_funding_hold_cost_gate && is_fresh_directional_s1_s2 {
                let expected_hourly_funding = cached_predicted_fundings
                    .get(&asset.coin.to_ascii_uppercase())
                    .copied()
                    .filter(|v| v.is_finite())
                    .unwrap_or(asset.funding_rate_hourly);
                if !passes_funding_hold_cost_gate(
                    plan.side,
                    expected_hourly_funding,
                    expected_directional_hold_hours,
                    tp_dist_frac,
                    stop_dist_frac,
                ) {
                    tracing::debug!(
                        symbol = %asset.symbol,
                        side = plan.side.as_str(),
                        expected_hourly_funding = expected_hourly_funding,
                        hold_hours = expected_directional_hold_hours,
                        "Skipping S1/S2 directional entry where projected funding hold cost exceeds 50% gross edge"
                    );
                    continue;
                }
            }

            if max_adverse_funding > 0.0
                && !is_confirmed_flip
                && !is_carry_hedge_leg
                && sig.w_s3_event_reversion.abs() < 1e-6
            {
                let signed_funding = plan.side.sign() * asset.funding_rate_hourly;
                if signed_funding.is_finite() && signed_funding >= max_adverse_funding {
                    tracing::debug!(
                        symbol = %asset.symbol,
                        side = plan.side.as_str(),
                        funding_rate_hourly = asset.funding_rate_hourly,
                        max_adverse_funding = max_adverse_funding,
                        "W4: Blocking S1/S2 entry into severe adverse hourly funding carry"
                    );
                    continue;
                }
            }

            if funding_entry_timing_enabled
                && !is_confirmed_flip
                && !is_chop_hedge_leg
                && !is_carry_hedge_leg
            {
                let signed_funding = plan.side.sign() * asset.funding_rate_hourly;
                let ms_to_settlement = 3_600_000_i64 - rebalance_now.rem_euclid(3_600_000);
                if signed_funding.is_finite()
                    && signed_funding >= funding_entry_defer_min_rate
                    && ms_to_settlement <= funding_entry_defer_window_sec * 1000
                {
                    tracing::debug!(
                        symbol = %asset.symbol,
                        side = plan.side.as_str(),
                        funding_rate_hourly = asset.funding_rate_hourly,
                        ms_to_settlement = ms_to_settlement,
                        defer_window_sec = funding_entry_defer_window_sec,
                        "N6: Deferring adverse-funding entry immediately before UTC :00 settlement"
                    );
                    continue;
                }
            }

            let reason = sig
                .event_trigger
                .clone()
                .unwrap_or_else(|| sig.rebalance_action.clone());
            let is_high_urgency_entry = is_high_urgency_rebalance_entry(
                sig,
                is_confirmed_flip,
                is_chop_hedge_leg,
                is_carry_hedge_leg,
            );
            let entry_urgency = resolve_rebalance_entry_urgency(
                sig,
                maker_first_low_urgency,
                is_confirmed_flip,
                is_chop_hedge_leg,
                is_carry_hedge_leg,
            );

            let mut live_book_opt: Option<L2BookDepthSnapshot> = None;
            if is_live_market_data {
                let thresholds = EntryGateThresholds {
                    max_spread_bps: max_entry_spread_bps,
                    max_oracle_deviation_pct: max_entry_oracle_deviation_pct,
                    max_mark_mid_bps: max_entry_mark_mid_bps,
                    min_l2_depth_mult,
                    min_l2_depth_usdc,
                };
                match self.check_live_entry_gates_unlocked(
                    asset,
                    plan.target_notional_usdc,
                    thresholds,
                    &cfg,
                    &mut l2_depth_checks,
                ) {
                    Ok(book) => {
                        live_book_opt = Some(book);
                    }
                    Err(should_break) => {
                        if should_break {
                            break;
                        }
                        continue;
                    }
                }
            }

            // v2.2 Walk-Cost L2 Depth Sizing & Native TWAP / Passive Scale-Order Routing
            if let Some(book) = live_book_opt {
                let side_depth_15bps = if plan.side.is_buy() {
                    book.ask_depth_15bps_usdc
                } else {
                    book.bid_depth_15bps_usdc
                };
                let expected_edge_bps =
                    (tp_dist_frac * 0.44 - stop_dist_frac * 0.56).max(0.0018) * 10_000.0;
                let (single_shot_capped_notional, should_use_twap) =
                    cap_order_notional_by_walk_cost(
                        plan.target_notional_usdc,
                        book.spread_bps,
                        side_depth_15bps,
                        walk_cost_impact_coeff_bps,
                        expected_edge_bps,
                        twap_min_notional_usdc,
                        twap_min_depth_fraction,
                    );

                let pk = cfg.get_str("private_key", "");
                let wallet = cfg.get_str("wallet_address", "");

                if is_live_exchange
                    && should_route_twap_entry(
                        enable_twap_execution,
                        should_use_twap,
                        plan.target_notional_usdc,
                        twap_min_notional_usdc,
                        entry_urgency,
                        is_high_urgency_entry,
                        is_chop_sig,
                        is_carry_sig,
                        !pk.trim().is_empty(),
                    )
                {
                    let cross_ok = is_scale_in_action
                        || !cfg.get_bool("enforce_cross_margin_before_entry", true)
                        || self
                            .http
                            .ensure_asset_cross_margin(asset, &wallet, &pk, Some(&self.db), &cfg)
                            .is_ok();
                    if cross_ok {
                        if let Ok(twap_wire) = build_twap_order_wire(
                            asset.asset_index,
                            plan.side.is_buy(),
                            plan.requested_quantity,
                            plan.limit_price,
                            asset.lot_step_size,
                            asset.sz_decimals,
                            false,
                            twap_duration_minutes,
                            twap_randomize,
                        ) {
                            match self
                                .http
                                .submit_twap_order(twap_wire, &pk, Some(&self.db), &cfg)
                            {
                                Ok(resp)
                                    if resp.get("status").and_then(Value::as_str) == Some("ok")
                                        && resp
                                            .pointer("/response/type")
                                            .and_then(Value::as_str)
                                            == Some("twapOrder")
                                        && resp
                                            .pointer("/response/data/status/error")
                                            .is_none()
                                        && resp
                                            .pointer("/response/data/status/running/twapId")
                                            .is_some() =>
                                {
                                    let twap_oid = resp
                                        .pointer("/response/data/status/running/twapId")
                                        .and_then(|v| {
                                            v.as_u64()
                                                .map(|n| format!("twap:{n}"))
                                                .or_else(|| v.as_str().map(|s| format!("twap:{s}")))
                                        });
                                    let coid = format!(
                                        "v2-twap-{}-{}-{}",
                                        asset.coin.to_ascii_lowercase(),
                                        plan.side.as_str().to_ascii_lowercase(),
                                        rebalance_now
                                    );
                                    let pos_id_res = {
                                        let _guard = acquire_execution_lock();
                                        let res =
                                            self.db.create_working_order(&WorkingOrderInput {
                                                asset_id: asset.id,
                                                client_order_id: coid,
                                                side: plan.side,
                                                limit_price: plan.limit_price,
                                                requested_quantity: plan.requested_quantity,
                                                reserved_margin_usdc: plan.reserved_margin_usdc,
                                                portfolio_weight: plan.portfolio_weight,
                                                s1_weight_contrib: plan.s1_weight_contrib,
                                                s2_weight_contrib: plan.s2_weight_contrib,
                                                s3_weight_contrib: plan.s3_weight_contrib,
                                                protective_stop_px: plan.protective_stop_px,
                                                take_profit_px: (plan.take_profit_px > 0.0)
                                                    .then_some(plan.take_profit_px),
                                                exchange_order_id: twap_oid.clone(),
                                                reason: reason.clone(),
                                            });
                                        if res.is_ok() {
                                            let _ = self
                                                .db
                                                .record_position_entry_timestamp_ms(now_ms());
                                            let _ =
                                                self.db.set_asset_priority_watch(asset.id, true);
                                        }
                                        res
                                    };
                                    if let Ok(pos_id) = pos_id_res {
                                        let _ = self.db.log_telemetry(
                                            "INFO",
                                            "execution.engine",
                                            &format!(
                                                "Routed {} {} entry via native Hyperliquid TWAP ({}m, notional=${:.2}, oid={:?})",
                                                asset.symbol,
                                                plan.side.as_str(),
                                                twap_duration_minutes,
                                                plan.target_notional_usdc,
                                                twap_oid
                                            ),
                                            None,
                                        );
                                        report.working_orders_placed += 1;
                                        report.placed_position_ids.push(pos_id);
                                        break;
                                    }
                                }
                                Ok(resp) => {
                                    tracing::warn!(
                                        symbol = %asset.symbol,
                                        response = %resp,
                                        "Native TWAP submission returned non-ok status; falling back to single-shot walk-cost sizing"
                                    );
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        symbol = %asset.symbol,
                                        error = %err,
                                        "Native TWAP submission failed; falling back to single-shot walk-cost sizing"
                                    );
                                }
                            }
                        }
                    }
                }

                // Single-shot walk-cost capping when not routed via TWAP
                if single_shot_capped_notional + 1e-6 < plan.target_notional_usdc {
                    if single_shot_capped_notional < eff_risk.limits.min_order_notional_usdc {
                        tracing::debug!(
                            symbol = %asset.symbol,
                            capped_notional = single_shot_capped_notional,
                            min_notional = eff_risk.limits.min_order_notional_usdc,
                            "Walk-cost cap reduced notional below min_order_notional_usdc; skipping candidate"
                        );
                        continue;
                    }
                    let capped_qty = snap_to_lot(
                        single_shot_capped_notional / plan.limit_price,
                        asset.lot_step_size,
                        asset.sz_decimals,
                        true,
                    );
                    let capped_notional = round_dp(capped_qty * plan.limit_price, 4);
                    if capped_qty <= 0.0
                        || capped_notional < eff_risk.limits.min_order_notional_usdc
                    {
                        continue;
                    }
                    let ratio = (capped_qty / plan.requested_quantity.max(1e-12)).clamp(0.0, 1.0);
                    plan.requested_quantity = capped_qty;
                    plan.target_notional_usdc = capped_notional;
                    plan.reserved_margin_usdc = round_dp(plan.reserved_margin_usdc * ratio, 4);
                    plan.portfolio_weight = round_dp(plan.portfolio_weight * ratio, 4);
                    plan.s1_weight_contrib = round_dp(plan.s1_weight_contrib * ratio, 4);
                    plan.s2_weight_contrib = round_dp(plan.s2_weight_contrib * ratio, 4);
                    plan.s3_weight_contrib = round_dp(plan.s3_weight_contrib * ratio, 4);
                }

                // Passive laddered ALO scale-order routing on low-urgency trend entries when enabled
                if is_live_exchange
                    && should_route_scale_order_entry(
                        enable_scale_order_entries,
                        is_high_urgency_entry,
                        is_chop_sig,
                        is_carry_sig,
                        sig.w_s2_trend_breakout,
                        plan.target_notional_usdc,
                        eff_risk.limits.min_order_notional_usdc,
                    )
                    && !pk.trim().is_empty()
                {
                    let cross_ok = is_scale_in_action
                        || !cfg.get_bool("enforce_cross_margin_before_entry", true)
                        || self
                            .http
                            .ensure_asset_cross_margin(asset, &wallet, &pk, Some(&self.db), &cfg)
                            .is_ok();
                    if cross_ok {
                        let l2_mid = (book.best_bid + book.best_ask) * 0.5;
                        let levels = ((plan.target_notional_usdc
                            / eff_risk.limits.min_order_notional_usdc.max(10.0))
                        .floor() as usize)
                            .clamp(2, 4);
                        let scale_prefix = format!(
                            "v2-scale-{}-{}-{}",
                            asset.coin.to_ascii_lowercase(),
                            plan.side.as_str().to_ascii_lowercase(),
                            rebalance_now
                        );
                        let scale_wires = build_scale_order_wires(
                            asset.asset_index,
                            plan.side.is_buy(),
                            plan.requested_quantity,
                            l2_mid,
                            asset.tick_size,
                            asset.lot_step_size,
                            asset.sz_decimals,
                            levels,
                            2.0,
                            12.0,
                            false,
                            Some(&scale_prefix),
                        );
                        if !scale_wires.is_empty() {
                            if let Ok(scale_resp) = self.http.submit_scale_orders_batch(
                                scale_wires,
                                &pk,
                                Some(&self.db),
                                &cfg,
                            ) {
                                let accepted = scale_resp
                                    .get("accepted")
                                    .and_then(Value::as_u64)
                                    .unwrap_or(0);
                                if accepted > 0 {
                                    let accepted_oids: Vec<u64> = scale_resp
                                        .get("acks")
                                        .and_then(Value::as_array)
                                        .map(|arr| {
                                            arr.iter()
                                                .filter(|a| {
                                                    a.get("accepted").and_then(Value::as_bool)
                                                        == Some(true)
                                                })
                                                .filter_map(|a| {
                                                    aegis_core::parse_hl_oid(
                                                        a.get("exchange_order_id")
                                                            .and_then(Value::as_str),
                                                    )
                                                    .or_else(|| {
                                                        a.get("exchange_order_id")
                                                            .and_then(Value::as_u64)
                                                            .filter(|&o| o > 0)
                                                    })
                                                })
                                                .collect()
                                        })
                                        .unwrap_or_default();
                                    let first_oid =
                                        accepted_oids.first().map(|o| format!("hl-{o}"));
                                    let pos_id_res = {
                                        let _guard = acquire_execution_lock();
                                        let res =
                                            self.db.create_working_order(&WorkingOrderInput {
                                                asset_id: asset.id,
                                                client_order_id: scale_prefix,
                                                side: plan.side,
                                                limit_price: plan.limit_price,
                                                requested_quantity: plan.requested_quantity,
                                                reserved_margin_usdc: plan.reserved_margin_usdc,
                                                portfolio_weight: plan.portfolio_weight,
                                                s1_weight_contrib: plan.s1_weight_contrib,
                                                s2_weight_contrib: plan.s2_weight_contrib,
                                                s3_weight_contrib: plan.s3_weight_contrib,
                                                protective_stop_px: plan.protective_stop_px,
                                                take_profit_px: (plan.take_profit_px > 0.0)
                                                    .then_some(plan.take_profit_px),
                                                exchange_order_id: first_oid,
                                                reason: reason.clone(),
                                            });
                                        if res.is_ok() {
                                            let _ = self
                                                .db
                                                .record_position_entry_timestamp_ms(now_ms());
                                            let _ =
                                                self.db.set_asset_priority_watch(asset.id, true);
                                        }
                                        res
                                    };
                                    if let Ok(pos_id) = pos_id_res {
                                        self.chaser
                                            .register_scale_order_oids(pos_id, accepted_oids);
                                        report.working_orders_placed += 1;
                                        report.placed_position_ids.push(pos_id);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            let pair_group_id = is_carry_sig.then(|| {
                resolve_carry_pair_group_id(
                    asset.id,
                    plan.side,
                    signal_out.carry_partner_by_asset.get(&asset.id).copied(),
                    &all_held,
                    &all_ordered,
                    &carry_pids,
                    rebalance_now,
                )
            });
            if let Ok(pos_id) = self.chaser.place_working_order_with_pair_group(
                &NewWorkingOrderRequest {
                    asset: asset.clone(),
                    side: plan.side,
                    requested_quantity: plan.requested_quantity,
                    reserved_margin_usdc: plan.reserved_margin_usdc,
                    portfolio_weight: plan.portfolio_weight,
                    s1_weight_contrib: plan.s1_weight_contrib,
                    s2_weight_contrib: plan.s2_weight_contrib,
                    s3_weight_contrib: plan.s3_weight_contrib,
                    protective_stop_px: plan.protective_stop_px,
                    reason,
                    bypass_entry_interval: is_confirmed_flip
                        || is_chop_hedge_leg
                        || is_carry_hedge_leg,
                    entry_urgency,
                    is_scale_in: is_scale_in_action,
                },
                pair_group_id.as_deref(),
            ) {
                report.working_orders_placed += 1;
                report.placed_position_ids.push(pos_id);
                break;
            }
        }

        Ok(report)
    }

    /// Computes and persists a unified [`PortfolioSnapshot`] under a short DB lock (`<2ms`),
    /// capturing both effective (`total_equity_usdc`) and raw (`uncapped_equity_usdc`) equity (`P1-Acct`).
    pub fn record_portfolio_snapshot(
        &self,
        base_equity_override: Option<f64>,
        signal_out: Option<&SignalCycleOutput>,
    ) -> Result<PortfolioSnapshot> {
        let _exec_guard = acquire_execution_lock();
        let cfg = self.db.load_config()?;
        let risk = RiskEngine::from_config_map(&cfg);
        let held = self.db.get_assets_held()?;
        let ordered = self.db.get_assets_ordered()?;
        let assets = self.db.list_exchange_assets()?;

        let (ledger, uncapped_equity_usdc) = if cfg.execution_mode().is_live_or_testnet() {
            let eff_live_eq =
                Self::resolve_live_base_equity_usdc(&cfg, self.db.is_ephemeral_test_db())
                    .or_else(|| base_equity_override.filter(|&v| v > 0.0))
                    .unwrap_or_else(|| cfg.get_f64("initial_paper_equity_usdc", 10_000.0));
            let mut l = risk.evaluate_ledger_from_views(eff_live_eq, &held, &ordered);
            let tot_eq = round_dp(eff_live_eq.max(0.0), 4);
            let synced_at = cfg.get_i64("live_exchange_equity_synced_at_ms", 0);
            let uncapped = cfg
                .synced_live_equity_usdc()
                .map(|v| round_dp(v, 4))
                .unwrap_or(tot_eq);
            let eff_lev = cfg.target_leverage_multiplier().clamp(1.0, 20.0);
            let committed_margin_used = l.committed_notional_usdc / eff_lev;
            let budget_idle =
                (tot_eq - committed_margin_used - l.reserved_order_cash_usdc).max(0.0);
            let avail_cash = if synced_at > 0 {
                let withdrawable = cfg
                    .get_f64("live_exchange_withdrawable_usdc", budget_idle)
                    .max(0.0);
                budget_idle.min(withdrawable)
            } else {
                budget_idle
            };
            l.total_equity_usdc = tot_eq;
            l.available_cash_usdc = round_dp(avail_cash, 4);
            if tot_eq > 1e-6 {
                l.gross_leverage_x = round_dp(l.committed_notional_usdc / tot_eq, 4);
                l.net_leverage_x = round_dp(l.net_notional_usdc / tot_eq, 4);
            } else if l.committed_notional_usdc > 0.0 {
                let net_sign = if l.net_notional_usdc > 0.0 {
                    1.0
                } else if l.net_notional_usdc < 0.0 {
                    -1.0
                } else {
                    0.0
                };
                l.gross_leverage_x = 999.99;
                l.net_leverage_x = net_sign * 999.99;
            } else {
                l.gross_leverage_x = 0.0;
                l.net_leverage_x = 0.0;
            }
            (l, uncapped)
        } else {
            let closed_realized_pnl: f64 = self.db.sum_realized_pnl_usdc().unwrap_or(0.0);
            let open_unbooked_ff: f64 = self
                .db
                .sum_open_unbooked_fees_funding_usdc()
                .unwrap_or(0.0);
            let seed_equity = base_equity_override
                .filter(|&v| v > 0.0)
                .unwrap_or_else(|| cfg.get_f64("initial_paper_equity_usdc", 10_000.0));
            let base_cash_equity =
                (seed_equity + closed_realized_pnl + open_unbooked_ff).max(100.0);
            let l = risk.evaluate_ledger_from_views(base_cash_equity, &held, &ordered);
            let uncapped = l.total_equity_usdc;
            (l, uncapped)
        };

        let _ = self.sync_graduated_drawdown_state(&cfg, uncapped_equity_usdc);

        let eligible_count = assets
            .iter()
            .filter(|a| a.is_core_eligible || a.is_event_eligible)
            .count() as i32;

        let (beta_exp, breadth_bull, regime_label, s1_w, s2_w, s3_w, s4_w) = match signal_out {
            Some(s) => {
                let s4_signal_assets: HashSet<i64> = s
                    .signals
                    .iter()
                    .filter(|sig| {
                        sig.event_trigger.as_deref() == Some(TRIGGER_CARRY_PAIR)
                            && sig.w_s3_event_reversion.abs() > 1e-8
                    })
                    .map(|sig| sig.asset_id)
                    .collect();
                let mut s4_held_assets: HashSet<i64> = HashSet::new();
                let mut s4_extra: f64 = 0.0;
                for h in &held {
                    if h.s4_weight_contrib.is_finite()
                        && h.s4_weight_contrib.abs() > 1e-8
                        && !s4_signal_assets.contains(&h.asset_id)
                    {
                        s4_held_assets.insert(h.asset_id);
                        s4_extra += h.s4_weight_contrib.abs();
                    }
                }
                for o in &ordered {
                    if o.s4_weight_contrib.is_finite()
                        && o.s4_weight_contrib.abs() > 1e-8
                        && !s4_signal_assets.contains(&o.asset_id)
                        && !s4_held_assets.contains(&o.asset_id)
                    {
                        s4_extra += o.s4_weight_contrib.abs();
                    }
                }
                (
                    s.breadth.market_beta_exposure,
                    s.breadth.market_breadth_bull,
                    s.breadth.market_regime_label.clone(),
                    s.s1_gross_weight,
                    s.s2_gross_weight,
                    s.s3_gross_weight,
                    round_dp(s.s4_gross_weight + s4_extra, 4),
                )
            }
            None => {
                let prev = self.db.get_latest_portfolio_snapshot()?;
                let has_prev_sleeves =
                    (prev.s1_gross_weight + prev.s2_gross_weight + prev.s3_gross_weight) > 0.0;
                let (s1_prev_or_held, s2_prev_or_held, s3_prev_or_held) = if has_prev_sleeves {
                    (
                        prev.s1_gross_weight,
                        prev.s2_gross_weight,
                        prev.s3_gross_weight,
                    )
                } else {
                    let s1_sum: f64 = held.iter().map(|h| h.s1_weight_contrib.abs()).sum();
                    let s2_sum: f64 = held.iter().map(|h| h.s2_weight_contrib.abs()).sum();
                    let s3_sum: f64 = held.iter().map(|h| h.s3_weight_contrib.abs()).sum();
                    (
                        round_dp(s1_sum, 4),
                        round_dp(s2_sum, 4),
                        round_dp(s3_sum, 4),
                    )
                };
                let mut s4_held_assets: HashSet<i64> = HashSet::new();
                let mut s4_active_sum: f64 = 0.0;
                for h in &held {
                    if h.s4_weight_contrib.is_finite() && h.s4_weight_contrib.abs() > 1e-8 {
                        s4_held_assets.insert(h.asset_id);
                        s4_active_sum += h.s4_weight_contrib.abs();
                    }
                }
                for o in &ordered {
                    if o.s4_weight_contrib.is_finite()
                        && o.s4_weight_contrib.abs() > 1e-8
                        && !s4_held_assets.contains(&o.asset_id)
                    {
                        s4_active_sum += o.s4_weight_contrib.abs();
                    }
                }
                (
                    prev.market_beta_exposure,
                    prev.market_breadth_bull,
                    prev.market_regime_label,
                    s1_prev_or_held,
                    s2_prev_or_held,
                    s3_prev_or_held,
                    round_dp(s4_active_sum, 4),
                )
            }
        };

        self.db.insert_portfolio_snapshot(&SnapshotInsertInput {
            total_equity_usdc: ledger.total_equity_usdc,
            uncapped_equity_usdc,
            available_cash_usdc: ledger.available_cash_usdc,
            reserved_order_cash_usdc: ledger.reserved_order_cash_usdc,
            committed_notional_usdc: ledger.committed_notional_usdc,
            net_notional_usdc: ledger.net_notional_usdc,
            gross_leverage_x: ledger.gross_leverage_x,
            net_leverage_x: ledger.net_leverage_x,
            market_beta_exposure: beta_exp,
            market_breadth_bull: breadth_bull,
            market_regime_label: regime_label,
            risk_tier: cfg.risk_tier().as_str().to_string(),
            leverage_multiplier: cfg.target_leverage_multiplier(),
            s1_gross_weight: s1_w,
            s2_gross_weight: s2_w,
            s3_gross_weight: s3_w,
            working_order_count: ledger.working_order_count,
            open_long_count: ledger.open_long_count,
            open_short_count: ledger.open_short_count,
            eligible_coin_count: eligible_count,
        })?;

        let mut snap = self.db.get_latest_portfolio_snapshot()?;
        snap.s4_gross_weight = s4_w;
        Ok(snap)
    }

    /// Runs a single unified execution cycle strictly unlocked (`R14-H2`):
    /// Market Scan + Priority Tick + Multi-Sleeve Signal Evaluation + Optional Order Placement + Snapshot.
    pub fn run_single_cycle(&self, execute_orders: bool) -> Result<ExecutionCycleReport> {
        let ts = now_ms();
        let cfg = self.db.load_config()?;
        let market_scan = self.watcher.run_3s_exchange_scan()?;
        let priority_tick = self.priority_monitor.run_1s_priority_tick()?;
        if cfg.trading_run_mode().suspends_background_loops()
            && self.db.get_assets_held()?.is_empty()
            && self.db.get_assets_ordered()?.is_empty()
        {
            self.priority_monitor.record_standby_status();
        }

        let base_equity = self.resolve_effective_base_equity_usdc(&cfg);
        let signal_out = self.evaluate_and_persist_signals(base_equity)?;
        let eff_execute = execute_orders
            && cfg.get_bool("auto_rebalance_enabled", true)
            && cfg.trading_run_mode().allows_signal_exits();
        let rebalance = if eff_execute {
            self.execute_signal_rebalance(&signal_out, base_equity)?
        } else {
            RebalanceExecutionReport::default()
        };
        let snapshot = self.record_portfolio_snapshot(None, Some(&signal_out))?;
        let _ = self.alerts.poll_pending_queue(8);

        Ok(ExecutionCycleReport {
            cycle_at_ms: ts,
            market_scan,
            priority_tick,
            signals_evaluated: signal_out.signals.len(),
            rebalance,
            snapshot,
        })
    }

    /// Synchronizes MariaDB `positions` and `portfolio_snapshots` 1:1 with live Hyperliquid `clearinghouseState`.
    pub fn sync_with_hyperliquid(&self) -> Result<CutoverFullReport> {
        self.run_cutover_reconciliation(false)
    }

    fn cancel_working_position_unlocked(
        &self,
        pos: &PositionRecord,
        asset: &ExchangeAsset,
        cfg: &ConfigMap,
    ) -> bool {
        let pk = cfg.get_str("private_key", "");
        let wallet = cfg.get_str("wallet_address", "");
        if pk.trim().is_empty() {
            tracing::error!(
                position_id = pos.id,
                symbol = %asset.symbol,
                "private_key is empty/missing in live mode; refusing to mark WORKING order CANCELLED without exchange cancel"
            );
            return true;
        }
        let mut cancels = Vec::new();
        if pos.client_order_id.trim().starts_with("v2-scale-") {
            for oid in self.chaser.collect_scale_cancel_oids(
                pos.id,
                &pos.client_order_id,
                pos.exchange_order_id.as_deref(),
                pos.chase_count,
                cfg,
            ) {
                cancels.push(CancelWire {
                    a: asset.asset_index,
                    o: oid,
                });
            }
        }
        if cancels.is_empty() {
            if let Some(oid) = pos
                .exchange_order_id
                .as_deref()
                .map(str::trim)
                .and_then(|s| s.strip_prefix("hl-").or(Some(s)))
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|&o| o > 0)
            {
                cancels.push(CancelWire {
                    a: asset.asset_index,
                    o: oid,
                });
            } else if wallet.trim().is_empty() {
                tracing::warn!(
                    position_id = pos.id,
                    symbol = %asset.symbol,
                    "Working order lacks numeric exchange_order_id and wallet_address is empty in live mode; keeping WORKING"
                );
                return true;
            } else {
                match self.http.fetch_open_orders_with_metadata(&wallet, cfg) {
                    Ok(snap) => {
                        if !snap.metadata_complete {
                            tracing::warn!(
                                position_id = pos.id,
                                symbol = %asset.symbol,
                                "openOrders metadata incomplete for unlinked WORKING order cancel; keeping WORKING (R14-M7)"
                            );
                            return true;
                        }
                        cancels = collect_coin_non_trigger_cancels(&snap, asset, None);
                    }
                    Err(e) => {
                        tracing::warn!(
                            position_id = pos.id,
                            symbol = %asset.symbol,
                            error = %e,
                            "Failed to fetch openOrders for unlinked WORKING order; keeping WORKING"
                        );
                        return true;
                    }
                }
            }
        }

        if !cancels.is_empty() {
            match self
                .http
                .cancel_orders_batch(cancels, &pk, Some(&self.db), cfg)
            {
                Ok(resp) => {
                    if let Err(err_detail) = cancel_batch_response_ok(&resp) {
                        tracing::warn!(
                            position_id = pos.id,
                            symbol = %asset.symbol,
                            error = %err_detail,
                            response = %resp,
                            "Hyperliquid WORKING order cancel not confirmed; keeping WORKING"
                        );
                        return true;
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        position_id = pos.id,
                        symbol = %asset.symbol,
                        error = %e,
                        "Hyperliquid cancel_orders_batch failed; keeping WORKING"
                    );
                    return true;
                }
            }
        }
        self.chaser.clear_working_tracking_state(pos.id);
        false
    }

    fn execute_open_position_close_unlocked(
        &self,
        pos: &PositionRecord,
        asset: &ExchangeAsset,
        side: OrderSide,
        cfg: &ConfigMap,
    ) -> OpenPositionCloseOutcome {
        let mut exit_px = if asset.mark_price > 0.0 {
            asset.mark_price
        } else {
            pos.current_price.max(pos.entry_price)
        };
        let taker_fee_bps = cfg.effective_fee_rates_bps().1;
        let closed_qty = pos.filled_quantity;
        let fee_usdc = round_dp(exit_px * closed_qty * (taker_fee_bps / 10_000.0), 4);
        let pk = cfg.get_str("private_key", "");
        let wallet = cfg.get_str("wallet_address", "");

        if pk.trim().is_empty() || wallet.trim().is_empty() {
            tracing::warn!(
                position_id = pos.id,
                symbol = %asset.symbol,
                "private_key or wallet_address is empty/missing in live mode; refusing to close OPEN position blindly"
            );
            return OpenPositionCloseOutcome {
                exit_px,
                closed_qty,
                fee_usdc,
                close_eoid_opt: None,
                exchange_close_unfilled: true,
            };
        }

        let ch_state = if let Some(ws_ch) = self.ws_cache.get_fresh_clearinghouse_state() {
            ws_ch
        } else {
            match self.http.fetch_clearinghouse_state(&wallet, cfg) {
                Ok(st) => st,
                Err(e) => {
                    tracing::warn!(
                        position_id = pos.id,
                        symbol = %asset.symbol,
                        error = %e,
                        "Hyperliquid clearinghouseState failed during close; refusing to mark DB position CLOSED blindly"
                    );
                    return OpenPositionCloseOutcome {
                        exit_px,
                        closed_qty,
                        fee_usdc,
                        close_eoid_opt: None,
                        exchange_close_unfilled: true,
                    };
                }
            }
        };

        let mut live_szi = 0.0;
        let mut live_pos_val = 0.0;
        if let Some(arr) = ch_state.get("assetPositions").and_then(Value::as_array) {
            for item in arr {
                let p = item.get("position").unwrap_or(item);
                let c = p.get("coin").and_then(Value::as_str).unwrap_or("");
                if c.eq_ignore_ascii_case(&asset.coin) {
                    live_szi = parse_hl_f64(p.get("szi"));
                    live_pos_val = parse_hl_f64(p.get("positionValue"));
                    break;
                }
            }
        }

        if live_szi.abs() <= 1e-9 {
            self.cancel_coin_exchange_orders(asset, &wallet, &pk, cfg, true);
            self.illiquid_close_backoff_ms.lock().remove(&pos.id);
            return OpenPositionCloseOutcome {
                exit_px,
                closed_qty,
                fee_usdc: 0.0,
                close_eoid_opt: None,
                exchange_close_unfilled: false,
            };
        }

        let live_qty = live_szi.abs();
        let implied_mark = if live_pos_val > 0.0 && live_qty > 0.0 {
            round_dp(live_pos_val / live_qty, 6)
        } else {
            0.0
        };
        let mark_px = if implied_mark > 0.0 {
            implied_mark
        } else if asset.mark_price > 0.0 {
            asset.mark_price
        } else {
            exit_px
        };
        if implied_mark > 0.0 {
            exit_px = implied_mark;
        }

        let l2_bbo = self
            .ws_cache
            .get_fresh_l2_bbo(&asset.coin)
            .or_else(|| self.http.fetch_l2_book(&asset.coin, cfg).ok().flatten());
        let open_orders_snap: Option<OpenOrdersSnapshot> = self
            .ws_cache
            .get_fresh_open_orders()
            .filter(|s| s.metadata_complete)
            .or_else(|| self.http.fetch_open_orders_with_metadata(&wallet, cfg).ok());

        let cloid_prefix = format!("v2-close-{}", pos.id);
        let ladder_req = ReduceOnlyCloseLadderRequest {
            asset,
            position_id: Some(pos.id),
            live_szi,
            pre_close_position_abs_qty: None,
            reference_mark_px: mark_px,
            l2_bbo,
            taker_fee_bps,
            cloid_prefix: &cloid_prefix,
            max_slippage_pct: None,
            allow_passive_fallback: true,
            existing_open_orders: open_orders_snap.as_ref(),
        };

        match submit_reduce_only_close_ladder(&self.http, Some(&self.db), &pk, cfg, &ladder_req) {
            Ok(res) if res.fully_closed => {
                if let Some(vwap) = res.vwap_fill_price {
                    exit_px = round_dp(vwap, 6);
                }
                self.cancel_coin_exchange_orders(asset, &wallet, &pk, cfg, true);
                self.illiquid_close_backoff_ms.lock().remove(&pos.id);
                OpenPositionCloseOutcome {
                    exit_px,
                    closed_qty: live_qty,
                    fee_usdc: round_dp(res.total_fee_usdc, 4),
                    close_eoid_opt: res.last_fill_eoid,
                    exchange_close_unfilled: false,
                }
            }
            Ok(res) => {
                self.illiquid_close_backoff_ms
                    .lock()
                    .insert(pos.id, now_ms());
                let tpsl_snapshot = if !res.mutated_open_orders {
                    open_orders_snap.as_ref()
                } else {
                    None
                };
                let _ = self.chaser.ensure_exchange_tpsl_orders_with_snapshot(
                    pos.id,
                    asset,
                    side,
                    res.remaining_qty,
                    exit_px,
                    pos.protective_stop_px,
                    pos.take_profit_px,
                    pos.protective_stop_oid.as_deref(),
                    pos.take_profit_oid.as_deref(),
                    false,
                    false,
                    tpsl_snapshot,
                    cfg,
                );
                tracing::warn!(
                    symbol = %asset.symbol,
                    live_qty = live_qty,
                    rem_qty = res.remaining_qty,
                    kept_passive_close = res.kept_existing_passive,
                    "Hyperliquid reduceOnly close did not completely fill due to illiquid book"
                );
                OpenPositionCloseOutcome {
                    exit_px,
                    closed_qty: live_qty,
                    fee_usdc: round_dp(res.total_fee_usdc, 4),
                    close_eoid_opt: res.last_fill_eoid,
                    exchange_close_unfilled: true,
                }
            }
            Err(err) => {
                tracing::warn!(
                    position_id = pos.id,
                    symbol = %asset.symbol,
                    error = %err,
                    "submit_reduce_only_close_ladder failed; keeping OPEN"
                );
                OpenPositionCloseOutcome {
                    exit_px,
                    closed_qty: live_qty,
                    fee_usdc,
                    close_eoid_opt: None,
                    exchange_close_unfilled: true,
                }
            }
        }
    }

    /// Closes or cancels surviving linked carry peers emitted by exchange-flat reconciliation.
    pub fn close_or_cancel_reconciled_carry_peers(&self, peer_pids: &[i64]) {
        for &peer_pid in peer_pids {
            match self.close_or_cancel_position(peer_pid, EXIT_REASON_CARRY_PEER_STOPPED, Some(300))
            {
                Ok(rep) => {
                    tracing::info!(
                        position_id = peer_pid,
                        symbol = %rep.symbol,
                        final_status = %rep.final_status,
                        reason = EXIT_REASON_CARRY_PEER_STOPPED,
                        "Closed/cancelled linked carry peer after EXCHANGE_RECONCILED_FLAT"
                    );
                }
                Err(e) if is_benign_closed_or_cancelled_race(&e) => {
                    tracing::debug!(
                        position_id = peer_pid,
                        error = %e,
                        "Skipping benign already-closed/cancelled race on reconciled carry peer"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        position_id = peer_pid,
                        error = %e,
                        "Failed closing/cancelling reconciled carry peer"
                    );
                }
            }
        }
    }

    /// Closes an `OPEN` position or cancels a `WORKING` order by `position_id` strictly unlocked
    /// over exchange HTTP IO (`R14-H2`) using `submit_reduce_only_close_ladder` (`R14-M2`),
    /// bounded non-blocking alert dispatch (`R14-L5`), and per-position in-flight exclusion.
    pub fn close_or_cancel_position(
        &self,
        position_id: i64,
        reason: &str,
        cooldown_seconds: Option<i64>,
    ) -> Result<ManualCloseReport> {
        let _in_flight = InFlightIdGuard::try_acquire(&self.in_flight_position_ops, position_id)
            .ok_or_else(|| {
                AegisError::Execution(format!(
                    "Position #{position_id} close/cancel already in flight"
                ))
            })?;

        // Phase 1: Short DB lock to snapshot position, asset, and config
        let (pos, asset, cfg) = {
            let _exec_guard = acquire_execution_lock();
            let pos = self.db.get_position_by_id(position_id)?.ok_or_else(|| {
                AegisError::Validation(format!("Position #{position_id} not found"))
            })?;
            let asset = self.db.get_asset_by_id(pos.asset_id)?.ok_or_else(|| {
                AegisError::Database(format!("Asset #{} not found", pos.asset_id))
            })?;
            let cfg = self.db.load_config()?;
            (pos, asset, cfg)
        };

        let status = PositionStatus::parse(&pos.status);
        let cd_sec = cooldown_seconds.unwrap_or(3600).max(0);
        let is_live_exchange = is_live_exchange_active(&self.db, &cfg);

        // Phase 2: Unlocked exchange HTTP IO
        let (
            exit_price_opt,
            mut realized_pnl,
            released_reserved,
            exchange_close_unfilled,
            final_status,
            close_eoid_opt,
            closed_qty,
            fee_usdc,
            exit_px_to_commit,
            side_opt,
        ) = match status {
            PositionStatus::Working => {
                let unfilled = if is_live_exchange {
                    self.cancel_working_position_unlocked(&pos, &asset, &cfg)
                } else {
                    false
                };
                if unfilled {
                    (
                        None,
                        0.0,
                        0.0,
                        true,
                        "WORKING".to_string(),
                        None,
                        0.0,
                        0.0,
                        0.0,
                        None,
                    )
                } else {
                    (
                        None,
                        0.0,
                        pos.reserved_margin_usdc,
                        false,
                        "CANCELLED".to_string(),
                        None,
                        0.0,
                        0.0,
                        0.0,
                        None,
                    )
                }
            }
            PositionStatus::Open => {
                let side = OrderSide::parse(&pos.side)?;
                let outcome = if is_live_exchange {
                    self.execute_open_position_close_unlocked(&pos, &asset, side, &cfg)
                } else {
                    let px = if asset.mark_price > 0.0 {
                        asset.mark_price
                    } else {
                        pos.current_price.max(pos.entry_price)
                    };
                    let taker_fee_bps = cfg.effective_fee_rates_bps().1;
                    let qty = pos.filled_quantity;
                    let fee = round_dp(px * qty * (taker_fee_bps / 10_000.0), 4);
                    OpenPositionCloseOutcome {
                        exit_px: px,
                        closed_qty: qty,
                        fee_usdc: fee,
                        close_eoid_opt: None,
                        exchange_close_unfilled: false,
                    }
                };
                if outcome.exchange_close_unfilled {
                    (
                        None,
                        0.0,
                        0.0,
                        true,
                        "OPEN".to_string(),
                        outcome.close_eoid_opt,
                        outcome.closed_qty,
                        outcome.fee_usdc,
                        outcome.exit_px,
                        Some(side),
                    )
                } else {
                    (
                        Some(outcome.exit_px),
                        0.0,
                        0.0,
                        false,
                        "CLOSED".to_string(),
                        outcome.close_eoid_opt,
                        outcome.closed_qty,
                        outcome.fee_usdc,
                        outcome.exit_px,
                        Some(side),
                    )
                }
            }
            PositionStatus::Closed | PositionStatus::Cancelled => (
                None,
                0.0,
                0.0,
                false,
                pos.status.clone(),
                None,
                0.0,
                0.0,
                0.0,
                None,
            ),
        };

        // Phase 3: Short DB commit under acquire_execution_lock()
        let mut pending_close_alert: Option<PositionClosedAlert> = None;
        {
            let _exec_guard = acquire_execution_lock();
            match status {
                PositionStatus::Working if !exchange_close_unfilled => {
                    if let Err(e) = self.db.cancel_working_order(position_id, reason) {
                        if is_benign_closed_or_cancelled_race(&e) {
                            let final_st = if e.to_string().contains("status is 'CLOSED'") {
                                "CLOSED".to_string()
                            } else {
                                "CANCELLED".to_string()
                            };
                            tracing::debug!(
                                position_id,
                                symbol = %asset.symbol,
                                error = %e,
                                "Position already concurrently transitioned before Phase 3 WORKING cancel"
                            );
                            return Ok(ManualCloseReport {
                                position_id,
                                asset_id: asset.id,
                                symbol: asset.symbol,
                                previous_status: pos.status,
                                final_status: final_st,
                                exit_price: None,
                                realized_pnl_usdc: 0.0,
                                released_reserved_usdc: 0.0,
                                cooldown_inserted_sec: 0,
                                reason: reason.to_string(),
                            });
                        }
                        return Err(e);
                    }
                }
                PositionStatus::Open if !exchange_close_unfilled => {
                    if let Some(ref eoid) = close_eoid_opt {
                        let oid_num = eoid.strip_prefix("hl-").unwrap_or(eoid.as_str());
                        let coid =
                            format!("hl-closed-{}-{oid_num}", asset.coin.to_ascii_lowercase());
                        let _ = self
                            .db
                            .set_position_closed_exchange_ids(position_id, &coid, eoid);
                    }
                    realized_pnl = match self.db.close_position(
                        position_id,
                        exit_px_to_commit,
                        fee_usdc,
                        reason,
                    ) {
                        Ok(r) => r,
                        Err(e) if is_benign_closed_or_cancelled_race(&e) => {
                            let final_st = if e.to_string().contains("status is 'CLOSED'") {
                                "CLOSED".to_string()
                            } else {
                                "CANCELLED".to_string()
                            };
                            tracing::debug!(
                                position_id,
                                symbol = %asset.symbol,
                                error = %e,
                                "Position already concurrently closed/cancelled before Phase 3 OPEN commit"
                            );
                            return Ok(ManualCloseReport {
                                position_id,
                                asset_id: asset.id,
                                symbol: asset.symbol,
                                previous_status: pos.status,
                                final_status: final_st,
                                exit_price: None,
                                realized_pnl_usdc: 0.0,
                                released_reserved_usdc: 0.0,
                                cooldown_inserted_sec: 0,
                                reason: reason.to_string(),
                            });
                        }
                        Err(e) => return Err(e),
                    };
                    if let Some(side) = side_opt {
                        let is_carry_pos = self
                            .db
                            .get_position_entry_reason(position_id)
                            .ok()
                            .flatten()
                            .as_deref()
                            == Some(TRIGGER_CARRY_PAIR);
                        let (raw_s3, raw_s4) = if is_carry_pos {
                            (0.0, pos.s3_weight_contrib)
                        } else {
                            (pos.s3_weight_contrib, 0.0)
                        };
                        let (s1_weight, s2_weight, s3_weight, s4_weight, s5_weight) =
                            resolve_five_sleeve_weights(
                                &asset.symbol,
                                pos.s1_weight_contrib,
                                pos.s2_weight_contrib,
                                raw_s3,
                                raw_s4,
                                0.0,
                            );
                        pending_close_alert = Some(PositionClosedAlert {
                            symbol: asset.symbol.clone(),
                            side,
                            exit_reason: reason.to_string(),
                            entry_price: pos.entry_price,
                            exit_price: exit_px_to_commit,
                            filled_qty: closed_qty,
                            realized_pnl_usdc: realized_pnl,
                            available_cash_usdc: 0.0,
                            cooldown_type: (cd_sec > 0).then(|| "MANUAL".to_string()),
                            cooldown_seconds: cd_sec,
                            timestamp_ms: now_ms(),
                            position_id: Some(position_id),
                            committed_notional_usdc: pos.committed_notional_usdc,
                            fees_paid_usdc: pos.fees_paid_usdc + fee_usdc,
                            funding_accrued_usdc: pos.funding_accrued_usdc,
                            opened_at_ms: pos.opened_at_ms.or(Some(pos.created_at_ms)),
                            s1_weight,
                            s2_weight,
                            s3_weight,
                            s4_weight,
                            s5_weight,
                            ctx: Some(AlertContext::from_config(&cfg)),
                        });
                    }
                }
                _ => {}
            }

            if cd_sec > 0 && !exchange_close_unfilled {
                self.db.insert_asset_cooldown(
                    asset.id,
                    "MANUAL",
                    &format!("Manual close/cancel cooldown: {reason}"),
                    cd_sec,
                )?;
            }

            let _ = self.db.log_telemetry(
                "INFO",
                "execution.engine",
                &format!(
                    "Position #{position_id} ({}) transitioned {} -> {} (reason={reason})",
                    asset.symbol, pos.status, final_status
                ),
                Some(json!({
                    "position_id": position_id,
                    "symbol": asset.symbol,
                    "previous_status": pos.status,
                    "final_status": final_status,
                    "exit_price": exit_price_opt,
                    "realized_pnl_usdc": realized_pnl,
                    "cooldown_seconds": cd_sec,
                })),
            );
        }

        let snap_opt = self.record_portfolio_snapshot(None, None).ok();
        if let Some(mut alert) = pending_close_alert {
            if let Some(ref snap) = snap_opt {
                alert.available_cash_usdc = snap.available_cash_usdc;
            }
            let severity = if alert.realized_pnl_usdc >= 0.0 {
                "INFO"
            } else {
                "WARNING"
            };
            let html = format_position_closed_html(&alert);
            let payload_val = serde_json::to_value(&alert).ok();
            self.enqueue_non_blocking_alert(
                "POSITION_CLOSED",
                severity,
                &html,
                payload_val.as_ref(),
            );
        }

        Ok(ManualCloseReport {
            position_id,
            asset_id: asset.id,
            symbol: asset.symbol,
            previous_status: pos.status,
            final_status,
            exit_price: exit_price_opt,
            realized_pnl_usdc: realized_pnl,
            released_reserved_usdc: released_reserved,
            cooldown_inserted_sec: if exchange_close_unfilled { 0 } else { cd_sec },
            reason: reason.to_string(),
        })
    }

    /// Cancels all currently resting `WORKING` orders (`v_assets_ordered`).
    pub fn cancel_all_working_orders(
        &self,
        reason: &str,
        cooldown_seconds: Option<i64>,
    ) -> Result<Vec<ManualCloseReport>> {
        let mut reports = Vec::new();
        let ordered = self.db.get_assets_ordered()?;
        for o in ordered {
            if let Ok(rep) = self.close_or_cancel_position(o.position_id, reason, cooldown_seconds)
            {
                reports.push(rep);
            }
        }
        let _ = self.record_portfolio_snapshot(None, None);
        Ok(reports)
    }

    /// Closes all currently `OPEN` holdings (`v_assets_held`) and cancels all `WORKING` orders (`v_assets_ordered`).
    pub fn close_all_active_positions(
        &self,
        reason: &str,
        cooldown_seconds: Option<i64>,
    ) -> Result<Vec<ManualCloseReport>> {
        let mut reports = Vec::new();
        let ordered = self.db.get_assets_ordered().unwrap_or_default();
        for o in ordered {
            if let Ok(rep) = self.close_or_cancel_position(o.position_id, reason, cooldown_seconds)
            {
                reports.push(rep);
            }
        }
        let held = self.db.get_assets_held().unwrap_or_default();
        for h in held {
            if let Ok(rep) = self.close_or_cancel_position(h.position_id, reason, cooldown_seconds)
            {
                reports.push(rep);
            }
        }
        let _ = self.record_portfolio_snapshot(None, None);
        Ok(reports)
    }

    /// Transitions the platform `TradingRunMode` (`ACTIVE`, `DRAIN`, `PAUSED`, `HALTED`, `STANDBY`)
    /// strictly unlocked across exchange HTTP IO (`R14-H2`) while enforcing flat-book invariants for `STANDBY`.
    pub fn set_trading_run_mode(
        &self,
        req: &RunModeTransitionRequest,
    ) -> Result<RunModeTransitionReport> {
        let raw_reason = req.reason.as_deref().unwrap_or("").trim();
        let sanitized_reason: String = raw_reason
            .chars()
            .filter(|c| !c.is_ascii_control())
            .take(240)
            .collect();
        let clean_reason = if sanitized_reason.trim().is_empty() {
            format!("OPERATOR_SWITCH_{}", req.mode.as_str())
        } else {
            sanitized_reason.trim().to_string()
        };
        let cd_sec = req.cooldown_seconds.unwrap_or(0).clamp(0, 86_400);
        let stage_ts = now_ms();

        // Phase 1: Short locked pre-check and immediate gate staging to prevent concurrent 3s entries.
        let (previous_mode, had_active_exposure) = {
            let _exec_guard = acquire_execution_lock();
            let cfg = self.db.load_config()?;
            let prev = cfg.trading_run_mode();
            let held = self.db.get_assets_held()?;
            let ordered = self.db.get_assets_ordered()?;
            let has_exposure = !held.is_empty() || !ordered.is_empty();

            if req.mode == TradingRunMode::Standby && !req.flatten_open_positions && has_exposure {
                return Err(AegisError::Validation(format!(
                    "Cannot enter STANDBY while {} OPEN position(s) or {} WORKING order(s) exist. Flatten positions first or set flatten_open_positions=true.",
                    held.len(),
                    ordered.len()
                )));
            }

            let staged_mode = if req.mode == TradingRunMode::Standby && has_exposure {
                TradingRunMode::Halted
            } else {
                req.mode
            };
            self.db.set_config_value(
                "trading_run_mode",
                staged_mode.as_str(),
                Some("Operator runtime control mode"),
            )?;
            self.db.set_config_value(
                "trading_run_mode_reason",
                &clean_reason,
                Some("Operator reason or audit note for the latest trading_run_mode transition"),
            )?;
            self.db.set_config_value(
                "trading_run_mode_updated_at_ms",
                &stage_ts.to_string(),
                Some("Timestamp (ms) of the latest trading_run_mode transition (read-only)"),
            )?;
            (prev, has_exposure)
        };

        // Phase 2: Unlocked exchange cancellations and optional position flattening.
        let should_cancel_working = req.mode != TradingRunMode::Active;
        let should_flatten = req.mode == TradingRunMode::Halted || req.flatten_open_positions;
        let mut working_orders_cancelled = 0usize;
        let mut open_positions_closed = 0usize;
        let mut realized_pnl_usdc = 0.0f64;

        if should_cancel_working {
            let ordered = self.db.get_assets_ordered()?;
            for o in ordered {
                if let Ok(rep) =
                    self.close_or_cancel_position(o.position_id, &clean_reason, Some(cd_sec))
                {
                    if rep.final_status == "CANCELLED" {
                        working_orders_cancelled += 1;
                    } else if rep.final_status == "CLOSED" {
                        open_positions_closed += 1;
                        realized_pnl_usdc += rep.realized_pnl_usdc;
                    }
                }
            }
        }

        if should_flatten || (req.mode == TradingRunMode::Standby && had_active_exposure) {
            let held = self.db.get_assets_held()?;
            for h in held {
                if let Ok(rep) =
                    self.close_or_cancel_position(h.position_id, &clean_reason, Some(cd_sec))
                {
                    if rep.final_status == "CLOSED" {
                        open_positions_closed += 1;
                        realized_pnl_usdc += rep.realized_pnl_usdc;
                    }
                }
            }
        }

        // Phase 3: Short locked verification & final mode commit (`STANDBY` fallback to `HALTED` if unflat).
        let final_ts = now_ms();
        let (effective_mode, fallback_to_halted, rem_open, rem_working) = {
            let _exec_guard = acquire_execution_lock();
            let rem_open = self.db.get_assets_held()?.len();
            let rem_working = self.db.get_assets_ordered()?.len();
            let (eff_mode, fallback) =
                if req.mode == TradingRunMode::Standby && (rem_open > 0 || rem_working > 0) {
                    (TradingRunMode::Halted, true)
                } else {
                    (req.mode, false)
                };
            let persisted_reason = if fallback {
                format!(
                    "{clean_reason} [STANDBY BLOCKED: {rem_open} OPEN / {rem_working} WORKING remaining -> latched HALTED]"
                )
                .chars()
                .take(240)
                .collect::<String>()
            } else {
                clean_reason.clone()
            };
            self.db.set_config_value(
                "trading_run_mode",
                eff_mode.as_str(),
                Some("Operator runtime control mode"),
            )?;
            self.db.set_config_value(
                "trading_run_mode_reason",
                &persisted_reason,
                Some("Operator reason or audit note for the latest trading_run_mode transition"),
            )?;
            self.db.set_config_value(
                "trading_run_mode_updated_at_ms",
                &final_ts.to_string(),
                Some("Timestamp (ms) of the latest trading_run_mode transition (read-only)"),
            )?;
            (eff_mode, fallback, rem_open, rem_working)
        };

        if effective_mode == TradingRunMode::Standby {
            self.priority_monitor.record_standby_status();
            self.ws_sub_tx.send_replace(WsSubscriptionSet::default());
        } else if previous_mode == TradingRunMode::Standby {
            if let Ok(cfg_now) = self.db.load_config() {
                self.ws_sub_tx
                    .send_replace(build_ws_subscription_set_from_db(&self.db, &cfg_now));
            }
        }
        let _ = self.record_portfolio_snapshot(None, None);

        let report = RunModeTransitionReport {
            previous_mode: previous_mode.as_str().to_string(),
            effective_mode: effective_mode.as_str().to_string(),
            requested_mode: req.mode.as_str().to_string(),
            fallback_to_halted,
            working_orders_cancelled,
            open_positions_closed,
            remaining_open_positions: rem_open,
            remaining_working_orders: rem_working,
            realized_pnl_usdc: round_dp(realized_pnl_usdc, 4),
            cooldown_applied_sec: cd_sec,
            reason: clean_reason.clone(),
            updated_at_ms: final_ts,
        };

        let tel_level = if effective_mode == TradingRunMode::Halted || fallback_to_halted {
            "WARN"
        } else {
            "INFO"
        };
        let _ = self.db.log_telemetry(
            tel_level,
            "execution.run_mode",
            &format!(
                "TradingRunMode transitioned {} -> {} (cancelled={}, closed={}, rem_open={}, rem_working={}, reason='{}')",
                report.previous_mode,
                report.effective_mode,
                working_orders_cancelled,
                open_positions_closed,
                rem_open,
                rem_working,
                clean_reason
            ),
            serde_json::to_value(&report).ok(),
        );

        let event_type = if effective_mode == TradingRunMode::Halted {
            "EMERGENCY_HALT"
        } else {
            "RUN_MODE_CHANGED"
        };
        let severity = if effective_mode == TradingRunMode::Halted {
            "CRITICAL"
        } else {
            "INFO"
        };
        let cfg_for_alert = self.db.load_config_or_default();
        let run_mode_alert = RunModeAlert {
            previous_mode: report.previous_mode.clone(),
            effective_mode: report.effective_mode.clone(),
            working_orders_cancelled,
            open_positions_closed,
            remaining_open: rem_open,
            remaining_working: rem_working,
            realized_pnl_usdc: report.realized_pnl_usdc,
            reason: clean_reason,
            timestamp_ms: final_ts,
            ctx: Some(AlertContext::from_config(&cfg_for_alert)),
        };
        let html = format_run_mode_alert_html(&run_mode_alert);
        self.enqueue_non_blocking_alert(
            event_type,
            severity,
            &html,
            serde_json::to_value(&report).ok().as_ref(),
        );

        Ok(report)
    }

    /// Closes an `OPEN` position or cancels a `WORKING` order by canonical or raw symbol (`"SOL-USDC"`, `"SOL"`).
    pub fn close_or_cancel_by_symbol(
        &self,
        raw_symbol: &str,
        reason: &str,
        cooldown_seconds: Option<i64>,
    ) -> Result<ManualCloseReport> {
        let (symbol, _) = normalize_hyperliquid_symbol(raw_symbol)?;
        let asset = self
            .db
            .get_asset_by_symbol(&symbol)?
            .ok_or_else(|| AegisError::Validation(format!("Asset '{symbol}' not found")))?;
        let active = self
            .db
            .get_active_position_for_asset(asset.id)?
            .ok_or_else(|| {
                AegisError::Validation(format!("No active WORKING or OPEN position for '{symbol}'"))
            })?;
        self.close_or_cancel_position(active.id, reason, cooldown_seconds)
    }

    /// Spawns independent unlocked background loops with elapsed-time cadence compensation (`R14-L4`):
    /// 1. 1-Second Priority Monitor & Maker Limit Chaser loop
    /// 2. 3-Second Full-Exchange Scanner, OHLCV Candle Refresh & Multi-Sleeve Rebalance loop
    /// 3. 15-Second Lightweight Hyperliquid 1:1 Synchronization loop (`sync_db_with_hyperliquid`)
    /// 4. 60-Second Unlocked Auxiliary Sync loop (`AuxiliarySyncWorker`: portfolio, vaultDetails, userFunding, userFees)
    ///
    /// Returns a shutdown sender (`send(true)` stops all runtime threads).
    pub fn spawn_background_runtime(&self) -> tokio::sync::watch::Sender<bool> {
        let (tx, rx) = tokio::sync::watch::channel(false);

        let startup_cfg = self.db.load_config_or_default();
        if should_enable_ws_manager(&self.db, &startup_cfg) {
            let init_subs = if startup_cfg.trading_run_mode().suspends_background_loops() {
                WsSubscriptionSet::default()
            } else {
                build_ws_subscription_set_from_db(&self.db, &startup_cfg)
            };
            self.ws_sub_tx.send_replace(init_subs);
            if let Err(err) = HyperliquidWsManager::spawn_background(
                self.db.clone(),
                Arc::clone(&self.ws_cache),
                self.ws_sub_tx.subscribe(),
                &startup_cfg,
                WsTimingConfig::default(),
                rx.clone(),
            ) {
                tracing::warn!(
                    error = %err,
                    "Failed starting HyperliquidWsManager; continuing with REST fallback"
                );
            }
        }

        let sleep_interruptible = |rx: &tokio::sync::watch::Receiver<bool>, total_ms: u64| {
            let mut slept = 0u64;
            while slept < total_ms && !*rx.borrow() {
                let chunk = (total_ms - slept).min(250);
                std::thread::sleep(Duration::from_millis(chunk));
                slept += chunk;
            }
        };

        // 1. Fast 1s Priority Monitor & ALO Chaser loop
        let prio_engine = self.clone();
        let prio_rx = rx.clone();
        std::thread::spawn(move || {
            while !*prio_rx.borrow() {
                let tick_start = Instant::now();
                let cfg = match prio_engine.db.load_config() {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::error!(error = %e, "1s priority watchlist failed to load config; skipping tick");
                        sleep_interruptible(&prio_rx, 1000);
                        continue;
                    }
                };
                let prio_ms = cfg
                    .get_i64("priority_monitor_interval_ms", 1000)
                    .clamp(250, 5000) as u64;
                if cfg.trading_run_mode().suspends_background_loops() {
                    let has_active = !prio_engine
                        .db
                        .get_assets_held()
                        .unwrap_or_default()
                        .is_empty()
                        || !prio_engine
                            .db
                            .get_assets_ordered()
                            .unwrap_or_default()
                            .is_empty();
                    if !has_active {
                        prio_engine.priority_monitor.record_standby_status();
                        let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                        let rem_ms = prio_ms.saturating_sub(elapsed_ms).max(50);
                        sleep_interruptible(&prio_rx, rem_ms);
                        continue;
                    }
                }
                if let Err(e) = prio_engine.priority_monitor.run_1s_priority_tick() {
                    tracing::warn!(error = %e, "1s priority watchlist tick error");
                    prio_engine.priority_monitor.record_tick_failure(&e);
                }
                let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                let rem_ms = prio_ms.saturating_sub(elapsed_ms).max(50);
                sleep_interruptible(&prio_rx, rem_ms);
            }
        });

        // 2. 3s Market Scanner, Candle Refresh, Signal Evaluation & Unlocked Rebalance loop
        let scan_engine = self.clone();
        let scan_rx = rx.clone();
        let initial_standby_ws = startup_cfg.trading_run_mode().suspends_background_loops();
        std::thread::spawn(move || {
            let mut ws_subs_cleared = initial_standby_ws;
            while !*scan_rx.borrow() {
                let tick_start = Instant::now();
                let cfg = match scan_engine.db.load_config() {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::error!(error = %e, "3s scanner failed to load config; skipping cycle");
                        sleep_interruptible(&scan_rx, 3000);
                        continue;
                    }
                };
                let scan_ms = cfg.get_i64("scanner_interval_ms", 3000).max(1000) as u64;
                let run_mode = cfg.trading_run_mode();
                if run_mode.suspends_background_loops() {
                    if !ws_subs_cleared {
                        scan_engine
                            .ws_sub_tx
                            .send_replace(WsSubscriptionSet::default());
                        ws_subs_cleared = true;
                    }
                    if scan_engine.alert_wakeup_tx.is_some() {
                        scan_engine.wake_alert_worker(8);
                    } else {
                        let _ = scan_engine.alerts.poll_pending_queue(8);
                    }
                    let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                    let rem_ms = scan_ms.saturating_sub(elapsed_ms).max(100);
                    sleep_interruptible(&scan_rx, rem_ms);
                    continue;
                }
                if ws_subs_cleared {
                    scan_engine
                        .ws_sub_tx
                        .send_replace(build_ws_subscription_set_from_db(&scan_engine.db, &cfg));
                    ws_subs_cleared = false;
                }
                let execute_orders =
                    cfg.get_bool("auto_rebalance_enabled", true) && run_mode.allows_signal_exits();
                let eff_eq = scan_engine.resolve_effective_base_equity_usdc(&cfg);

                if let Err(e) = scan_engine.watcher.run_3s_exchange_scan() {
                    tracing::warn!(error = %e, "3s exchange scan error");
                } else {
                    match scan_engine.evaluate_and_persist_signals(eff_eq) {
                        Ok(signal_out) => {
                            let reb_res = if execute_orders {
                                scan_engine.execute_signal_rebalance(&signal_out, eff_eq)
                            } else {
                                Ok(RebalanceExecutionReport::default())
                            };
                            if let Err(e) = reb_res {
                                if is_benign_closed_or_cancelled_race(&e) {
                                    tracing::debug!(
                                        error = %e,
                                        "3s signal rebalance skipped benign already-closed/cancelled race"
                                    );
                                } else {
                                    tracing::warn!(error = %e, "3s signal rebalance error");
                                }
                            }
                            if let Err(e) =
                                scan_engine.record_portfolio_snapshot(None, Some(&signal_out))
                            {
                                tracing::warn!(error = %e, "3s portfolio snapshot error");
                            }
                            if scan_engine.alert_wakeup_tx.is_some() {
                                scan_engine.wake_alert_worker(8);
                            } else {
                                let _ = scan_engine.alerts.poll_pending_queue(8);
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "3s signal evaluation error");
                        }
                    }
                }
                let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                let rem_ms = scan_ms.saturating_sub(elapsed_ms).max(100);
                sleep_interruptible(&scan_rx, rem_ms);
            }
        });

        // 3. 15s Lightweight Hyperliquid 1:1 Synchronization loop
        let rec_engine = self.clone();
        let rec_rx = rx.clone();
        std::thread::spawn(move || {
            let mut gap_fill_retry_streak: u32 = 0;
            while !*rec_rx.borrow() {
                let tick_start = Instant::now();
                let cfg = match rec_engine.db.load_config() {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::error!(error = %e, "15s reconciler failed to load config; skipping sync");
                        sleep_interruptible(&rec_rx, 15_000);
                        continue;
                    }
                };
                let scan_ms = cfg.get_i64("scanner_interval_ms", 3000).max(1000) as u64;
                let reconcile_ms = (scan_ms * 5).max(5000);
                if cfg.trading_run_mode().suspends_background_loops() {
                    sleep_interruptible(&rec_rx, reconcile_ms.min(2000));
                    continue;
                }
                if cfg.execution_mode().is_live_or_testnet() {
                    match rec_engine.reconciler.sync_db_with_hyperliquid() {
                        Ok(rep) => {
                            rec_engine
                                .close_or_cancel_reconciled_carry_peers(&rep.carry_peer_close_ids);
                            let _ = rec_engine.record_portfolio_snapshot(None, None);
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "15s Hyperliquid 1:1 synchronization error");
                        }
                    }
                    if rec_engine.ws_cache.needs_rest_gap_reconcile() {
                        gap_fill_retry_streak = gap_fill_retry_streak.saturating_add(1);
                    } else {
                        gap_fill_retry_streak = 0;
                    }
                } else {
                    gap_fill_retry_streak = 0;
                }
                let gap_wake_ms = compute_gap_fill_wake_ms(gap_fill_retry_streak, reconcile_ms);
                let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                let rem_ms = reconcile_ms.saturating_sub(elapsed_ms).max(250);
                let mut slept = 0u64;
                while slept < rem_ms && !*rec_rx.borrow() {
                    if rec_engine.ws_cache.needs_rest_gap_reconcile() && slept >= gap_wake_ms {
                        break;
                    }
                    let chunk = (rem_ms - slept).min(250);
                    std::thread::sleep(Duration::from_millis(chunk));
                    slept += chunk;
                }
            }
        });

        // 4. 60s Unlocked Auxiliary Sync loop (portfolio, vaultDetails, userFunding, userFees) (`R14-H2`, Sec. 11)
        let aux_engine = self.clone();
        let aux_rx = rx;
        std::thread::spawn(move || {
            while !*aux_rx.borrow() {
                let tick_start = Instant::now();
                if aux_engine
                    .db
                    .load_config_or_default()
                    .trading_run_mode()
                    .suspends_background_loops()
                {
                    sleep_interruptible(&aux_rx, 2000);
                    continue;
                }
                let _ = aux_engine.aux_sync.run_once(false);
                let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                let rem_ms = (AUX_SYNC_INTERVAL_MS as u64)
                    .saturating_sub(elapsed_ms)
                    .max(500);
                sleep_interruptible(&aux_rx, rem_ms);
            }
        });

        tx
    }
}

/// Computes the early-wake backoff (`1s -> 2s -> 4s -> 8s -> reconcile_ms`) for the 15s sync
/// loop when REST gap-fill fails repeatedly after WebSocket reconnects.
fn compute_gap_fill_wake_ms(gap_fill_retry_streak: u32, reconcile_ms: u64) -> u64 {
    if gap_fill_retry_streak == 0 {
        1000
    } else {
        (1000u64.saturating_mul(1u64 << gap_fill_retry_streak.min(4))).min(reconcile_ms)
    }
}

pub fn build_held_position_contexts(
    held: &[HeldAssetView],
    ordered: &[OrderedAssetView],
    eq: f64,
    target_leverage_mult: f64,
) -> Result<HashMap<i64, HeldPositionContext>> {
    build_held_position_contexts_with_chop(held, ordered, eq, target_leverage_mult, &HashSet::new())
}

pub fn build_held_position_contexts_with_chop(
    held: &[HeldAssetView],
    ordered: &[OrderedAssetView],
    eq: f64,
    target_leverage_mult: f64,
    chop_position_ids: &HashSet<i64>,
) -> Result<HashMap<i64, HeldPositionContext>> {
    build_held_position_contexts_with_triggers(
        held,
        ordered,
        eq,
        target_leverage_mult,
        chop_position_ids,
        &HashSet::new(),
    )
}

pub fn build_held_position_contexts_with_triggers(
    held: &[HeldAssetView],
    ordered: &[OrderedAssetView],
    eq: f64,
    target_leverage_mult: f64,
    chop_position_ids: &HashSet<i64>,
    carry_position_ids: &HashSet<i64>,
) -> Result<HashMap<i64, HeldPositionContext>> {
    let mut weight_by_asset: HashMap<i64, f64> = HashMap::new();
    let mut pnl_acc: HashMap<i64, (f64, f64)> = HashMap::new();
    let mut r0_acc: HashMap<i64, (f64, f64)> = HashMap::new();
    let mut opened_at_by_asset: HashMap<i64, i64> = HashMap::new();
    let mut chop_asset_ids: HashSet<i64> = HashSet::new();
    let mut carry_asset_ids: HashSet<i64> = HashSet::new();
    let eq_valid = eq.is_finite() && eq > 1e-6;

    for h in held {
        let side = OrderSide::parse(&h.side)?;
        let open_ts = h.opened_at_ms.unwrap_or(h.created_at_ms);
        if open_ts > 0 {
            opened_at_by_asset
                .entry(h.asset_id)
                .and_modify(|prev| {
                    if open_ts < *prev {
                        *prev = open_ts;
                    }
                })
                .or_insert(open_ts);
        }
        if chop_position_ids.contains(&h.position_id) {
            chop_asset_ids.insert(h.asset_id);
        }
        if carry_position_ids.contains(&h.position_id) {
            carry_asset_ids.insert(h.asset_id);
        }
        let abs_w = if eq_valid
            && h.committed_notional_usdc.is_finite()
            && h.committed_notional_usdc > 1e-6
        {
            h.committed_notional_usdc / eq
        } else if eq_valid
            && h.entry_price.is_finite()
            && h.entry_price > 0.0
            && h.quantity.is_finite()
            && h.quantity > 0.0
        {
            (h.entry_price * h.quantity).abs() / eq
        } else {
            h.portfolio_weight.abs()
        };
        *weight_by_asset.entry(h.asset_id).or_insert(0.0) += abs_w * side.sign();

        let notional = if h.committed_notional_usdc.is_finite() && h.committed_notional_usdc > 0.0 {
            h.committed_notional_usdc
        } else if h.entry_price.is_finite()
            && h.entry_price > 0.0
            && h.quantity.is_finite()
            && h.quantity > 0.0
        {
            (h.entry_price * h.quantity).abs()
        } else {
            1.0
        };
        let frac = held_position_fractional_pnl(h);
        let entry = pnl_acc.entry(h.asset_id).or_insert((0.0, 0.0));
        entry.0 += frac * notional;
        entry.1 += notional;

        if h.entry_r0.is_finite()
            && h.entry_r0 > 0.0
            && h.entry_price.is_finite()
            && h.entry_price > 0.0
        {
            let r0_pct = h.entry_r0 / h.entry_price;
            let r0_entry = r0_acc.entry(h.asset_id).or_insert((0.0, 0.0));
            r0_entry.0 += r0_pct * notional;
            r0_entry.1 += notional;
        }
    }

    for o in ordered {
        let side = OrderSide::parse(&o.side)?;
        if o.created_at_ms > 0 {
            opened_at_by_asset
                .entry(o.asset_id)
                .and_modify(|prev| {
                    if o.created_at_ms < *prev {
                        *prev = o.created_at_ms;
                    }
                })
                .or_insert(o.created_at_ms);
        }
        if chop_position_ids.contains(&o.position_id) {
            chop_asset_ids.insert(o.asset_id);
        }
        if carry_position_ids.contains(&o.position_id) {
            carry_asset_ids.insert(o.asset_id);
        }
        let notional = working_order_notional_usdc(o, target_leverage_mult);
        let w = (notional / eq) * side.sign();
        *weight_by_asset.entry(o.asset_id).or_insert(0.0) += w;
    }

    let mut held_contexts = HashMap::with_capacity(weight_by_asset.len());
    for (asset_id, current_weight) in weight_by_asset {
        let unrealized_pnl_pct = pnl_acc
            .get(&asset_id)
            .filter(|(_, denom)| *denom > 1e-9)
            .map(|(num, denom)| num / denom)
            .unwrap_or(0.0);
        let entry_r0_pct = r0_acc
            .get(&asset_id)
            .filter(|(_, denom)| *denom > 1e-9)
            .map(|(num, denom)| num / denom)
            .unwrap_or(0.0);
        held_contexts.insert(
            asset_id,
            HeldPositionContext {
                current_weight,
                unrealized_pnl_pct,
                entry_r0_pct,
                opened_at_ms: opened_at_by_asset.get(&asset_id).copied().unwrap_or(0),
                is_chop_pair: chop_asset_ids.contains(&asset_id),
                is_carry_pair: carry_asset_ids.contains(&asset_id),
                ..Default::default()
            },
        );
    }

    Ok(held_contexts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::close_ladder::{
        collect_coin_non_trigger_cancels, compute_passive_close_px,
        find_newest_matching_passive_close_oid, is_ioc_no_match_error,
    };
    use aegis_core::is_hl_trigger_order;
    use aegis_db::{AssetUpsertInput, ExchangeOpenPositionSyncInput, OidUpdate};
    use aegis_test_support::mock_http::MockHttpServer;

    fn sample_met_asset() -> ExchangeAsset {
        ExchangeAsset {
            id: 142,
            symbol: "MET-USDC".to_string(),
            coin: "MET".to_string(),
            asset_index: 195,
            sz_decimals: 0,
            tick_size: 0.00001,
            lot_step_size: 1.0,
            max_leverage: 3.0,
            mark_price: 0.2137,
            mid_price: 0.188055,
            oracle_price: 0.25095,
            funding_rate_hourly: 0.0000125,
            day_volume_usdc: 1_000_000.0,
            open_interest_usdc: 500_000.0,
            prev_day_price: 0.22,
            is_core_eligible: false,
            is_event_eligible: false,
            is_priority_watched: true,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    fn setup_live_met_engine(
        base_url: &str,
        stale_db_mark: f64,
        oracle_px: f64,
    ) -> (DatabaseManager, ExecutionEngine, i64) {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();
        let engine = ExecutionEngine::new(db.clone());
        let asset_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "MET".to_string(),
                asset_index: 195,
                sz_decimals: 0,
                tick_size: 0.00001,
                lot_step_size: 1.0,
                max_leverage: 3.0,
                mark_price: stale_db_mark,
                mid_price: stale_db_mark,
                oracle_price: oracle_px,
                funding_rate_hourly: 0.0000125,
                day_volume_usdc: 1_000_000.0,
                open_interest_usdc: 500_000.0,
                prev_day_price: 0.22,
                is_core_eligible: false,
                is_event_eligible: false,
                is_priority_watched: true,
            })
            .unwrap();

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", base_url, None)
            .unwrap();
        db.set_config_value(
            "hyperliquid_allowed_hosts",
            "127.0.0.1,api.hyperliquid.xyz,api.hyperliquid-testnet.xyz",
            None,
        )
        .unwrap();
        db.set_config_value(
            "wallet_address",
            "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23",
            None,
        )
        .unwrap();
        db.set_config_value(
            "private_key",
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318",
            None,
        )
        .unwrap();

        let (pos_id, _) = db
            .sync_open_position_from_exchange_v2(&ExchangeOpenPositionSyncInput {
                asset_id,
                coin: "MET",
                side: OrderSide::Long,
                entry_price: 0.23227,
                mark_price: stale_db_mark,
                quantity: 9634.0,
                committed_notional_usdc: 2058.7858,
                unrealized_pnl_usdc: 0.0,
                portfolio_weight: 0.5,
                protective_stop_px: 0.20111,
                take_profit_px: 0.25086,
                funding_accrued_usdc: 0.0,
                opened_at_ms: Some(now_ms() - 600_000),
            })
            .unwrap();
        db.update_position_tpsl_orders(
            pos_id,
            0.20111,
            OidUpdate::Set("hl-65605015926"),
            0.25086,
            OidUpdate::Set("hl-65648930301"),
        )
        .unwrap();

        (db, engine, pos_id)
    }

    #[test]
    fn test_passive_reduce_only_close_matching_and_non_trigger_cancels() {
        let met = sample_met_asset();
        let band_lo = 0.2137 * (1.0 - 0.038);
        let band_hi = 0.2137 * (1.0 + 0.038);
        let (passive_px, passive_wire_px) = compute_passive_close_px(
            &met,
            false,
            Some((0.16241, 0.21370)),
            0.2137,
            band_lo,
            band_hi,
        );
        assert!((passive_px - 0.21369).abs() < 1e-9);
        assert_eq!(passive_wire_px, "0.21369");

        let orders = vec![
            json!({
                "coin": "MET",
                "oid": 65605015926u64,
                "side": "A",
                "sz": "9634",
                "limitPx": "0.185",
                "reduceOnly": true,
                "isTrigger": true,
                "orderType": "Stop Limit",
                "triggerPx": "0.20111",
                "timestamp": 1000
            }),
            json!({
                "coin": "MET",
                "oid": 70001u64,
                "side": "A",
                "sz": "9634",
                "limitPx": "0.21369",
                "reduceOnly": true,
                "isTrigger": false,
                "orderType": "Limit",
                "triggerPx": "0.0",
                "timestamp": 2000
            }),
            json!({
                "coin": "MET",
                "oid": 70002u64,
                "side": "A",
                "sz": "9633",
                "limitPx": "0.21371",
                "reduceOnly": true,
                "isTrigger": false,
                "orderType": "Limit",
                "triggerPx": "0.0",
                "timestamp": 3000
            }),
            json!({
                "coin": "MET",
                "oid": 70003u64,
                "side": "B",
                "sz": "500",
                "limitPx": "0.21369",
                "reduceOnly": false,
                "isTrigger": false,
                "orderType": "Limit",
                "timestamp": 4000
            }),
        ];

        let keep = find_newest_matching_passive_close_oid(
            &orders,
            &met,
            false,
            9634.0,
            passive_px,
            &passive_wire_px,
        );
        assert_eq!(keep, Some(70002));

        let snap = OpenOrdersSnapshot {
            orders: orders.clone(),
            metadata_complete: true,
        };
        let cancels = collect_coin_non_trigger_cancels(&snap, &met, keep);
        let cancel_oids: Vec<u64> = cancels.iter().map(|c| c.o).collect();
        assert_eq!(cancel_oids, vec![70001, 70003]);

        // R14-M7: incomplete metadata skips non-trigger cancels
        let incomplete_snap = OpenOrdersSnapshot {
            orders,
            metadata_complete: false,
        };
        assert!(collect_coin_non_trigger_cancels(&incomplete_snap, &met, keep).is_empty());

        let pos_tpsl_limit = json!({
            "coin": "MET",
            "oid": 70005u64,
            "side": "A",
            "sz": "9634",
            "limitPx": "0.21369",
            "reduceOnly": true,
            "isTrigger": false,
            "isPositionTpsl": true,
            "orderType": "Limit",
            "triggerPx": "0.0",
            "timestamp": 6000
        });
        assert!(is_hl_trigger_order(&pos_tpsl_limit));
        assert_eq!(
            find_newest_matching_passive_close_oid(
                std::slice::from_ref(&pos_tpsl_limit),
                &met,
                false,
                9634.0,
                passive_px,
                &passive_wire_px
            ),
            None
        );
        let tpsl_snap = OpenOrdersSnapshot {
            orders: vec![pos_tpsl_limit],
            metadata_complete: true,
        };
        assert!(collect_coin_non_trigger_cancels(&tpsl_snap, &met, None).is_empty());
        assert!((parse_hl_f64(Some(&json!(" 0.2137 "))) - 0.2137).abs() < 1e-9);
        assert_eq!(extract_hl_oid(&json!({ "oid": " 70005 " })), Some(70005));

        let too_far_px = json!({
            "coin": "MET",
            "oid": 70004u64,
            "side": "A",
            "sz": " 9634 ",
            "limitPx": "0.21372",
            "reduceOnly": true,
            "isTrigger": false,
            "orderType": "Limit",
            "timestamp": 5000
        });
        assert_eq!(
            find_newest_matching_passive_close_oid(
                &[too_far_px],
                &met,
                false,
                9634.0,
                passive_px,
                &passive_wire_px
            ),
            None
        );
        assert!(is_ioc_no_match_error(Some(
            "Order could not immediately match against any resting orders."
        )));
        assert!(is_ioc_no_match_error(Some("iocCancelRejected")));
    }

    #[test]
    fn test_close_or_cancel_illiquid_book_skips_iocs_and_preserves_passive_reduce_only() {
        let open_orders_state = Arc::new(Mutex::new(vec![
            json!({
                "coin": "MET",
                "oid": 65605015926u64,
                "isTrigger": true,
                "orderType": "Stop Limit",
                "limitPx": "0.185",
                "triggerPx": "0.20111",
                "sz": "9634"
            }),
            json!({
                "coin": "MET",
                "oid": 65648930301u64,
                "isTrigger": true,
                "orderType": "Take Profit Limit",
                "limitPx": "0.258",
                "triggerPx": "0.25086",
                "sz": "9634"
            }),
        ]));
        let open_orders_srv = open_orders_state.clone();
        let submitted_orders = Arc::new(Mutex::new(Vec::<Value>::new()));
        let submitted_srv = submitted_orders.clone();
        let cancelled_oids = Arc::new(Mutex::new(Vec::<u64>::new()));
        let cancelled_srv = cancelled_oids.clone();

        let srv = MockHttpServer::start_json(move |path, body| {
            if path == "/info" {
                let typ = body.get("type").and_then(Value::as_str).unwrap_or("");
                return match typ {
                    "clearinghouseState" => (
                        200,
                        json!({
                            "marginSummary": { "accountValue": "850.0" },
                            "assetPositions": [{
                                "position": {
                                    "coin": "MET",
                                    "szi": "9634",
                                    "entryPx": "0.23227",
                                    "positionValue": "2058.7858"
                                }
                            }]
                        }),
                    ),
                    "l2Book" => (
                        200,
                        json!({
                            "levels": [
                                [{"px": "0.16241", "sz": "193"}],
                                [{"px": "0.21370", "sz": "1400"}]
                            ]
                        }),
                    ),
                    "frontendOpenOrders" | "openOrders" => {
                        (200, Value::Array(open_orders_srv.lock().clone()))
                    }
                    _ => (200, json!([])),
                };
            }
            let action_type = body
                .pointer("/action/type")
                .and_then(Value::as_str)
                .unwrap_or("");
            if action_type == "cancel" {
                if let Some(arr) = body.pointer("/action/cancels").and_then(Value::as_array) {
                    for c in arr {
                        if let Some(o) = c.get("o").and_then(Value::as_u64) {
                            cancelled_srv.lock().push(o);
                        }
                    }
                }
                return (200, json!({ "status": "ok" }));
            }
            if action_type == "order" {
                if let Some(arr) = body.pointer("/action/orders").and_then(Value::as_array) {
                    for ord in arr {
                        submitted_srv.lock().push(ord.clone());
                    }
                }
                return (
                    200,
                    json!({
                        "status": "ok",
                        "response": {
                            "type": "order",
                            "data": {
                                "statuses": [{ "resting": { "oid": 880001u64 } }]
                            }
                        }
                    }),
                );
            }
            (200, json!({ "status": "ok" }))
        });

        let (_db, engine, pos_id) = setup_live_met_engine(&srv.base_url(), 0.20115, 0.2137);

        let rep1 = engine
            .close_or_cancel_position(pos_id, "CLOSE", Some(300))
            .unwrap();
        assert_eq!(rep1.final_status, "OPEN");
        assert!(engine
            .illiquid_close_backoff_ms
            .lock()
            .contains_key(&pos_id));
        assert!(cancelled_oids.lock().is_empty());
        {
            let subs = submitted_orders.lock();
            assert_eq!(subs.len(), 1);
            assert_eq!(subs[0].pointer("/t/limit/tif"), Some(&json!("Gtc")));
            assert_eq!(subs[0].get("r"), Some(&json!(true)));
            assert_eq!(subs[0].get("b"), Some(&json!(false)));
            assert_eq!(subs[0].get("p"), Some(&json!("0.21369")));
            assert_eq!(subs[0].get("s"), Some(&json!("9634")));
        }

        submitted_orders.lock().clear();
        cancelled_oids.lock().clear();
        open_orders_state.lock().push(json!({
            "coin": "MET",
            "oid": 880001u64,
            "side": "A",
            "sz": "9634",
            "limitPx": "0.21369",
            "reduceOnly": true,
            "isTrigger": false,
            "orderType": "Limit",
            "triggerPx": "0.0",
            "timestamp": now_ms()
        }));

        let rep2 = engine
            .close_or_cancel_position(pos_id, "CLOSE", Some(300))
            .unwrap();
        assert_eq!(rep2.final_status, "OPEN");
        assert!(submitted_orders.lock().is_empty());
        assert!(cancelled_oids.lock().is_empty());
    }

    #[test]
    fn test_close_or_cancel_ioc_deduplicates_clamped_prices_and_breaks_early_on_band_reject() {
        let reject_error_msg = Arc::new(Mutex::new(
            "Order could not immediately match against any resting orders.".to_string(),
        ));
        let reject_srv = reject_error_msg.clone();
        let submitted_orders = Arc::new(Mutex::new(Vec::<Value>::new()));
        let submitted_srv = submitted_orders.clone();

        let srv = MockHttpServer::start_json(move |path, body| {
            if path == "/info" {
                let typ = body.get("type").and_then(Value::as_str).unwrap_or("");
                return match typ {
                    "clearinghouseState" => (
                        200,
                        json!({
                            "marginSummary": { "accountValue": "850.0" },
                            "assetPositions": [{
                                "position": {
                                    "coin": "MET",
                                    "szi": "9634",
                                    "entryPx": "0.23227",
                                    "positionValue": "1926.80"
                                }
                            }]
                        }),
                    ),
                    "l2Book" => (
                        200,
                        json!({
                            "levels": [
                                [{"px": "0.19300", "sz": "10"}],
                                [{"px": "0.21000", "sz": "1000"}]
                            ]
                        }),
                    ),
                    "frontendOpenOrders" | "openOrders" => (
                        200,
                        json!([
                            {
                                "coin": "MET",
                                "oid": 65605015926u64,
                                "isTrigger": true,
                                "orderType": "Stop Limit",
                                "limitPx": "0.185",
                                "triggerPx": "0.20111",
                                "sz": "9634"
                            },
                            {
                                "coin": "MET",
                                "oid": 65648930301u64,
                                "isTrigger": true,
                                "orderType": "Take Profit Limit",
                                "limitPx": "0.258",
                                "triggerPx": "0.25086",
                                "sz": "9634"
                            }
                        ]),
                    ),
                    _ => (200, json!([])),
                };
            }
            if body.pointer("/action/type").and_then(Value::as_str) == Some("order") {
                if let Some(arr) = body.pointer("/action/orders").and_then(Value::as_array) {
                    let mut is_ioc = false;
                    for ord in arr {
                        is_ioc = ord.pointer("/t/limit/tif").and_then(Value::as_str) == Some("Ioc");
                        submitted_srv.lock().push(ord.clone());
                    }
                    if is_ioc {
                        let msg = reject_srv.lock().clone();
                        return (
                            200,
                            json!({
                                "status": "ok",
                                "response": {
                                    "type": "order",
                                    "data": { "statuses": [{ "error": msg }] }
                                }
                            }),
                        );
                    }
                }
                return (
                    200,
                    json!({
                        "status": "ok",
                        "response": {
                            "type": "order",
                            "data": { "statuses": [{ "resting": { "oid": 880002u64 } }] }
                        }
                    }),
                );
            }
            (200, json!({ "status": "ok" }))
        });

        let (_db, engine, pos_id) = setup_live_met_engine(&srv.base_url(), 0.20000, 0.20000);

        let rep_a = engine
            .close_or_cancel_position(pos_id, "CLOSE", Some(300))
            .unwrap();
        assert_eq!(rep_a.final_status, "OPEN");
        {
            let subs = submitted_orders.lock();
            let ioc_prices: Vec<&str> = subs
                .iter()
                .filter(|o| o.pointer("/t/limit/tif").and_then(Value::as_str) == Some("Ioc"))
                .filter_map(|o| o.get("p").and_then(Value::as_str))
                .collect();
            assert_eq!(ioc_prices, vec!["0.193", "0.1924"]);
            let gtc_count = subs
                .iter()
                .filter(|o| o.pointer("/t/limit/tif").and_then(Value::as_str) == Some("Gtc"))
                .count();
            assert_eq!(gtc_count, 1);
        }

        submitted_orders.lock().clear();
        *reject_error_msg.lock() = "Temporary liquidity lock".to_string();
        let rep_b = engine
            .close_or_cancel_position(pos_id, "CLOSE", Some(300))
            .unwrap();
        assert_eq!(rep_b.final_status, "OPEN");
        {
            let subs = submitted_orders.lock();
            let ioc_prices: Vec<&str> = subs
                .iter()
                .filter(|o| o.pointer("/t/limit/tif").and_then(Value::as_str) == Some("Ioc"))
                .filter_map(|o| o.get("p").and_then(Value::as_str))
                .collect();
            assert_eq!(ioc_prices, vec!["0.193", "0.1924"]);
        }
    }

    #[test]
    fn test_passes_entry_l2_liquidity_gate_and_oracle_deviation() {
        let healthy = L2BookDepthSnapshot {
            best_bid: 100.0,
            best_ask: 100.05,
            spread_bps: 5.0,
            bid_depth_15bps_usdc: 500.0,
            ask_depth_15bps_usdc: 500.0,
        };
        assert!(passes_entry_l2_liquidity_gate(&healthy, 200.0, 20.0).is_ok());

        // Default floor: $150.0 vs 1.5 * $60 = $90 -> requires $150 on both sides
        let exact_floor = L2BookDepthSnapshot {
            best_bid: 100.0,
            best_ask: 100.20,
            spread_bps: 20.0,
            bid_depth_15bps_usdc: 150.0,
            ask_depth_15bps_usdc: 150.0,
        };
        assert!(passes_entry_l2_liquidity_gate(&exact_floor, 60.0, 20.0).is_ok());

        let wide = L2BookDepthSnapshot {
            spread_bps: 54.0,
            ..healthy
        };
        assert!(passes_entry_l2_liquidity_gate(&wide, 200.0, 20.0)
            .unwrap_err()
            .contains("ENTRY_SPREAD_TOO_WIDE"));

        let thin_ask = L2BookDepthSnapshot {
            ask_depth_15bps_usdc: 149.99,
            ..healthy
        };
        assert!(passes_entry_l2_liquidity_gate(&thin_ask, 60.0, 20.0)
            .unwrap_err()
            .contains("ENTRY_L2_DEPTH_TOO_THIN"));

        let thin_bid = L2BookDepthSnapshot {
            bid_depth_15bps_usdc: 599.9,
            ask_depth_15bps_usdc: 800.0,
            ..healthy
        };
        assert!(passes_entry_l2_liquidity_gate(&thin_bid, 400.0, 20.0)
            .unwrap_err()
            .contains("ENTRY_L2_DEPTH_TOO_THIN"));
        let ok_bid = L2BookDepthSnapshot {
            bid_depth_15bps_usdc: 600.0,
            ask_depth_15bps_usdc: 600.0,
            ..healthy
        };
        assert!(passes_entry_l2_liquidity_gate(&ok_bid, 400.0, 20.0).is_ok());

        // Custom multiplier/floor override works identically
        assert!(passes_entry_l2_liquidity_gate_with_thresholds(
            &L2BookDepthSnapshot {
                bid_depth_15bps_usdc: 25.0,
                ask_depth_15bps_usdc: 25.0,
                ..healthy
            },
            60.0,
            20.0,
            0.25,
            25.0
        )
        .is_ok());

        // Oracle deviation gate rejects invalid oracle & >1.5% / >90bps divergence
        let mut met = sample_met_asset();
        assert!(passes_entry_oracle_deviation_gate(&met, 0.015).is_err());
        met.mark_price = 0.251;
        met.mid_price = 0.2509;
        assert!(passes_entry_oracle_deviation_gate(&met, 0.015).is_ok());
        met.oracle_price = 0.0;
        assert!(passes_entry_oracle_deviation_gate(&met, 0.015).is_err());

        // Tightened 90 bps oracle basis gate + mark-vs-mid dislocation gate (`Item 4`)
        let mut near_like = sample_met_asset();
        near_like.symbol = "NEAR-USDC".to_string();
        near_like.coin = "NEAR".to_string();
        near_like.oracle_price = 2.5614;
        near_like.mark_price = 2.5868; // ~99.2 bps vs oracle
        near_like.mid_price = 2.5860;
        assert!(passes_entry_oracle_deviation_gate(&near_like, 0.009).is_err());
        assert!(passes_entry_oracle_deviation_gate(&near_like, 0.015).is_ok());

        let mut bnb_like = sample_met_asset();
        bnb_like.oracle_price = 411.85;
        bnb_like.mark_price = 409.58; // ~55.1 bps vs oracle
        bnb_like.mid_price = 409.50; // ~2.0 bps vs mark
        assert!(passes_entry_oracle_deviation_gate(&bnb_like, 0.009).is_ok());
        assert!(passes_entry_mark_mid_gate(&bnb_like, 40.0).is_ok());
        assert!(passes_entry_mark_mid_gate(&bnb_like, 0.0).is_ok()); // 0 disables

        bnb_like.mid_price = 412.00; // ~58.7 bps mark-vs-mid dislocation
        assert!(passes_entry_mark_mid_gate(&bnb_like, 40.0).is_err());
    }

    #[test]
    fn test_wave4_build_held_position_contexts_uses_committed_notional_and_r0_pct() {
        let base = HeldAssetView {
            position_id: 1,
            asset_id: 10,
            symbol: "SOL-USDC".to_string(),
            coin: "SOL".to_string(),
            client_order_id: "coid-1".to_string(),
            side: "SHORT".to_string(),
            quantity: 2.0,
            committed_notional_usdc: 150.0,
            portfolio_weight: -0.25, // stale DB weight must be ignored when committed_notional > 0
            entry_price: 100.0,
            mark_price: 99.45,
            protective_stop_px: 107.0,
            entry_r0: 7.0,
            protective_stop_oid: None,
            stop_distance_pct: Some(7.0),
            take_profit_px: 85.0,
            take_profit_oid: None,
            tp_distance_pct: Some(15.0),
            highest_price_seen: 100.0,
            lowest_price_seen: 99.45,
            unrealized_pnl_usdc: 1.1,
            unrealized_pnl_pct: 0.55,
            realized_pnl_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            fees_paid_usdc: 0.0,
            s1_weight_contrib: -0.25,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            s4_weight_contrib: 0.0,
            latest_target_weight: -0.15,
            latest_delta_weight: 0.10,
            created_at_ms: 1_700_000_000_000,
            opened_at_ms: Some(1_700_000_000_000),
            updated_at_ms: 1_700_000_000_000,
        };
        let mut fallback_qty = base.clone();
        fallback_qty.position_id = 2;
        fallback_qty.asset_id = 11;
        fallback_qty.side = "LONG".to_string();
        fallback_qty.committed_notional_usdc = 0.0;
        fallback_qty.entry_price = 50.0;
        fallback_qty.mark_price = 50.0;
        fallback_qty.quantity = 4.0; // 200 / 1000 = 0.20
        fallback_qty.portfolio_weight = 0.40;
        fallback_qty.entry_r0 = 2.5; // 2.5 / 50 = 0.05

        let mut fallback_pw = base.clone();
        fallback_pw.position_id = 3;
        fallback_pw.asset_id = 12;
        fallback_pw.committed_notional_usdc = 0.0;
        fallback_pw.quantity = 0.0;
        fallback_pw.portfolio_weight = -0.12;
        fallback_pw.entry_r0 = 0.0;

        let ctxs =
            build_held_position_contexts(&[base, fallback_qty, fallback_pw], &[], 1000.0, 1.0)
                .expect("contexts");

        let c10 = ctxs.get(&10).unwrap();
        assert!((c10.current_weight - (-0.15)).abs() < 1e-9);
        assert!((c10.entry_r0_pct - 0.07).abs() < 1e-9);

        let c11 = ctxs.get(&11).unwrap();
        assert!((c11.current_weight - 0.20).abs() < 1e-9);
        assert!((c11.entry_r0_pct - 0.05).abs() < 1e-9);

        let c12 = ctxs.get(&12).unwrap();
        assert!((c12.current_weight - (-0.12)).abs() < 1e-9);
        assert!((c12.entry_r0_pct - 0.0).abs() < 1e-9);
    }

    #[test]
    fn test_compute_gap_fill_wake_ms_exponential_backoff() {
        assert_eq!(compute_gap_fill_wake_ms(0, 15_000), 1_000);
        assert_eq!(compute_gap_fill_wake_ms(1, 15_000), 2_000);
        assert_eq!(compute_gap_fill_wake_ms(2, 15_000), 4_000);
        assert_eq!(compute_gap_fill_wake_ms(3, 15_000), 8_000);
        assert_eq!(compute_gap_fill_wake_ms(4, 15_000), 15_000);
        assert_eq!(compute_gap_fill_wake_ms(10, 15_000), 15_000);
    }

    #[test]
    fn test_chop_build_held_position_contexts_with_chop_populates_flags_and_opened_at_ms() {
        let held_chop = HeldAssetView {
            position_id: 101,
            asset_id: 10,
            symbol: "SOL-USDC".to_string(),
            coin: "SOL".to_string(),
            client_order_id: "coid-chop-held".to_string(),
            side: "LONG".to_string(),
            quantity: 2.0,
            committed_notional_usdc: 200.0,
            portfolio_weight: 0.20,
            entry_price: 100.0,
            mark_price: 100.5,
            protective_stop_px: 97.4,
            entry_r0: 2.6,
            protective_stop_oid: None,
            stop_distance_pct: Some(2.6),
            take_profit_px: 102.0,
            take_profit_oid: None,
            tp_distance_pct: Some(2.0),
            highest_price_seen: 100.5,
            lowest_price_seen: 100.0,
            unrealized_pnl_usdc: 1.0,
            unrealized_pnl_pct: 0.5,
            realized_pnl_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            fees_paid_usdc: 0.0,
            s1_weight_contrib: 0.0,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.20,
            s4_weight_contrib: 0.0,
            latest_target_weight: 0.20,
            latest_delta_weight: 0.0,
            created_at_ms: 1_700_000_000_000,
            opened_at_ms: Some(1_700_000_100_000),
            updated_at_ms: 1_700_000_100_000,
        };
        let mut held_regular = held_chop.clone();
        held_regular.position_id = 102;
        held_regular.asset_id = 11;
        held_regular.symbol = "BTC-USDC".to_string();
        held_regular.coin = "BTC".to_string();
        held_regular.opened_at_ms = None;
        held_regular.created_at_ms = 1_700_000_200_000;

        let ordered_chop = OrderedAssetView {
            position_id: 103,
            asset_id: 12,
            symbol: "ETH-USDC".to_string(),
            coin: "ETH".to_string(),
            client_order_id: "coid-chop-ord".to_string(),
            exchange_order_id: None,
            side: "SHORT".to_string(),
            fsm_state: "WORKING_ALO".to_string(),
            requested_quantity: 0.1,
            filled_quantity: 0.0,
            reserved_margin_usdc: 100.0,
            limit_price: 2_000.0,
            mid_price: 2_000.0,
            mark_price: 2_000.0,
            distance_from_mid_bps: 0.0,
            protective_stop_px: 2_052.0,
            take_profit_px: 1_960.0,
            chase_count: 0,
            s1_weight_contrib: 0.0,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: -0.20,
            s4_weight_contrib: 0.0,
            created_at_ms: 1_700_000_300_000,
            updated_at_ms: 1_700_000_300_000,
        };

        let held_slice = [held_chop, held_regular];
        let ord_slice = [ordered_chop];
        let compat = build_held_position_contexts(&held_slice, &ord_slice, 1_000.0, 1.0).unwrap();
        assert!(!compat[&10].is_chop_pair);
        assert_eq!(compat[&10].opened_at_ms, 1_700_000_100_000);
        assert!(!compat[&11].is_chop_pair);
        assert_eq!(compat[&11].opened_at_ms, 1_700_000_200_000);
        assert!(!compat[&12].is_chop_pair);
        assert_eq!(compat[&12].opened_at_ms, 1_700_000_300_000);

        let chop_pids: HashSet<i64> = [101, 103].into_iter().collect();
        let with_chop = build_held_position_contexts_with_chop(
            &held_slice,
            &ord_slice,
            1_000.0,
            1.0,
            &chop_pids,
        )
        .unwrap();
        assert!(with_chop[&10].is_chop_pair);
        assert_eq!(with_chop[&10].opened_at_ms, 1_700_000_100_000);
        assert!(!with_chop[&11].is_chop_pair);
        assert!(with_chop[&12].is_chop_pair);
        assert_eq!(with_chop[&12].opened_at_ms, 1_700_000_300_000);
    }

    fn mk_test_held(
        pid: i64,
        aid: i64,
        side: &str,
        notional: f64,
        opened_at_ms: i64,
    ) -> HeldAssetView {
        HeldAssetView {
            position_id: pid,
            asset_id: aid,
            symbol: format!("COIN{aid}-USDC"),
            coin: format!("COIN{aid}"),
            client_order_id: format!("coid-{pid}"),
            side: side.to_string(),
            quantity: notional / 100.0,
            committed_notional_usdc: notional,
            portfolio_weight: (notional / 10_000.0) * if side == "LONG" { 1.0 } else { -1.0 },
            entry_price: 100.0,
            mark_price: 100.0,
            protective_stop_px: if side == "LONG" { 98.2 } else { 101.8 },
            entry_r0: 1.8,
            protective_stop_oid: None,
            stop_distance_pct: Some(1.8),
            take_profit_px: if side == "LONG" { 105.0 } else { 95.0 },
            take_profit_oid: None,
            tp_distance_pct: Some(5.0),
            highest_price_seen: 100.0,
            lowest_price_seen: 100.0,
            unrealized_pnl_usdc: 0.0,
            unrealized_pnl_pct: 0.0,
            realized_pnl_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            fees_paid_usdc: 0.0,
            s1_weight_contrib: 0.0,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            s4_weight_contrib: 0.0,
            latest_target_weight: 0.0,
            latest_delta_weight: 0.0,
            created_at_ms: opened_at_ms,
            opened_at_ms: Some(opened_at_ms),
            updated_at_ms: opened_at_ms,
        }
    }

    fn mk_test_sig(aid: i64, target_w: f64, trigger: Option<&str>) -> SleeveSignalInput {
        SleeveSignalInput {
            asset_id: aid,
            symbol: format!("COIN{aid}-USDC"),
            coin: format!("COIN{aid}"),
            mark_price: 100.0,
            day_volume_usdc: 50_000_000.0,
            funding_rate_hourly: 0.0001,
            annualized_vol: 0.50,
            market_beta: 1.0,
            s1_mom_score: 0.5,
            s1_carry_score: 0.2,
            s2_trend_alignment: 1,
            s2_vol_surge_ratio: 1.2,
            s3_funding_zscore: 0.0,
            s3_flush_atr_mult: 0.0,
            w_s1_carry_mom: if trigger.is_none() { target_w } else { 0.0 },
            w_s2_trend_breakout: 0.0,
            w_s3_event_reversion: if trigger.is_some() { target_w } else { 0.0 },
            raw_combined_weight: target_w,
            target_weight: target_w,
            current_weight: 0.0,
            delta_weight: target_w,
            event_trigger: trigger.map(str::to_string),
            rebalance_action: if target_w >= 0.0 {
                ACTION_OPEN_LONG.to_string()
            } else {
                ACTION_OPEN_SHORT.to_string()
            },
        }
    }

    #[test]
    fn test_v22_carry_pair_hedging_slot_check_context_and_unhedged_cleanup() {
        let now = 1_700_050_000_000_i64;
        let h_long_1 = mk_test_held(201, 1, "LONG", 1_000.0, now - 10 * 3_600_000);
        let h_short_1 = mk_test_held(202, 2, "SHORT", 1_000.0, now - 10 * 3_600_000);
        let h_long_unhedged_young = mk_test_held(203, 3, "LONG", 1_000.0, now - 30 * 60_000);
        let h_long_unhedged_stale = mk_test_held(204, 4, "LONG", 1_000.0, now - 3 * 3_600_000);
        let carry_pids: HashSet<i64> = [201, 202, 203, 204].into_iter().collect();

        // HeldPositionContext sets is_carry_pair accurately
        let ctxs = build_held_position_contexts_with_triggers(
            &[h_long_1.clone(), h_short_1.clone()],
            &[],
            10_000.0,
            1.85,
            &HashSet::new(),
            &carry_pids,
        )
        .unwrap();
        assert!(ctxs[&1].is_carry_pair);
        assert!(ctxs[&2].is_carry_pair);
        assert!(!ctxs[&1].is_chop_pair);

        // Balanced pair: neither side is a hedge leg, and no stale unhedged cleanup
        let (l_bal, s_bal) =
            count_active_carry_legs(&[h_long_1.clone(), h_short_1.clone()], &[], &carry_pids);
        assert_eq!((l_bal, s_bal), (1, 1));
        let sig_short = mk_test_sig(5, -0.10, Some(TRIGGER_CARRY_PAIR));
        let sig_long = mk_test_sig(6, 0.10, Some(TRIGGER_CARRY_PAIR));
        assert!(!is_carry_hedge_leg_signal(&sig_short, l_bal, s_bal));
        assert!(!is_carry_hedge_leg_signal(&sig_long, l_bal, s_bal));
        assert!(find_stale_unhedged_carry_leg_ids(
            &[h_long_1.clone(), h_short_1.clone()],
            &[],
            &carry_pids,
            now,
            2.0
        )
        .is_empty());

        // Imbalanced (2 longs, 1 short): short signal is hedge leg; young unpaired long NOT closed!
        let held_young_imbal = vec![h_long_1.clone(), h_short_1.clone(), h_long_unhedged_young];
        let (l_imb, s_imb) = count_active_carry_legs(&held_young_imbal, &[], &carry_pids);
        assert_eq!((l_imb, s_imb), (2, 1));
        assert!(is_carry_hedge_leg_signal(&sig_short, l_imb, s_imb));
        assert!(!is_carry_hedge_leg_signal(&sig_long, l_imb, s_imb));
        assert!(
            find_stale_unhedged_carry_leg_ids(&held_young_imbal, &[], &carry_pids, now, 2.0)
                .is_empty(),
            "young unpaired carry leg must not close older hedged leg or itself before 2.0h"
        );

        // Stale unpaired long (> 2.0h) IS selected for auto-close while older paired long is untouched
        let held_stale_imbal = vec![h_long_1, h_short_1, h_long_unhedged_stale];
        let stale =
            find_stale_unhedged_carry_leg_ids(&held_stale_imbal, &[], &carry_pids, now, 2.0);
        assert_eq!(stale, vec![204]);

        // Pair slot check requires active + 2 <= max_open_positions
        assert!(has_capacity_for_new_carry_pair(4, 0, 6));
        assert!(!has_capacity_for_new_carry_pair(5, 0, 6));
        assert!(!has_capacity_for_new_carry_pair(4, 1, 6));
    }

    #[test]
    fn test_v22_funding_hold_cost_vs_gross_edge_gate() {
        // Default TP=5.5%, SL=4.0% -> expected_gross_edge_pct = 0.055*0.44 - 0.04*0.56 = 0.0018
        // 50% threshold = 0.0009 over 8h -> max adverse hourly = 0.0001125
        // Adverse funding 0.00015/hr * 8h = 0.0012 > 0.0009 -> blocked!
        assert!(!passes_funding_hold_cost_gate(
            OrderSide::Long,
            0.00015,
            8.0,
            0.055,
            0.040
        ));
        // Mild adverse funding 0.00010/hr * 8h = 0.0008 <= 0.0009 -> allowed!
        assert!(passes_funding_hold_cost_gate(
            OrderSide::Long,
            0.00010,
            8.0,
            0.055,
            0.040
        ));
        // Favorable funding (Long with negative funding, Short with positive funding) -> always allowed!
        assert!(passes_funding_hold_cost_gate(
            OrderSide::Long,
            -0.0005,
            8.0,
            0.055,
            0.040
        ));
        assert!(passes_funding_hold_cost_gate(
            OrderSide::Short,
            0.0005,
            8.0,
            0.055,
            0.040
        ));
        // Large expected edge (TP=10%, SL=3% -> edge=0.0272 -> 50%=0.0136) absorbs 0.0005/hr * 8h = 0.004
        assert!(passes_funding_hold_cost_gate(
            OrderSide::Long,
            0.0005,
            8.0,
            0.10,
            0.03
        ));
        // Default 4.0h hold window: 2 bps/hr (0.0002) * 4h = 8 bps <= 9 bps -> allowed (so N6/W4 can operate);
        // 2.5 bps/hr (0.00025) * 4h = 10 bps > 9 bps -> blocked!
        assert!(passes_funding_hold_cost_gate(
            OrderSide::Long,
            0.0002,
            4.0,
            0.055,
            0.040
        ));
        assert!(!passes_funding_hold_cost_gate(
            OrderSide::Long,
            0.00025,
            4.0,
            0.055,
            0.040
        ));
    }

    #[test]
    fn test_v22_funding_aware_exit_timing() {
        let hour_base = 1_700_000_000_000_i64 - (1_700_000_000_000_i64).rem_euclid(3_600_000);
        let at_50min = hour_base + 50 * 60_000; // 600s before :00 (inside 900s defer, outside 300s accel)
        let at_57min = hour_base + 57 * 60_000; // 180s before :00 (inside both 900s and 300s)
        let at_20min = hour_base + 20 * 60_000; // 2400s before :00 (outside both)

        // Long receiving funding (-0.0002 <= -0.0001) within 900s -> Defer
        assert_eq!(
            evaluate_funding_exit_timing(OrderSide::Long, -0.0002, at_50min, 900, 0.0001, false),
            FundingExitTimingAction::DeferForFavorableFunding
        );
        // Short receiving funding (+0.0002 -> -1 * 0.0002 <= -0.0001) within 900s -> Defer
        assert_eq!(
            evaluate_funding_exit_timing(OrderSide::Short, 0.0002, at_50min, 900, 0.0001, false),
            FundingExitTimingAction::DeferForFavorableFunding
        );
        // Long about to pay >= 0.0003 within 300s -> AccelerateImmediateIoc
        assert_eq!(
            evaluate_funding_exit_timing(OrderSide::Long, 0.00035, at_57min, 900, 0.0001, false),
            FundingExitTimingAction::AccelerateImmediateIoc
        );
        // Short about to pay >= 0.0003 (-0.00035 -> signed = +0.00035) within 300s -> AccelerateImmediateIoc
        assert_eq!(
            evaluate_funding_exit_timing(OrderSide::Short, -0.00035, at_57min, 900, 0.0001, false),
            FundingExitTimingAction::AccelerateImmediateIoc
        );
        // Outside window -> ProceedNormal
        assert_eq!(
            evaluate_funding_exit_timing(OrderSide::Long, -0.0005, at_20min, 900, 0.0001, false),
            FundingExitTimingAction::ProceedNormal
        );
        assert_eq!(
            evaluate_funding_exit_timing(OrderSide::Long, 0.0005, at_50min, 900, 0.0001, false),
            FundingExitTimingAction::ProceedNormal
        );
        // Urgent exits (SL/TP/early-loser/flip) strictly skip timing adjustments
        assert_eq!(
            evaluate_funding_exit_timing(OrderSide::Long, -0.0005, at_57min, 900, 0.0001, true),
            FundingExitTimingAction::ProceedNormal
        );
        assert_eq!(
            evaluate_funding_exit_timing(OrderSide::Long, 0.0005, at_57min, 900, 0.0001, true),
            FundingExitTimingAction::ProceedNormal
        );
    }

    #[test]
    fn test_v22_graduated_drawdown_wiring_weakest_sleeve_and_snapshot_vol() {
        // Ratchet progression + watermark-only reset
        let (t0, wm0) =
            evaluate_graduated_drawdown(10_000.0, 0.0, DrawdownTier::Normal, 0.05, 0.10, 0.15);
        assert_eq!(t0, DrawdownTier::Normal);
        assert!((wm0 - 10_000.0).abs() < 1e-6);

        let (t1, wm1) = evaluate_graduated_drawdown(9_400.0, wm0, t0, 0.05, 0.10, 0.15);
        assert_eq!(t1, DrawdownTier::Tier1HalfGross);
        assert!((t1.gross_multiplier() - 0.50).abs() < 1e-9);
        assert!((wm1 - 10_000.0).abs() < 1e-6);

        let (t2, wm2) = evaluate_graduated_drawdown(8_900.0, wm1, t1, 0.05, 0.10, 0.15);
        assert_eq!(t2, DrawdownTier::Tier2QuarterGrossFreezeWeakest);
        assert!((t2.gross_multiplier() - 0.25).abs() < 1e-9);
        assert!(t2.freeze_weakest_sleeve());

        // Partial recovery below watermark stays ratcheted at Tier 2
        let (t2_hold, _) = evaluate_graduated_drawdown(9_800.0, wm2, t2, 0.05, 0.10, 0.15);
        assert_eq!(t2_hold, DrawdownTier::Tier2QuarterGrossFreezeWeakest);

        // Full recovery >= watermark resets to Normal and advances watermark
        let (t_reset, wm_new) =
            evaluate_graduated_drawdown(10_200.0, wm2, t2_hold, 0.05, 0.10, 0.15);
        assert_eq!(t_reset, DrawdownTier::Normal);
        assert!((wm_new - 10_200.0).abs() < 1e-6);

        // Weakest sleeve identification + Tier 2 allocator freeze
        let perf = SleeveRollingPerformance {
            sharpe: [1.2, -0.8, 0.4, 0.9],
            observations: [30, 30, 30, 30],
            lookback_days: 90,
        };
        let weakest = identify_weakest_sleeve(Some(&perf));
        assert_eq!(weakest, Some(1));
        let mut alloc_cfg = AllocatorConfig::default();
        let orig_gross = alloc_cfg.max_gross_leverage_x;
        apply_graduated_drawdown_to_allocator_config(&mut alloc_cfg, t2, weakest);
        assert!((alloc_cfg.max_gross_leverage_x - orig_gross * 0.25).abs() < 1e-9);
        assert_eq!(alloc_cfg.s2_trend_breakout_budget, 0.0);
        assert!(!alloc_cfg.enable_dynamic_sleeve_allocation);
        assert!(alloc_cfg.s1_carry_mom_budget > 0.0);

        // Realized portfolio EWMA vol from snapshots
        let base_ts = 1_700_000_000_000_i64;
        let snaps: Vec<PortfolioSnapshot> = (0..25)
            .map(|i| {
                let mult =
                    1.0 + if i % 2 == 0 { 0.004 } else { -0.003 } * ((i % 5 + 1) as f64 * 0.2);
                PortfolioSnapshot {
                    id: i as i64 + 1,
                    total_equity_usdc: 10_000.0 * mult,
                    uncapped_equity_usdc: 10_000.0 * mult,
                    available_cash_usdc: 5_000.0,
                    reserved_order_cash_usdc: 0.0,
                    committed_notional_usdc: 5_000.0,
                    net_notional_usdc: 1_000.0,
                    gross_leverage_x: 0.5,
                    net_leverage_x: 0.1,
                    market_beta_exposure: 0.1,
                    market_breadth_bull: 0.55,
                    market_regime_label: "NEUTRAL".to_string(),
                    risk_tier: "EXTREME".to_string(),
                    leverage_multiplier: 1.85,
                    s1_gross_weight: 0.2,
                    s2_gross_weight: 0.2,
                    s3_gross_weight: 0.1,
                    s4_gross_weight: 0.0,
                    working_order_count: 0,
                    open_long_count: 1,
                    open_short_count: 0,
                    eligible_coin_count: 20,
                    created_at_ms: base_ts + (i as i64) * 14_400_000,
                    updated_at_ms: base_ts + (i as i64) * 14_400_000,
                }
            })
            .collect();
        let realized_vol = compute_realized_portfolio_vol_from_snapshots(&snaps, 4.0, 30.0);
        assert!(
            realized_vol.is_some_and(|v| v.is_finite() && v > 0.0),
            "expected positive finite realized portfolio EWMA vol, got {realized_vol:?}"
        );
    }

    #[test]
    fn test_v22_maintenance_margin_buffer_trigger_and_ordering() {
        // 3.0x buffer: equity=2900, maint_margin=1000 -> 2.9x < 3.0x -> breached!
        assert!(is_maintenance_margin_buffer_breached(2_900.0, 1_000.0, 3.0));
        // equity=3000, maint_margin=1000 -> 3.0x -> healthy!
        assert!(!is_maintenance_margin_buffer_breached(
            3_000.0, 1_000.0, 3.0
        ));
        // zero equity or zero maint_margin -> never false-trigger
        assert!(!is_maintenance_margin_buffer_breached(0.0, 1_000.0, 3.0));
        assert!(!is_maintenance_margin_buffer_breached(3_000.0, 0.0, 3.0));

        // Highest estimated maintenance margin (notional / (2 * max_leverage)) sorts first
        let now = 1_700_000_000_000_i64;
        let mut holdings = vec![
            mk_test_held(1, 10, "LONG", 4_000.0, now), // max_lev=40 -> est_mm = 50
            mk_test_held(2, 11, "LONG", 2_000.0, now), // max_lev=5  -> est_mm = 200 (highest!)
            mk_test_held(3, 12, "SHORT", 3_000.0, now), // max_lev=20 -> est_mm = 75
        ];
        let mut max_lev = HashMap::new();
        max_lev.insert(10, 40.0);
        max_lev.insert(11, 5.0);
        max_lev.insert(12, 20.0);
        sort_holdings_for_liq_buffer_deleverage(&mut holdings, &max_lev);
        assert_eq!(holdings[0].position_id, 2);
        assert_eq!(holdings[1].position_id, 3);
        assert_eq!(holdings[2].position_id, 1);
    }

    #[test]
    fn test_v22_covariance_sigma_gate_and_scale_order_predicate() {
        let mut risk = RiskEngine::default();
        risk.limits.max_portfolio_sigma_pct = 0.10;
        risk.limits.min_order_notional_usdc = 12.0;

        // Build volatile 4h bars for asset 1 (~65%+ annualized vol)
        let base_ts = 1_700_000_000_000_i64;
        let mut px = 100.0_f64;
        let bars_1: Vec<OhlcvBar> = (0..60)
            .map(|i| {
                px *= if i % 2 == 0 { 1.02 } else { 0.9805 };
                OhlcvBar {
                    id: i as i64 + 1,
                    asset_id: 1,
                    timeframe: "4h".to_string(),
                    timestamp_ms: base_ts + (i as i64) * 14_400_000,
                    open: px,
                    high: px * 1.01,
                    low: px * 0.99,
                    close: px,
                    volume: 10_000.0,
                    funding_rate: 0.0,
                    created_at_ms: base_ts,
                    updated_at_ms: base_ts,
                }
            })
            .collect();
        let mut bars_map = HashMap::new();
        bars_map.insert(1, bars_1);

        // Large candidate ($3,000 on $10,000 equity) exceeds 10% sigma -> scaled down cleanly
        let (scaled_qty, scaled_ntl) = apply_covariance_sigma_gate(
            &risk,
            10_000.0,
            &HashMap::new(),
            1,
            OrderSide::Long,
            30.0,
            100.0,
            0.01,
            2,
            &bars_map,
        )
        .expect("should scale down cleanly to fit 10% sigma ceiling");
        assert!(scaled_qty < 30.0 && scaled_qty > 0.0);
        assert!((12.0..3_000.0).contains(&scaled_ntl));

        // Already above sigma ceiling: same-direction add is blocked, opposite-direction hedge passes!
        let mut existing = HashMap::new();
        existing.insert(1, 4_000.0);
        assert!(apply_covariance_sigma_gate(
            &risk,
            10_000.0,
            &existing,
            1,
            OrderSide::Long,
            5.0,
            100.0,
            0.01,
            2,
            &bars_map,
        )
        .is_err());
        assert!(apply_covariance_sigma_gate(
            &risk,
            10_000.0,
            &existing,
            1,
            OrderSide::Short,
            5.0,
            100.0,
            0.01,
            2,
            &bars_map,
        )
        .is_ok());

        // Scale-order routing predicate
        assert!(should_route_scale_order_entry(
            true, false, false, false, 0.15, 200.0, 12.0
        ));
        assert!(!should_route_scale_order_entry(
            false, false, false, false, 0.15, 200.0, 12.0
        ));
        assert!(!should_route_scale_order_entry(
            true, true, false, false, 0.15, 200.0, 12.0
        ));
        assert!(!should_route_scale_order_entry(
            true, false, false, true, 0.15, 200.0, 12.0
        ));
        assert!(!should_route_scale_order_entry(
            true, false, false, false, 0.15, 20.0, 12.0
        ));

        // TWAP routing guard: small MakerOnly orders ($200/$500) stay on OrderChaser;
        // >= $50,000 or >= $2,500 aggressive ChaseToIoc orders exceeding depth fraction route to TWAP.
        assert!(!should_route_twap_entry(
            true,
            true,
            200.0,
            50_000.0,
            EntryUrgency::MakerOnly,
            false,
            false,
            false,
            true,
        ));
        assert!(!should_route_twap_entry(
            true,
            true,
            500.0,
            50_000.0,
            EntryUrgency::MakerOnly,
            false,
            false,
            false,
            true,
        ));
        assert!(!should_route_twap_entry(
            true,
            true,
            5_000.0,
            50_000.0,
            EntryUrgency::MakerOnly,
            false,
            false,
            false,
            true,
        ));
        assert!(should_route_twap_entry(
            true,
            true,
            5_000.0,
            50_000.0,
            EntryUrgency::ChaseToIoc,
            false,
            false,
            false,
            true,
        ));
        assert!(should_route_twap_entry(
            true,
            true,
            50_000.0,
            50_000.0,
            EntryUrgency::MakerOnly,
            false,
            false,
            false,
            true,
        ));
        assert!(!should_route_twap_entry(
            true,
            true,
            50_000.0,
            50_000.0,
            EntryUrgency::MakerOnly,
            false,
            false,
            true,
            true,
        ));

        // Default 0.55 annualised covariance ceiling permits BTC (32%) + SOL (25%) while scaling 6 correlated alts
        let default_risk = RiskEngine::default();
        assert!((default_risk.limits.max_portfolio_sigma_pct - 0.55).abs() < 1e-12);
        let mut btc_plus_sol_bars = bars_map;
        btc_plus_sol_bars.insert(2, btc_plus_sol_bars[&1].clone());
        let mut btc_holding = HashMap::new();
        btc_holding.insert(1, 661.2);
        assert!(apply_covariance_sigma_gate(
            &default_risk,
            2_050.0,
            &btc_holding,
            2,
            OrderSide::Long,
            2.7,
            189.70,
            0.01,
            2,
            &btc_plus_sol_bars,
        )
        .is_ok());

        // Wave 3 regression: seeded 48 x 4h bars at 185.0 + live WS candle jump to 66120.0 on BTC
        // must not explode covariance sigma or block SOL entry on capped $1,000 equity.
        let mk_wave3_bar = |asset_id: i64, offset_idx: i64, close: f64| OhlcvBar {
            id: offset_idx + 1,
            asset_id,
            timeframe: "4h".to_string(),
            timestamp_ms: base_ts + offset_idx * 14_400_000,
            open: close,
            high: close * 1.01,
            low: close * 0.99,
            close,
            volume: 1_000.0,
            funding_rate: 0.0,
            created_at_ms: base_ts,
            updated_at_ms: base_ts,
        };
        let mut wave3_btc_bars: Vec<OhlcvBar> =
            (0..48).map(|i| mk_wave3_bar(1, i, 185.0)).collect();
        wave3_btc_bars.push(mk_wave3_bar(1, 48, 66_120.0));
        let mut wave3_sol_bars: Vec<OhlcvBar> =
            (0..48).map(|i| mk_wave3_bar(2, i, 185.0)).collect();
        wave3_sol_bars.push(mk_wave3_bar(2, 48, 189.70));
        let mut wave3_bars = HashMap::new();
        wave3_bars.insert(1, wave3_btc_bars);
        wave3_bars.insert(2, wave3_sol_bars);

        let (wave3_qty, wave3_ntl) = apply_covariance_sigma_gate(
            &default_risk,
            1_000.0,
            &btc_holding,
            2,
            OrderSide::Long,
            1.32,
            189.70,
            0.01,
            2,
            &wave3_bars,
        )
        .expect("Wave 3 BTC 185->66120 discontinuity must not block SOL entry");
        assert!((wave3_qty - 1.32).abs() < 1e-9);
        assert!(wave3_ntl > 200.0);
    }

    #[test]
    fn test_v221_effective_fee_rates_scale_spacing_and_reduce_hysteresis() {
        let mut cfg = ConfigMap::new();
        cfg.insert("scale_in_min_spacing_bps", "0.0");
        cfg.insert("scale_in_min_atr_mult", "0.0");
        cfg.insert("reduce_min_net_edge_bps", "8.0");
        cfg.insert("scale_in_reduce_cooldown_sec", "0");

        // Live signed maker rebate (-0.2 bps) + 2.8 bps taker = 2.6 bps net round-trip -> 5.2 bps min spacing
        cfg.insert("live_exchange_maker_fee_bps", "-0.2");
        cfg.insert("live_exchange_taker_fee_bps", "2.8");
        let spacing = compute_min_scale_in_spacing_pct(&cfg, 100.0, None);
        assert!((spacing * 10_000.0 - 5.2).abs() < 1e-9);

        // Reduce hysteresis: 2.6 + 8.0 = 10.6 bps -> 10.0 bps rejected, 11.0 bps accepted
        let anchors = PositionScaleAnchors::default();
        assert!(evaluate_reduce_hysteresis_gate(
            OrderSide::Long,
            100.0,
            100.100,
            &anchors,
            1_700_000_000_000,
            &cfg,
            false,
        )
        .is_err());
        assert!(evaluate_reduce_hysteresis_gate(
            OrderSide::Long,
            100.0,
            100.110,
            &anchors,
            1_700_000_000_000,
            &cfg,
            false,
        )
        .is_ok());
    }

    #[test]
    fn test_s4_unhedged_timeout_suppresses_stale_partner_and_partner_cooldown_blocks_orphan_leg1() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();
        let engine = ExecutionEngine::new(db.clone());
        db.set_config_value("execution_mode", "PAPER", None)
            .unwrap();
        db.set_config_value("carry_unhedged_max_hold_hours", "2.0", None)
            .unwrap();
        db.set_config_value("min_entry_interval_sec", "0", None)
            .unwrap();
        db.set_config_value("funding_entry_timing_enabled", "false", None)
            .unwrap();

        let seed_asset = |coin: &str, idx: u32, px: f64, fr: f64| -> ExchangeAsset {
            let aid = db
                .upsert_exchange_asset(&AssetUpsertInput {
                    raw_symbol_or_coin: coin.to_string(),
                    asset_index: idx,
                    sz_decimals: 2,
                    tick_size: 0.01,
                    lot_step_size: 0.01,
                    max_leverage: 10.0,
                    mark_price: px,
                    mid_price: px,
                    oracle_price: px,
                    funding_rate_hourly: fr,
                    day_volume_usdc: 30_000_000.0,
                    open_interest_usdc: 25_000_000.0,
                    prev_day_price: px,
                    is_core_eligible: true,
                    is_event_eligible: true,
                    is_priority_watched: true,
                })
                .unwrap();
            db.get_asset_by_id(aid).unwrap().unwrap()
        };

        let btc = seed_asset("BTC", 0, 50_000.0, -0.0005);
        let eth = seed_asset("ETH", 1, 2_500.0, 0.0005);
        let sol = seed_asset("SOL", 2, 150.0, -0.0005);
        let avax = seed_asset("AVAX", 3, 25.0, 0.0005);

        let mk_carry_sig = |asset: &ExchangeAsset, target_w: f64, cur_w: f64, action: &str| {
            let mut sig = mk_test_sig(asset.id, target_w, Some(TRIGGER_CARRY_PAIR));
            sig.symbol = asset.symbol.clone();
            sig.coin = asset.coin.clone();
            sig.mark_price = asset.mark_price;
            sig.funding_rate_hourly = asset.funding_rate_hourly;
            sig.current_weight = cur_w;
            sig.delta_weight = target_w - cur_w;
            sig.rebalance_action = action.to_string();
            sig
        };
        let mk_cycle =
            |signals: Vec<SleeveSignalInput>, partners: HashMap<i64, i64>| SignalCycleOutput {
                signals,
                breadth: aegis_signals::MarketBreadthSnapshot::default(),
                risk_tier: aegis_core::RiskTier::Extreme,
                leverage_multiplier: 1.85,
                s1_gross_weight: 0.0,
                s2_gross_weight: 0.0,
                s3_gross_weight: 0.0,
                s4_gross_weight: 0.15,
                s5_gross_weight: 0.0,
                total_gross_weight: 0.15,
                total_net_weight: 0.0,
                carry_partner_by_asset: partners,
            };

        // 1. Live CARRY_UNHEDGED_TIMEOUT closes BTC and suppresses stale same-cycle ETH partner entry
        let stale_pid = db
            .create_working_order(&WorkingOrderInput {
                asset_id: btc.id,
                client_order_id: "v2-cp-1x2-1000-l-1".to_string(),
                side: OrderSide::Long,
                limit_price: btc.mark_price,
                requested_quantity: 0.02,
                reserved_margin_usdc: 500.0,
                portfolio_weight: 0.075,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.075,
                protective_stop_px: btc.mark_price * 0.94,
                take_profit_px: Some(0.0),
                exchange_order_id: Some("hl-stale-btc".to_string()),
                reason: TRIGGER_CARRY_PAIR.to_string(),
            })
            .unwrap();
        db.promote_working_to_open_with_options(
            stale_pid,
            btc.mark_price,
            0.02,
            0.1,
            btc.mark_price * 0.94,
            Some(0.0),
            Some("hl-stale-btc"),
            "FILLED",
            true,
        )
        .unwrap();

        let t_timeout = now_ms() + 3 * 3_600_000;
        let stale_cycle = mk_cycle(
            vec![
                mk_carry_sig(&btc, 0.075, 0.075, "HOLD"),
                mk_carry_sig(&eth, -0.075, 0.0, ACTION_OPEN_SHORT),
            ],
            HashMap::from([(btc.id, eth.id), (eth.id, btc.id)]),
        );
        let rep_timeout = engine
            .execute_signal_rebalance_at(&stale_cycle, 10_000.0, Some(t_timeout))
            .unwrap();
        assert_eq!(rep_timeout.positions_closed, 1);
        assert_eq!(rep_timeout.working_orders_placed, 0);
        assert_eq!(
            db.get_position_by_id(stale_pid)
                .unwrap()
                .unwrap()
                .exit_reason
                .as_deref(),
            Some("CARRY_UNHEDGED_TIMEOUT")
        );
        assert!(db.get_assets_ordered().unwrap().is_empty());
        assert!(db.get_assets_held().unwrap().is_empty());

        // 2. Active DB cooldown (or ACTION_COOLDOWN_BLOCKED) on partner AVAX blocks orphan Leg 1 SOL
        db.insert_asset_cooldown(avax.id, "STOP_OUT", "CARRY_PAIR_STOP", 3600)
            .unwrap();
        let cd_cycle_1 = mk_cycle(
            vec![
                mk_carry_sig(&sol, 0.075, 0.0, ACTION_OPEN_LONG),
                mk_carry_sig(&avax, -0.075, 0.0, ACTION_OPEN_SHORT),
            ],
            HashMap::from([(sol.id, avax.id), (avax.id, sol.id)]),
        );
        let rep_cd_1 = engine
            .execute_signal_rebalance_at(&cd_cycle_1, 10_000.0, Some(t_timeout + 5_000))
            .unwrap();
        assert_eq!(
            rep_cd_1.working_orders_placed, 0,
            "Leg 1 SOL must not enter alone when partner AVAX is in DB cooldown"
        );

        let cd_cycle_2 = mk_cycle(
            vec![
                mk_carry_sig(&sol, 0.075, 0.0, ACTION_OPEN_LONG),
                mk_carry_sig(&avax, -0.075, 0.0, ACTION_COOLDOWN_BLOCKED),
            ],
            HashMap::from([(sol.id, avax.id), (avax.id, sol.id)]),
        );
        let rep_cd_2 = engine
            .execute_signal_rebalance_at(&cd_cycle_2, 10_000.0, Some(t_timeout + 10_000))
            .unwrap();
        assert_eq!(
            rep_cd_2.working_orders_placed, 0,
            "Leg 1 SOL must not enter alone when partner AVAX is ACTION_COOLDOWN_BLOCKED"
        );

        // 3. Control: unblocked fresh pair (LINK, DOGE) enters Leg 1 cleanly on Tick 1
        let link = seed_asset("LINK", 4, 15.0, -0.0005);
        let doge = seed_asset("DOGE", 5, 0.20, 0.0005);
        let ok_cycle = mk_cycle(
            vec![
                mk_carry_sig(&link, 0.075, 0.0, ACTION_OPEN_LONG),
                mk_carry_sig(&doge, -0.075, 0.0, ACTION_OPEN_SHORT),
            ],
            HashMap::from([(link.id, doge.id), (doge.id, link.id)]),
        );
        let rep_ok = engine
            .execute_signal_rebalance_at(&ok_cycle, 10_000.0, Some(t_timeout + 15_000))
            .unwrap();
        assert_eq!(rep_ok.working_orders_placed, 1);
    }

    #[test]
    fn test_v3_required_4h_candle_limits_scaling_and_clamping() {
        // Legacy defaults: fast S1, no correlation cluster / carry corr / HIP-3 TradFi -> (72, 96)
        let legacy = ConfigMap::from_defaults();
        assert_eq!(required_4h_candle_limits(&legacy), (72, 96));

        // Medium S1 horizon at default 30d -> (204, 228)
        let mut med = ConfigMap::from_defaults();
        med.insert("s1_momentum_horizon_mode", "medium");
        assert_eq!(required_4h_candle_limits(&med), (204, 228));

        // Blend S1 horizon at default 30d -> (204, 228)
        let mut blend = ConfigMap::from_defaults();
        blend.insert("s1_momentum_horizon_mode", "blend");
        assert_eq!(required_4h_candle_limits(&blend), (204, 228));

        // Fast S1 + correlation cluster diversification -> (204, 228)
        let mut corr_div = ConfigMap::from_defaults();
        corr_div.insert("enable_correlation_cluster_diversification", "true");
        assert_eq!(required_4h_candle_limits(&corr_div), (204, 228));

        // Fast S1 + pairwise correlation cap -> (204, 228)
        let mut corr_cap = ConfigMap::from_defaults();
        corr_cap.insert("corr_cluster_max_corr_threshold", "0.75");
        assert_eq!(required_4h_candle_limits(&corr_cap), (204, 228));

        // Fast S1 + S4 carry min pair correlation -> (204, 228)
        let mut carry_corr = ConfigMap::from_defaults();
        carry_corr.insert("carry_min_pair_correlation", "0.65");
        assert_eq!(required_4h_candle_limits(&carry_corr), (204, 228));

        // Fast S1 + HIP-3 xyz TradFi enabled -> (204, 228)
        let mut hip3 = ConfigMap::from_defaults();
        hip3.insert("enable_hip3_xyz_tradfi", "true");
        assert_eq!(required_4h_candle_limits(&hip3), (204, 228));

        // Lower clamp (5d -> floor 200 fetch, 224 query; 1d clamps to 5d)
        let mut short_lb = ConfigMap::from_defaults();
        short_lb.insert("s1_momentum_horizon_mode", "medium");
        short_lb.insert("corr_cluster_lookback_days", "5");
        assert_eq!(required_4h_candle_limits(&short_lb), (200, 224));
        short_lb.insert("corr_cluster_lookback_days", "1");
        assert_eq!(required_4h_candle_limits(&short_lb), (200, 224));

        // Upper clamp (180d -> 180*6+24 = 1104 fetch, 1128 query; 365d clamps safely to 180d)
        let mut long_lb = ConfigMap::from_defaults();
        long_lb.insert("s1_momentum_horizon_mode", "medium");
        long_lb.insert("corr_cluster_lookback_days", "180");
        assert_eq!(required_4h_candle_limits(&long_lb), (1_104, 1_128));
        long_lb.insert("corr_cluster_lookback_days", "365");
        assert_eq!(required_4h_candle_limits(&long_lb), (1_104, 1_128));
    }

    fn make_test_bars(
        asset_id: i64,
        tf: &str,
        count: usize,
        ref_px: f64,
        range_frac: f64,
    ) -> Vec<OhlcvBar> {
        let half = ref_px * range_frac * 0.5;
        let step_ms = timeframe_to_ms(tf).unwrap_or(14_400_000);
        (0..count)
            .map(|i| {
                let ts = 1_700_000_000_000 + (i as i64) * step_ms;
                OhlcvBar {
                    id: (i as i64) + 1,
                    asset_id,
                    timeframe: tf.to_string(),
                    timestamp_ms: ts,
                    open: ref_px,
                    high: ref_px + half,
                    low: ref_px - half,
                    close: ref_px,
                    volume: 1_000.0,
                    funding_rate: 0.0,
                    created_at_ms: ts,
                    updated_at_ms: ts,
                }
            })
            .collect()
    }

    fn make_test_held(position_id: i64, asset_id: i64, symbol: &str) -> HeldAssetView {
        HeldAssetView {
            position_id,
            asset_id,
            symbol: symbol.to_string(),
            coin: symbol.trim_end_matches("-USDC").to_string(),
            client_order_id: format!("coid-{position_id}"),
            side: "LONG".to_string(),
            quantity: 1.0,
            committed_notional_usdc: 100.0,
            portfolio_weight: 0.01,
            entry_price: 100.0,
            mark_price: 100.0,
            protective_stop_px: 98.0,
            entry_r0: 2.0,
            protective_stop_oid: None,
            stop_distance_pct: Some(2.0),
            take_profit_px: 104.0,
            take_profit_oid: None,
            tp_distance_pct: Some(4.0),
            highest_price_seen: 100.0,
            lowest_price_seen: 100.0,
            unrealized_pnl_usdc: 0.0,
            unrealized_pnl_pct: 0.0,
            realized_pnl_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            fees_paid_usdc: 0.0,
            s1_weight_contrib: 0.01,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            s4_weight_contrib: 0.0,
            latest_target_weight: 0.01,
            latest_delta_weight: 0.0,
            created_at_ms: 1_700_000_000_000,
            opened_at_ms: Some(1_700_000_000_000),
            updated_at_ms: 1_700_000_000_000,
        }
    }

    fn make_test_ordered(position_id: i64, asset_id: i64, symbol: &str) -> OrderedAssetView {
        OrderedAssetView {
            position_id,
            asset_id,
            symbol: symbol.to_string(),
            coin: symbol.trim_end_matches("-USDC").to_string(),
            client_order_id: format!("coid-{position_id}"),
            exchange_order_id: None,
            side: "LONG".to_string(),
            fsm_state: "WORKING_ALO".to_string(),
            requested_quantity: 1.0,
            filled_quantity: 0.0,
            reserved_margin_usdc: 100.0,
            limit_price: 100.0,
            mid_price: 100.0,
            mark_price: 100.0,
            distance_from_mid_bps: 0.0,
            protective_stop_px: 98.0,
            take_profit_px: 104.0,
            chase_count: 0,
            s1_weight_contrib: 0.01,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            s4_weight_contrib: 0.0,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn test_s5_tradfi_atr_floor_and_for_tradfi_sleeve_parity() {
        let fx_px = 1.10;
        // 4h low-vol bars (4 bps true range): crypto keeps 40 bps floor, TradFi uses 10 bps floor
        let flat_fx_4h = make_test_bars(1, "4h", 20, fx_px, 0.0004);
        let crypto_atr_legacy =
            compute_scaled_atr_from_bars(&flat_fx_4h, 14, 1.0, fx_px, 0.04).unwrap();
        let crypto_atr_new =
            compute_scaled_atr_from_bars_with_tradfi(&flat_fx_4h, 14, 1.0, fx_px, 0.04, false)
                .unwrap();
        assert_eq!(crypto_atr_legacy.to_bits(), crypto_atr_new.to_bits());
        assert!((crypto_atr_new - fx_px * 0.004).abs() < 1e-12);

        let tradfi_atr_floor =
            compute_scaled_atr_from_bars_with_tradfi(&flat_fx_4h, 14, 1.0, fx_px, 0.020, true)
                .unwrap();
        assert!((tradfi_atr_floor - fx_px * 0.0010).abs() < 1e-12);

        // Wall-clock 1h bars (scale = 2.0, period = 56): TradFi floors at 0.0010 / 2.0 before scaling by 2.0
        let flat_fx_1h = make_test_bars(1, "1h", 64, fx_px, 0.0001);
        let tradfi_1h_atr =
            compute_scaled_atr_from_bars_with_tradfi(&flat_fx_1h, 56, 2.0, fx_px, 0.020, true)
                .unwrap();
        assert!((tradfi_1h_atr - fx_px * 0.0010).abs() < 1e-12);

        // Round 2A wide trend defaults: 5.0 ATR SL / 12.0 ATR TP uncapped (75 bps SL / 180 bps TP on 15 bps FX ATR)
        let fx_15bps_4h = make_test_bars(1, "4h", 20, fx_px, 0.0015);
        let fx_atr =
            compute_scaled_atr_from_bars_with_tradfi(&fx_15bps_4h, 14, 1.0, fx_px, 0.080, true)
                .unwrap();
        assert!((fx_atr - fx_px * 0.0015).abs() < 1e-12);

        let base_limits = aegis_risk::RiskLimitsConfig::default();
        let tradfi_limits = base_limits.for_tradfi_sleeve();
        assert!((tradfi_limits.protective_stop_atr_mult - 5.0).abs() < 1e-12);
        assert!((tradfi_limits.take_profit_atr_mult - 12.0).abs() < 1e-12);
        assert_eq!(tradfi_limits.max_protective_stop_pct, 0.0);
        assert_eq!(tradfi_limits.max_take_profit_pct, 0.0);

        let stop_px = aegis_risk::compute_initial_protective_stop(
            OrderSide::Long,
            fx_px,
            Some(fx_atr),
            0.00001,
            &tradfi_limits,
        );
        let tp_px = aegis_risk::compute_initial_take_profit(
            OrderSide::Long,
            fx_px,
            Some(fx_atr),
            0.00001,
            &tradfi_limits,
        );
        assert!(((fx_px - stop_px) / fx_px - 0.0075).abs() < 5e-5);
        assert!(((tp_px - fx_px) / fx_px - 0.0180).abs() < 5e-5);

        // Explicit tight-config override mode restores 30 bps SL and 52.5 bps TP on 15 bps FX ATR
        let mut tight_cfg = ConfigMap::from_defaults();
        tight_cfg.insert("tradfi_stop_atr_mult", "2.0");
        tight_cfg.insert("tradfi_max_stop_pct", "0.030");
        tight_cfg.insert("tradfi_tp_atr_mult", "3.5");
        tight_cfg.insert("tradfi_max_tp_pct", "0.060");
        let tight_tradfi =
            aegis_risk::RiskLimitsConfig::from_config_map(&tight_cfg).for_tradfi_sleeve();
        let tight_stop = aegis_risk::compute_initial_protective_stop(
            OrderSide::Long,
            fx_px,
            Some(fx_atr),
            0.00001,
            &tight_tradfi,
        );
        let tight_tp = aegis_risk::compute_initial_take_profit(
            OrderSide::Long,
            fx_px,
            Some(fx_atr),
            0.00001,
            &tight_tradfi,
        );
        assert!(((fx_px - tight_stop) / fx_px - 0.0030).abs() < 5e-5);
        assert!(((tight_tp - fx_px) / fx_px - 0.00525).abs() < 5e-5);

        // Insufficient bars (<2) returns None for both
        assert!(compute_scaled_atr_from_bars_with_tradfi(
            &flat_fx_4h[..1],
            14,
            1.0,
            fx_px,
            0.020,
            true
        )
        .is_none());
    }

    #[test]
    fn test_s5_partitioned_crypto_tradfi_slot_counts_and_deleverage_isolation() {
        let held = vec![
            make_test_held(1, 10, "BTC-USDC"),
            make_test_held(2, 11, "ETH-USDC"),
            make_test_held(3, 12, "SOL-USDC"),
            make_test_held(4, 13, "AVAX-USDC"),
            make_test_held(5, 14, "LINK-USDC"),
            make_test_held(6, 20, "xyz:NVDA-USDC"),
            make_test_held(7, 21, "xyz:EUR-USDC"),
        ];
        let ordered = vec![
            make_test_ordered(8, 15, "ARB-USDC"),
            make_test_ordered(9, 10, "BTC-USDC"), // scale-in on existing BTC does not consume an extra slot
            make_test_ordered(10, 22, "xyz:GOLD-USDC"),
        ];

        let counts = count_partitioned_active_assets(&held, &ordered, &HashSet::new());
        assert_eq!(
            counts,
            PartitionedSlotCounts {
                crypto: 6,
                tradfi: 3
            }
        );

        // At 6/6 crypto and 3/3 tradfi, neither pool has an open slot
        assert!(!has_partitioned_entry_slot(false, counts, 6, 3));
        assert!(!has_partitioned_entry_slot(true, counts, 6, 3));

        // Cancelling ARB working order frees 1 crypto slot while keeping tradfi untouched
        let cancelled = HashSet::from([8]);
        let after_cancel = count_partitioned_active_assets(&held, &ordered, &cancelled);
        assert_eq!(
            after_cancel,
            PartitionedSlotCounts {
                crypto: 5,
                tradfi: 3
            }
        );
        assert!(has_partitioned_entry_slot(false, after_cancel, 6, 3));
        assert!(!has_partitioned_entry_slot(true, after_cancel, 6, 3));

        // Open holding partition: 5 crypto, 2 tradfi -> only crypto breach targets crypto, only tradfi breach targets tradfi
        let open_counts = count_partitioned_open_positions(&held);
        assert_eq!(
            open_counts,
            PartitionedSlotCounts {
                crypto: 5,
                tradfi: 2
            }
        );
        let crypto_breach = PartitionedSlotCounts {
            crypto: 7,
            tradfi: 2,
        };
        assert!(is_pool_deleverage_target(false, crypto_breach, 6, 3, false));
        assert!(!is_pool_deleverage_target(true, crypto_breach, 6, 3, false));

        let tradfi_breach = PartitionedSlotCounts {
            crypto: 6,
            tradfi: 4,
        };
        assert!(!is_pool_deleverage_target(
            false,
            tradfi_breach,
            6,
            3,
            false
        ));
        assert!(is_pool_deleverage_target(true, tradfi_breach, 6, 3, false));

        // Portfolio-wide gross cap breach applies across BOTH pools
        let balanced = PartitionedSlotCounts {
            crypto: 6,
            tradfi: 3,
        };
        assert!(is_pool_deleverage_target(false, balanced, 6, 3, true));
        assert!(is_pool_deleverage_target(true, balanced, 6, 3, true));
    }

    #[test]
    fn test_s5_process_signal_exits_tradfi_early_loser_bypass_parity() {
        let t_open = 1_700_000_000_000_i64;
        let t_now = t_open + 200_000; // held 200s (>= 120s early_loser_min_hold_sec, < 900s min_position_hold_sec)

        let mut crypto_loser = make_test_held(1, 10, "BTC-USDC");
        crypto_loser.opened_at_ms = Some(t_open);
        crypto_loser.created_at_ms = t_open;
        crypto_loser.entry_price = 100.0;
        crypto_loser.mark_price = 99.0; // -1.0% <= -0.5% threshold
        crypto_loser.entry_r0 = 2.0;

        let mut tradfi_loser = make_test_held(2, 20, "xyz:NVDA-USDC");
        tradfi_loser.opened_at_ms = Some(t_open);
        tradfi_loser.created_at_ms = t_open;
        tradfi_loser.entry_price = 100.0;
        tradfi_loser.mark_price = 99.0; // -1.0% <= -0.5% threshold
        tradfi_loser.entry_r0 = 2.0;

        // V3MedS1WithXyz parity: early_loser_invalidation_enabled=false, tradfi_early_loser_invalidation_enabled=true
        let (_, held_crypto, bypass_crypto) = evaluate_signal_exit_early_loser_bypass(
            &crypto_loser,
            t_now,
            false,
            false,
            false,
            true,
            0.25,
            0.009,
            120_000,
        );
        assert_eq!(held_crypto, 200_000);
        assert!(!bypass_crypto);

        let (_, held_tradfi, bypass_tradfi) = evaluate_signal_exit_early_loser_bypass(
            &tradfi_loser,
            t_now,
            false,
            false,
            false,
            true,
            0.25,
            0.009,
            120_000,
        );
        assert_eq!(held_tradfi, 200_000);
        assert!(bypass_tradfi);

        // Chop/carry precedence and explicit tradfi_early_loser_invalidation_enabled=false both suppress bypass
        let (_, _, bypass_chop) = evaluate_signal_exit_early_loser_bypass(
            &tradfi_loser,
            t_now,
            true,
            false,
            false,
            true,
            0.25,
            0.009,
            120_000,
        );
        assert!(!bypass_chop);
        let (_, _, bypass_carry) = evaluate_signal_exit_early_loser_bypass(
            &tradfi_loser,
            t_now,
            false,
            true,
            false,
            true,
            0.25,
            0.009,
            120_000,
        );
        assert!(!bypass_carry);
        // Round 2A wide trend defaults disable tradfi early-loser invalidation by default,
        // while explicit config overrides (`tradfi_early_loser_invalidation_enabled=true`) enable it
        let defaults = ConfigMap::from_defaults();
        assert!(!defaults.get_bool("tradfi_early_loser_invalidation_enabled", true));
        assert!((defaults.get_f64("tradfi_sleeve_max_drawdown_pct", 0.03) - 0.05).abs() < 1e-12);

        let (_, _, bypass_tradfi_disabled) = evaluate_signal_exit_early_loser_bypass(
            &tradfi_loser,
            t_now,
            false,
            false,
            true,
            false,
            0.25,
            0.009,
            120_000,
        );
        assert!(!bypass_tradfi_disabled);
    }

    #[test]
    fn test_s5_sleeve_dd_brake_trigger_7d_recovery_and_s1_isolation() {
        let mut s5_open = make_test_held(1, 20, "xyz:NVDA-USDC");
        s5_open.unrealized_pnl_usdc = 120.0;
        s5_open.funding_accrued_usdc = 15.0;
        s5_open.realized_pnl_usdc = 10.0;
        s5_open.fees_paid_usdc = 5.0; // net open S5 = 140.0

        let mut crypto_open = make_test_held(2, 10, "BTC-USDC");
        crypto_open.unrealized_pnl_usdc = -9_999.0; // excluded from S5 PnL

        let mut s5_chop_tagged = make_test_held(3, 21, "xyz:EUR-USDC");
        s5_chop_tagged.unrealized_pnl_usdc = -5_000.0;
        let mut s5_carry_tagged = make_test_held(4, 22, "xyz:GOLD-USDC");
        s5_carry_tagged.unrealized_pnl_usdc = -5_000.0;
        let mut chop_pids = HashSet::new();
        chop_pids.insert(3);
        let mut carry_pids = HashSet::new();
        carry_pids.insert(4);

        let closed = vec![
            ClosedPositionView {
                position_id: 100,
                asset_id: 20,
                symbol: "xyz:NVDA-USDC".to_string(),
                coin: "xyz:NVDA".to_string(),
                client_order_id: "c100".to_string(),
                side: "LONG".to_string(),
                entry_price: 100.0,
                exit_price: 110.0,
                quantity: 10.0,
                filled_quantity: 10.0,
                entry_notional_usdc: 1000.0,
                realized_pnl_usdc: 60.0,
                realized_pnl_pct: 6.0,
                fees_paid_usdc: 2.0,
                entry_fees_usdc: Some(1.0),
                exit_fees_usdc: Some(1.0),
                funding_accrued_usdc: 4.0, // already netted into realized_pnl_usdc
                opened_at_ms: Some(1_700_000_000_000),
                closed_at_ms: 1_700_000_100_000,
                exit_reason: Some("TAKE_PROFIT".to_string()),
            },
            ClosedPositionView {
                position_id: 101,
                asset_id: 10,
                symbol: "BTC-USDC".to_string(),
                coin: "BTC".to_string(),
                client_order_id: "c101".to_string(),
                side: "LONG".to_string(),
                entry_price: 50_000.0,
                exit_price: 49_000.0,
                quantity: 1.0,
                filled_quantity: 1.0,
                entry_notional_usdc: 50_000.0,
                realized_pnl_usdc: -1_000.0,
                realized_pnl_pct: -2.0,
                fees_paid_usdc: 10.0,
                entry_fees_usdc: Some(5.0),
                exit_fees_usdc: Some(5.0),
                funding_accrued_usdc: 0.0,
                opened_at_ms: Some(1_700_000_000_000),
                closed_at_ms: 1_700_000_100_000,
                exit_reason: Some("STOP_LOSS".to_string()),
            },
        ];

        let total_s5_pnl = compute_s5_sleeve_total_pnl(
            &[s5_open, crypto_open, s5_chop_tagged, s5_carry_tagged],
            &closed,
            &chop_pids,
            &carry_pids,
        );
        assert!((total_s5_pnl - 200.0).abs() < 1e-12);

        // State machine: $10,000 equity, 5% cap ($500 DD from S5 HWM)
        let eff_equity = 10_000.0;
        let max_dd_pct = 0.05;
        let t0 = 1_700_000_000_000_i64;
        let mut dd_state: (f64, Option<i64>) = (0.0, None);

        // HWM advances to +$200
        assert!(!evaluate_s5_sleeve_dd_brake(
            total_s5_pnl,
            eff_equity,
            max_dd_pct,
            t0,
            &mut dd_state
        ));
        assert!((dd_state.0 - 200.0).abs() < 1e-12);
        assert!(dd_state.1.is_none());

        // -2% drawdown (+200 -> 0) stays open
        assert!(!evaluate_s5_sleeve_dd_brake(
            0.0,
            eff_equity,
            max_dd_pct,
            t0 + 1_000,
            &mut dd_state
        ));
        assert!(dd_state.1.is_none());

        // -5% drawdown (+200 -> -300, dd=$500 >= 5%*$10,000) triggers 7-day halt
        let trip_ts = t0 + 2_000;
        assert!(evaluate_s5_sleeve_dd_brake(
            -300.0,
            eff_equity,
            max_dd_pct,
            trip_ts,
            &mut dd_state
        ));
        assert_eq!(dd_state.1, Some(trip_ts + 7 * 86_400_000));

        // 1ms before 7d expiry: still halted even if unrealized PnL improves; S1 crypto slots stay unaffected
        assert!(evaluate_s5_sleeve_dd_brake(
            500.0,
            eff_equity,
            max_dd_pct,
            trip_ts + 604_800_000 - 1,
            &mut dd_state
        ));
        let empty = HashSet::new();
        let active =
            count_partitioned_active_assets(&[make_test_held(9, 90, "xyz:EUR-USDC")], &[], &empty);
        assert!(has_partitioned_entry_slot(false, active, 6, 3));

        // At exact 7d expiry: clears cooldown and resets HWM to current s5_total_pnl (-300), resuming cleanly
        let reset_ts = trip_ts + 604_800_000;
        assert!(!evaluate_s5_sleeve_dd_brake(
            -300.0,
            eff_equity,
            max_dd_pct,
            reset_ts,
            &mut dd_state
        ));
        assert!(dd_state.1.is_none());
        assert!((dd_state.0 - (-300.0)).abs() < 1e-12);

        // Dropping another 5% below new HWM (-300 -> -800) re-trips the 7d halt
        assert!(evaluate_s5_sleeve_dd_brake(
            -800.0,
            eff_equity,
            max_dd_pct,
            reset_ts + 60_000,
            &mut dd_state
        ));
        assert_eq!(dd_state.1, Some(reset_ts + 60_000 + 604_800_000));

        // Zero cap disables brake cleanly
        let mut disabled_state = (1000.0, None);
        assert!(!evaluate_s5_sleeve_dd_brake(
            -5000.0,
            eff_equity,
            0.0,
            t0,
            &mut disabled_state
        ));
        assert!(disabled_state.1.is_none());
    }

    #[test]
    fn test_s5_graduated_drawdown_allocator_headroom_and_tier3_disable() {
        // Pure crypto (`tradfi_sleeve.enabled = false`) stays bit-for-bit identical across all DD tiers
        let mut crypto_t1 = AllocatorConfig::default();
        assert!(!crypto_t1.tradfi_sleeve.enabled);
        let orig_gross = crypto_t1.max_gross_leverage_x;
        let orig_single = crypto_t1.max_single_asset_weight;
        apply_graduated_drawdown_to_allocator_config(
            &mut crypto_t1,
            DrawdownTier::Tier1HalfGross,
            None,
        );
        assert!((crypto_t1.max_gross_leverage_x - orig_gross * 0.50).abs() < 1e-12);
        assert!((crypto_t1.max_single_asset_weight - orig_single * 0.50).abs() < 1e-12);

        // S5 enabled (`budget = 0.15`, `max_single_weight = 0.08`): Tier 1 & Tier 2 preserve S5 headroom
        let mut base_s5 = AllocatorConfig {
            max_gross_leverage_x: 1.15,
            max_single_asset_weight: 0.25,
            ..AllocatorConfig::default()
        };
        base_s5.tradfi_sleeve.enabled = true;
        base_s5.tradfi_sleeve.budget = 0.15;
        base_s5.tradfi_sleeve.max_single_weight = 0.08;

        let mut s5_t1 = base_s5.clone();
        apply_graduated_drawdown_to_allocator_config(
            &mut s5_t1,
            DrawdownTier::Tier1HalfGross,
            None,
        );
        assert!((s5_t1.max_gross_leverage_x - ((1.15 * 0.50) + 0.15)).abs() < 1e-12);
        assert!((s5_t1.max_single_asset_weight - 0.125).abs() < 1e-12);
        assert!(s5_t1.tradfi_sleeve.enabled);
        assert!((s5_t1.tradfi_sleeve.budget - 0.15).abs() < 1e-12);

        let mut s5_t2 = base_s5.clone();
        apply_graduated_drawdown_to_allocator_config(
            &mut s5_t2,
            DrawdownTier::Tier2QuarterGrossFreezeWeakest,
            Some(2),
        );
        assert!((s5_t2.max_gross_leverage_x - ((1.15 * 0.25) + 0.15)).abs() < 1e-12);
        // 0.25 * 0.25 = 0.0625 < tradfi.max_single_weight (0.08) -> preserves 0.08
        assert!((s5_t2.max_single_asset_weight - 0.08).abs() < 1e-12);
        assert!(s5_t2.tradfi_sleeve.enabled);
        assert!((s5_t2.tradfi_sleeve.budget - 0.15).abs() < 1e-12);

        // If orig_max_single is smaller than tradfi_sleeve.max_single_weight, it remains capped at orig
        let mut s5_capped = base_s5.clone();
        s5_capped.max_single_asset_weight = 0.06;
        apply_graduated_drawdown_to_allocator_config(
            &mut s5_capped,
            DrawdownTier::Tier2QuarterGrossFreezeWeakest,
            None,
        );
        assert!((s5_capped.max_single_asset_weight - 0.06).abs() < 1e-12);

        // Tier 3 halts everything and disables S5 tradfi_sleeve
        let mut s5_t3 = base_s5;
        apply_graduated_drawdown_to_allocator_config(
            &mut s5_t3,
            DrawdownTier::Tier3Halted,
            Some(2),
        );
        assert!(!s5_t3.tradfi_sleeve.enabled);
        assert_eq!(s5_t3.tradfi_sleeve.budget, 0.0);
        assert_eq!(s5_t3.s1_carry_mom_budget, 0.0);
    }

    #[test]
    fn test_s5_partitioned_heat_risks_and_crypto_covariance_exposure_isolation() {
        let mut btc_held = make_test_held(1, 10, "BTC-USDC");
        btc_held.side = "LONG".to_string();
        btc_held.entry_price = 100.0;
        btc_held.quantity = 40.0;
        btc_held.committed_notional_usdc = 4_000.0;
        btc_held.protective_stop_px = 85.0; // $600 risk (15% stop)

        let mut eth_ord = make_test_ordered(2, 11, "ETH-USDC");
        eth_ord.side = "SHORT".to_string();
        eth_ord.limit_price = 100.0;
        eth_ord.requested_quantity = 45.0; // $4,500 notional, default 4% stop -> $180 risk

        let mut nvda_held = make_test_held(3, 20, "xyz:NVDA-USDC");
        nvda_held.side = "LONG".to_string();
        nvda_held.entry_price = 100.0;
        nvda_held.quantity = 8.0;
        nvda_held.committed_notional_usdc = 800.0;
        nvda_held.protective_stop_px = 95.0; // $40 risk

        let mut eur_ord = make_test_ordered(4, 21, "xyz:EUR-USDC");
        eur_ord.side = "LONG".to_string();
        eur_ord.limit_price = 100.0;
        eur_ord.requested_quantity = 5.0; // $500 notional, default 4% stop -> $20 risk

        let exp = compute_active_exposure_and_heat(
            &[btc_held, nvda_held],
            &[eth_ord, eur_ord],
            1.0,
            0.04,
            None,
        );
        assert!(exp.tradfi_asset_ids.contains(&20));
        assert!(exp.tradfi_asset_ids.contains(&21));
        assert!(!exp.tradfi_asset_ids.contains(&10));
        assert!(!exp.tradfi_asset_ids.contains(&11));

        // Combined gross notional tracks all active holdings/orders ($4000+$4500+$800+$500 = $9800)
        assert!((exp.total_gross_notional_usdc - 9_800.0).abs() < 1e-9);

        // Crypto covariance exposures exclude HIP-3 TradFi asset IDs cleanly
        let crypto_cov = exp.crypto_signed_exposures();
        assert_eq!(crypto_cov.len(), 2);
        assert!((crypto_cov[&10] - 4_000.0).abs() < 1e-9);
        assert!((crypto_cov[&11] - (-4_500.0)).abs() < 1e-9);
        assert!(!crypto_cov.contains_key(&20));
        assert!(!crypto_cov.contains_key(&21));

        // RiskEngine with $10k equity, 6% max heat ($600), and 1.0x gross cap ($10,000)
        let limits = aegis_risk::RiskLimitsConfig {
            max_portfolio_heat_pct: 0.06,
            max_gross_leverage_x: 1.0,
            ..Default::default()
        };
        let risk = RiskEngine::new(limits);

        // Crypto heat alone is $600 + $180 = $780; adding $50 breaches $600 cap for any rho in [0,1],
        // while a $50 stop TradFi order passes partitioned heat ($40 + $20 + $50 = $110 <= $600)
        let crypto_heat = exp.partitioned_heat_risks(false, 50.0);
        let tradfi_heat = exp.partitioned_heat_risks(true, 50.0);
        assert!((crypto_heat.iter().sum::<f64>() - 830.0).abs() < 1e-9);
        assert!((tradfi_heat.iter().sum::<f64>() - 110.0).abs() < 1e-9);

        assert!(risk
            .check_portfolio_heat_and_gross_at_fill_with_risks(
                10_000.0,
                exp.total_gross_notional_usdc + 150.0,
                &crypto_heat,
            )
            .is_err());
        assert!(risk
            .check_portfolio_heat_and_gross_at_fill_with_risks(
                10_000.0,
                exp.total_gross_notional_usdc + 150.0,
                &tradfi_heat,
            )
            .is_ok());

        // Combined portfolio gross leverage cap ($9,800 + $500 = $10,300 > $10,000) STILL blocks TradFi
        assert!(risk
            .check_portfolio_heat_and_gross_at_fill_with_risks(
                10_000.0,
                exp.total_gross_notional_usdc + 500.0,
                &tradfi_heat,
            )
            .is_err());
    }

    #[test]
    fn test_drawdown_transition_alert_gating_and_br_free_cards() {
        let br_tag = concat!("<", "br");
        let mut cfg = ConfigMap::from_defaults();
        cfg.insert("execution_mode", "LIVE");
        cfg.insert("alert_instance_label", "PROD-ALPHA");
        let ts = 1_700_000_000_000_i64;

        // 1. DRAWDOWN_TIER_CHANGED strictly gates identical states and emits on transitions
        assert!(evaluate_drawdown_tier_transition_alert(
            DrawdownTier::Normal,
            DrawdownTier::Normal,
            10_000.0,
            10_000.0,
            None,
            &cfg,
            ts,
        )
        .is_none());

        let (sev1, a1, html1) = evaluate_drawdown_tier_transition_alert(
            DrawdownTier::Normal,
            DrawdownTier::Tier1HalfGross,
            9_400.0,
            10_000.0,
            None,
            &cfg,
            ts,
        )
        .unwrap();
        assert_eq!(sev1, "WARNING");
        assert_eq!(a1.previous_tier, "NORMAL");
        assert_eq!(a1.new_tier, "TIER1_HALF_GROSS");
        assert!(!html1.to_ascii_lowercase().contains(br_tag));
        assert!(html1.starts_with("🟡 "));
        assert!(html1.contains("LIVE·PROD-ALPHA"));

        assert!(evaluate_drawdown_tier_transition_alert(
            DrawdownTier::Tier1HalfGross,
            DrawdownTier::Tier1HalfGross,
            9_350.0,
            10_000.0,
            None,
            &cfg,
            ts,
        )
        .is_none());

        let (sev2, a2, html2) = evaluate_drawdown_tier_transition_alert(
            DrawdownTier::Tier1HalfGross,
            DrawdownTier::Tier2QuarterGrossFreezeWeakest,
            8_900.0,
            10_000.0,
            Some(1),
            &cfg,
            ts,
        )
        .unwrap();
        assert_eq!(sev2, "WARNING");
        assert_eq!(a2.frozen_sleeve.as_deref(), Some("S2 Trend"));
        assert!(!html2.to_ascii_lowercase().contains(br_tag));
        assert!(html2.contains("S2 Trend"));

        let (sev3, _, html3) = evaluate_drawdown_tier_transition_alert(
            DrawdownTier::Tier2QuarterGrossFreezeWeakest,
            DrawdownTier::Tier3Halted,
            8_400.0,
            10_000.0,
            Some(1),
            &cfg,
            ts,
        )
        .unwrap();
        assert_eq!(sev3, "CRITICAL");
        assert!(!html3.to_ascii_lowercase().contains(br_tag));
        assert!(html3.starts_with("🔴 "));

        let (sev_rec, _, html_rec) = evaluate_drawdown_tier_transition_alert(
            DrawdownTier::Tier3Halted,
            DrawdownTier::Normal,
            10_100.0,
            10_100.0,
            None,
            &cfg,
            ts,
        )
        .unwrap();
        assert_eq!(sev_rec, "INFO");
        assert!(!html_rec.to_ascii_lowercase().contains(br_tag));
        assert!(html_rec.starts_with("🟢 "));

        // 2. S5_DD_BRAKE strictly gates on trip/recovery transitions
        let mut s5_prev = false;
        assert!(evaluate_s5_dd_brake_transition_alert(
            &mut s5_prev,
            false,
            100.0,
            150.0,
            0.05,
            10_000.0,
            None,
            &cfg,
            ts,
        )
        .is_none());
        let (s5_sev_trip, s5_trip, s5_html_trip) = evaluate_s5_dd_brake_transition_alert(
            &mut s5_prev,
            true,
            -550.0,
            0.0,
            0.05,
            10_000.0,
            Some(ts + 604_800_000),
            &cfg,
            ts,
        )
        .unwrap();
        assert!(s5_prev);
        assert_eq!(s5_sev_trip, "WARNING");
        assert!(s5_trip.tripped);
        assert!(!s5_html_trip.to_ascii_lowercase().contains(br_tag));
        assert!(s5_html_trip.starts_with("🟠 "));

        // Repeated true does not spam
        assert!(evaluate_s5_dd_brake_transition_alert(
            &mut s5_prev,
            true,
            -560.0,
            0.0,
            0.05,
            10_000.0,
            Some(ts + 604_800_000),
            &cfg,
            ts + 3_000,
        )
        .is_none());

        let (s5_sev_rec, s5_rec, s5_html_rec) = evaluate_s5_dd_brake_transition_alert(
            &mut s5_prev,
            false,
            10.0,
            10.0,
            0.05,
            10_000.0,
            None,
            &cfg,
            ts + 604_800_001,
        )
        .unwrap();
        assert!(!s5_prev);
        assert_eq!(s5_sev_rec, "INFO");
        assert!(!s5_rec.tripped);
        assert!(!s5_html_rec.to_ascii_lowercase().contains(br_tag));
        assert!(s5_html_rec.starts_with("🟢 "));

        // 3. DAILY_DRAWDOWN_HALT strictly gates on trip/recovery transitions
        let mut daily_prev = false;
        assert!(evaluate_daily_dd_halt_transition_alert(
            &mut daily_prev,
            false,
            2.0,
            15.0,
            10_000.0,
            9_800.0,
            "UNCAPPED_WALLET_EQUITY",
            &cfg,
            ts,
        )
        .is_none());
        let (dd_sev_trip, dd_trip, dd_html_trip) = evaluate_daily_dd_halt_transition_alert(
            &mut daily_prev,
            true,
            15.5,
            15.0,
            10_000.0,
            8_450.0,
            "UNCAPPED_WALLET_EQUITY",
            &cfg,
            ts,
        )
        .unwrap();
        assert!(daily_prev);
        assert_eq!(dd_sev_trip, "CRITICAL");
        assert!(!dd_trip.recovered);
        assert!(!dd_html_trip.to_ascii_lowercase().contains(br_tag));
        assert!(dd_html_trip.starts_with("🔴 "));

        assert!(evaluate_daily_dd_halt_transition_alert(
            &mut daily_prev,
            true,
            16.0,
            15.0,
            10_000.0,
            8_400.0,
            "UNCAPPED_WALLET_EQUITY",
            &cfg,
            ts + 3_000,
        )
        .is_none());

        let (dd_sev_rec, dd_rec, dd_html_rec) = evaluate_daily_dd_halt_transition_alert(
            &mut daily_prev,
            false,
            4.0,
            15.0,
            10_000.0,
            9_600.0,
            "UNCAPPED_WALLET_EQUITY",
            &cfg,
            ts + 86_400_000,
        )
        .unwrap();
        assert!(!daily_prev);
        assert_eq!(dd_sev_rec, "INFO");
        assert!(dd_rec.recovered);
        assert!(!dd_html_rec.to_ascii_lowercase().contains(br_tag));
        assert!(dd_html_rec.starts_with("🟢 "));

        // 4. Centralized engine cards remain break-tag-free with instance context
        let ctx = Some(AlertContext::from_config(&cfg));
        let cap_html = format_cap_epoch_warning_alert_html(&CapEpochWarningAlert {
            cap_epoch_ms: ts,
            excluded_positions: vec!["BTC-USDC#1".to_string()],
            warnings: vec!["1 excluded".to_string()],
            timestamp_ms: ts,
            ctx: ctx.clone(),
        });
        let adl_html = format_auto_deleverage_alert_html(&AutoDeleverageAlert {
            trigger_kind: "AUTO_DELEVERAGE_LIQ_BUFFER".to_string(),
            live_equity_usdc: 1_000.0,
            threshold_usdc: 1_200.0,
            maintenance_margin_usdc: Some(400.0),
            buffer_ratio_x: Some(2.5),
            min_buffer_mult: Some(3.0),
            working_cancelled: 1,
            open_closed: 1,
            affected_symbols: vec!["SOL-USDC".to_string()],
            detail: "Buffer 2.50x < 3.00x".to_string(),
            timestamp_ms: ts,
            ctx: ctx.clone(),
        });
        let ruin_html = format_ruin_halt_alert_html(&RuinHaltAlert {
            uncapped_equity_usdc: 40.0,
            min_equity_halt_usdc: 50.0,
            open_positions: 1,
            working_orders: 0,
            timestamp_ms: ts,
            ctx: ctx.clone(),
        });
        let run_mode_html = format_run_mode_alert_html(&RunModeAlert {
            previous_mode: "ACTIVE".to_string(),
            effective_mode: "HALTED".to_string(),
            working_orders_cancelled: 1,
            open_positions_closed: 2,
            remaining_open: 0,
            remaining_working: 0,
            realized_pnl_usdc: -12.5,
            reason: "OPERATOR_HALT".to_string(),
            timestamp_ms: ts,
            ctx,
        });
        for card in [cap_html, adl_html, ruin_html, run_mode_html] {
            assert!(!card.to_ascii_lowercase().contains(br_tag));
            assert!(card.contains("LIVE·PROD-ALPHA"));
        }
    }

    #[test]
    fn test_v320_capitulation_flush_gated_on_active_s3_weight() {
        let mut s1_only_flush = SleeveSignalInput {
            asset_id: 1,
            symbol: "SOL-USDC".to_string(),
            coin: "SOL".to_string(),
            mark_price: 150.0,
            day_volume_usdc: 50_000_000.0,
            funding_rate_hourly: 0.0,
            annualized_vol: 0.60,
            market_beta: 1.2,
            s1_mom_score: 0.45,
            s1_carry_score: 0.05,
            s2_trend_alignment: 1,
            s2_vol_surge_ratio: 1.0,
            s3_funding_zscore: -2.5,
            s3_flush_atr_mult: 3.0,
            w_s1_carry_mom: 0.15,
            w_s2_trend_breakout: 0.0,
            w_s3_event_reversion: 0.0,
            raw_combined_weight: 0.15,
            target_weight: 0.15,
            current_weight: 0.0,
            delta_weight: 0.15,
            event_trigger: Some("CAPITULATION_FLUSH".to_string()),
            rebalance_action: ACTION_OPEN_LONG.to_string(),
        };

        // Disabled S3 (w_s3_event_reversion == 0.0): zero priority boost and stays MakerOnly
        assert!(!is_active_s3_capitulation_flush(&s1_only_flush));
        assert_eq!(
            compute_rebalance_candidate_priority(&s1_only_flush, false, false, false),
            0
        );
        assert_eq!(
            resolve_rebalance_entry_urgency(&s1_only_flush, true, false, false, false),
            EntryUrgency::MakerOnly
        );

        // Active S3 (w_s3_event_reversion > 1e-6): receives +1 priority boost and escalates to ChaseToIoc
        s1_only_flush.w_s3_event_reversion = 0.08;
        assert!(is_active_s3_capitulation_flush(&s1_only_flush));
        assert_eq!(
            compute_rebalance_candidate_priority(&s1_only_flush, false, false, false),
            1
        );
        assert_eq!(
            resolve_rebalance_entry_urgency(&s1_only_flush, true, false, false, false),
            EntryUrgency::ChaseToIoc
        );

        // LIVE_BREAKOUT_SURGE continues to escalate to ChaseToIoc independently of S3 weight
        s1_only_flush.w_s3_event_reversion = 0.0;
        s1_only_flush.event_trigger = Some("LIVE_BREAKOUT_SURGE".to_string());
        assert_eq!(
            resolve_rebalance_entry_urgency(&s1_only_flush, true, false, false, false),
            EntryUrgency::ChaseToIoc
        );
    }

    #[test]
    fn test_compute_ruin_halt_uncapped_equity_includes_open_unbooked_fees_funding() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();
        db.set_config_value("execution_mode", "PAPER", None)
            .unwrap();
        db.set_config_value("initial_paper_equity_usdc", "10000.0", None)
            .unwrap();
        let sol_id = db
            .upsert_exchange_asset(&aegis_db::AssetUpsertInput {
                raw_symbol_or_coin: "SOL".to_string(),
                asset_index: 5,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 10.0,
                mark_price: 105.0,
                mid_price: 105.0,
                oracle_price: 105.0,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 50_000_000.0,
                open_interest_usdc: 10_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: false,
            })
            .unwrap();
        let pid = db
            .create_working_order(&aegis_db::WorkingOrderInput {
                asset_id: sol_id,
                client_order_id: "ruin-halt-parity-sol".to_string(),
                side: OrderSide::Long,
                limit_price: 100.0,
                requested_quantity: 10.0,
                reserved_margin_usdc: 1_000.0,
                portfolio_weight: 0.1,
                s1_weight_contrib: 0.1,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 90.0,
                take_profit_px: None,
                exchange_order_id: None,
                reason: "PARITY".to_string(),
            })
            .unwrap();
        db.promote_working_to_open(pid, 100.0, 10.0, 1.25, 90.0, None, None, "FILLED")
            .unwrap();
        db.accrue_paper_funding_events(&[(
            pid,
            aegis_db::FundingEventUpsertInput {
                asset_id: sol_id,
                coin: "SOL".to_string(),
                event_time_ms: now_ms(),
                usdc: 2.40,
                remaining_usdc: 2.40,
                position_szi: 10.0,
                funding_rate: 0.0024,
                dedup_key: "ruin-halt-parity-funding".to_string(),
            },
        )])
        .unwrap();
        db.record_partial_position_exit(pid, 4.0, 6.0, 105.0, 0.42, "PARTIAL")
            .unwrap();
        db.update_open_position_mark_and_stop(pid, 105.0, 90.0)
            .unwrap();

        let engine = ExecutionEngine::new(db.clone());
        let cfg = db.load_config_or_default();
        let held = db.get_assets_held().unwrap();
        let uncapped = engine
            .compute_ruin_halt_uncapped_equity(&cfg, &held)
            .unwrap();
        // 10000 + partial_rpnl(19.58) + unbooked_ff(2.40 - 1.25 = 1.15) + upnl(30.0) = 10050.73
        assert!((uncapped - 10_050.73).abs() < 1e-4, "uncapped={uncapped}");
    }
}
