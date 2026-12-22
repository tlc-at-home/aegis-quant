//! 1-Second High-Frequency Surveillance Loop (`aegis-execution::priority_monitor`).
//!
//! Operates strictly in 3 R14-H2 phases (**Snapshot -> Unlocked HTTP IO -> Re-Acquire & Commit**):
//! 1. Advances all `WORKING` Maker Limit Chaser orders (`v_assets_ordered`) sharing a single `clearinghouseState`.
//! 2. Monitors all `OPEN` holdings (`v_assets_held`) via `RiskEngine::evaluate_1s_position_lifecycle`,
//!    with per-item error isolation (`R14-H3`), oracle-fallback basis switching (`P0-Exec-2`),
//!    non-blocking maker-first passive closes (`P1-Strat`), unified reduce-only close ladder (`R14-M2`)
//!    without ever widening stops (`R14-H5`), immediate partial-exit persistence (`R14-M3`),
//!    widened `userFillsByTime` lookup (`R14-M4`), and batched 39-action TP/SL synchronization (`Sec. 11`).

use crate::close_ladder::{
    place_passive_reduce_only_close_order, reprice_passive_reduce_only_close_order,
    submit_reduce_only_close_ladder, CloseUrgency, PassiveClosePlacement, PassiveCloseTracker,
    PendingPassiveClose, ReduceOnlyCloseLadderRequest, DEFAULT_PASSIVE_CLOSE_REST_SEC,
};
use crate::http_client::HyperliquidHttpClient;
use crate::lock_guard::acquire_execution_lock;
use crate::order_chaser::{parse_hl_oid, ChaseStepOutcome, OrderChaser};
use crate::signing::{snap_to_lot, CancelWire};
use crate::tpsl_sync::{sync_tpsl_batch_for_positions, TpslSyncRequest};
use crate::ws_client::WsStateCache;
use aegis_alerts::{
    format_partial_tp_html, format_position_closed_html, format_priority_monitor_alert_html,
    is_alert_event_enabled, primary_sleeve_tag, resolve_five_sleeve_weights, AlertContext,
    AlertEngine, PartialTpAlert, PositionClosedAlert, PriorityMonitorAlert,
};
use aegis_core::{
    is_hip3_tradfi_coin, now_ms, parse_hl_f64, parse_hl_i64_opt, parse_hl_u64_opt, round_dp,
    AegisError, ConfigMap, ExchangeAsset, HeldAssetView, OrderAuditRecord, OrderSide,
    OrderedAssetView, PriorityMonitorHealth, Result,
};
use aegis_db::DatabaseManager;
use aegis_risk::{
    evaluate_1s_position_lifecycle_with_partial, evaluate_carry_pair_stops,
    find_linked_carry_peer_position_id, is_chop_profit_lock_regime, is_earning_chop_carry,
    CarryPairLegSnapshot, RiskEngine, RiskLimitsConfig, StopEvaluationInput,
    EXIT_REASON_CARRY_PAIR_STOP, EXIT_REASON_CARRY_PEER_STOPPED,
};
use aegis_signals::{TRIGGER_CARRY_PAIR, TRIGGER_CHOP_CARRY_RV_PAIR, TRIGGER_TRADFI_REV_CARRY};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::mpsc::SyncSender;
use std::sync::Arc;

/// Minimum relative stop ratchet (`0.25% = 25 bps`) required to persist DB & replace HL trigger (`R14-M5`).
pub const MATERIAL_STOP_RATCHET_MIN_PCT: f64 = 0.0025;

/// Retry backoff (`15_000 ms`) between `/exchange` close attempts on illiquid unfilled stop breaches (`R14-H5`).
pub const UNFILLED_BREACH_RETRY_BACKOFF_MS: i64 = 15_000;

/// Fallback `userFillsByTime` lookback (`24h`) when `opened_at_ms` & `last_confirmed_open_ms` are absent (`R14-M4`).
pub const EXCHANGE_FLAT_FILL_FALLBACK_LOOKBACK_MS: i64 = 86_400_000;

const EXCHANGE_FLAT_MAX_LOOKBACK_MS: i64 = 7 * 86_400_000;
const EXCHANGE_FLAT_SLICE_MAX_GAP_MS: i64 = 60_000;
/// Healthy MariaDB heartbeat persistence cadence (`10_000 ms`) for `priority_monitor_health_json`.
pub const HEALTH_PERSIST_HEARTBEAT_MS: i64 = 10_000;
const UNFILLED_BREACH_ALERT_THROTTLE_MS: i64 = 300_000;
const MAX_TICK_ERROR_ITEMS: usize = 20;

/// Canonical `order_audit.reason` tag persisted for 1R partial take-profit trims (`v2.2`).
pub const PARTIAL_TP_1R_REASON: &str = "PARTIAL_TP_1R";

/// Extracts the set of `position_id`s that have already taken a 1R partial TP from `order_audit`.
pub fn seed_partial_tp_taken_from_audits(audits: &[OrderAuditRecord]) -> HashSet<i64> {
    audits
        .iter()
        .filter(|a| a.position_id > 0 && a.reason.trim() == PARTIAL_TP_1R_REASON)
        .map(|a| a.position_id)
        .collect()
}

/// Computes `(trim_qty, remaining_qty)` for a 1R partial profit-taking trim on a directional `OPEN` position.
///
/// Requires both `trim_qty * mark_price >= min_order_notional_usdc` and
/// `remaining_qty * mark_price >= 2.0 * min_order_notional_usdc` so neither the partial trim nor
/// the remaining runner becomes dust.
pub fn compute_partial_tp_1r_quantities(
    total_qty: f64,
    mark_price: f64,
    lot_step_size: f64,
    sz_decimals: u32,
    partial_fraction: f64,
    min_order_notional_usdc: f64,
) -> Option<(f64, f64)> {
    if !total_qty.is_finite()
        || total_qty <= 0.0
        || !mark_price.is_finite()
        || mark_price <= 0.0
        || !partial_fraction.is_finite()
        || partial_fraction <= 0.0
        || partial_fraction >= 1.0
    {
        return None;
    }
    let min_notional = if min_order_notional_usdc.is_finite() {
        min_order_notional_usdc.max(10.0)
    } else {
        12.0
    };
    let frac = partial_fraction.clamp(0.10, 0.75);
    let trim_qty = snap_to_lot(total_qty * frac, lot_step_size, sz_decimals, true);
    let remaining_qty = snap_to_lot(
        (total_qty - trim_qty).max(0.0),
        lot_step_size,
        sz_decimals,
        true,
    );
    if !trim_qty.is_finite()
        || trim_qty <= 0.0
        || !remaining_qty.is_finite()
        || remaining_qty <= 0.0
    {
        return None;
    }
    if trim_qty * mark_price + 1e-9 < min_notional {
        return None;
    }
    if remaining_qty * mark_price + 1e-9 < 2.0 * min_notional {
        return None;
    }
    Some((trim_qty, remaining_qty))
}

#[inline]
pub(crate) fn is_tradfi_holding(
    symbol: &str,
    asset_opt: Option<&ExchangeAsset>,
    is_chop: bool,
    is_carry: bool,
) -> bool {
    !is_chop
        && !is_carry
        && (is_hip3_tradfi_coin(symbol) || asset_opt.is_some_and(|a| is_hip3_tradfi_coin(&a.coin)))
}

#[inline]
pub(crate) fn resolve_stop_out_cooldown(
    limits: &RiskLimitsConfig,
    is_tradfi_pos: bool,
    chop_cd: i64,
) -> (Option<&'static str>, i64) {
    if limits.is_tradfi_sleeve_mode || is_tradfi_pos {
        let tradfi_cd = if limits.is_tradfi_sleeve_mode {
            limits.stop_out_cooldown_sec.clamp(0, 86_400)
        } else {
            limits.tradfi_stop_out_cooldown_sec.clamp(0, 86_400)
        };
        ((tradfi_cd > 0).then_some("STOP_OUT"), tradfi_cd)
    } else {
        (
            Some("STOP_OUT"),
            limits.stop_out_cooldown_sec.max(60).max(chop_cd),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct StopSyncDecision {
    persisted_stop_px: f64,
    sl_ratcheted_materially: bool,
    should_sync_tpsl: bool,
    count_ratchet: bool,
}

fn resolve_stop_sync_decision(
    current_stop_px: f64,
    eval_new_stop_px: f64,
    eval_stop_ratcheted: bool,
    missing_sl: bool,
    missing_tp: bool,
) -> StopSyncDecision {
    let first_stop_attach = current_stop_px <= 0.0 && eval_new_stop_px > 0.0;
    let sl_ratcheted_materially = eval_stop_ratcheted
        && current_stop_px > 0.0
        && ((eval_new_stop_px - current_stop_px).abs() / current_stop_px)
            >= MATERIAL_STOP_RATCHET_MIN_PCT;
    let persisted_stop_px = if first_stop_attach || sl_ratcheted_materially {
        eval_new_stop_px
    } else {
        current_stop_px
    };
    let should_sync_tpsl = missing_sl || missing_tp || sl_ratcheted_materially || first_stop_attach;
    let count_ratchet = sl_ratcheted_materially || first_stop_attach;
    StopSyncDecision {
        persisted_stop_px,
        sl_ratcheted_materially,
        should_sync_tpsl,
        count_ratchet,
    }
}

/// Switches 1s surveillance reference to `oracle_price` when mark-vs-oracle basis exceeds
/// `trigger_oracle_fallback_basis_bps` (`50 bps` default) (`P0-Exec-2`).
pub fn resolve_surveillance_trigger_price(
    asset_opt: Option<&ExchangeAsset>,
    live_mark: f64,
    trigger_oracle_fallback_basis_bps: f64,
) -> f64 {
    let Some(asset) = asset_opt else {
        return live_mark;
    };
    if asset.oracle_price.is_finite()
        && asset.oracle_price > 0.0
        && live_mark.is_finite()
        && live_mark > 0.0
    {
        let basis_bps = ((live_mark - asset.oracle_price).abs() / asset.oracle_price) * 10_000.0;
        if basis_bps > trigger_oracle_fallback_basis_bps {
            return asset.oracle_price;
        }
    }
    live_mark
}

/// Individual error record captured during a 1s surveillance tick (`R14-H3`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PriorityTickErrorItem {
    pub scope: String,
    pub position_id: Option<i64>,
    pub symbol: Option<String>,
    pub error: String,
}

/// Telemetry report emitted by each 1-second Priority Monitor tick (`R14-H3`).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PriorityTickReport {
    pub tick_at_ms: i64,
    pub watchlist_count: usize,
    pub working_orders_checked: usize,
    pub orders_chased: usize,
    pub orders_promoted_to_open: usize,
    pub open_holdings_checked: usize,
    pub stops_ratcheted: usize,
    pub stops_triggered_closed: usize,
    #[serde(default)]
    pub working_order_errors: usize,
    #[serde(default)]
    pub open_holding_errors: usize,
    #[serde(default)]
    pub tpsl_sync_errors: usize,
    #[serde(default)]
    pub batch_update_failed: bool,
    #[serde(default)]
    pub degraded: bool,
    #[serde(default)]
    pub consecutive_degraded_ticks: u32,
    #[serde(default)]
    pub errors: Vec<PriorityTickErrorItem>,
}

#[derive(Debug, Clone)]
struct UnfilledBreachState {
    first_breach_ms: i64,
    last_attempt_ms: i64,
    passive_close_oid: Option<String>,
    passive_close_px: Option<f64>,
    attempt_count: u32,
    last_alert_ms: i64,
    is_tp: bool,
    symbol: String,
}

#[derive(Debug, Default)]
struct SurveillanceHealthState {
    consecutive_error_ticks: u32,
    per_position_error_streaks: HashMap<i64, u32>,
    last_alert_emitted_ms: i64,
    unmonitored_alert_active: bool,
    last_persisted_status: String,
    last_persisted_breaches: Vec<String>,
    last_persisted_ms: i64,
}

#[derive(Clone)]
struct TriggeredExitItem {
    held: HeldAssetView,
    asset: Option<ExchangeAsset>,
    side: OrderSide,
    exit_price: f64,
    exit_reason: String,
    urgency: CloseUrgency,
    cooldown_sec_override: Option<i64>,
}

#[derive(Clone)]
struct PendingTpslItem {
    held: HeldAssetView,
    asset: ExchangeAsset,
    side: OrderSide,
    live_mark: f64,
    stop_px: f64,
    tp_px: f64,
    replace_sl: bool,
    skip_tp: bool,
}

#[derive(Clone)]
struct PendingPartialTpItem {
    held: HeldAssetView,
    asset: Option<ExchangeAsset>,
    side: OrderSide,
    live_mark: f64,
    trim_qty: f64,
    remaining_qty: f64,
    new_stop_px: f64,
}

/// 1-Second High-Frequency Priority Position & Active Order Monitor.
#[derive(Clone)]
pub struct PriorityMonitor {
    pub db: DatabaseManager,
    pub http: HyperliquidHttpClient,
    pub chaser: OrderChaser,
    pub alerts: AlertEngine,
    pub passive_closes: PassiveCloseTracker,
    unfilled_breaches: Arc<Mutex<HashMap<i64, UnfilledBreachState>>>,
    last_confirmed_open_ms: Arc<Mutex<HashMap<i64, i64>>>,
    consecutive_adverse_basis_sl_ticks: Arc<Mutex<HashMap<i64, u32>>>,
    consecutive_adverse_basis_pair_sl_ticks: Arc<Mutex<HashMap<(i64, i64), u32>>>,
    partial_tp_taken_pids: Arc<Mutex<HashSet<i64>>>,
    partial_tp_seeded: Arc<Mutex<bool>>,
    health_state: Arc<Mutex<SurveillanceHealthState>>,
    alert_wakeup_tx: Option<SyncSender<usize>>,
    ws_cache: Option<Arc<WsStateCache>>,
}

impl PriorityMonitor {
    pub fn new(
        db: DatabaseManager,
        http: HyperliquidHttpClient,
        chaser: OrderChaser,
        alerts: AlertEngine,
    ) -> Self {
        let (seeded_pids, is_seeded) = match db.list_recent_order_audits(500) {
            Ok(audits) => (seed_partial_tp_taken_from_audits(&audits), true),
            Err(_) => (HashSet::new(), false),
        };
        Self {
            db,
            http,
            chaser,
            alerts,
            passive_closes: PassiveCloseTracker::new(),
            unfilled_breaches: Arc::new(Mutex::new(HashMap::new())),
            last_confirmed_open_ms: Arc::new(Mutex::new(HashMap::new())),
            consecutive_adverse_basis_sl_ticks: Arc::new(Mutex::new(HashMap::new())),
            consecutive_adverse_basis_pair_sl_ticks: Arc::new(Mutex::new(HashMap::new())),
            partial_tp_taken_pids: Arc::new(Mutex::new(seeded_pids)),
            partial_tp_seeded: Arc::new(Mutex::new(is_seeded)),
            health_state: Arc::new(Mutex::new(SurveillanceHealthState::default())),
            alert_wakeup_tx: None,
            ws_cache: None,
        }
    }

    /// Lazily seeds `partial_tp_taken_pids` from `order_audit` (`reason = 'PARTIAL_TP_1R'`)
    /// if the table was not yet ready at construction time (zero DDL).
    fn ensure_partial_tp_seeded(&self) {
        let mut seeded_flag = self.partial_tp_seeded.lock();
        if *seeded_flag {
            return;
        }
        if let Ok(audits) = self.db.list_recent_order_audits(500) {
            let pids = seed_partial_tp_taken_from_audits(&audits);
            if !pids.is_empty() {
                self.partial_tp_taken_pids.lock().extend(pids);
            }
            *seeded_flag = true;
        }
    }

    /// Returns `true` when `position_id` has already taken its 1R partial take-profit trim.
    pub fn is_partial_tp_taken(&self, position_id: i64) -> bool {
        self.partial_tp_taken_pids.lock().contains(&position_id)
    }

    /// Marks `position_id` as having taken its 1R partial take-profit trim.
    pub fn mark_partial_tp_taken(&self, position_id: i64) {
        self.partial_tp_taken_pids.lock().insert(position_id);
    }

    /// Attaches an optional bounded wakeup sender for non-blocking background alert dispatch (`R14-L5`).
    pub fn with_alert_wakeup(mut self, wakeup_tx: SyncSender<usize>) -> Self {
        self.alert_wakeup_tx = Some(wakeup_tx);
        self
    }

    /// Attaches a shared [`WsStateCache`] so `allMids`, `l2Book`, `clearinghouseState`, and
    /// `openOrders` are read from fresh WebSocket streams with transparent REST fallback (`R14-H4`).
    pub fn with_ws_cache(mut self, ws_cache: Arc<WsStateCache>) -> Self {
        self.chaser = self.chaser.with_ws_cache(Arc::clone(&ws_cache));
        self.ws_cache = Some(ws_cache);
        self
    }

    fn wake_alert_worker(&self) {
        if let Some(ref tx) = self.alert_wakeup_tx {
            let _ = tx.try_send(1);
        }
    }

    fn enqueue_non_blocking_alert(
        &self,
        event_type: &str,
        severity: &str,
        html_message: &str,
        payload: Option<&Value>,
    ) {
        let _ = self
            .alerts
            .enqueue_html_alert(event_type, severity, html_message, payload);
        self.wake_alert_worker();
    }

    fn resolve_held_five_sleeve_weights(
        held: &HeldAssetView,
        is_carry_pos: bool,
    ) -> (f64, f64, f64, f64, f64) {
        let (raw_s3, raw_s4) = if is_carry_pos {
            if held.s4_weight_contrib.abs() > 1e-8 {
                (0.0, held.s4_weight_contrib)
            } else {
                (0.0, held.s3_weight_contrib)
            }
        } else {
            (held.s3_weight_contrib, held.s4_weight_contrib)
        };
        resolve_five_sleeve_weights(
            &held.symbol,
            held.s1_weight_contrib,
            held.s2_weight_contrib,
            raw_s3,
            raw_s4,
            0.0,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_partial_tp_1r_alert(
        &self,
        held: &HeldAssetView,
        side: OrderSide,
        trim_price: f64,
        trimmed_qty: f64,
        remaining_qty: f64,
        estimated_pnl_usdc: f64,
        fee_usdc: f64,
        new_stop_px: f64,
        cfg: &ConfigMap,
    ) {
        if !is_alert_event_enabled(cfg, PARTIAL_TP_1R_REASON) {
            return;
        }
        let (s1_weight, s2_weight, s3_weight, s4_weight, s5_weight) =
            Self::resolve_held_five_sleeve_weights(held, false);
        let sleeve_tag = primary_sleeve_tag(
            &held.symbol,
            s1_weight,
            s2_weight,
            s3_weight,
            s4_weight,
            s5_weight,
        );
        let total_before = trimmed_qty + remaining_qty;
        let trim_fraction = if total_before > 1e-12 {
            (trimmed_qty / total_before).clamp(0.0, 1.0)
        } else {
            0.45
        };
        let realized_r = if held.entry_r0.is_finite() && held.entry_r0 > 1e-12 {
            ((trim_price - held.entry_price) * side.sign()) / held.entry_r0
        } else {
            1.0
        };
        let released_notional = (held.entry_price * trimmed_qty).max(0.0);
        let avail_cash = self
            .db
            .get_latest_portfolio_snapshot()
            .map(|s| (s.available_cash_usdc + released_notional + estimated_pnl_usdc).max(0.0))
            .unwrap_or(10_000.0);
        let ts = now_ms();
        let alert = PartialTpAlert {
            symbol: held.symbol.clone(),
            side,
            position_id: Some(held.position_id),
            fill_price: trim_price,
            entry_price: held.entry_price,
            trimmed_qty,
            remaining_qty,
            trim_fraction,
            realized_pnl_usdc: estimated_pnl_usdc,
            realized_r,
            new_stop_px,
            available_cash_usdc: avail_cash,
            s1_weight,
            s2_weight,
            s3_weight,
            s4_weight,
            s5_weight,
            timestamp_ms: ts,
            ctx: Some(AlertContext::from_config(cfg)),
        };
        let html = format_partial_tp_html(&alert);
        let mut payload = serde_json::to_value(&alert).unwrap_or_else(|_| json!({}));
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("sleeve_tag".to_string(), json!(sleeve_tag));
            obj.insert("fee_usdc".to_string(), json!(fee_usdc));
        }
        self.enqueue_non_blocking_alert(PARTIAL_TP_1R_REASON, "INFO", &html, Some(&payload));
    }

    /// Records an intentional `STANDBY` suspension state into `priority_monitor_health_json`
    /// without marking surveillance degraded or stale (`v2.1` run-mode controller).
    pub fn record_standby_status(&self) {
        let ts = now_ms();
        let should_persist = {
            let mut hs = self.health_state.lock();
            hs.consecutive_error_ticks = 0;
            hs.per_position_error_streaks.clear();
            hs.unmonitored_alert_active = false;
            let state_changed =
                hs.last_persisted_status != "STANDBY" || !hs.last_persisted_breaches.is_empty();
            let heartbeat_due =
                ts.saturating_sub(hs.last_persisted_ms) >= HEALTH_PERSIST_HEARTBEAT_MS;
            let persist = state_changed || heartbeat_due;
            if persist {
                hs.last_persisted_status = "STANDBY".to_string();
                hs.last_persisted_breaches.clear();
                hs.last_persisted_ms = ts;
            }
            persist
        };
        if should_persist {
            let snapshot = PriorityMonitorHealth {
                last_tick_at_ms: ts,
                consecutive_error_ticks: 0,
                last_tick_error_count: 0,
                failed_symbols: Vec::new(),
                unfilled_stop_breach_symbols: Vec::new(),
                unmonitored_alert_active: false,
                is_stale: false,
                status: "STANDBY".to_string(),
            };
            if let Ok(json_str) = serde_json::to_string(&snapshot) {
                let _ = self.db.set_config_value(
                    "priority_monitor_health_json",
                    &json_str,
                    Some("Cached 1s PriorityMonitor surveillance health snapshot JSON"),
                );
            }
        }
    }

    /// Records a top-level `run_1s_priority_tick()` failure (e.g., DB unreachable in caller loop) (`R14-H3`).
    pub fn record_tick_failure(&self, err: &AegisError) {
        let ts = now_ms();
        let cfg = self.db.load_config_or_default();
        let threshold = cfg
            .get_i64("priority_unmonitored_alert_ticks", 10)
            .clamp(3, 300) as u32;
        let cooldown_ms = cfg
            .get_i64("chase_reject_cooldown_sec", 300)
            .clamp(30, 3600)
            * 1000;

        let mut health_guard = self.health_state.lock();
        health_guard.consecutive_error_ticks =
            health_guard.consecutive_error_ticks.saturating_add(1);
        let streak = health_guard.consecutive_error_ticks;
        let should_alert = streak >= threshold
            && (!health_guard.unmonitored_alert_active
                || ts.saturating_sub(health_guard.last_alert_emitted_ms) >= cooldown_ms);
        if streak >= threshold {
            health_guard.unmonitored_alert_active = true;
        }
        if should_alert {
            health_guard.last_alert_emitted_ms = ts;
        }
        let active = health_guard.unmonitored_alert_active;
        drop(health_guard);

        let err_str = err.to_string();
        if should_alert {
            let alert = PriorityMonitorAlert {
                recovered: false,
                severity: "CRITICAL".to_string(),
                consecutive_error_ticks: streak,
                error_count: 1,
                failed_symbols: Vec::new(),
                detail: err_str.chars().take(240).collect(),
                timestamp_ms: ts,
                ctx: Some(AlertContext::from_config(&cfg)),
            };
            let html = format_priority_monitor_alert_html(&alert);
            let payload = json!({
                "consecutive_error_ticks": streak,
                "error": err_str,
                "timestamp_ms": ts,
            });
            self.enqueue_non_blocking_alert(
                "PRIORITY_MONITOR_UNMONITORED",
                "CRITICAL",
                &html,
                Some(&payload),
            );
            let _ = self.db.log_telemetry(
                "ERROR",
                "execution.priority_monitor",
                &format!("PriorityMonitor unmonitored after {streak} failing ticks: {err_str}"),
                Some(payload),
            );
        }

        let breaches: Vec<String> = self
            .unfilled_breaches
            .lock()
            .values()
            .map(|b| b.symbol.clone())
            .collect();
        let status = if active { "CRITICAL" } else { "DEGRADED" };
        let snapshot = PriorityMonitorHealth {
            last_tick_at_ms: ts,
            consecutive_error_ticks: streak,
            last_tick_error_count: 1,
            failed_symbols: Vec::new(),
            unfilled_stop_breach_symbols: breaches,
            unmonitored_alert_active: active,
            is_stale: false,
            status: status.to_string(),
        };
        if let Ok(json_str) = serde_json::to_string(&snapshot) {
            let _ = self.db.set_config_value(
                "priority_monitor_health_json",
                &json_str,
                Some("Cached 1s PriorityMonitor surveillance health snapshot JSON"),
            );
        }
    }

    /// Runs a single 1-second surveillance tick over `v_priority_watchlist`, `v_assets_ordered`, and `v_assets_held`
    /// using strict **Snapshot -> Unlocked IO -> Short Locked Commit** isolation (`R14-H2`, `R14-H3`).
    pub fn run_1s_priority_tick(&self) -> Result<PriorityTickReport> {
        let ts = now_ms();

        // Phase 1: Short lock snapshot of config, watchlist, and working orders
        let mut initial_ordered_err: Option<String> = None;
        let (
            cfg,
            watchlist,
            initial_ordered,
            initial_has_held,
            is_live_exchange,
            is_live_market_data,
        ) = {
            let _guard = acquire_execution_lock();
            let cfg = self.db.load_config()?;
            let watchlist = self.db.get_priority_watchlist()?;
            let ordered = match self.db.get_assets_ordered() {
                Ok(v) => v,
                Err(e) => {
                    tracing::error!(error = %e, "PriorityMonitor get_assets_ordered failed; continuing to OPEN holdings");
                    initial_ordered_err = Some(e.to_string());
                    Vec::new()
                }
            };
            let has_held = self
                .db
                .get_assets_held()
                .map(|v| !v.is_empty())
                .unwrap_or(true);
            let is_live_exchange = crate::engine::is_live_exchange_active(&self.db, &cfg);
            let is_live_market_data = crate::engine::is_live_market_data_active(&self.db, &cfg);
            (
                cfg,
                watchlist,
                ordered,
                has_held,
                is_live_exchange,
                is_live_market_data,
            )
        };

        // Phase 2: Unlocked surveillance reads (`allMids` + single shared `clearinghouseState`)
        // Prefer fresh WsStateCache frames, falling back transparently to REST when stale/disconnected.
        let mids_opt = if !watchlist.is_empty() && is_live_market_data {
            if let Some(ws_mids) = self.ws_cache.as_ref().and_then(|c| c.get_fresh_all_mids()) {
                Some(ws_mids)
            } else {
                let mut rest_mids = self.http.fetch_all_mids(&cfg).ok();
                if cfg.get_bool("enable_hip3_xyz_tradfi", false)
                    && !crate::http_client::is_market_data_testnet(&cfg)
                {
                    let dex_raw = cfg.get_str("hip3_tradfi_dex_name", "xyz");
                    let dex = if dex_raw.trim().is_empty() {
                        "xyz"
                    } else {
                        dex_raw.trim()
                    };
                    if let Ok(dex_mids) = self.http.fetch_all_mids_for_dex(dex, &cfg) {
                        if !dex_mids.is_empty() {
                            rest_mids
                                .get_or_insert_with(std::collections::HashMap::new)
                                .extend(dex_mids);
                        }
                    }
                }
                rest_mids
            }
        } else {
            None
        };
        let wallet = cfg.get_str("wallet_address", "");
        let shared_ch_state = if is_live_exchange
            && !wallet.trim().is_empty()
            && (!initial_ordered.is_empty() || initial_has_held)
        {
            self.ws_cache
                .as_ref()
                .and_then(|c| c.get_fresh_clearinghouse_state())
                .or_else(|| self.http.fetch_clearinghouse_state(&wallet, &cfg).ok())
        } else {
            None
        };

        // Phase 3A: Short locked batch mid-price update
        let mut report = PriorityTickReport {
            tick_at_ms: ts,
            watchlist_count: watchlist.len(),
            ..Default::default()
        };
        if let Some(ref err_msg) = initial_ordered_err {
            report.working_order_errors += 1;
            Self::push_tick_error(&mut report, "get_assets_ordered", None, None, err_msg);
        }
        {
            let _guard = acquire_execution_lock();
            if let Some(ref mids) = mids_opt {
                let mid_updates: Vec<(i64, f64)> = watchlist
                    .iter()
                    .filter_map(|item| {
                        mids.get(&item.coin)
                            .or_else(|| mids.get(&item.coin.to_ascii_uppercase()))
                            .copied()
                            .and_then(|live_mid| {
                                (live_mid.is_finite()
                                    && live_mid > 0.0
                                    && (live_mid - item.mid_price).abs() > 1e-12)
                                    .then_some((item.asset_id, live_mid))
                            })
                    })
                    .collect();
                if let Err(e) = self.db.update_assets_live_mid_batch(&mid_updates) {
                    Self::push_tick_error(
                        &mut report,
                        "mid_batch_update",
                        None,
                        None,
                        &e.to_string(),
                    );
                }
            }
        }

        // Phase 3B: Advance WORKING orders UNLOCKED, isolating failures per item (`R14-H3`)
        report.working_orders_checked = initial_ordered.len();
        let active_working_ids: HashSet<i64> =
            initial_ordered.iter().map(|o| o.position_id).collect();
        for ord in &initial_ordered {
            match self
                .chaser
                .advance_working_order_with_ch_state(ord, shared_ch_state.as_ref())
            {
                Ok(ChaseStepOutcome::Chased { .. }) => {
                    report.orders_chased += 1;
                }
                Ok(ChaseStepOutcome::FilledOpen { .. }) => {
                    report.orders_promoted_to_open += 1;
                }
                Ok(ChaseStepOutcome::Resting { .. } | ChaseStepOutcome::Cancelled { .. }) => {}
                Err(e) => {
                    let err_str = e.to_string();
                    if err_str.contains("status is 'OPEN'")
                        || err_str.contains("status is 'CLOSED'")
                        || err_str.contains("status is 'CANCELLED'")
                    {
                        tracing::debug!(
                            position_id = ord.position_id,
                            symbol = %ord.symbol,
                            error = %e,
                            "PriorityMonitor working order step skipped benign concurrent transition"
                        );
                    } else {
                        report.working_order_errors += 1;
                        tracing::warn!(
                            position_id = ord.position_id,
                            symbol = %ord.symbol,
                            error = %e,
                            "PriorityMonitor working order step failed (isolated)"
                        );
                        Self::push_tick_error(
                            &mut report,
                            "working_order",
                            Some(ord.position_id),
                            Some(ord.symbol.clone()),
                            &err_str,
                        );
                    }
                }
            }
        }

        // Extract live coins from shared `clearinghouseState` for R14-M4 `last_confirmed_open_ms` tracking
        let live_ch_coins: HashSet<String> = shared_ch_state
            .as_ref()
            .and_then(|ch_val| ch_val.get("assetPositions").and_then(Value::as_array))
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        let p = item.get("position").unwrap_or(item);
                        let szi = parse_hl_f64(p.get("szi"));
                        (szi.abs() > 1e-9).then(|| {
                            p.get("coin")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .trim()
                                .to_ascii_uppercase()
                        })
                    })
                    .filter(|c| !c.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        // Phase 4A: Short locked snapshot & lifecycle evaluation of ALL OPEN holdings (`R14-H3`)
        let risk = RiskEngine::from_config_map(&cfg);
        let passive_close_rest_sec = cfg
            .get_i64("passive_close_rest_sec", DEFAULT_PASSIVE_CLOSE_REST_SEC)
            .clamp(0, 60);
        let emergency_ioc_breach_pct = cfg
            .get_f64("emergency_ioc_breach_pct", 0.015)
            .clamp(0.005, 0.05);
        let trigger_oracle_fallback_basis_bps = cfg
            .get_f64("trigger_oracle_fallback_basis_bps", 50.0)
            .clamp(10.0, 500.0);

        let mut held: Vec<HeldAssetView> = Vec::new();
        let mut active_open_ids: HashSet<i64> = HashSet::new();
        let mut assets_by_id: HashMap<i64, ExchangeAsset> = HashMap::new();
        let chop_pids: HashSet<i64>;
        let carry_pids: HashSet<i64>;
        let mut tradfi_risk: Option<RiskEngine> = None;
        let mut ordered_for_carry: Vec<OrderedAssetView> = Vec::new();
        let mut passive_checks: Vec<(
            HeldAssetView,
            Option<ExchangeAsset>,
            OrderSide,
            f64,
            PendingPassiveClose,
        )> = Vec::new();
        let mut triggered_exits: Vec<TriggeredExitItem> = Vec::new();
        let mut partial_tp_items: Vec<PendingPartialTpItem> = Vec::new();
        let mut pos_updates: Vec<(i64, f64, f64)> = Vec::new();
        let mut tpsl_syncs: Vec<PendingTpslItem> = Vec::new();
        let mut failed_position_ids: HashSet<i64> = HashSet::new();

        // Warm sparse signal_timeframe ATR bars unlocked before entering the short locked Phase 4A block (`P0-1`, `R14-H2`)
        {
            let signal_tf = cfg.get_str("signal_timeframe", "4h");
            let wall_clock_norm = cfg.get_bool("wall_clock_normalize_indicators", true);
            let (atr_tf, query_limit, _, _) =
                crate::engine::atr_params_for_timeframe(&signal_tf, wall_clock_norm);
            if let Ok(held_pre) = self.db.get_assets_held() {
                for h in &held_pre {
                    let local_bars = self
                        .db
                        .get_ohlcv_bars(h.asset_id, &atr_tf, query_limit)
                        .unwrap_or_default();
                    if local_bars.len() < 16 {
                        let ref_px = if h.mark_price > 0.0 {
                            h.mark_price
                        } else {
                            h.entry_price
                        };
                        let is_tradfi = is_hip3_tradfi_coin(&h.symbol);
                        let _ = crate::engine::resolve_signal_matched_atr_unlocked_with_tradfi(
                            &self.db,
                            &self.http,
                            None,
                            h.asset_id,
                            &cfg,
                            ref_px,
                            if is_tradfi {
                                risk.limits.tradfi_stop_default_pct
                            } else {
                                risk.limits.protective_stop_default_pct
                            },
                            is_tradfi,
                        );
                    }
                }
            }
        }

        {
            let _guard = acquire_execution_lock();
            match self.db.get_assets_held() {
                Ok(h_vec) => held = h_vec,
                Err(e) => {
                    report.open_holding_errors += 1;
                    tracing::error!(error = %e, "PriorityMonitor get_assets_held failed");
                    Self::push_tick_error(
                        &mut report,
                        "get_assets_held",
                        None,
                        None,
                        &e.to_string(),
                    );
                }
            }
            if !live_ch_coins.is_empty() {
                let mut map = self.last_confirmed_open_ms.lock();
                for h in &held {
                    if live_ch_coins.contains(&h.coin.trim().to_ascii_uppercase()) {
                        map.insert(h.position_id, ts);
                    }
                }
            }
            report.open_holdings_checked = held.len();
            if !held.is_empty() {
                self.ensure_partial_tp_seeded();
            }
            (chop_pids, carry_pids) = if held.is_empty() {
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
            if !carry_pids.is_empty() {
                ordered_for_carry = self
                    .db
                    .get_assets_ordered()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|o| carry_pids.contains(&o.position_id))
                    .collect();
                for o in &ordered_for_carry {
                    if let std::collections::hash_map::Entry::Vacant(e) =
                        assets_by_id.entry(o.asset_id)
                    {
                        if let Ok(Some(a)) = self.db.get_asset_by_id(o.asset_id) {
                            e.insert(a);
                        }
                    }
                }
            }
            let chop_risk =
                (!chop_pids.is_empty()).then(|| RiskEngine::new(risk.limits.for_chop_carry_rv()));
            let carry_risk =
                (!carry_pids.is_empty()).then(|| RiskEngine::new(risk.limits.for_carry_pair()));
            if held.iter().any(|h| is_hip3_tradfi_coin(&h.symbol)) {
                tradfi_risk = Some(RiskEngine::new(risk.limits.for_tradfi_sleeve()));
            }
            let is_chop_regime = self
                .db
                .get_latest_portfolio_snapshot()
                .map(|s| is_chop_profit_lock_regime(&s.market_regime_label))
                .unwrap_or(false);
            for h in &held {
                active_open_ids.insert(h.position_id);
                if let Some(pending) = self.passive_closes.get(h.position_id) {
                    let asset_opt = match self.db.get_asset_by_id(h.asset_id) {
                        Ok(a) => a,
                        Err(e) => {
                            report.open_holding_errors += 1;
                            failed_position_ids.insert(h.position_id);
                            Self::push_tick_error(
                                &mut report,
                                "open_holding_asset",
                                Some(h.position_id),
                                Some(h.symbol.clone()),
                                &e.to_string(),
                            );
                            continue;
                        }
                    };
                    if let Some(ref a) = asset_opt {
                        assets_by_id.insert(h.asset_id, a.clone());
                    }
                    let side = match OrderSide::parse(&h.side) {
                        Ok(s) => s,
                        Err(e) => {
                            report.open_holding_errors += 1;
                            failed_position_ids.insert(h.position_id);
                            Self::push_tick_error(
                                &mut report,
                                "open_holding_side",
                                Some(h.position_id),
                                Some(h.symbol.clone()),
                                &e.to_string(),
                            );
                            continue;
                        }
                    };
                    let live_mark = asset_opt
                        .as_ref()
                        .map(|a| a.mark_price)
                        .filter(|&p| p > 0.0)
                        .unwrap_or(h.mark_price);
                    passive_checks.push((h.clone(), asset_opt, side, live_mark, pending));
                    continue;
                }

                let asset_opt = match self.db.get_asset_by_id(h.asset_id) {
                    Ok(a) => a,
                    Err(e) => {
                        report.open_holding_errors += 1;
                        failed_position_ids.insert(h.position_id);
                        Self::push_tick_error(
                            &mut report,
                            "open_holding_asset",
                            Some(h.position_id),
                            Some(h.symbol.clone()),
                            &e.to_string(),
                        );
                        continue;
                    }
                };
                if let Some(ref a) = asset_opt {
                    assets_by_id.insert(h.asset_id, a.clone());
                }
                let side = match OrderSide::parse(&h.side) {
                    Ok(s) => s,
                    Err(e) => {
                        report.open_holding_errors += 1;
                        failed_position_ids.insert(h.position_id);
                        Self::push_tick_error(
                            &mut report,
                            "open_holding_side",
                            Some(h.position_id),
                            Some(h.symbol.clone()),
                            &e.to_string(),
                        );
                        continue;
                    }
                };
                let tick_size = asset_opt.as_ref().map(|a| a.tick_size).unwrap_or(0.01);
                let live_mark = asset_opt
                    .as_ref()
                    .map(|a| a.mark_price)
                    .filter(|&p| p > 0.0)
                    .unwrap_or(h.mark_price);
                let is_chop = chop_pids.contains(&h.position_id);
                let is_carry = !is_chop && carry_pids.contains(&h.position_id);
                let is_tradfi = is_tradfi_holding(&h.symbol, asset_opt.as_ref(), is_chop, is_carry);
                let eff_risk = if is_chop {
                    chop_risk.as_ref().unwrap_or(&risk)
                } else if is_carry {
                    carry_risk.as_ref().unwrap_or(&risk)
                } else if is_tradfi {
                    tradfi_risk
                        .get_or_insert_with(|| RiskEngine::new(risk.limits.for_tradfi_sleeve()))
                } else {
                    &risk
                };
                let atr_opt = if is_chop || is_carry {
                    None
                } else {
                    crate::engine::resolve_signal_matched_atr_from_db_with_tradfi(
                        &self.db,
                        h.asset_id,
                        &cfg,
                        live_mark,
                        eff_risk.limits.protective_stop_default_pct,
                        is_tradfi,
                    )
                };
                let raw_held_duration_ms = ts
                    .saturating_sub(h.opened_at_ms.unwrap_or(h.created_at_ms))
                    .max(0);
                let held_duration_ms = if is_chop
                    && is_earning_chop_carry(
                        side,
                        asset_opt
                            .as_ref()
                            .map(|a| a.funding_rate_hourly)
                            .unwrap_or(0.0),
                        eff_risk.limits.chop_carry_hold_min_rate_hourly,
                    ) {
                    None
                } else {
                    Some(raw_held_duration_ms)
                };
                let already_taken_partial = is_chop
                    || is_carry
                    || is_tradfi
                    || self.partial_tp_taken_pids.lock().contains(&h.position_id);
                let eval = evaluate_1s_position_lifecycle_with_partial(
                    StopEvaluationInput {
                        side,
                        entry_price: h.entry_price,
                        mark_price: live_mark,
                        quantity: h.quantity,
                        current_stop_px: h.protective_stop_px,
                        current_tp_px: h.take_profit_px,
                        highest_price_seen: h.highest_price_seen,
                        lowest_price_seen: h.lowest_price_seen,
                        atr_opt,
                        tick_size,
                        check_tp: !is_carry,
                        held_duration_ms,
                        entry_r0: (h.entry_r0 > 0.0).then_some(h.entry_r0),
                        is_chop_regime,
                    },
                    &eff_risk.limits,
                    already_taken_partial,
                );

                let is_sl_trigger = eval.triggered
                    && eval
                        .exit_reason
                        .as_deref()
                        .is_some_and(|r| r.starts_with("PROTECTIVE_STOP"));

                if is_sl_trigger {
                    let oracle_ref = resolve_surveillance_trigger_price(
                        asset_opt.as_ref(),
                        live_mark,
                        trigger_oracle_fallback_basis_bps,
                    );
                    let active_stop = eval.new_protective_stop_px;
                    let oracle_safe = (oracle_ref - live_mark).abs() > 1e-12
                        && match side {
                            OrderSide::Long => oracle_ref > active_stop,
                            OrderSide::Short => oracle_ref < active_stop,
                        };
                    if oracle_safe {
                        let streak = {
                            let mut map = self.consecutive_adverse_basis_sl_ticks.lock();
                            let entry = map.entry(h.position_id).or_insert(0);
                            *entry = entry.saturating_add(1);
                            *entry
                        };
                        if streak < 3 {
                            let stag_eval =
                                eff_risk.evaluate_1s_position_lifecycle(&StopEvaluationInput {
                                    side,
                                    entry_price: h.entry_price,
                                    mark_price: oracle_ref,
                                    quantity: h.quantity,
                                    current_stop_px: h.protective_stop_px,
                                    current_tp_px: h.take_profit_px,
                                    highest_price_seen: h.highest_price_seen,
                                    lowest_price_seen: h.lowest_price_seen,
                                    atr_opt,
                                    tick_size,
                                    check_tp: false,
                                    held_duration_ms,
                                    entry_r0: (h.entry_r0 > 0.0).then_some(h.entry_r0),
                                    is_chop_regime,
                                });
                            if stag_eval.triggered
                                && stag_eval
                                    .exit_reason
                                    .as_deref()
                                    .is_some_and(|r| r.starts_with("STAGNATION_TIME_STOP"))
                            {
                                let exit_reason = stag_eval
                                    .exit_reason
                                    .unwrap_or_else(|| "STAGNATION_TIME_STOP".to_string());
                                let urgency = if !is_live_exchange || passive_close_rest_sec == 0 {
                                    CloseUrgency::ImmediateIoc
                                } else {
                                    CloseUrgency::PassiveFirst
                                };
                                triggered_exits.push(TriggeredExitItem {
                                    held: h.clone(),
                                    asset: asset_opt,
                                    side,
                                    exit_price: oracle_ref,
                                    exit_reason,
                                    urgency,
                                    cooldown_sec_override: None,
                                });
                            } else {
                                pos_updates.push((h.position_id, live_mark, h.protective_stop_px));
                            }
                            continue;
                        }
                    }
                    self.consecutive_adverse_basis_sl_ticks
                        .lock()
                        .remove(&h.position_id);
                } else {
                    self.consecutive_adverse_basis_sl_ticks
                        .lock()
                        .remove(&h.position_id);
                }

                if eval.triggered {
                    let exit_reason = eval
                        .exit_reason
                        .clone()
                        .unwrap_or_else(|| "PROTECTIVE_STOP_BREACH".to_string());
                    let is_stop_breach = exit_reason.starts_with("PROTECTIVE_STOP");
                    let urgency =
                        if !is_live_exchange || passive_close_rest_sec == 0 || is_stop_breach {
                            CloseUrgency::ImmediateIoc
                        } else {
                            CloseUrgency::PassiveFirst
                        };
                    triggered_exits.push(TriggeredExitItem {
                        held: h.clone(),
                        asset: asset_opt,
                        side,
                        exit_price: live_mark,
                        exit_reason,
                        urgency,
                        cooldown_sec_override: None,
                    });
                } else {
                    let missing_sl = h
                        .protective_stop_oid
                        .as_deref()
                        .map(str::trim)
                        .unwrap_or("")
                        .is_empty();
                    let missing_tp = if is_carry {
                        false
                    } else {
                        h.take_profit_oid
                            .as_deref()
                            .map(str::trim)
                            .unwrap_or("")
                            .is_empty()
                            || h.take_profit_px <= 0.0
                    };
                    let safe_for_live_mark = eval.new_protective_stop_px > 0.0
                        && live_mark.is_finite()
                        && live_mark > 0.0
                        && match side {
                            OrderSide::Long => eval.new_protective_stop_px < live_mark,
                            OrderSide::Short => eval.new_protective_stop_px > live_mark,
                        };
                    let (guarded_new_stop, guarded_ratcheted) = if safe_for_live_mark {
                        (eval.new_protective_stop_px, eval.stop_ratcheted)
                    } else {
                        (h.protective_stop_px, false)
                    };
                    let decision = resolve_stop_sync_decision(
                        h.protective_stop_px,
                        guarded_new_stop,
                        guarded_ratcheted,
                        missing_sl,
                        missing_tp,
                    );
                    pos_updates.push((h.position_id, live_mark, decision.persisted_stop_px));
                    if decision.count_ratchet {
                        report.stops_ratcheted += 1;
                    }
                    if eval.partial_tp_1r_triggered && !is_chop && !is_carry && !is_tradfi {
                        let lot = asset_opt.as_ref().map(|a| a.lot_step_size).unwrap_or(0.01);
                        let sz_dec = asset_opt.as_ref().map(|a| a.sz_decimals).unwrap_or(2);
                        if let Some((trim_qty, remaining_qty)) = compute_partial_tp_1r_quantities(
                            h.quantity,
                            live_mark,
                            lot,
                            sz_dec,
                            eff_risk.limits.partial_tp_1r_fraction,
                            eff_risk.limits.min_order_notional_usdc,
                        ) {
                            self.partial_tp_taken_pids.lock().insert(h.position_id);
                            partial_tp_items.push(PendingPartialTpItem {
                                held: h.clone(),
                                asset: asset_opt.clone(),
                                side,
                                live_mark,
                                trim_qty,
                                remaining_qty,
                                new_stop_px: decision.persisted_stop_px,
                            });
                        }
                    }

                    if decision.should_sync_tpsl {
                        if let Some(asset) = asset_opt {
                            tpsl_syncs.push(PendingTpslItem {
                                held: h.clone(),
                                asset,
                                side,
                                live_mark,
                                stop_px: decision.persisted_stop_px,
                                tp_px: eval.take_profit_px,
                                replace_sl: decision.sl_ratcheted_materially,
                                skip_tp: is_carry,
                            });
                        }
                    }
                }
            }

            // Evaluate combined pair-spread stop on surviving OPEN carry legs before committing batch updates.
            if !carry_pids.is_empty() && risk.limits.carry_pair_sl_pct > 0.0 {
                let mut skip_pids: HashSet<i64> = failed_position_ids.clone();
                for t in &triggered_exits {
                    skip_pids.insert(t.held.position_id);
                }
                for (ph, ..) in &passive_checks {
                    skip_pids.insert(ph.position_id);
                }

                let mut live_mark_snaps: Vec<CarryPairLegSnapshot> = Vec::new();
                let mut oracle_snap_by_pid: HashMap<i64, (CarryPairLegSnapshot, f64)> =
                    HashMap::new();
                let mut held_by_pid: HashMap<i64, (&HeldAssetView, f64)> = HashMap::new();

                for h in &held {
                    if !carry_pids.contains(&h.position_id)
                        || chop_pids.contains(&h.position_id)
                        || skip_pids.contains(&h.position_id)
                    {
                        continue;
                    }
                    let Ok(side) = OrderSide::parse(&h.side) else {
                        continue;
                    };
                    let asset_opt = assets_by_id.get(&h.asset_id);
                    let live_mark = asset_opt
                        .map(|a| a.mark_price)
                        .filter(|&p| p > 0.0)
                        .unwrap_or(h.mark_price);
                    let oracle_ref = resolve_surveillance_trigger_price(
                        asset_opt,
                        live_mark,
                        trigger_oracle_fallback_basis_bps,
                    );
                    let opened_at_ms = h.opened_at_ms.unwrap_or(h.created_at_ms);
                    let live_snap = CarryPairLegSnapshot {
                        position_id: h.position_id,
                        asset_id: h.asset_id,
                        side,
                        client_order_id: h.client_order_id.clone(),
                        entry_price: h.entry_price,
                        mark_price: live_mark,
                        quantity: h.quantity,
                        funding_accrued_usdc: h.funding_accrued_usdc,
                        opened_at_ms,
                    };
                    let mut oracle_snap = live_snap.clone();
                    oracle_snap.mark_price = oracle_ref;
                    live_mark_snaps.push(live_snap);
                    oracle_snap_by_pid.insert(h.position_id, (oracle_snap, live_mark));
                    held_by_pid.insert(h.position_id, (h, live_mark));
                }

                let pair_triggers =
                    evaluate_carry_pair_stops(&live_mark_snaps, risk.limits.carry_pair_sl_pct);
                let live_trigger_keys: HashSet<(i64, i64)> = pair_triggers
                    .iter()
                    .map(|t| (t.long_position_id, t.short_position_id))
                    .collect();
                self.consecutive_adverse_basis_pair_sl_ticks
                    .lock()
                    .retain(|k, _| live_trigger_keys.contains(k));

                for trigger in pair_triggers {
                    let pair_key = (trigger.long_position_id, trigger.short_position_id);
                    let oracle_safe = match (
                        oracle_snap_by_pid.get(&trigger.long_position_id),
                        oracle_snap_by_pid.get(&trigger.short_position_id),
                    ) {
                        (Some((l_orac, l_live)), Some((s_orac, s_live))) => {
                            let basis_diverged = (l_orac.mark_price - l_live).abs() > 1e-12
                                || (s_orac.mark_price - s_live).abs() > 1e-12;
                            basis_diverged
                                && evaluate_carry_pair_stops(
                                    &[l_orac.clone(), s_orac.clone()],
                                    risk.limits.carry_pair_sl_pct,
                                )
                                .is_empty()
                        }
                        _ => false,
                    };
                    if oracle_safe {
                        let streak = {
                            let mut map = self.consecutive_adverse_basis_pair_sl_ticks.lock();
                            let entry = map.entry(pair_key).or_insert(0);
                            *entry = entry.saturating_add(1);
                            *entry
                        };
                        if streak < 3 {
                            continue;
                        }
                    }
                    self.consecutive_adverse_basis_pair_sl_ticks
                        .lock()
                        .remove(&pair_key);

                    for (pid, leg_side) in [
                        (trigger.long_position_id, OrderSide::Long),
                        (trigger.short_position_id, OrderSide::Short),
                    ] {
                        if let Some(&(h, live_mark)) = held_by_pid.get(&pid) {
                            triggered_exits.push(TriggeredExitItem {
                                held: h.clone(),
                                asset: assets_by_id.get(&h.asset_id).cloned(),
                                side: leg_side,
                                exit_price: live_mark,
                                exit_reason: EXIT_REASON_CARRY_PAIR_STOP.to_string(),
                                urgency: CloseUrgency::ImmediateIoc,
                                cooldown_sec_override: None,
                            });
                        }
                    }
                }
            } else {
                self.consecutive_adverse_basis_pair_sl_ticks.lock().clear();
            }

            if !triggered_exits.is_empty() {
                let triggered_pids: HashSet<i64> =
                    triggered_exits.iter().map(|t| t.held.position_id).collect();
                pos_updates.retain(|(pid, _, _)| !triggered_pids.contains(pid));
                tpsl_syncs.retain(|t| !triggered_pids.contains(&t.held.position_id));
            }

            if !pos_updates.is_empty() {
                if let Err(e) = self
                    .db
                    .update_open_positions_mark_and_stop_batch(&pos_updates)
                {
                    report.batch_update_failed = true;
                    tracing::error!(error = %e, "update_open_positions_mark_and_stop_batch failed");
                    Self::push_tick_error(
                        &mut report,
                        "mark_stop_batch",
                        None,
                        None,
                        &e.to_string(),
                    );
                }
            }
        }

        let mut closed_in_phase_4c: HashSet<i64> = HashSet::new();

        // Phase 4B: Unlocked monitoring of pending PassiveFirst closes (`P1-Strat`)
        for (h, asset_opt, side, ref_px, pending) in passive_checks {
            let is_tradfi_exit = is_tradfi_holding(
                &h.symbol,
                asset_opt.as_ref(),
                chop_pids.contains(&h.position_id),
                carry_pids.contains(&h.position_id),
            );
            let eff_exit_risk = if is_tradfi_exit {
                tradfi_risk.get_or_insert_with(|| RiskEngine::new(risk.limits.for_tradfi_sleeve()))
            } else {
                &risk
            };
            match self.process_pending_passive_close(
                &h,
                asset_opt.as_ref(),
                side,
                ref_px,
                &pending,
                passive_close_rest_sec,
                emergency_ioc_breach_pct,
                shared_ch_state.as_ref(),
                eff_exit_risk,
                &cfg,
            ) {
                Ok(true) => {
                    closed_in_phase_4c.insert(h.position_id);
                    report.stops_triggered_closed += 1;
                }
                Ok(false) => {}
                Err(e) => {
                    report.open_holding_errors += 1;
                    failed_position_ids.insert(h.position_id);
                    Self::push_tick_error(
                        &mut report,
                        "passive_close",
                        Some(h.position_id),
                        Some(h.symbol.clone()),
                        &e.to_string(),
                    );
                }
            }
        }

        // Phase 4C: Unlocked execution of newly triggered exits (`R14-H5`, `R14-M2`, `R14-M3`, `P1-Strat`)
        for item in triggered_exits {
            if closed_in_phase_4c.contains(&item.held.position_id) {
                continue;
            }
            let is_tradfi_exit = is_tradfi_holding(
                &item.held.symbol,
                item.asset.as_ref(),
                chop_pids.contains(&item.held.position_id),
                carry_pids.contains(&item.held.position_id),
            );
            let eff_exit_risk = if is_tradfi_exit {
                tradfi_risk.get_or_insert_with(|| RiskEngine::new(risk.limits.for_tradfi_sleeve()))
            } else {
                &risk
            };
            match self.execute_exit_with_urgency_and_cooldown(
                &item.held,
                item.asset.as_ref(),
                item.side,
                item.exit_price,
                &item.exit_reason,
                item.urgency,
                shared_ch_state.as_ref(),
                item.cooldown_sec_override,
                eff_exit_risk,
                &cfg,
            ) {
                Ok(Some(_realized_pnl)) => {
                    self.unfilled_breaches.lock().remove(&item.held.position_id);
                    closed_in_phase_4c.insert(item.held.position_id);
                    report.stops_triggered_closed += 1;

                    if carry_pids.contains(&item.held.position_id)
                        && !chop_pids.contains(&item.held.position_id)
                        && item.exit_reason.starts_with("PROTECTIVE_STOP")
                    {
                        let mut candidates: Vec<(i64, OrderSide, &str, i64)> = Vec::new();
                        for h in &held {
                            if carry_pids.contains(&h.position_id)
                                && !chop_pids.contains(&h.position_id)
                                && !closed_in_phase_4c.contains(&h.position_id)
                            {
                                if let Ok(s) = OrderSide::parse(&h.side) {
                                    candidates.push((
                                        h.position_id,
                                        s,
                                        h.client_order_id.as_str(),
                                        h.opened_at_ms.unwrap_or(h.created_at_ms),
                                    ));
                                }
                            }
                        }
                        for o in &ordered_for_carry {
                            if carry_pids.contains(&o.position_id)
                                && !chop_pids.contains(&o.position_id)
                                && !closed_in_phase_4c.contains(&o.position_id)
                            {
                                if let Ok(s) = OrderSide::parse(&o.side) {
                                    candidates.push((
                                        o.position_id,
                                        s,
                                        o.client_order_id.as_str(),
                                        o.created_at_ms,
                                    ));
                                }
                            }
                        }

                        if let Some(peer_pid) = find_linked_carry_peer_position_id(
                            item.held.position_id,
                            item.side,
                            &item.held.client_order_id,
                            &candidates,
                        ) {
                            if let Some(peer_held) = held.iter().find(|h| h.position_id == peer_pid)
                            {
                                if let Ok(peer_side) = OrderSide::parse(&peer_held.side) {
                                    let peer_asset = assets_by_id.get(&peer_held.asset_id);
                                    if let Some(pending_peer) = self.passive_closes.remove(peer_pid)
                                    {
                                        if is_live_exchange {
                                            let pk = cfg.get_str("private_key", "");
                                            if let (Some(asset), Some(oid)) =
                                                (peer_asset, pending_peer.oid)
                                            {
                                                if !pk.trim().is_empty() {
                                                    let _ = self.http.cancel_orders_batch(
                                                        vec![CancelWire {
                                                            a: asset.asset_index,
                                                            o: oid,
                                                        }],
                                                        &pk,
                                                        Some(&self.db),
                                                        &cfg,
                                                    );
                                                }
                                            }
                                        }
                                    }
                                    let peer_mark = peer_asset
                                        .map(|a| a.mark_price)
                                        .filter(|&p| p > 0.0)
                                        .unwrap_or(peer_held.mark_price);
                                    match self.execute_exit_with_urgency_and_cooldown(
                                        peer_held,
                                        peer_asset,
                                        peer_side,
                                        peer_mark,
                                        EXIT_REASON_CARRY_PEER_STOPPED,
                                        CloseUrgency::ImmediateIoc,
                                        shared_ch_state.as_ref(),
                                        Some(300),
                                        &risk,
                                        &cfg,
                                    ) {
                                        Ok(Some(_)) => {
                                            self.unfilled_breaches.lock().remove(&peer_pid);
                                            closed_in_phase_4c.insert(peer_pid);
                                            report.stops_triggered_closed += 1;
                                        }
                                        Ok(None) => {}
                                        Err(e) => {
                                            report.open_holding_errors += 1;
                                            failed_position_ids.insert(peer_pid);
                                            Self::push_tick_error(
                                                &mut report,
                                                "carry_peer_close",
                                                Some(peer_pid),
                                                Some(peer_held.symbol.clone()),
                                                &e.to_string(),
                                            );
                                        }
                                    }
                                }
                            } else if let Some(peer_ord) =
                                ordered_for_carry.iter().find(|o| o.position_id == peer_pid)
                            {
                                if let Ok(peer_side) = OrderSide::parse(&peer_ord.side) {
                                    let peer_asset_opt = assets_by_id
                                        .get(&peer_ord.asset_id)
                                        .cloned()
                                        .or_else(|| {
                                            self.db
                                                .get_asset_by_id(peer_ord.asset_id)
                                                .ok()
                                                .flatten()
                                        });
                                    if let Some(ref peer_asset) = peer_asset_opt {
                                        match self.chaser.abort_working_order_with_cooldown(
                                            peer_ord,
                                            peer_asset,
                                            peer_side,
                                            is_live_exchange,
                                            risk.limits.maker_fee_bps.max(0.0),
                                            EXIT_REASON_CARRY_PEER_STOPPED,
                                            300,
                                            &cfg,
                                        ) {
                                            Ok(ChaseStepOutcome::Cancelled { .. }) => {
                                                closed_in_phase_4c.insert(peer_pid);
                                            }
                                            Ok(ChaseStepOutcome::FilledOpen {
                                                position_id,
                                                ..
                                            }) => {
                                                let promoted_opt = {
                                                    let _guard = acquire_execution_lock();
                                                    self.db.get_assets_held().ok().and_then(|v| {
                                                        v.into_iter()
                                                            .find(|h| h.position_id == position_id)
                                                    })
                                                };
                                                if let Some(promoted_held) = promoted_opt {
                                                    let close_mark = if peer_asset.mark_price > 0.0
                                                    {
                                                        peer_asset.mark_price
                                                    } else {
                                                        promoted_held.mark_price
                                                    };
                                                    match self
                                                        .execute_exit_with_urgency_and_cooldown(
                                                            &promoted_held,
                                                            Some(peer_asset),
                                                            peer_side,
                                                            close_mark,
                                                            EXIT_REASON_CARRY_PEER_STOPPED,
                                                            CloseUrgency::ImmediateIoc,
                                                            None,
                                                            Some(300),
                                                            &risk,
                                                            &cfg,
                                                        ) {
                                                        Ok(Some(_)) => {
                                                            self.unfilled_breaches
                                                                .lock()
                                                                .remove(&position_id);
                                                            closed_in_phase_4c.insert(position_id);
                                                            report.stops_triggered_closed += 1;
                                                        }
                                                        Ok(None) => {}
                                                        Err(e) => {
                                                            report.open_holding_errors += 1;
                                                            failed_position_ids.insert(position_id);
                                                            Self::push_tick_error(
                                                                &mut report,
                                                                "carry_peer_filled_open_close",
                                                                Some(position_id),
                                                                Some(promoted_held.symbol.clone()),
                                                                &e.to_string(),
                                                            );
                                                        }
                                                    }
                                                }
                                            }
                                            Ok(
                                                ChaseStepOutcome::Resting { .. }
                                                | ChaseStepOutcome::Chased { .. },
                                            ) => {}
                                            Err(e) => {
                                                report.open_holding_errors += 1;
                                                failed_position_ids.insert(peer_pid);
                                                Self::push_tick_error(
                                                    &mut report,
                                                    "carry_peer_working_cancel",
                                                    Some(peer_pid),
                                                    Some(peer_ord.symbol.clone()),
                                                    &e.to_string(),
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    report.open_holding_errors += 1;
                    failed_position_ids.insert(item.held.position_id);
                    Self::push_tick_error(
                        &mut report,
                        "triggered_exit",
                        Some(item.held.position_id),
                        Some(item.held.symbol.clone()),
                        &e.to_string(),
                    );
                }
            }
        }

        if !closed_in_phase_4c.is_empty() {
            tpsl_syncs.retain(|t| !closed_in_phase_4c.contains(&t.held.position_id));
            partial_tp_items.retain(|p| !closed_in_phase_4c.contains(&p.held.position_id));
        }

        // Phase 4C2: Unlocked execution of 1R partial profit-taking trims (`v2.2`)
        for item in partial_tp_items {
            if let Err(e) = self.execute_partial_tp_1r(&item, is_live_exchange, &risk, &cfg) {
                report.open_holding_errors += 1;
                failed_position_ids.insert(item.held.position_id);
                Self::push_tick_error(
                    &mut report,
                    "partial_tp_1r",
                    Some(item.held.position_id),
                    Some(item.held.symbol.clone()),
                    &e.to_string(),
                );
            }
        }

        // Phase 4D: Unlocked batched TP/SL synchronization (`Sec. 11`, `P0-Risk` Defect #6, `R14-H3`)
        if !tpsl_syncs.is_empty() {
            let reqs: Vec<TpslSyncRequest<'_>> = tpsl_syncs
                .iter()
                .map(|t| TpslSyncRequest {
                    position_id: t.held.position_id,
                    asset: &t.asset,
                    side: t.side,
                    quantity: t.held.quantity,
                    mark_price: t.live_mark,
                    desired_stop_px: t.stop_px,
                    desired_tp_px: t.tp_px,
                    existing_sl_oid: t.held.protective_stop_oid.as_deref(),
                    existing_tp_oid: t.held.take_profit_oid.as_deref(),
                    replace_sl: t.replace_sl,
                    replace_tp: false,
                    skip_tp: t.skip_tp,
                })
                .collect();
            let ws_open_orders = self
                .ws_cache
                .as_ref()
                .and_then(|c| c.get_fresh_open_orders())
                .filter(|s| s.metadata_complete);
            let batch_results = sync_tpsl_batch_for_positions(
                &self.http,
                &self.db,
                &reqs,
                None,
                ws_open_orders.as_ref(),
                &cfg,
            );
            for (idx, (pid, res)) in batch_results.into_iter().enumerate() {
                let sym = tpsl_syncs[idx].held.symbol.clone();
                match res {
                    Ok(rep) => {
                        if rep.sl_failed || rep.tp_failed {
                            report.tpsl_sync_errors += 1;
                            let err_joined = if rep.errors.is_empty() {
                                "TP/SL trigger leg sync failed".to_string()
                            } else {
                                rep.errors.join("; ")
                            };
                            Self::push_tick_error(
                                &mut report,
                                "tpsl_sync",
                                Some(pid),
                                Some(sym),
                                &err_joined,
                            );
                        }
                    }
                    Err(e) => {
                        report.tpsl_sync_errors += 1;
                        Self::push_tick_error(
                            &mut report,
                            "tpsl_sync",
                            Some(pid),
                            Some(sym),
                            &e.to_string(),
                        );
                    }
                }
            }
        }

        // Phase 5: Prune all tracking maps (`R14-L6`) & persist surveillance health (`R14-H3`)
        self.unfilled_breaches
            .lock()
            .retain(|pid, _| active_open_ids.contains(pid));
        self.last_confirmed_open_ms
            .lock()
            .retain(|pid, _| active_open_ids.contains(pid));
        self.consecutive_adverse_basis_sl_ticks
            .lock()
            .retain(|pid, _| active_open_ids.contains(pid));
        self.consecutive_adverse_basis_pair_sl_ticks
            .lock()
            .retain(|&(l_pid, s_pid), _| {
                active_open_ids.contains(&l_pid) && active_open_ids.contains(&s_pid)
            });
        self.partial_tp_taken_pids
            .lock()
            .retain(|pid| active_open_ids.contains(pid));
        self.passive_closes.prune_to_active(&active_open_ids);
        self.chaser.prune_scale_in_anchors(&active_open_ids);
        self.chaser.prune_tracking_maps(&active_working_ids);

        self.update_surveillance_health_and_persist(
            ts,
            &active_open_ids,
            &failed_position_ids,
            &mut report,
            &cfg,
        );

        Ok(report)
    }

    fn execute_partial_tp_1r(
        &self,
        item: &PendingPartialTpItem,
        is_live_exchange: bool,
        risk: &RiskEngine,
        cfg: &ConfigMap,
    ) -> Result<()> {
        let pid = item.held.position_id;
        let maker_fee_bps = risk.limits.maker_fee_bps.max(0.0);

        if !is_live_exchange {
            let fee_usdc = round_dp(
                item.trim_qty * item.live_mark * (maker_fee_bps / 10_000.0),
                4,
            );
            let partial_res = {
                let _guard = acquire_execution_lock();
                if let Some(pos) = self
                    .db
                    .get_position_by_id(pid)?
                    .filter(|p| p.status.eq_ignore_ascii_case("OPEN"))
                {
                    let net_pnl = self.db.record_partial_position_exit(
                        pid,
                        item.trim_qty,
                        item.remaining_qty,
                        item.live_mark,
                        fee_usdc,
                        PARTIAL_TP_1R_REASON,
                    )?;
                    let new_stop_px = if pos.protective_stop_px > 0.0 {
                        pos.protective_stop_px
                    } else {
                        item.new_stop_px
                    };
                    Some((net_pnl, new_stop_px))
                } else {
                    None
                }
            };
            if let Some((net_pnl, new_stop_px)) = partial_res {
                self.emit_partial_tp_1r_alert(
                    &item.held,
                    item.side,
                    item.live_mark,
                    item.trim_qty,
                    item.remaining_qty,
                    net_pnl,
                    fee_usdc,
                    new_stop_px,
                    cfg,
                );
            }
            return Ok(());
        }

        let pk = cfg.get_str("private_key", "");
        let Some(asset) = item.asset.as_ref() else {
            self.partial_tp_taken_pids.lock().remove(&pid);
            return Ok(());
        };
        if pk.trim().is_empty() {
            self.partial_tp_taken_pids.lock().remove(&pid);
            return Ok(());
        }
        let l2_bbo = self
            .ws_cache
            .as_ref()
            .and_then(|c| c.get_fresh_l2_bbo(&asset.coin))
            .or_else(|| self.http.fetch_l2_book(&asset.coin, cfg).ok().flatten());
        let live_szi = if item.side == OrderSide::Long {
            item.trim_qty
        } else {
            -item.trim_qty
        };
        let cloid_prefix = format!("v2-ptp1r-{pid}");
        match place_passive_reduce_only_close_order(
            &self.http,
            Some(&self.db),
            &pk,
            cfg,
            asset,
            pid,
            live_szi,
            item.live_mark,
            l2_bbo,
            maker_fee_bps,
            None,
            &cloid_prefix,
        ) {
            Ok(PassiveClosePlacement::Filled {
                fill_px,
                filled_qty,
                fee_usdc,
                ..
            }) => {
                let closed_qty = filled_qty.min(item.held.quantity);
                let new_rem = snap_to_lot(
                    (item.held.quantity - closed_qty).max(0.0),
                    asset.lot_step_size,
                    asset.sz_decimals,
                    true,
                );
                if closed_qty > 1e-9 && new_rem > 1e-9 {
                    let trim_px = round_dp(fill_px, 6);
                    let trim_fee = round_dp(fee_usdc, 4);
                    let partial_res = {
                        let _guard = acquire_execution_lock();
                        if let Some(pos) = self
                            .db
                            .get_position_by_id(pid)?
                            .filter(|p| p.status.eq_ignore_ascii_case("OPEN"))
                        {
                            let net_pnl = self.db.record_partial_position_exit(
                                pid,
                                closed_qty,
                                new_rem,
                                trim_px,
                                trim_fee,
                                PARTIAL_TP_1R_REASON,
                            )?;
                            let new_stop_px = if pos.protective_stop_px > 0.0 {
                                pos.protective_stop_px
                            } else {
                                item.new_stop_px
                            };
                            Some((net_pnl, new_stop_px))
                        } else {
                            None
                        }
                    };
                    let _ = self.chaser.ensure_exchange_tpsl_orders(
                        pid,
                        asset,
                        item.side,
                        new_rem,
                        fill_px,
                        item.held.protective_stop_px,
                        item.held.take_profit_px,
                        item.held.protective_stop_oid.as_deref(),
                        item.held.take_profit_oid.as_deref(),
                        true,
                        true,
                        None,
                        cfg,
                    );
                    if let Some((net_pnl, new_stop_px)) = partial_res {
                        self.emit_partial_tp_1r_alert(
                            &item.held,
                            item.side,
                            trim_px,
                            closed_qty,
                            new_rem,
                            net_pnl,
                            trim_fee,
                            new_stop_px,
                            cfg,
                        );
                    }
                }
                Ok(())
            }
            Ok(PassiveClosePlacement::Resting {
                oid,
                eoid,
                cloid,
                limit_px,
            }) => {
                self.passive_closes.insert(PendingPassiveClose {
                    position_id: pid,
                    asset_id: asset.id,
                    oid,
                    eoid,
                    cloid,
                    limit_px,
                    initial_limit_px: limit_px,
                    initial_qty: item.trim_qty,
                    last_open_abs_qty: item.held.quantity,
                    placed_at_ms: now_ms(),
                    exit_reason: PARTIAL_TP_1R_REASON.to_string(),
                    is_tp: true,
                    is_partial_reduce: true,
                    min_limit_px_floor_or_cap: None,
                    cooldown_sec_override: Some(0),
                    reprice_count: 0,
                });
                Ok(())
            }
            Ok(PassiveClosePlacement::Rejected(reason)) => {
                tracing::debug!(
                    position_id = pid,
                    symbol = %item.held.symbol,
                    reason = %reason,
                    "Passive 1R partial TP placement rejected; clearing latch for retry"
                );
                self.partial_tp_taken_pids.lock().remove(&pid);
                Ok(())
            }
            Err(err) => {
                self.partial_tp_taken_pids.lock().remove(&pid);
                Err(err)
            }
        }
    }

    fn push_tick_error(
        report: &mut PriorityTickReport,
        scope: &str,
        position_id: Option<i64>,
        symbol: Option<String>,
        error: &str,
    ) {
        if report.errors.len() < MAX_TICK_ERROR_ITEMS {
            report.errors.push(PriorityTickErrorItem {
                scope: scope.to_string(),
                position_id,
                symbol,
                error: error.chars().take(240).collect(),
            });
        }
    }

    fn update_surveillance_health_and_persist(
        &self,
        ts: i64,
        active_open_ids: &HashSet<i64>,
        failed_position_ids: &HashSet<i64>,
        report: &mut PriorityTickReport,
        cfg: &ConfigMap,
    ) {
        let total_errs = report.working_order_errors
            + report.open_holding_errors
            + report.tpsl_sync_errors
            + usize::from(report.batch_update_failed);
        report.degraded = total_errs > 0;

        let threshold = cfg
            .get_i64("priority_unmonitored_alert_ticks", 10)
            .clamp(3, 300) as u32;
        let cooldown_ms = cfg
            .get_i64("chase_reject_cooldown_sec", 300)
            .clamp(30, 3600)
            * 1000;

        let unfilled_symbols: Vec<String> = {
            let guard = self.unfilled_breaches.lock();
            let mut syms: Vec<String> = guard.values().map(|v| v.symbol.clone()).collect();
            syms.sort();
            syms.dedup();
            syms
        };
        let mut failed_symbols: Vec<String> = report
            .errors
            .iter()
            .filter_map(|e| e.symbol.clone())
            .collect();
        failed_symbols.sort();
        failed_symbols.dedup();

        let (
            streak,
            active_unmonitored,
            emit_unmonitored,
            emit_recovered,
            should_persist,
            status_str,
        ) = {
            let mut hs = self.health_state.lock();
            hs.per_position_error_streaks
                .retain(|pid, _| active_open_ids.contains(pid));
            for &pid in active_open_ids {
                if failed_position_ids.contains(&pid) {
                    let entry = hs.per_position_error_streaks.entry(pid).or_insert(0);
                    *entry = entry.saturating_add(1);
                } else {
                    hs.per_position_error_streaks.remove(&pid);
                }
            }
            if report.degraded {
                hs.consecutive_error_ticks = hs.consecutive_error_ticks.saturating_add(1);
            } else {
                hs.consecutive_error_ticks = 0;
            }
            let max_pos_streak = hs
                .per_position_error_streaks
                .values()
                .copied()
                .max()
                .unwrap_or(0);
            let breached_threshold =
                hs.consecutive_error_ticks >= threshold || max_pos_streak >= threshold;
            let prev_active = hs.unmonitored_alert_active;

            let mut emit_unmonitored = false;
            let mut emit_recovered = false;
            if breached_threshold {
                hs.unmonitored_alert_active = true;
                if !prev_active || ts.saturating_sub(hs.last_alert_emitted_ms) >= cooldown_ms {
                    hs.last_alert_emitted_ms = ts;
                    emit_unmonitored = true;
                }
            } else if !report.degraded && prev_active {
                hs.unmonitored_alert_active = false;
                emit_recovered = true;
            }

            let status = if hs.unmonitored_alert_active {
                "CRITICAL".to_string()
            } else if report.degraded || !unfilled_symbols.is_empty() {
                "DEGRADED".to_string()
            } else {
                "HEALTHY".to_string()
            };

            let state_changed = status != hs.last_persisted_status
                || unfilled_symbols != hs.last_persisted_breaches;
            let heartbeat_due =
                ts.saturating_sub(hs.last_persisted_ms) >= HEALTH_PERSIST_HEARTBEAT_MS;
            let persist = state_changed || heartbeat_due;
            if persist {
                hs.last_persisted_status = status.clone();
                hs.last_persisted_breaches = unfilled_symbols.clone();
                hs.last_persisted_ms = ts;
            }
            (
                hs.consecutive_error_ticks,
                hs.unmonitored_alert_active,
                emit_unmonitored,
                emit_recovered,
                persist,
                status,
            )
        };

        report.consecutive_degraded_ticks = streak;

        if emit_unmonitored {
            let alert = PriorityMonitorAlert {
                recovered: false,
                severity: "CRITICAL".to_string(),
                consecutive_error_ticks: streak,
                error_count: total_errs,
                failed_symbols: failed_symbols.clone(),
                detail: format!("1s surveillance degraded for {streak} consecutive ticks"),
                timestamp_ms: ts,
                ctx: Some(AlertContext::from_config(cfg)),
            };
            let html = format_priority_monitor_alert_html(&alert);
            let payload = json!({
                "consecutive_error_ticks": streak,
                "error_count": total_errs,
                "failed_symbols": failed_symbols,
                "timestamp_ms": ts,
            });
            self.enqueue_non_blocking_alert(
                "PRIORITY_MONITOR_UNMONITORED",
                "CRITICAL",
                &html,
                Some(&payload),
            );
            let _ = self.db.log_telemetry(
                "ERROR",
                "execution.priority_monitor",
                &format!("PriorityMonitor degraded for {streak} consecutive ticks"),
                Some(payload),
            );
        } else if emit_recovered {
            let alert = PriorityMonitorAlert {
                recovered: true,
                severity: "INFO".to_string(),
                consecutive_error_ticks: 0,
                error_count: 0,
                failed_symbols: Vec::new(),
                detail: "1s surveillance loop returned to HEALTHY state.".to_string(),
                timestamp_ms: ts,
                ctx: Some(AlertContext::from_config(cfg)),
            };
            let html = format_priority_monitor_alert_html(&alert);
            let payload = serde_json::to_value(&alert).ok();
            self.enqueue_non_blocking_alert(
                "PRIORITY_MONITOR_RECOVERED",
                "INFO",
                &html,
                payload.as_ref(),
            );
        }

        if should_persist {
            let health_snap = PriorityMonitorHealth {
                last_tick_at_ms: ts,
                consecutive_error_ticks: streak,
                last_tick_error_count: total_errs,
                failed_symbols,
                unfilled_stop_breach_symbols: unfilled_symbols,
                unmonitored_alert_active: active_unmonitored,
                is_stale: false,
                status: status_str,
            };
            if let Ok(json_str) = serde_json::to_string(&health_snap) {
                let _ = self.db.set_config_value(
                    "priority_monitor_health_json",
                    &json_str,
                    Some("Cached 1s PriorityMonitor surveillance health snapshot JSON"),
                );
            }
        }

        if !report.degraded && !active_unmonitored {
            self.db.record_live_priority_tick_ms(ts);
        }
    }

    fn cancel_holding_tpsl_triggers(
        &self,
        held: &HeldAssetView,
        asset: &ExchangeAsset,
        pk: &str,
        cfg: &ConfigMap,
    ) {
        let mut cancels = Vec::new();
        if let Some(oid) = parse_hl_oid(held.protective_stop_oid.as_deref()) {
            cancels.push(CancelWire {
                a: asset.asset_index,
                o: oid,
            });
        }
        if let Some(oid) = parse_hl_oid(held.take_profit_oid.as_deref()) {
            cancels.push(CancelWire {
                a: asset.asset_index,
                o: oid,
            });
        }
        if !cancels.is_empty() {
            let _ = self
                .http
                .cancel_orders_batch(cancels, pk, Some(&self.db), cfg);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn process_pending_passive_close(
        &self,
        held: &HeldAssetView,
        asset_opt: Option<&ExchangeAsset>,
        side: OrderSide,
        surveillance_ref_px: f64,
        pending: &PendingPassiveClose,
        passive_close_rest_sec: i64,
        emergency_ioc_breach_pct: f64,
        shared_ch_state: Option<&Value>,
        risk: &RiskEngine,
        cfg: &ConfigMap,
    ) -> Result<bool> {
        let wallet = cfg.get_str("wallet_address", "");
        let pk = cfg.get_str("private_key", "");
        let ch_state = if let Some(s) = shared_ch_state {
            s.clone()
        } else if let Some(ws_ch) = self
            .ws_cache
            .as_ref()
            .and_then(|c| c.get_fresh_clearinghouse_state())
        {
            ws_ch
        } else {
            match self.http.fetch_clearinghouse_state(&wallet, cfg) {
                Ok(s) => s,
                Err(_) => return Ok(false),
            }
        };

        let live_szi = Self::extract_coin_szi(&ch_state, &held.coin);
        let lot = asset_opt.map(|a| a.lot_step_size).unwrap_or(0.01).max(1e-8);
        let sz_dec = asset_opt.map(|a| a.sz_decimals).unwrap_or(2);
        let maker_fee_bps = risk.limits.maker_fee_bps;

        // 1. Resting passive maker order completely flattened exchange position!
        if live_szi.abs() <= 1e-9 || live_szi.abs() <= lot * 0.5 {
            self.passive_closes.remove(held.position_id);
            if let Some(asset) = asset_opt {
                self.cancel_holding_tpsl_triggers(held, asset, &pk, cfg);
            }
            let (eff_exit_price, fees_paid_usdc, live_close_oid) = self
                .resolve_exchange_flat_fill_details(
                    held,
                    side,
                    pending.limit_px,
                    maker_fee_bps,
                    cfg,
                );
            return self
                .commit_closed_position_with_cooldown(
                    held,
                    side,
                    eff_exit_price,
                    fees_paid_usdc,
                    &pending.exit_reason,
                    live_close_oid.as_deref(),
                    pending.cooldown_sec_override,
                    risk,
                    cfg,
                )
                .map(|opt| opt.is_some());
        }

        // 2. Partial (or full-slice of partial_reduce) maker fill -> persist immediately & re-sync SL/TP (`R14-M3`, `R14-W2`)
        let live_abs = live_szi.abs();
        let base_open_qty = if pending.last_open_abs_qty > 1e-9 {
            pending.last_open_abs_qty
        } else if !pending.is_partial_reduce {
            pending.initial_qty
        } else {
            held.quantity
        };
        if live_abs + lot * 0.5 < base_open_qty {
            let raw_delta = (base_open_qty - live_abs).max(0.0);
            let closed_qty = if pending.is_partial_reduce {
                raw_delta.min(pending.initial_qty)
            } else {
                raw_delta
            };
            if closed_qty > 1e-9 {
                let (fill_px, partial_fee, _eoid) = self.resolve_recent_closing_fill_slice(
                    &held.coin,
                    side,
                    pending.placed_at_ms.saturating_sub(5_000),
                    closed_qty,
                    pending.limit_px,
                    maker_fee_bps,
                    cfg,
                );
                let rem_target = (pending.initial_qty - closed_qty).max(0.0);
                let target_done =
                    pending.is_partial_reduce && (rem_target <= lot * 0.5 || rem_target <= 1e-9);
                let partial_res = {
                    let _guard = acquire_execution_lock();
                    let out = if let Some(pos) = self
                        .db
                        .get_position_by_id(held.position_id)?
                        .filter(|p| p.status.eq_ignore_ascii_case("OPEN"))
                    {
                        self.db
                            .record_partial_position_exit(
                                held.position_id,
                                closed_qty,
                                live_abs,
                                fill_px,
                                partial_fee,
                                &pending.exit_reason,
                            )
                            .ok()
                            .map(|net_pnl| {
                                let stop_px = if pos.protective_stop_px > 0.0 {
                                    pos.protective_stop_px
                                } else {
                                    held.protective_stop_px
                                };
                                (net_pnl, stop_px)
                            })
                    } else {
                        None
                    };
                    if target_done {
                        let cd_sec = pending.cooldown_sec_override.unwrap_or(120);
                        if cd_sec > 0 {
                            let _ = self.db.insert_asset_cooldown(
                                held.asset_id,
                                "PARTIAL_REDUCE_GUARD",
                                &format!(
                                    "Passive maker partial reduce cooldown guard for position #{}",
                                    held.position_id
                                ),
                                cd_sec,
                            );
                        }
                    }
                    out
                };
                if let Some((net_pnl, new_stop_px)) = partial_res {
                    if pending.exit_reason == PARTIAL_TP_1R_REASON {
                        self.emit_partial_tp_1r_alert(
                            held,
                            side,
                            fill_px,
                            closed_qty,
                            live_abs,
                            net_pnl,
                            partial_fee,
                            new_stop_px,
                            cfg,
                        );
                    }
                }
                if let Some(asset) = asset_opt {
                    let _ = self.chaser.ensure_exchange_tpsl_orders(
                        held.position_id,
                        asset,
                        side,
                        live_abs,
                        fill_px,
                        held.protective_stop_px,
                        held.take_profit_px,
                        held.protective_stop_oid.as_deref(),
                        held.take_profit_oid.as_deref(),
                        true,
                        true,
                        None,
                        cfg,
                    );
                }
                if target_done {
                    if let (Some(asset), Some(oid)) = (asset_opt, pending.oid) {
                        let _ = self.http.cancel_orders_batch(
                            vec![CancelWire {
                                a: asset.asset_index,
                                o: oid,
                            }],
                            &pk,
                            Some(&self.db),
                            cfg,
                        );
                    }
                    self.passive_closes.remove(held.position_id);
                    return Ok(false);
                }
                self.passive_closes
                    .record_partial_fill(held.position_id, rem_target, live_abs);
            }
        }

        // 3. Urgent protective-stop breach override: immediately cancel resting passive order & IOC flatten!
        let elapsed_ms = now_ms().saturating_sub(pending.placed_at_ms);
        let stop_breached = held.protective_stop_px > 0.0
            && ((held.protective_stop_px - surveillance_ref_px) * side.sign()) >= 0.0;
        let emergency_gap = !pending.is_tp
            && held.protective_stop_px > 0.0
            && (((held.protective_stop_px - surveillance_ref_px) * side.sign())
                / held.protective_stop_px)
                > emergency_ioc_breach_pct;

        if stop_breached || emergency_gap {
            let pending_cur = self
                .passive_closes
                .remove(held.position_id)
                .unwrap_or_else(|| pending.clone());
            if let (Some(asset), Some(oid)) = (asset_opt, pending_cur.oid) {
                let _ = self.http.cancel_orders_batch(
                    vec![CancelWire {
                        a: asset.asset_index,
                        o: oid,
                    }],
                    &pk,
                    Some(&self.db),
                    cfg,
                );
            }
            let fresh_ch = self
                .ws_cache
                .as_ref()
                .and_then(|c| c.get_fresh_clearinghouse_state())
                .or_else(|| self.http.fetch_clearinghouse_state(&wallet, cfg).ok())
                .unwrap_or(ch_state);
            let stop_reason = if side == OrderSide::Long {
                "PROTECTIVE_STOP_LONG"
            } else {
                "PROTECTIVE_STOP_SHORT"
            };
            return self
                .execute_exit_with_urgency_and_cooldown(
                    held,
                    asset_opt,
                    side,
                    surveillance_ref_px,
                    stop_reason,
                    CloseUrgency::ImmediateIoc,
                    Some(&fresh_ch),
                    None,
                    risk,
                    cfg,
                )
                .map(|opt| opt.is_some());
        }

        // 4. Within rest window -> reprice passive ALO order if BBO drifted moderately (`R14-W2`)
        if elapsed_ms < passive_close_rest_sec * 1000 {
            if let Some(asset) = asset_opt {
                let pending_cur = self
                    .passive_closes
                    .get(held.position_id)
                    .unwrap_or_else(|| pending.clone());
                let l2_bbo = self
                    .ws_cache
                    .as_ref()
                    .and_then(|c| c.get_fresh_l2_bbo(&asset.coin))
                    .or_else(|| self.http.fetch_l2_book(&asset.coin, cfg).ok().flatten());
                let max_drift_bps = cfg
                    .get_f64("max_alo_chase_drift_bps", 35.0)
                    .clamp(1.0, 500.0);
                if let Ok(Some(reprice_res)) = reprice_passive_reduce_only_close_order(
                    &self.http,
                    Some(&self.db),
                    &pk,
                    cfg,
                    asset,
                    &pending_cur,
                    side == OrderSide::Short,
                    surveillance_ref_px,
                    l2_bbo,
                    maker_fee_bps,
                    max_drift_bps,
                ) {
                    match reprice_res {
                        PassiveClosePlacement::Resting {
                            oid,
                            eoid,
                            cloid,
                            limit_px,
                        } => {
                            self.passive_closes.update_reprice(
                                held.position_id,
                                oid,
                                eoid,
                                cloid,
                                limit_px,
                            );
                        }
                        PassiveClosePlacement::Filled {
                            fill_px,
                            filled_qty,
                            fee_usdc,
                            eoid,
                        } => {
                            let cur_open_abs = if pending_cur.last_open_abs_qty > 1e-9 {
                                pending_cur.last_open_abs_qty
                            } else {
                                live_abs
                            };
                            let new_open_abs = snap_to_lot(
                                (cur_open_abs - filled_qty).max(0.0),
                                lot,
                                sz_dec,
                                true,
                            );
                            if new_open_abs <= lot * 0.5 || new_open_abs <= 1e-9 {
                                self.passive_closes.remove(held.position_id);
                                self.cancel_holding_tpsl_triggers(held, asset, &pk, cfg);
                                return self
                                    .commit_closed_position_with_cooldown(
                                        held,
                                        side,
                                        fill_px,
                                        round_dp(fee_usdc, 4),
                                        &pending_cur.exit_reason,
                                        eoid.as_deref(),
                                        pending_cur.cooldown_sec_override,
                                        risk,
                                        cfg,
                                    )
                                    .map(|opt| opt.is_some());
                            }
                            let rem_target = (pending_cur.initial_qty - filled_qty).max(0.0);
                            let target_done = pending_cur.is_partial_reduce
                                && (rem_target <= lot * 0.5 || rem_target <= 1e-9);
                            let trim_fee = round_dp(fee_usdc, 4);
                            let partial_res = {
                                let _guard = acquire_execution_lock();
                                let out = if let Some(pos) = self
                                    .db
                                    .get_position_by_id(held.position_id)?
                                    .filter(|p| p.status.eq_ignore_ascii_case("OPEN"))
                                {
                                    self.db
                                        .record_partial_position_exit(
                                            held.position_id,
                                            filled_qty,
                                            new_open_abs,
                                            fill_px,
                                            trim_fee,
                                            &pending_cur.exit_reason,
                                        )
                                        .ok()
                                        .map(|net_pnl| {
                                            let stop_px = if pos.protective_stop_px > 0.0 {
                                                pos.protective_stop_px
                                            } else {
                                                held.protective_stop_px
                                            };
                                            (net_pnl, stop_px)
                                        })
                                } else {
                                    None
                                };
                                if target_done {
                                    let cd_sec = pending_cur.cooldown_sec_override.unwrap_or(120);
                                    if cd_sec > 0 {
                                        let _ = self.db.insert_asset_cooldown(
                                            held.asset_id,
                                            "PARTIAL_REDUCE_GUARD",
                                            &format!(
                                                "Passive maker partial reduce cooldown guard for position #{}",
                                                held.position_id
                                            ),
                                            cd_sec,
                                        );
                                    }
                                }
                                out
                            };
                            if let Some((net_pnl, new_stop_px)) = partial_res {
                                if pending_cur.exit_reason == PARTIAL_TP_1R_REASON {
                                    self.emit_partial_tp_1r_alert(
                                        held,
                                        side,
                                        fill_px,
                                        filled_qty,
                                        new_open_abs,
                                        net_pnl,
                                        trim_fee,
                                        new_stop_px,
                                        cfg,
                                    );
                                }
                            }
                            let _ = self.chaser.ensure_exchange_tpsl_orders(
                                held.position_id,
                                asset,
                                side,
                                new_open_abs,
                                fill_px,
                                held.protective_stop_px,
                                held.take_profit_px,
                                held.protective_stop_oid.as_deref(),
                                held.take_profit_oid.as_deref(),
                                true,
                                true,
                                None,
                                cfg,
                            );
                            if target_done {
                                self.passive_closes.remove(held.position_id);
                            } else {
                                self.passive_closes.record_partial_fill(
                                    held.position_id,
                                    rem_target,
                                    new_open_abs,
                                );
                            }
                        }
                        PassiveClosePlacement::Rejected(_) => {}
                    }
                }
            }
            return Ok(false);
        }

        // 5. Timeout reached (`elapsed_ms >= passive_close_rest_sec * 1000`): cancel passive ALO & escalate to IOC!
        let pending_cur = self
            .passive_closes
            .remove(held.position_id)
            .unwrap_or_else(|| pending.clone());
        if let (Some(asset), Some(oid)) = (asset_opt, pending_cur.oid) {
            let _ = self.http.cancel_orders_batch(
                vec![CancelWire {
                    a: asset.asset_index,
                    o: oid,
                }],
                &pk,
                Some(&self.db),
                cfg,
            );
        }

        let fresh_ch = self
            .ws_cache
            .as_ref()
            .and_then(|c| c.get_fresh_clearinghouse_state())
            .or_else(|| self.http.fetch_clearinghouse_state(&wallet, cfg).ok())
            .unwrap_or(ch_state);
        let fresh_szi = Self::extract_coin_szi(&fresh_ch, &held.coin);
        let fresh_abs = fresh_szi.abs();

        if fresh_abs <= 1e-9 || fresh_abs <= lot * 0.5 {
            if let Some(asset) = asset_opt {
                self.cancel_holding_tpsl_triggers(held, asset, &pk, cfg);
            }
            let (eff_exit_price, fees_paid_usdc, live_close_oid) = self
                .resolve_exchange_flat_fill_details(
                    held,
                    side,
                    pending_cur.limit_px,
                    maker_fee_bps,
                    cfg,
                );
            return self
                .commit_closed_position_with_cooldown(
                    held,
                    side,
                    eff_exit_price,
                    fees_paid_usdc,
                    &pending_cur.exit_reason,
                    live_close_oid.as_deref(),
                    pending_cur.cooldown_sec_override,
                    risk,
                    cfg,
                )
                .map(|opt| opt.is_some());
        }

        if pending_cur.is_partial_reduce {
            let base_open = if pending_cur.last_open_abs_qty > 1e-9 {
                pending_cur.last_open_abs_qty
            } else {
                held.quantity
            };
            let maker_delta = (base_open - fresh_abs)
                .max(0.0)
                .min(pending_cur.initial_qty);
            let mut total_trimmed = 0.0_f64;
            let mut total_pnl = 0.0_f64;
            let mut total_fee = 0.0_f64;
            let mut last_fill_px = pending_cur.limit_px;
            let mut last_rem_qty = fresh_abs;
            let mut last_stop_px = held.protective_stop_px;

            if maker_delta > lot * 0.5 {
                let (m_px, m_fee, _) = self.resolve_recent_closing_fill_slice(
                    &held.coin,
                    side,
                    pending_cur.placed_at_ms.saturating_sub(5_000),
                    maker_delta,
                    pending_cur.limit_px,
                    maker_fee_bps,
                    cfg,
                );
                let _guard = acquire_execution_lock();
                if let Some(pos) = self
                    .db
                    .get_position_by_id(held.position_id)?
                    .filter(|p| p.status.eq_ignore_ascii_case("OPEN"))
                {
                    if let Ok(net_pnl) = self.db.record_partial_position_exit(
                        held.position_id,
                        maker_delta,
                        fresh_abs,
                        m_px,
                        m_fee,
                        &pending_cur.exit_reason,
                    ) {
                        total_trimmed += maker_delta;
                        total_pnl += net_pnl;
                        total_fee += m_fee;
                        last_fill_px = m_px;
                        last_rem_qty = fresh_abs;
                        if pos.protective_stop_px > 0.0 {
                            last_stop_px = pos.protective_stop_px;
                        }
                    }
                }
            }
            let rem_reduce = snap_to_lot(
                (pending_cur.initial_qty - maker_delta).max(0.0),
                lot,
                sz_dec,
                true,
            );
            if rem_reduce <= lot * 0.5 || rem_reduce <= 1e-9 {
                let cd_sec = pending_cur.cooldown_sec_override.unwrap_or(120);
                if cd_sec > 0 {
                    let _guard = acquire_execution_lock();
                    let _ = self.db.insert_asset_cooldown(
                        held.asset_id,
                        "PARTIAL_REDUCE_GUARD",
                        &format!(
                            "Passive maker partial reduce cooldown guard for position #{}",
                            held.position_id
                        ),
                        cd_sec,
                    );
                }
                if let Some(asset) = asset_opt {
                    let _ = self.chaser.ensure_exchange_tpsl_orders(
                        held.position_id,
                        asset,
                        side,
                        fresh_abs,
                        pending_cur.limit_px,
                        held.protective_stop_px,
                        held.take_profit_px,
                        held.protective_stop_oid.as_deref(),
                        held.take_profit_oid.as_deref(),
                        true,
                        true,
                        None,
                        cfg,
                    );
                }
                if total_trimmed > 1e-9 && pending_cur.exit_reason == PARTIAL_TP_1R_REASON {
                    self.emit_partial_tp_1r_alert(
                        held,
                        side,
                        last_fill_px,
                        total_trimmed,
                        last_rem_qty,
                        total_pnl,
                        total_fee,
                        last_stop_px,
                        cfg,
                    );
                }
                return Ok(false);
            }

            if let Some(asset) = asset_opt {
                let l2_bbo = self
                    .ws_cache
                    .as_ref()
                    .and_then(|c| c.get_fresh_l2_bbo(&asset.coin))
                    .or_else(|| self.http.fetch_l2_book(&asset.coin, cfg).ok().flatten());
                let open_orders_snap = self
                    .ws_cache
                    .as_ref()
                    .and_then(|c| c.get_fresh_open_orders())
                    .filter(|s| s.metadata_complete)
                    .or_else(|| self.http.fetch_open_orders_with_metadata(&wallet, cfg).ok());
                let cloid_prefix = format!("v2-reduce-ioc-{}", held.position_id);
                let live_reduce_szi = if side == OrderSide::Long {
                    rem_reduce.min(fresh_abs)
                } else {
                    -rem_reduce.min(fresh_abs)
                };
                if let Ok(res) = submit_reduce_only_close_ladder(
                    &self.http,
                    Some(&self.db),
                    &pk,
                    cfg,
                    &ReduceOnlyCloseLadderRequest {
                        asset,
                        position_id: Some(held.position_id),
                        live_szi: live_reduce_szi,
                        pre_close_position_abs_qty: Some(fresh_abs),
                        reference_mark_px: surveillance_ref_px,
                        l2_bbo,
                        taker_fee_bps: risk.limits.taker_fee_bps,
                        cloid_prefix: &cloid_prefix,
                        max_slippage_pct: None,
                        allow_passive_fallback: false,
                        existing_open_orders: open_orders_snap.as_ref(),
                    },
                ) {
                    if res.filled_qty > 1e-9 {
                        let exit_px = res
                            .vwap_fill_price
                            .filter(|&p| p.is_finite() && p > 0.0)
                            .unwrap_or(surveillance_ref_px);
                        let post_abs = snap_to_lot(
                            (fresh_abs - res.filled_qty).max(0.0),
                            asset.lot_step_size,
                            asset.sz_decimals,
                            true,
                        );
                        if post_abs <= 1e-9 {
                            if total_trimmed > 1e-9
                                && pending_cur.exit_reason == PARTIAL_TP_1R_REASON
                            {
                                self.emit_partial_tp_1r_alert(
                                    held,
                                    side,
                                    last_fill_px,
                                    total_trimmed,
                                    last_rem_qty,
                                    total_pnl,
                                    total_fee,
                                    last_stop_px,
                                    cfg,
                                );
                            }
                            self.cancel_holding_tpsl_triggers(held, asset, &pk, cfg);
                            return self
                                .commit_closed_position_with_cooldown(
                                    held,
                                    side,
                                    round_dp(exit_px, 6),
                                    round_dp(res.total_fee_usdc, 4),
                                    &pending_cur.exit_reason,
                                    res.last_fill_eoid.as_deref(),
                                    pending_cur.cooldown_sec_override,
                                    risk,
                                    cfg,
                                )
                                .map(|opt| opt.is_some());
                        }
                        {
                            let ioc_trimmed = res.filled_qty.min(fresh_abs);
                            let ioc_px = round_dp(exit_px, 6);
                            let ioc_fee = round_dp(res.total_fee_usdc, 4);
                            let _guard = acquire_execution_lock();
                            if let Some(pos) = self
                                .db
                                .get_position_by_id(held.position_id)?
                                .filter(|p| p.status.eq_ignore_ascii_case("OPEN"))
                            {
                                if let Ok(net_pnl) = self.db.record_partial_position_exit(
                                    held.position_id,
                                    ioc_trimmed,
                                    post_abs,
                                    ioc_px,
                                    ioc_fee,
                                    &pending_cur.exit_reason,
                                ) {
                                    total_trimmed += ioc_trimmed;
                                    total_pnl += net_pnl;
                                    total_fee += ioc_fee;
                                    last_fill_px = ioc_px;
                                    last_rem_qty = post_abs;
                                    if pos.protective_stop_px > 0.0 {
                                        last_stop_px = pos.protective_stop_px;
                                    }
                                }
                            }
                            let cd_sec = pending_cur.cooldown_sec_override.unwrap_or(120);
                            if cd_sec > 0 {
                                let _ = self.db.insert_asset_cooldown(
                                    held.asset_id,
                                    "PARTIAL_REDUCE_GUARD",
                                    &format!(
                                        "Timeout IOC partial reduce cooldown guard for position #{}",
                                        held.position_id
                                    ),
                                    cd_sec,
                                );
                            }
                        }
                        let _ = self.chaser.ensure_exchange_tpsl_orders_with_snapshot(
                            held.position_id,
                            asset,
                            side,
                            post_abs,
                            round_dp(exit_px, 6),
                            held.protective_stop_px,
                            held.take_profit_px,
                            held.protective_stop_oid.as_deref(),
                            held.take_profit_oid.as_deref(),
                            true,
                            true,
                            None,
                            cfg,
                        );
                    }
                }
            }
            if total_trimmed > 1e-9 && pending_cur.exit_reason == PARTIAL_TP_1R_REASON {
                self.emit_partial_tp_1r_alert(
                    held,
                    side,
                    last_fill_px,
                    total_trimmed,
                    last_rem_qty,
                    total_pnl,
                    total_fee,
                    last_stop_px,
                    cfg,
                );
            }
            return Ok(false);
        }

        self.execute_exit_with_urgency_and_cooldown(
            held,
            asset_opt,
            side,
            surveillance_ref_px,
            &pending_cur.exit_reason,
            CloseUrgency::ImmediateIoc,
            Some(&fresh_ch),
            pending_cur.cooldown_sec_override,
            risk,
            cfg,
        )
        .map(|opt| opt.is_some())
    }

    fn extract_coin_szi(ch_state: &Value, coin: &str) -> f64 {
        let Some(arr) = ch_state.get("assetPositions").and_then(Value::as_array) else {
            return 0.0;
        };
        for item in arr {
            let p = item.get("position").unwrap_or(item);
            let c = p.get("coin").and_then(Value::as_str).unwrap_or("").trim();
            if c.eq_ignore_ascii_case(coin) {
                return parse_hl_f64(p.get("szi"));
            }
        }
        0.0
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_recent_closing_fill_slice(
        &self,
        coin: &str,
        side: OrderSide,
        lookup_start_ms: i64,
        expected_qty: f64,
        fallback_exit_px: f64,
        fallback_fee_bps: f64,
        cfg: &ConfigMap,
    ) -> (f64, f64, Option<String>) {
        let wallet = cfg.get_str("wallet_address", "");
        if !wallet.trim().is_empty() {
            let fills_res = self
                .http
                .fetch_user_fills_by_time(&wallet, lookup_start_ms.max(0), None, true, cfg)
                .or_else(|_| self.http.fetch_user_fills(&wallet, cfg));
            if let Ok(fills) = fills_res {
                let mut matching: Vec<(i64, f64, f64, f64, Option<u64>)> = Vec::new();
                for f in &fills {
                    let fc = f.get("coin").and_then(Value::as_str).unwrap_or("").trim();
                    if !fc.eq_ignore_ascii_case(coin) {
                        continue;
                    }
                    let ft = parse_hl_i64_opt(f.get("time")).unwrap_or(0);
                    if ft < lookup_start_ms {
                        continue;
                    }
                    let dir = f.get("dir").and_then(Value::as_str).unwrap_or("").trim();
                    let f_side = f
                        .get("side")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_ascii_uppercase();
                    let cpnl = parse_hl_f64(f.get("closedPnl"));
                    let dir_matches = match side {
                        OrderSide::Long => {
                            dir.starts_with("Close Long")
                                || dir.starts_with("Long >")
                                || ((f_side == "A" || f_side == "SELL") && cpnl.abs() > 1e-9)
                                || (f_side.is_empty()
                                    && (cpnl.abs() > 1e-9
                                        || dir.starts_with("Close")
                                        || dir.contains('>')))
                        }
                        OrderSide::Short => {
                            dir.starts_with("Close Short")
                                || dir.starts_with("Short >")
                                || ((f_side == "B" || f_side == "BUY") && cpnl.abs() > 1e-9)
                                || (f_side.is_empty()
                                    && (cpnl.abs() > 1e-9
                                        || dir.starts_with("Close")
                                        || dir.contains('>')))
                        }
                    };
                    if !dir_matches {
                        continue;
                    }
                    let px = parse_hl_f64(f.get("px"));
                    let sz = parse_hl_f64(f.get("sz"));
                    let fee = parse_hl_f64(f.get("fee"));
                    if px > 0.0 && sz > 0.0 {
                        let oid = parse_hl_u64_opt(f.get("oid"));
                        matching.push((ft, px, sz, fee, oid));
                    }
                }
                matching.sort_by_key(|a| std::cmp::Reverse(a.0));
                let mut sz_sum = 0.0_f64;
                let mut ntl_sum = 0.0_f64;
                let mut fee_sum = 0.0_f64;
                let mut last_oid: Option<u64> = None;
                let mut prev_ts: Option<i64> = None;
                for (ft, px, sz, fee, oid) in matching {
                    if let Some(pts) = prev_ts {
                        if pts.saturating_sub(ft) > EXCHANGE_FLAT_SLICE_MAX_GAP_MS {
                            break;
                        }
                    }
                    prev_ts = Some(ft);
                    sz_sum += sz;
                    ntl_sum += px * sz;
                    fee_sum += fee;
                    if last_oid.is_none() {
                        last_oid = oid;
                    }
                    if sz_sum >= expected_qty * 0.99 {
                        break;
                    }
                }
                if sz_sum > 0.0 {
                    let scale = if sz_sum > expected_qty * 1.05 && expected_qty > 0.0 {
                        expected_qty / sz_sum
                    } else {
                        1.0
                    };
                    return (
                        round_dp(ntl_sum / sz_sum, 6),
                        round_dp(fee_sum * scale, 4),
                        last_oid.map(|id| format!("hl-{id}")),
                    );
                }
            }
        }
        let est_fee = round_dp(
            fallback_exit_px * expected_qty * (fallback_fee_bps / 10_000.0),
            4,
        );
        (fallback_exit_px, est_fee, None)
    }

    /// Queries Hyperliquid `userFillsByTime` (falling back to `userFills`) using `last_confirmed_open_ms`
    /// or `opened_at_ms` (`R14-M4`), walking newest-to-oldest contiguous closing slices.
    fn resolve_exchange_flat_fill_details(
        &self,
        held: &HeldAssetView,
        side: OrderSide,
        fallback_exit_px: f64,
        fallback_fee_bps: f64,
        cfg: &ConfigMap,
    ) -> (f64, f64, Option<String>) {
        let now = now_ms();
        let confirmed_ts = self
            .last_confirmed_open_ms
            .lock()
            .get(&held.position_id)
            .copied();
        let raw_start = confirmed_ts
            .or(held.opened_at_ms)
            .map(|t| t.saturating_sub(10_000))
            .unwrap_or_else(|| now.saturating_sub(EXCHANGE_FLAT_FILL_FALLBACK_LOOKBACK_MS));
        let min_bound = now.saturating_sub(EXCHANGE_FLAT_MAX_LOOKBACK_MS).max(0);
        let lookup_start_ms = raw_start.max(min_bound);
        self.resolve_recent_closing_fill_slice(
            &held.coin,
            side,
            lookup_start_ms,
            held.quantity,
            fallback_exit_px,
            fallback_fee_bps,
            cfg,
        )
    }

    /// Executes an immediate protective stop or take-profit exit (`ImmediateIoc`), preserving
    /// backwards compatibility with direct callers.
    pub fn execute_protective_stop_exit(
        &self,
        held: &HeldAssetView,
        exit_price: f64,
        exit_reason: &str,
        risk: &RiskEngine,
    ) -> Result<Option<f64>> {
        let (cfg, asset_opt, side) = {
            let _guard = acquire_execution_lock();
            let cfg = self.db.load_config()?;
            let asset_opt = self.db.get_asset_by_id(held.asset_id)?;
            let side = OrderSide::parse(&held.side)?;
            (cfg, asset_opt, side)
        };
        self.execute_exit_with_urgency(
            held,
            asset_opt.as_ref(),
            side,
            exit_price,
            exit_reason,
            CloseUrgency::ImmediateIoc,
            None,
            risk,
            &cfg,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_exit_with_urgency(
        &self,
        held: &HeldAssetView,
        asset_opt: Option<&ExchangeAsset>,
        side: OrderSide,
        exit_price: f64,
        exit_reason: &str,
        urgency: CloseUrgency,
        pre_fetched_ch_state: Option<&Value>,
        risk: &RiskEngine,
        cfg: &ConfigMap,
    ) -> Result<Option<f64>> {
        self.execute_exit_with_urgency_and_cooldown(
            held,
            asset_opt,
            side,
            exit_price,
            exit_reason,
            urgency,
            pre_fetched_ch_state,
            None,
            risk,
            cfg,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_exit_with_urgency_and_cooldown(
        &self,
        held: &HeldAssetView,
        asset_opt: Option<&ExchangeAsset>,
        side: OrderSide,
        exit_price: f64,
        exit_reason: &str,
        urgency: CloseUrgency,
        pre_fetched_ch_state: Option<&Value>,
        cooldown_sec_override: Option<i64>,
        risk: &RiskEngine,
        cfg: &ConfigMap,
    ) -> Result<Option<f64>> {
        let is_tp_exit = exit_reason.starts_with("TAKE_PROFIT");
        let taker_fee_bps = risk.limits.taker_fee_bps;
        let maker_fee_bps = risk.limits.maker_fee_bps;
        let mut fees_paid_usdc =
            round_dp(exit_price * held.quantity * (taker_fee_bps / 10_000.0), 4);
        let mut eff_exit_price = exit_price;
        let mut live_close_oid: Option<String> = None;

        let is_live_exchange = crate::engine::is_live_exchange_active(&self.db, cfg);

        if is_live_exchange {
            let pk = cfg.get_str("private_key", "");
            let wallet = cfg.get_str("wallet_address", "");
            if wallet.trim().is_empty() || pk.trim().is_empty() {
                tracing::error!(
                    position_id = held.position_id,
                    symbol = %held.symbol,
                    wallet_empty = wallet.trim().is_empty(),
                    pk_empty = pk.trim().is_empty(),
                    "wallet_address or private_key is empty in live mode; skipping live exit"
                );
                return Ok(None);
            }

            let ch_state = if let Some(s) = pre_fetched_ch_state {
                s.clone()
            } else if let Some(ws_ch) = self
                .ws_cache
                .as_ref()
                .and_then(|c| c.get_fresh_clearinghouse_state())
            {
                ws_ch
            } else {
                match self.http.fetch_clearinghouse_state(&wallet, cfg) {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::warn!(
                            position_id = held.position_id,
                            symbol = %held.symbol,
                            error = %e,
                            "clearinghouseState unreachable during exit; skipping DB close"
                        );
                        return Ok(None);
                    }
                }
            };

            let live_szi = Self::extract_coin_szi(&ch_state, &held.coin);

            if live_szi.abs() <= 1e-9 {
                let (fx, fee, oid) = self.resolve_exchange_flat_fill_details(
                    held,
                    side,
                    exit_price,
                    taker_fee_bps,
                    cfg,
                );
                eff_exit_price = fx;
                fees_paid_usdc = fee;
                live_close_oid = oid;
            } else if let Some(asset) = asset_opt {
                let l2_bbo = self
                    .ws_cache
                    .as_ref()
                    .and_then(|c| c.get_fresh_l2_bbo(&asset.coin))
                    .or_else(|| {
                        self.http
                            .fetch_l2_book_critical(&asset.coin, cfg)
                            .ok()
                            .flatten()
                    });

                // Check 15s unfilled breach retry backoff unless fresh book is crossable inside oracle band (`R14-H5`)
                let now = now_ms();
                if let Some(prev) = self
                    .unfilled_breaches
                    .lock()
                    .get(&held.position_id)
                    .cloned()
                {
                    let in_backoff =
                        now.saturating_sub(prev.last_attempt_ms) < UNFILLED_BREACH_RETRY_BACKOFF_MS;
                    if in_backoff
                        && !Self::bbo_crossable_inside_band(
                            asset,
                            live_szi < 0.0,
                            l2_bbo,
                            exit_price,
                        )
                    {
                        return Ok(None);
                    }
                }

                // P1-Strat: Attempt non-blocking maker-first passive close when urgency == PassiveFirst
                let mut effective_live_szi = live_szi;
                let mut already_filled_passively = false;
                if urgency == CloseUrgency::PassiveFirst {
                    let tp_cap = is_tp_exit
                        .then_some(held.take_profit_px)
                        .filter(|&p| p > 0.0);
                    match place_passive_reduce_only_close_order(
                        &self.http,
                        Some(&self.db),
                        &pk,
                        cfg,
                        asset,
                        held.position_id,
                        live_szi,
                        exit_price,
                        l2_bbo,
                        maker_fee_bps,
                        tp_cap,
                        if is_tp_exit { "v2-tp" } else { "v2-passive" },
                    ) {
                        Ok(PassiveClosePlacement::Filled {
                            fill_px,
                            filled_qty,
                            fee_usdc,
                            eoid,
                        }) => {
                            let lot = asset.lot_step_size.max(1e-8);
                            let rem = (live_szi.abs() - filled_qty).max(0.0);
                            if rem <= lot * 0.5 || rem <= 1e-9 {
                                eff_exit_price = fill_px;
                                fees_paid_usdc = round_dp(fee_usdc, 4);
                                live_close_oid = eoid;
                                already_filled_passively = true;
                                self.cancel_holding_tpsl_triggers(held, asset, &pk, cfg);
                            } else {
                                let _guard = acquire_execution_lock();
                                if self
                                    .db
                                    .get_position_by_id(held.position_id)?
                                    .is_some_and(|p| p.status.eq_ignore_ascii_case("OPEN"))
                                {
                                    let _ = self.db.record_partial_position_exit(
                                        held.position_id,
                                        filled_qty,
                                        rem,
                                        fill_px,
                                        round_dp(fee_usdc, 4),
                                        exit_reason,
                                    );
                                }
                                effective_live_szi = if live_szi < 0.0 { -rem } else { rem };
                            }
                        }
                        Ok(PassiveClosePlacement::Resting {
                            oid,
                            eoid,
                            cloid,
                            limit_px,
                        }) => {
                            self.passive_closes.insert(PendingPassiveClose {
                                position_id: held.position_id,
                                asset_id: held.asset_id,
                                oid,
                                eoid,
                                cloid,
                                limit_px,
                                initial_limit_px: limit_px,
                                initial_qty: live_szi.abs(),
                                last_open_abs_qty: live_szi.abs(),
                                placed_at_ms: now,
                                exit_reason: exit_reason.to_string(),
                                is_tp: is_tp_exit,
                                is_partial_reduce: false,
                                min_limit_px_floor_or_cap: tp_cap,
                                cooldown_sec_override,
                                reprice_count: 0,
                            });
                            return Ok(None);
                        }
                        Ok(PassiveClosePlacement::Rejected(_)) | Err(_) => {
                            // Fall through immediately to ImmediateIoc close ladder
                        }
                    }
                }

                if !already_filled_passively {
                    let open_orders_snap = self
                        .ws_cache
                        .as_ref()
                        .and_then(|c| c.get_fresh_open_orders())
                        .filter(|s| s.metadata_complete)
                        .or_else(|| self.http.fetch_open_orders_with_metadata(&wallet, cfg).ok());
                    let cloid_prefix = if is_tp_exit {
                        "v2-tpexit"
                    } else {
                        "v2-stopexit"
                    };
                    let ladder_res = submit_reduce_only_close_ladder(
                        &self.http,
                        Some(&self.db),
                        &pk,
                        cfg,
                        &ReduceOnlyCloseLadderRequest {
                            asset,
                            position_id: Some(held.position_id),
                            live_szi: effective_live_szi,
                            pre_close_position_abs_qty: None,
                            reference_mark_px: exit_price,
                            l2_bbo,
                            taker_fee_bps,
                            cloid_prefix,
                            max_slippage_pct: None,
                            allow_passive_fallback: true,
                            existing_open_orders: open_orders_snap.as_ref(),
                        },
                    )?;

                    if ladder_res.fully_closed {
                        if let Some(vwap) = ladder_res.vwap_fill_price {
                            eff_exit_price = vwap;
                            fees_paid_usdc = ladder_res.total_fee_usdc;
                        }
                        live_close_oid = ladder_res.last_fill_eoid;
                        self.cancel_holding_tpsl_triggers(held, asset, &pk, cfg);
                    } else {
                        // R14-M3: Immediately persist any partial stop-exit fill!
                        if ladder_res.filled_qty > 1e-9 && ladder_res.remaining_qty > 1e-9 {
                            let partial_px = ladder_res.vwap_fill_price.unwrap_or(exit_price);
                            let _guard = acquire_execution_lock();
                            if self
                                .db
                                .get_position_by_id(held.position_id)?
                                .is_some_and(|p| p.status.eq_ignore_ascii_case("OPEN"))
                            {
                                let _ = self.db.record_partial_position_exit(
                                    held.position_id,
                                    ladder_res.filled_qty,
                                    ladder_res.remaining_qty,
                                    partial_px,
                                    ladder_res.total_fee_usdc,
                                    exit_reason,
                                );
                            }
                        }

                        // R14-H5: NEVER widen protective_stop_px or take_profit_px!
                        // Keep position OPEN with resting passive reduceOnly limit & alert operator.
                        self.record_unfilled_breach_and_alert(
                            held,
                            exit_price,
                            ladder_res.remaining_qty,
                            is_tp_exit,
                            ladder_res.resting_passive_oid,
                            ladder_res.resting_passive_px,
                            cfg,
                        );
                        return Ok(None);
                    }
                }
            }
        }

        self.commit_closed_position_with_cooldown(
            held,
            side,
            eff_exit_price,
            fees_paid_usdc,
            exit_reason,
            live_close_oid.as_deref(),
            cooldown_sec_override,
            risk,
            cfg,
        )
    }

    fn bbo_crossable_inside_band(
        asset: &ExchangeAsset,
        close_is_buy: bool,
        l2_bbo: Option<(f64, f64)>,
        ref_mark: f64,
    ) -> bool {
        let Some((bid, ask)) = l2_bbo else {
            return false;
        };
        let anchor = if asset.oracle_price > 0.0 {
            asset.oracle_price
        } else {
            ref_mark
        };
        if anchor <= 0.0 {
            return false;
        }
        let band_lo = anchor * (1.0 - aegis_core::HL_ORACLE_BAND_PCT);
        let band_hi = anchor * (1.0 + aegis_core::HL_ORACLE_BAND_PCT);
        if close_is_buy {
            ask > 0.0 && ask <= band_hi
        } else {
            bid > 0.0 && bid >= band_lo
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_unfilled_breach_and_alert(
        &self,
        held: &HeldAssetView,
        mark_px: f64,
        remaining_qty: f64,
        is_tp: bool,
        resting_passive_oid: Option<String>,
        resting_passive_px: Option<f64>,
        cfg: &ConfigMap,
    ) {
        let now = now_ms();
        let (should_alert, first_breach_ms, attempt_count, entry_is_tp) = {
            let mut guard = self.unfilled_breaches.lock();
            let entry = guard
                .entry(held.position_id)
                .or_insert_with(|| UnfilledBreachState {
                    first_breach_ms: now,
                    last_attempt_ms: 0,
                    passive_close_oid: None,
                    passive_close_px: None,
                    attempt_count: 0,
                    last_alert_ms: 0,
                    is_tp,
                    symbol: held.symbol.clone(),
                });
            entry.last_attempt_ms = now;
            entry.attempt_count = entry.attempt_count.saturating_add(1);
            entry.is_tp = is_tp;
            if resting_passive_oid.is_some() {
                entry.passive_close_oid = resting_passive_oid.clone();
            }
            if resting_passive_px.is_some() {
                entry.passive_close_px = resting_passive_px;
            }
            let emit = entry.last_alert_ms == 0
                || now.saturating_sub(entry.last_alert_ms) >= UNFILLED_BREACH_ALERT_THROTTLE_MS;
            if emit {
                entry.last_alert_ms = now;
            }
            (
                emit,
                entry.first_breach_ms,
                entry.attempt_count,
                entry.is_tp,
            )
        };

        if should_alert {
            let event_type = if entry_is_tp {
                "TP_BREACH_UNFILLED_PASSIVE_RESTING"
            } else {
                "STOP_BREACH_UNFILLED_PASSIVE_RESTING"
            };
            let breach_age_sec = now.saturating_sub(first_breach_ms) / 1000;
            let passive_oid_str = resting_passive_oid.as_deref().unwrap_or("none");
            let passive_px_str = resting_passive_px
                .map(|p| format!("${p:.6}"))
                .unwrap_or_else(|| "n/a".to_string());
            let alert = PriorityMonitorAlert {
                recovered: false,
                severity: "CRITICAL".to_string(),
                consecutive_error_ticks: attempt_count,
                error_count: 1,
                failed_symbols: vec![held.symbol.clone()],
                detail: format!(
                    "{} {} stop=${:.6} mark=${:.6} rem={:.6} passive={} (OID {}, age {}s); original stop preserved",
                    event_type,
                    held.side,
                    held.protective_stop_px,
                    mark_px,
                    remaining_qty,
                    passive_px_str,
                    passive_oid_str,
                    breach_age_sec
                ),
                timestamp_ms: now,
                ctx: Some(AlertContext::from_config(cfg)),
            };
            let html = format_priority_monitor_alert_html(&alert);
            let payload = json!({
                "position_id": held.position_id,
                "symbol": held.symbol,
                "side": held.side,
                "is_tp": entry_is_tp,
                "first_breach_ms": first_breach_ms,
                "breach_age_sec": breach_age_sec,
                "attempt_count": attempt_count,
                "protective_stop_px": held.protective_stop_px,
                "mark_price": mark_px,
                "remaining_qty": remaining_qty,
                "resting_passive_oid": resting_passive_oid,
                "resting_passive_px": resting_passive_px,
            });
            self.enqueue_non_blocking_alert(event_type, "CRITICAL", &html, Some(&payload));
            let _ = self.db.log_telemetry(
                "ERROR",
                "execution.priority_monitor",
                &format!(
                    "{} on {} (pos #{}, attempt #{}, age {}s): rem={:.6}, stop=${:.6} preserved untouched, passive={} ({})",
                    event_type,
                    held.symbol,
                    held.position_id,
                    attempt_count,
                    breach_age_sec,
                    remaining_qty,
                    held.protective_stop_px,
                    passive_px_str,
                    passive_oid_str
                ),
                Some(payload),
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_closed_position_with_cooldown(
        &self,
        held: &HeldAssetView,
        side: OrderSide,
        eff_exit_price: f64,
        fees_paid_usdc: f64,
        exit_reason: &str,
        live_close_oid: Option<&str>,
        cooldown_sec_override: Option<i64>,
        risk: &RiskEngine,
        cfg: &ConfigMap,
    ) -> Result<Option<f64>> {
        let is_tp_exit = exit_reason.starts_with("TAKE_PROFIT");
        let is_stagnation_exit = exit_reason.starts_with("STAGNATION_TIME_STOP");
        let (realized_pnl, cd_reason, is_carry_pos) = {
            let _guard = acquire_execution_lock();
            if !self
                .db
                .get_position_by_id(held.position_id)?
                .is_some_and(|p| p.status.eq_ignore_ascii_case("OPEN"))
            {
                return Ok(None);
            }
            let entry_reason_opt = self
                .db
                .get_position_entry_reason(held.position_id)
                .ok()
                .flatten();
            let is_chop_pos = entry_reason_opt.as_deref() == Some(TRIGGER_CHOP_CARRY_RV_PAIR);
            let is_carry_pos =
                !is_chop_pos && entry_reason_opt.as_deref() == Some(TRIGGER_CARRY_PAIR);
            let is_tradfi_pos = !is_chop_pos
                && !is_carry_pos
                && (is_hip3_tradfi_coin(&held.symbol)
                    || entry_reason_opt.as_deref() == Some(TRIGGER_TRADFI_REV_CARRY));
            if let Some(eoid) = live_close_oid {
                let oid_num = eoid.strip_prefix("hl-").unwrap_or(eoid);
                let coid = format!("hl-closed-{}-{oid_num}", held.coin.to_ascii_lowercase());
                let _ = self
                    .db
                    .set_position_closed_exchange_ids(held.position_id, &coid, eoid);
            }
            let realized_pnl = self.db.close_position(
                held.position_id,
                eff_exit_price,
                fees_paid_usdc,
                exit_reason,
            )?;

            let chop_cd = if is_chop_pos && risk.limits.chop_exit_cooldown_sec > 0 {
                risk.limits.chop_exit_cooldown_sec.max(0)
            } else {
                0
            };
            let (cooldown_type_opt, cooldown_sec, cd_reason) =
                if let Some(cd_override) = cooldown_sec_override {
                    let cd_clamped = cd_override.max(0);
                    let eff_cd = if cd_clamped > 0 && chop_cd > 0 {
                        cd_clamped.max(chop_cd)
                    } else {
                        cd_clamped
                    };
                    (
                        (eff_cd > 0).then_some("MANUAL"),
                        eff_cd,
                        format!("Signal close cooldown: {exit_reason}"),
                    )
                } else if is_tp_exit {
                    (
                        Some("CHURN_GUARD"),
                        300_i64.max(chop_cd),
                        format!(
                        "Take-profit target triggered on {} at ${:.4} (entry=${:.4}, PnL=${:+.2})",
                        held.symbol, eff_exit_price, held.entry_price, realized_pnl
                    ),
                    )
                } else if is_stagnation_exit {
                    (
                        Some("CHURN_GUARD"),
                        600_i64.max(chop_cd),
                        format!(
                            "Stagnation time-stop closed {} at ${:.4} (entry=${:.4}, PnL=${:+.2})",
                            held.symbol, eff_exit_price, held.entry_price, realized_pnl
                        ),
                    )
                } else {
                    let (cd_type, cd_sec) =
                        resolve_stop_out_cooldown(&risk.limits, is_tradfi_pos, chop_cd);
                    (
                        cd_type,
                        cd_sec,
                        format!(
                            "Protective stop triggered on {} at ${:.4} (entry=${:.4}, PnL=${:+.2})",
                            held.symbol, eff_exit_price, held.entry_price, realized_pnl
                        ),
                    )
                };
            if let Some(cooldown_type) = cooldown_type_opt {
                self.db.insert_asset_cooldown(
                    held.asset_id,
                    cooldown_type,
                    &cd_reason,
                    cooldown_sec,
                )?;
            }

            let _ = self.db.log_telemetry(
                "WARN",
                "execution.priority_monitor",
                &cd_reason,
                Some(json!({
                    "position_id": held.position_id,
                    "asset_id": held.asset_id,
                    "symbol": held.symbol,
                    "side": held.side,
                    "entry_price": held.entry_price,
                    "exit_price": eff_exit_price,
                    "realized_pnl_usdc": realized_pnl,
                    "cooldown_seconds": cooldown_sec,
                })),
            );

            let avail_cash = self
                .db
                .get_latest_portfolio_snapshot()
                .map(|s| {
                    (s.available_cash_usdc + held.committed_notional_usdc + realized_pnl).max(0.0)
                })
                .unwrap_or(10_000.0);

            let (s1_weight, s2_weight, s3_weight, s4_weight, s5_weight) =
                Self::resolve_held_five_sleeve_weights(held, is_carry_pos);
            let alert = PositionClosedAlert {
                symbol: held.symbol.clone(),
                side,
                exit_reason: exit_reason.to_string(),
                entry_price: held.entry_price,
                exit_price: eff_exit_price,
                filled_qty: held.quantity,
                realized_pnl_usdc: realized_pnl,
                available_cash_usdc: avail_cash,
                cooldown_type: cooldown_type_opt.map(str::to_string),
                cooldown_seconds: cooldown_sec,
                timestamp_ms: now_ms(),
                position_id: Some(held.position_id),
                committed_notional_usdc: held.committed_notional_usdc,
                fees_paid_usdc: held.fees_paid_usdc + fees_paid_usdc,
                funding_accrued_usdc: held.funding_accrued_usdc,
                opened_at_ms: held.opened_at_ms.or(Some(held.created_at_ms)),
                s1_weight,
                s2_weight,
                s3_weight,
                s4_weight,
                s5_weight,
                ctx: Some(AlertContext::from_config(cfg)),
            };
            let severity = if realized_pnl >= 0.0 {
                "INFO"
            } else {
                "WARNING"
            };
            let html = format_position_closed_html(&alert);
            let payload = serde_json::to_value(&alert).ok();
            self.enqueue_non_blocking_alert(
                "POSITION_CLOSED_COOLDOWN",
                severity,
                &html,
                payload.as_ref(),
            );
            (realized_pnl, cd_reason, is_carry_pos)
        };
        let _ = (cd_reason, is_carry_pos);
        Ok(Some(realized_pnl))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_db::{AssetUpsertInput, BarUpsertInput, OidUpdate};
    use aegis_test_support::mock_http::{MockHttpResponse, MockHttpServer};

    #[test]
    fn test_resolve_stop_sync_decision_gates_sub_25bps_db_writes() {
        for small_stop in [0.050349, 0.050250] {
            let dec = resolve_stop_sync_decision(0.050351, small_stop, true, false, false);
            assert_eq!(dec.persisted_stop_px, 0.050351);
            assert!(!dec.sl_ratcheted_materially);
            assert!(!dec.should_sync_tpsl);
            assert!(!dec.count_ratchet);

            let dec_missing_tp =
                resolve_stop_sync_decision(0.050351, small_stop, true, false, true);
            assert_eq!(dec_missing_tp.persisted_stop_px, 0.050351);
            assert!(!dec_missing_tp.sl_ratcheted_materially);
            assert!(dec_missing_tp.should_sync_tpsl);
            assert!(!dec_missing_tp.count_ratchet);
        }

        let material = resolve_stop_sync_decision(0.050351, 0.050220, true, false, false);
        assert_eq!(material.persisted_stop_px, 0.050220);
        assert!(material.sl_ratcheted_materially);
        assert!(material.should_sync_tpsl);
        assert!(material.count_ratchet);

        let attach = resolve_stop_sync_decision(0.0, 0.049, false, false, false);
        assert_eq!(attach.persisted_stop_px, 0.049);
        assert!(!attach.sl_ratcheted_materially);
        assert!(attach.should_sync_tpsl);
        assert!(attach.count_ratchet);
    }

    #[test]
    fn test_priority_tick_sub_25bps_ratchet_preserves_db_stop_and_skips_hl_replace() {
        let stop_trigger_px = Arc::new(Mutex::new("1720.0".to_string()));
        let stop_trigger_srv = Arc::clone(&stop_trigger_px);
        let mid_px = Arc::new(Mutex::new("1734.0".to_string()));
        let mid_px_srv = Arc::clone(&mid_px);
        let exchange_requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let exchange_srv = Arc::clone(&exchange_requests);

        let srv = MockHttpServer::start(move |req| {
            if req.path == "/info" {
                let typ = req
                    .json_body
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                match typ {
                    "allMids" => {
                        MockHttpResponse::ok_json(&json!({ "ETH": mid_px_srv.lock().clone() }))
                    }
                    "frontendOpenOrders" | "openOrders" => MockHttpResponse::ok_json(&json!([
                        {
                            "coin": "ETH",
                            "oid": 90001u64,
                            "isTrigger": true,
                            "orderType": "Stop Limit",
                            "triggerPx": stop_trigger_srv.lock().clone(),
                            "sz": "0.0253"
                        },
                        {
                            "coin": "ETH",
                            "oid": 90002u64,
                            "isTrigger": true,
                            "orderType": "Take Profit Limit",
                            "triggerPx": "1831.6",
                            "sz": "0.0253"
                        }
                    ])),
                    _ => MockHttpResponse::ok_json(&json!([])),
                }
            } else {
                exchange_srv.lock().push(req.json_body.clone());
                if req
                    .json_body
                    .pointer("/action/type")
                    .and_then(Value::as_str)
                    == Some("order")
                {
                    MockHttpResponse::ok_json(&json!({
                        "status": "ok",
                        "response": {
                            "type": "order",
                            "data": {
                                "statuses": [{ "waitingForTrigger": { "oid": 90003u64 } }]
                            }
                        }
                    }))
                } else {
                    MockHttpResponse::ok_json(&json!({ "status": "ok" }))
                }
            }
        });

        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &srv.base_url(), None)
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

        let eth_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "ETH".to_string(),
                asset_index: 1,
                sz_decimals: 3,
                tick_size: 0.1,
                lot_step_size: 0.001,
                max_leverage: 25.0,
                mark_price: 1734.0,
                mid_price: 1734.0,
                oracle_price: 1734.0,
                funding_rate_hourly: 0.0000125,
                day_volume_usdc: 20_000_000.0,
                open_interest_usdc: 8_000_000.0,
                prev_day_price: 1700.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();

        let base_ts = now_ms() - 20 * 14_400_000;
        let bars: Vec<BarUpsertInput> = (0..20)
            .map(|i| BarUpsertInput {
                asset_id: eth_id,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + i * 14_400_000,
                open: 1718.0,
                high: 1724.0,
                low: 1712.0,
                close: 1718.0,
                volume: 1000.0,
                funding_rate: 0.00001,
            })
            .collect();
        db.upsert_ohlcv_bars(&bars).unwrap();

        let (pos_id, _) = db
            .sync_open_position_from_exchange_v2(&aegis_db::ExchangeOpenPositionSyncInput {
                asset_id: eth_id,
                coin: "ETH",
                side: OrderSide::Long,
                entry_price: 1718.0,
                mark_price: 1734.0,
                quantity: 0.0253,
                committed_notional_usdc: 0.0253 * 1734.0,
                unrealized_pnl_usdc: 0.0,
                portfolio_weight: 0.05,
                protective_stop_px: 1720.0,
                take_profit_px: 1831.6,
                funding_accrued_usdc: 0.0,
                opened_at_ms: Some(now_ms() - 600_000),
            })
            .unwrap();
        db.update_position_tpsl_orders(
            pos_id,
            1720.0,
            OidUpdate::Set("hl-90001"),
            1831.6,
            OidUpdate::Set("hl-90002"),
        )
        .unwrap();

        let tick1 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(tick1.stops_ratcheted, 0);
        let pos1 = db.get_position_by_id(pos_id).unwrap().unwrap();
        assert!((pos1.protective_stop_px - 1720.0).abs() < 1e-6);
        assert!((pos1.highest_price_seen - 1734.0).abs() < 1e-6);
        assert!(exchange_requests.lock().is_empty());

        *mid_px.lock() = "1746.0".to_string();
        db.upsert_exchange_asset(&AssetUpsertInput {
            raw_symbol_or_coin: "ETH".to_string(),
            asset_index: 1,
            sz_decimals: 3,
            tick_size: 0.1,
            lot_step_size: 0.001,
            max_leverage: 25.0,
            mark_price: 1746.0,
            mid_price: 1746.0,
            oracle_price: 1746.0,
            funding_rate_hourly: 0.0000125,
            day_volume_usdc: 20_000_000.0,
            open_interest_usdc: 8_000_000.0,
            prev_day_price: 1700.0,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: true,
        })
        .unwrap();
        let tick2 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(tick2.stops_ratcheted, 1);
        let pos2 = db.get_position_by_id(pos_id).unwrap().unwrap();
        assert!((pos2.protective_stop_px - 1731.4).abs() < 1e-6);
        assert!((pos2.highest_price_seen - 1746.0).abs() < 1e-6);
        assert_eq!(pos2.protective_stop_oid.as_deref(), Some("hl-90003"));
        let exch_reqs = exchange_requests.lock();
        assert!(exch_reqs
            .iter()
            .any(|r| r.pointer("/action/type").and_then(Value::as_str) == Some("order")));
    }

    #[test]
    fn test_r14_h5_unfilled_stop_breach_never_widens_stop_rests_passive_limit_and_alerts() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let bnb_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "BNB".to_string(),
                asset_index: 5,
                sz_decimals: 2,
                tick_size: 0.1,
                lot_step_size: 0.01,
                max_leverage: 15.0,
                mark_price: 580.0,
                mid_price: 580.0,
                oracle_price: 580.0,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 10_000_000.0,
                open_interest_usdc: 5_000_000.0,
                prev_day_price: 600.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();

        let (pos_id, _) = db
            .sync_open_position_from_exchange_v2(&aegis_db::ExchangeOpenPositionSyncInput {
                asset_id: bnb_id,
                coin: "BNB",
                side: OrderSide::Long,
                entry_price: 600.0,
                mark_price: 580.0,
                quantity: 1.0,
                committed_notional_usdc: 600.0,
                unrealized_pnl_usdc: -20.0,
                portfolio_weight: 0.1,
                protective_stop_px: 585.0,
                take_profit_px: 640.0,
                funding_accrued_usdc: 0.0,
                opened_at_ms: Some(now_ms() - 1_200_000),
            })
            .unwrap();

        // Completely illiquid book (bid=500 << band_lo) where IOC never matches and passive GTC rests
        let srv = MockHttpServer::start(|req| {
            if req.path == "/info" {
                match req
                    .json_body
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                {
                    "allMids" => MockHttpResponse::ok_json(&json!({ "BNB": "580.0" })),
                    "clearinghouseState" => MockHttpResponse::ok_json(&json!({
                        "assetPositions": [{ "position": { "coin": "BNB", "szi": "1.0", "entryPx": "600.0" } }]
                    })),
                    "l2Book" => MockHttpResponse::ok_json(&json!({
                        "levels": [
                            [{ "px": "500.0", "sz": "1.0" }],
                            [{ "px": "660.0", "sz": "1.0" }]
                        ]
                    })),
                    _ => MockHttpResponse::ok_json(&json!([])),
                }
            } else {
                let tif = req
                    .json_body
                    .pointer("/action/orders/0/t/limit/tif")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if tif == "Ioc" {
                    MockHttpResponse::ok_json(&json!({
                        "status": "ok",
                        "response": { "type": "order", "data": { "statuses": [{ "error": "Order could not immediately match" }] } }
                    }))
                } else {
                    MockHttpResponse::ok_json(&json!({
                        "status": "ok",
                        "response": { "type": "order", "data": { "statuses": [{ "resting": { "oid": 77111u64 } }] } }
                    }))
                }
            }
        });

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &srv.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value("passive_close_rest_sec", "0", None)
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

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        let rep = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(rep.stops_triggered_closed, 0);

        // Original protective_stop_px MUST remain untouched at 585.0 (NEVER widened!)
        let pos_after = db.get_position_by_id(pos_id).unwrap().unwrap();
        assert_eq!(pos_after.status, "OPEN");
        assert!((pos_after.protective_stop_px - 585.0).abs() < 1e-6);

        // Health JSON records unfilled_stop_breach_symbols and CRITICAL alert was enqueued
        let health_json = db
            .load_config()
            .unwrap()
            .get_str("priority_monitor_health_json", "")
            .to_string();
        let health: PriorityMonitorHealth = serde_json::from_str(&health_json).unwrap();
        assert_eq!(
            health.unfilled_stop_breach_symbols,
            vec!["BNB-USDC".to_string()]
        );
    }

    #[test]
    fn test_r14_m3_m4_partial_stop_exit_and_widened_user_fills_lookup_beyond_120s() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let sol_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "SOL".to_string(),
                asset_index: 3,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: 95.0,
                mid_price: 95.0,
                oracle_price: 95.0,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 10_000_000.0,
                open_interest_usdc: 5_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();

        let opened_ts = now_ms() - 600_000;
        let fill_ts = now_ms() - 300_000; // 5 minutes ago (> 120s old!)
        let (pos_id, _) = db
            .sync_open_position_from_exchange_v2(&aegis_db::ExchangeOpenPositionSyncInput {
                asset_id: sol_id,
                coin: "SOL",
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 95.0,
                quantity: 10.0,
                committed_notional_usdc: 1000.0,
                unrealized_pnl_usdc: -50.0,
                portfolio_weight: 0.1,
                protective_stop_px: 96.0,
                take_profit_px: 110.0,
                funding_accrued_usdc: 0.0,
                opened_at_ms: Some(opened_ts),
            })
            .unwrap();

        let scenario = Arc::new(Mutex::new("partial_exit"));
        let scenario_srv = Arc::clone(&scenario);
        let srv = MockHttpServer::start(move |req| {
            let mode = *scenario_srv.lock();
            if req.path == "/info" {
                match req
                    .json_body
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                {
                    "allMids" => MockHttpResponse::ok_json(&json!({ "SOL": "95.0" })),
                    "clearinghouseState" => {
                        if mode == "partial_exit" {
                            MockHttpResponse::ok_json(&json!({
                                "assetPositions": [{ "position": { "coin": "SOL", "szi": "10.0", "entryPx": "100.0" } }]
                            }))
                        } else {
                            MockHttpResponse::ok_json(&json!({ "assetPositions": [] }))
                        }
                    }
                    "l2Book" => MockHttpResponse::ok_json(&json!({
                        "levels": [
                            [{ "px": "95.0", "sz": "6.0" }],
                            [{ "px": "95.1", "sz": "6.0" }]
                        ]
                    })),
                    "userFillsByTime" => MockHttpResponse::ok_json(&json!([
                        { "coin": "SOL", "time": fill_ts - 180_000, "dir": "Close Long", "px": "80.0", "sz": "4.0", "fee": "1.0", "oid": 100u64 },
                        { "coin": "SOL", "time": fill_ts, "dir": "Close Long", "px": "94.50", "sz": "4.0", "fee": "0.17", "oid": 200u64 }
                    ])),
                    _ => MockHttpResponse::ok_json(&json!([])),
                }
            } else {
                let tif = req
                    .json_body
                    .pointer("/action/orders/0/t/limit/tif")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if tif == "Ioc" && mode == "partial_exit" {
                    // Fill 6.0 of 10.0 on first IOC, then reject subsequent rungs
                    let sz = req
                        .json_body
                        .pointer("/action/orders/0/s")
                        .and_then(Value::as_str)
                        .unwrap_or("0");
                    if sz == "10" {
                        MockHttpResponse::ok_json(&json!({
                            "status": "ok",
                            "response": { "type": "order", "data": { "statuses": [{ "filled": { "oid": 300u64, "totalSz": "6.0", "avgPx": "95.0" } }] } }
                        }))
                    } else {
                        MockHttpResponse::ok_json(&json!({
                            "status": "ok",
                            "response": { "type": "order", "data": { "statuses": [{ "error": "Order could not immediately match" }] } }
                        }))
                    }
                } else {
                    MockHttpResponse::ok_json(&json!({
                        "status": "ok",
                        "response": { "type": "order", "data": { "statuses": [{ "resting": { "oid": 301u64 } }] } }
                    }))
                }
            }
        });

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &srv.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value("passive_close_rest_sec", "0", None)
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

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        // 1. R14-M3: Partial stop exit persists remaining 4.0 qty immediately
        monitor.run_1s_priority_tick().unwrap();
        let pos_partial = db.get_position_by_id(pos_id).unwrap().unwrap();
        assert_eq!(pos_partial.status, "OPEN");
        assert!((pos_partial.filled_quantity - 4.0).abs() < 1e-6);

        // 2. R14-M4: Remainder fills on exchange 300s ago (> 120s); contiguous slice resolves exact 94.50 + 0.17 fee
        *scenario.lock() = "exchange_flat";
        monitor.unfilled_breaches.lock().clear();
        monitor.last_confirmed_open_ms.lock().clear();
        let rep2 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(rep2.stops_triggered_closed, 1);
        let pos_closed = db.get_position_by_id(pos_id).unwrap().unwrap();
        assert_eq!(pos_closed.status, "CLOSED");
        assert!((pos_closed.exit_price.unwrap() - 94.50).abs() < 1e-6);
    }

    #[test]
    fn test_r14_h3_priority_tick_isolates_bad_item_and_alerts_after_threshold() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.set_config_value("priority_unmonitored_alert_ticks", "3", None)
            .unwrap();
        let sol_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "SOL".to_string(),
                asset_index: 3,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: 100.0,
                mid_price: 100.0,
                oracle_price: 100.0,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 10_000_000.0,
                open_interest_usdc: 5_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();

        let (good_pid, _) = db
            .sync_open_position_from_exchange_v2(&aegis_db::ExchangeOpenPositionSyncInput {
                asset_id: sol_id,
                coin: "SOL",
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.0,
                quantity: 2.0,
                committed_notional_usdc: 200.0,
                unrealized_pnl_usdc: 0.0,
                portfolio_weight: 0.1,
                protective_stop_px: 95.0,
                take_profit_px: 110.0,
                funding_accrued_usdc: 0.0,
                opened_at_ms: Some(now_ms() - 10_000),
            })
            .unwrap();

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        // Simulate 3 consecutive top-level tick failures hitting alert threshold
        let err = AegisError::Database("simulated transient db error".to_string());
        monitor.record_tick_failure(&err);
        monitor.record_tick_failure(&err);
        monitor.record_tick_failure(&err);

        let health_raw = db
            .load_config()
            .unwrap()
            .get_str("priority_monitor_health_json", "")
            .to_string();
        let health: PriorityMonitorHealth = serde_json::from_str(&health_raw).unwrap();
        assert!(health.unmonitored_alert_active);
        assert_eq!(health.status, "CRITICAL");
        assert_eq!(health.consecutive_error_ticks, 3);

        // Healthy tick recovers status back to HEALTHY
        let rep = monitor.run_1s_priority_tick().unwrap();
        assert!(!rep.degraded);
        assert_eq!(rep.open_holdings_checked, 1);
        assert_eq!(
            db.get_position_by_id(good_pid).unwrap().unwrap().status,
            "OPEN"
        );

        let recovered_raw = db
            .load_config()
            .unwrap()
            .get_str("priority_monitor_health_json", "")
            .to_string();
        let recovered: PriorityMonitorHealth = serde_json::from_str(&recovered_raw).unwrap();
        assert!(!recovered.unmonitored_alert_active);
        assert_eq!(recovered.status, "HEALTHY");
    }

    #[test]
    fn test_p0_exec2_p1_strat_oracle_fallback_surveillance_and_maker_first_passive_close() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let sol_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "SOL".to_string(),
                asset_index: 3,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: 90.0, // > 50 bps basis dislocation vs oracle 100.0
                mid_price: 90.0,
                oracle_price: 100.0,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 10_000_000.0,
                open_interest_usdc: 5_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();
        let sol = db.get_asset_by_id(sol_id).unwrap().unwrap();
        // Basis is 1000 bps > 50 bps -> must switch surveillance reference to oracle 100.0!
        assert!((resolve_surveillance_trigger_price(Some(&sol), 90.0, 50.0) - 100.0).abs() < 1e-6);

        // Create a position opened 6 hours ago with stagnation time-stop pinned to 5h -> PassiveFirst rests ALO limit, then fills!
        db.set_config_value("stagnation_time_stop_hours", "5.0", None)
            .unwrap();
        let (pos_id, _) = db
            .sync_open_position_from_exchange_v2(&aegis_db::ExchangeOpenPositionSyncInput {
                asset_id: sol_id,
                coin: "SOL",
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.0,
                quantity: 2.0,
                committed_notional_usdc: 200.0,
                unrealized_pnl_usdc: 0.0,
                portfolio_weight: 0.1,
                protective_stop_px: 92.0,
                take_profit_px: 112.0,
                funding_accrued_usdc: 0.0,
                opened_at_ms: Some(now_ms() - 6 * 3_600_000),
            })
            .unwrap();

        let phase = Arc::new(Mutex::new("rest_passive"));
        let phase_srv = Arc::clone(&phase);
        let fill_ts = now_ms();
        let srv = MockHttpServer::start(move |req| {
            let cur = *phase_srv.lock();
            if req.path == "/info" {
                match req
                    .json_body
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                {
                    "allMids" => MockHttpResponse::ok_json(&json!({ "SOL": "100.0" })),
                    "clearinghouseState" => {
                        if cur == "rest_passive" {
                            MockHttpResponse::ok_json(&json!({
                                "assetPositions": [{ "position": { "coin": "SOL", "szi": "2.0", "entryPx": "100.0" } }]
                            }))
                        } else {
                            MockHttpResponse::ok_json(&json!({ "assetPositions": [] }))
                        }
                    }
                    "l2Book" => MockHttpResponse::ok_json(&json!({
                        "levels": [
                            [{ "px": "99.95", "sz": "10.0" }],
                            [{ "px": "100.05", "sz": "10.0" }]
                        ]
                    })),
                    "userFillsByTime" => MockHttpResponse::ok_json(&json!([
                        { "coin": "SOL", "time": fill_ts, "dir": "Close Long", "px": "100.04", "sz": "2.0", "fee": "0.03", "oid": 8801u64 }
                    ])),
                    _ => MockHttpResponse::ok_json(&json!([])),
                }
            } else {
                MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": [{ "resting": { "oid": 8801u64 } }] } }
                }))
            }
        });

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &srv.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value("passive_close_rest_sec", "8", None)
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

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        // Tick 1: Stagnation stop fires -> oracle fallback preserves 100.0 instead of spurious 90.0 SL ->
        // PassiveFirst rests ALO close at 100.04 and stays OPEN waiting passively.
        let rep1 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(rep1.stops_triggered_closed, 0);
        assert_eq!(monitor.passive_closes.len(), 1);
        assert_eq!(
            db.get_position_by_id(pos_id).unwrap().unwrap().status,
            "OPEN"
        );

        // Tick 2: Maker passive order filled on exchange -> closes DB with maker fill 100.04 & removes tracker!
        *phase.lock() = "filled";
        let rep2 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(rep2.stops_triggered_closed, 1);
        assert_eq!(monitor.passive_closes.len(), 0);
        let closed = db.get_position_by_id(pos_id).unwrap().unwrap();
        assert_eq!(closed.status, "CLOSED");
        assert!((closed.exit_price.unwrap() - 100.04).abs() < 1e-6);
    }

    #[test]
    fn test_v22_persistent_basis_short_no_phantom_ratchet_or_premature_tp() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.set_config_value("execution_mode", "PAPER", None)
            .unwrap();
        db.set_config_value("trigger_oracle_fallback_basis_bps", "50.0", None)
            .unwrap();
        let near_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "NEAR".to_string(),
                asset_index: 5,
                sz_decimals: 1,
                tick_size: 0.0001,
                lot_step_size: 0.1,
                max_leverage: 20.0,
                mark_price: 1.445,
                mid_price: 1.445,
                oracle_price: 1.400, // +321 bps positive funding basis
                funding_rate_hourly: 0.0008,
                day_volume_usdc: 200_000.0,
                open_interest_usdc: 200_000.0,
                prev_day_price: 1.445,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();

        let pid = db
            .create_working_order(&aegis_db::WorkingOrderInput {
                asset_id: near_id,
                client_order_id: "v2-chop-near-basis-1".to_string(),
                side: OrderSide::Short,
                limit_price: 1.445,
                requested_quantity: 100.0,
                reserved_margin_usdc: 144.5,
                portfolio_weight: -0.15,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: -0.15,
                protective_stop_px: 1.482,
                take_profit_px: Some(1.416),
                exchange_order_id: Some("hl-basis-1".to_string()),
                reason: TRIGGER_CHOP_CARRY_RV_PAIR.to_string(),
            })
            .unwrap();
        db.promote_working_to_open(
            pid,
            1.445,
            100.0,
            0.05,
            1.482,
            Some(1.416),
            Some("hl-basis-1"),
            "FILLED_OPEN",
        )
        .unwrap();

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        // Tick 1: mark=1.445, oracle=1.400 -> must NOT ratchet stop below mark or track oracle low
        let t1 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(t1.stops_triggered_closed, 0);
        let p1 = db.get_position_by_id(pid).unwrap().unwrap();
        assert_eq!(p1.status, "OPEN");
        assert!((p1.protective_stop_px - 1.482).abs() < 1e-6);
        assert!(p1.lowest_price_seen >= 1.445 - 1e-6);

        // Tick 2: mark=1.425 (still above 1.416 TP), oracle=1.380 (below 1.416 TP!) -> must NOT fire premature TP!
        db.upsert_exchange_asset(&AssetUpsertInput {
            raw_symbol_or_coin: "NEAR".to_string(),
            asset_index: 5,
            sz_decimals: 1,
            tick_size: 0.0001,
            lot_step_size: 0.1,
            max_leverage: 20.0,
            mark_price: 1.425,
            mid_price: 1.425,
            oracle_price: 1.380,
            funding_rate_hourly: 0.0008,
            day_volume_usdc: 200_000.0,
            open_interest_usdc: 200_000.0,
            prev_day_price: 1.445,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: true,
        })
        .unwrap();
        let t2 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(t2.stops_triggered_closed, 0);
        let p2 = db.get_position_by_id(pid).unwrap().unwrap();
        assert_eq!(p2.status, "OPEN");
        assert!(p2.protective_stop_px > 1.425);

        // Tick 3: mark=1.455 (< 1.482 SL), oracle=1.443 -> must remain OPEN without phantom SL exit!
        db.upsert_exchange_asset(&AssetUpsertInput {
            raw_symbol_or_coin: "NEAR".to_string(),
            asset_index: 5,
            sz_decimals: 1,
            tick_size: 0.0001,
            lot_step_size: 0.1,
            max_leverage: 20.0,
            mark_price: 1.455,
            mid_price: 1.455,
            oracle_price: 1.443,
            funding_rate_hourly: 0.0008,
            day_volume_usdc: 200_000.0,
            open_interest_usdc: 200_000.0,
            prev_day_price: 1.445,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: true,
        })
        .unwrap();
        let t3 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(t3.stops_triggered_closed, 0);
        assert_eq!(db.get_position_by_id(pid).unwrap().unwrap().status, "OPEN");
    }

    #[test]
    fn test_v22_persistent_basis_real_stop_fires_after_two_suppress_ticks() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.set_config_value("execution_mode", "PAPER", None)
            .unwrap();
        db.set_config_value("trigger_oracle_fallback_basis_bps", "50.0", None)
            .unwrap();
        let near_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "NEAR".to_string(),
                asset_index: 5,
                sz_decimals: 1,
                tick_size: 0.0001,
                lot_step_size: 0.1,
                max_leverage: 20.0,
                mark_price: 1.488, // breached SHORT SL 1.482 while oracle 1.443 < 1.482
                mid_price: 1.488,
                oracle_price: 1.443,
                funding_rate_hourly: 0.0008,
                day_volume_usdc: 200_000.0,
                open_interest_usdc: 200_000.0,
                prev_day_price: 1.445,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();

        let (pid, _) = db
            .sync_open_position_from_exchange_v2(&aegis_db::ExchangeOpenPositionSyncInput {
                asset_id: near_id,
                coin: "NEAR",
                side: OrderSide::Short,
                entry_price: 1.445,
                mark_price: 1.488,
                quantity: 100.0,
                committed_notional_usdc: 144.5,
                unrealized_pnl_usdc: -4.3,
                portfolio_weight: -0.15,
                protective_stop_px: 1.482,
                take_profit_px: 1.416,
                funding_accrued_usdc: 0.0,
                opened_at_ms: Some(now_ms() - 60_000),
            })
            .unwrap();

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        let r1 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(r1.stops_triggered_closed, 0);
        assert_eq!(db.get_position_by_id(pid).unwrap().unwrap().status, "OPEN");

        let r2 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(r2.stops_triggered_closed, 0);
        assert_eq!(db.get_position_by_id(pid).unwrap().unwrap().status, "OPEN");

        let r3 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(r3.stops_triggered_closed, 1);
        let closed = db.get_position_by_id(pid).unwrap().unwrap();
        assert_eq!(closed.status, "CLOSED");
        assert_eq!(closed.exit_reason.as_deref(), Some("PROTECTIVE_STOP_SHORT"));
    }

    #[test]
    fn test_v22_chop_tp_exit_enforces_chop_exit_cooldown_sec() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.set_config_value("execution_mode", "PAPER", None)
            .unwrap();
        db.set_config_value("chop_exit_cooldown_sec", "1800", None)
            .unwrap();
        let near_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "NEAR".to_string(),
                asset_index: 5,
                sz_decimals: 1,
                tick_size: 0.0001,
                lot_step_size: 0.1,
                max_leverage: 20.0,
                mark_price: 1.415,
                mid_price: 1.415,
                oracle_price: 1.415,
                funding_rate_hourly: 0.0002,
                day_volume_usdc: 200_000.0,
                open_interest_usdc: 200_000.0,
                prev_day_price: 1.445,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();

        let pid = db
            .create_working_order(&aegis_db::WorkingOrderInput {
                asset_id: near_id,
                client_order_id: "v2-chop-near-tp-cd".to_string(),
                side: OrderSide::Short,
                limit_price: 1.445,
                requested_quantity: 100.0,
                reserved_margin_usdc: 144.5,
                portfolio_weight: -0.15,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: -0.15,
                protective_stop_px: 1.482,
                take_profit_px: Some(1.416),
                exchange_order_id: Some("hl-tp-cd-1".to_string()),
                reason: TRIGGER_CHOP_CARRY_RV_PAIR.to_string(),
            })
            .unwrap();
        db.promote_working_to_open(
            pid,
            1.445,
            100.0,
            0.05,
            1.482,
            Some(1.416),
            Some("hl-tp-cd-1"),
            "FILLED_OPEN",
        )
        .unwrap();

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        let rep = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(rep.stops_triggered_closed, 1);
        let closed = db.get_position_by_id(pid).unwrap().unwrap();
        assert_eq!(closed.status, "CLOSED");
        assert_eq!(closed.exit_reason.as_deref(), Some("TAKE_PROFIT_SHORT"));

        let cds = db.get_assets_in_cooldown().unwrap();
        let near_cd = cds.iter().find(|c| c.asset_id == near_id).unwrap();
        assert_eq!(near_cd.cooldown_type, "CHURN_GUARD");
        assert!(
            near_cd.remaining_seconds >= 1790,
            "expected >= 1790s chop TP cooldown, got {}",
            near_cd.remaining_seconds
        );
    }

    #[test]
    fn test_v22_partial_tp_1r_latch_audit_seeding_and_quantities() {
        let audits = vec![
            OrderAuditRecord {
                id: 1,
                position_id: 42,
                asset_id: 1,
                client_order_id: "coid-42".to_string(),
                side: "LONG".to_string(),
                from_state: "FILLED_OPEN".to_string(),
                to_state: "PARTIAL_CLOSE".to_string(),
                requested_qty: 4.5,
                filled_qty: 4.5,
                limit_price: 104.0,
                avg_fill_price: 104.0,
                reserved_usdc: 0.0,
                committed_usdc: 550.0,
                fees_usdc: 0.07,
                reason: PARTIAL_TP_1R_REASON.to_string(),
                created_at_ms: 1_700_000_000_000,
                updated_at_ms: 1_700_000_000_000,
            },
            OrderAuditRecord {
                id: 2,
                position_id: 99,
                asset_id: 2,
                client_order_id: "coid-99".to_string(),
                side: "LONG".to_string(),
                from_state: "FILLED_OPEN".to_string(),
                to_state: "PARTIAL_CLOSE".to_string(),
                requested_qty: 1.0,
                filled_qty: 1.0,
                limit_price: 50.0,
                avg_fill_price: 50.0,
                reserved_usdc: 0.0,
                committed_usdc: 200.0,
                fees_usdc: 0.01,
                reason: "REDUCE".to_string(),
                created_at_ms: 1_700_000_001_000,
                updated_at_ms: 1_700_000_001_000,
            },
        ];
        let seeded = seed_partial_tp_taken_from_audits(&audits);
        assert!(seeded.contains(&42));
        assert!(!seeded.contains(&99));

        // Large enough position ($100 at $10/unit = 10 units, min=$12):
        // trim = 4.5 units ($45 >= $12), remaining = 5.5 units ($55 >= 2 * $12 = $24)
        let (trim, rem) = compute_partial_tp_1r_quantities(10.0, 10.0, 0.1, 1, 0.45, 12.0)
            .expect("eligible position should yield partial trim");
        assert!((trim - 4.5).abs() < 1e-9);
        assert!((rem - 5.5).abs() < 1e-9);

        // Small position ($35 total -> remaining $19.25 < 2 * $12 = $24) must skip partial TP
        assert!(compute_partial_tp_1r_quantities(3.5, 10.0, 0.1, 1, 0.45, 12.0).is_none());

        // Lifecycle evaluation triggers once when already_taken=false and latches off when true
        let limits = aegis_risk::RiskLimitsConfig::default();
        let input = StopEvaluationInput {
            side: OrderSide::Long,
            entry_price: 100.0,
            mark_price: 104.2, // > +1.0R where entry_r0 = 4.0
            quantity: 10.0,
            current_stop_px: 96.0,
            current_tp_px: 112.0,
            highest_price_seen: 104.2,
            lowest_price_seen: 100.0,
            atr_opt: None,
            tick_size: 0.01,
            check_tp: true,
            held_duration_ms: Some(60_000),
            entry_r0: Some(4.0),
            is_chop_regime: false,
        };
        let first_eval = evaluate_1s_position_lifecycle_with_partial(input, &limits, false);
        assert!(!first_eval.triggered);
        assert!(
            first_eval.partial_tp_1r_triggered,
            "directional position at >= 1R must trigger 1R partial TP"
        );
        let second_eval = evaluate_1s_position_lifecycle_with_partial(input, &limits, true);
        assert!(
            !second_eval.partial_tp_1r_triggered,
            "latched position must not re-trigger 1R partial TP"
        );
        let carry_eval =
            evaluate_1s_position_lifecycle_with_partial(input, &limits.for_carry_pair(), false);
        assert!(
            !carry_eval.partial_tp_1r_triggered,
            "carry pair limits must disable 1R partial TP"
        );
    }

    #[test]
    fn test_s4_priority_monitor_pair_stop_oracle_guard_and_pruning() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.set_config_value("carry_pair_sl_pct", "0.030", None)
            .unwrap();
        db.set_config_value("carry_leg_emergency_sl_pct", "0.060", None)
            .unwrap();
        db.set_config_value("trigger_oracle_fallback_basis_bps", "50.0", None)
            .unwrap();
        db.set_config_value("passive_close_rest_sec", "0", None)
            .unwrap();

        let sol_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "SOL".to_string(),
                asset_index: 3,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: 98.0, // -2.0% (< 6% emergency SL)
                mid_price: 98.0,
                oracle_price: 100.0, // >50bps basis divergence; oracle PnL = 0%
                funding_rate_hourly: -0.0001,
                day_volume_usdc: 20_000_000.0,
                open_interest_usdc: 20_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();
        let avax_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "AVAX".to_string(),
                asset_index: 4,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: 101.5, // -1.5% on short (< 6% emergency SL)
                mid_price: 101.5,
                oracle_price: 100.0, // >50bps basis divergence; oracle PnL = 0%
                funding_rate_hourly: 0.0003,
                day_volume_usdc: 20_000_000.0,
                open_interest_usdc: 20_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap();

        let create_open_carry = |aid: i64, coid: &str, side: OrderSide, stop_px: f64| -> i64 {
            let pid = db
                .create_working_order(&aegis_db::WorkingOrderInput {
                    asset_id: aid,
                    client_order_id: coid.to_string(),
                    side,
                    limit_price: 100.0,
                    requested_quantity: 10.0,
                    reserved_margin_usdc: 1000.0,
                    portfolio_weight: 0.1 * side.sign(),
                    s1_weight_contrib: 0.0,
                    s2_weight_contrib: 0.0,
                    s3_weight_contrib: 0.1 * side.sign(),
                    protective_stop_px: stop_px,
                    take_profit_px: Some(0.0),
                    exchange_order_id: Some(format!("hl-entry-{coid}")),
                    reason: TRIGGER_CARRY_PAIR.to_string(),
                })
                .unwrap();
            db.promote_working_to_open_with_options(
                pid,
                100.0,
                10.0,
                0.15,
                stop_px,
                Some(0.0),
                Some(&format!("hl-entry-{coid}")),
                "FILLED",
                true,
            )
            .unwrap();
            pid
        };

        // Combined pair PnL = -20 - 15 = -35 / 1000 = -3.5% <= -3.0%, but oracle PnL = 0%
        let long_pid = create_open_carry(sol_id, "v2-cp-3x4-1000-l-1", OrderSide::Long, 94.0);
        let short_pid = create_open_carry(avax_id, "v2-cp-3x4-1000-s-2", OrderSide::Short, 106.0);

        let srv_orders_submitted = Arc::new(Mutex::new(Vec::<Value>::new()));
        let srv_orders = Arc::clone(&srv_orders_submitted);
        let srv = MockHttpServer::start(move |req| {
            if req.path == "/exchange" {
                let action = req.json_body.get("action").cloned().unwrap_or(Value::Null);
                srv_orders.lock().push(action.clone());
                let n = action
                    .get("orders")
                    .and_then(Value::as_array)
                    .map(Vec::len)
                    .unwrap_or(1);
                let statuses: Vec<Value> = (0..n)
                    .map(|i| json!({ "filled": { "totalSz": "10.0", "avgPx": "98.0", "oid": (88000 + i) as u64 } }))
                    .collect();
                return MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": statuses } }
                }));
            }
            match req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
            {
                "allMids" => MockHttpResponse::ok_json(&json!({ "SOL": "98.0", "AVAX": "101.5" })),
                "clearinghouseState" => MockHttpResponse::ok_json(&json!({
                    "marginSummary": { "accountValue": "10000.0", "totalMarginUsed": "1000.0" },
                    "withdrawable": "9000.0",
                    "assetPositions": [
                        { "position": { "coin": "SOL", "szi": "10.0", "entryPx": "100.0" } },
                        { "position": { "coin": "AVAX", "szi": "-10.0", "entryPx": "100.0" } }
                    ]
                })),
                "l2Book" => {
                    let coin = req
                        .json_body
                        .get("coin")
                        .and_then(Value::as_str)
                        .unwrap_or("SOL");
                    let (bid, ask) = if coin == "SOL" {
                        ("97.9", "98.1")
                    } else {
                        ("101.4", "101.6")
                    };
                    MockHttpResponse::ok_json(&json!({
                        "levels": [[{ "px": bid, "sz": "100.0" }], [{ "px": ask, "sz": "100.0" }]]
                    }))
                }
                "frontendOpenOrders" => MockHttpResponse::ok_json(&json!([
                    { "coin": "SOL", "oid": 11101u64, "isTrigger": true, "orderType": "Stop Limit", "triggerPx": "94.0", "sz": "10.0" },
                    { "coin": "AVAX", "oid": 11102u64, "isTrigger": true, "orderType": "Stop Limit", "triggerPx": "106.0", "sz": "10.0" }
                ])),
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &srv.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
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

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        // Give both legs resting SL OIDs so Tick 1/2 only track pair oracle guard
        db.update_position_tpsl_orders(
            long_pid,
            94.0,
            OidUpdate::Set("hl-11101"),
            0.0,
            OidUpdate::Clear,
        )
        .unwrap();
        db.update_position_tpsl_orders(
            short_pid,
            106.0,
            OidUpdate::Set("hl-11102"),
            0.0,
            OidUpdate::Clear,
        )
        .unwrap();

        // Tick 1 & Tick 2: oracle is safe while basis diverges -> 3-tick guard holds pair OPEN
        let t1 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(t1.stops_triggered_closed, 0);
        assert_eq!(
            db.get_position_by_id(long_pid).unwrap().unwrap().status,
            "OPEN"
        );
        assert_eq!(
            db.get_position_by_id(short_pid).unwrap().unwrap().status,
            "OPEN"
        );

        let t2 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(t2.stops_triggered_closed, 0);

        // On Tick 3 clear SL OID on long_pid so Phase 4A would have queued tpsl_syncs if not pruned!
        db.update_position_tpsl_orders(long_pid, 94.0, OidUpdate::Clear, 0.0, OidUpdate::Clear)
            .unwrap();
        srv_orders_submitted.lock().clear();

        // Tick 3: 3rd consecutive adverse basis tick triggers CARRY_PAIR_STOP on BOTH legs (ImmediateIoc)
        // AND prunes triggered PIDs from pos_updates & tpsl_syncs!
        let t3 = monitor.run_1s_priority_tick().unwrap();
        assert_eq!(t3.stops_triggered_closed, 2);
        let l_closed = db.get_position_by_id(long_pid).unwrap().unwrap();
        let s_closed = db.get_position_by_id(short_pid).unwrap().unwrap();
        assert_eq!(l_closed.status, "CLOSED");
        assert_eq!(s_closed.status, "CLOSED");
        assert_eq!(
            l_closed.exit_reason.as_deref(),
            Some(EXIT_REASON_CARRY_PAIR_STOP)
        );
        assert_eq!(
            s_closed.exit_reason.as_deref(),
            Some(EXIT_REASON_CARRY_PAIR_STOP)
        );
        assert!(monitor
            .consecutive_adverse_basis_pair_sl_ticks
            .lock()
            .is_empty());

        // Verify NO trigger placement was submitted in Phase 4D for either closed leg (only IOC closes + trigger cancels)
        let actions = srv_orders_submitted.lock();
        let placed_trigger_orders: usize = actions
            .iter()
            .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
            .flat_map(|a| {
                a.get("orders")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
            })
            .filter(|o| o.pointer("/t/trigger").is_some())
            .count();
        assert_eq!(
            placed_trigger_orders, 0,
            "triggered CARRY_PAIR_STOP legs must be pruned from Phase 4D tpsl_syncs"
        );
    }

    #[test]
    fn test_s4_priority_monitor_emergency_sl_closes_open_and_cancels_working_peer_with_filled_open_race(
    ) {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.set_config_value("carry_pair_sl_pct", "0.0", None)
            .unwrap();
        db.set_config_value("carry_leg_emergency_sl_pct", "0.060", None)
            .unwrap();
        db.set_config_value("passive_close_rest_sec", "0", None)
            .unwrap();

        let mk_asset = |coin: &str, idx: u32, px: f64| -> i64 {
            db.upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: coin.to_string(),
                asset_index: idx,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: px,
                mid_price: px,
                oracle_price: px,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 20_000_000.0,
                open_interest_usdc: 20_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap()
        };

        // Pair 1: SOL (OPEN breached -6.5%, live_szi == 0 on HL) <-> ETH (OPEN safe, missing SL OID so queued in tpsl_syncs)
        let sol_id = mk_asset("SOL", 1, 93.5);
        let eth_id = mk_asset("ETH", 2, 100.0);
        // Pair 2: AVAX (OPEN breached -6.5%) <-> DOGE (WORKING resting oid 9090)
        let avax_id = mk_asset("AVAX", 3, 93.5);
        let doge_id = mk_asset("DOGE", 4, 100.0);
        // Pair 3: LINK (OPEN breached -6.5%) <-> ARB (WORKING oid 9091 that fills on cancel -> FilledOpen race!)
        let link_id = mk_asset("LINK", 5, 93.5);
        let arb_id = mk_asset("ARB", 6, 100.0);

        let mk_open =
            |aid: i64, coid: &str, side: OrderSide, stop_px: f64, sl_oid: Option<&str>| {
                let pid = db
                    .create_working_order(&aegis_db::WorkingOrderInput {
                        asset_id: aid,
                        client_order_id: coid.to_string(),
                        side,
                        limit_price: 100.0,
                        requested_quantity: 10.0,
                        reserved_margin_usdc: 1000.0,
                        portfolio_weight: 0.1 * side.sign(),
                        s1_weight_contrib: 0.0,
                        s2_weight_contrib: 0.0,
                        s3_weight_contrib: 0.1 * side.sign(),
                        protective_stop_px: stop_px,
                        take_profit_px: Some(0.0),
                        exchange_order_id: Some(format!("hl-e-{coid}")),
                        reason: TRIGGER_CARRY_PAIR.to_string(),
                    })
                    .unwrap();
                db.promote_working_to_open_with_options(
                    pid,
                    100.0,
                    10.0,
                    0.15,
                    stop_px,
                    Some(0.0),
                    Some(&format!("hl-e-{coid}")),
                    "FILLED",
                    true,
                )
                .unwrap();
                if let Some(oid) = sl_oid {
                    db.update_position_tpsl_orders(
                        pid,
                        stop_px,
                        OidUpdate::Set(oid),
                        0.0,
                        OidUpdate::Clear,
                    )
                    .unwrap();
                }
                pid
            };
        let mk_working = |aid: i64, coid: &str, side: OrderSide, eoid: &str| {
            db.create_working_order(&aegis_db::WorkingOrderInput {
                asset_id: aid,
                client_order_id: coid.to_string(),
                side,
                limit_price: 100.0,
                requested_quantity: 10.0,
                reserved_margin_usdc: 1000.0,
                portfolio_weight: 0.1 * side.sign(),
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.1 * side.sign(),
                protective_stop_px: 106.0,
                take_profit_px: Some(0.0),
                exchange_order_id: Some(eoid.to_string()),
                reason: TRIGGER_CARRY_PAIR.to_string(),
            })
            .unwrap()
        };

        let p1_l = mk_open(
            sol_id,
            "v2-cp-1x2-100-l-1",
            OrderSide::Long,
            94.0,
            Some("hl-5001"),
        );
        let p1_s = mk_open(eth_id, "v2-cp-1x2-100-s-2", OrderSide::Short, 106.0, None);
        let p2_l = mk_open(
            avax_id,
            "v2-cp-3x4-200-l-3",
            OrderSide::Long,
            94.0,
            Some("hl-5003"),
        );
        let p2_s = mk_working(doge_id, "v2-cp-3x4-200-s-4", OrderSide::Short, "hl-9090");
        let p3_l = mk_open(
            link_id,
            "v2-cp-5x6-300-l-5",
            OrderSide::Long,
            94.0,
            Some("hl-5005"),
        );
        let p3_s = mk_working(arb_id, "v2-cp-5x6-300-s-6", OrderSide::Short, "hl-9091");

        let arb_filled_race = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let arb_race_srv = Arc::clone(&arb_filled_race);
        let cancelled_oids = Arc::new(Mutex::new(Vec::<u64>::new()));
        let cancelled_srv = Arc::clone(&cancelled_oids);
        let trigger_orders_placed = Arc::new(Mutex::new(Vec::<u32>::new()));
        let trig_srv = Arc::clone(&trigger_orders_placed);

        let srv = MockHttpServer::start(move |req| {
            if req.path == "/exchange" {
                let action = req.json_body.get("action").cloned().unwrap_or(Value::Null);
                let typ = action.get("type").and_then(Value::as_str).unwrap_or("");
                if typ == "cancel" {
                    let mut statuses = Vec::new();
                    if let Some(arr) = action.get("cancels").and_then(Value::as_array) {
                        for c in arr {
                            let oid = c.get("o").and_then(Value::as_u64).unwrap_or(0);
                            cancelled_srv.lock().push(oid);
                            if oid == 9091 {
                                arb_race_srv.store(true, std::sync::atomic::Ordering::SeqCst);
                                statuses.push(json!({ "error": "Order was never placed, already canceled, or filled." }));
                            } else {
                                statuses.push(json!("success"));
                            }
                        }
                    }
                    return MockHttpResponse::ok_json(&json!({
                        "status": "ok",
                        "response": { "type": "cancel", "data": { "statuses": statuses } }
                    }));
                }
                let mut statuses = Vec::new();
                if let Some(arr) = action.get("orders").and_then(Value::as_array) {
                    for o in arr {
                        if o.pointer("/t/trigger").is_some() {
                            if let Some(a) = o.get("a").and_then(Value::as_u64) {
                                trig_srv.lock().push(a as u32);
                            }
                            statuses.push(json!({ "waitingForTrigger": { "oid": 77001u64 } }));
                        } else {
                            statuses.push(json!({ "filled": { "totalSz": "10.0", "avgPx": "100.0", "oid": 77002u64 } }));
                        }
                    }
                }
                return MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": statuses } }
                }));
            }

            match req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
            {
                "allMids" => MockHttpResponse::ok_json(&json!({
                    "SOL": "93.5", "ETH": "100.0", "AVAX": "93.5", "DOGE": "100.0", "LINK": "93.5", "ARB": "100.0"
                })),
                "clearinghouseState" => {
                    // SOL (p1_l) is already flat (live_szi == 0) via HL native SL; AVAX & LINK & ETH are open;
                    // ARB appears once arb_filled_race is triggered by cancel-vs-fill race!
                    let mut positions = vec![
                        json!({ "position": { "coin": "ETH", "szi": "-10.0", "entryPx": "100.0" } }),
                        json!({ "position": { "coin": "AVAX", "szi": "10.0", "entryPx": "100.0" } }),
                        json!({ "position": { "coin": "LINK", "szi": "10.0", "entryPx": "100.0" } }),
                    ];
                    if arb_race_srv.load(std::sync::atomic::Ordering::SeqCst) {
                        positions.push(json!({ "position": { "coin": "ARB", "szi": "-10.0", "entryPx": "100.0" } }));
                    }
                    MockHttpResponse::ok_json(&json!({
                        "marginSummary": { "accountValue": "10000.0", "totalMarginUsed": "1000.0" },
                        "withdrawable": "9000.0",
                        "assetPositions": positions
                    }))
                }
                "frontendOpenOrders" => MockHttpResponse::ok_json(&json!([
                    { "coin": "DOGE", "oid": 9090u64, "isTrigger": false, "limitPx": "100.0", "sz": "10.0" },
                    { "coin": "ARB", "oid": 9091u64, "isTrigger": false, "limitPx": "100.0", "sz": "10.0" }
                ])),
                "userFillsByTime" => MockHttpResponse::ok_json(&json!([])),
                "l2Book" => MockHttpResponse::ok_json(&json!({
                    "levels": [[{ "px": "99.9", "sz": "100.0" }], [{ "px": "100.1", "sz": "100.0" }]]
                })),
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &srv.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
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

        let http = HyperliquidHttpClient::new(5);
        let alerts = AlertEngine::new(db.clone());
        let chaser = OrderChaser::new(db.clone(), http.clone(), alerts.clone());
        let monitor = PriorityMonitor::new(db.clone(), http, chaser, alerts);

        let rep = monitor.run_1s_priority_tick().unwrap();
        // 3 primary emergency SLs (p1_l, p2_l, p3_l) + 1 OPEN peer (p1_s) + 1 FilledOpen-rescued peer (p3_s) = 5 closes (+ p2_s cancelled)!
        assert_eq!(rep.stops_triggered_closed, 5);

        let r1_l = db.get_position_by_id(p1_l).unwrap().unwrap();
        let r1_s = db.get_position_by_id(p1_s).unwrap().unwrap();
        let r2_l = db.get_position_by_id(p2_l).unwrap().unwrap();
        let r2_s = db.get_position_by_id(p2_s).unwrap().unwrap();
        let r3_l = db.get_position_by_id(p3_l).unwrap().unwrap();
        let r3_s = db.get_position_by_id(p3_s).unwrap().unwrap();

        assert_eq!(r1_l.status, "CLOSED");
        assert_eq!(r1_l.exit_reason.as_deref(), Some("PROTECTIVE_STOP_LONG"));
        assert_eq!(r1_s.status, "CLOSED");
        assert_eq!(
            r1_s.exit_reason.as_deref(),
            Some(EXIT_REASON_CARRY_PEER_STOPPED)
        );

        assert_eq!(r2_l.status, "CLOSED");
        assert_eq!(r2_s.status, "CANCELLED");
        assert_eq!(
            r2_s.exit_reason.as_deref(),
            Some(EXIT_REASON_CARRY_PEER_STOPPED)
        );
        assert!(cancelled_oids.lock().contains(&9090));

        assert_eq!(r3_l.status, "CLOSED");
        assert_eq!(r3_s.status, "CLOSED");
        assert_eq!(
            r3_s.exit_reason.as_deref(),
            Some(EXIT_REASON_CARRY_PEER_STOPPED)
        );
        assert!(cancelled_oids.lock().contains(&9091));

        // ETH (asset_index 2, p1_s) had missing_sl in Phase 4A, so it MUST have been pruned before Phase 4D!
        assert!(
            !trigger_orders_placed.lock().contains(&2),
            "Phase 4D tpsl_syncs must prune OPEN carry peer (ETH) closed in Phase 4C"
        );
    }

    #[test]
    fn test_s5_priority_monitor_tradfi_risk_lifecycle_and_cooldown() {
        assert!(is_tradfi_holding("xyz:EUR-USDC", None, false, false));
        assert!(!is_tradfi_holding("BTC-USDC", None, false, false));
        assert!(!is_tradfi_holding("xyz:EUR-USDC", None, true, false));
        assert!(!is_tradfi_holding("xyz:EUR-USDC", None, false, true));

        let base_limits = RiskLimitsConfig::default();
        let tradfi_limits = base_limits.for_tradfi_sleeve();
        let fx_px = 1.10;
        let fx_bars: Vec<aegis_core::OhlcvBar> = (0..20)
            .map(|i| {
                let ts = 1_700_000_000_000 + i * 14_400_000;
                aegis_core::OhlcvBar {
                    id: i + 1,
                    asset_id: 77,
                    timeframe: "4h".to_string(),
                    timestamp_ms: ts,
                    open: fx_px,
                    high: fx_px * 1.00075,
                    low: fx_px * 0.99925,
                    close: fx_px,
                    volume: 5_000.0,
                    funding_rate: 0.0,
                    created_at_ms: ts,
                    updated_at_ms: ts,
                }
            })
            .collect();
        let tradfi_atr = crate::engine::compute_scaled_atr_from_bars_with_tradfi(
            &fx_bars,
            14,
            1.0,
            fx_px,
            tradfi_limits.protective_stop_default_pct,
            true,
        )
        .unwrap();
        let crypto_atr = crate::engine::compute_scaled_atr_from_bars_with_tradfi(
            &fx_bars,
            14,
            1.0,
            fx_px,
            base_limits.protective_stop_default_pct,
            false,
        )
        .unwrap();
        assert!((tradfi_atr - fx_px * 0.0015).abs() < 1e-9);
        assert!((crypto_atr - fx_px * 0.004).abs() < 1e-9);

        // Round 2A wide trend defaults: 5.0 ATR SL (75 bps on 15 bps FX), 1.50R BE, 0h stagnation
        assert!((tradfi_limits.protective_stop_atr_mult - 5.0).abs() < 1e-12);
        assert!((tradfi_limits.take_profit_atr_mult - 12.0).abs() < 1e-12);
        assert!((tradfi_limits.breakeven_trigger_r - 1.50).abs() < 1e-12);
        assert_eq!(tradfi_limits.stagnation_time_stop_hours, 0.0);

        let r0_wide = fx_px * 0.0075;
        let eval_no_be_no_stag = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: fx_px,
                mark_price: fx_px + r0_wide * 0.86,
                quantity: 100.0,
                current_stop_px: fx_px - r0_wide,
                current_tp_px: fx_px + r0_wide * 2.4,
                highest_price_seen: fx_px + r0_wide * 0.86,
                lowest_price_seen: fx_px,
                atr_opt: Some(tradfi_atr),
                tick_size: 0.00001,
                check_tp: true,
                held_duration_ms: Some(40 * 3_600_000),
                entry_r0: Some(r0_wide),
                is_chop_regime: false,
            },
            &tradfi_limits,
            false,
        );
        assert!(!eval_no_be_no_stag.triggered);
        assert!(!eval_no_be_no_stag.partial_tp_1r_triggered);
        assert!(eval_no_be_no_stag.new_protective_stop_px < fx_px);

        let eval_be_wide = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: fx_px,
                mark_price: fx_px + r0_wide * 1.51,
                quantity: 100.0,
                current_stop_px: fx_px - r0_wide,
                current_tp_px: fx_px + r0_wide * 2.4,
                highest_price_seen: fx_px + r0_wide * 1.51,
                lowest_price_seen: fx_px,
                atr_opt: Some(tradfi_atr),
                tick_size: 0.00001,
                check_tp: true,
                held_duration_ms: Some(1_000_000),
                entry_r0: Some(r0_wide),
                is_chop_regime: false,
            },
            &tradfi_limits,
            false,
        );
        assert!(!eval_be_wide.triggered);
        assert!(!eval_be_wide.partial_tp_1r_triggered);
        assert!(eval_be_wide.new_protective_stop_px >= fx_px);

        // Explicit tight-config overrides: 0.85R breakeven triggers while partial_tp_1r stays disabled
        let mut tight_cfg = ConfigMap::from_defaults();
        tight_cfg.insert("tradfi_stop_atr_mult", "2.0");
        tight_cfg.insert("tradfi_max_stop_pct", "0.030");
        tight_cfg.insert("tradfi_tp_atr_mult", "3.5");
        tight_cfg.insert("tradfi_max_tp_pct", "0.060");
        tight_cfg.insert("tradfi_breakeven_trigger_r", "0.85");
        tight_cfg.insert("tradfi_stagnation_time_stop_hours", "36.0");
        let tight_tradfi = RiskLimitsConfig::from_config_map(&tight_cfg).for_tradfi_sleeve();
        let r0_tight = fx_px * 0.0030;
        let eval_be_tight = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: fx_px,
                mark_price: fx_px + r0_tight * 0.86,
                quantity: 100.0,
                current_stop_px: fx_px - r0_tight,
                current_tp_px: fx_px + r0_tight * 1.75,
                highest_price_seen: fx_px + r0_tight * 0.86,
                lowest_price_seen: fx_px,
                atr_opt: Some(tradfi_atr),
                tick_size: 0.00001,
                check_tp: true,
                held_duration_ms: Some(1_000_000),
                entry_r0: Some(r0_tight),
                is_chop_regime: false,
            },
            &tight_tradfi,
            false,
        );
        assert!(!eval_be_tight.triggered);
        assert!(!eval_be_tight.partial_tp_1r_triggered);
        assert!(eval_be_tight.new_protective_stop_px >= fx_px);

        // Stop-out cooldown: 14_400s (4h) for TradFi vs 1800s (30m) for crypto
        assert_eq!(
            resolve_stop_out_cooldown(&tradfi_limits, true, 0),
            (Some("STOP_OUT"), 14_400)
        );
        assert_eq!(
            resolve_stop_out_cooldown(&base_limits, true, 0),
            (Some("STOP_OUT"), 14_400)
        );
        assert_eq!(
            resolve_stop_out_cooldown(&base_limits, false, 0),
            (Some("STOP_OUT"), 1800)
        );
    }

    #[test]
    fn test_priority_monitor_alert_templates_and_five_sleeve_resolution() {
        let mut cfg = ConfigMap::from_defaults();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("alert_instance_label", "WATCH");
        let ctx = Some(AlertContext::from_config(&cfg));

        let held_tradfi = HeldAssetView {
            position_id: 404,
            asset_id: 50,
            symbol: "xyz:NVDA-USDC".to_string(),
            coin: "xyz:NVDA".to_string(),
            client_order_id: "v2-nvda".to_string(),
            side: "LONG".to_string(),
            quantity: 10.0,
            committed_notional_usdc: 1_400.0,
            portfolio_weight: 0.14,
            entry_price: 140.0,
            mark_price: 146.0,
            protective_stop_px: 140.5,
            entry_r0: 5.0,
            protective_stop_oid: None,
            stop_distance_pct: Some(3.7),
            take_profit_px: 155.0,
            take_profit_oid: None,
            tp_distance_pct: Some(6.1),
            highest_price_seen: 146.0,
            lowest_price_seen: 139.0,
            unrealized_pnl_usdc: 60.0,
            unrealized_pnl_pct: 4.28,
            realized_pnl_usdc: 0.0,
            funding_accrued_usdc: 1.25,
            fees_paid_usdc: 0.60,
            s1_weight_contrib: 0.0,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.14,
            s4_weight_contrib: 0.0,
            latest_target_weight: 0.14,
            latest_delta_weight: 0.0,
            created_at_ms: 1_700_000_000_000,
            opened_at_ms: Some(1_700_000_050_000),
            updated_at_ms: 1_700_001_000_000,
        };
        let (w1, w2, w3, w4, w5) =
            PriorityMonitor::resolve_held_five_sleeve_weights(&held_tradfi, false);
        assert_eq!((w1, w2, w3, w4, w5), (0.0, 0.0, 0.0, 0.0, 0.14));

        let ptp_html = format_partial_tp_html(&PartialTpAlert {
            symbol: held_tradfi.symbol.clone(),
            side: OrderSide::Long,
            position_id: Some(held_tradfi.position_id),
            fill_price: 146.0,
            entry_price: 140.0,
            trimmed_qty: 4.5,
            remaining_qty: 5.5,
            trim_fraction: 0.45,
            realized_pnl_usdc: 26.80,
            realized_r: 1.2,
            new_stop_px: 140.5,
            available_cash_usdc: 9_000.0,
            s1_weight: w1,
            s2_weight: w2,
            s3_weight: w3,
            s4_weight: w4,
            s5_weight: w5,
            timestamp_ms: 1_700_001_000_000,
            ctx: ctx.clone(),
        });
        let br_tag = concat!("<", "br");
        assert!(!ptp_html.to_ascii_lowercase().contains(br_tag));
        assert!(ptp_html.starts_with("🎯 "));
        assert!(ptp_html.contains("S5 TradFi +14.0%"));
        assert!(ptp_html.contains("TESTNET·WATCH"));

        let pm_html = format_priority_monitor_alert_html(&PriorityMonitorAlert {
            recovered: false,
            severity: "CRITICAL".to_string(),
            consecutive_error_ticks: 10,
            error_count: 1,
            failed_symbols: vec!["BTC-USDC<bad>".to_string()],
            detail: "Unfilled stop <check>".to_string(),
            timestamp_ms: 1_700_001_000_000,
            ctx: ctx.clone(),
        });
        assert!(!pm_html.to_ascii_lowercase().contains(br_tag));
        assert!(pm_html.starts_with("🔴 "));
        assert!(pm_html.contains("&lt;bad&gt;"));

        let closed_html = format_position_closed_html(&PositionClosedAlert {
            symbol: held_tradfi.symbol.clone(),
            side: OrderSide::Long,
            exit_reason: "PROTECTIVE_STOP_LONG".to_string(),
            entry_price: 140.0,
            exit_price: 138.0,
            filled_qty: 10.0,
            realized_pnl_usdc: -21.0,
            available_cash_usdc: 8_600.0,
            cooldown_type: Some("STOP_OUT".to_string()),
            cooldown_seconds: 14_400,
            timestamp_ms: 1_700_003_650_000,
            position_id: Some(404),
            committed_notional_usdc: 1_400.0,
            fees_paid_usdc: 1.25,
            funding_accrued_usdc: 1.25,
            opened_at_ms: Some(1_700_000_050_000),
            s1_weight: w1,
            s2_weight: w2,
            s3_weight: w3,
            s4_weight: w4,
            s5_weight: w5,
            ctx,
        });
        assert!(!closed_html.to_ascii_lowercase().contains(br_tag));
        assert!(closed_html.starts_with("🔴 "));
        assert!(closed_html.contains("#404"));
        assert!(closed_html.contains("S5 TradFi +14.0%"));
    }
}
