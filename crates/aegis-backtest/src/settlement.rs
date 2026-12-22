//! Walk-Forward Simulation State, Fill/Stop/Funding Settlement & Live-Gate Parity (`aegis-backtest::settlement`).

use crate::config::{BacktestConfig, SleeveAttributionBreakdown};
use aegis_core::indicators::{compute_atr as core_compute_atr, timeframe_to_ms};
use aegis_core::{
    round_dp, CooldownAssetView, ExchangeAsset, OhlcvBar, OrderSide, PortfolioSnapshot,
    PositionRecord, PositionStatus, Result,
};
use aegis_risk::{
    compute_atr_from_bars, compute_atr_from_bars_with_floor, compute_covariance_matrix_30d,
    compute_initial_protective_stop_and_r0, evaluate_carry_pair_stops, evaluate_graduated_drawdown,
    extract_carry_pair_group_id, find_linked_carry_peer_position_id, is_chop_profit_lock_regime,
    resolve_stop_distance, round_to_lot, round_to_tick, CapitalLedgerState, CarryPairLegSnapshot,
    DrawdownTier, RiskEngine, StopEvaluationInput, EXIT_REASON_CARRY_PAIR_STOP,
    EXIT_REASON_CARRY_PEER_STOPPED,
};
use aegis_signals::{
    effective_early_loser_threshold, SignalCycleOutput, SleeveSignalInput, ACTION_CLOSE,
    ACTION_COOLDOWN_BLOCKED, ACTION_FLIP, ACTION_INCREASE, ACTION_OPEN_LONG, ACTION_OPEN_SHORT,
    ACTION_OVEREXTENDED_BLOCKED, ACTION_RANGE_BOTTOM_BLOCKED, ACTION_REDUCE, ACTION_REGIME_BLOCKED,
    TRIGGER_CARRY_PAIR, TRIGGER_CHOP_CARRY_RV_PAIR, TRIGGER_TRADFI_REV_CARRY,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

/// Mutable walk-forward simulation state carried across bars.
#[derive(Debug, Clone)]
pub struct SimulationState {
    pub realized_cash_equity: f64,
    pub active_positions: HashMap<i64, PositionRecord>,
    pub pending_increases: HashMap<i64, PositionRecord>,
    pub initial_limit_price_by_pid: HashMap<i64, f64>,
    pub maker_only_pids: HashSet<i64>,
    pub chop_position_pids: HashSet<i64>,
    pub carry_position_pids: HashSet<i64>,
    pub tradfi_position_pids: HashSet<i64>,
    pub partial_tp_taken_pids: HashSet<i64>,
    pub entry_regime_by_pid: HashMap<i64, String>,
    pub closed_positions: Vec<PositionRecord>,
    pub cooldown_until_ms: HashMap<i64, (i64, String, String)>,
    pub rolling_24h_equity: VecDeque<(i64, f64)>,
    pub equity_curve: Vec<PortfolioSnapshot>,
    pub bar_returns: Vec<f64>,
    pub prev_total_equity: f64,
    pub peak_equity: f64,
    pub max_drawdown_pct: f64,
    pub drawdown_tier: DrawdownTier,
    pub drawdown_high_watermark_usdc: f64,
    pub next_pos_id: i64,
    pub last_entry_ts_ms: Option<i64>,
    pub stop_out_count: usize,
    pub stagnation_stop_count: usize,
    pub cooldown_blocks: usize,
    pub profit_gate_blocks: usize,
    pub drawdown_halt_bars: usize,
    pub ruin_halted: bool,
    pub chase_abort_count: usize,
    pub ioc_escalations: usize,
    pub max_positions_blocks: usize,
    pub entry_interval_blocks: usize,
    pub max_entries_per_bar_blocks: usize,
    pub funding_defer_blocks: usize,
    pub funding_hold_cost_blocks: usize,
    pub funding_exit_defer_blocks: usize,
    pub covariance_heat_blocks: usize,
    pub partial_tp_1r_count: usize,
    pub partial_fill_count: usize,
    pub walk_cost_bps_sum: f64,
    pub walk_cost_bps_samples: usize,
    pub order_depth_ratio_sum: f64,
    pub order_depth_ratio_samples: usize,
    pub total_fees_usdc: f64,
    pub total_maker_rebates_usdc: f64,
    pub total_funding_usdc: f64,
    pub s1_attribution_usdc: f64,
    pub s2_attribution_usdc: f64,
    pub s3_attribution_usdc: f64,
    pub s4_attribution_usdc: f64,
    pub s5_attribution_usdc: f64,
    pub s5_high_watermark_usdc: f64,
    pub s5_dd_halted_bars: usize,
    pub s5_dd_cooldown_until_ms: Option<i64>,
    pub sleeve_breakdown: BTreeMap<String, SleeveAttributionBreakdown>,
    pub bar_hours_sum: f64,
    pub bar_hours_samples: usize,
    pub first_evaluated_ts_ms: Option<i64>,
    pub last_bar_close_ts_ms: Option<i64>,
}

impl SimulationState {
    pub fn new(initial_equity_usdc: f64) -> Self {
        Self {
            realized_cash_equity: initial_equity_usdc,
            active_positions: HashMap::new(),
            pending_increases: HashMap::new(),
            initial_limit_price_by_pid: HashMap::new(),
            maker_only_pids: HashSet::new(),
            chop_position_pids: HashSet::new(),
            carry_position_pids: HashSet::new(),
            tradfi_position_pids: HashSet::new(),
            partial_tp_taken_pids: HashSet::new(),
            entry_regime_by_pid: HashMap::new(),
            closed_positions: Vec::new(),
            cooldown_until_ms: HashMap::new(),
            rolling_24h_equity: VecDeque::new(),
            equity_curve: Vec::new(),
            bar_returns: Vec::new(),
            prev_total_equity: initial_equity_usdc,
            peak_equity: initial_equity_usdc,
            max_drawdown_pct: 0.0,
            drawdown_tier: DrawdownTier::Normal,
            drawdown_high_watermark_usdc: initial_equity_usdc,
            next_pos_id: 1,
            last_entry_ts_ms: None,
            stop_out_count: 0,
            stagnation_stop_count: 0,
            cooldown_blocks: 0,
            profit_gate_blocks: 0,
            drawdown_halt_bars: 0,
            ruin_halted: false,
            chase_abort_count: 0,
            ioc_escalations: 0,
            max_positions_blocks: 0,
            entry_interval_blocks: 0,
            max_entries_per_bar_blocks: 0,
            funding_defer_blocks: 0,
            funding_hold_cost_blocks: 0,
            funding_exit_defer_blocks: 0,
            covariance_heat_blocks: 0,
            partial_tp_1r_count: 0,
            partial_fill_count: 0,
            walk_cost_bps_sum: 0.0,
            walk_cost_bps_samples: 0,
            order_depth_ratio_sum: 0.0,
            order_depth_ratio_samples: 0,
            total_fees_usdc: 0.0,
            total_maker_rebates_usdc: 0.0,
            total_funding_usdc: 0.0,
            s1_attribution_usdc: 0.0,
            s2_attribution_usdc: 0.0,
            s3_attribution_usdc: 0.0,
            s4_attribution_usdc: 0.0,
            s5_attribution_usdc: 0.0,
            s5_high_watermark_usdc: 0.0,
            s5_dd_halted_bars: 0,
            s5_dd_cooldown_until_ms: None,
            sleeve_breakdown: BTreeMap::new(),
            bar_hours_sum: 0.0,
            bar_hours_samples: 0,
            first_evaluated_ts_ms: None,
            last_bar_close_ts_ms: None,
        }
    }

    pub fn active_positions_snapshot(&self) -> Vec<PositionRecord> {
        let mut out: Vec<PositionRecord> = self.active_positions.values().cloned().collect();
        out.extend(self.pending_increases.values().cloned());
        out
    }

    pub fn avg_walk_cost_bps(&self) -> f64 {
        if self.walk_cost_bps_samples > 0 {
            self.walk_cost_bps_sum / (self.walk_cost_bps_samples as f64)
        } else {
            0.0
        }
    }

    pub fn avg_order_depth_ratio(&self) -> f64 {
        if self.order_depth_ratio_samples > 0 {
            self.order_depth_ratio_sum / (self.order_depth_ratio_samples as f64)
        } else {
            0.0
        }
    }
}

/// Resolves canonical bar duration in milliseconds from `point_bars`, falling back to `config.timeframe`.
pub(crate) fn resolve_bar_duration_ms(
    point_bars: &HashMap<i64, &[OhlcvBar]>,
    config: &BacktestConfig,
) -> i64 {
    let mut best_asset_id: Option<i64> = None;
    for (&aid, bars) in point_bars {
        if !bars.is_empty() && best_asset_id.is_none_or(|cur| aid < cur) {
            best_asset_id = Some(aid);
        }
    }
    if let Some(aid) = best_asset_id {
        if let Some(bars) = point_bars.get(&aid) {
            if let Some(tf_ms) = bars.last().and_then(|b| timeframe_to_ms(&b.timeframe)) {
                return tf_ms.max(60_000);
            }
            if bars.len() >= 2 {
                let mut dts: Vec<i64> = bars
                    .windows(2)
                    .map(|w| w[1].timestamp_ms.saturating_sub(w[0].timestamp_ms))
                    .filter(|&dt| dt >= 60_000)
                    .collect();
                if !dts.is_empty() {
                    dts.sort_unstable();
                    return dts[dts.len() / 2].max(60_000);
                }
            }
        }
    }
    timeframe_to_ms(&config.timeframe)
        .unwrap_or(14_400_000)
        .max(60_000)
}

/// Computes wall-clock normalized ATR (scaled to the canonical 4h stop horizon when enabled).
pub(crate) fn resolve_bar_atr(
    bars: &[OhlcvBar],
    mark_price: f64,
    default_pct: f64,
    config: &BacktestConfig,
    bar_duration_ms: i64,
) -> f64 {
    resolve_bar_atr_for_asset(
        bars,
        mark_price,
        default_pct,
        config,
        bar_duration_ms,
        false,
    )
}

/// Computes wall-clock normalized ATR for crypto (`is_tradfi = false`, 40 bps floor) or
/// HIP-3 TradFi (`is_tradfi = true`, 10 bps floor) assets.
pub(crate) fn resolve_bar_atr_for_asset(
    bars: &[OhlcvBar],
    mark_price: f64,
    default_pct: f64,
    config: &BacktestConfig,
    bar_duration_ms: i64,
    is_tradfi: bool,
) -> f64 {
    let base_floor = if is_tradfi { 0.0010 } else { 0.004 };
    if !config.wall_clock_normalize_indicators {
        return if is_tradfi {
            compute_atr_from_bars_with_floor(bars, 14, mark_price, default_pct, base_floor)
        } else {
            compute_atr_from_bars(bars, 14, mark_price, default_pct)
        };
    }
    let bar_ms = bars
        .last()
        .and_then(|b| timeframe_to_ms(&b.timeframe))
        .unwrap_or(bar_duration_ms)
        .max(60_000);
    let bar_hours = (bar_ms as f64) / 3_600_000.0;
    if (bar_hours - 4.0).abs() < 0.05 {
        return if is_tradfi {
            compute_atr_from_bars_with_floor(bars, 14, mark_price, default_pct, base_floor)
        } else {
            compute_atr_from_bars(bars, 14, mark_price, default_pct)
        };
    }
    let mult = (4.0 / bar_hours).clamp(0.25, 16.0);
    let period = (14.0 * mult).round().clamp(2.0, 224.0) as usize;
    let scale = mult.sqrt();
    let floor_pct = base_floor / scale;
    let min_default = if is_tradfi { base_floor * 2.2 } else { 0.005 };
    let fallback_pct = default_pct.max(min_default) / (2.2 * scale);
    core_compute_atr(
        bars,
        period,
        mark_price,
        Some(floor_pct),
        Some(fallback_pct),
    ) * scale
}

/// Estimates 15-bps order-book depth in USDC from 24h volume and open interest (`v2.2`).
#[inline]
pub fn estimate_depth_15bps_usdc(asset: &ExchangeAsset) -> f64 {
    let vol_depth = if asset.day_volume_usdc.is_finite() {
        asset.day_volume_usdc.max(0.0) * 0.002
    } else {
        0.0
    };
    let oi_depth = if asset.open_interest_usdc.is_finite() {
        asset.open_interest_usdc.max(0.0) * 0.005
    } else {
        0.0
    };
    vol_depth.max(oi_depth).max(5_000.0)
}

/// Computes depth-based square-root market-impact walk cost in basis points (`v2.2`).
///
/// Preserves exact `0.0` slippage whenever `config.slippage_bps <= 0.0`.
pub fn compute_walk_cost_bps(
    asset: &ExchangeAsset,
    notional_usdc: f64,
    config: &BacktestConfig,
    is_ioc_entry: bool,
) -> f64 {
    if !config.slippage_bps.is_finite() || config.slippage_bps <= 0.0 {
        return 0.0;
    }
    let depth = estimate_depth_15bps_usdc(asset);
    let notional = if notional_usdc.is_finite() {
        notional_usdc.max(0.0)
    } else {
        0.0
    };
    let half_spread = if config.half_spread_bps.is_finite() {
        config.half_spread_bps.max(0.0)
    } else {
        1.5
    };
    let impact = if config.impact_coeff_bps.is_finite() {
        config.impact_coeff_bps.max(0.0)
    } else {
        8.0
    };
    let stress = if config.cost_stress_mult.is_finite() {
        config.cost_stress_mult.max(0.0)
    } else {
        1.0
    };
    let raw_bps = (half_spread + impact * (notional / depth).sqrt()) * stress;
    let capped = if is_ioc_entry
        && config.entry_ioc_max_slippage_bps.is_finite()
        && config.entry_ioc_max_slippage_bps > 0.0
    {
        raw_bps.min(config.entry_ioc_max_slippage_bps)
    } else {
        raw_bps
    };
    if capped.is_finite() {
        capped.max(0.0)
    } else {
        0.0
    }
}

/// Estimates per-second fractional price volatility from recent OHLCV bars (`v2.2`).
pub fn estimate_per_sec_vol(bars: &[OhlcvBar], bar_duration_ms: i64) -> f64 {
    let bar_sec = ((bar_duration_ms.max(60_000)) as f64) / 1000.0;
    let sqrt_bar_sec = bar_sec.sqrt();
    let tail_start = bars.len().saturating_sub(25);
    let mut rets = Vec::with_capacity(24);
    for w in bars[tail_start..].windows(2) {
        if w[1].timestamp_ms > w[0].timestamp_ms
            && w[0].close.is_finite()
            && w[0].close > 0.0
            && w[1].close.is_finite()
            && w[1].close > 0.0
        {
            let r = (w[1].close / w[0].close).ln();
            if r.is_finite() {
                rets.push(r);
            }
        }
    }
    let bar_vol = if rets.len() >= 2 {
        let n = rets.len() as f64;
        let mean = rets.iter().sum::<f64>() / n;
        let var = rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0);
        var.max(0.0).sqrt()
    } else if let Some(last) = bars.last() {
        if last.close.is_finite()
            && last.close > 0.0
            && last.high.is_finite()
            && last.low.is_finite()
            && last.high > last.low
        {
            ((last.high - last.low) / last.close) * 0.5
        } else {
            0.0
        }
    } else {
        0.0
    };
    let per_sec = if bar_vol.is_finite() && bar_vol > 1e-9 {
        bar_vol / sqrt_bar_sec
    } else {
        // Fallback: 65% annualized vol -> per-second vol
        0.65 / (365.0 * 86_400.0_f64).sqrt()
    };
    per_sec.clamp(1e-6, 0.01)
}

/// Computes adverse order-submission latency drift fraction on taker fills (`v2.2`).
#[inline]
pub fn compute_latency_drift_frac(
    bars: &[OhlcvBar],
    bar_duration_ms: i64,
    config: &BacktestConfig,
) -> f64 {
    if config.simulated_latency_ms <= 0
        || !config.slippage_bps.is_finite()
        || config.slippage_bps <= 0.0
    {
        return 0.0;
    }
    let per_sec_vol = estimate_per_sec_vol(bars, bar_duration_ms);
    let drift = ((config.simulated_latency_ms as f64) / 1000.0).sqrt() * per_sec_vol * 0.25;
    if drift.is_finite() {
        drift.max(0.0)
    } else {
        0.0
    }
}

/// Computes total adverse taker slippage fraction `(walk_cost + latency_drift)` and the
/// depth-based `walk_cost_bps` component (`v2.2`).
pub fn compute_taker_slippage_frac(
    asset: &ExchangeAsset,
    bars: &[OhlcvBar],
    notional_usdc: f64,
    bar_duration_ms: i64,
    config: &BacktestConfig,
    is_ioc_entry: bool,
) -> (f64, f64) {
    if !config.slippage_bps.is_finite() || config.slippage_bps <= 0.0 {
        return (0.0, 0.0);
    }
    let walk_bps = compute_walk_cost_bps(asset, notional_usdc, config, is_ioc_entry);
    let latency_frac = compute_latency_drift_frac(bars, bar_duration_ms, config);
    let mut total_frac = (walk_bps / 10_000.0) + latency_frac;
    if is_ioc_entry
        && config.entry_ioc_max_slippage_bps.is_finite()
        && config.entry_ioc_max_slippage_bps > 0.0
    {
        total_frac = total_frac.min(config.entry_ioc_max_slippage_bps / 10_000.0);
    }
    (total_frac.max(0.0), walk_bps)
}

/// Records depth-based walk cost and order-to-depth ratio telemetry on `SimulationState`.
#[inline]
fn record_fill_microstructure(
    state: &mut SimulationState,
    asset: &ExchangeAsset,
    notional_usdc: f64,
    walk_cost_bps_opt: Option<f64>,
) {
    let notional = if notional_usdc.is_finite() {
        notional_usdc.max(0.0)
    } else {
        0.0
    };
    if notional > 0.0 {
        let depth = estimate_depth_15bps_usdc(asset);
        let ratio = notional / depth;
        if ratio.is_finite() {
            state.order_depth_ratio_sum += ratio;
            state.order_depth_ratio_samples += 1;
        }
    }
    if let Some(walk_bps) = walk_cost_bps_opt.filter(|v| v.is_finite()) {
        state.walk_cost_bps_sum += walk_bps.max(0.0);
        state.walk_cost_bps_samples += 1;
    }
}

/// Computes passive maker queue-position fill fraction in `[0.25, 1.0]` from bar penetration
/// strictly past the resting limit price (`v2.2`).
pub fn compute_maker_queue_fill_fraction(side: OrderSide, limit_price: f64, bar: &OhlcvBar) -> f64 {
    let range = (bar.high - bar.low).max(0.0);
    if !range.is_finite() || range <= 1e-12 || !limit_price.is_finite() {
        return 0.25;
    }
    let penetration = match side {
        OrderSide::Long => (limit_price - bar.low).max(0.0),
        OrderSide::Short => (bar.high - limit_price).max(0.0),
    };
    let progress = (penetration / (0.5 * range)).clamp(0.0, 1.0);
    (0.25 + 0.75 * progress).clamp(0.25, 1.0)
}

/// Returns `true` when expected directional funding hold cost clears the gross-edge gate (`v2.2`).
#[inline]
pub fn passes_funding_hold_cost_gate(
    side: OrderSide,
    funding_rate_hourly: f64,
    stop_distance_pct: f64,
    tp_distance_pct: f64,
    expected_hold_hours: f64,
) -> bool {
    if !funding_rate_hourly.is_finite() {
        return true;
    }
    let adverse_hourly = (side.sign() * funding_rate_hourly).max(0.0);
    if adverse_hourly <= 0.0 {
        return true;
    }
    let stop_frac = if stop_distance_pct.is_finite() {
        (stop_distance_pct / 100.0).max(0.0)
    } else {
        0.04
    };
    let tp_frac = if tp_distance_pct.is_finite() {
        (tp_distance_pct / 100.0).max(0.0)
    } else {
        0.055
    };
    let expected_gross_edge_pct = (tp_frac * 0.44 - stop_frac * 0.56).max(0.0018);
    let hold_hours = if expected_hold_hours.is_finite() {
        expected_hold_hours.clamp(1.0, 168.0)
    } else {
        8.0
    };
    adverse_hourly * hold_hours <= 0.5 * expected_gross_edge_pct
}

/// Computes aligned attribution shares `(s1, s2, s3)` for non-carry positions.
fn compute_sleeve_shares(side: OrderSide, w_s1: f64, w_s2: f64, w_s3: f64) -> (f64, f64, f64) {
    let sign = side.sign();
    let s1_signed = w_s1 * sign;
    let s2_signed = w_s2 * sign;
    let s3_signed = w_s3 * sign;
    let abs_sum = w_s1.abs() + w_s2.abs() + w_s3.abs();
    let signed_sum = s1_signed + s2_signed + s3_signed;
    if signed_sum.abs() >= 0.25 * abs_sum && signed_sum.abs() > 1e-6 {
        return (
            s1_signed / signed_sum,
            s2_signed / signed_sum,
            s3_signed / signed_sum,
        );
    }
    let aligned_sum = s1_signed.max(0.0) + s2_signed.max(0.0) + s3_signed.max(0.0);
    if aligned_sum > 1e-6 {
        return (
            s1_signed.max(0.0) / aligned_sum,
            s2_signed.max(0.0) / aligned_sum,
            s3_signed.max(0.0) / aligned_sum,
        );
    }
    if abs_sum > 1e-6 {
        return (
            w_s1.abs() / abs_sum,
            w_s2.abs() / abs_sum,
            w_s3.abs() / abs_sum,
        );
    }
    (0.0, 0.0, 0.0)
}

/// Attributes realized or open position net PnL across Sleeves S1/S2/S3 in proportion to aligned contributions.
#[allow(clippy::too_many_arguments)]
pub fn attribute_pnl_to_sleeves(
    net_pnl: f64,
    side: OrderSide,
    w_s1: f64,
    w_s2: f64,
    w_s3: f64,
    s1_attr: &mut f64,
    s2_attr: &mut f64,
    s3_attr: &mut f64,
) {
    let (sh1, sh2, sh3) = compute_sleeve_shares(side, w_s1, w_s2, w_s3);
    *s1_attr += net_pnl * sh1;
    *s2_attr += net_pnl * sh2;
    *s3_attr += net_pnl * sh3;
}

/// Records net/gross PnL, fees, funding, and trade win counts into `s1..s5_attribution_usdc` and `sleeve_breakdown`.
#[allow(clippy::too_many_arguments)]
fn record_sleeve_attribution(
    state: &mut SimulationState,
    is_carry: bool,
    is_tradfi: bool,
    net_pnl: f64,
    gross_pnl: f64,
    fees: f64,
    funding: f64,
    side: OrderSide,
    w_s1: f64,
    w_s2: f64,
    w_s3: f64,
    count_trade: bool,
) {
    if is_tradfi {
        state.s5_attribution_usdc += net_pnl;
        let entry = state.sleeve_breakdown.entry("S5".to_string()).or_default();
        entry.net_pnl_usdc += net_pnl;
        entry.gross_pnl_usdc += gross_pnl;
        entry.fees_usdc += fees;
        entry.funding_usdc += funding;
        if count_trade {
            entry.trade_count += 1;
            if net_pnl > 0.0 {
                entry.winning_trades += 1;
            }
        }
        return;
    }
    if is_carry {
        state.s4_attribution_usdc += net_pnl;
        let entry = state.sleeve_breakdown.entry("S4".to_string()).or_default();
        entry.net_pnl_usdc += net_pnl;
        entry.gross_pnl_usdc += gross_pnl;
        entry.fees_usdc += fees;
        entry.funding_usdc += funding;
        if count_trade {
            entry.trade_count += 1;
            if net_pnl > 0.0 {
                entry.winning_trades += 1;
            }
        }
        return;
    }
    let (sh1, sh2, sh3) = compute_sleeve_shares(side, w_s1, w_s2, w_s3);
    state.s1_attribution_usdc += net_pnl * sh1;
    state.s2_attribution_usdc += net_pnl * sh2;
    state.s3_attribution_usdc += net_pnl * sh3;

    let shares = [("S1", sh1), ("S2", sh2), ("S3", sh3)];
    for (label, share) in shares {
        if share.abs() > 1e-9 {
            let entry = state.sleeve_breakdown.entry(label.to_string()).or_default();
            entry.net_pnl_usdc += net_pnl * share;
            entry.gross_pnl_usdc += gross_pnl * share;
            entry.fees_usdc += fees * share;
            entry.funding_usdc += funding * share;
        }
    }
    if count_trade {
        let dominant = shares
            .iter()
            .max_by(|a, b| a.1.abs().total_cmp(&b.1.abs()))
            .filter(|(_, s)| s.abs() > 1e-9)
            .map(|(lbl, _)| *lbl)
            .unwrap_or("S1");
        let entry = state
            .sleeve_breakdown
            .entry(dominant.to_string())
            .or_default();
        entry.trade_count += 1;
        if net_pnl > 0.0 {
            entry.winning_trades += 1;
        }
    }
}

/// Records passive maker rebate credits into `sleeve_breakdown[sleeve].maker_rebates_usdc`.
#[allow(clippy::too_many_arguments)]
fn record_sleeve_maker_rebate(
    state: &mut SimulationState,
    is_carry: bool,
    is_tradfi: bool,
    rebate_usdc: f64,
    side: OrderSide,
    w_s1: f64,
    w_s2: f64,
    w_s3: f64,
) {
    if !rebate_usdc.is_finite() || rebate_usdc <= 0.0 {
        return;
    }
    if is_tradfi {
        state
            .sleeve_breakdown
            .entry("S5".to_string())
            .or_default()
            .maker_rebates_usdc += rebate_usdc;
        return;
    }
    if is_carry {
        state
            .sleeve_breakdown
            .entry("S4".to_string())
            .or_default()
            .maker_rebates_usdc += rebate_usdc;
        return;
    }
    let (sh1, sh2, sh3) = compute_sleeve_shares(side, w_s1, w_s2, w_s3);
    for (label, share) in [("S1", sh1), ("S2", sh2), ("S3", sh3)] {
        if share.abs() > 1e-9 {
            state
                .sleeve_breakdown
                .entry(label.to_string())
                .or_default()
                .maker_rebates_usdc += rebate_usdc * share;
        }
    }
}

/// Settles a full close of an `OPEN` position, stamping `closed_at_ms` at `bar_close_ts_ms` (`R14-L22`).
#[allow(clippy::too_many_arguments)]
pub fn settle_full_close(
    mut pos: PositionRecord,
    raw_px: f64,
    exit_px: f64,
    taker_fee_bps: f64,
    bar_close_ts_ms: i64,
    reason: String,
    state: &mut SimulationState,
) -> Result<PositionRecord> {
    let side = OrderSide::parse(&pos.side)?;
    let is_carry = state.carry_position_pids.contains(&pos.id);
    let is_tradfi = state.tradfi_position_pids.contains(&pos.id);
    let gross_pnl = round_dp(
        (exit_px - pos.entry_price) * pos.filled_quantity * side.sign(),
        4,
    );
    let exit_fee = round_dp(
        exit_px * pos.filled_quantity * (taker_fee_bps / 10_000.0),
        4,
    );
    let exit_slip = round_dp((raw_px - exit_px).abs() * pos.filled_quantity, 4);
    state.realized_cash_equity += gross_pnl - exit_fee;
    state.total_fees_usdc += exit_fee;

    let total_fees = round_dp(pos.fees_paid_usdc + exit_fee, 4);
    let total_pos_net = round_dp(
        gross_pnl - exit_fee - pos.fees_paid_usdc + pos.funding_accrued_usdc,
        4,
    );
    record_sleeve_attribution(
        state,
        is_carry,
        is_tradfi,
        total_pos_net,
        gross_pnl,
        total_fees,
        pos.funding_accrued_usdc,
        side,
        pos.s1_weight_contrib,
        pos.s2_weight_contrib,
        pos.s3_weight_contrib,
        true,
    );

    pos.status = "CLOSED".to_string();
    pos.fsm_state = "CLOSED".to_string();
    pos.exit_price = Some(exit_px);
    pos.reserved_margin_usdc = 0.0;
    pos.committed_notional_usdc = 0.0;
    pos.realized_pnl_usdc = total_pos_net;
    pos.unrealized_pnl_usdc = 0.0;
    pos.fees_paid_usdc = total_fees;
    pos.slippage_paid_usdc = round_dp(pos.slippage_paid_usdc + exit_slip, 4);
    pos.closed_at_ms = Some(bar_close_ts_ms);
    pos.updated_at_ms = bar_close_ts_ms;
    pos.exit_reason = Some(reason);
    Ok(pos)
}

/// Closes an `OPEN` position (and any pending increase on the same asset) at `asset.mark_price`
/// with taker slippage + taker fee, settling `S1..S4` attribution before clearing PID tracking.
#[allow(clippy::too_many_arguments)]
fn close_open_position_at_mark(
    aid: i64,
    asset: &ExchangeAsset,
    bars: &[OhlcvBar],
    bar_duration_ms: i64,
    bar_close_ts_ms: i64,
    reason: &str,
    config: &BacktestConfig,
    state: &mut SimulationState,
) -> Result<bool> {
    if let Some(inc) = state.pending_increases.remove(&aid) {
        clear_pid_tracking(state, inc.id);
    }
    let Some(pos) = state.active_positions.remove(&aid) else {
        return Ok(false);
    };
    if PositionStatus::parse(&pos.status) != PositionStatus::Open {
        state.active_positions.insert(aid, pos);
        return Ok(false);
    }
    let pid = pos.id;
    let side = OrderSide::parse(&pos.side)?;
    let tick_floor = asset.tick_size.max(1e-8);
    let raw_px = asset.mark_price;
    let exit_notional = (raw_px * pos.filled_quantity).abs();
    let (slip, walk_bps) =
        compute_taker_slippage_frac(asset, bars, exit_notional, bar_duration_ms, config, false);
    let exit_px = round_dp((raw_px * (1.0 - side.sign() * slip)).max(tick_floor), 8);
    let closed = settle_full_close(
        pos,
        raw_px,
        exit_px,
        config.taker_fee_bps,
        bar_close_ts_ms,
        reason.to_string(),
        state,
    )?;
    clear_pid_tracking(state, pid);
    record_fill_microstructure(state, asset, exit_notional, Some(walk_bps));
    state.closed_positions.push(closed);
    Ok(true)
}

/// Settles a partial reduction (`ACTION_REDUCE`) of an `OPEN` position, recording a synthetic closed child record.
#[allow(clippy::too_many_arguments)]
pub fn settle_partial_reduce(
    pos: &mut PositionRecord,
    asset: &ExchangeAsset,
    trim_qty: f64,
    side: OrderSide,
    slip: f64,
    taker_fee_bps: f64,
    bar_close_ts_ms: i64,
    total_equity_usdc: f64,
    state: &mut SimulationState,
) {
    settle_partial_reduce_with_reason(
        pos,
        asset,
        trim_qty,
        side,
        slip,
        taker_fee_bps,
        bar_close_ts_ms,
        total_equity_usdc,
        ACTION_REDUCE,
        state,
    );
}

/// Settles a partial reduction with an explicit `exit_reason` (e.g. `ACTION_REDUCE` or `PARTIAL_TP_1R`).
#[allow(clippy::too_many_arguments)]
pub fn settle_partial_reduce_with_reason(
    pos: &mut PositionRecord,
    asset: &ExchangeAsset,
    trim_qty: f64,
    side: OrderSide,
    slip: f64,
    fee_bps: f64,
    bar_close_ts_ms: i64,
    total_equity_usdc: f64,
    exit_reason: &str,
    state: &mut SimulationState,
) {
    let tick_floor = asset.tick_size.max(1e-8);
    let is_carry = state.carry_position_pids.contains(&pos.id);
    let is_tradfi = state.tradfi_position_pids.contains(&pos.id);
    let frac = (trim_qty / pos.filled_quantity.max(1e-12)).clamp(0.0, 1.0);
    let alloc_entry_fee = round_dp(pos.fees_paid_usdc * frac, 4);
    let alloc_funding = round_dp(pos.funding_accrued_usdc * frac, 4);
    let raw_px = asset.mark_price;
    let exit_px = round_dp((raw_px * (1.0 - side.sign() * slip)).max(tick_floor), 8);
    let gross_pnl = round_dp((exit_px - pos.entry_price) * trim_qty * side.sign(), 4);
    let exit_fee = round_dp(exit_px * trim_qty * (fee_bps / 10_000.0), 4);
    let exit_slip = round_dp((raw_px - exit_px).abs() * trim_qty, 4);
    state.realized_cash_equity += gross_pnl - exit_fee;
    state.total_fees_usdc += exit_fee;

    let partial_fees = round_dp(alloc_entry_fee + exit_fee, 4);
    let partial_net = round_dp(gross_pnl - exit_fee - alloc_entry_fee + alloc_funding, 4);
    record_sleeve_attribution(
        state,
        is_carry,
        is_tradfi,
        partial_net,
        gross_pnl,
        partial_fees,
        alloc_funding,
        side,
        pos.s1_weight_contrib,
        pos.s2_weight_contrib,
        pos.s3_weight_contrib,
        true,
    );

    let mut partial_closed = pos.clone();
    partial_closed.id = state.next_pos_id;
    state.next_pos_id += 1;
    if let Some(regime) = state.entry_regime_by_pid.get(&pos.id).cloned() {
        state.entry_regime_by_pid.insert(partial_closed.id, regime);
    }
    partial_closed.client_order_id = format!("{}-trim-{}", pos.client_order_id, partial_closed.id);
    partial_closed.status = "CLOSED".to_string();
    partial_closed.fsm_state = "CLOSED".to_string();
    partial_closed.exit_price = Some(exit_px);
    partial_closed.requested_quantity = trim_qty;
    partial_closed.filled_quantity = trim_qty;
    partial_closed.reserved_margin_usdc = 0.0;
    partial_closed.committed_notional_usdc = 0.0;
    partial_closed.realized_pnl_usdc = partial_net;
    partial_closed.unrealized_pnl_usdc = 0.0;
    partial_closed.fees_paid_usdc = partial_fees;
    partial_closed.funding_accrued_usdc = alloc_funding;
    partial_closed.slippage_paid_usdc = exit_slip;
    partial_closed.closed_at_ms = Some(bar_close_ts_ms);
    partial_closed.updated_at_ms = bar_close_ts_ms;
    partial_closed.exit_reason = Some(exit_reason.to_string());
    state.closed_positions.push(partial_closed);

    pos.filled_quantity = round_dp(pos.filled_quantity - trim_qty, 8);
    pos.requested_quantity = pos.filled_quantity;
    pos.committed_notional_usdc = round_dp(pos.entry_price * pos.filled_quantity, 4);
    pos.fees_paid_usdc = round_dp(pos.fees_paid_usdc - alloc_entry_fee, 4);
    pos.funding_accrued_usdc = round_dp(pos.funding_accrued_usdc - alloc_funding, 4);
    if total_equity_usdc > 1e-6 {
        pos.portfolio_weight = round_dp(
            (pos.entry_price * pos.filled_quantity / total_equity_usdc) * side.sign(),
            4,
        );
    }
    pos.unrealized_pnl_usdc = round_dp(
        (asset.mark_price - pos.entry_price) * pos.filled_quantity * side.sign(),
        4,
    );
    pos.updated_at_ms = bar_close_ts_ms;
}

/// Step 1: Promotes resting `WORKING` orders (and `pending_increases`) whose limit price falls inside `[cur_bar.low, cur_bar.high]`.
pub fn fill_working_orders(
    point_assets: &[ExchangeAsset],
    point_bars: &HashMap<i64, &[OhlcvBar]>,
    cur_bars_by_asset: &HashMap<i64, &OhlcvBar>,
    bar_open_ts_ms: i64,
    maker_fee_bps: f64,
    risk_engine: &RiskEngine,
    state: &mut SimulationState,
) -> Result<HashSet<i64>> {
    let default_cfg = BacktestConfig {
        maker_fee_bps,
        ..BacktestConfig::default()
    };
    let bar_duration_ms = resolve_bar_duration_ms(point_bars, &default_cfg);
    fill_working_orders_with_config(
        point_assets,
        point_bars,
        cur_bars_by_asset,
        bar_open_ts_ms,
        bar_duration_ms,
        maker_fee_bps,
        &default_cfg,
        risk_engine,
        state,
    )
}

/// Config-aware variant of [`fill_working_orders`] supporting wall-clock normalized ATR stops and `entry_r0` pinning.
#[allow(clippy::too_many_arguments)]
pub fn fill_working_orders_with_config(
    point_assets: &[ExchangeAsset],
    point_bars: &HashMap<i64, &[OhlcvBar]>,
    cur_bars_by_asset: &HashMap<i64, &OhlcvBar>,
    bar_open_ts_ms: i64,
    bar_duration_ms: i64,
    maker_fee_bps: f64,
    config: &BacktestConfig,
    risk_engine: &RiskEngine,
    state: &mut SimulationState,
) -> Result<HashSet<i64>> {
    let _ = maker_fee_bps;
    let active_list = state.active_positions_snapshot();
    let pre_ledger = risk_engine.evaluate_ledger(state.realized_cash_equity, &active_list);
    let chop_risk = (!state.chop_position_pids.is_empty())
        .then(|| RiskEngine::new(risk_engine.limits.for_chop_carry_rv()));
    let carry_risk = (!state.carry_position_pids.is_empty())
        .then(|| RiskEngine::new(risk_engine.limits.for_carry_pair()));
    let tradfi_risk = (!state.tradfi_position_pids.is_empty())
        .then(|| RiskEngine::new(risk_engine.limits.for_tradfi_sleeve()));
    let mut just_opened_assets = HashSet::new();

    for asset in point_assets {
        let Some(cur_bar) = cur_bars_by_asset.get(&asset.id) else {
            continue;
        };
        if let Some(pos) = state.active_positions.get_mut(&asset.id) {
            if PositionStatus::parse(&pos.status) == PositionStatus::Working
                && pos.entry_price >= cur_bar.low
                && pos.entry_price <= cur_bar.high
            {
                let side = OrderSide::parse(&pos.side)?;
                let is_chop = state.chop_position_pids.contains(&pos.id);
                let is_carry = state.carry_position_pids.contains(&pos.id);
                let is_tradfi = state.tradfi_position_pids.contains(&pos.id);
                let is_maker_only = state.maker_only_pids.contains(&pos.id);

                // Queue-position partial fills on passive maker_only orders (`v2.2`)
                let orig_qty = pos.requested_quantity;
                let mut eff_qty = orig_qty;
                let mut was_partial_fill = false;
                if config.enable_queue_partial_fills && is_maker_only && orig_qty > 0.0 {
                    let fill_frac =
                        compute_maker_queue_fill_fraction(side, pos.entry_price, cur_bar);
                    if fill_frac < 1.0 - 1e-9 {
                        let rounded = round_to_lot(orig_qty * fill_frac, asset.lot_step_size);
                        let min_lot = asset.lot_step_size.max(1e-8).min(orig_qty);
                        eff_qty = rounded.max(min_lot).min(orig_qty);
                        if eff_qty < orig_qty - 1e-12 {
                            let scale = (eff_qty / orig_qty).clamp(0.0, 1.0);
                            pos.requested_quantity = eff_qty;
                            pos.portfolio_weight = round_dp(pos.portfolio_weight * scale, 4);
                            pos.s1_weight_contrib = round_dp(pos.s1_weight_contrib * scale, 4);
                            pos.s2_weight_contrib = round_dp(pos.s2_weight_contrib * scale, 4);
                            pos.s3_weight_contrib = round_dp(pos.s3_weight_contrib * scale, 4);
                            was_partial_fill = true;
                        }
                    }
                }

                let (eff_risk_ref, atr_opt) = if is_chop {
                    (
                        chop_risk
                            .as_ref()
                            .expect("chop_risk built when chop_position_pids is non-empty"),
                        None,
                    )
                } else if is_carry {
                    (
                        carry_risk
                            .as_ref()
                            .expect("carry_risk built when carry_position_pids is non-empty"),
                        None,
                    )
                } else if is_tradfi {
                    let eff_tradfi_risk = tradfi_risk
                        .as_ref()
                        .expect("tradfi_risk built when tradfi_position_pids is non-empty");
                    let bars = point_bars.get(&asset.id).copied().unwrap_or(&[]);
                    let atr = resolve_bar_atr_for_asset(
                        bars,
                        asset.mark_price,
                        eff_tradfi_risk.limits.protective_stop_default_pct,
                        config,
                        bar_duration_ms,
                        true,
                    );
                    (eff_tradfi_risk, Some(atr))
                } else {
                    let bars = point_bars.get(&asset.id).copied().unwrap_or(&[]);
                    let atr = resolve_bar_atr(
                        bars,
                        asset.mark_price,
                        risk_engine.limits.protective_stop_default_pct,
                        config,
                        bar_duration_ms,
                    );
                    (risk_engine, Some(atr))
                };
                let commit = eff_risk_ref.confirm_order_fill_to_open(
                    side,
                    pos.entry_price,
                    eff_qty,
                    pos.reserved_margin_usdc,
                    true,
                    asset.tick_size,
                    atr_opt,
                    &pre_ledger,
                );
                let (init_stop_px, canonical_r0) = compute_initial_protective_stop_and_r0(
                    side,
                    pos.entry_price,
                    atr_opt,
                    asset.tick_size,
                    &eff_risk_ref.limits,
                );
                let fill_ts = bar_open_ts_ms.max(pos.created_at_ms);
                let filled_notional = commit.committed_notional_usdc;
                let filled_pid = pos.id;
                pos.status = "OPEN".to_string();
                pos.fsm_state = "FILLED_OPEN".to_string();
                pos.filled_quantity = commit.filled_quantity;
                pos.reserved_margin_usdc = 0.0;
                pos.committed_notional_usdc = commit.committed_notional_usdc;
                pos.protective_stop_px = init_stop_px;
                pos.entry_r0 = resolve_frozen_entry_r0(
                    pos.entry_price,
                    init_stop_px,
                    canonical_r0,
                    &eff_risk_ref.limits,
                );
                pos.take_profit_px = commit.take_profit_px;
                pos.fees_paid_usdc += commit.fees_paid_usdc;
                pos.opened_at_ms = Some(fill_ts);
                pos.updated_at_ms = fill_ts;
                let (w1, w2, w3) = (
                    pos.s1_weight_contrib,
                    pos.s2_weight_contrib,
                    pos.s3_weight_contrib,
                );
                state.initial_limit_price_by_pid.remove(&filled_pid);
                state.maker_only_pids.remove(&filled_pid);
                state.realized_cash_equity -= commit.fees_paid_usdc;
                state.total_fees_usdc += commit.fees_paid_usdc;
                let rebate_bps = config.effective_maker_rebate_bps();
                if rebate_bps > 0.0 {
                    let rebate_usdc = round_dp(filled_notional * (rebate_bps / 10_000.0), 4);
                    state.total_maker_rebates_usdc += rebate_usdc;
                    record_sleeve_maker_rebate(
                        state,
                        is_carry,
                        is_tradfi,
                        rebate_usdc,
                        side,
                        w1,
                        w2,
                        w3,
                    );
                }
                if was_partial_fill {
                    state.partial_fill_count += 1;
                }
                record_fill_microstructure(state, asset, filled_notional, None);
                just_opened_assets.insert(asset.id);
            }
        }

        let inc_fills = state
            .pending_increases
            .get(&asset.id)
            .is_some_and(|inc| inc.entry_price >= cur_bar.low && inc.entry_price <= cur_bar.high);
        if inc_fills {
            if let Some(inc) = state.pending_increases.remove(&asset.id) {
                let inc_was_maker_only = state.maker_only_pids.remove(&inc.id);
                state.initial_limit_price_by_pid.remove(&inc.id);
                let inc_is_chop = state.chop_position_pids.remove(&inc.id);
                let inc_is_carry = state.carry_position_pids.remove(&inc.id);
                let inc_is_tradfi = state.tradfi_position_pids.remove(&inc.id);
                let inc_side = OrderSide::parse(&inc.side).ok();
                let mut add_qty = inc.requested_quantity.max(0.0);
                let mut inc_partial_scale = 1.0;
                if config.enable_queue_partial_fills && inc_was_maker_only && add_qty > 0.0 {
                    if let Some(side) = inc_side {
                        let fill_frac =
                            compute_maker_queue_fill_fraction(side, inc.entry_price, cur_bar);
                        if fill_frac < 1.0 - 1e-9 {
                            let rounded = round_to_lot(add_qty * fill_frac, asset.lot_step_size);
                            let min_lot = asset.lot_step_size.max(1e-8).min(add_qty);
                            let eff = rounded.max(min_lot).min(add_qty);
                            if eff < add_qty - 1e-12 {
                                inc_partial_scale = (eff / add_qty).clamp(0.0, 1.0);
                                add_qty = eff;
                                state.partial_fill_count += 1;
                            }
                        }
                    }
                }
                let mut merged_notional_opt = None;
                if let Some(pos) = state.active_positions.get_mut(&asset.id) {
                    if PositionStatus::parse(&pos.status) == PositionStatus::Open {
                        if inc_is_chop {
                            state.chop_position_pids.insert(pos.id);
                        }
                        if inc_is_carry {
                            state.carry_position_pids.insert(pos.id);
                        }
                        if inc_is_tradfi {
                            state.tradfi_position_pids.insert(pos.id);
                        }
                        let old_qty = pos.filled_quantity.max(0.0);
                        let new_qty = round_dp(old_qty + add_qty, 8);
                        if new_qty > 0.0 {
                            let old_notional = pos.entry_price * old_qty;
                            let add_notional = inc.entry_price * add_qty;
                            let tot_notional = (old_notional + add_notional).max(1e-8);
                            let add_fee = round_dp(
                                add_notional * (config.effective_maker_fee_bps() / 10_000.0),
                                4,
                            );
                            pos.entry_price = round_dp(tot_notional / new_qty, 8);
                            if pos.entry_r0 <= 0.0 && pos.protective_stop_px > 0.0 {
                                pos.entry_r0 = (pos.entry_price - pos.protective_stop_px).abs();
                            }
                            pos.filled_quantity = new_qty;
                            pos.requested_quantity = new_qty;
                            pos.committed_notional_usdc = round_dp(tot_notional, 4);
                            pos.fees_paid_usdc = round_dp(pos.fees_paid_usdc + add_fee, 4);
                            pos.s1_weight_contrib = round_dp(
                                (pos.s1_weight_contrib * old_notional
                                    + inc.s1_weight_contrib * inc_partial_scale * add_notional)
                                    / tot_notional,
                                4,
                            );
                            pos.s2_weight_contrib = round_dp(
                                (pos.s2_weight_contrib * old_notional
                                    + inc.s2_weight_contrib * inc_partial_scale * add_notional)
                                    / tot_notional,
                                4,
                            );
                            pos.s3_weight_contrib = round_dp(
                                (pos.s3_weight_contrib * old_notional
                                    + inc.s3_weight_contrib * inc_partial_scale * add_notional)
                                    / tot_notional,
                                4,
                            );
                            pos.portfolio_weight = round_dp(
                                pos.portfolio_weight + inc.portfolio_weight * inc_partial_scale,
                                4,
                            );
                            pos.updated_at_ms = bar_open_ts_ms.max(inc.created_at_ms);
                            state.realized_cash_equity -= add_fee;
                            state.total_fees_usdc += add_fee;
                            merged_notional_opt = Some(add_notional);
                        }
                    }
                }
                if let Some(add_notional) = merged_notional_opt {
                    let rebate_bps = config.effective_maker_rebate_bps();
                    if rebate_bps > 0.0 {
                        let rebate_usdc = round_dp(add_notional * (rebate_bps / 10_000.0), 4);
                        state.total_maker_rebates_usdc += rebate_usdc;
                        if let Some(side) = inc_side {
                            record_sleeve_maker_rebate(
                                state,
                                inc_is_carry,
                                inc_is_tradfi,
                                rebate_usdc,
                                side,
                                inc.s1_weight_contrib * inc_partial_scale,
                                inc.s2_weight_contrib * inc_partial_scale,
                                inc.s3_weight_contrib * inc_partial_scale,
                            );
                        }
                    }
                    record_fill_microstructure(state, asset, add_notional, None);
                }
            }
        }
    }

    Ok(just_opened_assets)
}

/// Step 2: Accrues mark-notional funding (`R14-L22`), checks conservative intra-bar SL/TP,
/// evaluates [`RiskEngine::evaluate_1s_position_lifecycle`] (stagnation time-stop + BE + Chandelier ratchet),
/// and stamps stop/TP/stagnation closes at `bar_close_ts_ms`.
#[allow(clippy::too_many_arguments)]
pub fn process_intrabar_stops_and_funding(
    point_assets: &[ExchangeAsset],
    point_bars: &HashMap<i64, &[OhlcvBar]>,
    cur_bars_by_asset: &HashMap<i64, &OhlcvBar>,
    just_opened_assets: &HashSet<i64>,
    bar_close_ts_ms: i64,
    bar_duration_ms: i64,
    bar_hours: f64,
    config: &BacktestConfig,
    risk_engine: &RiskEngine,
    state: &mut SimulationState,
) -> Result<()> {
    let chop_risk = (!state.chop_position_pids.is_empty())
        .then(|| RiskEngine::new(risk_engine.limits.for_chop_carry_rv()));
    let carry_risk = (!state.carry_position_pids.is_empty())
        .then(|| RiskEngine::new(risk_engine.limits.for_carry_pair()));
    let tradfi_risk = (!state.tradfi_position_pids.is_empty())
        .then(|| RiskEngine::new(risk_engine.limits.for_tradfi_sleeve()));
    // Strictly causal chop-regime lookup from the PRIOR closed bar (zero lookahead).
    let is_chop_regime = state
        .equity_curve
        .last()
        .map(|s| is_chop_profit_lock_regime(&s.market_regime_label))
        .unwrap_or(false);
    let asset_by_id: HashMap<i64, &ExchangeAsset> =
        point_assets.iter().map(|a| (a.id, a)).collect();
    struct StoppedAssetClose {
        asset_id: i64,
        symbol: String,
        raw_px: f64,
        fill_px: f64,
        reason: String,
        cooldown_ms: i64,
        walk_cost_bps: f64,
        exit_notional: f64,
    }
    let mut stopped_assets: Vec<StoppedAssetClose> = Vec::new();
    // (asset_id, side, fraction)
    let mut partial_tp_assets: Vec<(i64, OrderSide, f64)> = Vec::new();

    for asset in point_assets {
        let Some(pos) = state.active_positions.get_mut(&asset.id) else {
            continue;
        };
        if PositionStatus::parse(&pos.status) != PositionStatus::Open {
            continue;
        }
        let Some(cur_bar) = cur_bars_by_asset.get(&asset.id) else {
            continue;
        };
        let side = OrderSide::parse(&pos.side)?;
        let is_chop = state.chop_position_pids.contains(&pos.id);
        let is_carry = state.carry_position_pids.contains(&pos.id);
        let is_tradfi = state.tradfi_position_pids.contains(&pos.id);
        let bars = point_bars.get(&asset.id).copied().unwrap_or(&[]);
        let (eval_risk, atr_opt) = if is_chop {
            (
                chop_risk
                    .as_ref()
                    .expect("chop_risk built when chop_position_pids is non-empty"),
                None,
            )
        } else if is_carry {
            (
                carry_risk
                    .as_ref()
                    .expect("carry_risk built when carry_position_pids is non-empty"),
                None,
            )
        } else if is_tradfi {
            let eff_tradfi_risk = tradfi_risk
                .as_ref()
                .expect("tradfi_risk built when tradfi_position_pids is non-empty");
            let atr = resolve_bar_atr_for_asset(
                bars,
                asset.mark_price,
                eff_tradfi_risk.limits.protective_stop_default_pct,
                config,
                bar_duration_ms,
                true,
            );
            (eff_tradfi_risk, Some(atr))
        } else {
            let atr = resolve_bar_atr(
                bars,
                asset.mark_price,
                risk_engine.limits.protective_stop_default_pct,
                config,
                bar_duration_ms,
            );
            (risk_engine, Some(atr))
        };

        // R14-L22: Charge/credit funding on live mark notional `(mark * qty).abs()`, not initial entry notional.
        if !just_opened_assets.contains(&asset.id) {
            let mark_notional = (asset.mark_price * pos.filled_quantity).abs();
            let funding_cash = round_dp(
                -side.sign() * asset.funding_rate_hourly * bar_hours * mark_notional,
                4,
            );
            pos.funding_accrued_usdc = round_dp(pos.funding_accrued_usdc + funding_cash, 4);
            state.realized_cash_equity += funding_cash;
            state.total_funding_usdc += funding_cash;
        }

        let tick_floor = asset.tick_size.max(1e-8);
        let intrabar_hit = match side {
            OrderSide::Long => {
                if pos.protective_stop_px > 0.0 && cur_bar.low <= pos.protective_stop_px {
                    let raw_px = if cur_bar.open < pos.protective_stop_px {
                        cur_bar.open
                    } else {
                        pos.protective_stop_px
                    };
                    let exit_notional = (raw_px * pos.filled_quantity).abs();
                    let (slip, walk_bps) = compute_taker_slippage_frac(
                        asset,
                        bars,
                        exit_notional,
                        bar_duration_ms,
                        config,
                        false,
                    );
                    let fill_px = round_dp((raw_px * (1.0 - slip)).max(tick_floor), 8);
                    Some((
                        raw_px,
                        fill_px,
                        "PROTECTIVE_STOP_LONG".to_string(),
                        eval_risk.limits.stop_out_cooldown_sec * 1000,
                        walk_bps,
                        exit_notional,
                    ))
                } else if !is_carry
                    && pos.take_profit_px > 0.0
                    && cur_bar.high >= pos.take_profit_px
                {
                    let raw_px = if cur_bar.open > pos.take_profit_px {
                        cur_bar.open
                    } else {
                        pos.take_profit_px
                    };
                    let exit_notional = (raw_px * pos.filled_quantity).abs();
                    let (slip, walk_bps) = compute_taker_slippage_frac(
                        asset,
                        bars,
                        exit_notional,
                        bar_duration_ms,
                        config,
                        false,
                    );
                    let fill_px = round_dp((raw_px * (1.0 - slip)).max(tick_floor), 8);
                    Some((
                        raw_px,
                        fill_px,
                        "TAKE_PROFIT_LONG".to_string(),
                        0,
                        walk_bps,
                        exit_notional,
                    ))
                } else {
                    None
                }
            }
            OrderSide::Short => {
                if pos.protective_stop_px > 0.0 && cur_bar.high >= pos.protective_stop_px {
                    let raw_px = if cur_bar.open > pos.protective_stop_px {
                        cur_bar.open
                    } else {
                        pos.protective_stop_px
                    };
                    let exit_notional = (raw_px * pos.filled_quantity).abs();
                    let (slip, walk_bps) = compute_taker_slippage_frac(
                        asset,
                        bars,
                        exit_notional,
                        bar_duration_ms,
                        config,
                        false,
                    );
                    let fill_px = round_dp((raw_px * (1.0 + slip)).max(tick_floor), 8);
                    Some((
                        raw_px,
                        fill_px,
                        "PROTECTIVE_STOP_SHORT".to_string(),
                        eval_risk.limits.stop_out_cooldown_sec * 1000,
                        walk_bps,
                        exit_notional,
                    ))
                } else if !is_carry && pos.take_profit_px > 0.0 && cur_bar.low <= pos.take_profit_px
                {
                    let raw_px = if cur_bar.open < pos.take_profit_px {
                        cur_bar.open
                    } else {
                        pos.take_profit_px
                    };
                    let exit_notional = (raw_px * pos.filled_quantity).abs();
                    let (slip, walk_bps) = compute_taker_slippage_frac(
                        asset,
                        bars,
                        exit_notional,
                        bar_duration_ms,
                        config,
                        false,
                    );
                    let fill_px = round_dp((raw_px * (1.0 + slip)).max(tick_floor), 8);
                    Some((
                        raw_px,
                        fill_px,
                        "TAKE_PROFIT_SHORT".to_string(),
                        0,
                        walk_bps,
                        exit_notional,
                    ))
                } else {
                    None
                }
            }
        };

        if let Some((raw_px, fill_px, reason, cd_ms, walk_bps, exit_notional)) = intrabar_hit {
            pos.current_price = cur_bar.close;
            pos.highest_price_seen = pos.highest_price_seen.max(cur_bar.high);
            pos.lowest_price_seen = if pos.lowest_price_seen > 0.0 {
                pos.lowest_price_seen.min(cur_bar.low)
            } else {
                cur_bar.low
            };
            pos.updated_at_ms = bar_close_ts_ms;
            stopped_assets.push(StoppedAssetClose {
                asset_id: asset.id,
                symbol: asset.symbol.clone(),
                raw_px,
                fill_px,
                reason,
                cooldown_ms: cd_ms,
                walk_cost_bps: walk_bps,
                exit_notional,
            });
            continue;
        }

        let bar_high = pos.highest_price_seen.max(cur_bar.high);
        let bar_low = if pos.lowest_price_seen > 0.0 {
            pos.lowest_price_seen.min(cur_bar.low)
        } else {
            cur_bar.low
        };
        let carry_earning = is_chop
            && aegis_risk::is_earning_chop_carry(
                side,
                asset.funding_rate_hourly,
                eval_risk.limits.chop_carry_hold_min_rate_hourly,
            );
        let held_duration_ms = if carry_earning || is_carry {
            None
        } else {
            pos.opened_at_ms
                .map(|opened| bar_close_ts_ms.saturating_sub(opened))
        };
        let entry_r0 = (pos.entry_r0 > 0.0).then_some(pos.entry_r0);

        // ME-2 Step 1: Evaluate lifecycle at the bar's favorable extremum (`high` for LONG, `low` for SHORT)
        // so Chandelier / breakeven ratcheting captures intra-bar MFE before pullback to close.
        let fav_extremum = match side {
            OrderSide::Long => cur_bar.high,
            OrderSide::Short => cur_bar.low,
        };
        let step1_eval = eval_risk.evaluate_1s_position_lifecycle(&StopEvaluationInput {
            side,
            entry_price: pos.entry_price,
            mark_price: fav_extremum,
            quantity: pos.filled_quantity,
            current_stop_px: pos.protective_stop_px,
            current_tp_px: pos.take_profit_px,
            highest_price_seen: bar_high,
            lowest_price_seen: bar_low,
            atr_opt,
            tick_size: asset.tick_size,
            check_tp: false,
            held_duration_ms: None,
            entry_r0,
            is_chop_regime,
        });

        // ME-2 Step 2: Check whether bar close breached the newly ratcheted stop (or stagnation/close TP/1R partial TP).
        let already_partial =
            is_chop || is_carry || is_tradfi || state.partial_tp_taken_pids.contains(&pos.id);
        let stop_eval = eval_risk.evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side,
                entry_price: pos.entry_price,
                mark_price: asset.mark_price,
                quantity: pos.filled_quantity,
                current_stop_px: step1_eval.new_protective_stop_px,
                current_tp_px: step1_eval.take_profit_px,
                highest_price_seen: bar_high.max(step1_eval.highest_price_seen),
                lowest_price_seen: if bar_low > 0.0 {
                    bar_low.min(step1_eval.lowest_price_seen)
                } else {
                    step1_eval.lowest_price_seen
                },
                atr_opt,
                tick_size: asset.tick_size,
                check_tp: !is_carry,
                held_duration_ms,
                entry_r0,
                is_chop_regime,
            },
            already_partial,
        );

        pos.current_price = asset.mark_price;
        pos.highest_price_seen = stop_eval.highest_price_seen;
        pos.lowest_price_seen = stop_eval.lowest_price_seen;
        pos.protective_stop_px = stop_eval.new_protective_stop_px;
        pos.take_profit_px = stop_eval.take_profit_px;
        pos.unrealized_pnl_usdc = stop_eval.unrealized_pnl_usdc;
        pos.updated_at_ms = bar_close_ts_ms;

        if stop_eval.triggered {
            let reason = stop_eval
                .exit_reason
                .unwrap_or_else(|| "PROTECTIVE_STOP".to_string());
            let raw_px = if reason.starts_with("PROTECTIVE_STOP") {
                step1_eval.new_protective_stop_px
            } else {
                asset.mark_price
            };
            let exit_notional = (raw_px * pos.filled_quantity).abs();
            let (slip, walk_bps) = compute_taker_slippage_frac(
                asset,
                bars,
                exit_notional,
                bar_duration_ms,
                config,
                false,
            );
            let fill_px = round_dp((raw_px * (1.0 - side.sign() * slip)).max(tick_floor), 8);
            stopped_assets.push(StoppedAssetClose {
                asset_id: asset.id,
                symbol: asset.symbol.clone(),
                raw_px,
                fill_px,
                reason,
                cooldown_ms: stop_eval.cooldown_duration_ms,
                walk_cost_bps: walk_bps,
                exit_notional,
            });
        } else if !is_chop && !is_carry && !is_tradfi && stop_eval.partial_tp_1r_triggered {
            partial_tp_assets.push((asset.id, side, eval_risk.limits.partial_tp_1r_fraction));
        }
    }

    // Execute 1R partial profit-taking trims on qualifying surviving directional OPEN holdings
    if !partial_tp_assets.is_empty() {
        let cur_ledger = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        for (aid, side, frac) in partial_tp_assets {
            let Some(&asset) = asset_by_id.get(&aid) else {
                continue;
            };
            let Some(mut pos) = state.active_positions.remove(&aid) else {
                continue;
            };
            let pos_notional = (asset.mark_price * pos.filled_quantity).abs();
            let min_notional = risk_engine.limits.min_order_notional_usdc;
            if pos_notional >= 2.0 * min_notional {
                let trim_qty = round_to_lot(
                    pos.filled_quantity * frac.clamp(0.10, 0.75),
                    asset.lot_step_size,
                );
                let rem_qty = (pos.filled_quantity - trim_qty).max(0.0);
                if trim_qty > 0.0
                    && rem_qty > asset.lot_step_size * 0.5
                    && trim_qty * asset.mark_price >= min_notional
                    && rem_qty * asset.mark_price >= min_notional
                {
                    let trim_notional = (asset.mark_price * trim_qty).abs();
                    let is_tradfi = state.tradfi_position_pids.contains(&pos.id);
                    let (w1, w2, w3) = (
                        pos.s1_weight_contrib,
                        pos.s2_weight_contrib,
                        pos.s3_weight_contrib,
                    );
                    state.partial_tp_taken_pids.insert(pos.id);
                    state.partial_tp_1r_count += 1;
                    // Passive reduce-only partial TP at 1R (signed net maker fee, zero taker walk slippage)
                    settle_partial_reduce_with_reason(
                        &mut pos,
                        asset,
                        trim_qty,
                        side,
                        0.0,
                        config.effective_maker_fee_bps(),
                        bar_close_ts_ms,
                        cur_ledger.total_equity_usdc,
                        "PARTIAL_TP_1R",
                        state,
                    );
                    let rebate_bps = config.effective_maker_rebate_bps();
                    if rebate_bps > 0.0 {
                        let rebate_usdc = round_dp(trim_notional * (rebate_bps / 10_000.0), 4);
                        state.total_maker_rebates_usdc += rebate_usdc;
                        record_sleeve_maker_rebate(
                            state,
                            false,
                            is_tradfi,
                            rebate_usdc,
                            side,
                            w1,
                            w2,
                            w3,
                        );
                    }
                    record_fill_microstructure(state, asset, trim_notional, None);
                }
            }
            state.active_positions.insert(aid, pos);
        }
    }

    let mut stopped_carry_legs: Vec<(i64, OrderSide, String)> = Vec::new();
    for StoppedAssetClose {
        asset_id: aid,
        symbol: sym,
        raw_px,
        fill_px: exit_px,
        reason,
        cooldown_ms: eval_cd_ms,
        walk_cost_bps: walk_bps,
        exit_notional,
    } in stopped_assets
    {
        if let Some(inc) = state.pending_increases.remove(&aid) {
            clear_pid_tracking(state, inc.id);
        }
        if let Some(pos) = state.active_positions.remove(&aid) {
            let pid = pos.id;
            let is_chop_closed = state.chop_position_pids.contains(&pid);
            let is_carry_closed = state.carry_position_pids.contains(&pid);
            let is_tradfi_closed = state.tradfi_position_pids.contains(&pid);
            let closed_side = OrderSide::parse(&pos.side)?;
            let closed_coid = pos.client_order_id.clone();
            let closed = settle_full_close(
                pos,
                raw_px,
                exit_px,
                config.taker_fee_bps,
                bar_close_ts_ms,
                reason.clone(),
                state,
            )?;
            clear_pid_tracking(state, pid);
            if is_carry_closed {
                stopped_carry_legs.push((pid, closed_side, closed_coid));
            }
            if let Some(&asset) = asset_by_id.get(&aid) {
                record_fill_microstructure(state, asset, exit_notional, Some(walk_bps));
            }
            state.closed_positions.push(closed);
            let chop_cd_ms = if is_chop_closed && risk_engine.limits.chop_exit_cooldown_sec > 0 {
                risk_engine.limits.chop_exit_cooldown_sec.max(0) * 1000
            } else {
                0
            };
            if reason.starts_with("STAGNATION_TIME_STOP") {
                state.stagnation_stop_count += 1;
                let cd_ms = eval_cd_ms.max(chop_cd_ms);
                if cd_ms > 0 {
                    state.cooldown_until_ms.insert(
                        aid,
                        (bar_close_ts_ms + cd_ms, sym, "CHURN_GUARD".to_string()),
                    );
                }
            } else if reason.starts_with("TAKE_PROFIT") {
                if chop_cd_ms > 0 {
                    state.cooldown_until_ms.insert(
                        aid,
                        (bar_close_ts_ms + chop_cd_ms, sym, "CHURN_GUARD".to_string()),
                    );
                }
            } else {
                state.stop_out_count += 1;
                let cd_ms = config
                    .stop_out_cooldown_override_bars
                    .map(|bars| (bars as i64) * bar_duration_ms)
                    .unwrap_or_else(|| {
                        if is_tradfi_closed {
                            eval_cd_ms
                        } else {
                            eval_cd_ms
                                .max(risk_engine.limits.stop_out_cooldown_sec * 1000)
                                .max(chop_cd_ms)
                        }
                    });
                if cd_ms > 0 {
                    state
                        .cooldown_until_ms
                        .insert(aid, (bar_close_ts_ms + cd_ms, sym, "STOP_OUT".to_string()));
                }
            }
        }
    }

    // Immediate atomic peer close/cancel when a Sleeve 4 carry leg stops out on emergency SL
    if !stopped_carry_legs.is_empty() && !state.carry_position_pids.is_empty() {
        let mut candidates: Vec<(i64, i64, OrderSide, String, i64)> = state
            .active_positions
            .values()
            .filter(|p| state.carry_position_pids.contains(&p.id))
            .filter_map(|p| {
                let p_side = OrderSide::parse(&p.side).ok()?;
                let ts_ms = p.opened_at_ms.unwrap_or(p.created_at_ms);
                Some((p.asset_id, p.id, p_side, p.client_order_id.clone(), ts_ms))
            })
            .collect();
        for (stopped_pid, stopped_side, stopped_coid) in &stopped_carry_legs {
            let cand_refs: Vec<(i64, OrderSide, &str, i64)> = candidates
                .iter()
                .map(|&(_, pid, side, ref coid, ts)| (pid, side, coid.as_str(), ts))
                .collect();
            let Some(peer_pid) = find_linked_carry_peer_position_id(
                *stopped_pid,
                *stopped_side,
                stopped_coid,
                &cand_refs,
            ) else {
                continue;
            };
            let Some(pos_idx) = candidates.iter().position(|c| c.1 == peer_pid) else {
                continue;
            };
            let (peer_aid, _, _, _, _) = candidates.swap_remove(pos_idx);
            let Some(peer_status) = state
                .active_positions
                .get(&peer_aid)
                .map(|p| PositionStatus::parse(&p.status))
            else {
                continue;
            };
            if peer_status == PositionStatus::Working {
                if let Some(inc) = state.pending_increases.remove(&peer_aid) {
                    clear_pid_tracking(state, inc.id);
                }
                if let Some(peer_pos) = state.active_positions.remove(&peer_aid) {
                    clear_pid_tracking(state, peer_pos.id);
                }
            } else if peer_status == PositionStatus::Open {
                if let Some(&peer_asset) = asset_by_id.get(&peer_aid) {
                    if close_open_position_at_mark(
                        peer_aid,
                        peer_asset,
                        point_bars.get(&peer_aid).copied().unwrap_or(&[]),
                        bar_duration_ms,
                        bar_close_ts_ms,
                        EXIT_REASON_CARRY_PEER_STOPPED,
                        config,
                        state,
                    )? {
                        state.cooldown_until_ms.insert(
                            peer_aid,
                            (
                                bar_close_ts_ms + 300_000,
                                peer_asset.symbol.clone(),
                                "CHURN_GUARD".to_string(),
                            ),
                        );
                    }
                }
            }
        }
    }

    // Bar-close combined pair-spread stop for surviving OPEN Sleeve 4 carry pairs
    if risk_engine.limits.carry_pair_sl_pct.is_finite()
        && risk_engine.limits.carry_pair_sl_pct > 0.0
        && !state.carry_position_pids.is_empty()
    {
        let carry_snapshots: Vec<CarryPairLegSnapshot> = state
            .active_positions
            .values()
            .filter(|p| {
                state.carry_position_pids.contains(&p.id)
                    && PositionStatus::parse(&p.status) == PositionStatus::Open
            })
            .filter_map(|p| {
                let side = OrderSide::parse(&p.side).ok()?;
                let &asset = asset_by_id.get(&p.asset_id)?;
                Some(CarryPairLegSnapshot {
                    position_id: p.id,
                    asset_id: p.asset_id,
                    side,
                    client_order_id: p.client_order_id.clone(),
                    entry_price: p.entry_price,
                    mark_price: asset.mark_price,
                    quantity: p.filled_quantity,
                    funding_accrued_usdc: p.funding_accrued_usdc,
                    opened_at_ms: p.opened_at_ms.unwrap_or(p.created_at_ms),
                })
            })
            .collect();
        let pair_triggers =
            evaluate_carry_pair_stops(&carry_snapshots, risk_engine.limits.carry_pair_sl_pct);
        let pair_cd_ms = config
            .stop_out_cooldown_override_bars
            .map(|bars| (bars as i64) * bar_duration_ms)
            .unwrap_or_else(|| risk_engine.limits.stop_out_cooldown_sec * 1000);
        for trig in pair_triggers {
            let mut closed_any = false;
            for leg_aid in [trig.long_asset_id, trig.short_asset_id] {
                if let Some(&leg_asset) = asset_by_id.get(&leg_aid) {
                    if close_open_position_at_mark(
                        leg_aid,
                        leg_asset,
                        point_bars.get(&leg_aid).copied().unwrap_or(&[]),
                        bar_duration_ms,
                        bar_close_ts_ms,
                        EXIT_REASON_CARRY_PAIR_STOP,
                        config,
                        state,
                    )? {
                        closed_any = true;
                        if pair_cd_ms > 0 {
                            state.cooldown_until_ms.insert(
                                leg_aid,
                                (
                                    bar_close_ts_ms + pair_cd_ms,
                                    leg_asset.symbol.clone(),
                                    "STOP_OUT".to_string(),
                                ),
                            );
                        }
                    }
                }
            }
            if closed_any {
                state.stop_out_count += 1;
            }
        }
    }

    Ok(())
}

/// Builds active `CooldownAssetView` entries at `bar_close_ts_ms` (`v_assets_in_cooldown` parity).
pub fn build_active_cooldown_views(
    bar_close_ts_ms: i64,
    state: &mut SimulationState,
) -> Vec<CooldownAssetView> {
    state
        .cooldown_until_ms
        .retain(|_, (exp, _, _)| *exp > bar_close_ts_ms);
    state
        .cooldown_until_ms
        .iter()
        .map(|(&aid, (exp_ms, sym, cd_type))| CooldownAssetView {
            cooldown_id: aid,
            asset_id: aid,
            symbol: sym.clone(),
            coin: sym.split('-').next().unwrap_or(sym).to_string(),
            cooldown_type: cd_type.clone(),
            reason: "Post-exit cooldown".to_string(),
            triggered_at_ms: bar_close_ts_ms,
            expires_at_ms: *exp_ms,
            remaining_seconds: ((*exp_ms - bar_close_ts_ms) / 1000).max(0),
            updated_at_ms: bar_close_ts_ms,
        })
        .collect()
}

/// Step 5: Executes rebalance actions in strict 2-phase parity (`Phase 1` exits/reduces/working
/// updates before `Phase 2` sorted entry/increase candidates) enforcing live gates (`max_open_positions`,
/// `max_entries_per_bar`, Leak L2 intra-bar `sim_entry_ts` pacing, `min_position_hold_sec` w/ loser bypass,
/// `profit_gate_signal_exits` w/ `FLIP` exemption, `300s` `ACTION_CLOSE` cooldown, 24h rolling DD breaker,
/// `min_equity_halt_usdc`, `enforce_slot_spread_weight_cap`, N4 passive maker rest, N6 funding timing,
/// and chase drift cap / IOC escalation).
#[allow(clippy::too_many_arguments)]
pub fn execute_rebalance_actions(
    point_assets: &[ExchangeAsset],
    point_bars: &HashMap<i64, &[OhlcvBar]>,
    cycle_out: &SignalCycleOutput,
    mid_ledger: &CapitalLedgerState,
    bar_close_ts_ms: i64,
    config: &BacktestConfig,
    risk_engine: &RiskEngine,
    state: &mut SimulationState,
) -> Result<()> {
    let bar_duration_ms = resolve_bar_duration_ms(point_bars, config);
    execute_rebalance_actions_with_duration(
        point_assets,
        point_bars,
        cycle_out,
        mid_ledger,
        bar_close_ts_ms,
        bar_duration_ms,
        config,
        risk_engine,
        state,
    )
}

/// Clears per-order working/chop/carry/partial-TP tracking identifiers when a position closes, cancels, or aborts.
#[inline]
fn clear_pid_tracking(state: &mut SimulationState, pid: i64) {
    state.initial_limit_price_by_pid.remove(&pid);
    state.maker_only_pids.remove(&pid);
    state.chop_position_pids.remove(&pid);
    state.carry_position_pids.remove(&pid);
    state.tradfi_position_pids.remove(&pid);
    state.partial_tp_taken_pids.remove(&pid);
}

/// Computes aggregate signed notional across all active and pending `CHOP_CARRY_RV_PAIR` legs.
fn compute_active_chop_net_notional(state: &SimulationState, lev_mult: f64) -> f64 {
    if state.chop_position_pids.is_empty() {
        return 0.0;
    }
    state
        .active_positions
        .values()
        .chain(state.pending_increases.values())
        .filter(|p| state.chop_position_pids.contains(&p.id))
        .filter_map(|p| {
            let side = OrderSide::parse(&p.side).ok()?;
            let notional = p
                .committed_notional_usdc
                .max(p.entry_price * p.filled_quantity)
                .max(p.reserved_margin_usdc * lev_mult);
            Some(notional * side.sign())
        })
        .sum()
}

/// Computes aggregate signed notional across all active and pending Sleeve 4 `CARRY_PAIR` legs.
fn compute_active_carry_net_notional(state: &SimulationState, lev_mult: f64) -> f64 {
    if state.carry_position_pids.is_empty() {
        return 0.0;
    }
    state
        .active_positions
        .values()
        .chain(state.pending_increases.values())
        .filter(|p| state.carry_position_pids.contains(&p.id))
        .filter_map(|p| {
            let side = OrderSide::parse(&p.side).ok()?;
            let notional = p
                .committed_notional_usdc
                .max(p.entry_price * p.filled_quantity)
                .max(p.reserved_margin_usdc * lev_mult);
            Some(notional * side.sign())
        })
        .sum()
}

/// Finds `OPEN` Sleeve 4 `CARRY_PAIR` asset IDs that remain unhedged beyond `max_hold_hours`.
///
/// Matches legs by shared `bt-cp-` group ID first, then falls back chronologically by
/// `(epoch_ms, position_id)` within untagged legs (matching live `find_stale_unhedged_carry_leg_ids`),
/// so multi-pair imbalances (such as `2 vs 1`) are detected accurately.
fn find_stale_unhedged_carry_asset_ids(
    state: &SimulationState,
    bar_close_ts_ms: i64,
    max_hold_hours: f64,
) -> Vec<i64> {
    if state.carry_position_pids.is_empty() || !max_hold_hours.is_finite() || max_hold_hours <= 0.0
    {
        return Vec::new();
    }
    let max_unhedged_ms = (max_hold_hours * 3_600_000.0).round() as i64;
    if max_unhedged_ms <= 0 {
        return Vec::new();
    }

    type LegTuple = (i64, i64, i64, bool); // (epoch_ms, pid, asset_id, is_open)
    let mut grouped: BTreeMap<String, (Vec<LegTuple>, Vec<LegTuple>)> = BTreeMap::new();
    let mut untagged_longs: Vec<LegTuple> = Vec::new();
    let mut untagged_shorts: Vec<LegTuple> = Vec::new();

    for pos in state.active_positions.values() {
        if !state.carry_position_pids.contains(&pos.id) {
            continue;
        }
        let Ok(side) = OrderSide::parse(&pos.side) else {
            continue;
        };
        let is_open = PositionStatus::parse(&pos.status) == PositionStatus::Open;
        let epoch_ms = if is_open {
            pos.opened_at_ms.unwrap_or(pos.created_at_ms)
        } else {
            pos.created_at_ms
        };
        let entry = (epoch_ms, pos.id, pos.asset_id, is_open);
        match extract_carry_pair_group_id(&pos.client_order_id) {
            Some(group) => {
                let bucket = grouped.entry(group.to_string()).or_default();
                match side {
                    OrderSide::Long => bucket.0.push(entry),
                    OrderSide::Short => bucket.1.push(entry),
                }
            }
            None => match side {
                OrderSide::Long => untagged_longs.push(entry),
                OrderSide::Short => untagged_shorts.push(entry),
            },
        }
    }

    let mut stale: Vec<(i64, i64, i64)> = Vec::new();
    let mut collect_surplus = |longs: &mut Vec<LegTuple>, shorts: &mut Vec<LegTuple>| {
        if longs.len() == shorts.len() {
            return;
        }
        let paired_count = longs.len().min(shorts.len());
        let surplus = if longs.len() > shorts.len() {
            longs
        } else {
            shorts
        };
        surplus.sort_by_key(|&(ts, pid, _, _)| (ts, pid));
        for &(epoch_ms, pid, aid, is_open) in surplus.iter().skip(paired_count) {
            if is_open
                && epoch_ms > 0
                && bar_close_ts_ms.saturating_sub(epoch_ms) >= max_unhedged_ms
            {
                stale.push((epoch_ms, pid, aid));
            }
        }
    };

    for (g_longs, g_shorts) in grouped.values_mut() {
        collect_surplus(g_longs, g_shorts);
    }
    collect_surplus(&mut untagged_longs, &mut untagged_shorts);
    stale.sort_by_key(|&(ts, pid, _)| (ts, pid));
    stale.into_iter().map(|(_, _, aid)| aid).collect()
}

/// Returns the dominant sleeve label (`"S1"`, `"S2"`, `"S3"`, `"S4"`, `"S5"`) for a candidate signal.
fn signal_dominant_sleeve(sig: &SleeveSignalInput) -> &'static str {
    if sig.event_trigger.as_deref() == Some(TRIGGER_CARRY_PAIR) {
        return "S4";
    }
    if sig.event_trigger.as_deref() == Some(TRIGGER_TRADFI_REV_CARRY)
        || aegis_core::is_hip3_tradfi_coin(&sig.coin)
        || aegis_core::is_hip3_tradfi_coin(&sig.symbol)
    {
        return "S5";
    }
    let w1 = sig.w_s1_carry_mom.abs();
    let w2 = sig.w_s2_trend_breakout.abs();
    let w3 = sig.w_s3_event_reversion.abs();
    if w2 >= w1 && w2 >= w3 && w2 > 1e-9 {
        "S2"
    } else if w3 >= w1 && w3 >= w2 && w3 > 1e-9 {
        "S3"
    } else {
        "S1"
    }
}

/// Computes the R-scaled fractional loss hurdle for early-loser hold bypass in walk-forward settlement.
#[inline]
fn position_early_loser_threshold(pos: &PositionRecord, r0_mult: f64, max_loss_pct: f64) -> f64 {
    let entry_r0_pct = if pos.entry_r0.is_finite()
        && pos.entry_r0 > 0.0
        && pos.entry_price.is_finite()
        && pos.entry_price > 0.0
    {
        pos.entry_r0 / pos.entry_price
    } else {
        0.0
    };
    effective_early_loser_threshold(entry_r0_pct, r0_mult, max_loss_pct)
}

/// Evaluates held duration and whether an `OPEN` position qualifies for early-loser `min_hold_ms` bypass.
#[allow(clippy::too_many_arguments)]
fn evaluate_early_loser_hold_bypass(
    pos: &PositionRecord,
    side: OrderSide,
    mark_price: f64,
    bar_close_ts_ms: i64,
    config: &BacktestConfig,
    is_chop_pos: bool,
    is_carry_pos: bool,
    is_tradfi_pos: bool,
) -> (i64, bool) {
    let h = &config.allocator.hysteresis;
    let eff_early_loser = if is_tradfi_pos {
        h.tradfi_early_loser_invalidation_enabled
    } else {
        h.early_loser_invalidation_enabled
    };
    let opened_ts = pos.opened_at_ms.unwrap_or(pos.created_at_ms);
    let held_ms = bar_close_ts_ms.saturating_sub(opened_ts);
    let upnl_frac = ((mark_price - pos.entry_price) / pos.entry_price.max(1e-12)) * side.sign();
    let loser_thresh =
        position_early_loser_threshold(pos, h.early_loser_r0_mult, h.early_loser_max_loss_pct);
    let bypass_hold = !is_chop_pos
        && !is_carry_pos
        && eff_early_loser
        && upnl_frac <= loser_thresh
        && held_ms >= 120_000;
    (held_ms, bypass_hold)
}

/// Auto-closes unhedged Sleeve 4 `CARRY_PAIR` `OPEN` legs older than `carry_unhedged_max_hold_hours` (`v2.2`),
/// setting a 300s `CHURN_GUARD` cooldown on each closed asset (matching live `CARRY_UNHEDGED_TIMEOUT` parity).
pub fn close_stale_unhedged_carry_legs(
    point_assets: &[ExchangeAsset],
    point_bars: &HashMap<i64, &[OhlcvBar]>,
    bar_close_ts_ms: i64,
    bar_duration_ms: i64,
    config: &BacktestConfig,
    state: &mut SimulationState,
) -> Result<usize> {
    let carry_unhedged_max_h = config.allocator.carry_sleeve.unhedged_max_hold_hours;
    let unhedged_ids =
        find_stale_unhedged_carry_asset_ids(state, bar_close_ts_ms, carry_unhedged_max_h);
    if unhedged_ids.is_empty() {
        return Ok(0);
    }
    let eff_bar_duration_ms = bar_duration_ms.max(60_000);
    let asset_by_id: HashMap<i64, &ExchangeAsset> =
        point_assets.iter().map(|a| (a.id, a)).collect();
    let mut closed_count = 0usize;
    for aid in unhedged_ids {
        if let Some(&asset) = asset_by_id.get(&aid) {
            let bars = point_bars.get(&aid).copied().unwrap_or(&[]);
            if close_open_position_at_mark(
                aid,
                asset,
                bars,
                eff_bar_duration_ms,
                bar_close_ts_ms,
                "CARRY_UNHEDGED_TIMEOUT",
                config,
                state,
            )? {
                closed_count += 1;
                state.cooldown_until_ms.insert(
                    aid,
                    (
                        bar_close_ts_ms + 300_000,
                        asset.symbol.clone(),
                        "CHURN_GUARD".to_string(),
                    ),
                );
            }
        }
    }
    Ok(closed_count)
}

/// Duration-aware variant of [`execute_rebalance_actions`] receiving exact `bar_duration_ms` from `run_walk_forward`.
#[allow(clippy::too_many_arguments)]
pub fn execute_rebalance_actions_with_duration(
    point_assets: &[ExchangeAsset],
    point_bars: &HashMap<i64, &[OhlcvBar]>,
    cycle_out: &SignalCycleOutput,
    mid_ledger: &CapitalLedgerState,
    bar_close_ts_ms: i64,
    bar_duration_ms: i64,
    config: &BacktestConfig,
    risk_engine: &RiskEngine,
    state: &mut SimulationState,
) -> Result<()> {
    let lev_mult = config.allocator.effective_leverage_multiplier();
    let base_min_delta = config.allocator.min_rebalance_delta_weight.max(1e-4);
    let eff_min_delta = (base_min_delta * lev_mult)
        .max(1e-4)
        .min(config.allocator.max_single_asset_weight.max(1e-4));
    let min_hold_ms = config.min_position_hold_sec.max(0) * 1000;
    let eff_bar_duration_ms = bar_duration_ms.max(60_000);
    let bar_open_ts_ms = bar_close_ts_ms - eff_bar_duration_ms;
    let chop_risk = RiskEngine::new(risk_engine.limits.for_chop_carry_rv());
    let carry_risk = RiskEngine::new(risk_engine.limits.for_carry_pair());
    let tradfi_risk = RiskEngine::new(risk_engine.limits.for_tradfi_sleeve());

    let asset_by_id: HashMap<i64, &ExchangeAsset> =
        point_assets.iter().map(|a| (a.id, a)).collect();

    // Rolling 24h peak-to-trough drawdown check (`max_daily_drawdown_pct`) + Graduated Drawdown Tiers
    // + Ruin Halt (`min_equity_halt_usdc`)
    let dd_window_start = bar_close_ts_ms - 86_400_000;
    while state
        .rolling_24h_equity
        .front()
        .is_some_and(|&(ts, _)| ts < dd_window_start)
    {
        state.rolling_24h_equity.pop_front();
    }
    let peak_24h = state
        .rolling_24h_equity
        .iter()
        .map(|&(_, eq)| eq)
        .fold(mid_ledger.total_equity_usdc, f64::max);
    let dd_frac = if peak_24h > 0.0 && mid_ledger.total_equity_usdc.is_finite() {
        ((peak_24h - mid_ledger.total_equity_usdc) / peak_24h).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let eff_t1 = risk_engine
        .limits
        .drawdown_tier1_pct
        .min(config.max_daily_drawdown_pct);
    let eff_t2 = risk_engine
        .limits
        .drawdown_tier2_pct
        .min(config.max_daily_drawdown_pct);
    let (next_dd_tier, next_dd_wm) = evaluate_graduated_drawdown(
        mid_ledger.total_equity_usdc,
        state.drawdown_high_watermark_usdc,
        state.drawdown_tier,
        eff_t1,
        eff_t2,
        config.max_daily_drawdown_pct,
    );
    state.drawdown_tier = next_dd_tier;
    state.drawdown_high_watermark_usdc = next_dd_wm;
    let dd_gross_mult = next_dd_tier.gross_multiplier();
    let frozen_weakest_sleeve: Option<&'static str> = if next_dd_tier.freeze_weakest_sleeve() {
        [
            ("S1", state.s1_attribution_usdc),
            ("S2", state.s2_attribution_usdc),
            ("S3", state.s3_attribution_usdc),
            ("S4", state.s4_attribution_usdc),
        ]
        .into_iter()
        .filter(|(_, pnl)| pnl.is_finite() && *pnl < 0.0)
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(lbl, _)| lbl)
    } else {
        None
    };

    let drawdown_halted = (peak_24h > 0.0 && dd_frac >= config.max_daily_drawdown_pct)
        || next_dd_tier.halts_new_entries();
    if drawdown_halted {
        state.drawdown_halt_bars += 1;
    }
    let ruin_halted = mid_ledger.is_ruin_halted(risk_engine.limits.min_equity_halt_usdc);
    if ruin_halted {
        state.ruin_halted = true;
    }
    let entries_halted = drawdown_halted || ruin_halted;

    // Per-sleeve Sleeve 5 (HIP-3 TradFi) drawdown circuit breaker with 7-day auto-cooldown reset
    // (never blocks Phase-1 exits or halts Crypto S1)
    let s5_open_upnl: f64 = state
        .active_positions
        .values()
        .filter(|pos| {
            state.tradfi_position_pids.contains(&pos.id)
                && PositionStatus::parse(&pos.status) == PositionStatus::Open
        })
        .map(|pos| pos.unrealized_pnl_usdc - pos.fees_paid_usdc + pos.funding_accrued_usdc)
        .filter(|v| v.is_finite())
        .sum();
    let s5_total_pnl = state.s5_attribution_usdc + s5_open_upnl;
    let s5_dd_cap = config
        .raw_config
        .get_f64("tradfi_sleeve_max_drawdown_pct", 0.05)
        .clamp(0.0, 0.50);
    if let Some(until) = state.s5_dd_cooldown_until_ms {
        if bar_close_ts_ms >= until {
            state.s5_dd_cooldown_until_ms = None;
            state.s5_high_watermark_usdc = if s5_total_pnl.is_finite() {
                s5_total_pnl
            } else {
                0.0
            };
        }
    } else if s5_total_pnl.is_finite() {
        state.s5_high_watermark_usdc = state.s5_high_watermark_usdc.max(s5_total_pnl);
        if s5_dd_cap > 0.0
            && config.initial_equity_usdc.is_finite()
            && config.initial_equity_usdc > 0.0
            && (state.s5_high_watermark_usdc - s5_total_pnl)
                >= (config.initial_equity_usdc * s5_dd_cap)
        {
            state.s5_dd_cooldown_until_ms = Some(bar_close_ts_ms + 7 * 86_400_000);
        }
    }
    let s5_dd_halted = state
        .s5_dd_cooldown_until_ms
        .is_some_and(|until| bar_close_ts_ms < until);
    if s5_dd_halted {
        state.s5_dd_halted_bars += 1;
    }

    // Auto-close unhedged Sleeve 4 CARRY_PAIR legs older than `carry_unhedged_max_hold_hours` (`v2.2`)
    let _ = close_stale_unhedged_carry_legs(
        point_assets,
        point_bars,
        bar_close_ts_ms,
        eff_bar_duration_ms,
        config,
        state,
    )?;

    // ── Phase 1: Exits (CLOSE / FLIP / REDUCE), stale pending_increases cleanup & WORKING updates ──
    let ms_to_hour = 3_600_000 - bar_close_ts_ms.rem_euclid(3_600_000);
    let exit_defer_window_ms = config.funding_exit_defer_window_sec.clamp(0, 3_600) * 1000;
    let min_favorable_funding = config.funding_entry_defer_min_rate_hourly.max(1e-6);

    let mut flipped_assets: HashSet<i64> = HashSet::new();
    for sig in &cycle_out.signals {
        if sig.rebalance_action == ACTION_COOLDOWN_BLOCKED {
            if sig.raw_combined_weight.abs() * lev_mult >= eff_min_delta {
                state.cooldown_blocks += 1;
            }
            continue;
        }
        if matches!(
            sig.rebalance_action.as_str(),
            ACTION_REGIME_BLOCKED | ACTION_OVEREXTENDED_BLOCKED | ACTION_RANGE_BOTTOM_BLOCKED
        ) {
            continue;
        }

        let Some(&asset) = asset_by_id.get(&sig.asset_id) else {
            continue;
        };
        let bars = point_bars.get(&asset.id).copied().unwrap_or(&[]);
        let tick_floor = asset.tick_size.max(1e-8);

        if sig.rebalance_action != ACTION_INCREASE || !config.enable_scale_in_out_rebalance {
            if let Some(inc) = state.pending_increases.remove(&sig.asset_id) {
                clear_pid_tracking(state, inc.id);
            }
        } else if config.maker_first_low_urgency_entries {
            let expire_inc = state
                .pending_increases
                .get(&sig.asset_id)
                .is_some_and(|inc| {
                    state.maker_only_pids.contains(&inc.id)
                        && bar_close_ts_ms.saturating_sub(inc.created_at_ms)
                            >= config.maker_only_rest_ttl_ms
                });
            if expire_inc {
                if let Some(inc) = state.pending_increases.remove(&sig.asset_id) {
                    clear_pid_tracking(state, inc.id);
                }
            }
        }

        if matches!(sig.rebalance_action.as_str(), ACTION_CLOSE | ACTION_FLIP) {
            let can_exit = if let Some(pos) = state.active_positions.get(&sig.asset_id) {
                if PositionStatus::parse(&pos.status) == PositionStatus::Open {
                    let side = OrderSide::parse(&pos.side)?;
                    let is_carry_pos = state.carry_position_pids.contains(&pos.id);
                    let (held_ms, bypass_hold) = evaluate_early_loser_hold_bypass(
                        pos,
                        side,
                        asset.mark_price,
                        bar_close_ts_ms,
                        config,
                        state.chop_position_pids.contains(&pos.id),
                        is_carry_pos,
                        state.tradfi_position_pids.contains(&pos.id),
                    );
                    let favorable_funding = -side.sign() * asset.funding_rate_hourly;
                    let adverse_funding = side.sign() * asset.funding_rate_hourly;
                    let defer_for_favorable_funding = !is_carry_pos
                        && config.funding_exit_timing_enabled
                        && sig.rebalance_action == ACTION_CLOSE
                        && !bypass_hold
                        && exit_defer_window_ms > 0
                        && ms_to_hour <= exit_defer_window_ms
                        && favorable_funding >= min_favorable_funding;
                    let accelerate_adverse_exit = config.funding_exit_timing_enabled
                        && ms_to_hour <= 300_000
                        && adverse_funding >= 0.0003;

                    if !is_carry_pos && min_hold_ms > 0 && held_ms < min_hold_ms && !bypass_hold {
                        false
                    } else if defer_for_favorable_funding {
                        state.funding_exit_defer_blocks += 1;
                        false
                    } else if !is_carry_pos
                        && config.profit_gate_signal_exits
                        && sig.rebalance_action == ACTION_CLOSE
                        && !accelerate_adverse_exit
                    {
                        let gross_unrealized = (asset.mark_price - pos.entry_price)
                            * pos.filled_quantity
                            * side.sign();
                        let est_exit_fee = (asset.mark_price * pos.filled_quantity).abs()
                            * (config.taker_fee_bps / 10_000.0);
                        let net_exit_pnl = gross_unrealized - pos.fees_paid_usdc - est_exit_fee
                            + pos.funding_accrued_usdc;
                        let entry_notional = (pos.entry_price * pos.filled_quantity).abs();
                        let min_req = entry_notional * config.signal_exit_min_net_profit_pct;
                        if net_exit_pnl < min_req {
                            state.profit_gate_blocks += 1;
                            false
                        } else {
                            true
                        }
                    } else {
                        true
                    }
                } else {
                    true
                }
            } else {
                false
            };

            if can_exit {
                if let Some(pos) = state.active_positions.remove(&sig.asset_id) {
                    let pid = pos.id;
                    let is_chop_closed = state.chop_position_pids.contains(&pid);
                    if PositionStatus::parse(&pos.status) == PositionStatus::Open {
                        let side = OrderSide::parse(&pos.side)?;
                        let raw_px = asset.mark_price;
                        let exit_notional = (raw_px * pos.filled_quantity).abs();
                        let (slip, walk_bps) = compute_taker_slippage_frac(
                            asset,
                            bars,
                            exit_notional,
                            eff_bar_duration_ms,
                            config,
                            false,
                        );
                        let exit_px =
                            round_dp((raw_px * (1.0 - side.sign() * slip)).max(tick_floor), 8);
                        let closed = settle_full_close(
                            pos,
                            raw_px,
                            exit_px,
                            config.taker_fee_bps,
                            bar_close_ts_ms,
                            sig.rebalance_action.clone(),
                            state,
                        )?;
                        clear_pid_tracking(state, pid);
                        record_fill_microstructure(state, asset, exit_notional, Some(walk_bps));
                        state.closed_positions.push(closed);
                        if sig.rebalance_action == ACTION_FLIP {
                            flipped_assets.insert(sig.asset_id);
                        } else {
                            // Live engine.rs parity: 300s cooldown on CLOSE (extended to chop_exit_cooldown_sec for S3 chop legs), 0s on FLIP
                            let chop_cd_ms = if is_chop_closed
                                && risk_engine.limits.chop_exit_cooldown_sec > 0
                            {
                                risk_engine.limits.chop_exit_cooldown_sec.max(0) * 1000
                            } else {
                                0
                            };
                            let cd_ms = 300_000_i64.max(chop_cd_ms);
                            state.cooldown_until_ms.insert(
                                asset.id,
                                (
                                    bar_close_ts_ms + cd_ms,
                                    asset.symbol.clone(),
                                    "SIGNAL_CLOSE".to_string(),
                                ),
                            );
                        }
                    } else {
                        clear_pid_tracking(state, pid);
                        if sig.rebalance_action == ACTION_FLIP {
                            flipped_assets.insert(sig.asset_id);
                        }
                    }
                }
            }
        } else if sig.rebalance_action == ACTION_REDUCE && config.enable_scale_in_out_rebalance {
            let existing_status = state
                .active_positions
                .get(&sig.asset_id)
                .map(|p| PositionStatus::parse(&p.status));
            if existing_status == Some(PositionStatus::Working) {
                if let Some(pos) = state.active_positions.remove(&sig.asset_id) {
                    clear_pid_tracking(state, pos.id);
                }
            } else if existing_status == Some(PositionStatus::Open) {
                if let Some(mut pos) = state.active_positions.remove(&sig.asset_id) {
                    let side = match OrderSide::parse(&pos.side) {
                        Ok(s) => s,
                        Err(e) => {
                            state.active_positions.insert(sig.asset_id, pos);
                            return Err(e);
                        }
                    };
                    let mut full_close = false;
                    let (held_ms, bypass_hold) = evaluate_early_loser_hold_bypass(
                        &pos,
                        side,
                        asset.mark_price,
                        bar_close_ts_ms,
                        config,
                        state.chop_position_pids.contains(&pos.id),
                        state.carry_position_pids.contains(&pos.id),
                        state.tradfi_position_pids.contains(&pos.id),
                    );
                    let favorable_funding = -side.sign() * asset.funding_rate_hourly;
                    let defer_reduce = config.funding_exit_timing_enabled
                        && !bypass_hold
                        && exit_defer_window_ms > 0
                        && ms_to_hour <= exit_defer_window_ms
                        && favorable_funding >= min_favorable_funding;
                    if defer_reduce {
                        state.funding_exit_defer_blocks += 1;
                    } else if !(min_hold_ms > 0 && held_ms < min_hold_ms && !bypass_hold) {
                        let target_qty = if mid_ledger.total_equity_usdc > 1e-6 {
                            round_to_lot(
                                (mid_ledger.total_equity_usdc * sig.target_weight.abs())
                                    / asset.mark_price.max(1e-8),
                                asset.lot_step_size,
                            )
                        } else {
                            0.0
                        };
                        let trim_qty = round_to_lot(
                            (pos.filled_quantity - target_qty).max(0.0),
                            asset.lot_step_size,
                        );
                        if sig.target_weight.abs() < 1e-4
                            || trim_qty >= pos.filled_quantity - asset.lot_step_size * 0.5
                        {
                            full_close = true;
                        } else if trim_qty > 0.0
                            && trim_qty * asset.mark_price
                                >= risk_engine.limits.min_order_notional_usdc
                        {
                            let trim_notional = (asset.mark_price * trim_qty).abs();
                            let (slip, walk_bps) = compute_taker_slippage_frac(
                                asset,
                                bars,
                                trim_notional,
                                eff_bar_duration_ms,
                                config,
                                false,
                            );
                            settle_partial_reduce(
                                &mut pos,
                                asset,
                                trim_qty,
                                side,
                                slip,
                                config.taker_fee_bps,
                                bar_close_ts_ms,
                                mid_ledger.total_equity_usdc,
                                state,
                            );
                            record_fill_microstructure(state, asset, trim_notional, Some(walk_bps));
                        }
                    }
                    if full_close {
                        let pid = pos.id;
                        let raw_px = asset.mark_price;
                        let exit_notional = (raw_px * pos.filled_quantity).abs();
                        let (slip, walk_bps) = compute_taker_slippage_frac(
                            asset,
                            bars,
                            exit_notional,
                            eff_bar_duration_ms,
                            config,
                            false,
                        );
                        let exit_px =
                            round_dp((raw_px * (1.0 - side.sign() * slip)).max(tick_floor), 8);
                        let closed = settle_full_close(
                            pos,
                            raw_px,
                            exit_px,
                            config.taker_fee_bps,
                            bar_close_ts_ms,
                            ACTION_REDUCE.to_string(),
                            state,
                        )?;
                        clear_pid_tracking(state, pid);
                        record_fill_microstructure(state, asset, exit_notional, Some(walk_bps));
                        state.closed_positions.push(closed);
                    } else {
                        state.active_positions.insert(sig.asset_id, pos);
                    }
                }
            }
        }

        // Re-anchor unfilled WORKING orders: enforce drift cap (60 bps), N4 passive maker rest,
        // and IOC escalation after max_alo_chase_ticks (3) for urgent orders.
        let mut abort_chase = false;
        let mut cancel_working = false;
        let mut escalate_ioc = false;
        let mut working_side_opt = None;
        if let Some(pos) = state.active_positions.get_mut(&sig.asset_id) {
            if PositionStatus::parse(&pos.status) == PositionStatus::Working {
                let w_side = OrderSide::parse(&pos.side)?;
                working_side_opt = Some(w_side);
                if sig.target_weight * w_side.sign() <= 0.0 {
                    cancel_working = true;
                } else {
                    let new_px = round_to_tick(asset.mark_price, asset.tick_size, w_side.is_buy());
                    let init_px = state
                        .initial_limit_price_by_pid
                        .get(&pos.id)
                        .copied()
                        .unwrap_or(pos.entry_price);
                    let drift_bps = ((new_px - init_px).abs() / init_px.max(1e-12)) * 10_000.0;
                    let is_maker_only = config.maker_first_low_urgency_entries
                        && state.maker_only_pids.contains(&pos.id);
                    if drift_bps > config.max_alo_chase_drift_bps {
                        abort_chase = true;
                    } else if is_maker_only {
                        if bar_close_ts_ms.saturating_sub(pos.created_at_ms)
                            >= config.maker_only_rest_ttl_ms
                        {
                            cancel_working = true;
                        } else if new_px > 0.0 {
                            pos.entry_price = new_px;
                            pos.current_price = new_px;
                            pos.fsm_state = "MAKER_RESTING".to_string();
                            pos.highest_price_seen = new_px;
                            pos.lowest_price_seen = new_px;
                            pos.chase_count += 1;
                            pos.updated_at_ms = bar_close_ts_ms;
                        }
                    } else if pos.chase_count >= config.max_alo_chase_ticks
                        && !entries_halted
                        && !(s5_dd_halted && state.tradfi_position_pids.contains(&pos.id))
                    {
                        escalate_ioc = true;
                    } else if new_px > 0.0 {
                        pos.entry_price = new_px;
                        pos.current_price = new_px;
                        pos.fsm_state = "CHASING_ALO".to_string();
                        pos.highest_price_seen = new_px;
                        pos.lowest_price_seen = new_px;
                        pos.chase_count += 1;
                        pos.updated_at_ms = bar_close_ts_ms;
                    }
                }
            }
        }

        if cancel_working {
            if let Some(pos) = state.active_positions.remove(&sig.asset_id) {
                clear_pid_tracking(state, pos.id);
            }
        } else if abort_chase {
            if let Some(pos) = state.active_positions.remove(&sig.asset_id) {
                clear_pid_tracking(state, pos.id);
                state.chase_abort_count += 1;
                let cd_ms = config.chase_reject_cooldown_sec.max(1) * 1000;
                state.cooldown_until_ms.insert(
                    asset.id,
                    (
                        bar_close_ts_ms + cd_ms,
                        asset.symbol.clone(),
                        "CHURN_GUARD".to_string(),
                    ),
                );
            }
        } else if escalate_ioc {
            if let Some(w_side) = working_side_opt {
                let (is_chop_working, is_carry_working, is_tradfi_working, req_qty) = state
                    .active_positions
                    .get(&sig.asset_id)
                    .map(|p| {
                        (
                            state.chop_position_pids.contains(&p.id),
                            state.carry_position_pids.contains(&p.id),
                            state.tradfi_position_pids.contains(&p.id),
                            p.requested_quantity,
                        )
                    })
                    .unwrap_or((false, false, false, 0.0));
                let cur_vec = state.active_positions_snapshot();
                let cur_ledger = risk_engine.evaluate_ledger(state.realized_cash_equity, &cur_vec);
                let (eff_risk, atr_opt) = if is_chop_working {
                    (&chop_risk, None)
                } else if is_carry_working {
                    (&carry_risk, None)
                } else if is_tradfi_working {
                    let atr = resolve_bar_atr_for_asset(
                        bars,
                        asset.mark_price,
                        tradfi_risk.limits.protective_stop_default_pct,
                        config,
                        eff_bar_duration_ms,
                        true,
                    );
                    (&tradfi_risk, Some(atr))
                } else {
                    let atr = resolve_bar_atr(
                        bars,
                        asset.mark_price,
                        risk_engine.limits.protective_stop_default_pct,
                        config,
                        eff_bar_duration_ms,
                    );
                    (risk_engine, Some(atr))
                };
                let est_notional = (asset.mark_price * req_qty).abs();
                let (ioc_slip_frac, walk_bps) = compute_taker_slippage_frac(
                    asset,
                    bars,
                    est_notional,
                    eff_bar_duration_ms,
                    config,
                    true,
                );
                let ioc_fill_px = round_dp(
                    (asset.mark_price * (1.0 + w_side.sign() * ioc_slip_frac)).max(tick_floor),
                    8,
                );
                let mut ioc_notional_opt = None;
                if let Some(pos) = state.active_positions.get_mut(&sig.asset_id) {
                    let commit = eff_risk.confirm_order_fill_to_open(
                        w_side,
                        ioc_fill_px,
                        pos.requested_quantity,
                        pos.reserved_margin_usdc,
                        false,
                        asset.tick_size,
                        atr_opt,
                        &cur_ledger,
                    );
                    let entry_slip = round_dp(
                        (ioc_fill_px - asset.mark_price).abs() * commit.filled_quantity,
                        4,
                    );
                    let filled_pid = pos.id;
                    pos.status = "OPEN".to_string();
                    pos.fsm_state = "FILLED_OPEN".to_string();
                    pos.entry_price = ioc_fill_px;
                    pos.current_price = asset.mark_price;
                    pos.filled_quantity = commit.filled_quantity;
                    pos.reserved_margin_usdc = 0.0;
                    pos.committed_notional_usdc = commit.committed_notional_usdc;
                    let (init_stop_px, canonical_r0) = compute_initial_protective_stop_and_r0(
                        w_side,
                        ioc_fill_px,
                        atr_opt,
                        asset.tick_size,
                        &eff_risk.limits,
                    );
                    pos.protective_stop_px = init_stop_px;
                    pos.entry_r0 = resolve_frozen_entry_r0(
                        ioc_fill_px,
                        init_stop_px,
                        canonical_r0,
                        &eff_risk.limits,
                    );
                    pos.take_profit_px = commit.take_profit_px;
                    pos.highest_price_seen = ioc_fill_px.max(asset.mark_price);
                    pos.lowest_price_seen = ioc_fill_px.min(asset.mark_price);
                    pos.unrealized_pnl_usdc = round_dp(
                        (asset.mark_price - ioc_fill_px) * commit.filled_quantity * w_side.sign(),
                        4,
                    );
                    pos.fees_paid_usdc += commit.fees_paid_usdc;
                    pos.slippage_paid_usdc += entry_slip;
                    pos.opened_at_ms = Some(bar_close_ts_ms);
                    pos.updated_at_ms = bar_close_ts_ms;
                    state.initial_limit_price_by_pid.remove(&filled_pid);
                    state.maker_only_pids.remove(&filled_pid);
                    state.realized_cash_equity -= commit.fees_paid_usdc;
                    state.total_fees_usdc += commit.fees_paid_usdc;
                    state.ioc_escalations += 1;
                    ioc_notional_opt = Some(commit.committed_notional_usdc);
                }
                if let Some(ioc_notional) = ioc_notional_opt {
                    record_fill_microstructure(state, asset, ioc_notional, Some(walk_bps));
                }
            }
        }
    }

    // ── Phase 2: Sorted entry & scale-in candidates after Phase 1 freed slots/equity ──
    if !entries_halted {
        let mut candidates: Vec<&SleeveSignalInput> = cycle_out
            .signals
            .iter()
            .filter(|sig| {
                let is_open_cand = matches!(
                    sig.rebalance_action.as_str(),
                    ACTION_OPEN_LONG | ACTION_OPEN_SHORT | ACTION_FLIP
                ) && !state.active_positions.contains_key(&sig.asset_id);
                let is_inc_cand = config.enable_scale_in_out_rebalance
                    && sig.rebalance_action == ACTION_INCREASE
                    && !state.pending_increases.contains_key(&sig.asset_id)
                    && state
                        .active_positions
                        .get(&sig.asset_id)
                        .is_some_and(|p| PositionStatus::parse(&p.status) == PositionStatus::Open);
                (is_open_cand || is_inc_cand) && asset_by_id.contains_key(&sig.asset_id)
            })
            .collect();

        let mut active_chop_net_notional = compute_active_chop_net_notional(state, lev_mult);
        let mut active_carry_net_notional = compute_active_carry_net_notional(state, lev_mult);
        let is_chop_hedge_for_net = |sig: &SleeveSignalInput, net_notional: f64| -> bool {
            if sig.event_trigger.as_deref() != Some(TRIGGER_CHOP_CARRY_RV_PAIR) {
                return false;
            }
            let sig_dir = if sig.target_weight >= 0.0 { 1.0 } else { -1.0 };
            net_notional * sig_dir <= -0.5 * risk_engine.limits.min_order_notional_usdc
        };
        let is_carry_hedge_for_net = |sig: &SleeveSignalInput, net_notional: f64| -> bool {
            if sig.event_trigger.as_deref() != Some(TRIGGER_CARRY_PAIR) {
                return false;
            }
            let sig_dir = if sig.target_weight >= 0.0 { 1.0 } else { -1.0 };
            net_notional * sig_dir <= -0.5 * risk_engine.limits.min_order_notional_usdc
        };
        let cand_prio = |s: &SleeveSignalInput| -> i32 {
            ((s.rebalance_action == ACTION_FLIP && flipped_assets.contains(&s.asset_id)) as i32) * 2
                + ((is_chop_hedge_for_net(s, active_chop_net_notional) as i32) * 2)
                + ((is_carry_hedge_for_net(s, active_carry_net_notional) as i32) * 2)
                + ((s.event_trigger.as_deref() == Some("CAPITULATION_FLUSH")
                    && s.w_s3_event_reversion.abs() > 1e-6) as i32)
        };
        candidates.sort_by(|a, b| {
            cand_prio(b)
                .cmp(&cand_prio(a))
                .then_with(|| b.target_weight.abs().total_cmp(&a.target_weight.abs()))
                .then_with(|| b.day_volume_usdc.total_cmp(&a.day_volume_usdc))
                .then_with(|| a.asset_id.cmp(&b.asset_id))
        });

        // Precompute empirical 30d covariance matrix once across non-TradFi active + candidate assets when multi-bar return history exists
        let is_tradfi_asset_id = |aid: i64| -> bool {
            asset_by_id.get(&aid).is_some_and(|a| {
                aegis_core::is_hip3_tradfi_coin(&a.coin)
                    || aegis_core::is_hip3_tradfi_coin(&a.symbol)
            })
        };
        let mut cov_asset_ids: Vec<i64> = state
            .active_positions
            .values()
            .filter(|p| {
                !state.tradfi_position_pids.contains(&p.id) && !is_tradfi_asset_id(p.asset_id)
            })
            .map(|p| p.asset_id)
            .chain(
                candidates
                    .iter()
                    .filter(|c| {
                        c.event_trigger.as_deref() != Some(TRIGGER_TRADFI_REV_CARRY)
                            && !aegis_core::is_hip3_tradfi_coin(&c.coin)
                            && !aegis_core::is_hip3_tradfi_coin(&c.symbol)
                            && !is_tradfi_asset_id(c.asset_id)
                    })
                    .map(|c| c.asset_id),
            )
            .collect();
        cov_asset_ids.sort_unstable();
        cov_asset_ids.dedup();
        let has_empirical_cov = cov_asset_ids.iter().any(|aid| {
            point_bars
                .get(aid)
                .is_some_and(|b| b.windows(2).any(|w| w[1].timestamp_ms > w[0].timestamp_ms))
        });
        let cov_matrix: Vec<Vec<f64>> = if has_empirical_cov && !cov_asset_ids.is_empty() {
            compute_covariance_matrix_30d(
                point_bars,
                &cov_asset_ids,
                risk_engine.limits.portfolio_risk_correlation,
            )
        } else {
            Vec::new()
        };
        let cov_idx_by_asset: HashMap<i64, usize> = cov_asset_ids
            .iter()
            .enumerate()
            .map(|(i, &aid)| (aid, i))
            .collect();

        let eff_lev_cap = lev_mult.min(risk_engine.limits.max_gross_leverage_x);
        let max_per_pos_weight = if config.enforce_slot_spread_weight_cap {
            ((eff_lev_cap / (config.max_open_positions.max(1) as f64)) * 1.25)
                .min(risk_engine.limits.max_single_asset_weight)
        } else {
            risk_engine.limits.max_single_asset_weight
        };
        let interval_ms = config.min_entry_interval_sec.max(0) * 1000;
        let mut entries_this_bar: usize = 0;
        let candidate_by_asset: HashMap<i64, &SleeveSignalInput> =
            candidates.iter().map(|s| (s.asset_id, *s)).collect();
        let mut newly_opened_carry_assets: Vec<(i64, i64)> = Vec::new();
        let mut failed_carry_assets: HashSet<i64> = HashSet::new();
        let pre_phase2_last_entry_ts_ms = state.last_entry_ts_ms;
        let mut phase2_entry_ts_by_pid: Vec<(i64, i64)> = Vec::new();

        for sig in &candidates {
            let sig = *sig;
            let is_flipped_entry =
                sig.rebalance_action == ACTION_FLIP && flipped_assets.contains(&sig.asset_id);
            let is_chop_sig = sig.event_trigger.as_deref() == Some(TRIGGER_CHOP_CARRY_RV_PAIR);
            let is_carry_sig = sig.event_trigger.as_deref() == Some(TRIGGER_CARRY_PAIR);
            let is_tradfi_sig = sig.event_trigger.as_deref() == Some(TRIGGER_TRADFI_REV_CARRY);
            let is_chop_hedge_leg = is_chop_hedge_for_net(sig, active_chop_net_notional);
            let is_carry_hedge_leg = is_carry_hedge_for_net(sig, active_carry_net_notional);
            let is_increase = sig.rebalance_action == ACTION_INCREASE;
            let Some(&asset) = asset_by_id.get(&sig.asset_id) else {
                if is_carry_sig && !is_increase {
                    failed_carry_assets.insert(sig.asset_id);
                }
                continue;
            };
            let is_tradfi_sig = is_tradfi_sig
                || aegis_core::is_hip3_tradfi_coin(&asset.coin)
                || aegis_core::is_hip3_tradfi_coin(&asset.symbol);

            if s5_dd_halted && is_tradfi_sig {
                continue;
            }

            if let Some(weak_sleeve) = frozen_weakest_sleeve {
                if !is_flipped_entry
                    && !is_chop_hedge_leg
                    && !is_carry_hedge_leg
                    && !is_tradfi_sig
                    && signal_dominant_sleeve(sig) == weak_sleeve
                {
                    if is_carry_sig && !is_increase {
                        failed_carry_assets.insert(sig.asset_id);
                    }
                    continue;
                }
            }

            if !is_flipped_entry
                && state
                    .cooldown_until_ms
                    .get(&sig.asset_id)
                    .is_some_and(|(exp, _, _)| *exp > bar_close_ts_ms)
            {
                if is_carry_sig && !is_increase {
                    failed_carry_assets.insert(sig.asset_id);
                }
                continue;
            }

            let carry_partner_id_opt = if is_carry_sig {
                cycle_out.carry_partner_by_asset.get(&sig.asset_id).copied()
            } else {
                None
            };
            let partner_active_opposite_carry = is_carry_sig
                && carry_partner_id_opt.is_some_and(|partner_id| {
                    state.active_positions.get(&partner_id).is_some_and(|p| {
                        let opposite_side = OrderSide::parse(&p.side)
                            .ok()
                            .is_some_and(|ps| ps.sign() * sig.target_weight < 0.0);
                        let paired_with_other = extract_carry_pair_group_id(&p.client_order_id)
                            .is_some_and(|g| {
                                state.active_positions.values().any(|other| {
                                    other.asset_id != partner_id
                                        && other.asset_id != sig.asset_id
                                        && state.carry_position_pids.contains(&other.id)
                                        && extract_carry_pair_group_id(&other.client_order_id)
                                            == Some(g)
                                })
                            });
                        state.carry_position_pids.contains(&p.id)
                            && opposite_side
                            && !paired_with_other
                    })
                });
            let requires_fresh_carry_pair = is_carry_sig
                && !is_carry_hedge_leg
                && !is_increase
                && !partner_active_opposite_carry;

            let active_slots = state.active_positions.len() + state.pending_increases.len();
            let active_tradfi_slots = state
                .active_positions
                .values()
                .chain(state.pending_increases.values())
                .filter(|p| {
                    state.tradfi_position_pids.contains(&p.id)
                        || asset_by_id
                            .get(&p.asset_id)
                            .is_some_and(|a| aegis_core::is_hip3_tradfi_coin(&a.coin))
                })
                .count();
            let active_crypto_slots = active_slots.saturating_sub(active_tradfi_slots);
            if is_tradfi_sig {
                let max_tradfi_slots = config.allocator.tradfi_sleeve.max_positions.max(1);
                if active_tradfi_slots >= max_tradfi_slots {
                    state.max_positions_blocks += 1;
                    continue;
                }
            } else {
                let max_slots = config.max_open_positions.max(1);
                if requires_fresh_carry_pair {
                    if active_crypto_slots + 2 > max_slots {
                        state.max_positions_blocks += 1;
                        failed_carry_assets.insert(sig.asset_id);
                        continue;
                    }
                } else if active_crypto_slots >= max_slots {
                    state.max_positions_blocks += 1;
                    if is_carry_sig && !is_increase {
                        failed_carry_assets.insert(sig.asset_id);
                    }
                    continue;
                }
            }

            if config.max_entries_per_bar > 0 {
                let needed_entries = if requires_fresh_carry_pair { 2 } else { 1 };
                if entries_this_bar + needed_entries > config.max_entries_per_bar {
                    state.max_entries_per_bar_blocks += 1;
                    if is_carry_sig && !is_increase {
                        failed_carry_assets.insert(sig.asset_id);
                    }
                    continue;
                }
            }

            if requires_fresh_carry_pair {
                let Some(partner_id) = carry_partner_id_opt else {
                    failed_carry_assets.insert(sig.asset_id);
                    continue;
                };
                if state.active_positions.contains_key(&partner_id)
                    || failed_carry_assets.contains(&partner_id)
                {
                    failed_carry_assets.insert(sig.asset_id);
                    continue;
                }
                let Some(&partner_sig) = candidate_by_asset.get(&partner_id) else {
                    failed_carry_assets.insert(sig.asset_id);
                    continue;
                };
                let partner_openable_action = matches!(
                    partner_sig.rebalance_action.as_str(),
                    ACTION_OPEN_LONG | ACTION_OPEN_SHORT | ACTION_FLIP
                );
                let partner_flipped = partner_sig.rebalance_action == ACTION_FLIP
                    && flipped_assets.contains(&partner_id);
                let partner_on_cooldown = !partner_flipped
                    && state
                        .cooldown_until_ms
                        .get(&partner_id)
                        .is_some_and(|(exp, _, _)| *exp > bar_close_ts_ms);
                if !partner_openable_action
                    || partner_sig.event_trigger.as_deref() != Some(TRIGGER_CARRY_PAIR)
                    || sig.target_weight * partner_sig.target_weight >= 0.0
                    || partner_on_cooldown
                {
                    failed_carry_assets.insert(sig.asset_id);
                    continue;
                }
            }

            // Leak L2: Track intra-bar entry cursor within [bar_open_ts_ms, bar_close_ts_ms].
            // When bar_duration_ms < interval_ms (e.g. 1m bars with 150s cooldown), consecutive
            // bars remain blocked; when bar_duration_ms >= interval_ms (e.g. 4h), spaced entries fit.
            let sim_entry_ts = if is_flipped_entry
                || is_chop_hedge_leg
                || is_carry_hedge_leg
                || interval_ms <= 0
            {
                state
                    .last_entry_ts_ms
                    .map(|last| last.max(bar_open_ts_ms))
                    .unwrap_or(bar_open_ts_ms)
            } else {
                let candidate_ts = state
                    .last_entry_ts_ms
                    .map(|last| (last + interval_ms).max(bar_open_ts_ms))
                    .unwrap_or(bar_open_ts_ms);
                if candidate_ts > bar_close_ts_ms {
                    state.entry_interval_blocks += 1;
                    if is_carry_sig && !is_increase {
                        failed_carry_assets.insert(sig.asset_id);
                    }
                    continue;
                }
                candidate_ts
            };

            let raw_capped_weight = sig
                .target_weight
                .clamp(-max_per_pos_weight, max_per_pos_weight);
            let capped_target_weight = if dd_gross_mult < 1.0
                && !is_chop_hedge_leg
                && !is_carry_hedge_leg
                && !is_tradfi_sig
            {
                raw_capped_weight * dd_gross_mult
            } else {
                raw_capped_weight
            };
            let cur_vec = state.active_positions_snapshot();
            let cur_ledger = risk_engine.evaluate_ledger(state.realized_cash_equity, &cur_vec);
            let (eff_risk, atr_opt) = if is_chop_sig {
                (&chop_risk, None)
            } else if is_carry_sig {
                (&carry_risk, None)
            } else if is_tradfi_sig {
                let bars = point_bars.get(&asset.id).copied().unwrap_or(&[]);
                let atr = resolve_bar_atr_for_asset(
                    bars,
                    asset.mark_price,
                    tradfi_risk.limits.protective_stop_default_pct,
                    config,
                    eff_bar_duration_ms,
                    true,
                );
                (&tradfi_risk, Some(atr))
            } else {
                let bars = point_bars.get(&asset.id).copied().unwrap_or(&[]);
                let atr = resolve_bar_atr(
                    bars,
                    asset.mark_price,
                    risk_engine.limits.protective_stop_default_pct,
                    config,
                    eff_bar_duration_ms,
                );
                (risk_engine, Some(atr))
            };

            let (effective_current_w, existing_side_opt) = if is_increase {
                let Some(pos) = state.active_positions.get(&sig.asset_id) else {
                    continue;
                };
                if PositionStatus::parse(&pos.status) != PositionStatus::Open
                    || state.pending_increases.contains_key(&sig.asset_id)
                {
                    continue;
                }
                let side = OrderSide::parse(&pos.side)?;
                let live_current_w = if cur_ledger.total_equity_usdc > 1e-6 {
                    (pos.current_price.max(pos.entry_price) * pos.filled_quantity
                        / cur_ledger.total_equity_usdc)
                        * side.sign()
                } else {
                    pos.portfolio_weight.abs() * side.sign()
                };
                (live_current_w, Some(side))
            } else {
                (0.0, None)
            };

            let mut plan = eff_risk.size_working_order_from_weights(
                asset,
                capped_target_weight,
                effective_current_w,
                sig.w_s1_carry_mom,
                sig.w_s2_trend_breakout,
                sig.w_s3_event_reversion,
                &cur_ledger,
                atr_opt,
            );
            if !plan.approved {
                if is_carry_sig && !is_increase {
                    failed_carry_assets.insert(sig.asset_id);
                }
                continue;
            }
            if let Some(existing_side) = existing_side_opt {
                if plan.side != existing_side {
                    continue;
                }
            }

            // Hold-cost vs gross-edge gate (`v2.2`) on fresh directional S1/S2 entries
            let is_active_s3_flush = sig.event_trigger.as_deref() == Some("CAPITULATION_FLUSH")
                && sig.w_s3_event_reversion.abs() > 1e-6;
            let eff_hold_stop_pct = if eff_risk.limits.signal_first_catastrophe_stop_enabled
                && !is_chop_sig
                && !is_carry_sig
                && !is_tradfi_sig
                && plan.limit_price > 0.0
            {
                (resolve_stop_distance(
                    plan.limit_price,
                    atr_opt,
                    asset.tick_size,
                    &eff_risk.limits,
                ) / plan.limit_price)
                    * 100.0
            } else {
                plan.stop_distance_pct
            };
            if config.enable_funding_hold_cost_gate
                && !is_chop_sig
                && !is_carry_sig
                && !is_tradfi_sig
                && !is_flipped_entry
                && !is_increase
                && !is_active_s3_flush
                && !passes_funding_hold_cost_gate(
                    plan.side,
                    asset.funding_rate_hourly,
                    eff_hold_stop_pct,
                    plan.tp_distance_pct,
                    config.expected_directional_hold_hours,
                )
            {
                state.funding_hold_cost_blocks += 1;
                continue;
            }

            // Empirical 30d covariance portfolio sigma ceiling (`v2.2`)
            if !is_chop_sig
                && !is_carry_sig
                && !is_tradfi_sig
                && has_empirical_cov
                && !cov_matrix.is_empty()
            {
                let mut base_exposures = vec![0.0_f64; cov_asset_ids.len()];
                for pos in state
                    .active_positions
                    .values()
                    .chain(state.pending_increases.values())
                {
                    if state.tradfi_position_pids.contains(&pos.id)
                        || is_tradfi_asset_id(pos.asset_id)
                    {
                        continue;
                    }
                    if let (Some(&idx), Ok(p_side)) = (
                        cov_idx_by_asset.get(&pos.asset_id),
                        OrderSide::parse(&pos.side),
                    ) {
                        let p_notional = pos
                            .committed_notional_usdc
                            .max(pos.entry_price * pos.filled_quantity)
                            .max(pos.reserved_margin_usdc * lev_mult);
                        if p_notional.is_finite() && p_notional > 0.0 {
                            base_exposures[idx] += p_notional * p_side.sign();
                        }
                    }
                }
                if let Some(&cand_idx) = cov_idx_by_asset.get(&asset.id) {
                    let cur_sigma = risk_engine.compute_portfolio_sigma(
                        cur_ledger.total_equity_usdc,
                        &base_exposures,
                        &cov_matrix,
                    );
                    let mut cand_exposures = base_exposures.clone();
                    cand_exposures[cand_idx] += plan.target_notional_usdc * plan.side.sign();
                    let new_sigma = risk_engine.compute_portfolio_sigma(
                        cur_ledger.total_equity_usdc,
                        &cand_exposures,
                        &cov_matrix,
                    );
                    if new_sigma > cur_sigma + 1e-9
                        && risk_engine
                            .check_portfolio_covariance_sigma(
                                cur_ledger.total_equity_usdc,
                                &cand_exposures,
                                &cov_matrix,
                            )
                            .is_err()
                    {
                        let max_sigma = risk_engine.limits.max_portfolio_sigma_pct.max(0.05);
                        let alpha = if cur_sigma >= max_sigma - 1e-9 {
                            0.0
                        } else if cur_sigma <= 1e-12 {
                            risk_engine.covariance_scale_factor(new_sigma)
                        } else {
                            ((max_sigma - cur_sigma) / (new_sigma - cur_sigma)).clamp(0.0, 1.0)
                        };
                        if alpha <= 1e-6 {
                            state.covariance_heat_blocks += 1;
                            continue;
                        }
                        let scaled_target_w = effective_current_w
                            + (capped_target_weight - effective_current_w) * alpha;
                        let resized = eff_risk.size_working_order_from_weights(
                            asset,
                            scaled_target_w,
                            effective_current_w,
                            sig.w_s1_carry_mom,
                            sig.w_s2_trend_breakout,
                            sig.w_s3_event_reversion,
                            &cur_ledger,
                            atr_opt,
                        );
                        if !resized.approved {
                            state.covariance_heat_blocks += 1;
                            continue;
                        }
                        let mut verify_exposures = base_exposures;
                        verify_exposures[cand_idx] +=
                            resized.target_notional_usdc * resized.side.sign();
                        if risk_engine
                            .check_portfolio_covariance_sigma(
                                cur_ledger.total_equity_usdc,
                                &verify_exposures,
                                &cov_matrix,
                            )
                            .is_err()
                        {
                            state.covariance_heat_blocks += 1;
                            continue;
                        }
                        plan = resized;
                    }
                }
            }

            // Lever N6: Defer adverse-funding non-flip/non-hedge entries right before UTC hourly settlement.
            if config.funding_entry_timing_enabled
                && !is_flipped_entry
                && !is_chop_hedge_leg
                && !is_carry_hedge_leg
            {
                let adverse_funding = plan.side.sign() * asset.funding_rate_hourly;
                let defer_window_ms = config.funding_entry_defer_window_sec.clamp(0, 3_600) * 1000;
                if adverse_funding >= config.funding_entry_defer_min_rate_hourly
                    && ms_to_hour <= defer_window_ms
                {
                    state.funding_defer_blocks += 1;
                    if is_carry_sig && !is_increase {
                        failed_carry_assets.insert(sig.asset_id);
                    }
                    continue;
                }
            }

            let pid = state.next_pos_id;
            state.next_pos_id += 1;
            state
                .initial_limit_price_by_pid
                .insert(pid, plan.limit_price);
            state
                .entry_regime_by_pid
                .insert(pid, cycle_out.breadth.market_regime_label.clone());
            if is_chop_sig {
                state.chop_position_pids.insert(pid);
            }
            if is_carry_sig {
                state.carry_position_pids.insert(pid);
            }
            if is_tradfi_sig {
                state.tradfi_position_pids.insert(pid);
            }
            let is_high_urgency = is_flipped_entry
                || is_chop_hedge_leg
                || is_carry_hedge_leg
                || sig.event_trigger.as_deref() == Some("LIVE_BREAKOUT_SURGE")
                || is_active_s3_flush;
            if config.maker_first_low_urgency_entries && !is_high_urgency {
                state.maker_only_pids.insert(pid);
            }
            state.last_entry_ts_ms = Some(sim_entry_ts);
            entries_this_bar += 1;
            phase2_entry_ts_by_pid.push((pid, sim_entry_ts));
            let (init_stop_px, canonical_r0) = compute_initial_protective_stop_and_r0(
                plan.side,
                plan.limit_price,
                atr_opt,
                asset.tick_size,
                &eff_risk.limits,
            );
            let working_entry_r0 = resolve_frozen_entry_r0(
                plan.limit_price,
                init_stop_px,
                canonical_r0,
                &eff_risk.limits,
            );

            if is_increase {
                state.pending_increases.insert(
                    asset.id,
                    build_working_position(
                        pid,
                        asset.id,
                        format!("bt-inc-{pid}"),
                        &plan,
                        init_stop_px,
                        working_entry_r0,
                        bar_close_ts_ms,
                    ),
                );
            } else {
                let client_order_id = if is_carry_sig {
                    if let Some(partner_id) =
                        cycle_out.carry_partner_by_asset.get(&asset.id).copied()
                    {
                        let existing_group = state
                            .active_positions
                            .get(&partner_id)
                            .filter(|p| {
                                state.carry_position_pids.contains(&p.id)
                                    && OrderSide::parse(&p.side)
                                        .ok()
                                        .is_some_and(|ps| ps != plan.side)
                            })
                            .and_then(|p| extract_carry_pair_group_id(&p.client_order_id))
                            .map(str::to_string);
                        let group = existing_group.unwrap_or_else(|| {
                            format!(
                                "{}x{}-{}",
                                asset.id.min(partner_id),
                                asset.id.max(partner_id),
                                bar_close_ts_ms / 1000
                            )
                        });
                        let side_ch = match plan.side {
                            OrderSide::Long => 'l',
                            OrderSide::Short => 's',
                        };
                        format!("bt-cp-{group}-{side_ch}-{pid}")
                    } else {
                        format!("bt-coid-{pid}")
                    }
                } else {
                    format!("bt-coid-{pid}")
                };
                state.active_positions.insert(
                    asset.id,
                    build_working_position(
                        pid,
                        asset.id,
                        client_order_id,
                        &plan,
                        init_stop_px,
                        working_entry_r0,
                        bar_close_ts_ms,
                    ),
                );
                if is_carry_sig {
                    newly_opened_carry_assets.push((asset.id, pid));
                }
            }
            if is_chop_sig {
                active_chop_net_notional = compute_active_chop_net_notional(state, lev_mult);
            }
            if is_carry_sig {
                active_carry_net_notional = compute_active_carry_net_notional(state, lev_mult);
            }
        }

        // Atomic carry-pair rollback: never end a bar with a freshly opened orphan carry leg.
        if !newly_opened_carry_assets.is_empty() {
            let mut rolled_back_pids: HashSet<i64> = HashSet::new();
            for &(aid, pid) in &newly_opened_carry_assets {
                let Some((pos_side, group_opt)) = state
                    .active_positions
                    .get(&aid)
                    .filter(|p| p.id == pid)
                    .and_then(|p| {
                        OrderSide::parse(&p.side).ok().map(|s| {
                            (
                                s,
                                extract_carry_pair_group_id(&p.client_order_id).map(str::to_string),
                            )
                        })
                    })
                else {
                    continue;
                };
                let designated_partner = cycle_out.carry_partner_by_asset.get(&aid).copied();
                let has_paired_opposite = state.active_positions.values().any(|p| {
                    if p.id == pid
                        || p.asset_id == aid
                        || !state.carry_position_pids.contains(&p.id)
                        || OrderSide::parse(&p.side)
                            .ok()
                            .is_none_or(|ps| ps == pos_side)
                    {
                        return false;
                    }
                    match group_opt.as_deref() {
                        Some(g) => {
                            let p_group = extract_carry_pair_group_id(&p.client_order_id);
                            p_group == Some(g)
                                || (p_group.is_none() && designated_partner == Some(p.asset_id))
                        }
                        None => true,
                    }
                });
                if !has_paired_opposite {
                    state.active_positions.remove(&aid);
                    clear_pid_tracking(state, pid);
                    state.entry_regime_by_pid.remove(&pid);
                    rolled_back_pids.insert(pid);
                }
            }
            if !rolled_back_pids.is_empty() {
                state.last_entry_ts_ms = phase2_entry_ts_by_pid
                    .iter()
                    .rev()
                    .find(|(pid, _)| !rolled_back_pids.contains(pid))
                    .map(|&(_, ts)| ts)
                    .or(pre_phase2_last_entry_ts_ms);
            }
        }
    }

    Ok(())
}

/// Resolves frozen `entry_r0` preserving exact tick-rounded stop distance in standard mode
/// while keeping canonical ATR `r0` when `signal_first_catastrophe_stop_enabled` widens the stop.
#[inline]
fn resolve_frozen_entry_r0(
    entry_price: f64,
    protective_stop_px: f64,
    canonical_r0: f64,
    limits: &aegis_risk::RiskLimitsConfig,
) -> f64 {
    let use_canonical = limits.signal_first_catastrophe_stop_enabled
        && !limits.is_carry_pair_mode
        && !limits.is_tradfi_sleeve_mode
        && !limits.allow_sub_1r_tp;
    if use_canonical && canonical_r0.is_finite() && canonical_r0 > 0.0 {
        canonical_r0
    } else if protective_stop_px > 0.0 {
        (entry_price - protective_stop_px).abs()
    } else if canonical_r0.is_finite() && canonical_r0 > 0.0 {
        canonical_r0
    } else {
        0.0
    }
}

fn build_working_position(
    pid: i64,
    asset_id: i64,
    client_order_id: String,
    plan: &aegis_risk::WorkingOrderSizingPlan,
    protective_stop_px: f64,
    canonical_r0: f64,
    ts_ms: i64,
) -> PositionRecord {
    let eff_stop_px = if protective_stop_px.is_finite() && protective_stop_px > 0.0 {
        protective_stop_px
    } else {
        plan.protective_stop_px
    };
    let entry_r0 = if canonical_r0.is_finite() && canonical_r0 > 0.0 {
        canonical_r0
    } else if eff_stop_px > 0.0 {
        (plan.limit_price - eff_stop_px).abs()
    } else {
        0.0
    };
    PositionRecord {
        id: pid,
        asset_id,
        client_order_id,
        side: plan.side.as_str().to_string(),
        status: "WORKING".to_string(),
        fsm_state: "WORKING_ALO".to_string(),
        entry_price: plan.limit_price,
        current_price: plan.limit_price,
        exit_price: None,
        requested_quantity: plan.requested_quantity,
        filled_quantity: 0.0,
        reserved_margin_usdc: plan.reserved_margin_usdc,
        committed_notional_usdc: 0.0,
        portfolio_weight: plan.portfolio_weight,
        s1_weight_contrib: plan.s1_weight_contrib,
        s2_weight_contrib: plan.s2_weight_contrib,
        s3_weight_contrib: plan.s3_weight_contrib,
        protective_stop_px: eff_stop_px,
        entry_r0,
        protective_stop_oid: None,
        take_profit_px: plan.take_profit_px,
        take_profit_oid: None,
        highest_price_seen: plan.limit_price,
        lowest_price_seen: plan.limit_price,
        chase_count: 0,
        realized_pnl_usdc: 0.0,
        unrealized_pnl_usdc: 0.0,
        fees_paid_usdc: 0.0,
        funding_accrued_usdc: 0.0,
        slippage_paid_usdc: 0.0,
        exchange_order_id: Some(format!("hl-bt-{pid}")),
        created_at_ms: ts_ms,
        opened_at_ms: None,
        closed_at_ms: None,
        updated_at_ms: ts_ms,
        exit_reason: None,
    }
}

/// Step 6: Records end-of-bar `PortfolioSnapshot` stamped at `bar_close_ts_ms` (`R14-L22`) and updates drawdown/return series.
pub fn record_bar_snapshot(
    bar_close_ts_ms: i64,
    cycle_out: &SignalCycleOutput,
    risk_engine: &RiskEngine,
    state: &mut SimulationState,
) {
    let end_positions = state.active_positions_snapshot();
    let end_ledger = risk_engine.evaluate_ledger(state.realized_cash_equity, &end_positions);

    let bar_ret = if state.prev_total_equity > 1e-6 {
        (end_ledger.total_equity_usdc - state.prev_total_equity) / state.prev_total_equity
    } else {
        0.0
    };
    state.bar_returns.push(bar_ret);
    state.prev_total_equity = end_ledger.total_equity_usdc;
    state.peak_equity = state.peak_equity.max(end_ledger.total_equity_usdc);
    if state.peak_equity > 0.0 {
        let dd = if end_ledger.total_equity_usdc <= 0.0 {
            100.0
        } else {
            (((state.peak_equity - end_ledger.total_equity_usdc) / state.peak_equity) * 100.0)
                .clamp(0.0, 100.0)
        };
        state.max_drawdown_pct = state.max_drawdown_pct.max(dd);
    }

    state
        .rolling_24h_equity
        .push_back((bar_close_ts_ms, end_ledger.total_equity_usdc));
    state.last_bar_close_ts_ms = Some(bar_close_ts_ms);

    state.equity_curve.push(PortfolioSnapshot {
        id: (state.equity_curve.len() + 1) as i64,
        total_equity_usdc: end_ledger.total_equity_usdc,
        uncapped_equity_usdc: end_ledger.total_equity_usdc,
        available_cash_usdc: end_ledger.available_cash_usdc,
        reserved_order_cash_usdc: end_ledger.reserved_order_cash_usdc,
        committed_notional_usdc: end_ledger.committed_notional_usdc,
        net_notional_usdc: end_ledger.net_notional_usdc,
        gross_leverage_x: end_ledger.gross_leverage_x,
        net_leverage_x: end_ledger.net_leverage_x,
        market_beta_exposure: cycle_out.breadth.market_beta_exposure,
        market_breadth_bull: cycle_out.breadth.market_breadth_bull,
        market_regime_label: cycle_out.breadth.market_regime_label.clone(),
        risk_tier: cycle_out.risk_tier.as_str().to_string(),
        leverage_multiplier: cycle_out.leverage_multiplier,
        s1_gross_weight: cycle_out.s1_gross_weight,
        s2_gross_weight: cycle_out.s2_gross_weight,
        s3_gross_weight: cycle_out.s3_gross_weight,
        s4_gross_weight: cycle_out.s4_gross_weight,
        working_order_count: end_ledger.working_order_count,
        open_long_count: end_ledger.open_long_count,
        open_short_count: end_ledger.open_short_count,
        eligible_coin_count: cycle_out.breadth.eligible_coin_count,
        created_at_ms: bar_close_ts_ms,
        updated_at_ms: bar_close_ts_ms,
    });
}

/// Attributes remaining end-of-run `OPEN` positions' net unrealized PnL across S1/S2/S3/S4/S5.
pub fn finalize_open_attribution(state: &mut SimulationState) -> Result<()> {
    let mut attributions = Vec::new();
    for pos in state.active_positions.values() {
        if PositionStatus::parse(&pos.status) == PositionStatus::Open {
            let side = OrderSide::parse(&pos.side)?;
            let is_carry = state.carry_position_pids.contains(&pos.id);
            let is_tradfi = state.tradfi_position_pids.contains(&pos.id);
            let open_net_pnl = round_dp(
                pos.unrealized_pnl_usdc - pos.fees_paid_usdc + pos.funding_accrued_usdc,
                4,
            );
            attributions.push((
                is_carry,
                is_tradfi,
                open_net_pnl,
                pos.unrealized_pnl_usdc,
                pos.fees_paid_usdc,
                pos.funding_accrued_usdc,
                side,
                pos.s1_weight_contrib,
                pos.s2_weight_contrib,
                pos.s3_weight_contrib,
            ));
        }
    }
    for (is_carry, is_tradfi, open_net_pnl, gross, fees, funding, side, w1, w2, w3) in attributions
    {
        record_sleeve_attribution(
            state,
            is_carry,
            is_tradfi,
            open_net_pnl,
            gross,
            fees,
            funding,
            side,
            w1,
            w2,
            w3,
            false,
        );
    }
    Ok(())
}
