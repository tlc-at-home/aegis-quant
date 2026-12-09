//! Walk-Forward Simulation State, Fill/Stop/Funding Settlement & Live-Gate Parity (`aegis-backtest::settlement`).

use crate::config::BacktestConfig;
use aegis_core::indicators::{compute_atr as core_compute_atr, timeframe_to_ms};
use aegis_core::{
    round_dp, CooldownAssetView, ExchangeAsset, OhlcvBar, OrderSide, PortfolioSnapshot,
    PositionRecord, PositionStatus, Result,
};
use aegis_risk::{
    compute_atr_from_bars, round_to_lot, round_to_tick, CapitalLedgerState, RiskEngine,
    StopEvaluationInput,
};
use aegis_signals::{
    effective_early_loser_threshold, SignalCycleOutput, SleeveSignalInput, ACTION_CLOSE,
    ACTION_COOLDOWN_BLOCKED, ACTION_FLIP, ACTION_INCREASE, ACTION_OPEN_LONG, ACTION_OPEN_SHORT,
    ACTION_OVEREXTENDED_BLOCKED, ACTION_RANGE_BOTTOM_BLOCKED, ACTION_REDUCE, ACTION_REGIME_BLOCKED,
};
use std::collections::{HashMap, HashSet, VecDeque};

/// Mutable walk-forward simulation state carried across bars.
#[derive(Debug, Clone)]
pub struct SimulationState {
    pub realized_cash_equity: f64,
    pub active_positions: HashMap<i64, PositionRecord>,
    pub pending_increases: HashMap<i64, PositionRecord>,
    pub initial_limit_price_by_pid: HashMap<i64, f64>,
    pub maker_only_pids: HashSet<i64>,
    pub chop_position_pids: HashSet<i64>,
    pub entry_regime_by_pid: HashMap<i64, String>,
    pub closed_positions: Vec<PositionRecord>,
    pub cooldown_until_ms: HashMap<i64, (i64, String, String)>,
    pub rolling_24h_equity: VecDeque<(i64, f64)>,
    pub equity_curve: Vec<PortfolioSnapshot>,
    pub bar_returns: Vec<f64>,
    pub prev_total_equity: f64,
    pub peak_equity: f64,
    pub max_drawdown_pct: f64,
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
    pub total_fees_usdc: f64,
    pub total_funding_usdc: f64,
    pub s1_attribution_usdc: f64,
    pub s2_attribution_usdc: f64,
    pub s3_attribution_usdc: f64,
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
            entry_regime_by_pid: HashMap::new(),
            closed_positions: Vec::new(),
            cooldown_until_ms: HashMap::new(),
            rolling_24h_equity: VecDeque::new(),
            equity_curve: Vec::new(),
            bar_returns: Vec::new(),
            prev_total_equity: initial_equity_usdc,
            peak_equity: initial_equity_usdc,
            max_drawdown_pct: 0.0,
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
            total_fees_usdc: 0.0,
            total_funding_usdc: 0.0,
            s1_attribution_usdc: 0.0,
            s2_attribution_usdc: 0.0,
            s3_attribution_usdc: 0.0,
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
    if !config.wall_clock_normalize_indicators {
        return compute_atr_from_bars(bars, 14, mark_price, default_pct);
    }
    let bar_ms = bars
        .last()
        .and_then(|b| timeframe_to_ms(&b.timeframe))
        .unwrap_or(bar_duration_ms)
        .max(60_000);
    let bar_hours = (bar_ms as f64) / 3_600_000.0;
    if (bar_hours - 4.0).abs() < 0.05 {
        return compute_atr_from_bars(bars, 14, mark_price, default_pct);
    }
    let mult = (4.0 / bar_hours).clamp(0.25, 16.0);
    let period = (14.0 * mult).round().clamp(2.0, 224.0) as usize;
    let scale = mult.sqrt();
    let floor_pct = 0.004 / scale;
    let fallback_pct = default_pct.max(0.005) / (2.2 * scale);
    core_compute_atr(
        bars,
        period,
        mark_price,
        Some(floor_pct),
        Some(fallback_pct),
    ) * scale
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
    let sign = side.sign();
    let s1_signed = w_s1 * sign;
    let s2_signed = w_s2 * sign;
    let s3_signed = w_s3 * sign;
    let abs_sum = w_s1.abs() + w_s2.abs() + w_s3.abs();
    let signed_sum = s1_signed + s2_signed + s3_signed;
    if signed_sum.abs() >= 0.25 * abs_sum && signed_sum.abs() > 1e-6 {
        *s1_attr += net_pnl * (s1_signed / signed_sum);
        *s2_attr += net_pnl * (s2_signed / signed_sum);
        *s3_attr += net_pnl * (s3_signed / signed_sum);
        return;
    }
    let aligned_sum = s1_signed.max(0.0) + s2_signed.max(0.0) + s3_signed.max(0.0);
    if aligned_sum > 1e-6 {
        *s1_attr += net_pnl * (s1_signed.max(0.0) / aligned_sum);
        *s2_attr += net_pnl * (s2_signed.max(0.0) / aligned_sum);
        *s3_attr += net_pnl * (s3_signed.max(0.0) / aligned_sum);
    } else if abs_sum > 1e-6 {
        *s1_attr += net_pnl * (w_s1.abs() / abs_sum);
        *s2_attr += net_pnl * (w_s2.abs() / abs_sum);
        *s3_attr += net_pnl * (w_s3.abs() / abs_sum);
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

    let total_pos_net = round_dp(
        gross_pnl - exit_fee - pos.fees_paid_usdc + pos.funding_accrued_usdc,
        4,
    );
    attribute_pnl_to_sleeves(
        total_pos_net,
        side,
        pos.s1_weight_contrib,
        pos.s2_weight_contrib,
        pos.s3_weight_contrib,
        &mut state.s1_attribution_usdc,
        &mut state.s2_attribution_usdc,
        &mut state.s3_attribution_usdc,
    );

    pos.status = "CLOSED".to_string();
    pos.fsm_state = "CLOSED".to_string();
    pos.exit_price = Some(exit_px);
    pos.reserved_margin_usdc = 0.0;
    pos.committed_notional_usdc = 0.0;
    pos.realized_pnl_usdc = total_pos_net;
    pos.unrealized_pnl_usdc = 0.0;
    pos.fees_paid_usdc = round_dp(pos.fees_paid_usdc + exit_fee, 4);
    pos.slippage_paid_usdc = round_dp(pos.slippage_paid_usdc + exit_slip, 4);
    pos.closed_at_ms = Some(bar_close_ts_ms);
    pos.updated_at_ms = bar_close_ts_ms;
    pos.exit_reason = Some(reason);
    Ok(pos)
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
    let tick_floor = asset.tick_size.max(1e-8);
    let frac = (trim_qty / pos.filled_quantity.max(1e-12)).clamp(0.0, 1.0);
    let alloc_entry_fee = round_dp(pos.fees_paid_usdc * frac, 4);
    let alloc_funding = round_dp(pos.funding_accrued_usdc * frac, 4);
    let raw_px = asset.mark_price;
    let exit_px = round_dp((raw_px * (1.0 - side.sign() * slip)).max(tick_floor), 8);
    let gross_pnl = round_dp((exit_px - pos.entry_price) * trim_qty * side.sign(), 4);
    let exit_fee = round_dp(exit_px * trim_qty * (taker_fee_bps / 10_000.0), 4);
    let exit_slip = round_dp((raw_px - exit_px).abs() * trim_qty, 4);
    state.realized_cash_equity += gross_pnl - exit_fee;
    state.total_fees_usdc += exit_fee;

    let partial_net = round_dp(gross_pnl - exit_fee - alloc_entry_fee + alloc_funding, 4);
    attribute_pnl_to_sleeves(
        partial_net,
        side,
        pos.s1_weight_contrib,
        pos.s2_weight_contrib,
        pos.s3_weight_contrib,
        &mut state.s1_attribution_usdc,
        &mut state.s2_attribution_usdc,
        &mut state.s3_attribution_usdc,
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
    partial_closed.fees_paid_usdc = round_dp(alloc_entry_fee + exit_fee, 4);
    partial_closed.funding_accrued_usdc = alloc_funding;
    partial_closed.slippage_paid_usdc = exit_slip;
    partial_closed.closed_at_ms = Some(bar_close_ts_ms);
    partial_closed.updated_at_ms = bar_close_ts_ms;
    partial_closed.exit_reason = Some(ACTION_REDUCE.to_string());
    state.closed_positions.push(partial_closed);

    pos.filled_quantity = round_dp(pos.filled_quantity - trim_qty, 8);
    pos.requested_quantity = pos.filled_quantity;
    pos.committed_notional_usdc = round_dp(pos.entry_price * pos.filled_quantity, 4);
    pos.fees_paid_usdc = round_dp((pos.fees_paid_usdc - alloc_entry_fee).max(0.0), 4);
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
    let default_cfg = BacktestConfig::default();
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
    let active_list = state.active_positions_snapshot();
    let pre_ledger = risk_engine.evaluate_ledger(state.realized_cash_equity, &active_list);
    let chop_risk = (!state.chop_position_pids.is_empty())
        .then(|| RiskEngine::new(risk_engine.limits.for_chop_carry_rv()));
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
                let commit = if is_chop {
                    let eff_chop_risk = chop_risk
                        .as_ref()
                        .expect("chop_risk built when chop_position_pids is non-empty");
                    eff_chop_risk.confirm_order_fill_to_open(
                        side,
                        pos.entry_price,
                        pos.requested_quantity,
                        pos.reserved_margin_usdc,
                        true,
                        asset.tick_size,
                        None,
                        &pre_ledger,
                    )
                } else {
                    let bars = point_bars.get(&asset.id).copied().unwrap_or(&[]);
                    let atr = resolve_bar_atr(
                        bars,
                        asset.mark_price,
                        risk_engine.limits.protective_stop_default_pct,
                        config,
                        bar_duration_ms,
                    );
                    risk_engine.confirm_order_fill_to_open(
                        side,
                        pos.entry_price,
                        pos.requested_quantity,
                        pos.reserved_margin_usdc,
                        true,
                        asset.tick_size,
                        Some(atr),
                        &pre_ledger,
                    )
                };
                let fill_ts = bar_open_ts_ms.max(pos.created_at_ms);
                pos.status = "OPEN".to_string();
                pos.fsm_state = "FILLED_OPEN".to_string();
                pos.filled_quantity = commit.filled_quantity;
                pos.reserved_margin_usdc = 0.0;
                pos.committed_notional_usdc = commit.committed_notional_usdc;
                pos.protective_stop_px = commit.protective_stop_px;
                pos.entry_r0 = if commit.protective_stop_px > 0.0 {
                    (pos.entry_price - commit.protective_stop_px).abs()
                } else {
                    0.0
                };
                pos.take_profit_px = commit.take_profit_px;
                pos.fees_paid_usdc += commit.fees_paid_usdc;
                pos.opened_at_ms = Some(fill_ts);
                pos.updated_at_ms = fill_ts;
                state.initial_limit_price_by_pid.remove(&pos.id);
                state.maker_only_pids.remove(&pos.id);
                state.realized_cash_equity -= commit.fees_paid_usdc;
                state.total_fees_usdc += commit.fees_paid_usdc;
                just_opened_assets.insert(asset.id);
            }
        }

        let inc_fills = state
            .pending_increases
            .get(&asset.id)
            .is_some_and(|inc| inc.entry_price >= cur_bar.low && inc.entry_price <= cur_bar.high);
        if inc_fills {
            if let Some(inc) = state.pending_increases.remove(&asset.id) {
                state.initial_limit_price_by_pid.remove(&inc.id);
                state.maker_only_pids.remove(&inc.id);
                let inc_is_chop = state.chop_position_pids.remove(&inc.id);
                if let Some(pos) = state.active_positions.get_mut(&asset.id) {
                    if PositionStatus::parse(&pos.status) == PositionStatus::Open {
                        if inc_is_chop {
                            state.chop_position_pids.insert(pos.id);
                        }
                        let old_qty = pos.filled_quantity.max(0.0);
                        let add_qty = inc.requested_quantity.max(0.0);
                        let new_qty = round_dp(old_qty + add_qty, 8);
                        if new_qty > 0.0 {
                            let old_notional = pos.entry_price * old_qty;
                            let add_notional = inc.entry_price * add_qty;
                            let tot_notional = (old_notional + add_notional).max(1e-8);
                            let add_fee = round_dp(add_notional * (maker_fee_bps / 10_000.0), 4);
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
                                    + inc.s1_weight_contrib * add_notional)
                                    / tot_notional,
                                4,
                            );
                            pos.s2_weight_contrib = round_dp(
                                (pos.s2_weight_contrib * old_notional
                                    + inc.s2_weight_contrib * add_notional)
                                    / tot_notional,
                                4,
                            );
                            pos.s3_weight_contrib = round_dp(
                                (pos.s3_weight_contrib * old_notional
                                    + inc.s3_weight_contrib * add_notional)
                                    / tot_notional,
                                4,
                            );
                            pos.portfolio_weight =
                                round_dp(pos.portfolio_weight + inc.portfolio_weight, 4);
                            pos.updated_at_ms = bar_open_ts_ms.max(inc.created_at_ms);
                            state.realized_cash_equity -= add_fee;
                            state.total_fees_usdc += add_fee;
                        }
                    }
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
    let slip = (config.slippage_bps.max(0.0)) / 10_000.0;
    let chop_risk = (!state.chop_position_pids.is_empty())
        .then(|| RiskEngine::new(risk_engine.limits.for_chop_carry_rv()));
    let mut stopped_assets: Vec<(i64, String, f64, f64, String, i64)> = Vec::new();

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
        let (eval_risk, atr_opt) = if is_chop {
            (
                chop_risk
                    .as_ref()
                    .expect("chop_risk built when chop_position_pids is non-empty"),
                None,
            )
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
                    let fill_px = round_dp((raw_px * (1.0 - slip)).max(tick_floor), 8);
                    Some((
                        raw_px,
                        fill_px,
                        "PROTECTIVE_STOP_LONG".to_string(),
                        risk_engine.limits.stop_out_cooldown_sec * 1000,
                    ))
                } else if pos.take_profit_px > 0.0 && cur_bar.high >= pos.take_profit_px {
                    let raw_px = if cur_bar.open > pos.take_profit_px {
                        cur_bar.open
                    } else {
                        pos.take_profit_px
                    };
                    let fill_px = round_dp((raw_px * (1.0 - slip)).max(tick_floor), 8);
                    Some((raw_px, fill_px, "TAKE_PROFIT_LONG".to_string(), 0))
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
                    let fill_px = round_dp((raw_px * (1.0 + slip)).max(tick_floor), 8);
                    Some((
                        raw_px,
                        fill_px,
                        "PROTECTIVE_STOP_SHORT".to_string(),
                        risk_engine.limits.stop_out_cooldown_sec * 1000,
                    ))
                } else if pos.take_profit_px > 0.0 && cur_bar.low <= pos.take_profit_px {
                    let raw_px = if cur_bar.open < pos.take_profit_px {
                        cur_bar.open
                    } else {
                        pos.take_profit_px
                    };
                    let fill_px = round_dp((raw_px * (1.0 + slip)).max(tick_floor), 8);
                    Some((raw_px, fill_px, "TAKE_PROFIT_SHORT".to_string(), 0))
                } else {
                    None
                }
            }
        };

        if let Some((raw_px, fill_px, reason, cd_ms)) = intrabar_hit {
            pos.current_price = cur_bar.close;
            pos.highest_price_seen = pos.highest_price_seen.max(cur_bar.high);
            pos.lowest_price_seen = if pos.lowest_price_seen > 0.0 {
                pos.lowest_price_seen.min(cur_bar.low)
            } else {
                cur_bar.low
            };
            pos.updated_at_ms = bar_close_ts_ms;
            stopped_assets.push((
                asset.id,
                asset.symbol.clone(),
                raw_px,
                fill_px,
                reason,
                cd_ms,
            ));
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
        let held_duration_ms = if carry_earning {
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
        });

        // ME-2 Step 2: Check whether bar close breached the newly ratcheted stop (or stagnation/close TP).
        let stop_eval = eval_risk.evaluate_1s_position_lifecycle(&StopEvaluationInput {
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
            check_tp: true,
            held_duration_ms,
            entry_r0,
        });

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
            let fill_px = round_dp((raw_px * (1.0 - side.sign() * slip)).max(tick_floor), 8);
            stopped_assets.push((
                asset.id,
                asset.symbol.clone(),
                raw_px,
                fill_px,
                reason,
                stop_eval.cooldown_duration_ms,
            ));
        }
    }

    for (aid, sym, raw_px, exit_px, reason, eval_cd_ms) in stopped_assets {
        if let Some(inc) = state.pending_increases.remove(&aid) {
            clear_pid_tracking(state, inc.id);
        }
        if let Some(pos) = state.active_positions.remove(&aid) {
            let is_chop_closed = state.chop_position_pids.contains(&pos.id);
            clear_pid_tracking(state, pos.id);
            let closed = settle_full_close(
                pos,
                raw_px,
                exit_px,
                config.taker_fee_bps,
                bar_close_ts_ms,
                reason.clone(),
                state,
            )?;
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
                        eval_cd_ms
                            .max(risk_engine.limits.stop_out_cooldown_sec * 1000)
                            .max(chop_cd_ms)
                    });
                if cd_ms > 0 {
                    state
                        .cooldown_until_ms
                        .insert(aid, (bar_close_ts_ms + cd_ms, sym, "STOP_OUT".to_string()));
                }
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

/// Clears per-order working/chop tracking identifiers when a position closes, cancels, or aborts.
#[inline]
fn clear_pid_tracking(state: &mut SimulationState, pid: i64) {
    state.initial_limit_price_by_pid.remove(&pid);
    state.maker_only_pids.remove(&pid);
    state.chop_position_pids.remove(&pid);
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
    let slip = (config.slippage_bps.max(0.0)) / 10_000.0;
    let lev_mult = config.allocator.effective_leverage_multiplier();
    let base_min_delta = config.allocator.min_rebalance_delta_weight.max(1e-4);
    let eff_min_delta = (base_min_delta * lev_mult)
        .max(1e-4)
        .min(config.allocator.max_single_asset_weight.max(1e-4));
    let min_hold_ms = config.min_position_hold_sec.max(0) * 1000;
    let early_loser_enabled = config.allocator.hysteresis.early_loser_invalidation_enabled;
    let early_loser_r0_mult = config.allocator.hysteresis.early_loser_r0_mult;
    let early_loser_max_loss_pct = config.allocator.hysteresis.early_loser_max_loss_pct;
    let eff_bar_duration_ms = bar_duration_ms.max(60_000);
    let bar_open_ts_ms = bar_close_ts_ms - eff_bar_duration_ms;
    let chop_risk = RiskEngine::new(risk_engine.limits.for_chop_carry_rv());

    let asset_by_id: HashMap<i64, &ExchangeAsset> =
        point_assets.iter().map(|a| (a.id, a)).collect();

    // Rolling 24h peak-to-trough drawdown check (`max_daily_drawdown_pct`) + Ruin Halt (`min_equity_halt_usdc`)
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
    let drawdown_halted = peak_24h > 0.0 && dd_frac >= config.max_daily_drawdown_pct;
    if drawdown_halted {
        state.drawdown_halt_bars += 1;
    }
    let ruin_halted = mid_ledger.is_ruin_halted(risk_engine.limits.min_equity_halt_usdc);
    if ruin_halted {
        state.ruin_halted = true;
    }
    let entries_halted = drawdown_halted || ruin_halted;

    // ── Phase 1: Exits (CLOSE / FLIP / REDUCE), stale pending_increases cleanup & WORKING updates ──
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
                    let opened_ts = pos.opened_at_ms.unwrap_or(pos.created_at_ms);
                    let held_ms = bar_close_ts_ms.saturating_sub(opened_ts);
                    let upnl_frac = ((asset.mark_price - pos.entry_price)
                        / pos.entry_price.max(1e-12))
                        * side.sign();
                    let loser_thresh = position_early_loser_threshold(
                        pos,
                        early_loser_r0_mult,
                        early_loser_max_loss_pct,
                    );
                    let bypass_hold = !state.chop_position_pids.contains(&pos.id)
                        && early_loser_enabled
                        && upnl_frac <= loser_thresh
                        && held_ms >= 120_000;
                    if min_hold_ms > 0 && held_ms < min_hold_ms && !bypass_hold {
                        false
                    } else if config.profit_gate_signal_exits
                        && sig.rebalance_action == ACTION_CLOSE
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
                    let is_chop_closed = state.chop_position_pids.contains(&pos.id);
                    clear_pid_tracking(state, pos.id);
                    if PositionStatus::parse(&pos.status) == PositionStatus::Open {
                        let side = OrderSide::parse(&pos.side)?;
                        let raw_px = asset.mark_price;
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
                    } else if sig.rebalance_action == ACTION_FLIP {
                        flipped_assets.insert(sig.asset_id);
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
                    let opened_ts = pos.opened_at_ms.unwrap_or(pos.created_at_ms);
                    let held_ms = bar_close_ts_ms.saturating_sub(opened_ts);
                    let upnl_frac = ((asset.mark_price - pos.entry_price)
                        / pos.entry_price.max(1e-12))
                        * side.sign();
                    let loser_thresh = position_early_loser_threshold(
                        &pos,
                        early_loser_r0_mult,
                        early_loser_max_loss_pct,
                    );
                    let bypass_hold = !state.chop_position_pids.contains(&pos.id)
                        && early_loser_enabled
                        && upnl_frac <= loser_thresh
                        && held_ms >= 120_000;
                    if !(min_hold_ms > 0 && held_ms < min_hold_ms && !bypass_hold) {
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
                        }
                    }
                    if full_close {
                        clear_pid_tracking(state, pos.id);
                        let raw_px = asset.mark_price;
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
                    } else if pos.chase_count >= config.max_alo_chase_ticks && !entries_halted {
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
                let is_chop_working = state
                    .active_positions
                    .get(&sig.asset_id)
                    .is_some_and(|p| state.chop_position_pids.contains(&p.id));
                let cur_vec = state.active_positions_snapshot();
                let cur_ledger = risk_engine.evaluate_ledger(state.realized_cash_equity, &cur_vec);
                let (eff_risk, atr_opt) = if is_chop_working {
                    (&chop_risk, None)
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
                let ioc_slip_frac = config
                    .slippage_bps
                    .max(0.0)
                    .min(config.entry_ioc_max_slippage_bps)
                    / 10_000.0;
                let ioc_fill_px = round_dp(
                    (asset.mark_price * (1.0 + w_side.sign() * ioc_slip_frac)).max(tick_floor),
                    8,
                );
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
                    pos.status = "OPEN".to_string();
                    pos.fsm_state = "FILLED_OPEN".to_string();
                    pos.entry_price = ioc_fill_px;
                    pos.current_price = asset.mark_price;
                    pos.filled_quantity = commit.filled_quantity;
                    pos.reserved_margin_usdc = 0.0;
                    pos.committed_notional_usdc = commit.committed_notional_usdc;
                    pos.protective_stop_px = commit.protective_stop_px;
                    pos.entry_r0 = if commit.protective_stop_px > 0.0 {
                        (ioc_fill_px - commit.protective_stop_px).abs()
                    } else {
                        0.0
                    };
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
                    state.initial_limit_price_by_pid.remove(&pos.id);
                    state.maker_only_pids.remove(&pos.id);
                    state.realized_cash_equity -= commit.fees_paid_usdc;
                    state.total_fees_usdc += commit.fees_paid_usdc;
                    state.ioc_escalations += 1;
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
        let is_chop_hedge_for_net = |sig: &SleeveSignalInput, net_notional: f64| -> bool {
            if sig.event_trigger.as_deref() != Some(aegis_signals::TRIGGER_CHOP_CARRY_RV_PAIR) {
                return false;
            }
            let sig_dir = if sig.target_weight >= 0.0 { 1.0 } else { -1.0 };
            net_notional * sig_dir <= -0.5 * risk_engine.limits.min_order_notional_usdc
        };
        let cand_prio = |s: &SleeveSignalInput| -> i32 {
            ((s.rebalance_action == ACTION_FLIP && flipped_assets.contains(&s.asset_id)) as i32) * 2
                + ((is_chop_hedge_for_net(s, active_chop_net_notional) as i32) * 2)
                + ((s.event_trigger.as_deref() == Some("CAPITULATION_FLUSH")) as i32)
        };
        candidates.sort_by(|a, b| {
            cand_prio(b)
                .cmp(&cand_prio(a))
                .then_with(|| b.target_weight.abs().total_cmp(&a.target_weight.abs()))
                .then_with(|| b.day_volume_usdc.total_cmp(&a.day_volume_usdc))
                .then_with(|| a.asset_id.cmp(&b.asset_id))
        });

        let eff_lev_cap = lev_mult.min(risk_engine.limits.max_gross_leverage_x);
        let max_per_pos_weight = if config.enforce_slot_spread_weight_cap {
            ((eff_lev_cap / (config.max_open_positions.max(1) as f64)) * 1.25)
                .min(risk_engine.limits.max_single_asset_weight)
        } else {
            risk_engine.limits.max_single_asset_weight
        };
        let interval_ms = config.min_entry_interval_sec.max(0) * 1000;
        let mut entries_this_bar: usize = 0;

        for sig in candidates {
            let Some(&asset) = asset_by_id.get(&sig.asset_id) else {
                continue;
            };
            let is_flipped_entry =
                sig.rebalance_action == ACTION_FLIP && flipped_assets.contains(&sig.asset_id);
            let is_chop_sig =
                sig.event_trigger.as_deref() == Some(aegis_signals::TRIGGER_CHOP_CARRY_RV_PAIR);
            let is_chop_hedge_leg = is_chop_hedge_for_net(sig, active_chop_net_notional);

            if !is_flipped_entry
                && state
                    .cooldown_until_ms
                    .get(&sig.asset_id)
                    .is_some_and(|(exp, _, _)| *exp > bar_close_ts_ms)
            {
                continue;
            }

            if state.active_positions.len() + state.pending_increases.len()
                >= config.max_open_positions.max(1)
            {
                state.max_positions_blocks += 1;
                continue;
            }

            if config.max_entries_per_bar > 0 && entries_this_bar >= config.max_entries_per_bar {
                state.max_entries_per_bar_blocks += 1;
                continue;
            }

            // Leak L2: Track intra-bar entry cursor within [bar_open_ts_ms, bar_close_ts_ms].
            // When bar_duration_ms < interval_ms (e.g. 1m bars with 150s cooldown), consecutive
            // bars remain blocked; when bar_duration_ms >= interval_ms (e.g. 4h), spaced entries fit.
            let sim_entry_ts = if is_flipped_entry || is_chop_hedge_leg || interval_ms <= 0 {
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
                    continue;
                }
                candidate_ts
            };

            let capped_target_weight = sig
                .target_weight
                .clamp(-max_per_pos_weight, max_per_pos_weight);
            let cur_vec = state.active_positions_snapshot();
            let cur_ledger = risk_engine.evaluate_ledger(state.realized_cash_equity, &cur_vec);
            let (eff_risk, atr_opt) = if is_chop_sig {
                (&chop_risk, None)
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

            let is_increase = sig.rebalance_action == ACTION_INCREASE;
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

            let plan = eff_risk.size_working_order_from_weights(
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
                continue;
            }
            if let Some(existing_side) = existing_side_opt {
                if plan.side != existing_side {
                    continue;
                }
            }

            // Lever N6: Defer adverse-funding non-flip/non-hedge entries right before UTC hourly settlement.
            if config.funding_entry_timing_enabled && !is_flipped_entry && !is_chop_hedge_leg {
                let adverse_funding = plan.side.sign() * asset.funding_rate_hourly;
                let defer_window_ms = config.funding_entry_defer_window_sec.clamp(0, 3_600) * 1000;
                let ms_to_hour = 3_600_000 - bar_close_ts_ms.rem_euclid(3_600_000);
                if adverse_funding >= config.funding_entry_defer_min_rate_hourly
                    && ms_to_hour <= defer_window_ms
                {
                    state.funding_defer_blocks += 1;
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
            let is_high_urgency = is_flipped_entry
                || is_chop_hedge_leg
                || matches!(
                    sig.event_trigger.as_deref(),
                    Some("CAPITULATION_FLUSH" | "LIVE_BREAKOUT_SURGE")
                );
            if config.maker_first_low_urgency_entries && !is_high_urgency {
                state.maker_only_pids.insert(pid);
            }
            state.last_entry_ts_ms = Some(sim_entry_ts);
            entries_this_bar += 1;

            if is_increase {
                state.pending_increases.insert(
                    asset.id,
                    build_working_position(
                        pid,
                        asset.id,
                        format!("bt-inc-{pid}"),
                        &plan,
                        bar_close_ts_ms,
                    ),
                );
            } else {
                state.active_positions.insert(
                    asset.id,
                    build_working_position(
                        pid,
                        asset.id,
                        format!("bt-coid-{pid}"),
                        &plan,
                        bar_close_ts_ms,
                    ),
                );
            }
            if is_chop_sig {
                active_chop_net_notional = compute_active_chop_net_notional(state, lev_mult);
            }
        }
    }

    Ok(())
}

fn build_working_position(
    pid: i64,
    asset_id: i64,
    client_order_id: String,
    plan: &aegis_risk::WorkingOrderSizingPlan,
    ts_ms: i64,
) -> PositionRecord {
    let entry_r0 = if plan.protective_stop_px > 0.0 {
        (plan.limit_price - plan.protective_stop_px).abs()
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
        protective_stop_px: plan.protective_stop_px,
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

/// Attributes remaining end-of-run `OPEN` positions' net unrealized PnL across S1/S2/S3.
pub fn finalize_open_attribution(state: &mut SimulationState) -> Result<()> {
    let mut attributions = Vec::new();
    for pos in state.active_positions.values() {
        if PositionStatus::parse(&pos.status) == PositionStatus::Open {
            let side = OrderSide::parse(&pos.side)?;
            let open_net_pnl = round_dp(
                pos.unrealized_pnl_usdc - pos.fees_paid_usdc + pos.funding_accrued_usdc,
                4,
            );
            attributions.push((
                open_net_pnl,
                side,
                pos.s1_weight_contrib,
                pos.s2_weight_contrib,
                pos.s3_weight_contrib,
            ));
        }
    }
    for (open_net_pnl, side, w1, w2, w3) in attributions {
        attribute_pnl_to_sleeves(
            open_net_pnl,
            side,
            w1,
            w2,
            w3,
            &mut state.s1_attribution_usdc,
            &mut state.s2_attribution_usdc,
            &mut state.s3_attribution_usdc,
        );
    }
    Ok(())
}
