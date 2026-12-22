//! Initial Protective Stop & 1-Second High-Water Chandelier/ATR Trailing Stop Ratchet (`aegis-risk::stops`).

use crate::limits::{round_to_tick, RiskLimitsConfig};
use aegis_core::indicators::compute_atr as core_compute_atr;
use aegis_core::{round_dp, OhlcvBar, OrderSide};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Input bundle for single-source 1-second position lifecycle evaluation (`evaluate_1s_position_lifecycle`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct StopEvaluationInput {
    pub side: OrderSide,
    pub entry_price: f64,
    pub mark_price: f64,
    pub quantity: f64,
    pub current_stop_px: f64,
    pub current_tp_px: f64,
    pub highest_price_seen: f64,
    pub lowest_price_seen: f64,
    pub atr_opt: Option<f64>,
    pub tick_size: f64,
    pub check_tp: bool,
    pub held_duration_ms: Option<i64>,
    #[serde(default)]
    pub entry_r0: Option<f64>,
    #[serde(default)]
    pub is_chop_regime: bool,
}

/// Result of a 1-second protective stop ratchet & take-profit evaluation on an `OPEN` position.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopRatchetEvaluation {
    pub triggered: bool,
    pub new_protective_stop_px: f64,
    pub stop_ratcheted: bool,
    pub take_profit_px: f64,
    pub highest_price_seen: f64,
    pub lowest_price_seen: f64,
    pub stop_distance_pct: f64,
    pub tp_distance_pct: f64,
    pub unrealized_pnl_usdc: f64,
    pub exit_reason: Option<String>,
    pub cooldown_duration_ms: i64,
    #[serde(default)]
    pub partial_tp_1r_triggered: bool,
}

#[inline]
fn tick_step(tick_size: f64) -> f64 {
    if tick_size.is_finite() && tick_size > 0.0 {
        tick_size.max(1e-8)
    } else {
        1e-4
    }
}

/// Computes Average True Range (ATR) over `period` OHLCV bars with an explicit price-fraction floor.
/// Delegates to `aegis_core::indicators::compute_atr` (`R14-M28`).
pub fn compute_atr_from_bars_with_floor(
    bars: &[OhlcvBar],
    period: usize,
    reference_price: f64,
    default_pct: f64,
    floor_pct: f64,
) -> f64 {
    let safe_floor = if floor_pct.is_finite() && floor_pct > 0.0 {
        Some(floor_pct)
    } else {
        None
    };
    let min_default = match safe_floor {
        Some(f) if (f - 0.004).abs() <= f64::EPSILON => 0.005,
        Some(f) => f * 2.2,
        None => 0.0,
    };
    let fallback_pct = if default_pct.is_finite() {
        default_pct.max(min_default) / 2.2
    } else {
        min_default / 2.2
    };
    core_compute_atr(
        bars,
        period,
        reference_price,
        safe_floor,
        Some(fallback_pct),
    )
}

/// Computes Average True Range (ATR) over `period` OHLCV bars with a safe 40 bps price-fraction floor.
/// Delegates to [`compute_atr_from_bars_with_floor`] (`R14-M28`).
pub fn compute_atr_from_bars(
    bars: &[OhlcvBar],
    period: usize,
    reference_price: f64,
    default_pct: f64,
) -> f64 {
    compute_atr_from_bars_with_floor(bars, period, reference_price, default_pct, 0.004)
}

#[inline]
fn effective_min_stop_frac(limits: &RiskLimitsConfig) -> f64 {
    if limits.is_tradfi_sleeve_mode {
        if limits.tradfi_min_stop_pct.is_finite() {
            limits.tradfi_min_stop_pct.clamp(0.0005, 0.05)
        } else {
            0.0025
        }
    } else {
        0.008
    }
}

#[inline]
fn resolve_fixed_fractional_distance(
    ref_px: f64,
    default_pct: f64,
    fallback_pct: f64,
    max_pct: f64,
    min_tick_dist: f64,
) -> f64 {
    let pct = if default_pct.is_finite() && default_pct > 0.0 {
        default_pct
    } else {
        fallback_pct
    };
    let fixed_dist = ref_px * pct;
    let capped_dist = if max_pct.is_finite() && max_pct > 0.0 {
        fixed_dist.min(ref_px * max_pct)
    } else {
        fixed_dist
    };
    capped_dist.max(min_tick_dist)
}

/// Computes the effective stop distance in price units given `entry_price`, optional `atr_value`, and `RiskLimitsConfig`.
pub fn resolve_stop_distance(
    reference_price: f64,
    atr_opt: Option<f64>,
    tick_size: f64,
    limits: &RiskLimitsConfig,
) -> f64 {
    let ref_px = if reference_price.is_finite() {
        reference_price.max(1e-8)
    } else {
        1.0
    };
    let step = tick_step(tick_size);
    if limits.is_carry_pair_mode {
        return resolve_fixed_fractional_distance(
            ref_px,
            limits.protective_stop_default_pct,
            0.060,
            limits.max_protective_stop_pct,
            step * 2.0,
        );
    }
    if limits.allow_sub_1r_tp {
        return resolve_fixed_fractional_distance(
            ref_px,
            limits.protective_stop_default_pct,
            limits.chop_sl_pct,
            limits.max_protective_stop_pct,
            step * 2.0,
        );
    }
    let min_stop_frac = effective_min_stop_frac(limits);
    let min_stop_dist = (ref_px * min_stop_frac).max(step * 2.0);
    let raw_dist = match atr_opt.filter(|v| v.is_finite() && *v > 0.0) {
        Some(atr) => atr * limits.protective_stop_atr_mult,
        None => ref_px * limits.protective_stop_default_pct,
    };
    let capped_dist = if limits.max_protective_stop_pct.is_finite()
        && limits.max_protective_stop_pct > min_stop_frac
    {
        raw_dist.min((ref_px * limits.max_protective_stop_pct).max(min_stop_dist))
    } else {
        raw_dist
    };
    capped_dist.max(min_stop_dist)
}

/// Returns `true` when the macro regime label is a chop/rotational regime
/// (`DEFENSIVE_CHOP` or `NEUTRAL_ROTATION`) eligible for the chop-regime profit-lock ratchet.
pub fn is_chop_profit_lock_regime(label: &str) -> bool {
    matches!(
        label.trim().to_ascii_uppercase().as_str(),
        "DEFENSIVE_CHOP" | "NEUTRAL_ROTATION"
    )
}

/// Computes the effective initial protective stop distance in price units, decoupling to the hard
/// catastrophe floor (`catastrophe_stop_pct`, clamped to `[0.15, 0.50]`) on directional crypto
/// sleeves when `signal_first_catastrophe_stop_enabled` is `true`, while always preserving at
/// least the canonical ATR stop distance `r0`.
pub fn resolve_catastrophe_stop_distance(
    reference_price: f64,
    atr_opt: Option<f64>,
    tick_size: f64,
    limits: &RiskLimitsConfig,
) -> f64 {
    let r0 = resolve_stop_distance(reference_price, atr_opt, tick_size, limits);
    if limits.signal_first_catastrophe_stop_enabled
        && !limits.is_carry_pair_mode
        && !limits.is_tradfi_sleeve_mode
        && !limits.allow_sub_1r_tp
    {
        let ref_px = if reference_price.is_finite() {
            reference_price.max(1e-8)
        } else {
            1.0
        };
        let cat_pct = if limits.catastrophe_stop_pct.is_finite() {
            limits.catastrophe_stop_pct.clamp(0.15, 0.50)
        } else {
            0.30
        };
        (ref_px * cat_pct).max(r0)
    } else {
        r0
    }
}

/// Computes the effective take-profit distance in price units given `reference_price`, optional `atr_value`, and `RiskLimitsConfig`.
pub fn resolve_take_profit_distance(
    reference_price: f64,
    atr_opt: Option<f64>,
    tick_size: f64,
    limits: &RiskLimitsConfig,
) -> f64 {
    if limits.is_carry_pair_mode {
        return 0.0;
    }
    let ref_px = if reference_price.is_finite() {
        reference_price.max(1e-8)
    } else {
        1.0
    };
    let step = tick_step(tick_size);
    if limits.allow_sub_1r_tp {
        return resolve_fixed_fractional_distance(
            ref_px,
            limits.take_profit_default_pct,
            limits.chop_tp_pct,
            limits.max_take_profit_pct,
            step * 4.0,
        );
    }
    let min_stop_frac = effective_min_stop_frac(limits);
    let min_tp_frac = if limits.is_tradfi_sleeve_mode {
        min_stop_frac * 1.5
    } else {
        0.012
    };
    let min_tp_dist = (ref_px * min_tp_frac).max(step * 4.0);
    let stop_dist = resolve_stop_distance(ref_px, atr_opt, tick_size, limits);
    let stop_floor = stop_dist * 1.25;
    let raw_dist = match atr_opt.filter(|v| v.is_finite() && *v > 0.0) {
        Some(atr) => atr * limits.take_profit_atr_mult,
        None => ref_px * limits.take_profit_default_pct,
    };
    let capped_dist =
        if limits.max_take_profit_pct.is_finite() && limits.max_take_profit_pct > min_tp_frac {
            raw_dist.min(
                (ref_px * limits.max_take_profit_pct)
                    .max(min_tp_dist)
                    .max(stop_floor),
            )
        } else {
            raw_dist
        };
    capped_dist.max(min_tp_dist).max(stop_floor)
}

/// Computes `(initial_protective_stop_px, canonical_r0)` for a newly placed `WORKING` or newly
/// filled `OPEN` position.
///
/// When `signal_first_catastrophe_stop_enabled` is `true` on directional crypto sleeves,
/// `initial_protective_stop_px` uses [`resolve_catastrophe_stop_distance`] while `canonical_r0`
/// preserves the canonical ATR stop distance from [`resolve_stop_distance`] for Chandelier
/// trailing, breakeven thresholds, and portfolio heat accounting.
pub fn compute_initial_protective_stop_and_r0(
    side: OrderSide,
    entry_price: f64,
    atr_opt: Option<f64>,
    tick_size: f64,
    limits: &RiskLimitsConfig,
) -> (f64, f64) {
    if !entry_price.is_finite() || entry_price <= 0.0 {
        return (0.0, 0.0);
    }
    let canonical_r0 = resolve_stop_distance(entry_price, atr_opt, tick_size, limits);
    let dist = resolve_catastrophe_stop_distance(entry_price, atr_opt, tick_size, limits);
    let step = tick_step(tick_size);
    let stop_px = match side {
        OrderSide::Long => round_to_tick((entry_price - dist).max(step), tick_size, true),
        OrderSide::Short => round_to_tick(entry_price + dist, tick_size, false),
    };
    (stop_px, canonical_r0)
}

/// Computes the initial protective stop price for a newly placed `WORKING` or newly filled `OPEN` position.
pub fn compute_initial_protective_stop(
    side: OrderSide,
    entry_price: f64,
    atr_opt: Option<f64>,
    tick_size: f64,
    limits: &RiskLimitsConfig,
) -> f64 {
    compute_initial_protective_stop_and_r0(side, entry_price, atr_opt, tick_size, limits).0
}

/// Computes the initial take-profit target price for a newly placed `WORKING` or newly filled `OPEN` position.
pub fn compute_initial_take_profit(
    side: OrderSide,
    entry_price: f64,
    atr_opt: Option<f64>,
    tick_size: f64,
    limits: &RiskLimitsConfig,
) -> f64 {
    if limits.is_carry_pair_mode || !entry_price.is_finite() || entry_price <= 0.0 {
        return 0.0;
    }
    let dist = resolve_take_profit_distance(entry_price, atr_opt, tick_size, limits);
    let step = tick_step(tick_size);
    match side {
        OrderSide::Long => round_to_tick(entry_price + dist, tick_size, false),
        OrderSide::Short => round_to_tick((entry_price - dist).max(step), tick_size, true),
    }
}

/// Returns `(trail_mult, lock_mult)` in multiples of `stop_dist` for stepped Chandelier profit-locking:
/// - `< eff_be_dist` (`min(breakeven_trigger_r * stop_dist, entry * breakeven_trigger_max_pct)`): `None`
/// - `[eff_be_dist, 0.60R)` (when `eff_be_dist < 0.60R`): `Some((0.85, breakeven_lock_r))` (`+0.05R` lock)
/// - `[0.60R, 1.00R)` (when `>= eff_be_dist`): `Some((0.75, 0.10))`
/// - `[1.00R, 1.60R)`: `Some((0.55, 0.45))`
/// - `>= 1.60R`: `Some((0.40, 1.00))`
#[inline]
fn stepped_chandelier_params(
    excursion: f64,
    stop_dist: f64,
    eff_be_dist: f64,
    limits: &RiskLimitsConfig,
) -> Option<(f64, f64)> {
    let tol = stop_dist * 1e-9;
    let be_lock = if limits.breakeven_lock_r.is_finite() {
        limits.breakeven_lock_r.clamp(0.0, 0.50)
    } else {
        0.05
    };
    if excursion + tol < 0.6 * stop_dist {
        if excursion + tol >= eff_be_dist {
            Some((0.85, be_lock))
        } else {
            None
        }
    } else if excursion + tol < 1.0 * stop_dist {
        if excursion + tol >= eff_be_dist {
            Some((0.75, 0.10_f64.max(be_lock)))
        } else {
            None
        }
    } else if excursion + tol < 1.6 * stop_dist {
        Some((0.55, 0.45))
    } else {
        Some((0.40, 1.00))
    }
}

/// Evaluates the 1-second High-Water Chandelier/ATR trailing stop ratchet on an `OPEN` holding.
/// - Ratchets the stop monotonically in the direction of profit (`new_stop >= current_stop` for `LONG`,
///   `new_stop <= current_stop` for `SHORT`).
/// - Applies stepped profit locks and progressively tighter trailing stops at `breakeven_trigger_r` (default `0.80x`), `0.6x`, `1.0x`, and `1.6x` stop distance.
/// - Detects immediate stop breach when `mark_price <= active_stop` (`LONG`) or `mark_price >= active_stop` (`SHORT`).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_1s_protective_stop(
    side: OrderSide,
    entry_price: f64,
    mark_price: f64,
    quantity: f64,
    current_stop_px: f64,
    highest_price_seen: f64,
    lowest_price_seen: f64,
    atr_opt: Option<f64>,
    tick_size: f64,
    limits: &RiskLimitsConfig,
) -> StopRatchetEvaluation {
    let input = StopEvaluationInput {
        side,
        entry_price,
        mark_price,
        quantity,
        current_stop_px,
        current_tp_px: 0.0,
        highest_price_seen,
        lowest_price_seen,
        atr_opt,
        tick_size,
        check_tp: false,
        held_duration_ms: None,
        entry_r0: None,
        is_chop_regime: false,
    };
    evaluate_1s_position_lifecycle(&input, limits)
}

/// Evaluates both the 1-second High-Water Chandelier/ATR trailing stop ratchet AND the take-profit target on an `OPEN` holding.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_1s_position_tpsl(
    side: OrderSide,
    entry_price: f64,
    mark_price: f64,
    quantity: f64,
    current_stop_px: f64,
    current_tp_px: f64,
    highest_price_seen: f64,
    lowest_price_seen: f64,
    atr_opt: Option<f64>,
    tick_size: f64,
    limits: &RiskLimitsConfig,
) -> StopRatchetEvaluation {
    let input = StopEvaluationInput {
        side,
        entry_price,
        mark_price,
        quantity,
        current_stop_px,
        current_tp_px,
        highest_price_seen,
        lowest_price_seen,
        atr_opt,
        tick_size,
        check_tp: true,
        held_duration_ms: None,
        entry_r0: None,
        is_chop_regime: false,
    };
    evaluate_1s_position_lifecycle(&input, limits)
}

/// Single-source 1-second position lifecycle evaluation (`P1-Strat`):
/// Precedence:
/// 1. Protective stop breach (`PROTECTIVE_STOP_LONG` | `PROTECTIVE_STOP_SHORT`)
/// 2. Take-profit hit (`TAKE_PROFIT_LONG` | `TAKE_PROFIT_SHORT`)
/// 3. Stagnation time-stop (`STAGNATION_TIME_STOP_LONG` | `STAGNATION_TIME_STOP_SHORT`, 600s cooldown)
/// 4. Monotonic Chandelier / breakeven stop ratchet (and 1R partial TP trigger check)
pub fn evaluate_1s_position_lifecycle(
    input: &StopEvaluationInput,
    limits: &RiskLimitsConfig,
) -> StopRatchetEvaluation {
    evaluate_1s_position_lifecycle_with_partial(*input, limits, false)
}

/// Single-source 1-second position lifecycle evaluation with explicit 1R partial take-profit state.
///
/// Sets `partial_tp_1r_triggered = true` when `limits.partial_tp_1r_enabled && !partial_tp_1r_taken && !triggered`
/// and favourable excursion has reached `limits.partial_tp_1r_trigger_r * r0` (where `r0 = entry_r0.unwrap_or(stop_dist)`).
pub fn evaluate_1s_position_lifecycle_with_partial(
    input: StopEvaluationInput,
    limits: &RiskLimitsConfig,
    partial_tp_1r_taken: bool,
) -> StopRatchetEvaluation {
    let side = input.side;
    let entry_price = input.entry_price;
    let mark_price = input.mark_price;
    let quantity = input.quantity;
    let current_stop_px = input.current_stop_px;
    let current_tp_px = input.current_tp_px;
    let highest_price_seen = input.highest_price_seen;
    let lowest_price_seen = input.lowest_price_seen;
    let atr_opt = input.atr_opt;
    let tick_size = input.tick_size;
    let check_tp = input.check_tp;

    if !mark_price.is_finite()
        || mark_price <= 0.0
        || !entry_price.is_finite()
        || entry_price <= 0.0
    {
        return StopRatchetEvaluation {
            triggered: false,
            new_protective_stop_px: if current_stop_px.is_finite() && current_stop_px > 0.0 {
                current_stop_px
            } else {
                0.0
            },
            stop_ratcheted: false,
            take_profit_px: if current_tp_px.is_finite() && current_tp_px > 0.0 {
                current_tp_px
            } else {
                0.0
            },
            highest_price_seen: if highest_price_seen.is_finite() {
                highest_price_seen
            } else {
                0.0
            },
            lowest_price_seen: if lowest_price_seen.is_finite() {
                lowest_price_seen
            } else {
                0.0
            },
            stop_distance_pct: 0.0,
            tp_distance_pct: 0.0,
            unrealized_pnl_usdc: 0.0,
            exit_reason: None,
            cooldown_duration_ms: 0,
            partial_tp_1r_triggered: false,
        };
    }

    let ref_mark = mark_price;
    let qty = if quantity.is_finite() {
        quantity.abs()
    } else {
        0.0
    };
    let unrealized_pnl_usdc = round_dp((ref_mark - entry_price) * qty * side.sign(), 4);
    let stop_dist = resolve_stop_distance(ref_mark, atr_opt, tick_size, limits);
    let r0 = input
        .entry_r0
        .filter(|r| r.is_finite() && *r > 1e-12)
        .unwrap_or(stop_dist);
    let init_stop = compute_initial_protective_stop(side, entry_price, atr_opt, tick_size, limits);
    let init_tp = compute_initial_take_profit(side, entry_price, atr_opt, tick_size, limits);
    let step = tick_step(tick_size);
    let min_buf = (stop_dist * 0.25).max(step * 4.0);

    let active_stop = if current_stop_px.is_finite() && current_stop_px > 0.0 {
        current_stop_px
    } else {
        init_stop
    };
    let active_tp = if limits.is_carry_pair_mode {
        0.0
    } else if current_tp_px.is_finite() && current_tp_px > 0.0 {
        current_tp_px
    } else {
        init_tp
    };
    let new_highest = (if highest_price_seen.is_finite() {
        highest_price_seen
    } else {
        entry_price
    })
    .max(entry_price)
    .max(ref_mark);
    let new_lowest = if lowest_price_seen.is_finite() && lowest_price_seen > 0.0 {
        lowest_price_seen.min(entry_price).min(ref_mark)
    } else {
        entry_price.min(ref_mark)
    };

    let sl_hit = match side {
        OrderSide::Long => active_stop > 0.0 && ref_mark <= active_stop,
        OrderSide::Short => active_stop > 0.0 && ref_mark >= active_stop,
    };
    if sl_hit {
        let tp_dist_pct = if active_tp > 0.0 {
            round_dp(((active_tp - ref_mark).abs() / ref_mark) * 100.0, 2)
        } else {
            0.0
        };
        let reason = match side {
            OrderSide::Long => "PROTECTIVE_STOP_LONG",
            OrderSide::Short => "PROTECTIVE_STOP_SHORT",
        };
        return StopRatchetEvaluation {
            triggered: true,
            new_protective_stop_px: active_stop,
            stop_ratcheted: false,
            take_profit_px: active_tp,
            highest_price_seen: new_highest,
            lowest_price_seen: new_lowest,
            stop_distance_pct: 0.0,
            tp_distance_pct: tp_dist_pct,
            unrealized_pnl_usdc,
            exit_reason: Some(reason.to_string()),
            cooldown_duration_ms: limits.stop_out_cooldown_sec * 1000,
            partial_tp_1r_triggered: false,
        };
    }

    let tp_hit = !limits.is_carry_pair_mode
        && check_tp
        && active_tp > 0.0
        && match side {
            OrderSide::Long => ref_mark >= active_tp,
            OrderSide::Short => ref_mark <= active_tp,
        };
    if tp_hit {
        let stop_dist_pct = round_dp(((ref_mark - active_stop).abs() / ref_mark) * 100.0, 2);
        let reason = match side {
            OrderSide::Long => "TAKE_PROFIT_LONG",
            OrderSide::Short => "TAKE_PROFIT_SHORT",
        };
        return StopRatchetEvaluation {
            triggered: true,
            new_protective_stop_px: active_stop,
            stop_ratcheted: false,
            take_profit_px: active_tp,
            highest_price_seen: new_highest,
            lowest_price_seen: new_lowest,
            stop_distance_pct: stop_dist_pct,
            tp_distance_pct: 0.0,
            unrealized_pnl_usdc,
            exit_reason: Some(reason.to_string()),
            cooldown_duration_ms: 0,
            partial_tp_1r_triggered: false,
        };
    }

    let excursion = match side {
        OrderSide::Long => (new_highest - entry_price).max(0.0),
        OrderSide::Short => (entry_price - new_lowest).max(0.0),
    };

    let be_trigger = if limits.breakeven_trigger_r.is_finite() {
        limits.breakeven_trigger_r.clamp(0.15, 1.50)
    } else {
        0.80
    };
    let min_stop_frac = effective_min_stop_frac(limits);
    let eff_be_dist = if limits.breakeven_trigger_max_pct.is_finite()
        && limits.breakeven_trigger_max_pct > 0.0
    {
        (be_trigger * r0)
            .min((entry_price * limits.breakeven_trigger_max_pct).max(entry_price * min_stop_frac))
    } else {
        be_trigger * r0
    };

    // 3. Stagnation Time-Stop (`P1-Strat`): exit low-MFE drifting positions after `stagnation_time_stop_hours`
    if !limits.is_carry_pair_mode
        && limits.stagnation_time_stop_hours.is_finite()
        && limits.stagnation_time_stop_hours > 0.0
    {
        let min_held_ms = (limits.stagnation_time_stop_hours * 3_600_000.0).round() as i64;
        if input
            .held_duration_ms
            .is_some_and(|held_ms| held_ms >= min_held_ms)
        {
            let mfe_r = excursion / r0.max(1e-8);
            let cur_r = ((ref_mark - entry_price) * side.sign()) / r0.max(1e-8);
            if mfe_r < limits.stagnation_min_mfe_r
                && excursion + 1e-9 < eff_be_dist
                && cur_r <= 0.15
            {
                let stop_dist_pct = round_dp(
                    (((ref_mark - active_stop) * side.sign()).max(0.0) / ref_mark) * 100.0,
                    2,
                );
                let tp_dist_pct = round_dp(
                    (((active_tp - ref_mark) * side.sign()).max(0.0) / ref_mark) * 100.0,
                    2,
                );
                let reason = match side {
                    OrderSide::Long => "STAGNATION_TIME_STOP_LONG",
                    OrderSide::Short => "STAGNATION_TIME_STOP_SHORT",
                };
                return StopRatchetEvaluation {
                    triggered: true,
                    new_protective_stop_px: active_stop,
                    stop_ratcheted: false,
                    take_profit_px: active_tp,
                    highest_price_seen: new_highest,
                    lowest_price_seen: new_lowest,
                    stop_distance_pct: stop_dist_pct,
                    tp_distance_pct: tp_dist_pct,
                    unrealized_pnl_usdc,
                    exit_reason: Some(reason.to_string()),
                    cooldown_duration_ms: 600_000,
                    partial_tp_1r_triggered: false,
                };
            }
        }
    }

    let min_lock_floor =
        if limits.breakeven_min_lock_pct.is_finite() && limits.breakeven_min_lock_pct > 0.0 {
            let min_lock_dist = entry_price * limits.breakeven_min_lock_pct.clamp(0.0, 0.05);
            if excursion + entry_price * 1e-12 >= min_lock_dist * 2.0 {
                min_lock_dist
            } else {
                0.0
            }
        } else {
            0.0
        };

    let mut pct_lock_floor = min_lock_floor;
    let mut pct_trail_cap = f64::INFINITY;
    if limits.profit_lock_tier2_trigger_pct.is_finite()
        && limits.profit_lock_tier2_trigger_pct > 0.0
        && limits.profit_lock_tier2_floor_pct.is_finite()
        && limits.profit_lock_tier2_floor_pct > 0.0
        && excursion + entry_price * 1e-12 >= entry_price * limits.profit_lock_tier2_trigger_pct
    {
        let floor_frac = limits
            .profit_lock_tier2_floor_pct
            .clamp(0.0, 0.15)
            .min(limits.profit_lock_tier2_trigger_pct * 0.75);
        pct_lock_floor = pct_lock_floor.max(entry_price * floor_frac);
        pct_trail_cap = pct_trail_cap.min(0.60);
    }
    if limits.profit_lock_tier3_trigger_pct.is_finite()
        && limits.profit_lock_tier3_trigger_pct > 0.0
        && limits.profit_lock_tier3_floor_pct.is_finite()
        && limits.profit_lock_tier3_floor_pct > 0.0
        && excursion + entry_price * 1e-12 >= entry_price * limits.profit_lock_tier3_trigger_pct
    {
        let floor_frac = limits
            .profit_lock_tier3_floor_pct
            .clamp(0.0, 0.25)
            .min(limits.profit_lock_tier3_trigger_pct * 0.75);
        pct_lock_floor = pct_lock_floor.max(entry_price * floor_frac);
        pct_trail_cap = pct_trail_cap.min(0.45);
    }
    if limits.chop_profit_lock_enabled
        && input.is_chop_regime
        && !limits.is_carry_pair_mode
        && !limits.is_tradfi_sleeve_mode
        && !limits.allow_sub_1r_tp
    {
        let chop_mfe_pct = if limits.chop_profit_lock_mfe_pct.is_finite() {
            limits.chop_profit_lock_mfe_pct.clamp(0.03, 0.50)
        } else {
            0.10
        };
        if excursion + entry_price * 1e-12 >= entry_price * chop_mfe_pct {
            let pullback_ratio = if limits.chop_profit_lock_pullback_ratio.is_finite() {
                limits.chop_profit_lock_pullback_ratio.clamp(0.15, 0.80)
            } else {
                0.40
            };
            let min_floor_pct = if limits.chop_profit_lock_min_floor_pct.is_finite() {
                limits.chop_profit_lock_min_floor_pct.clamp(0.005, 0.20)
            } else {
                0.02
            };
            let keep_frac = (1.0 - pullback_ratio).max(0.10);
            let min_floor = entry_price * min_floor_pct;
            let chop_lock = (excursion * keep_frac).max(min_floor);
            pct_lock_floor = pct_lock_floor.max(chop_lock);
            pct_trail_cap = pct_trail_cap.min(0.60);
        }
    }

    let tier_params = if limits.is_carry_pair_mode {
        None
    } else {
        match stepped_chandelier_params(excursion, r0, eff_be_dist, limits) {
            Some((trail_mult, lock_mult)) => Some((trail_mult.min(pct_trail_cap), lock_mult)),
            None if pct_trail_cap.is_finite() => Some((pct_trail_cap, 0.0)),
            None => None,
        }
    };

    // 4. Monotonic Chandelier / Breakeven Ratchet
    let (ratcheted_stop, stop_ratcheted) = match side {
        OrderSide::Long => {
            let max_safe_stop = (ref_mark - min_buf).max(step);
            let mut ratcheted = active_stop;
            if let Some((trail_mult, lock_mult)) = tier_params {
                if new_highest > entry_price + step && active_stop < max_safe_stop {
                    let lock_dist = (lock_mult * r0).max(pct_lock_floor);
                    let profit_lock = entry_price + lock_dist;
                    let candidate = (new_highest - trail_mult * stop_dist).max(profit_lock);
                    let capped_candidate = candidate.min(max_safe_stop);
                    let rounded_candidate = round_to_tick(capped_candidate, tick_size, true);
                    if rounded_candidate > active_stop + step * 0.5
                        && rounded_candidate <= max_safe_stop + 1e-12
                    {
                        ratcheted = rounded_candidate;
                    }
                }
            }
            (ratcheted, ratcheted > active_stop + step * 0.5)
        }
        OrderSide::Short => {
            let min_safe_stop = ref_mark + min_buf;
            let mut ratcheted = active_stop;
            if let Some((trail_mult, lock_mult)) = tier_params {
                if new_lowest > 0.0
                    && new_lowest < entry_price - step
                    && active_stop > min_safe_stop
                {
                    let lock_dist = (lock_mult * r0).max(pct_lock_floor);
                    let profit_lock = (entry_price - lock_dist).max(step);
                    let candidate = (new_lowest + trail_mult * stop_dist).min(profit_lock);
                    let capped_candidate = candidate.max(min_safe_stop);
                    let rounded_candidate = round_to_tick(capped_candidate, tick_size, false);
                    if rounded_candidate + step * 0.5 < active_stop
                        && rounded_candidate >= min_safe_stop - 1e-12
                    {
                        ratcheted = rounded_candidate;
                    }
                }
            }
            (ratcheted, ratcheted + step * 0.5 < active_stop)
        }
    };

    let dist_pct = round_dp(
        (((ref_mark - ratcheted_stop) * side.sign()).max(0.0) / ref_mark) * 100.0,
        2,
    );
    let tp_dist_pct = if active_tp > 0.0 {
        round_dp(
            (((active_tp - ref_mark) * side.sign()).max(0.0) / ref_mark) * 100.0,
            2,
        )
    } else {
        0.0
    };

    let partial_trigger_r = if limits.partial_tp_1r_trigger_r.is_finite() {
        limits.partial_tp_1r_trigger_r.clamp(0.5, 3.0)
    } else {
        1.0
    };
    let partial_tp_1r_triggered = !limits.is_carry_pair_mode
        && limits.partial_tp_1r_enabled
        && !partial_tp_1r_taken
        && r0.is_finite()
        && r0 > 0.0
        && excursion + r0 * 1e-9 >= partial_trigger_r * r0;

    StopRatchetEvaluation {
        triggered: false,
        new_protective_stop_px: ratcheted_stop,
        stop_ratcheted,
        take_profit_px: active_tp,
        highest_price_seen: new_highest,
        lowest_price_seen: new_lowest,
        stop_distance_pct: dist_pct,
        tp_distance_pct: tp_dist_pct,
        unrealized_pnl_usdc,
        exit_reason: None,
        cooldown_duration_ms: 0,
        partial_tp_1r_triggered,
    }
}

/// Canonical exit reason when a carry pair breaches `-carry_pair_sl_pct` combined net PnL.
pub const EXIT_REASON_CARRY_PAIR_STOP: &str = "CARRY_PAIR_STOP";

/// Canonical exit reason when a surviving carry leg is closed atomically after its linked peer stopped out.
pub const EXIT_REASON_CARRY_PEER_STOPPED: &str = "CARRY_PEER_STOPPED";

/// Snapshot of an active `OPEN` Sleeve 4 carry leg passed to [`evaluate_carry_pair_stops`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CarryPairLegSnapshot {
    pub position_id: i64,
    pub asset_id: i64,
    pub side: OrderSide,
    pub client_order_id: String,
    pub entry_price: f64,
    pub mark_price: f64,
    pub quantity: f64,
    pub funding_accrued_usdc: f64,
    pub opened_at_ms: i64,
}

/// Trigger emitted by [`evaluate_carry_pair_stops`] when a matched carry pair breaches `-carry_pair_sl_pct`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CarryPairStopTrigger {
    pub pair_group_id: Option<String>,
    pub long_position_id: i64,
    pub short_position_id: i64,
    pub long_asset_id: i64,
    pub short_asset_id: i64,
    pub pair_pnl_usdc: f64,
    pub pair_leg_notional_usdc: f64,
    pub pair_pnl_pct: f64,
}

/// Extracts the canonical carry pair group tag (e.g. `"101x102-1796996254"`) from
/// `"v2-cp-<group>-l-<nonce>"` or `"bt-cp-<group>-s-<pid>"`.
pub fn extract_carry_pair_group_id(client_order_id: &str) -> Option<&str> {
    let trimmed = client_order_id.trim();
    let rest = trimmed
        .strip_prefix("v2-cp-")
        .or_else(|| trimmed.strip_prefix("bt-cp-"))?;
    let (head, nonce) = rest.rsplit_once('-')?;
    if nonce.is_empty() {
        return None;
    }
    let (group, side_tok) = head.rsplit_once('-')?;
    if matches!(side_tok, "l" | "s") && !group.is_empty() {
        Some(group)
    } else {
        None
    }
}

#[inline]
fn has_valid_carry_leg_metrics(leg: &CarryPairLegSnapshot) -> bool {
    leg.entry_price.is_finite()
        && leg.entry_price > 0.0
        && leg.mark_price.is_finite()
        && leg.mark_price > 0.0
        && leg.quantity.is_finite()
        && leg.quantity.abs() > 0.0
}

fn evaluate_pair_stop_trigger(
    pair_group_id: Option<String>,
    long: &CarryPairLegSnapshot,
    short: &CarryPairLegSnapshot,
    carry_pair_sl_pct: f64,
) -> Option<CarryPairStopTrigger> {
    if !has_valid_carry_leg_metrics(long) || !has_valid_carry_leg_metrics(short) {
        return None;
    }
    let q_l = long.quantity.abs();
    let q_s = short.quantity.abs();
    let upnl_l = (long.mark_price - long.entry_price) * q_l;
    let upnl_s = (short.entry_price - short.mark_price) * q_s;
    let f_l = if long.funding_accrued_usdc.is_finite() {
        long.funding_accrued_usdc
    } else {
        0.0
    };
    let f_s = if short.funding_accrued_usdc.is_finite() {
        short.funding_accrued_usdc
    } else {
        0.0
    };
    let pair_pnl_usdc = upnl_l + upnl_s + f_l + f_s;
    let pair_leg_notional_usdc =
        0.5 * ((long.entry_price * q_l).abs() + (short.entry_price * q_s).abs());
    if !pair_leg_notional_usdc.is_finite() || pair_leg_notional_usdc <= 1e-6 {
        return None;
    }
    let pair_pnl_pct = pair_pnl_usdc / pair_leg_notional_usdc;
    if !pair_pnl_pct.is_finite() || pair_pnl_pct > -carry_pair_sl_pct {
        return None;
    }
    Some(CarryPairStopTrigger {
        pair_group_id,
        long_position_id: long.position_id,
        short_position_id: short.position_id,
        long_asset_id: long.asset_id,
        short_asset_id: short.asset_id,
        pair_pnl_usdc,
        pair_leg_notional_usdc,
        pair_pnl_pct,
    })
}

/// Pairs active `OPEN` carry legs (first by shared `cp-` group ID in `client_order_id`, then
/// chronologically by `(opened_at_ms, position_id)` fallback for legs lacking `cp-`) and returns
/// every pair whose combined `(uPnL_L + uPnL_S + F_L + F_S) / avg_leg_notional <= -carry_pair_sl_pct`.
pub fn evaluate_carry_pair_stops(
    legs: &[CarryPairLegSnapshot],
    carry_pair_sl_pct: f64,
) -> Vec<CarryPairStopTrigger> {
    if !carry_pair_sl_pct.is_finite() || carry_pair_sl_pct <= 0.0 || legs.len() < 2 {
        return Vec::new();
    }

    let mut sorted_indices: Vec<usize> = (0..legs.len()).collect();
    sorted_indices.sort_by_key(|&idx| (legs[idx].opened_at_ms, legs[idx].position_id));

    let mut grouped: BTreeMap<&str, (Vec<usize>, Vec<usize>)> = BTreeMap::new();
    let mut untagged_longs: Vec<usize> = Vec::new();
    let mut untagged_shorts: Vec<usize> = Vec::new();

    for idx in sorted_indices {
        let leg = &legs[idx];
        match extract_carry_pair_group_id(&leg.client_order_id) {
            Some(group) => {
                let entry = grouped.entry(group).or_default();
                match leg.side {
                    OrderSide::Long => entry.0.push(idx),
                    OrderSide::Short => entry.1.push(idx),
                }
            }
            None => match leg.side {
                OrderSide::Long => untagged_longs.push(idx),
                OrderSide::Short => untagged_shorts.push(idx),
            },
        }
    }

    let mut triggers = Vec::new();
    for (group, (g_longs, g_shorts)) in grouped {
        for (&l_idx, &s_idx) in g_longs.iter().zip(g_shorts.iter()) {
            if let Some(trigger) = evaluate_pair_stop_trigger(
                Some(group.to_string()),
                &legs[l_idx],
                &legs[s_idx],
                carry_pair_sl_pct,
            ) {
                triggers.push(trigger);
            }
        }
    }
    for (&l_idx, &s_idx) in untagged_longs.iter().zip(untagged_shorts.iter()) {
        if let Some(trigger) =
            evaluate_pair_stop_trigger(None, &legs[l_idx], &legs[s_idx], carry_pair_sl_pct)
        {
            triggers.push(trigger);
        }
    }
    triggers.sort_by_key(|t| (t.long_position_id, t.short_position_id));
    triggers
}

/// Resolves the linked surviving peer position ID (`OPEN` or `WORKING`) for a stopped/closed
/// carry leg: matches exact `cp-` group ID when `closed_client_order_id` carries one, else
/// falls back chronologically (`(opened_or_created_ms, position_id)`) across opposite-side
/// carry legs lacking a `cp-` group ID.
pub fn find_linked_carry_peer_position_id(
    closed_pid: i64,
    closed_side: OrderSide,
    closed_client_order_id: &str,
    candidates: &[(i64, OrderSide, &str, i64)],
) -> Option<i64> {
    let closed_group = extract_carry_pair_group_id(closed_client_order_id);
    candidates
        .iter()
        .filter(|&&(pid, side, c_coid, _)| {
            pid != closed_pid
                && side != closed_side
                && extract_carry_pair_group_id(c_coid) == closed_group
        })
        .min_by_key(|&&(pid, _, _, ts_ms)| (ts_ms, pid))
        .map(|&(pid, _, _, _)| pid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_non_finite_and_zero_mark_guard_preserves_state() {
        let limits = RiskLimitsConfig::default();
        for bad_mark in [0.0, -10.0, f64::NAN, f64::INFINITY] {
            let eval = evaluate_1s_position_tpsl(
                OrderSide::Long,
                100.0,
                bad_mark,
                5.0,
                104.0,
                115.0,
                108.0,
                99.0,
                Some(2.0),
                0.01,
                &limits,
            );
            assert!(!eval.triggered);
            assert!(!eval.stop_ratcheted);
            assert_eq!(eval.new_protective_stop_px, 104.0);
            assert_eq!(eval.take_profit_px, 115.0);
            assert_eq!(eval.highest_price_seen, 108.0);
            assert_eq!(eval.lowest_price_seen, 99.0);
        }

        let bad_entry = evaluate_1s_position_tpsl(
            OrderSide::Short,
            f64::NAN,
            100.0,
            5.0,
            105.0,
            90.0,
            101.0,
            98.0,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(!bad_entry.triggered);
        assert_eq!(bad_entry.new_protective_stop_px, 105.0);
        assert_eq!(bad_entry.take_profit_px, 90.0);
    }

    #[test]
    fn test_underwater_position_never_snaps_trailing_stop_on_atr_compression() {
        let limits = RiskLimitsConfig::default();
        // LONG underwater: entry 100, current mark 96, active stop 92, highest_price_seen never exceeded entry
        // Even if ATR shrinks sharply (stop_dist = 1.0 -> 100 - 1 = 99 > mark 96), stop must NOT snap to mark
        let long_eval = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            96.0,
            10.0,
            92.0,
            115.0,
            100.0,
            95.5,
            Some(0.45),
            0.01,
            &limits,
        );
        assert!(!long_eval.triggered);
        assert!(!long_eval.stop_ratcheted);
        assert_eq!(long_eval.new_protective_stop_px, 92.0);

        // SHORT underwater: entry 100, current mark 104, active stop 108, lowest_price_seen never went below entry
        let short_eval = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            104.0,
            10.0,
            108.0,
            85.0,
            104.5,
            100.0,
            Some(0.45),
            0.01,
            &limits,
        );
        assert!(!short_eval.triggered);
        assert!(!short_eval.stop_ratcheted);
        assert_eq!(short_eval.new_protective_stop_px, 108.0);
    }

    #[test]
    fn test_in_profit_ratchet_enforces_min_safety_buffer() {
        let limits = RiskLimitsConfig::default();
        // LONG: entry 100, highest 105 (excursion 5.0 in [1.0R, 1.6R) -> trail 0.55*4.4 = 2.42 -> 102.58),
        // pulled back to mark 101, atr 2.0 (stop_dist = 4.4, min_buf = 1.1) -> must clamp to 101 - 1.1 = 99.9!
        let eval_long = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            101.0,
            10.0,
            95.6,
            120.0,
            105.0,
            99.5,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(!eval_long.triggered);
        assert!(eval_long.stop_ratcheted);
        assert!(eval_long.new_protective_stop_px <= 101.0 - 1.1 + 1e-9);
        assert!(eval_long.new_protective_stop_px > 95.6);

        // If active_stop is already inside min_buf (e.g. 100.2 > 99.9), do NOT tighten further
        let eval_skip = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            101.0,
            10.0,
            100.2,
            120.0,
            105.0,
            99.5,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(!eval_skip.triggered);
        assert!(!eval_skip.stop_ratcheted);
        assert_eq!(eval_skip.new_protective_stop_px, 100.2);

        // SHORT: entry 100, lowest 95 (in profit), bounce back to mark 99, atr 2.0 (stop_dist = 4.4, min_buf = 1.1)
        let eval_short = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            99.0,
            10.0,
            104.4,
            80.0,
            100.5,
            95.0,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(!eval_short.triggered);
        assert!(eval_short.stop_ratcheted);
        assert!(eval_short.new_protective_stop_px >= 99.0 + 1.1 - 1e-9);
        assert!(eval_short.new_protective_stop_px < 104.4);
    }

    #[test]
    fn test_short_active_stop_trigger_guard() {
        let limits = RiskLimitsConfig::default();
        // With current_stop_px = 0.0, fallback init_stop > entry protects SHORT from firing at mark == entry
        let eval_init = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            100.0,
            5.0,
            0.0,
            85.0,
            100.0,
            100.0,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(!eval_init.triggered);
        assert!(eval_init.new_protective_stop_px > 100.0);

        // With active_stop > 0.0 and mark >= active_stop, SHORT triggers
        let eval_hit = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            105.0,
            5.0,
            104.5,
            85.0,
            105.0,
            100.0,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(eval_hit.triggered);
        assert_eq!(
            eval_hit.exit_reason.as_deref(),
            Some("PROTECTIVE_STOP_SHORT")
        );
    }

    #[test]
    fn test_resolve_take_profit_distance_3_8x_atr_and_fallback() {
        let limits = RiskLimitsConfig::default();
        // With ATR=2.0 at ref_px=100: stop_dist=4.4, stop_floor=4.4*1.25=5.5, raw_tp=2.0*3.8=7.6 (not overridden!)
        let tp_atr = resolve_take_profit_distance(100.0, Some(2.0), 0.01, &limits);
        assert!((tp_atr - 7.6).abs() < 1e-9, "got {tp_atr}");

        let long_tp = compute_initial_take_profit(OrderSide::Long, 100.0, Some(2.0), 0.01, &limits);
        let short_tp =
            compute_initial_take_profit(OrderSide::Short, 100.0, Some(2.0), 0.01, &limits);
        assert!((long_tp - 107.60).abs() < 1e-9);
        assert!((short_tp - 92.40).abs() < 1e-9);

        // With ATR=None: default_pct=7.0% > stop_floor (4.0% * 1.25 = 5.0%)
        let tp_fallback = resolve_take_profit_distance(100.0, None, 0.01, &limits);
        assert!((tp_fallback - 7.0).abs() < 1e-9, "got {tp_fallback}");

        // Tiny ATR hits min_tp_dist = 1.2% (1.2 at 100.0) when stop_floor = 0.8% * 1.25 = 1.0% < 1.2%
        let tp_floor = resolve_take_profit_distance(100.0, Some(0.1), 0.01, &limits);
        assert!((tp_floor - 1.2).abs() < 1e-9, "got {tp_floor}");

        // 3.8x ATR TP triggers cleanly in evaluate_1s_position_tpsl
        let tp_hit = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            107.60,
            5.0,
            95.60,
            0.0,
            107.60,
            99.8,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(tp_hit.triggered);
        assert_eq!(tp_hit.exit_reason.as_deref(), Some("TAKE_PROFIT_LONG"));
        assert!((tp_hit.take_profit_px - 107.60).abs() < 1e-9);
    }

    #[test]
    fn test_stepped_chandelier_all_tiers_and_tick_rounding_long_and_short() {
        let limits = RiskLimitsConfig::default();
        // entry=100, atr=2.0 -> stop_dist=4.4, min_buf=1.1
        // Below default breakeven_trigger_r (0.80R = 3.52): excursion = 0.50R (2.20) & 0.75R (3.30) -> untouched
        for exc in [1.32, 2.20, 3.30] {
            let l0 = evaluate_1s_position_tpsl(
                OrderSide::Long,
                100.0,
                100.0 + exc,
                5.0,
                95.60,
                120.0,
                100.0 + exc,
                99.5,
                Some(2.0),
                0.01,
                &limits,
            );
            assert!(!l0.stop_ratcheted, "exc={exc} should not lock below 0.80R");
            assert_eq!(l0.new_protective_stop_px, 95.60);

            let s0 = evaluate_1s_position_tpsl(
                OrderSide::Short,
                100.0,
                100.0 - exc,
                5.0,
                104.40,
                80.0,
                100.5,
                100.0 - exc,
                Some(2.0),
                0.01,
                &limits,
            );
            assert!(!s0.stop_ratcheted, "exc={exc} should not lock below 0.80R");
            assert_eq!(s0.new_protective_stop_px, 104.40);
        }

        // Custom earlier trigger (0.40R): [0.40R, 0.60R) at 0.45R (1.98) locks entry +- 0.05R = +-0.22 (100.22 / 99.78)
        let early_be_limits = RiskLimitsConfig {
            breakeven_trigger_r: 0.40,
            ..limits.clone()
        };
        let l_be = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            101.98,
            5.0,
            95.60,
            120.0,
            101.98,
            99.5,
            Some(2.0),
            0.01,
            &early_be_limits,
        );
        assert!(l_be.stop_ratcheted);
        assert!((l_be.new_protective_stop_px - 100.22).abs() < 1e-9);

        let s_be = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            98.02,
            5.0,
            104.40,
            80.0,
            100.5,
            98.02,
            Some(2.0),
            0.01,
            &early_be_limits,
        );
        assert!(s_be.stop_ratcheted);
        assert!((s_be.new_protective_stop_px - 99.78).abs() < 1e-9);

        // Tier 1 ([0.80R, 1.0R)): excursion=0.85R (3.74) -> lock entry +- 0.10R = +-0.44 (100.44 / 99.56)
        let l1 = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            103.74,
            5.0,
            95.60,
            120.0,
            103.74,
            99.5,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(l1.stop_ratcheted);
        assert!((l1.new_protective_stop_px - 100.44).abs() < 1e-9);

        let s1 = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            96.26,
            5.0,
            104.40,
            80.0,
            100.5,
            96.26,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(s1.stop_ratcheted);
        assert!((s1.new_protective_stop_px - 99.56).abs() < 1e-9);

        // Coarse tick rounding (0.05): LONG floors 100.44 -> 100.40, SHORT ceilings 99.56 -> 99.60
        let l1_tick = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            103.74,
            5.0,
            95.60,
            120.0,
            103.74,
            99.5,
            Some(2.0),
            0.05,
            &limits,
        );
        assert!((l1_tick.new_protective_stop_px - 100.40).abs() < 1e-9);
        let s1_tick = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            96.26,
            5.0,
            104.40,
            80.0,
            100.5,
            96.26,
            Some(2.0),
            0.05,
            &limits,
        );
        assert!((s1_tick.new_protective_stop_px - 99.60).abs() < 1e-9);

        // Tier 2 ([1.0R, 1.6R)): excursion=1.40R (6.16) -> trail 0.55*4.4=2.42 -> 103.74 / 96.26
        let l2 = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            106.16,
            5.0,
            l1.new_protective_stop_px,
            120.0,
            106.16,
            99.5,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(l2.stop_ratcheted);
        assert!((l2.new_protective_stop_px - 103.74).abs() < 1e-9);

        let s2 = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            93.84,
            5.0,
            s1.new_protective_stop_px,
            80.0,
            100.5,
            93.84,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(s2.stop_ratcheted);
        assert!((s2.new_protective_stop_px - 96.26).abs() < 1e-9);

        // Tier 3 (>= 1.6R): excursion=1.70R (7.48) -> trail 0.40*4.4=1.76 -> 105.72 / 94.28
        let l3 = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            107.48,
            5.0,
            l2.new_protective_stop_px,
            120.0,
            107.48,
            99.5,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(l3.stop_ratcheted);
        assert!((l3.new_protective_stop_px - 105.72).abs() < 1e-9);

        let s3 = evaluate_1s_position_tpsl(
            OrderSide::Short,
            100.0,
            92.52,
            5.0,
            s2.new_protective_stop_px,
            80.0,
            100.5,
            92.52,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(s3.stop_ratcheted);
        assert!((s3.new_protective_stop_px - 94.28).abs() < 1e-9);
    }

    #[test]
    fn test_stepped_chandelier_monotonic_invariance_across_path() {
        let limits = RiskLimitsConfig::default();
        // Long path across all tiers and pullback: stop must never move backward
        let mut stop_l = 95.60;
        let mut high_l = 100.0;
        let mut low_l = 100.0;
        for mark in [101.5, 102.64, 103.5, 104.40, 106.0, 107.04, 108.0, 106.5] {
            let ev = evaluate_1s_position_tpsl(
                OrderSide::Long,
                100.0,
                mark,
                5.0,
                stop_l,
                120.0,
                high_l,
                low_l,
                Some(2.0),
                0.01,
                &limits,
            );
            assert!(!ev.triggered);
            assert!(
                ev.new_protective_stop_px >= stop_l,
                "LONG stop regressed at mark={mark}: {} < {stop_l}",
                ev.new_protective_stop_px
            );
            stop_l = ev.new_protective_stop_px;
            high_l = ev.highest_price_seen;
            low_l = ev.lowest_price_seen;
        }
        assert!(stop_l >= 104.40);

        // Short path across all tiers and bounce: stop must never move upward
        let mut stop_s = 104.40;
        let mut high_s = 100.0;
        let mut low_s = 100.0;
        for mark in [98.5, 97.36, 96.5, 95.60, 94.0, 92.96, 92.0, 93.5] {
            let ev = evaluate_1s_position_tpsl(
                OrderSide::Short,
                100.0,
                mark,
                5.0,
                stop_s,
                80.0,
                high_s,
                low_s,
                Some(2.0),
                0.01,
                &limits,
            );
            assert!(!ev.triggered);
            assert!(
                ev.new_protective_stop_px <= stop_s,
                "SHORT stop regressed at mark={mark}: {} > {stop_s}",
                ev.new_protective_stop_px
            );
            stop_s = ev.new_protective_stop_px;
            high_s = ev.highest_price_seen;
            low_s = ev.lowest_price_seen;
        }
        assert!(stop_s <= 95.60);
    }

    #[test]
    fn test_breakeven_08r_lock_and_stagnation_time_stop_long_short() {
        let limits = RiskLimitsConfig::default();
        // entry=100, atr=2.0 -> stop_dist=4.4, 0.80R=3.52, +0.10R lock = +0.44 -> 100.44 / 99.56
        // 0.50R (102.20) and 0.75R (103.30) must NOT lock breakeven without pct tiers
        for sub_be_exc in [2.20, 3.30] {
            let no_lock_long = evaluate_1s_position_lifecycle(
                &StopEvaluationInput {
                    side: OrderSide::Long,
                    entry_price: 100.0,
                    mark_price: 100.0 + sub_be_exc,
                    quantity: 5.0,
                    current_stop_px: 95.60,
                    current_tp_px: 107.60,
                    highest_price_seen: 100.0 + sub_be_exc,
                    lowest_price_seen: 99.80,
                    atr_opt: Some(2.0),
                    tick_size: 0.01,
                    check_tp: true,
                    held_duration_ms: Some(1_000_000),
                    entry_r0: None,
                    is_chop_regime: false,
                },
                &limits,
            );
            assert!(!no_lock_long.triggered);
            assert!(!no_lock_long.stop_ratcheted);
            assert_eq!(no_lock_long.new_protective_stop_px, 95.60);
        }

        // 1. Exact 0.80R breakeven lock for LONG and SHORT
        let long_be = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 103.52,
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 107.60,
                highest_price_seen: 103.52,
                lowest_price_seen: 99.80,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_000_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(!long_be.triggered);
        assert!(long_be.stop_ratcheted);
        assert!((long_be.new_protective_stop_px - 100.44).abs() < 1e-9);

        let short_be = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Short,
                entry_price: 100.0,
                mark_price: 96.48,
                quantity: 5.0,
                current_stop_px: 104.40,
                current_tp_px: 92.40,
                highest_price_seen: 100.20,
                lowest_price_seen: 96.48,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_000_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(!short_be.triggered);
        assert!(short_be.stop_ratcheted);
        assert!((short_be.new_protective_stop_px - 99.56).abs() < 1e-9);

        // 2. Below default 12h (5h = 18_000_000 ms) must NOT trigger stagnation time-stop
        let pre_12h_exempt = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.20,
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 105.60,
                highest_price_seen: 101.00,
                lowest_price_seen: 99.20,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(18_000_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(!pre_12h_exempt.triggered);

        // 3. Stagnation time-stop LONG: held 12h (43_200_000 ms), mfe_r < 0.35 (highest=101.0 -> 0.227R), cur_r <= 0.15
        let long_stag = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.20,
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 105.60,
                highest_price_seen: 101.00,
                lowest_price_seen: 99.20,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(43_200_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(long_stag.triggered);
        assert_eq!(
            long_stag.exit_reason.as_deref(),
            Some("STAGNATION_TIME_STOP_LONG")
        );
        assert_eq!(long_stag.cooldown_duration_ms, 600_000);

        // 4. Stagnation time-stop SHORT: held 12h, mfe_r < 0.35 (lowest=99.0 -> 0.227R), cur_r <= 0.15
        let short_stag = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Short,
                entry_price: 100.0,
                mark_price: 99.80,
                quantity: 5.0,
                current_stop_px: 104.40,
                current_tp_px: 94.40,
                highest_price_seen: 100.80,
                lowest_price_seen: 99.00,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(43_200_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(short_stag.triggered);
        assert_eq!(
            short_stag.exit_reason.as_deref(),
            Some("STAGNATION_TIME_STOP_SHORT")
        );
        assert_eq!(short_stag.cooldown_duration_ms, 600_000);

        // 5. Exempt if actively breaking out (cur_r > 0.15) OR held < 12h OR MFE >= 0.35R OR disabled (hours=0.0)
        let exempt_breakout = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.90, // cur_r = 0.204 > 0.15
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 105.60,
                highest_price_seen: 100.90,
                lowest_price_seen: 99.20,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(43_200_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(!exempt_breakout.triggered);

        let exempt_mfe = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.10,
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 105.60,
                highest_price_seen: 101.60, // mfe_r = 0.363 >= 0.35
                lowest_price_seen: 99.20,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(43_200_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(!exempt_mfe.triggered);

        let disabled_limits = RiskLimitsConfig {
            stagnation_time_stop_hours: 0.0,
            ..limits
        };
        let disabled_stag = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.20,
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 105.60,
                highest_price_seen: 101.00,
                lowest_price_seen: 99.20,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(86_400_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &disabled_limits,
        );
        assert!(!disabled_stag.triggered);
    }

    #[test]
    fn test_frozen_entry_r0_protects_stagnation_and_chandelier_floors_under_2x_atr_expansion() {
        let limits = RiskLimitsConfig::default();
        // Entry at 100.0 with initial ATR = 2.0 => frozen entry_r0 = 4.40 (0.35R = 1.54, 0.40R = 1.76).
        // Later, live ATR doubles to 4.0 (live stop_dist = 8.80, so 0.35 * 8.80 = 3.08, 0.40 * 8.80 = 3.52).
        // 1. Stagnation exemption: excursion = 1.60 => 0.3636 R_0 (>= 0.35), even though 1.60 / 8.80 = 0.182 < 0.35!
        let frozen_stag_exempt = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.10,
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 112.00,
                highest_price_seen: 101.60,
                lowest_price_seen: 99.50,
                atr_opt: Some(4.0), // 2x ATR expansion
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(43_200_000),
                entry_r0: Some(4.40),
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(
            !frozen_stag_exempt.triggered,
            "Frozen R_0 (4.40) must exempt excursion=1.60 (0.364 R_0 >= 0.35) even under 2x ATR expansion"
        );

        // Without frozen entry_r0, same 2x ATR expansion falsely triggers stagnation!
        let unfrozen_stag = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.10,
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 112.00,
                highest_price_seen: 101.60,
                lowest_price_seen: 99.50,
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(43_200_000),
                entry_r0: None,
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(unfrozen_stag.triggered);
        assert_eq!(
            unfrozen_stag.exit_reason.as_deref(),
            Some("STAGNATION_TIME_STOP_LONG")
        );

        // 2. Breakeven 0.80 R_0 & Chandelier profit-lock floor under 2x ATR expansion (LONG & SHORT):
        // With entry_r0 = 4.40 and atr = 4.0 (min_buf = 2.20), at mark = 103.60 (0.82 R_0):
        // max_safe_stop = 101.40 >= profit_lock = 100.0 + 0.10 * 4.40 = 100.44 -> stop ratchets to 100.44!
        let long_be_frozen = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 103.60,
                quantity: 5.0,
                current_stop_px: 95.60,
                current_tp_px: 112.00,
                highest_price_seen: 103.60, // 0.82 R_0 >= 0.80 R_0 -> lock 0.10 R_0 = 100.44
                lowest_price_seen: 99.80,
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(4.40),
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(long_be_frozen.stop_ratcheted);
        assert!((long_be_frozen.new_protective_stop_px - 100.44).abs() < 1e-9);

        let short_be_frozen = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Short,
                entry_price: 100.0,
                mark_price: 96.40,
                quantity: 5.0,
                current_stop_px: 104.40,
                current_tp_px: 88.00,
                highest_price_seen: 100.20,
                lowest_price_seen: 96.40, // 0.82 R_0 >= 0.80 R_0 -> lock 0.10 R_0 = 99.56
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(4.40),
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(short_be_frozen.stop_ratcheted);
        assert!((short_be_frozen.new_protective_stop_px - 99.56).abs() < 1e-9);
    }

    #[test]
    fn test_v21_stop_tp_caps_breakeven_trigger_max_pct_and_min_lock_pct() {
        // (a) 10%+ 4h-ATR stops & TPs are capped to 5.5% / 8.5% while preserving R:R >= 1.25x
        let capped_limits = RiskLimitsConfig {
            max_protective_stop_pct: 0.055,
            max_take_profit_pct: 0.085,
            breakeven_trigger_max_pct: 0.018,
            breakeven_min_lock_pct: 0.0035,
            ..RiskLimitsConfig::default()
        };
        // ATR = 4.6 at ref_px = 100.0 => raw stop = 4.6 * 2.2 = 10.12 (10.12%), raw TP = 4.6 * 2.8 = 12.88 (12.88%)
        let stop_dist = resolve_stop_distance(100.0, Some(4.6), 0.01, &capped_limits);
        let tp_dist = resolve_take_profit_distance(100.0, Some(4.6), 0.01, &capped_limits);
        assert!((stop_dist - 5.50).abs() < 1e-9, "got stop_dist={stop_dist}");
        assert!((tp_dist - 8.50).abs() < 1e-9, "got tp_dist={tp_dist}");
        assert!(
            (compute_initial_protective_stop(
                OrderSide::Long,
                100.0,
                Some(4.6),
                0.01,
                &capped_limits
            ) - 94.50)
                .abs()
                < 1e-9
        );
        assert!(
            (compute_initial_take_profit(OrderSide::Long, 100.0, Some(4.6), 0.01, &capped_limits)
                - 108.50)
                .abs()
                < 1e-9
        );
        assert!(
            (compute_initial_protective_stop(
                OrderSide::Short,
                100.0,
                Some(4.6),
                0.01,
                &capped_limits
            ) - 105.50)
                .abs()
                < 1e-9
        );
        assert!(
            (compute_initial_take_profit(OrderSide::Short, 100.0, Some(4.6), 0.01, &capped_limits)
                - 91.50)
                .abs()
                < 1e-9
        );

        // (b) +2.0% MFE on a 5.5% 1R position (0.3636R < 0.40R breakeven_trigger_r) arms profit-lock
        //     and is exempt from 12h stagnation when breakeven_trigger_max_pct = 0.018!
        let stag_strict_limits = RiskLimitsConfig {
            stagnation_min_mfe_r: 0.40, // 2.0 / 5.5 = 0.3636R < 0.40R, so only eff_be_dist = 1.80 exempts it!
            ..capped_limits.clone()
        };
        let long_2pct = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 102.00,
                quantity: 5.0,
                current_stop_px: 94.50,
                current_tp_px: 108.50,
                highest_price_seen: 102.00,
                lowest_price_seen: 99.70,
                atr_opt: Some(4.6),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_800_000),
                entry_r0: Some(5.50),
                is_chop_regime: false,
            },
            &stag_strict_limits,
        );
        assert!(!long_2pct.triggered);
        assert!(long_2pct.stop_ratcheted);
        assert!(
            (long_2pct.new_protective_stop_px - 100.35).abs() < 1e-9,
            "Expected +0.35% profit lock (100.35), got {}",
            long_2pct.new_protective_stop_px
        );

        // Drift back to +0.20% at 12h (cur_r = 0.036 <= 0.15, mfe_r = 0.3636 < 0.40):
        // exempt from 12h stagnation because excursion (2.00) >= eff_be_dist (1.80)!
        let long_12h_exempt = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.40,
                quantity: 5.0,
                current_stop_px: long_2pct.new_protective_stop_px,
                current_tp_px: 108.50,
                highest_price_seen: 102.00,
                lowest_price_seen: 99.70,
                atr_opt: Some(4.6),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(43_200_000),
                entry_r0: Some(5.50),
                is_chop_regime: false,
            },
            &stag_strict_limits,
        );
        assert!(
            !long_12h_exempt.triggered,
            "Position reaching eff_be_dist (1.8%) must be exempt from 12h stagnation"
        );

        // (c) breakeven_min_lock_pct = 0.0035 locks at least +0.35% once excursion >= +0.70%
        //     and eff_be_dist triggers (e.g. 0.80R = 2.40% on 3% stop, or breakeven_trigger_max_pct = 1.80%).
        let unfloored_limits = RiskLimitsConfig::default();
        // With 1R = 3.0% (atr = 3.0 / 2.2) and +2.40% excursion (0.80R):
        // default locks 0.10R = +0.30% (100.30), whereas breakeven_min_lock_pct = 0.0035 locks +0.35% (100.35).
        let atr_3pct = 3.0 / 2.2;
        let scratch_default = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 102.40,
                quantity: 1.0,
                current_stop_px: 97.00,
                current_tp_px: 105.00,
                highest_price_seen: 102.40,
                lowest_price_seen: 99.90,
                atr_opt: Some(atr_3pct),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(600_000),
                entry_r0: Some(3.00),
                is_chop_regime: false,
            },
            &unfloored_limits,
        );
        assert!((scratch_default.new_protective_stop_px - 100.30).abs() < 1e-9);

        let fee_safe_long = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 102.40,
                quantity: 1.0,
                current_stop_px: 97.00,
                current_tp_px: 105.00,
                highest_price_seen: 102.40,
                lowest_price_seen: 99.90,
                atr_opt: Some(atr_3pct),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(600_000),
                entry_r0: Some(3.00),
                is_chop_regime: false,
            },
            &capped_limits,
        );
        assert!(fee_safe_long.stop_ratcheted);
        assert!((fee_safe_long.new_protective_stop_px - 100.35).abs() < 1e-9);

        // Exact +1.20% excursion boundary on 1R = 1.50% (0.80R = 1.20% < 1.80% cap, min_buf = 0.375, mark = 101.20)
        // locks +0.35% for LONG (100.35) and SHORT (99.65), while respecting min_buf if mark pulls back!
        let atr_1_5pct = 1.50 / 2.2;
        let boundary_long = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 101.20,
                quantity: 1.0,
                current_stop_px: 98.50,
                current_tp_px: 104.00,
                highest_price_seen: 101.20,
                lowest_price_seen: 99.95,
                atr_opt: Some(atr_1_5pct),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(600_000),
                entry_r0: Some(1.50),
                is_chop_regime: false,
            },
            &capped_limits,
        );
        assert!((boundary_long.new_protective_stop_px - 100.35).abs() < 1e-9);

        let boundary_short = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Short,
                entry_price: 100.0,
                mark_price: 98.80,
                quantity: 1.0,
                current_stop_px: 101.50,
                current_tp_px: 96.00,
                highest_price_seen: 100.05,
                lowest_price_seen: 98.80,
                atr_opt: Some(atr_1_5pct),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(600_000),
                entry_r0: Some(1.50),
                is_chop_regime: false,
            },
            &capped_limits,
        );
        assert!((boundary_short.new_protective_stop_px - 99.65).abs() < 1e-9);

        // Safety buffer check: if highest reached 101.20 (+1.20%) and mark pulled back to 100.55
        // (max_safe_stop = 100.55 - 0.375 = 100.175 -> 100.17), stop never crosses max_safe_stop!
        let pullback_safe = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.55,
                quantity: 1.0,
                current_stop_px: 98.50,
                current_tp_px: 104.00,
                highest_price_seen: 101.20,
                lowest_price_seen: 99.95,
                atr_opt: Some(atr_1_5pct),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(600_000),
                entry_r0: Some(1.50),
                is_chop_regime: false,
            },
            &capped_limits,
        );
        assert!(pullback_safe.new_protective_stop_px <= 100.55 - 0.375 + 1e-9);
    }

    #[test]
    fn test_chop_carry_rv_fixed_sub_1r_tp_and_sl() {
        let base = RiskLimitsConfig::default();
        // Default limits preserve 1.25 * stop_dist floor when allow_sub_1r_tp == false
        let default_sub_test = RiskLimitsConfig {
            take_profit_default_pct: 0.020,
            protective_stop_default_pct: 0.026,
            allow_sub_1r_tp: false,
            ..base.clone()
        };
        let default_sl = resolve_stop_distance(100.0, None, 0.01, &default_sub_test);
        let default_tp = resolve_take_profit_distance(100.0, None, 0.01, &default_sub_test);
        assert!((default_sl - 2.60).abs() < 1e-9, "got {default_sl}");
        assert!(
            (default_tp - 2.60 * 1.25).abs() < 1e-9,
            "expected 1.25 * stop_dist (3.25), got {default_tp}"
        );

        // for_chop_carry_rv() honors exact 2.0% TP (0.77R) and 2.6% SL (1.0R) for atr_opt=None and Some(atr)
        let chop_limits = base.for_chop_carry_rv();
        assert!(chop_limits.allow_sub_1r_tp);
        assert!((chop_limits.stagnation_time_stop_hours - 18.0).abs() < 1e-9);

        for atr_opt in [None, Some(0.5), Some(5.0)] {
            let sl_dist = resolve_stop_distance(100.0, atr_opt, 0.01, &chop_limits);
            let tp_dist = resolve_take_profit_distance(100.0, atr_opt, 0.01, &chop_limits);
            assert!(
                (sl_dist - 2.60).abs() < 1e-9,
                "expected 2.6% SL for atr={atr_opt:?}, got {sl_dist}"
            );
            assert!(
                (tp_dist - 2.00).abs() < 1e-9,
                "expected 2.0% TP for atr={atr_opt:?}, got {tp_dist}"
            );
        }

        assert!(
            (compute_initial_protective_stop(OrderSide::Long, 100.0, None, 0.01, &chop_limits)
                - 97.40)
                .abs()
                < 1e-9
        );
        assert!(
            (compute_initial_take_profit(OrderSide::Long, 100.0, None, 0.01, &chop_limits)
                - 102.00)
                .abs()
                < 1e-9
        );
        assert!(
            (compute_initial_protective_stop(OrderSide::Short, 100.0, None, 0.01, &chop_limits)
                - 102.60)
                .abs()
                < 1e-9
        );
        assert!(
            (compute_initial_take_profit(OrderSide::Short, 100.0, None, 0.01, &chop_limits)
                - 98.00)
                .abs()
                < 1e-9
        );
    }

    #[test]
    fn test_tiered_percentage_profit_locks_tier2_and_tier3() {
        let mut tiered_limits = RiskLimitsConfig {
            max_protective_stop_pct: 0.055,
            max_take_profit_pct: 0.085,
            breakeven_trigger_max_pct: 0.018,
            breakeven_min_lock_pct: 0.0035,
            profit_lock_tier2_trigger_pct: 0.025,
            profit_lock_tier2_floor_pct: 0.010,
            profit_lock_tier3_trigger_pct: 0.036,
            profit_lock_tier3_floor_pct: 0.020,
            ..RiskLimitsConfig::default()
        };

        // 1. At +1.8% MFE on 5.5% stop -> Tier-1 only (+0.35%)
        let t1_long = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 101.80,
                quantity: 1.0,
                current_stop_px: 94.50,
                current_tp_px: 108.50,
                highest_price_seen: 101.80,
                lowest_price_seen: 99.80,
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_800_000),
                entry_r0: Some(5.50),
                is_chop_regime: false,
            },
            &tiered_limits,
        );
        assert!(t1_long.stop_ratcheted);
        assert!((t1_long.new_protective_stop_px - 100.35).abs() < 1e-9);

        // 2. At +2.6% MFE -> Tier-2 locks >= +1.0% (101.00 LONG, 99.00 SHORT)
        let t2_long = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 102.60,
                quantity: 1.0,
                current_stop_px: 94.50,
                current_tp_px: 108.50,
                highest_price_seen: 102.60,
                lowest_price_seen: 99.80,
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(5.50),
                is_chop_regime: false,
            },
            &tiered_limits,
        );
        assert!(t2_long.stop_ratcheted);
        assert!(t2_long.new_protective_stop_px >= 101.00 - 1e-9);

        let t2_short = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Short,
                entry_price: 100.0,
                mark_price: 97.40,
                quantity: 1.0,
                current_stop_px: 105.50,
                current_tp_px: 91.50,
                highest_price_seen: 100.20,
                lowest_price_seen: 97.40,
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(5.50),
                is_chop_regime: false,
            },
            &tiered_limits,
        );
        assert!(t2_short.stop_ratcheted);
        assert!(t2_short.new_protective_stop_px <= 99.00 + 1e-9);

        // 3. At +3.8% MFE -> Tier-3 locks >= +2.0% (102.00 LONG, 98.00 SHORT)
        let t3_long = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 103.80,
                quantity: 1.0,
                current_stop_px: t2_long.new_protective_stop_px,
                current_tp_px: 108.50,
                highest_price_seen: 103.80,
                lowest_price_seen: 99.80,
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(5_400_000),
                entry_r0: Some(5.50),
                is_chop_regime: false,
            },
            &tiered_limits,
        );
        assert!(t3_long.stop_ratcheted);
        assert!(t3_long.new_protective_stop_px >= 102.00 - 1e-9);

        let t3_short = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Short,
                entry_price: 100.0,
                mark_price: 96.20,
                quantity: 1.0,
                current_stop_px: t2_short.new_protective_stop_px,
                current_tp_px: 91.50,
                highest_price_seen: 100.20,
                lowest_price_seen: 96.20,
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(5_400_000),
                entry_r0: Some(5.50),
                is_chop_regime: false,
            },
            &tiered_limits,
        );
        assert!(t3_short.stop_ratcheted);
        assert!(t3_short.new_protective_stop_px <= 98.00 + 1e-9);

        // 4. Disabled (0.0) stays at Tier-1 (+0.35%) at +2.6% MFE
        tiered_limits.profit_lock_tier2_trigger_pct = 0.0;
        tiered_limits.profit_lock_tier3_trigger_pct = 0.0;
        let disabled_long = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 102.60,
                quantity: 1.0,
                current_stop_px: 94.50,
                current_tp_px: 108.50,
                highest_price_seen: 102.60,
                lowest_price_seen: 99.80,
                atr_opt: Some(4.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(5.50),
                is_chop_regime: false,
            },
            &tiered_limits,
        );
        assert!((disabled_long.new_protective_stop_px - 100.35).abs() < 1e-9);
    }

    fn partial_input(
        side: OrderSide,
        mark_price: f64,
        highest_price_seen: f64,
        lowest_price_seen: f64,
    ) -> StopEvaluationInput {
        let (current_stop_px, current_tp_px) = match side {
            OrderSide::Long => (95.60, 120.0),
            OrderSide::Short => (104.40, 80.0),
        };
        StopEvaluationInput {
            side,
            entry_price: 100.0,
            mark_price,
            quantity: 2.0,
            current_stop_px,
            current_tp_px,
            highest_price_seen,
            lowest_price_seen,
            atr_opt: Some(2.0),
            tick_size: 0.01,
            check_tp: true,
            held_duration_ms: Some(3_600_000),
            entry_r0: Some(4.40),
            is_chop_regime: false,
        }
    }

    #[test]
    fn test_partial_tp_1r_trigger_long_short_and_taken_state() {
        let limits = RiskLimitsConfig::default();
        assert!(limits.partial_tp_1r_enabled);
        // entry=100, entry_r0=4.40 -> 1R excursion = 4.40 (LONG 104.40 / SHORT 95.60)

        // 1. LONG below 1R (0.91R) -> no partial
        let below = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 104.00, 104.00, 99.80),
            &limits,
            false,
        );
        assert!(!below.triggered);
        assert!(!below.partial_tp_1r_triggered);

        // 2. LONG exactly at 1R -> partial fires without a full exit
        let at_1r = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 104.40, 104.40, 99.80),
            &limits,
            false,
        );
        assert!(!at_1r.triggered);
        assert!(at_1r.exit_reason.is_none());
        assert!(at_1r.partial_tp_1r_triggered);
        assert!(at_1r.stop_ratcheted);

        // 3. Already taken -> never re-fires
        let taken = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 106.00, 106.00, 99.80),
            &limits,
            true,
        );
        assert!(!taken.triggered);
        assert!(!taken.partial_tp_1r_triggered);
        // Taken flag does not alter the stop ratchet path
        let not_taken = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 106.00, 106.00, 99.80),
            &limits,
            false,
        );
        assert!(not_taken.partial_tp_1r_triggered);
        assert_eq!(
            taken.new_protective_stop_px,
            not_taken.new_protective_stop_px
        );

        // 4. MFE-based: high reached 1R, mark pulled back above stop -> still fires if not yet taken
        let pulled_back = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 103.00, 104.50, 99.80),
            &limits,
            false,
        );
        assert!(!pulled_back.triggered);
        assert!(pulled_back.partial_tp_1r_triggered);

        // 5. SHORT below and at 1R
        let short_below = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Short, 96.00, 100.20, 96.00),
            &limits,
            false,
        );
        assert!(!short_below.partial_tp_1r_triggered);
        let short_at_1r = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Short, 95.60, 100.20, 95.60),
            &limits,
            false,
        );
        assert!(!short_at_1r.triggered);
        assert!(short_at_1r.partial_tp_1r_triggered);

        // 6. Legacy entrypoint keeps signature and behaves as `partial_tp_1r_taken = false`
        let legacy = evaluate_1s_position_lifecycle(
            &partial_input(OrderSide::Long, 104.40, 104.40, 99.80),
            &limits,
        );
        assert!(legacy.partial_tp_1r_triggered);
        assert_eq!(legacy.new_protective_stop_px, at_1r.new_protective_stop_px);
        assert_eq!(legacy.take_profit_px, at_1r.take_profit_px);

        // 7. Legacy positional wrappers (no entry_r0) still detect 1R via live stop distance (4.40)
        let tpsl = evaluate_1s_position_tpsl(
            OrderSide::Long,
            100.0,
            104.40,
            2.0,
            95.60,
            120.0,
            104.40,
            99.80,
            Some(2.0),
            0.01,
            &limits,
        );
        assert!(tpsl.partial_tp_1r_triggered);
    }

    #[test]
    fn test_partial_tp_1r_suppressed_on_full_exits_disabled_and_custom_trigger() {
        let limits = RiskLimitsConfig::default();

        // Protective stop breach after a 1R+ excursion -> full exit, no partial
        let sl_exit = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 95.00, 105.00, 95.00),
            &limits,
            false,
        );
        assert!(sl_exit.triggered);
        assert_eq!(sl_exit.exit_reason.as_deref(), Some("PROTECTIVE_STOP_LONG"));
        assert!(!sl_exit.partial_tp_1r_triggered);

        // Full take-profit hit -> full exit, no partial
        let mut tp_input = partial_input(OrderSide::Long, 105.60, 105.60, 99.80);
        tp_input.current_tp_px = 105.60;
        let tp_exit = evaluate_1s_position_lifecycle_with_partial(tp_input, &limits, false);
        assert!(tp_exit.triggered);
        assert_eq!(tp_exit.exit_reason.as_deref(), Some("TAKE_PROFIT_LONG"));
        assert!(!tp_exit.partial_tp_1r_triggered);

        // Non-finite mark guard -> no partial
        let bad_mark = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, f64::NAN, 106.0, 99.80),
            &limits,
            false,
        );
        assert!(!bad_mark.triggered);
        assert!(!bad_mark.partial_tp_1r_triggered);

        // Disabled via config
        let disabled = RiskLimitsConfig {
            partial_tp_1r_enabled: false,
            ..limits.clone()
        };
        let off = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 106.00, 106.00, 99.80),
            &disabled,
            false,
        );
        assert!(!off.partial_tp_1r_triggered);

        // Carry-pair scoped limits never take a 1R partial
        let carry = limits.for_carry_pair();
        let carry_eval = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 102.50, 102.50, 99.80),
            &carry,
            false,
        );
        assert!(!carry_eval.partial_tp_1r_triggered);

        // Custom 1.5R trigger: 1.0R does not fire, 1.5R (106.60) does
        let custom = RiskLimitsConfig {
            partial_tp_1r_trigger_r: 1.5,
            ..limits.clone()
        };
        let at_1r = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 104.40, 104.40, 99.80),
            &custom,
            false,
        );
        assert!(!at_1r.partial_tp_1r_triggered);
        let at_1_5r = evaluate_1s_position_lifecycle_with_partial(
            partial_input(OrderSide::Long, 106.60, 106.60, 99.80),
            &custom,
            false,
        );
        assert!(!at_1_5r.triggered);
        assert!(at_1_5r.partial_tp_1r_triggered);

        // Serde: older payloads without the new flag deserialize as `false`
        let mut value = serde_json::to_value(&at_1_5r).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .remove("partial_tp_1r_triggered");
        let parsed: StopRatchetEvaluation = serde_json::from_value(value).unwrap();
        assert!(!parsed.partial_tp_1r_triggered);
    }

    #[test]
    fn test_for_carry_pair_basis_stop_distance_and_no_stagnation_exit() {
        let carry = RiskLimitsConfig::default().for_carry_pair();
        assert!(carry.is_carry_pair_mode);

        // Fixed-fractional 6.0% emergency SL regardless of wide, mid, tiny, or absent ATR
        for atr_opt in [None, Some(5.0), Some(0.6), Some(0.1)] {
            let sl_dist = resolve_stop_distance(100.0, atr_opt, 0.01, &carry);
            assert!(
                (sl_dist - 6.00).abs() < 1e-9,
                "expected 6.0% fixed-fractional emergency stop for atr={atr_opt:?}, got {sl_dist}"
            );
            assert_eq!(
                resolve_take_profit_distance(100.0, atr_opt, 0.01, &carry),
                0.0
            );
            assert_eq!(
                compute_initial_take_profit(OrderSide::Long, 100.0, atr_opt, 0.01, &carry),
                0.0
            );
            assert_eq!(
                compute_initial_take_profit(OrderSide::Short, 100.0, atr_opt, 0.01, &carry),
                0.0
            );
        }
        assert!(
            (compute_initial_protective_stop(OrderSide::Long, 100.0, Some(5.0), 0.01, &carry)
                - 94.00)
                .abs()
                < 1e-9
        );
        assert!(
            (compute_initial_protective_stop(OrderSide::Short, 100.0, Some(5.0), 0.01, &carry)
                - 106.00)
                .abs()
                < 1e-9
        );

        // Stagnation time-stop disabled: a flat carry leg held 5 days is NOT closed by the stop engine
        let flat_carry = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.05,
                quantity: 1.0,
                current_stop_px: 94.00,
                current_tp_px: 0.0,
                highest_price_seen: 100.30,
                lowest_price_seen: 99.70,
                atr_opt: Some(5.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(120 * 3_600_000),
                entry_r0: Some(6.00),
                is_chop_regime: false,
            },
            &carry,
            false,
        );
        assert!(!flat_carry.triggered);
        assert!(!flat_carry.stop_ratcheted);
        assert!(!flat_carry.partial_tp_1r_triggered);
        assert_eq!(flat_carry.take_profit_px, 0.0);

        // Favorable +5% move: no TP hit (even with check_tp=true and stale current_tp_px),
        // no Chandelier / breakeven ratchet, no 1R partial TP
        let bull_long = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 105.00,
                quantity: 1.0,
                current_stop_px: 94.00,
                current_tp_px: 104.00,
                highest_price_seen: 105.00,
                lowest_price_seen: 99.50,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(4 * 3_600_000),
                entry_r0: Some(6.00),
                is_chop_regime: false,
            },
            &carry,
            false,
        );
        assert!(!bull_long.triggered);
        assert!(bull_long.exit_reason.is_none());
        assert!(!bull_long.stop_ratcheted);
        assert!((bull_long.new_protective_stop_px - 94.00).abs() < 1e-9);
        assert_eq!(bull_long.take_profit_px, 0.0);
        assert_eq!(bull_long.tp_distance_pct, 0.0);
        assert!(!bull_long.partial_tp_1r_triggered);

        let bull_short = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Short,
                entry_price: 100.0,
                mark_price: 95.00,
                quantity: 1.0,
                current_stop_px: 106.00,
                current_tp_px: 96.00,
                highest_price_seen: 100.50,
                lowest_price_seen: 95.00,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(4 * 3_600_000),
                entry_r0: Some(6.00),
                is_chop_regime: false,
            },
            &carry,
            false,
        );
        assert!(!bull_short.triggered);
        assert!(!bull_short.stop_ratcheted);
        assert!((bull_short.new_protective_stop_px - 106.00).abs() < 1e-9);
        assert_eq!(bull_short.take_profit_px, 0.0);
        assert_eq!(bull_short.tp_distance_pct, 0.0);

        // Emergency 6.0% SL still triggers on catastrophe breach
        let emergency_hit = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 93.90,
                quantity: 1.0,
                current_stop_px: 94.00,
                current_tp_px: 0.0,
                highest_price_seen: 100.20,
                lowest_price_seen: 93.90,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_800_000),
                entry_r0: Some(6.00),
                is_chop_regime: false,
            },
            &carry,
            false,
        );
        assert!(emergency_hit.triggered);
        assert_eq!(
            emergency_hit.exit_reason.as_deref(),
            Some("PROTECTIVE_STOP_LONG")
        );

        // The same flat position under base limits IS stagnation-stopped after 12h
        let base_flat = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.05,
                quantity: 1.0,
                current_stop_px: 95.60,
                current_tp_px: 0.0,
                highest_price_seen: 100.30,
                lowest_price_seen: 99.70,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: false,
                held_duration_ms: Some(120 * 3_600_000),
                entry_r0: Some(4.40),
                is_chop_regime: false,
            },
            &RiskLimitsConfig::default(),
            false,
        );
        assert!(base_flat.triggered);
        assert_eq!(
            base_flat.exit_reason.as_deref(),
            Some("STAGNATION_TIME_STOP_LONG")
        );
    }

    #[test]
    fn test_v221_breakeven_080r_gate_without_pct_tiers_and_3_8_tp_fallback() {
        let limits = RiskLimitsConfig::default();
        assert_eq!(limits.breakeven_trigger_max_pct, 0.0);
        assert_eq!(limits.profit_lock_tier2_trigger_pct, 0.0);
        assert_eq!(limits.profit_lock_tier3_trigger_pct, 0.0);

        // entry=100, ATR=2.0 -> stop_dist=4.4 (init SL=95.60, init TP=107.60 via 3.8x ATR; no-ATR TP=7.0%)
        assert!(
            (compute_initial_take_profit(OrderSide::Long, 100.0, Some(2.0), 0.01, &limits)
                - 107.60)
                .abs()
                < 1e-9
        );
        assert!(
            (compute_initial_take_profit(OrderSide::Long, 100.0, None, 0.01, &limits) - 107.00)
                .abs()
                < 1e-9
        );

        // 0.50R (2.20) and 0.75R (3.30) must NOT lock breakeven without pct tiers
        for r_mult in [0.50, 0.75] {
            let mark = 100.0 + 4.4 * r_mult;
            let eval = evaluate_1s_position_lifecycle(
                &StopEvaluationInput {
                    side: OrderSide::Long,
                    entry_price: 100.0,
                    mark_price: mark,
                    quantity: 2.0,
                    current_stop_px: 95.60,
                    current_tp_px: 107.60,
                    highest_price_seen: mark,
                    lowest_price_seen: 99.90,
                    atr_opt: Some(2.0),
                    tick_size: 0.01,
                    check_tp: true,
                    held_duration_ms: Some(1_800_000),
                    entry_r0: Some(4.40),
                    is_chop_regime: false,
                },
                &limits,
            );
            assert!(
                !eval.stop_ratcheted,
                "{r_mult}R must not lock breakeven under 0.80R default"
            );
            assert_eq!(eval.new_protective_stop_px, 95.60);
        }

        // 0.80R (3.52 -> 103.52 LONG / 96.48 SHORT) locks profit cleanly
        let at_080_long = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 103.52,
                quantity: 2.0,
                current_stop_px: 95.60,
                current_tp_px: 107.60,
                highest_price_seen: 103.52,
                lowest_price_seen: 99.90,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_800_000),
                entry_r0: Some(4.40),
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(at_080_long.stop_ratcheted);
        assert!((at_080_long.new_protective_stop_px - 100.44).abs() < 1e-9);

        let at_080_short = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Short,
                entry_price: 100.0,
                mark_price: 96.48,
                quantity: 2.0,
                current_stop_px: 104.40,
                current_tp_px: 92.40,
                highest_price_seen: 100.10,
                lowest_price_seen: 96.48,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_800_000),
                entry_r0: Some(4.40),
                is_chop_regime: false,
            },
            &limits,
        );
        assert!(at_080_short.stop_ratcheted);
        assert!((at_080_short.new_protective_stop_px - 99.56).abs() < 1e-9);

        // Non-finite breakeven_trigger_r falls back safely to 0.80R (0.75R does not lock)
        let nan_be = RiskLimitsConfig {
            breakeven_trigger_r: f64::NAN,
            ..limits
        };
        let eval_nan_075 = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 103.30,
                quantity: 2.0,
                current_stop_px: 95.60,
                current_tp_px: 107.60,
                highest_price_seen: 103.30,
                lowest_price_seen: 99.90,
                atr_opt: Some(2.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_800_000),
                entry_r0: Some(4.40),
                is_chop_regime: false,
            },
            &nan_be,
        );
        assert!(!eval_nan_075.stop_ratcheted);
    }

    #[test]
    fn test_extract_carry_pair_group_id_and_peer_resolution() {
        assert_eq!(EXIT_REASON_CARRY_PAIR_STOP, "CARRY_PAIR_STOP");
        assert_eq!(EXIT_REASON_CARRY_PEER_STOPPED, "CARRY_PEER_STOPPED");

        // Valid v2-cp-* and bt-cp-* tags
        assert_eq!(
            extract_carry_pair_group_id("v2-cp-101x102-1796996254-l-54024"),
            Some("101x102-1796996254")
        );
        assert_eq!(
            extract_carry_pair_group_id("  bt-cp-101x102-1796996254-s-12  "),
            Some("101x102-1796996254")
        );
        assert_eq!(extract_carry_pair_group_id("v2-cp-g1-l-1"), Some("g1"));

        // Invalid / legacy tags
        for bad in [
            "",
            "v2-101-12345",
            "v2-cp-",
            "v2-cp--l-123",
            "v2-cp-101x102-x-123",
            "v2-cp-101x102-l-",
            "v2-cp-101x102-l",
            "bt-101-12",
        ] {
            assert_eq!(extract_carry_pair_group_id(bad), None, "bad={bad}");
        }

        // Exact cp- group match beats an older opposite-side candidate from a different group
        let candidates = [
            (1, OrderSide::Long, "v2-cp-g1-l-1", 200),
            (2, OrderSide::Short, "v2-cp-g1-s-2", 250),
            (3, OrderSide::Short, "v2-cp-g2-s-3", 100),
            (4, OrderSide::Short, "v2-legacy-4", 50),
        ];
        assert_eq!(
            find_linked_carry_peer_position_id(1, OrderSide::Long, "v2-cp-g1-l-1", &candidates),
            Some(2)
        );
        assert_eq!(
            find_linked_carry_peer_position_id(2, OrderSide::Short, "v2-cp-g1-s-2", &candidates),
            Some(1)
        );

        // Missing tagged peer never steals an unrelated tagged or untagged leg
        assert_eq!(
            find_linked_carry_peer_position_id(
                9,
                OrderSide::Long,
                "v2-cp-g3-l-9",
                &candidates[2..]
            ),
            None
        );

        // Legacy / untagged legs fall back chronologically by (ts_ms, position_id) across untagged candidates
        let legacy_candidates = [
            (10, OrderSide::Long, "v2-legacy-10", 300),
            (11, OrderSide::Short, "v2-cp-g1-s-11", 50),
            (12, OrderSide::Short, "v2-legacy-12", 200),
            (13, OrderSide::Short, "v2-legacy-13", 200),
            (14, OrderSide::Short, "v2-legacy-14", 400),
        ];
        assert_eq!(
            find_linked_carry_peer_position_id(
                10,
                OrderSide::Long,
                "v2-legacy-10",
                &legacy_candidates
            ),
            Some(12)
        );
        // Same-side and self excluded
        assert_eq!(
            find_linked_carry_peer_position_id(
                12,
                OrderSide::Short,
                "v2-legacy-12",
                &legacy_candidates
            ),
            Some(10)
        );
    }

    #[test]
    fn test_evaluate_carry_pair_stops_linked_fallback_partial_and_funding_netting() {
        let mk_leg = |pid: i64,
                      aid: i64,
                      side: OrderSide,
                      coid: &str,
                      entry: f64,
                      mark: f64,
                      qty: f64,
                      funding: f64,
                      opened_at_ms: i64| CarryPairLegSnapshot {
            position_id: pid,
            asset_id: aid,
            side,
            client_order_id: coid.to_string(),
            entry_price: entry,
            mark_price: mark,
            quantity: qty,
            funding_accrued_usdc: funding,
            opened_at_ms,
        };

        // 1. Interleaved timestamps where cp- group linkage overrides chronological pairing:
        //    g1: Long pid=1 (t=100, -$40 uPnL) + Short pid=4 (t=400, +$20 uPnL) -> combined -$20 / $1000 = -2.0% (SAFE)
        //    g2: Short pid=2 (t=200, -$30 uPnL) + Long pid=3 (t=300, -$20 uPnL) -> combined -$50 / $1000 = -5.0% (BREACH)
        //    (Chronological pairing would pair (1,2) = -7.0% and (3,4) = 0.0% instead!)
        let linked_legs = vec![
            mk_leg(
                1,
                101,
                OrderSide::Long,
                "v2-cp-g1-l-1",
                100.0,
                96.0,
                10.0,
                0.0,
                100,
            ),
            mk_leg(
                2,
                102,
                OrderSide::Short,
                "v2-cp-g2-s-2",
                100.0,
                103.0,
                10.0,
                0.0,
                200,
            ),
            mk_leg(
                3,
                103,
                OrderSide::Long,
                "v2-cp-g2-l-3",
                100.0,
                98.0,
                10.0,
                0.0,
                300,
            ),
            mk_leg(
                4,
                104,
                OrderSide::Short,
                "v2-cp-g1-s-4",
                100.0,
                98.0,
                10.0,
                0.0,
                400,
            ),
        ];
        let linked_triggers = evaluate_carry_pair_stops(&linked_legs, 0.030);
        assert_eq!(linked_triggers.len(), 1);
        assert_eq!(linked_triggers[0].pair_group_id.as_deref(), Some("g2"));
        assert_eq!(linked_triggers[0].long_position_id, 3);
        assert_eq!(linked_triggers[0].short_position_id, 2);
        assert_eq!(linked_triggers[0].long_asset_id, 103);
        assert_eq!(linked_triggers[0].short_asset_id, 102);
        assert!((linked_triggers[0].pair_leg_notional_usdc - 1_000.0).abs() < 1e-9);
        assert!((linked_triggers[0].pair_pnl_usdc - (-50.0)).abs() < 1e-9);
        // Combined uPnL = -20 + -30 = -50 over avg leg notional 1000 = -5.0%
        assert!((linked_triggers[0].pair_pnl_pct - (-0.050)).abs() < 1e-9);

        // 2. Chronological fallback for untagged legs + partial fill sizing + funding netting:
        //    Pair A (untagged, older): Long pid=10 (qty=5 @ 100 -> $500, mark=96 -> -$20),
        //                              Short pid=11 (qty=10 @ 100 -> $1000, mark=100.5 -> -$5).
        //    Avg leg notional = 0.5 * (500 + 1000) = 750.
        //    Basis PnL = -25 (-3.333%). With +$5.00 funding, PairPnL = -$20 / 750 = -2.667% (SAFE > -3.0%)!
        //    With -$1.00 funding instead, PairPnL = -$26 / 750 = -3.467% (BREACH <= -3.0%)!
        let funded_safe = vec![
            mk_leg(
                11,
                202,
                OrderSide::Short,
                "legacy-s",
                100.0,
                100.5,
                10.0,
                3.0,
                200,
            ),
            mk_leg(
                10,
                201,
                OrderSide::Long,
                "legacy-l",
                100.0,
                96.0,
                5.0,
                2.0,
                100,
            ),
        ];
        assert!(evaluate_carry_pair_stops(&funded_safe, 0.030).is_empty());

        let funded_breach = vec![
            mk_leg(
                11,
                202,
                OrderSide::Short,
                "legacy-s",
                100.0,
                100.5,
                10.0,
                -0.5,
                200,
            ),
            mk_leg(
                10,
                201,
                OrderSide::Long,
                "legacy-l",
                100.0,
                96.0,
                5.0,
                -0.5,
                100,
            ),
        ];
        let breach_triggers = evaluate_carry_pair_stops(&funded_breach, 0.030);
        assert_eq!(breach_triggers.len(), 1);
        assert_eq!(breach_triggers[0].pair_group_id, None);
        assert_eq!(breach_triggers[0].long_position_id, 10);
        assert_eq!(breach_triggers[0].short_position_id, 11);
        assert!((breach_triggers[0].pair_leg_notional_usdc - 750.0).abs() < 1e-9);
        assert!((breach_triggers[0].pair_pnl_usdc - (-26.0)).abs() < 1e-9);
        assert!((breach_triggers[0].pair_pnl_pct - (-26.0 / 750.0)).abs() < 1e-9);

        // 3. Exact boundary trigger (`pair_pnl_pct == -0.030`) & disabled/degenerate guards:
        //    Long entry=100, mark=97 -> -$30; Short entry=100, mark=100 -> $0; avg notional=$1000 -> -3.0%
        let exact_boundary = vec![
            mk_leg(
                20,
                301,
                OrderSide::Long,
                "bt-cp-301x302-1-l-20",
                100.0,
                97.0,
                10.0,
                0.0,
                100,
            ),
            mk_leg(
                21,
                302,
                OrderSide::Short,
                "bt-cp-301x302-1-s-21",
                100.0,
                100.0,
                10.0,
                0.0,
                100,
            ),
        ];
        assert_eq!(evaluate_carry_pair_stops(&exact_boundary, 0.030).len(), 1);
        assert!(evaluate_carry_pair_stops(&exact_boundary, 0.0).is_empty());
        assert!(evaluate_carry_pair_stops(&exact_boundary, f64::NAN).is_empty());

        // Distinct tagged orphans must NOT cross-pair
        let distinct_orphans = vec![
            mk_leg(
                30,
                401,
                OrderSide::Long,
                "v2-cp-gA-l-30",
                100.0,
                90.0,
                10.0,
                0.0,
                100,
            ),
            mk_leg(
                31,
                402,
                OrderSide::Short,
                "v2-cp-gB-s-31",
                100.0,
                110.0,
                10.0,
                0.0,
                200,
            ),
        ];
        assert!(evaluate_carry_pair_stops(&distinct_orphans, 0.030).is_empty());

        // Non-positive / non-finite leg metrics skip cleanly
        let bad_price = vec![
            mk_leg(
                40,
                501,
                OrderSide::Long,
                "v2-cp-gC-l-40",
                100.0,
                0.0,
                10.0,
                0.0,
                100,
            ),
            mk_leg(
                41,
                502,
                OrderSide::Short,
                "v2-cp-gC-s-41",
                100.0,
                110.0,
                10.0,
                0.0,
                100,
            ),
        ];
        assert!(evaluate_carry_pair_stops(&bad_price, 0.030).is_empty());
    }

    #[test]
    fn test_compute_atr_from_bars_with_floor_and_crypto_40bps_delegation() {
        // 15 bps true range around 1.1000 (EUR/USD scale)
        let fx_px = 1.10;
        let fx_tr = fx_px * 0.0015;
        let fx_bars: Vec<OhlcvBar> = (0..16)
            .map(|i| OhlcvBar {
                id: i + 1,
                asset_id: 100_001,
                timestamp_ms: i * 14_400_000,
                timeframe: "4h".to_string(),
                open: fx_px,
                high: fx_px + fx_tr * 0.5,
                low: fx_px - fx_tr * 0.5,
                close: fx_px,
                volume: 1_000_000.0,
                funding_rate: 0.0,
                created_at_ms: i * 14_400_000,
                updated_at_ms: i * 14_400_000,
            })
            .collect();

        // Explicit 5 bps floor preserves exact 15 bps ATR for FX (also verifies crate-root re-export)
        let fx_atr = crate::compute_atr_from_bars_with_floor(&fx_bars, 14, fx_px, 0.020, 0.0005);
        assert!((fx_atr - fx_tr).abs() < 1e-12, "got {fx_atr}");

        // Legacy compute_atr_from_bars still delegates with crypto 40 bps floor
        let crypto_floored = compute_atr_from_bars(&fx_bars, 14, fx_px, 0.020);
        assert!(
            (crypto_floored - fx_px * 0.004).abs() < 1e-12,
            "got {crypto_floored}"
        );
        assert_eq!(
            crypto_floored,
            compute_atr_from_bars_with_floor(&fx_bars, 14, fx_px, 0.020, 0.004)
        );

        // Empty bars fallback matches default_pct/2.2 and remains identical for crypto floor
        let empty_crypto = compute_atr_from_bars(&[], 14, 100.0, 0.04);
        let empty_crypto_explicit = compute_atr_from_bars_with_floor(&[], 14, 100.0, 0.04, 0.004);
        assert_eq!(empty_crypto, empty_crypto_explicit);
        assert!((empty_crypto - (100.0 * 0.04 / 2.2)).abs() < 1e-9);

        let empty_small_fx = compute_atr_from_bars_with_floor(&[], 14, 1.10, 0.003, 0.0005);
        assert!((empty_small_fx - (1.10 * 0.003 / 2.2)).abs() < 1e-12);
    }

    #[test]
    fn test_tradfi_sleeve_stops_tp_breakeven_stagnation_and_cooldown() {
        // A. Default wide trend mode (5.0 ATR SL, 12.0 ATR TP, 0.0 uncapped maxes, 1.50R BE, 0h stag, 25 bps FX floor)
        let tradfi_wide = RiskLimitsConfig::default().for_tradfi_sleeve();
        assert!(tradfi_wide.is_tradfi_sleeve_mode);
        assert!(!tradfi_wide.partial_tp_1r_enabled);
        assert_eq!(tradfi_wide.max_protective_stop_pct, 0.0);
        assert_eq!(tradfi_wide.max_take_profit_pct, 0.0);
        assert_eq!(tradfi_wide.stagnation_time_stop_hours, 0.0);

        // FX with 15 bps ATR at 1.1000: 5.0 * 15 bps = 75 bps stop, 12.0 * 15 bps = 180 bps TP
        let fx_px = 1.10;
        let fx_atr = fx_px * 0.0015;
        let fx_wide_stop = resolve_stop_distance(fx_px, Some(fx_atr), 0.0001, &tradfi_wide);
        assert!(
            (fx_wide_stop - fx_px * 0.0075).abs() < 1e-12,
            "expected 75 bps stop under 5.0x ATR, got {fx_wide_stop}"
        );
        let fx_wide_tp = resolve_take_profit_distance(fx_px, Some(fx_atr), 0.0001, &tradfi_wide);
        assert!(
            (fx_wide_tp - fx_px * 0.0180).abs() < 1e-12,
            "expected 180 bps TP under 12.0x ATR, got {fx_wide_tp}"
        );

        // Ultra-quiet FX (3 bps ATR) still hits TradFi 25 bps floor (not crypto 80 bps) and 37.5 bps TP floor
        let ultra_quiet_atr = fx_px * 0.0003;
        assert!(
            (resolve_stop_distance(fx_px, Some(ultra_quiet_atr), 0.0001, &tradfi_wide)
                - fx_px * 0.0025)
                .abs()
                < 1e-12
        );
        assert!(
            (resolve_take_profit_distance(fx_px, Some(ultra_quiet_atr), 0.0001, &tradfi_wide)
                - fx_px * 0.00375)
                .abs()
                < 1e-12
        );

        // High-vol TradFi (2.5% ATR at 100.0): 0.0 max caps leave 12.5% SL and 30.0% TP uncapped
        assert!((resolve_stop_distance(100.0, Some(2.5), 0.01, &tradfi_wide) - 12.5).abs() < 1e-9);
        assert!(
            (resolve_take_profit_distance(100.0, Some(2.5), 0.01, &tradfi_wide) - 30.0).abs()
                < 1e-9
        );

        // Missing ATR uses wide TradFi defaults (8.0% stop, 25.0% TP)
        assert!((resolve_stop_distance(100.0, None, 0.01, &tradfi_wide) - 8.0).abs() < 1e-9);
        assert!(
            (resolve_take_profit_distance(100.0, None, 0.01, &tradfi_wide) - 25.0).abs() < 1e-9
        );

        // Wide mode: 0.85R does NOT trigger breakeven (1.50R gate), and 48h low-MFE does NOT stagnation-exit (0h)
        let wide_085 = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.85,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 102.40,
                highest_price_seen: 100.85,
                lowest_price_seen: 99.95,
                atr_opt: Some(0.20),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(48 * 3_600_000),
                entry_r0: Some(1.00),
                is_chop_regime: false,
            },
            &tradfi_wide,
            false,
        );
        assert!(!wide_085.triggered);
        assert!(!wide_085.stop_ratcheted);
        assert!(!wide_085.partial_tp_1r_triggered);

        let wide_stag_disabled = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.05,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 102.40,
                highest_price_seen: 100.10,
                lowest_price_seen: 99.80,
                atr_opt: Some(0.20),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(72 * 3_600_000),
                entry_r0: Some(1.00),
                is_chop_regime: false,
            },
            &tradfi_wide,
        );
        assert!(!wide_stag_disabled.triggered);

        // B. Explicit capped/stagnation override mode (2.0 ATR / 3.0% max SL, 3.5 ATR / 6.0% max TP, 0.85R BE, 36h stag)
        let tradfi = RiskLimitsConfig {
            tradfi_stop_atr_mult: 2.0,
            tradfi_stop_default_pct: 0.020,
            tradfi_max_stop_pct: 0.030,
            tradfi_min_stop_pct: 0.0025,
            tradfi_tp_atr_mult: 3.5,
            tradfi_tp_default_pct: 0.040,
            tradfi_max_tp_pct: 0.060,
            tradfi_breakeven_trigger_r: 0.85,
            tradfi_stagnation_time_stop_hours: 36.0,
            ..RiskLimitsConfig::default()
        }
        .for_tradfi_sleeve();

        // 1. FX with 15 bps ATR at 1.1000: 2.0 * 15 bps = 30 bps stop, 3.5 * 15 bps = 52.5 bps TP
        let fx_stop_dist = resolve_stop_distance(fx_px, Some(fx_atr), 0.0001, &tradfi);
        assert!(
            (fx_stop_dist - fx_px * 0.0030).abs() < 1e-12,
            "expected ~30 bps stop, got {fx_stop_dist}"
        );
        let fx_tp_dist = resolve_take_profit_distance(fx_px, Some(fx_atr), 0.0001, &tradfi);
        assert!(
            (fx_tp_dist - fx_px * 0.00525).abs() < 1e-12,
            "expected 52.5 bps TP, got {fx_tp_dist}"
        );
        let fx_long_sl =
            compute_initial_protective_stop(OrderSide::Long, fx_px, Some(fx_atr), 0.0001, &tradfi);
        let fx_short_sl =
            compute_initial_protective_stop(OrderSide::Short, fx_px, Some(fx_atr), 0.0001, &tradfi);
        assert!((fx_long_sl - 1.0967).abs() < 1e-9);
        assert!((fx_short_sl - 1.1033).abs() < 1e-9);

        // Quiet FX (5 bps ATR) hits TradFi 25 bps floor (not crypto 80 bps) and 37.5 bps TP floor
        let quiet_atr = fx_px * 0.0005;
        let quiet_stop = resolve_stop_distance(fx_px, Some(quiet_atr), 0.0001, &tradfi);
        let quiet_tp = resolve_take_profit_distance(fx_px, Some(quiet_atr), 0.0001, &tradfi);
        assert!((quiet_stop - fx_px * 0.0025).abs() < 1e-12);
        assert!((quiet_tp - fx_px * 0.00375).abs() < 1e-12);

        // 2. High-vol TradFi (2.5% ATR at 100.0): capped at 3.0% SL (`tradfi_max_stop_pct`) and 6.0% TP
        let hi_vol_stop = resolve_stop_distance(100.0, Some(2.5), 0.01, &tradfi);
        let hi_vol_tp = resolve_take_profit_distance(100.0, Some(2.5), 0.01, &tradfi);
        assert!((hi_vol_stop - 3.0).abs() < 1e-9, "got {hi_vol_stop}");
        assert!((hi_vol_tp - 6.0).abs() < 1e-9, "got {hi_vol_tp}");

        // Missing ATR uses TradFi defaults (2.0% stop, 4.0% TP)
        assert!((resolve_stop_distance(100.0, None, 0.01, &tradfi) - 2.0).abs() < 1e-9);
        assert!((resolve_take_profit_distance(100.0, None, 0.01, &tradfi) - 4.0).abs() < 1e-9);

        // 3. 0.85R breakeven trigger (0.82R does NOT lock; 0.85R DOES lock; partial 1R disabled)
        let r0 = 1.00; // 1.0% on 100.0
        let at_082 = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.82,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 101.75,
                highest_price_seen: 100.82,
                lowest_price_seen: 99.95,
                atr_opt: Some(0.50),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(r0),
                is_chop_regime: false,
            },
            &tradfi,
            false,
        );
        assert!(!at_082.stop_ratcheted);
        assert!(!at_082.partial_tp_1r_triggered);

        let at_085 = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.85,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 101.75,
                highest_price_seen: 100.85,
                lowest_price_seen: 99.95,
                atr_opt: Some(0.50),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(r0),
                is_chop_regime: false,
            },
            &tradfi,
            false,
        );
        assert!(at_085.stop_ratcheted);
        assert!((at_085.new_protective_stop_px - 100.10).abs() < 1e-9);
        assert!(!at_085.partial_tp_1r_triggered);

        // When breakeven_trigger_max_pct > 0 (e.g. 0.004 = 40 bps) on a 1.0% stop (0.85R = 85 bps),
        // TradFi must respect 40 bps instead of inflating eff_be_dist to crypto's 80 bps floor.
        let tradfi_capped_be = RiskLimitsConfig {
            breakeven_trigger_max_pct: 0.004,
            ..tradfi.clone()
        };
        let be_at_45bps = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.60, // 0.60R (in [0.60R, 1.0R) Chandelier band), excursion 0.60 >= 0.40 (40 bps) < 0.80 (80 bps)
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 102.00,
                highest_price_seen: 100.60,
                lowest_price_seen: 99.95,
                atr_opt: Some(0.50),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(1.00),
                is_chop_regime: false,
            },
            &tradfi_capped_be,
            false,
        );
        assert!(
            be_at_45bps.stop_ratcheted,
            "TradFi breakeven_trigger_max_pct=40 bps must arm at 60 bps instead of crypto 80 bps floor"
        );

        let crypto_capped_be = RiskLimitsConfig {
            breakeven_trigger_max_pct: 0.004,
            ..RiskLimitsConfig::default()
        };
        let crypto_at_60bps = evaluate_1s_position_lifecycle_with_partial(
            StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.60,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 102.00,
                highest_price_seen: 100.60,
                lowest_price_seen: 99.95,
                atr_opt: Some(0.50),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(3_600_000),
                entry_r0: Some(1.00),
                is_chop_regime: false,
            },
            &crypto_capped_be,
            false,
        );
        assert!(
            !crypto_at_60bps.stop_ratcheted,
            "Crypto must still enforce 80 bps floor on eff_be_dist"
        );

        // 4. 36h stagnation trigger (24h exempt, 36h with MFE < 0.40R triggers, MFE >= 0.40R exempt)
        let stag_24h = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.05,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 102.00,
                highest_price_seen: 100.38, // 0.38R < 0.40R
                lowest_price_seen: 99.80,
                atr_opt: Some(0.50),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(24 * 3_600_000),
                entry_r0: Some(1.00),
                is_chop_regime: false,
            },
            &tradfi,
        );
        assert!(!stag_24h.triggered);

        let stag_36h = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.05,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 102.00,
                highest_price_seen: 100.38, // 0.38R < 0.40R
                lowest_price_seen: 99.80,
                atr_opt: Some(0.50),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(36 * 3_600_000),
                entry_r0: Some(1.00),
                is_chop_regime: false,
            },
            &tradfi,
        );
        assert!(stag_36h.triggered);
        assert_eq!(
            stag_36h.exit_reason.as_deref(),
            Some("STAGNATION_TIME_STOP_LONG")
        );

        let stag_36h_mfe_exempt = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 100.05,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 102.00,
                highest_price_seen: 100.42, // 0.42R >= 0.40R
                lowest_price_seen: 99.80,
                atr_opt: Some(0.50),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(36 * 3_600_000),
                entry_r0: Some(1.00),
                is_chop_regime: false,
            },
            &tradfi,
        );
        assert!(!stag_36h_mfe_exempt.triggered);

        // 5. 4h (14_400s = 14_400_000 ms) stop-out cooldown
        let stop_out = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 98.95,
                quantity: 1.0,
                current_stop_px: 99.00,
                current_tp_px: 102.00,
                highest_price_seen: 100.10,
                lowest_price_seen: 98.95,
                atr_opt: Some(0.50),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(1_800_000),
                entry_r0: Some(1.00),
                is_chop_regime: false,
            },
            &tradfi,
        );
        assert!(stop_out.triggered);
        assert_eq!(
            stop_out.exit_reason.as_deref(),
            Some("PROTECTIVE_STOP_LONG")
        );
        assert_eq!(stop_out.cooldown_duration_ms, 14_400_000);
    }

    #[test]
    fn test_crypto_default_80bps_stop_and_120bps_tp_floors_unchanged() {
        let crypto = RiskLimitsConfig::default();
        assert!(!crypto.is_tradfi_sleeve_mode);

        // 15 bps ATR at 100.0 and 1.10 still enforces exact 80 bps stop & 120 bps TP floors
        for (px, tick) in [(100.0, 0.01), (1.10, 0.0001)] {
            let atr_15bps = px * 0.0015;
            let stop_dist = resolve_stop_distance(px, Some(atr_15bps), tick, &crypto);
            let tp_dist = resolve_take_profit_distance(px, Some(atr_15bps), tick, &crypto);
            assert!(
                (stop_dist - px * 0.008).abs() < 1e-12,
                "expected 80 bps floor for px={px}, got {stop_dist}"
            );
            assert!(
                (tp_dist - px * 0.012).abs() < 1e-12,
                "expected 120 bps floor for px={px}, got {tp_dist}"
            );
        }

        // Crypto stop-out cooldown stays 1800s (1_800_000 ms)
        let stop_out = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 99.15,
                quantity: 1.0,
                current_stop_px: 99.20,
                current_tp_px: 101.20,
                highest_price_seen: 100.0,
                lowest_price_seen: 99.15,
                atr_opt: Some(0.15),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(600_000),
                entry_r0: Some(0.80),
                is_chop_regime: false,
            },
            &crypto,
        );
        assert!(stop_out.triggered);
        assert_eq!(stop_out.cooldown_duration_ms, 1_800_000);
    }

    #[test]
    fn test_is_chop_profit_lock_regime_labels() {
        assert!(crate::is_chop_profit_lock_regime("DEFENSIVE_CHOP"));
        assert!(crate::is_chop_profit_lock_regime("NEUTRAL_ROTATION"));
        assert!(is_chop_profit_lock_regime("  defensive_chop "));
        assert!(is_chop_profit_lock_regime("Neutral_Rotation"));
        assert!(!is_chop_profit_lock_regime("BULL_EXPANSION"));
        assert!(!is_chop_profit_lock_regime("BEAR_CONTRACTION"));
        assert!(!is_chop_profit_lock_regime("ROTATIONAL_CHOP"));
        assert!(!is_chop_profit_lock_regime(""));
    }

    #[test]
    fn test_v320_chop_profit_lock_arms_only_in_chop_regimes_and_isolates_s4_s5() {
        // v3 MedS1 wide crypto parameters: 5.0*ATR SL (15% on ATR=3.0), 1.50R BE (capped at 15% = $15),
        // no legacy tier2/tier3 locks; chop profit lock enabled at >=10% MFE with 40% pullback (locks 60% of MFE).
        let chop_limits = RiskLimitsConfig {
            protective_stop_atr_mult: 5.0,
            protective_stop_default_pct: 0.15,
            max_protective_stop_pct: 0.0,
            take_profit_atr_mult: 12.0,
            take_profit_default_pct: 0.50,
            max_take_profit_pct: 0.0,
            breakeven_trigger_r: 1.50,
            breakeven_trigger_max_pct: 0.15,
            stagnation_time_stop_hours: 0.0,
            partial_tp_1r_enabled: false,
            chop_profit_lock_enabled: true,
            chop_profit_lock_mfe_pct: 0.10,
            chop_profit_lock_pullback_ratio: 0.40,
            chop_profit_lock_min_floor_pct: 0.02,
            ..RiskLimitsConfig::default()
        };

        // 1. Below 10% MFE (+9.5%) in DEFENSIVE_CHOP -> does NOT arm
        let below_mfe = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 109.50,
                quantity: 1.0,
                current_stop_px: 85.00,
                current_tp_px: 136.00,
                highest_price_seen: 109.50,
                lowest_price_seen: 99.50,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(15.00),
                is_chop_regime: is_chop_profit_lock_regime("DEFENSIVE_CHOP"),
            },
            &chop_limits,
        );
        assert!(!below_mfe.triggered);
        assert!(!below_mfe.stop_ratcheted);
        assert_eq!(below_mfe.new_protective_stop_px, 85.00);

        // 2. At >= 10% MFE (+10.0%) in DEFENSIVE_CHOP and NEUTRAL_ROTATION -> locks 60% of MFE = +6.0% (106.00 LONG / 94.00 SHORT)
        for regime in ["DEFENSIVE_CHOP", "NEUTRAL_ROTATION"] {
            let is_chop = is_chop_profit_lock_regime(regime);
            assert!(is_chop);
            let long_lock = evaluate_1s_position_lifecycle(
                &StopEvaluationInput {
                    side: OrderSide::Long,
                    entry_price: 100.0,
                    mark_price: 110.00,
                    quantity: 1.0,
                    current_stop_px: 85.00,
                    current_tp_px: 136.00,
                    highest_price_seen: 110.00,
                    lowest_price_seen: 99.50,
                    atr_opt: Some(3.0),
                    tick_size: 0.01,
                    check_tp: true,
                    held_duration_ms: Some(14_400_000),
                    entry_r0: Some(15.00),
                    is_chop_regime: is_chop,
                },
                &chop_limits,
            );
            assert!(!long_lock.triggered);
            assert!(long_lock.stop_ratcheted, "should arm in {regime}");
            assert!(
                (long_lock.new_protective_stop_px - 106.00).abs() < 1e-9,
                "expected 106.00 lock in {regime}, got {}",
                long_lock.new_protective_stop_px
            );

            let short_lock = evaluate_1s_position_lifecycle(
                &StopEvaluationInput {
                    side: OrderSide::Short,
                    entry_price: 100.0,
                    mark_price: 90.00,
                    quantity: 1.0,
                    current_stop_px: 115.00,
                    current_tp_px: 64.00,
                    highest_price_seen: 100.50,
                    lowest_price_seen: 90.00,
                    atr_opt: Some(3.0),
                    tick_size: 0.01,
                    check_tp: true,
                    held_duration_ms: Some(14_400_000),
                    entry_r0: Some(15.00),
                    is_chop_regime: is_chop,
                },
                &chop_limits,
            );
            assert!(!short_lock.triggered);
            assert!(short_lock.stop_ratcheted, "should arm SHORT in {regime}");
            assert!(
                (short_lock.new_protective_stop_px - 94.00).abs() < 1e-9,
                "expected 94.00 SHORT lock in {regime}, got {}",
                short_lock.new_protective_stop_px
            );
        }

        // 3. Pullback to 105.95 after lock triggers PROTECTIVE_STOP_LONG in profit
        let pullback_hit = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 105.95,
                quantity: 1.0,
                current_stop_px: 106.00,
                current_tp_px: 136.00,
                highest_price_seen: 110.00,
                lowest_price_seen: 99.50,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(28_800_000),
                entry_r0: Some(15.00),
                is_chop_regime: true,
            },
            &chop_limits,
        );
        assert!(pullback_hit.triggered);
        assert_eq!(
            pullback_hit.exit_reason.as_deref(),
            Some("PROTECTIVE_STOP_LONG")
        );

        // 4. Min floor dominance: MFE=10%, pullback_ratio=0.80 (keep=20% -> 2.0%), min_floor_pct=0.05 -> locks +5.0%
        let floor_limits = RiskLimitsConfig {
            chop_profit_lock_pullback_ratio: 0.80,
            chop_profit_lock_min_floor_pct: 0.05,
            ..chop_limits.clone()
        };
        let floor_eval = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 110.00,
                quantity: 1.0,
                current_stop_px: 85.00,
                current_tp_px: 136.00,
                highest_price_seen: 110.00,
                lowest_price_seen: 99.50,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(15.00),
                is_chop_regime: true,
            },
            &floor_limits,
        );
        assert!(floor_eval.stop_ratcheted);
        assert!((floor_eval.new_protective_stop_px - 105.00).abs() < 1e-9);

        // 5. Does NOT arm in BULL_EXPANSION / BEAR_CONTRACTION
        for trend_regime in ["BULL_EXPANSION", "BEAR_CONTRACTION"] {
            let trend_eval = evaluate_1s_position_lifecycle(
                &StopEvaluationInput {
                    side: OrderSide::Long,
                    entry_price: 100.0,
                    mark_price: 110.00,
                    quantity: 1.0,
                    current_stop_px: 85.00,
                    current_tp_px: 136.00,
                    highest_price_seen: 110.00,
                    lowest_price_seen: 99.50,
                    atr_opt: Some(3.0),
                    tick_size: 0.01,
                    check_tp: true,
                    held_duration_ms: Some(14_400_000),
                    entry_r0: Some(15.00),
                    is_chop_regime: is_chop_profit_lock_regime(trend_regime),
                },
                &chop_limits,
            );
            assert!(
                !trend_eval.stop_ratcheted,
                "chop profit lock must NOT arm in {trend_regime}"
            );
            assert_eq!(trend_eval.new_protective_stop_px, 85.00);
        }

        // 6. Does NOT arm when chop_profit_lock_enabled == false
        let disabled = RiskLimitsConfig {
            chop_profit_lock_enabled: false,
            ..chop_limits.clone()
        };
        let disabled_eval = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 110.00,
                quantity: 1.0,
                current_stop_px: 85.00,
                current_tp_px: 136.00,
                highest_price_seen: 110.00,
                lowest_price_seen: 99.50,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(15.00),
                is_chop_regime: true,
            },
            &disabled,
        );
        assert!(!disabled_eval.stop_ratcheted);
        assert_eq!(disabled_eval.new_protective_stop_px, 85.00);

        // 7. S4 (carry pair) and S5 (TradFi) isolation — even if chop_profit_lock_enabled is forced true
        let mut s4_forced = chop_limits.for_carry_pair();
        assert!(!s4_forced.chop_profit_lock_enabled);
        s4_forced.chop_profit_lock_enabled = true;
        let s4_eval = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 112.00,
                quantity: 1.0,
                current_stop_px: 94.00,
                current_tp_px: 0.0,
                highest_price_seen: 112.00,
                lowest_price_seen: 99.50,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(6.00),
                is_chop_regime: true,
            },
            &s4_forced,
        );
        assert!(!s4_eval.stop_ratcheted);
        assert_eq!(s4_eval.new_protective_stop_px, 94.00);

        let mut s5_forced = chop_limits.for_tradfi_sleeve();
        assert!(!s5_forced.chop_profit_lock_enabled);
        s5_forced.chop_profit_lock_enabled = true;
        let s5_eval = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 110.00,
                quantity: 1.0,
                current_stop_px: 85.00,
                current_tp_px: 136.00,
                highest_price_seen: 110.00,
                lowest_price_seen: 99.50,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(15.00),
                is_chop_regime: true,
            },
            &s5_forced,
        );
        assert!(!s5_eval.stop_ratcheted);
        assert_eq!(s5_eval.new_protective_stop_px, 85.00);

        // 8. StopEvaluationInput serde backward compatibility (is_chop_regime defaults to false)
        let sample = StopEvaluationInput {
            side: OrderSide::Long,
            entry_price: 100.0,
            mark_price: 110.0,
            quantity: 1.0,
            current_stop_px: 85.0,
            current_tp_px: 136.0,
            highest_price_seen: 110.0,
            lowest_price_seen: 99.5,
            atr_opt: Some(3.0),
            tick_size: 0.01,
            check_tp: true,
            held_duration_ms: Some(1_000),
            entry_r0: Some(15.0),
            is_chop_regime: true,
        };
        let mut json = serde_json::to_value(sample).unwrap();
        assert!(json
            .as_object_mut()
            .unwrap()
            .remove("is_chop_regime")
            .is_some());
        let parsed: StopEvaluationInput = serde_json::from_value(json).unwrap();
        assert!(!parsed.is_chop_regime);
    }

    #[test]
    fn test_v320_signal_first_catastrophe_stop_preserves_r0_tp_and_ratchets() {
        let cat_limits = RiskLimitsConfig {
            protective_stop_atr_mult: 5.0,
            protective_stop_default_pct: 0.15,
            max_protective_stop_pct: 0.0,
            take_profit_atr_mult: 12.0,
            take_profit_default_pct: 0.50,
            max_take_profit_pct: 0.0,
            breakeven_trigger_r: 1.50,
            breakeven_trigger_max_pct: 0.15,
            stagnation_time_stop_hours: 0.0,
            partial_tp_1r_enabled: false,
            chop_profit_lock_enabled: true,
            chop_profit_lock_mfe_pct: 0.10,
            chop_profit_lock_pullback_ratio: 0.40,
            chop_profit_lock_min_floor_pct: 0.02,
            signal_first_catastrophe_stop_enabled: true,
            catastrophe_stop_pct: 0.30,
            ..RiskLimitsConfig::default()
        };

        // 1. Entry=100, ATR=3.0 => canonical r0 = 5.0 * 3.0 = 15.0; catastrophe dist = 30.0 (30%)
        let r0 = resolve_stop_distance(100.0, Some(3.0), 0.01, &cat_limits);
        let cat_dist =
            crate::resolve_catastrophe_stop_distance(100.0, Some(3.0), 0.01, &cat_limits);
        assert!((r0 - 15.0).abs() < 1e-9);
        assert!((cat_dist - 30.0).abs() < 1e-9);

        let (long_sl, long_r0) = crate::compute_initial_protective_stop_and_r0(
            OrderSide::Long,
            100.0,
            Some(3.0),
            0.01,
            &cat_limits,
        );
        let (short_sl, short_r0) = compute_initial_protective_stop_and_r0(
            OrderSide::Short,
            100.0,
            Some(3.0),
            0.01,
            &cat_limits,
        );
        assert!((long_sl - 70.00).abs() < 1e-9);
        assert!((long_r0 - 15.00).abs() < 1e-9);
        assert!((short_sl - 130.00).abs() < 1e-9);
        assert!((short_r0 - 15.00).abs() < 1e-9);
        assert_eq!(
            compute_initial_protective_stop(OrderSide::Long, 100.0, Some(3.0), 0.01, &cat_limits),
            long_sl
        );

        // 2. TP is NOT inflated by catastrophe_stop_pct (12.0 * 3.0 = 36.0, not 1.25 * 30.0 = 37.5!)
        let tp_dist = resolve_take_profit_distance(100.0, Some(3.0), 0.01, &cat_limits);
        assert!(
            (tp_dist - 36.0).abs() < 1e-9,
            "TP must stay 36.0, got {tp_dist}"
        );
        let tp_px =
            compute_initial_take_profit(OrderSide::Long, 100.0, Some(3.0), 0.01, &cat_limits);
        assert!((tp_px - 136.00).abs() < 1e-9);

        // 3. Extreme volatility where canonical r0 (40.0) > catastrophe_stop_pct (30.0) uses max(cat, r0) = 40.0
        let (wide_sl, wide_r0) = compute_initial_protective_stop_and_r0(
            OrderSide::Long,
            100.0,
            Some(8.0),
            0.01,
            &cat_limits,
        );
        assert!((wide_r0 - 40.0).abs() < 1e-9);
        assert!((wide_sl - 60.0).abs() < 1e-9);

        // 4. Disabled, S4 carry, S5 TradFi, and chop-RV all stay on canonical r0
        let disabled = RiskLimitsConfig {
            signal_first_catastrophe_stop_enabled: false,
            ..cat_limits.clone()
        };
        assert!(
            (resolve_catastrophe_stop_distance(100.0, Some(3.0), 0.01, &disabled) - 15.0).abs()
                < 1e-9
        );

        let mut s4_forced = cat_limits.for_carry_pair();
        assert!(!s4_forced.signal_first_catastrophe_stop_enabled);
        s4_forced.signal_first_catastrophe_stop_enabled = true;
        assert!(
            (resolve_catastrophe_stop_distance(100.0, Some(3.0), 0.01, &s4_forced) - 6.0).abs()
                < 1e-9
        );

        let mut s5_forced = cat_limits.for_tradfi_sleeve();
        assert!(!s5_forced.signal_first_catastrophe_stop_enabled);
        s5_forced.signal_first_catastrophe_stop_enabled = true;
        assert!(
            (resolve_catastrophe_stop_distance(100.0, Some(3.0), 0.01, &s5_forced) - 15.0).abs()
                < 1e-9
        );

        let mut chop_rv_forced = cat_limits.for_chop_carry_rv();
        assert!(!chop_rv_forced.signal_first_catastrophe_stop_enabled);
        chop_rv_forced.signal_first_catastrophe_stop_enabled = true;
        assert!(
            (resolve_catastrophe_stop_distance(100.0, Some(3.0), 0.01, &chop_rv_forced) - 2.6)
                .abs()
                < 1e-9
        );

        // 5. Underwater dip to -20% (80.0) survives the -30% catastrophe floor (70.0), while -30.5% breaches it
        let dip_survives = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 80.00,
                quantity: 1.0,
                current_stop_px: long_sl,
                current_tp_px: tp_px,
                highest_price_seen: 100.00,
                lowest_price_seen: 80.00,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(long_r0),
                is_chop_regime: false,
            },
            &cat_limits,
        );
        assert!(!dip_survives.triggered);
        assert_eq!(dip_survives.new_protective_stop_px, 70.00);

        let cat_breach = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 69.50,
                quantity: 1.0,
                current_stop_px: long_sl,
                current_tp_px: tp_px,
                highest_price_seen: 100.00,
                lowest_price_seen: 69.50,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(long_r0),
                is_chop_regime: false,
            },
            &cat_limits,
        );
        assert!(cat_breach.triggered);
        assert_eq!(
            cat_breach.exit_reason.as_deref(),
            Some("PROTECTIVE_STOP_LONG")
        );

        // 6. From initial catastrophe floor (70.0), breakeven/Chandelier ratchet at +15% (1.0*r0) in BULL_EXPANSION
        //    ratchets cleanly above entry using canonical r0 (15.0 -> 0.45*r0 = +6.75 -> 106.75)!
        let be_ratchet = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 115.00,
                quantity: 1.0,
                current_stop_px: long_sl,
                current_tp_px: tp_px,
                highest_price_seen: 115.00,
                lowest_price_seen: 98.00,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(long_r0),
                is_chop_regime: false,
            },
            &cat_limits,
        );
        assert!(!be_ratchet.triggered);
        assert!(be_ratchet.stop_ratcheted);
        assert!(
            (be_ratchet.new_protective_stop_px - 106.75).abs() < 1e-9,
            "expected Chandelier 1.0R lock at 106.75 from catastrophe floor, got {}",
            be_ratchet.new_protective_stop_px
        );

        // 7. From initial catastrophe floor (70.0), chop profit lock at +10% MFE in DEFENSIVE_CHOP ratchets to 106.00!
        let chop_ratchet = evaluate_1s_position_lifecycle(
            &StopEvaluationInput {
                side: OrderSide::Long,
                entry_price: 100.0,
                mark_price: 110.00,
                quantity: 1.0,
                current_stop_px: long_sl,
                current_tp_px: tp_px,
                highest_price_seen: 110.00,
                lowest_price_seen: 98.00,
                atr_opt: Some(3.0),
                tick_size: 0.01,
                check_tp: true,
                held_duration_ms: Some(14_400_000),
                entry_r0: Some(long_r0),
                is_chop_regime: true,
            },
            &cat_limits,
        );
        assert!(!chop_ratchet.triggered);
        assert!(chop_ratchet.stop_ratcheted);
        assert!((chop_ratchet.new_protective_stop_px - 106.00).abs() < 1e-9);
    }
}
