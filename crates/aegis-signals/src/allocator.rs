//! Multi-Sleeve Portfolio Weight Allocator & Cooldown Gate (`aegis-signals::allocator`).
//!
//! Combines `(w_s1 + w_s2 + w_s3) * risk_tier.default_leverage_multiplier()` (seeded at `Standard 1.00x`),
//! enforces breadth-based directional regime gating (`REGIME_BLOCKED`) and active cooldowns (`COOLDOWN_BLOCKED`),
//! applies asymmetric exit hysteresis for held winners vs underwater losers,
//! enforces single-asset (`0.15`) and gross leverage caps, and classifies `rebalance_action`.

use crate::breadth::{MarketRegime, RegimeGateConfig, RegimeGateState, MIN_REGIME_GATE_COINS};
use crate::carry_momentum::{CarryMomentumMetrics, S1HorizonMode, S1ScoringConfig};
use crate::carry_sleeve::{CarrySleeveConfig, TRIGGER_CARRY_PAIR};
use crate::chop_carry_rv::{ChopCarryRvConfig, TRIGGER_CHOP_CARRY_RV_PAIR};
use crate::correlation::{diversify_same_side_cluster_weights, lookup_pairwise_corr};
use crate::event_reversion::EventReversionMetrics;
use crate::features::ExitConfirmState;
use crate::liquidity::{compute_one_tick_bps, MAX_ONE_TICK_BPS, MIN_FALLBACK_DAY_VOLUME_USDC};
use crate::tradfi_sleeve::{TradFiSleeveConfig, TRIGGER_TRADFI_REV_CARRY};
use crate::trend_breakout::TrendBreakoutMetrics;
use aegis_core::{
    is_hip3_tradfi_coin, round_dp, ConfigMap, CooldownAssetView, ExchangeAsset, RiskTier,
    SleeveSignal,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const ACTION_OPEN_LONG: &str = "OPEN_LONG";
pub const ACTION_OPEN_SHORT: &str = "OPEN_SHORT";
pub const ACTION_INCREASE: &str = "INCREASE";
pub const ACTION_REDUCE: &str = "REDUCE";
pub const ACTION_CLOSE: &str = "CLOSE";
pub const ACTION_FLIP: &str = "FLIP";
pub const ACTION_HOLD: &str = "HOLD";
pub const ACTION_COOLDOWN_BLOCKED: &str = "COOLDOWN_BLOCKED";
pub const ACTION_REGIME_BLOCKED: &str = "REGIME_BLOCKED";
pub const ACTION_OVEREXTENDED_BLOCKED: &str = "OVEREXTENDED_BLOCKED";
pub const ACTION_RANGE_BOTTOM_BLOCKED: &str = "RANGE_BOTTOM_BLOCKED";

/// Extension trait adding `default_leverage_multiplier()` directly on `RiskTier`.
pub trait RiskTierLeverageExt {
    fn default_leverage_multiplier(&self) -> f64;
}

impl RiskTierLeverageExt for RiskTier {
    #[inline]
    fn default_leverage_multiplier(&self) -> f64 {
        self.leverage_multiplier(None)
    }
}

/// Asymmetric exit hysteresis configuration for held positions (`R14-L21`, `P1-Strat`, `R14-W2`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct HysteresisConfig {
    pub min_rebalance_delta_weight: f64,
    pub early_loser_invalidation_enabled: bool,
    #[serde(default)]
    pub tradfi_early_loser_invalidation_enabled: bool,
    #[serde(default = "default_early_loser_r0_mult")]
    pub early_loser_r0_mult: f64,
    #[serde(default = "default_early_loser_max_loss_pct")]
    pub early_loser_max_loss_pct: f64,
    pub s1_reversal_mom_threshold: f64,
    pub s1_support_composite_threshold: f64,
    #[serde(default = "default_maker_fee_bps")]
    pub maker_fee_bps: f64,
    #[serde(default = "default_taker_fee_bps")]
    pub taker_fee_bps: f64,
    #[serde(default = "default_reduce_min_net_edge_bps")]
    pub reduce_min_net_edge_bps: f64,
}

fn default_early_loser_r0_mult() -> f64 {
    0.25
}

fn default_early_loser_max_loss_pct() -> f64 {
    0.009
}

fn default_maker_fee_bps() -> f64 {
    1.5
}

fn default_taker_fee_bps() -> f64 {
    4.5
}

fn default_reduce_min_net_edge_bps() -> f64 {
    8.0
}

impl Default for HysteresisConfig {
    fn default() -> Self {
        Self {
            min_rebalance_delta_weight: 0.025,
            early_loser_invalidation_enabled: true,
            tradfi_early_loser_invalidation_enabled: false,
            early_loser_r0_mult: 0.25,
            early_loser_max_loss_pct: 0.009,
            s1_reversal_mom_threshold: 0.08,
            s1_support_composite_threshold: 0.025,
            maker_fee_bps: 1.5,
            taker_fee_bps: 4.5,
            reduce_min_net_edge_bps: 8.0,
        }
    }
}

/// Computes the fractional breakeven-plus-edge hurdle (`round_trip_cost + reduce_min_net_edge`,
/// e.g. `(1.5 + 4.5 + 8.0) / 10_000 = 0.0014` = `14.0 bps`) required before a non-emergency
/// `ACTION_REDUCE` trim is emitted (`R14-W2`).
pub fn min_reduce_breakeven_edge_pct(
    maker_fee_bps: f64,
    taker_fee_bps: f64,
    reduce_min_net_edge_bps: f64,
) -> f64 {
    let maker = if maker_fee_bps.is_finite() {
        maker_fee_bps.clamp(-5.0, 100.0)
    } else {
        1.5
    };
    let taker = if taker_fee_bps.is_finite() {
        taker_fee_bps.clamp(0.0, 100.0)
    } else {
        4.5
    };
    let edge = if reduce_min_net_edge_bps.is_finite() {
        reduce_min_net_edge_bps.clamp(0.0, 500.0)
    } else {
        8.0
    };
    (maker + taker + edge).max(0.0) / 10_000.0
}

/// Computes the fractional unrealized PnL hurdle (negative, e.g. `-0.009`) below which
/// an underwater position qualifies for early-loser invalidation / hold-floor bypass.
pub fn effective_early_loser_threshold(entry_r0_pct: f64, r0_mult: f64, max_loss_pct: f64) -> f64 {
    let mult = if r0_mult.is_finite() {
        r0_mult.clamp(0.05, 1.0)
    } else {
        0.25
    };
    let max_cap = if max_loss_pct.is_finite() {
        max_loss_pct.clamp(0.003, 0.10)
    } else {
        0.009
    };
    if entry_r0_pct.is_finite() && entry_r0_pct > 1e-6 {
        -((entry_r0_pct * mult).clamp(0.003, max_cap))
    } else {
        -0.003
    }
}

/// Live position context passed into allocator evaluation for asymmetric loser/winner exit hysteresis.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq)]
pub struct HeldPositionContext {
    pub current_weight: f64,
    /// Fractional unrealized PnL (`(mark - entry) / entry * side.sign()`, e.g. `-0.003` = `-0.3%`, `+0.005` = `+0.5%`).
    pub unrealized_pnl_pct: f64,
    /// Initial stop-loss distance as a fraction of entry price (`entry_r0 / entry_price`), 0.0 when unknown.
    #[serde(default)]
    pub entry_r0_pct: f64,
    /// Epoch milliseconds when position opened (`0` when unknown).
    #[serde(default)]
    pub opened_at_ms: i64,
    /// `true` when position originated from `CHOP_CARRY_RV_PAIR` (`RotationalChop` Sleeve 3 RV).
    #[serde(default)]
    pub is_chop_pair: bool,
    /// `true` when position is an active Sleeve 4 `CARRY_PAIR` leg.
    #[serde(default)]
    pub is_carry_pair: bool,
    /// Net hourly funding spread (bps) observed when the carry pair was opened (`0.0` when unknown).
    #[serde(default)]
    pub carry_entry_spread_bps: f64,
    /// Accumulated hours the carry pair spread has been non-positive (funding flip clock).
    #[serde(default)]
    pub carry_flip_hours: f64,
}

/// Parameter bundle for 2-arg [`apply_held_exit_hysteresis`] (`R14-L21`).
struct HeldHysteresisInput {
    cur_w: f64,
    unblocked_scaled_weight: f64,
    raw_combined_weight: f64,
    unrealized_pnl_pct: f64,
    entry_r0_pct: f64,
    is_eligible: bool,
    has_signal_eval: bool,
    is_downward_flush: bool,
    counter_regime_held: bool,
    chop_counter_breadth_exit: bool,
    is_chop_leg: bool,
    is_carry_leg: bool,
    is_tradfi_leg: bool,
    tradfi_composite_score: f64,
    s1_mom_score: f64,
    s1_carry_score: f64,
    s2_trend_alignment: i32,
    w_s3: f64,
    s3_funding_zscore: f64,
    s3_flush_atr_mult: f64,
}

/// Short range-bottom guard mode for S1/S2 entries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShortBottomGuardMode {
    /// Baseline disjunctive guard: `rsi_14 < 36.0 || range_pos < 0.22 || bouncing_from_low`.
    #[default]
    Disjunctive,
    /// Conjunctive inside `BearContraction` (`bouncing_from_low || (rsi_14 < 36.0 && range_pos < 0.22)`);
    /// baseline disjunctive outside `BearContraction`.
    BearConjunctive,
    /// Symmetric conjunctive guard across all regimes: `bouncing_from_low || (rsi_14 < 36.0 && range_pos < 0.22)`.
    Conjunctive,
}

impl ShortBottomGuardMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "bear_conjunctive" => Self::BearConjunctive,
            "conjunctive" => Self::Conjunctive,
            _ => Self::Disjunctive,
        }
    }

    #[inline]
    pub fn blocks_short(
        self,
        rsi_14: f64,
        range_pos: f64,
        bouncing_from_low: bool,
        is_bear_contraction: bool,
    ) -> bool {
        match self {
            Self::Disjunctive => rsi_14 < 36.0 || range_pos < 0.22 || bouncing_from_low,
            Self::BearConjunctive => {
                if is_bear_contraction {
                    bouncing_from_low || (rsi_14 < 36.0 && range_pos < 0.22)
                } else {
                    rsi_14 < 36.0 || range_pos < 0.22 || bouncing_from_low
                }
            }
            Self::Conjunctive => bouncing_from_low || (rsi_14 < 36.0 && range_pos < 0.22),
        }
    }
}

/// Portfolio market-beta neutralization mode (`beta_neutralization_mode`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum BetaNeutralizationMode {
    /// Projects directional drafts onto the beta-orthogonal subspace: `w - b * (b'w) / (b'b)`.
    #[default]
    SubspaceProjection,
    /// Offsets non-BTC directional net beta `sum(w_i * b_i)` with an explicit BTC hedge leg.
    BtcHedgeLeg,
    /// Legacy per-asset tilt `(avg_beta / beta).clamp(0.50, 2.00)`.
    BetaTilt,
}

impl BetaNeutralizationMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "btc_hedge_leg" => Self::BtcHedgeLeg,
            "beta_tilt" => Self::BetaTilt,
            _ => Self::SubspaceProjection,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::SubspaceProjection => "subspace_projection",
            Self::BtcHedgeLeg => "btc_hedge_leg",
            Self::BetaTilt => "beta_tilt",
        }
    }
}

/// Projects `weights` onto the subspace orthogonal to `betas` (`w - b * (b'w) / (b'b)`).
///
/// Returns `weights` unchanged unless at least 2 entries are active (`|w| > 1e-9`) with finite,
/// positive betas and `b'b` is non-degenerate, so a single-asset book is never zeroed out.
pub fn project_beta_neutral(weights: &[f64], betas: &[f64]) -> Vec<f64> {
    let n = weights.len().min(betas.len());
    let mut out: Vec<f64> = weights.to_vec();
    let active: Vec<usize> = (0..n)
        .filter(|&i| {
            weights[i].is_finite()
                && weights[i].abs() > 1e-9
                && betas[i].is_finite()
                && betas[i] > 1e-9
        })
        .collect();
    if active.len() < 2 {
        return out;
    }
    let btw: f64 = active.iter().map(|&i| betas[i] * weights[i]).sum();
    let btb: f64 = active.iter().map(|&i| betas[i] * betas[i]).sum();
    if !btw.is_finite() || !btb.is_finite() || btb <= 1e-12 {
        return out;
    }
    let k = btw / btb;
    for &i in &active {
        out[i] = weights[i] - betas[i] * k;
    }
    out
}

/// Annualized EWMA portfolio volatility from per-bar portfolio returns.
///
/// `span_days` is converted to bars via `bar_hours` (`alpha = 2 / (span_bars + 1)`), the variance
/// is seeded with the mean square of the first `min(10, n)` returns (zero-mean assumption), and the
/// result is annualized with `sqrt(24 * 365 / bar_hours)`. Returns `None` with fewer than 10 finite
/// returns or invalid `bar_hours` / `span_days`.
pub fn compute_portfolio_ewma_vol(returns: &[f64], bar_hours: f64, span_days: f64) -> Option<f64> {
    if !bar_hours.is_finite() || bar_hours <= 0.0 || !span_days.is_finite() || span_days <= 0.0 {
        return None;
    }
    let clean: Vec<f64> = returns.iter().copied().filter(|r| r.is_finite()).collect();
    if clean.len() < 10 {
        return None;
    }
    let span_bars = (span_days * 24.0 / bar_hours).max(1.0);
    let alpha = 2.0 / (span_bars + 1.0);
    let seed_n = clean.len().min(10);
    let mut var = clean[..seed_n].iter().map(|r| r * r).sum::<f64>() / seed_n as f64;
    for r in &clean[seed_n..] {
        var = (1.0 - alpha) * var + alpha * r * r;
    }
    let ann = (var.max(0.0) * (24.0 * 365.0 / bar_hours)).sqrt();
    ann.is_finite().then_some(ann)
}

/// Rolling realized per-sleeve performance (`[S1, S2, S3, S4]`) over `lookback_days`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct SleeveRollingPerformance {
    /// Annualized Sharpe ratio per sleeve over the lookback window.
    pub sharpe: [f64; 4],
    /// Number of daily observations backing each Sharpe estimate.
    pub observations: [usize; 4],
    pub lookback_days: u32,
}

/// Minimum daily observations required before a sleeve's Sharpe tilts its budget.
pub const MIN_SLEEVE_PERF_OBSERVATIONS: usize = 14;
/// Per-sleeve dynamic budget bounds `[S1, S2, S3, S4]`.
pub const DYNAMIC_SLEEVE_BUDGET_BOUNDS: [(f64, f64); 4] =
    [(0.25, 0.55), (0.25, 0.55), (0.05, 0.20), (0.10, 0.40)];

impl SleeveRollingPerformance {
    /// Builds annualized Sharpe ratios (`mean / std * sqrt(365)`) from per-sleeve daily returns,
    /// using only the trailing `lookback_days` observations.
    pub fn from_daily_returns(daily_returns: [&[f64]; 4], lookback_days: u32) -> Self {
        let mut sharpe = [0.0; 4];
        let mut observations = [0usize; 4];
        let lb = (lookback_days.max(1)) as usize;
        for (i, series) in daily_returns.iter().enumerate() {
            let start = series.len().saturating_sub(lb);
            let clean: Vec<f64> = series[start..]
                .iter()
                .copied()
                .filter(|r| r.is_finite())
                .collect();
            observations[i] = clean.len();
            if clean.len() < 2 {
                continue;
            }
            let n = clean.len() as f64;
            let mean = clean.iter().sum::<f64>() / n;
            let var = clean.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0);
            let sd = var.sqrt();
            if sd > 1e-12 {
                let sr = mean / sd * 365.0_f64.sqrt();
                if sr.is_finite() {
                    sharpe[i] = sr;
                }
            }
        }
        Self {
            sharpe,
            observations,
            lookback_days,
        }
    }
}

/// Projects `w` onto `{ sum(w) = 1, lo_i <= w_i <= hi_i }` by iterative clamp-and-redistribute.
fn project_bounded_simplex(mut w: [f64; 4], bounds: &[(f64, f64); 4]) -> [f64; 4] {
    for (wi, (lo, hi)) in w.iter_mut().zip(bounds.iter()) {
        *wi = if wi.is_finite() {
            wi.clamp(*lo, *hi)
        } else {
            *lo
        };
    }
    for _ in 0..64 {
        let sum: f64 = w.iter().sum();
        let diff = 1.0 - sum;
        if diff.abs() <= 1e-12 {
            break;
        }
        let free: Vec<usize> = (0..4)
            .filter(|&i| {
                (diff > 0.0 && w[i] < bounds[i].1 - 1e-15)
                    || (diff < 0.0 && w[i] > bounds[i].0 + 1e-15)
            })
            .collect();
        if free.is_empty() {
            break;
        }
        let free_sum: f64 = free.iter().map(|&i| w[i]).sum();
        for &i in &free {
            let share = if free_sum > 1e-12 {
                w[i] / free_sum
            } else {
                1.0 / free.len() as f64
            };
            w[i] = (w[i] + diff * share).clamp(bounds[i].0, bounds[i].1);
        }
    }
    w
}

/// Computes performance-tilted sleeve budgets `[S1, S2, S3, S4]` normalized to `1.0`.
///
/// Each sleeve's prior is tilted by `(1 + 0.5 * sharpe.clamp(-1.5, 3.0))` (Sharpe ignored below
/// [`MIN_SLEEVE_PERF_OBSERVATIONS`]), the tilted vector is normalized, then shrunk toward the
/// normalized priors (`shrinkage = 1.0` returns the priors), and finally projected onto the
/// per-sleeve bounds S1/S2 `[0.25, 0.55]`, S3 `[0.05, 0.20]`, S4 `[0.10, 0.40]` summing to `1.0`.
pub fn compute_dynamic_sleeve_budgets(
    priors: [f64; 4],
    perf: &SleeveRollingPerformance,
    shrinkage: f64,
) -> [f64; 4] {
    let bounds = DYNAMIC_SLEEVE_BUDGET_BOUNDS;
    let mut prior_n = [0.0; 4];
    for i in 0..4 {
        prior_n[i] = if priors[i].is_finite() {
            priors[i].max(0.0)
        } else {
            0.0
        };
    }
    let prior_sum: f64 = prior_n.iter().sum();
    if prior_sum <= 1e-12 {
        prior_n = [0.40, 0.35, 0.10, 0.15];
    } else {
        for p in prior_n.iter_mut() {
            *p /= prior_sum;
        }
    }
    let shrink = if shrinkage.is_finite() {
        shrinkage.clamp(0.0, 1.0)
    } else {
        0.5
    };

    let mut tilted = [0.0; 4];
    for i in 0..4 {
        let sr =
            if perf.observations[i] >= MIN_SLEEVE_PERF_OBSERVATIONS && perf.sharpe[i].is_finite() {
                perf.sharpe[i].clamp(-1.5, 3.0)
            } else {
                0.0
            };
        tilted[i] = prior_n[i] * (1.0 + 0.5 * sr).max(0.05);
    }
    let tilted_sum: f64 = tilted.iter().sum();
    if tilted_sum > 1e-12 {
        for t in tilted.iter_mut() {
            *t /= tilted_sum;
        }
    } else {
        tilted = prior_n;
    }

    let mut blended = [0.0; 4];
    for i in 0..4 {
        blended[i] = shrink * prior_n[i] + (1.0 - shrink) * tilted[i];
    }
    let out = project_bounded_simplex(blended, &bounds);
    let mut rounded = [0.0; 4];
    for i in 0..4 {
        rounded[i] = round_dp(out[i], 6);
    }
    rounded
}

/// Allocator configuration parameters loaded from `system_config` or defaults.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AllocatorConfig {
    pub risk_tier: RiskTier,
    pub custom_leverage_override: Option<f64>,
    pub max_gross_leverage_x: f64,
    pub max_single_asset_weight: f64,
    pub min_rebalance_delta_weight: f64,
    #[serde(default = "default_max_open_positions")]
    pub max_open_positions: usize,
    pub s1_carry_mom_budget: f64,
    pub s2_trend_breakout_budget: f64,
    pub s3_event_reversion_budget: f64,
    #[serde(default = "default_true")]
    pub enable_breadth_regime_gate: bool,
    #[serde(default = "default_bull_block_shorts")]
    pub breadth_bull_block_shorts_threshold: f64,
    #[serde(default = "default_bear_block_longs")]
    pub breadth_bear_block_longs_threshold: f64,
    #[serde(default = "default_true")]
    pub wall_clock_normalize_indicators: bool,
    #[serde(default = "default_true")]
    pub s3_strict_admission_enabled: bool,
    #[serde(default)]
    pub enable_regime_budget_multipliers: bool,
    #[serde(default = "default_chop_long_weight_mult")]
    pub chop_long_weight_mult: f64,
    #[serde(default = "default_chop_short_weight_mult")]
    pub chop_short_weight_mult: f64,
    #[serde(default = "default_neutral_long_weight_mult")]
    pub neutral_long_weight_mult: f64,
    #[serde(default = "default_signal_exit_confirm_bars")]
    pub signal_exit_confirm_bars: u32,
    #[serde(default = "default_tradfi_signal_exit_confirm_bars")]
    pub tradfi_signal_exit_confirm_bars: u32,
    #[serde(default)]
    pub suppress_direct_flips: bool,
    #[serde(default = "default_one")]
    pub max_net_exposure_ratio_of_gross: f64,
    #[serde(default)]
    pub solo_s1_max_weight: f64,
    #[serde(default)]
    pub max_entry_24h_extension_pct: f64,
    #[serde(default)]
    pub max_entry_ema24_atr_dev: f64,
    #[serde(default)]
    pub require_s2_confirm_longs_outside_bull: bool,
    #[serde(default)]
    pub chop_suppress_in_bear_breadth: bool,
    #[serde(default)]
    pub chop_exit_counter_breadth_directional: bool,
    #[serde(default = "default_chop_directional_short_exit_breadth")]
    pub chop_directional_short_exit_breadth: f64,
    #[serde(default = "default_regime_entry_confirm_bars")]
    pub regime_entry_confirm_bars: u32,
    #[serde(default)]
    pub max_entry_72h_extension_pct: f64,
    #[serde(default)]
    pub hysteresis: HysteresisConfig,
    #[serde(default)]
    pub chop_carry_rv: ChopCarryRvConfig,
    #[serde(default)]
    pub short_bottom_guard_mode: ShortBottomGuardMode,
    #[serde(default = "default_true")]
    pub enable_beta_neutralization: bool,
    #[serde(default = "default_portfolio_vol_target")]
    pub portfolio_vol_target: f64,
    #[serde(default = "default_vol_target_min_mult")]
    pub vol_target_min_mult: f64,
    #[serde(default = "default_vol_target_max_mult")]
    pub vol_target_max_mult: f64,
    #[serde(default)]
    pub carry_sleeve: CarrySleeveConfig,
    #[serde(default)]
    pub beta_neutralization_mode: BetaNeutralizationMode,
    #[serde(default = "default_true")]
    pub s1_residual_momentum_enabled: bool,
    #[serde(default = "default_s1_momentum_weight")]
    pub s1_momentum_weight: f64,
    #[serde(default = "default_s1_carry_weight")]
    pub s1_carry_weight: f64,
    #[serde(default = "default_true")]
    pub s2_continuous_scoring_enabled: bool,
    #[serde(default = "default_true")]
    pub enable_funding_forecast_model: bool,
    #[serde(default = "default_true")]
    pub enable_dynamic_sleeve_allocation: bool,
    #[serde(default = "default_dynamic_sleeve_lookback_days")]
    pub dynamic_sleeve_lookback_days: u32,
    #[serde(default = "default_dynamic_sleeve_shrinkage")]
    pub dynamic_sleeve_shrinkage: f64,
    #[serde(default)]
    pub enable_correlation_cluster_diversification: bool,
    #[serde(default = "default_corr_cluster_strength")]
    pub corr_cluster_strength: f64,
    #[serde(default = "default_corr_cluster_power")]
    pub corr_cluster_power: f64,
    #[serde(default = "default_corr_cluster_lookback_days")]
    pub corr_cluster_lookback_days: u32,
    #[serde(default)]
    pub corr_cluster_max_corr_threshold: f64,
    #[serde(default = "default_corr_cluster_max_same_side")]
    pub corr_cluster_max_same_side: usize,
    #[serde(default)]
    pub s1_momentum_horizon_mode: S1HorizonMode,
    #[serde(default)]
    pub tradfi_sleeve: TradFiSleeveConfig,
}

fn default_corr_cluster_max_same_side() -> usize {
    2
}

fn default_corr_cluster_strength() -> f64 {
    1.0
}

fn default_corr_cluster_power() -> f64 {
    2.0
}

fn default_corr_cluster_lookback_days() -> u32 {
    30
}

fn default_s1_momentum_weight() -> f64 {
    0.55
}

fn default_s1_carry_weight() -> f64 {
    0.45
}

fn default_dynamic_sleeve_lookback_days() -> u32 {
    90
}

fn default_dynamic_sleeve_shrinkage() -> f64 {
    0.50
}

fn default_true() -> bool {
    true
}

fn default_portfolio_vol_target() -> f64 {
    0.30
}

fn default_vol_target_min_mult() -> f64 {
    0.40
}

fn default_vol_target_max_mult() -> f64 {
    1.40
}

fn default_max_open_positions() -> usize {
    6
}

fn default_bull_block_shorts() -> f64 {
    0.68
}

fn default_bear_block_longs() -> f64 {
    0.32
}

fn default_chop_long_weight_mult() -> f64 {
    0.50
}

fn default_chop_short_weight_mult() -> f64 {
    0.65
}

fn default_neutral_long_weight_mult() -> f64 {
    0.65
}

fn default_signal_exit_confirm_bars() -> u32 {
    1
}

fn default_tradfi_signal_exit_confirm_bars() -> u32 {
    2
}

fn default_one() -> f64 {
    1.0
}

fn default_chop_directional_short_exit_breadth() -> f64 {
    0.55
}

fn default_regime_entry_confirm_bars() -> u32 {
    1
}

impl Default for AllocatorConfig {
    fn default() -> Self {
        Self {
            risk_tier: RiskTier::Standard,
            custom_leverage_override: None,
            max_gross_leverage_x: 2.50,
            max_single_asset_weight: RiskTier::Standard.default_max_single_asset_weight(None),
            min_rebalance_delta_weight: 0.025,
            max_open_positions: 6,
            s1_carry_mom_budget: 0.40,
            s2_trend_breakout_budget: 0.35,
            s3_event_reversion_budget: 0.10,
            enable_breadth_regime_gate: true,
            breadth_bull_block_shorts_threshold: 0.68,
            breadth_bear_block_longs_threshold: 0.32,
            wall_clock_normalize_indicators: true,
            s3_strict_admission_enabled: true,
            enable_regime_budget_multipliers: false,
            chop_long_weight_mult: 0.50,
            chop_short_weight_mult: 0.65,
            neutral_long_weight_mult: 0.65,
            signal_exit_confirm_bars: 1,
            tradfi_signal_exit_confirm_bars: 2,
            suppress_direct_flips: false,
            max_net_exposure_ratio_of_gross: 1.0,
            solo_s1_max_weight: 0.0,
            max_entry_24h_extension_pct: 0.0,
            max_entry_ema24_atr_dev: 0.0,
            require_s2_confirm_longs_outside_bull: false,
            chop_suppress_in_bear_breadth: false,
            chop_exit_counter_breadth_directional: false,
            chop_directional_short_exit_breadth: 0.55,
            regime_entry_confirm_bars: 1,
            max_entry_72h_extension_pct: 0.0,
            hysteresis: HysteresisConfig::default(),
            chop_carry_rv: ChopCarryRvConfig::default(),
            short_bottom_guard_mode: ShortBottomGuardMode::default(),
            enable_beta_neutralization: false,
            portfolio_vol_target: 0.0,
            vol_target_min_mult: 0.40,
            vol_target_max_mult: 1.40,
            carry_sleeve: CarrySleeveConfig::default(),
            beta_neutralization_mode: BetaNeutralizationMode::default(),
            s1_residual_momentum_enabled: true,
            s1_momentum_weight: 0.55,
            s1_carry_weight: 0.45,
            s2_continuous_scoring_enabled: true,
            enable_funding_forecast_model: true,
            enable_dynamic_sleeve_allocation: true,
            dynamic_sleeve_lookback_days: 90,
            dynamic_sleeve_shrinkage: 0.50,
            enable_correlation_cluster_diversification: false,
            corr_cluster_strength: 1.0,
            corr_cluster_power: 2.0,
            corr_cluster_lookback_days: 30,
            corr_cluster_max_corr_threshold: 0.0,
            corr_cluster_max_same_side: 2,
            s1_momentum_horizon_mode: S1HorizonMode::Fast,
            tradfi_sleeve: TradFiSleeveConfig::default(),
        }
    }
}

impl AllocatorConfig {
    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        let tier = cfg.risk_tier();
        let mult = cfg.target_leverage_multiplier();
        let default_max_single = tier.default_max_single_asset_weight(Some(mult));
        let min_rebalance_delta_weight = cfg
            .get_f64("min_rebalance_delta_weight", 0.025)
            .clamp(0.005, 0.25);
        let (eff_maker, eff_taker, eff_rebate) = cfg.effective_fee_rates_bps();
        Self {
            risk_tier: tier,
            custom_leverage_override: (tier == RiskTier::Custom).then_some(mult),
            max_gross_leverage_x: cfg.get_f64("max_gross_leverage_x", 2.50).clamp(0.20, 5.00),
            max_single_asset_weight: cfg
                .get_f64("max_single_asset_weight", default_max_single)
                .clamp(0.01, 1.00),
            min_rebalance_delta_weight,
            max_open_positions: cfg.get_usize("max_open_positions", 6).clamp(1, 100),
            s1_carry_mom_budget: cfg.get_f64("s1_carry_mom_budget", 0.40).clamp(0.0, 1.50),
            s2_trend_breakout_budget: cfg
                .get_f64("s2_trend_breakout_budget", 0.35)
                .clamp(0.0, 1.50),
            s3_event_reversion_budget: cfg
                .get_f64("s3_event_reversion_budget", 0.10)
                .clamp(0.0, 1.50),
            enable_breadth_regime_gate: cfg.get_bool("enable_breadth_regime_gate", true),
            breadth_bull_block_shorts_threshold: cfg
                .get_f64("breadth_bull_block_shorts_threshold", 0.68)
                .clamp(0.55, 0.95),
            breadth_bear_block_longs_threshold: cfg
                .get_f64("breadth_bear_block_longs_threshold", 0.32)
                .clamp(0.05, 0.45),
            wall_clock_normalize_indicators: cfg.get_bool("wall_clock_normalize_indicators", true),
            s3_strict_admission_enabled: cfg.get_bool("s3_strict_admission_enabled", true),
            enable_regime_budget_multipliers: cfg
                .get_bool("enable_regime_budget_multipliers", false),
            chop_long_weight_mult: cfg.get_f64("chop_long_weight_mult", 0.50).clamp(0.0, 1.0),
            chop_short_weight_mult: cfg.get_f64("chop_short_weight_mult", 0.65).clamp(0.0, 1.0),
            neutral_long_weight_mult: cfg
                .get_f64("neutral_long_weight_mult", 0.65)
                .clamp(0.0, 1.0),
            signal_exit_confirm_bars: cfg.get_i64("signal_exit_confirm_bars", 1).clamp(1, 5) as u32,
            tradfi_signal_exit_confirm_bars: cfg
                .get_i64("tradfi_signal_exit_confirm_bars", 2)
                .clamp(1, 5) as u32,
            suppress_direct_flips: cfg.get_bool("suppress_direct_flips", false),
            max_net_exposure_ratio_of_gross: cfg
                .get_f64("max_net_exposure_ratio_of_gross", 1.0)
                .clamp(0.10, 1.0),
            solo_s1_max_weight: cfg.get_f64("solo_s1_max_weight", 0.0).clamp(0.0, 1.0),
            max_entry_24h_extension_pct: cfg
                .get_f64("max_entry_24h_extension_pct", 0.0)
                .clamp(0.0, 0.50),
            max_entry_ema24_atr_dev: cfg.get_f64("max_entry_ema24_atr_dev", 0.0).clamp(0.0, 10.0),
            require_s2_confirm_longs_outside_bull: cfg
                .get_bool("require_s2_confirm_longs_outside_bull", false),
            chop_suppress_in_bear_breadth: cfg.get_bool("chop_suppress_in_bear_breadth", false),
            chop_exit_counter_breadth_directional: cfg
                .get_bool("chop_exit_counter_breadth_directional", false),
            chop_directional_short_exit_breadth: cfg
                .get_f64("chop_directional_short_exit_breadth", 0.55)
                .clamp(0.45, 0.95),
            regime_entry_confirm_bars: cfg.get_i64("regime_entry_confirm_bars", 1).clamp(1, 6)
                as u32,
            max_entry_72h_extension_pct: cfg
                .get_f64("max_entry_72h_extension_pct", 0.0)
                .clamp(0.0, 0.50),
            hysteresis: HysteresisConfig {
                min_rebalance_delta_weight,
                early_loser_invalidation_enabled: cfg
                    .get_bool("early_loser_invalidation_enabled", true),
                tradfi_early_loser_invalidation_enabled: cfg
                    .get_bool("tradfi_early_loser_invalidation_enabled", false),
                early_loser_r0_mult: cfg.get_f64("early_loser_r0_mult", 0.25).clamp(0.05, 1.0),
                early_loser_max_loss_pct: cfg
                    .get_f64("early_loser_max_loss_pct", 0.009)
                    .clamp(0.003, 0.10),
                s1_reversal_mom_threshold: cfg
                    .get_f64("hysteresis_s1_reversal_mom_threshold", 0.08)
                    .clamp(0.01, 0.50),
                s1_support_composite_threshold: cfg
                    .get_f64("hysteresis_s1_support_composite_threshold", 0.025)
                    .clamp(0.005, 0.25),
                maker_fee_bps: (eff_maker - eff_rebate).clamp(-5.0, 100.0),
                taker_fee_bps: eff_taker,
                reduce_min_net_edge_bps: cfg
                    .get_f64("reduce_min_net_edge_bps", 8.0)
                    .clamp(0.0, 500.0),
            },
            chop_carry_rv: ChopCarryRvConfig::from_config_map(cfg),
            short_bottom_guard_mode: ShortBottomGuardMode::parse(
                &cfg.get_str("short_bottom_guard_mode", "disjunctive"),
            ),
            enable_beta_neutralization: cfg.get_bool("enable_beta_neutralization", false),
            portfolio_vol_target: cfg.get_f64("portfolio_vol_target", 0.0).clamp(0.0, 2.0),
            vol_target_min_mult: cfg.get_f64("vol_target_min_mult", 0.40).clamp(0.10, 1.00),
            vol_target_max_mult: cfg.get_f64("vol_target_max_mult", 1.40).clamp(1.00, 3.00),
            carry_sleeve: CarrySleeveConfig::from_config_map(cfg),
            beta_neutralization_mode: BetaNeutralizationMode::parse(
                &cfg.get_str("beta_neutralization_mode", "subspace_projection"),
            ),
            s1_residual_momentum_enabled: cfg.get_bool("s1_residual_momentum_enabled", true),
            s1_momentum_weight: cfg.get_f64("s1_momentum_weight", 0.55).clamp(0.0, 1.0),
            s1_carry_weight: cfg.get_f64("s1_carry_weight", 0.45).clamp(0.0, 1.0),
            s2_continuous_scoring_enabled: cfg.get_bool("s2_continuous_scoring_enabled", true),
            enable_funding_forecast_model: cfg.get_bool("enable_funding_forecast_model", true),
            enable_dynamic_sleeve_allocation: cfg
                .get_bool("enable_dynamic_sleeve_allocation", true),
            dynamic_sleeve_lookback_days: cfg
                .get_i64("dynamic_sleeve_lookback_days", 90)
                .clamp(14, 365) as u32,
            dynamic_sleeve_shrinkage: cfg
                .get_f64("dynamic_sleeve_shrinkage", 0.50)
                .clamp(0.0, 1.0),
            enable_correlation_cluster_diversification: cfg
                .get_bool("enable_correlation_cluster_diversification", false),
            corr_cluster_strength: cfg.get_f64("corr_cluster_strength", 1.0).clamp(0.0, 5.0),
            corr_cluster_power: cfg.get_f64("corr_cluster_power", 2.0).clamp(1.0, 4.0),
            corr_cluster_lookback_days: cfg.get_i64("corr_cluster_lookback_days", 30).clamp(5, 180)
                as u32,
            corr_cluster_max_corr_threshold: cfg
                .get_f64("corr_cluster_max_corr_threshold", 0.0)
                .clamp(0.0, 0.99),
            corr_cluster_max_same_side: cfg.get_usize("corr_cluster_max_same_side", 2).clamp(1, 20),
            s1_momentum_horizon_mode: S1HorizonMode::parse(
                &cfg.get_str("s1_momentum_horizon_mode", "fast"),
            ),
            tradfi_sleeve: TradFiSleeveConfig::from_config_map(cfg),
        }
    }

    /// Sleeve 1 scoring parameters derived from this config.
    pub fn s1_scoring(&self) -> S1ScoringConfig {
        S1ScoringConfig {
            residual_momentum_enabled: self.s1_residual_momentum_enabled,
            momentum_weight: self.s1_momentum_weight,
            carry_weight: self.s1_carry_weight,
            horizon_mode: self.s1_momentum_horizon_mode,
        }
    }

    /// Prior sleeve budgets `[S1, S2, S3, S4]`.
    pub fn sleeve_budget_priors(&self) -> [f64; 4] {
        [
            self.s1_carry_mom_budget,
            self.s2_trend_breakout_budget,
            self.s3_event_reversion_budget,
            self.carry_sleeve.budget,
        ]
    }

    pub fn effective_leverage_multiplier(&self) -> f64 {
        match self.risk_tier {
            RiskTier::Custom => self
                .risk_tier
                .leverage_multiplier(self.custom_leverage_override),
            _ => self.risk_tier.default_leverage_multiplier(),
        }
    }

    pub fn regime_gate_config(&self) -> RegimeGateConfig {
        RegimeGateConfig {
            enable_breadth_regime_gate: self.enable_breadth_regime_gate,
            bull_block_shorts_threshold: self.breadth_bull_block_shorts_threshold,
            bear_block_longs_threshold: self.breadth_bear_block_longs_threshold,
            enable_regime_budget_multipliers: self.enable_regime_budget_multipliers,
            chop_long_weight_mult: self.chop_long_weight_mult,
            chop_short_weight_mult: self.chop_short_weight_mult,
            neutral_long_weight_mult: self.neutral_long_weight_mult,
            enable_chop_carry_rv: self.chop_carry_rv.enable_chop_carry_rv,
            chop_er_enter_threshold: self.chop_carry_rv.chop_er_enter_threshold,
            chop_er_exit_threshold: self.chop_carry_rv.chop_er_exit_threshold,
            chop_suppress_in_bear_breadth: self.chop_suppress_in_bear_breadth,
        }
    }
}

/// Complete multi-sleeve signal & allocation output for a single asset, ready for DB persistence
/// (`sleeve_signals`) and order execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SleeveSignalInput {
    pub asset_id: i64,
    pub symbol: String,
    pub coin: String,
    pub mark_price: f64,
    pub day_volume_usdc: f64,
    pub funding_rate_hourly: f64,
    pub annualized_vol: f64,
    pub market_beta: f64,
    pub s1_mom_score: f64,
    pub s1_carry_score: f64,
    pub s2_trend_alignment: i32,
    pub s2_vol_surge_ratio: f64,
    pub s3_funding_zscore: f64,
    pub s3_flush_atr_mult: f64,
    pub w_s1_carry_mom: f64,
    pub w_s2_trend_breakout: f64,
    pub w_s3_event_reversion: f64,
    pub raw_combined_weight: f64,
    pub target_weight: f64,
    pub current_weight: f64,
    pub delta_weight: f64,
    pub event_trigger: Option<String>,
    pub rebalance_action: String,
}

impl SleeveSignalInput {
    /// Converts this allocation result into an `aegis_core::SleeveSignal` domain record.
    pub fn to_sleeve_signal(&self, id: i64, ts_ms: i64) -> SleeveSignal {
        SleeveSignal {
            id,
            asset_id: self.asset_id,
            mark_price: self.mark_price,
            day_volume_usdc: self.day_volume_usdc,
            funding_rate_hourly: self.funding_rate_hourly,
            annualized_vol: self.annualized_vol,
            market_beta: self.market_beta,
            s1_mom_score: self.s1_mom_score,
            s1_carry_score: self.s1_carry_score,
            s2_trend_alignment: self.s2_trend_alignment,
            s2_vol_surge_ratio: self.s2_vol_surge_ratio,
            s3_funding_zscore: self.s3_funding_zscore,
            s3_flush_atr_mult: self.s3_flush_atr_mult,
            w_s1_carry_mom: self.w_s1_carry_mom,
            w_s2_trend_breakout: self.w_s2_trend_breakout,
            w_s3_event_reversion: self.w_s3_event_reversion,
            raw_combined_weight: self.raw_combined_weight,
            target_weight: self.target_weight,
            current_weight: self.current_weight,
            delta_weight: self.delta_weight,
            event_trigger: self.event_trigger.clone(),
            rebalance_action: self.rebalance_action.clone(),
            created_at_ms: ts_ms,
            updated_at_ms: ts_ms,
        }
    }
}

/// Classifies the rebalance action given `current_weight`, `target_weight`, `min_rebalance_delta_weight`,
/// and whether a new entry/increase was blocked by an active cooldown in `v_assets_in_cooldown`.
pub fn classify_rebalance_action(
    current_weight: f64,
    target_weight: f64,
    unblocked_desired_weight: f64,
    in_cooldown: bool,
    min_rebalance_delta: f64,
) -> String {
    classify_rebalance_action_with_gates(
        current_weight,
        target_weight,
        unblocked_desired_weight,
        in_cooldown,
        false,
        min_rebalance_delta,
    )
}

/// Classifies rebalance action accounting for both cooldown (`R14-L24`) and breadth regime gates (`P1-Strat`).
pub fn classify_rebalance_action_with_gates(
    current_weight: f64,
    target_weight: f64,
    unblocked_desired_weight: f64,
    in_cooldown: bool,
    regime_blocked: bool,
    min_rebalance_delta: f64,
) -> String {
    let min_delta = min_rebalance_delta.max(1e-4);
    let is_flat = current_weight.abs() < 1e-4;

    if in_cooldown {
        // R14-L24: EVERY flat asset in active cooldown is classified as COOLDOWN_BLOCKED.
        if is_flat {
            return ACTION_COOLDOWN_BLOCKED.to_string();
        }
        // While in cooldown, never increase or flip an existing position; only allow closing/reducing/holding
        if target_weight.abs() < 1e-4 {
            return ACTION_CLOSE.to_string();
        }
        if (target_weight - current_weight).abs() >= min_delta
            && target_weight.abs() < current_weight.abs()
            && target_weight * current_weight >= 0.0
        {
            return ACTION_REDUCE.to_string();
        }
        if (unblocked_desired_weight - current_weight).abs() < min_delta
            && unblocked_desired_weight * current_weight >= 0.0
        {
            return ACTION_HOLD.to_string();
        }
        return ACTION_COOLDOWN_BLOCKED.to_string();
    }

    if regime_blocked
        && ((is_flat && target_weight.abs() < 1e-4)
            || (!is_flat && (target_weight - current_weight).abs() < min_delta))
    {
        return ACTION_REGIME_BLOCKED.to_string();
    }

    let delta = target_weight - current_weight;
    if is_flat {
        if target_weight >= min_delta {
            ACTION_OPEN_LONG.to_string()
        } else if target_weight <= -min_delta {
            ACTION_OPEN_SHORT.to_string()
        } else {
            ACTION_HOLD.to_string()
        }
    } else if target_weight.abs() < 1e-4 {
        ACTION_CLOSE.to_string()
    } else if current_weight * target_weight < 0.0 {
        if target_weight.abs() >= min_delta * 1.5 && delta.abs() >= min_delta {
            ACTION_FLIP.to_string()
        } else {
            ACTION_CLOSE.to_string()
        }
    } else if delta.abs() < min_delta {
        ACTION_HOLD.to_string()
    } else if target_weight.abs() > current_weight.abs() {
        ACTION_INCREASE.to_string()
    } else {
        ACTION_REDUCE.to_string()
    }
}

/// Applies asymmetric exit hysteresis for currently held positions (`cur_w.abs() >= 1e-4`):
/// - Underwater losers (`unrealized_pnl_pct <= -0.003` when `early_loser_invalidation_enabled=true`)
///   bypass hold hysteresis immediately upon momentum/trend/regime invalidation.
/// - Winners (`unrealized_pnl_pct >= +0.005`) require stronger reversal (`s2` opposing, `s1 +-0.12`, or opposing `w_s3`)
///   to signal-close, letting stepped Chandelier/TP harvest right-tail runners.
///
/// Returns `(effective_desired_weight, hysteresis_held, emergency_exit_bypass)`.
fn apply_held_exit_hysteresis(
    input: &HeldHysteresisInput,
    cfg: &HysteresisConfig,
) -> (f64, bool, bool) {
    if input.cur_w.abs() < 1e-4 {
        return (input.unblocked_scaled_weight, false, false);
    }
    if !input.is_eligible {
        return (input.unblocked_scaled_weight, false, true);
    }
    if !input.has_signal_eval {
        return (input.unblocked_scaled_weight, false, false);
    }
    if input.chop_counter_breadth_exit {
        return (0.0, false, true);
    }

    let short_flush_emergency = !input.is_tradfi_leg
        && ((input.cur_w < 0.0 && input.is_downward_flush) || input.s3_flush_atr_mult <= -3.5);
    let tradfi_shock_emergency = cfg.tradfi_early_loser_invalidation_enabled
        && input.is_tradfi_leg
        && ((input.cur_w > 0.0 && input.s3_flush_atr_mult <= -2.5)
            || (input.cur_w < 0.0 && input.s3_flush_atr_mult >= 2.5));
    let base_emergency =
        input.counter_regime_held || short_flush_emergency || tradfi_shock_emergency;

    let min_delta = cfg.min_rebalance_delta_weight.max(1e-4);
    let min_hold_band = (min_delta * 0.5).max(1e-3);

    // Already meaningfully aligned on the held side -> no risk of spurious 0.0 close
    if input.unblocked_scaled_weight * input.cur_w > 0.0
        && input.unblocked_scaled_weight.abs() >= min_hold_band
    {
        return (input.unblocked_scaled_weight, false, base_emergency);
    }

    let s1_composite = 0.65 * input.s1_mom_score + 0.35 * input.s1_carry_score;
    let loser_thresh = effective_early_loser_threshold(
        input.entry_r0_pct,
        cfg.early_loser_r0_mult,
        cfg.early_loser_max_loss_pct,
    );
    let eff_early_loser = if input.is_tradfi_leg {
        cfg.tradfi_early_loser_invalidation_enabled
    } else {
        cfg.early_loser_invalidation_enabled
    };
    let is_neutral_pair_leg = input.is_chop_leg || input.is_carry_leg;
    let is_loser = !is_neutral_pair_leg
        && eff_early_loser
        && input.unrealized_pnl_pct.is_finite()
        && input.unrealized_pnl_pct <= loser_thresh;
    let pair_exit_flat = is_neutral_pair_leg && input.w_s3.abs() <= 1e-6;
    let is_winner = !pair_exit_flat
        && eff_early_loser
        && input.unrealized_pnl_pct.is_finite()
        && input.unrealized_pnl_pct >= 0.005;

    let rev_thresh = if cfg.s1_reversal_mom_threshold.is_finite() {
        cfg.s1_reversal_mom_threshold.clamp(0.01, 0.50)
    } else {
        0.08
    };
    let sup_thresh = if cfg.s1_support_composite_threshold.is_finite() {
        cfg.s1_support_composite_threshold.clamp(0.005, 0.25)
    } else {
        0.025
    };
    let loser_mom_thresh = (rev_thresh * 0.5).clamp(0.01, 0.04);
    let winner_rev_thresh = (rev_thresh * 1.5).max(0.12);

    if input.cur_w > 0.0 {
        if is_loser {
            let hard_invalidated = (input.s2_trend_alignment < 0
                && input.s1_mom_score <= -rev_thresh)
                || (input.is_tradfi_leg && input.tradfi_composite_score <= -rev_thresh)
                || input.counter_regime_held
                || input.unrealized_pnl_pct <= loser_thresh * 1.75;
            let soft_invalidated = (input.s2_trend_alignment <= 0 && input.s1_mom_score < 0.0)
                || input.s2_trend_alignment < 0
                || input.s1_mom_score <= -loser_mom_thresh
                || (input.is_tradfi_leg && input.tradfi_composite_score < 0.0);
            if hard_invalidated || soft_invalidated {
                let exit_w = if input.unblocked_scaled_weight > 0.0 {
                    0.0
                } else {
                    input.unblocked_scaled_weight
                };
                return (exit_w, false, hard_invalidated || base_emergency);
            }
        }

        if is_winner {
            let strong_reversal = input.unblocked_scaled_weight <= -min_hold_band
                || input.w_s3 < 0.0
                || input.s2_trend_alignment < 0
                || input.s1_mom_score <= -winner_rev_thresh
                || (input.is_tradfi_leg && input.tradfi_composite_score <= -winner_rev_thresh);
            return if strong_reversal {
                (input.unblocked_scaled_weight, false, base_emergency)
            } else {
                (input.cur_w, true, base_emergency)
            };
        }

        // Neutral band: clear bearish reversal / exit -> never block CLOSE or FLIP
        if input.unblocked_scaled_weight <= -min_hold_band
            || input.w_s3 < 0.0
            || input.s2_trend_alignment < 0
            || input.s1_mom_score <= -rev_thresh
            || (input.is_tradfi_leg && input.tradfi_composite_score <= -rev_thresh)
        {
            return (input.unblocked_scaled_weight, false, base_emergency);
        }

        let has_mild_long_support = !pair_exit_flat
            && (input.raw_combined_weight > 0.0
                || (input.s1_mom_score > 0.01 && s1_composite > 0.0)
                || s1_composite > sup_thresh
                || input.s2_trend_alignment > 0
                || (input.is_tradfi_leg && input.tradfi_composite_score > sup_thresh)
                || (!input.is_tradfi_leg
                    && (input.s3_flush_atr_mult <= -0.5 || input.s3_funding_zscore <= -0.8)));

        if has_mild_long_support {
            (input.cur_w, true, base_emergency)
        } else {
            (input.unblocked_scaled_weight, false, base_emergency)
        }
    } else {
        if is_loser {
            let hard_invalidated = (input.s2_trend_alignment > 0
                && input.s1_mom_score >= rev_thresh)
                || (input.is_tradfi_leg && input.tradfi_composite_score >= rev_thresh)
                || input.counter_regime_held
                || input.unrealized_pnl_pct <= loser_thresh * 1.75;
            let soft_invalidated = (input.s2_trend_alignment >= 0 && input.s1_mom_score > 0.0)
                || input.s2_trend_alignment > 0
                || input.s1_mom_score >= loser_mom_thresh
                || (input.is_tradfi_leg && input.tradfi_composite_score > 0.0);
            if hard_invalidated || soft_invalidated {
                let exit_w = if input.unblocked_scaled_weight < 0.0 {
                    0.0
                } else {
                    input.unblocked_scaled_weight
                };
                return (exit_w, false, hard_invalidated || base_emergency);
            }
        }

        if is_winner {
            let strong_reversal = input.is_downward_flush
                || input.w_s3 > 0.0
                || input.unblocked_scaled_weight >= min_hold_band
                || input.s2_trend_alignment > 0
                || input.s1_mom_score >= winner_rev_thresh
                || (input.is_tradfi_leg && input.tradfi_composite_score >= winner_rev_thresh);
            return if strong_reversal {
                (input.unblocked_scaled_weight, false, base_emergency)
            } else {
                (input.cur_w, true, base_emergency)
            };
        }

        // Held SHORT neutral band: flush conflict or clear bullish reversal / exit -> allow CLOSE or FLIP
        if input.is_downward_flush
            || input.w_s3 > 0.0
            || input.unblocked_scaled_weight >= min_hold_band
            || input.s2_trend_alignment > 0
            || input.s1_mom_score >= rev_thresh
            || (input.is_tradfi_leg && input.tradfi_composite_score >= rev_thresh)
        {
            return (input.unblocked_scaled_weight, false, base_emergency);
        }

        let has_mild_short_support = !pair_exit_flat
            && (input.raw_combined_weight < 0.0
                || (input.s1_mom_score < -0.01 && s1_composite < 0.0)
                || s1_composite < -sup_thresh
                || input.s2_trend_alignment < 0
                || (input.is_tradfi_leg && input.tradfi_composite_score < -sup_thresh)
                || (!input.is_tradfi_leg
                    && (input.s3_flush_atr_mult >= 0.5
                        || input.s3_funding_zscore >= 0.8
                        || (input.s3_flush_atr_mult > -2.0
                            && input.s3_flush_atr_mult < -0.1
                            && input.s1_mom_score <= 0.0
                            && input.s2_trend_alignment <= 0))));

        if has_mild_short_support {
            (input.cur_w, true, base_emergency)
        } else {
            (input.unblocked_scaled_weight, false, base_emergency)
        }
    }
}

/// Combines Sleeve 1, Sleeve 2, and Sleeve 3 weights, scales by `RiskTier` (`Standard 1.00x` default),
/// blocks new entries on assets in `v_assets_in_cooldown`, and enforces single-asset and gross leverage caps.
pub fn allocate_multi_sleeve_weights(
    assets: &[ExchangeAsset],
    s1_map: &HashMap<i64, CarryMomentumMetrics>,
    s2_map: &HashMap<i64, TrendBreakoutMetrics>,
    s3_map: &HashMap<i64, EventReversionMetrics>,
    current_weights: &HashMap<i64, f64>,
    active_cooldowns: &[CooldownAssetView],
    cfg: &AllocatorConfig,
) -> Vec<SleeveSignalInput> {
    let held_contexts: HashMap<i64, HeldPositionContext> = current_weights
        .iter()
        .map(|(&id, &w)| {
            (
                id,
                HeldPositionContext {
                    current_weight: w,
                    unrealized_pnl_pct: 0.0,
                    ..Default::default()
                },
            )
        })
        .collect();
    allocate_multi_sleeve_weights_with_context(
        assets,
        s1_map,
        s2_map,
        s3_map,
        &held_contexts,
        active_cooldowns,
        &RegimeGateState::default(),
        cfg,
    )
}

/// Full multi-sleeve allocator enforcing [`HeldPositionContext`] asymmetric hysteresis,
/// [`RegimeGateState`] defense-in-depth gating (`ACTION_REGIME_BLOCKED`), cooldowns, and caps.
#[allow(clippy::too_many_arguments)]
pub fn allocate_multi_sleeve_weights_with_context(
    assets: &[ExchangeAsset],
    s1_map: &HashMap<i64, CarryMomentumMetrics>,
    s2_map: &HashMap<i64, TrendBreakoutMetrics>,
    s3_map: &HashMap<i64, EventReversionMetrics>,
    held_contexts: &HashMap<i64, HeldPositionContext>,
    active_cooldowns: &[CooldownAssetView],
    regime_gate: &RegimeGateState,
    cfg: &AllocatorConfig,
) -> Vec<SleeveSignalInput> {
    allocate_multi_sleeve_weights_with_portfolio_vol(
        assets,
        s1_map,
        s2_map,
        s3_map,
        held_contexts,
        active_cooldowns,
        regime_gate,
        cfg,
        None,
    )
}

/// Multi-sleeve allocator accepting an optional realized portfolio EWMA volatility override
/// (falls back to weighted single-asset volatility on cold start when `None`).
#[allow(clippy::too_many_arguments)]
pub fn allocate_multi_sleeve_weights_with_portfolio_vol(
    assets: &[ExchangeAsset],
    s1_map: &HashMap<i64, CarryMomentumMetrics>,
    s2_map: &HashMap<i64, TrendBreakoutMetrics>,
    s3_map: &HashMap<i64, EventReversionMetrics>,
    held_contexts: &HashMap<i64, HeldPositionContext>,
    active_cooldowns: &[CooldownAssetView],
    regime_gate: &RegimeGateState,
    cfg: &AllocatorConfig,
    realized_portfolio_vol: Option<f64>,
) -> Vec<SleeveSignalInput> {
    let mut empty_confirm = HashMap::new();
    let empty_ts = HashMap::new();
    let empty_dev = HashMap::new();
    let empty_ext72 = HashMap::new();
    let empty_vetoed = HashSet::new();
    allocate_multi_sleeve_weights_full_with_vol(
        assets,
        s1_map,
        s2_map,
        s3_map,
        held_contexts,
        active_cooldowns,
        regime_gate,
        cfg,
        &empty_ts,
        &empty_dev,
        &empty_ext72,
        &empty_vetoed,
        0,
        &mut empty_confirm,
        realized_portfolio_vol,
    )
}

/// Internal allocator entrypoint supporting persistent `BarCloseCache` N2 exit confirmation state
/// and explicit signal-veto observability (`ACTION_OVEREXTENDED_BLOCKED`, `ACTION_RANGE_BOTTOM_BLOCKED`).
#[allow(clippy::too_many_arguments)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn allocate_multi_sleeve_weights_with_exit_confirm(
    assets: &[ExchangeAsset],
    s1_map: &HashMap<i64, CarryMomentumMetrics>,
    s2_map: &HashMap<i64, TrendBreakoutMetrics>,
    s3_map: &HashMap<i64, EventReversionMetrics>,
    held_contexts: &HashMap<i64, HeldPositionContext>,
    active_cooldowns: &[CooldownAssetView],
    regime_gate: &RegimeGateState,
    cfg: &AllocatorConfig,
    bar_ts_by_asset: &HashMap<i64, i64>,
    dev_24h_by_asset: &HashMap<i64, f64>,
    range_bottom_vetoed_ids: &HashSet<i64>,
    exit_confirm_by_asset: &mut HashMap<i64, ExitConfirmState>,
) -> Vec<SleeveSignalInput> {
    let empty_ext72 = HashMap::new();
    allocate_multi_sleeve_weights_full(
        assets,
        s1_map,
        s2_map,
        s3_map,
        held_contexts,
        active_cooldowns,
        regime_gate,
        cfg,
        bar_ts_by_asset,
        dev_24h_by_asset,
        &empty_ext72,
        range_bottom_vetoed_ids,
        0,
        exit_confirm_by_asset,
    )
}

/// Full internal allocator entrypoint with 72h range-extreme stats and macro regime confirmation gating.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn allocate_multi_sleeve_weights_full(
    assets: &[ExchangeAsset],
    s1_map: &HashMap<i64, CarryMomentumMetrics>,
    s2_map: &HashMap<i64, TrendBreakoutMetrics>,
    s3_map: &HashMap<i64, EventReversionMetrics>,
    held_contexts: &HashMap<i64, HeldPositionContext>,
    active_cooldowns: &[CooldownAssetView],
    regime_gate: &RegimeGateState,
    cfg: &AllocatorConfig,
    bar_ts_by_asset: &HashMap<i64, i64>,
    dev_24h_by_asset: &HashMap<i64, f64>,
    ext_72h_by_asset: &HashMap<i64, (f64, f64, f64)>,
    range_bottom_vetoed_ids: &HashSet<i64>,
    unconfirmed_regime_bias: i8,
    exit_confirm_by_asset: &mut HashMap<i64, ExitConfirmState>,
) -> Vec<SleeveSignalInput> {
    allocate_multi_sleeve_weights_full_with_vol(
        assets,
        s1_map,
        s2_map,
        s3_map,
        held_contexts,
        active_cooldowns,
        regime_gate,
        cfg,
        bar_ts_by_asset,
        dev_24h_by_asset,
        ext_72h_by_asset,
        range_bottom_vetoed_ids,
        unconfirmed_regime_bias,
        exit_confirm_by_asset,
        None,
    )
}

/// Full internal allocator entrypoint supporting optional realized portfolio EWMA volatility.
#[allow(clippy::too_many_arguments)]
pub(crate) fn allocate_multi_sleeve_weights_full_with_vol(
    assets: &[ExchangeAsset],
    s1_map: &HashMap<i64, CarryMomentumMetrics>,
    s2_map: &HashMap<i64, TrendBreakoutMetrics>,
    s3_map: &HashMap<i64, EventReversionMetrics>,
    held_contexts: &HashMap<i64, HeldPositionContext>,
    active_cooldowns: &[CooldownAssetView],
    regime_gate: &RegimeGateState,
    cfg: &AllocatorConfig,
    bar_ts_by_asset: &HashMap<i64, i64>,
    dev_24h_by_asset: &HashMap<i64, f64>,
    ext_72h_by_asset: &HashMap<i64, (f64, f64, f64)>,
    range_bottom_vetoed_ids: &HashSet<i64>,
    unconfirmed_regime_bias: i8,
    exit_confirm_by_asset: &mut HashMap<i64, ExitConfirmState>,
    realized_portfolio_vol: Option<f64>,
) -> Vec<SleeveSignalInput> {
    allocate_multi_sleeve_weights_full_with_vol_and_corr(
        assets,
        s1_map,
        s2_map,
        s3_map,
        held_contexts,
        active_cooldowns,
        regime_gate,
        cfg,
        bar_ts_by_asset,
        dev_24h_by_asset,
        ext_72h_by_asset,
        range_bottom_vetoed_ids,
        unconfirmed_regime_bias,
        exit_confirm_by_asset,
        realized_portfolio_vol,
        None,
    )
}

/// Full internal allocator entrypoint supporting optional realized portfolio EWMA volatility and
/// causal trailing pairwise correlation map for same-side cluster diversification.
#[allow(clippy::too_many_arguments)]
pub(crate) fn allocate_multi_sleeve_weights_full_with_vol_and_corr(
    assets: &[ExchangeAsset],
    s1_map: &HashMap<i64, CarryMomentumMetrics>,
    s2_map: &HashMap<i64, TrendBreakoutMetrics>,
    s3_map: &HashMap<i64, EventReversionMetrics>,
    held_contexts: &HashMap<i64, HeldPositionContext>,
    active_cooldowns: &[CooldownAssetView],
    regime_gate: &RegimeGateState,
    cfg: &AllocatorConfig,
    bar_ts_by_asset: &HashMap<i64, i64>,
    dev_24h_by_asset: &HashMap<i64, f64>,
    ext_72h_by_asset: &HashMap<i64, (f64, f64, f64)>,
    range_bottom_vetoed_ids: &HashSet<i64>,
    unconfirmed_regime_bias: i8,
    exit_confirm_by_asset: &mut HashMap<i64, ExitConfirmState>,
    realized_portfolio_vol: Option<f64>,
    pairwise_corr_opt: Option<&HashMap<(i64, i64), f64>>,
) -> Vec<SleeveSignalInput> {
    allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
        assets,
        s1_map,
        s2_map,
        s3_map,
        held_contexts,
        active_cooldowns,
        regime_gate,
        cfg,
        bar_ts_by_asset,
        dev_24h_by_asset,
        ext_72h_by_asset,
        range_bottom_vetoed_ids,
        unconfirmed_regime_bias,
        exit_confirm_by_asset,
        realized_portfolio_vol,
        pairwise_corr_opt,
        None,
    )
}

/// Full internal allocator entrypoint supporting Sleeve 5 TradFi continuous composite scores for
/// held-position exit hysteresis without polluting S1 momentum/carry telemetry.
#[allow(clippy::too_many_arguments)]
pub(crate) fn allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
    assets: &[ExchangeAsset],
    s1_map: &HashMap<i64, CarryMomentumMetrics>,
    s2_map: &HashMap<i64, TrendBreakoutMetrics>,
    s3_map: &HashMap<i64, EventReversionMetrics>,
    held_contexts: &HashMap<i64, HeldPositionContext>,
    active_cooldowns: &[CooldownAssetView],
    regime_gate: &RegimeGateState,
    cfg: &AllocatorConfig,
    bar_ts_by_asset: &HashMap<i64, i64>,
    dev_24h_by_asset: &HashMap<i64, f64>,
    ext_72h_by_asset: &HashMap<i64, (f64, f64, f64)>,
    range_bottom_vetoed_ids: &HashSet<i64>,
    unconfirmed_regime_bias: i8,
    exit_confirm_by_asset: &mut HashMap<i64, ExitConfirmState>,
    realized_portfolio_vol: Option<f64>,
    pairwise_corr_opt: Option<&HashMap<(i64, i64), f64>>,
    s5_composite_by_asset: Option<&HashMap<i64, f64>>,
) -> Vec<SleeveSignalInput> {
    let lev_mult = cfg.effective_leverage_multiplier();
    let max_single = cfg.max_single_asset_weight.max(0.01);
    let max_gross = cfg.max_gross_leverage_x.max(0.10);
    let eff_min_delta = (cfg.min_rebalance_delta_weight * lev_mult)
        .max(1e-4)
        .min(cfg.max_single_asset_weight.max(1e-4));
    let mut hyst_cfg = cfg.hysteresis;
    hyst_cfg.min_rebalance_delta_weight = eff_min_delta;

    let cooldown_ids: HashSet<i64> = active_cooldowns.iter().map(|c| c.asset_id).collect();
    let cooldown_symbols: HashSet<String> = active_cooldowns
        .iter()
        .map(|c| c.symbol.to_ascii_uppercase())
        .collect();

    struct DraftAlloc {
        asset: ExchangeAsset,
        annualized_vol: f64,
        market_beta: f64,
        s1_mom_score: f64,
        s1_carry_score: f64,
        s2_trend_alignment: i32,
        s2_vol_surge_ratio: f64,
        s3_funding_zscore: f64,
        s3_flush_atr_mult: f64,
        w_s1: f64,
        w_s2: f64,
        w_s3: f64,
        raw_combined_weight: f64,
        unblocked_scaled_weight: f64,
        effective_desired_weight: f64,
        post_cooldown_weight: f64,
        hysteresis_held: bool,
        capped_single_weight: f64,
        current_weight: f64,
        in_cooldown: bool,
        regime_blocked: bool,
        overextended_blocked: bool,
        range_bottom_blocked: bool,
        is_tradfi_asset: bool,
        event_trigger: Option<String>,
    }

    struct PreDraft {
        w_s1: f64,
        w_s2: f64,
        w_s3: f64,
        beta: f64,
        asset_eligible: bool,
        quality_ok: bool,
        is_carry_pair: bool,
        is_chop_leg: bool,
        is_tradfi_sig: bool,
        is_btc: bool,
        is_btc_hedge_leg: bool,
    }

    let mut drafts = Vec::with_capacity(assets.len());
    let mut pre_drafts = Vec::with_capacity(assets.len());

    // Pre-pass: gather quality-filtered sleeve weights, carry/chop flags, and single-asset vol fallback.
    let mut beta_num = 0.0;
    let mut beta_den = 0.0;
    let mut vol_num = 0.0;
    let mut vol_den = 0.0;
    for asset in assets {
        let s1 = s1_map.get(&asset.id);
        let s2 = s2_map.get(&asset.id);
        let s3 = s3_map.get(&asset.id);
        let ctx = held_contexts.get(&asset.id).copied().unwrap_or_default();

        let asset_eligible = asset.is_core_eligible || asset.is_event_eligible;
        let sleeve_quality_ok = s1.is_none_or(|x| x.passes_quality)
            && s2.is_none_or(|x| x.passes_quality)
            && s3.is_none_or(|x| x.passes_quality);
        let tick_ok = asset.mark_price.is_finite()
            && asset.mark_price > 0.0
            && compute_one_tick_bps(asset, asset.mark_price)
                .is_some_and(|bps| bps <= MAX_ONE_TICK_BPS);
        let quality_ok = sleeve_quality_ok && tick_ok;

        let w_s1 = if quality_ok {
            s1.map(|x| x.w_s1_carry_mom).unwrap_or(0.0)
        } else {
            0.0
        };
        let w_s2 = if quality_ok {
            s2.map(|x| x.w_s2_trend_breakout).unwrap_or(0.0)
        } else {
            0.0
        };
        let w_s3 = if quality_ok {
            s3.map(|x| x.w_s3_event_reversion).unwrap_or(0.0)
        } else {
            0.0
        };
        let s3_event_trigger = if quality_ok {
            s3.and_then(|x| x.event_trigger.as_deref())
        } else {
            None
        };
        let is_carry_pair = s3_event_trigger == Some(TRIGGER_CARRY_PAIR);
        let is_chop_leg = ctx.is_chop_pair || s3_event_trigger == Some(TRIGGER_CHOP_CARRY_RV_PAIR);
        let is_tradfi_sig = s3_event_trigger == Some(TRIGGER_TRADFI_REV_CARRY);
        let is_btc =
            asset.coin.eq_ignore_ascii_case("BTC") || asset.symbol.eq_ignore_ascii_case("BTC-USDC");
        let beta = s1
            .map(|x| x.market_beta)
            .filter(|b| b.is_finite() && *b > 1e-9)
            .unwrap_or(1.0);
        let raw = w_s1 + w_s2 + w_s3;
        if raw.abs() > 1e-9 {
            let vol = s1.map(|x| x.annualized_vol).unwrap_or(0.65).max(0.05);
            if !is_carry_pair && !is_chop_leg && !is_tradfi_sig {
                beta_num += raw.abs() * beta;
                beta_den += raw.abs();
            }
            if !is_tradfi_sig {
                vol_num += raw.abs() * vol;
                vol_den += raw.abs();
            }
        }
        pre_drafts.push(PreDraft {
            w_s1,
            w_s2,
            w_s3,
            beta,
            asset_eligible,
            quality_ok,
            is_carry_pair,
            is_chop_leg,
            is_tradfi_sig,
            is_btc,
            is_btc_hedge_leg: false,
        });
    }

    let avg_beta = if beta_den > 1e-9 {
        beta_num / beta_den
    } else {
        1.0
    };
    let fallback_single_asset_vol = if vol_den > 1e-9 {
        vol_num / vol_den
    } else {
        0.65
    };
    let realized_vol = realized_portfolio_vol
        .filter(|v| v.is_finite() && *v > 1e-6)
        .unwrap_or(fallback_single_asset_vol);
    let vol_mult = if cfg.portfolio_vol_target > 1e-6 {
        (cfg.portfolio_vol_target / realized_vol.max(0.05))
            .clamp(cfg.vol_target_min_mult, cfg.vol_target_max_mult)
    } else {
        1.0
    };

    // Causal same-side empirical correlation-cluster diversification (Grinold breadth / anti-clustering):
    // smoothly down-weights crowded correlated clusters before beta neutralization so independent
    // sectors share capital fairly while preserving pre-diversification directional gross weight.
    if cfg.enable_correlation_cluster_diversification {
        if let Some(corr_map) = pairwise_corr_opt.filter(|m| !m.is_empty()) {
            let dir_indices: Vec<usize> = pre_drafts
                .iter()
                .enumerate()
                .filter(|(_, p)| {
                    p.quality_ok
                        && p.asset_eligible
                        && !p.is_carry_pair
                        && !p.is_chop_leg
                        && !p.is_tradfi_sig
                        && (p.w_s1 + p.w_s2 + p.w_s3).abs() > 1e-9
                })
                .map(|(i, _)| i)
                .collect();
            if dir_indices.len() >= 2 {
                let weights_vec: Vec<f64> = dir_indices
                    .iter()
                    .map(|&i| pre_drafts[i].w_s1 + pre_drafts[i].w_s2 + pre_drafts[i].w_s3)
                    .collect();
                let ids_vec: Vec<i64> = dir_indices.iter().map(|&i| assets[i].id).collect();
                let diversified = diversify_same_side_cluster_weights(
                    &weights_vec,
                    &ids_vec,
                    corr_map,
                    cfg.corr_cluster_strength,
                    cfg.corr_cluster_power,
                );
                for (k, &idx) in dir_indices.iter().enumerate() {
                    let w_old = weights_vec[k];
                    let w_new = diversified[k];
                    if w_old.abs() > 1e-9 && w_old * w_new > 0.0 {
                        let scale = w_new / w_old;
                        pre_drafts[idx].w_s1 *= scale;
                        pre_drafts[idx].w_s2 *= scale;
                        pre_drafts[idx].w_s3 *= scale;
                    }
                }
            }
        }
    }

    // Switchable market-beta neutralization across directional drafts (never alters carry/chop/tradfi legs).
    if cfg.enable_beta_neutralization {
        match cfg.beta_neutralization_mode {
            BetaNeutralizationMode::SubspaceProjection => {
                let dir_indices: Vec<usize> = pre_drafts
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| {
                        p.quality_ok
                            && p.asset_eligible
                            && !p.is_carry_pair
                            && !p.is_chop_leg
                            && !p.is_tradfi_sig
                            && (p.w_s1 + p.w_s2 + p.w_s3).abs() > 1e-9
                            && p.beta.is_finite()
                            && p.beta > 1e-9
                    })
                    .map(|(i, _)| i)
                    .collect();
                if dir_indices.len() >= 2 {
                    let weights_vec: Vec<f64> = dir_indices
                        .iter()
                        .map(|&i| pre_drafts[i].w_s1 + pre_drafts[i].w_s2 + pre_drafts[i].w_s3)
                        .collect();
                    let betas_vec: Vec<f64> =
                        dir_indices.iter().map(|&i| pre_drafts[i].beta).collect();
                    let projected = project_beta_neutral(&weights_vec, &betas_vec);
                    for (k, &idx) in dir_indices.iter().enumerate() {
                        let w_old = weights_vec[k];
                        let w_new = projected[k];
                        if w_old * w_new > 0.0 && w_old.abs() > 1e-9 {
                            let scale = w_new / w_old;
                            pre_drafts[idx].w_s1 *= scale;
                            pre_drafts[idx].w_s2 *= scale;
                            pre_drafts[idx].w_s3 *= scale;
                        } else {
                            pre_drafts[idx].w_s1 = w_new;
                            pre_drafts[idx].w_s2 = 0.0;
                            pre_drafts[idx].w_s3 = 0.0;
                        }
                    }
                }
            }
            BetaNeutralizationMode::BtcHedgeLeg => {
                let btc_idx = pre_drafts.iter().position(|p| {
                    p.is_btc
                        && p.quality_ok
                        && p.asset_eligible
                        && !p.is_carry_pair
                        && !p.is_chop_leg
                        && !p.is_tradfi_sig
                });
                let net_beta: f64 = pre_drafts
                    .iter()
                    .filter(|p| {
                        !p.is_btc
                            && p.quality_ok
                            && p.asset_eligible
                            && !p.is_carry_pair
                            && !p.is_chop_leg
                            && !p.is_tradfi_sig
                    })
                    .map(|p| (p.w_s1 + p.w_s2 + p.w_s3) * p.beta)
                    .sum();
                if let Some(bidx) = btc_idx {
                    if net_beta.is_finite() && net_beta.abs() > 1e-9 {
                        let max_btc_raw = (max_single / lev_mult.max(1e-6)).max(0.0);
                        let btc_target = (-net_beta).clamp(-max_btc_raw, max_btc_raw);
                        pre_drafts[bidx].w_s1 = btc_target;
                        pre_drafts[bidx].w_s2 = 0.0;
                        pre_drafts[bidx].w_s3 = 0.0;
                        pre_drafts[bidx].is_btc_hedge_leg = true;
                    }
                }
            }
            BetaNeutralizationMode::BetaTilt => {
                for p in &mut pre_drafts {
                    let raw_pre = p.w_s1 + p.w_s2 + p.w_s3;
                    if !p.is_carry_pair
                        && !p.is_chop_leg
                        && !p.is_tradfi_sig
                        && raw_pre.abs() > 1e-9
                        && p.beta > 1e-9
                        && avg_beta > 1e-9
                    {
                        let factor = (avg_beta / p.beta).clamp(0.50, 2.00);
                        p.w_s1 *= factor;
                        p.w_s2 *= factor;
                        p.w_s3 *= factor;
                    }
                }
            }
        }
    }

    let tradfi_slot_w = if cfg.tradfi_sleeve.budget.is_finite() && cfg.tradfi_sleeve.budget > 0.0 {
        (cfg.tradfi_sleeve.budget * lev_mult) / (cfg.tradfi_sleeve.max_positions.max(1) as f64)
    } else {
        0.04
    };
    let tradfi_min_delta = eff_min_delta.min((tradfi_slot_w * 0.25).max(0.005));

    for (asset, pre) in assets.iter().zip(pre_drafts) {
        let s1 = s1_map.get(&asset.id);
        let s2 = s2_map.get(&asset.id);
        let s3 = s3_map.get(&asset.id);

        let annualized_vol = s1.map(|x| x.annualized_vol).unwrap_or(0.65);
        let market_beta = s1.map(|x| x.market_beta).unwrap_or(1.0);
        let s1_mom_score = s1.map(|x| x.s1_mom_score).unwrap_or(0.0);
        let s1_carry_score = s1.map(|x| x.s1_carry_score).unwrap_or(0.0);

        let s2_trend_alignment = s2.map(|x| x.s2_trend_alignment).unwrap_or(0);
        let s2_vol_surge_ratio = s2.map(|x| x.s2_vol_surge_ratio).unwrap_or(1.0);

        let s3_funding_zscore = s3.map(|x| x.s3_funding_zscore).unwrap_or(0.0);
        let s3_flush_atr_mult = s3.map(|x| x.s3_flush_atr_mult).unwrap_or(0.0);

        let asset_eligible = pre.asset_eligible;
        let quality_ok = pre.quality_ok;
        let is_carry_pair = pre.is_carry_pair;
        let is_chop_leg = pre.is_chop_leg;
        let is_tradfi_sig = pre.is_tradfi_sig;
        let is_tradfi_asset =
            is_tradfi_sig || is_hip3_tradfi_coin(&asset.coin) || is_hip3_tradfi_coin(&asset.symbol);
        let asset_min_delta = if is_tradfi_asset {
            tradfi_min_delta
        } else {
            eff_min_delta
        };
        let is_btc_hedge_leg = pre.is_btc_hedge_leg;
        let w_s1 = pre.w_s1;
        let w_s2 = pre.w_s2;
        let w_s3 = pre.w_s3;

        let is_downward_flush = !is_tradfi_asset
            && ((w_s3 > 0.0
                && s3_flush_atr_mult < 0.0
                && (s1_mom_score >= 0.0 || s2_trend_alignment >= 0))
                || (s3_flush_atr_mult <= -3.5 && s3_funding_zscore < 0.5));
        let w_s1 = if is_downward_flush {
            w_s1.max(0.0)
        } else {
            w_s1
        };
        let w_s2 = if is_downward_flush {
            w_s2.max(0.0)
        } else {
            w_s2
        };

        let ctx = held_contexts.get(&asset.id).copied().unwrap_or_default();
        // Carry pairs are market-neutral and must not be aged out by the directional regime
        // multipliers; they are recycled on their own max-hold clock instead.
        let (w_s3, carry_expired) = if is_carry_pair && ctx.opened_at_ms > 0 {
            let now_ms = bar_ts_by_asset.get(&asset.id).copied().unwrap_or(0);
            let age_hours = (now_ms.saturating_sub(ctx.opened_at_ms)) as f64 / 3_600_000.0;
            if now_ms > 0 && age_hours >= cfg.carry_sleeve.max_hold_hours {
                (0.0, true)
            } else {
                (w_s3, false)
            }
        } else {
            (w_s3, false)
        };
        let is_carry_pair = is_carry_pair && !carry_expired;
        let is_carry_leg = ctx.is_carry_pair || is_carry_pair;
        let event_trigger = if quality_ok && !carry_expired {
            s3.and_then(|x| x.event_trigger.clone())
                .or_else(|| s2.and_then(|x| x.event_trigger.clone()))
        } else {
            None
        };
        let cur_w = round_dp(ctx.current_weight, 4);
        let loser_thresh = effective_early_loser_threshold(
            ctx.entry_r0_pct,
            cfg.hysteresis.early_loser_r0_mult,
            cfg.hysteresis.early_loser_max_loss_pct,
        );
        let eff_early_loser = if is_tradfi_asset {
            cfg.hysteresis.tradfi_early_loser_invalidation_enabled
        } else {
            cfg.hysteresis.early_loser_invalidation_enabled
        };
        let is_loser = !is_chop_leg
            && !is_carry_leg
            && eff_early_loser
            && ctx.unrealized_pnl_pct.is_finite()
            && ctx.unrealized_pnl_pct <= loser_thresh;

        // Lever N1: apply unified directional regime multiplier ONCE across sleeves,
        // protecting already-held non-loser winners from spurious partial-reduce churn.
        let raw_sum = w_s1 + w_s2 + w_s3;
        let side_mult = if !cfg.enable_regime_budget_multipliers {
            1.0
        } else if raw_sum > 0.0 {
            regime_gate.long_weight_mult.clamp(0.0, 1.0)
        } else if raw_sum < 0.0 {
            regime_gate.short_weight_mult.clamp(0.0, 1.0)
        } else {
            1.0
        };
        let eff_side_mult =
            if cur_w * raw_sum > 0.0 && !is_loser && side_mult > 0.0 && side_mult < 1.0 {
                let min_hold_raw = cur_w.abs() / lev_mult.max(1e-6);
                let desired_raw_mag = (raw_sum * side_mult).abs();
                if desired_raw_mag < min_hold_raw {
                    (raw_sum.abs().min(min_hold_raw) / raw_sum.abs().max(1e-12))
                        .clamp(side_mult, 1.0)
                } else {
                    side_mult
                }
            } else {
                side_mult
            };

        let is_chop_or_neutral_regime = if !regime_gate.regime_label.is_empty() {
            matches!(
                regime_gate.regime_label.as_str(),
                "DEFENSIVE_CHOP" | "NEUTRAL_ROTATION"
            )
        } else {
            matches!(
                regime_gate.regime,
                MarketRegime::DefensiveChop | MarketRegime::NeutralRotation
            )
        };
        let solo_s1_chop_mult = if cfg.enable_regime_budget_multipliers
            && ctx.current_weight.abs() < 1e-4
            && is_chop_or_neutral_regime
            && w_s1.abs() > 1e-6
            && w_s2.abs() < 1e-6
            && w_s3.abs() < 1e-6
            && s2_trend_alignment == 0
        {
            0.65
        } else {
            1.0
        };
        let total_regime_mult = eff_side_mult * solo_s1_chop_mult;

        let (w_s1, w_s2, w_s3) = if is_carry_pair || is_tradfi_asset {
            (w_s1, w_s2, w_s3)
        } else {
            (
                w_s1 * total_regime_mult,
                w_s2 * total_regime_mult,
                w_s3 * total_regime_mult,
            )
        };

        let raw_combined_weight = round_dp(w_s1 + w_s2 + w_s3, 4);
        let eff_vol_mult = if is_tradfi_asset { 1.0 } else { vol_mult };
        let unblocked_scaled_weight = round_dp(raw_combined_weight * lev_mult * eff_vol_mult, 4);

        let in_cooldown = cooldown_ids.contains(&asset.id)
            || cooldown_symbols.contains(&asset.symbol.to_ascii_uppercase());

        // Never allow hysteresis to trap a held dead/illiquid coin forever when eligibility drops,
        // sleeve quality fails, tick size exceeds cap, or a ghost-volume book reports zero sleeve alpha.
        let all_sleeves_zero = w_s1.abs() <= 1e-6 && w_s2.abs() <= 1e-6 && w_s3.abs() <= 1e-6;
        let ghost_zero_alpha = all_sleeves_zero
            && (!asset.day_volume_usdc.is_finite()
                || asset.day_volume_usdc < MIN_FALLBACK_DAY_VOLUME_USDC);
        let hysteresis_eligible = asset_eligible && quality_ok && !ghost_zero_alpha;

        let sparse_universe_confirm = cfg.signal_exit_confirm_bars > 1
            && regime_gate.eligible_coin_count > 0
            && regime_gate.eligible_coin_count < 10;
        let allow_counter_regime_emergency = !sparse_universe_confirm
            || regime_gate.regime == MarketRegime::CapitulationShock
            || regime_gate.breadth_bull >= 0.80
            || regime_gate.breadth_bull <= 0.20;
        let counter_regime_held = !is_tradfi_asset
            && ((cur_w > 0.0 && regime_gate.block_new_longs)
                || (cur_w < 0.0 && regime_gate.block_new_shorts))
            && allow_counter_regime_emergency;

        let in_rotational_chop = regime_gate.regime == MarketRegime::RotationalChop
            || regime_gate.regime_label == "ROTATIONAL_CHOP";
        let short_exit_br = cfg.chop_directional_short_exit_breadth.clamp(0.45, 0.95);
        let long_exit_br = 1.0 - short_exit_br;
        let chop_counter_breadth_exit = cfg.chop_exit_counter_breadth_directional
            && in_rotational_chop
            && regime_gate.eligible_coin_count >= MIN_REGIME_GATE_COINS
            && !is_chop_leg
            && !is_tradfi_asset
            && w_s3.abs() < 1e-6
            && ((cur_w < 0.0 && regime_gate.breadth_bull >= short_exit_br)
                || (cur_w > 0.0 && regime_gate.breadth_bull <= long_exit_br));

        let tradfi_composite_score = s5_composite_by_asset
            .and_then(|m| m.get(&asset.id).copied())
            .filter(|v| v.is_finite())
            .unwrap_or(0.0);
        let hyst_input = HeldHysteresisInput {
            cur_w,
            unblocked_scaled_weight,
            raw_combined_weight,
            unrealized_pnl_pct: ctx.unrealized_pnl_pct,
            entry_r0_pct: ctx.entry_r0_pct,
            is_eligible: hysteresis_eligible,
            has_signal_eval: s1.is_some() || s2.is_some() || s3.is_some(),
            is_downward_flush,
            counter_regime_held,
            chop_counter_breadth_exit,
            is_chop_leg,
            is_carry_leg,
            is_tradfi_leg: is_tradfi_asset,
            tradfi_composite_score,
            s1_mom_score,
            s1_carry_score,
            s2_trend_alignment,
            w_s3,
            s3_funding_zscore,
            s3_flush_atr_mult,
        };
        let (mut effective_desired_weight, mut hysteresis_held, emergency_exit_bypass) =
            if is_tradfi_asset {
                let mut asset_hyst_cfg = hyst_cfg;
                asset_hyst_cfg.min_rebalance_delta_weight = asset_min_delta;
                apply_held_exit_hysteresis(&hyst_input, &asset_hyst_cfg)
            } else {
                apply_held_exit_hysteresis(&hyst_input, &hyst_cfg)
            };

        // Defense-in-depth Breadth Regime Gate (`P1-Strat`) + unconfirmed macro regime flip gate:
        // NEVER blocks CLOSE or REDUCE! Bypassed by delta-neutral carry pairs and HIP-3 TradFi S5.
        let mut regime_blocked = false;
        let apply_side_block = |desired: f64, block_dir: f64, blocked_flag: &mut bool| -> f64 {
            if cur_w.abs() < 1e-4 && desired * block_dir > 0.0 {
                if desired.abs() >= asset_min_delta {
                    *blocked_flag = true;
                }
                0.0
            } else if cur_w * block_dir < 0.0 && desired * block_dir > 0.0 {
                // Opposite-side held position flipping into blocked direction -> CLOSE instead of FLIP
                0.0
            } else if cur_w * block_dir > 0.0 && desired * block_dir > cur_w * block_dir {
                if (desired - cur_w).abs() >= asset_min_delta {
                    *blocked_flag = true;
                }
                cur_w
            } else {
                desired
            }
        };
        let mut post_regime_weight = effective_desired_weight;
        if !is_carry_pair && !is_tradfi_asset {
            if regime_gate.block_new_shorts || (w_s3.abs() < 1e-6 && unconfirmed_regime_bias < 0) {
                post_regime_weight =
                    apply_side_block(post_regime_weight, -1.0, &mut regime_blocked);
            }
            if regime_gate.block_new_longs || (w_s3.abs() < 1e-6 && unconfirmed_regime_bias > 0) {
                post_regime_weight = apply_side_block(post_regime_weight, 1.0, &mut regime_blocked);
            }
        }

        // Block new entries or position increases when the asset is in active cooldown
        let post_cooldown_weight = if in_cooldown {
            if cur_w.abs() < 1e-4 {
                0.0
            } else if post_regime_weight * cur_w > 0.0 && post_regime_weight.abs() > cur_w.abs() {
                cur_w
            } else if post_regime_weight * cur_w < 0.0 {
                0.0
            } else {
                post_regime_weight
            }
        } else {
            post_regime_weight
        };

        // Lever N3: optional suppression of direct opposite-side flips -> exit-to-flat ACTION_CLOSE.
        let mut post_cooldown_weight = if cfg.suppress_direct_flips
            && cur_w.abs() >= 1e-4
            && post_cooldown_weight * cur_w < 0.0
        {
            0.0
        } else {
            post_cooldown_weight
        };

        let mut capped_single = post_cooldown_weight.clamp(-max_single, max_single);

        // Solo-S1 Weight Cap: cap unconfirmed solo-S1 entries below max_single_asset_weight
        if !is_btc_hedge_leg
            && !is_tradfi_asset
            && cfg.solo_s1_max_weight.is_finite()
            && cfg.solo_s1_max_weight > 0.0
            && w_s1.abs() > 1e-6
            && w_s2.abs() < 1e-6
            && w_s3.abs() < 1e-6
            && s2_trend_alignment == 0
        {
            let solo_cap = cfg.solo_s1_max_weight.min(max_single);
            if cur_w.abs() < 1e-4 {
                capped_single = capped_single.clamp(-solo_cap, solo_cap);
            } else if cur_w * capped_single > 0.0 && capped_single.abs() > cur_w.abs() {
                let max_allowed = cur_w.abs().max(solo_cap);
                capped_single = capped_single.clamp(-max_allowed, max_allowed);
            }
        }

        // Selective Non-Bull LONG Gate: require S2 bullish confirmation outside bull regimes
        let is_bull_regime = if !regime_gate.regime_label.is_empty() {
            matches!(
                regime_gate.regime_label.as_str(),
                "BULL_TREND" | "BULL_CARRY" | "BULL_EXPANSION"
            )
        } else {
            matches!(
                regime_gate.regime,
                MarketRegime::BullTrend | MarketRegime::BullCarry | MarketRegime::BullExpansion
            )
        };
        if cfg.require_s2_confirm_longs_outside_bull
            && !is_bull_regime
            && !is_tradfi_asset
            && w_s3.abs() < 1e-6
            && s2_trend_alignment <= 0
        {
            if cur_w.abs() < 1e-4 && capped_single > 0.0 {
                capped_single = 0.0;
                effective_desired_weight = 0.0;
                post_cooldown_weight = 0.0;
            } else if cur_w > 1e-4 && capped_single > cur_w {
                capped_single = cur_w;
            }
        }

        // Overextension / Post-Crash Exhaustion Entry Guard for fresh non-S3 entries and scale-ins
        let mut overextended_blocked = false;
        if !is_tradfi_asset && w_s3.abs() < 1e-6 && capped_single.abs() > 1e-6 {
            let dir_sign = if capped_single > 0.0 { 1.0 } else { -1.0 };
            let ext_24h = cfg.max_entry_24h_extension_pct.is_finite()
                && cfg.max_entry_24h_extension_pct > 0.0
                && asset.prev_day_price.is_finite()
                && asset.prev_day_price > 0.0
                && asset.mark_price.is_finite()
                && asset.mark_price > 0.0
                && dir_sign * ((asset.mark_price - asset.prev_day_price) / asset.prev_day_price)
                    >= cfg.max_entry_24h_extension_pct;
            let ext_atr = cfg.max_entry_ema24_atr_dev.is_finite()
                && cfg.max_entry_ema24_atr_dev > 0.0
                && dev_24h_by_asset
                    .get(&asset.id)
                    .copied()
                    .is_some_and(|d| d.is_finite() && dir_sign * d >= cfg.max_entry_ema24_atr_dev);
            let ext_72h = cfg.max_entry_72h_extension_pct.is_finite()
                && cfg.max_entry_72h_extension_pct > 0.0
                && asset.mark_price.is_finite()
                && asset.mark_price > 0.0
                && ext_72h_by_asset.get(&asset.id).copied().is_some_and(
                    |(min_low_72, max_high_72, range_pos)| {
                        if max_high_72 <= min_low_72
                            || !min_low_72.is_finite()
                            || !max_high_72.is_finite()
                            || min_low_72 <= 0.0
                        {
                            return false;
                        }
                        if capped_single < 0.0 {
                            ((max_high_72 - asset.mark_price) / max_high_72)
                                >= cfg.max_entry_72h_extension_pct
                                && range_pos <= 0.35
                        } else {
                            ((asset.mark_price - min_low_72) / min_low_72)
                                >= cfg.max_entry_72h_extension_pct
                                && range_pos >= 0.65
                        }
                    },
                );
            if ext_24h || ext_atr || ext_72h {
                if cur_w.abs() < 1e-4 {
                    if capped_single.abs() >= asset_min_delta {
                        overextended_blocked = true;
                    }
                    capped_single = 0.0;
                    effective_desired_weight = 0.0;
                    post_cooldown_weight = 0.0;
                } else if cur_w * capped_single > 0.0 && capped_single.abs() > cur_w.abs() {
                    capped_single = cur_w;
                }
            }
        }
        let range_bottom_blocked = cur_w.abs() < 1e-4
            && quality_ok
            && asset_eligible
            && raw_combined_weight.abs() < 1e-4
            && range_bottom_vetoed_ids.contains(&asset.id);

        // R14-W2: Breakeven-plus hysteresis on non-emergency signal ACTION_REDUCE trims.
        // Suppress calm partial trims until unrealized PnL clears round-trip cost + reduce_min_net_edge_bps,
        // while allowing underwater early-loser invalidations and single-asset/gross cap trims unconditionally.
        if cur_w.abs() >= 1e-4
            && !is_loser
            && !emergency_exit_bypass
            && !in_cooldown
            && hysteresis_eligible
            && cur_w.abs() <= max_single + 1e-9
            && capped_single * cur_w > 0.0
            && capped_single.abs() < cur_w.abs()
            && (capped_single - cur_w).abs() >= asset_min_delta
        {
            let min_reduce_edge = min_reduce_breakeven_edge_pct(
                hyst_cfg.maker_fee_bps,
                hyst_cfg.taker_fee_bps,
                hyst_cfg.reduce_min_net_edge_bps,
            );
            if !ctx.unrealized_pnl_pct.is_finite() || ctx.unrealized_pnl_pct < min_reduce_edge {
                effective_desired_weight = cur_w;
                capped_single = cur_w;
                hysteresis_held = true;
            }
        }

        // Lever N2: multi-bar confirmation for non-emergency ACTION_CLOSE (with mandatory R13-S1 bypass).
        let confirm_bars = if is_tradfi_asset {
            cfg.tradfi_signal_exit_confirm_bars.clamp(1, 5)
        } else {
            cfg.signal_exit_confirm_bars.clamp(1, 5)
        };
        if cur_w.abs() < 1e-4 || confirm_bars <= 1 {
            exit_confirm_by_asset.remove(&asset.id);
        } else {
            let tentative_action = classify_rebalance_action_with_gates(
                cur_w,
                round_dp(capped_single, 4),
                effective_desired_weight,
                in_cooldown,
                regime_blocked,
                asset_min_delta,
            );
            if tentative_action == ACTION_CLOSE && !emergency_exit_bypass {
                let bar_ts = bar_ts_by_asset.get(&asset.id).copied().unwrap_or(0);
                let next_state = match exit_confirm_by_asset.get(&asset.id).copied() {
                    None => ExitConfirmState {
                        count: 1,
                        last_bar_ts_ms: bar_ts,
                    },
                    Some(prev) => {
                        if bar_ts > prev.last_bar_ts_ms {
                            ExitConfirmState {
                                count: prev.count.saturating_add(1),
                                last_bar_ts_ms: bar_ts,
                            }
                        } else {
                            prev
                        }
                    }
                };
                exit_confirm_by_asset.insert(asset.id, next_state);
                if next_state.count < confirm_bars {
                    effective_desired_weight = cur_w;
                    capped_single = cur_w;
                    hysteresis_held = true;
                }
            } else {
                exit_confirm_by_asset.remove(&asset.id);
            }
        }

        drafts.push(DraftAlloc {
            asset: asset.clone(),
            annualized_vol,
            market_beta,
            s1_mom_score,
            s1_carry_score,
            s2_trend_alignment,
            s2_vol_surge_ratio,
            s3_funding_zscore,
            s3_flush_atr_mult,
            w_s1,
            w_s2,
            w_s3,
            raw_combined_weight,
            unblocked_scaled_weight,
            effective_desired_weight,
            post_cooldown_weight,
            hysteresis_held,
            capped_single_weight: capped_single,
            current_weight: cur_w,
            in_cooldown,
            regime_blocked,
            overextended_blocked,
            range_bottom_blocked,
            is_tradfi_asset,
            event_trigger,
        });
    }

    // Optional greedy same-side correlation-cluster slot cap: prevents fresh directional candidates
    // from clustering more than `corr_cluster_max_same_side` correlated assets (rho >= threshold)
    // on the same side, while never forcing closes on already-held positions or carry/chop legs.
    if cfg.corr_cluster_max_corr_threshold.is_finite() && cfg.corr_cluster_max_corr_threshold > 1e-6
    {
        if let Some(corr_map) = pairwise_corr_opt.filter(|m| !m.is_empty()) {
            let thresh = cfg.corr_cluster_max_corr_threshold.clamp(0.10, 0.99);
            let max_per = cfg.corr_cluster_max_same_side.max(1);
            let mut accepted: Vec<(i64, f64)> = Vec::new();
            for d in &drafts {
                let is_special = matches!(
                    d.event_trigger.as_deref(),
                    Some(TRIGGER_CARRY_PAIR)
                        | Some(TRIGGER_CHOP_CARRY_RV_PAIR)
                        | Some(TRIGGER_TRADFI_REV_CARRY)
                ) || is_hip3_tradfi_coin(&d.asset.coin)
                    || is_hip3_tradfi_coin(&d.asset.symbol);
                if !is_special
                    && d.current_weight.abs() >= 1e-4
                    && d.capped_single_weight.abs() >= 1e-4
                {
                    accepted.push((d.asset.id, d.capped_single_weight));
                }
            }
            let mut fresh_order: Vec<usize> = drafts
                .iter()
                .enumerate()
                .filter(|(_, d)| {
                    let is_special = matches!(
                        d.event_trigger.as_deref(),
                        Some(TRIGGER_CARRY_PAIR)
                            | Some(TRIGGER_CHOP_CARRY_RV_PAIR)
                            | Some(TRIGGER_TRADFI_REV_CARRY)
                    ) || is_hip3_tradfi_coin(&d.asset.coin)
                        || is_hip3_tradfi_coin(&d.asset.symbol);
                    !is_special
                        && d.current_weight.abs() < 1e-4
                        && d.capped_single_weight.abs() >= 1e-4
                })
                .map(|(i, _)| i)
                .collect();
            fresh_order.sort_by(|&a, &b| {
                drafts[b]
                    .capped_single_weight
                    .abs()
                    .total_cmp(&drafts[a].capped_single_weight.abs())
                    .then_with(|| {
                        drafts[b]
                            .asset
                            .day_volume_usdc
                            .total_cmp(&drafts[a].asset.day_volume_usdc)
                    })
                    .then_with(|| drafts[a].asset.id.cmp(&drafts[b].asset.id))
            });
            for idx in fresh_order {
                let aid = drafts[idx].asset.id;
                let w = drafts[idx].capped_single_weight;
                let close_cnt = accepted
                    .iter()
                    .filter(|&&(other_id, other_w)| {
                        other_id != aid
                            && w * other_w > 0.0
                            && lookup_pairwise_corr(corr_map, aid, other_id) >= thresh
                    })
                    .count();
                if close_cnt >= max_per {
                    drafts[idx].capped_single_weight = 0.0;
                    drafts[idx].w_s1 = 0.0;
                    drafts[idx].w_s2 = 0.0;
                    drafts[idx].w_s3 = 0.0;
                } else {
                    accepted.push((aid, w));
                }
            }
        }
    }

    let non_tradfi_count = drafts
        .iter()
        .filter(|d| !is_hip3_tradfi_coin(&d.asset.coin) && !is_hip3_tradfi_coin(&d.asset.symbol))
        .count();
    let prune_cap = cfg.max_open_positions.saturating_add(6).max(12);
    if non_tradfi_count > prune_cap {
        let mut keep_ids: HashSet<i64> = HashSet::new();
        for d in &drafts {
            if !is_hip3_tradfi_coin(&d.asset.coin)
                && !is_hip3_tradfi_coin(&d.asset.symbol)
                && d.current_weight.abs() >= 1e-4
                && d.capped_single_weight.abs() >= 1e-4
            {
                keep_ids.insert(d.asset.id);
            }
        }
        let mut ranked: Vec<(i64, f64, f64, f64)> = drafts
            .iter()
            .filter(|d| {
                !is_hip3_tradfi_coin(&d.asset.coin)
                    && !is_hip3_tradfi_coin(&d.asset.symbol)
                    && !keep_ids.contains(&d.asset.id)
                    && d.capped_single_weight.abs() > 1e-6
            })
            .map(|d| {
                (
                    d.asset.id,
                    d.capped_single_weight.abs(),
                    d.post_cooldown_weight.abs(),
                    d.asset.day_volume_usdc,
                )
            })
            .collect();
        ranked.sort_by(|a, b| {
            b.1.total_cmp(&a.1)
                .then_with(|| b.2.total_cmp(&a.2))
                .then_with(|| b.3.total_cmp(&a.3))
                .then_with(|| a.0.cmp(&b.0))
        });
        for (id, _, _, _) in ranked {
            if keep_ids.len() >= prune_cap {
                break;
            }
            keep_ids.insert(id);
        }
        for d in &mut drafts {
            if !is_hip3_tradfi_coin(&d.asset.coin)
                && !is_hip3_tradfi_coin(&d.asset.symbol)
                && !keep_ids.contains(&d.asset.id)
            {
                d.capped_single_weight = 0.0;
                d.w_s1 = 0.0;
                d.w_s2 = 0.0;
                d.w_s3 = 0.0;
            }
        }
    }

    if cfg.tradfi_sleeve.enabled {
        let tradfi_budget_cap = if cfg.tradfi_sleeve.budget.is_finite() {
            cfg.tradfi_sleeve.budget.clamp(0.0, 1.50) * lev_mult
        } else {
            0.0
        };
        let tradfi_gross: f64 = drafts
            .iter()
            .filter(|d| {
                is_hip3_tradfi_coin(&d.asset.coin)
                    || is_hip3_tradfi_coin(&d.asset.symbol)
                    || d.event_trigger.as_deref() == Some(TRIGGER_TRADFI_REV_CARRY)
            })
            .map(|d| d.capped_single_weight.abs())
            .sum();
        if tradfi_gross > tradfi_budget_cap + 1e-9 && tradfi_gross > 1e-8 {
            let tradfi_scale = (tradfi_budget_cap / tradfi_gross).clamp(0.0, 1.0);
            for d in &mut drafts {
                if is_hip3_tradfi_coin(&d.asset.coin)
                    || is_hip3_tradfi_coin(&d.asset.symbol)
                    || d.event_trigger.as_deref() == Some(TRIGGER_TRADFI_REV_CARRY)
                {
                    d.capped_single_weight *= tradfi_scale;
                }
            }
        }
    }

    let draft_asset_ids: HashSet<i64> = drafts.iter().map(|d| d.asset.id).collect();
    let unlisted_active_gross: f64 = held_contexts
        .iter()
        .filter(|(id, _)| !draft_asset_ids.contains(id))
        .map(|(_, c)| {
            if c.current_weight.is_finite() {
                c.current_weight.abs()
            } else {
                0.0
            }
        })
        .sum();
    let eff_max_gross = (max_gross - unlisted_active_gross).max(0.0);

    let total_gross_before_cap: f64 = drafts.iter().map(|d| d.capped_single_weight.abs()).sum();

    let gross_scale = if total_gross_before_cap > eff_max_gross && total_gross_before_cap > 1e-8 {
        eff_max_gross / total_gross_before_cap
    } else {
        1.0
    };

    // Lever N5: portfolio net-direction exposure cap relative to pre-net-cap gross G_0.
    let net_ratio_cap = cfg.max_net_exposure_ratio_of_gross.clamp(0.10, 1.0);
    let (long_net_scale, short_net_scale) = if net_ratio_cap < 0.9999 {
        let mut sum_long = 0.0_f64;
        let mut sum_short = 0.0_f64;
        for d in &drafts {
            let w = d.capped_single_weight * gross_scale;
            if w > 0.0 {
                sum_long += w;
            } else if w < 0.0 {
                sum_short += w.abs();
            }
        }
        let g0 = sum_long + sum_short;
        if g0 > 1e-8 {
            let cap = net_ratio_cap * g0;
            let net = sum_long - sum_short;
            if net > cap && sum_long > 1e-8 {
                (((cap + sum_short) / sum_long).clamp(0.0, 1.0), 1.0)
            } else if -net > cap && sum_short > 1e-8 {
                (1.0, ((cap + sum_long) / sum_short).clamp(0.0, 1.0))
            } else {
                (1.0, 1.0)
            }
        } else {
            (1.0, 1.0)
        }
    } else {
        (1.0, 1.0)
    };

    let mut results = Vec::with_capacity(drafts.len());
    for d in drafts {
        let raw_scaled = d.capped_single_weight * gross_scale;
        let net_scale = if raw_scaled > 0.0 {
            long_net_scale
        } else if raw_scaled < 0.0 {
            short_net_scale
        } else {
            1.0
        };
        let mut target_weight = round_dp(raw_scaled * net_scale, 4);
        if d.hysteresis_held && target_weight.abs() < 1e-4 {
            target_weight = d.current_weight.signum() * 1e-4;
        }
        let delta_weight = round_dp(target_weight - d.current_weight, 4);
        let eff_sleeve_scale =
            if target_weight.abs() <= 1e-8 || d.unblocked_scaled_weight.abs() <= 1e-8 {
                0.0
            } else if target_weight * d.unblocked_scaled_weight > 0.0 {
                (target_weight.abs() / d.unblocked_scaled_weight.abs()).clamp(0.0, 1.0)
            } else {
                0.0
            };
        let w_s1_scaled = round_dp(d.w_s1 * eff_sleeve_scale, 4);
        let w_s2_scaled = round_dp(d.w_s2 * eff_sleeve_scale, 4);
        let w_s3_scaled = round_dp(d.w_s3 * eff_sleeve_scale, 4);
        let action_min_delta = if d.is_tradfi_asset {
            tradfi_min_delta
        } else {
            eff_min_delta
        };
        let mut rebalance_action = classify_rebalance_action_with_gates(
            d.current_weight,
            target_weight,
            d.effective_desired_weight,
            d.in_cooldown,
            d.regime_blocked,
            action_min_delta,
        );
        if rebalance_action == ACTION_HOLD
            && d.current_weight.abs() < 1e-4
            && target_weight.abs() < 1e-4
        {
            if d.overextended_blocked {
                rebalance_action = ACTION_OVEREXTENDED_BLOCKED.to_string();
            } else if d.range_bottom_blocked {
                rebalance_action = ACTION_RANGE_BOTTOM_BLOCKED.to_string();
            }
        }

        results.push(SleeveSignalInput {
            asset_id: d.asset.id,
            symbol: d.asset.symbol,
            coin: d.asset.coin,
            mark_price: d.asset.mark_price,
            day_volume_usdc: d.asset.day_volume_usdc,
            funding_rate_hourly: d.asset.funding_rate_hourly,
            annualized_vol: d.annualized_vol,
            market_beta: d.market_beta,
            s1_mom_score: d.s1_mom_score,
            s1_carry_score: d.s1_carry_score,
            s2_trend_alignment: d.s2_trend_alignment,
            s2_vol_surge_ratio: d.s2_vol_surge_ratio,
            s3_funding_zscore: d.s3_funding_zscore,
            s3_flush_atr_mult: d.s3_flush_atr_mult,
            w_s1_carry_mom: w_s1_scaled,
            w_s2_trend_breakout: w_s2_scaled,
            w_s3_event_reversion: w_s3_scaled,
            raw_combined_weight: d.raw_combined_weight,
            target_weight,
            current_weight: d.current_weight,
            delta_weight,
            event_trigger: d.event_trigger,
            rebalance_action,
        });
    }

    results.sort_by(|a, b| {
        b.target_weight
            .abs()
            .total_cmp(&a.target_weight.abs())
            .then_with(|| b.day_volume_usdc.total_cmp(&a.day_volume_usdc))
    });

    results
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_asset(id: i64, vol: f64) -> ExchangeAsset {
        ExchangeAsset {
            id,
            symbol: format!("A{id}-USDC"),
            coin: format!("A{id}"),
            asset_index: id as u32,
            sz_decimals: 2,
            tick_size: 0.01,
            lot_step_size: 0.01,
            max_leverage: 20.0,
            mark_price: 100.0,
            mid_price: 100.0,
            oracle_price: 100.0,
            funding_rate_hourly: 0.0,
            day_volume_usdc: vol,
            open_interest_usdc: vol * 0.4,
            prev_day_price: 100.0,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn test_flip_hysteresis_closes_small_opposite_targets() {
        let min_delta = 0.025;
        // Opposite sign below 1.5 * min_delta (0.0375) must CLOSE rather than FLIP
        assert_eq!(
            classify_rebalance_action(0.15, -0.03, -0.03, false, min_delta),
            ACTION_CLOSE
        );
        assert_eq!(
            classify_rebalance_action(-0.10, 0.02, 0.02, false, min_delta),
            ACTION_CLOSE
        );
        // Opposite sign >= 1.5 * min_delta flips cleanly
        assert_eq!(
            classify_rebalance_action(0.15, -0.05, -0.05, false, min_delta),
            ACTION_FLIP
        );
    }

    #[test]
    fn test_top_12_cap_removes_s1_s3_exemption_and_scales_sleeve_weights() {
        let cfg = AllocatorConfig {
            max_gross_leverage_x: 1.50,
            max_single_asset_weight: 0.30,
            ..AllocatorConfig::default()
        };
        let mut assets = Vec::new();
        let mut s1 = HashMap::new();
        let mut s2 = HashMap::new();
        let mut s3 = HashMap::new();

        // 20 flat assets ALL meeting old exemption (w_s1 > 0 && w_s3 > 0 && s3_flush_atr_mult < 0)
        // and exceeding gross leverage so gross_scale < 1.0 applies
        for i in 1..=20i64 {
            let a = test_asset(i, 10_000_000.0 - (i as f64) * 100_000.0);
            assets.push(a.clone());
            s1.insert(
                i,
                CarryMomentumMetrics {
                    asset_id: i,
                    symbol: a.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: 0.4,
                    s1_carry_score: 0.1,
                    w_s1_carry_mom: 0.08,
                    passes_quality: true,
                },
            );
            s2.insert(
                i,
                TrendBreakoutMetrics {
                    asset_id: i,
                    symbol: a.symbol.clone(),
                    s2_trend_alignment: 1,
                    s2_vol_surge_ratio: 1.2,
                    w_s2_trend_breakout: 0.04,
                    event_trigger: None,
                    passes_quality: true,
                },
            );
            s3.insert(
                i,
                EventReversionMetrics {
                    asset_id: i,
                    symbol: a.symbol.clone(),
                    s3_funding_zscore: -0.5,
                    s3_flush_atr_mult: -1.5,
                    w_s3_event_reversion: 0.05,
                    event_trigger: None,
                    passes_quality: true,
                },
            );
        }

        let signals =
            allocate_multi_sleeve_weights(&assets, &s1, &s2, &s3, &HashMap::new(), &[], &cfg);
        let non_zero: Vec<&SleeveSignalInput> = signals
            .iter()
            .filter(|s| s.target_weight.abs() > 1e-6)
            .collect();
        assert_eq!(non_zero.len(), 12, "Top-12 cap must reject S1+S3 exemption");

        let lev = cfg.effective_leverage_multiplier();
        for s in &signals {
            let sleeve_sum =
                (s.w_s1_carry_mom + s.w_s2_trend_breakout + s.w_s3_event_reversion) * lev;
            if s.target_weight.abs() <= 1e-6 {
                assert_eq!(s.w_s1_carry_mom, 0.0);
                assert_eq!(s.w_s2_trend_breakout, 0.0);
                assert_eq!(s.w_s3_event_reversion, 0.0);
            } else {
                assert!(
                    (sleeve_sum - s.target_weight).abs() < 2e-3,
                    "Scaled sleeve weights ({sleeve_sum}) must match target_weight ({})",
                    s.target_weight
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_single_alloc(
        asset: ExchangeAsset,
        cur_w: f64,
        cooldowns: &[CooldownAssetView],
        s1_mom: f64,
        s1_carry: f64,
        w_s1: f64,
        s2_align: i32,
        w_s2: f64,
        s3_fund_z: f64,
        s3_flush_atr: f64,
        w_s3: f64,
    ) -> SleeveSignalInput {
        let cfg = AllocatorConfig::default();
        let mut s1 = HashMap::new();
        s1.insert(
            asset.id,
            CarryMomentumMetrics {
                asset_id: asset.id,
                symbol: asset.symbol.clone(),
                annualized_vol: 0.50,
                market_beta: 1.0,
                s1_mom_score: s1_mom,
                s1_carry_score: s1_carry,
                w_s1_carry_mom: w_s1,
                passes_quality: true,
            },
        );
        let mut s2 = HashMap::new();
        s2.insert(
            asset.id,
            TrendBreakoutMetrics {
                asset_id: asset.id,
                symbol: asset.symbol.clone(),
                s2_trend_alignment: s2_align,
                s2_vol_surge_ratio: 1.1,
                w_s2_trend_breakout: w_s2,
                event_trigger: None,
                passes_quality: true,
            },
        );
        let mut s3 = HashMap::new();
        s3.insert(
            asset.id,
            EventReversionMetrics {
                asset_id: asset.id,
                symbol: asset.symbol.clone(),
                s3_funding_zscore: s3_fund_z,
                s3_flush_atr_mult: s3_flush_atr,
                w_s3_event_reversion: w_s3,
                event_trigger: None,
                passes_quality: true,
            },
        );
        let mut cur = HashMap::new();
        if cur_w.abs() > 0.0 {
            cur.insert(asset.id, cur_w);
        }
        allocate_multi_sleeve_weights(&[asset], &s1, &s2, &s3, &cur, cooldowns, &cfg)
            .into_iter()
            .next()
            .unwrap()
    }

    #[test]
    fn test_held_long_hysteresis_blocks_noise_close_but_preserves_exits_and_flips() {
        let a = test_asset(1, 10_000_000.0);

        // 1. Sub-threshold S1 momentum flicker (w_s1 snapped to 0.0) -> HOLD instead of CLOSE
        let hold_s1 =
            run_single_alloc(a.clone(), 0.12, &[], 0.03, 0.05, 0.0, 0, 0.0, 0.0, 0.0, 0.0);
        assert_eq!(hold_s1.rebalance_action, ACTION_HOLD);
        assert!((hold_s1.target_weight - 0.12).abs() < 1e-6);

        // 2. Event-only S2 breakout trigger lost (w_s2 = 0.0) while s2_trend_alignment == +1 -> HOLD
        let mut ev_only = a.clone();
        ev_only.is_core_eligible = false;
        let hold_s2 = run_single_alloc(ev_only, 0.10, &[], 0.0, 0.0, 0.0, 1, 0.0, 0.0, 0.0, 0.0);
        assert_eq!(hold_s2.rebalance_action, ACTION_HOLD);
        assert!((hold_s2.target_weight - 0.10).abs() < 1e-6);

        // 3. S3 flush recovery flicker (w_s3 snapped to 0.0, flush still -1.2 ATR) -> HOLD
        let hold_s3 = run_single_alloc(a.clone(), 0.12, &[], 0.0, 0.0, 0.0, 0, 0.0, 0.0, -1.2, 0.0);
        assert_eq!(hold_s3.rebalance_action, ACTION_HOLD);

        // 4. Completely neutral signal (including baseline 0.0-funding carry 0.0582) -> CLOSE
        let close_flat = run_single_alloc(
            a.clone(),
            0.12,
            &[],
            0.0,
            0.0582,
            0.0,
            0,
            0.0,
            0.0,
            0.0,
            0.0,
        );
        assert_eq!(close_flat.rebalance_action, ACTION_CLOSE);
        assert_eq!(close_flat.target_weight, 0.0);

        // 5. Clear bearish shift -> CLOSE (small negative) or FLIP (strong negative)
        let close_bear = run_single_alloc(
            a.clone(),
            0.12,
            &[],
            -0.12,
            0.0,
            -0.015,
            -1,
            0.0,
            0.0,
            0.0,
            0.0,
        );
        assert_eq!(close_bear.rebalance_action, ACTION_CLOSE);

        let flip_bear = run_single_alloc(
            a.clone(),
            0.12,
            &[],
            -0.40,
            -0.20,
            -0.06,
            -1,
            -0.04,
            0.0,
            0.0,
            0.0,
        );
        assert_eq!(flip_bear.rebalance_action, ACTION_FLIP);
        assert!(flip_bear.target_weight < 0.0);

        // 6. Ineligible asset must CLOSE even if metrics look positive
        let mut dead = a;
        dead.is_core_eligible = false;
        dead.is_event_eligible = false;
        let close_inelig = run_single_alloc(dead, 0.12, &[], 0.5, 0.2, 0.0, 1, 0.0, 0.0, 0.0, 0.0);
        assert_eq!(close_inelig.rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_held_short_hysteresis_and_downward_flush_conflict_and_cooldown() {
        let a = test_asset(2, 10_000_000.0);

        // 1. Short paused at range bottom (s1=0, s2=0, w_s1=0, w_s2=0, w_s3=0, -2.0 < flush < -0.1) -> HOLD
        let hold_rb = run_single_alloc(
            a.clone(),
            -0.12,
            &[],
            0.0,
            0.0,
            0.0,
            0,
            0.0,
            0.0,
            -1.25,
            0.0,
        );
        assert_eq!(hold_rb.rebalance_action, ACTION_HOLD);
        assert!((hold_rb.target_weight + 0.12).abs() < 1e-6);

        // 2. Downward flush conflict (w_s3 > 0 at negative flush) must CLOSE (or FLIP if strong)
        let close_flush = run_single_alloc(
            a.clone(),
            -0.12,
            &[],
            0.0,
            0.0,
            0.0,
            0,
            0.0,
            -1.2,
            -2.1,
            0.015,
        );
        assert_eq!(close_flush.rebalance_action, ACTION_CLOSE);

        let flip_flush = run_single_alloc(
            a.clone(),
            -0.12,
            &[],
            0.0,
            0.0,
            0.0,
            0,
            0.0,
            -2.0,
            -2.6,
            0.05,
        );
        assert_eq!(flip_flush.rebalance_action, ACTION_FLIP);
        assert!(flip_flush.target_weight > 0.0);

        // 3. Extreme crash flush conflict (s3_flush_atr_mult <= -3.5) must CLOSE held short
        let close_extreme = run_single_alloc(
            a.clone(),
            -0.12,
            &[],
            -0.3,
            0.0,
            -0.05,
            -1,
            -0.04,
            0.0,
            -3.6,
            0.0,
        );
        assert_eq!(close_extreme.rebalance_action, ACTION_CLOSE);
        assert_eq!(close_extreme.target_weight, 0.0);

        // 4. Cooldown invariance on held short:
        let cd = CooldownAssetView {
            cooldown_id: 1,
            asset_id: a.id,
            symbol: a.symbol.clone(),
            coin: a.coin.clone(),
            cooldown_type: "STOP_OUT".to_string(),
            reason: "test".to_string(),
            triggered_at_ms: 1_700_000_000_000,
            expires_at_ms: 1_700_001_800_000,
            remaining_seconds: 1800,
            updated_at_ms: 1_700_000_000_000,
        };
        // Mild noise holds cleanly under cooldown
        let cd_hold = run_single_alloc(
            a.clone(),
            -0.12,
            std::slice::from_ref(&cd),
            0.0,
            0.0,
            0.0,
            0,
            0.0,
            0.0,
            -1.25,
            0.0,
        );
        assert_eq!(cd_hold.rebalance_action, ACTION_HOLD);
        // Attempt to increase short under cooldown stays ACTION_COOLDOWN_BLOCKED
        let cd_inc = run_single_alloc(
            a.clone(),
            -0.12,
            std::slice::from_ref(&cd),
            -0.5,
            -0.2,
            -0.10,
            -1,
            -0.05,
            0.0,
            0.0,
            0.0,
        );
        assert_eq!(cd_inc.rebalance_action, ACTION_COOLDOWN_BLOCKED);
        // Downward flush under cooldown closes instead of flipping
        let cd_close = run_single_alloc(a, -0.12, &[cd], 0.0, 0.0, 0.0, 0, 0.0, -2.0, -2.6, 0.05);
        assert_eq!(cd_close.rebalance_action, ACTION_CLOSE);
        assert_eq!(cd_close.target_weight, 0.0);
    }

    #[test]
    fn test_hysteresis_does_not_trap_held_dead_or_illiquid_coins() {
        let cfg = AllocatorConfig::default();

        // 1. Held LONG still marked core-eligible in DB, but failed bar-liveness quality across sleeves
        //    even with stale supportive momentum/trend/flush scores -> must CLOSE (never trapped!)
        let dead_live_flag = test_asset(10, 8_000.0);
        let mut s1 = HashMap::new();
        s1.insert(
            10,
            CarryMomentumMetrics {
                asset_id: 10,
                symbol: dead_live_flag.symbol.clone(),
                annualized_vol: 0.25,
                market_beta: 1.0,
                s1_mom_score: 0.45,
                s1_carry_score: 0.20,
                w_s1_carry_mom: 0.0,
                passes_quality: false,
            },
        );
        let mut s2 = HashMap::new();
        s2.insert(
            10,
            TrendBreakoutMetrics {
                asset_id: 10,
                symbol: dead_live_flag.symbol.clone(),
                s2_trend_alignment: 1,
                s2_vol_surge_ratio: 1.0,
                w_s2_trend_breakout: 0.0,
                event_trigger: None,
                passes_quality: false,
            },
        );
        let mut s3 = HashMap::new();
        s3.insert(
            10,
            EventReversionMetrics {
                asset_id: 10,
                symbol: dead_live_flag.symbol.clone(),
                s3_funding_zscore: -1.5,
                s3_flush_atr_mult: -1.2,
                w_s3_event_reversion: 0.0,
                event_trigger: None,
                passes_quality: false,
            },
        );
        let mut cur_long = HashMap::new();
        cur_long.insert(10, 0.12);
        let out_long = allocate_multi_sleeve_weights(
            std::slice::from_ref(&dead_live_flag),
            &s1,
            &s2,
            &s3,
            &cur_long,
            &[],
            &cfg,
        );
        assert_eq!(out_long[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(out_long[0].target_weight, 0.0);

        // Same for held SHORT on a dead quality-failing book
        let mut cur_short = HashMap::new();
        cur_short.insert(10, -0.12);
        let out_short =
            allocate_multi_sleeve_weights(&[dead_live_flag], &s1, &s2, &s3, &cur_short, &[], &cfg);
        assert_eq!(out_short[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(out_short[0].target_weight, 0.0);

        // 2. Held coin with coarse tick (> 15 bps) -> must CLOSE
        let mut coarse = test_asset(11, 500_000.0);
        coarse.mark_price = 0.003;
        coarse.tick_size = 0.00001; // 33.3 bps
        let close_coarse =
            run_single_alloc(coarse, 0.10, &[], 0.30, 0.10, 0.0, 1, 0.0, 0.0, 0.0, 0.0);
        assert_eq!(close_coarse.rebalance_action, ACTION_CLOSE);
        assert_eq!(close_coarse.target_weight, 0.0);

        // 3. Ghost volume (< $2,500) with zero sleeve weights -> must CLOSE
        let ghost = test_asset(12, 79.0);
        let close_ghost =
            run_single_alloc(ghost, 0.10, &[], 0.03, 0.05, 0.0, 0, 0.0, 0.0, -1.2, 0.0);
        assert_eq!(close_ghost.rebalance_action, ACTION_CLOSE);
        assert_eq!(close_ghost.target_weight, 0.0);
    }

    #[test]
    fn test_r14_l24_flat_asset_in_cooldown_always_cooldown_blocked() {
        let min_delta = 0.025;
        // Flat asset in cooldown MUST always return ACTION_COOLDOWN_BLOCKED regardless of desired weight
        assert_eq!(
            classify_rebalance_action(0.0, 0.0, 0.15, true, min_delta),
            ACTION_COOLDOWN_BLOCKED
        );
        assert_eq!(
            classify_rebalance_action(0.0, 0.0, 0.0, true, min_delta),
            ACTION_COOLDOWN_BLOCKED
        );
        assert_eq!(
            classify_rebalance_action(0.0, 0.0, 0.005, true, min_delta),
            ACTION_COOLDOWN_BLOCKED
        );
        assert_eq!(
            classify_rebalance_action(0.0, 0.0, -0.01, true, min_delta),
            ACTION_COOLDOWN_BLOCKED
        );

        let a = test_asset(42, 10_000_000.0);
        let cd = CooldownAssetView {
            cooldown_id: 99,
            asset_id: a.id,
            symbol: a.symbol.clone(),
            coin: a.coin.clone(),
            cooldown_type: "STOP_OUT".to_string(),
            reason: "stop".to_string(),
            triggered_at_ms: 1_700_000_000_000,
            expires_at_ms: 1_700_001_800_000,
            remaining_seconds: 1800,
            updated_at_ms: 1_700_000_000_000,
        };
        let flat_zero_alpha = run_single_alloc(a, 0.0, &[cd], 0.0, 0.0, 0.0, 0, 0.0, 0.0, 0.0, 0.0);
        assert_eq!(flat_zero_alpha.rebalance_action, ACTION_COOLDOWN_BLOCKED);
        assert_eq!(flat_zero_alpha.target_weight, 0.0);
    }

    #[test]
    fn test_asymmetric_loser_invalidation_vs_winner_protection() {
        let a = test_asset(7, 10_000_000.0);
        let cfg = AllocatorConfig::default();

        let mut s1 = HashMap::new();
        let mut s2 = HashMap::new();
        let mut s3 = HashMap::new();

        // Mild cooling: s1_mom = -0.05 (not past -0.08 or -0.12), s1_carry = 0.15 (positive composite > 0.025),
        // s2 = 0, raw w_s1 = 0.0 (below threshold), w_s2 = 0.0, w_s3 = 0.0
        s1.insert(
            a.id,
            CarryMomentumMetrics {
                asset_id: a.id,
                symbol: a.symbol.clone(),
                annualized_vol: 0.50,
                market_beta: 1.0,
                s1_mom_score: -0.05,
                s1_carry_score: 0.25,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        );
        s2.insert(
            a.id,
            TrendBreakoutMetrics {
                asset_id: a.id,
                symbol: a.symbol.clone(),
                s2_trend_alignment: 0,
                s2_vol_surge_ratio: 1.0,
                w_s2_trend_breakout: 0.0,
                event_trigger: None,
                passes_quality: true,
            },
        );
        s3.insert(
            a.id,
            EventReversionMetrics {
                asset_id: a.id,
                symbol: a.symbol.clone(),
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s3_event_reversion: 0.0,
                event_trigger: None,
                passes_quality: true,
            },
        );

        // 1. Underwater loser (-0.5% <= -0.3%) with s2=0 & s1_mom=-0.05 -> bypasses hold hysteresis and CLOSES!
        let mut loser_ctx = HashMap::new();
        loser_ctx.insert(
            a.id,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: -0.005,
                ..Default::default()
            },
        );
        let loser_out = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&a),
            &s1,
            &s2,
            &s3,
            &loser_ctx,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(loser_out[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(loser_out[0].target_weight, 0.0);

        // 2. Winner (+1.2% >= +0.5%) with mild cooling (s1_mom = -0.09, s2 = 0, w_s3 = 0) -> HOLDS for Chandelier/TP!
        s1.get_mut(&a.id).unwrap().s1_mom_score = -0.09;
        let mut winner_ctx = HashMap::new();
        winner_ctx.insert(
            a.id,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: 0.012,
                ..Default::default()
            },
        );
        let winner_hold = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&a),
            &s1,
            &s2,
            &s3,
            &winner_ctx,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(winner_hold[0].rebalance_action, ACTION_HOLD);
        assert!((winner_hold[0].target_weight - 0.12).abs() < 1e-6);

        // 3. Winner with strong reversal (s1_mom <= -0.12) -> CLOSES!
        s1.get_mut(&a.id).unwrap().s1_mom_score = -0.13;
        let winner_exit = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&a),
            &s1,
            &s2,
            &s3,
            &winner_ctx,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(winner_exit[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(winner_exit[0].target_weight, 0.0);

        // 4. Held SHORT loser (-0.5%) with mild positive momentum (s1_mom = +0.05) -> CLOSES!
        let mut short_loser_ctx = HashMap::new();
        short_loser_ctx.insert(
            a.id,
            HeldPositionContext {
                current_weight: -0.12,
                unrealized_pnl_pct: -0.005,
                ..Default::default()
            },
        );
        s1.get_mut(&a.id).unwrap().s1_mom_score = 0.05;
        s1.get_mut(&a.id).unwrap().s1_carry_score = -0.25;
        let short_loser_out = allocate_multi_sleeve_weights_with_context(
            &[a],
            &s1,
            &s2,
            &s3,
            &short_loser_ctx,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(short_loser_out[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(short_loser_out[0].target_weight, 0.0);
    }

    #[test]
    fn test_r14_m8_allocator_zero_nan_tick_fails_closed() {
        for bad_tick in [0.0, -0.01, f64::NAN, f64::INFINITY] {
            let mut a = test_asset(55, 10_000_000.0);
            a.tick_size = bad_tick;
            // Held long with positive sleeve weights MUST close instead of holding when tick_size is corrupt
            let out = run_single_alloc(a, 0.12, &[], 0.50, 0.20, 0.08, 1, 0.05, 0.0, 0.0, 0.0);
            assert_eq!(out.w_s1_carry_mom, 0.0);
            assert_eq!(out.w_s2_trend_breakout, 0.0);
            assert_eq!(out.target_weight, 0.0);
            assert_eq!(out.rebalance_action, ACTION_CLOSE);
        }
    }

    #[test]
    fn test_regime_gate_defense_in_depth_blocks_counter_entries_never_closes() {
        let cfg = AllocatorConfig::default();
        let a = test_asset(88, 10_000_000.0);
        let bull_gate = RegimeGateState {
            breadth_bull: 0.80,
            eligible_coin_count: 10,
            regime_label: "BULL_EXPANSION".to_string(),
            block_new_shorts: true,
            block_new_longs: false,
            ..RegimeGateState::default()
        };

        let mut s1 = HashMap::new();
        s1.insert(
            a.id,
            CarryMomentumMetrics {
                asset_id: a.id,
                symbol: a.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: -0.5,
                s1_carry_score: -0.2,
                w_s1_carry_mom: -0.06,
                passes_quality: true,
            },
        );
        let s2 = HashMap::new();
        let s3 = HashMap::new();

        // 1. Flat asset wanting SHORT under block_new_shorts -> ACTION_REGIME_BLOCKED, weight 0.0
        let blocked_flat = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&a),
            &s1,
            &s2,
            &s3,
            &HashMap::new(),
            &[],
            &bull_gate,
            &cfg,
        );
        assert_eq!(blocked_flat[0].rebalance_action, ACTION_REGIME_BLOCKED);
        assert_eq!(blocked_flat[0].target_weight, 0.0);

        // 2. Held SHORT increasing under block_new_shorts -> ACTION_REGIME_BLOCKED (stays at -0.03)
        let mut held_short = HashMap::new();
        held_short.insert(
            a.id,
            HeldPositionContext {
                current_weight: -0.03,
                unrealized_pnl_pct: 0.0,
                ..Default::default()
            },
        );
        let blocked_inc = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&a),
            &s1,
            &s2,
            &s3,
            &held_short,
            &[],
            &bull_gate,
            &cfg,
        );
        assert_eq!(blocked_inc[0].rebalance_action, ACTION_REGIME_BLOCKED);
        assert!((blocked_inc[0].target_weight + 0.03).abs() < 1e-6);

        // 3. Held SHORT wanting to CLOSE (signal flipped neutral) under block_new_shorts -> ACTION_CLOSE (never blocked!)
        s1.get_mut(&a.id).unwrap().s1_mom_score = 0.0;
        s1.get_mut(&a.id).unwrap().s1_carry_score = 0.0;
        s1.get_mut(&a.id).unwrap().w_s1_carry_mom = 0.0;
        let close_short = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&a),
            &s1,
            &s2,
            &s3,
            &held_short,
            &[],
            &bull_gate,
            &cfg,
        );
        assert_eq!(close_short[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(close_short[0].target_weight, 0.0);

        // 4. Held LONG flipping toward SHORT under block_new_shorts -> ACTION_CLOSE (not ACTION_FLIP!)
        s1.get_mut(&a.id).unwrap().s1_mom_score = -0.5;
        s1.get_mut(&a.id).unwrap().w_s1_carry_mom = -0.06;
        let mut held_long = HashMap::new();
        held_long.insert(
            a.id,
            HeldPositionContext {
                current_weight: 0.10,
                unrealized_pnl_pct: 0.0,
                ..Default::default()
            },
        );
        let flip_to_close = allocate_multi_sleeve_weights_with_context(
            &[a],
            &s1,
            &s2,
            &s3,
            &held_long,
            &[],
            &bull_gate,
            &cfg,
        );
        assert_eq!(flip_to_close[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(flip_to_close[0].target_weight, 0.0);
    }

    #[test]
    fn test_leak_l4_eff_min_delta_and_tier_max_single_weight_defaults() {
        use aegis_core::ConfigMap;

        // 1. Default and tier-scaled max_single_asset_weight fallbacks
        assert!((AllocatorConfig::default().max_single_asset_weight - 0.15).abs() < 1e-9);
        for (tier_str, expected_max) in [
            ("conservative", 0.15),
            ("standard", 0.15),
            ("aggressive", 0.20),
            ("extreme", 0.25),
        ] {
            let mut cm = ConfigMap::new();
            cm.insert("risk_tier", tier_str);
            let cfg = AllocatorConfig::from_config_map(&cm);
            assert!(
                (cfg.max_single_asset_weight - expected_max).abs() < 1e-9,
                "tier={tier_str}: expected {expected_max}, got {}",
                cfg.max_single_asset_weight
            );
        }
        let mut explicit_cm = ConfigMap::new();
        explicit_cm.insert("risk_tier", "extreme");
        explicit_cm.insert("max_single_asset_weight", "0.01");
        assert!(
            (AllocatorConfig::from_config_map(&explicit_cm).max_single_asset_weight - 0.01).abs()
                < 1e-9
        );

        // 2. Standard (1.00x): eff_min_delta = 0.025 * 1.00 = 0.025 -> 0.015 is HOLD, 0.030 is OPEN_LONG
        let a = test_asset(1, 10_000_000.0);
        let mut s1 = HashMap::new();
        s1.insert(
            a.id,
            CarryMomentumMetrics {
                asset_id: a.id,
                symbol: a.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.3,
                s1_carry_score: 0.1,
                w_s1_carry_mom: 0.015,
                passes_quality: true,
            },
        );
        let std_cfg = AllocatorConfig::default();
        let std_small = allocate_multi_sleeve_weights(
            std::slice::from_ref(&a),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &std_cfg,
        );
        assert_eq!(std_small[0].rebalance_action, ACTION_HOLD);

        s1.get_mut(&a.id).unwrap().w_s1_carry_mom = 0.030;
        let std_open = allocate_multi_sleeve_weights(
            std::slice::from_ref(&a),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &std_cfg,
        );
        assert_eq!(std_open[0].rebalance_action, ACTION_OPEN_LONG);

        // Extreme (1.85x): eff_min_delta = 0.025 * 1.85 = 0.04625 -> 0.015 unlevered (0.0278 levered) is HOLD, not OPEN
        let ext_cfg = AllocatorConfig {
            risk_tier: RiskTier::Extreme,
            max_single_asset_weight: 0.25,
            ..AllocatorConfig::default()
        };
        s1.get_mut(&a.id).unwrap().w_s1_carry_mom = 0.015;
        let ext_small = allocate_multi_sleeve_weights(
            std::slice::from_ref(&a),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &ext_cfg,
        );
        assert_eq!(ext_small[0].rebalance_action, ACTION_HOLD);

        // 0.030 unlevered (0.0555 >= 0.04625) opens cleanly
        s1.get_mut(&a.id).unwrap().w_s1_carry_mom = 0.030;
        let ext_open = allocate_multi_sleeve_weights(
            std::slice::from_ref(&a),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &ext_cfg,
        );
        assert_eq!(ext_open[0].rebalance_action, ACTION_OPEN_LONG);

        // 3. Conservative (0.65x): eff_min_delta = 0.025 * 0.65 = 0.01625 -> 0.035 unlevered (0.0228 levered) opens cleanly!
        let cons_cfg = AllocatorConfig {
            risk_tier: RiskTier::Conservative,
            ..AllocatorConfig::default()
        };
        s1.get_mut(&a.id).unwrap().w_s1_carry_mom = 0.035;
        let cons_open = allocate_multi_sleeve_weights(
            &[a],
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &cons_cfg,
        );
        assert_eq!(cons_open[0].rebalance_action, ACTION_OPEN_LONG);
        assert!((cons_open[0].target_weight - 0.0228).abs() < 1e-4);
    }

    #[test]
    fn test_p1_1_prune_cap_scales_with_mp_excludes_closing_and_tiebreaks_pre_clamp() {
        let cfg = AllocatorConfig {
            max_open_positions: 10, // prune_cap = 10 + 6 = 16
            max_single_asset_weight: 0.25,
            max_gross_leverage_x: 4.50,
            ..AllocatorConfig::default()
        };
        let mut assets = Vec::new();
        let mut s1 = HashMap::new();
        let mut held = HashMap::new();

        // 6 held active (ids 1..=6), 4 held closing (ids 7..=10, zero sleeve signal),
        // and 11 flat challengers (ids 11..=21). Total 21 assets; 17 non-zero candidates > 16 cap!
        for i in 1..=21i64 {
            let vol = if i == 11 {
                1_000_000.0 // lower volume challenger, high pre-clamp weight
            } else if i == 12 {
                50_000_000.0 // higher volume challenger, lower pre-clamp weight
            } else {
                (i as f64) * 1_000_000.0
            };
            let a = test_asset(i, vol);
            assets.push(a.clone());

            let w_s1 = if (1..=6).contains(&i) {
                0.12
            } else if (7..=10).contains(&i) {
                0.0 // closing!
            } else if i == 11 {
                0.40 // clamped 0.25, pre_clamp 0.74
            } else if i == 12 {
                0.16 // clamped 0.25, pre_clamp 0.296
            } else {
                0.30 // clamped 0.25, pre_clamp 0.555
            };
            s1.insert(
                i,
                CarryMomentumMetrics {
                    asset_id: i,
                    symbol: a.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: if w_s1 > 0.0 { 0.5 } else { 0.0 },
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: w_s1,
                    passes_quality: true,
                },
            );
            if i <= 10 {
                held.insert(
                    i,
                    HeldPositionContext {
                        current_weight: 0.12,
                        unrealized_pnl_pct: 0.0,
                        ..Default::default()
                    },
                );
            }
        }

        let signals = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        let non_zero: Vec<i64> = signals
            .iter()
            .filter(|s| s.target_weight.abs() > 1e-6)
            .map(|s| s.asset_id)
            .collect();
        assert_eq!(non_zero.len(), 16, "mp10 must keep 16 active positions");

        // All 4 closing positions emit ACTION_CLOSE without consuming any of the 16 candidate slots
        for id in 7..=10i64 {
            let sig = signals.iter().find(|s| s.asset_id == id).unwrap();
            assert_eq!(sig.rebalance_action, ACTION_CLOSE);
            assert_eq!(sig.target_weight, 0.0);
        }

        // Asset 11 (pre-clamp 0.74, lower vol) must beat Asset 12 (pre-clamp 0.296, higher vol) for the last slot
        assert!(
            non_zero.contains(&11),
            "Higher pre-clamp weight asset 11 must win slot"
        );
        assert!(
            !non_zero.contains(&12),
            "Lower pre-clamp weight asset 12 must be pruned"
        );
    }

    #[test]
    fn test_n1_regime_throttle_and_non_loser_winner_protection() {
        use crate::breadth::{compute_regime_gate_state, RegimeGateConfig};

        let cfg = AllocatorConfig {
            enable_regime_budget_multipliers: true,
            chop_long_weight_mult: 0.50,
            chop_short_weight_mult: 0.65,
            neutral_long_weight_mult: 0.65,
            ..AllocatorConfig::default()
        };
        let chop_gate = compute_regime_gate_state(0.40, 10, 0.0, 0, &cfg.regime_gate_config());
        assert_eq!(chop_gate.long_weight_mult, 0.50);
        assert_eq!(chop_gate.short_weight_mult, 0.65);

        let a_flat_long = test_asset(1, 10_000_000.0);
        let a_flat_short = test_asset(2, 10_000_000.0);
        let a_winner_long = test_asset(3, 10_000_000.0);
        let a_loser_long = test_asset(4, 10_000_000.0);
        let assets = vec![
            a_flat_long.clone(),
            a_flat_short.clone(),
            a_winner_long.clone(),
            a_loser_long.clone(),
        ];

        let mut s1 = HashMap::new();
        for (id, w) in [(1, 0.10), (2, -0.10), (3, 0.14), (4, 0.14)] {
            s1.insert(
                id,
                CarryMomentumMetrics {
                    asset_id: id,
                    symbol: format!("A{id}-USDC"),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: if w > 0.0 { 0.5 } else { -0.5 },
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: w,
                    passes_quality: true,
                },
            );
        }
        let mut held = HashMap::new();
        held.insert(
            3,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: 0.015, // winner: unthrottled = 0.14, throttled = 0.07 < 0.12 -> HOLD at ~0.12!
                ..Default::default()
            },
        );
        held.insert(
            4,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: -0.010, // loser: throttled down to 0.07 -> ACTION_REDUCE!
                ..Default::default()
            },
        );

        let mut s2 = HashMap::new();
        for (id, align) in [(1, 1), (2, -1)] {
            s2.insert(
                id,
                TrendBreakoutMetrics {
                    asset_id: id,
                    symbol: format!("A{id}-USDC"),
                    s2_trend_alignment: align,
                    s2_vol_surge_ratio: 1.0,
                    w_s2_trend_breakout: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                },
            );
        }

        let out = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &chop_gate,
            &cfg,
        );
        let s_long = out.iter().find(|s| s.asset_id == 1).unwrap();
        assert!((s_long.target_weight - 0.05).abs() < 1e-4);
        assert!((s_long.w_s1_carry_mom * 1.00 - s_long.target_weight).abs() < 1e-3);

        let s_short = out.iter().find(|s| s.asset_id == 2).unwrap();
        assert!((s_short.target_weight + 0.065).abs() < 2e-4);

        let s_win = out.iter().find(|s| s.asset_id == 3).unwrap();
        assert_eq!(s_win.rebalance_action, ACTION_HOLD);
        assert!((s_win.target_weight - 0.12).abs() < 5e-4);

        let s_lose = out.iter().find(|s| s.asset_id == 4).unwrap();
        assert_eq!(s_lose.rebalance_action, ACTION_REDUCE);
        assert!((s_lose.target_weight - 0.07).abs() < 1e-4);
        let _ = RegimeGateConfig::default();
    }

    #[test]
    fn test_n3_suppress_direct_flips_converts_flip_to_close() {
        let a = test_asset(1, 10_000_000.0);
        let mut s1 = HashMap::new();
        s1.insert(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: a.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: -0.6,
                s1_carry_score: -0.2,
                w_s1_carry_mom: -0.10,
                passes_quality: true,
            },
        );
        let mut held = HashMap::new();
        held.insert(
            1,
            HeldPositionContext {
                current_weight: 0.15,
                unrealized_pnl_pct: 0.0,
                ..Default::default()
            },
        );

        let off_cfg = AllocatorConfig {
            suppress_direct_flips: false,
            ..AllocatorConfig::default()
        };
        let flip_out = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&a),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held,
            &[],
            &RegimeGateState::default(),
            &off_cfg,
        );
        assert_eq!(flip_out[0].rebalance_action, ACTION_FLIP);

        let on_cfg = AllocatorConfig {
            suppress_direct_flips: true,
            ..AllocatorConfig::default()
        };
        let close_out = allocate_multi_sleeve_weights_with_context(
            &[a],
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held,
            &[],
            &RegimeGateState::default(),
            &on_cfg,
        );
        assert_eq!(close_out[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(close_out[0].target_weight, 0.0);
        assert_eq!(close_out[0].w_s1_carry_mom, 0.0);
    }

    #[test]
    fn test_n5_net_exposure_cap_two_sided_and_one_sided_bull_expansion() {
        let mut assets = Vec::new();
        let mut s1 = HashMap::new();
        // 8 long assets at w_s1 = 0.10 (levered at Standard 1.00x = 0.10 each => L = 0.80) + 2 short assets (S = 0.20)
        for i in 1..=10i64 {
            let a = test_asset(i, 10_000_000.0);
            assets.push(a.clone());
            let is_long = i <= 8;
            s1.insert(
                i,
                CarryMomentumMetrics {
                    asset_id: i,
                    symbol: a.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: if is_long { 0.5 } else { -0.5 },
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: if is_long { 0.10 } else { -0.10 },
                    passes_quality: true,
                },
            );
        }

        let cfg = AllocatorConfig {
            max_net_exposure_ratio_of_gross: 0.50,
            ..AllocatorConfig::default()
        };
        let out = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        let l_sum: f64 = out
            .iter()
            .filter(|s| s.target_weight > 0.0)
            .map(|s| s.target_weight)
            .sum();
        let s_sum: f64 = out
            .iter()
            .filter(|s| s.target_weight < 0.0)
            .map(|s| s.target_weight.abs())
            .sum();
        // G_0 = 0.80 + 0.20 = 1.00, cap = 0.50 * 1.00 = 0.50, S = 0.20 -> L' = 0.50 + 0.20 = 0.70
        assert!((s_sum - 0.20).abs() < 1e-3);
        assert!((l_sum - 0.70).abs() < 2e-3);
        assert!((l_sum - s_sum) <= 0.50 * 1.00 + 2e-3);

        // One-sided BULL_EXPANSION (S = 0.0): must NOT collapse portfolio to zero!
        let bull_assets = assets[..8].to_vec();
        let bull_gate = RegimeGateState {
            breadth_bull: 0.85,
            eligible_coin_count: 8,
            regime_label: "BULL_EXPANSION".to_string(),
            block_new_shorts: true,
            block_new_longs: false,
            ..RegimeGateState::default()
        };
        let cfg_bull = AllocatorConfig {
            max_net_exposure_ratio_of_gross: 0.60,
            ..AllocatorConfig::default()
        };
        let bull_out = allocate_multi_sleeve_weights_with_context(
            &bull_assets,
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &bull_gate,
            &cfg_bull,
        );
        let bull_gross: f64 = bull_out.iter().map(|s| s.target_weight.abs()).sum();
        // L_0 = 0.80, S = 0 -> L' = 0.60 * 0.80 = 0.48 (not 0.0!)
        assert!(
            (bull_gross - 0.48).abs() < 2e-3,
            "One-sided BULL_EXPANSION must retain 0.60 * G_0 = 0.48 without singularity collapse, got {bull_gross}"
        );
    }

    #[test]
    fn test_wave4_effective_early_loser_threshold_and_hysteresis_scaling() {
        // 1. Unknown/zero entry_r0_pct falls back to -0.003
        assert!((effective_early_loser_threshold(0.0, 0.25, 0.009) - (-0.003)).abs() < 1e-12);
        assert!((effective_early_loser_threshold(f64::NAN, 0.25, 0.009) - (-0.003)).abs() < 1e-12);

        // 2. Tight stop (1.0% * 0.25 = 0.25%) floors at -0.003
        assert!((effective_early_loser_threshold(0.01, 0.25, 0.009) - (-0.003)).abs() < 1e-12);

        // 3. Moderate stop (2.4% * 0.25 = 0.6%) scales linearly
        assert!((effective_early_loser_threshold(0.024, 0.25, 0.009) - (-0.006)).abs() < 1e-12);

        // 4. Wide 4h stop (7.0% * 0.25 = 1.75%) caps at -0.009 (or -0.018 when max_loss_pct = 0.018)
        assert!((effective_early_loser_threshold(0.07, 0.25, 0.009) - (-0.009)).abs() < 1e-12);
        assert!((effective_early_loser_threshold(0.07, 0.25, 0.018) - (-0.0175)).abs() < 1e-12);

        // 5. Allocator respects R-scaled threshold: -0.55% noise on a 7% entry_r0 position
        //    with mild support holds (not treated as invalidated early loser), whereas -1.0% closes.
        let cfg = AllocatorConfig::default();
        let a = test_asset(77, 10_000_000.0);
        let mut s1 = HashMap::new();
        s1.insert(
            a.id,
            CarryMomentumMetrics {
                asset_id: a.id,
                symbol: a.symbol.clone(),
                annualized_vol: 0.65,
                market_beta: 1.0,
                s1_mom_score: -0.03,
                s1_carry_score: 0.15, // composite = 0.65*(-0.03)+0.35*0.15 = +0.033 > 0.025 mild support!
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        );
        let mut noise_held = HashMap::new();
        noise_held.insert(
            a.id,
            HeldPositionContext {
                current_weight: 0.15,
                unrealized_pnl_pct: -0.0055,
                entry_r0_pct: 0.07,
                ..Default::default()
            },
        );
        let out_noise = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&a),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &noise_held,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(out_noise[0].rebalance_action, ACTION_HOLD);

        let mut deep_loss_held = HashMap::new();
        deep_loss_held.insert(
            a.id,
            HeldPositionContext {
                current_weight: 0.15,
                unrealized_pnl_pct: -0.010, // <= -0.009 cap -> invalidated early loser!
                entry_r0_pct: 0.07,
                ..Default::default()
            },
        );
        let out_loss = allocate_multi_sleeve_weights_with_context(
            &[a],
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &deep_loss_held,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(out_loss[0].rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_wave4_sparse_universe_counter_regime_confirmation() {
        let cfg = AllocatorConfig {
            signal_exit_confirm_bars: 2,
            ..AllocatorConfig::default()
        };
        let a_held_short = test_asset(1, 10_000_000.0);
        let a_flat_short = test_asset(2, 10_000_000.0);
        let a_held_long = test_asset(3, 10_000_000.0);
        let assets = vec![
            a_held_short.clone(),
            a_flat_short.clone(),
            a_held_long.clone(),
        ];

        let mut s1 = HashMap::new();
        // Neutral signals on held assets (1 & 3) -> candidate ACTION_CLOSE; flat asset (2) wants SHORT -> BLOCKED
        s1.insert(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: a_held_short.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.0,
                s1_carry_score: 0.0,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        );
        s1.insert(
            2,
            CarryMomentumMetrics {
                asset_id: 2,
                symbol: a_flat_short.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: -0.5,
                s1_carry_score: -0.2,
                w_s1_carry_mom: -0.08,
                passes_quality: true,
            },
        );
        s1.insert(
            3,
            CarryMomentumMetrics {
                asset_id: 3,
                symbol: a_held_long.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.0,
                s1_carry_score: 0.0,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        );

        let mut held = HashMap::new();
        held.insert(
            1,
            HeldPositionContext {
                current_weight: -0.12,
                unrealized_pnl_pct: 0.0,
                ..Default::default()
            },
        );
        held.insert(
            3,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: 0.0,
                ..Default::default()
            },
        );

        // 1. Marginal 5/7 = 0.7143 (< 10 coins, < 0.80) bull breadth:
        //    Blocks new counter-regime SHORT (asset 2 -> ACTION_REGIME_BLOCKED),
        //    while held counter-regime SHORT (asset 1) waits for confirm_bars = 2!
        let gate_5_of_7 = RegimeGateState {
            breadth_bull: 5.0 / 7.0,
            eligible_coin_count: 7,
            regime_label: "BULL_EXPANSION".to_string(),
            regime: MarketRegime::BullExpansion,
            block_new_shorts: true,
            block_new_longs: false,
            ..RegimeGateState::default()
        };
        let mut confirm_map = HashMap::new();
        let mut bar_ts = HashMap::from([(1, 1000), (2, 1000), (3, 1000)]);
        let bar1 = allocate_multi_sleeve_weights_with_exit_confirm(
            &assets,
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held,
            &[],
            &gate_5_of_7,
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashSet::new(),
            &mut confirm_map,
        );
        assert_eq!(
            bar1.iter()
                .find(|s| s.asset_id == 2)
                .unwrap()
                .rebalance_action,
            ACTION_REGIME_BLOCKED
        );
        assert_eq!(
            bar1.iter()
                .find(|s| s.asset_id == 1)
                .unwrap()
                .rebalance_action,
            ACTION_HOLD,
            "Marginal 5/7=0.7143 counter-regime close must wait for bar 2 confirmation"
        );

        // Bar 2 at newer timestamp confirms exit -> ACTION_CLOSE!
        bar_ts.insert(1, 2000);
        bar_ts.insert(3, 2000);
        let bar2 = allocate_multi_sleeve_weights_with_exit_confirm(
            &assets,
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held,
            &[],
            &gate_5_of_7,
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashSet::new(),
            &mut confirm_map,
        );
        assert_eq!(
            bar2.iter()
                .find(|s| s.asset_id == 1)
                .unwrap()
                .rebalance_action,
            ACTION_CLOSE
        );

        // 2. Extreme breadth <= 0.20 (e.g. 1/7 = 0.1429) on < 10 coins STILL bypasses bar 1 immediately!
        let gate_bear_extreme = RegimeGateState {
            breadth_bull: 1.0 / 7.0,
            eligible_coin_count: 7,
            regime_label: "BEAR_CONTRACTION".to_string(),
            regime: MarketRegime::BearContraction,
            block_new_shorts: false,
            block_new_longs: true,
            ..RegimeGateState::default()
        };
        let mut confirm_extreme = HashMap::new();
        let bar1_extreme = allocate_multi_sleeve_weights_with_exit_confirm(
            &assets,
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held,
            &[],
            &gate_bear_extreme,
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashSet::new(),
            &mut confirm_extreme,
        );
        assert_eq!(
            bar1_extreme
                .iter()
                .find(|s| s.asset_id == 3)
                .unwrap()
                .rebalance_action,
            ACTION_CLOSE,
            "Extreme <= 0.20 counter-regime held LONG must still bypass confirm_bars on bar 1"
        );
    }

    #[test]
    fn test_w2_breakeven_plus_reduce_hysteresis_and_unlisted_working_exposure_cap() {
        let doge = test_asset(1, 10_000_000.0);
        let cfg = AllocatorConfig::default(); // 1.5 + 4.5 + 8.0 = 14.0 bps = 0.0014 required edge
        assert!(
            (min_reduce_breakeven_edge_pct(1.5, 4.5, 8.0) - 0.0014).abs() < 1e-9,
            "Default reduce breakeven+edge must equal 14 bps"
        );
        assert!(
            (min_reduce_breakeven_edge_pct(-0.3, 2.8, 8.0) - 0.00105).abs() < 1e-9,
            "Platinum rebate -0.3 bps + 2.8 + 8.0 = 10.5 bps"
        );
        assert_eq!(min_reduce_breakeven_edge_pct(-5.0, 0.0, 0.0), 0.0);
        assert_eq!(min_reduce_breakeven_edge_pct(-20.0, 1.0, 0.0), 0.0);

        let mut s1 = HashMap::new();
        // Desired scaled weight = 0.05 * 1.00 = 0.05 (< current_weight 0.15 by > min_delta)
        s1.insert(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: doge.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.25,
                s1_carry_score: 0.05,
                w_s1_carry_mom: 0.05,
                passes_quality: true,
            },
        );

        // 1. Sub-breakeven trim (-2.65 bps, DOGE 0.056656 -> 0.056641) is suppressed -> ACTION_HOLD
        let mut held_sub = HashMap::new();
        held_sub.insert(
            1,
            HeldPositionContext {
                current_weight: 0.15,
                unrealized_pnl_pct: -0.000265,
                entry_r0_pct: 0.04,
                ..Default::default()
            },
        );
        let out_sub = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&doge),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held_sub,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(out_sub[0].rebalance_action, ACTION_HOLD);
        assert!((out_sub[0].target_weight - 0.15).abs() < 1e-4);

        // 2. Profitable trim (+20 bps >= 14 bps) executes ACTION_REDUCE cleanly
        let mut held_prof = HashMap::new();
        held_prof.insert(
            1,
            HeldPositionContext {
                current_weight: 0.15,
                unrealized_pnl_pct: 0.0020,
                entry_r0_pct: 0.04,
                ..Default::default()
            },
        );
        let out_prof = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&doge),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held_prof,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(out_prof[0].rebalance_action, ACTION_REDUCE);
        assert!((out_prof[0].target_weight - 0.05).abs() < 1e-4);

        // 3. Unlisted resting WORKING / OPEN exposure in held_contexts reduces remaining max_gross
        s1.get_mut(&1).unwrap().w_s1_carry_mom = 0.12;
        let cfg_tight_gross = AllocatorConfig {
            max_gross_leverage_x: 0.30,
            ..AllocatorConfig::default()
        };
        let mut held_working = HashMap::new();
        held_working.insert(
            999, // resting WORKING order on unlisted asset taking 0.22 weight
            HeldPositionContext {
                current_weight: 0.22,
                unrealized_pnl_pct: 0.0,
                entry_r0_pct: 0.04,
                ..Default::default()
            },
        );
        let out_capped = allocate_multi_sleeve_weights_with_context(
            std::slice::from_ref(&doge),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &held_working,
            &[],
            &RegimeGateState::default(),
            &cfg_tight_gross,
        );
        assert!(
            out_capped[0].target_weight <= 0.0801,
            "Remaining gross headroom must deduct unlisted WORKING exposure (0.30 - 0.22 = 0.08), got {}",
            out_capped[0].target_weight
        );
    }

    #[test]
    fn test_v21_loser_soft_vs_hard_invalidation_exit_confirm_bars() {
        let mut cfg = AllocatorConfig {
            signal_exit_confirm_bars: 2,
            ..AllocatorConfig::default()
        };
        cfg.hysteresis.early_loser_max_loss_pct = 0.018;

        let a_long = test_asset(1, 10_000_000.0);
        let a_short = test_asset(2, 10_000_000.0);
        let assets = vec![a_long.clone(), a_short.clone()];

        // entry_r0_pct = 0.055 -> loser_thresh = -(0.055 * 0.25) = -0.01375; 1.75x = -0.0240625.
        // At -0.015 (-1.5%), both LONG and SHORT are underwater losers (> -2.41% deep-loss bypass).
        let mut held = HashMap::new();
        held.insert(
            1,
            HeldPositionContext {
                current_weight: 0.14,
                unrealized_pnl_pct: -0.015,
                entry_r0_pct: 0.055,
                ..Default::default()
            },
        );
        held.insert(
            2,
            HeldPositionContext {
                current_weight: -0.14,
                unrealized_pnl_pct: -0.015,
                entry_r0_pct: 0.055,
                ..Default::default()
            },
        );

        // 1. Soft invalidation: single-indicator S1 dip (s2 == 0, |s1_mom| = 0.05 < rev_thresh 0.08)
        //    must NOT set emergency_exit_bypass -> held on Bar 1, confirmed ACTION_CLOSE on Bar 2!
        let mut s1 = HashMap::new();
        s1.insert(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: a_long.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: -0.05,
                s1_carry_score: 0.05,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        );
        s1.insert(
            2,
            CarryMomentumMetrics {
                asset_id: 2,
                symbol: a_short.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.05,
                s1_carry_score: -0.05,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        );
        let mut s2 = HashMap::new();
        s2.insert(
            1,
            TrendBreakoutMetrics {
                asset_id: 1,
                symbol: a_long.symbol.clone(),
                s2_trend_alignment: 0,
                s2_vol_surge_ratio: 1.0,
                w_s2_trend_breakout: 0.0,
                event_trigger: None,
                passes_quality: true,
            },
        );
        s2.insert(
            2,
            TrendBreakoutMetrics {
                asset_id: 2,
                symbol: a_short.symbol.clone(),
                s2_trend_alignment: 0,
                s2_vol_surge_ratio: 1.0,
                w_s2_trend_breakout: 0.0,
                event_trigger: None,
                passes_quality: true,
            },
        );

        let mut confirm_map = HashMap::new();
        let mut bar_ts = HashMap::from([(1, 1000), (2, 1000)]);
        let soft_bar1 = allocate_multi_sleeve_weights_with_exit_confirm(
            &assets,
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashSet::new(),
            &mut confirm_map,
        );
        assert_eq!(
            soft_bar1
                .iter()
                .find(|s| s.asset_id == 1)
                .unwrap()
                .rebalance_action,
            ACTION_HOLD,
            "Soft-invalidated LONG must wait for signal_exit_confirm_bars = 2"
        );
        assert_eq!(
            soft_bar1
                .iter()
                .find(|s| s.asset_id == 2)
                .unwrap()
                .rebalance_action,
            ACTION_HOLD,
            "Soft-invalidated SHORT must wait for signal_exit_confirm_bars = 2"
        );

        bar_ts.insert(1, 2000);
        bar_ts.insert(2, 2000);
        let soft_bar2 = allocate_multi_sleeve_weights_with_exit_confirm(
            &assets,
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashSet::new(),
            &mut confirm_map,
        );
        assert_eq!(
            soft_bar2
                .iter()
                .find(|s| s.asset_id == 1)
                .unwrap()
                .rebalance_action,
            ACTION_CLOSE
        );
        assert_eq!(
            soft_bar2
                .iter()
                .find(|s| s.asset_id == 2)
                .unwrap()
                .rebalance_action,
            ACTION_CLOSE
        );

        // 2. Hard invalidation (dual-sleeve opposing S2 + S1 >= rev_thresh 0.08):
        //    sets emergency_exit_bypass = true -> immediate ACTION_CLOSE on Bar 1!
        s1.get_mut(&1).unwrap().s1_mom_score = -0.09;
        s1.get_mut(&2).unwrap().s1_mom_score = 0.09;
        s2.get_mut(&1).unwrap().s2_trend_alignment = -1;
        s2.get_mut(&2).unwrap().s2_trend_alignment = 1;
        let mut confirm_hard = HashMap::new();
        let hard_bar1 = allocate_multi_sleeve_weights_with_exit_confirm(
            &assets,
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashSet::new(),
            &mut confirm_hard,
        );
        assert_eq!(
            hard_bar1
                .iter()
                .find(|s| s.asset_id == 1)
                .unwrap()
                .rebalance_action,
            ACTION_CLOSE,
            "Hard dual-sleeve invalidation on LONG must bypass confirm_bars on Bar 1"
        );
        assert_eq!(
            hard_bar1
                .iter()
                .find(|s| s.asset_id == 2)
                .unwrap()
                .rebalance_action,
            ACTION_CLOSE,
            "Hard dual-sleeve invalidation on SHORT must bypass confirm_bars on Bar 1"
        );

        // 3. Hard invalidation via deep loss <= 1.75 * loser_thresh (-0.025 <= -0.0240625) even on soft S1 flicker:
        s1.get_mut(&1).unwrap().s1_mom_score = -0.03;
        s2.get_mut(&1).unwrap().s2_trend_alignment = 0;
        held.get_mut(&1).unwrap().unrealized_pnl_pct = -0.025;
        let mut confirm_deep = HashMap::new();
        let deep_bar1 = allocate_multi_sleeve_weights_with_exit_confirm(
            std::slice::from_ref(&a_long),
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashSet::new(),
            &mut confirm_deep,
        );
        assert_eq!(deep_bar1[0].rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_v21_chop_and_neutral_solo_s1_damping_vs_blended_s1_s2() {
        use crate::breadth::compute_regime_gate_state;

        let cfg = AllocatorConfig {
            enable_regime_budget_multipliers: true,
            chop_long_weight_mult: 0.50,
            chop_short_weight_mult: 0.65,
            neutral_long_weight_mult: 0.65,
            ..AllocatorConfig::default()
        };
        let chop_gate = compute_regime_gate_state(0.40, 10, 0.0, 0, &cfg.regime_gate_config());
        let neutral_gate = compute_regime_gate_state(0.50, 10, 0.0, 0, &cfg.regime_gate_config());
        let bull_gate = compute_regime_gate_state(0.60, 10, 0.0, 0, &cfg.regime_gate_config());

        let a_solo_long = test_asset(1, 10_000_000.0);
        let a_blended_long = test_asset(2, 10_000_000.0);
        let a_solo_short = test_asset(3, 10_000_000.0);
        let a_blended_short = test_asset(4, 10_000_000.0);
        let a_held_solo = test_asset(5, 10_000_000.0);
        let assets = vec![
            a_solo_long,
            a_blended_long,
            a_solo_short,
            a_blended_short,
            a_held_solo,
        ];

        // All 4 flat candidates have identical 0.10 raw pre-regime magnitude:
        // - id 1 & 3: solo S1 (0.10 / -0.10, w_s2 = 0, s2_trend_alignment = 0)
        // - id 2 & 4: blended S1+S2 (0.06 + 0.04 = 0.10 / -0.06 - 0.04 = -0.10, s2_trend_alignment = +-1)
        // - id 5: already held solo S1 (current_weight = 0.10) -> must NOT be damped by flat solo-S1 rule
        let mut s1 = HashMap::new();
        for (id, w) in [(1, 0.10), (2, 0.06), (3, -0.10), (4, -0.06), (5, 0.10)] {
            s1.insert(
                id,
                CarryMomentumMetrics {
                    asset_id: id,
                    symbol: format!("A{id}-USDC"),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: if w > 0.0 { 0.4 } else { -0.4 },
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: w,
                    passes_quality: true,
                },
            );
        }
        let mut s2 = HashMap::new();
        s2.insert(
            2,
            TrendBreakoutMetrics {
                asset_id: 2,
                symbol: "A2-USDC".to_string(),
                s2_trend_alignment: 1,
                s2_vol_surge_ratio: 1.2,
                w_s2_trend_breakout: 0.04,
                event_trigger: None,
                passes_quality: true,
            },
        );
        s2.insert(
            4,
            TrendBreakoutMetrics {
                asset_id: 4,
                symbol: "A4-USDC".to_string(),
                s2_trend_alignment: -1,
                s2_vol_surge_ratio: 1.2,
                w_s2_trend_breakout: -0.04,
                event_trigger: None,
                passes_quality: true,
            },
        );
        let mut held = HashMap::new();
        held.insert(
            5,
            HeldPositionContext {
                current_weight: 0.05,
                unrealized_pnl_pct: 0.002,
                entry_r0_pct: 0.05,
                ..Default::default()
            },
        );

        // DEFENSIVE_CHOP (Standard 1.00x):
        // - Blended LONG (id=2): 0.10 * 0.50 * 1.00 = 0.0500
        // - Solo S1 LONG (id=1): 0.10 * 0.50 * 0.65 * 1.00 = 0.0325 (~0.65x of blended!)
        // - Blended SHORT (id=4): -0.10 * 0.65 * 1.00 = -0.0650
        // - Solo S1 SHORT (id=3): -0.10 * 0.65 * 0.65 * 1.00 = -0.04225 (~0.65x of blended!)
        let chop_out = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &chop_gate,
            &cfg,
        );
        let c_solo_l = chop_out.iter().find(|s| s.asset_id == 1).unwrap();
        let c_blend_l = chop_out.iter().find(|s| s.asset_id == 2).unwrap();
        let c_solo_s = chop_out.iter().find(|s| s.asset_id == 3).unwrap();
        let c_blend_s = chop_out.iter().find(|s| s.asset_id == 4).unwrap();
        let c_held = chop_out.iter().find(|s| s.asset_id == 5).unwrap();
        assert!((c_blend_l.target_weight - 0.0500).abs() < 2e-4);
        assert!((c_solo_l.target_weight - 0.0325).abs() < 2e-4);
        assert!((c_blend_s.target_weight + 0.0650).abs() < 2e-4);
        assert!((c_solo_s.target_weight + 0.0423).abs() < 2e-4);
        assert_eq!(c_held.rebalance_action, ACTION_HOLD);
        assert!((c_held.target_weight - 0.0500).abs() < 2e-4);

        // NEUTRAL_ROTATION: solo S1 damped by 0.65x vs blended S1+S2
        let neut_out = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &neutral_gate,
            &cfg,
        );
        let n_solo_l = neut_out.iter().find(|s| s.asset_id == 1).unwrap();
        let n_blend_l = neut_out.iter().find(|s| s.asset_id == 2).unwrap();
        assert!((n_blend_l.target_weight - 0.0650).abs() < 2e-4);
        assert!((n_solo_l.target_weight - 0.0423).abs() < 2e-4);

        // BULL_TREND: solo S1 is NOT damped (matches blended S1+S2 at full 0.1000)
        let bull_out = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &bull_gate,
            &cfg,
        );
        let b_solo_l = bull_out.iter().find(|s| s.asset_id == 1).unwrap();
        let b_blend_l = bull_out.iter().find(|s| s.asset_id == 2).unwrap();
        assert!((b_solo_l.target_weight - 0.1000).abs() < 2e-4);
        assert!((b_blend_l.target_weight - 0.1000).abs() < 2e-4);
    }

    #[test]
    fn test_chop_pair_hysteresis_bypasses_early_loser_and_mild_support_when_zero() {
        let cfg = AllocatorConfig::default();
        let a_long = test_asset(1, 20_000_000.0);
        let a_short = test_asset(2, 20_000_000.0);
        let assets = vec![a_long.clone(), a_short.clone()];

        // Both legs look terrible on S1/S2 momentum and are underwater at -1.2% (inside 2.6% chop SL)
        let mut s1 = HashMap::new();
        s1.insert(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: a_long.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: -0.30,
                s1_carry_score: 0.25,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        );
        s1.insert(
            2,
            CarryMomentumMetrics {
                asset_id: 2,
                symbol: a_short.symbol.clone(),
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.30,
                s1_carry_score: -0.25,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        );
        let mut s2 = HashMap::new();
        s2.insert(
            1,
            TrendBreakoutMetrics {
                asset_id: 1,
                symbol: a_long.symbol.clone(),
                s2_trend_alignment: -1,
                s2_vol_surge_ratio: 1.0,
                w_s2_trend_breakout: 0.0,
                event_trigger: None,
                passes_quality: true,
            },
        );
        s2.insert(
            2,
            TrendBreakoutMetrics {
                asset_id: 2,
                symbol: a_short.symbol.clone(),
                s2_trend_alignment: 1,
                s2_vol_surge_ratio: 1.0,
                w_s2_trend_breakout: 0.0,
                event_trigger: None,
                passes_quality: true,
            },
        );

        // 1. Active chop legs retained with w_s3 != 0 -> MUST NOT early-loser close on negative S1/S2
        let mut s3_active = HashMap::new();
        s3_active.insert(
            1,
            EventReversionMetrics {
                asset_id: 1,
                symbol: a_long.symbol.clone(),
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s3_event_reversion: 0.15,
                event_trigger: Some(TRIGGER_CHOP_CARRY_RV_PAIR.to_string()),
                passes_quality: true,
            },
        );
        s3_active.insert(
            2,
            EventReversionMetrics {
                asset_id: 2,
                symbol: a_short.symbol.clone(),
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s3_event_reversion: -0.15,
                event_trigger: Some(TRIGGER_CHOP_CARRY_RV_PAIR.to_string()),
                passes_quality: true,
            },
        );
        let mut held = HashMap::new();
        held.insert(
            1,
            HeldPositionContext {
                current_weight: 0.15,
                unrealized_pnl_pct: -0.012,
                entry_r0_pct: 0.026,
                opened_at_ms: 1_700_000_000_000,
                is_chop_pair: true,
                ..Default::default()
            },
        );
        held.insert(
            2,
            HeldPositionContext {
                current_weight: -0.15,
                unrealized_pnl_pct: -0.012,
                entry_r0_pct: 0.026,
                opened_at_ms: 1_700_000_000_000,
                is_chop_pair: true,
                ..Default::default()
            },
        );
        let chop_gate = RegimeGateState {
            regime: MarketRegime::RotationalChop,
            regime_label: "ROTATIONAL_CHOP".to_string(),
            eligible_coin_count: 4,
            ..RegimeGateState::default()
        };
        let retained_out = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &s2,
            &s3_active,
            &held,
            &[],
            &chop_gate,
            &cfg,
        );
        assert_eq!(retained_out[0].rebalance_action, ACTION_HOLD);
        assert_eq!(retained_out[1].rebalance_action, ACTION_HOLD);

        // 2. When w_s3 == 0.0 for held chop legs, mild S1/S2/S3 support MUST NOT trap them in HOLD
        s1.get_mut(&1).unwrap().s1_mom_score = 0.04;
        s1.get_mut(&1).unwrap().s1_carry_score = 0.25;
        s2.get_mut(&1).unwrap().s2_trend_alignment = 1;
        s1.get_mut(&2).unwrap().s1_mom_score = -0.04;
        s1.get_mut(&2).unwrap().s1_carry_score = -0.25;
        s2.get_mut(&2).unwrap().s2_trend_alignment = -1;
        let s3_zero = HashMap::from([
            (
                1,
                EventReversionMetrics {
                    asset_id: 1,
                    symbol: a_long.symbol.clone(),
                    s3_funding_zscore: -1.5,
                    s3_flush_atr_mult: -0.8,
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                },
            ),
            (
                2,
                EventReversionMetrics {
                    asset_id: 2,
                    symbol: a_short.symbol.clone(),
                    s3_funding_zscore: 1.5,
                    s3_flush_atr_mult: 0.8,
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                },
            ),
        ]);
        // Even with neutral or positive PnL, chop leg with w_s3 == 0.0 must emit ACTION_CLOSE
        held.get_mut(&1).unwrap().unrealized_pnl_pct = 0.0;
        held.get_mut(&2).unwrap().unrealized_pnl_pct = 0.008;
        let close_out = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &s2,
            &s3_zero,
            &held,
            &[],
            &chop_gate,
            &cfg,
        );
        for sig in &close_out {
            assert_eq!(sig.rebalance_action, ACTION_CLOSE);
            assert_eq!(sig.target_weight, 0.0);
        }
    }

    #[test]
    fn test_v22_solo_s1_cap_overextension_guard_and_non_bull_long_gate() {
        let mut cfg = AllocatorConfig {
            risk_tier: RiskTier::Aggressive,
            max_single_asset_weight: 0.20,
            max_gross_leverage_x: 2.50,
            solo_s1_max_weight: 0.10,
            max_entry_24h_extension_pct: 0.07,
            max_entry_ema24_atr_dev: 2.5,
            require_s2_confirm_longs_outside_bull: true,
            ..AllocatorConfig::default()
        };

        // 1. Solo-S1 fresh short capped at 0.10, while S2-confirmed short reaches 0.20
        let a_solo = test_asset(1, 10_000_000.0);
        let a_blend = test_asset(2, 10_000_000.0);
        let a_held = test_asset(3, 10_000_000.0);
        let assets = vec![a_solo.clone(), a_blend.clone(), a_held.clone()];

        let s1 = HashMap::from([
            (
                1,
                CarryMomentumMetrics {
                    asset_id: 1,
                    symbol: a_solo.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: -0.5,
                    s1_carry_score: -0.2,
                    w_s1_carry_mom: -0.18,
                    passes_quality: true,
                },
            ),
            (
                2,
                CarryMomentumMetrics {
                    asset_id: 2,
                    symbol: a_blend.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: -0.5,
                    s1_carry_score: -0.2,
                    w_s1_carry_mom: -0.15,
                    passes_quality: true,
                },
            ),
            (
                3,
                CarryMomentumMetrics {
                    asset_id: 3,
                    symbol: a_held.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: -0.5,
                    s1_carry_score: -0.2,
                    w_s1_carry_mom: -0.14,
                    passes_quality: true,
                },
            ),
        ]);
        let s2 = HashMap::from([(
            2,
            TrendBreakoutMetrics {
                asset_id: 2,
                symbol: a_blend.symbol.clone(),
                s2_trend_alignment: -1,
                s2_vol_surge_ratio: 1.2,
                w_s2_trend_breakout: -0.15,
                event_trigger: None,
                passes_quality: true,
            },
        )]);
        let held = HashMap::from([(
            3,
            HeldPositionContext {
                current_weight: -0.18,
                unrealized_pnl_pct: 0.02,
                entry_r0_pct: 0.04,
                opened_at_ms: 1_700_000_000_000,
                is_chop_pair: false,
                ..Default::default()
            },
        )]);
        let neutral_gate = RegimeGateState {
            breadth_bull: 0.50,
            eligible_coin_count: 10,
            regime: MarketRegime::NeutralRotation,
            regime_label: "NEUTRAL_ROTATION".to_string(),
            ..RegimeGateState::default()
        };
        let out = allocate_multi_sleeve_weights_with_context(
            &assets,
            &s1,
            &s2,
            &HashMap::new(),
            &held,
            &[],
            &neutral_gate,
            &cfg,
        );
        let sig_solo = out.iter().find(|s| s.asset_id == 1).unwrap();
        let sig_blend = out.iter().find(|s| s.asset_id == 2).unwrap();
        let sig_held = out.iter().find(|s| s.asset_id == 3).unwrap();
        assert!((sig_solo.target_weight + 0.10).abs() < 1e-6);
        assert!((sig_blend.target_weight + 0.20).abs() < 1e-6);
        assert_eq!(sig_held.rebalance_action, ACTION_HOLD);
        assert!((sig_held.target_weight + 0.18).abs() < 1e-6);

        // 2. Overextension guard blocks 24h extended short & ATR-extended long, exempts held winner & S3
        let mut ext_short = test_asset(10, 10_000_000.0);
        ext_short.prev_day_price = 100.0;
        ext_short.mark_price = 92.0; // -8% 24h extension >= 7%
        let ext_atr_long = test_asset(11, 10_000_000.0);
        let held_ext = test_asset(12, 10_000_000.0);
        let s3_ext = test_asset(13, 10_000_000.0);

        let s1_ext = HashMap::from([
            (
                10,
                CarryMomentumMetrics {
                    asset_id: 10,
                    symbol: ext_short.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: -0.6,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: -0.12,
                    passes_quality: true,
                },
            ),
            (
                11,
                CarryMomentumMetrics {
                    asset_id: 11,
                    symbol: ext_atr_long.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: 0.6,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: 0.12,
                    passes_quality: true,
                },
            ),
            (
                12,
                CarryMomentumMetrics {
                    asset_id: 12,
                    symbol: held_ext.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: -0.6,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: -0.15,
                    passes_quality: true,
                },
            ),
        ]);
        let s2_ext = HashMap::from([(
            11,
            TrendBreakoutMetrics {
                asset_id: 11,
                symbol: ext_atr_long.symbol.clone(),
                s2_trend_alignment: 1,
                s2_vol_surge_ratio: 1.5,
                w_s2_trend_breakout: 0.12,
                event_trigger: None,
                passes_quality: true,
            },
        )]);
        let s3_map = HashMap::from([(
            13,
            EventReversionMetrics {
                asset_id: 13,
                symbol: s3_ext.symbol.clone(),
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s3_event_reversion: -0.10,
                event_trigger: Some(TRIGGER_CHOP_CARRY_RV_PAIR.to_string()),
                passes_quality: true,
            },
        )]);
        let held_ext_ctx = HashMap::from([(
            12,
            HeldPositionContext {
                current_weight: -0.10,
                unrealized_pnl_pct: 0.03,
                entry_r0_pct: 0.04,
                opened_at_ms: 1_700_000_000_000,
                is_chop_pair: false,
                ..Default::default()
            },
        )]);
        let dev_map = HashMap::from([(11, 2.8), (12, -3.1), (13, -3.5)]);
        let mut confirm_map = HashMap::new();
        let ext_out = allocate_multi_sleeve_weights_with_exit_confirm(
            &[
                ext_short.clone(),
                ext_atr_long.clone(),
                held_ext.clone(),
                s3_ext.clone(),
            ],
            &s1_ext,
            &s2_ext,
            &s3_map,
            &held_ext_ctx,
            &[],
            &neutral_gate,
            &cfg,
            &HashMap::new(),
            &dev_map,
            &HashSet::new(),
            &mut confirm_map,
        );
        let sig_ext_short = ext_out.iter().find(|s| s.asset_id == 10).unwrap();
        assert_eq!(
            sig_ext_short.target_weight, 0.0,
            "Fresh chasing short past 24h extension limit must be blocked"
        );
        assert_eq!(
            sig_ext_short.rebalance_action, ACTION_OVEREXTENDED_BLOCKED,
            "Flat 24h-extended vetoed short must emit OVEREXTENDED_BLOCKED"
        );
        let sig_ext_atr = ext_out.iter().find(|s| s.asset_id == 11).unwrap();
        assert_eq!(
            sig_ext_atr.target_weight, 0.0,
            "Fresh chasing long past EMA24 ATR dev limit must be blocked"
        );
        assert_eq!(
            sig_ext_atr.rebalance_action, ACTION_OVEREXTENDED_BLOCKED,
            "Flat EMA24-ATR-extended vetoed long must emit OVEREXTENDED_BLOCKED"
        );
        let sig_held_ext = ext_out.iter().find(|s| s.asset_id == 12).unwrap();
        assert_eq!(
            sig_held_ext.target_weight, -0.10,
            "Held extended winner must hold without scaling up or closing"
        );
        assert_eq!(
            sig_held_ext.rebalance_action, ACTION_HOLD,
            "Held extended winner must remain HOLD (never OVEREXTENDED_BLOCKED)"
        );
        assert!(
            ext_out
                .iter()
                .find(|s| s.asset_id == 13)
                .unwrap()
                .target_weight
                < -0.10,
            "S3 carry RV leg must remain exempt from trend extension block"
        );

        // 3. Selective Non-Bull LONG gate blocks solo-S1 LONG in Neutral, allows S2-confirmed LONG and Bull LONG
        cfg.max_entry_24h_extension_pct = 0.0;
        cfg.max_entry_ema24_atr_dev = 0.0;
        let a_long_solo = test_asset(20, 10_000_000.0);
        let a_long_s2 = test_asset(21, 10_000_000.0);
        let s1_l = HashMap::from([
            (
                20,
                CarryMomentumMetrics {
                    asset_id: 20,
                    symbol: a_long_solo.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: 0.4,
                    s1_carry_score: 0.1,
                    w_s1_carry_mom: 0.10,
                    passes_quality: true,
                },
            ),
            (
                21,
                CarryMomentumMetrics {
                    asset_id: 21,
                    symbol: a_long_s2.symbol.clone(),
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: 0.4,
                    s1_carry_score: 0.1,
                    w_s1_carry_mom: 0.10,
                    passes_quality: true,
                },
            ),
        ]);
        let s2_l = HashMap::from([(
            21,
            TrendBreakoutMetrics {
                asset_id: 21,
                symbol: a_long_s2.symbol.clone(),
                s2_trend_alignment: 1,
                s2_vol_surge_ratio: 1.4,
                w_s2_trend_breakout: 0.10,
                event_trigger: None,
                passes_quality: true,
            },
        )]);
        let neut_longs = allocate_multi_sleeve_weights_with_context(
            &[a_long_solo.clone(), a_long_s2.clone()],
            &s1_l,
            &s2_l,
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &neutral_gate,
            &cfg,
        );
        assert_eq!(
            neut_longs
                .iter()
                .find(|s| s.asset_id == 20)
                .unwrap()
                .target_weight,
            0.0,
            "Unconfirmed solo-S1 LONG must be blocked in NeutralRotation"
        );
        assert!(
            neut_longs
                .iter()
                .find(|s| s.asset_id == 21)
                .unwrap()
                .target_weight
                > 0.0,
            "S2-confirmed LONG must be allowed in NeutralRotation"
        );

        let bull_gate = RegimeGateState {
            breadth_bull: 0.72,
            eligible_coin_count: 10,
            regime: MarketRegime::BullTrend,
            regime_label: "BULL_TREND".to_string(),
            ..RegimeGateState::default()
        };
        let bull_longs = allocate_multi_sleeve_weights_with_context(
            &[a_long_solo, a_long_s2],
            &s1_l,
            &s2_l,
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &bull_gate,
            &cfg,
        );
        assert!(
            bull_longs
                .iter()
                .find(|s| s.asset_id == 20)
                .unwrap()
                .target_weight
                > 0.0,
            "Solo-S1 LONG is permitted once BULL_TREND confirms"
        );
    }

    #[test]
    fn test_short_bottom_guard_mode_matrix_and_veto_action_precedence() {
        // 1. SQL VARCHAR(32) safety check for all new veto action constants
        assert!(ACTION_OVEREXTENDED_BLOCKED.len() <= 32);
        assert!(ACTION_RANGE_BOTTOM_BLOCKED.len() <= 32);

        // 2. Parsing & ConfigMap wiring
        assert_eq!(
            ShortBottomGuardMode::parse("disjunctive"),
            ShortBottomGuardMode::Disjunctive
        );
        assert_eq!(
            ShortBottomGuardMode::parse("  BEAR_CONJUNCTIVE "),
            ShortBottomGuardMode::BearConjunctive
        );
        assert_eq!(
            ShortBottomGuardMode::parse("Conjunctive"),
            ShortBottomGuardMode::Conjunctive
        );
        assert_eq!(
            ShortBottomGuardMode::parse("unknown"),
            ShortBottomGuardMode::Disjunctive
        );
        assert_eq!(
            AllocatorConfig::from_config_map(&ConfigMap::new()).short_bottom_guard_mode,
            ShortBottomGuardMode::Disjunctive
        );
        let mut cm = ConfigMap::new();
        cm.insert("short_bottom_guard_mode", "bear_conjunctive");
        assert_eq!(
            AllocatorConfig::from_config_map(&cm).short_bottom_guard_mode,
            ShortBottomGuardMode::BearConjunctive
        );

        // 3. Truth table across modes & regimes
        // Bear-flag continuation: rsi >= 36, range_pos < 0.22, not bouncing
        assert!(ShortBottomGuardMode::Disjunctive.blocks_short(42.0, 0.14, false, true));
        assert!(ShortBottomGuardMode::Disjunctive.blocks_short(42.0, 0.14, false, false));
        assert!(!ShortBottomGuardMode::BearConjunctive.blocks_short(42.0, 0.14, false, true));
        assert!(ShortBottomGuardMode::BearConjunctive.blocks_short(42.0, 0.14, false, false));
        assert!(!ShortBottomGuardMode::Conjunctive.blocks_short(42.0, 0.14, false, true));
        assert!(!ShortBottomGuardMode::Conjunctive.blocks_short(42.0, 0.14, false, false));

        // Oversold mid-range: rsi < 36, range_pos >= 0.22, not bouncing
        assert!(ShortBottomGuardMode::Disjunctive.blocks_short(30.0, 0.35, false, true));
        assert!(!ShortBottomGuardMode::BearConjunctive.blocks_short(30.0, 0.35, false, true));
        assert!(ShortBottomGuardMode::BearConjunctive.blocks_short(30.0, 0.35, false, false));
        assert!(!ShortBottomGuardMode::Conjunctive.blocks_short(30.0, 0.35, false, false));

        // Deep oversold at range bottom: BOTH rsi < 36 and range_pos < 0.22 -> blocked by all modes
        for mode in [
            ShortBottomGuardMode::Disjunctive,
            ShortBottomGuardMode::BearConjunctive,
            ShortBottomGuardMode::Conjunctive,
        ] {
            assert!(mode.blocks_short(30.0, 0.14, false, true));
            assert!(mode.blocks_short(30.0, 0.14, false, false));
            // Confirmed green bounce off range bottom -> blocked by all modes
            assert!(mode.blocks_short(48.0, 0.18, true, true));
            assert!(mode.blocks_short(48.0, 0.18, true, false));
        }

        // 4. Allocator observability & precedence for RANGE_BOTTOM_BLOCKED vs COOLDOWN_BLOCKED vs active S3 vs held
        let cfg = AllocatorConfig::default();
        let a_flat_vetoed = test_asset(1, 10_000_000.0);
        let a_cd_vetoed = test_asset(2, 10_000_000.0);
        let a_s3_active = test_asset(3, 10_000_000.0);
        let a_held_vetoed = test_asset(4, 10_000_000.0);
        let assets = vec![
            a_flat_vetoed.clone(),
            a_cd_vetoed.clone(),
            a_s3_active.clone(),
            a_held_vetoed.clone(),
        ];
        let s3 = HashMap::from([(
            3,
            EventReversionMetrics {
                asset_id: 3,
                symbol: a_s3_active.symbol.clone(),
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: -2.4,
                w_s3_event_reversion: 0.10,
                event_trigger: Some("CAPITULATION_FLUSH".to_string()),
                passes_quality: true,
            },
        )]);
        let held = HashMap::from([(
            4,
            HeldPositionContext {
                current_weight: -0.15,
                unrealized_pnl_pct: 0.02,
                entry_r0_pct: 0.04,
                opened_at_ms: 1_700_000_000_000,
                is_chop_pair: false,
                ..Default::default()
            },
        )]);
        let cd = CooldownAssetView {
            cooldown_id: 1,
            asset_id: 2,
            symbol: a_cd_vetoed.symbol.clone(),
            coin: a_cd_vetoed.coin.clone(),
            cooldown_type: "STOP_OUT".to_string(),
            reason: "stop".to_string(),
            triggered_at_ms: 1_700_000_000_000,
            expires_at_ms: 1_700_001_800_000,
            remaining_seconds: 1800,
            updated_at_ms: 1_700_000_000_000,
        };
        let vetoed_ids = HashSet::from([1, 2, 3, 4]);
        let mut confirm_map = HashMap::new();
        let out = allocate_multi_sleeve_weights_with_exit_confirm(
            &assets,
            &HashMap::new(),
            &HashMap::new(),
            &s3,
            &held,
            &[cd],
            &RegimeGateState::default(),
            &cfg,
            &HashMap::new(),
            &HashMap::new(),
            &vetoed_ids,
            &mut confirm_map,
        );
        let sig1 = out.iter().find(|s| s.asset_id == 1).unwrap();
        let sig2 = out.iter().find(|s| s.asset_id == 2).unwrap();
        let sig3 = out.iter().find(|s| s.asset_id == 3).unwrap();
        let sig4 = out.iter().find(|s| s.asset_id == 4).unwrap();
        assert_eq!(sig1.target_weight, 0.0);
        assert_eq!(sig1.rebalance_action, ACTION_RANGE_BOTTOM_BLOCKED);
        assert_eq!(
            sig2.rebalance_action, ACTION_COOLDOWN_BLOCKED,
            "Active cooldown must take precedence over RANGE_BOTTOM_BLOCKED"
        );
        assert_eq!(
            sig3.rebalance_action, ACTION_OPEN_LONG,
            "Active S3 LONG signal must not be masked by RANGE_BOTTOM_BLOCKED"
        );
        assert_eq!(
            sig4.rebalance_action, ACTION_CLOSE,
            "Held position with no remaining signal must close normally (never RANGE_BOTTOM_BLOCKED)"
        );
    }

    #[test]
    fn test_v23_chop_counter_breadth_exit_unconfirmed_regime_and_72h_extension() {
        // Item 1: Held directional SHORT inside RotationalChop with breadth >= 0.55 closes on bar 1
        // even when profitable and signal_exit_confirm_bars = 2, while S3 is_chop_pair stays HOLD.
        let mut a_dir_short = test_asset(1, 20_000_000.0);
        a_dir_short.mark_price = 100.0;
        let mut a_chop_short = test_asset(2, 20_000_000.0);
        a_chop_short.mark_price = 100.0;
        let mut a_dir_long = test_asset(3, 20_000_000.0);
        a_dir_long.mark_price = 100.0;

        let mut cfg = AllocatorConfig {
            chop_exit_counter_breadth_directional: true,
            chop_directional_short_exit_breadth: 0.55,
            signal_exit_confirm_bars: 2,
            ..Default::default()
        };

        let s1_support = HashMap::from([
            (
                1,
                CarryMomentumMetrics {
                    asset_id: 1,
                    symbol: a_dir_short.symbol.clone(),
                    annualized_vol: 0.50,
                    market_beta: 1.0,
                    s1_mom_score: -0.05,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: 0.0, // suspended inside RotationalChop
                    passes_quality: true,
                },
            ),
            (
                3,
                CarryMomentumMetrics {
                    asset_id: 3,
                    symbol: a_dir_long.symbol.clone(),
                    annualized_vol: 0.50,
                    market_beta: 1.0,
                    s1_mom_score: 0.05,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: 0.0,
                    passes_quality: true,
                },
            ),
        ]);
        let s3_chop = HashMap::from([(
            2,
            EventReversionMetrics {
                asset_id: 2,
                symbol: a_chop_short.symbol.clone(),
                s3_funding_zscore: 1.2,
                s3_flush_atr_mult: 0.0,
                w_s3_event_reversion: -0.15,
                event_trigger: Some(TRIGGER_CHOP_CARRY_RV_PAIR.to_string()),
                passes_quality: true,
            },
        )]);
        let held = HashMap::from([
            (
                1,
                HeldPositionContext {
                    current_weight: -0.15,
                    unrealized_pnl_pct: 0.015, // winning directional short
                    entry_r0_pct: 0.04,
                    opened_at_ms: 1_700_000_000_000,
                    is_chop_pair: false,
                    ..Default::default()
                },
            ),
            (
                2,
                HeldPositionContext {
                    current_weight: -0.15,
                    unrealized_pnl_pct: 0.005,
                    entry_r0_pct: 0.026,
                    opened_at_ms: 1_700_000_000_000,
                    is_chop_pair: true,
                    ..Default::default()
                },
            ),
            (
                3,
                HeldPositionContext {
                    current_weight: 0.15,
                    unrealized_pnl_pct: 0.015,
                    entry_r0_pct: 0.04,
                    opened_at_ms: 1_700_000_000_000,
                    is_chop_pair: false,
                    ..Default::default()
                },
            ),
        ]);
        let chop_gate_high_br = RegimeGateState {
            breadth_bull: 0.60, // >= 0.55 exits directional SHORT, keeps directional LONG
            eligible_coin_count: 6,
            regime_label: "ROTATIONAL_CHOP".to_string(),
            regime: MarketRegime::RotationalChop,
            block_new_shorts: false,
            block_new_longs: false,
            long_weight_mult: 1.0,
            short_weight_mult: 1.0,
            univ_er_12h: 0.25,
        };
        let mut confirm = HashMap::new();
        let out_chop = allocate_multi_sleeve_weights_full(
            &[
                a_dir_short.clone(),
                a_chop_short.clone(),
                a_dir_long.clone(),
            ],
            &s1_support,
            &HashMap::new(),
            &s3_chop,
            &held,
            &[],
            &chop_gate_high_br,
            &cfg,
            &HashMap::from([(1, 1000), (2, 1000), (3, 1000)]),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut confirm,
        );
        let d_short = out_chop.iter().find(|s| s.asset_id == 1).unwrap();
        let c_short = out_chop.iter().find(|s| s.asset_id == 2).unwrap();
        let d_long = out_chop.iter().find(|s| s.asset_id == 3).unwrap();
        assert_eq!(d_short.rebalance_action, ACTION_CLOSE);
        assert_eq!(d_short.target_weight, 0.0);
        assert_eq!(
            c_short.rebalance_action, ACTION_HOLD,
            "S3 CHOP_CARRY_RV_PAIR short leg must NOT be closed by chop_counter_breadth_exit"
        );
        assert_eq!(
            d_long.rebalance_action, ACTION_HOLD,
            "Directional LONG must hold when breadth is high (0.60 > 0.45)"
        );

        // Item 1 symmetric: breadth <= 0.45 inside RotationalChop closes directional LONG immediately
        let chop_gate_low_br = RegimeGateState {
            breadth_bull: 0.40,
            ..chop_gate_high_br
        };
        let out_chop_low = allocate_multi_sleeve_weights_full(
            &[a_dir_long.clone()],
            &s1_support,
            &HashMap::new(),
            &HashMap::new(),
            &held,
            &[],
            &chop_gate_low_br,
            &cfg,
            &HashMap::from([(3, 2000)]),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut confirm,
        );
        assert_eq!(out_chop_low[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(out_chop_low[0].target_weight, 0.0);

        // Item 2: unconfirmed_regime_bias = -1 blocks fresh SHORT & SHORT scale-in, preserves CLOSE
        let s1_bear = HashMap::from([(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: a_dir_short.symbol.clone(),
                annualized_vol: 0.50,
                market_beta: 1.0,
                s1_mom_score: -0.35,
                s1_carry_score: 0.0,
                w_s1_carry_mom: -0.10,
                passes_quality: true,
            },
        )]);
        let bear_gate = RegimeGateState {
            breadth_bull: 0.14,
            eligible_coin_count: 6,
            regime_label: "BEAR_CONTRACTION".to_string(),
            regime: MarketRegime::BearContraction,
            block_new_shorts: false,
            block_new_longs: true,
            long_weight_mult: 0.0,
            short_weight_mult: 1.0,
            univ_er_12h: 0.50,
        };
        let mut confirm2 = HashMap::new();
        let unconfirmed_out = allocate_multi_sleeve_weights_full(
            &[a_dir_short.clone()],
            &s1_bear,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &bear_gate,
            &cfg,
            &HashMap::from([(1, 1000)]),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            -1,
            &mut confirm2,
        );
        assert_eq!(unconfirmed_out[0].target_weight, 0.0);
        assert_eq!(unconfirmed_out[0].rebalance_action, ACTION_REGIME_BLOCKED);

        // Once confirmed (unconfirmed_regime_bias = 0) & no 72h ext yet -> opens short normally
        let confirmed_out = allocate_multi_sleeve_weights_full(
            &[a_dir_short.clone()],
            &s1_bear,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &bear_gate,
            &cfg,
            &HashMap::from([(1, 2000)]),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut confirm2,
        );
        assert!(confirmed_out[0].target_weight < 0.0);
        assert_eq!(confirmed_out[0].rebalance_action, ACTION_OPEN_SHORT);

        // Item 3: 72h crash exhaustion guard blocks flat short when 24h return is 0% (prev_day == mark)
        // but mark is -15% below 72h high AND near range bottom (range_pos = 0.15 <= 0.35),
        // while allowing shorts on mid-range bounce (range_pos = 0.50 > 0.35) and leaving held intact.
        cfg.max_entry_24h_extension_pct = 0.07;
        cfg.max_entry_72h_extension_pct = 0.12;
        let mut crashed_flat = a_dir_short.clone();
        crashed_flat.mark_price = 85.0;
        crashed_flat.prev_day_price = 85.0; // 24h reset to 0%!
        let mut crashed_mid = a_dir_long.clone();
        crashed_mid.mark_price = 90.0;
        crashed_mid.prev_day_price = 90.0;
        let s1_both = HashMap::from([
            (1, s1_bear[&1].clone()),
            (
                3,
                CarryMomentumMetrics {
                    asset_id: 3,
                    ..s1_bear[&1].clone()
                },
            ),
        ]);
        let ext_72h = HashMap::from([
            (1, (82.0, 100.0, 0.15)), // (100 - 85)/100 = 15% >= 12% and range_pos 0.15 <= 0.35 -> BLOCK
            (3, (78.0, 102.5, 0.50)), // (102.5 - 90)/102.5 = 12.2% >= 12% but range_pos 0.50 > 0.35 -> ALLOW
        ]);
        let ext72_out = allocate_multi_sleeve_weights_full(
            &[crashed_flat.clone(), crashed_mid],
            &s1_both,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &bear_gate,
            &cfg,
            &HashMap::new(),
            &HashMap::new(),
            &ext_72h,
            &HashSet::new(),
            0,
            &mut confirm2,
        );
        let b_sig = ext72_out.iter().find(|s| s.asset_id == 1).unwrap();
        let a_sig = ext72_out.iter().find(|s| s.asset_id == 3).unwrap();
        assert_eq!(b_sig.target_weight, 0.0);
        assert_eq!(b_sig.rebalance_action, ACTION_OVEREXTENDED_BLOCKED);
        assert!(a_sig.target_weight < 0.0);
        assert_eq!(a_sig.rebalance_action, ACTION_OPEN_SHORT);
    }

    #[test]
    fn test_v22_rebalanced_budgets_risk_tier_and_config_parsing() {
        let d = AllocatorConfig::default();
        assert_eq!(d.risk_tier, RiskTier::Standard);
        assert!((d.effective_leverage_multiplier() - 1.00).abs() < 1e-12);
        assert!((d.max_single_asset_weight - 0.15).abs() < 1e-12);
        assert!((d.s1_carry_mom_budget - 0.40).abs() < 1e-12);
        assert!((d.s2_trend_breakout_budget - 0.35).abs() < 1e-12);
        assert!((d.s3_event_reversion_budget - 0.10).abs() < 1e-12);
        assert!((d.carry_sleeve.budget - 0.15).abs() < 1e-12);
        assert_eq!(
            d.beta_neutralization_mode,
            BetaNeutralizationMode::SubspaceProjection
        );
        assert!(d.s1_residual_momentum_enabled);
        assert!((d.s1_momentum_weight - 0.55).abs() < 1e-12);
        assert!((d.s1_carry_weight - 0.45).abs() < 1e-12);
        assert!(d.s2_continuous_scoring_enabled);
        assert!(d.enable_funding_forecast_model);
        assert!(d.enable_dynamic_sleeve_allocation);
        assert_eq!(d.dynamic_sleeve_lookback_days, 90);
        assert!((d.dynamic_sleeve_shrinkage - 0.50).abs() < 1e-12);

        let mut cm = ConfigMap::new();
        cm.insert("beta_neutralization_mode", "btc_hedge_leg");
        cm.insert("s1_momentum_weight", "0.60");
        cm.insert("s1_carry_weight", "0.40");
        cm.insert("s1_residual_momentum_enabled", "false");
        cm.insert("s2_continuous_scoring_enabled", "false");
        cm.insert("enable_funding_forecast_model", "false");
        cm.insert("enable_dynamic_sleeve_allocation", "false");
        cm.insert("dynamic_sleeve_lookback_days", "60");
        cm.insert("dynamic_sleeve_shrinkage", "0.25");
        let parsed = AllocatorConfig::from_config_map(&cm);
        assert_eq!(
            parsed.beta_neutralization_mode,
            BetaNeutralizationMode::BtcHedgeLeg
        );
        assert_eq!(
            BetaNeutralizationMode::parse("beta_tilt"),
            BetaNeutralizationMode::BetaTilt
        );
        assert_eq!(
            BetaNeutralizationMode::parse("unknown"),
            BetaNeutralizationMode::SubspaceProjection
        );
        assert_eq!(
            BetaNeutralizationMode::SubspaceProjection.as_str(),
            "subspace_projection"
        );
        assert_eq!(
            BetaNeutralizationMode::BtcHedgeLeg.as_str(),
            "btc_hedge_leg"
        );
        assert_eq!(BetaNeutralizationMode::BetaTilt.as_str(), "beta_tilt");
        assert!(!parsed.s1_residual_momentum_enabled);
        assert!((parsed.s1_momentum_weight - 0.60).abs() < 1e-12);
        assert!((parsed.s1_carry_weight - 0.40).abs() < 1e-12);
        assert!(!parsed.s2_continuous_scoring_enabled);
        assert!(!parsed.enable_funding_forecast_model);
        assert!(!parsed.enable_dynamic_sleeve_allocation);
        assert_eq!(parsed.dynamic_sleeve_lookback_days, 60);
        assert!((parsed.dynamic_sleeve_shrinkage - 0.25).abs() < 1e-12);

        // Fee tier + maker rebate hydration into HysteresisConfig
        let mut fee_cm = ConfigMap::new();
        fee_cm.insert("fee_tier", "platinum");
        fee_cm.insert("backtest_maker_volume_share_pct", "3.0");
        let fee_parsed = AllocatorConfig::from_config_map(&fee_cm);
        assert!((fee_parsed.hysteresis.maker_fee_bps - (-0.3)).abs() < 1e-12);
        assert!((fee_parsed.hysteresis.taker_fee_bps - 2.8).abs() < 1e-12);

        let mut live_cm = ConfigMap::new();
        live_cm.insert("live_exchange_maker_fee_bps", "-0.2");
        live_cm.insert("live_exchange_taker_fee_bps", "2.6");
        let live_parsed = AllocatorConfig::from_config_map(&live_cm);
        assert!((live_parsed.hysteresis.maker_fee_bps - (-0.2)).abs() < 1e-12);
        assert!((live_parsed.hysteresis.taker_fee_bps - 2.6).abs() < 1e-12);
    }

    #[test]
    fn test_v22_beta_neutralization_all_three_modes_and_pair_exclusions() {
        let mut btc = test_asset(1, 50_000_000.0);
        btc.coin = "BTC".to_string();
        btc.symbol = "BTC-USDC".to_string();
        let sol = test_asset(2, 20_000_000.0);
        let eth = test_asset(3, 30_000_000.0);
        let carry_l = test_asset(4, 25_000_000.0);
        let carry_s = test_asset(5, 25_000_000.0);
        let chop_l = test_asset(6, 25_000_000.0);

        let mk_s1 = |id: i64, sym: &str, beta: f64, w: f64| CarryMomentumMetrics {
            asset_id: id,
            symbol: sym.to_string(),
            annualized_vol: 0.50,
            market_beta: beta,
            s1_mom_score: if w >= 0.0 { 0.4 } else { -0.4 },
            s1_carry_score: 0.0,
            w_s1_carry_mom: w,
            passes_quality: true,
        };
        let mk_s3_pair = |id: i64, sym: &str, w: f64, trig: &str| EventReversionMetrics {
            asset_id: id,
            symbol: sym.to_string(),
            s3_funding_zscore: 0.0,
            s3_flush_atr_mult: 0.0,
            w_s3_event_reversion: w,
            event_trigger: Some(trig.to_string()),
            passes_quality: true,
        };

        // 1. SubspaceProjection on >= 2 directional drafts achieves b'w ~ 0 while leaving carry & chop untouched
        let assets = vec![
            sol.clone(),
            eth.clone(),
            carry_l.clone(),
            carry_s.clone(),
            chop_l.clone(),
        ];
        let s1 = HashMap::from([
            (2, mk_s1(2, &sol.symbol, 1.5, 0.14)),
            (3, mk_s1(3, &eth.symbol, 1.0, 0.04)),
            (4, mk_s1(4, &carry_l.symbol, 1.2, 0.0)),
            (5, mk_s1(5, &carry_s.symbol, 1.2, 0.0)),
            (6, mk_s1(6, &chop_l.symbol, 1.1, 0.0)),
        ]);
        let s3 = HashMap::from([
            (4, mk_s3_pair(4, &carry_l.symbol, 0.08, TRIGGER_CARRY_PAIR)),
            (5, mk_s3_pair(5, &carry_s.symbol, -0.08, TRIGGER_CARRY_PAIR)),
            (
                6,
                mk_s3_pair(6, &chop_l.symbol, 0.07, TRIGGER_CHOP_CARRY_RV_PAIR),
            ),
        ]);
        let cfg_proj = AllocatorConfig {
            enable_beta_neutralization: true,
            beta_neutralization_mode: BetaNeutralizationMode::SubspaceProjection,
            max_single_asset_weight: 0.50,
            max_gross_leverage_x: 3.0,
            ..AllocatorConfig::default()
        };
        let out_proj = allocate_multi_sleeve_weights(
            &assets,
            &s1,
            &HashMap::new(),
            &s3,
            &HashMap::new(),
            &[],
            &cfg_proj,
        );
        let dir_beta: f64 = out_proj
            .iter()
            .filter(|s| s.asset_id == 2 || s.asset_id == 3)
            .map(|s| s.target_weight * s.market_beta)
            .sum();
        assert!(
            dir_beta.abs() < 1e-3,
            "SubspaceProjection directional net beta must be ~0, got {dir_beta}"
        );
        let lev = cfg_proj.effective_leverage_multiplier();
        let cl_sig = out_proj.iter().find(|s| s.asset_id == 4).unwrap();
        let cs_sig = out_proj.iter().find(|s| s.asset_id == 5).unwrap();
        let ch_sig = out_proj.iter().find(|s| s.asset_id == 6).unwrap();
        assert!((cl_sig.target_weight - round_dp(0.08 * lev, 4)).abs() < 1e-4);
        assert!((cs_sig.target_weight - round_dp(-0.08 * lev, 4)).abs() < 1e-4);
        assert!((ch_sig.target_weight - round_dp(0.07 * lev, 4)).abs() < 1e-4);

        // 2. SubspaceProjection on a 1-asset portfolio MUST NOT zero it out
        let single_s1 = HashMap::from([(2, mk_s1(2, &sol.symbol, 1.5, 0.14))]);
        let single_out = allocate_multi_sleeve_weights(
            std::slice::from_ref(&sol),
            &single_s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &cfg_proj,
        );
        assert!(
            (single_out[0].target_weight - round_dp(0.14 * lev, 4)).abs() < 1e-4,
            "1-asset portfolio must not be zeroed by SubspaceProjection, got {}",
            single_out[0].target_weight
        );

        // 3. BtcHedgeLeg offsets non-BTC directional net beta via -net_beta on BTC (clamped to max_single/lev)
        let btc_assets = vec![
            btc.clone(),
            sol.clone(),
            eth.clone(),
            carry_l.clone(),
            carry_s.clone(),
        ];
        let btc_s1 = HashMap::from([
            (1, mk_s1(1, &btc.symbol, 1.0, 0.0)),
            (2, mk_s1(2, &sol.symbol, 1.5, 0.08)), // beta = +0.12
            (3, mk_s1(3, &eth.symbol, 1.0, 0.05)), // beta = +0.05 -> total non-BTC = +0.17
        ]);
        let btc_s3 = HashMap::from([
            (4, mk_s3_pair(4, &carry_l.symbol, 0.06, TRIGGER_CARRY_PAIR)),
            (5, mk_s3_pair(5, &carry_s.symbol, -0.06, TRIGGER_CARRY_PAIR)),
        ]);
        let cfg_btc = AllocatorConfig {
            enable_beta_neutralization: true,
            beta_neutralization_mode: BetaNeutralizationMode::BtcHedgeLeg,
            max_single_asset_weight: 0.40,
            max_gross_leverage_x: 3.0,
            ..AllocatorConfig::default()
        };
        let out_btc = allocate_multi_sleeve_weights(
            &btc_assets,
            &btc_s1,
            &HashMap::new(),
            &btc_s3,
            &HashMap::new(),
            &[],
            &cfg_btc,
        );
        let btc_sig = out_btc.iter().find(|s| s.asset_id == 1).unwrap();
        assert!(
            (btc_sig.target_weight - round_dp(-0.17 * lev, 4)).abs() < 1e-3,
            "BTC hedge leg should equal -net_beta * lev ({}), got {}",
            -0.17 * lev,
            btc_sig.target_weight
        );
        let total_dir_beta: f64 = out_btc
            .iter()
            .filter(|s| s.asset_id <= 3)
            .map(|s| s.target_weight * s.market_beta)
            .sum();
        assert!(
            total_dir_beta.abs() < 1e-3,
            "BtcHedgeLeg directional portfolio beta must be ~0, got {total_dir_beta}"
        );
        // Tight single-asset cap clamps BTC hedge leg to -max_single (-0.17 -> -0.12)
        let cfg_btc_tight = AllocatorConfig {
            max_single_asset_weight: 0.12,
            ..cfg_btc.clone()
        };
        let out_btc_clamped = allocate_multi_sleeve_weights(
            &btc_assets,
            &btc_s1,
            &HashMap::new(),
            &btc_s3,
            &HashMap::new(),
            &[],
            &cfg_btc_tight,
        );
        let btc_clamped = out_btc_clamped.iter().find(|s| s.asset_id == 1).unwrap();
        assert!((btc_clamped.target_weight - (-0.12)).abs() < 1e-4);

        // 4. BetaTilt scales high-beta down and low-beta up via (avg_beta / beta).clamp(0.5, 2.0)
        let cfg_tilt = AllocatorConfig {
            enable_beta_neutralization: true,
            beta_neutralization_mode: BetaNeutralizationMode::BetaTilt,
            max_single_asset_weight: 0.50,
            max_gross_leverage_x: 3.0,
            ..AllocatorConfig::default()
        };
        let tilt_s1 = HashMap::from([
            (2, mk_s1(2, &sol.symbol, 2.0, 0.10)),
            (3, mk_s1(3, &eth.symbol, 1.0, 0.10)),
        ]);
        let out_tilt = allocate_multi_sleeve_weights(
            &[sol, eth],
            &tilt_s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &cfg_tilt,
        );
        let sol_t = out_tilt.iter().find(|s| s.asset_id == 2).unwrap();
        let eth_t = out_tilt.iter().find(|s| s.asset_id == 3).unwrap();
        assert!(
            eth_t.target_weight > sol_t.target_weight * 1.5,
            "BetaTilt must overweight low-beta ETH ({}) vs high-beta SOL ({})",
            eth_t.target_weight,
            sol_t.target_weight
        );
    }

    #[test]
    fn test_v22_portfolio_ewma_vol_and_realized_vol_override() {
        // Cold start (< 10 finite returns) -> None
        assert_eq!(compute_portfolio_ewma_vol(&[0.01; 9], 4.0, 14.0), None);
        assert_eq!(compute_portfolio_ewma_vol(&[0.01; 20], 0.0, 14.0), None);
        assert_eq!(compute_portfolio_ewma_vol(&[0.01; 20], 4.0, -1.0), None);

        // Constant +/-1% daily returns -> annualized vol = 0.01 * sqrt(365) ~ 0.19105
        let daily: Vec<f64> = (0..40)
            .map(|i| if i % 2 == 0 { 0.01 } else { -0.01 })
            .collect();
        let v_daily = compute_portfolio_ewma_vol(&daily, 24.0, 14.0).unwrap();
        let expected = 0.01 * 365.0_f64.sqrt();
        assert!(
            (v_daily - expected).abs() < 1e-6,
            "Expected {expected}, got {v_daily}"
        );

        // Regime shift: high-vol tail yields higher EWMA vol than low-vol tail
        let mut shift_up = vec![0.005; 30];
        shift_up.extend(vec![0.03; 20]);
        let mut shift_down = vec![0.03; 30];
        shift_down.extend(vec![0.005; 20]);
        assert!(
            compute_portfolio_ewma_vol(&shift_up, 24.0, 10.0).unwrap()
                > compute_portfolio_ewma_vol(&shift_down, 24.0, 10.0).unwrap()
        );

        // Allocator uses realized_portfolio_vol override when Some, falling back to single-asset vol when None
        let a = test_asset(1, 20_000_000.0);
        let s1 = HashMap::from([(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: a.symbol.clone(),
                annualized_vol: 0.60, // fallback single-asset vol -> vol_mult = 0.30/0.60 = 0.50
                market_beta: 1.0,
                s1_mom_score: 0.5,
                s1_carry_score: 0.0,
                w_s1_carry_mom: 0.10,
                passes_quality: true,
            },
        )]);
        let cfg = AllocatorConfig {
            portfolio_vol_target: 0.30,
            vol_target_min_mult: 0.40,
            vol_target_max_mult: 1.40,
            max_single_asset_weight: 0.50,
            ..AllocatorConfig::default()
        };
        let out_cold = allocate_multi_sleeve_weights_with_portfolio_vol(
            std::slice::from_ref(&a),
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &RegimeGateState::default(),
            &cfg,
            None,
        );
        let out_low_realized = allocate_multi_sleeve_weights_with_portfolio_vol(
            &[a],
            &s1,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &RegimeGateState::default(),
            &cfg,
            Some(0.25), // vol_mult = 0.30/0.25 = 1.20
        );
        assert!(
            out_low_realized[0].target_weight > out_cold[0].target_weight * 2.0,
            "Realized portfolio vol override (0.25 -> {}) must scale above single-asset fallback (0.60 -> {})",
            out_low_realized[0].target_weight,
            out_cold[0].target_weight
        );
    }

    #[test]
    fn test_v22_dynamic_sleeve_budgets_clamps_shrinkage_and_normalization() {
        let priors = [0.40, 0.35, 0.10, 0.15];

        // 1. Cold start (< 14 observations) -> returns priors unchanged
        let cold = SleeveRollingPerformance {
            sharpe: [3.0, -2.0, 2.0, 3.0],
            observations: [5, 5, 5, 5],
            lookback_days: 90,
        };
        let b_cold = compute_dynamic_sleeve_budgets(priors, &cold, 0.50);
        for i in 0..4 {
            assert!((b_cold[i] - priors[i]).abs() < 1e-6);
        }

        // 2. shrinkage = 1.0 returns priors even with strong Sharpes
        let strong_s4 = SleeveRollingPerformance {
            sharpe: [0.2, -0.5, 0.0, 2.8],
            observations: [90, 90, 90, 90],
            lookback_days: 90,
        };
        let b_prior_only = compute_dynamic_sleeve_budgets(priors, &strong_s4, 1.0);
        for i in 0..4 {
            assert!((b_prior_only[i] - priors[i]).abs() < 1e-6);
        }

        // 3. shrinkage = 0.5 tilts S4 up and S2 down, strictly inside bounds and normalized to 1.0
        let b_mid = compute_dynamic_sleeve_budgets(priors, &strong_s4, 0.50);
        assert!(b_mid[3] > priors[3], "High-Sharpe S4 must grow: {b_mid:?}");
        assert!(
            b_mid[1] < priors[1],
            "Negative-Sharpe S2 must shrink: {b_mid:?}"
        );
        assert!((b_mid.iter().sum::<f64>() - 1.0).abs() < 1e-5);
        for (i, &(lo, hi)) in DYNAMIC_SLEEVE_BUDGET_BOUNDS.iter().enumerate() {
            assert!(
                b_mid[i] >= lo - 1e-6 && b_mid[i] <= hi + 1e-6,
                "Sleeve {i} budget {} outside [{lo}, {hi}]",
                b_mid[i]
            );
        }

        // 4. Extreme Sharpes with shrinkage = 0.0 still obey all clamps AND sum to 1.0
        let extreme = SleeveRollingPerformance {
            sharpe: [10.0, -10.0, -10.0, 10.0],
            observations: [90, 90, 90, 90],
            lookback_days: 90,
        };
        let b_ext = compute_dynamic_sleeve_budgets(priors, &extreme, 0.0);
        assert!((b_ext.iter().sum::<f64>() - 1.0).abs() < 1e-5);
        for (i, &(lo, hi)) in DYNAMIC_SLEEVE_BUDGET_BOUNDS.iter().enumerate() {
            assert!(
                b_ext[i] >= lo - 1e-6 && b_ext[i] <= hi + 1e-6,
                "Extreme sleeve {i} budget {} outside [{lo}, {hi}]",
                b_ext[i]
            );
        }

        // 5. from_daily_returns computes positive Sharpe for positive drift and negative for losses
        let pos: Vec<f64> = (0..60)
            .map(|i| if i % 3 == 0 { 0.001 } else { 0.004 })
            .collect();
        let neg: Vec<f64> = (0..60)
            .map(|i| if i % 3 == 0 { -0.001 } else { -0.004 })
            .collect();
        let flat = vec![0.0; 60];
        let perf = SleeveRollingPerformance::from_daily_returns([&pos, &neg, &flat, &pos], 90);
        assert_eq!(perf.observations, [60, 60, 60, 60]);
        assert!(perf.sharpe[0] > 1.0);
        assert!(perf.sharpe[1] < -1.0);
        assert_eq!(perf.sharpe[2], 0.0);
        assert!(perf.sharpe[3] > 1.0);
    }

    #[test]
    fn test_v22_carry_leg_exit_hysteresis_bypasses_winner_lock() {
        let a = test_asset(1, 20_000_000.0);
        let cfg = AllocatorConfig::default();
        let held = HashMap::from([(
            1,
            HeldPositionContext {
                current_weight: 0.14,
                unrealized_pnl_pct: 0.02, // winning leg would normally be locked by winner hysteresis
                is_carry_pair: true,
                carry_entry_spread_bps: 3.0,
                ..Default::default()
            },
        )]);
        // Sleeve 4 stopped emitting the leg (w_s3 = 0.0) -> must immediately emit ACTION_CLOSE
        let s3_flat = HashMap::from([(
            1,
            EventReversionMetrics {
                asset_id: 1,
                symbol: a.symbol.clone(),
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s3_event_reversion: 0.0,
                event_trigger: None,
                passes_quality: true,
            },
        )]);
        let out = allocate_multi_sleeve_weights_with_context(
            &[a],
            &HashMap::new(),
            &HashMap::new(),
            &s3_flat,
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
        );
        assert_eq!(out[0].target_weight, 0.0);
        assert_eq!(out[0].rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_correlation_cluster_cap_blocks_third_correlated_entry_and_preserves_held() {
        let assets = vec![
            test_asset(1, 50_000_000.0), // fresh high-conviction correlated L1
            test_asset(2, 40_000_000.0), // fresh mid-conviction correlated L1 (should be capped)
            test_asset(3, 30_000_000.0), // fresh low-conviction correlated L1 (should be capped)
            test_asset(4, 25_000_000.0), // fresh uncorrelated independent sector (must pass)
            test_asset(5, 60_000_000.0), // already-held correlated L1 (must be preserved)
        ];
        let mk_s1 = |id: i64, w: f64| CarryMomentumMetrics {
            asset_id: id,
            symbol: format!("A{id}-USDC"),
            annualized_vol: 0.50,
            market_beta: 1.0,
            s1_mom_score: 0.70,
            s1_carry_score: 0.10,
            w_s1_carry_mom: w,
            passes_quality: true,
        };
        let s1_map = HashMap::from([
            (1, mk_s1(1, 0.14)),
            (2, mk_s1(2, 0.12)),
            (3, mk_s1(3, 0.10)),
            (4, mk_s1(4, 0.09)),
            (5, mk_s1(5, 0.13)),
        ]);
        let held = HashMap::from([(
            5,
            HeldPositionContext {
                current_weight: 0.13,
                unrealized_pnl_pct: 0.01,
                ..Default::default()
            },
        )]);

        let mut corr = HashMap::new();
        for &(a, b) in &[(1, 2), (1, 3), (1, 5), (2, 3), (2, 5), (3, 5)] {
            corr.insert(crate::correlation::corr_pair_key(a, b), 0.85);
        }
        for a in [1, 2, 3, 5] {
            corr.insert(crate::correlation::corr_pair_key(a, 4), 0.10);
        }

        let cfg = AllocatorConfig {
            corr_cluster_max_corr_threshold: 0.75,
            corr_cluster_max_same_side: 2,
            max_net_exposure_ratio_of_gross: 1.0,
            enable_beta_neutralization: false,
            enable_regime_budget_multipliers: false,
            solo_s1_max_weight: 0.0,
            ..Default::default()
        };

        let mut exit_confirm = HashMap::new();
        let out = allocate_multi_sleeve_weights_full_with_vol_and_corr(
            &assets,
            &s1_map,
            &HashMap::new(),
            &HashMap::new(),
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut exit_confirm,
            None,
            Some(&corr),
        );
        let by_id: HashMap<i64, &SleeveSignalInput> = out.iter().map(|s| (s.asset_id, s)).collect();

        // Held asset 5 preserved + highest-conviction fresh correlated asset 1 admitted (2 total in cluster)
        assert!(
            by_id[&5].target_weight > 0.05,
            "held asset 5 must remain open"
        );
        assert!(
            by_id[&1].target_weight > 0.05,
            "top fresh correlated asset 1 must be admitted"
        );
        // 3rd and 4th correlated clones (ids 2 and 3) must be blocked by the cap of 2
        assert_eq!(
            by_id[&2].target_weight, 0.0,
            "3rd correlated same-side asset 2 must be blocked"
        );
        assert_eq!(
            by_id[&3].target_weight, 0.0,
            "4th correlated same-side asset 3 must be blocked"
        );
        // Uncorrelated independent asset 4 must be admitted
        assert!(
            by_id[&4].target_weight > 0.05,
            "independent sector asset 4 must be admitted"
        );
    }

    #[test]
    fn test_tradfi_s5_bypasses_crypto_regime_chop_solo_cap_while_obeying_caps_and_cooldown() {
        let mut nvda = test_asset(101, 25_000_000.0);
        nvda.coin = "xyz:NVDA".to_string();
        nvda.symbol = "xyz:NVDA-USDC".to_string();
        let mut amd = test_asset(102, 20_000_000.0);
        amd.coin = "xyz:AMD".to_string();
        amd.symbol = "xyz:AMD-USDC".to_string();
        let mut gold = test_asset(103, 18_000_000.0);
        gold.coin = "xyz:GOLD".to_string();
        gold.symbol = "xyz:GOLD-USDC".to_string();
        let btc = test_asset(1, 50_000_000.0);

        let mut s1_map = HashMap::new();
        s1_map.insert(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: btc.symbol.clone(),
                annualized_vol: 0.50,
                market_beta: 1.0,
                s1_mom_score: 0.40,
                s1_carry_score: 0.20,
                w_s1_carry_mom: 0.14,
                passes_quality: true,
            },
        );
        let mut s3_map = HashMap::new();
        for (aid, sym, w) in [
            (101, "xyz:NVDA-USDC", 0.22), // exceeds max_single=0.15 so single-asset cap is tested
            (102, "xyz:AMD-USDC", 0.10),  // on cooldown
            (103, "xyz:GOLD-USDC", 0.12), // held long in RotationalChop
        ] {
            s3_map.insert(
                aid,
                EventReversionMetrics {
                    asset_id: aid,
                    symbol: sym.to_string(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: w,
                    event_trigger: Some(TRIGGER_TRADFI_REV_CARRY.to_string()),
                    passes_quality: true,
                },
            );
        }

        let mut held = HashMap::new();
        held.insert(
            103,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: 0.0,
                ..Default::default()
            },
        );

        let cooldowns = vec![CooldownAssetView {
            cooldown_id: 1,
            asset_id: 102,
            symbol: "xyz:AMD-USDC".to_string(),
            coin: "xyz:AMD".to_string(),
            cooldown_type: "STOP_OUT".to_string(),
            reason: "stop".to_string(),
            triggered_at_ms: 1_700_000_000_000,
            expires_at_ms: 1_700_003_600_000,
            remaining_seconds: 3600,
            updated_at_ms: 1_700_000_000_000,
        }];

        // Crypto regime blocks ALL longs (BearContraction) AND has low regime mults + solo_s1 cap
        let bear_gate = RegimeGateState {
            regime: MarketRegime::BearContraction,
            regime_label: "BEAR_CONTRACTION".to_string(),
            breadth_bull: 0.20,
            eligible_coin_count: 10,
            block_new_longs: true,
            block_new_shorts: false,
            long_weight_mult: 0.25,
            short_weight_mult: 1.0,
            ..RegimeGateState::default()
        };
        let cfg = AllocatorConfig {
            max_single_asset_weight: 0.15,
            max_gross_leverage_x: 1.00,
            enable_regime_budget_multipliers: true,
            solo_s1_max_weight: 0.04,
            chop_exit_counter_breadth_directional: true,
            ..AllocatorConfig::default()
        };

        let out = allocate_multi_sleeve_weights_with_context(
            &[btc, nvda, amd, gold],
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &held,
            &cooldowns,
            &bear_gate,
            &cfg,
        );
        let by_id: HashMap<i64, &SleeveSignalInput> = out.iter().map(|s| (s.asset_id, s)).collect();

        // Native crypto BTC long is blocked by BearContraction
        assert_eq!(by_id[&1].target_weight, 0.0);
        assert_eq!(by_id[&1].rebalance_action, ACTION_REGIME_BLOCKED);

        // xyz:NVDA bypasses BearContraction + regime mult + solo_s1_max_weight, capped cleanly at max_single=0.15
        assert!((by_id[&101].target_weight - 0.15).abs() < 1e-6);
        assert_eq!(by_id[&101].rebalance_action, ACTION_OPEN_LONG);

        // xyz:AMD still respects active cooldown
        assert_eq!(by_id[&102].target_weight, 0.0);
        assert_eq!(by_id[&102].rebalance_action, ACTION_COOLDOWN_BLOCKED);

        // Held xyz:GOLD is NOT forced closed by BearContraction
        assert!((by_id[&103].target_weight - 0.12).abs() < 1e-6);
        assert_eq!(by_id[&103].rebalance_action, ACTION_HOLD);
    }

    #[test]
    fn test_tradfi_early_loser_invalidation_independent_of_crypto_and_shock_emergency() {
        let btc = test_asset(1, 50_000_000.0);
        let mut nvda = test_asset(101, 25_000_000.0);
        nvda.coin = "xyz:NVDA".to_string();
        nvda.symbol = "xyz:NVDA-USDC".to_string();
        let mut gold = test_asset(102, 20_000_000.0);
        gold.coin = "xyz:GOLD".to_string();
        gold.symbol = "xyz:GOLD-USDC".to_string();
        let mut oil = test_asset(103, 20_000_000.0);
        oil.coin = "xyz:BRENTOIL".to_string();
        oil.symbol = "xyz:BRENTOIL-USDC".to_string();

        let s1_map = HashMap::from([(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: btc.symbol.clone(),
                annualized_vol: 0.50,
                market_beta: 1.0,
                s1_mom_score: -0.04,
                s1_carry_score: 0.05,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        )]);
        let s3_map = HashMap::from([
            (
                101,
                EventReversionMetrics {
                    asset_id: 101,
                    symbol: nvda.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                },
            ),
            (
                102,
                EventReversionMetrics {
                    asset_id: 102,
                    symbol: gold.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                },
            ),
            (
                103,
                EventReversionMetrics {
                    asset_id: 103,
                    symbol: oil.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: -2.75, // triggers tradfi_shock_emergency on held LONG
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                },
            ),
        ]);
        let held = HashMap::from([
            (
                1,
                HeldPositionContext {
                    current_weight: 0.12,
                    unrealized_pnl_pct: -0.008, // loser, but crypto early_loser_invalidation_enabled=false
                    entry_r0_pct: 0.02,
                    ..Default::default()
                },
            ),
            (
                101,
                HeldPositionContext {
                    current_weight: 0.05,
                    unrealized_pnl_pct: -0.008,
                    entry_r0_pct: 0.02,
                    ..Default::default()
                },
            ),
            (
                102,
                HeldPositionContext {
                    current_weight: -0.05,
                    unrealized_pnl_pct: -0.008,
                    entry_r0_pct: 0.02,
                    ..Default::default()
                },
            ),
            (
                103,
                HeldPositionContext {
                    current_weight: 0.05,
                    unrealized_pnl_pct: 0.001, // non-loser, but shock <= -2.5 bypasses confirm_bars=2
                    entry_r0_pct: 0.02,
                    ..Default::default()
                },
            ),
        ]);
        let s5_comp = HashMap::from([
            (101, -0.04), // held long soft-invalidated (< 0.0)
            (102, 0.04),  // held short soft-invalidated (> 0.0)
            (103, 0.02),  // below sup_thresh, shock emergency closes immediately
        ]);

        let mut cfg = AllocatorConfig {
            signal_exit_confirm_bars: 2,
            tradfi_signal_exit_confirm_bars: 1,
            ..AllocatorConfig::default()
        };
        cfg.hysteresis.early_loser_invalidation_enabled = false;
        cfg.hysteresis.tradfi_early_loser_invalidation_enabled = true;
        cfg.tradfi_sleeve.enabled = true;

        let mut exit_confirm = HashMap::new();
        let bar_ts = HashMap::from([(1, 1000), (101, 1000), (102, 1000), (103, 1000)]);
        let out = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[btc.clone(), nvda.clone(), gold.clone(), oil.clone()],
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut exit_confirm,
            None,
            None,
            Some(&s5_comp),
        );
        let by_id: HashMap<i64, &SleeveSignalInput> = out.iter().map(|s| (s.asset_id, s)).collect();

        // Crypto loser stays held (early_loser_invalidation_enabled = false & confirm_bars = 2)
        assert_eq!(by_id[&1].rebalance_action, ACTION_HOLD);
        assert!(by_id[&1].target_weight > 0.0);

        // TradFi losers & shock emergency close immediately on bar 1!
        assert_eq!(by_id[&101].rebalance_action, ACTION_CLOSE);
        assert_eq!(by_id[&101].target_weight, 0.0);
        assert_eq!(by_id[&102].rebalance_action, ACTION_CLOSE);
        assert_eq!(by_id[&102].target_weight, 0.0);
        assert_eq!(by_id[&103].rebalance_action, ACTION_CLOSE);
        assert_eq!(by_id[&103].target_weight, 0.0);

        // Even with tradfi_signal_exit_confirm_bars = 2, hard invalidation (<= -rev_thresh) and
        // tradfi_shock_emergency (<= -2.5 ATR) bypass confirm_bars on bar 1!
        cfg.tradfi_signal_exit_confirm_bars = 2;
        let s5_comp_hard = HashMap::from([
            (101, -0.10), // hard-invalidated (<= -0.08)
            (102, 0.10),  // hard-invalidated (>= 0.08)
            (103, 0.02),  // shock emergency
        ]);
        let mut exit_confirm_hard = HashMap::new();
        let out_hard = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[btc, nvda, gold, oil],
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut exit_confirm_hard,
            None,
            None,
            Some(&s5_comp_hard),
        );
        let hard_by_id: HashMap<i64, &SleeveSignalInput> =
            out_hard.iter().map(|s| (s.asset_id, s)).collect();
        assert_eq!(hard_by_id[&101].rebalance_action, ACTION_CLOSE);
        assert_eq!(hard_by_id[&102].rebalance_action, ACTION_CLOSE);
        assert_eq!(hard_by_id[&103].rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_tradfi_confirm_bars_1_while_crypto_confirm_bars_2() {
        let btc = test_asset(1, 50_000_000.0);
        let mut nvda = test_asset(101, 25_000_000.0);
        nvda.coin = "xyz:NVDA".to_string();
        nvda.symbol = "xyz:NVDA-USDC".to_string();

        let s1_map = HashMap::from([(
            1,
            CarryMomentumMetrics {
                asset_id: 1,
                symbol: btc.symbol.clone(),
                annualized_vol: 0.50,
                market_beta: 1.0,
                s1_mom_score: 0.0,
                s1_carry_score: 0.0,
                w_s1_carry_mom: 0.0,
                passes_quality: true,
            },
        )]);
        let s3_map = HashMap::from([(
            101,
            EventReversionMetrics {
                asset_id: 101,
                symbol: nvda.symbol.clone(),
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s3_event_reversion: 0.0,
                event_trigger: None,
                passes_quality: true,
            },
        )]);
        let held = HashMap::from([
            (
                1,
                HeldPositionContext {
                    current_weight: 0.12,
                    unrealized_pnl_pct: 0.001, // neutral band, not loser/winner
                    ..Default::default()
                },
            ),
            (
                101,
                HeldPositionContext {
                    current_weight: 0.05,
                    unrealized_pnl_pct: 0.001,
                    ..Default::default()
                },
            ),
        ]);
        let s5_comp = HashMap::from([(101, 0.0)]);

        let mut cfg = AllocatorConfig {
            signal_exit_confirm_bars: 2,
            tradfi_signal_exit_confirm_bars: 1,
            ..AllocatorConfig::default()
        };
        cfg.tradfi_sleeve.enabled = true;

        let mut exit_confirm = HashMap::new();
        let bar_ts1 = HashMap::from([(1, 1000), (101, 1000)]);
        let out1 = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[btc.clone(), nvda.clone()],
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts1,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut exit_confirm,
            None,
            None,
            Some(&s5_comp),
        );
        let b1: HashMap<i64, &SleeveSignalInput> = out1.iter().map(|s| (s.asset_id, s)).collect();
        assert_eq!(b1[&1].rebalance_action, ACTION_HOLD, "Crypto waits 2 bars");
        assert_eq!(
            b1[&101].rebalance_action, ACTION_CLOSE,
            "TradFi closes on bar 1"
        );

        // Bar 2: crypto confirms close
        let bar_ts2 = HashMap::from([(1, 2000), (101, 2000)]);
        let out2 = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[btc, nvda],
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts2,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut exit_confirm,
            None,
            None,
            Some(&s5_comp),
        );
        let b2: HashMap<i64, &SleeveSignalInput> = out2.iter().map(|s| (s.asset_id, s)).collect();
        assert_eq!(b2[&1].rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_tradfi_allocator_isolation_vol_corr_prune_cap_and_tradfi_budget() {
        // 1. vol_num/vol_den isolation + corr_cluster isolation + prune_cap isolation + TradFi budget cap
        let mut assets = Vec::new();
        let mut s1_map = HashMap::new();
        // 14 crypto assets (> prune_cap=12 when max_open_positions=6), all with annualized_vol=0.60
        for i in 1..=14_i64 {
            let a = test_asset(i, 50_000_000.0 - (i as f64) * 1_000_000.0);
            s1_map.insert(
                i,
                CarryMomentumMetrics {
                    asset_id: i,
                    symbol: a.symbol.clone(),
                    annualized_vol: 0.60,
                    market_beta: 1.0,
                    s1_mom_score: 0.50,
                    s1_carry_score: 0.10,
                    w_s1_carry_mom: 0.05,
                    passes_quality: true,
                },
            );
            assets.push(a);
        }

        // 3 HIP-3 TradFi assets with low annualized_vol=0.08 and corr=0.90 to crypto ids 1 & 2
        let mut s3_map = HashMap::new();
        let mut corr = HashMap::new();
        for (idx, coin) in [(101_i64, "xyz:NVDA"), (102, "xyz:EUR"), (103, "xyz:GOLD")] {
            let mut a = test_asset(idx, 10_000_000.0);
            a.coin = coin.to_string();
            a.symbol = format!("{coin}-USDC");
            s1_map.insert(
                idx,
                CarryMomentumMetrics {
                    asset_id: idx,
                    symbol: a.symbol.clone(),
                    annualized_vol: 0.08,
                    market_beta: 0.25,
                    s1_mom_score: 0.0,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: 0.0,
                    passes_quality: true,
                },
            );
            s3_map.insert(
                idx,
                EventReversionMetrics {
                    asset_id: idx,
                    symbol: a.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.06, // sum = 0.18 > budget 0.12
                    event_trigger: Some(TRIGGER_TRADFI_REV_CARRY.to_string()),
                    passes_quality: true,
                },
            );
            assets.push(a);
            corr.insert(crate::correlation::corr_pair_key(idx, 1), 0.90);
            corr.insert(crate::correlation::corr_pair_key(idx, 2), 0.90);
        }

        let mut cfg = AllocatorConfig {
            max_open_positions: 6, // prune_cap = 12
            max_single_asset_weight: 0.18,
            max_gross_leverage_x: 2.50,
            portfolio_vol_target: 0.30, // vol_mult = 0.30 / 0.60 = 0.50 (unless TradFi 0.08 pollutes vol_num!)
            vol_target_min_mult: 0.40,
            vol_target_max_mult: 1.40,
            corr_cluster_max_corr_threshold: 0.75,
            corr_cluster_max_same_side: 2,
            enable_beta_neutralization: false,
            enable_regime_budget_multipliers: false,
            solo_s1_max_weight: 0.0,
            ..AllocatorConfig::default()
        };
        cfg.tradfi_sleeve.enabled = true;
        cfg.tradfi_sleeve.budget = 0.12;

        // Baseline pure crypto (first 14 assets)
        let mut ec_crypto = HashMap::new();
        let crypto_only = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &assets[..14],
            &s1_map,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &RegimeGateState::default(),
            &cfg,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut ec_crypto,
            None,
            Some(&corr),
            None,
        );
        let mut ec_comb = HashMap::new();
        let combined = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &assets,
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &HashMap::new(),
            &[],
            &RegimeGateState::default(),
            &cfg,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut ec_comb,
            None,
            Some(&corr),
            None,
        );

        let crypto_map: HashMap<i64, f64> = crypto_only
            .iter()
            .map(|s| (s.asset_id, s.target_weight))
            .collect();
        let comb_map: HashMap<i64, f64> = combined
            .iter()
            .map(|s| (s.asset_id, s.target_weight))
            .collect();

        // Every single crypto asset weight is bit-for-bit identical (vol_num, corr_cluster, prune_cap isolated!)
        for id in 1..=14_i64 {
            assert!(
                (crypto_map[&id] - comb_map[&id]).abs() < 1e-12,
                "Crypto id={id} weight changed from {} to {}",
                crypto_map[&id],
                comb_map[&id]
            );
        }
        // Top 12 crypto kept, 13 & 14 pruned, while ALL 3 TradFi drafts survive prune_cap!
        assert_eq!(comb_map[&13], 0.0);
        assert_eq!(comb_map[&14], 0.0);
        for tid in [101_i64, 102, 103] {
            assert!(
                comb_map[&tid] > 0.0,
                "TradFi id={tid} must survive prune_cap and crypto corr_cluster"
            );
        }

        // Now verify TradFi gross budget cap keeps raw TradFi sum (0.18) capped to tradfi_sleeve.budget*lev_mult (0.12)
        // cleanly even when crypto vol_mult shifts to 1.20.
        let mut cfg_hi_vol = cfg.clone();
        cfg_hi_vol.portfolio_vol_target = 0.72; // crypto vol_mult = 0.72 / 0.60 = 1.20; TradFi keeps eff_vol_mult = 1.0 -> 0.18 > 0.12
        let mut ec_hi = HashMap::new();
        let out_hi = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &assets,
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &HashMap::new(),
            &[],
            &RegimeGateState::default(),
            &cfg_hi_vol,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut ec_hi,
            None,
            Some(&corr),
            None,
        );
        let tradfi_gross: f64 = out_hi
            .iter()
            .filter(|s| is_hip3_tradfi_coin(&s.coin))
            .map(|s| s.target_weight.abs())
            .sum();
        assert!(
            (0.119..=0.12 + 1e-4).contains(&tradfi_gross),
            "TradFi gross must be capped to budget*lev_mult=0.12, got {tradfi_gross}"
        );
    }

    #[test]
    fn test_tradfi_round2a_defaults_and_gated_shock_emergency() {
        let def_alloc = AllocatorConfig::default();
        assert_eq!(def_alloc.tradfi_signal_exit_confirm_bars, 2);
        assert!(!def_alloc.hysteresis.tradfi_early_loser_invalidation_enabled);
        let parsed = AllocatorConfig::from_config_map(&aegis_core::ConfigMap::from_defaults());
        assert_eq!(parsed.tradfi_signal_exit_confirm_bars, 2);
        assert!(!parsed.hysteresis.tradfi_early_loser_invalidation_enabled);

        let mut nvda = test_asset(101, 25_000_000.0);
        nvda.coin = "xyz:NVDA".to_string();
        nvda.symbol = "xyz:NVDA-USDC".to_string();
        let mut oil = test_asset(102, 20_000_000.0);
        oil.coin = "xyz:BRENTOIL".to_string();
        oil.symbol = "xyz:BRENTOIL-USDC".to_string();

        let s3_map = HashMap::from([
            (
                101,
                EventReversionMetrics {
                    asset_id: 101,
                    symbol: nvda.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                },
            ),
            (
                102,
                EventReversionMetrics {
                    asset_id: 102,
                    symbol: oil.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: -2.75, // shock <= -2.5, gated off when tradfi_early_loser_invalidation_enabled = false
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                },
            ),
        ]);
        let held = HashMap::from([
            (
                101,
                HeldPositionContext {
                    current_weight: 0.05,
                    unrealized_pnl_pct: -0.008,
                    entry_r0_pct: 0.02,
                    ..Default::default()
                },
            ),
            (
                102,
                HeldPositionContext {
                    current_weight: 0.05,
                    unrealized_pnl_pct: 0.001,
                    entry_r0_pct: 0.02,
                    ..Default::default()
                },
            ),
        ]);
        let s5_comp = HashMap::from([(101, -0.04), (102, 0.02)]);

        let mut cfg = AllocatorConfig::default();
        cfg.tradfi_sleeve.enabled = true;

        let mut exit_confirm = HashMap::new();
        let bar_ts1 = HashMap::from([(101, 1000), (102, 1000)]);
        let out1 = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[nvda.clone(), oil.clone()],
            &HashMap::new(),
            &HashMap::new(),
            &s3_map,
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts1,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut exit_confirm,
            None,
            None,
            Some(&s5_comp),
        );
        let b1: HashMap<i64, &SleeveSignalInput> = out1.iter().map(|s| (s.asset_id, s)).collect();
        assert_eq!(
            b1[&101].rebalance_action, ACTION_HOLD,
            "TradFi loser waits 2 confirm bars when early loser invalidation is off"
        );
        assert_eq!(
            b1[&102].rebalance_action, ACTION_HOLD,
            "TradFi shock emergency is gated off by tradfi_early_loser_invalidation_enabled=false"
        );

        let bar_ts2 = HashMap::from([(101, 2000), (102, 2000)]);
        let out2 = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[nvda, oil],
            &HashMap::new(),
            &HashMap::new(),
            &s3_map,
            &held,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &bar_ts2,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut exit_confirm,
            None,
            None,
            Some(&s5_comp),
        );
        let b2: HashMap<i64, &SleeveSignalInput> = out2.iter().map(|s| (s.asset_id, s)).collect();
        assert_eq!(b2[&101].rebalance_action, ACTION_CLOSE);
        assert_eq!(b2[&102].rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_tradfi_round3_vol_mult_exemption_and_min_delta_hysteresis() {
        let btc = test_asset(1, 50_000_000.0);
        let eth = test_asset(2, 40_000_000.0);
        let mut nvda = test_asset(101, 25_000_000.0);
        nvda.coin = "xyz:NVDA".to_string();
        nvda.symbol = "xyz:NVDA-USDC".to_string();
        let mut slv = test_asset(102, 20_000_000.0);
        slv.coin = "xyz:SLV".to_string();
        slv.symbol = "xyz:SLV-USDC".to_string();
        let mut gold = test_asset(103, 20_000_000.0);
        gold.coin = "xyz:GOLD".to_string();
        gold.symbol = "xyz:GOLD-USDC".to_string();

        let s1_map = HashMap::from([
            (
                1,
                CarryMomentumMetrics {
                    asset_id: 1,
                    symbol: btc.symbol.clone(),
                    annualized_vol: 0.60,
                    market_beta: 1.0,
                    s1_mom_score: 0.50,
                    s1_carry_score: 0.10,
                    w_s1_carry_mom: 0.05, // 0.05 * 0.40 = 0.020 < eff_min_delta(0.025) -> HOLD
                    passes_quality: true,
                },
            ),
            (
                2,
                CarryMomentumMetrics {
                    asset_id: 2,
                    symbol: eth.symbol.clone(),
                    annualized_vol: 0.60,
                    market_beta: 1.0,
                    s1_mom_score: 0.60,
                    s1_carry_score: 0.10,
                    w_s1_carry_mom: 0.08, // 0.08 * 0.40 = 0.032 >= eff_min_delta(0.025) -> OPEN_LONG
                    passes_quality: true,
                },
            ),
            (
                101,
                CarryMomentumMetrics {
                    asset_id: 101,
                    symbol: nvda.symbol.clone(),
                    annualized_vol: 0.25,
                    market_beta: 0.20,
                    s1_mom_score: 0.0,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: 0.0,
                    passes_quality: true,
                },
            ),
            (
                102,
                CarryMomentumMetrics {
                    asset_id: 102,
                    symbol: slv.symbol.clone(),
                    annualized_vol: 0.25,
                    market_beta: 0.20,
                    s1_mom_score: 0.0,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: 0.0,
                    passes_quality: true,
                },
            ),
            (
                103,
                CarryMomentumMetrics {
                    asset_id: 103,
                    symbol: gold.symbol.clone(),
                    annualized_vol: 0.20,
                    market_beta: 0.10,
                    s1_mom_score: 0.0,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: 0.0,
                    passes_quality: true,
                },
            ),
        ]);
        let s3_map = HashMap::from([
            (
                101,
                EventReversionMetrics {
                    asset_id: 101,
                    symbol: nvda.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.020, // in [0.015, 0.040], clears tradfi_min_delta=0.010
                    event_trigger: Some(TRIGGER_TRADFI_REV_CARRY.to_string()),
                    passes_quality: true,
                },
            ),
            (
                102,
                EventReversionMetrics {
                    asset_id: 102,
                    symbol: slv.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.038,
                    event_trigger: Some(TRIGGER_TRADFI_REV_CARRY.to_string()),
                    passes_quality: true,
                },
            ),
            (
                103,
                EventReversionMetrics {
                    asset_id: 103,
                    symbol: gold.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.025, // |0.025 - 0.040| = 0.015 >= tradfi_min_delta(0.010)
                    event_trigger: Some(TRIGGER_TRADFI_REV_CARRY.to_string()),
                    passes_quality: true,
                },
            ),
        ]);

        let mut cfg = AllocatorConfig {
            portfolio_vol_target: 0.30, // with realized_vol=0.90 -> 0.333 clamped to vol_target_min_mult=0.40
            vol_target_min_mult: 0.40,
            vol_target_max_mult: 1.40,
            min_rebalance_delta_weight: 0.025,
            max_single_asset_weight: 0.18,
            enable_beta_neutralization: false,
            enable_regime_budget_multipliers: false,
            solo_s1_max_weight: 0.0,
            ..AllocatorConfig::default()
        };
        cfg.tradfi_sleeve.enabled = true;
        cfg.tradfi_sleeve.budget = 0.12;
        cfg.tradfi_sleeve.max_positions = 3; // tradfi_slot_w=0.04 -> tradfi_min_delta=0.010

        // 1. Crypto baseline with vol_mult = 0.40
        let mut ec_crypto = HashMap::new();
        let crypto_out = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[btc.clone(), eth.clone()],
            &s1_map,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            &RegimeGateState::default(),
            &cfg,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut ec_crypto,
            Some(0.90),
            None,
            None,
        );
        let c_map: HashMap<i64, &SleeveSignalInput> =
            crypto_out.iter().map(|s| (s.asset_id, s)).collect();
        assert!((c_map[&1].target_weight - 0.020).abs() < 1e-9);
        assert_eq!(c_map[&1].rebalance_action, ACTION_HOLD);
        assert!((c_map[&2].target_weight - 0.032).abs() < 1e-9);
        assert_eq!(c_map[&2].rebalance_action, ACTION_OPEN_LONG);

        // 2. Combined with low-profit held xyz:GOLD (triggers R14-W2 reduce suppression at 0.015 >= tradfi_min_delta)
        let held_low_pnl = HashMap::from([(
            103,
            HeldPositionContext {
                current_weight: 0.040,
                unrealized_pnl_pct: 0.0005, // < 14bps breakeven hurdle
                ..Default::default()
            },
        )]);
        let s5_comp = HashMap::from([(101, 0.35), (102, 0.50), (103, 0.30)]);
        let mut ec_comb = HashMap::new();
        let comb_out = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[
                btc.clone(),
                eth.clone(),
                nvda.clone(),
                slv.clone(),
                gold.clone(),
            ],
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &held_low_pnl,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut ec_comb,
            Some(0.90),
            None,
            Some(&s5_comp),
        );
        let m_map: HashMap<i64, &SleeveSignalInput> =
            comb_out.iter().map(|s| (s.asset_id, s)).collect();

        // Non-TradFi assets remain bit-for-bit identical!
        for cid in [1_i64, 2] {
            assert!((m_map[&cid].target_weight - c_map[&cid].target_weight).abs() < 1e-12);
            assert_eq!(m_map[&cid].rebalance_action, c_map[&cid].rebalance_action);
        }

        // S5 TradFi exempt from vol_mult=0.40 and uses tradfi_min_delta=0.010 -> opens cleanly!
        assert!((m_map[&101].target_weight - 0.020).abs() < 1e-9);
        assert_eq!(m_map[&101].rebalance_action, ACTION_OPEN_LONG);
        assert!((m_map[&102].target_weight - 0.038).abs() < 1e-9);
        assert_eq!(m_map[&102].rebalance_action, ACTION_OPEN_LONG);
        // R14-W2 suppresses calm fee-losing trim (0.015 >= tradfi_min_delta)
        assert!((m_map[&103].target_weight - 0.040).abs() < 1e-9);
        assert_eq!(m_map[&103].rebalance_action, ACTION_HOLD);

        // 3. When held TradFi clears breakeven edge (+0.010), 0.015 >= tradfi_min_delta emits ACTION_REDUCE!
        let held_prof = HashMap::from([(
            103,
            HeldPositionContext {
                current_weight: 0.040,
                unrealized_pnl_pct: 0.010,
                ..Default::default()
            },
        )]);
        let mut ec_prof = HashMap::new();
        let prof_out = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            &[btc, eth, nvda, slv, gold],
            &s1_map,
            &HashMap::new(),
            &s3_map,
            &held_prof,
            &[],
            &RegimeGateState::default(),
            &cfg,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            0,
            &mut ec_prof,
            Some(0.90),
            None,
            Some(&s5_comp),
        );
        let p_map: HashMap<i64, &SleeveSignalInput> =
            prof_out.iter().map(|s| (s.asset_id, s)).collect();
        assert!((p_map[&103].target_weight - 0.025).abs() < 1e-9);
        assert_eq!(p_map[&103].rebalance_action, ACTION_REDUCE);
    }
}
