//! Sleeve 5: HIP-3 TradFi Pullback/Trend/Reversion & Carry Sleeve (`aegis-signals::tradfi_sleeve`).
//!
//! Operates strictly on eligible HIP-3 TradFi perpetuals (e.g. TradeXYZ `xyz:NVDA`, `xyz:SP500`,
//! `xyz:EUR`, `xyz:GOLD`, `xyz:BRENTOIL`) identified via [`aegis_core::is_hip3_tradfi_coin`]:
//! - Active-bar filtering (`is_active_tradfi_bar`) so closed-session flat bars do not dilute
//!   realized volatility or 1d/7d/21d lookbacks, plus weekend entry blocking (`Fri 21:00..Sun 22:00 UTC`).
//! - Three configurable signal modes (`pullback_carry` default, `trend_carry`, `reversion_carry`)
//!   with 7d/21d medium-horizon trend, Kaufman ER24 regime gating, and ATR shock vetoes.
//! - 24-hour expected funding carry (`(-(expected_funding_hourly - 0.0000125) / 0.00015).tanh()`).
//! - Inverse-volatility scaling with `sizing_vol_floor` (`0.15`), edge-to-cost gating, non-forced
//!   slot/conviction budget scaling, and iterative single-weight capping (`max_single_weight`).
//! - Causal 30d pairwise correlation cluster cap via [`crate::correlation::select_diversified_candidates`].
//! - Gross weight merged into the S3 weight channel with `event_trigger = Some("TRADFI_REV_CARRY")`
//!   so MariaDB schema stays migration-free.

use crate::correlation::select_diversified_candidates;
use crate::features::{
    compute_finite_atr_core, compute_funding_ewma_wall_clock, compute_funding_expected_hourly,
    ema_step, fallback_beta, CycleFeatureCache, PrecomputedAssetFeatures,
};
use crate::liquidity::{
    default_passes_quality, evaluate_asset_liquidity_quality_with_tradfi_floor,
    ATR_LOOKBACK_PERIOD, DEFAULT_TRADFI_MIN_RAW_ATR_BPS,
};
use aegis_core::indicators::infer_bar_hours;
use aegis_core::{is_hip3_tradfi_coin, round_dp, ConfigMap, ExchangeAsset, OhlcvBar};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const TRIGGER_TRADFI_REV_CARRY: &str = "TRADFI_REV_CARRY";

/// Annualized volatility floor for Sleeve 5 TradFi realized vol estimation (FX/Index hygiene).
pub const TRADFI_VOL_FLOOR: f64 = 0.08;
const TRADFI_VOL_CAP: f64 = 3.20;
const MS_PER_YEAR: f64 = 365.0 * 86_400_000.0;
const MAX_VALID_BAR_LOG_RETURN: f64 = 1.10;

/// Signal construction mode for Sleeve 5 HIP-3 TradFi (`tradfi_signal_mode`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TradFiSignalMode {
    PullbackCarry,
    #[default]
    TrendCarry,
    ReversionCarry,
}

impl TradFiSignalMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pullback_carry" => Self::PullbackCarry,
            "reversion_carry" => Self::ReversionCarry,
            _ => Self::TrendCarry,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PullbackCarry => "pullback_carry",
            Self::TrendCarry => "trend_carry",
            Self::ReversionCarry => "reversion_carry",
        }
    }
}

/// Configuration for Sleeve 5 (HIP-3 TradFi Pullback/Trend/Reversion & Carry).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct TradFiSleeveConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_s5_budget")]
    pub budget: f64,
    #[serde(default = "default_reversion_weight")]
    pub reversion_weight: f64,
    #[serde(default = "default_carry_weight")]
    pub carry_weight: f64,
    #[serde(default = "default_trend_7d_weight")]
    pub trend_7d_weight: f64,
    #[serde(default = "default_max_positions")]
    pub max_positions: usize,
    #[serde(default = "default_min_raw_atr_bps")]
    pub min_raw_atr_bps: f64,
    #[serde(default = "default_min_open_interest_usdc")]
    pub min_open_interest_usdc: f64,
    #[serde(default)]
    pub signal_mode: TradFiSignalMode,
    #[serde(default = "default_entry_min_composite")]
    pub entry_min_composite: f64,
    #[serde(default = "default_hold_min_composite")]
    pub hold_min_composite: f64,
    #[serde(default = "default_shock_veto_atr")]
    pub shock_veto_atr: f64,
    #[serde(default = "default_sizing_vol_floor")]
    pub sizing_vol_floor: f64,
    #[serde(default = "default_max_single_weight")]
    pub max_single_weight: f64,
    #[serde(default = "default_min_edge_to_cost_mult")]
    pub min_edge_to_cost_mult: f64,
    #[serde(default = "default_true")]
    pub block_weekend_entries: bool,
}

fn default_true() -> bool {
    true
}

fn default_s5_budget() -> f64 {
    0.20
}

fn default_reversion_weight() -> f64 {
    0.45
}

fn default_carry_weight() -> f64 {
    0.30
}

fn default_trend_7d_weight() -> f64 {
    0.25
}

fn default_max_positions() -> usize {
    4
}

fn default_min_raw_atr_bps() -> f64 {
    DEFAULT_TRADFI_MIN_RAW_ATR_BPS
}

fn default_min_open_interest_usdc() -> f64 {
    15_000_000.0
}

fn default_entry_min_composite() -> f64 {
    0.20
}

fn default_hold_min_composite() -> f64 {
    0.06
}

fn default_shock_veto_atr() -> f64 {
    2.25
}

fn default_sizing_vol_floor() -> f64 {
    0.15
}

fn default_max_single_weight() -> f64 {
    0.06
}

fn default_min_edge_to_cost_mult() -> f64 {
    2.5
}

impl Default for TradFiSleeveConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            budget: default_s5_budget(),
            reversion_weight: default_reversion_weight(),
            carry_weight: default_carry_weight(),
            trend_7d_weight: default_trend_7d_weight(),
            max_positions: default_max_positions(),
            min_raw_atr_bps: default_min_raw_atr_bps(),
            min_open_interest_usdc: default_min_open_interest_usdc(),
            signal_mode: TradFiSignalMode::TrendCarry,
            entry_min_composite: default_entry_min_composite(),
            hold_min_composite: default_hold_min_composite(),
            shock_veto_atr: default_shock_veto_atr(),
            sizing_vol_floor: default_sizing_vol_floor(),
            max_single_weight: default_max_single_weight(),
            min_edge_to_cost_mult: default_min_edge_to_cost_mult(),
            block_weekend_entries: true,
        }
    }
}

impl TradFiSleeveConfig {
    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        Self {
            enabled: cfg.get_bool("enable_hip3_xyz_tradfi", false),
            budget: cfg.get_f64("s5_tradfi_budget", 0.20).clamp(0.0, 1.50),
            reversion_weight: cfg.get_f64("tradfi_reversion_weight", 0.45).clamp(0.0, 1.0),
            carry_weight: cfg.get_f64("tradfi_carry_weight", 0.30).clamp(0.0, 1.0),
            trend_7d_weight: cfg.get_f64("tradfi_trend_7d_weight", 0.25).clamp(0.0, 1.0),
            max_positions: cfg.get_usize("tradfi_max_positions", 4).clamp(1, 20),
            min_raw_atr_bps: cfg
                .get_f64("tradfi_min_raw_atr_bps", DEFAULT_TRADFI_MIN_RAW_ATR_BPS)
                .clamp(2.0, 100.0),
            min_open_interest_usdc: cfg
                .get_f64("tradfi_min_open_interest_usdc", 15_000_000.0)
                .clamp(0.0, 1_000_000_000.0),
            signal_mode: TradFiSignalMode::parse(&cfg.get_str("tradfi_signal_mode", "trend_carry")),
            entry_min_composite: cfg
                .get_f64("tradfi_entry_min_composite", 0.20)
                .clamp(0.0, 0.95),
            hold_min_composite: cfg
                .get_f64("tradfi_hold_min_composite", 0.06)
                .clamp(0.0, 0.95),
            shock_veto_atr: cfg.get_f64("tradfi_shock_veto_atr", 2.25).clamp(0.5, 10.0),
            sizing_vol_floor: cfg
                .get_f64("tradfi_sizing_vol_floor", 0.15)
                .clamp(0.02, 1.00),
            max_single_weight: cfg
                .get_f64("tradfi_max_single_weight", 0.06)
                .clamp(0.01, 0.50),
            min_edge_to_cost_mult: cfg
                .get_f64("tradfi_min_edge_to_cost_mult", 2.5)
                .clamp(0.0, 20.0),
            block_weekend_entries: cfg.get_bool("tradfi_block_weekend_entries", true),
        }
    }
}

/// Computed Sleeve 5 metrics for a single HIP-3 TradFi perpetual asset.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradFiSleeveMetrics {
    pub asset_id: i64,
    pub symbol: String,
    pub annualized_vol: f64,
    pub market_beta: f64,
    pub reversion_1d_score: f64,
    pub carry_24h_score: f64,
    pub trend_7d_score: f64,
    pub composite_score: f64,
    pub flush_atr_mult: f64,
    pub w_s5_tradfi: f64,
    pub event_trigger: Option<String>,
    #[serde(default = "default_passes_quality")]
    pub passes_quality: bool,
}

/// Returns `true` when `bar` represents an active TradFi trading bar (non-zero range or volume)
/// rather than a flat closed-session placeholder bar.
#[inline]
pub fn is_active_tradfi_bar(bar: &OhlcvBar) -> bool {
    bar.close.is_finite()
        && bar.close > 0.0
        && ((bar.high - bar.low).abs() > bar.close * 1e-6
            || (bar.volume.is_finite() && bar.volume > 1e-6))
}

/// Returns `true` during the TradFi weekend closure window (`Fri 21:00 UTC .. Sun 22:00 UTC`).
/// Non-positive timestamps return `false` so missing clock context never blocks evaluation.
#[inline]
pub fn is_tradfi_weekend_utc(ts_ms: i64) -> bool {
    if ts_ms <= 0 {
        return false;
    }
    let secs = ts_ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let sec_of_day = secs.rem_euclid(86_400);
    let dow = (days + 4).rem_euclid(7); // 0=Sun..6=Sat (1970-01-01 was Thu=4)
    match dow {
        5 => sec_of_day >= 21 * 3_600,
        6 => true,
        0 => sec_of_day < 22 * 3_600,
        _ => false,
    }
}

#[inline]
fn build_timed_vol_pairs(bars: &[&OhlcvBar]) -> Vec<(f64, f64)> {
    let mut timed_pairs: Vec<(f64, f64)> = Vec::with_capacity(bars.len().saturating_sub(1));
    for pair in bars.windows(2) {
        let p0 = pair[0].close;
        let p1 = pair[1].close;
        let dt_ms = pair[1].timestamp_ms.saturating_sub(pair[0].timestamp_ms);
        if dt_ms < 60_000 || !p0.is_finite() || p0 <= 0.0 || !p1.is_finite() || p1 <= 0.0 {
            continue;
        }
        let r = (p1 / p0).ln();
        if r.is_finite() && r.abs() <= MAX_VALID_BAR_LOG_RETURN {
            timed_pairs.push((r, (dt_ms as f64) / MS_PER_YEAR));
        }
    }
    timed_pairs
}

#[inline]
fn lookback_log_return(
    live_px: f64,
    active_closes: &[f64],
    bars: &[OhlcvBar],
    lookback: usize,
) -> Option<f64> {
    if !live_px.is_finite() || live_px <= 0.0 || lookback == 0 {
        return None;
    }
    let ref_px = if active_closes.len() > lookback {
        Some(active_closes[active_closes.len() - 1 - lookback])
    } else if bars.len() > lookback {
        Some(bars[bars.len() - 1 - lookback].close)
    } else {
        None
    };
    ref_px
        .filter(|px| px.is_finite() && *px > 0.0)
        .map(|px| (live_px / px).ln())
        .filter(|r| r.is_finite())
}

/// Estimates realized annualized volatility for a HIP-3 TradFi asset from trailing bar log-returns,
/// skipping flat closed-session bars (falling back to all bars if `< 5` active pairs) and using a
/// `0.08` floor so FX and equity indices retain accurate horizon scaling.
pub fn compute_tradfi_annualized_vol(bars: &[OhlcvBar], asset: &ExchangeAsset) -> f64 {
    if bars.len() >= 6 {
        let start = bars.len().saturating_sub(181);
        let slice = &bars[start..];
        let active_refs: Vec<&OhlcvBar> =
            slice.iter().filter(|b| is_active_tradfi_bar(b)).collect();
        let mut timed_pairs = build_timed_vol_pairs(&active_refs);
        if timed_pairs.len() < 5 {
            let all_refs: Vec<&OhlcvBar> = slice.iter().collect();
            timed_pairs = build_timed_vol_pairs(&all_refs);
        }
        if timed_pairs.len() >= 5 {
            let sum_r: f64 = timed_pairs.iter().map(|&(r, _)| r).sum();
            let sum_dt: f64 = timed_pairs.iter().map(|&(_, dt)| dt).sum();
            if sum_dt > 0.0 {
                let mu_ann = sum_r / sum_dt;
                let n = timed_pairs.len() as f64;
                let var_ann = timed_pairs
                    .iter()
                    .map(|&(r, dt)| {
                        let d = r - mu_ann * dt;
                        (d * d) / dt
                    })
                    .sum::<f64>()
                    / (n - 1.0).max(1.0);
                if var_ann.is_finite() && var_ann >= 0.0 {
                    let ann = var_ann.sqrt().clamp(TRADFI_VOL_FLOOR, TRADFI_VOL_CAP);
                    if ann.is_finite() {
                        return round_dp(ann, 4);
                    }
                }
            }
        }
    }

    if asset.prev_day_price.is_finite()
        && asset.prev_day_price > 0.0
        && asset.mark_price.is_finite()
        && asset.mark_price > 0.0
    {
        let day_ret = ((asset.mark_price / asset.prev_day_price).ln()).abs();
        let est = (day_ret * 365.0_f64.sqrt()).clamp(TRADFI_VOL_FLOOR, TRADFI_VOL_CAP);
        if est.is_finite() {
            return round_dp(est, 4);
        }
    }

    0.25
}

/// Computes signed excursion from 12-bar equilibrium in unfloored 4h-scaled ATR units for TradFi
/// instruments (`(live_px - ema12) / atr_4h`), using a 10 bps floor instead of crypto's 120 bps
/// floor so macro shocks on FX and equity indices accurately reach `<= -3.0` ATR.
pub fn compute_tradfi_flush_atr(
    asset: &ExchangeAsset,
    bars: &[OhlcvBar],
    feat_opt: Option<&PrecomputedAssetFeatures>,
) -> f64 {
    let live_px = feat_opt.map(|f| f.live_px).unwrap_or_else(|| {
        if asset.mark_price.is_finite() && asset.mark_price > 0.0 {
            asset.mark_price
        } else {
            bars.last().map(|b| b.close).unwrap_or(0.0)
        }
    });
    if !live_px.is_finite() || live_px <= 0.0 {
        return 0.0;
    }

    let bars_len = feat_opt.map(|f| f.bars_len).unwrap_or(bars.len());
    let micro_atr_floor = (live_px * 0.0010).max(1e-8);
    if bars_len >= 6 {
        let (anchor, atr_4h) = if let Some(feat) = feat_opt {
            let raw_4h = if feat.quality.raw_atr.is_finite() && feat.quality.raw_atr > 0.0 {
                feat.quality.raw_atr * feat.atr_4h_scale
            } else {
                micro_atr_floor
            };
            (feat.ema12_bars, raw_4h.max(micro_atr_floor))
        } else {
            let h = infer_bar_hours(bars);
            let mult = (4.0 / h).clamp(0.25, 16.0);
            let atr_4h_scale = (4.0 / h).sqrt().clamp(0.5, 4.0);
            let init = bars[0].close.max(1e-12);
            let mut e12 = if init.is_finite() { init } else { 0.0 };
            for b in &bars[1..] {
                e12 = ema_step(e12, b.close.max(1e-12), 12.0 * mult);
            }
            let raw_4h = compute_finite_atr_core(bars, ATR_LOOKBACK_PERIOD)
                .map(|raw| raw * atr_4h_scale)
                .unwrap_or(micro_atr_floor)
                .max(micro_atr_floor);
            (e12, raw_4h)
        };
        if anchor.is_finite() && anchor > 0.0 {
            return round_dp(((live_px - anchor) / atr_4h).clamp(-8.0, 8.0), 4);
        }
    }

    if asset.prev_day_price.is_finite() && asset.prev_day_price > 0.0 {
        let est_atr = (asset.prev_day_price * 0.010).max(1e-8);
        return round_dp(
            ((live_px - asset.prev_day_price) / est_atr).clamp(-8.0, 8.0),
            4,
        );
    }

    0.0
}

/// Evaluates Sleeve 5 (HIP-3 TradFi) standalone over eligible HIP-3 assets with backward-compatible defaults.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_sleeve_s5_tradfi<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    cfg: &TradFiSleeveConfig,
    expected_funding_override: Option<&HashMap<i64, f64>>,
    corr_map_opt: Option<&HashMap<(i64, i64), f64>>,
    corr_threshold: f64,
    max_per_cluster: usize,
) -> HashMap<i64, TradFiSleeveMetrics> {
    evaluate_sleeve_s5_tradfi_inner(
        assets,
        bars_by_asset,
        None,
        cfg,
        expected_funding_override,
        corr_map_opt,
        corr_threshold,
        max_per_cluster,
        None,
        None,
        12.0,
        None,
    )
}

/// Context-aware Sleeve 5 evaluation accepting held asset IDs, round-trip fee cost (bps), and cycle timestamp.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_sleeve_s5_tradfi_with_context<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    cfg: &TradFiSleeveConfig,
    expected_funding_override: Option<&HashMap<i64, f64>>,
    corr_map_opt: Option<&HashMap<(i64, i64), f64>>,
    corr_threshold: f64,
    max_per_cluster: usize,
    held_tradfi_ids: Option<&HashSet<i64>>,
    round_trip_cost_bps: f64,
    now_ms: Option<i64>,
) -> HashMap<i64, TradFiSleeveMetrics> {
    evaluate_sleeve_s5_tradfi_inner(
        assets,
        bars_by_asset,
        None,
        cfg,
        expected_funding_override,
        corr_map_opt,
        corr_threshold,
        max_per_cluster,
        held_tradfi_ids,
        None,
        round_trip_cost_bps,
        now_ms,
    )
}

/// Context-aware Sleeve 5 evaluation accepting signed held weights for hold-priority retention.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_sleeve_s5_tradfi_with_held_weights<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    cfg: &TradFiSleeveConfig,
    expected_funding_override: Option<&HashMap<i64, f64>>,
    corr_map_opt: Option<&HashMap<(i64, i64), f64>>,
    corr_threshold: f64,
    max_per_cluster: usize,
    held_tradfi_weights: Option<&HashMap<i64, f64>>,
    round_trip_cost_bps: f64,
    now_ms: Option<i64>,
) -> HashMap<i64, TradFiSleeveMetrics> {
    evaluate_sleeve_s5_tradfi_inner(
        assets,
        bars_by_asset,
        None,
        cfg,
        expected_funding_override,
        corr_map_opt,
        corr_threshold,
        max_per_cluster,
        None,
        held_tradfi_weights,
        round_trip_cost_bps,
        now_ms,
    )
}

/// Evaluates Sleeve 5 using a precomputed [`CycleFeatureCache`], held IDs/weights, round-trip cost, and timestamp.
#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_sleeve_s5_tradfi_with_features<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    features: &CycleFeatureCache,
    cfg: &TradFiSleeveConfig,
    expected_funding_override: Option<&HashMap<i64, f64>>,
    corr_map_opt: Option<&HashMap<(i64, i64), f64>>,
    corr_threshold: f64,
    max_per_cluster: usize,
    held_tradfi_ids: Option<&HashSet<i64>>,
    held_tradfi_weights: Option<&HashMap<i64, f64>>,
    round_trip_cost_bps: f64,
    now_ms: Option<i64>,
) -> HashMap<i64, TradFiSleeveMetrics> {
    evaluate_sleeve_s5_tradfi_inner(
        assets,
        bars_by_asset,
        Some(features),
        cfg,
        expected_funding_override,
        corr_map_opt,
        corr_threshold,
        max_per_cluster,
        held_tradfi_ids,
        held_tradfi_weights,
        round_trip_cost_bps,
        now_ms,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_sleeve_s5_tradfi_inner<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    features_opt: Option<&CycleFeatureCache>,
    cfg: &TradFiSleeveConfig,
    expected_funding_override: Option<&HashMap<i64, f64>>,
    corr_map_opt: Option<&HashMap<(i64, i64), f64>>,
    corr_threshold: f64,
    max_per_cluster: usize,
    held_tradfi_ids: Option<&HashSet<i64>>,
    held_tradfi_weights: Option<&HashMap<i64, f64>>,
    round_trip_cost_bps: f64,
    now_ms_opt: Option<i64>,
) -> HashMap<i64, TradFiSleeveMetrics> {
    struct RawS5Item {
        asset_id: i64,
        symbol: String,
        day_volume_usdc: f64,
        annualized_vol: f64,
        market_beta: f64,
        reversion_1d_score: f64,
        carry_24h_score: f64,
        trend_7d_score: f64,
        composite_score: f64,
        flush_atr_mult: f64,
        inv_vol_score: f64,
        is_retained_hold: bool,
        passes_quality: bool,
    }

    if !cfg.enabled || assets.is_empty() {
        return HashMap::new();
    }

    let eff_budget = if cfg.budget.is_finite() {
        cfg.budget.clamp(0.0, 1.50)
    } else {
        0.0
    };
    let w_rev = if cfg.reversion_weight.is_finite() {
        cfg.reversion_weight.clamp(0.0, 1.0)
    } else {
        0.45
    };
    let w_carry = if cfg.carry_weight.is_finite() {
        cfg.carry_weight.clamp(0.0, 1.0)
    } else {
        0.30
    };
    let w_trend = if cfg.trend_7d_weight.is_finite() {
        cfg.trend_7d_weight.clamp(0.0, 1.0)
    } else {
        0.25
    };
    let w_sum = w_rev + w_carry + w_trend;
    let max_positions = cfg.max_positions.clamp(1, 20);
    let min_oi = if cfg.min_open_interest_usdc.is_finite() {
        cfg.min_open_interest_usdc.clamp(0.0, 1_000_000_000.0)
    } else {
        15_000_000.0
    };
    let entry_min_comp = if cfg.entry_min_composite.is_finite() {
        cfg.entry_min_composite.clamp(0.0, 0.95)
    } else {
        0.20
    };
    let hold_min_comp = if cfg.hold_min_composite.is_finite() {
        cfg.hold_min_composite.clamp(0.0, 0.95)
    } else {
        0.06
    };
    let shock_veto_atr = if cfg.shock_veto_atr.is_finite() {
        cfg.shock_veto_atr.clamp(0.5, 10.0)
    } else {
        2.25
    };
    let sizing_vol_floor = if cfg.sizing_vol_floor.is_finite() {
        cfg.sizing_vol_floor.clamp(0.02, 1.00)
    } else {
        0.15
    };
    let max_single_weight = if cfg.max_single_weight.is_finite() {
        cfg.max_single_weight.clamp(0.01, 0.50)
    } else {
        0.06
    };
    let edge_mult = if cfg.min_edge_to_cost_mult.is_finite() {
        cfg.min_edge_to_cost_mult.clamp(0.0, 20.0)
    } else {
        2.5
    };
    let rt_cost_frac = if round_trip_cost_bps.is_finite() {
        round_trip_cost_bps.max(0.0) / 10_000.0
    } else {
        12.0 / 10_000.0
    };

    let mut raw_items: Vec<RawS5Item> = Vec::new();

    for asset in assets {
        if !is_hip3_tradfi_coin(&asset.coin) && !is_hip3_tradfi_coin(&asset.symbol) {
            continue;
        }
        let bars = bars_by_asset
            .get(&asset.id)
            .map(AsRef::as_ref)
            .unwrap_or(&[]);
        let feat_opt = features_opt.and_then(|f| f.per_asset.get(&asset.id));
        let quality = feat_opt.map(|f| f.quality).unwrap_or_else(|| {
            evaluate_asset_liquidity_quality_with_tradfi_floor(asset, bars, cfg.min_raw_atr_bps)
        });
        let live_px = feat_opt.map(|f| f.live_px).unwrap_or_else(|| {
            if asset.mark_price.is_finite() && asset.mark_price > 0.0 {
                asset.mark_price
            } else {
                bars.last().map(|b| b.close).unwrap_or(0.0)
            }
        });
        let annualized_vol = compute_tradfi_annualized_vol(bars, asset);
        let market_beta = feat_opt
            .map(|f| f.market_beta)
            .filter(|b| b.is_finite())
            .unwrap_or_else(|| fallback_beta(asset));
        let bar_hours = feat_opt
            .map(|f| f.bar_hours)
            .unwrap_or_else(|| infer_bar_hours(bars));
        let mult = feat_opt
            .map(|f| f.norm_mult)
            .unwrap_or_else(|| (4.0 / bar_hours).clamp(0.25, 16.0));

        let active_closes: Vec<f64> = bars
            .iter()
            .filter(|b| is_active_tradfi_bar(b))
            .map(|b| b.close)
            .collect();

        let vol_1d = (annualized_vol * (24.0_f64 / 8760.0).sqrt()).max(0.002);
        let vol_7d = (annualized_vol * (168.0_f64 / 8760.0).sqrt()).max(0.005);
        let vol_14d = (annualized_vol * (336.0_f64 / 8760.0).sqrt()).max(0.007);
        let vol_21d = (annualized_vol * (504.0_f64 / 8760.0).sqrt()).max(0.009);

        let lb_1d = (6.0 * mult).round().max(1.0) as usize;
        let r_1d = lookback_log_return(live_px, &active_closes, bars, lb_1d).unwrap_or_else(|| {
            if live_px > 0.0 && asset.prev_day_price.is_finite() && asset.prev_day_price > 0.0 {
                (live_px / asset.prev_day_price).ln()
            } else {
                0.0
            }
        });

        let flush_atr_mult = compute_tradfi_flush_atr(asset, bars, feat_opt);
        let rev_raw = if r_1d.is_finite() {
            -(r_1d / (vol_1d * 1.2)).tanh().clamp(-1.0, 1.0)
        } else {
            0.0
        };

        let expected_funding = expected_funding_override
            .and_then(|m| m.get(&asset.id).copied())
            .filter(|v| v.is_finite())
            .or_else(|| {
                feat_opt
                    .map(|f| f.funding_ewma_24h_hourly)
                    .filter(|v| v.is_finite())
                    .map(|ewma| compute_funding_expected_hourly(asset.funding_rate_hourly, ewma))
                    .filter(|v| v.is_finite())
            })
            .unwrap_or_else(|| {
                let ewma = compute_funding_ewma_wall_clock(bars, asset.funding_rate_hourly);
                compute_funding_expected_hourly(asset.funding_rate_hourly, ewma)
            });
        let carry_24h_score = if expected_funding.is_finite() {
            round_dp(
                (-(expected_funding - 0.0000125) / 0.00015)
                    .tanh()
                    .clamp(-1.0, 1.0),
                4,
            )
        } else {
            0.0
        };

        let lb_7d = (42.0 * mult).round().max(1.0) as usize;
        let trend_7d_opt = lookback_log_return(live_px, &active_closes, bars, lb_7d)
            .map(|r_7d| round_dp((r_7d / (vol_7d * 1.2)).tanh().clamp(-1.0, 1.0), 4));
        let trend_7d_score = trend_7d_opt.unwrap_or(0.0);

        let lb_14d = (84.0 * mult).round().max(1.0) as usize;
        let trend_14d_opt = lookback_log_return(live_px, &active_closes, bars, lb_14d)
            .map(|r_14d| round_dp((r_14d / (vol_14d * 1.2)).tanh().clamp(-1.0, 1.0), 4));

        let lb_21d = (126.0 * mult).round().max(1.0) as usize;
        let trend_21d_opt = lookback_log_return(live_px, &active_closes, bars, lb_21d)
            .map(|r_21d| round_dp((r_21d / (vol_21d * 1.2)).tanh().clamp(-1.0, 1.0), 4));

        let mut trend_num = 0.0;
        let mut trend_den = 0.0;
        for (score_opt, w) in [
            (trend_7d_opt, 0.40_f64),
            (trend_14d_opt, 0.35_f64),
            (trend_21d_opt, 0.25_f64),
        ] {
            if let Some(s) = score_opt {
                trend_num += w * s;
                trend_den += w;
            }
        }
        let trend_med_score = if trend_den > 1e-9 {
            (trend_num / trend_den).clamp(-1.0, 1.0)
        } else {
            0.0
        };
        let er_24h = feat_opt
            .and_then(|f| f.er_24h)
            .filter(|v| v.is_finite())
            .unwrap_or(0.5);

        let (reversion_1d_score, composite_score) = match cfg.signal_mode {
            TradFiSignalMode::ReversionCarry => {
                let rev = if (rev_raw > 0.0 && flush_atr_mult <= -3.0)
                    || (rev_raw < 0.0 && flush_atr_mult >= 3.0)
                {
                    let excess = (flush_atr_mult.abs() - 3.0).max(0.0);
                    let atten = (0.35 - 0.10 * excess).clamp(0.10, 0.35);
                    round_dp(rev_raw * atten, 4)
                } else {
                    round_dp(rev_raw, 4)
                };
                let comp = if w_sum > 1e-9 {
                    round_dp(
                        ((w_rev * rev + w_carry * carry_24h_score + w_trend * trend_7d_score)
                            / w_sum)
                            .clamp(-1.0, 1.0),
                        4,
                    )
                } else {
                    0.0
                };
                (rev, comp)
            }
            TradFiSignalMode::PullbackCarry => {
                let shock_opposes_rev =
                    flush_atr_mult.abs() >= shock_veto_atr && rev_raw * flush_atr_mult < 0.0;
                let rev = if shock_opposes_rev {
                    0.0
                } else if rev_raw * trend_med_score > 0.0 || er_24h < 0.45 {
                    round_dp(rev_raw, 4)
                } else {
                    0.0
                };
                let comp = round_dp(
                    (0.35 * rev + 0.30 * carry_24h_score + 0.35 * trend_med_score).clamp(-1.0, 1.0),
                    4,
                );
                (rev, comp)
            }
            TradFiSignalMode::TrendCarry => (0.0, round_dp(trend_med_score.clamp(-1.0, 1.0), 4)),
        };

        let held_w_opt = held_tradfi_weights
            .and_then(|m| m.get(&asset.id).copied())
            .filter(|w| w.is_finite() && w.abs() >= 1e-4);
        let has_held_id =
            held_w_opt.is_some() || held_tradfi_ids.is_some_and(|s| s.contains(&asset.id));
        let is_same_side_hold = match held_w_opt {
            Some(hw) => composite_score * hw > 0.0,
            None => has_held_id,
        };
        let min_composite = if is_same_side_hold {
            hold_min_comp
        } else {
            entry_min_comp
        };
        let eff_ts = now_ms_opt.filter(|&ts| ts > 0).unwrap_or_else(|| {
            let bar_close_ts = feat_opt
                .filter(|f| f.last_bar_ts_ms > 0)
                .map(|f| {
                    f.last_bar_ts_ms
                        .saturating_add((f.bar_hours * 3_600_000.0).round() as i64)
                })
                .unwrap_or_else(|| {
                    bars.last()
                        .filter(|b| b.timestamp_ms > 0)
                        .map(|b| {
                            b.timestamp_ms
                                .saturating_add((bar_hours * 3_600_000.0).round() as i64)
                        })
                        .unwrap_or(0)
                });
            bar_close_ts.max(asset.updated_at_ms)
        });
        let weekend_blocked =
            !is_same_side_hold && cfg.block_weekend_entries && is_tradfi_weekend_utc(eff_ts);
        let cost_edge_blocked =
            !is_same_side_hold && edge_mult > 0.0 && vol_1d < edge_mult * rt_cost_frac;
        let oi_blocked = !is_same_side_hold
            && (!asset.open_interest_usdc.is_finite() || asset.open_interest_usdc < min_oi);

        let eligible = (asset.is_core_eligible || asset.is_event_eligible)
            && quality.passes_quality
            && live_px.is_finite()
            && live_px > 0.0;
        let inv_vol_score = if eligible
            && !weekend_blocked
            && !cost_edge_blocked
            && !oi_blocked
            && composite_score.is_finite()
            && composite_score.abs() > 1e-6
            && composite_score.abs() >= min_composite
        {
            (composite_score / annualized_vol.max(sizing_vol_floor)) * quality.activity_scale
        } else {
            0.0
        };
        let is_retained_hold = is_same_side_hold && inv_vol_score.abs() > 1e-6;

        raw_items.push(RawS5Item {
            asset_id: asset.id,
            symbol: asset.symbol.clone(),
            day_volume_usdc: asset.day_volume_usdc,
            annualized_vol,
            market_beta,
            reversion_1d_score,
            carry_24h_score,
            trend_7d_score,
            composite_score,
            flush_atr_mult,
            inv_vol_score,
            is_retained_hold,
            passes_quality: quality.passes_quality,
        });
    }

    if raw_items.is_empty() {
        return HashMap::new();
    }

    let cmp_by_inv_vol = |&a: &usize, &b: &usize| {
        raw_items[b]
            .inv_vol_score
            .abs()
            .total_cmp(&raw_items[a].inv_vol_score.abs())
            .then_with(|| {
                raw_items[b]
                    .composite_score
                    .abs()
                    .total_cmp(&raw_items[a].composite_score.abs())
            })
            .then_with(|| {
                let vb = if raw_items[b].day_volume_usdc.is_finite() {
                    raw_items[b].day_volume_usdc
                } else {
                    0.0
                };
                let va = if raw_items[a].day_volume_usdc.is_finite() {
                    raw_items[a].day_volume_usdc
                } else {
                    0.0
                };
                vb.total_cmp(&va)
            })
            .then_with(|| raw_items[a].asset_id.cmp(&raw_items[b].asset_id))
    };

    let mut retained_held: Vec<usize> = raw_items
        .iter()
        .enumerate()
        .filter(|(_, item)| {
            item.is_retained_hold
                && item.inv_vol_score.is_finite()
                && item.inv_vol_score.abs() > 1e-6
        })
        .map(|(i, _)| i)
        .collect();
    let mut fresh_cands: Vec<usize> = raw_items
        .iter()
        .enumerate()
        .filter(|(_, item)| {
            !item.is_retained_hold
                && item.inv_vol_score.is_finite()
                && item.inv_vol_score.abs() > 1e-6
        })
        .map(|(i, _)| i)
        .collect();
    retained_held.sort_by(cmp_by_inv_vol);
    fresh_cands.sort_by(cmp_by_inv_vol);
    let ordered_indices: Vec<usize> = retained_held.into_iter().chain(fresh_cands).collect();

    let weights_slice: Vec<f64> = raw_items.iter().map(|i| i.inv_vol_score).collect();
    let asset_ids_slice: Vec<i64> = raw_items.iter().map(|i| i.asset_id).collect();
    let empty_corr: HashMap<(i64, i64), f64> = HashMap::new();
    let corr_ref = corr_map_opt.unwrap_or(&empty_corr);

    let picked = select_diversified_candidates(
        &ordered_indices,
        &weights_slice,
        &asset_ids_slice,
        corr_ref,
        corr_threshold,
        max_per_cluster,
        max_positions,
    );

    let mut weights_by_id: HashMap<i64, f64> = HashMap::with_capacity(picked.len());
    if eff_budget > 1e-9 && !picked.is_empty() {
        let slot_fill_ratio = (picked.len() as f64 / max_positions as f64).clamp(0.0, 1.0);
        let avg_conv = picked
            .iter()
            .map(|&idx| raw_items[idx].composite_score.abs())
            .sum::<f64>()
            / (picked.len() as f64);
        let conv_scale = (avg_conv / 0.50).clamp(0.35, 1.0);
        let utilized_budget = eff_budget * slot_fill_ratio * conv_scale;
        let single_cap = max_single_weight.min(eff_budget);
        let target_total = utilized_budget.min(single_cap * (picked.len() as f64));

        if target_total > 1e-9 && single_cap > 1e-9 {
            let mut mags = vec![0.0_f64; picked.len()];
            let mut remaining = target_total;
            for _ in 0..=picked.len() {
                if remaining <= 1e-12 {
                    break;
                }
                let denom: f64 = picked
                    .iter()
                    .enumerate()
                    .filter(|&(i, &idx)| {
                        mags[i] < single_cap - 1e-12 && raw_items[idx].inv_vol_score.abs() > 1e-12
                    })
                    .map(|(_, &idx)| raw_items[idx].inv_vol_score.abs())
                    .sum();
                if !denom.is_finite() || denom <= 1e-12 {
                    break;
                }
                let mut distributed = 0.0;
                for (i, &idx) in picked.iter().enumerate() {
                    if mags[i] >= single_cap - 1e-12 {
                        continue;
                    }
                    let score_mag = raw_items[idx].inv_vol_score.abs();
                    if score_mag <= 1e-12 {
                        continue;
                    }
                    let add = remaining * (score_mag / denom);
                    let headroom = (single_cap - mags[i]).max(0.0);
                    let actual_add = add.min(headroom);
                    mags[i] += actual_add;
                    distributed += actual_add;
                }
                remaining = (remaining - distributed).max(0.0);
                if distributed <= 1e-12 {
                    break;
                }
            }

            for (i, &idx) in picked.iter().enumerate() {
                let mag = ((mags[i].abs() * 10_000.0 + 1e-9).floor()) / 10_000.0;
                let mag = mag.min(single_cap);
                let w = if mag <= 0.0 {
                    0.0
                } else {
                    mag.copysign(raw_items[idx].inv_vol_score)
                };
                weights_by_id.insert(raw_items[idx].asset_id, w);
            }
        }
    }

    let mut out = HashMap::with_capacity(raw_items.len());
    for item in raw_items {
        let w_s5 = weights_by_id.get(&item.asset_id).copied().unwrap_or(0.0);
        let event_trigger = if w_s5.abs() > 1e-9 {
            Some(TRIGGER_TRADFI_REV_CARRY.to_string())
        } else {
            None
        };
        out.insert(
            item.asset_id,
            TradFiSleeveMetrics {
                asset_id: item.asset_id,
                symbol: item.symbol,
                annualized_vol: item.annualized_vol,
                market_beta: item.market_beta,
                reversion_1d_score: item.reversion_1d_score,
                carry_24h_score: item.carry_24h_score,
                trend_7d_score: item.trend_7d_score,
                composite_score: item.composite_score,
                flush_atr_mult: item.flush_atr_mult,
                w_s5_tradfi: w_s5,
                event_trigger,
                passes_quality: item.passes_quality,
            },
        );
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::correlation::corr_pair_key;

    fn mk_tradfi_asset(
        id: i64,
        coin: &str,
        mark_price: f64,
        tick_size: f64,
        funding_rate_hourly: f64,
    ) -> ExchangeAsset {
        ExchangeAsset {
            id,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            asset_index: 100_000 + id as u32,
            sz_decimals: 3,
            tick_size,
            lot_step_size: 0.001,
            max_leverage: 20.0,
            mark_price,
            mid_price: mark_price,
            oracle_price: mark_price,
            funding_rate_hourly,
            day_volume_usdc: 25_000_000.0,
            open_interest_usdc: 20_000_000.0,
            prev_day_price: mark_price,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    fn mk_4h_bars(asset_id: i64, closes: &[f64], half_range_frac: f64) -> Vec<OhlcvBar> {
        closes
            .iter()
            .enumerate()
            .map(|(i, &c)| {
                let open = if i == 0 { c } else { closes[i - 1] };
                OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: 1_700_000_000_000 + (i as i64) * 14_400_000,
                    open,
                    high: open.max(c) * (1.0 + half_range_frac),
                    low: open.min(c) * (1.0 - half_range_frac),
                    close: c,
                    volume: 100_000.0,
                    funding_rate: 0.0,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                }
            })
            .collect()
    }

    #[test]
    fn test_tradfi_sleeve_config_defaults_and_from_config_map() {
        let def = TradFiSleeveConfig::default();
        assert!(!def.enabled);
        assert!((def.budget - 0.20).abs() < 1e-9);
        assert!((def.reversion_weight - 0.45).abs() < 1e-9);
        assert!((def.carry_weight - 0.30).abs() < 1e-9);
        assert!((def.trend_7d_weight - 0.25).abs() < 1e-9);
        assert_eq!(def.max_positions, 4);
        assert!((def.min_raw_atr_bps - 12.0).abs() < 1e-9);
        assert_eq!(def.signal_mode, TradFiSignalMode::TrendCarry);
        assert!((def.entry_min_composite - 0.20).abs() < 1e-9);
        assert!((def.hold_min_composite - 0.06).abs() < 1e-9);
        assert!((def.shock_veto_atr - 2.25).abs() < 1e-9);
        assert!((def.sizing_vol_floor - 0.15).abs() < 1e-9);
        assert!((def.max_single_weight - 0.06).abs() < 1e-9);
        assert!((def.min_edge_to_cost_mult - 2.5).abs() < 1e-9);
        assert!((def.min_open_interest_usdc - 15_000_000.0).abs() < 1e-9);
        assert!(def.block_weekend_entries);

        assert_eq!(
            TradFiSignalMode::parse("pullback_carry"),
            TradFiSignalMode::PullbackCarry
        );
        assert_eq!(
            TradFiSignalMode::parse(" TREND_CARRY "),
            TradFiSignalMode::TrendCarry
        );
        assert_eq!(
            TradFiSignalMode::parse("reversion_carry"),
            TradFiSignalMode::ReversionCarry
        );
        assert_eq!(
            TradFiSignalMode::parse("unknown"),
            TradFiSignalMode::TrendCarry
        );

        let mut map = ConfigMap::from_defaults();
        map.insert("enable_hip3_xyz_tradfi", "true");
        map.insert("s5_tradfi_budget", "0.35");
        map.insert("tradfi_reversion_weight", "0.50");
        map.insert("tradfi_carry_weight", "0.25");
        map.insert("tradfi_trend_7d_weight", "0.25");
        map.insert("tradfi_max_positions", "6");
        map.insert("tradfi_min_raw_atr_bps", "10.0");
        map.insert("tradfi_signal_mode", "trend_carry");
        map.insert("tradfi_entry_min_composite", "0.25");
        map.insert("tradfi_hold_min_composite", "0.08");
        map.insert("tradfi_shock_veto_atr", "2.50");
        map.insert("tradfi_sizing_vol_floor", "0.18");
        map.insert("tradfi_max_single_weight", "0.08");
        map.insert("tradfi_min_edge_to_cost_mult", "3.0");
        map.insert("tradfi_min_open_interest_usdc", "250000.0");
        map.insert("tradfi_block_weekend_entries", "false");
        let parsed = TradFiSleeveConfig::from_config_map(&map);
        assert!(parsed.enabled);
        assert!((parsed.budget - 0.35).abs() < 1e-9);
        assert!((parsed.reversion_weight - 0.50).abs() < 1e-9);
        assert!((parsed.carry_weight - 0.25).abs() < 1e-9);
        assert!((parsed.trend_7d_weight - 0.25).abs() < 1e-9);
        assert_eq!(parsed.max_positions, 6);
        assert!((parsed.min_raw_atr_bps - 10.0).abs() < 1e-9);
        assert_eq!(parsed.signal_mode, TradFiSignalMode::TrendCarry);
        assert!((parsed.entry_min_composite - 0.25).abs() < 1e-9);
        assert!((parsed.hold_min_composite - 0.08).abs() < 1e-9);
        assert!((parsed.shock_veto_atr - 2.50).abs() < 1e-9);
        assert!((parsed.sizing_vol_floor - 0.18).abs() < 1e-9);
        assert!((parsed.max_single_weight - 0.08).abs() < 1e-9);
        assert!((parsed.min_edge_to_cost_mult - 3.0).abs() < 1e-9);
        assert!((parsed.min_open_interest_usdc - 250_000.0).abs() < 1e-9);
        assert!(!parsed.block_weekend_entries);
    }

    #[test]
    fn test_tradfi_reversion_carry_trend_and_flush_attenuation() {
        // 50 bars of 4h history (> 42 bars for 7d trend):
        // Asset 1 (xyz:NVDA): gentle uptrend over 7d, moderate 1d dip (-2%), negative funding (positive carry)
        let mut nvda_closes = vec![100.0; 50];
        for (i, px) in nvda_closes.iter_mut().enumerate() {
            *px = 100.0 + (i as f64) * 0.25;
        }
        // Pull back the last 6 bars moderately (-2% over 1d, not a -3 ATR shock)
        let peak = nvda_closes[43];
        for (i, px) in nvda_closes.iter_mut().enumerate().skip(44) {
            let step = (i - 43) as f64 / 6.0;
            *px = peak * (1.0 - 0.02 * step);
        }
        let nvda_last = *nvda_closes.last().unwrap();
        let nvda = mk_tradfi_asset(1, "xyz:NVDA", nvda_last, 0.01, -0.00010);

        // Asset 2 (xyz:CRASH): identical base history, but suffers a vertical -12% crash on the last bar (flush_atr <= -3.0)
        let mut crash_closes = nvda_closes.clone();
        *crash_closes.last_mut().unwrap() = peak * 0.88;
        let crash_last = *crash_closes.last().unwrap();
        let crash = mk_tradfi_asset(2, "xyz:CRASH", crash_last, 0.01, 0.0000125);

        // Native crypto BTC must be ignored by S5 completely
        let btc = mk_tradfi_asset(3, "BTC", 90_000.0, 1.0, -0.0002);

        let mut bars_map = HashMap::new();
        bars_map.insert(1, mk_4h_bars(1, &nvda_closes, 0.006));
        bars_map.insert(2, mk_4h_bars(2, &crash_closes, 0.006));
        bars_map.insert(3, mk_4h_bars(3, &nvda_closes, 0.006));

        let cfg = TradFiSleeveConfig {
            enabled: true,
            budget: 0.20,
            signal_mode: TradFiSignalMode::ReversionCarry,
            ..TradFiSleeveConfig::default()
        };
        let out =
            evaluate_sleeve_s5_tradfi(&[nvda, crash, btc], &bars_map, &cfg, None, None, 0.0, 2);

        assert!(
            !out.contains_key(&3),
            "Native crypto BTC must be excluded from S5"
        );
        let m_nvda = &out[&1];
        let m_crash = &out[&2];

        assert!(
            m_nvda.reversion_1d_score > 0.2,
            "1d dip should yield positive reversion score: {}",
            m_nvda.reversion_1d_score
        );
        assert!(
            m_nvda.carry_24h_score > 0.5,
            "negative funding should yield positive carry score: {}",
            m_nvda.carry_24h_score
        );
        assert!(
            m_nvda.trend_7d_score > 0.2,
            "7d uptrend should yield positive trend score: {}",
            m_nvda.trend_7d_score
        );
        assert!(m_nvda.w_s5_tradfi > 0.0);
        assert_eq!(
            m_nvda.event_trigger.as_deref(),
            Some(TRIGGER_TRADFI_REV_CARRY)
        );

        assert!(
            m_crash.flush_atr_mult <= -3.0,
            "crash flush_atr should be <= -3.0, got {}",
            m_crash.flush_atr_mult
        );
        assert!(
            m_crash.reversion_1d_score < 0.36,
            "vertical macro shock (flush_atr <= -3.0) must attenuate 1d reversion: {}",
            m_crash.reversion_1d_score
        );
    }

    #[test]
    fn test_tradfi_correlation_cluster_cap_and_fx_vol_floor_normalization() {
        // 3 correlated Semis (ids 1,2,3) + 1 low-vol FX xyz:EUR (id 4, 15bps range) + 1 uncorrelated Commodity (id 5)
        let mut dip_closes = vec![100.0; 50];
        for (i, px) in dip_closes.iter_mut().enumerate().skip(44) {
            *px = 100.0 * (1.0 - 0.004 * (i - 43) as f64);
        }
        let dip_last = *dip_closes.last().unwrap();

        let mut eur_closes = vec![1.10; 50];
        for (i, px) in eur_closes.iter_mut().enumerate().skip(44) {
            *px = 1.10 * (1.0 - 0.0008 * (i - 43) as f64);
        }
        let eur_last = *eur_closes.last().unwrap();

        let a1 = mk_tradfi_asset(1, "xyz:NVDA", dip_last, 0.01, -0.00032);
        let a2 = mk_tradfi_asset(2, "xyz:AMD", dip_last, 0.01, -0.00031);
        let a3 = mk_tradfi_asset(3, "xyz:MU", dip_last, 0.01, -0.00030);
        let a4 = mk_tradfi_asset(4, "xyz:EUR", eur_last, 0.0001, -0.00029);
        let a5 = mk_tradfi_asset(5, "xyz:BRENTOIL", dip_last, 0.01, -0.00028);

        let mut bars_map = HashMap::new();
        bars_map.insert(1, mk_4h_bars(1, &dip_closes, 0.006));
        bars_map.insert(2, mk_4h_bars(2, &dip_closes, 0.006));
        bars_map.insert(3, mk_4h_bars(3, &dip_closes, 0.006));
        // EUR has 16 bps full bar range (> 12 bps TradFi floor, < 35 bps crypto floor)
        bars_map.insert(4, mk_4h_bars(4, &eur_closes, 0.0008));
        bars_map.insert(5, mk_4h_bars(5, &dip_closes, 0.006));

        let mut corr_map = HashMap::new();
        corr_map.insert(corr_pair_key(1, 2), 0.88);
        corr_map.insert(corr_pair_key(1, 3), 0.86);
        corr_map.insert(corr_pair_key(2, 3), 0.85);
        for s in [1, 2, 3] {
            corr_map.insert(corr_pair_key(s, 4), 0.08);
            corr_map.insert(corr_pair_key(s, 5), -0.15);
        }
        corr_map.insert(corr_pair_key(4, 5), 0.05);

        let cfg = TradFiSleeveConfig {
            enabled: true,
            budget: 0.20,
            max_positions: 4,
            signal_mode: TradFiSignalMode::ReversionCarry,
            entry_min_composite: 0.05,
            max_single_weight: 0.20,
            ..TradFiSleeveConfig::default()
        };
        let out = evaluate_sleeve_s5_tradfi(
            &[a1, a2, a3, a4, a5],
            &bars_map,
            &cfg,
            None,
            Some(&corr_map),
            0.75,
            2,
        );

        assert!(
            out[&4].passes_quality,
            "xyz:EUR 16bps ATR must pass TradFi 12bps floor"
        );
        assert!(
            out[&4].annualized_vol >= TRADFI_VOL_FLOOR && out[&4].annualized_vol <= 0.12,
            "xyz:EUR vol should be floored cleanly at 0.08, got {}",
            out[&4].annualized_vol
        );
        // Cluster cap k=2 on Semis (1,2,3): 3rd semi (id 3) must be skipped while EUR (4) and BRENTOIL (5) are admitted!
        assert!(out[&1].w_s5_tradfi > 0.0);
        assert!(out[&2].w_s5_tradfi > 0.0);
        assert_eq!(
            out[&3].w_s5_tradfi, 0.0,
            "3rd correlated Semi must be capped by corr cluster cap"
        );
        assert!(
            out[&4].w_s5_tradfi > 0.0,
            "Uncorrelated xyz:EUR must be selected"
        );
        assert!(
            out[&5].w_s5_tradfi > 0.0,
            "Uncorrelated xyz:BRENTOIL must be selected"
        );

        let total_gross: f64 = out.values().map(|m| m.w_s5_tradfi.abs()).sum();
        assert!(
            (total_gross - 0.20).abs() <= 0.001,
            "Normalized S5 gross weight must equal budget 0.20, got {total_gross}"
        );
    }

    fn mk_4h_bars_at(
        asset_id: i64,
        t0_ms: i64,
        closes: &[f64],
        half_range_frac: f64,
        volumes: Option<&[f64]>,
    ) -> Vec<OhlcvBar> {
        closes
            .iter()
            .enumerate()
            .map(|(i, &c)| {
                let open = if i == 0 { c } else { closes[i - 1] };
                let vol = volumes.map(|v| v[i]).unwrap_or(100_000.0);
                let (high, low) = if half_range_frac <= 0.0 {
                    (c, c)
                } else {
                    (
                        open.max(c) * (1.0 + half_range_frac),
                        open.min(c) * (1.0 - half_range_frac),
                    )
                };
                OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: t0_ms + (i as i64) * 14_400_000,
                    open,
                    high,
                    low,
                    close: c,
                    volume: vol,
                    funding_rate: 0.0,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                }
            })
            .collect()
    }

    #[test]
    fn test_tradfi_active_bar_hygiene_vol_and_lookbacks() {
        let mut active_only_closes = Vec::new();
        let mut px = 100.0;
        for i in 0..30 {
            let r = if i % 2 == 0 { 0.008 } else { -0.006 };
            px *= 1.0 + r;
            active_only_closes.push(px);
        }
        let asset = mk_tradfi_asset(1, "xyz:NVDA", px, 0.01, 0.0);
        let t0 = 1_700_000_000_000_i64; // Tue 22:13 UTC
        let bars_active = mk_4h_bars_at(1, t0, &active_only_closes, 0.005, None);
        assert!(bars_active.iter().all(is_active_tradfi_bar));

        // Interleave flat closed bars (2 active, 4 flat)
        let mut mixed_bars = Vec::new();
        let mut ts = t0;
        for (i, b) in bars_active.iter().enumerate() {
            let mut active_b = b.clone();
            active_b.timestamp_ms = ts;
            mixed_bars.push(active_b);
            ts += 14_400_000;
            if i % 2 == 1 {
                for _ in 0..4 {
                    mixed_bars.push(OhlcvBar {
                        id: (mixed_bars.len() + 1) as i64,
                        asset_id: 1,
                        timeframe: "4h".to_string(),
                        timestamp_ms: ts,
                        open: b.close,
                        high: b.close,
                        low: b.close,
                        close: b.close,
                        volume: 0.0,
                        funding_rate: 0.0,
                        created_at_ms: 0,
                        updated_at_ms: 0,
                    });
                    ts += 14_400_000;
                }
            }
        }
        let flat_bar = mixed_bars
            .iter()
            .find(|b| !is_active_tradfi_bar(b))
            .unwrap();
        assert!(!is_active_tradfi_bar(flat_bar));

        let vol_active = compute_tradfi_annualized_vol(&bars_active, &asset);
        let vol_mixed = compute_tradfi_annualized_vol(&mixed_bars, &asset);
        // Active-pair skipping avoids dilution from zero-return flat bars; both capture active motion cleanly
        assert!(vol_mixed > TRADFI_VOL_FLOOR);
        assert!(vol_active > TRADFI_VOL_FLOOR);

        // Fallback to all pairs when < 5 active pairs
        let all_flat: Vec<OhlcvBar> = (0..12)
            .map(|i| {
                let c = 100.0
                    * (1.0 + if i % 2 == 0 { 0.015 } else { -0.010 } * (i as f64 / 4.0).max(1.0));
                OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: 1,
                    timeframe: "4h".to_string(),
                    timestamp_ms: t0 + (i as i64) * 14_400_000,
                    open: c,
                    high: c,
                    low: c,
                    close: c,
                    volume: 0.0,
                    funding_rate: 0.0,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                }
            })
            .collect();
        assert!(all_flat.iter().all(|b| !is_active_tradfi_bar(b)));
        let vol_fallback = compute_tradfi_annualized_vol(&all_flat, &asset);
        assert!(vol_fallback > TRADFI_VOL_FLOOR);
    }

    #[test]
    fn test_tradfi_all_three_signal_modes_and_21d_fallback() {
        use crate::features::{BarCloseCache, CycleFeatureCache};

        // Build 140 bars (> 126 for 21d trend):
        // First 90 bars strongly rising (100 -> 136), next 44 bars flat/slightly declining (136 -> 130),
        // last 6 bars dipping (130 -> 126). So 21d is strongly UP, 7d is mildly DOWN/flat!
        let mut closes = Vec::with_capacity(140);
        for i in 0..90 {
            closes.push(100.0 + (i as f64) * 0.40);
        }
        for i in 0..44 {
            closes.push(136.0 - (i as f64) * 0.14);
        }
        let pre_dip = *closes.last().unwrap();
        for i in 1..=6 {
            closes.push(pre_dip * (1.0 - 0.005 * (i as f64)));
        }
        let last_px = *closes.last().unwrap();
        // Use Wednesday timestamp so weekend gate never interferes
        let wed_t0 = 1_699_401_600_000_i64; // Wed Nov 08 2023 00:00 UTC
        let bars = mk_4h_bars_at(1, wed_t0, &closes, 0.006, None);
        let asset = mk_tradfi_asset(1, "xyz:SP500", last_px, 0.01, -0.00010);
        let mut bars_map = HashMap::new();
        bars_map.insert(1, bars);

        // 1. PullbackCarry (trend_21d > 0 pushes trend_med > 0, aligning with positive rev_raw!)
        let cfg_pb = TradFiSleeveConfig {
            enabled: true,
            signal_mode: TradFiSignalMode::PullbackCarry,
            ..TradFiSleeveConfig::default()
        };
        let out_pb = evaluate_sleeve_s5_tradfi(
            std::slice::from_ref(&asset),
            &bars_map,
            &cfg_pb,
            None,
            None,
            0.0,
            2,
        );
        let m_pb = &out_pb[&1];
        assert!(
            m_pb.trend_7d_score < 0.0,
            "7d trend over bars 97..139 should be negative: {}",
            m_pb.trend_7d_score
        );
        assert!(
            m_pb.reversion_1d_score > 0.3,
            "PullbackCarry should keep 1d reversion when 21d lifts trend_med > 0: {}",
            m_pb.reversion_1d_score
        );

        // 2. TrendCarry: reversion_1d_score == 0.0 and carry weight == 0.0 (composite = trend_med)
        let cfg_tc = TradFiSleeveConfig {
            enabled: true,
            signal_mode: TradFiSignalMode::TrendCarry,
            ..TradFiSleeveConfig::default()
        };
        let out_tc = evaluate_sleeve_s5_tradfi(
            std::slice::from_ref(&asset),
            &bars_map,
            &cfg_tc,
            None,
            None,
            0.0,
            2,
        );
        let m_tc = &out_tc[&1];
        assert_eq!(m_tc.reversion_1d_score, 0.0);
        assert!(m_tc.composite_score != m_pb.composite_score);
        let mut asset_neg_carry = asset.clone();
        asset_neg_carry.funding_rate_hourly = 0.0005;
        let out_tc_neg =
            evaluate_sleeve_s5_tradfi(&[asset_neg_carry], &bars_map, &cfg_tc, None, None, 0.0, 2);
        assert_ne!(out_tc_neg[&1].carry_24h_score, m_tc.carry_24h_score);
        assert_eq!(
            out_tc_neg[&1].composite_score, m_tc.composite_score,
            "TrendCarry must give 0.0 weight to carry_24h_score"
        );

        // 3. ReversionCarry: uses legacy 7d trend + reversion + carry
        let cfg_rc = TradFiSleeveConfig {
            enabled: true,
            signal_mode: TradFiSignalMode::ReversionCarry,
            ..TradFiSleeveConfig::default()
        };
        let out_rc = evaluate_sleeve_s5_tradfi(
            std::slice::from_ref(&asset),
            &bars_map,
            &cfg_rc,
            None,
            None,
            0.0,
            2,
        );
        assert!(out_rc[&1].reversion_1d_score > 0.3);
        assert!(out_rc[&1].composite_score < m_pb.composite_score);

        // 4. ER24 gating in PullbackCarry: counter-trend dip (trend_med < 0, rev_raw > 0) is gated to 0.0
        //    when er_24h >= 0.45, and preserved when er_24h < 0.45 (choppy range).
        let mut down_chop_closes = Vec::with_capacity(62);
        for i in 0..52 {
            down_chop_closes.push(120.0 - (i as f64) * 0.35);
        }
        // Alternating chop over last 10 bars ending slightly lower than 1d ago -> er_24h < 0.45 and r_1d < 0
        for d in [
            0.025, -0.026, 0.025, -0.026, 0.024, -0.026, 0.024, -0.026, 0.022, -0.028,
        ] {
            let prev = *down_chop_closes.last().unwrap();
            down_chop_closes.push(prev * (1.0 + d));
        }
        let chop_last = *down_chop_closes.last().unwrap();
        let asset_chop = mk_tradfi_asset(2, "xyz:GOLD", chop_last, 0.01, 0.0);
        let mut map_chop = HashMap::new();
        map_chop.insert(2, mk_4h_bars_at(2, wed_t0, &down_chop_closes, 0.005, None));
        let mut cache = BarCloseCache::new();
        let features = CycleFeatureCache::build_with_tradfi_options(
            std::slice::from_ref(&asset_chop),
            &map_chop,
            &mut cache,
            true,
            12.0,
        );
        let er24 = features.per_asset[&2].er_24h.unwrap();
        assert!(er24 < 0.45, "Expected choppy er_24h < 0.45, got {er24}");

        let out_no_feat = evaluate_sleeve_s5_tradfi(
            std::slice::from_ref(&asset_chop),
            &map_chop,
            &cfg_pb,
            None,
            None,
            0.0,
            2,
        );
        assert_eq!(
            out_no_feat[&2].reversion_1d_score, 0.0,
            "Counter-trend dip with default er_24h=0.50 must gate reversion to 0.0"
        );
        let out_with_feat = evaluate_sleeve_s5_tradfi_with_features(
            std::slice::from_ref(&asset_chop),
            &map_chop,
            &features,
            &cfg_pb,
            None,
            None,
            0.0,
            2,
            None,
            None,
            12.0,
            Some(wed_t0 + 60 * 14_400_000),
        );
        assert!(
            out_with_feat[&2].reversion_1d_score > 0.0,
            "Range-bound er_24h < 0.45 must allow 1d reversion in PullbackCarry"
        );
    }

    #[test]
    fn test_tradfi_shock_veto_pullback_and_trend_carry() {
        let wed_t0 = 1_699_401_600_000_i64;
        // Uptrend over 50 bars, then -5% vertical shock on last bar -> flush_atr <= -2.25
        let mut shock_closes: Vec<f64> = (0..50).map(|i| 100.0 + (i as f64) * 0.25).collect();
        let peak = shock_closes[48];
        shock_closes[49] = peak * 0.94;
        let shock_px = shock_closes[49];
        let asset = mk_tradfi_asset(1, "xyz:NVDA", shock_px, 0.01, -0.00010);

        // No-shock reference (same 7d uptrend, gentle 1d pullback below bar 43 with |flush| < 2.25)
        let mut mild_closes: Vec<f64> = (0..50).map(|i| 100.0 + (i as f64) * 0.25).collect();
        let mild_base = mild_closes[43];
        for (i, px) in mild_closes.iter_mut().enumerate().skip(44) {
            *px = mild_base * (1.0 - 0.0015 * ((i - 43) as f64));
        }
        let mild_asset = mk_tradfi_asset(2, "xyz:MSFT", mild_closes[49], 0.01, -0.00010);

        let mut bars_map = HashMap::new();
        bars_map.insert(1, mk_4h_bars_at(1, wed_t0, &shock_closes, 0.005, None));
        bars_map.insert(2, mk_4h_bars_at(2, wed_t0, &mild_closes, 0.005, None));

        let cfg_pb = TradFiSleeveConfig {
            enabled: true,
            signal_mode: TradFiSignalMode::PullbackCarry,
            shock_veto_atr: 2.25,
            ..TradFiSleeveConfig::default()
        };
        let out_pb = evaluate_sleeve_s5_tradfi(
            &[asset.clone(), mild_asset.clone()],
            &bars_map,
            &cfg_pb,
            None,
            None,
            0.0,
            2,
        );
        assert!(out_pb[&1].flush_atr_mult <= -2.25);
        assert_eq!(
            out_pb[&1].reversion_1d_score, 0.0,
            "PullbackCarry must hard-veto 1d reversion at |flush_atr| >= 2.25"
        );
        assert!(out_pb[&2].reversion_1d_score > 0.0);

        // TrendCarry has 0.0 reversion and does NOT apply a 0.5x shock cut to trend_med
        let cfg_tc = TradFiSleeveConfig {
            enabled: true,
            signal_mode: TradFiSignalMode::TrendCarry,
            shock_veto_atr: 2.25,
            ..TradFiSleeveConfig::default()
        };
        let out_tc = evaluate_sleeve_s5_tradfi(
            &[asset.clone(), mild_asset.clone()],
            &bars_map,
            &cfg_tc,
            None,
            None,
            0.0,
            2,
        );
        let cfg_tc_lax = TradFiSleeveConfig {
            shock_veto_atr: 10.0,
            ..cfg_tc
        };
        let out_tc_lax = evaluate_sleeve_s5_tradfi(
            &[asset, mild_asset],
            &bars_map,
            &cfg_tc_lax,
            None,
            None,
            0.0,
            2,
        );
        assert_eq!(out_tc[&1].reversion_1d_score, 0.0);
        assert_eq!(
            out_tc[&1].composite_score, out_tc_lax[&1].composite_score,
            "TrendCarry must not apply a shock cut when shock_veto_atr triggers"
        );
    }

    #[test]
    fn test_tradfi_weekend_gate_fresh_vs_held_and_deadbands() {
        // Nov 17 2023 is Friday -> 1_700_254_800_000 = 2023-11-17 21:00:00 UTC
        let fri_2100_utc: i64 = 1_700_254_800_000;
        let fri_2059_utc: i64 = fri_2100_utc - 1_000;
        let sat_1200_utc: i64 = fri_2100_utc + 15 * 3_600_000;
        let sun_2159_utc: i64 = fri_2100_utc + 49 * 3_600_000 - 1_000;
        let sun_2200_utc: i64 = fri_2100_utc + 49 * 3_600_000;
        let wed_1200_utc: i64 = fri_2100_utc - 2 * 86_400_000;

        assert!(!is_tradfi_weekend_utc(0));
        assert!(!is_tradfi_weekend_utc(-1_000));
        assert!(!is_tradfi_weekend_utc(fri_2059_utc));
        assert!(is_tradfi_weekend_utc(fri_2100_utc));
        assert!(is_tradfi_weekend_utc(sat_1200_utc));
        assert!(is_tradfi_weekend_utc(sun_2159_utc));
        assert!(!is_tradfi_weekend_utc(sun_2200_utc));
        assert!(!is_tradfi_weekend_utc(wed_1200_utc));

        // Moderate signal (~0.13 composite under TrendCarry: between hold_min=0.06 and entry_min=0.20)
        let mut mild_closes = Vec::with_capacity(50);
        let mut mpx = 100.0;
        for i in 0..50 {
            let jitter = if i % 2 == 0 { 0.0040 } else { -0.00382 };
            mpx *= 1.0 + jitter;
            mild_closes.push(mpx);
        }
        let mild_last = *mild_closes.last().unwrap();
        let asset_held_weak = mk_tradfi_asset(1, "xyz:GOLD", mild_last, 0.01, 0.0000125);
        let asset_fresh_weak = mk_tradfi_asset(2, "xyz:SLV", mild_last, 0.01, 0.0000125);

        // Strong signal (> 0.20 composite) tested on Saturday
        let mut strong_closes: Vec<f64> = (0..50).map(|i| 100.0 + (i as f64) * 0.25).collect();
        let peak = strong_closes[43];
        for (i, px) in strong_closes.iter_mut().enumerate().skip(44) {
            *px = peak * (1.0 - 0.02 * ((i - 43) as f64 / 6.0));
        }
        let strong_last = *strong_closes.last().unwrap();
        let asset_held_strong = mk_tradfi_asset(3, "xyz:NVDA", strong_last, 0.01, -0.00012);
        let asset_fresh_strong = mk_tradfi_asset(4, "xyz:AMD", strong_last, 0.01, -0.00012);

        let mut bars_map = HashMap::new();
        bars_map.insert(
            1,
            mk_4h_bars_at(1, wed_1200_utc - 50 * 14_400_000, &mild_closes, 0.005, None),
        );
        bars_map.insert(
            2,
            mk_4h_bars_at(2, wed_1200_utc - 50 * 14_400_000, &mild_closes, 0.005, None),
        );
        bars_map.insert(
            3,
            mk_4h_bars_at(
                3,
                wed_1200_utc - 50 * 14_400_000,
                &strong_closes,
                0.005,
                None,
            ),
        );
        bars_map.insert(
            4,
            mk_4h_bars_at(
                4,
                wed_1200_utc - 50 * 14_400_000,
                &strong_closes,
                0.005,
                None,
            ),
        );

        let cfg = TradFiSleeveConfig {
            enabled: true,
            budget: 0.20,
            ..TradFiSleeveConfig::default()
        };
        let held = HashSet::from([1, 3]);

        // On weekday: weak asset passes hold_min (0.06) only if held, fails entry_min (0.20) if fresh
        let out_wkday = evaluate_sleeve_s5_tradfi_with_context(
            &[asset_held_weak.clone(), asset_fresh_weak.clone()],
            &bars_map,
            &cfg,
            None,
            None,
            0.0,
            4,
            Some(&held),
            12.0,
            Some(wed_1200_utc),
        );
        assert!(
            out_wkday[&1].composite_score.abs() >= 0.06
                && out_wkday[&1].composite_score.abs() < 0.20
        );
        assert!(
            out_wkday[&1].w_s5_tradfi > 0.0,
            "Held asset above hold_min must retain weight"
        );
        assert_eq!(
            out_wkday[&2].w_s5_tradfi, 0.0,
            "Fresh asset below entry_min must stay 0.0"
        );

        // On Saturday: strong fresh asset (id 4) is blocked, held asset (id 3) is preserved!
        let out_wknd = evaluate_sleeve_s5_tradfi_with_context(
            &[asset_held_strong, asset_fresh_strong],
            &bars_map,
            &cfg,
            None,
            None,
            0.0,
            4,
            Some(&held),
            12.0,
            Some(sat_1200_utc),
        );
        assert!(
            out_wknd[&3].w_s5_tradfi > 0.0,
            "Held TradFi position must not be blocked on weekend"
        );
        assert_eq!(
            out_wknd[&4].w_s5_tradfi, 0.0,
            "Fresh TradFi entry must be blocked during weekend"
        );
    }

    #[test]
    fn test_tradfi_edge_to_cost_gate_and_non_forced_sizing_with_single_cap() {
        let wed_t0 = 1_699_401_600_000_i64;
        // Low-vol FX (annualized_vol ~ 0.08 -> vol_1d ~ 0.00419)
        let mut eur_closes = vec![1.10; 50];
        for (i, px) in eur_closes.iter_mut().enumerate() {
            *px = 1.10 * (1.0 + (i as f64) * 0.0002);
        }
        let peak_eur = eur_closes[43];
        for (i, px) in eur_closes.iter_mut().enumerate().skip(44) {
            *px = peak_eur * (1.0 - 0.0008 * ((i - 43) as f64));
        }
        let a_eur_fresh =
            mk_tradfi_asset(1, "xyz:EUR", *eur_closes.last().unwrap(), 0.0001, -0.00012);
        let a_eur_held =
            mk_tradfi_asset(2, "xyz:JPY", *eur_closes.last().unwrap(), 0.0001, -0.00012);

        // Higher-vol equity (~0.25+ ann vol -> vol_1d > 0.013 > 2.5 * 20 bps)
        let mut nvda_closes: Vec<f64> = (0..50).map(|i| 100.0 + (i as f64) * 0.6).collect();
        let peak_nvda = nvda_closes[43];
        for (i, px) in nvda_closes.iter_mut().enumerate().skip(44) {
            *px = peak_nvda * (1.0 - 0.006 * ((i - 43) as f64));
        }
        let a_nvda = mk_tradfi_asset(3, "xyz:NVDA", *nvda_closes.last().unwrap(), 0.01, -0.00012);

        let mut bars_map = HashMap::new();
        bars_map.insert(1, mk_4h_bars_at(1, wed_t0, &eur_closes, 0.0008, None));
        bars_map.insert(2, mk_4h_bars_at(2, wed_t0, &eur_closes, 0.0008, None));
        bars_map.insert(3, mk_4h_bars_at(3, wed_t0, &nvda_closes, 0.008, None));

        let cfg = TradFiSleeveConfig {
            enabled: true,
            budget: 0.20,
            max_positions: 4,
            max_single_weight: 0.06,
            min_edge_to_cost_mult: 2.5,
            ..TradFiSleeveConfig::default()
        };
        let held = HashSet::from([2]);
        // round_trip_cost_bps = 20.0 -> hurdle = 2.5 * 20bps = 50bps = 0.0050 > 0.00419
        let out_cost = evaluate_sleeve_s5_tradfi_with_context(
            &[a_eur_fresh, a_eur_held, a_nvda.clone()],
            &bars_map,
            &cfg,
            None,
            None,
            0.0,
            4,
            Some(&held),
            20.0,
            Some(wed_t0 + 50 * 14_400_000),
        );
        assert_eq!(
            out_cost[&1].w_s5_tradfi, 0.0,
            "Low-vol fresh EUR must fail 2.5x cost edge hurdle"
        );
        assert!(
            out_cost[&2].w_s5_tradfi > 0.0,
            "Held JPY is exempt from fresh cost-edge block"
        );
        assert!(
            out_cost[&3].w_s5_tradfi > 0.0,
            "Higher-vol NVDA clears 50bps hurdle"
        );

        // Non-forced sizing: 1 picked out of max_positions=4 -> slot_fill=0.25 -> max 0.05 (<= cap 0.06)
        let out_one = evaluate_sleeve_s5_tradfi_with_context(
            std::slice::from_ref(&a_nvda),
            &bars_map,
            &cfg,
            None,
            None,
            0.0,
            4,
            None,
            12.0,
            Some(wed_t0 + 50 * 14_400_000),
        );
        assert!(
            out_one[&3].w_s5_tradfi <= 0.05 + 1e-6 && out_one[&3].w_s5_tradfi > 0.015,
            "1/4 slot_fill_ratio must not force full 0.20 budget, got {}",
            out_one[&3].w_s5_tradfi
        );

        // Iterative excess redistribution: 3 assets where 1 high-conviction low-vol asset hits cap=0.06
        // and excess flows to the other 2 uncapped assets up to utilized_budget = 0.12 * (3/3) * 1.0 = 0.12
        let mut mid_closes = vec![100.0; 50];
        for (i, px) in mid_closes.iter_mut().enumerate() {
            *px = 100.0 + (i as f64) * 0.20;
        }
        let mut high_vol_closes = vec![100.0; 50];
        for (i, px) in high_vol_closes.iter_mut().enumerate() {
            let jitter = if i % 2 == 0 { 0.04 } else { -0.025 };
            *px = 100.0 * (1.0 + (i as f64) * 0.008) * (1.0 + jitter);
        }
        let a_cap = mk_tradfi_asset(10, "xyz:SP500", *mid_closes.last().unwrap(), 0.01, -0.00025);
        let a_hi1 = mk_tradfi_asset(
            11,
            "xyz:TSLA",
            *high_vol_closes.last().unwrap(),
            0.01,
            -0.00018,
        );
        let a_hi2 = mk_tradfi_asset(
            12,
            "xyz:COIN",
            *high_vol_closes.last().unwrap(),
            0.01,
            -0.00018,
        );
        let mut map_cap = HashMap::new();
        map_cap.insert(10, mk_4h_bars_at(10, wed_t0, &mid_closes, 0.004, None));
        map_cap.insert(11, mk_4h_bars_at(11, wed_t0, &high_vol_closes, 0.02, None));
        map_cap.insert(12, mk_4h_bars_at(12, wed_t0, &high_vol_closes, 0.02, None));

        let cfg_cap = TradFiSleeveConfig {
            enabled: true,
            budget: 0.12,
            max_positions: 3,
            max_single_weight: 0.06,
            signal_mode: TradFiSignalMode::TrendCarry,
            ..TradFiSleeveConfig::default()
        };
        let out_cap = evaluate_sleeve_s5_tradfi_with_context(
            &[a_cap, a_hi1, a_hi2],
            &map_cap,
            &cfg_cap,
            None,
            None,
            0.0,
            2,
            None,
            12.0,
            Some(wed_t0 + 50 * 14_400_000),
        );
        let w10 = out_cap[&10].w_s5_tradfi;
        let w11 = out_cap[&11].w_s5_tradfi;
        let w12 = out_cap[&12].w_s5_tradfi;
        assert!(
            (w10 - 0.06).abs() <= 1e-4,
            "Low-vol asset should hit cap 0.06, got {w10}"
        );
        assert!(
            w11 > 0.025 && w11 <= 0.06,
            "Redistributed uncapped w11={w11}"
        );
        assert!(
            w12 > 0.025 && w12 <= 0.06,
            "Redistributed uncapped w12={w12}"
        );
        assert!(
            ((w10 + w11 + w12) - 0.12).abs() <= 0.001,
            "Total redistributed gross should equal 0.12, got {}",
            w10 + w11 + w12
        );
    }

    #[test]
    fn test_tradfi_medium_7d_14d_21d_blend_and_renormalization() {
        let wed_t0 = 1_699_401_600_000_i64;
        // 140 bars (>= 126 for 21d): first 56 +0.4%/bar, middle 42 +0.15%/bar, last 42 -0.05%/bar
        // -> non-saturated 7d < 0, 14d > 0, 21d stronger > 0.
        let mut closes_21d = vec![100.0_f64];
        for i in 1..140_usize {
            let step = if i < 56 {
                0.004
            } else if i < 98 {
                0.0015
            } else {
                -0.0005
            };
            closes_21d.push(*closes_21d.last().unwrap() * (1.0 + step));
        }
        let closes_14d: Vec<f64> = closes_21d[45..].to_vec(); // len = 95 (>= 84, < 126)
        let closes_7d: Vec<f64> = closes_21d[85..].to_vec(); // len = 55 (>= 42, < 84)

        let mk_eval = |closes: &[f64]| -> TradFiSleeveMetrics {
            let asset = mk_tradfi_asset(1, "xyz:SP500", *closes.last().unwrap(), 0.01, 0.0);
            let mut bars_map = HashMap::new();
            let bars = mk_4h_bars_at(1, wed_t0, closes, 0.004, None);
            bars_map.insert(1, bars.clone());
            let cfg = TradFiSleeveConfig {
                enabled: true,
                signal_mode: TradFiSignalMode::TrendCarry,
                ..TradFiSleeveConfig::default()
            };
            let out = evaluate_sleeve_s5_tradfi(
                std::slice::from_ref(&asset),
                &bars_map,
                &cfg,
                None,
                None,
                0.0,
                2,
            );
            let m = out[&1].clone();

            let live_px = *closes.last().unwrap();
            let ann_vol = compute_tradfi_annualized_vol(&bars, &asset);
            let horizon_score = |lookback: usize, floor: f64| -> Option<f64> {
                if closes.len() <= lookback {
                    return None;
                }
                let r = (live_px / closes[closes.len() - 1 - lookback]).ln();
                let vol_n = (ann_vol * ((lookback as f64) * 4.0 / 8760.0).sqrt()).max(floor);
                let s = ((r / (vol_n * 1.2)).tanh().clamp(-1.0, 1.0) * 10_000.0).round() / 10_000.0;
                Some(s)
            };
            let t7 = horizon_score(42, 0.005).unwrap();
            let t14 = horizon_score(84, 0.007);
            let t21 = horizon_score(126, 0.009);
            let mut num = 0.40 * t7;
            let mut den = 0.40;
            if let Some(s14) = t14 {
                num += 0.35 * s14;
                den += 0.35;
            }
            if let Some(s21) = t21 {
                num += 0.25 * s21;
                den += 0.25;
            }
            let expected = ((num / den).clamp(-1.0, 1.0) * 10_000.0).round() / 10_000.0;
            assert!(
                (m.composite_score - expected).abs() <= 1e-4,
                "len={} expected {} vs got {}",
                closes.len(),
                expected,
                m.composite_score
            );
            m
        };

        let m7 = mk_eval(&closes_7d);
        let m14 = mk_eval(&closes_14d);
        let m21 = mk_eval(&closes_21d);
        assert!(m7.trend_7d_score < 0.0);
        assert!(
            m14.composite_score > m7.composite_score,
            "14d horizon should lift renormalized 0.40/0.35 blend"
        );
        assert!(
            m21.composite_score > m14.composite_score,
            "21d horizon should lift 0.40/0.35/0.25 blend further"
        );
    }

    #[test]
    fn test_tradfi_min_open_interest_gate_fresh_vs_held() {
        let wed_t0 = 1_699_401_600_000_i64;
        let closes: Vec<f64> = (0..50).map(|i| 100.0 + (i as f64) * 0.4).collect();
        let last_px = *closes.last().unwrap();

        let mut a_low_fresh = mk_tradfi_asset(1, "xyz:LOWOI", last_px, 0.01, -0.0001);
        a_low_fresh.open_interest_usdc = 50_000.0;
        let mut a_low_held = mk_tradfi_asset(2, "xyz:HELDOI", last_px, 0.01, -0.0001);
        a_low_held.open_interest_usdc = 50_000.0;
        let mut a_high = mk_tradfi_asset(3, "xyz:HIGHOI", last_px, 0.01, -0.0001);
        a_high.open_interest_usdc = 150_000.0;

        let mut bars_map = HashMap::new();
        bars_map.insert(1, mk_4h_bars_at(1, wed_t0, &closes, 0.005, None));
        bars_map.insert(2, mk_4h_bars_at(2, wed_t0, &closes, 0.005, None));
        bars_map.insert(3, mk_4h_bars_at(3, wed_t0, &closes, 0.005, None));

        let cfg = TradFiSleeveConfig {
            enabled: true,
            budget: 0.12,
            min_open_interest_usdc: 100_000.0,
            ..TradFiSleeveConfig::default()
        };
        let held_w = HashMap::from([(2, 0.04)]);
        let out = evaluate_sleeve_s5_tradfi_with_held_weights(
            &[a_low_fresh.clone(), a_low_held.clone(), a_high.clone()],
            &bars_map,
            &cfg,
            None,
            None,
            0.0,
            4,
            Some(&held_w),
            12.0,
            Some(wed_t0 + 50 * 14_400_000),
        );
        assert_eq!(
            out[&1].w_s5_tradfi, 0.0,
            "Fresh low-OI asset below 100k must be blocked"
        );
        assert!(
            out[&2].w_s5_tradfi > 0.0,
            "Same-side held low-OI asset must remain held"
        );
        assert!(
            out[&3].w_s5_tradfi > 0.0,
            "High-OI fresh asset >= 100k must enter"
        );

        // Setting min_open_interest_usdc = 0.0 disables the OI gate
        let cfg_off = TradFiSleeveConfig {
            min_open_interest_usdc: 0.0,
            ..cfg
        };
        let out_off = evaluate_sleeve_s5_tradfi_with_held_weights(
            &[a_low_fresh, a_low_held, a_high],
            &bars_map,
            &cfg_off,
            None,
            None,
            0.0,
            4,
            Some(&held_w),
            12.0,
            Some(wed_t0 + 50 * 14_400_000),
        );
        assert!(out_off[&1].w_s5_tradfi > 0.0);
    }

    #[test]
    fn test_tradfi_hold_priority_and_inv_vol_ranking() {
        let wed_t0 = 1_699_401_600_000_i64;
        // Higher-vol moderate uptrend (composite >= 0.25, smaller |inv_vol_score|)
        let mut held_same_closes = vec![100.0_f64; 50];
        for (i, px) in held_same_closes.iter_mut().enumerate().skip(1) {
            let jitter = if i % 2 == 0 { 0.025 } else { -0.015 };
            *px = 100.0 * (1.0 + (i as f64) * 0.005) * (1.0 + jitter);
        }
        // Weak positive composite in [0.06, 0.20) for opposite-side held short check
        let mut opp_weak_closes = Vec::with_capacity(50);
        let mut ow = 100.0;
        for i in 0..50 {
            let jitter = if i % 2 == 0 { 0.0040 } else { -0.00382 };
            ow *= 1.0 + jitter;
            opp_weak_closes.push(ow);
        }
        // Two fresh uptrends with strictly ordered |inv_vol_score| > held id=1
        let best_fresh_closes: Vec<f64> = (0..50)
            .map(|i| 100.0 * (1.0 + (i as f64) * 0.010))
            .collect();
        let mut next_fresh_closes = vec![100.0_f64; 50];
        for (i, px) in next_fresh_closes.iter_mut().enumerate().skip(1) {
            let jitter = if i % 2 == 0 { 0.016 } else { -0.012 };
            *px = 100.0 * (1.0 + (i as f64) * 0.008) * (1.0 + jitter);
        }

        let a_held_same =
            mk_tradfi_asset(1, "xyz:GOLD", *held_same_closes.last().unwrap(), 0.01, 0.0);
        let a_held_opp_weak =
            mk_tradfi_asset(2, "xyz:SLV", *opp_weak_closes.last().unwrap(), 0.01, 0.0);
        let a_fresh_best =
            mk_tradfi_asset(3, "xyz:NVDA", *best_fresh_closes.last().unwrap(), 0.01, 0.0);
        let a_fresh_next =
            mk_tradfi_asset(4, "xyz:AAPL", *next_fresh_closes.last().unwrap(), 0.01, 0.0);
        let a_held_opp_strong =
            mk_tradfi_asset(5, "xyz:MSFT", *held_same_closes.last().unwrap(), 0.01, 0.0);

        let mut bars_map = HashMap::new();
        bars_map.insert(1, mk_4h_bars_at(1, wed_t0, &held_same_closes, 0.015, None));
        bars_map.insert(2, mk_4h_bars_at(2, wed_t0, &opp_weak_closes, 0.005, None));
        bars_map.insert(3, mk_4h_bars_at(3, wed_t0, &best_fresh_closes, 0.004, None));
        bars_map.insert(4, mk_4h_bars_at(4, wed_t0, &next_fresh_closes, 0.005, None));
        bars_map.insert(5, mk_4h_bars_at(5, wed_t0, &held_same_closes, 0.015, None));

        let cfg = TradFiSleeveConfig {
            enabled: true,
            budget: 0.12,
            max_positions: 2,
            max_single_weight: 0.06,
            min_edge_to_cost_mult: 0.0,
            ..TradFiSleeveConfig::default()
        };
        // id 1 is held LONG (+, same-side); ids 2 & 5 are held SHORT (-, opposite to positive composite)
        let held_w = HashMap::from([(1, 0.04), (2, -0.04), (5, -0.04)]);
        let out = evaluate_sleeve_s5_tradfi_with_held_weights(
            &[
                a_held_same,
                a_held_opp_weak,
                a_fresh_best,
                a_fresh_next,
                a_held_opp_strong,
            ],
            &bars_map,
            &cfg,
            None,
            None,
            0.0,
            4,
            Some(&held_w),
            12.0,
            Some(wed_t0 + 50 * 14_400_000),
        );

        let iv = |id: i64| out[&id].composite_score / out[&id].annualized_vol.max(0.15);
        assert!(
            iv(3).abs() > iv(4).abs() && iv(4).abs() > iv(1).abs(),
            "Expected |inv_vol|: id3 ({}) > id4 ({}) > id1 ({})",
            iv(3),
            iv(4),
            iv(1)
        );
        assert!(
            out[&1].w_s5_tradfi > 0.0,
            "Same-side held id=1 must retain slot via hold priority"
        );
        assert!(
            out[&3].w_s5_tradfi > 0.0,
            "Top |inv_vol_score| fresh candidate id=3 must take remaining slot"
        );
        assert_eq!(
            out[&2].w_s5_tradfi, 0.0,
            "Opposite-side held id=2 (< entry_min) must not get hold_min leniency"
        );
        assert_eq!(
            out[&4].w_s5_tradfi, 0.0,
            "Lower |inv_vol_score| fresh id=4 must lose to held id=1 and fresh id=3"
        );
        assert_eq!(
            out[&5].w_s5_tradfi, 0.0,
            "Opposite-side held id=5 must not get hold priority over fresh id=3"
        );
    }
}
