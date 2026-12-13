//! Sleeve 1: Cross-Sectional Carry-Momentum & Market-Beta Hedge (`aegis-signals::carry_momentum`).
//!
//! Computes per-asset `s1_mom_score`, `s1_carry_score`, `market_beta`, `annualized_vol`,
//! and risk-adjusted inverse-volatility weight `w_s1_carry_mom` across core-eligible Hyperliquid perps.

use crate::allocator::ShortBottomGuardMode;
use crate::breadth::{MarketRegime, RegimeGateState};
use crate::features::{
    compute_funding_ewma, compute_funding_expected_hourly, compute_market_beta_from_map,
    fallback_annualized_vol, fallback_beta, CycleFeatureCache,
};
use crate::liquidity::{default_passes_quality, evaluate_asset_liquidity_quality};
use crate::trend_breakout::compute_rsi_and_range_position;
use aegis_core::indicators::{compute_annualized_vol_from_bars, infer_bar_hours, top_k_normalized};
use aegis_core::{round_dp, ExchangeAsset, OhlcvBar};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Sleeve 1 momentum lookback horizon profile (`s1_momentum_horizon_mode`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum S1HorizonMode {
    /// Legacy v2.2 short horizons: `1d / 3d / 7d` (`6 / 18 / 42` 4h-eq bars, weights `0.45 / 0.35 / 0.20`).
    #[default]
    Fast,
    /// Medium trend horizons: `7d / 14d / 21d` (`42 / 84 / 126` 4h-eq bars, weights `0.40 / 0.35 / 0.25`)
    /// with horizon-scaled volatility normalization (`vol * sqrt(horizon_hours / 8760)`).
    Medium,
    /// Blended horizons: `3d / 7d / 21d` (`18 / 42 / 126` 4h-eq bars, weights `0.25 / 0.40 / 0.35`)
    /// with horizon-scaled volatility normalization.
    Blend,
}

impl S1HorizonMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "medium" | "med" => Self::Medium,
            "blend" | "balanced" => Self::Blend,
            _ => Self::Fast,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Fast => "fast",
            Self::Medium => "medium",
            Self::Blend => "blend",
        }
    }
}

/// Sleeve 1 scoring parameters (`s1_residual_momentum_enabled`, `s1_momentum_weight`, `s1_carry_weight`, `s1_momentum_horizon_mode`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct S1ScoringConfig {
    /// Score momentum on BTC-residual returns `r_asset - beta.clamp(0, 3) * r_btc` when BTC bars exist.
    pub residual_momentum_enabled: bool,
    /// Composite weight on the (residual) momentum score.
    pub momentum_weight: f64,
    /// Composite weight on the orthogonal funding carry score.
    pub carry_weight: f64,
    /// Lookback horizon profile (`Fast` legacy 1d/3d/7d, `Medium` 7d/14d/21d, or `Blend` 3d/7d/21d).
    #[serde(default)]
    pub horizon_mode: S1HorizonMode,
}

impl Default for S1ScoringConfig {
    fn default() -> Self {
        Self {
            residual_momentum_enabled: true,
            momentum_weight: 0.55,
            carry_weight: 0.45,
            horizon_mode: S1HorizonMode::Fast,
        }
    }
}

impl S1ScoringConfig {
    /// Sanitized `(momentum_weight, carry_weight)` clamped to `[0.0, 1.0]` (defaults on non-finite input).
    #[inline]
    pub fn weights(&self) -> (f64, f64) {
        let m = if self.momentum_weight.is_finite() {
            self.momentum_weight.clamp(0.0, 1.0)
        } else {
            0.55
        };
        let c = if self.carry_weight.is_finite() {
            self.carry_weight.clamp(0.0, 1.0)
        } else {
            0.45
        };
        (m, c)
    }

    /// Combines momentum and carry scores with the configured explicit weights.
    #[inline]
    pub fn composite(&self, mom_score: f64, carry_score: f64) -> f64 {
        let (m, c) = self.weights();
        m * mom_score + c * carry_score
    }
}

/// Computed Sleeve 1 metrics for a single Hyperliquid perpetual asset.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarryMomentumMetrics {
    pub asset_id: i64,
    pub symbol: String,
    pub annualized_vol: f64,
    pub market_beta: f64,
    pub s1_mom_score: f64,
    pub s1_carry_score: f64,
    pub w_s1_carry_mom: f64,
    #[serde(default = "default_passes_quality")]
    pub passes_quality: bool,
}

/// Estimates annualized realized volatility from historical OHLCV bars (or 24h price change fallback).
/// Delegates to `aegis_core::indicators::compute_annualized_vol_from_bars` (`R14-M9`).
pub fn compute_annualized_vol(bars: &[OhlcvBar], asset: &ExchangeAsset) -> f64 {
    if let Some(ann) = compute_annualized_vol_from_bars(bars) {
        return ann;
    }
    fallback_annualized_vol(asset)
}

/// Estimates rolling market beta relative to `BTC-USDC` benchmark returns.
pub fn compute_market_beta(
    asset_bars: &[OhlcvBar],
    btc_bars: &[OhlcvBar],
    asset: &ExchangeAsset,
) -> f64 {
    if asset.coin.eq_ignore_ascii_case("BTC") || asset.symbol.eq_ignore_ascii_case("BTC-USDC") {
        return 1.0;
    }

    let btc_by_ts: HashMap<i64, f64> = btc_bars
        .iter()
        .filter(|b| b.close.is_finite() && b.close > 0.0)
        .map(|b| (b.timestamp_ms, b.close))
        .collect();

    compute_market_beta_from_map(asset_bars, &btc_by_ts, asset)
        .unwrap_or_else(|| fallback_beta(asset))
}

/// Computes multi-horizon risk-adjusted momentum score in `[-1.0, +1.0]`.
pub fn compute_s1_momentum_score(
    bars: &[OhlcvBar],
    asset: &ExchangeAsset,
    annualized_vol: f64,
) -> f64 {
    compute_s1_momentum_score_with_rsi(
        bars,
        asset,
        annualized_vol,
        None,
        None,
        ShortBottomGuardMode::default(),
        false,
        None,
        S1HorizonMode::Fast,
    )
    .0
}

/// Computes BTC-residual multi-horizon momentum score in `[-1.0, +1.0]`, where each horizon's
/// return is `r_asset - beta.clamp(0.0, 3.0) * r_btc` (timestamp-aligned on `btc_close_by_ts`).
/// Falls back to raw momentum for BTC itself or when BTC closes are unavailable.
pub fn compute_s1_residual_momentum_score(
    bars: &[OhlcvBar],
    asset: &ExchangeAsset,
    annualized_vol: f64,
    btc_close_by_ts: &HashMap<i64, f64>,
    market_beta: f64,
) -> f64 {
    compute_s1_momentum_score_with_rsi(
        bars,
        asset,
        annualized_vol,
        None,
        None,
        ShortBottomGuardMode::default(),
        false,
        Some((btc_close_by_ts, market_beta)),
        S1HorizonMode::Fast,
    )
    .0
}

#[inline]
fn is_btc_asset(asset: &ExchangeAsset) -> bool {
    asset.coin.eq_ignore_ascii_case("BTC") || asset.symbol.eq_ignore_ascii_case("BTC-USDC")
}

/// Subtracts the beta-scaled BTC log return between `ref_ts` and `last_ts` from `r_asset`.
/// Returns `r_asset` unchanged when either BTC close is missing.
#[inline]
fn residualize_return(
    r_asset: f64,
    last_ts: i64,
    ref_ts: i64,
    residual: Option<(&HashMap<i64, f64>, f64)>,
) -> f64 {
    let Some((btc_map, beta)) = residual else {
        return r_asset;
    };
    let b = if beta.is_finite() {
        beta.clamp(0.0, 3.0)
    } else {
        1.0
    };
    match (btc_map.get(&last_ts), btc_map.get(&ref_ts)) {
        (Some(&c_last), Some(&c_ref)) if c_last > 0.0 && c_ref > 0.0 => {
            let r_btc = (c_last / c_ref).ln();
            if r_btc.is_finite() {
                r_asset - b * r_btc
            } else {
                r_asset
            }
        }
        _ => r_asset,
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn compute_s1_momentum_score_with_rsi(
    bars: &[OhlcvBar],
    asset: &ExchangeAsset,
    annualized_vol: f64,
    precomputed_rsi_range: Option<(f64, f64, bool)>,
    norm_mult_opt: Option<f64>,
    short_guard_mode: ShortBottomGuardMode,
    is_bear_contraction: bool,
    residual: Option<(&HashMap<i64, f64>, f64)>,
    horizon_mode: S1HorizonMode,
) -> (f64, f64) {
    let vol_norm = annualized_vol.max(0.20);
    let residual = residual.filter(|(map, _)| !map.is_empty() && !is_btc_asset(asset));
    if bars.len() >= 8 {
        let n = bars.len();
        let last_px = if asset.mark_price.is_finite() && asset.mark_price > 0.0 {
            asset.mark_price
        } else {
            bars[n - 1].close.max(1e-12)
        };
        let mult = norm_mult_opt.unwrap_or_else(|| (4.0 / infer_bar_hours(bars)).clamp(0.25, 16.0));
        let last_ts = bars[n - 1].timestamp_ms;

        let score = match horizon_mode {
            S1HorizonMode::Fast => {
                let fast_lookback = (6.0 * mult).round().max(1.0) as usize;
                let mid_lookback = (18.0 * mult).round().max(1.0) as usize;
                let slow_lookback = (42.0 * mult).round().max(1.0) as usize;
                let fast_idx = n.saturating_sub(fast_lookback);
                let mid_idx = n.saturating_sub(mid_lookback);
                let slow_idx = n.saturating_sub(slow_lookback);

                let r_fast = residualize_return(
                    (last_px / bars[fast_idx].close.max(1e-12)).ln(),
                    last_ts,
                    bars[fast_idx].timestamp_ms,
                    residual,
                );
                let r_mid = residualize_return(
                    (last_px / bars[mid_idx].close.max(1e-12)).ln(),
                    last_ts,
                    bars[mid_idx].timestamp_ms,
                    residual,
                );
                let r_slow = residualize_return(
                    (last_px / bars[slow_idx].close.max(1e-12)).ln(),
                    last_ts,
                    bars[slow_idx].timestamp_ms,
                    residual,
                );

                let composite_ret = 0.45 * r_fast + 0.35 * r_mid + 0.20 * r_slow;
                (composite_ret / (vol_norm * 0.18)).tanh().clamp(-1.0, 1.0)
            }
            S1HorizonMode::Medium | S1HorizonMode::Blend => {
                let specs: [(f64, f64); 3] = match horizon_mode {
                    S1HorizonMode::Medium => [(42.0, 0.40), (84.0, 0.35), (126.0, 0.25)],
                    S1HorizonMode::Blend => [(18.0, 0.25), (42.0, 0.40), (126.0, 0.35)],
                    S1HorizonMode::Fast => unreachable!(),
                };
                let mut weighted_sum = 0.0;
                let mut weight_tot = 0.0;
                for (bars_4h_eq, w) in specs {
                    let lb = (bars_4h_eq * mult).round().max(1.0) as usize;
                    if n <= lb {
                        continue;
                    }
                    let idx = n - 1 - lb;
                    let r = residualize_return(
                        (last_px / bars[idx].close.max(1e-12)).ln(),
                        last_ts,
                        bars[idx].timestamp_ms,
                        residual,
                    );
                    let horizon_hours = bars_4h_eq * 4.0;
                    let h_vol = (vol_norm * (horizon_hours / 8760.0).sqrt()).max(0.015);
                    weighted_sum += w * (r / (h_vol * 1.20)).tanh();
                    weight_tot += w;
                }
                if weight_tot > 1e-6 {
                    (weighted_sum / weight_tot).clamp(-1.0, 1.0)
                } else {
                    0.0
                }
            }
        };
        let (rsi_14, range_pos, bouncing_from_low) =
            precomputed_rsi_range.unwrap_or_else(|| compute_rsi_and_range_position(bars, last_px));
        if score < 0.0
            && short_guard_mode.blocks_short(
                rsi_14,
                range_pos,
                bouncing_from_low,
                is_bear_contraction,
            )
        {
            return (0.0, round_dp(score, 4));
        }
        if score > 0.0
            && rsi_14 > 76.0
            && range_pos > 0.90
            && bars.last().is_some_and(|b| last_px < b.open)
        {
            let damped = round_dp(score * 0.25, 4);
            return (damped, damped);
        }
        let rounded = round_dp(score, 4);
        return (rounded, rounded);
    }

    if asset.prev_day_price > 0.0 && asset.mark_price > 0.0 {
        let r_24h = (asset.mark_price / asset.prev_day_price).ln();
        let score = (r_24h / (vol_norm * 0.08)).tanh();
        let rounded = round_dp(score.clamp(-1.0, 1.0), 4);
        return (rounded, rounded);
    }

    (0.0, 0.0)
}

/// Computes funding carry score in `[-1.0, +1.0]` from the venue's spot rate.
pub fn compute_s1_carry_score(funding_rate_hourly: f64, mom_score: f64) -> f64 {
    compute_s1_carry_score_with_expected(funding_rate_hourly, mom_score)
}

/// Computes a pure (momentum-orthogonal) funding carry score from an expected (forecast)
/// funding rate: `(-(expected_funding_hourly - 0.0000125) / 0.00015).tanh()`.
///
/// `_mom_score` is retained for signature compatibility only; v2.2 no longer blends momentum
/// into carry (S1 combines the two explicitly via [`S1ScoringConfig`]).
pub fn compute_s1_carry_score_with_expected(expected_funding_hourly: f64, _mom_score: f64) -> f64 {
    if !expected_funding_hourly.is_finite() {
        return 0.0;
    }
    let baseline = 0.0000125;
    let excess_funding = expected_funding_hourly - baseline;
    let carry_raw = (-excess_funding / 0.00015).tanh().clamp(-1.0, 1.0);
    round_dp(carry_raw, 4)
}

/// Evaluates Sleeve 1 using precomputed [`CycleFeatureCache`] and macro [`RegimeGateState`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_sleeve_s1_with_features<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    features: &CycleFeatureCache,
    regime_gate: &RegimeGateState,
    s1_budget: f64,
    top_k: usize,
    short_guard_mode: ShortBottomGuardMode,
    range_bottom_vetoed: Option<&mut HashSet<i64>>,
    scoring: &S1ScoringConfig,
    expected_funding_override: Option<&HashMap<i64, f64>>,
) -> HashMap<i64, CarryMomentumMetrics> {
    evaluate_sleeve_s1_inner(
        assets,
        bars_by_asset,
        None,
        Some(features),
        regime_gate,
        s1_budget,
        top_k,
        short_guard_mode,
        range_bottom_vetoed,
        scoring,
        expected_funding_override,
    )
}

/// Evaluates Sleeve 1 (Cross-Sectional Carry-Momentum & Market-Beta Hedge) across the universe.
pub fn evaluate_sleeve_s1<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    btc_bars: &[OhlcvBar],
    s1_budget: f64,
) -> HashMap<i64, CarryMomentumMetrics> {
    evaluate_sleeve_s1_with_config(
        assets,
        bars_by_asset,
        btc_bars,
        s1_budget,
        &S1ScoringConfig::default(),
    )
}

/// Evaluates Sleeve 1 standalone with explicit [`S1ScoringConfig`] (residual momentum toggle and
/// explicit momentum / carry composite weights).
pub fn evaluate_sleeve_s1_with_config<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    btc_bars: &[OhlcvBar],
    s1_budget: f64,
    scoring: &S1ScoringConfig,
) -> HashMap<i64, CarryMomentumMetrics> {
    evaluate_sleeve_s1_inner(
        assets,
        bars_by_asset,
        Some(btc_bars),
        None,
        &RegimeGateState::default(),
        s1_budget,
        8,
        ShortBottomGuardMode::default(),
        None,
        scoring,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_sleeve_s1_inner<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    btc_bars_opt: Option<&[OhlcvBar]>,
    features_opt: Option<&CycleFeatureCache>,
    regime_gate: &RegimeGateState,
    s1_budget: f64,
    top_k: usize,
    short_guard_mode: ShortBottomGuardMode,
    mut range_bottom_vetoed: Option<&mut HashSet<i64>>,
    scoring: &S1ScoringConfig,
    expected_funding_override: Option<&HashMap<i64, f64>>,
) -> HashMap<i64, CarryMomentumMetrics> {
    struct RawS1Metric {
        asset_id: i64,
        symbol: String,
        day_volume_usdc: f64,
        annualized_vol: f64,
        market_beta: f64,
        s1_mom_score: f64,
        s1_carry_score: f64,
        inv_vol_score: f64,
        at_range_bottom: bool,
        passes_quality: bool,
    }

    let budget = s1_budget.clamp(0.0, 1.50);
    let mut raw_metrics = Vec::with_capacity(assets.len());

    // Only build fallback btc_by_ts once when called standalone without CycleFeatureCache
    let fallback_btc_map: Option<HashMap<i64, f64>> = if features_opt.is_none() {
        Some(
            btc_bars_opt
                .unwrap_or(&[])
                .iter()
                .filter(|b| b.close.is_finite() && b.close > 0.0)
                .map(|b| (b.timestamp_ms, b.close))
                .collect(),
        )
    } else {
        None
    };
    let btc_map_for_residual: Option<&HashMap<i64, f64>> = features_opt
        .map(|f| &f.btc_close_by_ts)
        .or(fallback_btc_map.as_ref())
        .filter(|m| !m.is_empty());

    for asset in assets {
        let bars = bars_by_asset
            .get(&asset.id)
            .map(AsRef::as_ref)
            .unwrap_or(&[]);

        let feat_opt = features_opt.and_then(|f| f.per_asset.get(&asset.id));
        let quality = feat_opt
            .map(|f| f.quality)
            .unwrap_or_else(|| evaluate_asset_liquidity_quality(asset, bars));
        let annualized_vol = feat_opt
            .map(|f| f.annualized_vol)
            .unwrap_or_else(|| compute_annualized_vol(bars, asset));
        let market_beta = if let Some(f) = feat_opt {
            f.market_beta
        } else if let Some(ref map_ref) = fallback_btc_map {
            compute_market_beta_from_map(bars, map_ref, asset)
                .unwrap_or_else(|| fallback_beta(asset))
        } else {
            fallback_beta(asset)
        };

        let is_bear_contraction = regime_gate.regime == MarketRegime::BearContraction;
        let rsi_range_opt = feat_opt.map(|f| (f.rsi_14, f.range_pos, f.bouncing_from_low));
        let norm_mult_opt = feat_opt.map(|f| f.norm_mult);
        let residual = if scoring.residual_momentum_enabled {
            btc_map_for_residual.map(|m| (m, market_beta))
        } else {
            None
        };
        let (s1_mom_score, raw_s1_mom_score) = compute_s1_momentum_score_with_rsi(
            bars,
            asset,
            annualized_vol,
            rsi_range_opt,
            norm_mult_opt,
            short_guard_mode,
            is_bear_contraction,
            residual,
            scoring.horizon_mode,
        );
        let blended_funding = expected_funding_override
            .and_then(|m| m.get(&asset.id).copied())
            .filter(|v| v.is_finite())
            .or_else(|| {
                feat_opt
                    .map(|f| f.funding_expected_hourly)
                    .filter(|v| v.is_finite())
            })
            .unwrap_or_else(|| {
                let ewma = compute_funding_ewma(bars, asset.funding_rate_hourly);
                compute_funding_expected_hourly(asset.funding_rate_hourly, ewma)
            });
        let s1_carry_score = compute_s1_carry_score_with_expected(blended_funding, s1_mom_score);

        let last_px = feat_opt.map(|f| f.live_px).unwrap_or_else(|| {
            if asset.mark_price.is_finite() && asset.mark_price > 0.0 {
                asset.mark_price
            } else {
                bars.last().map(|b| b.close).unwrap_or(0.0)
            }
        });
        let at_range_bottom = if bars.len() >= 8 && last_px > 0.0 {
            let (rsi_14, range_pos, bouncing_from_low) =
                rsi_range_opt.unwrap_or_else(|| compute_rsi_and_range_position(bars, last_px));
            short_guard_mode.blocks_short(rsi_14, range_pos, bouncing_from_low, is_bear_contraction)
        } else {
            false
        };

        let eff_carry_score = if at_range_bottom {
            s1_carry_score.max(0.0)
        } else {
            s1_carry_score
        };
        let mut composite_alpha = scoring.composite(s1_mom_score, eff_carry_score);
        if at_range_bottom && composite_alpha < 0.0 {
            composite_alpha = 0.0;
        }
        let eff_vol = annualized_vol.max(0.45);
        let inv_vol_score = if asset.is_core_eligible
            && quality.passes_quality
            && composite_alpha.is_finite()
            && composite_alpha.abs() >= 0.05
        {
            (composite_alpha / eff_vol) * quality.activity_scale
        } else {
            0.0
        };
        if at_range_bottom
            && asset.is_core_eligible
            && quality.passes_quality
            && !regime_gate.block_new_shorts
            && inv_vol_score.abs() <= 1e-6
        {
            let raw_carry = compute_s1_carry_score_with_expected(blended_funding, raw_s1_mom_score);
            let raw_composite = scoring.composite(raw_s1_mom_score, raw_carry);
            if raw_composite.is_finite() && raw_composite <= -0.05 {
                if let Some(ref mut vetoed) = range_bottom_vetoed {
                    vetoed.insert(asset.id);
                }
            }
        }

        raw_metrics.push(RawS1Metric {
            asset_id: asset.id,
            symbol: asset.symbol.clone(),
            day_volume_usdc: asset.day_volume_usdc,
            annualized_vol,
            market_beta,
            s1_mom_score,
            s1_carry_score,
            inv_vol_score,
            at_range_bottom,
            passes_quality: quality.passes_quality,
        });
    }

    let eligible_scores: Vec<f64> = raw_metrics
        .iter()
        .filter(|m| m.inv_vol_score.is_finite() && m.inv_vol_score.abs() > 1e-6)
        .map(|m| m.inv_vol_score)
        .collect();
    let mean_score = if eligible_scores.len() >= 3 {
        eligible_scores.iter().sum::<f64>() / (eligible_scores.len() as f64)
    } else {
        0.0
    };

    let mut adjusted_scores: Vec<(i64, f64, f64)> = Vec::with_capacity(raw_metrics.len());
    for m in &raw_metrics {
        let mut adj = if m.inv_vol_score.is_finite() && m.inv_vol_score.abs() > 1e-6 {
            let raw_adj = 0.65 * m.inv_vol_score + 0.35 * (m.inv_vol_score - mean_score);
            // Sign-preservation guard (P1-Strat): cross-sectional demeaning can modulate conviction rank
            // but NEVER invert a positive momentum/carry coin into a SHORT (or negative into a LONG).
            if m.inv_vol_score > 0.0 {
                raw_adj.max(0.0)
            } else {
                raw_adj.min(0.0)
            }
        } else {
            0.0
        };
        if m.at_range_bottom && adj < 0.0 {
            adj = 0.0;
        }
        // Zero counter-regime scores BEFORE top_k_normalized so 100% of budget concentrates on aligned leaders
        if (regime_gate.block_new_shorts && adj < 0.0) || (regime_gate.block_new_longs && adj > 0.0)
        {
            adj = 0.0;
        }
        adjusted_scores.push((m.asset_id, adj, m.day_volume_usdc));
    }

    let weights = top_k_normalized(&adjusted_scores, top_k.max(1), budget);

    let mut out = HashMap::with_capacity(raw_metrics.len());
    for m in raw_metrics {
        let w_s1 = weights.get(&m.asset_id).copied().unwrap_or(0.0);
        out.insert(
            m.asset_id,
            CarryMomentumMetrics {
                asset_id: m.asset_id,
                symbol: m.symbol,
                annualized_vol: m.annualized_vol,
                market_beta: m.market_beta,
                s1_mom_score: m.s1_mom_score,
                s1_carry_score: m.s1_carry_score,
                w_s1_carry_mom: w_s1,
                passes_quality: m.passes_quality,
            },
        );
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_asset(id: i64, coin: &str, mark: f64, funding: f64) -> ExchangeAsset {
        ExchangeAsset {
            id,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            asset_index: id as u32,
            sz_decimals: 2,
            tick_size: 0.01,
            lot_step_size: 0.01,
            max_leverage: 20.0,
            mark_price: mark,
            mid_price: mark,
            oracle_price: mark,
            funding_rate_hourly: funding,
            day_volume_usdc: 10_000_000.0,
            open_interest_usdc: 4_000_000.0,
            prev_day_price: mark,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn test_expected_funding_lowers_carry_score_when_funding_rises() {
        let spot = compute_s1_carry_score(0.00001, 0.0);
        let elevated = compute_s1_carry_score_with_expected(0.00050, 0.0);
        assert!(
            elevated < spot,
            "higher expected funding must reduce the carry score: {elevated} vs {spot}"
        );
    }

    #[test]
    fn test_range_bottom_blocks_short_without_positive_sign_inversion() {
        let mut bars = Vec::with_capacity(26);
        let mut px = 100.0;
        for i in 0..25 {
            let open = px;
            px *= 0.985;
            bars.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 1,
                timeframe: "4h".to_string(),
                timestamp_ms: 1_700_000_000_000 + (i as i64) * 14_400_000,
                open,
                high: open * 1.002,
                low: px * 0.998,
                close: px,
                volume: 10_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        let prev = bars.last().unwrap().close;
        let bounce_px = prev * 1.005;
        bars.push(OhlcvBar {
            id: 26,
            asset_id: 1,
            timeframe: "4h".to_string(),
            timestamp_ms: 1_700_000_000_000 + 25 * 14_400_000,
            open: prev,
            high: bounce_px * 1.001,
            low: prev * 0.999,
            close: bounce_px,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: 0,
            updated_at_ms: 0,
        });
        let asset = test_asset(1, "FET", bounce_px, 0.0);
        let mom = compute_s1_momentum_score(&bars, &asset, 0.65);
        assert_eq!(
            mom, 0.0,
            "Range-bottom negative momentum must return 0.0 without flipping to +0.90"
        );
    }

    #[test]
    fn test_uniform_vol_scaling_and_uniform_demeaning_at_range_bottom() {
        // High-vol vs moderate-vol asset at range bottom with identical positive carry -> high-vol must get smaller weight (no 0.65 cap)
        let mut bars_low_vol = Vec::with_capacity(26);
        let mut bars_high_vol = Vec::with_capacity(26);
        let mut p1 = 100.0;
        let mut p2 = 100.0;
        for i in 0..25 {
            p1 *= 0.992;
            let step = if i % 2 == 0 { 0.95 } else { 1.025 };
            p2 *= step;
            bars_low_vol.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 1,
                timeframe: "4h".to_string(),
                timestamp_ms: 1_700_000_000_000 + (i as i64) * 14_400_000,
                open: p1 * 1.005,
                high: p1 * 1.006,
                low: p1 * 0.997,
                close: p1,
                volume: 10_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
            bars_high_vol.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 2,
                timeframe: "4h".to_string(),
                timestamp_ms: 1_700_000_000_000 + (i as i64) * 14_400_000,
                open: p2 * 1.01,
                high: p2 * 1.02,
                low: p2 * 0.98,
                close: p2,
                volume: 10_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        // Green bounce on final bar for both
        let b1 = bars_low_vol.last().unwrap().close * 1.004;
        bars_low_vol.push(OhlcvBar {
            id: 26,
            asset_id: 1,
            timeframe: "4h".to_string(),
            timestamp_ms: 1_700_000_000_000 + 25 * 14_400_000,
            open: b1 / 1.004,
            high: b1 * 1.001,
            low: b1 / 1.004,
            close: b1,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: 0,
            updated_at_ms: 0,
        });
        let b2 = bars_high_vol.last().unwrap().close * 1.004;
        bars_high_vol.push(OhlcvBar {
            id: 26,
            asset_id: 2,
            timeframe: "4h".to_string(),
            timestamp_ms: 1_700_000_000_000 + 25 * 14_400_000,
            open: b2 / 1.004,
            high: b2 * 1.001,
            low: b2 / 1.004,
            close: b2,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: 0,
            updated_at_ms: 0,
        });

        let a_low = test_asset(1, "LOWV", b1, -0.0005);
        let a_high = test_asset(2, "HIGHV", b2, -0.0005);
        let mut map = HashMap::new();
        map.insert(1, bars_low_vol);
        map.insert(2, bars_high_vol);

        let res = evaluate_sleeve_s1(&[a_low, a_high], &map, &[], 0.45);
        assert!(res[&2].annualized_vol > 0.65);
        assert!(
            res[&1].w_s1_carry_mom > res[&2].w_s1_carry_mom,
            "Lower-vol asset ({}) must receive strictly higher inverse-vol weight than high-vol ({})",
            res[&1].w_s1_carry_mom,
            res[&2].w_s1_carry_mom
        );

        // Uniform demeaning: 3 equal-score assets (2 uptrend + 1 range-bottom with identical funding carry) must stay balanced
        let mut map_eq = HashMap::new();
        let up_bars = |id: i64| -> Vec<OhlcvBar> {
            (0..26)
                .map(|i| {
                    let c = 100.0 * 1.008_f64.powi(i);
                    OhlcvBar {
                        id: (i + 1) as i64,
                        asset_id: id,
                        timeframe: "4h".to_string(),
                        timestamp_ms: 1_700_000_000_000 + (i as i64) * 14_400_000,
                        open: c / 1.008,
                        high: c * 1.002,
                        low: (c / 1.008) * 0.998,
                        close: c,
                        volume: 10_000.0,
                        funding_rate: 0.0,
                        created_at_ms: 0,
                        updated_at_ms: 0,
                    }
                })
                .collect()
        };
        let u1 = up_bars(10);
        let u2 = up_bars(11);
        let u3 = up_bars(12);
        let a10 = test_asset(10, "A10", u1.last().unwrap().close, -0.0004);
        let a11 = test_asset(11, "A11", u2.last().unwrap().close, -0.0004);
        let a12 = test_asset(12, "A12", u3.last().unwrap().close, -0.0004);
        map_eq.insert(10, u1);
        map_eq.insert(11, u2);
        map_eq.insert(12, u3);
        let eq_out = evaluate_sleeve_s1(&[a10, a11, a12], &map_eq, &[], 0.45);
        assert!((eq_out[&10].w_s1_carry_mom - eq_out[&11].w_s1_carry_mom).abs() < 1e-6);
    }

    #[test]
    fn test_market_beta_aligns_by_timestamp_not_tail_index() {
        let mut btc_bars = Vec::new();
        let mut asset_bars = Vec::new();
        let base_ts = 1_700_000_000_000i64;
        let step = 14_400_000i64;

        // BTC timestamps t=0..25 with alternating returns
        let mut btc_px = 50_000.0;
        let mut ast_px = 100.0;
        for i in 0..25 {
            let r = if i % 2 == 0 { 0.02 } else { -0.015 };
            btc_px *= 1.0 + r;
            btc_bars.push(OhlcvBar {
                id: i + 1,
                asset_id: 1,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + i * step,
                open: btc_px,
                high: btc_px,
                low: btc_px,
                close: btc_px,
                volume: 1_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
            // Asset starts 5 bars later (t=5..25) and has +1.5x BTC return at matching timestamps!
            // If misaligned by tail index (i=5..25 vs btc i=0..20), phase shifts by 1 bar -> negative correlation!
            if i >= 5 {
                ast_px *= 1.0 + 1.5 * r;
                asset_bars.push(OhlcvBar {
                    id: i + 1,
                    asset_id: 2,
                    timeframe: "4h".to_string(),
                    timestamp_ms: base_ts + i * step,
                    open: ast_px,
                    high: ast_px,
                    low: ast_px,
                    close: ast_px,
                    volume: 1_000.0,
                    funding_rate: 0.0,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                });
            }
        }
        let sol = test_asset(2, "SOL", ast_px, 0.0);
        let beta = compute_market_beta(&asset_bars, &btc_bars, &sol);
        assert!(
            (beta - 1.50).abs() < 0.15,
            "Timestamp-aligned beta should be ~1.50, got {beta}"
        );

        // Disjoint timestamps fall back cleanly to default beta instead of garbage covariance
        let disjoint_asset: Vec<OhlcvBar> = asset_bars
            .iter()
            .map(|b| {
                let mut c = b.clone();
                c.timestamp_ms += 1_000_000_000;
                c
            })
            .collect();
        let fallback_beta = compute_market_beta(&disjoint_asset, &btc_bars, &sol);
        assert!((fallback_beta - 1.35).abs() < 1e-6);
    }

    #[test]
    fn test_s1_zeros_dead_books_and_prevents_low_vol_amplification() {
        // 1. Dead sparse book (kSHIB: 3/12 active bars) must get 0.0 weight even with strong funding carry
        let mut kshib_bars = Vec::with_capacity(20);
        let mut px = 0.012;
        for i in 0..20 {
            let active = i >= 17;
            if active {
                px *= 1.015;
            }
            kshib_bars.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 100,
                timeframe: "1h".to_string(),
                timestamp_ms: 1_700_000_000_000 + (i as i64) * 3_600_000,
                open: px,
                high: if active { px * 1.005 } else { px },
                low: if active { px * 0.995 } else { px },
                close: px,
                volume: if active { 50_000.0 } else { 0.0 },
                funding_rate: -0.0004,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        let mut kshib = test_asset(100, "kSHIB", px, -0.0004);
        kshib.tick_size = 0.000001;
        kshib.day_volume_usdc = 12_000.0;

        // 2. Stagnant thin low-vol asset (6/12 active, $6k vol, low realized vol ~0.18 -> floored at 0.45)
        //    vs active liquid mover (12/12 active, $500k vol, ~0.55 vol) with comparable upward drift
        let mut thin_bars = Vec::with_capacity(20);
        let mut active_bars = Vec::with_capacity(20);
        let mut p_thin = 10.0;
        let mut p_act = 10.0;
        for i in 0..20 {
            let thin_live = !(8..14).contains(&i); // 6/12 active in trailing 12 bars
            if thin_live {
                p_thin *= 1.006;
            }
            thin_bars.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 101,
                timeframe: "1h".to_string(),
                timestamp_ms: 1_700_000_000_000 + (i as i64) * 3_600_000,
                open: p_thin,
                high: if thin_live { p_thin * 1.006 } else { p_thin },
                low: if thin_live { p_thin * 0.994 } else { p_thin },
                close: p_thin,
                volume: if thin_live { 500.0 } else { 0.0 },
                funding_rate: -0.0002,
                created_at_ms: 0,
                updated_at_ms: 0,
            });

            let step = if i % 2 == 0 { 0.998 } else { 1.012 };
            let open_a = p_act;
            p_act *= step;
            active_bars.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 102,
                timeframe: "1h".to_string(),
                timestamp_ms: 1_700_000_000_000 + (i as i64) * 3_600_000,
                open: open_a,
                high: open_a.max(p_act) * 1.004,
                low: open_a.min(p_act) * 0.996,
                close: p_act,
                volume: 50_000.0,
                funding_rate: -0.0002,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        let mut thin = test_asset(101, "THIN", p_thin, -0.0002);
        thin.tick_size = 0.001;
        thin.day_volume_usdc = 6_000.0;

        let mut active = test_asset(102, "ACTV", p_act, -0.0002);
        active.tick_size = 0.001;
        active.day_volume_usdc = 500_000.0;

        let mut bars_map = HashMap::new();
        bars_map.insert(100, kshib_bars);
        bars_map.insert(101, thin_bars);
        bars_map.insert(102, active_bars);

        let res = evaluate_sleeve_s1(&[kshib, thin, active], &bars_map, &[], 0.45);
        assert!(!res[&100].passes_quality);
        assert_eq!(res[&100].w_s1_carry_mom, 0.0);
        assert!(res[&101].passes_quality);
        assert!(res[&102].passes_quality);
        assert!(res[&101].annualized_vol < 0.45);
        assert!(res[&102].annualized_vol > 0.55);
        assert!(
            res[&102].w_s1_carry_mom > res[&101].w_s1_carry_mom,
            "Active liquid mover ({}) must outweigh stagnant thin low-vol coin ({})",
            res[&102].w_s1_carry_mom,
            res[&101].w_s1_carry_mom
        );

        // 3. Verify eff_vol >= 0.45 floor: two liquid 12/12 coins at range bottom with identical
        //    positive carry (and zero momentum) at vol=0.18 vs vol=0.40 must receive equal weight
        //    (no 1.8x/4x low-vol amplification below 0.45).
        let mk_bottom_bars = |id: i64, swing: f64| -> Vec<OhlcvBar> {
            let mut out = Vec::with_capacity(26);
            let mut p = 100.0;
            for i in 0..25 {
                let mult = if i % 2 == 0 {
                    0.992 - swing
                } else {
                    0.992 + swing
                };
                let open = p;
                p *= mult;
                out.push(OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: 1_700_000_000_000 + (i as i64) * 14_400_000,
                    open,
                    high: open.max(p) * 1.005,
                    low: open.min(p) * 0.995,
                    close: p,
                    volume: 50_000.0,
                    funding_rate: -0.0005,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                });
            }
            let prev = out.last().unwrap().close;
            let bounce = prev * 1.004;
            out.push(OhlcvBar {
                id: 26,
                asset_id: id,
                timeframe: "4h".to_string(),
                timestamp_ms: 1_700_000_000_000 + 25 * 14_400_000,
                open: prev,
                high: bounce * 1.002,
                low: prev * 0.998,
                close: bounce,
                volume: 50_000.0,
                funding_rate: -0.0005,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
            out
        };
        let b_v18 = mk_bottom_bars(201, 0.0);
        let b_v40 = mk_bottom_bars(202, 0.0075);
        let a_v18 = test_asset(201, "V18", b_v18.last().unwrap().close, -0.0005);
        let a_v40 = test_asset(202, "V40", b_v40.last().unwrap().close, -0.0005);
        let mut floor_map = HashMap::new();
        floor_map.insert(201, b_v18);
        floor_map.insert(202, b_v40);
        let floor_res = evaluate_sleeve_s1(&[a_v18, a_v40], &floor_map, &[], 0.45);
        assert!(floor_res[&201].annualized_vol < 0.25);
        assert!(
            floor_res[&202].annualized_vol > 0.30 && floor_res[&202].annualized_vol <= 0.45,
            "Expected second coin vol in (0.30, 0.45], got {}",
            floor_res[&202].annualized_vol
        );
        assert!(
            (floor_res[&201].w_s1_carry_mom - floor_res[&202].w_s1_carry_mom).abs() < 1e-6,
            "Coins below 0.45 eff_vol floor must receive equal weight ({} vs {})",
            floor_res[&201].w_s1_carry_mom,
            floor_res[&202].w_s1_carry_mom
        );
    }

    #[test]
    fn test_r14_m9_mixed_timeframe_and_mislabeled_bars_annualized_vol() {
        let step_4h = 14_400_000i64;
        let step_1h = 3_600_000i64;
        let asset = test_asset(301, "SOL", 104.0, 0.0);
        let closes = [100.0, 101.0, 99.5, 102.0, 100.5, 103.0, 101.5, 104.0];

        let mk = |ts_ms: i64, tf: &str, c: f64| OhlcvBar {
            id: ts_ms,
            asset_id: 301,
            timeframe: tf.to_string(),
            timestamp_ms: ts_ms,
            open: c,
            high: c * 1.002,
            low: c * 0.998,
            close: c,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: 0,
            updated_at_ms: 0,
        };

        let bars_4h: Vec<OhlcvBar> = closes
            .iter()
            .enumerate()
            .map(|(i, &c)| mk((i as i64 + 1) * step_4h, "4h", c))
            .collect();
        let vol_4h = compute_annualized_vol(&bars_4h, &asset);

        // Mislabeled "1m" on true 4h timestamps uses timestamp deltas instead of 15.5x blow-up
        let bars_mislabeled: Vec<OhlcvBar> = closes
            .iter()
            .enumerate()
            .map(|(i, &c)| mk((i as i64 + 1) * step_4h, "1m", c))
            .collect();
        let vol_mislabeled = compute_annualized_vol(&bars_mislabeled, &asset);
        assert!(
            (vol_4h - vol_mislabeled).abs() < 1e-9,
            "Mislabeled 1m bars on 4h timestamps must recover exact 4h vol ({vol_4h} vs {vol_mislabeled})"
        );

        // Mixed 4h + 1h bars recover true time-normalized sigma rather than assuming last bar's 1h
        let mut mixed = Vec::new();
        let mut ts = 1_700_000_000_000i64;
        let mut px = 100.0;
        for i in 0..8 {
            ts += step_4h;
            px *= if i % 2 == 0 { 1.015 } else { 0.985 };
            mixed.push(mk(ts, "4h", px));
        }
        for i in 0..8 {
            ts += step_1h;
            px *= if i % 2 == 0 { 1.0075 } else { 0.9925 };
            mixed.push(mk(ts, "1h", px));
        }
        let vol_mixed = compute_annualized_vol(&mixed, &asset);
        assert!(
            vol_mixed > 0.35 && vol_mixed < 1.30,
            "Mixed 4h+1h annualized vol must reflect time-normalized sigma, got {vol_mixed}"
        );

        // Inconsistent unknown labels with zero timestamps fall back safely to 24h prev_day_price / 0.65
        let bad_ts_bars: Vec<OhlcvBar> = closes
            .iter()
            .enumerate()
            .map(|(i, &c)| mk(0, if i % 2 == 0 { "4h" } else { "weird" }, c))
            .collect();
        let mut fallback_asset = asset;
        fallback_asset.prev_day_price = 104.0;
        let vol_fb = compute_annualized_vol(&bad_ts_bars, &fallback_asset);
        assert!((vol_fb - 0.25).abs() < 1e-6);
    }

    #[test]
    fn test_s1_1h_vs_4h_wall_clock_momentum_invariance() {
        let base_ts = 1_700_000_000_000i64;
        let step_4h = 14_400_000i64;
        let step_1h = 3_600_000i64;
        let r_4h = 1.008_f64;
        let r_1h = r_4h.powf(0.25);

        let mut bars_4h = Vec::with_capacity(50);
        let mut px4 = 100.0;
        for i in 0..50 {
            let open = px4;
            px4 *= r_4h;
            bars_4h.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 1,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + (i as i64) * step_4h,
                open,
                high: px4 * 1.003,
                low: open * 0.997,
                close: px4,
                volume: 50_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }

        let mut bars_1h = Vec::with_capacity(200);
        let mut px1 = 100.0;
        for i in 0..200 {
            let open = px1;
            px1 *= r_1h;
            bars_1h.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 1,
                timeframe: "1h".to_string(),
                timestamp_ms: base_ts + (i as i64) * step_1h,
                open,
                high: px1 * 1.0015,
                low: open * 0.9985,
                close: px1,
                volume: 12_500.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }

        let a4 = test_asset(1, "SOL", bars_4h.last().unwrap().close, 0.0);
        let a1 = test_asset(1, "SOL", bars_1h.last().unwrap().close, 0.0);
        let mom_4h = compute_s1_momentum_score(&bars_4h, &a4, 0.50);
        let mom_1h = compute_s1_momentum_score(&bars_1h, &a1, 0.50);
        assert!(
            (mom_4h - mom_1h).abs() < 0.02,
            "1h ({mom_1h}) and 4h ({mom_4h}) wall-clock S1 momentum must match"
        );
    }

    #[test]
    fn test_v22_s1_carry_score_is_pure_and_orthogonal_to_momentum() {
        let rate = 0.0001625; // excess = +0.00015 -> tanh(-1.0)
        let expected = round_dp((-1.0_f64).tanh(), 4);
        let with_neg_mom = compute_s1_carry_score_with_expected(rate, -1.0);
        let with_zero_mom = compute_s1_carry_score_with_expected(rate, 0.0);
        let with_pos_mom = compute_s1_carry_score_with_expected(rate, 1.0);
        assert_eq!(with_neg_mom, expected);
        assert_eq!(with_zero_mom, expected);
        assert_eq!(with_pos_mom, expected);
        // Baseline 0.0000125 -> 0.0; non-finite -> 0.0
        assert_eq!(compute_s1_carry_score_with_expected(0.0000125, 0.9), 0.0);
        assert_eq!(compute_s1_carry_score_with_expected(f64::NAN, 0.5), 0.0);
    }

    #[test]
    fn test_v22_s1_btc_residual_momentum_and_explicit_weights() {
        let base_ts = 1_700_000_000_000_i64;
        let step = 14_400_000_i64;
        let mut btc_bars = Vec::with_capacity(45);
        let mut alt_beta_only = Vec::with_capacity(45);
        let mut alt_alpha = Vec::with_capacity(45);
        let mut btc_px = 50_000.0;
        let mut p_beta = 100.0;
        let mut p_alpha = 100.0;

        for i in 0..45_i64 {
            // Alternating +2% / -0.5% BTC returns so beta estimation has non-zero variance
            let r_btc: f64 = if i % 2 == 0 { 0.02 } else { -0.005 };
            let ob = btc_px;
            btc_px *= r_btc.exp();
            btc_bars.push(OhlcvBar {
                id: i + 1,
                asset_id: 1,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + i * step,
                open: ob,
                high: ob.max(btc_px) * 1.002,
                low: ob.min(btc_px) * 0.998,
                close: btc_px,
                volume: 50_000.0,
                funding_rate: 0.0000125,
                created_at_ms: 0,
                updated_at_ms: 0,
            });

            // Alt 1 moves purely as 1.5x BTC -> residual return = 0
            let o1 = p_beta;
            p_beta *= (1.5 * r_btc).exp();
            alt_beta_only.push(OhlcvBar {
                id: i + 1,
                asset_id: 2,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + i * step,
                open: o1,
                high: o1.max(p_beta) * 1.002,
                low: o1.min(p_beta) * 0.998,
                close: p_beta,
                volume: 50_000.0,
                funding_rate: 0.0000125,
                created_at_ms: 0,
                updated_at_ms: 0,
            });

            // Alt 2 moves as 1.5x BTC + 0.006/bar idiosyncratic alpha -> strong positive residual
            let o2 = p_alpha;
            p_alpha *= (1.5 * r_btc + 0.006).exp();
            alt_alpha.push(OhlcvBar {
                id: i + 1,
                asset_id: 3,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + i * step,
                open: o2,
                high: o2.max(p_alpha) * 1.002,
                low: o2.min(p_alpha) * 0.998,
                close: p_alpha,
                volume: 50_000.0,
                funding_rate: 0.0000125,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }

        let btc = test_asset(1, "BTC", btc_px, 0.0000125);
        let a_beta = test_asset(2, "SOL", p_beta, 0.0000125);
        let a_alpha = test_asset(3, "HYPE", p_alpha, 0.0000125);

        let btc_map: HashMap<i64, f64> =
            btc_bars.iter().map(|b| (b.timestamp_ms, b.close)).collect();

        // Direct residual helper: pure 1.5x BTC mover has ~0 residual momentum; alpha mover > 0; BTC un-zeroed
        let raw_sol = compute_s1_momentum_score(&alt_beta_only, &a_beta, 0.60);
        let resid_sol =
            compute_s1_residual_momentum_score(&alt_beta_only, &a_beta, 0.60, &btc_map, 1.5);
        let resid_hype =
            compute_s1_residual_momentum_score(&alt_alpha, &a_alpha, 0.60, &btc_map, 1.5);
        let resid_btc = compute_s1_residual_momentum_score(&btc_bars, &btc, 0.40, &btc_map, 1.0);
        assert!(
            raw_sol > 0.3,
            "raw SOL momentum should be strong: {raw_sol}"
        );
        assert!(
            resid_sol.abs() < 0.02,
            "pure 1.5x BTC mover must have ~0 residual momentum, got {resid_sol}"
        );
        assert!(
            resid_hype > 0.35,
            "outperforming alt must retain positive residual momentum, got {resid_hype}"
        );
        assert!(
            resid_btc > 0.3,
            "BTC itself must not self-cancel under residual momentum, got {resid_btc}"
        );

        // Toggle off restores raw momentum in evaluate_sleeve_s1_with_config
        let mut bars_map = HashMap::new();
        bars_map.insert(1, btc_bars.clone());
        bars_map.insert(2, alt_beta_only);
        bars_map.insert(3, alt_alpha);

        let assets = vec![btc, a_beta, a_alpha];
        let res_on = evaluate_sleeve_s1(&assets, &bars_map, &btc_bars, 0.40);
        let res_off = evaluate_sleeve_s1_with_config(
            &assets,
            &bars_map,
            &btc_bars,
            0.40,
            &S1ScoringConfig {
                residual_momentum_enabled: false,
                ..S1ScoringConfig::default()
            },
        );
        assert!(res_on[&2].s1_mom_score.abs() < 0.05);
        assert!(res_off[&2].s1_mom_score > 0.30);
        assert!(res_on[&3].w_s1_carry_mom > res_on[&2].w_s1_carry_mom);

        // Explicit weights (0.55 mom / 0.45 carry vs carry-only 0.0 / 1.0)
        let default_cfg = S1ScoringConfig::default();
        assert!((default_cfg.composite(0.4, -0.2) - (0.55 * 0.4 + 0.45 * -0.2)).abs() < 1e-12);
        let carry_only = S1ScoringConfig {
            residual_momentum_enabled: true,
            momentum_weight: 0.0,
            carry_weight: 1.0,
            ..S1ScoringConfig::default()
        };
        assert!((carry_only.composite(0.8, -0.5) - (-0.5)).abs() < 1e-12);
    }

    #[test]
    fn test_s1_horizon_mode_medium_and_blend_filter_short_pullback() {
        assert_eq!(S1HorizonMode::parse("medium"), S1HorizonMode::Medium);
        assert_eq!(S1HorizonMode::parse("BLEND"), S1HorizonMode::Blend);
        assert_eq!(S1HorizonMode::parse("unknown"), S1HorizonMode::Fast);
        assert_eq!(S1HorizonMode::Medium.as_str(), "medium");
        assert_eq!(S1HorizonMode::Blend.as_str(), "blend");
        assert_eq!(S1HorizonMode::Fast.as_str(), "fast");

        // Build 140 4h bars (~23.3 days): steady uptrend for 132 bars, then sharp 1.3-day pullback.
        let base_ts: i64 = 1_700_000_000_000;
        let step: i64 = 4 * 3_600_000;
        let mut px = 100.0;
        let mut bars = Vec::with_capacity(140);
        for i in 0..140_i64 {
            let r: f64 = if i < 132 { 0.0045 } else { -0.014 };
            let open = px;
            px *= r.exp();
            bars.push(OhlcvBar {
                id: i + 1,
                asset_id: 1,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + i * step,
                open,
                high: open.max(px) * 1.002,
                low: open.min(px) * 0.998,
                close: px,
                volume: 100_000.0,
                funding_rate: 0.0000125,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        let asset = test_asset(1, "SOL", px, 0.0000125);
        let fast_score = compute_s1_momentum_score_with_rsi(
            &bars,
            &asset,
            0.60,
            None,
            None,
            ShortBottomGuardMode::default(),
            false,
            None,
            S1HorizonMode::Fast,
        )
        .0;
        let medium_score = compute_s1_momentum_score_with_rsi(
            &bars,
            &asset,
            0.60,
            None,
            None,
            ShortBottomGuardMode::default(),
            false,
            None,
            S1HorizonMode::Medium,
        )
        .0;
        let blend_score = compute_s1_momentum_score_with_rsi(
            &bars,
            &asset,
            0.60,
            None,
            None,
            ShortBottomGuardMode::default(),
            false,
            None,
            S1HorizonMode::Blend,
        )
        .0;

        assert!(
            medium_score > 0.45,
            "Medium 7d/14d/21d horizon should stay strongly positive through a 1d pullback, got {medium_score}"
        );
        assert!(
            medium_score > fast_score + 0.25,
            "Medium ({medium_score}) should materially exceed Fast ({fast_score}) after short pullback"
        );
        assert!(
            blend_score > fast_score,
            "Blend ({blend_score}) should exceed Fast ({fast_score}) after short pullback"
        );
    }
}
