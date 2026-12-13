//! Sleeve 5: HIP-3 TradFi Reversion, Carry & 7d Trend Sleeve (`aegis-signals::tradfi_sleeve`).
//!
//! Operates strictly on eligible HIP-3 TradFi perpetuals (e.g. TradeXYZ `xyz:NVDA`, `xyz:SP500`,
//! `xyz:EUR`, `xyz:GOLD`, `xyz:BRENTOIL`) identified via [`aegis_core::is_hip3_tradfi_coin`]:
//! - 1-day mean reversion (`6` 4h-eq bars), attenuated during vertical downward macro shocks (`flush_atr <= -3.0`).
//! - 24-hour expected funding carry (`(-(expected_funding_hourly - 0.0000125) / 0.00015).tanh()`).
//! - 7-day trend (`42` 4h-eq bars).
//! - Inverse-volatility scaling with a `0.08` annualized volatility floor so FX/Indices size cleanly.
//! - Causal 30d pairwise correlation cluster cap via [`crate::correlation::select_diversified_candidates`].
//! - Gross weight normalized to `s5_tradfi_budget` and merged into the S3 weight channel with
//!   `event_trigger = Some("TRADFI_REV_CARRY")` so MariaDB schema stays migration-free.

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
use std::collections::HashMap;

pub const TRIGGER_TRADFI_REV_CARRY: &str = "TRADFI_REV_CARRY";

/// Annualized volatility floor for Sleeve 5 TradFi inverse-vol sizing (prevents FX/Index blow-up).
pub const TRADFI_VOL_FLOOR: f64 = 0.08;
const TRADFI_VOL_CAP: f64 = 3.20;
const MS_PER_YEAR: f64 = 365.0 * 86_400_000.0;
const MAX_VALID_BAR_LOG_RETURN: f64 = 1.10;
const MIN_COMPOSITE_DEADBAND: f64 = 0.05;

/// Configuration for Sleeve 5 (HIP-3 TradFi Reversion, Carry & 7d Trend).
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

/// Estimates realized annualized volatility for a HIP-3 TradFi asset from trailing bar log-returns,
/// using a `0.08` floor (instead of crypto's `0.18` floor) so FX and equity indices retain accurate
/// horizon scaling while avoiding inverse-vol blow-ups.
pub fn compute_tradfi_annualized_vol(bars: &[OhlcvBar], asset: &ExchangeAsset) -> f64 {
    if bars.len() >= 6 {
        let start = bars.len().saturating_sub(181);
        let slice = &bars[start..];
        let mut timed_pairs: Vec<(f64, f64)> = Vec::with_capacity(slice.len().saturating_sub(1));
        for pair in slice.windows(2) {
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

/// Evaluates Sleeve 5 (HIP-3 TradFi Reversion, Carry & 7d Trend) standalone over eligible HIP-3 assets.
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
    )
}

/// Evaluates Sleeve 5 using a precomputed [`CycleFeatureCache`].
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
        let mult = feat_opt
            .map(|f| f.norm_mult)
            .unwrap_or_else(|| (4.0 / infer_bar_hours(bars)).clamp(0.25, 16.0));

        let vol_1d = (annualized_vol * (24.0_f64 / 8760.0).sqrt()).max(0.002);
        let vol_7d = (annualized_vol * (168.0_f64 / 8760.0).sqrt()).max(0.005);

        let lb_1d = (6.0 * mult).round().max(1.0) as usize;
        let r_1d = if live_px > 0.0 && bars.len() > lb_1d {
            let ref_px = bars[bars.len() - 1 - lb_1d].close;
            if ref_px.is_finite() && ref_px > 0.0 {
                (live_px / ref_px).ln()
            } else {
                0.0
            }
        } else if live_px > 0.0 && asset.prev_day_price.is_finite() && asset.prev_day_price > 0.0 {
            (live_px / asset.prev_day_price).ln()
        } else {
            0.0
        };

        let flush_atr_mult = compute_tradfi_flush_atr(asset, bars, feat_opt);
        let rev_raw = if r_1d.is_finite() {
            -(r_1d / (vol_1d * 1.2)).tanh().clamp(-1.0, 1.0)
        } else {
            0.0
        };
        let reversion_1d_score = if (rev_raw > 0.0 && flush_atr_mult <= -3.0)
            || (rev_raw < 0.0 && flush_atr_mult >= 3.0)
        {
            let excess = (flush_atr_mult.abs() - 3.0).max(0.0);
            let atten = (0.35 - 0.10 * excess).clamp(0.10, 0.35);
            round_dp(rev_raw * atten, 4)
        } else {
            round_dp(rev_raw, 4)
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
        let trend_7d_score = if live_px > 0.0 && bars.len() > lb_7d {
            let ref_px = bars[bars.len() - 1 - lb_7d].close;
            if ref_px.is_finite() && ref_px > 0.0 {
                let r_7d = (live_px / ref_px).ln();
                if r_7d.is_finite() {
                    round_dp((r_7d / (vol_7d * 1.2)).tanh().clamp(-1.0, 1.0), 4)
                } else {
                    0.0
                }
            } else {
                0.0
            }
        } else {
            0.0
        };

        let composite_score = if w_sum > 1e-9 {
            round_dp(
                ((w_rev * reversion_1d_score
                    + w_carry * carry_24h_score
                    + w_trend * trend_7d_score)
                    / w_sum)
                    .clamp(-1.0, 1.0),
                4,
            )
        } else {
            0.0
        };

        let eligible = (asset.is_core_eligible || asset.is_event_eligible)
            && quality.passes_quality
            && live_px.is_finite()
            && live_px > 0.0;
        let inv_vol_score = if eligible
            && composite_score.is_finite()
            && composite_score.abs() >= MIN_COMPOSITE_DEADBAND
        {
            (composite_score / annualized_vol.max(TRADFI_VOL_FLOOR)) * quality.activity_scale
        } else {
            0.0
        };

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
            passes_quality: quality.passes_quality,
        });
    }

    if raw_items.is_empty() {
        return HashMap::new();
    }

    let mut ranked_indices: Vec<usize> = raw_items
        .iter()
        .enumerate()
        .filter(|(_, item)| item.inv_vol_score.is_finite() && item.inv_vol_score.abs() > 1e-6)
        .map(|(i, _)| i)
        .collect();
    ranked_indices.sort_by(|&a, &b| {
        raw_items[b]
            .composite_score
            .abs()
            .total_cmp(&raw_items[a].composite_score.abs())
            .then_with(|| {
                raw_items[b]
                    .inv_vol_score
                    .abs()
                    .total_cmp(&raw_items[a].inv_vol_score.abs())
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
    });

    let weights_slice: Vec<f64> = raw_items.iter().map(|i| i.inv_vol_score).collect();
    let asset_ids_slice: Vec<i64> = raw_items.iter().map(|i| i.asset_id).collect();
    let empty_corr: HashMap<(i64, i64), f64> = HashMap::new();
    let corr_ref = corr_map_opt.unwrap_or(&empty_corr);

    let picked = select_diversified_candidates(
        &ranked_indices,
        &weights_slice,
        &asset_ids_slice,
        corr_ref,
        corr_threshold,
        max_per_cluster,
        max_positions,
    );

    let mut weights_by_id: HashMap<i64, f64> = HashMap::with_capacity(picked.len());
    if eff_budget > 1e-9 && !picked.is_empty() {
        let denom: f64 = picked
            .iter()
            .map(|&idx| raw_items[idx].inv_vol_score.abs())
            .sum();
        if denom.is_finite() && denom > 1e-9 {
            for &idx in &picked {
                let raw = (raw_items[idx].inv_vol_score / denom) * eff_budget;
                let mag = ((raw.abs() * 10_000.0 + 1e-9).floor()) / 10_000.0;
                let w = if mag <= 0.0 { 0.0 } else { mag.copysign(raw) };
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
            open_interest_usdc: 10_000_000.0,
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

        let mut map = ConfigMap::from_defaults();
        map.insert("enable_hip3_xyz_tradfi", "true");
        map.insert("s5_tradfi_budget", "0.35");
        map.insert("tradfi_reversion_weight", "0.50");
        map.insert("tradfi_carry_weight", "0.25");
        map.insert("tradfi_trend_7d_weight", "0.25");
        map.insert("tradfi_max_positions", "6");
        map.insert("tradfi_min_raw_atr_bps", "10.0");
        let parsed = TradFiSleeveConfig::from_config_map(&map);
        assert!(parsed.enabled);
        assert!((parsed.budget - 0.35).abs() < 1e-9);
        assert!((parsed.reversion_weight - 0.50).abs() < 1e-9);
        assert!((parsed.carry_weight - 0.25).abs() < 1e-9);
        assert!((parsed.trend_7d_weight - 0.25).abs() < 1e-9);
        assert_eq!(parsed.max_positions, 6);
        assert!((parsed.min_raw_atr_bps - 10.0).abs() < 1e-9);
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

        let a1 = mk_tradfi_asset(1, "xyz:NVDA", dip_last, 0.01, -0.00012);
        let a2 = mk_tradfi_asset(2, "xyz:AMD", dip_last, 0.01, -0.00011);
        let a3 = mk_tradfi_asset(3, "xyz:MU", dip_last, 0.01, -0.00010);
        let a4 = mk_tradfi_asset(4, "xyz:EUR", eur_last, 0.0001, -0.00009);
        let a5 = mk_tradfi_asset(5, "xyz:BRENTOIL", dip_last, 0.01, -0.00008);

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
}
