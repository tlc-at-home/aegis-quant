//! Causal Trailing-Window Empirical Correlation & Cluster Diversification (`aegis-signals::correlation`).
//!
//! Implements Grinold breadth / anti-clustering diversification directly from trailing bar
//! log-returns without hardcoded sector tables:
//! - Computes strictly causal pairwise return correlations over a trailing window (default 30d),
//!   filtering corrupt single-bar discontinuities (`|ln(r)| > 1.10`) and shrinking low-overlap
//!   pairs toward `0.0` (never artificially inflating uncorrelated pairs toward a crypto constant).
//! - Applies smooth inverse-correlation-cluster scaling `w_i / (1 + strength * sum_{j!=i, same_side} max(0, rho_ij)^power)`
//!   so crowded correlated clusters (e.g. 5 L1s or 5 Memes) share one sector-sized budget instead
//!   of crowding out independent sectors (Privacy, Gold/RWA, AI, DeFi, or non-crypto perps).

use aegis_core::OhlcvBar;
use std::collections::{BTreeMap, HashMap};

const MAX_VALID_BAR_LOG_RETURN: f64 = 1.10;
const MIN_OVERLAP_BARS: usize = 12;
const FULL_CONFIDENCE_OVERLAP_BARS: usize = 60;

/// Canonical symmetric key for unordered asset pairs `(min(a, b), max(a, b))`.
#[inline]
pub fn corr_pair_key(a: i64, b: i64) -> (i64, i64) {
    if a <= b {
        (a, b)
    } else {
        (b, a)
    }
}

/// Looks up the pairwise correlation between `a` and `b` (`1.0` for `a == b`, `0.0` when missing).
#[inline]
pub fn lookup_pairwise_corr(corr_map: &HashMap<(i64, i64), f64>, a: i64, b: i64) -> f64 {
    if a == b {
        return 1.0;
    }
    corr_map
        .get(&corr_pair_key(a, b))
        .copied()
        .filter(|v| v.is_finite())
        .unwrap_or(0.0)
}

/// Computes strictly causal trailing `lookback_days` pairwise log-return correlations across `asset_ids`.
///
/// Low-overlap pairs (`overlap < 60` bars) are shrunk smoothly toward `0.0` so genuinely
/// uncorrelated instruments are never biased toward a positive fallback correlation.
pub fn compute_pairwise_correlations<B: AsRef<[OhlcvBar]>>(
    bars_by_asset: &HashMap<i64, B>,
    asset_ids: &[i64],
    lookback_days: u32,
) -> HashMap<(i64, i64), f64> {
    let n = asset_ids.len();
    if n < 2 {
        return HashMap::new();
    }
    let window_ms = (lookback_days.clamp(5, 180) as i64).saturating_mul(86_400_000);

    let mut global_max_ts: i64 = 0;
    for &id in asset_ids {
        if let Some(bars_ref) = bars_by_asset.get(&id) {
            if let Some(last) = bars_ref
                .as_ref()
                .iter()
                .rev()
                .find(|b| b.close.is_finite() && b.close > 0.0)
            {
                if last.timestamp_ms > global_max_ts {
                    global_max_ts = last.timestamp_ms;
                }
            }
        }
    }
    let cutoff_ts = global_max_ts.saturating_sub(window_ms);

    let mut ret_maps: Vec<HashMap<i64, f64>> = Vec::with_capacity(n);
    for &id in asset_ids {
        let mut rmap: HashMap<i64, f64> = HashMap::new();
        if let Some(bars_ref) = bars_by_asset.get(&id) {
            let bars = bars_ref.as_ref();
            if global_max_ts > 0 {
                let mut sorted_closes: BTreeMap<i64, f64> = BTreeMap::new();
                for b in bars {
                    if b.timestamp_ms >= cutoff_ts && b.close.is_finite() && b.close > 0.0 {
                        sorted_closes.insert(b.timestamp_ms, b.close);
                    }
                }
                let mut prev: Option<(i64, f64)> = None;
                for (ts, close) in sorted_closes {
                    if let Some((prev_ts, prev_close)) = prev {
                        if ts > prev_ts && prev_close > 0.0 {
                            let r = (close / prev_close).ln();
                            if r.is_finite() && r.abs() <= MAX_VALID_BAR_LOG_RETURN {
                                rmap.insert(ts, r);
                            }
                        }
                    }
                    prev = Some((ts, close));
                }
            }
        }
        ret_maps.push(rmap);
    }

    let mut out: HashMap<(i64, i64), f64> = HashMap::with_capacity(n * (n - 1) / 2);
    for i in 0..n {
        if ret_maps[i].len() < MIN_OVERLAP_BARS {
            continue;
        }
        for j in (i + 1)..n {
            if ret_maps[j].len() < MIN_OVERLAP_BARS {
                continue;
            }
            let (small, large) = if ret_maps[i].len() <= ret_maps[j].len() {
                (&ret_maps[i], &ret_maps[j])
            } else {
                (&ret_maps[j], &ret_maps[i])
            };
            let mut sum_x = 0.0;
            let mut sum_y = 0.0;
            let mut sum_xx = 0.0;
            let mut sum_yy = 0.0;
            let mut sum_xy = 0.0;
            let mut m = 0usize;
            for (&ts, &x) in small {
                if let Some(&y) = large.get(&ts) {
                    sum_x += x;
                    sum_y += y;
                    sum_xx += x * x;
                    sum_yy += y * y;
                    sum_xy += x * y;
                    m += 1;
                }
            }
            if m < MIN_OVERLAP_BARS {
                continue;
            }
            let mf = m as f64;
            let cov_num = sum_xy - (sum_x * sum_y) / mf;
            let var_x = (sum_xx - (sum_x * sum_x) / mf).max(0.0);
            let var_y = (sum_yy - (sum_y * sum_y) / mf).max(0.0);
            let denom = (var_x * var_y).sqrt();
            if !denom.is_finite() || denom <= 1e-18 {
                continue;
            }
            let raw_rho = (cov_num / denom).clamp(-1.0, 1.0);
            let shrink = (mf / (FULL_CONFIDENCE_OVERLAP_BARS as f64)).clamp(0.0, 1.0);
            let rho = (raw_rho * shrink).clamp(-1.0, 1.0);
            if rho.is_finite() {
                out.insert(corr_pair_key(asset_ids[i], asset_ids[j]), rho);
            }
        }
    }

    out
}

/// Applies smooth same-direction inverse-correlation-cluster weighting (`R^power` anti-clustering)
/// while preserving the pre-diversification total directional gross weight.
///
/// Missing pairs (e.g. newly listed assets with insufficient overlap) default to the median
/// observed correlation among active pairs rather than `0.0`, preventing newly listed coins from
/// receiving an artificial diversification boost.
pub fn diversify_same_side_cluster_weights(
    weights: &[f64],
    asset_ids: &[i64],
    corr_map: &HashMap<(i64, i64), f64>,
    strength: f64,
    power: f64,
) -> Vec<f64> {
    let n = weights.len().min(asset_ids.len());
    let mut out = weights.to_vec();
    if n < 2 || !strength.is_finite() || strength <= 1e-9 || corr_map.is_empty() {
        return out;
    }
    let eff_strength = strength.clamp(0.0, 5.0);
    let eff_power = if power.is_finite() {
        power.clamp(1.0, 4.0)
    } else {
        2.0
    };

    let active: Vec<usize> = (0..n)
        .filter(|&i| weights[i].is_finite() && weights[i].abs() > 1e-9)
        .collect();
    if active.len() < 2 {
        return out;
    }

    let orig_gross: f64 = active.iter().map(|&i| weights[i].abs()).sum();
    if orig_gross <= 1e-12 {
        return out;
    }

    // Compute median observed correlation among active pairs as a neutral fallback for missing pairs.
    let mut obs: Vec<f64> = Vec::new();
    for a_idx in 0..active.len() {
        for b_idx in (a_idx + 1)..active.len() {
            let key = corr_pair_key(asset_ids[active[a_idx]], asset_ids[active[b_idx]]);
            if let Some(&r) = corr_map.get(&key) {
                if r.is_finite() {
                    obs.push(r);
                }
            }
        }
    }
    let fallback_rho = if obs.is_empty() {
        0.50
    } else {
        obs.sort_by(|a, b| a.total_cmp(b));
        obs[obs.len() / 2].max(0.0)
    };

    let mut new_gross = 0.0;
    for &i in &active {
        let wi = weights[i];
        let mut load = 1.0;
        for &j in &active {
            if i == j {
                continue;
            }
            if wi * weights[j] <= 0.0 {
                continue;
            }
            let key = corr_pair_key(asset_ids[i], asset_ids[j]);
            let rho = corr_map
                .get(&key)
                .copied()
                .filter(|v| v.is_finite())
                .unwrap_or(fallback_rho);
            if rho > 0.0 {
                load += eff_strength * rho.powf(eff_power);
            }
        }
        // Square-root damping prevents extreme weight distortion across large candidate pools
        // while still shifting risk smoothly from crowded correlated clusters to independent sectors.
        let adjusted = wi / load.max(1.0).sqrt();
        out[i] = adjusted;
        new_gross += adjusted.abs();
    }

    if new_gross > 1e-12 {
        let scale = orig_gross / new_gross;
        for &i in &active {
            out[i] *= scale;
        }
    }

    out
}

/// Greedy non-correlated candidate selector: preserves order of `ranked_indices` (highest conviction
/// first), admitting at most `max_per_cluster` same-direction candidates whose pairwise correlation
/// with already-picked same-side candidates is `>= corr_threshold`.
pub fn select_diversified_candidates(
    ranked_indices: &[usize],
    weights: &[f64],
    asset_ids: &[i64],
    corr_map: &HashMap<(i64, i64), f64>,
    corr_threshold: f64,
    max_per_cluster: usize,
    limit: usize,
) -> Vec<usize> {
    if limit == 0 || ranked_indices.is_empty() {
        return Vec::new();
    }
    if !corr_threshold.is_finite()
        || corr_threshold <= 0.0
        || max_per_cluster == 0
        || corr_map.is_empty()
    {
        return ranked_indices.iter().copied().take(limit).collect();
    }
    let thresh = corr_threshold.clamp(0.10, 0.99);
    let mut picked: Vec<usize> = Vec::with_capacity(limit.min(ranked_indices.len()));
    for &idx in ranked_indices {
        if picked.len() >= limit {
            break;
        }
        let wi = weights[idx];
        let close_same_side = picked
            .iter()
            .filter(|&&pidx| {
                wi * weights[pidx] > 0.0
                    && lookup_pairwise_corr(corr_map, asset_ids[idx], asset_ids[pidx]) >= thresh
            })
            .count();
        if close_same_side >= max_per_cluster {
            continue;
        }
        picked.push(idx);
    }
    picked
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_diversify_reduces_correlated_cluster_and_boosts_independent_sector() {
        // 3 correlated L1 longs (ids 1,2,3; rho=0.80) + 1 independent asset long (id 4; rho=0.05)
        let ids = vec![1, 2, 3, 4];
        let weights = vec![0.25, 0.25, 0.25, 0.25];
        let mut corr = HashMap::new();
        corr.insert(corr_pair_key(1, 2), 0.80);
        corr.insert(corr_pair_key(1, 3), 0.80);
        corr.insert(corr_pair_key(2, 3), 0.80);
        corr.insert(corr_pair_key(1, 4), 0.05);
        corr.insert(corr_pair_key(2, 4), 0.05);
        corr.insert(corr_pair_key(3, 4), 0.05);

        let div = diversify_same_side_cluster_weights(&weights, &ids, &corr, 1.0, 2.0);
        let gross: f64 = div.iter().map(|w| w.abs()).sum();
        assert!((gross - 1.0).abs() < 1e-9, "gross preserved: {gross}");
        // Independent asset 4 must receive significantly more weight than each correlated L1
        assert!(
            div[3] > div[0] * 1.4,
            "independent asset ({:.4}) should exceed correlated clone ({:.4}) by >1.4x",
            div[3],
            div[0]
        );
    }

    #[test]
    fn test_compute_pairwise_correlations_causal_outlier_and_shrinkage() {
        let base_ts: i64 = 1_700_000_000_000;
        let step: i64 = 4 * 3_600_000; // 4h bars
        let make_bars = |asset_id: i64, rets: &[f64]| -> Vec<OhlcvBar> {
            let mut px = 100.0;
            let mut bars = Vec::with_capacity(rets.len() + 1);
            bars.push(OhlcvBar {
                id: 0,
                asset_id,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts,
                open: px,
                high: px,
                low: px,
                close: px,
                volume: 1000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
            for (idx, &r) in rets.iter().enumerate() {
                let open = px;
                px *= r.exp();
                bars.push(OhlcvBar {
                    id: (idx + 1) as i64,
                    asset_id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: base_ts + ((idx + 1) as i64) * step,
                    open,
                    high: open.max(px),
                    low: open.min(px),
                    close: px,
                    volume: 1000.0,
                    funding_rate: 0.0,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                });
            }
            bars
        };

        // 72 bars (12 days): 1 & 2 strongly correlated, 3 inverted, 4 has a corrupt +150% jump bar
        let r1: Vec<f64> = (0..72)
            .map(|i| if i % 2 == 0 { 0.02 } else { -0.015 } + ((i % 5) as f64 - 2.0) * 0.004)
            .collect();
        let r2: Vec<f64> = r1
            .iter()
            .enumerate()
            .map(|(i, &x)| x * 1.1 + if i % 7 == 0 { 0.002 } else { -0.001 })
            .collect();
        let r3: Vec<f64> = r1.iter().map(|&x| -x).collect();
        let mut r4 = r1.clone();
        r4[30] = 1.50; // > MAX_VALID_BAR_LOG_RETURN (1.10): must be filtered out

        let mut bars_map = HashMap::new();
        bars_map.insert(1, make_bars(1, &r1));
        bars_map.insert(2, make_bars(2, &r2));
        bars_map.insert(3, make_bars(3, &r3));
        bars_map.insert(4, make_bars(4, &r4));
        // Asset 5 only has 20 bars overlap -> shrinkage factor = 20 / 60 = 1/3
        let short_bars: Vec<OhlcvBar> = make_bars(5, &r1)
            .into_iter()
            .skip(52) // leaves 21 bars -> 20 returns
            .collect();
        bars_map.insert(5, short_bars);

        let corr = compute_pairwise_correlations(&bars_map, &[1, 2, 3, 4, 5], 30);
        let rho12 = lookup_pairwise_corr(&corr, 1, 2);
        let rho13 = lookup_pairwise_corr(&corr, 1, 3);
        let rho14 = lookup_pairwise_corr(&corr, 1, 4);
        let rho15 = lookup_pairwise_corr(&corr, 1, 5);

        assert!(rho12 > 0.95, "correlated pair should be >0.95, got {rho12}");
        assert!(rho13 < -0.99, "inverted pair should be <-0.99, got {rho13}");
        assert!(
            rho14 > 0.98,
            "corrupt jump bar should be filtered leaving >0.98 corr, got {rho14}"
        );
        assert!(
            (rho15 - (20.0 / 60.0)).abs() < 0.05,
            "20-bar overlap should shrink 1.0 toward 0.333, got {rho15}"
        );
    }

    #[test]
    fn test_diversify_missing_pair_uses_median_fallback_not_zero() {
        // Assets 1, 2, 3 have rho=0.80; Asset 4 is newly listed with NO pair entries in corr_map.
        let ids = vec![1, 2, 3, 4];
        let weights = vec![0.25, 0.25, 0.25, 0.25];
        let mut corr = HashMap::new();
        corr.insert(corr_pair_key(1, 2), 0.80);
        corr.insert(corr_pair_key(1, 3), 0.80);
        corr.insert(corr_pair_key(2, 3), 0.80);

        let div = diversify_same_side_cluster_weights(&weights, &ids, &corr, 1.0, 2.0);
        // Because missing pairs fall back to the median observed corr (0.80), all 4 get equal weight.
        for w in &div {
            assert!(
                (*w - 0.25).abs() < 1e-6,
                "newly listed asset must not receive artificial boost: {div:?}"
            );
        }
    }

    #[test]
    fn test_select_diversified_candidates_caps_same_side_cluster_and_allows_other_side() {
        let ids = vec![1, 2, 3, 4, 5];
        // 1,2,3 are correlated longs; 4 is uncorrelated long; 5 is correlated SHORT (opposite side)
        let weights = vec![0.30, 0.28, 0.26, 0.20, -0.25];
        let ranked = vec![0, 1, 2, 4, 3];
        let mut corr = HashMap::new();
        for &(a, b) in &[(1, 2), (1, 3), (2, 3), (1, 5), (2, 5), (3, 5)] {
            corr.insert(corr_pair_key(a, b), 0.85);
        }
        for a in [1, 2, 3, 5] {
            corr.insert(corr_pair_key(a, 4), 0.10);
        }

        let picked = select_diversified_candidates(&ranked, &weights, &ids, &corr, 0.75, 2, 4);
        // Must pick 0 (id 1), 1 (id 2), skip 2 (id 3, 3rd same-side correlated), pick 4 (id 5, short), pick 3 (id 4, independent)
        assert_eq!(picked, vec![0, 1, 4, 3]);
    }
}
