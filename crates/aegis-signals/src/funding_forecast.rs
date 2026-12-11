//! Predictive Hourly Funding Rate Model & Rank-IC Diagnostics (`aegis-signals::funding_forecast`).
//!
//! Blends causal 24h funding EWMA, venue-predicted (or Hyperliquid clamped-premium) funding,
//! spot hourly funding, and a damped 1h open-interest pressure term to forecast next-hour funding.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

/// Inputs to the hourly funding rate forecasting model.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq)]
pub struct FundingForecastInputs {
    /// Current venue spot hourly funding rate (e.g. `0.0000125` = `0.125 bps/hr`).
    pub spot_funding: f64,
    /// Causal 24h EWMA of historical hourly funding rates.
    pub ewma_24h: f64,
    /// Optional live mark-vs-oracle premium index `(mark_price - oracle_price) / oracle_price`.
    /// `None` when unobserved (e.g. OHLCV backtests where `mark_price == oracle_price == close`).
    #[serde(default)]
    pub premium_index: Option<f64>,
    /// Trailing 1h fractional open-interest change `(oi_now - oi_1h_ago) / oi_1h_ago`.
    pub oi_change_1h_pct: f64,
    /// Optional venue-reported next-hour predicted funding rate (e.g. Hyperliquid `HlPerp`).
    pub venue_predicted_funding: Option<f64>,
}

/// Computes mark-vs-oracle premium index `(mark - oracle) / oracle`, returning `None` on invalid inputs.
#[inline]
pub fn compute_premium_index_opt(mark_price: f64, oracle_price: f64) -> Option<f64> {
    if mark_price.is_finite() && oracle_price.is_finite() && mark_price > 0.0 && oracle_price > 0.0
    {
        Some((mark_price - oracle_price) / oracle_price)
    } else {
        None
    }
}

/// Computes mark-vs-oracle premium index `(mark - oracle) / oracle`, returning `0.0` on invalid inputs.
#[inline]
pub fn compute_premium_index(mark_price: f64, oracle_price: f64) -> f64 {
    compute_premium_index_opt(mark_price, oracle_price).unwrap_or(0.0)
}

/// Evaluates the Hyperliquid clamped-premium hourly funding formula:
/// `(P + clamp(0.0001 - P, -0.0005, 0.0005)) / 8.0`.
#[inline]
pub fn hyperliquid_clamped_hourly_funding(premium_index: f64) -> f64 {
    let p = if premium_index.is_finite() {
        premium_index
    } else {
        0.0
    };
    (p + (0.0001 - p).clamp(-0.0005, 0.0005)) / 8.0
}

/// Forecasts next-hour funding rate by blending:
/// - When `venue_predicted_funding` or live `premium_index` is present:
///   `0.50 * ewma_24h + 0.35 * predicted_component + 0.15 * spot_funding`
/// - When BOTH are `None` (OHLCV backtest or missing oracle/predicted feeds):
///   renormalized `(0.50 / 0.65) * ewma_24h + (0.15 / 0.65) * spot_funding`
///   so cross-sectional spreads suffer zero shrinkage.
/// - Plus `+ 0.00005 * oi_change_1h_pct.clamp(-0.5, 0.5)`.
pub fn forecast_hourly_funding(inp: &FundingForecastInputs) -> f64 {
    let spot = if inp.spot_funding.is_finite() {
        inp.spot_funding
    } else {
        0.0
    };
    let ewma = if inp.ewma_24h.is_finite() {
        inp.ewma_24h
    } else {
        spot
    };
    let predicted_opt = inp
        .venue_predicted_funding
        .filter(|v| v.is_finite())
        .or_else(|| {
            inp.premium_index
                .filter(|p| p.is_finite())
                .map(hyperliquid_clamped_hourly_funding)
        });
    let oi_chg = if inp.oi_change_1h_pct.is_finite() {
        inp.oi_change_1h_pct.clamp(-0.5, 0.5)
    } else {
        0.0
    };
    let base_forecast = match predicted_opt {
        Some(predicted_component) => {
            // Live path (venue predicted or live oracle premium): weights sum to 1.00
            0.50 * ewma + 0.35 * predicted_component + 0.15 * spot
        }
        None => {
            // Backtest / missing predicted+oracle path: renormalize (50/65, 15/65) so
            // weights still sum to 1.00 and cross-sectional spreads suffer 0% shrinkage
            (0.50 / 0.65) * ewma + (0.15 / 0.65) * spot
        }
    };
    let forecast = base_forecast + 0.00005 * oi_chg;
    if forecast.is_finite() {
        forecast
    } else {
        0.0
    }
}

/// Assigns 1-based fractional average ranks to `values`, handling ties accurately.
fn compute_average_ranks(values: &[f64]) -> Vec<f64> {
    let n = values.len();
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| values[a].total_cmp(&values[b]));

    let mut ranks = vec![0.0_f64; n];
    let mut i = 0;
    while i < n {
        let mut j = i + 1;
        while j < n && values[order[j]].total_cmp(&values[order[i]]) == Ordering::Equal {
            j += 1;
        }
        // Average 1-based rank over [i, j): ((i + 1) + j) / 2.0
        let avg_rank = ((i + 1 + j) as f64) * 0.5;
        for &idx in &order[i..j] {
            ranks[idx] = avg_rank;
        }
        i = j;
    }
    ranks
}

/// Computes Spearman rank correlation (Information Coefficient) in `[-1.0, +1.0]` between
/// `predicted` and `realized` series, ignoring non-finite pairs and handling ties via average ranks.
/// Returns `0.0` when fewer than 2 valid pairs exist or either ranked series has zero variance.
pub fn compute_spearman_rank_ic(predicted: &[f64], realized: &[f64]) -> f64 {
    let len = predicted.len().min(realized.len());
    let mut p_clean = Vec::with_capacity(len);
    let mut r_clean = Vec::with_capacity(len);
    for i in 0..len {
        let p = predicted[i];
        let r = realized[i];
        if p.is_finite() && r.is_finite() {
            p_clean.push(p);
            r_clean.push(r);
        }
    }
    let n = p_clean.len();
    if n < 2 {
        return 0.0;
    }

    let rp = compute_average_ranks(&p_clean);
    let rr = compute_average_ranks(&r_clean);
    let nf = n as f64;
    let mean_p = rp.iter().sum::<f64>() / nf;
    let mean_r = rr.iter().sum::<f64>() / nf;

    let mut cov = 0.0;
    let mut var_p = 0.0;
    let mut var_r = 0.0;
    for i in 0..n {
        let dp = rp[i] - mean_p;
        let dr = rr[i] - mean_r;
        cov += dp * dr;
        var_p += dp * dp;
        var_r += dr * dr;
    }

    if var_p <= 1e-15 || var_r <= 1e-15 {
        return 0.0;
    }
    let corr = cov / (var_p * var_r).sqrt();
    if corr.is_finite() {
        corr.clamp(-1.0, 1.0)
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hyperliquid_clamped_formula_deadband_and_extremes() {
        // Inside [-0.0004, +0.0006] deadband -> fixed 0.0001 / 8.0 = 0.0000125
        let baseline = 0.0000125;
        assert!((hyperliquid_clamped_hourly_funding(0.0) - baseline).abs() < 1e-12);
        assert!((hyperliquid_clamped_hourly_funding(0.0004) - baseline).abs() < 1e-12);
        assert!((hyperliquid_clamped_hourly_funding(-0.0003) - baseline).abs() < 1e-12);

        // Positive premium above deadband (+0.0015 -> (0.0015 - 0.0005)/8 = 0.000125)
        assert!((hyperliquid_clamped_hourly_funding(0.0015) - 0.000125).abs() < 1e-12);

        // Negative premium below deadband (-0.0015 -> (-0.0015 + 0.0005)/8 = -0.000125)
        assert!((hyperliquid_clamped_hourly_funding(-0.0015) - (-0.000125)).abs() < 1e-12);
    }

    #[test]
    fn test_forecast_hourly_funding_blending_and_venue_override() {
        let inp_formula = FundingForecastInputs {
            spot_funding: 0.00020,
            ewma_24h: 0.00010,
            premium_index: Some(0.0015), // clamped formula -> 0.000125
            oi_change_1h_pct: 0.20,
            venue_predicted_funding: None,
        };
        let expected_formula = 0.50 * 0.00010 + 0.35 * 0.000125 + 0.15 * 0.00020 + 0.00005 * 0.20;
        assert!((forecast_hourly_funding(&inp_formula) - expected_formula).abs() < 1e-12);

        let inp_venue = FundingForecastInputs {
            venue_predicted_funding: Some(0.00040),
            ..inp_formula
        };
        let expected_venue = 0.50 * 0.00010 + 0.35 * 0.00040 + 0.15 * 0.00020 + 0.00005 * 0.20;
        assert!((forecast_hourly_funding(&inp_venue) - expected_venue).abs() < 1e-12);

        // OI pressure is clamped to [-0.5, +0.5] and non-finite fields fail safely
        let inp_extreme_oi = FundingForecastInputs {
            spot_funding: 0.00010,
            ewma_24h: 0.00010,
            premium_index: Some(0.0),
            oi_change_1h_pct: 5.0,
            venue_predicted_funding: Some(0.00010),
        };
        let expected_clamped = 0.00010 + 0.00005 * 0.5;
        assert!((forecast_hourly_funding(&inp_extreme_oi) - expected_clamped).abs() < 1e-12);

        let inp_nan = FundingForecastInputs {
            spot_funding: f64::NAN,
            ewma_24h: f64::INFINITY,
            premium_index: Some(f64::NAN),
            oi_change_1h_pct: f64::NEG_INFINITY,
            venue_predicted_funding: Some(f64::NAN),
        };
        assert!(forecast_hourly_funding(&inp_nan).is_finite());
    }

    #[test]
    fn test_forecast_hourly_funding_preserves_spread_when_predicted_and_premium_absent() {
        // 1. Both None -> renormalize (50/65, 15/65): zero cross-sectional spread attenuation
        let long_inp = FundingForecastInputs {
            spot_funding: -0.00010,
            ewma_24h: -0.00010,
            premium_index: None,
            oi_change_1h_pct: 0.0,
            venue_predicted_funding: None,
        };
        let short_inp = FundingForecastInputs {
            spot_funding: 0.00030,
            ewma_24h: 0.00030,
            premium_index: None,
            oi_change_1h_pct: 0.0,
            venue_predicted_funding: None,
        };
        let f_long = forecast_hourly_funding(&long_inp);
        let f_short = forecast_hourly_funding(&short_inp);
        assert!((f_long - (-0.00010)).abs() < 1e-15);
        assert!((f_short - 0.00030).abs() < 1e-15);
        assert!(((f_short - f_long) - 0.00040).abs() < 1e-15);

        // Asymmetric spot vs ewma uses exact (0.50/0.65)*ewma + (0.15/0.65)*spot
        let mixed = FundingForecastInputs {
            spot_funding: 0.00026,
            ewma_24h: 0.00013,
            premium_index: None,
            oi_change_1h_pct: 0.10,
            venue_predicted_funding: None,
        };
        let expected_mixed = (0.50 / 0.65) * 0.00013 + (0.15 / 0.65) * 0.00026 + 0.00005 * 0.10;
        assert!((forecast_hourly_funding(&mixed) - expected_mixed).abs() < 1e-15);

        // Non-finite live inputs fall back to None -> renormalized branch
        let nan_live = FundingForecastInputs {
            premium_index: Some(f64::NAN),
            venue_predicted_funding: Some(f64::INFINITY),
            ..mixed
        };
        assert!((forecast_hourly_funding(&nan_live) - expected_mixed).abs() < 1e-15);

        // 2. Live paths (either Some(venue_predicted) or Some(premium_index)) use 0.50/0.35/0.15
        let with_prem = FundingForecastInputs {
            premium_index: Some(0.0), // clamped formula -> 0.0000125
            ..mixed
        };
        let expected_prem = 0.50 * 0.00013 + 0.35 * 0.0000125 + 0.15 * 0.00026 + 0.00005 * 0.10;
        assert!((forecast_hourly_funding(&with_prem) - expected_prem).abs() < 1e-15);

        let with_venue = FundingForecastInputs {
            venue_predicted_funding: Some(0.00040),
            ..mixed
        };
        let expected_venue = 0.50 * 0.00013 + 0.35 * 0.00040 + 0.15 * 0.00026 + 0.00005 * 0.10;
        assert!((forecast_hourly_funding(&with_venue) - expected_venue).abs() < 1e-15);

        // 3. compute_premium_index_opt and wrapper compute_premium_index
        assert!((compute_premium_index_opt(100.15, 100.0).unwrap() - 0.0015).abs() < 1e-12);
        assert_eq!(compute_premium_index_opt(100.0, 0.0), None);
        assert_eq!(compute_premium_index_opt(-1.0, 100.0), None);
        assert_eq!(compute_premium_index_opt(f64::NAN, 100.0), None);
        assert_eq!(compute_premium_index(100.0, 0.0), 0.0);

        // 4. Serde compatibility: float -> Some(x), null/omitted -> None
        let from_float: FundingForecastInputs = serde_json::from_str(
            r#"{"spot_funding":0.0001,"ewma_24h":0.0001,"premium_index":0.0015,"oi_change_1h_pct":0.0,"venue_predicted_funding":null}"#,
        )
        .unwrap();
        assert_eq!(from_float.premium_index, Some(0.0015));

        let from_null: FundingForecastInputs = serde_json::from_str(
            r#"{"spot_funding":0.0001,"ewma_24h":0.0001,"premium_index":null,"oi_change_1h_pct":0.0,"venue_predicted_funding":null}"#,
        )
        .unwrap();
        assert_eq!(from_null.premium_index, None);

        let from_omitted: FundingForecastInputs = serde_json::from_str(
            r#"{"spot_funding":0.0001,"ewma_24h":0.0001,"oi_change_1h_pct":0.0}"#,
        )
        .unwrap();
        assert_eq!(from_omitted.premium_index, None);
    }

    #[test]
    fn test_spearman_rank_ic_exact_ties_and_degenerate_cases() {
        assert_eq!(compute_spearman_rank_ic(&[], &[]), 0.0);
        assert_eq!(compute_spearman_rank_ic(&[1.0], &[1.0]), 0.0);
        assert_eq!(
            compute_spearman_rank_ic(&[1.0, 1.0, 1.0], &[1.0, 2.0, 3.0]),
            0.0
        );

        let x = [1.0, 2.0, 3.0, 4.0, 5.0];
        let y_pos = [10.0, 20.0, 35.0, 40.0, 100.0];
        let y_neg = [100.0, 40.0, 35.0, 20.0, 10.0];
        assert!((compute_spearman_rank_ic(&x, &y_pos) - 1.0).abs() < 1e-12);
        assert!((compute_spearman_rank_ic(&x, &y_neg) - (-1.0)).abs() < 1e-12);

        // Ties: [1, 2, 2, 4] -> ranks [1, 2.5, 2.5, 4]
        let t_x = [1.0, 2.0, 2.0, 4.0];
        let t_y = [10.0, 20.0, 20.0, 40.0];
        assert!((compute_spearman_rank_ic(&t_x, &t_y) - 1.0).abs() < 1e-12);

        // Filters NaN pairs cleanly
        let nan_x = [1.0, f64::NAN, 2.0, 3.0];
        let nan_y = [2.0, 99.0, 4.0, 6.0];
        assert!((compute_spearman_rank_ic(&nan_x, &nan_y) - 1.0).abs() < 1e-12);
    }

    #[test]
    fn test_oos_rank_ic_exceeds_threshold_on_mean_reverting_funding_and_premium_series() {
        // Deterministic LCG synthetic generator for a 400-hour mean-reverting funding + premium + OI process
        // representing realistic perp funding dynamics with stochastic noise.
        let mut seed: u64 = 0x5EED_CAFE_BABE_1234;
        let mut next_unit = || -> f64 {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            // Uniform in [-1.0, +1.0]
            let u = ((seed >> 11) as f64) / ((1_u64 << 53) as f64);
            2.0 * u - 1.0
        };

        let n_steps = 400;
        let alpha_ewma = 2.0 / 25.0;
        let baseline = 0.0000125;

        let mut funding = baseline;
        let mut ewma = baseline;
        let mut premium = 0.0002;
        let mut oi_chg = 0.0;

        let mut predicted_oos = Vec::with_capacity(n_steps);
        let mut realized_oos = Vec::with_capacity(n_steps);

        for t in 0..n_steps {
            // Strictly causal forecast for step t+1 using only information available at step t
            let pred_next = forecast_hourly_funding(&FundingForecastInputs {
                spot_funding: funding,
                ewma_24h: ewma,
                premium_index: Some(premium),
                oi_change_1h_pct: oi_chg,
                venue_predicted_funding: None,
            });

            // Evolve state to t+1: mean-reverting funding driven by prior funding, clamped premium, OI flow, and shock
            let clamped = hyperliquid_clamped_hourly_funding(premium);
            let shock = next_unit() * 0.00008;
            let next_funding =
                0.78 * funding + 0.14 * clamped + 0.08 * baseline + 0.00004 * oi_chg + shock;

            let prem_shock = next_unit() * 0.0009;
            let next_premium = 0.70 * premium + 1.5 * (next_funding - baseline) + prem_shock;
            let next_oi_chg = (0.45 * oi_chg + next_unit() * 0.12).clamp(-0.40, 0.40);

            // Exclude initial 24-bar EWMA warmup from OOS evaluation
            if t >= 24 {
                predicted_oos.push(pred_next);
                realized_oos.push(next_funding);
            }

            funding = next_funding;
            ewma += alpha_ewma * (funding - ewma);
            premium = next_premium;
            oi_chg = next_oi_chg;
        }

        let rank_ic = compute_spearman_rank_ic(&predicted_oos, &realized_oos);
        assert!(
            rank_ic > 0.05,
            "OOS Spearman rank IC on mean-reverting funding+premium series must exceed 0.05, got {rank_ic:.4}"
        );
    }
}
