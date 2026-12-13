//! Walk-Forward Backtest Performance Metrics & Tear Sheet Computation (`aegis-backtest::metrics`).

use crate::config::{
    BacktestConfig, BacktestReport, ExitReasonSummary, RegimeAttribution,
    SleeveAttributionBreakdown,
};
use crate::settlement::SimulationState;
use aegis_core::{round_dp, PortfolioSnapshot, PositionRecord};
use std::collections::BTreeMap;

/// Standard survivorship bias disclaimer attached to backtest reports (`v2.2`).
pub const SURVIVORSHIP_BIAS_WARNING: &str =
    "Universe reflects current live contracts without delisted history; long-horizon returns may be biased upward.";

/// Short evaluation-window notice attached when simulated span is under 180 days (`v2.2.1`).
pub const SHORT_WINDOW_WARNING: &str =
    "Evaluation window is shorter than 180 days; run >= 365-730 days with walk-forward folds and cost stress before drawing strategy conclusions.";

/// Abramowitz & Stegun 7.1.26 rational approximation to `erf(x)` (max error < 1.5e-7).
fn erf_approx(x: f64) -> f64 {
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let ax = x.abs();
    let t = 1.0 / (1.0 + 0.3275911 * ax);
    let y = 1.0
        - (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t
            + 0.254829592)
            * t
            * (-ax * ax).exp();
    sign * y
}

/// Standard normal cumulative distribution function `Phi(z)`.
fn norm_cdf(z: f64) -> f64 {
    if !z.is_finite() {
        return if z.is_sign_positive() { 1.0 } else { 0.0 };
    }
    (0.5 * (1.0 + erf_approx(z / std::f64::consts::SQRT_2))).clamp(0.0, 1.0)
}

/// Inverse standard normal CDF `Phi^-1(p)` via Peter John Acklam's rational approximation.
fn norm_inv_cdf(p: f64) -> f64 {
    const A: [f64; 6] = [
        -3.969_683_028_665_376e1,
        2.209_460_984_245_205e2,
        -2.759_285_104_469_687e2,
        1.383_577_518_672_69e2,
        -3.066_479_806_614_716e1,
        2.506_628_277_459_239,
    ];
    const B: [f64; 5] = [
        -5.447_609_879_822_406e1,
        1.615_858_368_580_409e2,
        -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1,
        -1.328_068_155_288_572e1,
    ];
    const C: [f64; 6] = [
        -7.784_894_002_430_293e-3,
        -3.223_964_580_411_365e-1,
        -2.400_758_277_161_838,
        -2.549_732_539_343_734,
        4.374_664_141_464_968,
        2.938_163_982_698_783,
    ];
    const D: [f64; 4] = [
        7.784_695_709_041_462e-3,
        3.224_671_290_700_398e-1,
        2.445_134_137_142_996,
        3.754_408_661_907_416,
    ];
    let p_clamped = p.clamp(1e-15, 1.0 - 1e-15);
    let p_low = 0.02425;
    let p_high = 1.0 - p_low;

    if p_clamped < p_low {
        let q = (-2.0 * p_clamped.ln()).sqrt();
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else if p_clamped <= p_high {
        let q = p_clamped - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    } else {
        let q = (-2.0 * (1.0 - p_clamped).ln()).sqrt();
        -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    }
}

/// Computes the Deflated Sharpe Ratio (Bailey & Lopez de Prado 2014), returning the probability
/// in `[0.0, 1.0]` that the observed per-period Sharpe ratio exceeds the expected maximum Sharpe
/// across `num_trials` independent strategy trials after adjusting for non-normality (`skewness`,
/// Pearson `kurtosis` where Gaussian = `3.0`).
pub fn compute_deflated_sharpe_ratio(
    sharpe: f64,
    n_obs: usize,
    skewness: f64,
    kurtosis: f64,
    num_trials: usize,
) -> f64 {
    if !sharpe.is_finite() || n_obs < 2 {
        return 0.0;
    }
    let n = n_obs as f64;
    let sqrt_n_minus_1 = (n - 1.0).sqrt();
    let trials = num_trials.max(1);
    let sr_0 = if trials <= 1 {
        0.0
    } else {
        #[allow(clippy::approx_constant)]
        const EULER_GAMMA: f64 = 0.577_215_664_901_532_9;
        let m = trials as f64;
        let z1 = norm_inv_cdf(1.0 - 1.0 / m);
        let z2 = norm_inv_cdf(1.0 - 1.0 / (m * std::f64::consts::E));
        let expected_max_z = (1.0 - EULER_GAMMA) * z1 + EULER_GAMMA * z2;
        expected_max_z / sqrt_n_minus_1
    };

    let skew = if skewness.is_finite() {
        skewness.clamp(-20.0, 20.0)
    } else {
        0.0
    };
    let kurt = if kurtosis.is_finite() {
        kurtosis.clamp(1.0, 100.0)
    } else {
        3.0
    };
    let denom_var = (1.0 - skew * sharpe + ((kurt - 1.0) / 4.0) * sharpe * sharpe).max(1e-12);
    let z_stat = ((sharpe - sr_0) * sqrt_n_minus_1) / denom_var.sqrt();
    norm_cdf(z_stat)
}

fn resolve_trade_regime_label(
    pos: &PositionRecord,
    state: &SimulationState,
    equity_curve: &[PortfolioSnapshot],
) -> String {
    if let Some(label) = state.entry_regime_by_pid.get(&pos.id) {
        let trimmed = label.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let lookup_ts = pos.opened_at_ms.or(pos.closed_at_ms);
    if let Some(ts) = lookup_ts {
        if !equity_curve.is_empty() {
            let idx = equity_curve.partition_point(|s| s.created_at_ms <= ts);
            let snap = if idx > 0 {
                &equity_curve[idx - 1]
            } else {
                &equity_curve[0]
            };
            let trimmed = snap.market_regime_label.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    "UNKNOWN".to_string()
}

/// Computes the final [`BacktestReport`] tear sheet from accumulated walk-forward simulation state.
///
/// Enforces `R14-L22`:
/// - Sortino downside variance uses the unbiased `(n_rets - 1.0).max(1.0)` sample denominator matching `var_ret`.
/// - `days_evaluated` derives cleanly from actual simulated wall-clock span `[first_evaluated_ts_ms, last_bar_close_ts_ms]`.
pub fn compute_backtest_report(
    config: &BacktestConfig,
    timeframe: String,
    assets_evaluated: usize,
    state: SimulationState,
) -> BacktestReport {
    let final_equity_usdc = state
        .equity_curve
        .last()
        .map(|s| s.total_equity_usdc)
        .unwrap_or(config.initial_equity_usdc);
    let init_denom = if config.initial_equity_usdc.abs() > 1e-6 {
        config.initial_equity_usdc.abs()
    } else {
        1.0
    };
    let total_return_pct = round_dp(
        ((final_equity_usdc - config.initial_equity_usdc) / init_denom) * 100.0,
        2,
    );

    let n_rets = state.bar_returns.len().max(1) as f64;
    let sample_denom = (n_rets - 1.0).max(1.0);
    let mean_ret = state.bar_returns.iter().sum::<f64>() / n_rets;
    let var_ret = state
        .bar_returns
        .iter()
        .map(|r| {
            let d = *r - mean_ret;
            d * d
        })
        .sum::<f64>()
        / sample_denom;
    let std_ret = var_ret.sqrt();
    let down_var = state
        .bar_returns
        .iter()
        .map(|r| {
            let d = r.min(0.0);
            d * d
        })
        .sum::<f64>()
        / sample_denom;
    let down_std = down_var.sqrt();

    let avg_bar_hours = if state.bar_hours_samples > 0 {
        (state.bar_hours_sum / (state.bar_hours_samples as f64)).max(1.0 / 60.0)
    } else {
        4.0
    };
    let ann_factor = (365.0 * (24.0 / avg_bar_hours)).sqrt();

    let per_bar_sharpe = if std_ret > 1e-9 {
        mean_ret / std_ret
    } else {
        0.0
    };
    let sharpe_ratio = if std_ret > 1e-9 {
        round_dp(per_bar_sharpe * ann_factor, 2)
    } else {
        0.0
    };
    let sortino_ratio = if down_std > 1e-9 {
        round_dp((mean_ret / down_std) * ann_factor, 2)
    } else {
        sharpe_ratio
    };

    let (skewness, kurtosis) = if state.bar_returns.len() >= 3 && std_ret > 1e-9 {
        let m = state.bar_returns.len() as f64;
        let m3 = state
            .bar_returns
            .iter()
            .map(|r| ((r - mean_ret) / std_ret).powi(3))
            .sum::<f64>()
            / m;
        let m4 = state
            .bar_returns
            .iter()
            .map(|r| ((r - mean_ret) / std_ret).powi(4))
            .sum::<f64>()
            / m;
        (m3, m4.max(1.0))
    } else {
        (0.0, 3.0)
    };
    let deflated_sharpe_ratio = if state.bar_returns.len() >= 2 && std_ret > 1e-9 {
        round_dp(
            compute_deflated_sharpe_ratio(
                per_bar_sharpe,
                state.bar_returns.len(),
                skewness,
                kurtosis,
                config.num_trials,
            ),
            4,
        )
    } else {
        0.0
    };

    let total_trades = state.closed_positions.len();
    let winning_trades = state
        .closed_positions
        .iter()
        .filter(|p| p.realized_pnl_usdc > 0.0)
        .count();
    let losing_trades = state
        .closed_positions
        .iter()
        .filter(|p| p.realized_pnl_usdc <= 0.0)
        .count();
    let win_rate_pct = if total_trades > 0 {
        round_dp((winning_trades as f64 / total_trades as f64) * 100.0, 2)
    } else {
        0.0
    };

    let gross_profit: f64 = state
        .closed_positions
        .iter()
        .filter(|p| p.realized_pnl_usdc > 0.0)
        .map(|p| p.realized_pnl_usdc)
        .sum();
    let gross_loss: f64 = state
        .closed_positions
        .iter()
        .filter(|p| p.realized_pnl_usdc < 0.0)
        .map(|p| p.realized_pnl_usdc.abs())
        .sum();
    let profit_factor = if gross_loss > 1e-6 {
        round_dp(gross_profit / gross_loss, 2)
    } else if gross_profit > 0.0 {
        9.99
    } else {
        1.0
    };

    let days_evaluated = match (state.first_evaluated_ts_ms, state.last_bar_close_ts_ms) {
        (Some(start), Some(end))
            if (!state.equity_curve.is_empty() || !state.bar_returns.is_empty()) && end > start =>
        {
            (((end - start) as f64) / 86_400_000.0).round().max(1.0) as usize
        }
        _ if !state.equity_curve.is_empty() => 1,
        _ => 0,
    };

    let mut long_trades = 0usize;
    let mut long_wins = 0usize;
    let mut long_pnl_usdc = 0.0_f64;
    let mut short_trades = 0usize;
    let mut short_wins = 0usize;
    let mut short_pnl_usdc = 0.0_f64;

    let mut regime_breakdown: BTreeMap<String, RegimeAttribution> = BTreeMap::new();
    for snap in &state.equity_curve {
        let label = {
            let trimmed = snap.market_regime_label.trim();
            if trimmed.is_empty() {
                "UNKNOWN".to_string()
            } else {
                trimmed.to_string()
            }
        };
        regime_breakdown.entry(label).or_default().bars += 1;
    }

    let mut exit_reason_breakdown: BTreeMap<String, ExitReasonSummary> = BTreeMap::new();
    for pos in &state.closed_positions {
        let is_win = pos.realized_pnl_usdc > 0.0;
        let is_long = pos.side.trim().eq_ignore_ascii_case("LONG");
        if is_long {
            long_trades += 1;
            if is_win {
                long_wins += 1;
            }
            long_pnl_usdc += pos.realized_pnl_usdc;
        } else {
            short_trades += 1;
            if is_win {
                short_wins += 1;
            }
            short_pnl_usdc += pos.realized_pnl_usdc;
        }

        let regime = resolve_trade_regime_label(pos, &state, &state.equity_curve);
        let r_entry = regime_breakdown.entry(regime).or_default();
        r_entry.trades += 1;
        if is_win {
            r_entry.winning_trades += 1;
        }
        if is_long {
            r_entry.long_trades += 1;
            r_entry.long_pnl_usdc += pos.realized_pnl_usdc;
        } else {
            r_entry.short_trades += 1;
            r_entry.short_pnl_usdc += pos.realized_pnl_usdc;
        }
        r_entry.total_pnl_usdc += pos.realized_pnl_usdc;

        let exit_reason = pos
            .exit_reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("UNKNOWN")
            .to_string();
        let e_entry = exit_reason_breakdown.entry(exit_reason).or_default();
        e_entry.count += 1;
        if is_win {
            e_entry.wins += 1;
        }
        e_entry.net_pnl_usdc += pos.realized_pnl_usdc;
    }

    let long_win_rate = if long_trades > 0 {
        round_dp((long_wins as f64 / long_trades as f64) * 100.0, 2)
    } else {
        0.0
    };
    let short_win_rate = if short_trades > 0 {
        round_dp((short_wins as f64 / short_trades as f64) * 100.0, 2)
    } else {
        0.0
    };
    for attr in regime_breakdown.values_mut() {
        attr.win_rate_pct = if attr.trades > 0 {
            round_dp((attr.winning_trades as f64 / attr.trades as f64) * 100.0, 2)
        } else {
            0.0
        };
        attr.long_pnl_usdc = round_dp(attr.long_pnl_usdc, 2);
        attr.short_pnl_usdc = round_dp(attr.short_pnl_usdc, 2);
        attr.total_pnl_usdc = round_dp(attr.total_pnl_usdc, 2);
    }
    for summary in exit_reason_breakdown.values_mut() {
        summary.win_rate_pct = if summary.count > 0 {
            round_dp((summary.wins as f64 / summary.count as f64) * 100.0, 2)
        } else {
            0.0
        };
        summary.net_pnl_usdc = round_dp(summary.net_pnl_usdc, 2);
    }

    let avg_walk_cost_bps = round_dp(state.avg_walk_cost_bps(), 2);
    let mut sleeve_breakdown: BTreeMap<String, SleeveAttributionBreakdown> = state.sleeve_breakdown;
    for label in ["S1", "S2", "S3", "S4"] {
        sleeve_breakdown.entry(label.to_string()).or_default();
    }
    if config.allocator.tradfi_sleeve.enabled || state.s5_attribution_usdc.abs() > 1e-6 {
        sleeve_breakdown.entry("S5".to_string()).or_default();
    }
    for attr in sleeve_breakdown.values_mut() {
        attr.win_rate_pct = if attr.trade_count > 0 {
            round_dp(
                (attr.winning_trades as f64 / attr.trade_count as f64) * 100.0,
                2,
            )
        } else {
            0.0
        };
        attr.net_pnl_usdc = round_dp(attr.net_pnl_usdc, 2);
        attr.gross_pnl_usdc = round_dp(attr.gross_pnl_usdc, 2);
        attr.fees_usdc = round_dp(attr.fees_usdc, 2);
        attr.funding_usdc = round_dp(attr.funding_usdc, 2);
        attr.maker_rebates_usdc = round_dp(attr.maker_rebates_usdc, 2);
    }

    BacktestReport {
        platform_version: aegis_core::PLATFORM_VERSION.to_string(),
        risk_tier: config.risk_tier.as_str().to_string(),
        leverage_multiplier: config.allocator.effective_leverage_multiplier(),
        initial_equity_usdc: config.initial_equity_usdc,
        final_equity_usdc: round_dp(final_equity_usdc, 2),
        total_return_pct,
        sharpe_ratio,
        sortino_ratio,
        max_drawdown_pct: round_dp(state.max_drawdown_pct, 2),
        win_rate_pct,
        profit_factor,
        total_trades,
        winning_trades,
        losing_trades,
        long_trades,
        long_win_rate,
        long_pnl_usdc: round_dp(long_pnl_usdc, 2),
        short_trades,
        short_win_rate,
        short_pnl_usdc: round_dp(short_pnl_usdc, 2),
        stop_out_count: state.stop_out_count,
        cooldown_blocks: state.cooldown_blocks,
        s1_attribution_usdc: round_dp(state.s1_attribution_usdc, 2),
        s2_attribution_usdc: round_dp(state.s2_attribution_usdc, 2),
        s3_attribution_usdc: round_dp(state.s3_attribution_usdc, 2),
        s4_attribution_usdc: round_dp(state.s4_attribution_usdc, 2),
        s5_attribution_usdc: round_dp(state.s5_attribution_usdc, 2),
        sleeve_breakdown,
        deflated_sharpe_ratio,
        survivorship_bias_warning: Some(SURVIVORSHIP_BIAS_WARNING.to_string()),
        short_window_warning: (days_evaluated < 180).then(|| SHORT_WINDOW_WARNING.to_string()),
        partial_fill_count: state.partial_fill_count,
        avg_walk_cost_bps,
        beta_neutralization_mode: config
            .allocator
            .beta_neutralization_mode
            .as_str()
            .to_string(),
        total_fees_usdc: round_dp(state.total_fees_usdc, 2),
        total_maker_rebates_usdc: round_dp(state.total_maker_rebates_usdc, 2),
        total_funding_usdc: round_dp(state.total_funding_usdc, 2),
        bars_evaluated: state.equity_curve.len(),
        assets_evaluated,
        days_evaluated,
        timeframe,
        drawdown_halt_bars: state.drawdown_halt_bars,
        ruin_halted: state.ruin_halted,
        profit_gate_blocks: state.profit_gate_blocks,
        stagnation_stop_count: state.stagnation_stop_count,
        chase_abort_count: state.chase_abort_count,
        ioc_escalations: state.ioc_escalations,
        max_positions_blocks: state.max_positions_blocks,
        entry_interval_blocks: state.entry_interval_blocks,
        regime_breakdown,
        exit_reason_breakdown,
        equity_curve: state.equity_curve,
        closed_positions: state.closed_positions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_norm_cdf_and_inv_cdf_accuracy() {
        assert!((norm_cdf(0.0) - 0.5).abs() < 1e-6);
        assert!((norm_inv_cdf(0.5) - 0.0).abs() < 1e-9);
        assert!((norm_inv_cdf(0.975) - 1.959_963_984).abs() < 1e-5);
        for p in [0.001, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 0.999] {
            let z = norm_inv_cdf(p);
            let back = norm_cdf(z);
            assert!(
                (back - p).abs() < 1e-5,
                "norm_cdf(norm_inv_cdf({p})) = {back} (z={z})"
            );
        }
    }

    #[test]
    fn test_compute_deflated_sharpe_ratio_properties_and_edge_cases() {
        // Guard invalid / insufficient observations
        assert_eq!(compute_deflated_sharpe_ratio(0.1, 0, 0.0, 3.0, 1), 0.0);
        assert_eq!(compute_deflated_sharpe_ratio(0.1, 1, 0.0, 3.0, 1), 0.0);
        assert_eq!(
            compute_deflated_sharpe_ratio(f64::NAN, 100, 0.0, 3.0, 1),
            0.0
        );

        // Single trial with 0.0 Sharpe => exact 0.50 null probability
        let null_dsr = compute_deflated_sharpe_ratio(0.0, 250, 0.0, 3.0, 1);
        assert!(
            (null_dsr - 0.5).abs() < 1e-4,
            "Expected DSR=0.5 for SR=0, N=1, got {null_dsr}"
        );

        // Strictly monotonic in observed Sharpe
        let dsr_neg = compute_deflated_sharpe_ratio(-0.08, 250, 0.0, 3.0, 1);
        let dsr_pos = compute_deflated_sharpe_ratio(0.08, 250, 0.0, 3.0, 1);
        let dsr_hi = compute_deflated_sharpe_ratio(0.15, 250, 0.0, 3.0, 1);
        assert!(dsr_neg < null_dsr && null_dsr < dsr_pos && dsr_pos < dsr_hi);

        // Strictly monotonic in observation count for positive Sharpe
        let dsr_short = compute_deflated_sharpe_ratio(0.10, 30, 0.0, 3.0, 1);
        let dsr_med = compute_deflated_sharpe_ratio(0.10, 200, 0.0, 3.0, 1);
        let dsr_long = compute_deflated_sharpe_ratio(0.10, 1000, 0.0, 3.0, 1);
        assert!(dsr_short < dsr_med && dsr_med < dsr_long);

        // Multiple-testing deflation: more trials => strictly lower DSR
        let dsr_t1 = compute_deflated_sharpe_ratio(0.12, 300, 0.0, 3.0, 1);
        let dsr_t10 = compute_deflated_sharpe_ratio(0.12, 300, 0.0, 3.0, 10);
        let dsr_t100 = compute_deflated_sharpe_ratio(0.12, 300, 0.0, 3.0, 100);
        let dsr_t1000 = compute_deflated_sharpe_ratio(0.12, 300, 0.0, 3.0, 1000);
        assert!(dsr_t1 > dsr_t10 && dsr_t10 > dsr_t100 && dsr_t100 > dsr_t1000);

        // Negative skew and excess kurtosis penalize positive Sharpe confidence
        let dsr_gauss = compute_deflated_sharpe_ratio(0.15, 250, 0.0, 3.0, 1);
        let dsr_neg_skew = compute_deflated_sharpe_ratio(0.15, 250, -2.0, 3.0, 1);
        let dsr_fat_tail = compute_deflated_sharpe_ratio(0.15, 250, 0.0, 12.0, 1);
        assert!(dsr_neg_skew < dsr_gauss);
        assert!(dsr_fat_tail < dsr_gauss);

        // Always bounded in [0.0, 1.0]
        for sr in [-5.0, -0.2, 0.0, 0.2, 5.0] {
            for trials in [0, 1, 5, 500] {
                let v = compute_deflated_sharpe_ratio(sr, 200, -1.0, 6.0, trials);
                assert!((0.0..=1.0).contains(&v), "DSR out of bounds: {v}");
            }
        }
    }
}
