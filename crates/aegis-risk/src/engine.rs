//! Primary Risk & Order-to-Open Capital Sizing Engine (`aegis-risk::engine`).
//!
//! Coordinates:
//! 1. Order-to-Open Capital Reservation (`WORKING` order placement reserves `reserved_margin_usdc`, `committed_notional_usdc = 0.0`).
//! 2. Order-to-Open Capital Commitment (`WORKING -> OPEN` transition releases `reserved_margin_usdc` and commits `committed_notional_usdc` from `available_cash_usdc`).
//! 3. Initial Protective Stop & 1s High-Water Chandelier/ATR Trailing Stop Ratchet.

use crate::limits::{
    compute_capital_ledger, compute_capital_ledger_from_views, compute_committed_notional_usdc,
    compute_reserved_margin_usdc, round_to_lot, round_to_tick, CapitalLedgerState,
    RiskLimitsConfig,
};
use crate::stops::{
    compute_initial_protective_stop, compute_initial_take_profit, evaluate_1s_position_lifecycle,
    evaluate_1s_position_lifecycle_with_partial, evaluate_1s_position_tpsl,
    evaluate_1s_protective_stop, StopEvaluationInput, StopRatchetEvaluation,
};
use aegis_core::indicators::infer_bar_hours;
use aegis_core::{
    round_dp, AegisError, ConfigMap, ExchangeAsset, HeldAssetView, OhlcvBar, OrderSide,
    OrderedAssetView, PositionRecord, Result, SleeveSignal,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

const THIRTY_DAYS_MS: i64 = 30 * 86_400_000;
const HOURS_PER_YEAR: f64 = 365.0 * 24.0;
const FALLBACK_ANNUAL_VOL: f64 = 0.65;
const BASELINE_LEDOIT_WOLF_SHRINKAGE: f64 = 0.20;
const MIN_FULL_CONFIDENCE_OVERLAP_BARS: usize = 30;
/// Single-bar `|ln(close / prev_close)|` ceiling (~3.0x up or ~0.33x down in one bar):
/// transitions above this indicate a corrupt feed print, token redenomination, or mis-scaled
/// historical splice rather than genuine asset volatility, while keeping legitimate severe
/// moves (e.g. -50% crash or +100% rally, |r| = 0.693) completely unmodified.
const MAX_VALID_BAR_LOG_RETURN: f64 = 1.10;

/// Graduated portfolio drawdown tier state machine (`v2.2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum DrawdownTier {
    #[default]
    Normal,
    Tier1HalfGross,
    Tier2QuarterGrossFreezeWeakest,
    Tier3Halted,
}

impl DrawdownTier {
    #[inline]
    fn severity(&self) -> u8 {
        match self {
            Self::Normal => 0,
            Self::Tier1HalfGross => 1,
            Self::Tier2QuarterGrossFreezeWeakest => 2,
            Self::Tier3Halted => 3,
        }
    }

    /// Gross exposure multiplier permitted under this drawdown tier (`1.0 / 0.50 / 0.25 / 0.0`).
    pub fn gross_multiplier(&self) -> f64 {
        match self {
            Self::Normal => 1.0,
            Self::Tier1HalfGross => 0.50,
            Self::Tier2QuarterGrossFreezeWeakest => 0.25,
            Self::Tier3Halted => 0.0,
        }
    }

    /// Returns `true` when the weakest-performing sleeve must be frozen (`Tier2+`).
    pub fn freeze_weakest_sleeve(&self) -> bool {
        matches!(
            self,
            Self::Tier2QuarterGrossFreezeWeakest | Self::Tier3Halted
        )
    }

    /// Returns `true` when all new entries are halted (`Tier3Halted`).
    pub fn halts_new_entries(&self) -> bool {
        matches!(self, Self::Tier3Halted)
    }

    /// Canonical string label for telemetry and persistence.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Normal => "NORMAL",
            Self::Tier1HalfGross => "TIER1_HALF_GROSS",
            Self::Tier2QuarterGrossFreezeWeakest => "TIER2_QUARTER_GROSS_FREEZE_WEAKEST",
            Self::Tier3Halted => "TIER3_HALTED",
        }
    }
}

/// Evaluates the graduated drawdown state machine against uncapped equity and high-watermark equity.
///
/// - Advances the high-watermark when `uncapped_equity > watermark_equity`.
/// - Ratchets drawdown tiers strictly upward on `-tier1_pct / -tier2_pct / -tier3_pct` breaches
///   (default `-5% / -10% / -15%`).
/// - Resets back to [`DrawdownTier::Normal`] ONLY when `uncapped_equity >= watermark_equity`.
pub fn evaluate_graduated_drawdown(
    uncapped_equity: f64,
    watermark_equity: f64,
    prev_tier: DrawdownTier,
    tier1_pct: f64,
    tier2_pct: f64,
    tier3_pct: f64,
) -> (DrawdownTier, f64) {
    let safe_wm = if watermark_equity.is_finite() && watermark_equity > 0.0 {
        watermark_equity
    } else {
        0.0
    };
    if !uncapped_equity.is_finite() {
        return (prev_tier, safe_wm);
    }
    if safe_wm <= 0.0 {
        return if uncapped_equity > 0.0 {
            (DrawdownTier::Normal, uncapped_equity)
        } else {
            (DrawdownTier::Tier3Halted, 0.0)
        };
    }
    if uncapped_equity >= safe_wm {
        return (DrawdownTier::Normal, uncapped_equity.max(safe_wm));
    }

    let t1 = if tier1_pct.is_finite() && tier1_pct > 0.0 {
        tier1_pct.clamp(0.001, 0.90)
    } else {
        0.05
    };
    let t2 = if tier2_pct.is_finite() && tier2_pct > 0.0 {
        tier2_pct.clamp(0.001, 0.95).max(t1)
    } else {
        0.10_f64.max(t1)
    };
    let t3 = if tier3_pct.is_finite() && tier3_pct > 0.0 {
        tier3_pct.clamp(0.001, 0.99).max(t2)
    } else {
        0.15_f64.max(t2)
    };

    let dd_frac = ((safe_wm - uncapped_equity) / safe_wm).max(0.0);
    let observed = if dd_frac + 1e-9 >= t3 {
        DrawdownTier::Tier3Halted
    } else if dd_frac + 1e-9 >= t2 {
        DrawdownTier::Tier2QuarterGrossFreezeWeakest
    } else if dd_frac + 1e-9 >= t1 {
        DrawdownTier::Tier1HalfGross
    } else {
        DrawdownTier::Normal
    };

    let next_tier = if observed.severity() >= prev_tier.severity() {
        observed
    } else {
        prev_tier
    };
    (next_tier, safe_wm)
}

/// Builds an annualised trailing 30-day empirical covariance matrix across `asset_ids`
/// with Ledoit-Wolf shrinkage (`0.20` baseline, smoothly rising toward `1.0` when overlap `< 30` bars)
/// toward the constant-correlation target matrix (`fallback_corr`).
///
/// Degenerate, missing, or short series fall back safely without producing `NaN` or `Inf`.
#[allow(clippy::needless_range_loop)]
pub fn compute_covariance_matrix_30d<B: AsRef<[OhlcvBar]>>(
    bars_by_asset: &HashMap<i64, B>,
    asset_ids: &[i64],
    fallback_corr: f64,
) -> Vec<Vec<f64>> {
    let n = asset_ids.len();
    if n == 0 {
        return Vec::new();
    }

    let min_psd_rho = if n > 1 {
        -1.0 / ((n - 1) as f64) + 1e-6
    } else {
        0.0
    };
    let rho_fallback = if fallback_corr.is_finite() {
        fallback_corr.clamp(min_psd_rho.max(-0.99), 1.0)
    } else {
        0.60
    };

    let mut global_max_ts: i64 = 0;
    let mut inferred_hours: Vec<f64> = Vec::new();
    for &id in asset_ids {
        if let Some(bars_ref) = bars_by_asset.get(&id) {
            let bars: &[OhlcvBar] = bars_ref.as_ref();
            if !bars.is_empty() {
                let bh = infer_bar_hours(bars);
                if bh.is_finite() && bh > 0.0 {
                    inferred_hours.push(bh);
                }
                for b in bars {
                    if b.timestamp_ms > global_max_ts && b.close.is_finite() && b.close > 0.0 {
                        global_max_ts = b.timestamp_ms;
                    }
                }
            }
        }
    }

    let default_bar_hours = if inferred_hours.is_empty() {
        4.0
    } else {
        inferred_hours.sort_by(|a, b| a.total_cmp(b));
        inferred_hours[inferred_hours.len() / 2].clamp(1.0 / 60.0, 24.0)
    };

    struct AssetReturnSeries {
        periods_per_year: f64,
        returns_by_ts: HashMap<i64, f64>,
        returns_seq: Vec<f64>,
        ann_var: f64,
        ann_std: f64,
    }

    let fallback_var = FALLBACK_ANNUAL_VOL * FALLBACK_ANNUAL_VOL;
    let mut series: Vec<AssetReturnSeries> = Vec::with_capacity(n);

    for &id in asset_ids {
        let bars: &[OhlcvBar] = match bars_by_asset.get(&id) {
            Some(bars_ref) => bars_ref.as_ref(),
            None => &[],
        };
        let bar_hours = if bars.is_empty() {
            default_bar_hours
        } else {
            infer_bar_hours(bars)
        }
        .clamp(1.0 / 60.0, 24.0);
        let periods_per_year = HOURS_PER_YEAR / bar_hours;

        let mut returns_by_ts: HashMap<i64, f64> = HashMap::new();
        let mut returns_seq: Vec<f64> = Vec::new();

        if global_max_ts > 0 {
            let cutoff_ts = global_max_ts.saturating_sub(THIRTY_DAYS_MS);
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
                            returns_by_ts.insert(ts, r);
                            returns_seq.push(r);
                        }
                    }
                }
                prev = Some((ts, close));
            }
        } else {
            let max_bars_30d = ((30.0 * 24.0) / bar_hours).ceil().max(2.0) as usize + 1;
            let closes: Vec<f64> = bars
                .iter()
                .filter_map(|b| (b.close.is_finite() && b.close > 0.0).then_some(b.close))
                .collect();
            let start = closes.len().saturating_sub(max_bars_30d);
            for w in closes[start..].windows(2) {
                let r = (w[1] / w[0]).ln();
                if r.is_finite() && r.abs() <= MAX_VALID_BAR_LOG_RETURN {
                    returns_seq.push(r);
                }
            }
        }

        let ann_var = if returns_seq.len() >= 2 {
            let m = returns_seq.len() as f64;
            let mean = returns_seq.iter().sum::<f64>() / m;
            let sample_var = returns_seq
                .iter()
                .map(|&r| {
                    let d = r - mean;
                    d * d
                })
                .sum::<f64>()
                / (m - 1.0);
            let raw_ann_var = sample_var * periods_per_year;
            if raw_ann_var.is_finite() && raw_ann_var >= 0.0 {
                raw_ann_var.clamp(0.0, 25.0)
            } else {
                fallback_var
            }
        } else {
            fallback_var
        };

        series.push(AssetReturnSeries {
            periods_per_year,
            returns_by_ts,
            returns_seq,
            ann_var,
            ann_std: ann_var.sqrt(),
        });
    }

    let mut cov = vec![vec![0.0; n]; n];
    for i in 0..n {
        cov[i][i] = series[i].ann_var;
        for j in (i + 1)..n {
            let target_cov = rho_fallback * series[i].ann_std * series[j].ann_std;
            let mut pairs: Vec<(f64, f64)> = Vec::new();
            if global_max_ts > 0 {
                let (smaller_is_i, small_map, large_map) =
                    if series[i].returns_by_ts.len() <= series[j].returns_by_ts.len() {
                        (true, &series[i].returns_by_ts, &series[j].returns_by_ts)
                    } else {
                        (false, &series[j].returns_by_ts, &series[i].returns_by_ts)
                    };
                for (&ts, &r_small) in small_map {
                    if let Some(&r_large) = large_map.get(&ts) {
                        if smaller_is_i {
                            pairs.push((r_small, r_large));
                        } else {
                            pairs.push((r_large, r_small));
                        }
                    }
                }
            } else {
                let len = series[i].returns_seq.len().min(series[j].returns_seq.len());
                let si = series[i].returns_seq.len() - len;
                let sj = series[j].returns_seq.len() - len;
                pairs.extend(
                    series[i].returns_seq[si..]
                        .iter()
                        .copied()
                        .zip(series[j].returns_seq[sj..].iter().copied()),
                );
            }

            let overlap = pairs.len();
            let shrinkage = if overlap < 2 {
                1.0
            } else if overlap >= MIN_FULL_CONFIDENCE_OVERLAP_BARS {
                BASELINE_LEDOIT_WOLF_SHRINKAGE
            } else {
                let frac = (overlap as f64) / (MIN_FULL_CONFIDENCE_OVERLAP_BARS as f64);
                (BASELINE_LEDOIT_WOLF_SHRINKAGE
                    + (1.0 - BASELINE_LEDOIT_WOLF_SHRINKAGE) * (1.0 - frac))
                    .clamp(BASELINE_LEDOIT_WOLF_SHRINKAGE, 1.0)
            };

            let sample_cov = if overlap >= 2 && series[i].ann_std > 0.0 && series[j].ann_std > 0.0 {
                let m = overlap as f64;
                let mean_i = pairs.iter().map(|&(ri, _)| ri).sum::<f64>() / m;
                let mean_j = pairs.iter().map(|&(_, rj)| rj).sum::<f64>() / m;
                let mut sum_ij = 0.0;
                let mut sum_ii = 0.0;
                let mut sum_jj = 0.0;
                for &(ri, rj) in &pairs {
                    let di = ri - mean_i;
                    let dj = rj - mean_j;
                    sum_ij += di * dj;
                    sum_ii += di * di;
                    sum_jj += dj * dj;
                }
                let denom_sq = sum_ii * sum_jj;
                let max_cov = series[i].ann_std * series[j].ann_std;
                if denom_sq.is_finite() && denom_sq > 1e-24 {
                    let sample_corr = (sum_ij / denom_sq.sqrt()).clamp(-1.0, 1.0);
                    sample_corr * max_cov
                } else {
                    let periods_ij =
                        (series[i].periods_per_year * series[j].periods_per_year).sqrt();
                    let raw = (sum_ij / (m - 1.0)) * periods_ij;
                    if raw.is_finite() {
                        raw.clamp(-max_cov, max_cov)
                    } else {
                        target_cov
                    }
                }
            } else {
                target_cov
            };

            let shrunk = (1.0 - shrinkage) * sample_cov + shrinkage * target_cov;
            let final_cov = if shrunk.is_finite() { shrunk } else { 0.0 };
            cov[i][j] = final_cov;
            cov[j][i] = final_cov;
        }
    }

    cov
}

/// Sizing and margin-reservation plan for a new `WORKING` Maker Limit Chaser order.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkingOrderSizingPlan {
    pub approved: bool,
    pub rejection_reason: Option<String>,
    pub asset_id: i64,
    pub symbol: String,
    pub side: OrderSide,
    pub limit_price: f64,
    pub requested_quantity: f64,
    pub target_notional_usdc: f64,
    pub reserved_margin_usdc: f64,
    pub committed_notional_usdc: f64,
    pub portfolio_weight: f64,
    pub s1_weight_contrib: f64,
    pub s2_weight_contrib: f64,
    pub s3_weight_contrib: f64,
    pub protective_stop_px: f64,
    pub stop_distance_pct: f64,
    pub take_profit_px: f64,
    pub tp_distance_pct: f64,
    /// Per-trade equity risk budget in USDC (`equity * risk_per_trade_equity_pct`), `0.0` when disabled.
    #[serde(default)]
    pub risk_budget_usdc: f64,
}

/// Summary of the `WORKING -> OPEN` capital commitment transition when an exchange fill is confirmed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenCommitmentSummary {
    pub fill_price: f64,
    pub filled_quantity: f64,
    pub released_reserved_margin_usdc: f64,
    pub committed_notional_usdc: f64,
    pub available_cash_after_usdc: f64,
    pub protective_stop_px: f64,
    pub take_profit_px: f64,
    pub fees_paid_usdc: f64,
}

/// Primary Aegis Quant v2.0 Risk & Capital Sizing Engine.
#[derive(Debug, Clone, Default)]
pub struct RiskEngine {
    pub limits: RiskLimitsConfig,
}

impl RiskEngine {
    pub fn new(limits: RiskLimitsConfig) -> Self {
        Self { limits }
    }

    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        Self {
            limits: RiskLimitsConfig::from_config_map(cfg),
        }
    }

    /// Computes the current `CapitalLedgerState` from base equity and active `PositionRecord` rows.
    pub fn evaluate_ledger(
        &self,
        base_cash_equity_usdc: f64,
        positions: &[PositionRecord],
    ) -> CapitalLedgerState {
        compute_capital_ledger(
            base_cash_equity_usdc,
            positions,
            self.limits.target_leverage_multiplier,
        )
    }

    /// Computes the current `CapitalLedgerState` directly from `v_assets_held` and `v_assets_ordered` view rows.
    pub fn evaluate_ledger_from_views(
        &self,
        base_cash_equity_usdc: f64,
        held: &[HeldAssetView],
        ordered: &[OrderedAssetView],
    ) -> CapitalLedgerState {
        compute_capital_ledger_from_views(
            base_cash_equity_usdc,
            held,
            ordered,
            self.limits.target_leverage_multiplier,
        )
    }

    /// Sizes a new `WORKING` order from a `SleeveSignal` and the current `CapitalLedgerState`.
    /// Reserves `reserved_margin_usdc` while keeping `committed_notional_usdc = 0.0` until fill confirmation.
    pub fn size_working_order(
        &self,
        asset: &ExchangeAsset,
        signal: &SleeveSignal,
        ledger: &CapitalLedgerState,
        atr_opt: Option<f64>,
    ) -> WorkingOrderSizingPlan {
        self.size_working_order_from_weights(
            asset,
            signal.target_weight,
            signal.current_weight,
            signal.w_s1_carry_mom,
            signal.w_s2_trend_breakout,
            signal.w_s3_event_reversion,
            ledger,
            atr_opt,
        )
    }

    /// Sizes a new `WORKING` order from explicit target/current weights and sleeve attribution weights.
    #[allow(clippy::too_many_arguments)]
    pub fn size_working_order_from_weights(
        &self,
        asset: &ExchangeAsset,
        target_weight: f64,
        current_weight: f64,
        w_s1_carry_mom: f64,
        w_s2_trend_breakout: f64,
        w_s3_event_reversion: f64,
        ledger: &CapitalLedgerState,
        atr_opt: Option<f64>,
    ) -> WorkingOrderSizingPlan {
        if !target_weight.is_finite()
            || !current_weight.is_finite()
            || !asset.mark_price.is_finite()
            || !ledger.total_equity_usdc.is_finite()
            || !ledger.available_cash_usdc.is_finite()
            || !ledger.reserved_order_cash_usdc.is_finite()
            || !ledger.committed_notional_usdc.is_finite()
        {
            return WorkingOrderSizingPlan {
                approved: false,
                rejection_reason: Some("NON_FINITE_RISK_INPUT".to_string()),
                asset_id: asset.id,
                symbol: asset.symbol.clone(),
                side: OrderSide::Long,
                limit_price: 0.0,
                requested_quantity: 0.0,
                target_notional_usdc: 0.0,
                reserved_margin_usdc: 0.0,
                committed_notional_usdc: 0.0,
                portfolio_weight: 0.0,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 0.0,
                stop_distance_pct: 0.0,
                take_profit_px: 0.0,
                tp_distance_pct: 0.0,
                risk_budget_usdc: 0.0,
            };
        }

        let clamped_target_w = target_weight.clamp(
            -self.limits.max_single_asset_weight,
            self.limits.max_single_asset_weight,
        );
        let delta_w = clamped_target_w - current_weight;
        let side = if delta_w >= 0.0 {
            OrderSide::Long
        } else {
            OrderSide::Short
        };

        let raw_px = if asset.mid_price.is_finite() && asset.mid_price > 0.0 {
            asset.mid_price
        } else {
            asset.mark_price
        };
        let tick_lot_ok = asset.tick_size.is_finite()
            && asset.tick_size > 0.0
            && asset.lot_step_size.is_finite()
            && asset.lot_step_size > 0.0;
        let limit_price = if tick_lot_ok {
            round_to_tick(raw_px, asset.tick_size, side.is_buy())
        } else {
            0.0
        };

        let reject = |reason: String| WorkingOrderSizingPlan {
            approved: false,
            rejection_reason: Some(reason),
            asset_id: asset.id,
            symbol: asset.symbol.clone(),
            side,
            limit_price,
            requested_quantity: 0.0,
            target_notional_usdc: 0.0,
            reserved_margin_usdc: 0.0,
            committed_notional_usdc: 0.0,
            portfolio_weight: 0.0,
            s1_weight_contrib: 0.0,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            protective_stop_px: 0.0,
            stop_distance_pct: 0.0,
            take_profit_px: 0.0,
            tp_distance_pct: 0.0,
            risk_budget_usdc: 0.0,
        };

        if !tick_lot_ok {
            return reject("INVALID_TICK_OR_LOT_SIZE".to_string());
        }

        if limit_price <= 0.0 {
            return reject("INVALID_MARK_OR_MID_PRICE".to_string());
        }

        if ledger.is_ruin_halted(self.limits.min_equity_halt_usdc)
            || ledger.total_equity_usdc <= 0.0
        {
            tracing::error!(
                asset_id = asset.id,
                symbol = %asset.symbol,
                total_equity_usdc = ledger.total_equity_usdc,
                min_equity_halt_usdc = self.limits.min_equity_halt_usdc,
                "Rejecting working order: RUIN_HALT_EQUITY_BELOW_FLOOR"
            );
            return reject("RUIN_HALT_EQUITY_BELOW_FLOOR".to_string());
        }

        let eff_lev = if self.limits.target_leverage_multiplier.is_finite() {
            self.limits.target_leverage_multiplier.max(0.10)
        } else {
            1.0
        };
        let eff_min_delta = (self.limits.min_rebalance_delta_weight * eff_lev)
            .max(1e-4)
            .min(self.limits.max_single_asset_weight.max(1e-4));
        if delta_w.abs() < eff_min_delta {
            return reject(format!(
                "DELTA_BELOW_THRESHOLD: |delta_w|={:.4} < min={:.4}",
                delta_w.abs(),
                eff_min_delta
            ));
        }

        let equity = ledger.total_equity_usdc;
        let max_gross_notional = equity * self.limits.max_gross_leverage_x;
        let existing_reserved_notional = ledger.reserved_order_cash_usdc.max(0.0) * eff_lev;
        let remaining_gross_notional =
            (max_gross_notional - ledger.committed_notional_usdc - existing_reserved_notional)
                .max(0.0);

        if remaining_gross_notional < self.limits.min_order_notional_usdc {
            return reject(format!(
                "MAX_GROSS_LEVERAGE_REACHED: remaining_notional={remaining_gross_notional:.2} < min={:.2}",
                self.limits.min_order_notional_usdc
            ));
        }

        // Compute protective stop BEFORE notional sizing for risk-parity sizing (`P1-Strat`).
        let protective_stop_px = compute_initial_protective_stop(
            side,
            limit_price,
            atr_opt,
            asset.tick_size,
            &self.limits,
        );
        let stop_distance_frac = if protective_stop_px.is_finite() && protective_stop_px > 0.0 {
            (limit_price - protective_stop_px).abs() / limit_price
        } else {
            0.0
        };
        if !stop_distance_frac.is_finite() || stop_distance_frac <= 1e-6 {
            return reject("INVALID_STOP_DISTANCE".to_string());
        }

        let weight_cap_notional = equity * self.limits.max_single_asset_weight;
        let sizing_stop_frac = if self.limits.is_carry_pair_mode
            && self.limits.carry_pair_sl_pct.is_finite()
            && self.limits.carry_pair_sl_pct > 1e-6
        {
            stop_distance_frac.min(self.limits.carry_pair_sl_pct)
        } else {
            stop_distance_frac
        };
        let risk_parity_notional = if self.limits.risk_per_trade_equity_pct.is_finite()
            && self.limits.risk_per_trade_equity_pct > 0.0
        {
            (equity * self.limits.risk_per_trade_equity_pct) / sizing_stop_frac
        } else {
            f64::INFINITY
        };
        let existing_notional = if current_weight * side.sign() > 0.0 {
            equity * current_weight.abs()
        } else {
            0.0
        };
        let max_add_cap =
            (weight_cap_notional.min(risk_parity_notional) - existing_notional).max(0.0);

        let avail_cash = ledger.available_cash_usdc.max(0.0);
        let max_notional_from_cash = avail_cash * eff_lev;
        let asset_max_lev = if asset.max_leverage.is_finite() {
            asset.max_leverage.max(1.0)
        } else {
            1.0
        };
        let max_asset_lev_notional = avail_cash * asset_max_lev;
        let desired_notional = equity * delta_w.abs();
        let capped_notional = desired_notional
            .min(remaining_gross_notional)
            .min(max_notional_from_cash)
            .min(max_asset_lev_notional)
            .min(max_add_cap);

        let raw_qty = capped_notional / limit_price;
        let requested_quantity = round_to_lot(raw_qty, asset.lot_step_size);
        let target_notional_usdc = round_dp(requested_quantity * limit_price, 4);

        if requested_quantity <= 0.0 || target_notional_usdc < self.limits.min_order_notional_usdc {
            return reject(format!(
                "BELOW_MIN_ORDER_NOTIONAL: notional={target_notional_usdc:.2} < min={:.2}",
                self.limits.min_order_notional_usdc
            ));
        }

        let reserved_margin_usdc = compute_reserved_margin_usdc(
            target_notional_usdc,
            self.limits.target_leverage_multiplier,
        );
        if reserved_margin_usdc > ledger.available_cash_usdc + 1e-4 {
            return reject(format!(
                "INSUFFICIENT_AVAILABLE_CASH: required_margin={reserved_margin_usdc:.2} > available_cash={:.2}",
                ledger.available_cash_usdc
            ));
        }

        let stop_distance_pct = round_dp(stop_distance_frac * 100.0, 2);
        let take_profit_px =
            compute_initial_take_profit(side, limit_price, atr_opt, asset.tick_size, &self.limits);
        let tp_distance_pct = if take_profit_px > 0.0 {
            round_dp(
                ((take_profit_px - limit_price).abs() / limit_price) * 100.0,
                2,
            )
        } else {
            0.0
        };
        let risk_budget_usdc = if self.limits.risk_per_trade_equity_pct.is_finite()
            && self.limits.risk_per_trade_equity_pct > 0.0
        {
            round_dp(equity * self.limits.risk_per_trade_equity_pct, 4)
        } else {
            0.0
        };

        let achieved_weight = round_dp((target_notional_usdc / equity) * side.sign(), 4);
        let safe_s1 = if w_s1_carry_mom.is_finite() {
            w_s1_carry_mom
        } else {
            0.0
        };
        let safe_s2 = if w_s2_trend_breakout.is_finite() {
            w_s2_trend_breakout
        } else {
            0.0
        };
        let safe_s3 = if w_s3_event_reversion.is_finite() {
            w_s3_event_reversion
        } else {
            0.0
        };
        let raw_sleeve_sum = (safe_s1.abs() + safe_s2.abs() + safe_s3.abs()).max(1e-8);
        let scale = achieved_weight.abs() / raw_sleeve_sum;
        let s1_weight_contrib = round_dp(safe_s1 * scale, 4);
        let s2_weight_contrib = round_dp(safe_s2 * scale, 4);
        let s3_weight_contrib = round_dp(safe_s3 * scale, 4);

        WorkingOrderSizingPlan {
            approved: true,
            rejection_reason: None,
            asset_id: asset.id,
            symbol: asset.symbol.clone(),
            side,
            limit_price,
            requested_quantity,
            target_notional_usdc,
            reserved_margin_usdc,
            committed_notional_usdc: 0.0, // WORKING order strictly reserves margin; 0.0 committed until OPEN
            portfolio_weight: achieved_weight,
            s1_weight_contrib,
            s2_weight_contrib,
            s3_weight_contrib,
            protective_stop_px,
            stop_distance_pct,
            take_profit_px,
            tp_distance_pct,
            risk_budget_usdc,
        }
    }

    /// Promotes a `WORKING` order to `OPEN` upon exchange fill confirmation:
    /// releases `reserved_margin_usdc`, commits `committed_notional_usdc` from `available_cash_usdc`,
    /// computes exchange fees, and sets the initial protective stop price.
    #[allow(clippy::too_many_arguments)]
    pub fn confirm_order_fill_to_open(
        &self,
        side: OrderSide,
        fill_price: f64,
        filled_quantity: f64,
        prior_reserved_margin_usdc: f64,
        is_maker: bool,
        tick_size: f64,
        atr_opt: Option<f64>,
        ledger: &CapitalLedgerState,
    ) -> OpenCommitmentSummary {
        let committed_notional_usdc = compute_committed_notional_usdc(fill_price, filled_quantity);
        let fee_bps = if is_maker {
            self.limits.effective_maker_fee_bps()
        } else {
            self.limits.taker_fee_bps
        };
        let fees_paid_usdc = round_dp(committed_notional_usdc * (fee_bps / 10_000.0), 4);
        let protective_stop_px =
            compute_initial_protective_stop(side, fill_price, atr_opt, tick_size, &self.limits);
        let take_profit_px =
            compute_initial_take_profit(side, fill_price, atr_opt, tick_size, &self.limits);

        let committed_margin = compute_reserved_margin_usdc(
            committed_notional_usdc,
            self.limits.target_leverage_multiplier,
        );
        let available_cash_after_usdc = round_dp(
            (ledger.available_cash_usdc + prior_reserved_margin_usdc
                - committed_margin
                - fees_paid_usdc)
                .max(0.0),
            4,
        );

        OpenCommitmentSummary {
            fill_price,
            filled_quantity,
            released_reserved_margin_usdc: round_dp(prior_reserved_margin_usdc, 4),
            committed_notional_usdc,
            available_cash_after_usdc,
            protective_stop_px,
            take_profit_px,
            fees_paid_usdc,
        }
    }

    /// Evaluates the 1-second High-Water Chandelier/ATR trailing stop ratchet on an `OPEN` position.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_1s_stop_ratchet(
        &self,
        side: OrderSide,
        entry_price: f64,
        mark_price: f64,
        quantity: f64,
        current_stop_px: f64,
        highest_price_seen: f64,
        lowest_price_seen: f64,
        atr_opt: Option<f64>,
        tick_size: f64,
    ) -> StopRatchetEvaluation {
        evaluate_1s_protective_stop(
            side,
            entry_price,
            mark_price,
            quantity,
            current_stop_px,
            highest_price_seen,
            lowest_price_seen,
            atr_opt,
            tick_size,
            &self.limits,
        )
    }

    /// Evaluates both the 1-second High-Water Chandelier/ATR trailing stop ratchet AND take-profit target on an `OPEN` position.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_1s_stop_and_tp_ratchet(
        &self,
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
    ) -> StopRatchetEvaluation {
        evaluate_1s_position_tpsl(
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
            &self.limits,
        )
    }

    /// Evaluates full 1-second position lifecycle (`SL -> TP -> Stagnation Time-Stop -> Chandelier/BE Ratchet`).
    pub fn evaluate_1s_position_lifecycle(
        &self,
        input: &StopEvaluationInput,
    ) -> StopRatchetEvaluation {
        evaluate_1s_position_lifecycle(input, &self.limits)
    }

    /// Evaluates full 1-second position lifecycle including 1R partial take-profit detection.
    pub fn evaluate_1s_position_lifecycle_with_partial(
        &self,
        input: StopEvaluationInput,
        partial_tp_1r_taken: bool,
    ) -> StopRatchetEvaluation {
        evaluate_1s_position_lifecycle_with_partial(input, &self.limits, partial_tp_1r_taken)
    }

    /// Computes portfolio annualised volatility `sqrt(w' Sigma w)` where `w_i = signed_exposures_usdc[i] / equity_usdc`.
    pub fn compute_portfolio_sigma(
        &self,
        equity_usdc: f64,
        signed_exposures_usdc: &[f64],
        cov_matrix: &[Vec<f64>],
    ) -> f64 {
        if !equity_usdc.is_finite()
            || equity_usdc <= 0.0
            || signed_exposures_usdc.is_empty()
            || cov_matrix.is_empty()
        {
            return 0.0;
        }
        let n = signed_exposures_usdc.len().min(cov_matrix.len());
        let weights: Vec<f64> = signed_exposures_usdc[..n]
            .iter()
            .map(|&e| if e.is_finite() { e / equity_usdc } else { 0.0 })
            .collect();

        let mut quad = 0.0;
        for (row, &wi) in cov_matrix.iter().zip(weights.iter()) {
            if wi == 0.0 {
                continue;
            }
            for (&cov_ij, &wj) in row.iter().zip(weights.iter()) {
                if wj != 0.0 && cov_ij.is_finite() {
                    quad += wi * wj * cov_ij;
                }
            }
        }
        if quad.is_finite() && quad > 0.0 {
            quad.sqrt()
        } else {
            0.0
        }
    }

    /// Validates that portfolio covariance volatility `sqrt(w' Sigma w)` does not exceed `max_portfolio_sigma_pct`.
    /// Returns `Ok(sigma)` when within limits and `Err` when inputs are invalid or sigma breaches the ceiling.
    pub fn check_portfolio_covariance_sigma(
        &self,
        equity_usdc: f64,
        signed_exposures_usdc: &[f64],
        cov_matrix: &[Vec<f64>],
    ) -> Result<f64> {
        let n = signed_exposures_usdc.len();
        if !equity_usdc.is_finite()
            || equity_usdc <= 0.0
            || signed_exposures_usdc.iter().any(|e| !e.is_finite())
            || cov_matrix.len() != n
            || cov_matrix
                .iter()
                .any(|row| row.len() != n || row.iter().any(|v| !v.is_finite()))
        {
            return Err(AegisError::Validation(format!(
                "Invalid portfolio covariance sigma inputs: equity={equity_usdc}, n_exposures={n}, cov_rows={}",
                cov_matrix.len()
            )));
        }

        let sigma = self.compute_portfolio_sigma(equity_usdc, signed_exposures_usdc, cov_matrix);
        let max_sigma = if self.limits.max_portfolio_sigma_pct.is_finite()
            && self.limits.max_portfolio_sigma_pct > 0.0
        {
            self.limits.max_portfolio_sigma_pct
        } else {
            0.55
        };
        if !sigma.is_finite() {
            return Err(AegisError::Validation(
                "Non-finite portfolio covariance sigma".to_string(),
            ));
        }
        if sigma > max_sigma + 1e-9 {
            return Err(AegisError::Validation(format!(
                "PORTFOLIO_COVARIANCE_SIGMA_EXCEEDED: sigma={sigma:.4} > max={max_sigma:.4}"
            )));
        }
        Ok(sigma)
    }

    /// Computes the gross exposure scaling factor `(max_portfolio_sigma_pct / portfolio_sigma).clamp(0.0, 1.0)`.
    pub fn covariance_scale_factor(&self, portfolio_sigma: f64) -> f64 {
        if !portfolio_sigma.is_finite() {
            return 0.0;
        }
        if portfolio_sigma <= 1e-12 {
            return 1.0;
        }
        let max_sigma = if self.limits.max_portfolio_sigma_pct.is_finite()
            && self.limits.max_portfolio_sigma_pct > 0.0
        {
            self.limits.max_portfolio_sigma_pct
        } else {
            0.55
        };
        (max_sigma / portfolio_sigma).clamp(0.0, 1.0)
    }

    /// Validates aggregate gross leverage (`<= max_gross_leverage_x`) and open stop-loss portfolio heat
    /// (`open_stop_risk_usdc / equity_usdc <= max_portfolio_heat_pct`) prior to admitting a fill.
    pub fn check_portfolio_heat_and_gross_at_fill(
        &self,
        equity_usdc: f64,
        open_notional_usdc: f64,
        open_stop_risk_usdc: f64,
    ) -> Result<()> {
        self.check_portfolio_heat_and_gross_at_fill_with_risks(
            equity_usdc,
            open_notional_usdc,
            &[open_stop_risk_usdc],
        )
    }

    /// Correlation-aware portfolio heat check.
    ///
    /// `risks` holds the stop-risk USDC of every open or working position. The effective heat is
    /// `sqrt(rho * (sum r)^2 + (1 - rho) * sum r^2) / equity`, which equals the sum-of-stops
    /// measure when `rho = 1` and the independent-bets measure when `rho = 0`.
    pub fn check_portfolio_heat_and_gross_at_fill_with_risks(
        &self,
        equity_usdc: f64,
        open_notional_usdc: f64,
        risks: &[f64],
    ) -> Result<()> {
        if !equity_usdc.is_finite()
            || equity_usdc <= 0.0
            || !open_notional_usdc.is_finite()
            || open_notional_usdc < 0.0
            || risks.iter().any(|r| !r.is_finite() || *r < 0.0)
        {
            return Err(AegisError::Validation(format!(
                "Invalid portfolio heat/gross check inputs: equity={equity_usdc}, open_notional={open_notional_usdc}, risks={risks:?}"
            )));
        }

        let gross_lev = open_notional_usdc / equity_usdc;
        let max_gross = if self.limits.max_gross_leverage_x.is_finite()
            && self.limits.max_gross_leverage_x > 0.0
        {
            self.limits.max_gross_leverage_x
        } else {
            2.50
        };
        if gross_lev > max_gross + 1e-9 {
            return Err(AegisError::Validation(format!(
                "PORTFOLIO_GROSS_LEVERAGE_EXCEEDED: gross={gross_lev:.4}x > max={max_gross:.4}x"
            )));
        }

        let sum_risk: f64 = risks.iter().sum();
        let sum_sq: f64 = risks.iter().map(|r| r * r).sum();
        let rho = self.limits.portfolio_risk_correlation.clamp(0.0, 1.0);
        let variance = rho * sum_risk * sum_risk + (1.0 - rho) * sum_sq;
        let heat_pct = variance.sqrt() / equity_usdc;
        let max_heat = if self.limits.max_portfolio_heat_pct.is_finite()
            && self.limits.max_portfolio_heat_pct > 0.0
        {
            self.limits.max_portfolio_heat_pct
        } else {
            0.08
        };
        if heat_pct > max_heat + 1e-9 {
            return Err(AegisError::Validation(format!(
                "PORTFOLIO_HEAT_EXCEEDED: heat={heat_pct:.4} > max={max_heat:.4}"
            )));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_core::RiskTier;

    fn sample_sol_asset() -> ExchangeAsset {
        ExchangeAsset {
            id: 2,
            symbol: "SOL-USDC".to_string(),
            coin: "SOL".to_string(),
            asset_index: 2,
            sz_decimals: 2,
            tick_size: 0.01,
            lot_step_size: 0.01,
            max_leverage: 20.0,
            mark_price: 180.0,
            mid_price: 180.0,
            oracle_price: 180.0,
            funding_rate_hourly: 0.00001,
            day_volume_usdc: 25_000_000.0,
            open_interest_usdc: 8_000_000.0,
            prev_day_price: 170.0,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: true,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn test_order_to_open_capital_reservation_and_commitment() {
        let risk = RiskEngine::default();
        assert_eq!(risk.limits.risk_tier, RiskTier::Standard);
        assert!((risk.limits.target_leverage_multiplier - 1.00).abs() < 1e-9);

        let sol = sample_sol_asset();
        let initial_ledger = risk.evaluate_ledger(10_000.0, &[]);
        assert_eq!(initial_ledger.available_cash_usdc, 10_000.0);
        assert_eq!(initial_ledger.reserved_order_cash_usdc, 0.0);
        assert_eq!(initial_ledger.committed_notional_usdc, 0.0);

        // 1. Place WORKING order for 20% portfolio weight ($2,000 notional)
        let plan = risk.size_working_order_from_weights(
            &sol,
            0.20,
            0.0,
            0.12,
            0.08,
            0.0,
            &initial_ledger,
            Some(3.0),
        );
        assert!(plan.approved);
        assert_eq!(plan.side, OrderSide::Long);
        assert!(plan.reserved_margin_usdc > 0.0);
        assert_eq!(plan.committed_notional_usdc, 0.0);
        assert!(plan.protective_stop_px < plan.limit_price);
        assert!(plan.take_profit_px > plan.limit_price);

        let working_pos = PositionRecord {
            id: 1,
            asset_id: sol.id,
            client_order_id: "oid-1".to_string(),
            side: "LONG".to_string(),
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
            entry_r0: (plan.limit_price - plan.protective_stop_px).abs(),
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
            exchange_order_id: None,
            created_at_ms: 1_700_000_000_000,
            opened_at_ms: None,
            closed_at_ms: None,
            updated_at_ms: 1_700_000_000_000,
            exit_reason: None,
        };

        let working_ledger = risk.evaluate_ledger(10_000.0, std::slice::from_ref(&working_pos));
        assert_eq!(
            working_ledger.reserved_order_cash_usdc,
            plan.reserved_margin_usdc
        );
        assert_eq!(working_ledger.committed_notional_usdc, 0.0);
        assert_eq!(working_ledger.working_order_count, 1);

        // 2. Promote WORKING -> OPEN on fill confirmation
        let commit = risk.confirm_order_fill_to_open(
            OrderSide::Long,
            plan.limit_price,
            plan.requested_quantity,
            plan.reserved_margin_usdc,
            true,
            sol.tick_size,
            Some(3.0),
            &working_ledger,
        );
        assert_eq!(
            commit.released_reserved_margin_usdc,
            plan.reserved_margin_usdc
        );
        assert!((commit.committed_notional_usdc - plan.target_notional_usdc).abs() < 1e-2);

        let mut open_pos = working_pos;
        open_pos.status = "OPEN".to_string();
        open_pos.fsm_state = "FILLED_OPEN".to_string();
        open_pos.filled_quantity = plan.requested_quantity;
        open_pos.reserved_margin_usdc = 0.0;
        open_pos.committed_notional_usdc = commit.committed_notional_usdc;

        let open_ledger = risk.evaluate_ledger(10_000.0, &[open_pos]);
        assert_eq!(open_ledger.reserved_order_cash_usdc, 0.0);
        assert_eq!(
            open_ledger.committed_notional_usdc,
            commit.committed_notional_usdc
        );
        assert_eq!(open_ledger.open_long_count, 1);
    }

    #[test]
    fn test_1s_chandelier_stop_ratchet_and_breach() {
        let risk = RiskEngine::default();
        let entry_px = 180.0;
        let atr = 3.0; // stop distance = 2.2 * 3.0 = 6.6 -> initial stop = 173.40
        let init_stop = compute_initial_protective_stop(
            OrderSide::Long,
            entry_px,
            Some(atr),
            0.01,
            &risk.limits,
        );
        assert!((init_stop - 173.40).abs() < 1e-4);

        // Price advances to 190.0 -> stop ratchets upward and locks profit above entry
        let eval1 = risk.evaluate_1s_stop_ratchet(
            OrderSide::Long,
            entry_px,
            190.0,
            10.0,
            init_stop,
            entry_px,
            entry_px,
            Some(atr),
            0.01,
        );
        assert!(!eval1.triggered);
        assert!(eval1.stop_ratcheted);
        assert!(eval1.new_protective_stop_px > entry_px);
        assert_eq!(eval1.highest_price_seen, 190.0);

        // Price dips slightly to 188.0 -> stop never moves backward
        let eval2 = risk.evaluate_1s_stop_ratchet(
            OrderSide::Long,
            entry_px,
            188.0,
            10.0,
            eval1.new_protective_stop_px,
            eval1.highest_price_seen,
            eval1.lowest_price_seen,
            Some(atr),
            0.01,
        );
        assert!(!eval2.triggered);
        assert_eq!(eval2.new_protective_stop_px, eval1.new_protective_stop_px);

        // Price breaches the ratcheted stop -> immediate exit + 1800s post-stop cooldown
        let eval3 = risk.evaluate_1s_stop_ratchet(
            OrderSide::Long,
            entry_px,
            eval2.new_protective_stop_px - 0.50,
            10.0,
            eval2.new_protective_stop_px,
            eval2.highest_price_seen,
            eval2.lowest_price_seen,
            Some(atr),
            0.01,
        );
        assert!(eval3.triggered);
        assert_eq!(eval3.exit_reason.as_deref(), Some("PROTECTIVE_STOP_LONG"));
        assert_eq!(eval3.cooldown_duration_ms, 1_800_000);
    }

    #[test]
    fn test_nan_and_non_finite_inputs_rejected_immediately() {
        let risk = RiskEngine::default();
        let mut sol = sample_sol_asset();
        let ledger = risk.evaluate_ledger(10_000.0, &[]);

        let nan_target = risk.size_working_order_from_weights(
            &sol,
            f64::NAN,
            0.0,
            0.1,
            0.0,
            0.0,
            &ledger,
            Some(3.0),
        );
        assert!(!nan_target.approved);
        assert_eq!(nan_target.requested_quantity, 0.0);

        let nan_current = risk.size_working_order_from_weights(
            &sol,
            0.2,
            f64::NAN,
            0.1,
            0.0,
            0.0,
            &ledger,
            Some(3.0),
        );
        assert!(!nan_current.approved);
        assert_eq!(nan_current.requested_quantity, 0.0);

        sol.mark_price = f64::NAN;
        let nan_mark =
            risk.size_working_order_from_weights(&sol, 0.2, 0.0, 0.1, 0.0, 0.0, &ledger, Some(3.0));
        assert!(!nan_mark.approved);

        let mut bad_ledger = ledger.clone();
        bad_ledger.total_equity_usdc = f64::INFINITY;
        let sol_ok = sample_sol_asset();
        let inf_eq = risk.size_working_order_from_weights(
            &sol_ok,
            0.2,
            0.0,
            0.1,
            0.0,
            0.0,
            &bad_ledger,
            Some(3.0),
        );
        assert!(!inf_eq.approved);

        let mut nan_cash_ledger = ledger;
        nan_cash_ledger.available_cash_usdc = f64::NAN;
        let nan_cash = risk.size_working_order_from_weights(
            &sol_ok,
            0.2,
            0.0,
            0.1,
            0.0,
            0.0,
            &nan_cash_ledger,
            Some(3.0),
        );
        assert!(!nan_cash.approved);
    }

    #[test]
    fn test_conservative_sub_1x_leverage_and_asset_max_leverage_cap() {
        let mut limits = RiskLimitsConfig {
            risk_tier: RiskTier::Conservative,
            target_leverage_multiplier: 0.65,
            max_single_asset_weight: 1.0,
            max_gross_leverage_x: 2.50,
            risk_per_trade_equity_pct: 0.0,
            ..RiskLimitsConfig::default()
        };
        let risk = RiskEngine::new(limits.clone());
        let sol = sample_sol_asset();
        let ledger = risk.evaluate_ledger(10_000.0, &[]);

        // Request 90% weight -> Conservative 0.65x caps notional to $6,500 and reserves $10,000 margin
        let plan_cap = risk.size_working_order_from_weights(
            &sol,
            0.90,
            0.0,
            0.90,
            0.0,
            0.0,
            &ledger,
            Some(3.0),
        );
        assert!(plan_cap.approved);
        assert!(plan_cap.target_notional_usdc <= 6_500.0 + 1e-2);
        assert!(plan_cap.target_notional_usdc >= 6_480.0);
        assert!(plan_cap.reserved_margin_usdc <= 10_000.0 + 1e-4);

        // Two-step sizing under 0.65x: first order 0.40 ($4,000 notional, $6,153.85 margin), second capped at $2,500
        let plan1 = risk.size_working_order_from_weights(
            &sol,
            0.40,
            0.0,
            0.40,
            0.0,
            0.0,
            &ledger,
            Some(3.0),
        );
        assert!(plan1.approved);
        assert!((plan1.target_notional_usdc - 4_000.0).abs() < 20.0);

        let mut ledger_after_1 = ledger;
        ledger_after_1.reserved_order_cash_usdc = plan1.reserved_margin_usdc;
        ledger_after_1.available_cash_usdc =
            (ledger_after_1.total_equity_usdc - plan1.reserved_margin_usdc).max(0.0);

        let plan2 = risk.size_working_order_from_weights(
            &sol,
            0.40,
            0.0,
            0.40,
            0.0,
            0.0,
            &ledger_after_1,
            Some(3.0),
        );
        assert!(plan2.approved);
        assert!(
            plan1.target_notional_usdc + plan2.target_notional_usdc <= 6_500.0 + 1.0,
            "Combined Conservative 0.65x notional exceeded $6,500: {}",
            plan1.target_notional_usdc + plan2.target_notional_usdc
        );

        // Per-asset max_leverage cap (e.g. target 2.50x, asset.max_leverage = 2.0, available_cash = $1,000)
        limits.risk_tier = RiskTier::Custom;
        limits.target_leverage_multiplier = 2.50;
        limits.max_single_asset_weight = 0.50;
        let custom_risk = RiskEngine::new(limits);
        let mut low_lev = sample_sol_asset();
        low_lev.max_leverage = 2.0;
        let cash_tight_ledger = CapitalLedgerState {
            total_equity_usdc: 10_000.0,
            available_cash_usdc: 1_000.0,
            reserved_order_cash_usdc: 0.0,
            committed_notional_usdc: 0.0,
            ..CapitalLedgerState::default()
        };
        let plan_asset_cap = custom_risk.size_working_order_from_weights(
            &low_lev,
            0.30,
            0.0,
            0.30,
            0.0,
            0.0,
            &cash_tight_ledger,
            Some(3.0),
        );
        assert!(plan_asset_cap.approved);
        assert!(
            plan_asset_cap.target_notional_usdc <= 2_000.0 + 1e-2,
            "Asset max_leverage=2.0 should cap $1k cash order at $2,000, got {}",
            plan_asset_cap.target_notional_usdc
        );
    }

    #[test]
    fn test_risk_parity_sizing_interacts_with_weight_and_gross_caps() {
        // 1. Default Standard tier: 15% single-asset cap, 0.6% per-trade risk budget
        let standard = RiskEngine::default();
        assert!((standard.limits.max_single_asset_weight - 0.15).abs() < 1e-9);
        assert!((standard.limits.risk_per_trade_equity_pct - 0.006).abs() < 1e-9);

        let mut asset = sample_sol_asset();
        asset.mark_price = 100.0;
        asset.mid_price = 100.0;
        asset.oracle_price = 100.0;
        asset.tick_size = 0.01;
        asset.lot_step_size = 0.01;
        let standard_ledger = standard.evaluate_ledger(1_000.0, &[]);

        // On 4% stop (atr = None): risk-parity = $6 / 0.04 = $150, equal to the 15% weight cap
        let std_med = standard.size_working_order_from_weights(
            &asset,
            0.15,
            0.0,
            0.15,
            0.0,
            0.0,
            &standard_ledger,
            None,
        );
        assert!(std_med.approved);
        assert!((std_med.risk_budget_usdc - 6.0).abs() < 1e-6);
        assert!((std_med.target_notional_usdc - 150.0).abs() < 1.5);

        // On 10% stop (atr = 10.0 / 2.2): risk-parity = $6 / 0.10 = $60 (< $150 weight cap)
        let std_wide = standard.size_working_order_from_weights(
            &asset,
            0.15,
            0.0,
            0.15,
            0.0,
            0.0,
            &standard_ledger,
            Some(10.0 / 2.2),
        );
        assert!(std_wide.approved);
        assert!((std_wide.target_notional_usdc - 60.0).abs() < 1.5);

        // Explicit Extreme tier: 25% single-asset cap, 1.0% per-trade risk budget
        let mut ext_cfg = ConfigMap::new();
        ext_cfg.insert("risk_tier", "extreme");
        let extreme = RiskEngine::from_config_map(&ext_cfg);
        assert!((extreme.limits.max_single_asset_weight - 0.25).abs() < 1e-9);
        assert!((extreme.limits.risk_per_trade_equity_pct - 0.01).abs() < 1e-9);
        let extreme_ledger = extreme.evaluate_ledger(1_000.0, &[]);

        // On 4% stop (atr = None): risk-parity = $10 / 0.04 = $250, equal to the 25% weight cap
        let ext_med = extreme.size_working_order_from_weights(
            &asset,
            0.25,
            0.0,
            0.25,
            0.0,
            0.0,
            &extreme_ledger,
            None,
        );
        assert!(ext_med.approved);
        assert!((ext_med.risk_budget_usdc - 10.0).abs() < 1e-6);
        assert!((ext_med.target_notional_usdc - 250.0).abs() < 1.5);

        // On 10% stop (atr = 10.0 / 2.2): risk-parity = $10 / 0.10 = $100 (< $250 weight cap)
        let ext_wide = extreme.size_working_order_from_weights(
            &asset,
            0.25,
            0.0,
            0.25,
            0.0,
            0.0,
            &extreme_ledger,
            Some(10.0 / 2.2),
        );
        assert!(ext_wide.approved);
        assert!((ext_wide.target_notional_usdc - 100.0).abs() < 1.5);

        // 2. Conservative tier (0.65x): 15% single-asset cap, 0.4% per-trade risk budget
        let mut cons_cfg = ConfigMap::new();
        cons_cfg.insert("risk_tier", "conservative");
        let risk = RiskEngine::from_config_map(&cons_cfg);
        assert!((risk.limits.max_single_asset_weight - 0.15).abs() < 1e-9);
        assert!((risk.limits.risk_per_trade_equity_pct - 0.004).abs() < 1e-9);
        let ledger = risk.evaluate_ledger(1_000.0, &[]);

        // Tight 2% stop (stop_dist = 2.0 -> atr = 2.0 / 2.2):
        // Risk-parity = $4 / 0.02 = $200, capped by max_single_asset_weight (0.15) to $150!
        let tight = risk.size_working_order_from_weights(
            &asset,
            0.15,
            0.0,
            0.15,
            0.0,
            0.0,
            &ledger,
            Some(2.0 / 2.2),
        );
        assert!(tight.approved);
        assert!((tight.risk_budget_usdc - 4.0).abs() < 1e-6);
        assert!((tight.target_notional_usdc - 150.0).abs() < 1.5);

        // Medium 4% stop (atr = None -> default 4%):
        // Risk-parity = $4 / 0.04 = $100 (< $150 weight cap), exact 0.40% equity risk!
        let med =
            risk.size_working_order_from_weights(&asset, 0.15, 0.0, 0.15, 0.0, 0.0, &ledger, None);
        assert!(med.approved);
        assert!((med.target_notional_usdc - 100.0).abs() < 1.5);

        // Wide 8% stop (atr = 8.0 / 2.2):
        // Risk-parity = $4 / 0.08 = $50 (< $150 weight cap), exact 0.40% equity risk!
        let wide = risk.size_working_order_from_weights(
            &asset,
            0.15,
            0.0,
            0.15,
            0.0,
            0.0,
            &ledger,
            Some(8.0 / 2.2),
        );
        assert!(wide.approved);
        assert!((wide.target_notional_usdc - 50.0).abs() < 1.5);

        // ACTION_INCREASE with existing same-side weight 0.08 ($80) on 4% stop ($100 cap):
        // Remaining add cap = $100 - $80 = $20!
        let inc =
            risk.size_working_order_from_weights(&asset, 0.15, 0.08, 0.15, 0.0, 0.0, &ledger, None);
        assert!(inc.approved);
        assert!(
            inc.target_notional_usdc <= 20.5 && inc.target_notional_usdc >= 18.0,
            "ACTION_INCREASE must account for existing $80 notional against $100 risk-parity cap, got {}",
            inc.target_notional_usdc
        );
    }

    #[test]
    fn test_correlation_aware_heat_diversifies_independent_bets() {
        let risk = RiskEngine::from_config_map(&aegis_core::ConfigMap::new());
        // Six 150 USDC stop risks: sum-of-stops heat is 9.0%, while the correlation-aware
        // measure at rho=0.60 is about 7.35%, so a diversified book passes the 8% cap.
        let risks = vec![150.0; 6];
        risk.check_portfolio_heat_and_gross_at_fill_with_risks(10_000.0, 20_000.0, &risks)
            .expect("diversified six-position book should pass the correlation-aware heat cap");
        // A single 900 USDC risk is 9% of equity and must fail.
        let single = vec![900.0];
        assert!(risk
            .check_portfolio_heat_and_gross_at_fill_with_risks(10_000.0, 20_000.0, &single)
            .is_err());
    }

    #[test]
    fn test_eff_min_delta_tier_scaling_and_portfolio_heat_gross_check() {
        let asset = sample_sol_asset();
        // 1. Default Standard tier (1.00x): eff_min_delta = 0.025 * 1.00 = 0.025 -> delta 0.02 rejected, 0.03 approved
        let std_risk = RiskEngine::default();
        let std_ledger = std_risk.evaluate_ledger(10_000.0, &[]);
        let too_small_std = std_risk.size_working_order_from_weights(
            &asset,
            0.02,
            0.0,
            0.02,
            0.0,
            0.0,
            &std_ledger,
            None,
        );
        assert!(!too_small_std.approved);
        assert!(too_small_std
            .rejection_reason
            .as_deref()
            .is_some_and(|r| r.contains("DELTA_BELOW_THRESHOLD")));
        let big_enough_std = std_risk.size_working_order_from_weights(
            &asset,
            0.03,
            0.0,
            0.03,
            0.0,
            0.0,
            &std_ledger,
            None,
        );
        assert!(big_enough_std.approved);

        // Extreme tier (1.85x): eff_min_delta = 0.025 * 1.85 = 0.04625 -> delta 0.04 rejected, 0.05 approved
        let mut ext_cfg = ConfigMap::new();
        ext_cfg.insert("risk_tier", "extreme");
        let ext = RiskEngine::from_config_map(&ext_cfg);
        let ext_ledger = ext.evaluate_ledger(10_000.0, &[]);
        let too_small_ext = ext.size_working_order_from_weights(
            &asset,
            0.04,
            0.0,
            0.04,
            0.0,
            0.0,
            &ext_ledger,
            None,
        );
        assert!(!too_small_ext.approved);
        assert!(too_small_ext
            .rejection_reason
            .as_deref()
            .is_some_and(|r| r.contains("DELTA_BELOW_THRESHOLD")));
        let big_enough_ext = ext.size_working_order_from_weights(
            &asset,
            0.05,
            0.0,
            0.05,
            0.0,
            0.0,
            &ext_ledger,
            None,
        );
        assert!(big_enough_ext.approved);

        // Conservative tier (0.65x): eff_min_delta = 0.025 * 0.65 = 0.01625 -> delta 0.02 approved
        let mut cons_cfg = ConfigMap::new();
        cons_cfg.insert("risk_tier", "conservative");
        let cons = RiskEngine::from_config_map(&cons_cfg);
        let cons_ledger = cons.evaluate_ledger(10_000.0, &[]);
        let ok_cons = cons.size_working_order_from_weights(
            &asset,
            0.02,
            0.0,
            0.02,
            0.0,
            0.0,
            &cons_ledger,
            None,
        );
        assert!(ok_cons.approved);

        // Small max_single_asset_weight (0.01) caps eff_min_delta to 0.01 so delta=0.01 is not blocked
        let tiny_cap = RiskEngine::new(RiskLimitsConfig {
            max_single_asset_weight: 0.01,
            ..RiskLimitsConfig::default()
        });
        let tiny_ok = tiny_cap.size_working_order_from_weights(
            &asset,
            0.01,
            0.0,
            0.01,
            0.0,
            0.0,
            &ext_ledger,
            None,
        );
        assert!(tiny_ok.approved);

        // 2. check_portfolio_heat_and_gross_at_fill: boundary passes (8%), breach fails (> 8%)
        assert!(std_risk
            .check_portfolio_heat_and_gross_at_fill(10_000.0, 25_000.0, 800.0)
            .is_ok());
        assert!(std_risk
            .check_portfolio_heat_and_gross_at_fill(10_000.0, 25_001.0, 700.0)
            .is_err());
        assert!(std_risk
            .check_portfolio_heat_and_gross_at_fill(10_000.0, 20_000.0, 801.0)
            .is_err());
        assert!(std_risk
            .check_portfolio_heat_and_gross_at_fill(0.0, 0.0, 0.0)
            .is_err());
        assert!(std_risk
            .check_portfolio_heat_and_gross_at_fill(10_000.0, f64::NAN, 100.0)
            .is_err());
        assert!(std_risk
            .check_portfolio_heat_and_gross_at_fill(10_000.0, 100.0, -1.0)
            .is_err());
    }

    #[test]
    fn test_r14_m8_zero_nan_tick_and_lot_size_fails_closed() {
        let risk = RiskEngine::default();
        let ledger = risk.evaluate_ledger(10_000.0, &[]);

        for bad_tick in [0.0, -0.01, f64::NAN, f64::INFINITY] {
            let mut asset = sample_sol_asset();
            asset.tick_size = bad_tick;
            let plan = risk.size_working_order_from_weights(
                &asset,
                0.10,
                0.0,
                0.10,
                0.0,
                0.0,
                &ledger,
                Some(3.0),
            );
            assert!(!plan.approved);
            assert_eq!(
                plan.rejection_reason.as_deref(),
                Some("INVALID_TICK_OR_LOT_SIZE")
            );
        }

        for bad_lot in [0.0, -0.01, f64::NAN, f64::INFINITY] {
            let mut asset = sample_sol_asset();
            asset.lot_step_size = bad_lot;
            let plan = risk.size_working_order_from_weights(
                &asset,
                0.10,
                0.0,
                0.10,
                0.0,
                0.0,
                &ledger,
                Some(3.0),
            );
            assert!(!plan.approved);
            assert_eq!(
                plan.rejection_reason.as_deref(),
                Some("INVALID_TICK_OR_LOT_SIZE")
            );
        }
    }

    #[test]
    fn test_r14_m12_true_negative_equity_and_ruin_halt_gate() {
        let risk = RiskEngine::default();
        let sol = sample_sol_asset();

        // Below $50 ruin halt floor -> rejected with RUIN_HALT_EQUITY_BELOW_FLOOR
        let low_ledger = risk.evaluate_ledger(40.0, &[]);
        assert_eq!(low_ledger.total_equity_usdc, 40.0);
        assert!(low_ledger.is_ruin_halted(risk.limits.min_equity_halt_usdc));
        let low_plan = risk.size_working_order_from_weights(
            &sol,
            0.10,
            0.0,
            0.10,
            0.0,
            0.0,
            &low_ledger,
            Some(3.0),
        );
        assert!(!low_plan.approved);
        assert_eq!(
            low_plan.rejection_reason.as_deref(),
            Some("RUIN_HALT_EQUITY_BELOW_FLOOR")
        );

        // Negative equity -> tracked truthfully without $1.0 floor and rejected
        let neg_ledger = risk.evaluate_ledger(-250.0, &[]);
        assert_eq!(neg_ledger.total_equity_usdc, -250.0);
        assert!(neg_ledger.is_insolvent);
        let neg_plan = risk.size_working_order_from_weights(
            &sol,
            0.10,
            0.0,
            0.10,
            0.0,
            0.0,
            &neg_ledger,
            Some(3.0),
        );
        assert!(!neg_plan.approved);
        assert_eq!(
            neg_plan.rejection_reason.as_deref(),
            Some("RUIN_HALT_EQUITY_BELOW_FLOOR")
        );
    }

    const BASE_TS: i64 = 1_700_000_000_000;
    const STEP_1H: i64 = 3_600_000;

    fn mk_cov_bar(asset_id: i64, ts_ms: i64, close: f64) -> OhlcvBar {
        OhlcvBar {
            id: 0,
            asset_id,
            timeframe: "1h".to_string(),
            timestamp_ms: ts_ms,
            open: close,
            high: close,
            low: close,
            close,
            volume: 1_000.0,
            funding_rate: 0.0,
            created_at_ms: ts_ms,
            updated_at_ms: ts_ms,
        }
    }

    fn pseudo_returns(n: usize, seed: u64) -> Vec<f64> {
        let mut state = seed;
        (0..n)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                let u = ((state >> 33) as f64) / ((1u64 << 31) as f64);
                (u - 0.5) * 0.02
            })
            .collect()
    }

    fn bars_from_returns(asset_id: i64, start_ts: i64, rets: &[f64]) -> Vec<OhlcvBar> {
        let mut px = 100.0_f64;
        let mut out = Vec::with_capacity(rets.len() + 1);
        out.push(mk_cov_bar(asset_id, start_ts, px));
        for (k, r) in rets.iter().enumerate() {
            px *= r.exp();
            out.push(mk_cov_bar(
                asset_id,
                start_ts + (k as i64 + 1) * STEP_1H,
                px,
            ));
        }
        out
    }

    fn sample_ann_var(rets: &[f64], periods_per_year: f64) -> f64 {
        let m = rets.len() as f64;
        let mean = rets.iter().sum::<f64>() / m;
        rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (m - 1.0) * periods_per_year
    }

    fn corr_of(cov: &[Vec<f64>], i: usize, j: usize) -> f64 {
        cov[i][j] / (cov[i][i] * cov[j][j]).sqrt()
    }

    #[test]
    fn test_compute_covariance_matrix_30d_alignment_annualisation_and_shrinkage() {
        // 800 hourly returns (~33 days): only the trailing 30 days (720 returns) must be used
        let rets_a = pseudo_returns(800, 42);
        let rets_c: Vec<f64> = rets_a.iter().map(|r| -r).collect();
        let bars_a = bars_from_returns(1, BASE_TS, &rets_a);
        let bars_b = bars_from_returns(2, BASE_TS, &rets_a);
        let bars_c = bars_from_returns(3, BASE_TS, &rets_c);
        // D: only the last 10 bars of A (9 overlapping returns < 30 -> heavier shrinkage)
        let bars_d: Vec<OhlcvBar> = bars_a[791..]
            .iter()
            .map(|b| mk_cov_bar(4, b.timestamp_ms, b.close))
            .collect();
        // F: flat (zero variance)
        let bars_f: Vec<OhlcvBar> = (0..=800)
            .map(|k| mk_cov_bar(6, BASE_TS + k * STEP_1H, 50.0))
            .collect();
        // G: A with NaN / non-positive closes sprinkled in
        let mut bars_g: Vec<OhlcvBar> = bars_a
            .iter()
            .map(|b| mk_cov_bar(7, b.timestamp_ms, b.close))
            .collect();
        bars_g[400].close = f64::NAN;
        bars_g[401].close = f64::INFINITY;
        bars_g[500].close = -1.0;
        bars_g[600].close = 0.0;

        let mut by_asset: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        by_asset.insert(1, bars_a.clone());
        by_asset.insert(2, bars_b);
        by_asset.insert(3, bars_c);
        by_asset.insert(4, bars_d);
        by_asset.insert(6, bars_f);
        by_asset.insert(7, bars_g);
        // Asset 5 has no bars at all

        let ids = [1, 2, 3, 4, 5, 6, 7];
        let cov = compute_covariance_matrix_30d(&by_asset, &ids, 0.50);
        assert_eq!(cov.len(), ids.len());
        for (i, row) in cov.iter().enumerate() {
            assert_eq!(row.len(), ids.len());
            for (j, v) in row.iter().enumerate() {
                assert!(v.is_finite(), "cov[{i}][{j}] = {v}");
                assert!((v - cov[j][i]).abs() < 1e-15, "asymmetric at ({i},{j})");
            }
            assert!(cov[i][i] >= 0.0);
        }

        // Annualised variance from trailing 720 hourly returns (8760 periods / year)
        let expected_var_a = sample_ann_var(&rets_a[80..], 8_760.0);
        assert!(
            (cov[0][0] - expected_var_a).abs() < 1e-9 * expected_var_a.max(1.0),
            "var_a={} expected={expected_var_a}",
            cov[0][0]
        );
        let full_window_var = sample_ann_var(&rets_a, 8_760.0);
        assert!((full_window_var - expected_var_a).abs() > 1e-12);
        assert!((cov[1][1] - cov[0][0]).abs() < 1e-12);
        assert!((cov[2][2] - cov[0][0]).abs() < 1e-9);

        // Ledoit-Wolf 0.20 baseline toward constant correlation 0.50
        assert!(
            (corr_of(&cov, 0, 1) - 0.90).abs() < 1e-9,
            "{}",
            corr_of(&cov, 0, 1)
        );
        assert!(
            (corr_of(&cov, 0, 2) + 0.70).abs() < 1e-9,
            "{}",
            corr_of(&cov, 0, 2)
        );
        assert!((corr_of(&cov, 1, 2) + 0.70).abs() < 1e-9);

        // Short 9-bar overlap: shrinkage = 0.20 + 0.80 * (1 - 9/30) = 0.76 -> corr = 0.24 + 0.76 * 0.5
        let expected_var_d = sample_ann_var(&rets_a[791..], 8_760.0);
        assert!((cov[3][3] - expected_var_d).abs() < 1e-9 * expected_var_d.max(1.0));
        assert!(
            (corr_of(&cov, 0, 3) - 0.62).abs() < 1e-9,
            "{}",
            corr_of(&cov, 0, 3)
        );

        // Missing asset: fallback 65% vol and pure constant-correlation covariance
        assert!((cov[4][4] - 0.65 * 0.65).abs() < 1e-12);
        assert!((corr_of(&cov, 0, 4) - 0.50).abs() < 1e-9);

        // Flat series: zero variance and zero covariance (never NaN)
        assert_eq!(cov[5][5], 0.0);
        assert_eq!(cov[0][5], 0.0);

        // Dirty series: finite and positive variance after filtering invalid closes
        assert!(cov[6][6] > 0.0);
        assert!(corr_of(&cov, 0, 6) > 0.5);

        // Portfolio sigma on the empirical matrix is finite and non-negative
        let risk = RiskEngine::default();
        let sigma = risk.compute_portfolio_sigma(
            10_000.0,
            &[2_000.0, -1_000.0, 500.0, 300.0, -400.0, 100.0, 0.0],
            &cov,
        );
        assert!(sigma.is_finite() && sigma >= 0.0);
    }

    #[test]
    fn test_compute_covariance_matrix_30d_misaligned_untimed_and_degenerate_inputs() {
        // Empty asset list
        let empty: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        assert!(compute_covariance_matrix_30d(&empty, &[], 0.6).is_empty());

        // Unknown assets only: fallback vol with NaN fallback_corr -> 0.60 default correlation
        let unknown = compute_covariance_matrix_30d(&empty, &[11, 12], f64::NAN);
        assert_eq!(unknown.len(), 2);
        assert!((unknown[0][0] - 0.4225).abs() < 1e-12);
        assert!((corr_of(&unknown, 0, 1) - 0.60).abs() < 1e-9);

        // Out-of-range fallback_corr is clamped into [-1/(n-1), 1]
        let clamped = compute_covariance_matrix_30d(&empty, &[11, 12], 5.0);
        assert!((corr_of(&clamped, 0, 1) - 1.0).abs() < 1e-9);
        let clamped_neg = compute_covariance_matrix_30d(&empty, &[11, 12, 13], -0.9);
        assert!((corr_of(&clamped_neg, 0, 1) + 0.5).abs() < 1e-5);

        // Misaligned timestamps (30-minute offset): zero overlap -> fully shrunk to fallback
        let rets = pseudo_returns(200, 7);
        let mut misaligned: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        misaligned.insert(1, bars_from_returns(1, BASE_TS, &rets));
        misaligned.insert(2, bars_from_returns(2, BASE_TS + 1_800_000, &rets));
        let mis = compute_covariance_matrix_30d(&misaligned, &[1, 2], 0.35);
        assert!(mis[0][0] > 0.0 && mis[1][1] > 0.0);
        assert!((corr_of(&mis, 0, 1) - 0.35).abs() < 1e-9);

        // Untimed bars (timestamp_ms = 0) fall back to sequence alignment + timeframe label
        let rets_u = pseudo_returns(800, 99);
        let untimed = |asset_id: i64, sign: f64| -> Vec<OhlcvBar> {
            let mut bars = bars_from_returns(asset_id, BASE_TS, &rets_u);
            let mut px = 100.0_f64;
            for (k, b) in bars.iter_mut().enumerate() {
                if k > 0 {
                    px *= (sign * rets_u[k - 1]).exp();
                }
                b.timestamp_ms = 0;
                b.close = px;
            }
            bars
        };
        let mut seq: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        seq.insert(1, untimed(1, 1.0));
        seq.insert(2, untimed(2, 1.0));
        seq.insert(3, untimed(3, -1.0));
        let seq_cov = compute_covariance_matrix_30d(&seq, &[1, 2, 3], 0.50);
        let expected_var = sample_ann_var(&rets_u[80..], 8_760.0);
        assert!((seq_cov[0][0] - expected_var).abs() < 1e-9 * expected_var.max(1.0));
        assert!((corr_of(&seq_cov, 0, 1) - 0.90).abs() < 1e-9);
        assert!((corr_of(&seq_cov, 0, 2) + 0.70).abs() < 1e-9);

        // Single bar / single return series -> fallback variance, finite everywhere
        let mut tiny: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        tiny.insert(1, vec![mk_cov_bar(1, BASE_TS, 100.0)]);
        tiny.insert(
            2,
            vec![
                mk_cov_bar(2, BASE_TS, 100.0),
                mk_cov_bar(2, BASE_TS + STEP_1H, 101.0),
            ],
        );
        let tiny_cov = compute_covariance_matrix_30d(&tiny, &[1, 2], 0.5);
        assert!((tiny_cov[0][0] - 0.4225).abs() < 1e-12);
        assert!((tiny_cov[1][1] - 0.4225).abs() < 1e-12);
        assert!(tiny_cov.iter().flatten().all(|v| v.is_finite()));

        // Slice-backed inputs (AsRef<[OhlcvBar]>) are supported
        let owned = bars_from_returns(1, BASE_TS, &rets);
        let mut by_slice: HashMap<i64, &[OhlcvBar]> = HashMap::new();
        by_slice.insert(1, owned.as_slice());
        let slice_cov = compute_covariance_matrix_30d(&by_slice, &[1], 0.5);
        assert_eq!(slice_cov.len(), 1);
        assert!(
            (slice_cov[0][0] - sample_ann_var(&rets, 8_760.0)).abs()
                < 1e-9 * slice_cov[0][0].max(1.0)
        );
    }

    #[test]
    fn test_compute_covariance_matrix_30d_ignores_corrupt_price_discontinuities() {
        // 1. 48 bars at 185.0 + 1 jump bar at 66120.0 -> outlier transition filtered (ann_var == 0.0),
        // while companion series (48 bars at 185.0 + 1 bar at 189.70) keeps its real positive variance.
        let mut btc_bars: Vec<OhlcvBar> = (1..=48_i64)
            .rev()
            .map(|i| mk_cov_bar(1, BASE_TS - i * STEP_1H, 185.0))
            .collect();
        btc_bars.push(mk_cov_bar(1, BASE_TS, 66_120.0));

        let mut sol_bars: Vec<OhlcvBar> = (1..=48_i64)
            .rev()
            .map(|i| mk_cov_bar(2, BASE_TS - i * STEP_1H, 185.0))
            .collect();
        sol_bars.push(mk_cov_bar(2, BASE_TS, 189.70));

        let mut pair_map: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        pair_map.insert(1, btc_bars);
        pair_map.insert(2, sol_bars);
        let pair_cov = compute_covariance_matrix_30d(&pair_map, &[1, 2], 0.60);
        assert_eq!(pair_cov[0][0], 0.0);
        assert!(pair_cov[1][1] > 0.0 && pair_cov[1][1] < 1.0);

        // 2. Legitimate severe single-bar moves (-50% and +100%, |r| = 0.693 <= 1.10) stay unmodified.
        let mut severe_rets = pseudo_returns(720, 77);
        severe_rets[100] = (0.5_f64).ln();
        severe_rets[200] = (2.0_f64).ln();
        let severe_bars = bars_from_returns(3, BASE_TS, &severe_rets);
        let mut severe_map: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        severe_map.insert(3, severe_bars);
        let severe_cov = compute_covariance_matrix_30d(&severe_map, &[3], 0.60);
        let expected_severe_var = sample_ann_var(&severe_rets, 8_760.0);
        assert!(expected_severe_var < 25.0);
        assert!(
            (severe_cov[0][0] - expected_severe_var).abs() < 1e-9 * expected_severe_var.max(1.0),
            "severe_cov={} expected={expected_severe_var}",
            severe_cov[0][0]
        );

        // 3. Corrupt mid-series spike (100.0 -> 10000.0 -> 100.0) excludes both jump & recovery legs.
        let clean_rets = pseudo_returns(60, 123);
        let mut spike_bars = bars_from_returns(4, BASE_TS, &clean_rets);
        spike_bars[30].close *= 100.0;
        let expected_filtered_rets: Vec<f64> = clean_rets
            .iter()
            .enumerate()
            .filter(|&(idx, _)| idx != 29 && idx != 30)
            .map(|(_, &r)| r)
            .collect();
        let expected_spike_var = sample_ann_var(&expected_filtered_rets, 8_760.0);
        let mut spike_map: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        spike_map.insert(4, spike_bars);
        let spike_cov = compute_covariance_matrix_30d(&spike_map, &[4], 0.60);
        assert!(
            (spike_cov[0][0] - expected_spike_var).abs() < 1e-9 * expected_spike_var.max(1.0),
            "spike_cov={} expected={expected_spike_var}",
            spike_cov[0][0]
        );

        // Untimed fallback path also excludes 100.0 -> 10000.0 -> 100.0
        let mut untimed_spike: Vec<OhlcvBar> = (0..20).map(|_| mk_cov_bar(44, 0, 100.0)).collect();
        untimed_spike[10].close = 10_000.0;
        let mut untimed_map: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        untimed_map.insert(44, untimed_spike);
        let untimed_cov = compute_covariance_matrix_30d(&untimed_map, &[44], 0.60);
        assert_eq!(untimed_cov[0][0], 0.0);

        // 4. 2-bar series containing only a corrupt discontinuity (100.0 -> 10000.0) falls back cleanly.
        let two_bars = vec![
            mk_cov_bar(5, BASE_TS, 100.0),
            mk_cov_bar(5, BASE_TS + STEP_1H, 10_000.0),
        ];
        let mut two_map: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        two_map.insert(5, two_bars);
        let two_cov = compute_covariance_matrix_30d(&two_map, &[5], 0.60);
        assert!((two_cov[0][0] - 0.65 * 0.65).abs() < 1e-12);
    }

    #[test]
    fn test_compute_portfolio_sigma_check_and_covariance_scale_factor() {
        let mut risk = RiskEngine::default();
        assert!((risk.limits.max_portfolio_sigma_pct - 0.55).abs() < 1e-12);
        risk.limits.max_portfolio_sigma_pct = 0.10;
        // vol 20% / 30%, corr 0.20
        let cov = vec![vec![0.04, 0.012], vec![0.012, 0.09]];

        // w = [0.5, -0.25]: w'Sw = 0.01 + 0.005625 - 0.003 = 0.012625
        let sigma = risk.compute_portfolio_sigma(10_000.0, &[5_000.0, -2_500.0], &cov);
        assert!((sigma - 0.012625_f64.sqrt()).abs() < 1e-12, "sigma={sigma}");
        let breach = risk.check_portfolio_covariance_sigma(10_000.0, &[5_000.0, -2_500.0], &cov);
        assert!(breach
            .unwrap_err()
            .to_string()
            .contains("PORTFOLIO_COVARIANCE_SIGMA_EXCEEDED"));
        let scale = risk.covariance_scale_factor(sigma);
        assert!((scale - 0.10 / 0.012625_f64.sqrt()).abs() < 1e-12);
        // Scaling exposures by the factor lands exactly on the sigma ceiling
        let scaled =
            risk.compute_portfolio_sigma(10_000.0, &[5_000.0 * scale, -2_500.0 * scale], &cov);
        assert!((scaled - 0.10).abs() < 1e-12);
        assert!(risk
            .check_portfolio_covariance_sigma(10_000.0, &[5_000.0 * scale, -2_500.0 * scale], &cov)
            .is_ok());

        // Same-sign exposures add correlated risk: w = [0.5, 0.25] -> 0.01 + 0.005625 + 0.003
        let same_side = risk.compute_portfolio_sigma(10_000.0, &[5_000.0, 2_500.0], &cov);
        assert!((same_side - 0.018625_f64.sqrt()).abs() < 1e-12);
        assert!(same_side > sigma);

        // Within the ceiling: w = [0.25, 0] -> sigma = 0.05
        let ok = risk
            .check_portfolio_covariance_sigma(10_000.0, &[2_500.0, 0.0], &cov)
            .unwrap();
        assert!((ok - 0.05).abs() < 1e-12);
        assert_eq!(risk.covariance_scale_factor(ok), 1.0);

        // Flat book
        assert_eq!(
            risk.check_portfolio_covariance_sigma(10_000.0, &[0.0, 0.0], &cov)
                .unwrap(),
            0.0
        );
        assert_eq!(risk.covariance_scale_factor(0.0), 1.0);

        // Scale factor clamping and non-finite handling
        assert!((risk.covariance_scale_factor(0.20) - 0.5).abs() < 1e-12);
        assert_eq!(risk.covariance_scale_factor(0.05), 1.0);
        assert_eq!(risk.covariance_scale_factor(f64::NAN), 0.0);
        assert_eq!(risk.covariance_scale_factor(f64::INFINITY), 0.0);

        // Custom ceiling from config
        let mut cfg = ConfigMap::new();
        cfg.insert("max_portfolio_sigma_pct", "0.20");
        let loose = RiskEngine::from_config_map(&cfg);
        assert!(loose
            .check_portfolio_covariance_sigma(10_000.0, &[5_000.0, -2_500.0], &cov)
            .is_ok());

        // Degenerate inputs: compute returns 0.0, check returns Err
        assert_eq!(risk.compute_portfolio_sigma(0.0, &[5_000.0], &cov), 0.0);
        assert_eq!(
            risk.compute_portfolio_sigma(f64::NAN, &[5_000.0], &cov),
            0.0
        );
        assert_eq!(risk.compute_portfolio_sigma(10_000.0, &[], &cov), 0.0);
        assert_eq!(risk.compute_portfolio_sigma(10_000.0, &[5_000.0], &[]), 0.0);
        assert!(risk
            .compute_portfolio_sigma(10_000.0, &[5_000.0, f64::NAN], &cov)
            .is_finite());
        assert!(risk
            .check_portfolio_covariance_sigma(0.0, &[1_000.0, 0.0], &cov)
            .is_err());
        assert!(risk
            .check_portfolio_covariance_sigma(10_000.0, &[1_000.0], &cov)
            .is_err());
        assert!(risk
            .check_portfolio_covariance_sigma(10_000.0, &[f64::NAN, 0.0], &cov)
            .is_err());
        assert!(risk
            .check_portfolio_covariance_sigma(
                10_000.0,
                &[1_000.0, 0.0],
                &[vec![0.04, f64::NAN], vec![0.012, 0.09]]
            )
            .is_err());
        assert!(risk
            .check_portfolio_covariance_sigma(10_000.0, &[1_000.0, 0.0], &[vec![0.04], vec![0.09]])
            .is_err());
    }

    #[test]
    fn test_graduated_drawdown_tier_properties() {
        let tiers = [
            (DrawdownTier::Normal, 1.0, false, false, "NORMAL"),
            (
                DrawdownTier::Tier1HalfGross,
                0.50,
                false,
                false,
                "TIER1_HALF_GROSS",
            ),
            (
                DrawdownTier::Tier2QuarterGrossFreezeWeakest,
                0.25,
                true,
                false,
                "TIER2_QUARTER_GROSS_FREEZE_WEAKEST",
            ),
            (DrawdownTier::Tier3Halted, 0.0, true, true, "TIER3_HALTED"),
        ];
        for (tier, mult, freeze, halt, label) in tiers {
            assert_eq!(tier.gross_multiplier(), mult);
            assert_eq!(tier.freeze_weakest_sleeve(), freeze);
            assert_eq!(tier.halts_new_entries(), halt);
            assert_eq!(tier.as_str(), label);
            let json = serde_json::to_string(&tier).unwrap();
            let back: DrawdownTier = serde_json::from_str(&json).unwrap();
            assert_eq!(back, tier);
        }
        assert_eq!(DrawdownTier::default(), DrawdownTier::Normal);
    }

    #[test]
    fn test_evaluate_graduated_drawdown_ratchet_watermark_and_reset() {
        let (t1, t2, t3) = (0.05, 0.10, 0.15);
        let eval = |eq: f64, wm: f64, prev: DrawdownTier| {
            evaluate_graduated_drawdown(eq, wm, prev, t1, t2, t3)
        };

        // At the watermark -> Normal; new high advances the watermark
        assert_eq!(
            eval(1_000.0, 1_000.0, DrawdownTier::Normal),
            (DrawdownTier::Normal, 1_000.0)
        );
        assert_eq!(
            eval(1_100.0, 1_000.0, DrawdownTier::Normal),
            (DrawdownTier::Normal, 1_100.0)
        );

        // Exact boundaries from a 1,000 watermark: -5% / -10% / -15%
        assert_eq!(
            eval(951.0, 1_000.0, DrawdownTier::Normal).0,
            DrawdownTier::Normal
        );
        assert_eq!(
            eval(950.0, 1_000.0, DrawdownTier::Normal).0,
            DrawdownTier::Tier1HalfGross
        );
        assert_eq!(
            eval(900.0, 1_000.0, DrawdownTier::Normal).0,
            DrawdownTier::Tier2QuarterGrossFreezeWeakest
        );
        assert_eq!(
            eval(850.0, 1_000.0, DrawdownTier::Normal).0,
            DrawdownTier::Tier3Halted
        );

        // Full path from a 1,100 watermark
        let mut wm = 1_100.0;
        let mut tier = DrawdownTier::Normal;
        let path = [
            (1_040.0, DrawdownTier::Tier1HalfGross), // -5.45%
            (1_060.0, DrawdownTier::Tier1HalfGross), // -3.6%: ratchet holds
            (985.0, DrawdownTier::Tier2QuarterGrossFreezeWeakest), // -10.45%
            (1_080.0, DrawdownTier::Tier2QuarterGrossFreezeWeakest), // -1.8%: still holds
            (930.0, DrawdownTier::Tier3Halted),      // -15.45%
            (1_050.0, DrawdownTier::Tier3Halted),    // below watermark: no reset
            (1_099.99, DrawdownTier::Tier3Halted),   // just below watermark
            (1_100.0, DrawdownTier::Normal),         // reclaimed watermark: reset
            (1_150.0, DrawdownTier::Normal),         // new high
            (1_090.0, DrawdownTier::Tier1HalfGross), // -5.2% from the new 1,150 high
        ];
        for (eq, expected) in path {
            let (next, next_wm) = eval(eq, wm, tier);
            assert_eq!(next, expected, "equity={eq}, wm={wm}, prev={tier:?}");
            assert!(next_wm >= wm, "watermark must never decrease");
            tier = next;
            wm = next_wm;
        }
        assert!((wm - 1_150.0).abs() < 1e-9);

        // Non-finite equity keeps state; missing watermark bootstraps from equity
        assert_eq!(
            eval(f64::NAN, 1_000.0, DrawdownTier::Tier1HalfGross),
            (DrawdownTier::Tier1HalfGross, 1_000.0)
        );
        assert_eq!(
            eval(500.0, 0.0, DrawdownTier::Tier2QuarterGrossFreezeWeakest),
            (DrawdownTier::Normal, 500.0)
        );
        assert_eq!(
            eval(500.0, f64::NAN, DrawdownTier::Normal),
            (DrawdownTier::Normal, 500.0)
        );
        assert_eq!(
            eval(-10.0, 0.0, DrawdownTier::Normal),
            (DrawdownTier::Tier3Halted, 0.0)
        );
        assert_eq!(
            eval(-10.0, 1_000.0, DrawdownTier::Normal).0,
            DrawdownTier::Tier3Halted
        );

        // Invalid tier thresholds fall back to 5% / 10% / 15% and are kept monotonic
        assert_eq!(
            evaluate_graduated_drawdown(940.0, 1_000.0, DrawdownTier::Normal, f64::NAN, 0.0, -1.0)
                .0,
            DrawdownTier::Tier1HalfGross
        );
        assert_eq!(
            evaluate_graduated_drawdown(880.0, 1_000.0, DrawdownTier::Normal, 0.20, 0.10, 0.05).0,
            DrawdownTier::Normal
        );

        // Configured tiers from RiskLimitsConfig
        let limits = RiskLimitsConfig::default();
        let (cfg_tier, _) = evaluate_graduated_drawdown(
            960.0,
            1_000.0,
            DrawdownTier::Normal,
            limits.drawdown_tier1_pct,
            limits.drawdown_tier2_pct,
            0.15,
        );
        assert_eq!(cfg_tier, DrawdownTier::Normal);
    }

    #[test]
    fn test_confirm_order_fill_to_open_credits_negative_maker_rebate_cash() {
        let mut cfg = ConfigMap::new();
        cfg.insert("fee_tier", "platinum");
        cfg.insert("backtest_maker_volume_share_pct", "3.0");
        let risk = RiskEngine::from_config_map(&cfg);
        assert!((risk.limits.effective_maker_fee_bps() - (-0.3)).abs() < 1e-12);

        let ledger = CapitalLedgerState {
            total_equity_usdc: 10_000.0,
            available_cash_usdc: 5_000.0,
            reserved_order_cash_usdc: 5_000.0,
            committed_notional_usdc: 0.0,
            ..CapitalLedgerState::default()
        };

        // Maker fill of $10,000 notional at -0.3 bps rebate -> fees_paid_usdc = -$0.30,
        // releasing $5,000 reserved margin and committing $10,000 notional (at 1.00x leverage),
        // leaving $5,000 + $5,000 - $10,000 - (-$0.30) = $0.30 available cash.
        let maker_commit = risk.confirm_order_fill_to_open(
            OrderSide::Long,
            100.0,
            100.0,
            5_000.0,
            true,
            0.01,
            Some(2.0),
            &ledger,
        );
        assert!((maker_commit.fees_paid_usdc - (-0.3)).abs() < 1e-9);
        assert!((maker_commit.available_cash_after_usdc - 0.3).abs() < 1e-9);

        // Taker fill still charges Platinum taker fee (2.8 bps = $2.80 on $10,000)
        let taker_ledger = CapitalLedgerState {
            total_equity_usdc: 20_000.0,
            available_cash_usdc: 15_000.0,
            reserved_order_cash_usdc: 5_000.0,
            ..CapitalLedgerState::default()
        };
        let taker_commit = risk.confirm_order_fill_to_open(
            OrderSide::Long,
            100.0,
            100.0,
            5_000.0,
            false,
            0.01,
            Some(2.0),
            &taker_ledger,
        );
        assert!((taker_commit.fees_paid_usdc - 2.8).abs() < 1e-9);
        assert!((taker_commit.available_cash_after_usdc - 9_997.2).abs() < 1e-9);
    }

    #[test]
    fn test_carry_pair_sizing_uses_pair_sl_without_emergency_sl_clipping() {
        // Extreme tier: target_leverage_multiplier=1.85, max_single_asset_weight=0.25, risk_per_trade=0.010
        // With wide 12% emergency SL and 3.0% pair SL:
        // - Old logic clipped risk_parity_notional to $10k * 0.01 / 0.12 = $833.33 (< $1,387.50).
        // - Fixed logic sizes risk_parity_notional using min(0.12, 0.030) = 0.030 -> $3,333.33,
        //   so the 13.875% carry leg target ($1,387.50) passes unclipped!
        let mut cfg = ConfigMap::new();
        cfg.insert("risk_tier", "extreme");
        cfg.insert("carry_pair_sl_pct", "0.030");
        cfg.insert("carry_leg_emergency_sl_pct", "0.120");
        let base_limits = RiskLimitsConfig::from_config_map(&cfg);
        let carry_risk = RiskEngine::new(base_limits.for_carry_pair());
        assert!(carry_risk.limits.is_carry_pair_mode);

        let mut asset = sample_sol_asset();
        asset.mark_price = 100.0;
        asset.mid_price = 100.0;
        asset.oracle_price = 100.0;
        asset.tick_size = 0.01;
        asset.lot_step_size = 0.01;
        let ledger = carry_risk.evaluate_ledger(10_000.0, &[]);

        let plan = carry_risk.size_working_order_from_weights(
            &asset,
            0.13875,
            0.0,
            0.0,
            0.0,
            0.0,
            &ledger,
            Some(8.0),
        );
        assert!(plan.approved, "rejection={:?}", plan.rejection_reason);
        assert!(
            (plan.target_notional_usdc - 1_387.50).abs() < 1.5,
            "expected unclipped $1,387.50 carry leg notional, got {}",
            plan.target_notional_usdc
        );
        // Exchange-native catastrophe SL still sits at 12.0% fixed-fractional, TP is 0.0
        assert!((plan.protective_stop_px - 88.00).abs() < 1e-9);
        assert!((plan.stop_distance_pct - 12.0).abs() < 1e-9);
        assert_eq!(plan.take_profit_px, 0.0);
        assert_eq!(plan.tp_distance_pct, 0.0);

        // When carry_pair_sl_pct == 0.0 (pair stop disabled), sizing cleanly uses emergency SL
        let mut disabled_pair_cfg = cfg;
        disabled_pair_cfg.insert("carry_pair_sl_pct", "0.0");
        let disabled_pair_risk =
            RiskEngine::new(RiskLimitsConfig::from_config_map(&disabled_pair_cfg).for_carry_pair());
        let clipped_plan = disabled_pair_risk.size_working_order_from_weights(
            &asset,
            0.13875,
            0.0,
            0.0,
            0.0,
            0.0,
            &ledger,
            Some(8.0),
        );
        assert!(clipped_plan.approved);
        assert!(
            (clipped_plan.target_notional_usdc - 833.0).abs() < 1.5,
            "expected $833 risk-parity cap at 12% SL when pair SL disabled, got {}",
            clipped_plan.target_notional_usdc
        );
        assert_eq!(clipped_plan.take_profit_px, 0.0);

        // confirm_order_fill_to_open preserves 6% default emergency SL (ignoring ATR) and TP == 0.0
        let default_carry = RiskEngine::new(RiskLimitsConfig::default().for_carry_pair());
        let commit = default_carry.confirm_order_fill_to_open(
            OrderSide::Short,
            100.0,
            10.0,
            1_000.0,
            false,
            0.01,
            Some(0.5),
            &ledger,
        );
        assert!((commit.protective_stop_px - 106.00).abs() < 1e-9);
        assert_eq!(commit.take_profit_px, 0.0);
    }
}
