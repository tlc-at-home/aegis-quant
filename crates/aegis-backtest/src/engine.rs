//! Aegis Quant v2.0 Multi-Sleeve Walk-Forward Backtest Orchestrator (`aegis-backtest`).

use crate::config::{
    BacktestConfig, BacktestReport, BetaModeComparisonReport, CapacityCurvePoint,
    CarryComparisonReport, CostStressSuiteReport, SensitivityGridCell, SensitivityGridReport,
    WalkForwardFoldReport, WalkForwardReport, CAPACITY_CURVE_EQUITIES_USDC,
    SENSITIVITY_RISK_PER_TRADE_PCT, SENSITIVITY_STAGNATION_HOURS,
};
use crate::dataset::{
    collect_timeline_timestamps, count_timeline_bars_before,
    generate_canonical_dataset as build_canonical_dataset, slice_dataset_window, HistoricalDataset,
};
use crate::metrics::compute_backtest_report;
use crate::settlement::{
    build_active_cooldown_views, close_stale_unhedged_carry_legs,
    execute_rebalance_actions_with_duration, fill_working_orders_with_config,
    finalize_open_attribution, process_intrabar_stops_and_funding, record_bar_snapshot,
    SimulationState,
};
use aegis_core::indicators::timeframe_to_ms;
use aegis_core::{
    round_dp, AegisError, ConfigMap, ExchangeAsset, ExecutionMode, OhlcvBar, OrderSide,
    PositionRecord, PositionStatus, Result,
};
use aegis_risk::RiskEngine;
use aegis_signals::{
    compute_portfolio_ewma_vol, BetaNeutralizationMode, HeldPositionContext, PortfolioCycleContext,
    SignalEngine,
};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};

/// High-fidelity, zero-lookahead walk-forward simulation engine unifying S1/S2/S3, RiskEngine, and live-gate parity.
#[derive(Debug, Clone)]
pub struct BacktestEngine {
    pub config: BacktestConfig,
}

impl BacktestEngine {
    pub fn new(config: BacktestConfig) -> Self {
        Self { config }
    }

    pub fn from_config_map(cfg: &ConfigMap, days: usize) -> Self {
        Self::new(BacktestConfig::from_config_map(cfg, days))
    }

    /// Generates a deterministic multi-asset Hyperliquid perpetual dataset for synthetic walk-forward runs.
    pub fn generate_canonical_dataset(
        days: usize,
        warmup_bars: usize,
    ) -> (Vec<ExchangeAsset>, HashMap<i64, Vec<OhlcvBar>>) {
        build_canonical_dataset(days, warmup_bars)
    }

    /// Runs a walk-forward simulation on the canonical Hyperliquid dataset.
    pub fn run_default_simulation(&self) -> Result<BacktestReport> {
        let (assets, bars_by_asset) =
            Self::generate_canonical_dataset(self.config.days, self.config.warmup_bars);
        self.run_walk_forward(&assets, &bars_by_asset)
    }

    /// Runs a walk-forward simulation against a pre-assembled [`HistoricalDataset`] (`--source db`, `mainnet`, or `synthetic`).
    pub fn run_dataset(&self, dataset: &HistoricalDataset) -> Result<BacktestReport> {
        let (report, _) = self.run_dataset_with_microstructure(dataset)?;
        Ok(report)
    }

    fn run_dataset_with_microstructure(
        &self,
        dataset: &HistoricalDataset,
    ) -> Result<(BacktestReport, f64)> {
        let sliced_owned;
        let eff_dataset = if dataset.eval_end_ms.is_some() {
            sliced_owned =
                slice_dataset_window(dataset, dataset.eval_start_ms, dataset.eval_end_ms)?;
            &sliced_owned
        } else {
            dataset
        };

        let mut cloned_opt: Option<Self> = None;
        if eff_dataset.source.eq_ignore_ascii_case("mainnet") {
            let cloned = cloned_opt.get_or_insert_with(|| self.clone());
            cloned.config.allocator.chop_carry_rv.execution_mode = ExecutionMode::Live;
            if cloned.config.raw_config.0.is_empty() {
                cloned.config.raw_config = ConfigMap::from_defaults();
            }
            cloned.config.raw_config.insert("execution_mode", "LIVE");
        }
        let reeval_assets_owned = if eff_dataset.source.eq_ignore_ascii_case("mainnet") {
            let eff_cfg = cloned_opt
                .as_ref()
                .map(|c| &c.config.raw_config)
                .unwrap_or(&self.config.raw_config);
            Some(reevaluate_mainnet_crypto_core_eligibility(
                &eff_dataset.assets,
                eff_cfg,
            ))
        } else {
            None
        };
        let eff_assets = reeval_assets_owned
            .as_deref()
            .unwrap_or(&eff_dataset.assets);
        if let Some(cutoff_ms) = eff_dataset.eval_start_ms {
            let eval_warmup = count_timeline_bars_before(&eff_dataset.bars_by_asset, cutoff_ms);
            if eval_warmup > 0 {
                let cloned = cloned_opt.get_or_insert_with(|| self.clone());
                cloned.config.warmup_bars = eval_warmup;
                return cloned.run_walk_forward_internal(
                    eff_assets,
                    &eff_dataset.bars_by_asset,
                    true,
                );
            }
        }
        cloned_opt
            .as_ref()
            .unwrap_or(self)
            .run_walk_forward_internal(eff_assets, &eff_dataset.bars_by_asset, false)
    }

    /// Runs `folds` rolling out-of-sample walk-forward windows (`train_days` warmup/IS + `test_days` OOS)
    /// over `dataset` without lookahead into future bars.
    pub fn run_walk_forward_folds(
        &self,
        dataset: &HistoricalDataset,
        folds: usize,
        train_days: usize,
        test_days: usize,
    ) -> Result<WalkForwardReport> {
        if !(1..=50).contains(&folds) {
            return Err(AegisError::Validation(format!(
                "Invalid walk_forward_folds '{folds}': must be within 1..=50"
            )));
        }
        if train_days == 0 {
            return Err(AegisError::Validation(
                "Invalid train_days '0': must be >= 1".to_string(),
            ));
        }
        if test_days == 0 {
            return Err(AegisError::Validation(
                "Invalid test_days '0': must be >= 1".to_string(),
            ));
        }

        let timeline = collect_timeline_timestamps(&dataset.bars_by_asset);
        if timeline.len() < 4 {
            return Err(AegisError::Validation(
                "Insufficient timeline bars for walk-forward fold execution".to_string(),
            ));
        }

        let bar_duration_ms = timeframe_to_ms(&dataset.timeframe)
            .or_else(|| {
                timeline
                    .windows(2)
                    .map(|w| w[1].saturating_sub(w[0]))
                    .find(|&dt| dt >= 60_000)
            })
            .unwrap_or(14_400_000)
            .max(60_000);

        let anchor_start_ms = if let Some(start) = dataset.eval_start_ms {
            if count_timeline_bars_before(&dataset.bars_by_asset, start) == 0 {
                let warmup_idx = self
                    .config
                    .warmup_bars
                    .min(timeline.len().saturating_sub(2))
                    .max(1);
                timeline[warmup_idx].max(start)
            } else {
                start
            }
        } else {
            let warmup_idx = self
                .config
                .warmup_bars
                .min(timeline.len().saturating_sub(2))
                .max(1);
            timeline[warmup_idx]
        };

        let last_bar_close = timeline.last().copied().unwrap_or(anchor_start_ms) + bar_duration_ms;
        let available_end_ms = dataset
            .eval_end_ms
            .map(|e| e.min(last_bar_close))
            .unwrap_or(last_bar_close);
        let train_ms = (train_days as i64).saturating_mul(86_400_000);
        let test_ms = (test_days as i64).saturating_mul(86_400_000);
        let required_ms = train_ms.saturating_add((folds as i64).saturating_mul(test_ms));
        let available_span_ms = available_end_ms.saturating_sub(anchor_start_ms);

        if required_ms > available_span_ms {
            let avail_days = (available_span_ms as f64) / 86_400_000.0;
            let req_days = train_days + folds * test_days;
            return Err(AegisError::Validation(format!(
                "Insufficient dataset span for {folds} walk-forward folds ({train_days}d train + {folds}x{test_days}d test = {req_days}d required, only {avail_days:.1}d available after warmup)"
            )));
        }

        let mut fold_reports = Vec::with_capacity(folds);
        let mut comp_factor = 1.0_f64;
        let mut sum_return = 0.0_f64;
        let mut sum_sharpe = 0.0_f64;
        let mut worst_dd = 0.0_f64;
        let mut oos_total_trades = 0usize;
        let mut oos_wins = 0usize;
        let mut oos_gross_profit = 0.0_f64;
        let mut oos_gross_loss = 0.0_f64;
        let mut oos_long_pnl_usdc = 0.0_f64;
        let mut oos_short_pnl_usdc = 0.0_f64;

        for fold_idx in 0..folds {
            let train_start_ms = anchor_start_ms + (fold_idx as i64) * test_ms;
            let train_end_ms = train_start_ms + train_ms;
            let test_start_ms = train_end_ms;
            let test_end_ms = test_start_ms + test_ms;

            let train_ds = slice_dataset_window(dataset, Some(train_start_ms), Some(train_end_ms))?;
            let test_ds = slice_dataset_window(dataset, Some(test_start_ms), Some(test_end_ms))?;

            let train_report = self.run_dataset(&train_ds)?;
            let test_report = self.run_dataset(&test_ds)?;

            comp_factor *= 1.0 + (test_report.total_return_pct / 100.0);
            sum_return += test_report.total_return_pct;
            sum_sharpe += test_report.sharpe_ratio;
            worst_dd = worst_dd.max(test_report.max_drawdown_pct);
            oos_total_trades += test_report.total_trades;
            oos_wins += test_report.winning_trades;
            oos_long_pnl_usdc += test_report.long_pnl_usdc;
            oos_short_pnl_usdc += test_report.short_pnl_usdc;
            for pos in &test_report.closed_positions {
                if pos.realized_pnl_usdc > 0.0 {
                    oos_gross_profit += pos.realized_pnl_usdc;
                } else if pos.realized_pnl_usdc < 0.0 {
                    oos_gross_loss += pos.realized_pnl_usdc.abs();
                }
            }

            fold_reports.push(WalkForwardFoldReport {
                fold_index: fold_idx + 1,
                train_start_ms,
                train_end_ms,
                test_start_ms,
                test_end_ms,
                train_report,
                test_report,
            });
        }

        let n_folds = folds as f64;
        let oos_win_rate_pct = if oos_total_trades > 0 {
            round_dp((oos_wins as f64 / oos_total_trades as f64) * 100.0, 2)
        } else {
            0.0
        };
        let oos_profit_factor = if oos_gross_loss > 1e-6 {
            round_dp(oos_gross_profit / oos_gross_loss, 2)
        } else if oos_gross_profit > 0.0 {
            9.99
        } else {
            1.0
        };

        Ok(WalkForwardReport {
            folds_requested: folds,
            train_days,
            test_days,
            folds: fold_reports,
            oos_compounded_return_pct: round_dp((comp_factor - 1.0) * 100.0, 2),
            oos_mean_return_pct: round_dp(sum_return / n_folds, 2),
            oos_mean_sharpe: round_dp(sum_sharpe / n_folds, 2),
            oos_worst_drawdown_pct: round_dp(worst_dd, 2),
            oos_total_trades,
            oos_win_rate_pct,
            oos_profit_factor,
            oos_long_pnl_usdc: round_dp(oos_long_pnl_usdc, 2),
            oos_short_pnl_usdc: round_dp(oos_short_pnl_usdc, 2),
        })
    }

    /// Executes the canonical 3x3 sensitivity matrix (`stagnation_hours in [12.0, 16.0, 24.0]` x
    /// `risk_per_trade_pct in [0.015, 0.020, 0.025]`) across `dataset`.
    pub fn run_sensitivity_grid(
        &self,
        dataset: &HistoricalDataset,
    ) -> Result<SensitivityGridReport> {
        let mut cells = Vec::with_capacity(
            SENSITIVITY_STAGNATION_HOURS.len() * SENSITIVITY_RISK_PER_TRADE_PCT.len(),
        );
        for &stag_hours in &SENSITIVITY_STAGNATION_HOURS {
            for &risk_pct in &SENSITIVITY_RISK_PER_TRADE_PCT {
                let mut cloned = self.clone();
                cloned.config.risk_limits.stagnation_time_stop_hours = stag_hours;
                cloned.config.risk_limits.risk_per_trade_equity_pct = risk_pct;
                cloned
                    .config
                    .raw_config
                    .insert("stagnation_time_stop_hours", format!("{stag_hours}"));
                cloned
                    .config
                    .raw_config
                    .insert("risk_per_trade_equity_pct", format!("{risk_pct}"));
                let report = cloned.run_dataset(dataset)?;
                cells.push(SensitivityGridCell {
                    stagnation_hours: stag_hours,
                    risk_per_trade_pct: risk_pct,
                    total_return_pct: report.total_return_pct,
                    sharpe_ratio: report.sharpe_ratio,
                    sortino_ratio: report.sortino_ratio,
                    max_drawdown_pct: report.max_drawdown_pct,
                    win_rate_pct: report.win_rate_pct,
                    profit_factor: report.profit_factor,
                    total_trades: report.total_trades,
                    stagnation_stop_count: report.stagnation_stop_count,
                    stop_out_count: report.stop_out_count,
                    long_pnl_usdc: report.long_pnl_usdc,
                    short_pnl_usdc: report.short_pnl_usdc,
                    report,
                });
            }
        }

        Ok(SensitivityGridReport {
            stagnation_hours_axis: SENSITIVITY_STAGNATION_HOURS.to_vec(),
            risk_per_trade_pct_axis: SENSITIVITY_RISK_PER_TRADE_PCT.to_vec(),
            cells,
        })
    }

    /// Executes 1x, 2x, and 3x execution cost-stress passes (scaling maker/taker fees and
    /// depth-based walk-cost slippage) across `dataset` (`v2.2`).
    pub fn run_cost_stress_suite(
        &self,
        dataset: &HistoricalDataset,
    ) -> Result<CostStressSuiteReport> {
        let base_mult =
            if self.config.cost_stress_mult.is_finite() && self.config.cost_stress_mult > 1e-6 {
                self.config.cost_stress_mult
            } else {
                1.0
            };
        let base_maker = self.config.maker_fee_bps / base_mult;
        let base_taker = self.config.taker_fee_bps / base_mult;
        let base_slip = self.config.slippage_bps / base_mult;

        let run_mult = |mult: f64| -> Result<BacktestReport> {
            let mut cloned = self.clone();
            cloned.config.cost_stress_mult = mult;
            cloned.config.maker_fee_bps = base_maker * mult;
            cloned.config.taker_fee_bps = base_taker * mult;
            cloned.config.slippage_bps = base_slip * mult;
            cloned
                .config
                .raw_config
                .insert("backtest_cost_stress_mult", format!("{mult}"));
            cloned.run_dataset(dataset)
        };

        Ok(CostStressSuiteReport {
            base_1x: run_mult(1.0)?,
            stress_2x: run_mult(2.0)?,
            stress_3x: run_mult(3.0)?,
        })
    }

    /// Runs the strategy across a ladder of initial equities to quantify market-impact capacity
    /// degradation (`avg_order_depth_ratio`, return, Sharpe, drawdown) (`v2.2`).
    pub fn run_capacity_curve(
        &self,
        dataset: &HistoricalDataset,
        equities: &[f64],
    ) -> Result<Vec<CapacityCurvePoint>> {
        let ladder: &[f64] = if equities.is_empty() {
            &CAPACITY_CURVE_EQUITIES_USDC
        } else {
            equities
        };
        let mut points = Vec::with_capacity(ladder.len());
        for &eq in ladder {
            if !eq.is_finite() || eq < 100.0 {
                return Err(AegisError::Validation(format!(
                    "Invalid capacity curve initial equity '{eq}': must be finite and >= 100.0 USDC"
                )));
            }
            let mut cloned = self.clone();
            cloned.config.initial_equity_usdc = eq;
            cloned
                .config
                .raw_config
                .insert("initial_paper_equity_usdc", format!("{eq}"));
            let (report, avg_depth_ratio) = cloned.run_dataset_with_microstructure(dataset)?;
            points.push(CapacityCurvePoint {
                initial_equity_usdc: eq,
                avg_order_depth_ratio: round_dp(avg_depth_ratio, 6),
                total_return_pct: report.total_return_pct,
                sharpe_ratio: report.sharpe_ratio,
                net_pnl_usdc: round_dp(report.final_equity_usdc - report.initial_equity_usdc, 2),
                max_drawdown_pct: report.max_drawdown_pct,
            });
        }
        Ok(points)
    }

    /// Runs a head-to-head Sleeve 4 delta-neutral carry sleeve ablation (`with_carry` vs
    /// `without_carry`) on `dataset` (`v2.2`).
    pub fn run_carry_comparison(
        &self,
        dataset: &HistoricalDataset,
    ) -> Result<CarryComparisonReport> {
        let mut with_eng = self.clone();
        with_eng.config.allocator.carry_sleeve.enabled = true;
        if with_eng.config.allocator.carry_sleeve.budget <= 1e-9 {
            with_eng.config.allocator.carry_sleeve.budget = 0.15;
        }
        with_eng
            .config
            .raw_config
            .insert("enable_carry_sleeve", "true");
        with_eng.config.raw_config.insert(
            "s4_carry_budget",
            format!("{}", with_eng.config.allocator.carry_sleeve.budget),
        );
        let with_carry = with_eng.run_dataset(dataset)?;

        let mut without_eng = self.clone();
        without_eng.config.allocator.carry_sleeve.enabled = false;
        without_eng.config.allocator.carry_sleeve.budget = 0.0;
        without_eng
            .config
            .raw_config
            .insert("enable_carry_sleeve", "false");
        without_eng
            .config
            .raw_config
            .insert("s4_carry_budget", "0.0");
        let without_carry = without_eng.run_dataset(dataset)?;

        let carry_delta_sharpe = round_dp(with_carry.sharpe_ratio - without_carry.sharpe_ratio, 2);
        let carry_delta_return_pct = round_dp(
            with_carry.total_return_pct - without_carry.total_return_pct,
            2,
        );
        let carry_delta_max_dd_pct = round_dp(
            with_carry.max_drawdown_pct - without_carry.max_drawdown_pct,
            2,
        );

        Ok(CarryComparisonReport {
            with_carry,
            without_carry,
            carry_delta_sharpe,
            carry_delta_return_pct,
            carry_delta_max_dd_pct,
        })
    }

    /// Runs all 3 switchable portfolio beta neutralization modes (`subspace_projection`,
    /// `btc_hedge_leg`, and `beta_tilt`) head-to-head on `dataset` (`v2.2`).
    pub fn run_beta_mode_comparison(
        &self,
        dataset: &HistoricalDataset,
    ) -> Result<BetaModeComparisonReport> {
        let run_mode = |mode: BetaNeutralizationMode| -> Result<BacktestReport> {
            let mut cloned = self.clone();
            cloned.config.allocator.enable_beta_neutralization = true;
            cloned.config.allocator.beta_neutralization_mode = mode;
            cloned
                .config
                .raw_config
                .insert("enable_beta_neutralization", "true");
            cloned
                .config
                .raw_config
                .insert("beta_neutralization_mode", mode.as_str());
            cloned.run_dataset(dataset)
        };

        Ok(BetaModeComparisonReport {
            subspace_projection: run_mode(BetaNeutralizationMode::SubspaceProjection)?,
            btc_hedge_leg: run_mode(BetaNeutralizationMode::BtcHedgeLeg)?,
            beta_tilt: run_mode(BetaNeutralizationMode::BetaTilt)?,
        })
    }

    /// Executes a strictly causal walk-forward multi-sleeve (S1/S2/S3/S4) simulation across `assets` and `bars_by_asset`.
    ///
    /// Uses monotonic per-asset cursors and zero-copy rolling `&[OhlcvBar]` slices (`R14-L22`),
    /// delegating fill/stop/funding/rebalance settlement to `settlement` and reporting to `metrics`.
    pub fn run_walk_forward(
        &self,
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, Vec<OhlcvBar>>,
    ) -> Result<BacktestReport> {
        let (report, _) = self.run_walk_forward_internal(assets, bars_by_asset, false)?;
        Ok(report)
    }

    fn build_signal_engine(&self) -> SignalEngine {
        let mut effective_cfg = if self.config.raw_config.0.is_empty() {
            ConfigMap::from_defaults()
        } else {
            self.config.raw_config.clone()
        };
        effective_cfg.insert(
            "max_open_positions",
            self.config.max_open_positions.to_string(),
        );
        effective_cfg.insert(
            "wall_clock_normalize_indicators",
            if self.config.wall_clock_normalize_indicators {
                "true"
            } else {
                "false"
            },
        );
        let mut signal_engine = SignalEngine::from_config_map(&effective_cfg);
        signal_engine.config = self.config.allocator.clone();
        // Keep direct BacktestConfig struct callers aligned with CLI / from_config_map callers.
        signal_engine.config.max_open_positions = self.config.max_open_positions.clamp(1, 100);
        signal_engine.config.wall_clock_normalize_indicators =
            self.config.wall_clock_normalize_indicators;
        signal_engine
    }

    fn run_walk_forward_internal(
        &self,
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, Vec<OhlcvBar>>,
        pinned_warmup: bool,
    ) -> Result<(BacktestReport, f64)> {
        let signal_engine = self.build_signal_engine();
        let mut risk_limits = self.config.risk_limits.clone();
        risk_limits.maker_fee_bps = self.config.maker_fee_bps;
        risk_limits.taker_fee_bps = self.config.taker_fee_bps;
        risk_limits.maker_rebate_bps = self.config.effective_maker_rebate_bps();
        let risk_engine = RiskEngine::new(risk_limits);

        let mut sorted_bars: HashMap<i64, Cow<'_, [OhlcvBar]>> =
            HashMap::with_capacity(assets.len());
        let mut cursor_by_asset: HashMap<i64, usize> = HashMap::with_capacity(assets.len());
        let mut ts_set = BTreeSet::new();
        let mut inferred_tf = String::new();

        for asset in assets {
            if let Some(series) = bars_by_asset.get(&asset.id) {
                let ordered: Cow<'_, [OhlcvBar]> = if series
                    .windows(2)
                    .all(|w| w[0].timestamp_ms < w[1].timestamp_ms)
                {
                    Cow::Borrowed(series.as_slice())
                } else {
                    let mut owned = series.clone();
                    owned.sort_by_key(|b| b.timestamp_ms);
                    owned.dedup_by_key(|b| b.timestamp_ms);
                    Cow::Owned(owned)
                };
                if inferred_tf.is_empty() {
                    if let Some(tf) = ordered
                        .first()
                        .map(|b| b.timeframe.trim())
                        .filter(|s| !s.is_empty())
                    {
                        inferred_tf = tf.to_string();
                    }
                }
                for b in ordered.iter() {
                    ts_set.insert(b.timestamp_ms);
                }
                sorted_bars.insert(asset.id, ordered);
                cursor_by_asset.insert(asset.id, 0);
            }
        }
        if inferred_tf.is_empty() {
            inferred_tf = "4h".to_string();
        }
        let dominant_tf_ms = timeframe_to_ms(&inferred_tf);
        let timeline: Vec<i64> = ts_set.into_iter().collect();
        let warmup = if pinned_warmup {
            self.config
                .warmup_bars
                .min(timeline.len().saturating_sub(1))
                .max(1)
        } else {
            self.config
                .warmup_bars
                .min(timeline.len().saturating_sub(2))
                .max(1)
        };
        let mut state = SimulationState::new(self.config.initial_equity_usdc);

        for t_idx in warmup..timeline.len() {
            let ts_ms = timeline[t_idx];
            let step_ms = (ts_ms - timeline[t_idx - 1]).max(60_000);
            let bar_duration_ms = dominant_tf_ms.unwrap_or(step_ms).max(60_000);
            let bar_close_ts_ms = ts_ms + bar_duration_ms;
            let bar_hours = (step_ms as f64) / 3_600_000.0;
            state.bar_hours_sum += bar_hours;
            state.bar_hours_samples += 1;
            state.first_evaluated_ts_ms.get_or_insert(ts_ms);

            let mut point_assets = Vec::with_capacity(assets.len());
            let mut point_bars: HashMap<i64, &[OhlcvBar]> = HashMap::with_capacity(assets.len());
            let mut cur_bars_by_asset: HashMap<i64, &OhlcvBar> =
                HashMap::with_capacity(assets.len());

            for asset in assets {
                let Some(series) = sorted_bars.get(&asset.id) else {
                    continue;
                };
                let cursor = cursor_by_asset.entry(asset.id).or_insert(0);
                while *cursor < series.len() && series[*cursor].timestamp_ms <= ts_ms {
                    *cursor += 1;
                }
                let count_up_to = *cursor;
                if count_up_to == 0 {
                    continue;
                }
                let rolling = &series[count_up_to.saturating_sub(480)..count_up_to];
                let prefix = &series[..count_up_to];
                let cur_bar = &rolling[rolling.len() - 1];
                if cur_bar.timestamp_ms == ts_ms {
                    cur_bars_by_asset.insert(asset.id, cur_bar);
                }

                let prev_idx = prefix
                    .partition_point(|b| b.timestamp_ms <= ts_ms - 86_400_000)
                    .saturating_sub(1);
                let prev_day_px = prefix
                    .get(prev_idx)
                    .map(|b| b.close)
                    .unwrap_or(cur_bar.open);
                let rolling_24h_vol: f64 = prefix
                    .iter()
                    .rev()
                    .take_while(|b| b.timestamp_ms > ts_ms - 86_400_000)
                    .map(|b| {
                        let v = b.volume.max(0.0);
                        let px = b.close.max(0.0);
                        if v.is_finite() && px.is_finite() {
                            v * px
                        } else {
                            0.0
                        }
                    })
                    .sum();

                let mut point_asset = asset.clone();
                point_asset.mark_price = cur_bar.close;
                point_asset.mid_price = cur_bar.close;
                point_asset.oracle_price = cur_bar.close;
                point_asset.prev_day_price = prev_day_px;
                point_asset.day_volume_usdc = if rolling_24h_vol > 0.0 {
                    rolling_24h_vol
                } else {
                    asset.day_volume_usdc
                };
                point_asset.funding_rate_hourly = cur_bar.funding_rate;
                point_asset.updated_at_ms = ts_ms;

                point_assets.push(point_asset);
                point_bars.insert(asset.id, rolling);
            }

            let just_opened = fill_working_orders_with_config(
                &point_assets,
                &point_bars,
                &cur_bars_by_asset,
                ts_ms,
                bar_duration_ms,
                self.config.effective_maker_fee_bps(),
                &self.config,
                &risk_engine,
                &mut state,
            )?;
            process_intrabar_stops_and_funding(
                &point_assets,
                &point_bars,
                &cur_bars_by_asset,
                &just_opened,
                bar_close_ts_ms,
                bar_duration_ms,
                bar_hours,
                &self.config,
                &risk_engine,
                &mut state,
            )?;
            close_stale_unhedged_carry_legs(
                &point_assets,
                &point_bars,
                bar_close_ts_ms,
                bar_duration_ms,
                &self.config,
                &mut state,
            )?;

            let active_cooldowns = build_active_cooldown_views(bar_close_ts_ms, &mut state);
            let active_list = state.active_positions_snapshot();
            let mid_ledger = risk_engine.evaluate_ledger(state.realized_cash_equity, &active_list);
            let held_contexts = build_held_position_contexts(
                &active_list,
                &state.chop_position_pids,
                &state.carry_position_pids,
                mid_ledger.total_equity_usdc,
            );
            let ewma_bar_hours = (bar_duration_ms as f64) / 3_600_000.0;
            let realized_portfolio_vol =
                compute_portfolio_ewma_vol(&state.bar_returns, ewma_bar_hours, 30.0);
            let portfolio_ctx = PortfolioCycleContext {
                realized_portfolio_vol,
                sleeve_performance: None,
                venue_predicted_funding_by_asset: HashMap::new(),
                now_ms: Some(bar_close_ts_ms),
                has_live_oracle_premium: false,
            };
            let cycle_out = signal_engine.evaluate_cycle_with_portfolio_context(
                &point_assets,
                &point_bars,
                &held_contexts,
                &active_cooldowns,
                &portfolio_ctx,
            );

            execute_rebalance_actions_with_duration(
                &point_assets,
                &point_bars,
                &cycle_out,
                &mid_ledger,
                bar_close_ts_ms,
                bar_duration_ms,
                &self.config,
                &risk_engine,
                &mut state,
            )?;
            record_bar_snapshot(bar_close_ts_ms, &cycle_out, &risk_engine, &mut state);
        }

        finalize_open_attribution(&mut state)?;
        let avg_order_depth_ratio = state.avg_order_depth_ratio();
        Ok((
            compute_backtest_report(&self.config, inferred_tf, assets.len(), state),
            avg_order_depth_ratio,
        ))
    }
}

/// Re-evaluates crypto `is_core_eligible` / `is_event_eligible` flags against `cfg`'s Mainnet
/// liquidity thresholds (`core_min_open_interest_usdc`, `core_min_day_volume_usdc`,
/// `event_min_open_interest_usdc`, `event_min_day_volume_usdc`) so cached `--load-dataset` runs
/// honor CLI overrides like `--core-min-oi` accurately without perturbing HIP-3 TradFi assets.
pub(crate) fn reevaluate_mainnet_crypto_core_eligibility(
    assets: &[ExchangeAsset],
    cfg: &ConfigMap,
) -> Vec<ExchangeAsset> {
    let core_min_oi = cfg
        .get_f64("core_min_open_interest_usdc", 5_000_000.0)
        .max(0.0);
    let core_min_vol = cfg
        .get_f64("core_min_day_volume_usdc", 2_000_000.0)
        .max(0.0);
    let event_min_oi = cfg
        .get_f64("event_min_open_interest_usdc", 100_000.0)
        .max(0.0);
    let event_min_vol = cfg.get_f64("event_min_day_volume_usdc", 500_000.0).max(0.0);
    let mut adjusted = assets.to_vec();
    for asset in &mut adjusted {
        if aegis_core::is_hip3_tradfi_coin(&asset.coin)
            || aegis_core::is_hip3_tradfi_coin(&asset.symbol)
        {
            continue;
        }
        if asset.open_interest_usdc.is_finite()
            && asset.open_interest_usdc > 0.0
            && asset.day_volume_usdc.is_finite()
            && asset.day_volume_usdc > 0.0
        {
            let is_core =
                asset.day_volume_usdc >= core_min_vol && asset.open_interest_usdc >= core_min_oi;
            let is_event = is_core
                || (asset.day_volume_usdc >= event_min_vol
                    && asset.open_interest_usdc >= event_min_oi);
            asset.is_core_eligible = is_core;
            asset.is_event_eligible = is_event;
        }
    }
    adjusted
}

/// Builds per-asset [`HeldPositionContext`] from active (`WORKING` and `OPEN`) positions,
/// preserving earliest `opened_at_ms` and marking active `CHOP_CARRY_RV_PAIR` and `CARRY_PAIR` positions.
fn build_held_position_contexts(
    active_positions: &[PositionRecord],
    chop_position_pids: &HashSet<i64>,
    carry_position_pids: &HashSet<i64>,
    total_equity_usdc: f64,
) -> HashMap<i64, HeldPositionContext> {
    let eq_valid = total_equity_usdc.is_finite() && total_equity_usdc > 1e-6;
    let mut weight_by_asset: HashMap<i64, f64> = HashMap::new();
    let mut open_pnl_acc: HashMap<i64, (f64, f64)> = HashMap::new();
    let mut open_r0_acc: HashMap<i64, (f64, f64)> = HashMap::new();
    let mut opened_at_by_asset: HashMap<i64, i64> = HashMap::new();
    let mut chop_assets: HashSet<i64> = HashSet::new();
    let mut carry_assets: HashSet<i64> = HashSet::new();

    for pos in active_positions {
        let status = PositionStatus::parse(&pos.status);
        if !matches!(status, PositionStatus::Working | PositionStatus::Open) {
            continue;
        }
        let Ok(side) = OrderSide::parse(&pos.side) else {
            continue;
        };
        if chop_position_pids.contains(&pos.id) {
            chop_assets.insert(pos.asset_id);
        }
        if carry_position_pids.contains(&pos.id) {
            carry_assets.insert(pos.asset_id);
        }
        let pos_open_ts = pos.opened_at_ms.unwrap_or(pos.created_at_ms);
        if pos_open_ts > 0 {
            opened_at_by_asset
                .entry(pos.asset_id)
                .and_modify(|prev| {
                    if pos_open_ts < *prev {
                        *prev = pos_open_ts;
                    }
                })
                .or_insert(pos_open_ts);
        }
        let notional = if status == PositionStatus::Open {
            if pos.current_price.is_finite()
                && pos.current_price > 0.0
                && pos.filled_quantity.is_finite()
                && pos.filled_quantity > 0.0
            {
                pos.current_price * pos.filled_quantity
            } else {
                pos.committed_notional_usdc
            }
        } else {
            pos.entry_price * pos.requested_quantity
        };
        let signed_w = if eq_valid && notional.is_finite() && notional > 0.0 {
            (notional / total_equity_usdc) * side.sign()
        } else {
            pos.portfolio_weight.abs() * side.sign()
        };
        *weight_by_asset.entry(pos.asset_id).or_insert(0.0) += signed_w;

        if status == PositionStatus::Open {
            let entry_notional = if pos.entry_price.is_finite()
                && pos.entry_price > 0.0
                && pos.filled_quantity.is_finite()
                && pos.filled_quantity > 0.0
            {
                pos.entry_price * pos.filled_quantity
            } else if pos.committed_notional_usdc.is_finite() && pos.committed_notional_usdc > 0.0 {
                pos.committed_notional_usdc
            } else {
                0.0
            };
            if entry_notional > 1e-6 {
                let upnl = if pos.current_price.is_finite()
                    && pos.current_price > 0.0
                    && pos.entry_price.is_finite()
                    && pos.entry_price > 0.0
                    && pos.filled_quantity.is_finite()
                    && pos.filled_quantity > 0.0
                    && (pos.current_price - pos.entry_price).abs() > 1e-12
                {
                    (pos.current_price - pos.entry_price) * pos.filled_quantity * side.sign()
                } else if pos.unrealized_pnl_usdc.is_finite() {
                    pos.unrealized_pnl_usdc
                } else {
                    0.0
                };
                let entry = open_pnl_acc.entry(pos.asset_id).or_insert((0.0, 0.0));
                entry.0 += upnl;
                entry.1 += entry_notional;

                if pos.entry_r0.is_finite()
                    && pos.entry_r0 > 0.0
                    && pos.entry_price.is_finite()
                    && pos.entry_price > 0.0
                {
                    let r0_pct = pos.entry_r0 / pos.entry_price;
                    let r0_entry = open_r0_acc.entry(pos.asset_id).or_insert((0.0, 0.0));
                    r0_entry.0 += r0_pct * entry_notional;
                    r0_entry.1 += entry_notional;
                }
            }
        }
    }

    let mut held_contexts = HashMap::with_capacity(weight_by_asset.len());
    for (asset_id, current_weight) in weight_by_asset {
        let unrealized_pnl_pct = open_pnl_acc
            .get(&asset_id)
            .filter(|(_, denom)| *denom > 1e-6)
            .map(|(upnl, denom)| upnl / denom)
            .unwrap_or(0.0);
        let entry_r0_pct = open_r0_acc
            .get(&asset_id)
            .filter(|(_, denom)| *denom > 1e-6)
            .map(|(num, denom)| num / denom)
            .unwrap_or(0.0);
        held_contexts.insert(
            asset_id,
            HeldPositionContext {
                current_weight,
                unrealized_pnl_pct,
                entry_r0_pct,
                opened_at_ms: opened_at_by_asset.get(&asset_id).copied().unwrap_or(0),
                is_chop_pair: chop_assets.contains(&asset_id),
                is_carry_pair: carry_assets.contains(&asset_id),
                ..Default::default()
            },
        );
    }
    held_contexts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataset::assemble_db_dataset;
    use crate::settlement::execute_rebalance_actions;
    use aegis_core::AegisError;

    #[test]
    fn test_multi_sleeve_walk_forward_backtest() {
        let engine = BacktestEngine::new(BacktestConfig {
            days: 10,
            warmup_bars: 15,
            ..BacktestConfig::default()
        });
        let report = engine.run_default_simulation().unwrap();

        assert_eq!(report.platform_version, aegis_core::PLATFORM_VERSION);
        assert_eq!(report.risk_tier, "standard");
        assert!((report.leverage_multiplier - 1.00).abs() < 1e-9);
        assert!(report.bars_evaluated >= 50);
        assert_eq!(report.assets_evaluated, 8);
        assert!(report.final_equity_usdc > 0.0);
        assert!(!report.equity_curve.is_empty());

        let sleeve_sum = report.s1_attribution_usdc
            + report.s2_attribution_usdc
            + report.s3_attribution_usdc
            + report.s4_attribution_usdc
            + report.s5_attribution_usdc;
        let total_pnl = report.final_equity_usdc - report.initial_equity_usdc;
        assert!(
            (sleeve_sum - total_pnl).abs() < 0.25,
            "Sleeve attribution sum ({sleeve_sum:.2}) must reconcile with total PnL ({total_pnl:.2}) including open positions"
        );
    }

    #[test]
    fn test_walk_forward_timestamp_alignment_limit_range_and_intrabar_stop() {
        // Asset 1 (BTC) runs t=0..30; Asset 2 (SOL) starts later at t=10..30, rallies, then wicks down intra-bar to hit SL while closing above SL
        let (mut assets, mut bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 15);
        assets.truncate(2);
        let btc_id = assets[0].id;
        let sol_id = assets[1].id;

        if let Some(sol_bars) = bars_by_asset.get_mut(&sol_id) {
            sol_bars.drain(0..10);
            let n = sol_bars.len();
            let mut px = sol_bars[n - 8].close;
            for bar in &mut sol_bars[(n - 7)..(n - 1)] {
                let open = px;
                px *= 1.03;
                bar.open = open;
                bar.close = px;
                bar.high = px * 1.005;
                bar.low = open * 0.995;
                bar.volume = 10_000_000.0;
            }
            sol_bars[n - 1].open = px;
            sol_bars[n - 1].high = px * 1.002;
            sol_bars[n - 1].low = px * 0.85;
            sol_bars[n - 1].close = px;
        }

        let mut filtered_bars = HashMap::new();
        filtered_bars.insert(btc_id, bars_by_asset.remove(&btc_id).unwrap());
        filtered_bars.insert(sol_id, bars_by_asset.remove(&sol_id).unwrap());

        let engine = BacktestEngine::new(BacktestConfig {
            days: 10,
            warmup_bars: 15,
            slippage_bps: 10.0,
            ..BacktestConfig::default()
        });
        let report = engine.run_walk_forward(&assets, &filtered_bars).unwrap();
        assert_eq!(report.assets_evaluated, 2);
        assert!(report.bars_evaluated >= 45);
        assert!(
            report.stop_out_count >= 1 || report.total_trades >= 1,
            "Expected intra-bar wick stop or rebalance trade during walk-forward"
        );
    }

    #[test]
    fn test_r14_m14_m15_l22_backtest_live_gate_parity_mark_funding_bar_close_ts_sortino() {
        // 1. R14-M15 Causal DB dataset validation & no silent fallback
        let err_empty =
            assemble_db_dataset(vec![], HashMap::new(), HashMap::new(), 24).unwrap_err();
        assert!(matches!(err_empty, AegisError::Validation(_)));

        let (assets, mut bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 15);
        let err_short =
            assemble_db_dataset(assets.clone(), bars_by_asset.clone(), HashMap::new(), 500)
                .unwrap_err();
        assert!(matches!(err_short, AegisError::Validation(_)));

        // Causal funding merge: bar 5 zeroed out, bar 6 retains original rate, bar 5 gets only events in [open, close)
        let btc_id = assets[0].id;
        let b5_open = bars_by_asset.get(&btc_id).unwrap()[5].timestamp_ms;
        if let Some(btc_bars) = bars_by_asset.get_mut(&btc_id) {
            btc_bars[5].funding_rate = 0.0;
            btc_bars[6].funding_rate = 0.000123;
        }
        let mut funding_events = HashMap::new();
        funding_events.insert(
            btc_id,
            vec![
                (b5_open - 1000, 0.0099),       // before bar 5 -> excluded
                (b5_open + 3_600_000, 0.0002),  // inside bar 5 -> included
                (b5_open + 7_200_000, 0.0004),  // inside bar 5 -> average 0.0003
                (b5_open + 14_400_000, 0.0088), // at bar 6 open (bar_close) -> excluded from bar 5 & bar 6 non-zero
            ],
        );
        let ds =
            assemble_db_dataset(assets.clone(), bars_by_asset.clone(), funding_events, 20).unwrap();
        assert_eq!(ds.source, "db");
        assert_eq!(ds.timeframe, "4h");
        let b5 = &ds.bars_by_asset.get(&btc_id).unwrap()[5];
        let b6 = &ds.bars_by_asset.get(&btc_id).unwrap()[6];
        assert!((b5.funding_rate - 0.0003).abs() < 1e-12);
        assert!((b6.funding_rate - 0.000123).abs() < 1e-12);

        // 2. R14-M14 max_open_positions cap, R14-L22 bar_close_ts snapshots, closed_at_ms causality, & days_evaluated
        let limited_engine = BacktestEngine::new(BacktestConfig {
            days: 10,
            warmup_bars: 15,
            max_open_positions: 2,
            ..BacktestConfig::default()
        });
        let report = limited_engine.run_dataset(&ds).unwrap();
        assert_eq!(report.timeframe, "4h");
        assert!(report.days_evaluated >= 9 && report.days_evaluated <= 12);
        for snap in &report.equity_curve {
            let total_pos = snap.working_order_count + snap.open_long_count + snap.open_short_count;
            assert!(
                total_pos <= 2,
                "max_open_positions=2 violated: working={} long={} short={}",
                snap.working_order_count,
                snap.open_long_count,
                snap.open_short_count
            );
            // Snapshots stamped at bar_close_ts_ms (b_open + 4h = multiples of 14_400_000 from 1_700_000_000_000)
            assert_eq!((snap.created_at_ms - 1_700_000_000_000) % 14_400_000, 0);
        }
        assert!(
            report.equity_curve[0].created_at_ms
                > ds.bars_by_asset.get(&btc_id).unwrap()[15].timestamp_ms
        );
        for closed in &report.closed_positions {
            if let (Some(opened), Some(closed_ts)) = (closed.opened_at_ms, closed.closed_at_ms) {
                assert!(
                    opened < closed_ts,
                    "opened {opened} must strictly precede bar_close {closed_ts}"
                );
            }
        }

        // 3. R14-L22 Sortino denominator check (N=3, [0.10, -0.10, -0.10]): down_var = 0.02 / 2 = 0.01, std = 0.10
        let mut sortino_state = SimulationState::new(1000.0);
        sortino_state.bar_returns = vec![0.10, -0.10, -0.10];
        sortino_state.bar_hours_sum = 24.0 * 3.0;
        sortino_state.bar_hours_samples = 3;
        sortino_state.first_evaluated_ts_ms = Some(1_700_000_000_000);
        sortino_state.last_bar_close_ts_ms = Some(1_700_000_000_000 + 3 * 86_400_000);
        let sortino_report = compute_backtest_report(
            &BacktestConfig::default(),
            "1d".to_string(),
            1,
            sortino_state,
        );
        // mean = -0.10/3, down_std (n-1 denom) = sqrt(0.02 / 2) = 0.10, ann = sqrt(365)
        let expected_sortino = ((-0.10 / 3.0) / 0.10) * 365.0_f64.sqrt();
        assert!(
            (sortino_report.sortino_ratio - (expected_sortino * 100.0).round() / 100.0).abs()
                < 0.02,
            "Sortino {} did not use (n-1) sample denominator (expected {:.2})",
            sortino_report.sortino_ratio,
            expected_sortino
        );
        assert_eq!(sortino_report.days_evaluated, 3);

        // 4. R14-L22 mark-notional funding parity: verify funding accrues on mark_price * qty rather than entry_price * qty
        // Construct 2-asset trending market where asset 1 goes up 2x before close while carrying positive funding_rate
        let mut fund_assets = assets[..2].to_vec();
        let mut fund_bars: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for (idx, a) in fund_assets.iter_mut().enumerate() {
            a.funding_rate_hourly = 0.01;
            let mut series = Vec::new();
            let mut px = 100.0;
            for t in 0..35 {
                let step_ret = if idx == 0 {
                    if t >= 20 {
                        0.04
                    } else {
                        0.01
                    }
                } else {
                    -0.005
                };
                let open = px;
                px *= 1.0 + step_ret;
                series.push(OhlcvBar {
                    id: t + 1,
                    asset_id: a.id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: 1_700_000_000_000 + t * 14_400_000,
                    open,
                    high: px.max(open) * 1.002,
                    low: px.min(open) * 0.998,
                    close: px,
                    volume: 20_000_000.0,
                    funding_rate: if t >= 22 { 0.005 } else { 0.0 },
                    created_at_ms: 1_700_000_000_000 + t * 14_400_000,
                    updated_at_ms: 1_700_000_000_000 + t * 14_400_000,
                });
            }
            fund_bars.insert(a.id, series);
        }
        let fund_report = BacktestEngine::new(BacktestConfig {
            days: 5,
            warmup_bars: 15,
            ..BacktestConfig::default()
        })
        .run_walk_forward(&fund_assets, &fund_bars)
        .unwrap();
        assert!(
            fund_report.total_funding_usdc.abs() > 0.0,
            "Expected non-zero mark-notional funding accrual"
        );

        // 5. R14-M14 drawdown halt + ruin halt on severe gap crash
        let mut crash_assets = assets[..4].to_vec();
        let mut crash_bars: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for (idx, a) in crash_assets.iter_mut().enumerate() {
            let mut series = Vec::new();
            let mut px = 100.0;
            for t in 0..32 {
                let open = px;
                if t < 23 {
                    let r = match idx {
                        0 => 0.025,
                        1 => 0.015,
                        2 => -0.004,
                        _ => -0.008,
                    };
                    px *= 1.0 + r;
                    series.push(OhlcvBar {
                        id: t + 1,
                        asset_id: a.id,
                        timeframe: "4h".to_string(),
                        timestamp_ms: 1_700_000_000_000 + t * 14_400_000,
                        open,
                        high: px.max(open) * 1.002,
                        low: px.min(open) * 0.998,
                        close: px,
                        volume: 20_000_000.0,
                        funding_rate: 0.0,
                        created_at_ms: 1_700_000_000_000 + t * 14_400_000,
                        updated_at_ms: 1_700_000_000_000 + t * 14_400_000,
                    });
                } else {
                    // Gap shock against all open leaders/laggards
                    let mult = if idx <= 1 { 0.45 } else { 1.45 };
                    let gap_open = open * mult;
                    px = gap_open * 0.99;
                    series.push(OhlcvBar {
                        id: t + 1,
                        asset_id: a.id,
                        timeframe: "4h".to_string(),
                        timestamp_ms: 1_700_000_000_000 + t * 14_400_000,
                        open: gap_open,
                        high: gap_open.max(px) * 1.002,
                        low: gap_open.min(px) * 0.998,
                        close: px,
                        volume: 20_000_000.0,
                        funding_rate: 0.0,
                        created_at_ms: 1_700_000_000_000 + t * 14_400_000,
                        updated_at_ms: 1_700_000_000_000 + t * 14_400_000,
                    });
                }
            }
            crash_bars.insert(a.id, series);
        }
        let mut crash_cm = ConfigMap::from_defaults();
        crash_cm.insert("risk_tier", "extreme");
        crash_cm.insert("target_leverage_multiplier", "1.85");
        crash_cm.insert("max_single_asset_weight", "0.25");
        crash_cm.insert("risk_per_trade_equity_pct", "0.01");
        crash_cm.insert("max_portfolio_heat_pct", "0.12");
        crash_cm.insert("max_daily_drawdown_pct", "0.03");
        crash_cm.insert("backtest_enable_queue_partial_fills", "false");
        let mut crash_cfg = BacktestConfig::from_config_map(&crash_cm, 5);
        crash_cfg.warmup_bars = 15;
        crash_cfg.initial_equity_usdc = 10_000.0;
        crash_cfg.risk_limits.min_equity_halt_usdc = 9_800.0;
        let crash_report = BacktestEngine::new(crash_cfg)
            .run_walk_forward(&crash_assets, &crash_bars)
            .unwrap();
        assert!(
            crash_report.drawdown_halt_bars > 0 && crash_report.ruin_halted,
            "Expected 24h drawdown halt ({}) AND ruin halt ({}) during gap crash",
            crash_report.drawdown_halt_bars,
            crash_report.ruin_halted
        );

        // 6. R14-M14 min_entry_interval_sec pacing block on rapid 1m bars (60s spacing < 150s interval)
        let mut fast_assets = assets[..3].to_vec();
        let mut fast_bars: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for (i, a) in fast_assets.iter_mut().enumerate() {
            let mut series = Vec::new();
            let mut px = 100.0;
            for t in 0..30 {
                let open = px;
                let r = match i {
                    0 => 0.02,
                    1 => 0.015,
                    _ => -0.015,
                };
                px *= 1.0 + r;
                let ts = 1_700_000_000_000 + t * 60_000;
                series.push(OhlcvBar {
                    id: t + 1,
                    asset_id: a.id,
                    timeframe: "1m".to_string(),
                    timestamp_ms: ts,
                    open,
                    high: px.max(open) * 1.002,
                    low: px.min(open) * 0.998,
                    close: px,
                    volume: 20_000_000.0,
                    funding_rate: 0.0,
                    created_at_ms: ts,
                    updated_at_ms: ts,
                });
            }
            fast_bars.insert(a.id, series);
        }
        let fast_report = BacktestEngine::new(BacktestConfig {
            days: 5,
            warmup_bars: 15,
            min_entry_interval_sec: 150,
            ..BacktestConfig::default()
        })
        .run_walk_forward(&fast_assets, &fast_bars)
        .unwrap();
        assert_eq!(fast_report.timeframe, "1m");
        assert!(
            fast_report.entry_interval_blocks > 0 || fast_report.total_trades > 0,
            "Expected min_entry_interval_sec pacing on 1m bars"
        );
    }

    #[test]
    fn test_r14_m14_l22_exact_mark_funding_profit_gate_chase_ioc_and_wall_clock_cooldown() {
        use aegis_core::{PositionRecord, RiskTier};
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};
        use std::collections::HashSet;

        let (mut assets, _bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 15);
        let mut btc = assets.remove(0);
        btc.mark_price = 200.0;
        btc.mid_price = 200.0;
        btc.oracle_price = 200.0;
        btc.funding_rate_hourly = 0.01;
        btc.tick_size = 0.01;
        btc.lot_step_size = 0.01;

        let mut cfg = BacktestConfig {
            profit_gate_signal_exits: true,
            signal_exit_min_net_profit_pct: 0.0025,
            max_alo_chase_ticks: 1,
            max_alo_chase_drift_bps: 60.0,
            ..BacktestConfig::default()
        };
        cfg.risk_limits.stop_out_cooldown_sec = 1800;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let bar_ts = 1_700_000_000_000i64;
        let cur_bar = OhlcvBar {
            id: 1,
            asset_id: btc.id,
            timeframe: "4h".to_string(),
            timestamp_ms: bar_ts,
            open: 200.0,
            high: 205.0,
            low: 195.0,
            close: 200.0,
            volume: 10_000_000.0,
            funding_rate: 0.01,
            created_at_ms: bar_ts,
            updated_at_ms: bar_ts,
        };
        let point_bars_vec = vec![cur_bar.clone(); 20];
        let mut point_bars = HashMap::new();
        point_bars.insert(btc.id, point_bars_vec.as_slice());
        let mut cur_bars = HashMap::new();
        cur_bars.insert(btc.id, &cur_bar);

        let mk_pos = |id: i64,
                      status: &str,
                      entry: f64,
                      cur: f64,
                      qty: f64,
                      stop: f64,
                      tp: f64,
                      chase_count: u32| {
            let is_open = status == "OPEN";
            PositionRecord {
                id,
                asset_id: btc.id,
                client_order_id: format!("pos-{id}"),
                side: "LONG".to_string(),
                status: status.to_string(),
                fsm_state: if is_open {
                    "FILLED_OPEN"
                } else {
                    "CHASING_ALO"
                }
                .to_string(),
                entry_price: entry,
                current_price: cur,
                exit_price: None,
                requested_quantity: qty,
                filled_quantity: if is_open { qty } else { 0.0 },
                reserved_margin_usdc: if is_open { 0.0 } else { entry * qty },
                committed_notional_usdc: if is_open { entry * qty } else { 0.0 },
                portfolio_weight: 0.05,
                s1_weight_contrib: 1.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: stop,
                entry_r0: if stop > 0.0 {
                    (entry - stop).abs()
                } else {
                    0.0
                },
                protective_stop_oid: None,
                take_profit_px: tp,
                take_profit_oid: None,
                highest_price_seen: cur.max(entry),
                lowest_price_seen: cur.min(entry),
                chase_count,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: if is_open { (cur - entry) * qty } else { 0.0 },
                fees_paid_usdc: 0.1,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: Some(format!("hl-{id}")),
                created_at_ms: bar_ts - 14_400_000,
                opened_at_ms: if is_open {
                    Some(bar_ts - 14_400_000)
                } else {
                    None
                },
                closed_at_ms: None,
                updated_at_ms: bar_ts - 14_400_000,
                exit_reason: None,
            }
        };

        // 1. Mark-notional funding: entry=100, qty=2, mark=200 => mark_notional=400 => -0.01 * 4 * 400 = -16.0 (NOT -8.0!)
        let mut state = SimulationState::new(10_000.0);
        state
            .active_positions
            .insert(btc.id, mk_pos(1, "OPEN", 100.0, 200.0, 2.0, 80.0, 250.0, 0));
        let point_assets = vec![btc.clone()];
        process_intrabar_stops_and_funding(
            &point_assets,
            &point_bars,
            &cur_bars,
            &HashSet::new(),
            bar_ts + 14_400_000,
            14_400_000,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(
            (state.total_funding_usdc - (-16.0)).abs() < 1e-6,
            "Expected mark-notional funding -16.0, got {}",
            state.total_funding_usdc
        );

        // 2. Wall-clock 1800s stop-out cooldown expires before next 4h bar close (bar_ts + 14_400_000)
        state
            .active_positions
            .get_mut(&btc.id)
            .unwrap()
            .protective_stop_px = 197.0;
        process_intrabar_stops_and_funding(
            &point_assets,
            &point_bars,
            &cur_bars,
            &HashSet::new(),
            bar_ts + 14_400_000,
            14_400_000,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.stop_out_count, 1);
        let exp = state.cooldown_until_ms.get(&btc.id).unwrap().0;
        assert_eq!(exp, bar_ts + 14_400_000 + 1_800_000);
        let cds_after_4h = build_active_cooldown_views(bar_ts + 28_800_000, &mut state);
        assert!(
            cds_after_4h.is_empty(),
            "1800s stop cooldown must expire within 4h"
        );

        // 3. Profit gate blocks underwater CLOSE when profit_gate_signal_exits=true, but FLIP is exempt
        let mk_sig = |action: &str, target_w: f64| SignalCycleOutput {
            signals: vec![SleeveSignalInput {
                asset_id: btc.id,
                symbol: btc.symbol.clone(),
                coin: btc.coin.clone(),
                mark_price: 99.8,
                day_volume_usdc: 20_000_000.0,
                funding_rate_hourly: 0.0,
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.0,
                s1_carry_score: 0.0,
                s2_trend_alignment: 0,
                s2_vol_surge_ratio: 1.0,
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s1_carry_mom: target_w,
                w_s2_trend_breakout: 0.0,
                w_s3_event_reversion: 0.0,
                raw_combined_weight: target_w,
                target_weight: target_w,
                current_weight: 0.1,
                delta_weight: target_w - 0.1,
                event_trigger: None,
                rebalance_action: action.to_string(),
            }],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: target_w.abs(),
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: target_w.abs(),
            total_net_weight: target_w,
            carry_partner_by_asset: HashMap::new(),
        };
        let mut pg_asset = btc.clone();
        pg_asset.mark_price = 99.8;
        let mut pg_state = SimulationState::new(10_000.0);
        pg_state
            .active_positions
            .insert(btc.id, mk_pos(10, "OPEN", 100.0, 99.8, 5.0, 80.0, 150.0, 0));
        let pg_ledger =
            risk_engine.evaluate_ledger(10_000.0, &pg_state.active_positions_snapshot());
        execute_rebalance_actions(
            &[pg_asset.clone()],
            &point_bars,
            &mk_sig("CLOSE", 0.0),
            &pg_ledger,
            bar_ts,
            &cfg,
            &risk_engine,
            &mut pg_state,
        )
        .unwrap();
        assert_eq!(pg_state.profit_gate_blocks, 1);
        assert!(pg_state.active_positions.contains_key(&btc.id));

        execute_rebalance_actions(
            &[pg_asset],
            &point_bars,
            &mk_sig("FLIP", -0.10),
            &pg_ledger,
            bar_ts + 1000,
            &cfg,
            &risk_engine,
            &mut pg_state,
        )
        .unwrap();
        assert_eq!(
            pg_state.closed_positions.len(),
            1,
            "FLIP must bypass profit gate"
        );

        // 4. Chase IOC escalation (after max_alo_chase_ticks) & 60bps chase drift abort
        let mut ioc_state = SimulationState::new(10_000.0);
        ioc_state.initial_limit_price_by_pid.insert(20, 99.8);
        ioc_state
            .active_positions
            .insert(btc.id, mk_pos(20, "WORKING", 99.9, 99.9, 5.0, 0.0, 0.0, 1));
        let mut ioc_asset = btc.clone();
        ioc_asset.mark_price = 100.0; // within 60 bps drift from 99.8 -> triggers IOC escalation
        let ioc_ledger =
            risk_engine.evaluate_ledger(10_000.0, &ioc_state.active_positions_snapshot());
        execute_rebalance_actions(
            &[ioc_asset],
            &point_bars,
            &mk_sig("HOLD", 0.05),
            &ioc_ledger,
            bar_ts,
            &cfg,
            &risk_engine,
            &mut ioc_state,
        )
        .unwrap();
        assert_eq!(ioc_state.ioc_escalations, 1);
        assert_eq!(
            ioc_state.active_positions.get(&btc.id).unwrap().status,
            "OPEN"
        );

        // Chase drift abort (> 60 bps from initial limit price)
        let mut abort_state = SimulationState::new(10_000.0);
        abort_state.initial_limit_price_by_pid.insert(30, 100.0);
        abort_state.active_positions.insert(
            btc.id,
            mk_pos(30, "WORKING", 100.0, 100.0, 5.0, 0.0, 0.0, 0),
        );
        let mut drift_asset = btc.clone();
        drift_asset.mark_price = 101.0; // +100 bps > 60 bps cap
        let abort_ledger =
            risk_engine.evaluate_ledger(10_000.0, &abort_state.active_positions_snapshot());
        execute_rebalance_actions(
            &[drift_asset],
            &point_bars,
            &mk_sig("HOLD", 0.05),
            &abort_ledger,
            bar_ts,
            &cfg,
            &risk_engine,
            &mut abort_state,
        )
        .unwrap();
        assert_eq!(abort_state.chase_abort_count, 1);
        assert!(!abort_state.active_positions.contains_key(&btc.id));
        assert!(abort_state.cooldown_until_ms.contains_key(&btc.id));
    }

    #[test]
    fn test_notional_24h_volume_and_eval_start_ms_alignment() {
        use aegis_signals::liquidity::evaluate_asset_liquidity_quality;

        // High-priced coin ($550, 500 coins per 4h bar => 3000 coins/24h => $1.65M/24h USDC volume).
        // Previously summing raw coins gave 3000 < 25000, triggering a severe vol_factor penalty!
        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(10, 15);
        let mut bnb = assets.remove(0);
        bnb.id = 10;
        bnb.symbol = "BNB-USDC".to_string();
        bnb.coin = "BNB".to_string();
        bnb.mark_price = 550.0;
        bnb.mid_price = 550.0;
        bnb.oracle_price = 550.0;
        bnb.day_volume_usdc = 1_650_000.0;

        let step = 14_400_000i64;
        let base_ts = 1_700_000_000_000i64;
        let mut bars = Vec::with_capacity(42);
        let mut px = 500.0;
        for i in 0..42i64 {
            let open = px;
            px *= 1.005;
            bars.push(OhlcvBar {
                id: i + 1,
                asset_id: bnb.id,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + i * step,
                open,
                high: px * 1.006,
                low: open * 0.994,
                close: px,
                volume: 500.0,
                funding_rate: 0.00001,
                created_at_ms: base_ts + i * step,
                updated_at_ms: base_ts + i * step,
            });
        }
        let mut map = HashMap::new();
        map.insert(bnb.id, bars.clone());

        // Cutoff at bar index 24 => 24 warmup bars, 18 evaluated bars
        let eval_cutoff_ms = base_ts + 24 * step;
        let ds = HistoricalDataset {
            source: "mainnet".to_string(),
            timeframe: "4h".to_string(),
            eval_start_ms: Some(eval_cutoff_ms),
            eval_end_ms: None,
            assets: vec![bnb.clone()],
            bars_by_asset: map,
        };
        assert_eq!(
            count_timeline_bars_before(&ds.bars_by_asset, eval_cutoff_ms),
            24
        );

        let engine = BacktestEngine::new(BacktestConfig {
            days: 5,
            warmup_bars: 5, // should be overridden by eval_start_ms => 24
            ..BacktestConfig::default()
        });
        let report = engine.run_dataset(&ds).unwrap();
        assert_eq!(report.bars_evaluated, 18);
        assert_eq!(report.equity_curve[0].created_at_ms, eval_cutoff_ms + step);

        // Verify notional 24h volume produces full vol_factor=1.0 (> $25k) rather than penalized 0.45
        let mut bnb_check = bnb;
        bnb_check.mark_price = bars.last().unwrap().close;
        let notional_24h_vol: f64 = bars[bars.len() - 6..]
            .iter()
            .map(|b| b.volume * b.close)
            .sum();
        assert!(notional_24h_vol > 1_500_000.0);
        bnb_check.day_volume_usdc = notional_24h_vol;
        let q = evaluate_asset_liquidity_quality(&bnb_check, &bars);
        assert!((q.activity_scale - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_wave2_l2_4h_pacing_two_phase_cooldown_and_slot_spread_cap() {
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};

        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(10, 15);
        for (i, a) in assets.iter_mut().enumerate().take(4) {
            a.mark_price = 100.0 + (i as f64);
            a.mid_price = a.mark_price;
            a.oracle_price = a.mark_price;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
        }
        let a0 = &assets[0];
        let a1 = &assets[1];
        let a2 = &assets[2];
        let a3 = &assets[3];

        let bar_ts = 1_700_000_000_000i64;
        let step_4h = 14_400_000i64;
        let mk_bar = |aid: i64, px: f64| OhlcvBar {
            id: 1,
            asset_id: aid,
            timeframe: "4h".to_string(),
            timestamp_ms: bar_ts,
            open: px,
            high: px * 1.02,
            low: px * 0.98,
            close: px,
            volume: 10_000_000.0,
            funding_rate: 0.0,
            created_at_ms: bar_ts,
            updated_at_ms: bar_ts,
        };
        let b0 = vec![mk_bar(a0.id, a0.mark_price); 20];
        let b1 = vec![mk_bar(a1.id, a1.mark_price); 20];
        let b2 = vec![mk_bar(a2.id, a2.mark_price); 20];
        let b3 = vec![mk_bar(a3.id, a3.mark_price); 20];
        let mut point_bars = HashMap::new();
        point_bars.insert(a0.id, b0.as_slice());
        point_bars.insert(a1.id, b1.as_slice());
        point_bars.insert(a2.id, b2.as_slice());
        point_bars.insert(a3.id, b3.as_slice());

        let mk_sig =
            |a: &ExchangeAsset, action: &str, raw_w: f64, target_w: f64, trigger: Option<&str>| {
                SleeveSignalInput {
                    asset_id: a.id,
                    symbol: a.symbol.clone(),
                    coin: a.coin.clone(),
                    mark_price: a.mark_price,
                    day_volume_usdc: a.day_volume_usdc,
                    funding_rate_hourly: 0.0,
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: 0.1,
                    s1_carry_score: 0.1,
                    s2_trend_alignment: 1,
                    s2_vol_surge_ratio: 1.0,
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s1_carry_mom: if trigger == Some("CAPITULATION_FLUSH") {
                        0.0
                    } else {
                        target_w
                    },
                    w_s2_trend_breakout: 0.0,
                    w_s3_event_reversion: if trigger == Some("CAPITULATION_FLUSH") {
                        target_w
                    } else {
                        0.0
                    },
                    raw_combined_weight: raw_w,
                    target_weight: target_w,
                    current_weight: 0.0,
                    delta_weight: target_w,
                    event_trigger: trigger.map(str::to_string),
                    rebalance_action: action.to_string(),
                }
            };

        // 1. Two-phase slot freeing + Leak L2 multi-entry 4h pacing + 300s CLOSE cooldown + lev_mult cooldown telemetry
        let mut cfg = BacktestConfig {
            max_open_positions: 2,
            min_entry_interval_sec: 150,
            min_position_hold_sec: 0,
            ..BacktestConfig::default()
        };
        cfg.risk_limits.risk_per_trade_equity_pct = 0.0; // isolate weight caps cleanly
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let mut state = SimulationState::new(10_000.0);
        // Asset 3 (higher ID) is currently OPEN, Asset 2 is OPEN -> 2/2 slots used.
        // In Phase 1, Asset 3 receives ACTION_CLOSE (frees 1 slot + inserts 300s cooldown).
        // In Phase 2, Asset 0 and Asset 1 compete for the 1 freed slot (plus Asset 2 stays held):
        // Asset 1 has CAPITULATION_FLUSH priority boost even though Asset 0 has lower asset_id & higher |target_weight|.
        // Wait: make max_open_positions = 3 so BOTH Asset 0 and Asset 1 enter on the same 4h bar (verifying L2)!
        cfg.max_open_positions = 3;
        let open_pos = |pid: i64, aid: i64, px: f64| aegis_core::PositionRecord {
            id: pid,
            asset_id: aid,
            client_order_id: format!("open-{pid}"),
            side: "LONG".to_string(),
            status: "OPEN".to_string(),
            fsm_state: "FILLED_OPEN".to_string(),
            entry_price: px,
            current_price: px,
            exit_price: None,
            requested_quantity: 1.0,
            filled_quantity: 1.0,
            reserved_margin_usdc: 0.0,
            committed_notional_usdc: px,
            portfolio_weight: 0.05,
            s1_weight_contrib: 0.05,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            protective_stop_px: px * 0.96,
            entry_r0: px * 0.04,
            protective_stop_oid: None,
            take_profit_px: px * 1.10,
            take_profit_oid: None,
            highest_price_seen: px,
            lowest_price_seen: px,
            chase_count: 0,
            realized_pnl_usdc: 0.0,
            unrealized_pnl_usdc: 0.0,
            fees_paid_usdc: 0.1,
            funding_accrued_usdc: 0.0,
            slippage_paid_usdc: 0.0,
            exchange_order_id: None,
            created_at_ms: bar_ts - step_4h,
            opened_at_ms: Some(bar_ts - step_4h),
            closed_at_ms: None,
            updated_at_ms: bar_ts - step_4h,
            exit_reason: None,
        };
        state
            .active_positions
            .insert(a2.id, open_pos(1, a2.id, a2.mark_price));
        state
            .active_positions
            .insert(a3.id, open_pos(2, a3.id, a3.mark_price));
        state.next_pos_id = 10;

        // Include a COOLDOWN_BLOCKED with raw_combined_weight = 0.015 (< base min_delta 0.025, even though 0.015*1.85=0.02775 >= 0.025!)
        // Under lev_mult-aware eff_min_delta (0.025 * 1.85 = 0.04625), 0.015 must NOT increment cooldown_blocks!
        let breadth = MarketBreadthSnapshot {
            market_regime_label: "BULL_TREND".to_string(),
            ..Default::default()
        };
        let cycle = SignalCycleOutput {
            signals: vec![
                mk_sig(a0, "OPEN_LONG", 0.08, 0.14, None),
                mk_sig(a1, "OPEN_LONG", 0.06, 0.11, Some("CAPITULATION_FLUSH")),
                mk_sig(a2, "COOLDOWN_BLOCKED", 0.015, 0.0, None),
                mk_sig(a3, "CLOSE", 0.0, 0.0, None),
            ],
            breadth,
            risk_tier: aegis_core::RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.25,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.25,
            total_net_weight: 0.25,
            carry_partner_by_asset: HashMap::new(),
        };
        let ledger = risk_engine.evaluate_ledger(10_000.0, &state.active_positions_snapshot());
        execute_rebalance_actions_with_duration(
            &assets[..4],
            &point_bars,
            &cycle,
            &ledger,
            bar_ts + step_4h,
            step_4h,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        // Phase 1 closed a3 and placed a 300s cooldown; Phase 2 admitted BOTH a1 and a0 on the same 4h bar!
        assert!(!state.active_positions.contains_key(&a3.id));
        assert_eq!(state.closed_positions.len(), 1);
        assert_eq!(
            state.cooldown_until_ms.get(&a3.id).map(|v| v.0),
            Some(bar_ts + step_4h + 300_000),
            "ACTION_CLOSE must apply 300s cooldown"
        );
        assert!(state.active_positions.contains_key(&a0.id));
        assert!(state.active_positions.contains_key(&a1.id));
        assert_eq!(
            state.entry_interval_blocks, 0,
            "4h bar must admit multiple 150s-spaced entries"
        );
        assert_eq!(
            state.cooldown_blocks, 0,
            "0.015 unlevered COOLDOWN_BLOCKED below base min_delta must not inflate cooldown_blocks"
        );
        // Intra-bar cursor advanced by 150s between first and second entry, still <= bar_close_ts_ms
        assert_eq!(state.last_entry_ts_ms, Some(bar_ts + 150_000));

        // 2. Test max_entries_per_bar = 1 + enforce_slot_spread_weight_cap
        let mut cap_cfg = BacktestConfig {
            risk_tier: aegis_core::RiskTier::Extreme,
            max_open_positions: 10,
            max_entries_per_bar: 1,
            enforce_slot_spread_weight_cap: true,
            ..BacktestConfig::default()
        };
        cap_cfg.allocator.risk_tier = aegis_core::RiskTier::Extreme;
        cap_cfg.allocator.max_single_asset_weight = 0.25;
        cap_cfg.risk_limits.risk_tier = aegis_core::RiskTier::Extreme;
        cap_cfg.risk_limits.target_leverage_multiplier = 1.85;
        cap_cfg.risk_limits.max_single_asset_weight = 0.25;
        cap_cfg.risk_limits.risk_per_trade_equity_pct = 0.0;
        let cap_risk = RiskEngine::new(cap_cfg.risk_limits.clone());
        let mut cap_state = SimulationState::new(10_000.0);
        let cap_cycle = SignalCycleOutput {
            signals: vec![
                mk_sig(a0, "OPEN_LONG", 0.20, 0.25, None),
                mk_sig(a1, "OPEN_LONG", 0.20, 0.25, Some("CAPITULATION_FLUSH")),
            ],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.50,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.50,
            total_net_weight: 0.50,
            carry_partner_by_asset: HashMap::new(),
        };
        let cap_ledger = cap_risk.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &assets[..2],
            &point_bars,
            &cap_cycle,
            &cap_ledger,
            bar_ts + step_4h,
            step_4h,
            &cap_cfg,
            &cap_risk,
            &mut cap_state,
        )
        .unwrap();
        // Priority-sorted a1 (CAPITULATION_FLUSH) took the 1 allowed entry, a0 blocked by max_entries_per_bar
        assert!(cap_state.active_positions.contains_key(&a1.id));
        assert!(!cap_state.active_positions.contains_key(&a0.id));
        assert_eq!(cap_state.max_entries_per_bar_blocks, 1);
        // Slot spread cap: (1.85 / 10) * 1.25 = 0.23125 < 0.25
        let placed_w = cap_state.active_positions[&a1.id].portfolio_weight;
        assert!(
            placed_w <= 0.2315 && placed_w > 0.20,
            "Expected slot-spread weight cap <= 0.23125, got {placed_w}"
        );
    }

    #[test]
    fn test_wave2_me2_intrabar_ratchet_pullback_frozen_r0_and_n4_n6_levers() {
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};
        use std::collections::HashSet;

        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let mut btc = assets.remove(0);
        btc.mark_price = 103.5;
        btc.mid_price = 103.5;
        btc.oracle_price = 103.5;
        btc.tick_size = 0.01;
        btc.lot_step_size = 0.01;
        btc.funding_rate_hourly = 0.0005;

        let mut cfg = BacktestConfig {
            maker_first_low_urgency_entries: true,
            maker_only_rest_ttl_ms: 60_000,
            funding_entry_timing_enabled: true,
            funding_entry_defer_min_rate_hourly: 0.0001,
            funding_entry_defer_window_sec: 900,
            enable_funding_hold_cost_gate: false,
            ..BacktestConfig::default()
        };
        cfg.risk_limits.stagnation_time_stop_hours = 0.0;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        // 1. ME-2 & frozen entry_r0: entry=100, initial stop=96 => entry_r0=4.0.
        // Bar goes up to high=107.0 (+1.75R >= 1.60R => locks >= 100 + 1.0*4.0 = 104.0), then closes at 103.5.
        // With 2-step ME-2 evaluation, Step 1 ratchets stop >= 104.0 at high=107.0, and Step 2 stops out at close=103.5!
        let bar_ts = 1_700_000_000_000i64;
        let cur_bar = OhlcvBar {
            id: 1,
            asset_id: btc.id,
            timeframe: "4h".to_string(),
            timestamp_ms: bar_ts,
            open: 100.5,
            high: 107.0,
            low: 100.2, // above initial stop 96.0!
            close: 103.5,
            volume: 10_000_000.0,
            funding_rate: 0.0,
            created_at_ms: bar_ts,
            updated_at_ms: bar_ts,
        };
        let steady_bar = OhlcvBar {
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
            ..cur_bar.clone()
        };
        let mut bars_vec = vec![steady_bar; 19];
        bars_vec.push(cur_bar.clone());
        let mut point_bars = HashMap::new();
        point_bars.insert(btc.id, bars_vec.as_slice());
        let mut cur_bars = HashMap::new();
        cur_bars.insert(btc.id, &cur_bar);

        let mut me2_state = SimulationState::new(10_000.0);
        me2_state.active_positions.insert(
            btc.id,
            aegis_core::PositionRecord {
                id: 1,
                asset_id: btc.id,
                client_order_id: "me2-1".to_string(),
                side: "LONG".to_string(),
                status: "OPEN".to_string(),
                fsm_state: "FILLED_OPEN".to_string(),
                entry_price: 100.0,
                current_price: 100.5,
                exit_price: None,
                requested_quantity: 5.0,
                filled_quantity: 5.0,
                reserved_margin_usdc: 0.0,
                committed_notional_usdc: 500.0,
                portfolio_weight: 0.05,
                s1_weight_contrib: 0.05,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 96.0,
                entry_r0: 4.0,
                protective_stop_oid: None,
                take_profit_px: 120.0,
                take_profit_oid: None,
                highest_price_seen: 101.0,
                lowest_price_seen: 99.5,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.1,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: bar_ts - 14_400_000,
                opened_at_ms: Some(bar_ts - 14_400_000),
                closed_at_ms: None,
                updated_at_ms: bar_ts - 14_400_000,
                exit_reason: None,
            },
        );

        process_intrabar_stops_and_funding(
            &[btc.clone()],
            &point_bars,
            &cur_bars,
            &HashSet::new(),
            bar_ts + 14_400_000,
            14_400_000,
            4.0,
            &cfg,
            &risk_engine,
            &mut me2_state,
        )
        .unwrap();

        assert_eq!(me2_state.stop_out_count, 1);
        assert_eq!(me2_state.closed_positions.len(), 1);
        let closed = &me2_state.closed_positions[0];
        assert_eq!(closed.exit_reason.as_deref(), Some("PROTECTIVE_STOP_LONG"));
        assert!(
            closed.exit_price.unwrap() >= 103.9,
            "ME-2 must settle at ratcheted profit-lock stop >= 104.0, got {:?}",
            closed.exit_price
        );

        // 1b. Frozen entry_r0 propagation: WORKING -> OPEN sets entry_r0, scale-in merge preserves it,
        // and IOC escalation sets entry_r0 from ioc_fill_px.
        let mut r0_state = SimulationState::new(10_000.0);
        r0_state.active_positions.insert(
            btc.id,
            aegis_core::PositionRecord {
                id: 50,
                asset_id: btc.id,
                client_order_id: "w-50".to_string(),
                side: "LONG".to_string(),
                status: "WORKING".to_string(),
                fsm_state: "WORKING_ALO".to_string(),
                entry_price: 100.5,
                current_price: 100.5,
                exit_price: None,
                requested_quantity: 5.0,
                filled_quantity: 0.0,
                reserved_margin_usdc: 502.5,
                committed_notional_usdc: 0.0,
                portfolio_weight: 0.05,
                s1_weight_contrib: 0.05,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 0.0,
                entry_r0: 0.0,
                protective_stop_oid: None,
                take_profit_px: 0.0,
                take_profit_oid: None,
                highest_price_seen: 100.5,
                lowest_price_seen: 100.5,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.0,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: bar_ts,
                opened_at_ms: None,
                closed_at_ms: None,
                updated_at_ms: bar_ts,
                exit_reason: None,
            },
        );
        let fill_bar = OhlcvBar {
            open: 101.0,
            high: 104.0,
            low: 100.2,
            close: 103.0,
            ..cur_bar.clone()
        };
        let mut fill_cur_bars = HashMap::new();
        fill_cur_bars.insert(btc.id, &fill_bar);
        let mut fill_btc = btc.clone();
        fill_btc.mark_price = 103.0;
        let just_opened = fill_working_orders_with_config(
            &[fill_btc.clone()],
            &point_bars,
            &fill_cur_bars,
            bar_ts,
            14_400_000,
            cfg.maker_fee_bps,
            &cfg,
            &risk_engine,
            &mut r0_state,
        )
        .unwrap();
        assert!(just_opened.contains(&btc.id));
        let pos_open = &r0_state.active_positions[&btc.id];
        let frozen_r0 = pos_open.entry_r0;
        let expected_r0 = (pos_open.entry_price - pos_open.protective_stop_px).abs();
        assert!(frozen_r0 > 0.0 && (frozen_r0 - expected_r0).abs() < 1e-8);

        // Scale-in merge preserves frozen entry_r0 even when VWAP entry_price changes
        let mut inc_pos = pos_open.clone();
        inc_pos.id = 51;
        inc_pos.status = "WORKING".to_string();
        inc_pos.entry_price = 103.0;
        inc_pos.requested_quantity = 5.0;
        inc_pos.filled_quantity = 0.0;
        r0_state.pending_increases.insert(btc.id, inc_pos);
        fill_working_orders_with_config(
            &[fill_btc],
            &point_bars,
            &fill_cur_bars,
            bar_ts + 14_400_000,
            14_400_000,
            cfg.maker_fee_bps,
            &cfg,
            &risk_engine,
            &mut r0_state,
        )
        .unwrap();
        let merged = &r0_state.active_positions[&btc.id];
        assert!((merged.filled_quantity - 10.0).abs() < 1e-8);
        assert!(merged.entry_price > 101.0); // VWAP shifted up
        assert!(
            (merged.entry_r0 - frozen_r0).abs() < 1e-9,
            "Scale-in merge must preserve frozen entry_r0"
        );

        // IOC escalation freezes entry_r0 from ioc_fill_px
        let mut ioc_r0_state = SimulationState::new(10_000.0);
        ioc_r0_state.initial_limit_price_by_pid.insert(60, 103.5);
        ioc_r0_state.active_positions.insert(
            btc.id,
            aegis_core::PositionRecord {
                id: 60,
                asset_id: btc.id,
                client_order_id: "ioc-60".to_string(),
                side: "LONG".to_string(),
                status: "WORKING".to_string(),
                fsm_state: "CHASING_ALO".to_string(),
                entry_price: 103.5,
                current_price: 103.5,
                exit_price: None,
                requested_quantity: 5.0,
                filled_quantity: 0.0,
                reserved_margin_usdc: 517.5,
                committed_notional_usdc: 0.0,
                portfolio_weight: 0.05,
                s1_weight_contrib: 0.05,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 0.0,
                entry_r0: 0.0,
                protective_stop_oid: None,
                take_profit_px: 0.0,
                take_profit_oid: None,
                highest_price_seen: 103.5,
                lowest_price_seen: 103.5,
                chase_count: 5,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.0,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: bar_ts,
                opened_at_ms: None,
                closed_at_ms: None,
                updated_at_ms: bar_ts,
                exit_reason: None,
            },
        );
        let ioc_hold = SignalCycleOutput {
            signals: vec![SleeveSignalInput {
                asset_id: btc.id,
                symbol: btc.symbol.clone(),
                coin: btc.coin.clone(),
                mark_price: btc.mark_price,
                day_volume_usdc: btc.day_volume_usdc,
                funding_rate_hourly: 0.0,
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.2,
                s1_carry_score: 0.0,
                s2_trend_alignment: 1,
                s2_vol_surge_ratio: 1.0,
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s1_carry_mom: 0.05,
                w_s2_trend_breakout: 0.0,
                w_s3_event_reversion: 0.0,
                raw_combined_weight: 0.05,
                target_weight: 0.05,
                current_weight: 0.05,
                delta_weight: 0.0,
                event_trigger: None,
                rebalance_action: "HOLD".to_string(),
            }],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.05,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.05,
            total_net_weight: 0.05,
            carry_partner_by_asset: HashMap::new(),
        };
        let ioc_ledger = risk_engine.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &[btc.clone()],
            &point_bars,
            &ioc_hold,
            &ioc_ledger,
            bar_ts + 14_400_000,
            14_400_000,
            &BacktestConfig::default(),
            &risk_engine,
            &mut ioc_r0_state,
        )
        .unwrap();
        let ioc_open = &ioc_r0_state.active_positions[&btc.id];
        assert_eq!(ioc_open.status, "OPEN");
        assert!(
            ioc_open.entry_r0 > 0.0
                && (ioc_open.entry_r0 - (ioc_open.entry_price - ioc_open.protective_stop_px).abs())
                    .abs()
                    < 1e-8
        );

        // 2. N6 funding timing deferral: 300s before UTC hour boundary (1_700_002_800_000 - 300_000 = 1_700_002_500_000)
        let pre_hour_ts = 1_700_002_500_000i64;
        assert_eq!(3_600_000 - pre_hour_ts.rem_euclid(3_600_000), 300_000);
        let sig_long = SignalCycleOutput {
            signals: vec![SleeveSignalInput {
                asset_id: btc.id,
                symbol: btc.symbol.clone(),
                coin: btc.coin.clone(),
                mark_price: btc.mark_price,
                day_volume_usdc: btc.day_volume_usdc,
                funding_rate_hourly: btc.funding_rate_hourly,
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.2,
                s1_carry_score: 0.0,
                s2_trend_alignment: 1,
                s2_vol_surge_ratio: 1.0,
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s1_carry_mom: 0.10,
                w_s2_trend_breakout: 0.0,
                w_s3_event_reversion: 0.0,
                raw_combined_weight: 0.06,
                target_weight: 0.10,
                current_weight: 0.0,
                delta_weight: 0.10,
                event_trigger: None,
                rebalance_action: "OPEN_LONG".to_string(),
            }],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.10,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.10,
            total_net_weight: 0.10,
            carry_partner_by_asset: HashMap::new(),
        };
        let mut n6_state = SimulationState::new(10_000.0);
        let n6_ledger = risk_engine.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &[btc.clone()],
            &point_bars,
            &sig_long,
            &n6_ledger,
            pre_hour_ts,
            60_000,
            &cfg,
            &risk_engine,
            &mut n6_state,
        )
        .unwrap();
        assert_eq!(n6_state.funding_defer_blocks, 1);
        assert!(n6_state.active_positions.is_empty());

        // 3. N4 maker-first low-urgency rest: after UTC hour boundary (1_700_002_860_000), entry is placed as MakerOnly.
        // Resting through max_alo_chase_ticks without filling must NOT escalate to IOC, and expires cleanly at TTL.
        let post_hour_ts = 1_700_002_860_000i64;
        execute_rebalance_actions_with_duration(
            &[btc.clone()],
            &point_bars,
            &sig_long,
            &n6_ledger,
            post_hour_ts,
            60_000,
            &cfg,
            &risk_engine,
            &mut n6_state,
        )
        .unwrap();
        let placed_pid = n6_state.active_positions[&btc.id].id;
        assert!(n6_state.maker_only_pids.contains(&placed_pid));

        let mut hold_sig = sig_long.clone();
        hold_sig.signals[0].rebalance_action = "HOLD".to_string();
        hold_sig.signals[0].current_weight = n6_state.active_positions[&btc.id].portfolio_weight;
        n6_state
            .active_positions
            .get_mut(&btc.id)
            .unwrap()
            .chase_count = 10; // well past max_alo_chase_ticks = 3

        // Within TTL (+20_000ms < 60_000ms): remains WORKING as MAKER_RESTING with 0 IOC escalations
        execute_rebalance_actions_with_duration(
            &[btc.clone()],
            &point_bars,
            &hold_sig,
            &n6_ledger,
            post_hour_ts + 20_000,
            20_000,
            &cfg,
            &risk_engine,
            &mut n6_state,
        )
        .unwrap();
        assert_eq!(n6_state.ioc_escalations, 0);
        assert_eq!(n6_state.active_positions[&btc.id].status, "WORKING");
        assert_eq!(
            n6_state.active_positions[&btc.id].fsm_state,
            "MAKER_RESTING"
        );

        // Past TTL (+60_000ms >= 60_000ms): cleanly cancels without IOC or chase abort
        execute_rebalance_actions_with_duration(
            &[btc],
            &point_bars,
            &hold_sig,
            &n6_ledger,
            post_hour_ts + 60_000,
            40_000,
            &cfg,
            &risk_engine,
            &mut n6_state,
        )
        .unwrap();
        assert_eq!(n6_state.ioc_escalations, 0);
        assert_eq!(n6_state.chase_abort_count, 0);
        assert!(!n6_state.active_positions.contains_key(&1));
    }

    #[test]
    fn test_wave2_report_decomposition_slicing_walk_forward_folds_and_sensitivity_grid() {
        // 1. Report long/short + regime + exit_reason decomposition
        let mut rep_state = SimulationState::new(10_000.0);
        let t0 = 1_700_000_000_000i64;
        rep_state.equity_curve.push(aegis_core::PortfolioSnapshot {
            id: 1,
            total_equity_usdc: 10_050.0,
            uncapped_equity_usdc: 10_050.0,
            available_cash_usdc: 9_000.0,
            reserved_order_cash_usdc: 0.0,
            committed_notional_usdc: 1_000.0,
            net_notional_usdc: 1_000.0,
            gross_leverage_x: 0.1,
            net_leverage_x: 0.1,
            market_beta_exposure: 0.1,
            market_breadth_bull: 0.70,
            market_regime_label: "BULL_EXPANSION".to_string(),
            risk_tier: "extreme".to_string(),
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.1,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            working_order_count: 0,
            open_long_count: 1,
            open_short_count: 0,
            eligible_coin_count: 8,
            created_at_ms: t0,
            updated_at_ms: t0,
        });
        rep_state.equity_curve.push(aegis_core::PortfolioSnapshot {
            id: 2,
            market_breadth_bull: 0.38,
            market_regime_label: "DEFENSIVE_CHOP".to_string(),
            created_at_ms: t0 + 14_400_000,
            updated_at_ms: t0 + 14_400_000,
            ..rep_state.equity_curve[0].clone()
        });
        let mk_closed = |id: i64, side: &str, pnl: f64, open_ts: i64, reason: &str| {
            aegis_core::PositionRecord {
                id,
                asset_id: id,
                client_order_id: format!("c-{id}"),
                side: side.to_string(),
                status: "CLOSED".to_string(),
                fsm_state: "CLOSED".to_string(),
                entry_price: 100.0,
                current_price: 100.0,
                exit_price: Some(105.0),
                requested_quantity: 1.0,
                filled_quantity: 1.0,
                reserved_margin_usdc: 0.0,
                committed_notional_usdc: 0.0,
                portfolio_weight: 0.05,
                s1_weight_contrib: 0.05,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 96.0,
                entry_r0: 4.0,
                protective_stop_oid: None,
                take_profit_px: 112.0,
                take_profit_oid: None,
                highest_price_seen: 105.0,
                lowest_price_seen: 99.0,
                chase_count: 0,
                realized_pnl_usdc: pnl,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.2,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: open_ts,
                opened_at_ms: Some(open_ts),
                closed_at_ms: Some(open_ts + 14_400_000),
                updated_at_ms: open_ts + 14_400_000,
                exit_reason: Some(reason.to_string()),
            }
        };
        rep_state
            .entry_regime_by_pid
            .insert(1, "BULL_EXPANSION".to_string());
        rep_state
            .entry_regime_by_pid
            .insert(2, "DEFENSIVE_CHOP".to_string());
        rep_state
            .closed_positions
            .push(mk_closed(1, "LONG", 120.0, t0, "TAKE_PROFIT_LONG"));
        rep_state.closed_positions.push(mk_closed(
            2,
            "SHORT",
            -40.0,
            t0 + 14_400_000,
            "STAGNATION_TIME_STOP_SHORT",
        ));

        let rep =
            compute_backtest_report(&BacktestConfig::default(), "4h".to_string(), 2, rep_state);
        assert_eq!(rep.long_trades, 1);
        assert!((rep.long_win_rate - 100.0).abs() < 1e-6);
        assert!((rep.long_pnl_usdc - 120.0).abs() < 1e-6);
        assert_eq!(rep.short_trades, 1);
        assert!((rep.short_win_rate - 0.0).abs() < 1e-6);
        assert!((rep.short_pnl_usdc - (-40.0)).abs() < 1e-6);
        assert_eq!(rep.regime_breakdown["BULL_EXPANSION"].bars, 1);
        assert_eq!(rep.regime_breakdown["BULL_EXPANSION"].trades, 1);
        assert!((rep.regime_breakdown["BULL_EXPANSION"].long_pnl_usdc - 120.0).abs() < 1e-6);
        assert_eq!(rep.regime_breakdown["DEFENSIVE_CHOP"].trades, 1);
        assert!((rep.regime_breakdown["DEFENSIVE_CHOP"].short_pnl_usdc - (-40.0)).abs() < 1e-6);
        assert_eq!(rep.exit_reason_breakdown["TAKE_PROFIT_LONG"].count, 1);
        assert_eq!(rep.exit_reason_breakdown["TAKE_PROFIT_LONG"].wins, 1);
        assert_eq!(
            rep.exit_reason_breakdown["STAGNATION_TIME_STOP_SHORT"].wins,
            0
        );

        // 2. Window slicing + walk-forward folds + 3x3 sensitivity grid on canonical dataset
        let (assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(28, 24);
        let full_ds = HistoricalDataset {
            source: "synthetic".to_string(),
            timeframe: "4h".to_string(),
            eval_start_ms: None,
            eval_end_ms: None,
            assets,
            bars_by_asset,
        };
        let timeline = collect_timeline_timestamps(&full_ds.bars_by_asset);
        let slice_start = timeline[24];
        let slice_end = slice_start + 7 * 86_400_000;
        let sliced = slice_dataset_window(&full_ds, Some(slice_start), Some(slice_end)).unwrap();
        let engine = BacktestEngine::new(BacktestConfig {
            days: 28,
            warmup_bars: 24,
            ..BacktestConfig::default()
        });
        let sliced_rep = engine.run_dataset(&sliced).unwrap();
        assert_eq!(sliced_rep.bars_evaluated, 42);
        assert_eq!(sliced_rep.days_evaluated, 7);

        let wf = engine.run_walk_forward_folds(&full_ds, 2, 14, 7).unwrap();
        assert_eq!(wf.folds.len(), 2);
        assert_eq!(wf.folds[0].test_report.days_evaluated, 7);
        assert_eq!(wf.folds[1].test_report.days_evaluated, 7);
        assert!(wf.folds[0].test_end_ms <= wf.folds[1].test_start_ms);

        let grid = engine.run_sensitivity_grid(&sliced).unwrap();
        assert_eq!(grid.cells.len(), 9);
        assert_eq!(grid.stagnation_hours_axis, vec![12.0, 16.0, 24.0]);
        assert_eq!(grid.risk_per_trade_pct_axis, vec![0.015, 0.020, 0.025]);

        // 3. Direct BacktestConfig struct callers must sync max_open_positions & wall_clock_normalize_indicators
        let direct_engine = BacktestEngine::new(BacktestConfig {
            max_open_positions: 12,
            wall_clock_normalize_indicators: false,
            ..BacktestConfig::default()
        });
        let sig_eng = direct_engine.build_signal_engine();
        assert_eq!(sig_eng.config.max_open_positions, 12);
        assert!(!sig_eng.config.wall_clock_normalize_indicators);
    }

    #[test]
    fn test_chop_carry_rv_pair_walk_forward_activation_tp_sl_and_held_context() {
        let base_ts = 1_700_000_000_000i64;
        let hour_ms = 3_600_000i64;
        let specs = [
            (1i64, "CHOPL1", 94.0_f64, -0.00025_f64),
            (2i64, "CHOPL2", 95.0_f64, -0.00020_f64),
            (3i64, "CHOPS1", 106.0_f64, 0.00025_f64),
            (4i64, "CHOPS2", 105.0_f64, 0.00020_f64),
        ];

        let mut assets = Vec::with_capacity(4);
        let mut bars_by_asset: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();

        for &(id, coin, target_px, funding) in &specs {
            assets.push(ExchangeAsset {
                id,
                symbol: format!("{coin}-USDC"),
                coin: coin.to_string(),
                asset_index: id as u32,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: 100.0,
                mid_price: 100.0,
                oracle_price: 100.0,
                funding_rate_hourly: funding,
                day_volume_usdc: 25_000_000.0,
                open_interest_usdc: 25_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: false,
                created_at_ms: base_ts,
                updated_at_ms: base_ts,
            });

            let mut series: Vec<OhlcvBar> = Vec::with_capacity(28);
            for i in 0..28usize {
                let ts = base_ts + (i as i64) * hour_ms;
                let (open, high, low, close) = if i < 24 {
                    let prev = if i == 0 { 100.0 } else { series[i - 1].close };
                    let c = if i % 2 == 0 { 99.0 } else { 101.0 };
                    (prev, prev.max(c) * 1.008, prev.min(c) * 0.992, c)
                } else if i == 24 {
                    let prev = series[23].close;
                    (
                        prev,
                        prev.max(target_px) * 1.002,
                        prev.min(target_px) * 0.998,
                        target_px,
                    )
                } else if i == 25 {
                    // Bar 25 fills working limit orders placed at bar 24 close (`target_px`) without hitting 2.0% TP or 2.6% SL
                    (target_px, target_px * 1.002, target_px * 0.998, target_px)
                } else if i == 26 && id == 1 {
                    // Long L1 hits exact 2.0% TP (`94.0 * 1.020 = 95.88`), well below standard 1.25R TP (>= 3.25%)
                    (94.1, 96.10, 94.05, 96.00)
                } else if i == 26 && id == 3 {
                    // Short S1 hits exact 2.6% SL (`106.0 * 1.026 = 108.76`)
                    (106.1, 108.90, 106.05, 108.85)
                } else {
                    (target_px, target_px * 1.002, target_px * 0.998, target_px)
                };
                series.push(OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: id,
                    timeframe: "1h".to_string(),
                    timestamp_ms: ts,
                    open,
                    high,
                    low,
                    close,
                    volume: 50_000.0,
                    funding_rate: funding,
                    created_at_ms: ts,
                    updated_at_ms: ts,
                });
            }
            bars_by_asset.insert(id, series);
        }

        let mut cfg = BacktestConfig {
            days: 5,
            warmup_bars: 24,
            timeframe: "1h".to_string(),
            slippage_bps: 0.0,
            ..BacktestConfig::default()
        };
        cfg.allocator.chop_carry_rv.execution_mode = ExecutionMode::Live;
        let engine = BacktestEngine::new(cfg);
        let report = engine.run_walk_forward(&assets, &bars_by_asset).unwrap();

        assert!(
            report.regime_breakdown.contains_key("ROTATIONAL_CHOP"),
            "Expected ROTATIONAL_CHOP regime activation on low-ER multi-asset dataset, got {:?}",
            report.regime_breakdown.keys().collect::<Vec<_>>()
        );
        assert!(
            report.equity_curve.iter().any(|snap| {
                snap.market_regime_label == "ROTATIONAL_CHOP"
                    && snap.open_long_count == 2
                    && snap.open_short_count == 2
                    && snap.s3_gross_weight >= 0.59
                    && snap.s1_gross_weight == 0.0
                    && snap.s2_gross_weight == 0.0
            }),
            "Expected matched 2L+2S open chop legs under ROTATIONAL_CHOP in equity curve"
        );
        assert!(
            report.long_trades >= 1 && report.short_trades >= 1,
            "Expected matched Long and Short chop trades, got long={} short={}",
            report.long_trades,
            report.short_trades
        );

        let l1_tp = report
            .closed_positions
            .iter()
            .find(|p| p.asset_id == 1 && p.exit_reason.as_deref() == Some("TAKE_PROFIT_LONG"))
            .expect("Expected L1 to exit via TAKE_PROFIT_LONG at 2.0% TP");
        assert!(l1_tp.s3_weight_contrib > 0.0);
        assert_eq!(l1_tp.s1_weight_contrib, 0.0);
        assert_eq!(l1_tp.s2_weight_contrib, 0.0);
        assert!(
            (l1_tp.take_profit_px - 94.0 * 1.020).abs() <= 0.02,
            "Expected exact 2.0% TP (~95.88), got {}",
            l1_tp.take_profit_px
        );
        assert!(
            (l1_tp.protective_stop_px - 94.0 * 0.974).abs() <= 0.02,
            "Expected exact 2.6% SL (~91.56), got {}",
            l1_tp.protective_stop_px
        );
        assert!(
            (l1_tp.exit_price.unwrap() - 95.88).abs() <= 0.02,
            "Expected L1 TP fill at ~95.88, got {:?}",
            l1_tp.exit_price
        );

        let s1_sl = report
            .closed_positions
            .iter()
            .find(|p| p.asset_id == 3 && p.exit_reason.as_deref() == Some("PROTECTIVE_STOP_SHORT"))
            .expect("Expected S1 to exit via PROTECTIVE_STOP_SHORT at 2.6% SL");
        assert!(s1_sl.s3_weight_contrib < 0.0);
        assert_eq!(s1_sl.s1_weight_contrib, 0.0);
        assert_eq!(s1_sl.s2_weight_contrib, 0.0);
        assert!(
            (s1_sl.protective_stop_px - 106.0 * 1.026).abs() <= 0.02,
            "Expected exact 2.6% SL (~108.76), got {}",
            s1_sl.protective_stop_px
        );
        assert!(
            (s1_sl.take_profit_px - 106.0 * 0.980).abs() <= 0.02,
            "Expected exact 2.0% TP (~103.88), got {}",
            s1_sl.take_profit_px
        );

        // Verify build_held_position_contexts sets opened_at_ms and is_chop_pair accurately
        let mut chop_pids = HashSet::new();
        chop_pids.insert(l1_tp.id);
        let mut open_chop = l1_tp.clone();
        open_chop.status = "OPEN".to_string();
        open_chop.committed_notional_usdc = 2_000.0;
        open_chop.current_price = 94.0;
        open_chop.filled_quantity = 2_000.0 / 94.0;
        let mut open_non_chop = s1_sl.clone();
        open_non_chop.id = 999;
        open_non_chop.status = "OPEN".to_string();
        open_non_chop.committed_notional_usdc = 2_000.0;
        open_non_chop.current_price = 106.0;
        open_non_chop.filled_quantity = 2_000.0 / 106.0;
        let ctxs = build_held_position_contexts(
            &[open_chop.clone(), open_non_chop],
            &chop_pids,
            &HashSet::new(),
            10_000.0,
        );
        assert!(ctxs[&1].is_chop_pair);
        assert_eq!(ctxs[&1].opened_at_ms, open_chop.opened_at_ms.unwrap());
        assert!(!ctxs[&3].is_chop_pair);
    }

    #[test]
    fn test_chop_carry_rv_pair_settlement_hedge_bypass_ioc_early_loser_and_stagnation() {
        use crate::settlement::{
            fill_working_orders_with_config, process_intrabar_stops_and_funding,
        };
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};

        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let mk_asset =
            |base: &ExchangeAsset, id: i64, sym: &str, px: f64, funding: f64, vol: f64| {
                let mut a = base.clone();
                a.id = id;
                a.symbol = format!("{sym}-USDC");
                a.coin = sym.to_string();
                a.mark_price = px;
                a.mid_price = px;
                a.oracle_price = px;
                a.tick_size = 0.01;
                a.lot_step_size = 0.01;
                a.funding_rate_hourly = funding;
                a.day_volume_usdc = vol;
                a
            };
        let a1 = mk_asset(&assets[0], 1, "CHOP1", 100.0, -0.00030, 50_000_000.0);
        // Adverse funding (+0.00020 when Short -> (-1)*(-0.00020) > 0) triggers N6 for non-hedge, bypassed by hedge leg!
        let a2 = mk_asset(&assets[0], 2, "CHOP2", 100.0, -0.00020, 40_000_000.0);
        let a3 = mk_asset(&assets[0], 3, "CHOP3", 100.0, 0.0, 30_000_000.0);
        assets = vec![a1.clone(), a2.clone(), a3.clone()];

        // Build high-ATR 1m bars (~10% range per bar) so standard ATR SL/TP would diverge sharply from 2.6%/2.0%
        let pre_hour_ts = 1_700_002_500_000i64; // 300s before UTC hour boundary (inside 900s N6 window)
        let mut high_atr_bars: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for &aid in &[1i64, 2, 3] {
            let mut v = Vec::with_capacity(20);
            for i in 0..20usize {
                let ts = pre_hour_ts - (19 - i as i64) * 60_000;
                v.push(OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: aid,
                    timeframe: "1m".to_string(),
                    timestamp_ms: ts,
                    open: 100.0,
                    high: 105.0,
                    low: 95.0,
                    close: 100.0,
                    volume: 10_000_000.0,
                    funding_rate: 0.0,
                    created_at_ms: ts,
                    updated_at_ms: ts,
                });
            }
            high_atr_bars.insert(aid, v);
        }
        let point_bars: HashMap<i64, &[OhlcvBar]> = high_atr_bars
            .iter()
            .map(|(&id, v)| (id, v.as_slice()))
            .collect();

        let cfg = BacktestConfig {
            timeframe: "1m".to_string(),
            min_entry_interval_sec: 150, // > 60s 1m bar duration!
            min_position_hold_sec: 900,
            maker_first_low_urgency_entries: true,
            maker_only_rest_ttl_ms: 60_000,
            funding_entry_timing_enabled: true,
            funding_entry_defer_min_rate_hourly: 0.0001,
            funding_entry_defer_window_sec: 900,
            max_alo_chase_ticks: 2,
            slippage_bps: 0.0,
            ..BacktestConfig::default()
        };
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());
        let mut state = SimulationState::new(10_000.0);
        let ledger = risk_engine.evaluate_ledger(10_000.0, &[]);

        let mk_chop_sig = |asset: &ExchangeAsset, w: f64, action: &str| SleeveSignalInput {
            asset_id: asset.id,
            symbol: asset.symbol.clone(),
            coin: asset.coin.clone(),
            mark_price: asset.mark_price,
            day_volume_usdc: asset.day_volume_usdc,
            funding_rate_hourly: asset.funding_rate_hourly,
            annualized_vol: 0.5,
            market_beta: 1.0,
            s1_mom_score: 0.0,
            s1_carry_score: 0.0,
            s2_trend_alignment: 0,
            s2_vol_surge_ratio: 1.0,
            s3_funding_zscore: 0.0,
            s3_flush_atr_mult: 0.0,
            w_s1_carry_mom: 0.0,
            w_s2_trend_breakout: 0.0,
            w_s3_event_reversion: w / 1.85,
            raw_combined_weight: w / 1.85,
            target_weight: w,
            current_weight: 0.0,
            delta_weight: w,
            event_trigger: Some(aegis_signals::TRIGGER_CHOP_CARRY_RV_PAIR.to_string()),
            rebalance_action: action.to_string(),
        };

        let cycle_entries = SignalCycleOutput {
            signals: vec![
                mk_chop_sig(&a1, 0.20, "OPEN_LONG"),
                mk_chop_sig(&a2, -0.20, "OPEN_SHORT"),
                mk_chop_sig(&a3, 0.20, "OPEN_LONG"),
            ],
            breadth: aegis_signals::MarketBreadthSnapshot {
                market_regime_label: "ROTATIONAL_CHOP".to_string(),
                ..MarketBreadthSnapshot::default()
            },
            risk_tier: aegis_core::RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.0,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.60,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.60,
            total_net_weight: 0.20,
            carry_partner_by_asset: HashMap::new(),
        };

        // 1. Place Leg 1 (Long a1), Leg 2 hedge (Short a2), and unpaired Leg 3 (Long a3) in one 1m bar
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle_entries,
            &ledger,
            pre_hour_ts,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        assert!(state.active_positions.contains_key(&1), "Leg 1 must enter");
        assert!(
            state.active_positions.contains_key(&2),
            "Leg 2 hedge must bypass 150s interval_ms and N6 adverse-funding defer on 1m bar"
        );
        assert!(
            !state.active_positions.contains_key(&3),
            "Unpaired Leg 3 after balanced hedge must be blocked by 150s interval_ms on 1m bar"
        );
        assert_eq!(state.entry_interval_blocks, 1);
        assert_eq!(state.funding_defer_blocks, 0);

        let p1 = &state.active_positions[&1];
        let p2 = &state.active_positions[&2];
        let p1_id = p1.id;
        let p2_id = p2.id;
        assert!(state.chop_position_pids.contains(&p1_id));
        assert!(state.chop_position_pids.contains(&p2_id));
        assert!(
            state.maker_only_pids.contains(&p1_id),
            "Leg 1 remains MakerOnly when maker_first_low_urgency_entries=true"
        );
        assert!(
            !state.maker_only_pids.contains(&p2_id),
            "Leg 2 hedge must be exempt from MakerOnly so it escalates to IOC"
        );
        assert!(
            (p1.take_profit_px - p1.entry_price * 1.020).abs() <= 0.02,
            "Chop sizing must preserve 2.0% TP despite high ATR, got {}",
            p1.take_profit_px
        );
        assert!(
            (p1.protective_stop_px - p1.entry_price * 0.974).abs() <= 0.02,
            "Chop sizing must preserve 2.6% SL despite high ATR, got {}",
            p1.protective_stop_px
        );

        // 2. Fill Leg 1 passively; keep Leg 2 resting for max_alo_chase_ticks so Leg 2 escalates to IOC with 2.0%/2.6% TP/SL
        let fill_bar_1 = OhlcvBar {
            high: p1.entry_price + 0.01,
            low: p1.entry_price - 0.01,
            ..high_atr_bars[&1][19].clone()
        };
        let mut cur_bars_fill = HashMap::new();
        cur_bars_fill.insert(1i64, &fill_bar_1);
        let opened = fill_working_orders_with_config(
            std::slice::from_ref(&a1),
            &point_bars,
            &cur_bars_fill,
            pre_hour_ts + 60_000,
            60_000,
            cfg.maker_fee_bps,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(opened.contains(&1));
        assert_eq!(state.active_positions[&1].status, "OPEN");
        assert!(
            (state.active_positions[&1].take_profit_px
                - state.active_positions[&1].entry_price * 1.020)
                .abs()
                <= 0.02
        );
        assert!(
            (state.active_positions[&1].protective_stop_px
                - state.active_positions[&1].entry_price * 0.974)
                .abs()
                <= 0.02
        );

        state.active_positions.get_mut(&2).unwrap().chase_count = 2;
        let hold_s2 = SignalCycleOutput {
            signals: vec![mk_chop_sig(&a2, -0.20, "HOLD")],
            ..cycle_entries.clone()
        };
        let cur_ledger = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            std::slice::from_ref(&a2),
            &point_bars,
            &hold_s2,
            &cur_ledger,
            pre_hour_ts + 60_000,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.ioc_escalations, 1);
        let p2_open = &state.active_positions[&2];
        assert_eq!(p2_open.status, "OPEN");
        assert!(
            (p2_open.take_profit_px - p2_open.entry_price * 0.980).abs() <= 0.02,
            "IOC-escalated chop leg must preserve 2.0% TP, got {}",
            p2_open.take_profit_px
        );
        assert!(
            (p2_open.protective_stop_px - p2_open.entry_price * 1.026).abs() <= 0.02,
            "IOC-escalated chop leg must preserve 2.6% SL, got {}",
            p2_open.protective_stop_px
        );

        // 3. Early-loser hold bypass must be disabled for chop positions within min_position_hold_sec (900s)
        let mut stressed_a1 = a1.clone();
        stressed_a1.mark_price = state.active_positions[&1].entry_price * 0.97;
        let close_a1 = SignalCycleOutput {
            signals: vec![mk_chop_sig(&stressed_a1, 0.0, "CLOSE")],
            ..cycle_entries.clone()
        };
        execute_rebalance_actions_with_duration(
            &[stressed_a1],
            &point_bars,
            &close_a1,
            &cur_ledger,
            pre_hour_ts + 240_000,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(
            state.active_positions.contains_key(&1),
            "Chop leg must not be early-loser invalidated inside min_position_hold_sec"
        );

        // 4. Stagnation time-stop after 19h (> 18h): carry-earning a1 (-0.00030) stays OPEN, non-carry a2 (0.0) exits & cleans pid
        let mut flat_a1 = a1.clone();
        flat_a1.mark_price = state.active_positions[&1].entry_price;
        flat_a1.funding_rate_hourly = -0.00030;
        let mut flat_a2 = a2.clone();
        flat_a2.mark_price = state.active_positions[&2].entry_price;
        flat_a2.funding_rate_hourly = 0.0;
        let stag_bar_1 = OhlcvBar {
            open: flat_a1.mark_price,
            high: flat_a1.mark_price + 0.01,
            low: flat_a1.mark_price - 0.01,
            close: flat_a1.mark_price,
            ..high_atr_bars[&1][19].clone()
        };
        let stag_bar_2 = OhlcvBar {
            open: flat_a2.mark_price,
            high: flat_a2.mark_price + 0.01,
            low: flat_a2.mark_price - 0.01,
            close: flat_a2.mark_price,
            ..high_atr_bars[&2][19].clone()
        };
        let mut cur_stag_bars = HashMap::new();
        cur_stag_bars.insert(1i64, &stag_bar_1);
        cur_stag_bars.insert(2i64, &stag_bar_2);
        process_intrabar_stops_and_funding(
            &[flat_a1, flat_a2],
            &point_bars,
            &cur_stag_bars,
            &HashSet::new(),
            pre_hour_ts + 60_000 + 19 * 3_600_000,
            60_000,
            1.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(
            state.active_positions.contains_key(&1) && state.chop_position_pids.contains(&p1_id),
            "Carry-earning chop leg must be exempt from 18h stagnation time-stop"
        );
        assert!(
            !state.active_positions.contains_key(&2) && !state.chop_position_pids.contains(&p2_id),
            "Non-carry chop leg must trigger stagnation time-stop at >=18h and remove pid"
        );
        assert_eq!(state.stagnation_stop_count, 1);

        // 5. Working MakerOnly expiry cleans up chop_position_pids
        let exp_ts = pre_hour_ts + 20 * 3_600_000;
        let open_a3 = SignalCycleOutput {
            signals: vec![mk_chop_sig(&a3, 0.20, "OPEN_LONG")],
            ..cycle_entries.clone()
        };
        execute_rebalance_actions_with_duration(
            std::slice::from_ref(&a3),
            &point_bars,
            &open_a3,
            &risk_engine.evaluate_ledger(
                state.realized_cash_equity,
                &state.active_positions_snapshot(),
            ),
            exp_ts,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        let p3_id = state.active_positions[&3].id;
        assert!(state.chop_position_pids.contains(&p3_id));
        let hold_a3 = SignalCycleOutput {
            signals: vec![mk_chop_sig(&a3, 0.20, "HOLD")],
            ..cycle_entries.clone()
        };
        execute_rebalance_actions_with_duration(
            std::slice::from_ref(&a3),
            &point_bars,
            &hold_a3,
            &risk_engine.evaluate_ledger(
                state.realized_cash_equity,
                &state.active_positions_snapshot(),
            ),
            exp_ts + cfg.maker_only_rest_ttl_ms,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(!state.active_positions.contains_key(&3));
        assert!(!state.chop_position_pids.contains(&p3_id));

        // 6. Balancing chop hedge leg receives +2 candidate sort priority over higher-weight/volume non-hedge
        let mut prio_a3_asset = a3;
        prio_a3_asset.day_volume_usdc = 90_000_000.0;
        let mut prio_a2_asset = a2;
        prio_a2_asset.day_volume_usdc = 10_000_000.0;
        let mut high_w_non_hedge = mk_chop_sig(&prio_a3_asset, 0.25, "OPEN_LONG");
        high_w_non_hedge.event_trigger = None;
        high_w_non_hedge.w_s1_carry_mom = 0.25 / 1.85;
        high_w_non_hedge.w_s3_event_reversion = 0.0;
        let balancing_hedge = mk_chop_sig(&prio_a2_asset, -0.20, "OPEN_SHORT");
        let prio_cycle = SignalCycleOutput {
            signals: vec![high_w_non_hedge, balancing_hedge],
            ..cycle_entries
        };
        let mut cap1_cfg = cfg;
        cap1_cfg.max_entries_per_bar = 1;
        execute_rebalance_actions_with_duration(
            &[prio_a2_asset, prio_a3_asset],
            &point_bars,
            &prio_cycle,
            &risk_engine.evaluate_ledger(
                state.realized_cash_equity,
                &state.active_positions_snapshot(),
            ),
            exp_ts + cap1_cfg.maker_only_rest_ttl_ms + 300_000,
            60_000,
            &cap1_cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(
            state.active_positions.contains_key(&2),
            "Balancing chop hedge leg must win +2 sort priority under max_entries_per_bar=1"
        );
        assert!(!state.active_positions.contains_key(&3));
    }

    #[test]
    fn test_run_dataset_mainnet_enforces_live_chop_oi_and_funding_gates() {
        let base_ts = 1_700_000_000_000i64;
        let hour_ms = 3_600_000i64;
        // Assets 5 (low OI $4M < $15M) & 6 (distressed funding 8 bps/hr > 6 bps/hr) have the strongest
        // dispersion/carry scores so Testnet admits them, whereas Mainnet Live gates must exclude both.
        let specs = [
            (1i64, "T1L1", 94.5_f64, -0.00025_f64, 25_000_000.0_f64),
            (2i64, "T1L2", 95.5_f64, -0.00020_f64, 25_000_000.0_f64),
            (3i64, "T1S1", 105.5_f64, 0.00025_f64, 25_000_000.0_f64),
            (4i64, "T1S2", 104.5_f64, 0.00020_f64, 25_000_000.0_f64),
            (5i64, "LOWOI", 91.0_f64, -0.00025_f64, 4_000_000.0_f64),
            (6i64, "DISTR", 109.0_f64, 0.00080_f64, 30_000_000.0_f64),
        ];

        let mut assets = Vec::with_capacity(specs.len());
        let mut bars_by_asset: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for &(id, coin, target_px, funding, oi) in &specs {
            assets.push(ExchangeAsset {
                id,
                symbol: format!("{coin}-USDC"),
                coin: coin.to_string(),
                asset_index: id as u32,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: 100.0,
                mid_price: 100.0,
                oracle_price: 100.0,
                funding_rate_hourly: funding,
                day_volume_usdc: 25_000_000.0,
                open_interest_usdc: oi,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: false,
                created_at_ms: base_ts,
                updated_at_ms: base_ts,
            });

            let mut series: Vec<OhlcvBar> = Vec::with_capacity(28);
            for i in 0..28usize {
                let ts = base_ts + (i as i64) * hour_ms;
                let (open, high, low, close) = if i < 24 {
                    let prev = if i == 0 { 100.0 } else { series[i - 1].close };
                    let c = if i % 2 == 0 { 99.0 } else { 101.0 };
                    (prev, prev.max(c) * 1.008, prev.min(c) * 0.992, c)
                } else if i == 24 {
                    let prev = series[23].close;
                    (
                        prev,
                        prev.max(target_px) * 1.002,
                        prev.min(target_px) * 0.998,
                        target_px,
                    )
                } else if i == 25 {
                    (target_px, target_px * 1.002, target_px * 0.998, target_px)
                } else if i == 26 && matches!(id, 1 | 5) {
                    (
                        target_px,
                        target_px * 1.022,
                        target_px * 0.998,
                        target_px * 1.021,
                    )
                } else if i == 26 && matches!(id, 3 | 6) {
                    (
                        target_px,
                        target_px * 1.002,
                        target_px * 0.978,
                        target_px * 0.979,
                    )
                } else {
                    (target_px, target_px * 1.002, target_px * 0.998, target_px)
                };
                series.push(OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: id,
                    timeframe: "1h".to_string(),
                    timestamp_ms: ts,
                    open,
                    high,
                    low,
                    close,
                    volume: 50_000.0,
                    funding_rate: funding,
                    created_at_ms: ts,
                    updated_at_ms: ts,
                });
            }
            bars_by_asset.insert(id, series);
        }

        // BacktestConfig::default() initializes chop_carry_rv.execution_mode = ExecutionMode::Testnet;
        // run_dataset must elevate it to ExecutionMode::Live whenever dataset.source == "mainnet".
        let engine = BacktestEngine::new(BacktestConfig {
            days: 5,
            warmup_bars: 24,
            timeframe: "1h".to_string(),
            slippage_bps: 0.0,
            ..BacktestConfig::default()
        });
        assert_eq!(
            engine.config.allocator.chop_carry_rv.execution_mode,
            ExecutionMode::Testnet
        );

        let mainnet_ds = HistoricalDataset {
            source: "mainnet".to_string(),
            timeframe: "1h".to_string(),
            eval_start_ms: None,
            eval_end_ms: None,
            assets: assets.clone(),
            bars_by_asset: bars_by_asset.clone(),
        };
        let mainnet_rep = engine.run_dataset(&mainnet_ds).unwrap();
        assert!(mainnet_rep.regime_breakdown.contains_key("ROTATIONAL_CHOP"));
        assert!(
            mainnet_rep.closed_positions.iter().any(|p| p.asset_id == 1),
            "Mainnet chop should trade Tier-1 Long asset 1"
        );
        assert!(
            mainnet_rep.closed_positions.iter().any(|p| p.asset_id == 3),
            "Mainnet chop should trade Tier-1 Short asset 3"
        );
        assert!(
            !mainnet_rep
                .closed_positions
                .iter()
                .any(|p| p.asset_id == 5 || p.asset_id == 6),
            "Mainnet Live gates must reject low-OI (<$15M) asset 5 and distressed (>6 bps/hr) asset 6"
        );

        // Also verify the eval_start_ms (eval_warmup > 0) branch in run_dataset
        let mainnet_window_ds = HistoricalDataset {
            eval_start_ms: Some(base_ts + 24 * hour_ms),
            ..mainnet_ds
        };
        let mainnet_win_rep = engine.run_dataset(&mainnet_window_ds).unwrap();
        assert!(mainnet_win_rep
            .closed_positions
            .iter()
            .any(|p| p.asset_id == 1));
        assert!(!mainnet_win_rep
            .closed_positions
            .iter()
            .any(|p| p.asset_id == 5 || p.asset_id == 6));

        // Contrast with synthetic (Testnet) source on the identical dataset: assets 5 & 6 ARE admitted
        let synthetic_ds = HistoricalDataset {
            source: "synthetic".to_string(),
            timeframe: "1h".to_string(),
            eval_start_ms: None,
            eval_end_ms: None,
            assets,
            bars_by_asset,
        };
        let synthetic_rep = engine.run_dataset(&synthetic_ds).unwrap();
        assert!(
            synthetic_rep
                .closed_positions
                .iter()
                .any(|p| p.asset_id == 5),
            "Testnet/synthetic source should admit $4M OI asset 5"
        );
        assert!(
            synthetic_rep
                .closed_positions
                .iter()
                .any(|p| p.asset_id == 6),
            "Testnet/synthetic source should admit 8 bps/hr asset 6"
        );
    }

    #[test]
    fn test_v22_chop_exit_cooldown_solo_s1_cap_and_profit_lock_backtest_parity() {
        use crate::settlement::{
            build_active_cooldown_views, fill_working_orders_with_config,
            process_intrabar_stops_and_funding,
        };
        use aegis_core::ConfigMap;
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};

        let mut cm = ConfigMap::new();
        cm.insert("risk_tier", "aggressive");
        cm.insert("max_single_asset_weight", "0.20");
        cm.insert("solo_s1_max_weight", "0.10");
        cm.insert("max_protective_stop_pct", "0.055");
        cm.insert("max_take_profit_pct", "0.085");
        cm.insert("breakeven_trigger_max_pct", "0.018");
        cm.insert("breakeven_min_lock_pct", "0.0035");
        cm.insert("profit_lock_tier2_trigger_pct", "0.025");
        cm.insert("profit_lock_tier2_floor_pct", "0.010");
        cm.insert("profit_lock_tier3_trigger_pct", "0.036");
        cm.insert("profit_lock_tier3_floor_pct", "0.020");
        cm.insert("chop_exit_cooldown_sec", "1800");

        let bt_cfg = BacktestConfig::from_config_map(&cm, 5);
        assert!((bt_cfg.allocator.solo_s1_max_weight - 0.10).abs() < 1e-9);
        assert_eq!(bt_cfg.risk_limits.chop_exit_cooldown_sec, 1800);
        assert!((bt_cfg.risk_limits.profit_lock_tier2_trigger_pct - 0.025).abs() < 1e-9);
        assert!((bt_cfg.risk_limits.profit_lock_tier3_floor_pct - 0.020).abs() < 1e-9);

        let risk_engine = RiskEngine::new(bt_cfg.risk_limits.clone());
        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(4, 15);
        for (idx, a) in assets.iter_mut().enumerate() {
            a.id = (idx + 1) as i64;
            a.mark_price = 100.0;
            a.mid_price = 100.0;
            a.oracle_price = 100.0;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
            a.funding_rate_hourly = 0.0;
        }
        let a_chop = assets[0].clone();
        let a_core = assets[1].clone();
        let base_ts = 1_700_000_000_000i64;
        let mut bars_map: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for aid in [a_chop.id, a_core.id] {
            let v: Vec<OhlcvBar> = (0..20usize)
                .map(|i| OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: aid,
                    timeframe: "1m".to_string(),
                    timestamp_ms: base_ts + (i as i64) * 60_000,
                    open: 100.0,
                    high: 100.5,
                    low: 99.5,
                    close: 100.0,
                    volume: 5_000_000.0,
                    funding_rate: 0.0,
                    created_at_ms: base_ts,
                    updated_at_ms: base_ts,
                })
                .collect();
            bars_map.insert(aid, v);
        }
        let point_bars: HashMap<i64, &[OhlcvBar]> =
            bars_map.iter().map(|(&id, v)| (id, v.as_slice())).collect();

        // 1. Enter chop leg & core Tier-2/3 runner leg via execute_rebalance_actions_with_duration + fill
        let mut state = SimulationState::new(10_000.0);
        let entry_cycle = SignalCycleOutput {
            signals: vec![
                SleeveSignalInput {
                    asset_id: a_chop.id,
                    symbol: a_chop.symbol.clone(),
                    coin: a_chop.coin.clone(),
                    mark_price: 100.0,
                    day_volume_usdc: a_chop.day_volume_usdc,
                    funding_rate_hourly: 0.0,
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: 0.0,
                    s1_carry_score: 0.0,
                    s2_trend_alignment: 0,
                    s2_vol_surge_ratio: 1.0,
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s1_carry_mom: 0.0,
                    w_s2_trend_breakout: 0.0,
                    w_s3_event_reversion: -0.15 / 1.5,
                    raw_combined_weight: -0.10,
                    target_weight: -0.15,
                    current_weight: 0.0,
                    delta_weight: -0.15,
                    event_trigger: Some(aegis_signals::TRIGGER_CHOP_CARRY_RV_PAIR.to_string()),
                    rebalance_action: "OPEN_SHORT".to_string(),
                },
                SleeveSignalInput {
                    asset_id: a_core.id,
                    symbol: a_core.symbol.clone(),
                    coin: a_core.coin.clone(),
                    mark_price: 100.0,
                    day_volume_usdc: a_core.day_volume_usdc,
                    funding_rate_hourly: 0.0,
                    annualized_vol: 0.5,
                    market_beta: 1.0,
                    s1_mom_score: -0.4,
                    s1_carry_score: -0.2,
                    s2_trend_alignment: 0,
                    s2_vol_surge_ratio: 1.0,
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s1_carry_mom: -0.10 / 1.5,
                    w_s2_trend_breakout: 0.0,
                    w_s3_event_reversion: 0.0,
                    raw_combined_weight: -0.10 / 1.5,
                    target_weight: -0.10,
                    current_weight: 0.0,
                    delta_weight: -0.10,
                    event_trigger: None,
                    rebalance_action: "OPEN_SHORT".to_string(),
                },
            ],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Aggressive,
            leverage_multiplier: 1.5,
            s1_gross_weight: 0.10,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.15,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.25,
            total_net_weight: -0.25,
            carry_partner_by_asset: HashMap::new(),
        };
        let ledger0 = risk_engine.evaluate_ledger(10_000.0, &[]);
        let mut no_cd_cfg = bt_cfg.clone();
        no_cd_cfg.min_entry_interval_sec = 0;
        no_cd_cfg.timeframe = "1m".to_string();
        no_cd_cfg.slippage_bps = 0.0;
        let t_enter = base_ts + 20 * 60_000;
        execute_rebalance_actions_with_duration(
            &[a_chop.clone(), a_core.clone()],
            &point_bars,
            &entry_cycle,
            &ledger0,
            t_enter,
            60_000,
            &no_cd_cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        let fill_b1 = OhlcvBar {
            open: 100.0,
            high: 100.1,
            low: 99.9,
            close: 100.0,
            ..bars_map[&a_chop.id][0].clone()
        };
        let fill_b2 = OhlcvBar {
            open: 100.0,
            high: 100.1,
            low: 99.9,
            close: 100.0,
            ..bars_map[&a_core.id][0].clone()
        };
        let fill_cur = HashMap::from([(a_chop.id, &fill_b1), (a_core.id, &fill_b2)]);
        fill_working_orders_with_config(
            &[a_chop.clone(), a_core.clone()],
            &point_bars,
            &fill_cur,
            t_enter + 60_000,
            60_000,
            no_cd_cfg.maker_fee_bps,
            &no_cd_cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.active_positions[&a_chop.id].status, "OPEN");
        assert_eq!(state.active_positions[&a_core.id].status, "OPEN");

        // 2. Chop hits TP (98.0 -> 97.9) -> triggers 1800s CHURN_GUARD cooldown;
        //    Core short hits +3.8% MFE (low=96.2) -> Tier-3 ratchets stop to <= 98.00 (+2.0% locked)!
        let mut a_chop_tp = a_chop.clone();
        a_chop_tp.mark_price = 97.9;
        let mut a_core_run = a_core.clone();
        a_core_run.mark_price = 96.2;
        let b_tp = OhlcvBar {
            open: 99.5,
            high: 99.6,
            low: 97.8,
            close: 97.9,
            ..fill_b1
        };
        let b_run = OhlcvBar {
            open: 99.5,
            high: 99.6,
            low: 96.2,
            close: 96.2,
            ..fill_b2
        };
        let t_tp = t_enter + 120_000;
        process_intrabar_stops_and_funding(
            &[a_chop_tp, a_core_run],
            &point_bars,
            &HashMap::from([(a_chop.id, &b_tp), (a_core.id, &b_run)]),
            &HashSet::new(),
            t_tp,
            60_000,
            1.0,
            &no_cd_cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        assert!(!state.active_positions.contains_key(&a_chop.id));
        assert!(state
            .closed_positions
            .iter()
            .any(|p| p.asset_id == a_chop.id
                && p.exit_reason.as_deref() == Some("TAKE_PROFIT_SHORT")));
        let cds = build_active_cooldown_views(t_tp + 60_000, &mut state);
        let chop_cd = cds.iter().find(|c| c.asset_id == a_chop.id).unwrap();
        assert_eq!(chop_cd.cooldown_type, "CHURN_GUARD");
        assert_eq!(chop_cd.remaining_seconds, 1740);
        assert!(
            state.active_positions[&a_core.id].protective_stop_px <= 98.00 + 1e-9,
            "Tier-3 short profit lock should tighten stop <= 98.00 at +3.8% MFE, got {}",
            state.active_positions[&a_core.id].protective_stop_px
        );
    }

    #[test]
    fn test_short_bottom_guard_mode_from_config_map_unblocks_bear_flag_short_in_backtest() {
        use aegis_signals::ShortBottomGuardMode;

        // 1. Verify BacktestConfig::from_config_map wires short_bottom_guard_mode
        let mut base_cm = ConfigMap::new();
        base_cm.insert("risk_tier", "aggressive");
        base_cm.insert("signal_timeframe", "4h");
        base_cm.insert("backtest_warmup_bars", "36");
        base_cm.insert("enable_chop_carry_rv", "false");
        base_cm.insert("min_entry_interval_sec", "0");
        base_cm.insert("min_position_hold_sec", "0");

        let mut conj_cm = base_cm.clone();
        conj_cm.insert("short_bottom_guard_mode", "bear_conjunctive");

        let base_cfg = BacktestConfig::from_config_map(&base_cm, 10);
        let conj_cfg = BacktestConfig::from_config_map(&conj_cm, 10);
        assert_eq!(
            base_cfg.allocator.short_bottom_guard_mode,
            ShortBottomGuardMode::Disjunctive
        );
        assert_eq!(
            conj_cfg.allocator.short_bottom_guard_mode,
            ShortBottomGuardMode::BearConjunctive
        );

        // 2. Construct a 4-asset 4h dataset where:
        //    - Warmup (bars 0..36): smooth downtrend (130 -> ~100.9) into a bear-flag consolidation
        //      (bars 24..42: RSI >= 36, range_pos < 0.22, not bouncing) during BearContraction.
        //    - Post-flag continuation (bars 42..50): clean breakdown leg down to ~90.
        //    Under Disjunctive, the bear-flag window (bars 36..41) is blocked by range_pos < 0.22;
        //    under BearConjunctive, it unblocks the bear-flag short during BearContraction!
        let base_ts = 1_700_000_000_000i64;
        let step_ms = 14_400_000i64;
        let mut flag_closes = Vec::with_capacity(50);
        let mut px = 130.0;
        for _ in 0..24 {
            px *= 0.9895;
            flag_closes.push(px);
        }
        let flag_tail = [
            101.4, 102.2, 101.5, 102.4, 101.7, 102.6, 101.8, 102.7, 102.0, 102.8, 102.1, 102.9,
            102.2, 103.0, 102.4, 102.8, 102.5, 101.6,
        ];
        flag_closes.extend_from_slice(&flag_tail);
        // Controlled continuation leg staying above 0.995 * min_low initially then following through
        let cont_tail = [101.2, 101.0, 100.8, 99.6, 98.2, 96.8, 95.4, 94.0];
        flag_closes.extend_from_slice(&cont_tail);

        let mk_bars = |asset_id: i64, closes: &[f64]| -> Vec<OhlcvBar> {
            closes
                .iter()
                .enumerate()
                .map(|(i, &c)| {
                    let open = if i == 0 { c * 1.004 } else { closes[i - 1] };
                    OhlcvBar {
                        id: (i + 1) as i64,
                        asset_id,
                        timeframe: "4h".to_string(),
                        timestamp_ms: base_ts + (i as i64) * step_ms,
                        open,
                        high: open.max(c) * 1.005,
                        low: open.min(c) * 0.995,
                        close: c,
                        volume: 500_000.0,
                        funding_rate: 0.0,
                        created_at_ms: base_ts,
                        updated_at_ms: base_ts,
                    }
                })
                .collect()
        };

        let mut assets = Vec::new();
        let mut bars_by_asset = HashMap::new();
        for id in 1..=4i64 {
            let closes: Vec<f64> = if id == 1 {
                flag_closes.clone()
            } else {
                // Co-bearish assets keeping breadth <= 0.32 (BearContraction) across the evaluation window
                let mut c = Vec::with_capacity(flag_closes.len());
                let mut p = 130.0;
                for i in 0..flag_closes.len() {
                    if i < 24 {
                        p *= 0.990;
                    } else if i < 42 {
                        // Gently declining bear-flag peers so 24h return stays < -0.2%
                        p *= if i % 2 == 0 { 0.994 } else { 1.002 };
                    } else {
                        p *= 0.990;
                    }
                    c.push(p);
                }
                c
            };
            let last_px = *closes.last().unwrap();
            assets.push(ExchangeAsset {
                id,
                symbol: format!("BF{id}-USDC"),
                coin: format!("BF{id}"),
                asset_index: id as u32,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: last_px,
                mid_price: last_px,
                oracle_price: last_px,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 25_000_000.0,
                open_interest_usdc: 10_000_000.0,
                prev_day_price: last_px * 1.03,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: false,
                created_at_ms: base_ts,
                updated_at_ms: base_ts,
            });
            bars_by_asset.insert(id, mk_bars(id, &closes));
        }

        // Evaluate strictly over the bear-flag window (bars 36..44) where BearContraction holds
        let eval_start = base_ts + 36 * step_ms;
        let eval_end = base_ts + 45 * step_ms;
        let ds = HistoricalDataset {
            source: "synthetic".to_string(),
            timeframe: "4h".to_string(),
            eval_start_ms: Some(eval_start),
            eval_end_ms: Some(eval_end),
            assets,
            bars_by_asset,
        };

        let base_rep = BacktestEngine::new(base_cfg).run_dataset(&ds).unwrap();
        let conj_rep = BacktestEngine::new(conj_cfg).run_dataset(&ds).unwrap();

        let base_bf1_shorts = base_rep
            .closed_positions
            .iter()
            .filter(|p| p.asset_id == 1 && p.side == "SHORT")
            .count();
        let conj_bf1_shorts = conj_rep
            .closed_positions
            .iter()
            .filter(|p| p.asset_id == 1 && p.side == "SHORT")
            .count();

        assert_eq!(
            base_bf1_shorts, 0,
            "Baseline Disjunctive must keep bear-flag BF1 blocked during BearContraction"
        );
        assert!(
            conj_bf1_shorts >= 1,
            "BearConjunctive must unblock bear-flag BF1 SHORT during BearContraction (got {conj_bf1_shorts})"
        );
        assert!(
            conj_rep.short_trades > base_rep.short_trades,
            "BearConjunctive should capture more short trades ({}) than baseline Disjunctive ({})",
            conj_rep.short_trades,
            base_rep.short_trades
        );
    }

    #[test]
    fn test_v22_depth_slippage_latency_drift_and_queue_partial_fills() {
        use crate::settlement::{
            compute_latency_drift_frac, compute_maker_queue_fill_fraction,
            compute_taker_slippage_frac, compute_walk_cost_bps, estimate_depth_15bps_usdc,
        };

        let (mut assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 20);
        let mut btc = assets.remove(0);
        btc.day_volume_usdc = 50_000_000.0; // 0.002 * 50M = 100_000
        btc.open_interest_usdc = 10_000_000.0; // 0.005 * 10M = 50_000
        btc.mark_price = 100.0;
        btc.tick_size = 0.01;
        btc.lot_step_size = 0.01;
        assert!((estimate_depth_15bps_usdc(&btc) - 100_000.0).abs() < 1e-6);

        // Floor at $5,000 when illiquid
        let mut tiny = btc.clone();
        tiny.day_volume_usdc = 100_000.0;
        tiny.open_interest_usdc = 100_000.0;
        assert!((estimate_depth_15bps_usdc(&tiny) - 5_000.0).abs() < 1e-6);

        let bars = &bars_by_asset[&btc.id];

        // 1. Exact 0.0 preservation when config.slippage_bps == 0.0
        let zero_cfg = BacktestConfig {
            slippage_bps: 0.0,
            simulated_latency_ms: 500,
            ..BacktestConfig::default()
        };
        assert_eq!(compute_walk_cost_bps(&btc, 25_000.0, &zero_cfg, false), 0.0);
        assert_eq!(compute_latency_drift_frac(bars, 14_400_000, &zero_cfg), 0.0);
        assert_eq!(
            compute_taker_slippage_frac(&btc, bars, 25_000.0, 14_400_000, &zero_cfg, true),
            (0.0, 0.0)
        );

        // 2. Depth-based walk cost scales with sqrt(notional/depth) and cost_stress_mult, capped on IOC
        let cfg1x = BacktestConfig {
            slippage_bps: 4.0,
            half_spread_bps: 1.5,
            impact_coeff_bps: 8.0,
            cost_stress_mult: 1.0,
            entry_ioc_max_slippage_bps: 10.0,
            simulated_latency_ms: 200,
            ..BacktestConfig::default()
        };
        // notional=25_000, depth=100_000 => sqrt(0.25) = 0.5 => 1.5 + 8.0 * 0.5 = 5.5 bps
        let walk_small = compute_walk_cost_bps(&btc, 25_000.0, &cfg1x, false);
        assert!((walk_small - 5.5).abs() < 1e-9);
        // notional=400_000 => sqrt(4.0) = 2.0 => 1.5 + 16.0 = 17.5 bps (uncapped), 10.0 bps (IOC cap)
        let walk_large = compute_walk_cost_bps(&btc, 400_000.0, &cfg1x, false);
        assert!((walk_large - 17.5).abs() < 1e-9);
        let walk_large_ioc = compute_walk_cost_bps(&btc, 400_000.0, &cfg1x, true);
        assert!((walk_large_ioc - 10.0).abs() < 1e-9);

        let mut cfg3x = cfg1x.clone();
        cfg3x.cost_stress_mult = 3.0;
        let walk_small_3x = compute_walk_cost_bps(&btc, 25_000.0, &cfg3x, false);
        assert!((walk_small_3x - 16.5).abs() < 1e-9);

        // 3. Latency drift positive when latency > 0 and slippage > 0
        let drift = compute_latency_drift_frac(bars, 14_400_000, &cfg1x);
        assert!(drift > 0.0 && drift < 0.005);
        let (tot_slip, rec_walk) =
            compute_taker_slippage_frac(&btc, bars, 25_000.0, 14_400_000, &cfg1x, false);
        assert!((rec_walk - 5.5).abs() < 1e-9);
        assert!((tot_slip - (5.5 / 10_000.0 + drift)).abs() < 1e-12);

        // 4. Queue-position partial fills on maker_only passive resting orders
        let bar_touch = OhlcvBar {
            id: 1,
            asset_id: btc.id,
            timeframe: "4h".to_string(),
            timestamp_ms: 1_700_000_000_000,
            open: 101.0,
            high: 102.0,
            low: 100.0, // exact touch at limit 100.0 => 0 penetration => 0.25 fill
            close: 101.5,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        };
        assert!(
            (compute_maker_queue_fill_fraction(OrderSide::Long, 100.0, &bar_touch) - 0.25).abs()
                < 1e-9
        );
        let bar_deep = OhlcvBar {
            low: 98.0, // penetration 2.0 >= 0.5 * 4.0 => 1.0 full fill
            ..bar_touch.clone()
        };
        assert!(
            (compute_maker_queue_fill_fraction(OrderSide::Long, 100.0, &bar_deep) - 1.0).abs()
                < 1e-9
        );

        let risk_engine = RiskEngine::new(cfg1x.risk_limits.clone());
        let mut p_state = SimulationState::new(10_000.0);
        p_state.maker_only_pids.insert(7);
        p_state.active_positions.insert(
            btc.id,
            PositionRecord {
                id: 7,
                asset_id: btc.id,
                client_order_id: "mk-7".to_string(),
                side: "LONG".to_string(),
                status: "WORKING".to_string(),
                fsm_state: "MAKER_RESTING".to_string(),
                entry_price: 100.0,
                current_price: 100.0,
                exit_price: None,
                requested_quantity: 10.0,
                filled_quantity: 0.0,
                reserved_margin_usdc: 540.0,
                committed_notional_usdc: 0.0,
                portfolio_weight: 0.10,
                s1_weight_contrib: 0.10,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 0.0,
                entry_r0: 0.0,
                protective_stop_oid: None,
                take_profit_px: 0.0,
                take_profit_oid: None,
                highest_price_seen: 100.0,
                lowest_price_seen: 100.0,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.0,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: bar_touch.timestamp_ms - 60_000,
                opened_at_ms: None,
                closed_at_ms: None,
                updated_at_ms: bar_touch.timestamp_ms - 60_000,
                exit_reason: None,
            },
        );
        let point_bars = HashMap::from([(btc.id, bars.as_slice())]);
        let cur_bars = HashMap::from([(btc.id, &bar_touch)]);
        let opened = fill_working_orders_with_config(
            std::slice::from_ref(&btc),
            &point_bars,
            &cur_bars,
            bar_touch.timestamp_ms,
            14_400_000,
            cfg1x.maker_fee_bps,
            &cfg1x,
            &risk_engine,
            &mut p_state,
        )
        .unwrap();
        assert!(opened.contains(&btc.id));
        assert_eq!(p_state.partial_fill_count, 1);
        assert!(
            (p_state.active_positions[&btc.id].filled_quantity - 2.5).abs() < 1e-6,
            "Expected 25% partial fill (2.5 of 10.0), got {}",
            p_state.active_positions[&btc.id].filled_quantity
        );
    }

    #[test]
    fn test_v22_live_parity_gates_hold_cost_funding_exit_1r_partial_tp_cov_and_graduated_dd() {
        use crate::settlement::passes_funding_hold_cost_gate;
        use aegis_risk::DrawdownTier;
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};

        // 1. Hold-cost vs gross-edge gate
        // Default 5.5% TP, 4.0% SL => gross edge = max(0.055*0.44 - 0.04*0.56, 0.0018) = 0.0018; 0.5*edge = 0.0009
        // Adverse 0.0002/hr * 8h = 0.0016 > 0.0009 => blocked; favorable -0.0002/hr => allowed
        assert!(!passes_funding_hold_cost_gate(
            OrderSide::Long,
            0.0002,
            4.0,
            5.5,
            8.0
        ));
        assert!(passes_funding_hold_cost_gate(
            OrderSide::Long,
            -0.0002,
            4.0,
            5.5,
            8.0
        ));
        assert!(passes_funding_hold_cost_gate(
            OrderSide::Long,
            0.00005,
            4.0,
            5.5,
            8.0
        ));

        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(10, 24);
        let mut a1 = assets.remove(0);
        let mut a2 = assets.remove(0);
        for (idx, a) in [&mut a1, &mut a2].into_iter().enumerate() {
            a.id = (idx + 1) as i64;
            a.mark_price = 100.0;
            a.mid_price = 100.0;
            a.oracle_price = 100.0;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
            a.day_volume_usdc = 30_000_000.0;
            a.open_interest_usdc = 20_000_000.0;
        }
        // Build 30 distinct correlated volatile 4h bars for a1 & a2 (ann vol ~ 80%, corr ~ 1.0)
        let base_ts = 1_700_000_000_000i64;
        let step_4h = 14_400_000i64;
        let mut bars_map: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for &aid in &[a1.id, a2.id] {
            let mut px = 100.0;
            let mut series = Vec::with_capacity(30);
            for i in 0..30i64 {
                let open = px;
                let r = if i % 2 == 0 { 0.02 } else { -0.019 };
                px *= 1.0 + r;
                series.push(OhlcvBar {
                    id: i + 1,
                    asset_id: aid,
                    timeframe: "4h".to_string(),
                    timestamp_ms: base_ts + i * step_4h,
                    open,
                    high: open.max(px) * 1.005,
                    low: open.min(px) * 0.995,
                    close: px,
                    volume: 50_000.0,
                    funding_rate: 0.0,
                    created_at_ms: base_ts + i * step_4h,
                    updated_at_ms: base_ts + i * step_4h,
                });
            }
            bars_map.insert(aid, series);
        }
        let point_bars: HashMap<i64, &[OhlcvBar]> =
            bars_map.iter().map(|(&id, v)| (id, v.as_slice())).collect();

        // 2. Funding-aware exit timing: defer favorable-carry CLOSE 300s before UTC hour, allow FLIP
        let pre_hour_ts = 1_700_002_500_000i64; // 300s before UTC :00
        a1.funding_rate_hourly = -0.00025; // LONG receives 2.5 bps/hr
        let mut exit_cfg = BacktestConfig {
            funding_exit_timing_enabled: true,
            funding_exit_defer_window_sec: 900,
            min_position_hold_sec: 0,
            slippage_bps: 0.0,
            ..BacktestConfig::default()
        };
        exit_cfg.risk_limits.partial_tp_1r_enabled = true;
        let risk_engine = RiskEngine::new(exit_cfg.risk_limits.clone());
        let mut st = SimulationState::new(10_000.0);
        st.active_positions.insert(
            a1.id,
            PositionRecord {
                id: 1,
                asset_id: a1.id,
                client_order_id: "pos-1".to_string(),
                side: "LONG".to_string(),
                status: "OPEN".to_string(),
                fsm_state: "FILLED_OPEN".to_string(),
                entry_price: 100.0,
                current_price: 100.0,
                exit_price: None,
                requested_quantity: 10.0,
                filled_quantity: 10.0,
                reserved_margin_usdc: 0.0,
                committed_notional_usdc: 1_000.0,
                portfolio_weight: 0.10,
                s1_weight_contrib: 0.10,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 96.0,
                entry_r0: 4.0,
                protective_stop_oid: None,
                take_profit_px: 112.0,
                take_profit_oid: None,
                highest_price_seen: 100.0,
                lowest_price_seen: 100.0,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.15,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: pre_hour_ts - 3_600_000,
                opened_at_ms: Some(pre_hour_ts - 3_600_000),
                closed_at_ms: None,
                updated_at_ms: pre_hour_ts - 3_600_000,
                exit_reason: None,
            },
        );
        let mk_sig = |a: &ExchangeAsset, action: &str, w: f64| SleeveSignalInput {
            asset_id: a.id,
            symbol: a.symbol.clone(),
            coin: a.coin.clone(),
            mark_price: a.mark_price,
            day_volume_usdc: a.day_volume_usdc,
            funding_rate_hourly: a.funding_rate_hourly,
            annualized_vol: 0.5,
            market_beta: 1.0,
            s1_mom_score: 0.2,
            s1_carry_score: 0.1,
            s2_trend_alignment: 1,
            s2_vol_surge_ratio: 1.0,
            s3_funding_zscore: 0.0,
            s3_flush_atr_mult: 0.0,
            w_s1_carry_mom: w,
            w_s2_trend_breakout: 0.0,
            w_s3_event_reversion: 0.0,
            raw_combined_weight: w,
            target_weight: w,
            current_weight: 0.10,
            delta_weight: w - 0.10,
            event_trigger: None,
            rebalance_action: action.to_string(),
        };
        let close_cycle = SignalCycleOutput {
            signals: vec![mk_sig(&a1, "CLOSE", 0.0)],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.0,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.0,
            total_net_weight: 0.0,
            carry_partner_by_asset: HashMap::new(),
        };
        let ledger = risk_engine.evaluate_ledger(10_000.0, &st.active_positions_snapshot());
        execute_rebalance_actions_with_duration(
            std::slice::from_ref(&a1),
            &point_bars,
            &close_cycle,
            &ledger,
            pre_hour_ts,
            60_000,
            &exit_cfg,
            &risk_engine,
            &mut st,
        )
        .unwrap();
        assert_eq!(st.funding_exit_defer_blocks, 1);
        assert!(st.active_positions.contains_key(&a1.id));

        // 3. 1R partial profit-taking triggers once at +1.05R (104.2) and trims 45% (4.5 qty)
        let mut a1_1r = a1.clone();
        a1_1r.mark_price = 104.2;
        a1_1r.funding_rate_hourly = 0.0;
        let bar_1r = OhlcvBar {
            id: 100,
            asset_id: a1.id,
            timeframe: "4h".to_string(),
            timestamp_ms: pre_hour_ts,
            open: 100.5,
            high: 104.5, // +1.125R >= 1.0R, below TP 112.0
            low: 100.2,
            close: 104.2,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: pre_hour_ts,
            updated_at_ms: pre_hour_ts,
        };
        let cur_bars_1r = HashMap::from([(a1.id, &bar_1r)]);
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&a1_1r),
            &point_bars,
            &cur_bars_1r,
            &HashSet::new(),
            pre_hour_ts + step_4h,
            step_4h,
            4.0,
            &exit_cfg,
            &risk_engine,
            &mut st,
        )
        .unwrap();
        assert_eq!(st.partial_tp_1r_count, 1);
        assert!(st.partial_tp_taken_pids.contains(&1));
        assert!((st.active_positions[&a1.id].filled_quantity - 5.5).abs() < 1e-6);
        assert_eq!(
            st.closed_positions.last().unwrap().exit_reason.as_deref(),
            Some("PARTIAL_TP_1R")
        );
        // Second pass on subsequent bar above ratcheted stop does NOT trigger a duplicate 1R partial trim
        let bar_1r_hold = OhlcvBar {
            open: 104.2,
            high: 105.0,
            low: 103.8,
            close: 104.5,
            ..bar_1r
        };
        let cur_bars_1r_hold = HashMap::from([(a1.id, &bar_1r_hold)]);
        let mut a1_1r_hold = a1_1r;
        a1_1r_hold.mark_price = 104.5;
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&a1_1r_hold),
            &point_bars,
            &cur_bars_1r_hold,
            &HashSet::new(),
            pre_hour_ts + 2 * step_4h,
            step_4h,
            4.0,
            &exit_cfg,
            &risk_engine,
            &mut st,
        )
        .unwrap();
        assert_eq!(st.partial_tp_1r_count, 1);
        assert!(st.active_positions.contains_key(&a1.id));

        // 4. Graduated drawdown tiers ratchet down gross exposure and freeze weakest sleeve at Tier 2
        let mut dd_st = SimulationState::new(10_000.0);
        dd_st.s1_attribution_usdc = -600.0; // S1 is weakest losing sleeve
        dd_st.s2_attribution_usdc = 100.0;
        let mut dd_cfg = BacktestConfig {
            min_entry_interval_sec: 0,
            enable_funding_hold_cost_gate: false,
            slippage_bps: 0.0,
            ..BacktestConfig::default()
        };
        dd_cfg.risk_limits.max_portfolio_sigma_pct = 0.50; // isolate drawdown test
        let dd_risk = RiskEngine::new(dd_cfg.risk_limits.clone());
        // Drop to -11% equity (8_900 vs 10_000 HWM) => Tier2QuarterGrossFreezeWeakest (0.25x, freezes S1)
        let dd_ledger = dd_risk.evaluate_ledger(8_900.0, &[]);
        let mut s1_cand = mk_sig(&a1, "OPEN_LONG", 0.20);
        s1_cand.w_s1_carry_mom = 0.20;
        s1_cand.w_s2_trend_breakout = 0.0;
        let mut s2_cand = mk_sig(&a2, "OPEN_LONG", 0.20);
        s2_cand.w_s1_carry_mom = 0.0;
        s2_cand.w_s2_trend_breakout = 0.20;
        let dd_cycle = SignalCycleOutput {
            signals: vec![s1_cand, s2_cand],
            ..close_cycle.clone()
        };
        execute_rebalance_actions_with_duration(
            &[a1.clone(), a2.clone()],
            &point_bars,
            &dd_cycle,
            &dd_ledger,
            base_ts + 30 * step_4h,
            step_4h,
            &dd_cfg,
            &dd_risk,
            &mut dd_st,
        )
        .unwrap();
        assert_eq!(
            dd_st.drawdown_tier,
            DrawdownTier::Tier2QuarterGrossFreezeWeakest
        );
        assert!(
            !dd_st.active_positions.contains_key(&a1.id),
            "Weakest losing sleeve S1 must be frozen under Tier 2 drawdown"
        );
        assert!(
            dd_st.active_positions.contains_key(&a2.id),
            "Non-frozen sleeve S2 should still enter at 0.25x gross"
        );
        assert!(
            dd_st.active_positions[&a2.id].portfolio_weight <= 0.06,
            "Tier 2 must scale 0.20 weight by 0.25x (~0.05), got {}",
            dd_st.active_positions[&a2.id].portfolio_weight
        );

        // 5. Empirical 30d covariance heat caps correlated risk-increasing entry while admitting hedge
        let mut cov_cfg = BacktestConfig {
            min_entry_interval_sec: 0,
            enable_funding_hold_cost_gate: false,
            slippage_bps: 0.0,
            ..BacktestConfig::default()
        };
        cov_cfg.risk_limits.max_portfolio_sigma_pct = 0.06;
        cov_cfg.risk_limits.risk_per_trade_equity_pct = 0.0;
        let cov_risk = RiskEngine::new(cov_cfg.risk_limits.clone());
        let mut cov_st = SimulationState::new(10_000.0);
        // Existing large LONG on a1 already past 0.06 portfolio sigma (high ~80% ann vol * 0.20 = 0.16 > 0.06)
        cov_st.active_positions.insert(
            a1.id,
            PositionRecord {
                committed_notional_usdc: 2_000.0,
                filled_quantity: 20.0,
                requested_quantity: 20.0,
                ..st.active_positions[&a1.id].clone()
            },
        );
        let cov_ledger = cov_risk.evaluate_ledger(10_000.0, &cov_st.active_positions_snapshot());
        // Same-side correlated LONG on a2 increases sigma -> blocked by covariance heat!
        let cov_same_cycle = SignalCycleOutput {
            signals: vec![mk_sig(&a2, "OPEN_LONG", 0.20)],
            ..close_cycle.clone()
        };
        execute_rebalance_actions_with_duration(
            &[a1.clone(), a2.clone()],
            &point_bars,
            &cov_same_cycle,
            &cov_ledger,
            base_ts + 31 * step_4h,
            step_4h,
            &cov_cfg,
            &cov_risk,
            &mut cov_st,
        )
        .unwrap();
        assert_eq!(cov_st.covariance_heat_blocks, 1);
        assert!(!cov_st.active_positions.contains_key(&a2.id));

        // Opposite-side correlated SHORT on a2 reduces portfolio sigma -> admitted!
        let cov_hedge_cycle = SignalCycleOutput {
            signals: vec![mk_sig(&a2, "OPEN_SHORT", -0.20)],
            ..close_cycle
        };
        execute_rebalance_actions_with_duration(
            &[a1, a2.clone()],
            &point_bars,
            &cov_hedge_cycle,
            &cov_ledger,
            base_ts + 32 * step_4h,
            step_4h,
            &cov_cfg,
            &cov_risk,
            &mut cov_st,
        )
        .unwrap();
        assert!(
            cov_st.active_positions.contains_key(&a2.id),
            "Risk-reducing correlated opposite-side hedge must not be blocked by covariance sigma cap"
        );
    }

    #[test]
    fn test_v22_carry_sleeve_s4_attribution_and_unhedged_timeout() {
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};

        let (mut assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 20);
        let mut long_leg = assets.remove(0);
        let mut short_leg = assets.remove(0);
        long_leg.id = 1;
        short_leg.id = 2;
        for a in [&mut long_leg, &mut short_leg] {
            a.mark_price = 100.0;
            a.mid_price = 100.0;
            a.oracle_price = 100.0;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
            a.day_volume_usdc = 30_000_000.0;
            a.open_interest_usdc = 25_000_000.0;
        }
        long_leg.funding_rate_hourly = -0.00015;
        short_leg.funding_rate_hourly = 0.00020;

        let mut cfg = BacktestConfig {
            slippage_bps: 0.0,
            min_entry_interval_sec: 150,
            min_position_hold_sec: 0,
            ..BacktestConfig::default()
        };
        cfg.allocator.carry_sleeve.unhedged_max_hold_hours = 2.0;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());
        let mut state = SimulationState::new(10_000.0);
        let base_ts = 1_700_000_000_000i64;
        let point_bars: HashMap<i64, &[OhlcvBar]> = HashMap::from([
            (1, bars_by_asset[&1].as_slice()),
            (2, bars_by_asset[&2].as_slice()),
        ]);

        let mk_carry = |a: &ExchangeAsset, w: f64, action: &str| SleeveSignalInput {
            asset_id: a.id,
            symbol: a.symbol.clone(),
            coin: a.coin.clone(),
            mark_price: a.mark_price,
            day_volume_usdc: a.day_volume_usdc,
            funding_rate_hourly: a.funding_rate_hourly,
            annualized_vol: 0.5,
            market_beta: 1.0,
            s1_mom_score: 0.0,
            s1_carry_score: 0.0,
            s2_trend_alignment: 0,
            s2_vol_surge_ratio: 1.0,
            s3_funding_zscore: 0.0,
            s3_flush_atr_mult: 0.0,
            w_s1_carry_mom: 0.0,
            w_s2_trend_breakout: 0.0,
            w_s3_event_reversion: w / 1.85,
            raw_combined_weight: w / 1.85,
            target_weight: w,
            current_weight: 0.0,
            delta_weight: w,
            event_trigger: Some(aegis_signals::TRIGGER_CARRY_PAIR.to_string()),
            rebalance_action: action.to_string(),
        };
        let cycle = SignalCycleOutput {
            signals: vec![
                mk_carry(&long_leg, 0.10, "OPEN_LONG"),
                mk_carry(&short_leg, -0.10, "OPEN_SHORT"),
            ],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.0,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.20,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.20,
            total_net_weight: 0.0,
            carry_partner_by_asset: HashMap::from([
                (long_leg.id, short_leg.id),
                (short_leg.id, long_leg.id),
            ]),
        };
        let ledger0 = risk_engine.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &[long_leg.clone(), short_leg.clone()],
            &point_bars,
            &cycle,
            &ledger0,
            base_ts,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        assert!(state.active_positions.contains_key(&1));
        assert!(state.active_positions.contains_key(&2));
        let p1_id = state.active_positions[&1].id;
        let p2_id = state.active_positions[&2].id;
        assert!(state.carry_position_pids.contains(&p1_id));
        assert!(state.carry_position_pids.contains(&p2_id));
        // Emergency SL uses carry_leg_emergency_sl_pct = 6.0% (100.0 * (1 - 0.06) = 94.0) and TP is disabled
        assert!((state.active_positions[&1].protective_stop_px - 94.0).abs() <= 0.02);
        assert_eq!(state.active_positions[&1].take_profit_px, 0.0);

        // HeldPositionContext sets is_carry_pair = true
        let ctxs = build_held_position_contexts(
            &state.active_positions_snapshot(),
            &state.chop_position_pids,
            &state.carry_position_pids,
            10_000.0,
        );
        assert!(ctxs[&1].is_carry_pair);
        assert!(ctxs[&2].is_carry_pair);

        // Fill both legs passively
        let fill_bar = OhlcvBar {
            id: 1,
            asset_id: 1,
            timeframe: "1h".to_string(),
            timestamp_ms: base_ts + 60_000,
            open: 100.0,
            high: 100.2,
            low: 99.8,
            close: 100.0,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: base_ts + 60_000,
            updated_at_ms: base_ts + 60_000,
        };
        let fill_bar_2 = OhlcvBar {
            asset_id: 2,
            ..fill_bar.clone()
        };
        fill_working_orders_with_config(
            &[long_leg.clone(), short_leg.clone()],
            &point_bars,
            &HashMap::from([(1, &fill_bar), (2, &fill_bar_2)]),
            base_ts + 60_000,
            60_000,
            cfg.maker_fee_bps,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        // Close short_leg at profit (mark = 99.0 => +$10 gross) and verify attribution goes strictly to S4 (NOT S3!)
        let mut short_profit = short_leg.clone();
        short_profit.mark_price = 99.0;
        let close_short = SignalCycleOutput {
            signals: vec![mk_carry(&short_profit, 0.0, "CLOSE")],
            ..cycle.clone()
        };
        let ledger1 = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            &[long_leg.clone(), short_profit],
            &point_bars,
            &close_short,
            &ledger1,
            base_ts + 120_000,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(!state.active_positions.contains_key(&2));
        assert!(state.s4_attribution_usdc > 0.0);
        assert_eq!(state.s3_attribution_usdc, 0.0);
        assert_eq!(state.sleeve_breakdown["S4"].trade_count, 1);
        assert_eq!(state.sleeve_breakdown["S4"].winning_trades, 1);

        // After 2.5h (> 2.0h), unhedged long_leg auto-closes with CARRY_UNHEDGED_TIMEOUT
        let hold_cycle = SignalCycleOutput {
            signals: vec![mk_carry(&long_leg, 0.10, "HOLD")],
            ..cycle
        };
        let ledger2 = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            &[long_leg],
            &point_bars,
            &hold_cycle,
            &ledger2,
            base_ts + 60_000 + 3 * 3_600_000,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(!state.active_positions.contains_key(&1));
        assert_eq!(
            state
                .closed_positions
                .last()
                .unwrap()
                .exit_reason
                .as_deref(),
            Some("CARRY_UNHEDGED_TIMEOUT")
        );
        assert_eq!(state.sleeve_breakdown["S4"].trade_count, 2);
    }

    #[test]
    fn test_v22_cost_stress_suite_capacity_curve_carry_and_beta_mode_comparisons() {
        let (assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(14, 20);
        let ds = HistoricalDataset {
            source: "synthetic".to_string(),
            timeframe: "4h".to_string(),
            eval_start_ms: None,
            eval_end_ms: None,
            assets,
            bars_by_asset,
        };
        let mut cfg = BacktestConfig::production_defaults(14);
        cfg.warmup_bars = 20;
        cfg.num_trials = 5;
        let engine = BacktestEngine::new(cfg);

        // 1. Cost-stress suite (1x, 2x, 3x)
        let stress = engine.run_cost_stress_suite(&ds).unwrap();
        assert!(stress.base_1x.survivorship_bias_warning.is_some());
        assert!((0.0..=1.0).contains(&stress.base_1x.deflated_sharpe_ratio));
        assert!(stress.base_1x.sleeve_breakdown.contains_key("S1"));
        assert!(stress.base_1x.sleeve_breakdown.contains_key("S4"));
        if stress.base_1x.avg_walk_cost_bps > 0.0 && stress.stress_3x.avg_walk_cost_bps > 0.0 {
            assert!(
                stress.stress_3x.avg_walk_cost_bps >= stress.stress_2x.avg_walk_cost_bps
                    && stress.stress_2x.avg_walk_cost_bps >= stress.base_1x.avg_walk_cost_bps,
                "Walk cost bps must scale across 1x ({}) -> 2x ({}) -> 3x ({})",
                stress.base_1x.avg_walk_cost_bps,
                stress.stress_2x.avg_walk_cost_bps,
                stress.stress_3x.avg_walk_cost_bps
            );
        }

        // 2. Capacity curve across 3 equity tiers
        let curve = engine
            .run_capacity_curve(&ds, &[10_000.0, 250_000.0, 2_000_000.0])
            .unwrap();
        assert_eq!(curve.len(), 3);
        assert_eq!(curve[0].initial_equity_usdc, 10_000.0);
        assert_eq!(curve[2].initial_equity_usdc, 2_000_000.0);
        assert!(
            curve[2].avg_order_depth_ratio >= curve[1].avg_order_depth_ratio
                && curve[1].avg_order_depth_ratio >= curve[0].avg_order_depth_ratio,
            "Order-to-depth ratio must grow with initial equity: {:?}",
            curve
                .iter()
                .map(|p| p.avg_order_depth_ratio)
                .collect::<Vec<_>>()
        );

        // 3. Sleeve 4 carry comparison
        let carry_cmp = engine.run_carry_comparison(&ds).unwrap();
        assert_eq!(carry_cmp.without_carry.s4_attribution_usdc, 0.0);
        let exp_d_sharpe = round_dp(
            carry_cmp.with_carry.sharpe_ratio - carry_cmp.without_carry.sharpe_ratio,
            2,
        );
        assert!((carry_cmp.carry_delta_sharpe - exp_d_sharpe).abs() < 1e-9);

        // 4. Beta neutralization 3-mode comparison
        let beta_cmp = engine.run_beta_mode_comparison(&ds).unwrap();
        assert_eq!(
            beta_cmp.subspace_projection.beta_neutralization_mode,
            "subspace_projection"
        );
        assert_eq!(
            beta_cmp.btc_hedge_leg.beta_neutralization_mode,
            "btc_hedge_leg"
        );
        assert_eq!(beta_cmp.beta_tilt.beta_neutralization_mode, "beta_tilt");
    }

    #[test]
    fn test_v221_wood_maker_rebate_reduces_net_fees_and_raises_equity() {
        let (assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(20, 20);
        let ds = HistoricalDataset {
            source: "synthetic".to_string(),
            timeframe: "4h".to_string(),
            eval_start_ms: None,
            eval_end_ms: None,
            assets,
            bars_by_asset,
        };

        let mut base_cm = ConfigMap::from_defaults();
        base_cm.insert("initial_paper_equity_usdc", "100000.0");
        base_cm.insert("fee_tier", "wood");
        base_cm.insert("maker_rebate_bps", "0.0");
        base_cm.insert("backtest_warmup_bars", "20");
        // Disable min_reduce_breakeven_edge_pct fee sensitivity so both runs take identical paths
        base_cm.insert("enable_scale_in_out_rebalance", "false");
        let base_report = BacktestEngine::from_config_map(&base_cm, 20)
            .run_dataset(&ds)
            .unwrap();

        let mut rebate_cm = base_cm.clone();
        rebate_cm.insert("maker_rebate_bps", "0.2");
        let rebate_report = BacktestEngine::from_config_map(&rebate_cm, 20)
            .run_dataset(&ds)
            .unwrap();

        assert_eq!(base_report.total_maker_rebates_usdc, 0.0);
        assert!(
            rebate_report.total_maker_rebates_usdc > 0.0,
            "Expected positive maker rebates under 0.2 bps Wood tier, got {}",
            rebate_report.total_maker_rebates_usdc
        );
        assert!(
            rebate_report.total_fees_usdc < base_report.total_fees_usdc,
            "Expected lower net fees with rebate ({}) vs baseline ({})",
            rebate_report.total_fees_usdc,
            base_report.total_fees_usdc
        );
        assert!(
            rebate_report.final_equity_usdc > base_report.final_equity_usdc,
            "Expected higher final equity with rebate ({}) vs baseline ({})",
            rebate_report.final_equity_usdc,
            base_report.final_equity_usdc
        );
    }

    #[test]
    fn test_v221_platinum_negative_net_maker_fee_and_monotonic_cost_stress() {
        // 1. Platinum (0.0 maker fee) + 0.3 bps maker rebate produces negative net fees (cash credit)
        // across initial resting fill, pending_increases scale-in, and PARTIAL_TP_1R trim,
        // without clamping remaining pos.fees_paid_usdc to 0.0.
        let mut cm = ConfigMap::new();
        cm.insert("fee_tier", "platinum");
        cm.insert("backtest_maker_volume_share_pct", "3.0");
        cm.insert("backtest_enable_queue_partial_fills", "false");
        let bt = BacktestEngine::from_config_map(&cm, 30);
        assert_eq!(bt.config.maker_fee_bps, 0.0);
        assert!((bt.config.taker_fee_bps - 2.8).abs() < 1e-9);
        assert!((bt.config.effective_maker_rebate_bps() - 0.3).abs() < 1e-9);
        assert!((bt.config.effective_maker_fee_bps() - (-0.3)).abs() < 1e-9);

        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let mut btc = assets.remove(0);
        btc.mark_price = 100.0;
        btc.mid_price = 100.0;
        btc.oracle_price = 100.0;
        btc.tick_size = 0.01;
        btc.lot_step_size = 0.01;

        let base_ts = 1_700_000_000_000i64;
        let step_4h = 14_400_000i64;
        let bar_entry = OhlcvBar {
            id: 1,
            asset_id: btc.id,
            timeframe: "4h".to_string(),
            timestamp_ms: base_ts,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
            volume: 10_000_000.0,
            funding_rate: 0.0,
            created_at_ms: base_ts,
            updated_at_ms: base_ts,
        };
        let bars_vec = vec![bar_entry.clone(); 20];
        let point_bars = HashMap::from([(btc.id, bars_vec.as_slice())]);
        let mut risk_limits = bt.config.risk_limits.clone();
        risk_limits.maker_fee_bps = bt.config.maker_fee_bps;
        risk_limits.taker_fee_bps = bt.config.taker_fee_bps;
        risk_limits.maker_rebate_bps = bt.config.effective_maker_rebate_bps();
        let risk_engine = RiskEngine::new(risk_limits);

        let mut state = SimulationState::new(10_000.0);
        state.active_positions.insert(
            btc.id,
            PositionRecord {
                id: 1,
                asset_id: btc.id,
                client_order_id: "plat-entry-1".to_string(),
                side: "LONG".to_string(),
                status: "WORKING".to_string(),
                fsm_state: "MAKER_RESTING".to_string(),
                entry_price: 100.0,
                current_price: 100.0,
                exit_price: None,
                requested_quantity: 50.0, // $5,000 notional -> -$0.15 fee, +$0.15 rebate
                filled_quantity: 0.0,
                reserved_margin_usdc: 5_000.0,
                committed_notional_usdc: 0.0,
                portfolio_weight: 0.50,
                s1_weight_contrib: 0.50,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 96.0,
                entry_r0: 4.0,
                protective_stop_oid: None,
                take_profit_px: 115.0,
                take_profit_oid: None,
                highest_price_seen: 100.0,
                lowest_price_seen: 100.0,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.0,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: base_ts,
                opened_at_ms: None,
                closed_at_ms: None,
                updated_at_ms: base_ts,
                exit_reason: None,
            },
        );

        let cur_bars = HashMap::from([(btc.id, &bar_entry)]);
        fill_working_orders_with_config(
            std::slice::from_ref(&btc),
            &point_bars,
            &cur_bars,
            base_ts,
            step_4h,
            bt.config.effective_maker_fee_bps(),
            &bt.config,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!((state.total_fees_usdc - (-0.15)).abs() < 1e-6);
        assert!((state.total_maker_rebates_usdc - 0.15).abs() < 1e-6);
        assert!((state.realized_cash_equity - 10_000.15).abs() < 1e-6);

        // Scale-in pending_increases adds another $5,000 at -0.3 bps -> -$0.15 fee, +$0.15 rebate
        let mut inc_pos = state.active_positions[&btc.id].clone();
        inc_pos.id = 2;
        inc_pos.status = "WORKING".to_string();
        inc_pos.entry_price = 100.0;
        inc_pos.requested_quantity = 50.0;
        inc_pos.filled_quantity = 0.0;
        state.pending_increases.insert(btc.id, inc_pos);
        fill_working_orders_with_config(
            std::slice::from_ref(&btc),
            &point_bars,
            &cur_bars,
            base_ts + step_4h,
            step_4h,
            bt.config.effective_maker_fee_bps(),
            &bt.config,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!((state.total_fees_usdc - (-0.30)).abs() < 1e-6);
        assert!((state.total_maker_rebates_usdc - 0.30).abs() < 1e-6);
        assert!((state.active_positions[&btc.id].fees_paid_usdc - (-0.30)).abs() < 1e-6);

        // PARTIAL_TP_1R passive trim preserves negative remaining fees_paid_usdc on open position
        let mut btc_1r = btc.clone();
        btc_1r.mark_price = 104.2;
        let bar_1r = OhlcvBar {
            high: 104.5,
            low: 100.2,
            close: 104.2,
            timestamp_ms: base_ts + 2 * step_4h,
            ..bar_entry
        };
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&btc_1r),
            &point_bars,
            &HashMap::from([(btc.id, &bar_1r)]),
            &HashSet::new(),
            base_ts + 3 * step_4h,
            step_4h,
            4.0,
            &bt.config,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.partial_tp_1r_count, 1);
        assert!(
            state.active_positions[&btc.id].fees_paid_usdc < 0.0,
            "Remaining open fees_paid_usdc must preserve negative net rebate credit, got {}",
            state.active_positions[&btc.id].fees_paid_usdc
        );
        assert!(state.total_fees_usdc < -0.30);
        assert!(state.total_maker_rebates_usdc > 0.30);

        state.first_evaluated_ts_ms = Some(base_ts);
        state.last_bar_close_ts_ms = Some(base_ts + 3 * step_4h);
        let mut snap = aegis_core::synthesize_fallback_snapshot(
            &ConfigMap::from_defaults(),
            &[],
            &[],
            &[],
            base_ts + 3 * step_4h,
        );
        snap.total_equity_usdc =
            state.realized_cash_equity + state.active_positions[&btc.id].unrealized_pnl_usdc;
        state.equity_curve.push(snap);
        let rep = compute_backtest_report(&bt.config, "4h".to_string(), 1, state);
        assert!(rep.total_fees_usdc < 0.0);
        assert!(rep.total_maker_rebates_usdc > 0.0);
        assert!(rep.final_equity_usdc > rep.initial_equity_usdc);

        // 2. Under 1x / 2x / 3x cost stress suite, Platinum + 0.3 bps rebates attenuate and
        // total fees / equity degrade strictly monotonically.
        let (ds_assets, ds_bars) = BacktestEngine::generate_canonical_dataset(20, 20);
        let ds = HistoricalDataset {
            source: "synthetic".to_string(),
            timeframe: "4h".to_string(),
            eval_start_ms: None,
            eval_end_ms: None,
            assets: ds_assets,
            bars_by_asset: ds_bars,
        };
        let mut stress_cm = ConfigMap::from_defaults();
        stress_cm.insert("initial_paper_equity_usdc", "100000.0");
        stress_cm.insert("fee_tier", "platinum");
        stress_cm.insert("maker_fee_bps", "0.0");
        stress_cm.insert("taker_fee_bps", "2.8");
        stress_cm.insert("backtest_maker_volume_share_pct", "3.0");
        stress_cm.insert("backtest_warmup_bars", "20");
        stress_cm.insert("enable_scale_in_out_rebalance", "false");
        let stress_eng = BacktestEngine::from_config_map(&stress_cm, 20);
        let stress = stress_eng.run_cost_stress_suite(&ds).unwrap();

        assert!(
            stress.base_1x.total_maker_rebates_usdc > stress.stress_2x.total_maker_rebates_usdc
                && stress.stress_2x.total_maker_rebates_usdc
                    > stress.stress_3x.total_maker_rebates_usdc
                && stress.stress_3x.total_maker_rebates_usdc > 0.0,
            "Maker rebates must strictly attenuate across 1x ({}) -> 2x ({}) -> 3x ({})",
            stress.base_1x.total_maker_rebates_usdc,
            stress.stress_2x.total_maker_rebates_usdc,
            stress.stress_3x.total_maker_rebates_usdc
        );
        assert!(
            stress.base_1x.total_fees_usdc < stress.stress_2x.total_fees_usdc
                && stress.stress_2x.total_fees_usdc < stress.stress_3x.total_fees_usdc,
            "Net fees must strictly rise across 1x ({}) -> 2x ({}) -> 3x ({})",
            stress.base_1x.total_fees_usdc,
            stress.stress_2x.total_fees_usdc,
            stress.stress_3x.total_fees_usdc
        );
        assert!(
            stress.base_1x.final_equity_usdc > stress.stress_2x.final_equity_usdc
                && stress.stress_2x.final_equity_usdc > stress.stress_3x.final_equity_usdc,
            "Final equity must strictly degrade across 1x ({}) -> 2x ({}) -> 3x ({})",
            stress.base_1x.final_equity_usdc,
            stress.stress_2x.final_equity_usdc,
            stress.stress_3x.final_equity_usdc
        );
    }

    #[test]
    fn test_v221_short_window_warning_threshold_180_days() {
        let cfg = BacktestConfig::default();
        let t0 = 1_700_000_000_000i64;
        let make_rep = |days: i64| {
            let mut st = SimulationState::new(10_000.0);
            st.first_evaluated_ts_ms = Some(t0);
            st.last_bar_close_ts_ms = Some(t0 + days * 86_400_000);
            st.equity_curve
                .push(aegis_core::synthesize_fallback_snapshot(
                    &ConfigMap::from_defaults(),
                    &[],
                    &[],
                    &[],
                    t0 + days * 86_400_000,
                ));
            compute_backtest_report(&cfg, "4h".to_string(), 1, st)
        };

        let rep_10 = make_rep(10);
        assert_eq!(rep_10.days_evaluated, 10);
        assert_eq!(
            rep_10.short_window_warning.as_deref(),
            Some(crate::metrics::SHORT_WINDOW_WARNING)
        );

        let rep_179 = make_rep(179);
        assert_eq!(rep_179.days_evaluated, 179);
        assert_eq!(
            rep_179.short_window_warning.as_deref(),
            Some(crate::metrics::SHORT_WINDOW_WARNING)
        );

        let rep_180 = make_rep(180);
        assert_eq!(rep_180.days_evaluated, 180);
        assert!(rep_180.short_window_warning.is_none());

        let rep_365 = make_rep(365);
        assert_eq!(rep_365.days_evaluated, 365);
        assert!(rep_365.short_window_warning.is_none());
    }

    fn mk_s4_test_carry_signal(
        a: &ExchangeAsset,
        target_w: f64,
        action: &str,
    ) -> aegis_signals::SleeveSignalInput {
        aegis_signals::SleeveSignalInput {
            asset_id: a.id,
            symbol: a.symbol.clone(),
            coin: a.coin.clone(),
            mark_price: a.mark_price,
            day_volume_usdc: a.day_volume_usdc,
            funding_rate_hourly: a.funding_rate_hourly,
            annualized_vol: 0.5,
            market_beta: 1.0,
            s1_mom_score: 0.0,
            s1_carry_score: 0.0,
            s2_trend_alignment: 0,
            s2_vol_surge_ratio: 1.0,
            s3_funding_zscore: 0.0,
            s3_flush_atr_mult: 0.0,
            w_s1_carry_mom: 0.0,
            w_s2_trend_breakout: 0.0,
            w_s3_event_reversion: target_w / 1.85,
            raw_combined_weight: target_w / 1.85,
            target_weight: target_w,
            current_weight: 0.0,
            delta_weight: target_w,
            event_trigger: Some(aegis_signals::TRIGGER_CARRY_PAIR.to_string()),
            rebalance_action: action.to_string(),
        }
    }

    fn mk_s4_test_cycle(
        signals: Vec<aegis_signals::SleeveSignalInput>,
        carry_partner_by_asset: HashMap<i64, i64>,
    ) -> aegis_signals::SignalCycleOutput {
        aegis_signals::SignalCycleOutput {
            signals,
            breadth: aegis_signals::MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Extreme,
            leverage_multiplier: 1.85,
            s1_gross_weight: 0.0,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.20,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.20,
            total_net_weight: 0.0,
            carry_partner_by_asset,
        }
    }

    #[test]
    fn test_s4_pair_spread_stop_closes_both_legs_and_attributes_to_s4() {
        use aegis_risk::{extract_carry_pair_group_id, EXIT_REASON_CARRY_PAIR_STOP};

        let (mut assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 20);
        let mut long_leg = assets.remove(0);
        let mut short_leg = assets.remove(0);
        long_leg.id = 1;
        short_leg.id = 2;
        for a in [&mut long_leg, &mut short_leg] {
            a.mark_price = 100.0;
            a.mid_price = 100.0;
            a.oracle_price = 100.0;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
            a.day_volume_usdc = 30_000_000.0;
            a.open_interest_usdc = 25_000_000.0;
        }
        long_leg.funding_rate_hourly = 0.0;
        short_leg.funding_rate_hourly = 0.0;

        let mut cfg = BacktestConfig {
            slippage_bps: 0.0,
            min_entry_interval_sec: 150,
            min_position_hold_sec: 0,
            enable_queue_partial_fills: false,
            ..BacktestConfig::default()
        };
        cfg.risk_limits.carry_pair_sl_pct = 0.030;
        cfg.risk_limits.carry_leg_emergency_sl_pct = 0.060;
        cfg.risk_limits.stop_out_cooldown_sec = 3600;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());
        let mut state = SimulationState::new(10_000.0);
        let base_ts = 1_700_000_000_000i64;
        let step_4h = 14_400_000i64;
        let point_bars: HashMap<i64, &[OhlcvBar]> = HashMap::from([
            (1, bars_by_asset[&1].as_slice()),
            (2, bars_by_asset[&2].as_slice()),
        ]);

        let partner_map = HashMap::from([(1i64, 2i64), (2i64, 1i64)]);
        let cycle = mk_s4_test_cycle(
            vec![
                mk_s4_test_carry_signal(&long_leg, 0.10, "OPEN_LONG"),
                mk_s4_test_carry_signal(&short_leg, -0.10, "OPEN_SHORT"),
            ],
            partner_map,
        );
        let ledger0 = risk_engine.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &[long_leg.clone(), short_leg.clone()],
            &point_bars,
            &cycle,
            &ledger0,
            base_ts,
            step_4h,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        let p1 = &state.active_positions[&1];
        let p2 = &state.active_positions[&2];
        assert!(p1.client_order_id.starts_with("bt-cp-1x2-"));
        assert!(p2.client_order_id.starts_with("bt-cp-1x2-"));
        assert_eq!(
            extract_carry_pair_group_id(&p1.client_order_id),
            extract_carry_pair_group_id(&p2.client_order_id)
        );
        assert!((p1.protective_stop_px - 94.0).abs() <= 0.02);
        assert!((p2.protective_stop_px - 106.0).abs() <= 0.02);
        assert_eq!(p1.take_profit_px, 0.0);
        assert_eq!(p2.take_profit_px, 0.0);

        let fill_bar_1 = OhlcvBar {
            id: 1,
            asset_id: 1,
            timeframe: "4h".to_string(),
            timestamp_ms: base_ts + step_4h,
            open: 100.0,
            high: 100.2,
            low: 99.8,
            close: 100.0,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: base_ts + step_4h,
            updated_at_ms: base_ts + step_4h,
        };
        let fill_bar_2 = OhlcvBar {
            asset_id: 2,
            ..fill_bar_1.clone()
        };
        fill_working_orders_with_config(
            &[long_leg.clone(), short_leg.clone()],
            &point_bars,
            &HashMap::from([(1, &fill_bar_1), (2, &fill_bar_2)]),
            base_ts + step_4h,
            step_4h,
            cfg.effective_maker_fee_bps(),
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.active_positions[&1].status, "OPEN");
        assert_eq!(state.active_positions[&2].status, "OPEN");

        // Bar 1: both legs rise +5.0% -> zero spread, Chandelier ratchet and TP remain disabled
        let mut up_long = long_leg.clone();
        up_long.mark_price = 105.0;
        let mut up_short = short_leg.clone();
        up_short.mark_price = 105.0;
        let up_bar_1 = OhlcvBar {
            open: 100.0,
            high: 105.2,
            low: 99.8,
            close: 105.0,
            timestamp_ms: base_ts + 2 * step_4h,
            ..fill_bar_1.clone()
        };
        let up_bar_2 = OhlcvBar {
            asset_id: 2,
            ..up_bar_1.clone()
        };
        process_intrabar_stops_and_funding(
            &[up_long, up_short],
            &point_bars,
            &HashMap::from([(1, &up_bar_1), (2, &up_bar_2)]),
            &HashSet::new(),
            base_ts + 3 * step_4h,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.active_positions.len(), 2);
        assert!((state.active_positions[&1].protective_stop_px - 94.0).abs() <= 0.02);
        assert_eq!(state.active_positions[&1].take_profit_px, 0.0);
        assert_eq!(state.stop_out_count, 0);

        // Bar 2: -2.2% basis spread (above -3.0% pair SL, below old 1.8% leg SL) stays OPEN
        let mut mild_long = long_leg.clone();
        mild_long.mark_price = 97.8;
        let mut mild_short = short_leg.clone();
        mild_short.mark_price = 100.0;
        let mild_bar_1 = OhlcvBar {
            open: 100.0,
            high: 100.2,
            low: 97.6,
            close: 97.8,
            timestamp_ms: base_ts + 3 * step_4h,
            ..fill_bar_1.clone()
        };
        let mild_bar_2 = OhlcvBar {
            asset_id: 2,
            open: 100.0,
            high: 100.2,
            low: 99.8,
            close: 100.0,
            ..mild_bar_1.clone()
        };
        process_intrabar_stops_and_funding(
            &[mild_long, mild_short],
            &point_bars,
            &HashMap::from([(1, &mild_bar_1), (2, &mild_bar_2)]),
            &HashSet::new(),
            base_ts + 4 * step_4h,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.active_positions.len(), 2);
        assert_eq!(state.stop_out_count, 0);

        // Bar 3: Long drops to 96.5 (-3.5%, still above 94.0 emergency SL) vs Short 100.0 => -3.5% <= -3.0% pair SL!
        let mut breach_long = long_leg;
        breach_long.mark_price = 96.5;
        let mut breach_short = short_leg;
        breach_short.mark_price = 100.0;
        let breach_bar_1 = OhlcvBar {
            open: 97.8,
            high: 98.0,
            low: 96.4,
            close: 96.5,
            timestamp_ms: base_ts + 4 * step_4h,
            ..fill_bar_1
        };
        let breach_bar_2 = OhlcvBar {
            asset_id: 2,
            open: 100.0,
            high: 100.2,
            low: 99.8,
            close: 100.0,
            ..breach_bar_1.clone()
        };
        let close_ts = base_ts + 5 * step_4h;
        process_intrabar_stops_and_funding(
            &[breach_long, breach_short],
            &point_bars,
            &HashMap::from([(1, &breach_bar_1), (2, &breach_bar_2)]),
            &HashSet::new(),
            close_ts,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        assert!(state.active_positions.is_empty());
        assert!(state.carry_position_pids.is_empty());
        assert_eq!(state.closed_positions.len(), 2);
        assert!(state
            .closed_positions
            .iter()
            .all(|p| p.exit_reason.as_deref() == Some(EXIT_REASON_CARRY_PAIR_STOP)));
        assert_eq!(state.stop_out_count, 1);
        assert_eq!(
            state.cooldown_until_ms.get(&1).map(|v| (v.0, v.2.as_str())),
            Some((close_ts + 3_600_000, "STOP_OUT"))
        );
        assert_eq!(
            state.cooldown_until_ms.get(&2).map(|v| (v.0, v.2.as_str())),
            Some((close_ts + 3_600_000, "STOP_OUT"))
        );

        let closed_net_sum: f64 = state
            .closed_positions
            .iter()
            .map(|p| p.realized_pnl_usdc)
            .sum();
        assert!((state.s4_attribution_usdc - closed_net_sum).abs() < 1e-4);
        assert!((state.s4_attribution_usdc - (state.realized_cash_equity - 10_000.0)).abs() < 0.02);
        assert_eq!(state.s1_attribution_usdc, 0.0);
        assert_eq!(state.s2_attribution_usdc, 0.0);
        assert_eq!(state.s3_attribution_usdc, 0.0);
        assert_eq!(state.sleeve_breakdown["S4"].trade_count, 2);
    }

    #[test]
    fn test_s4_emergency_leg_stop_triggers_immediate_carry_peer_stopped() {
        use aegis_risk::EXIT_REASON_CARRY_PEER_STOPPED;

        let (mut assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 20);
        let mut a1 = assets.remove(0);
        let mut a2 = assets.remove(0);
        let mut a5 = assets.remove(0);
        let mut a6 = assets.remove(0);
        for (a, id) in [(&mut a1, 1i64), (&mut a2, 2), (&mut a5, 5), (&mut a6, 6)] {
            a.id = id;
            a.mark_price = 100.0;
            a.mid_price = 100.0;
            a.oracle_price = 100.0;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
            a.day_volume_usdc = 30_000_000.0;
            a.open_interest_usdc = 25_000_000.0;
            a.funding_rate_hourly = 0.0;
        }

        let mut cfg = BacktestConfig {
            slippage_bps: 0.0,
            min_entry_interval_sec: 0,
            min_position_hold_sec: 0,
            enable_queue_partial_fills: false,
            ..BacktestConfig::default()
        };
        cfg.risk_limits.carry_pair_sl_pct = 0.030;
        cfg.risk_limits.carry_leg_emergency_sl_pct = 0.060;
        cfg.risk_limits.stop_out_cooldown_sec = 3600;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());
        let mut state = SimulationState::new(20_000.0);
        let base_ts = 1_700_000_000_000i64;
        let step_4h = 14_400_000i64;
        let point_bars: HashMap<i64, &[OhlcvBar]> = HashMap::from([
            (1, bars_by_asset[&1].as_slice()),
            (2, bars_by_asset[&2].as_slice()),
            (5, bars_by_asset[&3].as_slice()),
            (6, bars_by_asset[&4].as_slice()),
        ]);

        // Part A: Enter and fill Pair (1, 2) and unrelated Pair (5, 6)
        let partner_map = HashMap::from([(1, 2), (2, 1), (5, 6), (6, 5)]);
        let cycle = mk_s4_test_cycle(
            vec![
                mk_s4_test_carry_signal(&a1, 0.10, "OPEN_LONG"),
                mk_s4_test_carry_signal(&a2, -0.10, "OPEN_SHORT"),
                mk_s4_test_carry_signal(&a5, 0.10, "OPEN_LONG"),
                mk_s4_test_carry_signal(&a6, -0.10, "OPEN_SHORT"),
            ],
            partner_map,
        );
        let ledger0 = risk_engine.evaluate_ledger(20_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &[a1.clone(), a2.clone(), a5.clone(), a6.clone()],
            &point_bars,
            &cycle,
            &ledger0,
            base_ts,
            step_4h,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        let mk_bar = |aid: i64, low: f64, close: f64, ts: i64| OhlcvBar {
            id: 1,
            asset_id: aid,
            timeframe: "4h".to_string(),
            timestamp_ms: ts,
            open: 100.0,
            high: 100.2,
            low,
            close,
            volume: 10_000.0,
            funding_rate: 0.0,
            created_at_ms: ts,
            updated_at_ms: ts,
        };
        let fb1 = mk_bar(1, 99.8, 100.0, base_ts + step_4h);
        let fb2 = mk_bar(2, 99.8, 100.0, base_ts + step_4h);
        let fb5 = mk_bar(5, 99.8, 100.0, base_ts + step_4h);
        let fb6 = mk_bar(6, 99.8, 100.0, base_ts + step_4h);
        fill_working_orders_with_config(
            &[a1.clone(), a2.clone(), a5.clone(), a6.clone()],
            &point_bars,
            &HashMap::from([(1, &fb1), (2, &fb2), (5, &fb5), (6, &fb6)]),
            base_ts + step_4h,
            step_4h,
            cfg.effective_maker_fee_bps(),
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        // Intrabar crash on Leg 1 (low=93.0 <= 94.0) closes Leg 1 and atomically closes OPEN peer 2,
        // while leaving unrelated Pair (5, 6) untouched.
        let mut crash_a1 = a1.clone();
        crash_a1.mark_price = 93.5;
        let cb1 = mk_bar(1, 93.0, 93.5, base_ts + 2 * step_4h);
        let cb2 = mk_bar(2, 99.8, 100.0, base_ts + 2 * step_4h);
        let cb5 = mk_bar(5, 99.8, 100.0, base_ts + 2 * step_4h);
        let cb6 = mk_bar(6, 99.8, 100.0, base_ts + 2 * step_4h);
        let stop_ts = base_ts + 3 * step_4h;
        process_intrabar_stops_and_funding(
            &[crash_a1, a2, a5.clone(), a6.clone()],
            &point_bars,
            &HashMap::from([(1, &cb1), (2, &cb2), (5, &cb5), (6, &cb6)]),
            &HashSet::new(),
            stop_ts,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        assert!(!state.active_positions.contains_key(&1));
        assert!(!state.active_positions.contains_key(&2));
        assert!(state.active_positions.contains_key(&5));
        assert!(state.active_positions.contains_key(&6));
        assert_eq!(state.carry_position_pids.len(), 2);
        assert_eq!(state.stop_out_count, 1);
        assert_eq!(state.closed_positions.len(), 2);
        let c1 = state
            .closed_positions
            .iter()
            .find(|p| p.asset_id == 1)
            .unwrap();
        let c2 = state
            .closed_positions
            .iter()
            .find(|p| p.asset_id == 2)
            .unwrap();
        assert_eq!(c1.exit_reason.as_deref(), Some("PROTECTIVE_STOP_LONG"));
        assert_eq!(
            c2.exit_reason.as_deref(),
            Some(EXIT_REASON_CARRY_PEER_STOPPED)
        );
        assert_eq!(
            state.cooldown_until_ms.get(&1).map(|v| (v.0, v.2.as_str())),
            Some((stop_ts + 3_600_000, "STOP_OUT"))
        );
        assert_eq!(
            state.cooldown_until_ms.get(&2).map(|v| (v.0, v.2.as_str())),
            Some((stop_ts + 300_000, "CHURN_GUARD"))
        );
        let s4_closed_sum: f64 = state
            .closed_positions
            .iter()
            .map(|p| p.realized_pnl_usdc)
            .sum();
        assert!((state.s4_attribution_usdc - s4_closed_sum).abs() < 1e-4);
        assert_eq!(state.s3_attribution_usdc, 0.0);
        assert_eq!(state.sleeve_breakdown["S4"].trade_count, 2);

        // Part B: Emergency SL on an OPEN leg cancels a linked WORKING peer cleanly with zero fee
        let mut a3 = a1;
        let mut a4 = a5;
        a3.id = 3;
        a3.symbol = "SOL-USDC".to_string();
        a3.coin = "SOL".to_string();
        a3.mark_price = 100.0;
        a4.id = 4;
        a4.symbol = "AVAX-USDC".to_string();
        a4.coin = "AVAX".to_string();
        a4.mark_price = 100.0;

        let mut st_w = SimulationState::new(10_000.0);
        let pb_w: HashMap<i64, &[OhlcvBar]> = HashMap::from([
            (3, bars_by_asset[&1].as_slice()),
            (4, bars_by_asset[&2].as_slice()),
        ]);
        let cyc_w = mk_s4_test_cycle(
            vec![
                mk_s4_test_carry_signal(&a3, 0.10, "OPEN_LONG"),
                mk_s4_test_carry_signal(&a4, -0.10, "OPEN_SHORT"),
            ],
            HashMap::from([(3, 4), (4, 3)]),
        );
        let led_w = risk_engine.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &[a3.clone(), a4.clone()],
            &pb_w,
            &cyc_w,
            &led_w,
            base_ts,
            step_4h,
            &cfg,
            &risk_engine,
            &mut st_w,
        )
        .unwrap();
        let p4_id = st_w.active_positions[&4].id;

        // Fill ONLY leg 3; keep leg 4 as WORKING (bar misses 100.0)
        let fb3 = mk_bar(3, 99.8, 100.0, base_ts + step_4h);
        let fb4_miss = OhlcvBar {
            open: 105.0,
            high: 106.0,
            low: 104.0,
            close: 105.0,
            ..mk_bar(4, 104.0, 105.0, base_ts + step_4h)
        };
        fill_working_orders_with_config(
            &[a3.clone(), a4.clone()],
            &pb_w,
            &HashMap::from([(3, &fb3), (4, &fb4_miss)]),
            base_ts + step_4h,
            step_4h,
            cfg.effective_maker_fee_bps(),
            &cfg,
            &risk_engine,
            &mut st_w,
        )
        .unwrap();
        assert_eq!(st_w.active_positions[&3].status, "OPEN");
        assert_eq!(st_w.active_positions[&4].status, "WORKING");

        let mut crash_a3 = a3;
        crash_a3.mark_price = 93.5;
        let cb3 = mk_bar(3, 93.0, 93.5, base_ts + 2 * step_4h);
        let fees_before = st_w.total_fees_usdc;
        process_intrabar_stops_and_funding(
            &[crash_a3, a4],
            &pb_w,
            &HashMap::from([(3, &cb3), (4, &fb4_miss)]),
            &HashSet::new(),
            base_ts + 3 * step_4h,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut st_w,
        )
        .unwrap();
        assert!(st_w.active_positions.is_empty());
        assert!(!st_w.carry_position_pids.contains(&p4_id));
        assert!(st_w.carry_position_pids.is_empty());
        assert_eq!(st_w.closed_positions.len(), 1);
        assert_eq!(st_w.closed_positions[0].asset_id, 3);
        let leg3_exit_fee = st_w.closed_positions[0].fees_paid_usdc - fees_before;
        assert!((st_w.total_fees_usdc - (fees_before + leg3_exit_fee)).abs() < 1e-4);
    }

    #[test]
    fn test_s4_multi_pair_unhedged_timeout_2_vs_1() {
        let (mut assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 20);
        let mut a1 = assets.remove(0);
        let mut a2 = assets.remove(0);
        let mut a3 = assets.remove(0);
        for (a, id) in [(&mut a1, 1i64), (&mut a2, 2), (&mut a3, 3)] {
            a.id = id;
            a.mark_price = 100.0;
            a.mid_price = 100.0;
            a.oracle_price = 100.0;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
        }
        let mut cfg = BacktestConfig {
            slippage_bps: 0.0,
            min_position_hold_sec: 0,
            ..BacktestConfig::default()
        };
        cfg.allocator.carry_sleeve.unhedged_max_hold_hours = 2.0;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let base_ts = 1_700_000_000_000i64;
        let mk_open_carry = |pid: i64, aid: i64, coid: &str, side: &str, opened_ms: i64| {
            aegis_core::PositionRecord {
                id: pid,
                asset_id: aid,
                client_order_id: coid.to_string(),
                side: side.to_string(),
                status: "OPEN".to_string(),
                fsm_state: "FILLED_OPEN".to_string(),
                entry_price: 100.0,
                current_price: 100.0,
                exit_price: None,
                requested_quantity: 10.0,
                filled_quantity: 10.0,
                reserved_margin_usdc: 0.0,
                committed_notional_usdc: 1000.0,
                portfolio_weight: if side == "LONG" { 0.10 } else { -0.10 },
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: if side == "LONG" { 94.0 } else { 106.0 },
                entry_r0: 6.0,
                protective_stop_oid: None,
                take_profit_px: 0.0,
                take_profit_oid: None,
                highest_price_seen: 100.0,
                lowest_price_seen: 100.0,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.0,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: opened_ms,
                opened_at_ms: Some(opened_ms),
                closed_at_ms: None,
                updated_at_ms: opened_ms,
                exit_reason: None,
            }
        };

        // Case A: Group-tagged 2 vs 1 (paired 1x2 + orphan 3x4 opened earlier)
        let mut st_tagged = SimulationState::new(10_000.0);
        st_tagged.active_positions.insert(
            1,
            mk_open_carry(1, 1, "bt-cp-1x2-1700000000-l-1", "LONG", base_ts),
        );
        st_tagged.active_positions.insert(
            2,
            mk_open_carry(2, 2, "bt-cp-1x2-1700000000-s-2", "SHORT", base_ts),
        );
        st_tagged.active_positions.insert(
            3,
            mk_open_carry(
                3,
                3,
                "bt-cp-3x4-1699999000-l-3",
                "LONG",
                base_ts - 1_800_000,
            ),
        );
        st_tagged.carry_position_pids.extend([1, 2, 3]);
        st_tagged.next_pos_id = 10;

        let pb_tagged: HashMap<i64, &[OhlcvBar]> = HashMap::from([
            (1, bars_by_asset[&1].as_slice()),
            (2, bars_by_asset[&2].as_slice()),
            (3, bars_by_asset[&3].as_slice()),
        ]);
        let hold_cycle = mk_s4_test_cycle(
            vec![
                mk_s4_test_carry_signal(&a1, 0.10, "HOLD"),
                mk_s4_test_carry_signal(&a2, -0.10, "HOLD"),
                mk_s4_test_carry_signal(&a3, 0.10, "HOLD"),
            ],
            HashMap::from([(1, 2), (2, 1)]),
        );
        let eval_ts = base_ts + 3 * 3_600_000; // All 3 legs >= 3h (> 2.0h limit)
        let led_t = risk_engine.evaluate_ledger(10_000.0, &st_tagged.active_positions_snapshot());
        execute_rebalance_actions_with_duration(
            &[a1.clone(), a2.clone(), a3.clone()],
            &pb_tagged,
            &hold_cycle,
            &led_t,
            eval_ts,
            60_000,
            &cfg,
            &risk_engine,
            &mut st_tagged,
        )
        .unwrap();

        assert!(st_tagged.active_positions.contains_key(&1));
        assert!(st_tagged.active_positions.contains_key(&2));
        assert!(!st_tagged.active_positions.contains_key(&3));
        assert_eq!(st_tagged.closed_positions.len(), 1);
        assert_eq!(st_tagged.closed_positions[0].asset_id, 3);
        assert_eq!(
            st_tagged.closed_positions[0].exit_reason.as_deref(),
            Some("CARRY_UNHEDGED_TIMEOUT")
        );

        // Case B: Untagged 2 vs 1 chronological fallback (older pair 1+2 kept; surplus newer leg 3 closed)
        let mut st_untagged = SimulationState::new(10_000.0);
        st_untagged
            .active_positions
            .insert(1, mk_open_carry(1, 1, "bt-coid-1", "LONG", base_ts));
        st_untagged
            .active_positions
            .insert(2, mk_open_carry(2, 2, "bt-coid-2", "SHORT", base_ts));
        st_untagged.active_positions.insert(
            3,
            mk_open_carry(3, 3, "bt-coid-3", "LONG", base_ts + 60_000),
        );
        st_untagged.carry_position_pids.extend([1, 2, 3]);
        st_untagged.next_pos_id = 10;

        let led_u = risk_engine.evaluate_ledger(10_000.0, &st_untagged.active_positions_snapshot());
        execute_rebalance_actions_with_duration(
            &[a1, a2, a3],
            &pb_tagged,
            &hold_cycle,
            &led_u,
            eval_ts,
            60_000,
            &cfg,
            &risk_engine,
            &mut st_untagged,
        )
        .unwrap();

        assert!(st_untagged.active_positions.contains_key(&1));
        assert!(st_untagged.active_positions.contains_key(&2));
        assert!(!st_untagged.active_positions.contains_key(&3));
        assert_eq!(st_untagged.closed_positions.len(), 1);
        assert_eq!(st_untagged.closed_positions[0].asset_id, 3);
        assert_eq!(
            st_untagged.closed_positions[0].exit_reason.as_deref(),
            Some("CARRY_UNHEDGED_TIMEOUT")
        );
        assert!(
            (st_untagged.s4_attribution_usdc - st_untagged.closed_positions[0].realized_pnl_usdc)
                .abs()
                < 1e-4
        );
    }

    #[test]
    fn test_s4_signal_close_bypasses_min_hold_profit_gate_and_funding_defer() {
        let (mut assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 20);
        let mut a1 = assets.remove(0);
        let mut a2 = assets.remove(0);
        let mut a3 = assets.remove(0);
        let mut a4 = assets.remove(0);
        for (a, id) in [(&mut a1, 1i64), (&mut a2, 2), (&mut a3, 3), (&mut a4, 4)] {
            a.id = id;
            a.mark_price = 99.5; // -0.5% underwater for carry LONG (> -0.9% early-loser threshold)
            a.mid_price = 99.5;
            a.oracle_price = 99.5;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
        }
        a1.funding_rate_hourly = -0.0005; // favorable for LONG
        a2.mark_price = 100.5; // -0.5% underwater for carry SHORT (> -0.9% early-loser threshold)
        a2.mid_price = 100.5;
        a2.oracle_price = 100.5;
        a2.funding_rate_hourly = 0.0005; // favorable for SHORT
        a3.mark_price = 100.5; // +0.5% (not early loser) with favorable funding -> triggers defer
        a3.mid_price = 100.5;
        a3.oracle_price = 100.5;
        a3.funding_rate_hourly = -0.0005;
        a4.mark_price = 100.5; // +0.5% (< 2% min net profit) with neutral funding -> triggers profit gate
        a4.mid_price = 100.5;
        a4.oracle_price = 100.5;
        a4.funding_rate_hourly = 0.0;

        // 300s before UTC hour boundary (ms_to_hour = 300_000 <= 900_000)
        let close_ts = 1_700_002_500_000i64;
        assert_eq!(3_600_000 - close_ts.rem_euclid(3_600_000), 300_000);

        let cfg = BacktestConfig {
            slippage_bps: 0.0,
            min_position_hold_sec: 900,
            profit_gate_signal_exits: true,
            signal_exit_min_net_profit_pct: 0.02,
            funding_exit_timing_enabled: true,
            funding_exit_defer_window_sec: 900,
            funding_entry_defer_min_rate_hourly: 0.0001,
            ..BacktestConfig::default()
        };
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let mk_open = |pid: i64, aid: i64, coid: &str, side: &str, opened_ms: i64, is_s1: bool| {
            aegis_core::PositionRecord {
                id: pid,
                asset_id: aid,
                client_order_id: coid.to_string(),
                side: side.to_string(),
                status: "OPEN".to_string(),
                fsm_state: "FILLED_OPEN".to_string(),
                entry_price: 100.0,
                current_price: 100.0,
                exit_price: None,
                requested_quantity: 10.0,
                filled_quantity: 10.0,
                reserved_margin_usdc: 0.0,
                committed_notional_usdc: 1000.0,
                portfolio_weight: if side == "LONG" { 0.10 } else { -0.10 },
                s1_weight_contrib: if is_s1 { 0.10 } else { 0.0 },
                s2_weight_contrib: 0.0,
                s3_weight_contrib: if is_s1 { 0.0 } else { 0.10 },
                protective_stop_px: if side == "LONG" { 94.0 } else { 106.0 },
                entry_r0: 6.0,
                protective_stop_oid: None,
                take_profit_px: if is_s1 { 112.0 } else { 0.0 },
                take_profit_oid: None,
                highest_price_seen: 100.0,
                lowest_price_seen: 100.0,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.0,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: opened_ms,
                opened_at_ms: Some(opened_ms),
                closed_at_ms: None,
                updated_at_ms: opened_ms,
                exit_reason: None,
            }
        };

        let mut state = SimulationState::new(10_000.0);
        // Carry Leg 1 past min_hold (held 2000s), Carry Leg 2 inside min_hold (held 60s),
        // BOTH underwater AND earning favorable funding near :00.
        state.active_positions.insert(
            1,
            mk_open(
                1,
                1,
                "bt-cp-1x2-1700000500-l-1",
                "LONG",
                close_ts - 2_000_000,
                false,
            ),
        );
        state.active_positions.insert(
            2,
            mk_open(
                2,
                2,
                "bt-cp-1x2-1700000500-s-2",
                "SHORT",
                close_ts - 60_000,
                false,
            ),
        );
        state.carry_position_pids.extend([1, 2]);
        // Non-carry S1 controls: a3 (held 2000s, favorable funding -> defer), a4 (held 2000s, underwater -> profit gate)
        state.active_positions.insert(
            3,
            mk_open(3, 3, "bt-coid-3", "LONG", close_ts - 2_000_000, true),
        );
        state.active_positions.insert(
            4,
            mk_open(4, 4, "bt-coid-4", "LONG", close_ts - 2_000_000, true),
        );
        state.next_pos_id = 10;

        let pb: HashMap<i64, &[OhlcvBar]> = HashMap::from([
            (1, bars_by_asset[&1].as_slice()),
            (2, bars_by_asset[&2].as_slice()),
            (3, bars_by_asset[&3].as_slice()),
            (4, bars_by_asset[&4].as_slice()),
        ]);
        let mut s3_close = mk_s4_test_carry_signal(&a3, 0.0, "CLOSE");
        s3_close.event_trigger = None;
        let mut s4_close = mk_s4_test_carry_signal(&a4, 0.0, "CLOSE");
        s4_close.event_trigger = None;

        let cycle = mk_s4_test_cycle(
            vec![
                mk_s4_test_carry_signal(&a1, 0.0, "CLOSE"),
                mk_s4_test_carry_signal(&a2, 0.0, "CLOSE"),
                s3_close,
                s4_close,
            ],
            HashMap::new(),
        );
        let ledger = risk_engine.evaluate_ledger(10_000.0, &state.active_positions_snapshot());
        execute_rebalance_actions_with_duration(
            &[a1, a2, a3, a4],
            &pb,
            &cycle,
            &ledger,
            close_ts,
            60_000,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        assert!(!state.active_positions.contains_key(&1));
        assert!(!state.active_positions.contains_key(&2));
        assert!(state.carry_position_pids.is_empty());
        // Non-carry S1 controls remain blocked by funding_exit_defer (a3) and profit_gate (a4)
        assert!(state.active_positions.contains_key(&3));
        assert!(state.active_positions.contains_key(&4));
        assert_eq!(state.funding_exit_defer_blocks, 1);
        assert_eq!(state.profit_gate_blocks, 1);

        assert_eq!(state.closed_positions.len(), 2);
        assert!(state
            .closed_positions
            .iter()
            .all(|p| p.exit_reason.as_deref() == Some("CLOSE")));
        assert_eq!(state.sleeve_breakdown["S4"].trade_count, 2);
        let s4_sum: f64 = state
            .closed_positions
            .iter()
            .map(|p| p.realized_pnl_usdc)
            .sum();
        assert!((state.s4_attribution_usdc - s4_sum).abs() < 1e-4);
    }

    #[test]
    fn test_s4_post_stop_cooldown_and_pre_signal_unhedged_prevent_ping_pong() {
        use aegis_risk::EXIT_REASON_CARRY_PEER_STOPPED;

        let (mut assets, bars_by_asset) = BacktestEngine::generate_canonical_dataset(10, 20);
        let mut a1 = assets.remove(0);
        let mut a2 = assets.remove(0);
        let mut a3 = assets.remove(0);
        let mut a4 = assets.remove(0);
        for (a, id) in [(&mut a1, 1i64), (&mut a2, 2), (&mut a3, 3), (&mut a4, 4)] {
            a.id = id;
            a.mark_price = 100.0;
            a.mid_price = 100.0;
            a.oracle_price = 100.0;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
            a.day_volume_usdc = 30_000_000.0;
            a.open_interest_usdc = 25_000_000.0;
            a.is_core_eligible = true;
            a.is_event_eligible = true;
        }
        a1.funding_rate_hourly = -0.0008;
        a2.funding_rate_hourly = 0.0008;
        a3.funding_rate_hourly = -0.0006;
        a4.funding_rate_hourly = 0.0006;

        let base_ts = 1_700_000_000_000i64;
        let step_4h = 14_400_000i64;
        let pb: HashMap<i64, &[OhlcvBar]> = HashMap::from([
            (1, bars_by_asset[&1].as_slice()),
            (2, bars_by_asset[&2].as_slice()),
            (3, bars_by_asset[&3].as_slice()),
            (4, bars_by_asset[&4].as_slice()),
        ]);
        let mut cfg = BacktestConfig {
            slippage_bps: 0.0,
            min_entry_interval_sec: 0,
            min_position_hold_sec: 0,
            enable_queue_partial_fills: false,
            ..BacktestConfig::default()
        };
        cfg.allocator.carry_sleeve.unhedged_max_hold_hours = 2.0;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        // 1. Partner on post-stop cooldown (CARRY_PAIR_STOP / CARRY_PEER_STOPPED) blocks orphan Leg 1
        let mut st_cd = SimulationState::new(10_000.0);
        st_cd.cooldown_until_ms.insert(
            2,
            (
                base_ts + 300_000,
                a2.symbol.clone(),
                "CHURN_GUARD".to_string(),
            ),
        );
        let cycle_cd = mk_s4_test_cycle(
            vec![
                mk_s4_test_carry_signal(&a1, 0.10, "OPEN_LONG"),
                mk_s4_test_carry_signal(&a2, -0.10, "OPEN_SHORT"),
            ],
            HashMap::from([(1, 2), (2, 1)]),
        );
        let led_cd = risk_engine.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &[a1.clone(), a2.clone()],
            &pb,
            &cycle_cd,
            &led_cd,
            base_ts,
            step_4h,
            &cfg,
            &risk_engine,
            &mut st_cd,
        )
        .unwrap();
        assert!(
            st_cd.active_positions.is_empty() && st_cd.carry_position_pids.is_empty(),
            "Leg 1 must not open alone when partner Leg 2 is on cooldown"
        );

        // max_entries_per_bar = 1 also blocks a fresh carry pair cleanly
        let mut cfg_cap = cfg.clone();
        cfg_cap.max_entries_per_bar = 1;
        let mut st_cap = SimulationState::new(10_000.0);
        execute_rebalance_actions_with_duration(
            &[a1.clone(), a2.clone()],
            &pb,
            &cycle_cd,
            &led_cd,
            base_ts,
            step_4h,
            &cfg_cap,
            &risk_engine,
            &mut st_cap,
        )
        .unwrap();
        assert!(st_cap.active_positions.is_empty());
        assert!(st_cap.max_entries_per_bar_blocks > 0);

        // 2. Atomic rollback when Partner B fails sizing (plan.approved == false), while valid pair (3, 4) survives
        let mut st_rb = SimulationState::new(10_000.0);
        let cycle_rb = mk_s4_test_cycle(
            vec![
                mk_s4_test_carry_signal(&a1, 0.10, "OPEN_LONG"),
                // $10,000 * 0.0005 = $5 < min_order_notional_usdc ($12) => plan.approved == false
                mk_s4_test_carry_signal(&a2, -0.0005, "OPEN_SHORT"),
                mk_s4_test_carry_signal(&a3, 0.08, "OPEN_LONG"),
                mk_s4_test_carry_signal(&a4, -0.08, "OPEN_SHORT"),
            ],
            HashMap::from([(1, 2), (2, 1), (3, 4), (4, 3)]),
        );
        execute_rebalance_actions_with_duration(
            &[a1.clone(), a2.clone(), a3.clone(), a4.clone()],
            &pb,
            &cycle_rb,
            &led_cd,
            base_ts,
            step_4h,
            &cfg,
            &risk_engine,
            &mut st_rb,
        )
        .unwrap();
        assert!(!st_rb.active_positions.contains_key(&1));
        assert!(!st_rb.active_positions.contains_key(&2));
        assert!(st_rb.active_positions.contains_key(&3));
        assert!(st_rb.active_positions.contains_key(&4));
        assert_eq!(st_rb.carry_position_pids.len(), 2);

        // 3. Pre-signal close_stale_unhedged_carry_legs prevents same-bar ping-pong into partner
        let mut st_pre = SimulationState::new(10_000.0);
        st_pre.active_positions.insert(
            1,
            aegis_core::PositionRecord {
                id: 1,
                asset_id: 1,
                client_order_id: "bt-cp-1x2-1699980000-l-1".to_string(),
                side: "LONG".to_string(),
                status: "OPEN".to_string(),
                fsm_state: "FILLED_OPEN".to_string(),
                entry_price: 100.0,
                current_price: 100.0,
                exit_price: None,
                requested_quantity: 10.0,
                filled_quantity: 10.0,
                reserved_margin_usdc: 0.0,
                committed_notional_usdc: 1000.0,
                portfolio_weight: 0.10,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.10,
                protective_stop_px: 94.0,
                entry_r0: 6.0,
                protective_stop_oid: None,
                take_profit_px: 0.0,
                take_profit_oid: None,
                highest_price_seen: 100.0,
                lowest_price_seen: 100.0,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: 0.0,
                fees_paid_usdc: 0.0,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: None,
                created_at_ms: base_ts,
                opened_at_ms: Some(base_ts),
                closed_at_ms: None,
                updated_at_ms: base_ts,
                exit_reason: None,
            },
        );
        st_pre.carry_position_pids.insert(1);
        st_pre.next_pos_id = 10;

        let eval_ts = base_ts + 3 * 3_600_000;
        let closed_cnt = close_stale_unhedged_carry_legs(
            &[a1.clone(), a2.clone()],
            &pb,
            eval_ts,
            step_4h,
            &cfg,
            &mut st_pre,
        )
        .unwrap();
        assert_eq!(closed_cnt, 1);
        assert!(st_pre.active_positions.is_empty());
        assert_eq!(
            st_pre.closed_positions[0].exit_reason.as_deref(),
            Some("CARRY_UNHEDGED_TIMEOUT")
        );

        let cooldowns = build_active_cooldown_views(eval_ts, &mut st_pre);
        assert!(cooldowns.iter().any(|c| c.asset_id == 1));
        let active_snap = st_pre.active_positions_snapshot();
        let led_pre = risk_engine.evaluate_ledger(st_pre.realized_cash_equity, &active_snap);
        let held_ctxs = build_held_position_contexts(
            &active_snap,
            &st_pre.chop_position_pids,
            &st_pre.carry_position_pids,
            led_pre.total_equity_usdc,
        );
        assert!(held_ctxs.is_empty());

        let mut sig_cfg = cfg.allocator.clone();
        sig_cfg.s1_carry_mom_budget = 0.0;
        sig_cfg.s2_trend_breakout_budget = 0.0;
        sig_cfg.s3_event_reversion_budget = 0.0;
        sig_cfg.carry_sleeve.enabled = true;
        sig_cfg.carry_sleeve.budget = 0.20;
        sig_cfg.carry_sleeve.min_spread_bps = 0.75;
        sig_cfg.carry_sleeve.max_pair_beta_gap = 0.50;
        let sig_engine = SignalEngine::new(sig_cfg);
        let cycle_after = sig_engine.evaluate_cycle_with_portfolio_context(
            &[a1.clone(), a2.clone()],
            &pb,
            &held_ctxs,
            &cooldowns,
            &PortfolioCycleContext {
                now_ms: Some(eval_ts),
                ..PortfolioCycleContext::default()
            },
        );
        execute_rebalance_actions_with_duration(
            &[a1.clone(), a2.clone()],
            &pb,
            &cycle_after,
            &led_pre,
            eval_ts,
            step_4h,
            &cfg,
            &risk_engine,
            &mut st_pre,
        )
        .unwrap();
        assert!(
            st_pre.active_positions.is_empty(),
            "Pre-signal CARRY_UNHEDGED_TIMEOUT + cooldown must leave zero orphan ping-pong legs"
        );

        // 4. End-to-end run_walk_forward after CARRY_PEER_STOPPED cooldown shows zero single-leg ping-pong
        let mut wf_bars: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for (aid, fr) in [(1i64, -0.0008), (2i64, 0.0008)] {
            let series: Vec<OhlcvBar> = (0..32)
                .map(|i| {
                    let ts = base_ts + (i as i64) * step_4h;
                    let (low, close) = if aid == 1 && i == 23 {
                        (91.5, 92.0) // Triggers emergency stop on Leg 1 -> CARRY_PEER_STOPPED on Leg 2
                    } else {
                        (99.8, 100.0)
                    };
                    OhlcvBar {
                        id: i as i64 + 1,
                        asset_id: aid,
                        timeframe: "4h".to_string(),
                        timestamp_ms: ts,
                        open: 100.0,
                        high: 100.2,
                        low,
                        close,
                        volume: 100_000.0,
                        funding_rate: fr,
                        created_at_ms: ts,
                        updated_at_ms: ts,
                    }
                })
                .collect();
            wf_bars.insert(aid, series);
        }
        let mut wf_cfg = BacktestConfig {
            warmup_bars: 20,
            days: 6,
            slippage_bps: 0.0,
            min_entry_interval_sec: 0,
            min_position_hold_sec: 0,
            enable_queue_partial_fills: false,
            stop_out_cooldown_override_bars: Some(3),
            ..BacktestConfig::default()
        };
        wf_cfg.allocator.s1_carry_mom_budget = 0.0;
        wf_cfg.allocator.s2_trend_breakout_budget = 0.0;
        wf_cfg.allocator.s3_event_reversion_budget = 0.0;
        wf_cfg.allocator.carry_sleeve.enabled = true;
        wf_cfg.allocator.carry_sleeve.budget = 0.20;
        wf_cfg.allocator.carry_sleeve.min_spread_bps = 0.75;
        wf_cfg.allocator.carry_sleeve.max_pair_beta_gap = 0.50;
        wf_cfg.risk_limits.carry_pair_sl_pct = 0.030;
        wf_cfg.risk_limits.carry_leg_emergency_sl_pct = 0.060;

        let wf_engine = BacktestEngine::new(wf_cfg);
        let wf_rep = wf_engine.run_walk_forward(&[a1, a2], &wf_bars).unwrap();
        assert!(
            wf_rep
                .closed_positions
                .iter()
                .any(|t| t.exit_reason.as_deref() == Some(EXIT_REASON_CARRY_PEER_STOPPED)),
            "Expected CARRY_PEER_STOPPED close in walk-forward run"
        );
        assert!(
            wf_rep
                .closed_positions
                .iter()
                .all(|t| t.exit_reason.as_deref() != Some("CARRY_UNHEDGED_TIMEOUT")),
            "Zero CARRY_UNHEDGED_TIMEOUT ping-pong trades expected after stop cooldown: {:?}",
            wf_rep
                .closed_positions
                .iter()
                .map(|t| (&t.asset_id, &t.exit_reason))
                .collect::<Vec<_>>()
        );
        for snap in &wf_rep.equity_curve {
            assert_eq!(
                snap.open_long_count, snap.open_short_count,
                "Carry pair must remain balanced or flat at every bar close (ts={})",
                snap.created_at_ms
            );
        }
    }

    #[test]
    fn test_v3_backtest_s5_tradfi_attribution_and_sleeve_breakdown_reconciliation() {
        let (mut assets, mut bars_by_asset) = BacktestEngine::generate_canonical_dataset(20, 48);
        let base_bars = bars_by_asset[&1].clone();

        // Add 3 HIP-3 xyz TradFi assets (NVDA, EUR, BRENTOIL) with distinct oscillating paths & carry
        let specs = [
            (
                10_001_i64,
                "xyz:NVDA",
                120.0_f64,
                0.01_f64,
                0.006_f64,
                -0.00012_f64,
            ),
            (
                10_002_i64,
                "xyz:BRENTOIL",
                75.0_f64,
                0.01_f64,
                0.006_f64,
                -0.00009_f64,
            ),
            (
                10_003_i64,
                "xyz:EUR",
                1.10_f64,
                0.0001_f64,
                0.0008_f64,
                -0.00007_f64,
            ),
        ];
        for (aid, coin, base_px, tick, half_range, fr) in specs {
            let mut px = base_px;
            let mut series = Vec::with_capacity(base_bars.len());
            for (idx, b) in base_bars.iter().enumerate() {
                let wave = ((idx as f64) * 0.35 + (aid as f64)).sin() * (half_range * 1.8);
                let open = px;
                px = (px * (1.0 + wave + 0.0003)).max(base_px * 0.5);
                series.push(OhlcvBar {
                    id: (idx + 1) as i64,
                    asset_id: aid,
                    timeframe: "4h".to_string(),
                    timestamp_ms: b.timestamp_ms,
                    open,
                    high: open.max(px) * (1.0 + half_range),
                    low: open.min(px) * (1.0 - half_range),
                    close: px,
                    volume: 150_000.0,
                    funding_rate: fr,
                    created_at_ms: b.timestamp_ms,
                    updated_at_ms: b.timestamp_ms,
                });
            }
            let last_close = series.last().unwrap().close;
            assets.push(ExchangeAsset {
                id: aid,
                symbol: format!("{coin}-USDC"),
                coin: coin.to_string(),
                asset_index: 100_000 + (aid % 100) as u32,
                sz_decimals: 3,
                tick_size: tick,
                lot_step_size: 0.001,
                max_leverage: 20.0,
                mark_price: last_close,
                mid_price: last_close,
                oracle_price: last_close,
                funding_rate_hourly: fr,
                day_volume_usdc: 30_000_000.0,
                open_interest_usdc: 20_000_000.0,
                prev_day_price: last_close,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: false,
                created_at_ms: base_bars[0].timestamp_ms,
                updated_at_ms: base_bars[0].timestamp_ms,
            });
            bars_by_asset.insert(aid, series);
        }

        // 1. With v3-meds1-with-xyz profile (S5 enabled): S5 attributes trades and reconciles total PnL
        let mut cfg_xyz = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1WithXyz.apply_to(&mut cfg_xyz);
        cfg_xyz.insert("backtest_warmup_bars", "48");
        let bt_xyz = BacktestEngine::from_config_map(&cfg_xyz, 20);
        let rep_xyz = bt_xyz.run_walk_forward(&assets, &bars_by_asset).unwrap();

        assert!(
            rep_xyz.sleeve_breakdown.contains_key("S5"),
            "BacktestReport.sleeve_breakdown must include S5 when enable_hip3_xyz_tradfi=true"
        );
        let s5_bd = &rep_xyz.sleeve_breakdown["S5"];
        assert!(
            s5_bd.trade_count > 0 || rep_xyz.s5_attribution_usdc.abs() > 1e-6,
            "Expected active S5 TradFi trades/attribution, got breakdown={s5_bd:?}, attr={}",
            rep_xyz.s5_attribution_usdc
        );
        assert!(
            (rep_xyz.s5_attribution_usdc - s5_bd.net_pnl_usdc).abs() <= 0.02,
            "s5_attribution_usdc ({}) must match sleeve_breakdown[S5].net_pnl_usdc ({})",
            rep_xyz.s5_attribution_usdc,
            s5_bd.net_pnl_usdc
        );
        let sleeve_sum = rep_xyz.s1_attribution_usdc
            + rep_xyz.s2_attribution_usdc
            + rep_xyz.s3_attribution_usdc
            + rep_xyz.s4_attribution_usdc
            + rep_xyz.s5_attribution_usdc;
        let total_pnl = rep_xyz.final_equity_usdc - rep_xyz.initial_equity_usdc;
        assert!(
            (sleeve_sum - total_pnl).abs() < 0.35,
            "5-sleeve attribution sum ({sleeve_sum:.2}) must reconcile with total PnL ({total_pnl:.2})"
        );

        // 2. With pure crypto v3-meds1-diversified (enable_hip3_xyz_tradfi=false): zero S5 attribution & no S5 key
        let mut cfg_crypto = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1Diversified.apply_to(&mut cfg_crypto);
        cfg_crypto.insert("backtest_warmup_bars", "48");
        let bt_crypto = BacktestEngine::from_config_map(&cfg_crypto, 20);
        let rep_crypto = bt_crypto.run_walk_forward(&assets, &bars_by_asset).unwrap();
        assert_eq!(rep_crypto.s5_attribution_usdc, 0.0);
        assert!(!rep_crypto.sleeve_breakdown.contains_key("S5"));
    }

    fn s5_test_asset(
        base: &ExchangeAsset,
        id: i64,
        sym: &str,
        coin: &str,
        px: f64,
        tick: f64,
    ) -> ExchangeAsset {
        let mut a = base.clone();
        a.id = id;
        a.symbol = sym.to_string();
        a.coin = coin.to_string();
        a.mark_price = px;
        a.mid_price = px;
        a.oracle_price = px;
        a.tick_size = tick;
        a.lot_step_size = 0.001;
        a.funding_rate_hourly = 0.0;
        a.day_volume_usdc = 50_000_000.0;
        a
    }

    fn s5_test_bars(asset_id: i64, t0: i64, bar_ms: i64, px: f64, half_frac: f64) -> Vec<OhlcvBar> {
        (0..20)
            .map(|i| {
                let ts = t0 + (i as i64) * bar_ms;
                OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: ts,
                    open: px,
                    high: px * (1.0 + half_frac),
                    low: px * (1.0 - half_frac),
                    close: px,
                    volume: 500_000.0,
                    funding_rate: 0.0,
                    created_at_ms: ts,
                    updated_at_ms: ts,
                }
            })
            .collect()
    }

    fn s5_test_sig(
        asset: &ExchangeAsset,
        w: f64,
        action: &str,
        is_tradfi: bool,
    ) -> aegis_signals::SleeveSignalInput {
        aegis_signals::SleeveSignalInput {
            asset_id: asset.id,
            symbol: asset.symbol.clone(),
            coin: asset.coin.clone(),
            mark_price: asset.mark_price,
            day_volume_usdc: asset.day_volume_usdc,
            funding_rate_hourly: 0.0,
            annualized_vol: if is_tradfi { 0.15 } else { 0.25 },
            market_beta: if is_tradfi { 0.2 } else { 0.5 },
            s1_mom_score: if is_tradfi { 0.0 } else { 0.8 },
            s1_carry_score: 0.0,
            s2_trend_alignment: 0,
            s2_vol_surge_ratio: 1.0,
            s3_funding_zscore: 0.0,
            s3_flush_atr_mult: 0.0,
            w_s1_carry_mom: if is_tradfi { 0.0 } else { w },
            w_s2_trend_breakout: 0.0,
            w_s3_event_reversion: if is_tradfi { w } else { 0.0 },
            raw_combined_weight: w,
            target_weight: w,
            current_weight: 0.0,
            delta_weight: w,
            event_trigger: is_tradfi.then(|| aegis_signals::TRIGGER_TRADFI_REV_CARRY.to_string()),
            rebalance_action: action.to_string(),
        }
    }

    #[test]
    fn test_s5_tradfi_risk_atr_floor_fill_ioc_stop_be_stagnation_and_early_loser_parity() {
        use crate::settlement::{
            execute_rebalance_actions_with_duration, fill_working_orders_with_config,
            process_intrabar_stops_and_funding, resolve_bar_atr_for_asset,
        };
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput};

        let mut base_cfg_map = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1WithXyz.apply_to(&mut base_cfg_map);
        base_cfg_map.insert("min_position_hold_sec", "900");
        base_cfg_map.insert("min_entry_interval_sec", "0");
        base_cfg_map.insert("max_alo_chase_ticks", "2");
        base_cfg_map.insert("maker_first_low_urgency_entries", "false");
        base_cfg_map.insert("backtest_enable_queue_partial_fills", "false");
        base_cfg_map.insert("slippage_bps", "0.0");
        base_cfg_map.insert("backtest_half_spread_bps", "0.0");
        base_cfg_map.insert("backtest_impact_coeff_bps", "0.0");
        base_cfg_map.insert("backtest_simulated_latency_ms", "0");
        base_cfg_map.insert("funding_entry_timing_enabled", "false");
        base_cfg_map.insert("funding_exit_timing_enabled", "false");
        base_cfg_map.insert("profit_gate_signal_exits", "false");

        let wide_cfg = BacktestConfig::from_config_map(&base_cfg_map, 10);
        let wide_risk = RiskEngine::new(wide_cfg.risk_limits.clone());

        let (base_assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let eur = s5_test_asset(
            &base_assets[0],
            1001,
            "xyz:EUR-USDC",
            "xyz:EUR",
            1.10,
            0.0001,
        );
        let nvda = s5_test_asset(
            &base_assets[0],
            1002,
            "xyz:NVDA-USDC",
            "xyz:NVDA",
            120.0,
            0.01,
        );
        let btc = s5_test_asset(&base_assets[0], 1, "BTC-USDC", "BTC", 120.0, 0.01);
        let assets = vec![eur.clone(), nvda.clone(), btc.clone()];

        let t0 = 1_700_000_000_000_i64;
        let bar_ms = 14_400_000_i64; // 4h
        let mut bars_map = HashMap::new();
        bars_map.insert(1001_i64, s5_test_bars(1001, t0, bar_ms, 1.10, 0.00075)); // 15 bps TR
        bars_map.insert(1002_i64, s5_test_bars(1002, t0, bar_ms, 120.0, 0.00075)); // 15 bps TR
        bars_map.insert(1_i64, s5_test_bars(1, t0, bar_ms, 120.0, 0.00075)); // 15 bps TR
        let flat_tiny_bars = s5_test_bars(9999, t0, bar_ms, 100.0, 0.00025); // 5 bps TR -> tests 10 bps vs 40 bps floor

        // Verify resolve_bar_atr_for_asset floors: 10 bps for TradFi vs 40 bps for crypto
        let tf_atr =
            resolve_bar_atr_for_asset(&flat_tiny_bars, 100.0, 0.08, &wide_cfg, bar_ms, true);
        let cr_atr =
            resolve_bar_atr_for_asset(&flat_tiny_bars, 100.0, 0.04, &wide_cfg, bar_ms, false);
        assert!(
            (tf_atr / 100.0 - 0.0010).abs() < 1e-6,
            "TradFi ATR floor must be 10 bps, got {}",
            tf_atr / 100.0
        );
        assert!(
            (cr_atr / 100.0 - 0.0040).abs() < 1e-6,
            "Crypto ATR floor must be 40 bps, got {}",
            cr_atr / 100.0
        );

        let point_bars: HashMap<i64, &[OhlcvBar]> =
            bars_map.iter().map(|(&k, v)| (k, v.as_slice())).collect();
        let entry_ts = t0 + 20 * bar_ms;
        let base_cycle = SignalCycleOutput {
            signals: vec![
                s5_test_sig(&eur, 0.06, "OPEN_LONG", true),
                s5_test_sig(&nvda, 0.06, "OPEN_LONG", true),
                s5_test_sig(&btc, 0.12, "OPEN_LONG", false),
            ],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Standard,
            leverage_multiplier: 1.0,
            s1_gross_weight: 0.12,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.12,
            total_gross_weight: 0.24,
            total_net_weight: 0.24,
            carry_partner_by_asset: HashMap::new(),
        };

        // ── Part A: Round 2A wide trend defaults (5.0x ATR SL, 12.0x ATR TP, 1.50R BE, 0h stag, early_loser=false) ──
        let mut wide_state = SimulationState::new(10_000.0);
        let wide_ledger = wide_risk.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &base_cycle,
            &wide_ledger,
            entry_ts,
            bar_ms,
            &wide_cfg,
            &wide_risk,
            &mut wide_state,
        )
        .unwrap();

        let fill_eur = OhlcvBar {
            high: 1.1005,
            low: 1.0995,
            ..bars_map[&1001][19].clone()
        };
        let fill_btc = OhlcvBar {
            high: 120.05,
            low: 119.95,
            ..bars_map[&1][19].clone()
        };
        let mut cur_fill = HashMap::new();
        cur_fill.insert(1001_i64, &fill_eur);
        cur_fill.insert(1_i64, &fill_btc);
        fill_working_orders_with_config(
            &[eur.clone(), btc.clone()],
            &point_bars,
            &cur_fill,
            entry_ts + bar_ms,
            bar_ms,
            wide_cfg.effective_maker_fee_bps(),
            &wide_cfg,
            &wide_risk,
            &mut wide_state,
        )
        .unwrap();
        let wide_eur = &wide_state.active_positions[&1001];
        let wide_sl_pct =
            (wide_eur.entry_price - wide_eur.protective_stop_px) / wide_eur.entry_price;
        let wide_tp_pct = (wide_eur.take_profit_px - wide_eur.entry_price) / wide_eur.entry_price;
        assert!(
            (wide_sl_pct - 0.0075).abs() < 0.0005,
            "Round 2A wide default xyz:EUR fill SL must be ~75 bps (15 bps * 5.0), got {:.5}",
            wide_sl_pct
        );
        assert!(
            (wide_tp_pct - 0.0180).abs() < 0.0008,
            "Round 2A wide default xyz:EUR fill TP must be ~180 bps (15 bps * 12.0), got {:.5}",
            wide_tp_pct
        );
        let wide_btc = &wide_state.active_positions[&1];
        let wide_btc_sl_pct =
            (wide_btc.entry_price - wide_btc.protective_stop_px) / wide_btc.entry_price;
        assert!(wide_btc_sl_pct >= 0.0080);

        // Wide IOC escalation for xyz:NVDA (~75 bps SL)
        wide_state
            .active_positions
            .get_mut(&1002)
            .unwrap()
            .chase_count = 2;
        let wide_ioc_ledger = wide_risk.evaluate_ledger(
            wide_state.realized_cash_equity,
            &wide_state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            std::slice::from_ref(&nvda),
            &point_bars,
            &SignalCycleOutput {
                signals: vec![s5_test_sig(&nvda, 0.06, "HOLD", true)],
                ..base_cycle.clone()
            },
            &wide_ioc_ledger,
            entry_ts + bar_ms,
            bar_ms,
            &wide_cfg,
            &wide_risk,
            &mut wide_state,
        )
        .unwrap();
        assert_eq!(wide_state.ioc_escalations, 1);
        let wide_nvda = &wide_state.active_positions[&1002];
        let wide_nvda_sl =
            (wide_nvda.entry_price - wide_nvda.protective_stop_px) / wide_nvda.entry_price;
        assert!((wide_nvda_sl - 0.0075).abs() < 0.0005);

        // Wide 1.50R BE: +0.88R does NOT ratchet stop above entry; +1.55R DOES ratchet above entry
        let w_eur_entry = wide_state.active_positions[&1001].entry_price;
        let w_eur_r0 = wide_state.active_positions[&1001].entry_r0;
        let mut w_eur_088 = eur.clone();
        w_eur_088.mark_price = w_eur_entry + 0.50 * w_eur_r0;
        let bar_088 = OhlcvBar {
            open: w_eur_entry,
            high: w_eur_entry + 0.88 * w_eur_r0,
            low: w_eur_entry,
            close: w_eur_088.mark_price,
            ..bars_map[&1001][19].clone()
        };
        let mut cur_w_be = HashMap::new();
        cur_w_be.insert(1001_i64, &bar_088);
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&w_eur_088),
            &point_bars,
            &cur_w_be,
            &HashSet::new(),
            entry_ts + 2 * bar_ms,
            bar_ms,
            4.0,
            &wide_cfg,
            &wide_risk,
            &mut wide_state,
        )
        .unwrap();
        assert!(
            wide_state.active_positions[&1001].protective_stop_px < w_eur_entry,
            "Round 2A 1.50R BE must NOT ratchet at +0.88R"
        );
        let mut w_eur_155 = eur.clone();
        w_eur_155.mark_price = w_eur_entry + 1.10 * w_eur_r0;
        let bar_155 = OhlcvBar {
            high: w_eur_entry + 1.55 * w_eur_r0,
            close: w_eur_155.mark_price,
            ..bar_088.clone()
        };
        cur_w_be.insert(1001_i64, &bar_155);
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&w_eur_155),
            &point_bars,
            &cur_w_be,
            &HashSet::new(),
            entry_ts + 3 * bar_ms,
            bar_ms,
            4.0,
            &wide_cfg,
            &wide_risk,
            &mut wide_state,
        )
        .unwrap();
        assert!(
            wide_state.active_positions[&1001].protective_stop_px > w_eur_entry,
            "Round 2A 1.50R BE must ratchet above entry at +1.55R"
        );

        // Wide 0h stagnation & early_loser=false defaults: 36h flat stays open, early REDUCE stays held
        let w_nvda_opened = wide_state.active_positions[&1002].opened_at_ms.unwrap();
        let w_nvda_entry = wide_state.active_positions[&1002].entry_price;
        let mut flat_nvda = nvda.clone();
        flat_nvda.mark_price = w_nvda_entry;
        let stag_nvda_bar = OhlcvBar {
            open: w_nvda_entry,
            high: w_nvda_entry + 0.02,
            low: w_nvda_entry - 0.02,
            close: w_nvda_entry,
            ..bars_map[&1002][19].clone()
        };
        let mut cur_w_stag = HashMap::new();
        cur_w_stag.insert(1002_i64, &stag_nvda_bar);
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&flat_nvda),
            &point_bars,
            &cur_w_stag,
            &HashSet::new(),
            w_nvda_opened + 36 * 3_600_000,
            bar_ms,
            4.0,
            &wide_cfg,
            &wide_risk,
            &mut wide_state,
        )
        .unwrap();
        assert!(wide_state.active_positions.contains_key(&1002));
        assert_eq!(wide_state.stagnation_stop_count, 0);

        let mut w_nvda_loss = nvda.clone();
        w_nvda_loss.mark_price = w_nvda_entry * 0.98;
        if let Some(p) = wide_state.active_positions.get_mut(&1002) {
            p.opened_at_ms = Some(entry_ts);
        }
        let w_el_ledger = wide_risk.evaluate_ledger(
            wide_state.realized_cash_equity,
            &wide_state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            std::slice::from_ref(&w_nvda_loss),
            &point_bars,
            &SignalCycleOutput {
                signals: vec![s5_test_sig(&w_nvda_loss, 0.0, "REDUCE", true)],
                ..base_cycle.clone()
            },
            &w_el_ledger,
            entry_ts + 240_000,
            bar_ms,
            &wide_cfg,
            &wide_risk,
            &mut wide_state,
        )
        .unwrap();
        assert!(
            wide_state.active_positions.contains_key(&1002),
            "Round 2A tradfi_early_loser_invalidation_enabled=false must respect min_hold_ms"
        );

        // ── Part B: Explicit tight overrides (2.0 ATR SL -> ~30 bps, 3.5 ATR TP -> ~52.5 bps, 0.85R BE, 36h stag, 4h CD, early_loser=true) ──
        let mut tight_cfg_map = base_cfg_map;
        tight_cfg_map.insert("tradfi_stop_atr_mult", "2.0");
        tight_cfg_map.insert("tradfi_stop_default_pct", "0.020");
        tight_cfg_map.insert("tradfi_max_stop_pct", "0.030");
        tight_cfg_map.insert("tradfi_tp_atr_mult", "3.5");
        tight_cfg_map.insert("tradfi_tp_default_pct", "0.040");
        tight_cfg_map.insert("tradfi_max_tp_pct", "0.060");
        tight_cfg_map.insert("tradfi_breakeven_trigger_r", "0.85");
        tight_cfg_map.insert("tradfi_stagnation_time_stop_hours", "36.0");
        tight_cfg_map.insert("tradfi_early_loser_invalidation_enabled", "true");
        let cfg = BacktestConfig::from_config_map(&tight_cfg_map, 10);
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let mut state = SimulationState::new(10_000.0);
        let ledger = risk_engine.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &base_cycle,
            &ledger,
            entry_ts,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        let opened = fill_working_orders_with_config(
            &[eur.clone(), btc.clone()],
            &point_bars,
            &cur_fill,
            entry_ts + bar_ms,
            bar_ms,
            cfg.effective_maker_fee_bps(),
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(opened.contains(&1001) && opened.contains(&1));
        let eur_open = &state.active_positions[&1001];
        let eur_sl_pct =
            (eur_open.entry_price - eur_open.protective_stop_px) / eur_open.entry_price;
        let eur_tp_pct = (eur_open.take_profit_px - eur_open.entry_price) / eur_open.entry_price;
        assert!(
            (eur_sl_pct - 0.0030).abs() < 0.0005,
            "Tight xyz:EUR passive fill SL must be ~30 bps (15 bps ATR * 2.0), got {:.5}",
            eur_sl_pct
        );
        assert!(
            (eur_tp_pct - 0.00525).abs() < 0.0006,
            "Tight xyz:EUR passive fill TP must be ~52.5 bps (15 bps ATR * 3.5), got {:.5}",
            eur_tp_pct
        );

        state.active_positions.get_mut(&1002).unwrap().chase_count = 2;
        let cur_ledger = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            std::slice::from_ref(&nvda),
            &point_bars,
            &SignalCycleOutput {
                signals: vec![s5_test_sig(&nvda, 0.06, "HOLD", true)],
                ..base_cycle.clone()
            },
            &cur_ledger,
            entry_ts + bar_ms,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.ioc_escalations, 1);
        let nvda_open = &state.active_positions[&1002];
        let nvda_sl_pct =
            (nvda_open.entry_price - nvda_open.protective_stop_px) / nvda_open.entry_price;
        assert!((nvda_sl_pct - 0.0030).abs() < 0.0005);

        // 0.85R BE ratchet on xyz:EUR
        let eur_entry = state.active_positions[&1001].entry_price;
        let eur_r0 = state.active_positions[&1001].entry_r0;
        let mut eur_be_asset = eur.clone();
        eur_be_asset.mark_price = eur_entry + 0.50 * eur_r0;
        let eur_be_bar = OhlcvBar {
            open: eur_entry,
            high: eur_entry + 0.88 * eur_r0,
            low: eur_entry,
            close: eur_be_asset.mark_price,
            ..bars_map[&1001][19].clone()
        };
        let mut cur_be = HashMap::new();
        cur_be.insert(1001_i64, &eur_be_bar);
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&eur_be_asset),
            &point_bars,
            &cur_be,
            &HashSet::new(),
            entry_ts + 2 * bar_ms,
            bar_ms,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(state.active_positions[&1001].protective_stop_px > eur_entry);

        // 36h stagnation time-stop on xyz:NVDA (35h open, 36h closes)
        let nvda_opened = state.active_positions[&1002].opened_at_ms.unwrap();
        let nvda_entry = state.active_positions[&1002].entry_price;
        flat_nvda.mark_price = nvda_entry;
        let tight_stag_bar = OhlcvBar {
            open: nvda_entry,
            high: nvda_entry + 0.02,
            low: nvda_entry - 0.02,
            close: nvda_entry,
            ..bars_map[&1002][19].clone()
        };
        let mut cur_stag = HashMap::new();
        cur_stag.insert(1002_i64, &tight_stag_bar);
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&flat_nvda),
            &point_bars,
            &cur_stag,
            &HashSet::new(),
            nvda_opened + 35 * 3_600_000,
            bar_ms,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(state.active_positions.contains_key(&1002));
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&flat_nvda),
            &point_bars,
            &cur_stag,
            &HashSet::new(),
            nvda_opened + 36 * 3_600_000,
            bar_ms,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(!state.active_positions.contains_key(&1002));
        assert_eq!(state.stagnation_stop_count, 1);

        // 4h (14_400s) TradFi stop-out cooldown
        let stop_ts = entry_ts + 3 * bar_ms;
        let eur_sl_px = state.active_positions[&1001].protective_stop_px;
        let eur_sl_bar = OhlcvBar {
            open: eur_sl_px + 0.001,
            high: eur_sl_px + 0.002,
            low: eur_sl_px - 0.002,
            close: eur_sl_px,
            ..bars_map[&1001][19].clone()
        };
        let mut cur_sl = HashMap::new();
        cur_sl.insert(1001_i64, &eur_sl_bar);
        let mut sl_cfg = cfg.clone();
        sl_cfg.stop_out_cooldown_override_bars = None;
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&eur),
            &point_bars,
            &cur_sl,
            &HashSet::new(),
            stop_ts,
            bar_ms,
            4.0,
            &sl_cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(
            state.cooldown_until_ms.get(&1001).map(|(exp, _, _)| *exp),
            Some(stop_ts + 14_400_000)
        );

        // Early-loser hold bypass when tradfi_early_loser_invalidation_enabled=true vs crypto=false
        let mut el_state = SimulationState::new(10_000.0);
        let mut eur_loss_pos = state.closed_positions[0].clone();
        eur_loss_pos.id = 501;
        eur_loss_pos.asset_id = 1001;
        eur_loss_pos.status = "OPEN".to_string();
        eur_loss_pos.fsm_state = "FILLED_OPEN".to_string();
        eur_loss_pos.entry_price = 1.10;
        eur_loss_pos.entry_r0 = 0.0033;
        eur_loss_pos.filled_quantity = 100.0;
        eur_loss_pos.requested_quantity = 100.0;
        eur_loss_pos.opened_at_ms = Some(entry_ts);
        eur_loss_pos.created_at_ms = entry_ts;
        eur_loss_pos.exit_price = None;
        eur_loss_pos.closed_at_ms = None;
        eur_loss_pos.exit_reason = None;
        el_state.tradfi_position_pids.insert(501);
        el_state.active_positions.insert(1001, eur_loss_pos);

        let mut btc_loss_pos = state.active_positions.remove(&1).unwrap();
        btc_loss_pos.id = 502;
        btc_loss_pos.entry_price = 120.0;
        btc_loss_pos.entry_r0 = 2.40;
        btc_loss_pos.opened_at_ms = Some(entry_ts);
        btc_loss_pos.created_at_ms = entry_ts;
        el_state.active_positions.insert(1, btc_loss_pos);

        let mut eur_down = eur.clone();
        eur_down.mark_price = 1.08;
        let mut btc_down = btc.clone();
        btc_down.mark_price = 114.0;
        let el_ledger = risk_engine.evaluate_ledger(
            el_state.realized_cash_equity,
            &el_state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            &[eur_down.clone(), btc_down.clone()],
            &point_bars,
            &SignalCycleOutput {
                signals: vec![
                    s5_test_sig(&eur_down, 0.0, "REDUCE", true),
                    s5_test_sig(&btc_down, 0.0, "REDUCE", false),
                ],
                ..base_cycle
            },
            &el_ledger,
            entry_ts + 240_000,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut el_state,
        )
        .unwrap();
        assert!(!el_state.active_positions.contains_key(&1001));
        assert!(el_state.active_positions.contains_key(&1));
    }

    #[test]
    fn test_s5_partitioned_slot_pools_isolate_crypto_and_tradfi_caps() {
        use crate::settlement::execute_rebalance_actions_with_duration;
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};

        let mut cfg_map = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1WithXyz.apply_to(&mut cfg_map);
        cfg_map.insert("max_open_positions", "6");
        cfg_map.insert("tradfi_max_positions", "3");
        cfg_map.insert("min_entry_interval_sec", "0");
        cfg_map.insert("funding_entry_timing_enabled", "false");
        let cfg = BacktestConfig::from_config_map(&cfg_map, 10);
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let (base_assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let mut assets = Vec::new();
        for id in 1..=7_i64 {
            assets.push(s5_test_asset(
                &base_assets[0],
                id,
                &format!("C{id}-USDC"),
                &format!("C{id}"),
                100.0,
                0.01,
            ));
        }
        for (idx, coin) in ["xyz:NVDA", "xyz:EUR", "xyz:BRENTOIL", "xyz:GOLD"]
            .iter()
            .enumerate()
        {
            let id = 1001 + idx as i64;
            assets.push(s5_test_asset(
                &base_assets[0],
                id,
                &format!("{coin}-USDC"),
                coin,
                100.0,
                0.01,
            ));
        }

        let t0 = 1_700_000_000_000_i64;
        let bar_ms = 14_400_000_i64;
        let bars_map: HashMap<i64, Vec<OhlcvBar>> = assets
            .iter()
            .map(|a| (a.id, s5_test_bars(a.id, t0, bar_ms, 100.0, 0.005)))
            .collect();
        let point_bars: HashMap<i64, &[OhlcvBar]> =
            bars_map.iter().map(|(&k, v)| (k, v.as_slice())).collect();

        let mk_open_pos = |pid: i64, aid: i64| PositionRecord {
            id: pid,
            asset_id: aid,
            client_order_id: format!("bt-init-{pid}"),
            side: "LONG".to_string(),
            status: "OPEN".to_string(),
            fsm_state: "FILLED_OPEN".to_string(),
            entry_price: 100.0,
            current_price: 100.0,
            exit_price: None,
            requested_quantity: 0.5,
            filled_quantity: 0.5,
            reserved_margin_usdc: 0.0,
            committed_notional_usdc: 50.0,
            portfolio_weight: 0.005,
            s1_weight_contrib: 0.005,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            protective_stop_px: 98.0,
            entry_r0: 2.0,
            protective_stop_oid: None,
            take_profit_px: 105.0,
            take_profit_oid: None,
            highest_price_seen: 100.0,
            lowest_price_seen: 100.0,
            chase_count: 0,
            realized_pnl_usdc: 0.0,
            unrealized_pnl_usdc: 0.0,
            fees_paid_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            slippage_paid_usdc: 0.0,
            exchange_order_id: Some(format!("hl-{pid}")),
            created_at_ms: t0,
            opened_at_ms: Some(t0),
            closed_at_ms: None,
            updated_at_ms: t0,
            exit_reason: None,
        };

        // Case A: 6 full crypto positions do NOT block 3 S5 TradFi entries; 4th TradFi & 7th crypto ARE blocked
        let mut st_a = SimulationState::new(100_000.0);
        for aid in 1..=6_i64 {
            st_a.active_positions.insert(aid, mk_open_pos(aid, aid));
        }
        st_a.next_pos_id = 100;
        let ledger_a = risk_engine.evaluate_ledger(100_000.0, &st_a.active_positions_snapshot());
        let cycle_a = SignalCycleOutput {
            signals: vec![
                s5_test_sig(&assets[6], 0.10, "OPEN_LONG", false), // 7th crypto -> blocked
                s5_test_sig(&assets[7], 0.06, "OPEN_LONG", true),  // xyz:NVDA -> enters
                s5_test_sig(&assets[8], 0.06, "OPEN_LONG", true),  // xyz:EUR -> enters
                s5_test_sig(&assets[9], 0.06, "OPEN_LONG", true),  // xyz:BRENTOIL -> enters
                s5_test_sig(&assets[10], 0.06, "OPEN_LONG", true), // xyz:GOLD -> blocked
            ],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Standard,
            leverage_multiplier: 1.0,
            s1_gross_weight: 0.70,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.24,
            total_gross_weight: 0.94,
            total_net_weight: 0.94,
            carry_partner_by_asset: HashMap::new(),
        };
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle_a,
            &ledger_a,
            t0 + 20 * bar_ms,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut st_a,
        )
        .unwrap();
        assert!(!st_a.active_positions.contains_key(&7));
        assert!(st_a.active_positions.contains_key(&1001));
        assert!(st_a.active_positions.contains_key(&1002));
        assert!(st_a.active_positions.contains_key(&1003));
        assert!(!st_a.active_positions.contains_key(&1004));
        assert_eq!(st_a.active_positions.len(), 9);
        assert_eq!(st_a.max_positions_blocks, 2);

        // Case B: 3 full S5 TradFi positions do NOT block 6 crypto entries; 7th crypto & 4th TradFi ARE blocked
        let mut st_b = SimulationState::new(100_000.0);
        for (idx, aid) in (1001..=1003_i64).enumerate() {
            let pid = 50 + idx as i64;
            st_b.tradfi_position_pids.insert(pid);
            st_b.active_positions.insert(aid, mk_open_pos(pid, aid));
        }
        st_b.next_pos_id = 100;
        let ledger_b = risk_engine.evaluate_ledger(100_000.0, &st_b.active_positions_snapshot());
        let mut sigs_b: Vec<SleeveSignalInput> = (0..7)
            .map(|i| s5_test_sig(&assets[i], 0.10, "OPEN_LONG", false))
            .collect();
        sigs_b.push(s5_test_sig(&assets[10], 0.06, "OPEN_LONG", true));
        let cycle_b = SignalCycleOutput {
            signals: sigs_b,
            ..cycle_a
        };
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle_b,
            &ledger_b,
            t0 + 20 * bar_ms,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut st_b,
        )
        .unwrap();
        let entered_crypto = (1..=7_i64)
            .filter(|aid| st_b.active_positions.contains_key(aid))
            .count();
        assert_eq!(entered_crypto, 6);
        assert!(!st_b.active_positions.contains_key(&1004));
        assert_eq!(st_b.active_positions.len(), 9);
        assert_eq!(st_b.max_positions_blocks, 2);
    }

    #[test]
    fn test_s5_per_sleeve_drawdown_brake_freezes_only_s5_while_s1_continues() {
        use crate::settlement::execute_rebalance_actions_with_duration;
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput};

        let mut cfg_map = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1WithXyz.apply_to(&mut cfg_map);
        // Leave tradfi_sleeve_max_drawdown_pct at default (0.05 = 5.0% -> $500 on $10,000)
        cfg_map.insert("min_position_hold_sec", "0");
        cfg_map.insert("min_entry_interval_sec", "0");
        cfg_map.insert("funding_entry_timing_enabled", "false");
        cfg_map.insert("funding_exit_timing_enabled", "false");
        cfg_map.insert("profit_gate_signal_exits", "false");
        let cfg = BacktestConfig::from_config_map(&cfg_map, 10);
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let (base_assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let btc = s5_test_asset(&base_assets[0], 1, "BTC-USDC", "BTC", 100.0, 0.01);
        let eth = s5_test_asset(&base_assets[0], 2, "ETH-USDC", "ETH", 100.0, 0.01);
        let nvda = s5_test_asset(
            &base_assets[0],
            1001,
            "xyz:NVDA-USDC",
            "xyz:NVDA",
            100.0,
            0.01,
        );
        let eur = s5_test_asset(
            &base_assets[0],
            1002,
            "xyz:EUR-USDC",
            "xyz:EUR",
            100.0,
            0.01,
        );
        let brent = s5_test_asset(
            &base_assets[0],
            1003,
            "xyz:BRENTOIL-USDC",
            "xyz:BRENTOIL",
            100.0,
            0.01,
        );
        let gold = s5_test_asset(
            &base_assets[0],
            1004,
            "xyz:GOLD-USDC",
            "xyz:GOLD",
            100.0,
            0.01,
        );
        let assets = vec![
            btc.clone(),
            eth.clone(),
            nvda.clone(),
            eur.clone(),
            brent.clone(),
            gold.clone(),
        ];

        let t0 = 1_700_000_000_000_i64;
        let bar_ms = 14_400_000_i64;
        let bars_map: HashMap<i64, Vec<OhlcvBar>> = assets
            .iter()
            .map(|a| (a.id, s5_test_bars(a.id, t0, bar_ms, 100.0, 0.005)))
            .collect();
        let point_bars: HashMap<i64, &[OhlcvBar]> =
            bars_map.iter().map(|(&k, v)| (k, v.as_slice())).collect();

        // Bar 0: S5 realized +$200 -> HWM advances to +$200 without halting
        let mut state = SimulationState::new(10_000.0);
        state.realized_cash_equity = 10_200.0;
        state.s5_attribution_usdc = 200.0;
        state.next_pos_id = 20;
        let empty_cycle = SignalCycleOutput {
            signals: vec![],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Standard,
            leverage_multiplier: 1.0,
            s1_gross_weight: 0.0,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.0,
            total_net_weight: 0.0,
            carry_partner_by_asset: HashMap::new(),
        };
        let ledger0 = risk_engine.evaluate_ledger(state.realized_cash_equity, &[]);
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &empty_cycle,
            &ledger0,
            t0 + 19 * bar_ms,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.s5_dd_halted_bars, 0);
        assert_eq!(state.s5_dd_cooldown_until_ms, None);
        assert!((state.s5_high_watermark_usdc - 200.0).abs() < 1e-6);

        // Open xyz:NVDA at -$350 net uPnL (DD = 3.5% < 5.0% default) -> must NOT trip yet
        state.tradfi_position_pids.insert(10);
        state.active_positions.insert(
            1001,
            PositionRecord {
                id: 10,
                asset_id: 1001,
                client_order_id: "bt-nvda-10".to_string(),
                side: "LONG".to_string(),
                status: "OPEN".to_string(),
                fsm_state: "FILLED_OPEN".to_string(),
                entry_price: 110.0,
                current_price: 100.0,
                exit_price: None,
                requested_quantity: 54.0,
                filled_quantity: 54.0,
                reserved_margin_usdc: 0.0,
                committed_notional_usdc: 5_940.0,
                portfolio_weight: 0.06,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.0,
                protective_stop_px: 90.0,
                entry_r0: 2.0,
                protective_stop_oid: None,
                take_profit_px: 120.0,
                take_profit_oid: None,
                highest_price_seen: 110.0,
                lowest_price_seen: 100.0,
                chase_count: 0,
                realized_pnl_usdc: 0.0,
                unrealized_pnl_usdc: -340.0,
                fees_paid_usdc: 10.0,
                funding_accrued_usdc: 0.0,
                slippage_paid_usdc: 0.0,
                exchange_order_id: Some("hl-10".to_string()),
                created_at_ms: t0,
                opened_at_ms: Some(t0),
                closed_at_ms: None,
                updated_at_ms: t0,
                exit_reason: None,
            },
        );
        let ledger_sub = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &empty_cycle,
            &ledger_sub,
            t0 + 20 * bar_ms,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.s5_dd_halted_bars, 0);
        assert_eq!(state.s5_dd_cooldown_until_ms, None);

        // Bar 1: Loss worsens to -$550 net uPnL (DD = $550 >= 5.0% of $10,000 = $500)
        // -> 7d cooldown triggers; CLOSE xyz:NVDA allowed, OPEN_LONG xyz:EUR blocked, OPEN_LONG BTC enters!
        state
            .active_positions
            .get_mut(&1001)
            .unwrap()
            .unrealized_pnl_usdc = -540.0;
        let trip_ts = t0 + 21 * bar_ms;
        let ledger1 = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        let cycle1 = SignalCycleOutput {
            signals: vec![
                s5_test_sig(&nvda, 0.0, "CLOSE", true),
                s5_test_sig(&eur, 0.06, "OPEN_LONG", true),
                s5_test_sig(&btc, 0.12, "OPEN_LONG", false),
            ],
            s1_gross_weight: 0.12,
            s5_gross_weight: 0.06,
            total_gross_weight: 0.18,
            total_net_weight: 0.18,
            ..empty_cycle.clone()
        };
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle1,
            &ledger1,
            trip_ts,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        assert_eq!(state.s5_dd_halted_bars, 1);
        assert_eq!(
            state.s5_dd_cooldown_until_ms,
            Some(trip_ts + 7 * 86_400_000)
        );
        assert!((state.s5_high_watermark_usdc - 200.0).abs() < 1e-6);
        assert_eq!(state.drawdown_halt_bars, 0);
        assert!(!state.active_positions.contains_key(&1001) && state.closed_positions.len() == 1);
        assert!(!state.active_positions.contains_key(&1002));
        assert!(state.active_positions.contains_key(&1));

        // Bar 2 (6 days later, < 7d): S5 still frozen (xyz:BRENTOIL blocked), Crypto S1 ETH enters
        let ledger2 = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        let cycle2 = SignalCycleOutput {
            signals: vec![
                s5_test_sig(&brent, 0.06, "OPEN_LONG", true),
                s5_test_sig(&eth, 0.12, "OPEN_LONG", false),
            ],
            ..cycle1.clone()
        };
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle2,
            &ledger2,
            trip_ts + 6 * 86_400_000,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.s5_dd_halted_bars, 2);
        assert!(!state.active_positions.contains_key(&1003));
        assert!(state.active_positions.contains_key(&2));

        // Bar 3 (7 days later, >= cooldown expiry): cooldown clears, HWM resets to s5_total_pnl, xyz:BRENTOIL enters!
        let resume_ts = trip_ts + 7 * 86_400_000;
        let expected_reset_hwm = state.s5_attribution_usdc;
        let ledger3 = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &SignalCycleOutput {
                signals: vec![s5_test_sig(&brent, 0.06, "OPEN_LONG", true)],
                ..cycle1.clone()
            },
            &ledger3,
            resume_ts,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.s5_dd_halted_bars, 2);
        assert_eq!(state.s5_dd_cooldown_until_ms, None);
        assert!((state.s5_high_watermark_usdc - expected_reset_hwm).abs() < 1e-6);
        assert!(
            state.active_positions.contains_key(&1003),
            "S5 must resume cleanly after 7-day auto-cooldown reset"
        );

        // Bar 4: Subsequent 5% drawdown from the reset HWM re-trips the 7-day cooldown
        state.s5_attribution_usdc = expected_reset_hwm - 520.0;
        let re_trip_ts = resume_ts + bar_ms;
        let ledger4 = risk_engine.evaluate_ledger(
            state.realized_cash_equity,
            &state.active_positions_snapshot(),
        );
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &SignalCycleOutput {
                signals: vec![s5_test_sig(&gold, 0.06, "OPEN_LONG", true)],
                ..cycle1
            },
            &ledger4,
            re_trip_ts,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert_eq!(state.s5_dd_halted_bars, 3);
        assert_eq!(
            state.s5_dd_cooldown_until_ms,
            Some(re_trip_ts + 7 * 86_400_000)
        );
        assert!(!state.active_positions.contains_key(&1004));
    }

    #[test]
    fn test_s5_exempt_from_tier2_weakest_freeze_and_dd_gross_mult_but_halted_at_tier3() {
        use crate::settlement::execute_rebalance_actions_with_duration;
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput};

        let mut cfg_map = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1WithXyz.apply_to(&mut cfg_map);
        cfg_map.insert("drawdown_tier1_pct", "0.05");
        cfg_map.insert("drawdown_tier2_pct", "0.10");
        cfg_map.insert("max_daily_drawdown_pct", "0.15");
        cfg_map.insert("tradfi_sleeve_max_drawdown_pct", "0.05");
        cfg_map.insert("min_entry_interval_sec", "0");
        cfg_map.insert("funding_entry_timing_enabled", "false");
        cfg_map.insert("enable_funding_hold_cost_gate", "true");
        let cfg = BacktestConfig::from_config_map(&cfg_map, 10);
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let (base_assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let btc = s5_test_asset(&base_assets[0], 1, "BTC-USDC", "BTC", 100.0, 0.01);
        let eth = s5_test_asset(&base_assets[0], 2, "ETH-USDC", "ETH", 100.0, 0.01);
        let mut sol = s5_test_asset(&base_assets[0], 3, "SOL-USDC", "SOL", 100.0, 0.01);
        sol.funding_rate_hourly = 0.005; // adverse for LONG -> blocked by hold-cost gate on crypto
        let eur = s5_test_asset(
            &base_assets[0],
            1001,
            "xyz:EUR-USDC",
            "xyz:EUR",
            100.0,
            0.01,
        );
        let mut nvda = s5_test_asset(
            &base_assets[0],
            1002,
            "xyz:NVDA-USDC",
            "xyz:NVDA",
            100.0,
            0.01,
        );
        nvda.funding_rate_hourly = 0.005; // exempt for TradFi S5
        let assets = vec![
            btc.clone(),
            eth.clone(),
            sol.clone(),
            eur.clone(),
            nvda.clone(),
        ];

        let t0 = 1_700_000_000_000_i64;
        let bar_ms = 14_400_000_i64;
        let bars_map: HashMap<i64, Vec<OhlcvBar>> = assets
            .iter()
            .map(|a| (a.id, s5_test_bars(a.id, t0, bar_ms, 100.0, 0.005)))
            .collect();
        let point_bars: HashMap<i64, &[OhlcvBar]> =
            bars_map.iter().map(|(&k, v)| (k, v.as_slice())).collect();

        // 1. Tier 2 DD (11% >= 10%, < 15%): S1=+1000, S5=-200 (< 5% S5 DD cap).
        //    S5 must NOT be frozen by frozen_weakest_sleeve and must open at full 0.06 (unscaled by 0.25x),
        //    while Crypto S1 BTC is scaled by 0.25x (0.12 -> 0.03), and S5 bypasses hold-cost gate.
        let mut state = SimulationState::new(10_000.0);
        state.drawdown_high_watermark_usdc = 10_000.0;
        state.realized_cash_equity = 8_900.0;
        state.s1_attribution_usdc = 1_000.0;
        state.s5_attribution_usdc = -200.0;
        state.rolling_24h_equity.push_back((t0, 8_900.0));

        let ledger_t2 = risk_engine.evaluate_ledger(state.realized_cash_equity, &[]);
        let cycle_t2 = SignalCycleOutput {
            signals: vec![
                s5_test_sig(&eur, 0.06, "OPEN_LONG", true),
                s5_test_sig(&nvda, 0.06, "OPEN_LONG", true),
                s5_test_sig(&btc, 0.12, "OPEN_LONG", false),
                s5_test_sig(&sol, 0.12, "OPEN_LONG", false),
            ],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Standard,
            leverage_multiplier: 1.0,
            s1_gross_weight: 0.24,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.12,
            total_gross_weight: 0.36,
            total_net_weight: 0.36,
            carry_partner_by_asset: HashMap::new(),
        };
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle_t2,
            &ledger_t2,
            t0 + 20 * bar_ms,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        assert_eq!(
            state.drawdown_tier,
            aegis_risk::DrawdownTier::Tier2QuarterGrossFreezeWeakest
        );
        assert_eq!(state.drawdown_halt_bars, 0);
        assert_eq!(state.s5_dd_halted_bars, 0);
        let eur_pos = state
            .active_positions
            .get(&1001)
            .expect("S5 xyz:EUR must NOT be frozen by Tier 2 frozen_weakest_sleeve");
        assert!(
            (eur_pos.portfolio_weight - 0.06).abs() < 1e-4,
            "S5 must remain unscaled by Tier 2 dd_gross_mult=0.25 (expected 0.06, got {})",
            eur_pos.portfolio_weight
        );
        assert!(
            state.active_positions.contains_key(&1002),
            "S5 xyz:NVDA must bypass enable_funding_hold_cost_gate"
        );
        assert!(
            !state.active_positions.contains_key(&3) && state.funding_hold_cost_blocks == 1,
            "Crypto SOL must still be gated by enable_funding_hold_cost_gate"
        );
        let btc_pos = state
            .active_positions
            .get(&1)
            .expect("Crypto BTC should enter at 0.25x scale");
        assert!(
            (btc_pos.portfolio_weight - 0.03).abs() < 1e-4,
            "Crypto S1 must be scaled by Tier 2 dd_gross_mult=0.25 (expected 0.03, got {})",
            btc_pos.portfolio_weight
        );

        // 2. Tier 3 DD (16% >= 15%): catastrophic halt stops BOTH Crypto S1 and S5 entries.
        let mut t3_state = SimulationState::new(10_000.0);
        t3_state.drawdown_high_watermark_usdc = 10_000.0;
        t3_state.realized_cash_equity = 8_400.0;
        t3_state.rolling_24h_equity.push_back((t0, 8_400.0));
        let ledger_t3 = risk_engine.evaluate_ledger(t3_state.realized_cash_equity, &[]);
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &SignalCycleOutput {
                signals: vec![
                    s5_test_sig(&nvda, 0.06, "OPEN_LONG", true),
                    s5_test_sig(&eth, 0.12, "OPEN_LONG", false),
                ],
                ..cycle_t2
            },
            &ledger_t3,
            t0 + 21 * bar_ms,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut t3_state,
        )
        .unwrap();
        assert_eq!(
            t3_state.drawdown_tier,
            aegis_risk::DrawdownTier::Tier3Halted
        );
        assert_eq!(t3_state.drawdown_halt_bars, 1);
        assert!(!t3_state.active_positions.contains_key(&1002));
        assert!(!t3_state.active_positions.contains_key(&2));
    }

    #[test]
    fn test_s5_isolated_from_crypto_empirical_covariance_sigma_gate() {
        use crate::settlement::execute_rebalance_actions_with_duration;
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput};

        let mut cfg_map = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1WithXyz.apply_to(&mut cfg_map);
        cfg_map.insert("max_portfolio_sigma_pct", "0.05");
        cfg_map.insert("max_open_positions", "6");
        cfg_map.insert("tradfi_max_positions", "3");
        cfg_map.insert("min_entry_interval_sec", "0");
        cfg_map.insert("funding_entry_timing_enabled", "false");
        let cfg = BacktestConfig::from_config_map(&cfg_map, 10);
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let (base_assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let btc = s5_test_asset(&base_assets[0], 1, "BTC-USDC", "BTC", 100.0, 0.01);
        let eth = s5_test_asset(&base_assets[0], 2, "ETH-USDC", "ETH", 100.0, 0.01);
        let sol = s5_test_asset(&base_assets[0], 3, "SOL-USDC", "SOL", 100.0, 0.01);
        let eur = s5_test_asset(
            &base_assets[0],
            1001,
            "xyz:EUR-USDC",
            "xyz:EUR",
            100.0,
            0.01,
        );
        let nvda = s5_test_asset(
            &base_assets[0],
            1002,
            "xyz:NVDA-USDC",
            "xyz:NVDA",
            100.0,
            0.01,
        );
        let assets = vec![
            btc.clone(),
            eth.clone(),
            sol.clone(),
            eur.clone(),
            nvda.clone(),
        ];

        let t0 = 1_700_000_000_000_i64;
        let bar_ms = 14_400_000_i64;
        let mk_osc_bars = |aid: i64, amp: f64| -> Vec<OhlcvBar> {
            (0..25)
                .map(|i| {
                    let ts = t0 + (i as i64) * bar_ms;
                    let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
                    let close = 100.0 * (1.0 + sign * amp);
                    OhlcvBar {
                        id: (i + 1) as i64,
                        asset_id: aid,
                        timeframe: "4h".to_string(),
                        timestamp_ms: ts,
                        open: 100.0,
                        high: close.max(100.0) * 1.005,
                        low: close.min(100.0) * 0.995,
                        close,
                        volume: 500_000.0,
                        funding_rate: 0.0,
                        created_at_ms: ts,
                        updated_at_ms: ts,
                    }
                })
                .collect()
        };
        let mut bars_map = HashMap::new();
        bars_map.insert(1_i64, mk_osc_bars(1, 0.04));
        bars_map.insert(2_i64, mk_osc_bars(2, 0.04));
        bars_map.insert(3_i64, mk_osc_bars(3, 0.005));
        bars_map.insert(1001_i64, mk_osc_bars(1001, 0.04));
        bars_map.insert(1002_i64, mk_osc_bars(1002, 0.12));
        let point_bars: HashMap<i64, &[OhlcvBar]> =
            bars_map.iter().map(|(&k, v)| (k, v.as_slice())).collect();

        let mk_open = |pid: i64, aid: i64, notional: f64| PositionRecord {
            id: pid,
            asset_id: aid,
            client_order_id: format!("bt-cov-{pid}"),
            side: "LONG".to_string(),
            status: "OPEN".to_string(),
            fsm_state: "FILLED_OPEN".to_string(),
            entry_price: 100.0,
            current_price: 100.0,
            exit_price: None,
            requested_quantity: notional / 100.0,
            filled_quantity: notional / 100.0,
            reserved_margin_usdc: 0.0,
            committed_notional_usdc: notional,
            portfolio_weight: notional / 10_000.0,
            s1_weight_contrib: 0.0,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            protective_stop_px: 95.0,
            entry_r0: 5.0,
            protective_stop_oid: None,
            take_profit_px: 115.0,
            take_profit_oid: None,
            highest_price_seen: 100.0,
            lowest_price_seen: 100.0,
            chase_count: 0,
            realized_pnl_usdc: 0.0,
            unrealized_pnl_usdc: 0.0,
            fees_paid_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            slippage_paid_usdc: 0.0,
            exchange_order_id: Some(format!("hl-{pid}")),
            created_at_ms: t0,
            opened_at_ms: Some(t0),
            closed_at_ms: None,
            updated_at_ms: t0,
            exit_reason: None,
        };

        // Case A: Open BTC ($9,000, +/-4% bars) saturates cur_sigma >= max_sigma=0.05.
        // Correlated ETH must be blocked by covariance_heat_blocks, while S5 xyz:EUR enters cleanly.
        let mut st_a = SimulationState::new(10_000.0);
        st_a.active_positions.insert(1, mk_open(1, 1, 9_000.0));
        st_a.next_pos_id = 10;
        let ledger_a = risk_engine.evaluate_ledger(10_000.0, &st_a.active_positions_snapshot());
        let cycle_a = SignalCycleOutput {
            signals: vec![
                s5_test_sig(&eth, 0.12, "OPEN_LONG", false),
                s5_test_sig(&eur, 0.06, "OPEN_LONG", true),
            ],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Standard,
            leverage_multiplier: 1.0,
            s1_gross_weight: 0.12,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.06,
            total_gross_weight: 0.18,
            total_net_weight: 0.18,
            carry_partner_by_asset: HashMap::new(),
        };
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle_a,
            &ledger_a,
            t0 + 25 * bar_ms,
            bar_ms,
            &cfg,
            &risk_engine,
            &mut st_a,
        )
        .unwrap();
        assert!(
            !st_a.active_positions.contains_key(&2) && st_a.covariance_heat_blocks == 1,
            "Crypto ETH must be blocked when BTC saturates covariance sigma ceiling"
        );
        assert!(
            st_a.active_positions.contains_key(&1001),
            "S5 xyz:EUR must NOT be blocked by crypto covariance sigma gate"
        );

        // Case B: Open high-vol S5 xyz:NVDA ($2,000, +/-12% bars -> annualized sigma > 2.0 >> 0.10)
        // must NOT perturb crypto SOL's covariance sizing (and stays well under 1.0x gross cap).
        let mut cfg_b = cfg.clone();
        cfg_b.risk_limits.max_portfolio_sigma_pct = 0.10;
        let risk_b = RiskEngine::new(cfg_b.risk_limits.clone());

        let mut st_no_s5 = SimulationState::new(10_000.0);
        st_no_s5.next_pos_id = 10;
        let cycle_sol = SignalCycleOutput {
            signals: vec![s5_test_sig(&sol, 0.15, "OPEN_LONG", false)],
            ..cycle_a
        };
        let ledger_no_s5 = risk_b.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle_sol,
            &ledger_no_s5,
            t0 + 25 * bar_ms,
            bar_ms,
            &cfg_b,
            &risk_b,
            &mut st_no_s5,
        )
        .unwrap();

        let mut st_with_s5 = SimulationState::new(10_000.0);
        st_with_s5.tradfi_position_pids.insert(50);
        st_with_s5
            .active_positions
            .insert(1002, mk_open(50, 1002, 2_000.0));
        st_with_s5.next_pos_id = 10;
        let ledger_with_s5 =
            risk_b.evaluate_ledger(10_000.0, &st_with_s5.active_positions_snapshot());
        execute_rebalance_actions_with_duration(
            &assets,
            &point_bars,
            &cycle_sol,
            &ledger_with_s5,
            t0 + 25 * bar_ms,
            bar_ms,
            &cfg_b,
            &risk_b,
            &mut st_with_s5,
        )
        .unwrap();

        let sol_no_s5 = &st_no_s5.active_positions[&3];
        let sol_with_s5 = &st_with_s5.active_positions[&3];
        assert_eq!(st_with_s5.covariance_heat_blocks, 0);
        assert_eq!(sol_no_s5.requested_quantity, sol_with_s5.requested_quantity);
        assert_eq!(sol_no_s5.portfolio_weight, sol_with_s5.portfolio_weight);
    }

    #[test]
    fn test_v320_backtest_causal_chop_profit_lock_parity() {
        use aegis_core::PortfolioSnapshot;

        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let mut btc = assets.remove(0);
        btc.id = 1;
        btc.mark_price = 107.0;
        btc.mid_price = 107.0;
        btc.oracle_price = 107.0;
        btc.tick_size = 0.01;
        btc.lot_step_size = 0.01;
        btc.funding_rate_hourly = 0.0;

        let t0 = 1_700_000_000_000_i64;
        let step_4h = 14_400_000_i64;
        // Build quiet bars (ATR ~ 2.0 on $100 -> canonical 5*ATR = $10; 10% MFE = $10 -> +12% MFE = $12)
        let mut bars = Vec::with_capacity(20);
        for i in 0..19_i64 {
            bars.push(OhlcvBar {
                id: i + 1,
                asset_id: btc.id,
                timeframe: "4h".to_string(),
                timestamp_ms: t0 + i * step_4h,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
                volume: 50_000.0,
                funding_rate: 0.0,
                created_at_ms: t0 + i * step_4h,
                updated_at_ms: t0 + i * step_4h,
            });
        }
        // Current bar spikes to 112.0 (+12% MFE), then pulls back to close at 107.0 (+7% -> below 60% lock at 107.20!)
        bars.push(OhlcvBar {
            id: 20,
            asset_id: btc.id,
            timeframe: "4h".to_string(),
            timestamp_ms: t0 + 19 * step_4h,
            open: 102.0,
            high: 112.0,
            low: 101.0,
            close: 107.0,
            volume: 80_000.0,
            funding_rate: 0.0,
            created_at_ms: t0 + 19 * step_4h,
            updated_at_ms: t0 + 19 * step_4h,
        });
        let cur_bar = bars.last().unwrap();
        let mut point_bars = HashMap::new();
        point_bars.insert(btc.id, bars.as_slice());
        let mut cur_bars_by_asset = HashMap::new();
        cur_bars_by_asset.insert(btc.id, cur_bar);

        let mut cfg = BacktestConfig {
            slippage_bps: 0.0,
            ..BacktestConfig::default()
        };
        cfg.risk_limits.protective_stop_atr_mult = 5.0;
        cfg.risk_limits.max_protective_stop_pct = 0.25;
        cfg.risk_limits.take_profit_atr_mult = 15.0;
        cfg.risk_limits.max_take_profit_pct = 0.50;
        cfg.risk_limits.breakeven_trigger_r = 1.50;
        cfg.risk_limits.breakeven_trigger_max_pct = 0.25;
        cfg.risk_limits.partial_tp_1r_enabled = false;
        cfg.risk_limits.chop_profit_lock_enabled = true;
        cfg.risk_limits.chop_profit_lock_mfe_pct = 0.10;
        cfg.risk_limits.chop_profit_lock_pullback_ratio = 0.40;
        cfg.risk_limits.chop_profit_lock_min_floor_pct = 0.02;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let mk_open_btc = || PositionRecord {
            id: 1,
            asset_id: btc.id,
            client_order_id: "bt-chop-lock".to_string(),
            side: "LONG".to_string(),
            status: "OPEN".to_string(),
            fsm_state: "FILLED_OPEN".to_string(),
            entry_price: 100.0,
            current_price: 102.0,
            exit_price: None,
            requested_quantity: 10.0,
            filled_quantity: 10.0,
            reserved_margin_usdc: 0.0,
            committed_notional_usdc: 1000.0,
            portfolio_weight: 0.10,
            s1_weight_contrib: 0.10,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            protective_stop_px: 90.0,
            entry_r0: 10.0,
            protective_stop_oid: None,
            take_profit_px: 140.0,
            take_profit_oid: None,
            highest_price_seen: 102.0,
            lowest_price_seen: 100.0,
            chase_count: 0,
            realized_pnl_usdc: 0.0,
            unrealized_pnl_usdc: 20.0,
            fees_paid_usdc: 0.1,
            funding_accrued_usdc: 0.0,
            slippage_paid_usdc: 0.0,
            exchange_order_id: None,
            created_at_ms: t0 + 18 * step_4h,
            opened_at_ms: Some(t0 + 18 * step_4h),
            closed_at_ms: None,
            updated_at_ms: t0 + 18 * step_4h,
            exit_reason: None,
        };
        let mk_prior_snap = |regime: &str| PortfolioSnapshot {
            id: 1,
            total_equity_usdc: 10_000.0,
            uncapped_equity_usdc: 10_000.0,
            available_cash_usdc: 9_000.0,
            reserved_order_cash_usdc: 0.0,
            committed_notional_usdc: 1_000.0,
            net_notional_usdc: 1_000.0,
            gross_leverage_x: 0.1,
            net_leverage_x: 0.1,
            market_beta_exposure: 0.1,
            market_breadth_bull: 0.5,
            market_regime_label: regime.to_string(),
            risk_tier: "standard".to_string(),
            leverage_multiplier: 1.0,
            s1_gross_weight: 0.1,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            working_order_count: 0,
            open_long_count: 1,
            open_short_count: 0,
            eligible_coin_count: 10,
            created_at_ms: t0 + 19 * step_4h,
            updated_at_ms: t0 + 19 * step_4h,
        };

        // 1. Prior closed bar was BULL_EXPANSION -> chop profit lock must NOT arm; position stays OPEN
        let mut st_bull = SimulationState::new(10_000.0);
        st_bull.equity_curve.push(mk_prior_snap("BULL_EXPANSION"));
        st_bull.active_positions.insert(btc.id, mk_open_btc());
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&btc),
            &point_bars,
            &cur_bars_by_asset,
            &HashSet::new(),
            t0 + 20 * step_4h,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut st_bull,
        )
        .unwrap();
        assert!(
            st_bull.active_positions.contains_key(&btc.id),
            "BULL_EXPANSION prior bar must NOT arm chop profit lock"
        );
        assert!(st_bull.closed_positions.is_empty());

        // 2. Prior closed bar was DEFENSIVE_CHOP -> +12% MFE locks 60% (+7.2% = 107.20),
        //    and pullback to 107.0 triggers PROTECTIVE_STOP_LONG strictly causally!
        let mut st_chop = SimulationState::new(10_000.0);
        st_chop.equity_curve.push(mk_prior_snap("DEFENSIVE_CHOP"));
        st_chop.active_positions.insert(btc.id, mk_open_btc());
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&btc),
            &point_bars,
            &cur_bars_by_asset,
            &HashSet::new(),
            t0 + 20 * step_4h,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut st_chop,
        )
        .unwrap();
        assert!(
            !st_chop.active_positions.contains_key(&btc.id),
            "DEFENSIVE_CHOP prior bar must arm chop profit lock at 107.20 and close on pullback to 107.0"
        );
        assert_eq!(st_chop.closed_positions.len(), 1);
        assert_eq!(
            st_chop.closed_positions[0].exit_reason.as_deref(),
            Some("PROTECTIVE_STOP_LONG")
        );
        assert!(
            (st_chop.closed_positions[0].exit_price.unwrap() - 107.20).abs() < 0.05,
            "Expected locked chop stop exit near 107.20, got {:?}",
            st_chop.closed_positions[0].exit_price
        );

        // 3. Empty equity_curve (first bar, no prior snapshot) -> strictly causal false, no lookahead
        let mut st_empty = SimulationState::new(10_000.0);
        st_empty.active_positions.insert(btc.id, mk_open_btc());
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&btc),
            &point_bars,
            &cur_bars_by_asset,
            &HashSet::new(),
            t0 + 20 * step_4h,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut st_empty,
        )
        .unwrap();
        assert!(st_empty.active_positions.contains_key(&btc.id));
    }

    #[test]
    fn test_v320_backtest_signal_first_catastrophe_stop_and_r0_parity() {
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};

        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        let mut btc = assets.remove(0);
        btc.id = 1;
        btc.mark_price = 100.0;
        btc.mid_price = 100.0;
        btc.oracle_price = 100.0;
        btc.tick_size = 0.01;
        btc.lot_step_size = 0.01;
        btc.funding_rate_hourly = 0.0;

        let t0 = 1_700_000_000_000_i64;
        let step_4h = 14_400_000_i64;
        // 20 bars with ATR = 2.0 on $100 => canonical 5*ATR r0 = $10.0 (10%), catastrophe stop = 30% ($70.0)
        let mut bars: Vec<OhlcvBar> = (0..20_i64)
            .map(|i| OhlcvBar {
                id: i + 1,
                asset_id: btc.id,
                timeframe: "4h".to_string(),
                timestamp_ms: t0 + i * step_4h,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
                volume: 50_000.0,
                funding_rate: 0.0,
                created_at_ms: t0 + i * step_4h,
                updated_at_ms: t0 + i * step_4h,
            })
            .collect();
        let mut point_bars = HashMap::new();
        point_bars.insert(btc.id, bars.as_slice());

        let mut cfg = BacktestConfig {
            slippage_bps: 0.0,
            enable_queue_partial_fills: false,
            ..BacktestConfig::default()
        };
        cfg.risk_limits.risk_per_trade_equity_pct = 0.0;
        cfg.risk_limits.protective_stop_atr_mult = 5.0;
        cfg.risk_limits.max_protective_stop_pct = 0.20;
        cfg.risk_limits.take_profit_atr_mult = 7.0;
        cfg.risk_limits.max_take_profit_pct = 0.25;
        cfg.risk_limits.breakeven_trigger_r = 0.80;
        cfg.risk_limits.breakeven_trigger_max_pct = 0.15;
        cfg.risk_limits.signal_first_catastrophe_stop_enabled = true;
        cfg.risk_limits.catastrophe_stop_pct = 0.30;
        let risk_engine = RiskEngine::new(cfg.risk_limits.clone());

        let mut state = SimulationState::new(10_000.0);
        let sig = SleeveSignalInput {
            asset_id: btc.id,
            symbol: btc.symbol.clone(),
            coin: btc.coin.clone(),
            mark_price: 100.0,
            day_volume_usdc: btc.day_volume_usdc,
            funding_rate_hourly: 0.0,
            annualized_vol: 0.5,
            market_beta: 1.0,
            s1_mom_score: 0.4,
            s1_carry_score: 0.05,
            s2_trend_alignment: 1,
            s2_vol_surge_ratio: 1.0,
            s3_funding_zscore: 0.0,
            s3_flush_atr_mult: 0.0,
            w_s1_carry_mom: 0.15,
            w_s2_trend_breakout: 0.0,
            w_s3_event_reversion: 0.0,
            raw_combined_weight: 0.15,
            target_weight: 0.15,
            current_weight: 0.0,
            delta_weight: 0.15,
            event_trigger: None,
            rebalance_action: "OPEN_LONG".to_string(),
        };
        let cycle = SignalCycleOutput {
            signals: vec![sig],
            breadth: MarketBreadthSnapshot {
                market_regime_label: "BULL_EXPANSION".to_string(),
                ..Default::default()
            },
            risk_tier: aegis_core::RiskTier::Standard,
            leverage_multiplier: 1.0,
            s1_gross_weight: 0.15,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.15,
            total_net_weight: 0.15,
            carry_partner_by_asset: HashMap::new(),
        };
        let ledger = risk_engine.evaluate_ledger(10_000.0, &[]);
        execute_rebalance_actions_with_duration(
            std::slice::from_ref(&btc),
            &point_bars,
            &cycle,
            &ledger,
            t0 + 20 * step_4h,
            step_4h,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();

        let working = &state.active_positions[&btc.id];
        assert!(
            (working.protective_stop_px - 70.0).abs() < 0.05,
            "WORKING protective_stop_px must sit at 30% catastrophe floor (~70.0), got {}",
            working.protective_stop_px
        );
        assert!(
            (working.entry_r0 - 10.0).abs() < 0.25,
            "WORKING entry_r0 must preserve canonical 5*ATR (~10.0), got {}",
            working.entry_r0
        );
        assert!(
            working.take_profit_px < 120.0,
            "TP must NOT be inflated by 30% catastrophe stop floor, got {}",
            working.take_profit_px
        );

        // Fill on next bar at 100.0
        let fill_bar = OhlcvBar {
            id: 21,
            asset_id: btc.id,
            timeframe: "4h".to_string(),
            timestamp_ms: t0 + 20 * step_4h,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
            volume: 50_000.0,
            funding_rate: 0.0,
            created_at_ms: t0 + 20 * step_4h,
            updated_at_ms: t0 + 20 * step_4h,
        };
        bars.push(fill_bar);
        let mut fill_point_bars = HashMap::new();
        fill_point_bars.insert(btc.id, bars.as_slice());
        let mut fill_cur = HashMap::new();
        fill_cur.insert(btc.id, bars.last().unwrap());

        let opened = fill_working_orders_with_config(
            std::slice::from_ref(&btc),
            &fill_point_bars,
            &fill_cur,
            t0 + 20 * step_4h,
            step_4h,
            cfg.effective_maker_fee_bps(),
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(opened.contains(&btc.id));
        let open_pos = &state.active_positions[&btc.id];
        assert!(
            (open_pos.protective_stop_px - 70.0).abs() < 0.05,
            "Filled OPEN protective_stop_px must stay at 30% catastrophe floor (~70.0), got {}",
            open_pos.protective_stop_px
        );
        assert!(
            (open_pos.entry_r0 - 10.0).abs() < 0.25,
            "Filled OPEN entry_r0 must stay canonical 5*ATR (~10.0), got {}",
            open_pos.entry_r0
        );

        // Bar 22: Adverse -12% dip (low=88.0, below canonical 90.0 stop) must SURVIVE under 30% catastrophe floor!
        let dip_bar = OhlcvBar {
            id: 22,
            asset_id: btc.id,
            timeframe: "4h".to_string(),
            timestamp_ms: t0 + 21 * step_4h,
            open: 98.0,
            high: 99.0,
            low: 88.0,
            close: 94.0,
            volume: 60_000.0,
            funding_rate: 0.0,
            created_at_ms: t0 + 21 * step_4h,
            updated_at_ms: t0 + 21 * step_4h,
        };
        btc.mark_price = 94.0;
        bars.push(dip_bar);
        let mut dip_point_bars = HashMap::new();
        dip_point_bars.insert(btc.id, bars.as_slice());
        let mut dip_cur = HashMap::new();
        dip_cur.insert(btc.id, bars.last().unwrap());
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&btc),
            &dip_point_bars,
            &dip_cur,
            &HashSet::new(),
            t0 + 22 * step_4h,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        assert!(
            state.active_positions.contains_key(&btc.id),
            "Catastrophe floor at 70.0 must allow position to survive -12% dip to 88.0"
        );

        // Bar 23: Favorable rally to 109.0 (> +0.80 * canonical_r0 = +8.0) must ratchet stop to breakeven (>= 100.0)!
        let rally_bar = OhlcvBar {
            id: 23,
            asset_id: btc.id,
            timeframe: "4h".to_string(),
            timestamp_ms: t0 + 22 * step_4h,
            open: 101.0,
            high: 109.0,
            low: 101.0,
            close: 108.5,
            volume: 60_000.0,
            funding_rate: 0.0,
            created_at_ms: t0 + 22 * step_4h,
            updated_at_ms: t0 + 22 * step_4h,
        };
        btc.mark_price = 108.5;
        bars.push(rally_bar);
        let mut rally_point_bars = HashMap::new();
        rally_point_bars.insert(btc.id, bars.as_slice());
        let mut rally_cur = HashMap::new();
        rally_cur.insert(btc.id, bars.last().unwrap());
        process_intrabar_stops_and_funding(
            std::slice::from_ref(&btc),
            &rally_point_bars,
            &rally_cur,
            &HashSet::new(),
            t0 + 23 * step_4h,
            step_4h,
            4.0,
            &cfg,
            &risk_engine,
            &mut state,
        )
        .unwrap();
        let ratcheted_pos = &state.active_positions[&btc.id];
        assert!(
            ratcheted_pos.protective_stop_px >= 100.0,
            "Canonical entry_r0=10 must arm 0.80R breakeven ratchet at 109.0 despite 30% initial floor; got stop {}",
            ratcheted_pos.protective_stop_px
        );
    }

    #[test]
    fn test_v320_backtest_s3_capitulation_gating_and_mainnet_oi_reeval() {
        use aegis_signals::{MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput};

        // 1. Disabled-S3 CAPITULATION_FLUSH (w_s3 == 0.0) gets 0 priority boost and stays MakerOnly
        let (mut assets, _) = BacktestEngine::generate_canonical_dataset(5, 15);
        for (i, a) in assets.iter_mut().enumerate().take(2) {
            a.mark_price = 100.0 + i as f64;
            a.mid_price = a.mark_price;
            a.oracle_price = a.mark_price;
            a.tick_size = 0.01;
            a.lot_step_size = 0.01;
        }
        let a0 = &assets[0];
        let a1 = &assets[1];
        let t0 = 1_700_000_000_000_i64;
        let step_4h = 14_400_000_i64;
        let mk_bars = |aid: i64, px: f64| {
            vec![
                OhlcvBar {
                    id: 1,
                    asset_id: aid,
                    timeframe: "4h".to_string(),
                    timestamp_ms: t0,
                    open: px,
                    high: px * 1.01,
                    low: px * 0.99,
                    close: px,
                    volume: 100_000.0,
                    funding_rate: 0.0,
                    created_at_ms: t0,
                    updated_at_ms: t0,
                };
                20
            ]
        };
        let b0 = mk_bars(a0.id, a0.mark_price);
        let b1 = mk_bars(a1.id, a1.mark_price);
        let mut point_bars = HashMap::new();
        point_bars.insert(a0.id, b0.as_slice());
        point_bars.insert(a1.id, b1.as_slice());

        let mk_sig = |a: &ExchangeAsset, target_w: f64, w_s3: f64, trigger: Option<&str>| {
            SleeveSignalInput {
                asset_id: a.id,
                symbol: a.symbol.clone(),
                coin: a.coin.clone(),
                mark_price: a.mark_price,
                day_volume_usdc: a.day_volume_usdc,
                funding_rate_hourly: 0.0,
                annualized_vol: 0.5,
                market_beta: 1.0,
                s1_mom_score: 0.25,
                s1_carry_score: 0.05,
                s2_trend_alignment: 1,
                s2_vol_surge_ratio: 1.0,
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s1_carry_mom: target_w - w_s3,
                w_s2_trend_breakout: 0.0,
                w_s3_event_reversion: w_s3,
                raw_combined_weight: target_w,
                target_weight: target_w,
                current_weight: 0.0,
                delta_weight: target_w,
                event_trigger: trigger.map(str::to_string),
                rebalance_action: "OPEN_LONG".to_string(),
            }
        };

        let mut cfg = BacktestConfig {
            max_open_positions: 2,
            max_entries_per_bar: 1,
            maker_first_low_urgency_entries: true,
            ..BacktestConfig::default()
        };
        cfg.risk_limits.risk_per_trade_equity_pct = 0.0;
        let risk = RiskEngine::new(cfg.risk_limits.clone());
        let ledger = risk.evaluate_ledger(10_000.0, &[]);

        // a0 has higher weight (0.14), a1 has lower weight (0.11) + CAPITULATION_FLUSH with w_s3=0.0
        let cycle_disabled_s3 = SignalCycleOutput {
            signals: vec![
                mk_sig(a0, 0.14, 0.0, None),
                mk_sig(a1, 0.11, 0.0, Some("CAPITULATION_FLUSH")),
            ],
            breadth: MarketBreadthSnapshot::default(),
            risk_tier: aegis_core::RiskTier::Standard,
            leverage_multiplier: 1.0,
            s1_gross_weight: 0.25,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.0,
            total_gross_weight: 0.25,
            total_net_weight: 0.25,
            carry_partner_by_asset: HashMap::new(),
        };
        let mut st_disabled = SimulationState::new(10_000.0);
        execute_rebalance_actions_with_duration(
            &assets[..2],
            &point_bars,
            &cycle_disabled_s3,
            &ledger,
            t0 + step_4h,
            step_4h,
            &cfg,
            &risk,
            &mut st_disabled,
        )
        .unwrap();
        assert!(
            st_disabled.active_positions.contains_key(&a0.id)
                && !st_disabled.active_positions.contains_key(&a1.id),
            "Disabled-S3 CAPITULATION_FLUSH must NOT jump priority ahead of higher-weight S1 entry"
        );

        // Even when alone, disabled-S3 CAPITULATION_FLUSH must remain MakerOnly
        let cycle_alone_disabled = SignalCycleOutput {
            signals: vec![mk_sig(a1, 0.11, 0.0, Some("CAPITULATION_FLUSH"))],
            ..cycle_disabled_s3
        };
        let mut st_maker = SimulationState::new(10_000.0);
        execute_rebalance_actions_with_duration(
            &assets[..2],
            &point_bars,
            &cycle_alone_disabled,
            &ledger,
            t0 + step_4h,
            step_4h,
            &cfg,
            &risk,
            &mut st_maker,
        )
        .unwrap();
        let pid_maker = st_maker.active_positions[&a1.id].id;
        assert!(
            st_maker.maker_only_pids.contains(&pid_maker),
            "Disabled-S3 CAPITULATION_FLUSH must stay MakerOnly"
        );

        // 2. Cached mainnet dataset crypto OI re-evaluation honors core_min_open_interest_usdc
        let mut mid_oi = assets[0].clone();
        mid_oi.coin = "INIT".to_string();
        mid_oi.symbol = "INIT-USDC".to_string();
        mid_oi.day_volume_usdc = 25_000_000.0;
        mid_oi.open_interest_usdc = 1_870_000.0;
        mid_oi.is_core_eligible = true;
        mid_oi.is_event_eligible = true;

        let mut high_oi = assets[1].clone();
        high_oi.coin = "BTC".to_string();
        high_oi.symbol = "BTC-USDC".to_string();
        high_oi.day_volume_usdc = 500_000_000.0;
        high_oi.open_interest_usdc = 200_000_000.0;
        high_oi.is_core_eligible = true;
        high_oi.is_event_eligible = true;

        let mut tradfi_xyz = assets[2].clone();
        tradfi_xyz.coin = "xyz:NVDA".to_string();
        tradfi_xyz.symbol = "xyz:NVDA-USDC".to_string();
        tradfi_xyz.day_volume_usdc = 1_000_000.0;
        tradfi_xyz.open_interest_usdc = 2_000_000.0;
        tradfi_xyz.is_core_eligible = true;
        tradfi_xyz.is_event_eligible = true;

        let raw_assets = vec![mid_oi, high_oi, tradfi_xyz];

        let cfg_5m = ConfigMap::from_defaults();
        let reeval_5m = reevaluate_mainnet_crypto_core_eligibility(&raw_assets, &cfg_5m);
        assert!(!reeval_5m[0].is_core_eligible);
        assert!(reeval_5m[0].is_event_eligible);
        assert!(reeval_5m[1].is_core_eligible);
        assert!(
            reeval_5m[2].is_core_eligible,
            "HIP-3 TradFi asset must NOT be filtered by crypto core_min_open_interest_usdc"
        );

        let mut cfg_250k = ConfigMap::from_defaults();
        cfg_250k.insert("core_min_open_interest_usdc", "250000.0");
        let reeval_250k = reevaluate_mainnet_crypto_core_eligibility(&raw_assets, &cfg_250k);
        assert!(reeval_250k[0].is_core_eligible);
        assert!(reeval_250k[1].is_core_eligible);
    }
}
