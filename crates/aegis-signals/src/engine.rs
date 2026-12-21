//! Unified Multi-Sleeve Signal Engine (`aegis-signals::engine`).
//!
//! Orchestrates Sleeve 1 (`carry_momentum`), Sleeve 2 (`trend_breakout`), Sleeve 3 (`event_reversion`),
//! Cross-Sectional Market Breadth (`breadth`), and Risk-Tier Portfolio Allocation (`allocator`).

use crate::allocator::{
    allocate_multi_sleeve_weights_full_with_vol_corr_and_s5, compute_dynamic_sleeve_budgets,
    AllocatorConfig, HeldPositionContext, RiskTierLeverageExt, SleeveRollingPerformance,
    SleeveSignalInput, ACTION_CLOSE, ACTION_COOLDOWN_BLOCKED, ACTION_HOLD,
};
use crate::breadth::{compute_regime_gate_state_with_chop, MarketBreadthSnapshot, MarketRegime};
use crate::carry_momentum::{evaluate_sleeve_s1_with_features, CarryMomentumMetrics};
use crate::carry_sleeve::{
    carry_round_trip_cost_bps, evaluate_carry_sleeve_legs_with_corr, TRIGGER_CARRY_PAIR,
};
use crate::chop_carry_rv::evaluate_chop_carry_rv_pairs;
use crate::correlation::compute_pairwise_correlations;
use crate::event_reversion::{
    evaluate_sleeve_s3_with_features, EventReversionMetrics, TRIGGER_CAPITULATION_FLUSH,
};
use crate::features::{
    compute_funding_expected_hourly, fallback_beta, BarCloseCache, CarryLegState, CycleFeatureCache,
};
use crate::funding_forecast::{
    compute_premium_index, compute_premium_index_opt, forecast_hourly_funding,
    FundingForecastInputs,
};
use crate::tradfi_sleeve::{evaluate_sleeve_s5_tradfi_with_features, TRIGGER_TRADFI_REV_CARRY};
use crate::trend_breakout::evaluate_sleeve_s2_with_features;
use aegis_core::{
    is_hip3_tradfi_coin, round_dp, ConfigMap, CooldownAssetView, ExchangeAsset, OhlcvBar,
    OrderSide, PositionRecord, PositionStatus, RiskTier,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

/// Full evaluation output of a single 3s/1s multi-sleeve signal cycle across the universe.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalCycleOutput {
    pub signals: Vec<SleeveSignalInput>,
    pub breadth: MarketBreadthSnapshot,
    pub risk_tier: RiskTier,
    pub leverage_multiplier: f64,
    pub s1_gross_weight: f64,
    pub s2_gross_weight: f64,
    pub s3_gross_weight: f64,
    #[serde(default)]
    pub s4_gross_weight: f64,
    #[serde(default)]
    pub s5_gross_weight: f64,
    pub total_gross_weight: f64,
    pub total_net_weight: f64,
    /// Maps each non-conflicted active carry leg `asset_id` to its paired `partner_asset_id`.
    #[serde(default)]
    pub carry_partner_by_asset: HashMap<i64, i64>,
}

/// Optional portfolio-level context passed into [`SignalEngine::evaluate_cycle_with_portfolio_context`].
#[derive(Debug, Clone, Default)]
pub struct PortfolioCycleContext {
    /// Realized annualized portfolio EWMA volatility (falls back to weighted single-asset vol when `None`).
    pub realized_portfolio_vol: Option<f64>,
    /// Rolling 90d sleeve Sharpe performance for dynamic sleeve budget allocation when enabled.
    pub sleeve_performance: Option<SleeveRollingPerformance>,
    /// Optional venue-reported next-hour predicted funding rates keyed by `asset_id`.
    pub venue_predicted_funding_by_asset: HashMap<i64, f64>,
    /// Optional explicit cycle timestamp (epoch ms); falls back to bar/asset timestamps when `None`.
    pub now_ms: Option<i64>,
    /// `true` when `mark_price` and `oracle_price` are independent live venue feeds.
    /// Left `false` in OHLCV backtests where `mark_price == oracle_price == close`.
    pub has_live_oracle_premium: bool,
}

/// Primary Aegis Quant v2.0 Multi-Sleeve Signal Engine.
#[derive(Debug, Default)]
pub struct SignalEngine {
    pub config: AllocatorConfig,
    bar_cache: Mutex<BarCloseCache>,
}

impl Clone for SignalEngine {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            bar_cache: Mutex::new(BarCloseCache::default()),
        }
    }
}

impl SignalEngine {
    pub fn new(config: AllocatorConfig) -> Self {
        Self {
            config,
            bar_cache: Mutex::new(BarCloseCache::default()),
        }
    }

    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        Self::new(AllocatorConfig::from_config_map(cfg))
    }

    /// Records an open-interest observation into the engine's in-memory [`BarCloseCache`].
    pub fn record_open_interest(&self, asset_id: i64, ts_ms: i64, oi_usdc: f64) {
        let mut guard = self
            .bar_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.record_open_interest(asset_id, ts_ms, oi_usdc);
    }

    /// Returns the trailing 1h fractional open-interest change tracked by the engine for `asset_id`.
    pub fn oi_change_1h_pct(&self, asset_id: i64) -> Option<f64> {
        let guard = self
            .bar_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.oi_change_1h_pct(asset_id)
    }

    /// Evaluates the universe with portfolio-level context (realized portfolio EWMA volatility,
    /// rolling sleeve Sharpe performance for dynamic sleeve budgets, and optional venue predicted funding).
    pub fn evaluate_cycle_with_portfolio_context<B: AsRef<[OhlcvBar]>>(
        &self,
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        held_contexts: &HashMap<i64, HeldPositionContext>,
        active_cooldowns: &[CooldownAssetView],
        portfolio_ctx: &PortfolioCycleContext,
    ) -> SignalCycleOutput {
        let mut guard = self
            .bar_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.evaluate_universe_with_cache_and_portfolio_context(
            assets,
            bars_by_asset,
            held_contexts,
            active_cooldowns,
            &mut guard,
            Some(portfolio_ctx),
        )
    }

    /// Evaluates all three sleeves (S1 Carry-Momentum, S2 Trend-Breakout, S3 Event-Reversion),
    /// cross-sectional breadth, cooldown blocking, and risk-tier allocation across `assets`.
    pub fn evaluate_universe<B: AsRef<[OhlcvBar]>>(
        &self,
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        current_weights: &HashMap<i64, f64>,
        active_cooldowns: &[CooldownAssetView],
    ) -> SignalCycleOutput {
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
        self.evaluate_universe_with_context(assets, bars_by_asset, &held_contexts, active_cooldowns)
    }

    /// Evaluates the universe using explicit per-asset [`HeldPositionContext`] (supporting
    /// asymmetric loser invalidation / winner protection hysteresis).
    pub fn evaluate_universe_with_context<B: AsRef<[OhlcvBar]>>(
        &self,
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        held_contexts: &HashMap<i64, HeldPositionContext>,
        active_cooldowns: &[CooldownAssetView],
    ) -> SignalCycleOutput {
        let mut guard = self
            .bar_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.evaluate_universe_with_cache(
            assets,
            bars_by_asset,
            held_contexts,
            active_cooldowns,
            &mut guard,
        )
    }

    /// Evaluates the universe using an externally owned [`BarCloseCache`] (lock-free path for backtests).
    pub fn evaluate_universe_with_cache<B: AsRef<[OhlcvBar]>>(
        &self,
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        held_contexts: &HashMap<i64, HeldPositionContext>,
        active_cooldowns: &[CooldownAssetView],
        bar_cache: &mut BarCloseCache,
    ) -> SignalCycleOutput {
        self.evaluate_universe_with_cache_and_portfolio_context(
            assets,
            bars_by_asset,
            held_contexts,
            active_cooldowns,
            bar_cache,
            None,
        )
    }

    /// Full lock-free evaluation path accepting both an externally owned [`BarCloseCache`] and
    /// optional [`PortfolioCycleContext`].
    pub fn evaluate_universe_with_cache_and_portfolio_context<B: AsRef<[OhlcvBar]>>(
        &self,
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        held_contexts: &HashMap<i64, HeldPositionContext>,
        active_cooldowns: &[CooldownAssetView],
        bar_cache: &mut BarCloseCache,
        portfolio_ctx: Option<&PortfolioCycleContext>,
    ) -> SignalCycleOutput {
        let has_tradfi_assets = assets
            .iter()
            .any(|a| is_hip3_tradfi_coin(&a.coin) || is_hip3_tradfi_coin(&a.symbol));
        let (crypto_assets_owned, tradfi_assets): (Vec<ExchangeAsset>, Vec<ExchangeAsset>) =
            if has_tradfi_assets {
                assets
                    .iter()
                    .cloned()
                    .partition(|a| !is_hip3_tradfi_coin(&a.coin) && !is_hip3_tradfi_coin(&a.symbol))
            } else {
                (Vec::new(), Vec::new())
            };
        let crypto_assets: &[ExchangeAsset] = if has_tradfi_assets {
            &crypto_assets_owned
        } else {
            assets
        };
        let eval_assets: &[ExchangeAsset] = if self.config.tradfi_sleeve.enabled {
            assets
        } else {
            crypto_assets
        };

        let features = CycleFeatureCache::build_with_tradfi_options(
            eval_assets,
            bars_by_asset,
            bar_cache,
            self.config.wall_clock_normalize_indicators,
            self.config.tradfi_sleeve.min_raw_atr_bps,
        );
        let gate_cfg = self.config.regime_gate_config();
        let initial_gate =
            features.initial_regime_gate_with_chop(bar_cache.in_rotational_chop, &gate_cfg);
        let sleeve_top_k = self.config.max_open_positions.max(8);

        let crypto_latest_ts = if has_tradfi_assets {
            max_bar_ts_for_assets(crypto_assets, &features)
        } else {
            features.latest_bar_ts_ms()
        };
        let lookback_days = self.config.corr_cluster_lookback_days.clamp(5, 180);
        let need_crypto_corr = self.config.enable_correlation_cluster_diversification
            || self.config.corr_cluster_max_corr_threshold > 1e-6
            || self.config.carry_sleeve.min_pair_correlation > 1e-6;
        if need_crypto_corr {
            refresh_corr_cache(
                crypto_assets,
                bars_by_asset,
                crypto_latest_ts,
                lookback_days,
                false,
                &mut bar_cache.corr_map,
                &mut bar_cache.corr_cache_ts_ms,
                &mut bar_cache.corr_cache_lookback_days,
                &mut bar_cache.corr_cache_asset_ids,
            );
        }
        let need_tradfi_corr = self.config.tradfi_sleeve.enabled && !tradfi_assets.is_empty();
        if need_tradfi_corr {
            let tradfi_latest_ts = max_bar_ts_for_assets(&tradfi_assets, &features);
            refresh_corr_cache(
                &tradfi_assets,
                bars_by_asset,
                tradfi_latest_ts,
                lookback_days,
                true,
                &mut bar_cache.tradfi_corr_map,
                &mut bar_cache.tradfi_corr_cache_ts_ms,
                &mut bar_cache.tradfi_corr_cache_lookback_days,
                &mut bar_cache.tradfi_corr_cache_asset_ids,
            );
        }

        let [eff_s1_budget, eff_s2_budget, eff_s3_budget, eff_s4_budget] =
            if self.config.enable_dynamic_sleeve_allocation {
                if let Some(perf) = portfolio_ctx.and_then(|p| p.sleeve_performance.as_ref()) {
                    compute_dynamic_sleeve_budgets(
                        self.config.sleeve_budget_priors(),
                        perf,
                        self.config.dynamic_sleeve_shrinkage,
                    )
                } else {
                    self.config.sleeve_budget_priors()
                }
            } else {
                self.config.sleeve_budget_priors()
            };

        let mut s1_expected_funding_by_asset = HashMap::with_capacity(eval_assets.len());
        let mut s4_expected_funding_by_asset = HashMap::with_capacity(eval_assets.len());
        let use_live_oracle = portfolio_ctx.is_some_and(|p| p.has_live_oracle_premium);
        for asset in eval_assets {
            let feat = features.per_asset.get(&asset.id);
            let (s1_expected, s4_expected) = if self.config.enable_funding_forecast_model {
                let oi_chg = feat.and_then(|f| f.oi_change_1h_pct).unwrap_or(0.0);
                let venue_pred = portfolio_ctx
                    .and_then(|p| p.venue_predicted_funding_by_asset.get(&asset.id).copied())
                    .filter(|v| v.is_finite());
                let forecast_for = |ewma_opt: Option<f64>, premium_index: Option<f64>| {
                    forecast_hourly_funding(&FundingForecastInputs {
                        spot_funding: asset.funding_rate_hourly,
                        ewma_24h: ewma_opt
                            .filter(|v| v.is_finite())
                            .unwrap_or(asset.funding_rate_hourly),
                        premium_index,
                        oi_change_1h_pct: oi_chg,
                        venue_predicted_funding: venue_pred,
                    })
                };
                let s1_prem = Some(compute_premium_index(asset.mark_price, asset.oracle_price));
                let s4_prem = use_live_oracle
                    .then(|| compute_premium_index_opt(asset.mark_price, asset.oracle_price))
                    .flatten();
                (
                    forecast_for(feat.map(|f| f.funding_ewma_hourly), s1_prem),
                    forecast_for(feat.map(|f| f.funding_ewma_24h_hourly), s4_prem),
                )
            } else {
                let s1_val = feat
                    .map(|f| f.funding_expected_hourly)
                    .filter(|v| v.is_finite())
                    .unwrap_or(asset.funding_rate_hourly);
                let s4_val = feat
                    .map(|f| f.funding_ewma_24h_hourly)
                    .filter(|v| v.is_finite())
                    .map(|ewma| compute_funding_expected_hourly(asset.funding_rate_hourly, ewma))
                    .filter(|v| v.is_finite())
                    .unwrap_or(asset.funding_rate_hourly);
                (s1_val, s4_val)
            };
            s1_expected_funding_by_asset.insert(asset.id, s1_expected);
            s4_expected_funding_by_asset.insert(asset.id, s4_expected);
        }

        let cycle_now_ms = portfolio_ctx
            .and_then(|p| p.now_ms)
            .filter(|&ts| ts > 0)
            .unwrap_or_else(|| {
                let bar_now = features
                    .per_asset
                    .values()
                    .filter(|f| f.last_bar_ts_ms > 0)
                    .map(|f| {
                        f.last_bar_ts_ms
                            .saturating_add((f.bar_hours * 3_600_000.0).round() as i64)
                    })
                    .max()
                    .unwrap_or(0);
                let asset_now = eval_assets
                    .iter()
                    .map(|a| a.updated_at_ms)
                    .filter(|&ts| ts > 0)
                    .max()
                    .unwrap_or(0);
                let best = bar_now.max(asset_now);
                if best > 0 {
                    best
                } else {
                    aegis_core::now_ms()
                }
            });

        let mut s3_map = evaluate_sleeve_s3_with_features(
            crypto_assets,
            bars_by_asset,
            &features,
            &initial_gate,
            eff_s3_budget,
            self.config.s3_strict_admission_enabled,
        );

        let capitulation_count = s3_map
            .values()
            .filter(|m| m.event_trigger.as_deref() == Some(TRIGGER_CAPITULATION_FLUSH))
            .count();
        let regime_gate = compute_regime_gate_state_with_chop(
            features.prelim_breadth_bull,
            features.eligible_coin_count,
            features.avg_eligible_funding,
            capitulation_count,
            features.univ_er_12h,
            bar_cache.in_rotational_chop,
            &gate_cfg,
        );
        bar_cache.in_rotational_chop = regime_gate.regime == MarketRegime::RotationalChop;
        let macro_bias = match regime_gate.regime {
            MarketRegime::BullExpansion | MarketRegime::BullCarry | MarketRegime::BullTrend => 1_i8,
            MarketRegime::BearContraction => -1_i8,
            MarketRegime::CapitulationShock
            | MarketRegime::NeutralRotation
            | MarketRegime::DefensiveChop
            | MarketRegime::RotationalChop => 0_i8,
        };
        let confirmed_regime_bars = bar_cache.update_regime_confirm(macro_bias, crypto_latest_ts);
        let unconfirmed_regime_bias = if self.config.regime_entry_confirm_bars > 1
            && macro_bias != 0
            && confirmed_regime_bars < self.config.regime_entry_confirm_bars
        {
            macro_bias
        } else {
            0
        };

        if regime_gate.regime == MarketRegime::CapitulationShock
            && initial_gate.regime != MarketRegime::CapitulationShock
            && (initial_gate.block_new_longs != regime_gate.block_new_longs
                || initial_gate.block_new_shorts != regime_gate.block_new_shorts)
        {
            s3_map = evaluate_sleeve_s3_with_features(
                crypto_assets,
                bars_by_asset,
                &features,
                &regime_gate,
                eff_s3_budget,
                self.config.s3_strict_admission_enabled,
            );
        }

        // Evaluate S1/S2 once against the finalized regime_gate so `is_bear_contraction` and
        // directional regime blocks are always consistent with the cycle's effective regime.
        let mut range_bottom_vetoed = HashSet::new();
        let mut s1_map = evaluate_sleeve_s1_with_features(
            crypto_assets,
            bars_by_asset,
            &features,
            &regime_gate,
            eff_s1_budget,
            sleeve_top_k,
            self.config.short_bottom_guard_mode,
            Some(&mut range_bottom_vetoed),
            &self.config.s1_scoring(),
            Some(&s1_expected_funding_by_asset),
        );
        let mut s2_map = evaluate_sleeve_s2_with_features(
            crypto_assets,
            bars_by_asset,
            &features,
            &regime_gate,
            features.prelim_breadth_bull,
            eff_s2_budget,
            sleeve_top_k,
            self.config.short_bottom_guard_mode,
            Some(&mut range_bottom_vetoed),
            self.config.s2_continuous_scoring_enabled,
        );

        let lev_mult = self.config.effective_leverage_multiplier();
        if regime_gate.regime == MarketRegime::RotationalChop {
            range_bottom_vetoed.clear();
            for m in s1_map.values_mut() {
                m.w_s1_carry_mom = 0.0;
            }
            for m in s2_map.values_mut() {
                m.w_s2_trend_breakout = 0.0;
                m.event_trigger = None;
            }
            let chop_map = evaluate_chop_carry_rv_pairs(
                crypto_assets,
                &features,
                held_contexts,
                active_cooldowns,
                &self.config.chop_carry_rv,
                lev_mult,
                self.config.max_single_asset_weight,
                self.config.max_open_positions,
                cycle_now_ms,
            );
            for (aid, chop_m) in chop_map {
                if let Some(existing) = s3_map.get_mut(&aid) {
                    existing.w_s3_event_reversion = chop_m.w_s3_event_reversion;
                    existing.event_trigger = chop_m.event_trigger;
                    existing.passes_quality = chop_m.passes_quality;
                } else {
                    s3_map.insert(aid, chop_m);
                }
            }
        }

        // Reconcile in-memory Sleeve 4 carry pair state with currently held positions so retained
        // legs carry their entry spread, open clock, and flip clock across cycles.
        bar_cache.carry_pair_state.retain(|aid, _| {
            held_contexts
                .get(aid)
                .is_some_and(|c| c.current_weight.is_finite() && c.current_weight.abs() > 1e-4)
        });
        let mut effective_held_contexts = held_contexts.clone();
        for (&aid, state) in &mut bar_cache.carry_pair_state {
            if let Some(eff_ctx) = effective_held_contexts.get_mut(&aid) {
                eff_ctx.is_carry_pair = true;
                if eff_ctx.carry_entry_spread_bps <= 0.0 && state.entry_spread_bps > 0.0 {
                    eff_ctx.carry_entry_spread_bps = state.entry_spread_bps;
                }
                if eff_ctx.opened_at_ms <= 0 && state.first_seen_ms > 0 {
                    eff_ctx.opened_at_ms = state.first_seen_ms;
                }
                if state.partner_asset_id > 0
                    && cycle_now_ms > state.last_update_ms
                    && state.last_update_ms > 0
                {
                    if let (Some(&my_f), Some(&partner_f)) = (
                        s4_expected_funding_by_asset.get(&aid),
                        s4_expected_funding_by_asset.get(&state.partner_asset_id),
                    ) {
                        let dt_hours = (cycle_now_ms - state.last_update_ms) as f64 / 3_600_000.0;
                        let cur_spread_bps = if state.side >= 0.0 {
                            (partner_f - my_f) * 10_000.0
                        } else {
                            (my_f - partner_f) * 10_000.0
                        };
                        state.last_spread_bps = cur_spread_bps;
                        if cur_spread_bps <= 0.0 {
                            state.flip_hours += dt_hours;
                        } else {
                            state.flip_hours = 0.0;
                        }
                        state.last_update_ms = cycle_now_ms;
                    }
                }
                eff_ctx.carry_flip_hours = eff_ctx.carry_flip_hours.max(state.flip_hours);
            }
        }

        // Sleeve 4: dedicated delta-neutral funding carry pairs. Weights are merged into the
        // existing S3 channel to avoid a schema migration; the CARRY_PAIR trigger preserves
        // attribution and lets the allocator bypass directional regime gates for these legs.
        let beta_by_asset: HashMap<i64, f64> = s1_map
            .iter()
            .map(|(&aid, m)| (aid, m.market_beta))
            .collect();
        let mut eff_carry_cfg = self.config.carry_sleeve;
        eff_carry_cfg.budget = eff_s4_budget;
        let round_trip_cost_bps = carry_round_trip_cost_bps(
            self.config.hysteresis.maker_fee_bps,
            self.config.hysteresis.taker_fee_bps,
        );
        let cooldown_ids: HashSet<i64> = active_cooldowns.iter().map(|c| c.asset_id).collect();
        let cooldown_symbols: HashSet<String> = active_cooldowns
            .iter()
            .filter(|c| !c.symbol.is_empty())
            .map(|c| c.symbol.to_ascii_uppercase())
            .collect();
        let mut blocked_fresh_ids: HashSet<i64> = HashSet::new();
        for asset in eval_assets {
            let in_cooldown = cooldown_ids.contains(&asset.id)
                || (!asset.symbol.is_empty()
                    && cooldown_symbols.contains(&asset.symbol.to_ascii_uppercase()));
            let is_active_carry_leg = effective_held_contexts
                .get(&asset.id)
                .is_some_and(|c| c.is_carry_pair && c.current_weight.abs() > 1e-4);
            let has_directional_weight = !is_active_carry_leg
                && (s1_map
                    .get(&asset.id)
                    .is_some_and(|m| m.w_s1_carry_mom.abs() > 1e-6)
                    || s2_map
                        .get(&asset.id)
                        .is_some_and(|m| m.w_s2_trend_breakout.abs() > 1e-6)
                    || s3_map
                        .get(&asset.id)
                        .is_some_and(|m| m.w_s3_event_reversion.abs() > 1e-6));
            if in_cooldown || has_directional_weight {
                blocked_fresh_ids.insert(asset.id);
            }
        }
        let corr_map_opt = need_crypto_corr.then_some(&bar_cache.corr_map);
        let carry_legs = evaluate_carry_sleeve_legs_with_corr(
            crypto_assets,
            &effective_held_contexts,
            &eff_carry_cfg,
            &beta_by_asset,
            &s4_expected_funding_by_asset,
            cycle_now_ms,
            round_trip_cost_bps,
            &blocked_fresh_ids,
            corr_map_opt,
        );
        // Protect held CARRY_PAIR legs from S1/S2/non-carry S3 blending and spurious REDUCE/FLIP trims
        // during both retention and pair exit (preserving S1 market_beta).
        for (&aid, ctx) in &effective_held_contexts {
            if ctx.is_carry_pair && ctx.current_weight.abs() > 1e-4 {
                if let Some(m) = s1_map.get_mut(&aid) {
                    m.w_s1_carry_mom = 0.0;
                }
                if let Some(m) = s2_map.get_mut(&aid) {
                    m.w_s2_trend_breakout = 0.0;
                    m.event_trigger = None;
                }
                if let Some(m) = s3_map.get_mut(&aid) {
                    m.w_s3_event_reversion = 0.0;
                    m.event_trigger = None;
                }
            }
        }
        let conflicted_carry_ids: HashSet<i64> = carry_legs
            .iter()
            .filter(|leg| {
                let self_conflict = s3_map
                    .get(&leg.asset_id)
                    .is_some_and(|m| m.w_s3_event_reversion.abs() > 1e-9);
                let partner_conflict = leg.partner_asset_id.is_some_and(|pid| {
                    s3_map
                        .get(&pid)
                        .is_some_and(|m| m.w_s3_event_reversion.abs() > 1e-9)
                });
                self_conflict || partner_conflict
            })
            .map(|leg| leg.asset_id)
            .collect();

        let mut carry_partner_by_asset: HashMap<i64, i64> = HashMap::new();
        for leg in carry_legs {
            if conflicted_carry_ids.contains(&leg.asset_id) {
                continue;
            }
            if let Some(partner_id) = leg.partner_asset_id {
                carry_partner_by_asset.insert(leg.asset_id, partner_id);
            }
            let symbol = assets
                .iter()
                .find(|a| a.id == leg.asset_id)
                .map(|a| a.symbol.clone())
                .unwrap_or_default();
            let entry_m = s3_map
                .entry(leg.asset_id)
                .or_insert_with(|| EventReversionMetrics {
                    asset_id: leg.asset_id,
                    symbol,
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality: true,
                });
            entry_m.w_s3_event_reversion =
                round_dp(entry_m.w_s3_event_reversion + leg.leg_weight, 6);
            entry_m.event_trigger = Some(TRIGGER_CARRY_PAIR.to_string());
            entry_m.passes_quality = true;

            bar_cache
                .carry_pair_state
                .entry(leg.asset_id)
                .and_modify(|st| {
                    st.side = leg.leg_weight.signum();
                    st.partner_asset_id = leg.partner_asset_id.unwrap_or(0);
                    st.last_spread_bps = leg.spread_bps;
                    st.last_update_ms = cycle_now_ms;
                })
                .or_insert_with(|| {
                    let caller_entry = effective_held_contexts
                        .get(&leg.asset_id)
                        .map(|c| c.carry_entry_spread_bps)
                        .filter(|v| v.is_finite() && *v > 0.0)
                        .unwrap_or(leg.spread_bps);
                    let caller_open = effective_held_contexts
                        .get(&leg.asset_id)
                        .map(|c| c.opened_at_ms)
                        .filter(|&ts| ts > 0)
                        .unwrap_or(cycle_now_ms);
                    CarryLegState {
                        side: leg.leg_weight.signum(),
                        partner_asset_id: leg.partner_asset_id.unwrap_or(0),
                        entry_spread_bps: caller_entry,
                        last_spread_bps: leg.spread_bps,
                        flip_hours: effective_held_contexts
                            .get(&leg.asset_id)
                            .map(|c| c.carry_flip_hours.max(0.0))
                            .unwrap_or(0.0),
                        first_seen_ms: caller_open,
                        last_update_ms: cycle_now_ms,
                    }
                });
        }

        // Sleeve 5: HIP-3 TradFi Reversion, Carry & 7d Trend (strictly isolated from crypto S1-S4/Chop).
        // Weights are merged into the S3 channel with event_trigger = TRADFI_REV_CARRY (zero DB DDL changes),
        // while metadata-only S1 entries preserve accurate TradFi annualized_vol and uncapped BTC beta.
        let mut s5_composite_by_asset: HashMap<i64, f64> = HashMap::new();
        if has_tradfi_assets && self.config.tradfi_sleeve.enabled {
            let tradfi_id_set: HashSet<i64> = tradfi_assets.iter().map(|a| a.id).collect();
            let mut held_tradfi_ids: HashSet<i64> = HashSet::new();
            let mut held_tradfi_weights: HashMap<i64, f64> = HashMap::new();
            for (&aid, ctx) in &effective_held_contexts {
                if tradfi_id_set.contains(&aid)
                    && ctx.current_weight.is_finite()
                    && ctx.current_weight.abs() >= 1e-4
                {
                    held_tradfi_ids.insert(aid);
                    held_tradfi_weights.insert(aid, ctx.current_weight);
                }
            }
            let tradfi_corr_map_opt = need_tradfi_corr.then_some(&bar_cache.tradfi_corr_map);
            let s5_map = evaluate_sleeve_s5_tradfi_with_features(
                &tradfi_assets,
                bars_by_asset,
                &features,
                &self.config.tradfi_sleeve,
                Some(&s4_expected_funding_by_asset),
                tradfi_corr_map_opt,
                self.config.corr_cluster_max_corr_threshold,
                self.config.corr_cluster_max_same_side,
                Some(&held_tradfi_ids),
                Some(&held_tradfi_weights),
                round_trip_cost_bps,
                Some(cycle_now_ms),
            );
            for (aid, m) in s5_map {
                s5_composite_by_asset.insert(aid, m.composite_score);
                s3_map.insert(
                    aid,
                    EventReversionMetrics {
                        asset_id: aid,
                        symbol: m.symbol.clone(),
                        s3_funding_zscore: 0.0,
                        s3_flush_atr_mult: m.flush_atr_mult,
                        w_s3_event_reversion: m.w_s5_tradfi,
                        event_trigger: m.event_trigger,
                        passes_quality: m.passes_quality,
                    },
                );
                s1_map.entry(aid).or_insert_with(|| CarryMomentumMetrics {
                    asset_id: aid,
                    symbol: m.symbol,
                    annualized_vol: m.annualized_vol,
                    market_beta: m.market_beta,
                    s1_mom_score: 0.0,
                    s1_carry_score: 0.0,
                    w_s1_carry_mom: 0.0,
                    passes_quality: m.passes_quality,
                });
            }
        }

        let bar_ts_by_asset: HashMap<i64, i64> = features
            .per_asset
            .iter()
            .map(|(&aid, feat)| (aid, feat.last_bar_ts_ms))
            .collect();
        let dev_24h_by_asset: HashMap<i64, f64> = features
            .per_asset
            .iter()
            .filter_map(|(&aid, feat)| {
                if !feat.live_px.is_finite()
                    || feat.live_px <= 0.0
                    || !feat.ema24_1h.is_finite()
                    || feat.ema24_1h <= 0.0
                {
                    return None;
                }
                let atr_denom = feat.unfloored_atr_1h.max(feat.live_px * 0.004).max(1e-12);
                let dev = (feat.live_px - feat.ema24_1h) / atr_denom;
                dev.is_finite().then_some((aid, dev))
            })
            .collect();

        let ext_72h_by_asset: HashMap<i64, (f64, f64, f64)> = features
            .per_asset
            .iter()
            .map(|(&aid, feat)| (aid, (feat.min_low_72, feat.max_high_72, feat.range_pos)))
            .collect();

        let mut signals = allocate_multi_sleeve_weights_full_with_vol_corr_and_s5(
            eval_assets,
            &s1_map,
            &s2_map,
            &s3_map,
            &effective_held_contexts,
            active_cooldowns,
            &regime_gate,
            &self.config,
            &bar_ts_by_asset,
            &dev_24h_by_asset,
            &ext_72h_by_asset,
            &range_bottom_vetoed,
            unconfirmed_regime_bias,
            &mut bar_cache.exit_confirm_by_asset,
            portfolio_ctx.and_then(|p| p.realized_portfolio_vol),
            need_crypto_corr.then_some(&bar_cache.corr_map),
            (!s5_composite_by_asset.is_empty()).then_some(&s5_composite_by_asset),
        );
        if !self.config.tradfi_sleeve.enabled && has_tradfi_assets {
            for asset in &tradfi_assets {
                let cur_w = round_dp(
                    held_contexts
                        .get(&asset.id)
                        .map(|c| c.current_weight)
                        .filter(|w| w.is_finite())
                        .unwrap_or(0.0),
                    4,
                );
                let in_cooldown = cooldown_ids.contains(&asset.id)
                    || (!asset.symbol.is_empty()
                        && cooldown_symbols.contains(&asset.symbol.to_ascii_uppercase()));
                let rebalance_action = if cur_w.abs() >= 1e-4 {
                    ACTION_CLOSE.to_string()
                } else if in_cooldown {
                    ACTION_COOLDOWN_BLOCKED.to_string()
                } else {
                    ACTION_HOLD.to_string()
                };
                signals.push(SleeveSignalInput {
                    asset_id: asset.id,
                    symbol: asset.symbol.clone(),
                    coin: asset.coin.clone(),
                    mark_price: asset.mark_price,
                    day_volume_usdc: asset.day_volume_usdc,
                    funding_rate_hourly: asset.funding_rate_hourly,
                    annualized_vol: 0.25,
                    market_beta: fallback_beta(asset),
                    s1_mom_score: 0.0,
                    s1_carry_score: 0.0,
                    s2_trend_alignment: 0,
                    s2_vol_surge_ratio: 1.0,
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s1_carry_mom: 0.0,
                    w_s2_trend_breakout: 0.0,
                    w_s3_event_reversion: 0.0,
                    raw_combined_weight: 0.0,
                    target_weight: 0.0,
                    current_weight: cur_w,
                    delta_weight: round_dp(-cur_w, 4),
                    event_trigger: None,
                    rebalance_action,
                });
            }
        }

        let beta_by_asset: HashMap<i64, f64> = s1_map
            .iter()
            .map(|(&aid, m)| (aid, m.market_beta))
            .collect();
        let current_weights: HashMap<i64, f64> = held_contexts
            .iter()
            .map(|(&aid, ctx)| (aid, ctx.current_weight))
            .collect();

        let mut breadth = features.finalize_breadth_snapshot(
            &beta_by_asset,
            &current_weights,
            capitulation_count,
        );
        breadth.market_regime_label = regime_gate.regime_label.clone();

        let mut s1_gross = 0.0;
        let mut s2_gross = 0.0;
        let mut s3_gross = 0.0;
        let mut s4_gross = 0.0;
        let mut s5_gross = 0.0;
        let mut total_gross = 0.0;
        let mut total_net = 0.0;

        for sig in &signals {
            s1_gross += (sig.w_s1_carry_mom * lev_mult).abs();
            s2_gross += (sig.w_s2_trend_breakout * lev_mult).abs();
            match sig.event_trigger.as_deref() {
                Some(TRIGGER_CARRY_PAIR) => {
                    s4_gross += (sig.w_s3_event_reversion * lev_mult).abs();
                }
                Some(TRIGGER_TRADFI_REV_CARRY) => {
                    s5_gross += (sig.w_s3_event_reversion * lev_mult).abs();
                }
                _ => {
                    s3_gross += (sig.w_s3_event_reversion * lev_mult).abs();
                }
            }
            total_gross += sig.target_weight.abs();
            total_net += sig.target_weight;
        }

        SignalCycleOutput {
            signals,
            breadth,
            risk_tier: self.config.risk_tier,
            leverage_multiplier: lev_mult,
            s1_gross_weight: round_dp(s1_gross, 4),
            s2_gross_weight: round_dp(s2_gross, 4),
            s3_gross_weight: round_dp(s3_gross, 4),
            s4_gross_weight: round_dp(s4_gross, 4),
            s5_gross_weight: round_dp(s5_gross, 4),
            total_gross_weight: round_dp(total_gross, 4),
            total_net_weight: round_dp(total_net, 4),
            carry_partner_by_asset,
        }
    }

    /// Convenience entrypoint that derives `current_weights` and `unrealized_pnl_pct` from active
    /// (`WORKING` and `OPEN`) positions and true portfolio equity before running `evaluate_universe_with_context`.
    pub fn evaluate_universe_with_positions<B: AsRef<[OhlcvBar]>>(
        &self,
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        active_positions: &[PositionRecord],
        active_cooldowns: &[CooldownAssetView],
        total_equity_usdc: f64,
    ) -> SignalCycleOutput {
        let eq_valid = total_equity_usdc.is_finite() && total_equity_usdc > 1e-6;
        let mut weight_by_asset: HashMap<i64, f64> = HashMap::new();
        let mut open_pnl_acc: HashMap<i64, (f64, f64)> = HashMap::new();
        let mut open_r0_acc: HashMap<i64, (f64, f64)> = HashMap::new();
        let mut opened_at_by_asset: HashMap<i64, i64> = HashMap::new();

        for pos in active_positions {
            let status = PositionStatus::parse(&pos.status);
            if !matches!(status, PositionStatus::Working | PositionStatus::Open) {
                continue;
            }
            let Ok(side) = OrderSide::parse(&pos.side) else {
                tracing::error!(
                    position_id = pos.id,
                    side = %pos.side,
                    "Skipping active position with invalid OrderSide in evaluate_universe_with_positions"
                );
                continue;
            };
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
                } else if pos.committed_notional_usdc.is_finite()
                    && pos.committed_notional_usdc > 0.0
                {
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
                    is_chop_pair: false,
                    ..Default::default()
                },
            );
        }

        self.evaluate_universe_with_context(assets, bars_by_asset, &held_contexts, active_cooldowns)
    }
}

fn max_bar_ts_for_assets(assets: &[ExchangeAsset], features: &CycleFeatureCache) -> i64 {
    assets
        .iter()
        .filter_map(|a| features.per_asset.get(&a.id))
        .map(|f| f.last_bar_ts_ms)
        .filter(|&ts| ts > 0)
        .max()
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
fn refresh_corr_cache<B: AsRef<[OhlcvBar]>>(
    assets: &[ExchangeAsset],
    bars_by_asset: &HashMap<i64, B>,
    latest_ts: i64,
    lookback_days: u32,
    include_all_assets: bool,
    corr_map: &mut HashMap<(i64, i64), f64>,
    cache_ts_ms: &mut i64,
    cache_lookback_days: &mut u32,
    cache_asset_ids: &mut Vec<i64>,
) {
    let mut cur_ids: Vec<i64> = assets
        .iter()
        .filter(|a| include_all_assets || a.is_core_eligible || a.is_event_eligible)
        .map(|a| a.id)
        .collect();
    cur_ids.sort_unstable();
    cur_ids.dedup();
    let stale_ts = latest_ts <= 0
        || *cache_ts_ms <= 0
        || latest_ts.saturating_sub(*cache_ts_ms) >= 86_400_000
        || latest_ts < *cache_ts_ms;
    if corr_map.is_empty()
        || stale_ts
        || *cache_lookback_days != lookback_days
        || *cache_asset_ids != cur_ids
    {
        *corr_map = compute_pairwise_correlations(bars_by_asset, &cur_ids, lookback_days);
        *cache_ts_ms = latest_ts;
        *cache_lookback_days = lookback_days;
        *cache_asset_ids = cur_ids;
    }
}

/// Helper to confirm `RiskTier::Extreme.default_leverage_multiplier() == 1.85`.
pub fn default_extreme_leverage_multiplier() -> f64 {
    RiskTier::Extreme.default_leverage_multiplier()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::{
        classify_rebalance_action, ACTION_CLOSE, ACTION_COOLDOWN_BLOCKED, ACTION_FLIP, ACTION_HOLD,
        ACTION_INCREASE, ACTION_OPEN_LONG, ACTION_OPEN_SHORT, ACTION_REDUCE, ACTION_REGIME_BLOCKED,
    };
    use crate::event_reversion::{TRIGGER_CAPITULATION_FLUSH, TRIGGER_FUNDING_SQUEEZE};
    use crate::trend_breakout::TRIGGER_LIVE_BREAKOUT_SURGE;

    fn sample_asset(
        id: i64,
        coin: &str,
        mark_price: f64,
        prev_day_price: f64,
        funding_rate_hourly: f64,
        day_volume_usdc: f64,
    ) -> ExchangeAsset {
        let tick_size = if mark_price < 1.0 {
            0.0001
        } else if mark_price < 10.0 {
            0.001
        } else {
            0.01
        };
        ExchangeAsset {
            id,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            asset_index: id as u32,
            sz_decimals: 2,
            tick_size,
            lot_step_size: 0.01,
            max_leverage: 20.0,
            mark_price,
            mid_price: mark_price,
            oracle_price: mark_price,
            funding_rate_hourly,
            day_volume_usdc,
            open_interest_usdc: day_volume_usdc * 0.4,
            prev_day_price,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    fn build_trend_bars(
        asset_id: i64,
        start_px: f64,
        step_pct: f64,
        count: usize,
        last_vol_mult: f64,
    ) -> Vec<OhlcvBar> {
        let mut bars = Vec::with_capacity(count);
        let mut px = start_px;
        for i in 0..count {
            let open = px;
            px *= 1.0 + step_pct;
            let close = px;
            let high = open.max(close) * 1.005;
            let low = open.min(close) * 0.995;
            let volume = if i + 1 == count {
                10_000.0 * last_vol_mult
            } else {
                10_000.0
            };
            bars.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id,
                timeframe: "4h".to_string(),
                timestamp_ms: 1_700_000_000_000 + (i as i64) * 14_400_000,
                open,
                high,
                low,
                close,
                volume,
                funding_rate: 0.00001,
                created_at_ms: 1_700_000_000_000,
                updated_at_ms: 1_700_000_000_000,
            });
        }
        bars
    }

    #[test]
    fn test_standard_risk_tier_leverage_and_multi_sleeve_allocation() {
        assert!((default_extreme_leverage_multiplier() - 1.85).abs() < 1e-9);

        let btc_bars = build_trend_bars(1, 90_000.0, 0.006, 25, 1.2);
        let sol_bars = build_trend_bars(2, 160.0, 0.015, 25, 2.4);
        let eth_bars = build_trend_bars(3, 3_200.0, -0.012, 25, 2.1);

        let btc = sample_asset(
            1,
            "BTC",
            btc_bars.last().unwrap().close,
            90_000.0,
            0.00001,
            50_000_000.0,
        );
        let sol = sample_asset(
            2,
            "SOL",
            sol_bars.last().unwrap().close * 1.02,
            160.0,
            -0.00015,
            25_000_000.0,
        );
        let eth = sample_asset(
            3,
            "ETH",
            eth_bars.last().unwrap().close * 0.98,
            3_200.0,
            0.00035,
            30_000_000.0,
        );

        let assets = vec![btc, sol, eth];
        let mut bars_by_asset = HashMap::new();
        bars_by_asset.insert(1, btc_bars);
        bars_by_asset.insert(2, sol_bars);
        bars_by_asset.insert(3, eth_bars);

        let engine = SignalEngine::default();
        let output = engine.evaluate_universe(&assets, &bars_by_asset, &HashMap::new(), &[]);

        assert_eq!(output.risk_tier, RiskTier::Standard);
        assert!((output.leverage_multiplier - 1.00).abs() < 1e-9);
        assert_eq!(output.signals.len(), 3);
        assert!(output.total_gross_weight <= engine.config.max_gross_leverage_x + 1e-6);

        let sol_sig = output
            .signals
            .iter()
            .find(|s| s.symbol == "SOL-USDC")
            .unwrap();
        assert!(sol_sig.s1_mom_score > 0.0);
        assert_eq!(sol_sig.s2_trend_alignment, 1);
        assert!(sol_sig.target_weight > 0.0);
        assert_eq!(sol_sig.rebalance_action, ACTION_OPEN_LONG);
        assert!(
            sol_sig.event_trigger.as_deref() == Some(TRIGGER_LIVE_BREAKOUT_SURGE)
                || sol_sig.event_trigger.as_deref() == Some(TRIGGER_FUNDING_SQUEEZE)
                || sol_sig.event_trigger.as_deref() == Some(TRIGGER_CAPITULATION_FLUSH)
        );

        let eth_sig = output
            .signals
            .iter()
            .find(|s| s.symbol == "ETH-USDC")
            .unwrap();
        assert!(eth_sig.s1_mom_score < 0.0);
        assert_eq!(eth_sig.s2_trend_alignment, -1);
        assert!(eth_sig.target_weight < 0.0);
        assert_eq!(eth_sig.rebalance_action, ACTION_OPEN_SHORT);
    }

    #[test]
    fn test_cooldown_blocks_new_entries() {
        let sol_bars = build_trend_bars(2, 150.0, 0.015, 20, 2.2);
        let sol = sample_asset(
            2,
            "SOL",
            sol_bars.last().unwrap().close * 1.01,
            150.0,
            -0.0001,
            20_000_000.0,
        );
        let mut bars_by_asset = HashMap::new();
        bars_by_asset.insert(2, sol_bars);

        let cooldown = CooldownAssetView {
            cooldown_id: 10,
            asset_id: 2,
            symbol: "SOL-USDC".to_string(),
            coin: "SOL".to_string(),
            cooldown_type: "STOP_OUT".to_string(),
            reason: "Protective stop triggered".to_string(),
            triggered_at_ms: 1_700_000_000_000,
            expires_at_ms: 1_700_001_800_000,
            remaining_seconds: 1800,
            updated_at_ms: 1_700_000_000_000,
        };

        let engine = SignalEngine::default();
        let output = engine.evaluate_universe(&[sol], &bars_by_asset, &HashMap::new(), &[cooldown]);

        let sol_sig = &output.signals[0];
        assert_eq!(sol_sig.target_weight, 0.0);
        assert_eq!(sol_sig.rebalance_action, ACTION_COOLDOWN_BLOCKED);
    }

    #[test]
    fn test_all_rebalance_action_classifications() {
        let min_delta = 0.025;
        assert_eq!(
            classify_rebalance_action(0.0, 0.15, 0.15, false, min_delta),
            ACTION_OPEN_LONG
        );
        assert_eq!(
            classify_rebalance_action(0.0, -0.15, -0.15, false, min_delta),
            ACTION_OPEN_SHORT
        );
        assert_eq!(
            classify_rebalance_action(0.0, 0.01, 0.01, false, min_delta),
            ACTION_HOLD
        );
        assert_eq!(
            classify_rebalance_action(0.10, 0.22, 0.22, false, min_delta),
            ACTION_INCREASE
        );
        assert_eq!(
            classify_rebalance_action(0.22, 0.10, 0.10, false, min_delta),
            ACTION_REDUCE
        );
        assert_eq!(
            classify_rebalance_action(0.18, 0.0, 0.0, false, min_delta),
            ACTION_CLOSE
        );
        assert_eq!(
            classify_rebalance_action(0.18, -0.15, -0.15, false, min_delta),
            ACTION_FLIP
        );
        assert_eq!(
            classify_rebalance_action(0.0, 0.0, 0.15, true, min_delta),
            ACTION_COOLDOWN_BLOCKED
        );
    }

    #[test]
    fn test_bottom_range_asset_is_not_shorted() {
        // Simulate an asset (like FET-USDC) that fell over the lookback window and is now
        // bouncing slightly off the bottom of its range without breaking down below min_low.
        let mut fet_bars = build_trend_bars(10, 0.25, -0.014, 30, 1.0);
        let last_close = fet_bars.last().unwrap().close;
        // Make the final bar stabilize slightly higher off the low so it is not actively crashing
        let prev_close = last_close;
        let bounce_close = prev_close * 1.006;
        let mut last_bar = fet_bars.last().unwrap().clone();
        last_bar.id = 31;
        last_bar.timestamp_ms += 14_400_000;
        last_bar.open = prev_close;
        last_bar.low = prev_close * 0.996;
        last_bar.close = bounce_close;
        last_bar.high = bounce_close * 1.002;
        fet_bars.push(last_bar);

        let fet = sample_asset(10, "FET", bounce_close, 0.25, 0.0001, 5_000_000.0);
        let mut bars_by_asset = HashMap::new();
        bars_by_asset.insert(10, fet_bars);

        let engine = SignalEngine::default();
        let output = engine.evaluate_universe(&[fet], &bars_by_asset, &HashMap::new(), &[]);
        let fet_sig = &output.signals[0];

        assert!(
            fet_sig.s1_mom_score >= 0.0,
            "S1 must block negative short momentum at range bottom without fake sign inversion, got {}",
            fet_sig.s1_mom_score
        );
        assert!(
            fet_sig.w_s1_carry_mom >= 0.0,
            "S1 carry-mom weight must not be negative at bouncing range bottom, got {}",
            fet_sig.w_s1_carry_mom
        );
        assert!(
            fet_sig.w_s3_event_reversion > 0.0,
            "S3 bottom reversion weight should be positive, got {}",
            fet_sig.w_s3_event_reversion
        );
        assert_ne!(
            fet_sig.s2_trend_alignment, -1,
            "S2 should block bearish alignment at range bottom"
        );
        assert!(
            fet_sig.target_weight > 0.0,
            "Bottom-range bouncing asset should receive positive LONG target weight, got {}",
            fet_sig.target_weight
        );
        assert_eq!(
            fet_sig.rebalance_action, ACTION_OPEN_LONG,
            "Range-bottom bouncing asset should receive OPEN_LONG action"
        );
    }

    #[test]
    fn test_breadth_filters_ineligible_and_beta_uses_held_weights() {
        let btc_bars = build_trend_bars(1, 90_000.0, 0.01, 20, 1.0);
        let btc = sample_asset(
            1,
            "BTC",
            btc_bars.last().unwrap().close,
            90_000.0,
            0.0,
            50_000_000.0,
        );

        let mut dead = sample_asset(2, "DEAD", 1.0, 1.0, 0.0, 100.0);
        dead.is_core_eligible = false;
        dead.is_event_eligible = false;
        let dead_bars = build_trend_bars(2, 1.0, -0.02, 20, 1.0);

        let mut bars_by_asset = HashMap::new();
        bars_by_asset.insert(1, btc_bars);
        bars_by_asset.insert(2, dead_bars);

        let engine = SignalEngine::default();
        // Flat current_weights -> market_beta_exposure must be 0.0 (not target_weights beta), and DEAD excluded from breadth
        let flat_out = engine.evaluate_universe(
            &[btc.clone(), dead.clone()],
            &bars_by_asset,
            &HashMap::new(),
            &[],
        );
        assert_eq!(flat_out.breadth.eligible_coin_count, 1);
        assert!((flat_out.breadth.market_breadth_bull - 1.0).abs() < 1e-6);
        assert_eq!(flat_out.breadth.market_beta_exposure, 0.0);

        // With BTC held at +0.25 -> market_beta_exposure = 0.25 * 1.0 = 0.25
        let mut held_weights = HashMap::new();
        held_weights.insert(1, 0.25);
        let held_out = engine.evaluate_universe(&[btc, dead], &bars_by_asset, &held_weights, &[]);
        assert!((held_out.breadth.market_beta_exposure - 0.25).abs() < 1e-4);
    }

    #[test]
    fn test_held_dead_coin_failing_bar_liveness_emits_close_end_to_end() {
        let btc_bars = build_trend_bars(1, 90_000.0, 0.008, 25, 1.5);
        let btc = sample_asset(
            1,
            "BTC",
            btc_bars.last().unwrap().close,
            90_000.0,
            0.00001,
            50_000_000.0,
        );

        // EIGEN rose earlier then completely froze for the trailing 12 bars (0/12 active),
        // while still marked eligible with $8k 24h volume and negative funding carry.
        let mut eigen_bars = build_trend_bars(2, 1.80, 0.012, 12, 1.0);
        let frozen_px = eigen_bars.last().unwrap().close;
        let last_ts = eigen_bars.last().unwrap().timestamp_ms;
        for i in 0..12 {
            eigen_bars.push(OhlcvBar {
                id: (13 + i) as i64,
                asset_id: 2,
                timeframe: "1h".to_string(),
                timestamp_ms: last_ts + ((i + 1) as i64) * 3_600_000,
                open: frozen_px,
                high: frozen_px,
                low: frozen_px,
                close: frozen_px,
                volume: 0.0,
                funding_rate: -0.0006,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        let eigen = sample_asset(2, "EIGEN", frozen_px, 1.80, -0.0006, 8_000.0);

        let mut bars_by_asset = HashMap::new();
        bars_by_asset.insert(1, btc_bars);
        bars_by_asset.insert(2, eigen_bars);

        let mut held = HashMap::new();
        held.insert(2, 0.12);

        let engine = SignalEngine::default();
        let out = engine.evaluate_universe(&[btc, eigen], &bars_by_asset, &held, &[]);
        let eigen_sig = out
            .signals
            .iter()
            .find(|s| s.symbol == "EIGEN-USDC")
            .unwrap();
        assert_eq!(eigen_sig.w_s1_carry_mom, 0.0);
        assert_eq!(eigen_sig.w_s2_trend_breakout, 0.0);
        assert_eq!(eigen_sig.w_s3_event_reversion, 0.0);
        assert_eq!(eigen_sig.event_trigger, None);
        assert_eq!(eigen_sig.target_weight, 0.0);
        assert_eq!(
            eigen_sig.rebalance_action, ACTION_CLOSE,
            "Held dead coin failing bar-liveness must emit ACTION_CLOSE, never trapped in HOLD"
        );
    }

    #[test]
    fn test_r14_h7_40_equal_score_assets_respect_budget_and_preserve_s3() {
        use crate::allocator::ACTION_REGIME_BLOCKED;
        use crate::carry_momentum::evaluate_sleeve_s1;
        use crate::event_reversion::evaluate_sleeve_s3;
        use crate::trend_breakout::evaluate_sleeve_s2;
        let _ = ACTION_REGIME_BLOCKED;

        // 40 equal-score assets with distinct day_volume_usdc: 1..=40
        let mut assets = Vec::with_capacity(41);
        let mut bars_by_asset = HashMap::new();
        for id in 1..=40i64 {
            let mut bars = build_trend_bars(id, 100.0, 0.012, 26, 2.0);
            let close = bars.last().unwrap().close;
            let mut a = sample_asset(
                id,
                &format!("C{id}"),
                close * 1.01,
                100.0,
                -0.00015,
                (id as f64) * 1_000_000.0,
            );
            a.tick_size = 0.01;
            bars.last_mut().unwrap().volume *= 2.0;
            bars_by_asset.insert(id, bars);
            assets.push(a);
        }

        // Per-sleeve budget invariance: S1 (0.45), S2 (0.40) -> strictly 8 non-zero top-volume IDs (33..=40)
        let s1 = evaluate_sleeve_s1(&assets, &bars_by_asset, &[], 0.45);
        let s1_nz: Vec<i64> = s1
            .values()
            .filter(|m| m.w_s1_carry_mom.abs() > 1e-6)
            .map(|m| m.asset_id)
            .collect();
        let s1_sum: f64 = s1.values().map(|m| m.w_s1_carry_mom.abs()).sum();
        assert_eq!(s1_nz.len(), 8);
        assert!((0.45 - 0.001..=0.45 + 1e-6).contains(&s1_sum));
        for id in 33..=40 {
            assert!(s1_nz.contains(&id), "S1 must pick top-8 volume ID {id}");
        }

        let s2 = evaluate_sleeve_s2(&assets, &bars_by_asset, 0.55, 0.40);
        let s2_nz: Vec<i64> = s2
            .values()
            .filter(|m| m.w_s2_trend_breakout.abs() > 1e-6)
            .map(|m| m.asset_id)
            .collect();
        let s2_sum: f64 = s2.values().map(|m| m.w_s2_trend_breakout.abs()).sum();
        assert_eq!(s2_nz.len(), 8);
        assert!((0.40 - 0.001..=0.40 + 1e-6).contains(&s2_sum));
        for id in 33..=40 {
            assert!(s2_nz.contains(&id), "S2 must pick top-8 volume ID {id}");
        }

        // S3 with 40 identical capitulation assets (budget 0.10) -> strictly 8 non-zero IDs (33..=40)
        let mut s3_assets = Vec::with_capacity(40);
        let mut s3_bars_map = HashMap::new();
        for id in 1..=40i64 {
            let mut bars = build_trend_bars(id, 100.0, -0.015, 26, 1.0);
            let prev = bars.last().unwrap().close;
            let flush_px = prev * 0.88;
            let mut b = bars.last().unwrap().clone();
            b.id = 27;
            b.timestamp_ms += 14_400_000;
            b.open = prev;
            b.low = flush_px;
            b.close = flush_px;
            b.high = prev;
            bars.push(b);
            let mut a = sample_asset(
                id,
                &format!("F{id}"),
                flush_px,
                100.0,
                -0.0002,
                (id as f64) * 1_000_000.0,
            );
            a.tick_size = 0.01;
            s3_bars_map.insert(id, bars);
            s3_assets.push(a);
        }
        let s3 = evaluate_sleeve_s3(&s3_assets, &s3_bars_map, 0.10);
        let s3_nz: Vec<i64> = s3
            .values()
            .filter(|m| m.w_s3_event_reversion.abs() > 1e-6)
            .map(|m| m.asset_id)
            .collect();
        let s3_sum: f64 = s3.values().map(|m| m.w_s3_event_reversion.abs()).sum();
        assert_eq!(s3_nz.len(), 8);
        assert!((0.10 - 0.001..=0.10 + 1e-6).contains(&s3_sum));

        // End-to-end SignalEngine with 40 equal S1/S2 assets + 1 S3 capitulation asset:
        // S3 asset MUST retain positive w_s3_event_reversion and NOT be crowded out!
        let mut cap_bars = build_trend_bars(99, 100.0, -0.015, 26, 1.0);
        let c_prev = cap_bars.last().unwrap().close;
        let c_flush = c_prev * 0.88;
        let mut c_last = cap_bars.last().unwrap().clone();
        c_last.id = 27;
        c_last.timestamp_ms += 14_400_000;
        c_last.open = c_prev;
        c_last.low = c_flush;
        c_last.close = c_flush;
        c_last.high = c_prev;
        cap_bars.push(c_last);
        let cap_asset = sample_asset(99, "CAP", c_flush, 100.0, -0.0003, 500_000.0);
        bars_by_asset.insert(99, cap_bars);
        assets.push(cap_asset);

        let engine = SignalEngine::default();
        let out = engine.evaluate_universe(&assets, &bars_by_asset, &HashMap::new(), &[]);
        let cap_sig = out.signals.iter().find(|s| s.asset_id == 99).unwrap();
        assert!(
            cap_sig.w_s3_event_reversion > 0.0,
            "S3 capitulation asset must not be crowded out by 40 S1/S2 assets, got w_s3={}",
            cap_sig.w_s3_event_reversion
        );
        assert!(out.s1_gross_weight <= 0.45 * 1.85 + 1e-3);
        assert!(out.s2_gross_weight <= 0.40 * 1.85 + 1e-3);
    }

    #[test]
    fn test_breadth_regime_gates_shorts_in_bull_and_longs_in_bear_and_fixes_s1_demeaning() {
        // 1. BULL_EXPANSION (4 strong leaders + 1 mild positive laggard + 1 bearish coin -> breadth >= 0.68):
        //    - Lagging positive coin MUST NOT invert sign via S1 cross-sectional demeaning!
        //    - Bearish coin MUST be gated to 0.0 (no counter-regime SHORT in BULL_EXPANSION).
        //    - Held SHORT on bearish coin MUST still emit ACTION_CLOSE when signal exits (never blocked).
        let mut bull_assets = Vec::new();
        let mut bull_bars = HashMap::new();
        for id in 1..=4i64 {
            let b = build_trend_bars(id, 100.0, 0.015, 26, 2.0);
            let close = b.last().unwrap().close;
            bull_assets.push(sample_asset(
                id,
                &format!("L{id}"),
                close * 1.01,
                100.0,
                -0.00025,
                20_000_000.0,
            ));
            bull_bars.insert(id, b);
        }
        // Mildly positive laggard (id=5) with small positive drift + baseline carry
        let lag_bars = build_trend_bars(5, 100.0, 0.001, 26, 1.0);
        let lag_close = lag_bars.last().unwrap().close;
        bull_assets.push(sample_asset(
            5,
            "LAG",
            lag_close * 1.003,
            100.0,
            -0.00001,
            10_000_000.0,
        ));
        bull_bars.insert(5, lag_bars);

        // Bearish coin (id=6): breadth = 5 / 6 = 0.8333 >= 0.68 -> BULL_EXPANSION, block_new_shorts = true
        // First 12 bars up, then 14 bars down so EMA8 < EMA21 < EMA55 while sitting mid-range (range_pos ~ 0.4)
        // without triggering contrarian downward-flush LONG.
        let mut bear_bars = build_trend_bars(6, 100.0, 0.004, 10, 1.0);
        let mut b_px = bear_bars.last().unwrap().close;
        let mut b_ts = bear_bars.last().unwrap().timestamp_ms;
        for i in 10..26 {
            b_ts += 14_400_000;
            let open = b_px;
            b_px *= 0.985;
            bear_bars.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 6,
                timeframe: "4h".to_string(),
                timestamp_ms: b_ts,
                open,
                high: open * 1.02,
                low: b_px * 0.98,
                close: b_px,
                volume: if i == 25 { 20_000.0 } else { 10_000.0 },
                funding_rate: 0.00025,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        // Keep a prior swing low far below so range_pos stays above 0.25
        bear_bars[0].low = 60.0;
        let bear_close = bear_bars.last().unwrap().close;
        bull_assets.push(sample_asset(
            6,
            "BEAR",
            bear_close,
            100.0,
            0.00025,
            15_000_000.0,
        ));
        bull_bars.insert(6, bear_bars);

        // Overextended blow-off coin (id=8) with crowded positive funding -> S3 would emit contrarian SHORT,
        // which BULL_EXPANSION must suppress to 0.0 (breadth = 6/7 >= 0.68)
        let mut blow_bars = build_trend_bars(8, 100.0, 0.005, 25, 1.0);
        let bl_prev = blow_bars.last().unwrap().close;
        let bl_spike = bl_prev * 1.12;
        let mut bl_last = blow_bars.last().unwrap().clone();
        bl_last.id = 26;
        bl_last.timestamp_ms += 14_400_000;
        bl_last.open = bl_prev;
        bl_last.high = bl_spike;
        bl_last.close = bl_spike;
        bl_last.low = bl_prev;
        blow_bars.push(bl_last);
        bull_assets.push(sample_asset(
            8,
            "BLOW",
            bl_spike,
            100.0,
            0.0020,
            15_000_000.0,
        ));
        bull_bars.insert(8, blow_bars);

        let engine = SignalEngine::default();
        let bull_out = engine.evaluate_universe(&bull_assets, &bull_bars, &HashMap::new(), &[]);
        assert_eq!(bull_out.breadth.market_regime_label, "BULL_EXPANSION");

        let lag_sig = bull_out.signals.iter().find(|s| s.asset_id == 5).unwrap();
        assert!(
            lag_sig.w_s1_carry_mom >= 0.0 && lag_sig.target_weight >= 0.0,
            "S1 demeaning must preserve positive sign on lagging bull coin, got w_s1={}",
            lag_sig.w_s1_carry_mom
        );

        let bear_sig = bull_out.signals.iter().find(|s| s.asset_id == 6).unwrap();
        assert_eq!(bear_sig.w_s1_carry_mom, 0.0);
        assert_eq!(bear_sig.w_s2_trend_breakout, 0.0);
        assert_eq!(bear_sig.w_s3_event_reversion, 0.0);
        assert_eq!(bear_sig.target_weight, 0.0);

        let blow_sig = bull_out.signals.iter().find(|s| s.asset_id == 8).unwrap();
        assert!(blow_sig.w_s3_event_reversion >= 0.0);
        assert!(blow_sig.target_weight >= 0.0);

        // Held SHORT on neutral/exiting coin in BULL_EXPANSION MUST still emit ACTION_CLOSE
        let mut flat_coin = sample_asset(7, "EXITSHORT", 100.0, 100.0, 0.0, 15_000_000.0);
        flat_coin.is_event_eligible = false;
        let flat_bars = build_trend_bars(7, 100.0, 0.0, 26, 1.0);
        bull_assets.push(flat_coin);
        bull_bars.insert(7, flat_bars);
        let mut held = HashMap::new();
        held.insert(7, -0.10);
        let close_out = engine.evaluate_universe(&bull_assets, &bull_bars, &held, &[]);
        let close_sig = close_out.signals.iter().find(|s| s.asset_id == 7).unwrap();
        assert_eq!(close_sig.rebalance_action, ACTION_CLOSE);
        assert_eq!(close_sig.target_weight, 0.0);

        // 2. BEAR_CONTRACTION (4 bearish coins + 1 bullish coin -> breadth = 1/5 = 0.20 <= 0.32):
        //    - Bullish coin MUST be gated to 0.0 (no counter-regime LONG).
        let mut bear_assets = Vec::new();
        let mut bear_bars_map = HashMap::new();
        for id in 10..=13i64 {
            let b = build_trend_bars(id, 100.0, -0.012, 26, 2.0);
            let close = b.last().unwrap().close;
            bear_assets.push(sample_asset(
                id,
                &format!("B{id}"),
                close * 0.99,
                100.0,
                0.0002,
                20_000_000.0,
            ));
            bear_bars_map.insert(id, b);
        }
        let loner_bars = build_trend_bars(14, 100.0, 0.008, 26, 2.0);
        let loner_close = loner_bars.last().unwrap().close;
        bear_assets.push(sample_asset(
            14,
            "LONER",
            loner_close * 1.01,
            100.0,
            -0.0003,
            15_000_000.0,
        ));
        bear_bars_map.insert(14, loner_bars);

        // Downward flush dip-buy coin (id=15) in BEAR_CONTRACTION (breadth = 1/6 = 0.1667 <= 0.32):
        // S3 would emit a contrarian LONG, which BEAR_CONTRACTION must block to 0.0!
        let mut knife_bars = build_trend_bars(15, 100.0, -0.015, 25, 1.0);
        let k_prev = knife_bars.last().unwrap().close;
        let k_flush = k_prev * 0.88;
        let mut k_last = knife_bars.last().unwrap().clone();
        k_last.id = 26;
        k_last.timestamp_ms += 14_400_000;
        k_last.open = k_prev;
        k_last.low = k_flush;
        k_last.close = k_flush;
        k_last.high = k_prev;
        knife_bars.push(k_last);
        bear_assets.push(sample_asset(
            15,
            "KNIFE",
            k_flush,
            100.0,
            -0.0004,
            15_000_000.0,
        ));
        bear_bars_map.insert(15, knife_bars);

        let bear_out = engine.evaluate_universe(&bear_assets, &bear_bars_map, &HashMap::new(), &[]);
        assert_eq!(bear_out.breadth.market_regime_label, "BEAR_CONTRACTION");
        let loner_sig = bear_out.signals.iter().find(|s| s.asset_id == 14).unwrap();
        assert_eq!(loner_sig.w_s1_carry_mom, 0.0);
        assert_eq!(loner_sig.w_s2_trend_breakout, 0.0);
        assert!(loner_sig.target_weight <= 0.0);
        let knife_sig = bear_out.signals.iter().find(|s| s.asset_id == 15).unwrap();
        assert_eq!(knife_sig.w_s1_carry_mom, 0.0);
        assert_eq!(knife_sig.w_s2_trend_breakout, 0.0);
        assert_eq!(knife_sig.w_s3_event_reversion, 0.0);
        assert_eq!(knife_sig.target_weight, 0.0);
    }

    #[test]
    fn test_cycle_feature_cache_and_bar_close_cache_bit_exact_and_slice_parity() {
        let btc_bars = build_trend_bars(1, 90_000.0, 0.006, 25, 1.2);
        let sol_bars = build_trend_bars(2, 160.0, 0.015, 25, 2.4);
        let eth_bars = build_trend_bars(3, 3_200.0, -0.012, 25, 2.1);

        let btc = sample_asset(
            1,
            "BTC",
            btc_bars.last().unwrap().close,
            90_000.0,
            0.00001,
            50_000_000.0,
        );
        let sol = sample_asset(
            2,
            "SOL",
            sol_bars.last().unwrap().close * 1.02,
            160.0,
            -0.00015,
            25_000_000.0,
        );
        let eth = sample_asset(
            3,
            "ETH",
            eth_bars.last().unwrap().close * 0.98,
            3_200.0,
            0.00035,
            30_000_000.0,
        );
        let assets = vec![btc, sol, eth];

        let mut vec_map: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        vec_map.insert(1, btc_bars);
        vec_map.insert(2, sol_bars);
        vec_map.insert(3, eth_bars);

        let slice_map: HashMap<i64, &[OhlcvBar]> =
            vec_map.iter().map(|(&id, v)| (id, v.as_slice())).collect();

        let engine = SignalEngine::default();
        let first = engine.evaluate_universe(&assets, &vec_map, &HashMap::new(), &[]);
        // Second call hits BarCloseCache on unchanged bars -> bit-exact parity
        let second = engine.evaluate_universe(&assets, &slice_map, &HashMap::new(), &[]);

        assert_eq!(first.signals.len(), second.signals.len());
        for (a, b) in first.signals.iter().zip(second.signals.iter()) {
            assert_eq!(a.asset_id, b.asset_id);
            assert_eq!(a.w_s1_carry_mom, b.w_s1_carry_mom);
            assert_eq!(a.w_s2_trend_breakout, b.w_s2_trend_breakout);
            assert_eq!(a.w_s3_event_reversion, b.w_s3_event_reversion);
            assert_eq!(a.target_weight, b.target_weight);
            assert_eq!(a.rebalance_action, b.rebalance_action);
        }
        assert_eq!(
            first.breadth.market_regime_label,
            second.breadth.market_regime_label
        );
    }

    #[test]
    fn test_p1_1_s1_s2_top_k_scales_with_max_open_positions_and_s3_strict_default() {
        use aegis_core::ConfigMap;

        let mut assets = Vec::with_capacity(15);
        let mut bars_by_asset = HashMap::new();
        for id in 1..=15i64 {
            let mut bars = build_trend_bars(id, 100.0, 0.012, 26, 2.0);
            let close = bars.last().unwrap().close;
            let a = sample_asset(
                id,
                &format!("M{id}"),
                close * 1.01,
                100.0,
                -0.00015,
                (id as f64) * 1_000_000.0,
            );
            bars.last_mut().unwrap().volume *= 2.0;
            bars_by_asset.insert(id, bars);
            assets.push(a);
        }

        let mut cm = ConfigMap::new();
        cm.insert("max_open_positions", "10");
        let engine_10 = SignalEngine::from_config_map(&cm);
        assert!(engine_10.config.s3_strict_admission_enabled);
        assert!(engine_10.config.wall_clock_normalize_indicators);

        let out_10 = engine_10.evaluate_universe(&assets, &bars_by_asset, &HashMap::new(), &[]);
        let s1_nz = out_10
            .signals
            .iter()
            .filter(|s| s.w_s1_carry_mom.abs() > 1e-6)
            .count();
        let s2_nz = out_10
            .signals
            .iter()
            .filter(|s| s.w_s2_trend_breakout.abs() > 1e-6)
            .count();
        assert_eq!(s1_nz, 10, "S1 top_k must scale to max_open_positions=10");
        assert_eq!(s2_nz, 10, "S2 top_k must scale to max_open_positions=10");

        let engine_6 = SignalEngine::default();
        let out_6 = engine_6.evaluate_universe(&assets, &bars_by_asset, &HashMap::new(), &[]);
        let s1_6 = out_6
            .signals
            .iter()
            .filter(|s| s.w_s1_carry_mom.abs() > 1e-6)
            .count();
        let s2_6 = out_6
            .signals
            .iter()
            .filter(|s| s.w_s2_trend_breakout.abs() > 1e-6)
            .count();
        assert_eq!(s1_6, 8);
        assert_eq!(s2_6, 8);
    }

    #[test]
    fn test_p1_2_end_to_end_1h_vs_4h_invariance_and_bar_cache_toggle() {
        let base_ts = 1_700_000_000_000i64;
        let mut bars_4h = Vec::with_capacity(60);
        let mut p4 = 100.0;
        for i in 0..60 {
            let open = p4;
            p4 *= 1.006;
            bars_4h.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 1,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + (i as i64) * 14_400_000,
                open,
                high: p4 * 1.003,
                low: open * 0.997,
                close: p4,
                volume: 50_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        let mut bars_1h = Vec::with_capacity(240);
        let mut p1 = 100.0;
        let r_1h = 1.006_f64.powf(0.25);
        for i in 0..240 {
            let open = p1;
            p1 *= r_1h;
            bars_1h.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 1,
                timeframe: "1h".to_string(),
                timestamp_ms: base_ts + (i as i64) * 3_600_000,
                open,
                high: p1 * 1.0015,
                low: open * 0.9985,
                close: p1,
                volume: 12_500.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }

        let a4 = sample_asset(
            1,
            "SOL",
            bars_4h.last().unwrap().close,
            100.0,
            0.0,
            20_000_000.0,
        );
        let a1 = sample_asset(
            1,
            "SOL",
            bars_1h.last().unwrap().close,
            100.0,
            0.0,
            20_000_000.0,
        );
        let mut m4 = HashMap::new();
        m4.insert(1, bars_4h);
        let mut m1 = HashMap::new();
        m1.insert(1, bars_1h);

        let eng_norm = SignalEngine::default();
        let out_4h = eng_norm.evaluate_universe(&[a4], &m4, &HashMap::new(), &[]);
        let out_1h =
            eng_norm.evaluate_universe(std::slice::from_ref(&a1), &m1, &HashMap::new(), &[]);
        assert_eq!(out_4h.signals[0].s2_trend_alignment, 1);
        assert_eq!(out_1h.signals[0].s2_trend_alignment, 1);
        assert!(
            (out_4h.signals[0].s1_mom_score - out_1h.signals[0].s1_mom_score).abs() < 0.03,
            "1h ({}) vs 4h ({}) S1 momentum parity",
            out_1h.signals[0].s1_mom_score,
            out_4h.signals[0].s1_mom_score
        );

        // Toggle wall_clock_normalize_indicators on a shared BarCloseCache must invalidate and recompute
        let mut shared_cache = BarCloseCache::new();
        let norm_on = eng_norm.evaluate_universe_with_cache(
            std::slice::from_ref(&a1),
            &m1,
            &HashMap::new(),
            &[],
            &mut shared_cache,
        );
        let mut eng_off = SignalEngine::default();
        eng_off.config.wall_clock_normalize_indicators = false;
        let norm_off = eng_off.evaluate_universe_with_cache(
            &[a1],
            &m1,
            &HashMap::new(),
            &[],
            &mut shared_cache,
        );
        assert!(
            (norm_on.signals[0].s1_mom_score - norm_off.signals[0].s1_mom_score).abs() > 0.05,
            "BarCloseCache must respect wall_clock_normalize_indicators toggle in cache key"
        );
    }

    #[test]
    fn test_n2_signal_exit_confirm_bars_and_mandatory_r13_s1_bypasses() {
        let base_ts = 1_700_000_000_000i64;
        let step = 3_600_000i64;
        let mut bar_cache = BarCloseCache::new();
        let mut cfg = AllocatorConfig {
            signal_exit_confirm_bars: 2,
            ..AllocatorConfig::default()
        };
        let engine = SignalEngine::new(cfg.clone());

        // Neutral flat bars (zero sleeves -> non-emergency ACTION_CLOSE candidate)
        let mut neutral_bars: Vec<OhlcvBar> = (0..20)
            .map(|i| OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 1,
                timeframe: "1h".to_string(),
                timestamp_ms: base_ts + (i as i64) * step,
                open: 100.0,
                high: 100.4,
                low: 99.6,
                close: 100.0,
                volume: 50_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            })
            .collect();
        let asset = sample_asset(1, "SOL", 100.0, 100.0, 0.0000125, 20_000_000.0);
        let mut held = HashMap::new();
        held.insert(
            1,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: 0.0,
                ..Default::default()
            },
        );
        let mut map = HashMap::new();
        map.insert(1, neutral_bars.clone());

        // 1. Bar 1 (t1): first exit signal -> held at cur_w (count = 1 < 2)
        let out1 = engine.evaluate_universe_with_cache(
            std::slice::from_ref(&asset),
            &map,
            &held,
            &[],
            &mut bar_cache,
        );
        assert_eq!(out1.signals[0].rebalance_action, ACTION_HOLD);
        assert!((out1.signals[0].target_weight - 0.12).abs() < 1e-6);
        assert_eq!(bar_cache.exit_confirm_state(1).unwrap().count, 1);

        // 2. Repeated 3s tick on SAME bar (same timestamp_ms, forming bar volume updated) -> STILL count=1 -> HOLD
        neutral_bars.last_mut().unwrap().volume = 50_100.0;
        map.insert(1, neutral_bars.clone());
        let out_same_bar = engine.evaluate_universe_with_cache(
            std::slice::from_ref(&asset),
            &map,
            &held,
            &[],
            &mut bar_cache,
        );
        assert_eq!(out_same_bar.signals[0].rebalance_action, ACTION_HOLD);
        assert_eq!(bar_cache.exit_confirm_state(1).unwrap().count, 1);

        // 3. New bar (t2 > t1) still neutral -> count increments to 2 -> ACTION_CLOSE!
        neutral_bars.push(OhlcvBar {
            id: 21,
            asset_id: 1,
            timeframe: "1h".to_string(),
            timestamp_ms: base_ts + 20 * step,
            open: 100.0,
            high: 100.4,
            low: 99.6,
            close: 100.0,
            volume: 50_000.0,
            funding_rate: 0.0,
            created_at_ms: 0,
            updated_at_ms: 0,
        });
        map.insert(1, neutral_bars.clone());
        let out2 = engine.evaluate_universe_with_cache(
            std::slice::from_ref(&asset),
            &map,
            &held,
            &[],
            &mut bar_cache,
        );
        assert_eq!(out2.signals[0].rebalance_action, ACTION_CLOSE);
        assert_eq!(out2.signals[0].target_weight, 0.0);

        // 4. Signal re-alignment clears state, then new exit restarts at count=1
        let mut bull_bars = build_trend_bars(1, 100.0, 0.015, 25, 2.0);
        let bull_asset = sample_asset(
            1,
            "SOL",
            bull_bars.last().unwrap().close * 1.01,
            100.0,
            -0.0002,
            20_000_000.0,
        );
        let mut bull_map = HashMap::new();
        bull_map.insert(1, bull_bars.clone());
        let _realigned = engine.evaluate_universe_with_cache(
            &[bull_asset],
            &bull_map,
            &held,
            &[],
            &mut bar_cache,
        );
        assert_eq!(bar_cache.exit_confirm_state(1), None);
        let mut fresh_neutral = neutral_bars.clone();
        fresh_neutral.last_mut().unwrap().timestamp_ms = base_ts + 40 * step;
        map.insert(1, fresh_neutral);
        let restarted = engine.evaluate_universe_with_cache(
            std::slice::from_ref(&asset),
            &map,
            &held,
            &[],
            &mut bar_cache,
        );
        assert_eq!(restarted.signals[0].rebalance_action, ACTION_HOLD);
        assert_eq!(bar_cache.exit_confirm_state(1).unwrap().count, 1);

        // 5. Mandatory R13-S1 immediate bypass regression tests (signal_exit_confirm_bars = 3):
        //    Each must fire ACTION_CLOSE immediately on bar 1!
        cfg.signal_exit_confirm_bars = 3;
        let strict_engine = SignalEngine::new(cfg.clone());

        // 5a. !hysteresis_eligible (0/12 active dead book)
        let mut cache_5a = BarCloseCache::new();
        let dead_bars: Vec<OhlcvBar> = (0..16)
            .map(|i| OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 2,
                timeframe: "1h".to_string(),
                timestamp_ms: base_ts + (i as i64) * step,
                open: 10.0,
                high: 10.0,
                low: 10.0,
                close: 10.0,
                volume: 0.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            })
            .collect();
        let dead_asset = sample_asset(2, "DEAD", 10.0, 10.0, 0.0, 10_000.0);
        let mut dead_map = HashMap::new();
        dead_map.insert(2, dead_bars);
        let mut dead_held = HashMap::new();
        dead_held.insert(
            2,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: 0.01,
                ..Default::default()
            },
        );
        let r5a = strict_engine.evaluate_universe_with_cache(
            &[dead_asset],
            &dead_map,
            &dead_held,
            &[],
            &mut cache_5a,
        );
        assert_eq!(
            r5a.signals[0].rebalance_action, ACTION_CLOSE,
            "R13-S1 !hysteresis_eligible must bypass exit_confirm_bars immediately on bar 1"
        );

        // 5b. counter_regime_held (BEAR_CONTRACTION blocking longs while holding LONG)
        let mut cache_5b = BarCloseCache::new();
        let mut bear_assets = Vec::new();
        let mut bear_map = HashMap::new();
        for id in 10..=13i64 {
            let b = build_trend_bars(id, 100.0, -0.012, 26, 2.0);
            let close = b.last().unwrap().close;
            bear_assets.push(sample_asset(
                id,
                &format!("B{id}"),
                close * 0.99,
                100.0,
                0.0002,
                20_000_000.0,
            ));
            bear_map.insert(id, b);
        }
        // Asset 14 held LONG in BEAR_CONTRACTION with neutral bars & neutral funding z-score
        // (would otherwise be held by N2 confirm_bars=3 without R13-S1 counter_regime_held bypass)
        let b14 = build_trend_bars(14, 100.0, 0.0, 26, 1.0);
        let c14 = b14.last().unwrap().close;
        bear_assets.push(sample_asset(
            14,
            "HELDLONG",
            c14,
            100.0,
            0.0002,
            20_000_000.0,
        ));
        bear_map.insert(14, b14);
        let mut held_5b = HashMap::new();
        held_5b.insert(
            14,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: 0.0,
                ..Default::default()
            },
        );
        let r5b = strict_engine.evaluate_universe_with_cache(
            &bear_assets,
            &bear_map,
            &held_5b,
            &[],
            &mut cache_5b,
        );
        assert_eq!(r5b.breadth.market_regime_label, "BEAR_CONTRACTION");
        let sig14 = r5b.signals.iter().find(|s| s.asset_id == 14).unwrap();
        assert_eq!(
            sig14.rebalance_action, ACTION_CLOSE,
            "R13-S1 counter_regime_held must bypass exit_confirm_bars immediately on bar 1"
        );

        // 5c. is_downward_flush (s3_flush_atr_mult <= -3.5) on held SHORT
        let mut cache_5c = BarCloseCache::new();
        let mut crash_bars = build_trend_bars(20, 100.0, -0.004, 25, 1.0);
        let c_prev = crash_bars.last().unwrap().close;
        let c_flush = c_prev * 0.85;
        let mut c_last = crash_bars.last().unwrap().clone();
        c_last.id = 26;
        c_last.timestamp_ms += 14_400_000;
        c_last.open = c_prev;
        c_last.low = c_flush;
        c_last.close = c_flush;
        c_last.high = c_prev;
        crash_bars.push(c_last);
        let crash_asset = sample_asset(20, "CRASH", c_flush, 100.0, 0.0, 20_000_000.0);
        let mut crash_map = HashMap::new();
        crash_map.insert(20, crash_bars);
        let mut held_5c = HashMap::new();
        held_5c.insert(
            20,
            HeldPositionContext {
                current_weight: -0.12,
                unrealized_pnl_pct: 0.02,
                ..Default::default()
            },
        );
        let r5c = strict_engine.evaluate_universe_with_cache(
            &[crash_asset],
            &crash_map,
            &held_5c,
            &[],
            &mut cache_5c,
        );
        assert!(r5c.signals[0].s3_flush_atr_mult <= -3.5);
        assert!(
            matches!(
                r5c.signals[0].rebalance_action.as_str(),
                ACTION_CLOSE | ACTION_FLIP
            ),
            "R13-S1 downward flush <= -3.5 ATR on held SHORT must never hold on bar 1, got {}",
            r5c.signals[0].rebalance_action
        );

        // 5d. is_loser && invalidated: underwater loser with mild bearish momentum (RSI > 36, s2 == 0, w_s1 == 0)
        //     must immediately emit ACTION_CLOSE on bar 1 (never held by exit_confirm_bars = 3)
        let mut cache_5d = BarCloseCache::new();
        let mut loser_bars = Vec::with_capacity(26);
        let closes_5d: [f64; 26] = [
            100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0,
            100.0, 100.0, 100.0, 100.0, 102.0, 102.0, 102.0, 102.0, 102.0, 102.0, 100.2, 100.0,
            99.8, 99.6,
        ];
        for (i, &c) in closes_5d.iter().enumerate() {
            let open = if i == 0 { 100.0 } else { closes_5d[i - 1] };
            let high = if i == 0 { 108.0 } else { open.max(c) * 1.004 };
            let low = if i == 0 { 85.0 } else { open.min(c) * 0.996 };
            loser_bars.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 21,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + (i as i64) * 14_400_000,
                open,
                high,
                low,
                close: c,
                volume: 50_000.0,
                funding_rate: -0.00004,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        let loser_close = *closes_5d.last().unwrap();
        let loser_asset = sample_asset(21, "LOSER", loser_close, 100.0, -0.00004, 20_000_000.0);
        let mut loser_map = HashMap::new();
        loser_map.insert(21, loser_bars);
        let mut held_5d = HashMap::new();
        held_5d.insert(
            21,
            HeldPositionContext {
                current_weight: 0.12,
                unrealized_pnl_pct: -0.006, // <= -0.003 loser!
                ..Default::default()
            },
        );
        let r5d = strict_engine.evaluate_universe_with_cache(
            &[loser_asset],
            &loser_map,
            &held_5d,
            &[],
            &mut cache_5d,
        );
        assert!(
            r5d.signals[0].s1_mom_score < 0.0,
            "s1_mom={}",
            r5d.signals[0].s1_mom_score
        );
        assert_eq!(
            r5d.signals[0].rebalance_action, ACTION_CLOSE,
            "R13-S1 is_loser && invalidated must bypass exit_confirm_bars immediately on bar 1, got {}",
            r5d.signals[0].rebalance_action
        );
        let _ = &mut bull_bars;
    }

    fn build_1h_chop_bars(asset_id: i64, last_close: f64) -> Vec<OhlcvBar> {
        let base_ts = 1_700_000_000_000i64;
        let mut bars: Vec<OhlcvBar> = Vec::with_capacity(26);
        for i in 0..26usize {
            let c = if i == 25 {
                last_close
            } else if i % 2 == 0 {
                99.0
            } else {
                101.0
            };
            let prev = if i == 0 { 100.0 } else { bars[i - 1].close };
            bars.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id,
                timeframe: "1h".to_string(),
                timestamp_ms: base_ts + (i as i64) * 3_600_000,
                open: prev,
                high: prev.max(c) * 1.008,
                low: prev.min(c) * 0.992,
                close: c,
                volume: 100_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        bars
    }

    #[test]
    fn test_engine_rotational_chop_pairs_hysteresis_and_capitulation_override() {
        use aegis_core::ConfigMap;

        // 1. ConfigMap propagation into AllocatorConfig + RegimeGateConfig
        let mut cm = ConfigMap::new();
        cm.insert("execution_mode", "TESTNET");
        cm.insert("chop_er_enter_threshold", "0.35");
        cm.insert("chop_er_exit_threshold", "0.45");
        cm.insert("chop_max_pairs", "2");
        let engine = SignalEngine::from_config_map(&cm);
        let gate_cfg = engine.config.regime_gate_config();
        assert!(gate_cfg.enable_chop_carry_rv);
        assert!((gate_cfg.chop_er_enter_threshold - 0.35).abs() < 1e-12);
        assert!((gate_cfg.chop_er_exit_threshold - 0.45).abs() < 1e-12);

        // 2. End-to-end RotationalChop on 4 Tier-1 choppy 1h assets (2 pairs = 4 legs)
        let a1 = sample_asset(1, "L1", 95.5, 100.0, -0.00025, 25_000_000.0);
        let a2 = sample_asset(2, "L2", 96.5, 100.0, -0.00020, 25_000_000.0);
        let a3 = sample_asset(3, "S1", 104.5, 100.0, 0.00025, 25_000_000.0);
        let a4 = sample_asset(4, "S2", 103.5, 100.0, 0.00020, 25_000_000.0);
        let assets = vec![a1, a2, a3, a4];
        let mut bars = HashMap::new();
        bars.insert(1, build_1h_chop_bars(1, 95.5));
        bars.insert(2, build_1h_chop_bars(2, 96.5));
        bars.insert(3, build_1h_chop_bars(3, 104.5));
        bars.insert(4, build_1h_chop_bars(4, 103.5));

        let mut cache = BarCloseCache::new();
        let out =
            engine.evaluate_universe_with_cache(&assets, &bars, &HashMap::new(), &[], &mut cache);
        assert_eq!(out.breadth.market_regime_label, "ROTATIONAL_CHOP");
        assert!(cache.in_rotational_chop);
        assert_eq!(out.s1_gross_weight, 0.0);
        assert_eq!(out.s2_gross_weight, 0.0);
        assert!((out.s3_gross_weight - 0.60).abs() < 1e-3);
        assert!((out.total_net_weight - 0.0).abs() < 1e-4);

        for sig in &out.signals {
            assert_eq!(sig.w_s1_carry_mom, 0.0);
            assert_eq!(sig.w_s2_trend_breakout, 0.0);
            assert_eq!(
                sig.event_trigger.as_deref(),
                Some(crate::chop_carry_rv::TRIGGER_CHOP_CARRY_RV_PAIR)
            );
            assert!(
                sig.s3_flush_atr_mult.abs() > 0.1,
                "s3_flush_atr_mult must be preserved"
            );
        }
        assert!(
            out.signals
                .iter()
                .find(|s| s.asset_id == 1)
                .unwrap()
                .target_weight
                > 0.14
        );
        assert!(
            out.signals
                .iter()
                .find(|s| s.asset_id == 3)
                .unwrap()
                .target_weight
                < -0.14
        );

        // 3. Hysteresis: trend 2 coins so univ_er_12h rises to ~0.40 (between 0.35 enter & 0.45 exit):
        //    cache.in_rotational_chop == true keeps ROTATIONAL_CHOP active!
        let mut trend_1h = Vec::with_capacity(26);
        let base_ts = 1_700_000_000_000i64;
        for i in 0..26usize {
            let c = 100.0 + (i as f64) * 0.4;
            trend_1h.push(OhlcvBar {
                id: (i + 1) as i64,
                asset_id: 2,
                timeframe: "1h".to_string(),
                timestamp_ms: base_ts + (i as i64) * 3_600_000,
                open: c - 0.4,
                high: c + 0.2,
                low: c - 0.6,
                close: c,
                volume: 100_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
        }
        // Replace 2 of 4 coins with trending ER=1.0 -> univ_er_12h ~ 0.50 (> 0.45 exit) -> exits chop!
        let mut bars_exit = bars.clone();
        bars_exit.insert(2, trend_1h.clone());
        let mut t4 = trend_1h.clone();
        for b in &mut t4 {
            b.asset_id = 4;
        }
        bars_exit.insert(4, t4);
        let mut assets_exit = assets.clone();
        assets_exit[1].mark_price = trend_1h.last().unwrap().close;
        assets_exit[3].mark_price = trend_1h.last().unwrap().close;
        let out_exit = engine.evaluate_universe_with_cache(
            &assets_exit,
            &bars_exit,
            &HashMap::new(),
            &[],
            &mut cache,
        );
        assert_ne!(out_exit.breadth.market_regime_label, "ROTATIONAL_CHOP");
        assert!(!cache.in_rotational_chop);

        // 4. CapitulationShock override: when >= 2 coins capitulation-flush and breadth < 0.30,
        //    CapitulationShock overrides RotationalChop even when univ_er_12h <= 0.34!
        let mut crash_bars = HashMap::new();
        let mut crash_assets = Vec::new();
        for id in 1..=4i64 {
            // Wide choppy 4h oscillation followed by a sharp drop on the final bar so ER12 <= 0.34,
            // s3_flush_atr_mult <= -2.0, and breadth < 0.30 simultaneously.
            let mut b: Vec<OhlcvBar> = Vec::with_capacity(26);
            for i in 0..25usize {
                let c = if i % 2 == 0 { 104.0 } else { 96.0 };
                let prev = if i == 0 { 100.0 } else { b[i - 1].close };
                b.push(OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: base_ts + (i as i64) * 14_400_000,
                    open: prev,
                    high: prev.max(c),
                    low: prev.min(c),
                    close: c,
                    volume: 100_000.0,
                    funding_rate: 0.0,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                });
            }
            let prev = b.last().unwrap().close;
            let flush = 72.0;
            b.push(OhlcvBar {
                id: 26,
                asset_id: id,
                timeframe: "4h".to_string(),
                timestamp_ms: base_ts + 25 * 14_400_000,
                open: prev,
                high: prev,
                low: flush,
                close: flush,
                volume: 300_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
            crash_assets.push(sample_asset(
                id,
                &format!("C{id}"),
                flush,
                100.0,
                0.0,
                25_000_000.0,
            ));
            crash_bars.insert(id, b);
        }
        let mut crash_cache = BarCloseCache::new();
        let crash_fc = CycleFeatureCache::build(&crash_assets, &crash_bars, &mut crash_cache);
        assert!(
            crash_fc.univ_er_12h.unwrap() <= 0.35,
            "Fixture must have univ_er_12h <= 0.35, got {:?}",
            crash_fc.univ_er_12h
        );
        let crash_out = engine.evaluate_universe_with_cache(
            &crash_assets,
            &crash_bars,
            &HashMap::new(),
            &[],
            &mut crash_cache,
        );
        assert_eq!(crash_out.breadth.market_regime_label, "CAPITULATION_SHOCK");
        assert!(!crash_cache.in_rotational_chop);
    }

    #[test]
    fn test_short_bottom_guard_modes_across_regimes_and_veto_observability() {
        use crate::allocator::{
            ShortBottomGuardMode, ACTION_OVEREXTENDED_BLOCKED, ACTION_RANGE_BOTTOM_BLOCKED,
        };
        use crate::trend_breakout::compute_rsi_and_range_position;

        // Build a 4h bear-flag bar series:
        // 1. Initial downtrend from 130 -> 101 so EMA8 < EMA21 < EMA55 and S1 momentum < 0.
        // 2. Sideways bear-flag consolidation around 101..104 so RSI-14 >= 36.0 while range_pos < 0.22.
        // 3. Final red bar closing at 101.6 (above min_low * 0.995, not bouncing, no S3 flush).
        let base_ts = 1_700_000_000_000i64;
        let build_bear_flag_bars = |asset_id: i64| -> Vec<OhlcvBar> {
            let mut closes = Vec::with_capacity(42);
            let mut px = 130.0;
            for _ in 0..24 {
                px *= 0.9895; // 130 -> ~100.9
                closes.push(px);
            }
            // Bear-flag consolidation: mild up/down swings keeping RSI >= 36 & range_pos < 0.22
            let flag_tail = [
                101.4, 102.2, 101.5, 102.4, 101.7, 102.6, 101.8, 102.7, 102.0, 102.8, 102.1, 102.9,
                102.2, 103.0, 102.4, 102.8, 102.5, 101.6,
            ];
            closes.extend_from_slice(&flag_tail);
            closes
                .iter()
                .enumerate()
                .map(|(i, &c)| {
                    let open = if i == 0 { c * 1.004 } else { closes[i - 1] };
                    OhlcvBar {
                        id: (i + 1) as i64,
                        asset_id,
                        timeframe: "4h".to_string(),
                        timestamp_ms: base_ts + (i as i64) * 14_400_000,
                        open,
                        high: open.max(c) * 1.004,
                        low: open.min(c) * 0.996,
                        close: c,
                        volume: 25_000.0,
                        funding_rate: 0.0,
                        created_at_ms: 0,
                        updated_at_ms: 0,
                    }
                })
                .collect()
        };

        let flag_bars = build_bear_flag_bars(1);
        let flag_px = flag_bars.last().unwrap().close;
        let (rsi, rpos, bouncing) = compute_rsi_and_range_position(&flag_bars, flag_px);
        assert!(
            rsi >= 36.0 && rpos < 0.22 && !bouncing,
            "Bear-flag fixture must satisfy rsi>=36 ({rsi:.2}), range_pos<0.22 ({rpos:.3}), !bouncing ({bouncing})"
        );

        let a1 = sample_asset(1, "BTC", flag_px, 105.0, 0.0, 40_000_000.0);

        // 1. BearContraction universe (all 4 coins down -> breadth 0.0 <= 0.32, chop disabled)
        let mut bear_assets = vec![a1.clone()];
        let mut bear_bars = HashMap::new();
        bear_bars.insert(1, flag_bars.clone());
        for id in 2..=4i64 {
            let b = build_trend_bars(id, 130.0, -0.008, 42, 1.0);
            let px = b.last().unwrap().close;
            bear_assets.push(sample_asset(
                id,
                &format!("BR{id}"),
                px,
                120.0,
                0.0,
                20_000_000.0,
            ));
            bear_bars.insert(id, b);
        }

        let eval_mode = |mode: ShortBottomGuardMode,
                         assets: &[ExchangeAsset],
                         bars: &HashMap<i64, Vec<OhlcvBar>>,
                         held: &HashMap<i64, HeldPositionContext>,
                         enable_chop: bool,
                         max_atr_dev: f64|
         -> SignalCycleOutput {
            let mut cfg = AllocatorConfig {
                short_bottom_guard_mode: mode,
                max_entry_ema24_atr_dev: max_atr_dev,
                ..AllocatorConfig::default()
            };
            cfg.chop_carry_rv.enable_chop_carry_rv = enable_chop;
            let engine = SignalEngine::new(cfg);
            engine.evaluate_universe_with_context(assets, bars, held, &[])
        };

        // BearContraction + Disjunctive -> vetoed & emits RANGE_BOTTOM_BLOCKED
        let bear_disj = eval_mode(
            ShortBottomGuardMode::Disjunctive,
            &bear_assets,
            &bear_bars,
            &HashMap::new(),
            false,
            0.0,
        );
        assert_eq!(bear_disj.breadth.market_regime_label, "BEAR_CONTRACTION");
        let s_disj = bear_disj.signals.iter().find(|s| s.asset_id == 1).unwrap();
        assert_eq!(s_disj.s1_mom_score, 0.0);
        assert_eq!(s_disj.s2_trend_alignment, 0);
        assert_eq!(s_disj.target_weight, 0.0);
        assert_eq!(s_disj.rebalance_action, ACTION_RANGE_BOTTOM_BLOCKED);

        // BearContraction + BearConjunctive -> unblocked & emits OPEN_SHORT
        let bear_conj = eval_mode(
            ShortBottomGuardMode::BearConjunctive,
            &bear_assets,
            &bear_bars,
            &HashMap::new(),
            false,
            0.0,
        );
        assert_eq!(bear_conj.breadth.market_regime_label, "BEAR_CONTRACTION");
        let s_bconj = bear_conj.signals.iter().find(|s| s.asset_id == 1).unwrap();
        assert!(s_bconj.s1_mom_score < 0.0);
        assert_eq!(s_bconj.s2_trend_alignment, -1);
        assert!(s_bconj.target_weight < 0.0);
        assert_eq!(s_bconj.rebalance_action, ACTION_OPEN_SHORT);

        // BearContraction + Conjunctive -> unblocked & emits OPEN_SHORT
        let bear_sym = eval_mode(
            ShortBottomGuardMode::Conjunctive,
            &bear_assets,
            &bear_bars,
            &HashMap::new(),
            false,
            0.0,
        );
        let s_sym = bear_sym.signals.iter().find(|s| s.asset_id == 1).unwrap();
        assert!(s_sym.target_weight < 0.0);
        assert_eq!(s_sym.rebalance_action, ACTION_OPEN_SHORT);

        // Held position remains unaffected by RANGE_BOTTOM_BLOCKED (Disjunctive) and OVEREXTENDED_BLOCKED (BearConjunctive)
        let held_short = HashMap::from([(
            1,
            HeldPositionContext {
                current_weight: -0.15,
                unrealized_pnl_pct: 0.02,
                entry_r0_pct: 0.04,
                opened_at_ms: base_ts,
                is_chop_pair: false,
                ..Default::default()
            },
        )]);
        let bear_disj_held = eval_mode(
            ShortBottomGuardMode::Disjunctive,
            &bear_assets,
            &bear_bars,
            &held_short,
            false,
            0.0,
        );
        let s_disj_held = bear_disj_held
            .signals
            .iter()
            .find(|s| s.asset_id == 1)
            .unwrap();
        assert_ne!(
            s_disj_held.rebalance_action, ACTION_RANGE_BOTTOM_BLOCKED,
            "Held position must never emit RANGE_BOTTOM_BLOCKED"
        );
        assert_eq!(s_disj_held.rebalance_action, ACTION_HOLD);

        // Tight overextension guard on BearConjunctive: flat -> OVEREXTENDED_BLOCKED, held -> HOLD
        let bear_ext_flat = eval_mode(
            ShortBottomGuardMode::BearConjunctive,
            &bear_assets,
            &bear_bars,
            &HashMap::new(),
            false,
            0.1,
        );
        let s_ext_flat = bear_ext_flat
            .signals
            .iter()
            .find(|s| s.asset_id == 1)
            .unwrap();
        assert_eq!(s_ext_flat.target_weight, 0.0);
        assert_eq!(s_ext_flat.rebalance_action, ACTION_OVEREXTENDED_BLOCKED);

        let bear_ext_held = eval_mode(
            ShortBottomGuardMode::BearConjunctive,
            &bear_assets,
            &bear_bars,
            &held_short,
            false,
            0.1,
        );
        let s_ext_held = bear_ext_held
            .signals
            .iter()
            .find(|s| s.asset_id == 1)
            .unwrap();
        assert_eq!(s_ext_held.rebalance_action, ACTION_HOLD);
        assert!((s_ext_held.target_weight + 0.15).abs() < 1e-6);

        // 2. NeutralRotation universe (2 up + 2 down -> breadth 0.50):
        //    BearConjunctive MUST behave identically to Disjunctive (vetoed), while Conjunctive unblocks!
        let mut neut_assets = vec![a1.clone()];
        let mut neut_bars = HashMap::new();
        neut_bars.insert(1, flag_bars.clone());
        let b2 = build_trend_bars(2, 130.0, -0.006, 42, 1.0);
        neut_assets.push(sample_asset(
            2,
            "DN2",
            b2.last().unwrap().close,
            120.0,
            0.0,
            20_000_000.0,
        ));
        neut_bars.insert(2, b2);
        for id in 3..=4i64 {
            let b = build_trend_bars(id, 100.0, 0.008, 42, 1.0);
            let px = b.last().unwrap().close;
            neut_assets.push(sample_asset(
                id,
                &format!("UP{id}"),
                px,
                100.0,
                0.0,
                20_000_000.0,
            ));
            neut_bars.insert(id, b);
        }

        let neut_disj = eval_mode(
            ShortBottomGuardMode::Disjunctive,
            &neut_assets,
            &neut_bars,
            &HashMap::new(),
            false,
            0.0,
        );
        assert_eq!(neut_disj.breadth.market_regime_label, "NEUTRAL_ROTATION");
        assert_eq!(
            neut_disj
                .signals
                .iter()
                .find(|s| s.asset_id == 1)
                .unwrap()
                .rebalance_action,
            ACTION_RANGE_BOTTOM_BLOCKED
        );

        let neut_bconj = eval_mode(
            ShortBottomGuardMode::BearConjunctive,
            &neut_assets,
            &neut_bars,
            &HashMap::new(),
            false,
            0.0,
        );
        assert_eq!(neut_bconj.breadth.market_regime_label, "NEUTRAL_ROTATION");
        let s_neut_bconj = neut_bconj.signals.iter().find(|s| s.asset_id == 1).unwrap();
        assert_eq!(s_neut_bconj.target_weight, 0.0);
        assert_eq!(s_neut_bconj.rebalance_action, ACTION_RANGE_BOTTOM_BLOCKED);

        let neut_conj = eval_mode(
            ShortBottomGuardMode::Conjunctive,
            &neut_assets,
            &neut_bars,
            &HashMap::new(),
            false,
            0.0,
        );
        let s_neut_conj = neut_conj.signals.iter().find(|s| s.asset_id == 1).unwrap();
        assert!(s_neut_conj.target_weight < 0.0);
        assert_eq!(s_neut_conj.rebalance_action, ACTION_OPEN_SHORT);

        // 3. RotationalChop universe (alternating 1h series -> univ_er_12h <= 0.34, chop enabled):
        //    S1/S2 weights are suspended so BearConjunctive does NOT open S1/S2 shorts or emit RANGE_BOTTOM_BLOCKED.
        let mut chop_assets = vec![a1];
        let mut chop_bars = HashMap::new();
        chop_bars.insert(1, flag_bars);
        for id in 2..=4i64 {
            let b: Vec<OhlcvBar> = (0..30usize)
                .map(|i| {
                    let c = if i % 2 == 0 { 100.0 } else { 101.2 };
                    let o = if i == 0 {
                        100.0
                    } else if i % 2 == 0 {
                        101.2
                    } else {
                        100.0
                    };
                    OhlcvBar {
                        id: (i + 1) as i64,
                        asset_id: id,
                        timeframe: "1h".to_string(),
                        timestamp_ms: base_ts + (i as i64) * 3_600_000,
                        open: o,
                        high: o.max(c) * 1.003,
                        low: o.min(c) * 0.997,
                        close: c,
                        volume: 50_000.0,
                        funding_rate: 0.0,
                        created_at_ms: 0,
                        updated_at_ms: 0,
                    }
                })
                .collect();
            let px = b.last().unwrap().close;
            chop_assets.push(sample_asset(
                id,
                &format!("CHP{id}"),
                px,
                100.0,
                0.0,
                20_000_000.0,
            ));
            chop_bars.insert(id, b);
        }
        let chop_bconj = eval_mode(
            ShortBottomGuardMode::BearConjunctive,
            &chop_assets,
            &chop_bars,
            &HashMap::new(),
            true,
            0.0,
        );
        assert_eq!(chop_bconj.breadth.market_regime_label, "ROTATIONAL_CHOP");
        let s_chop = chop_bconj.signals.iter().find(|s| s.asset_id == 1).unwrap();
        assert_eq!(s_chop.w_s1_carry_mom, 0.0);
        assert_eq!(s_chop.w_s2_trend_breakout, 0.0);
        assert_ne!(s_chop.rebalance_action, ACTION_RANGE_BOTTOM_BLOCKED);
    }

    #[test]
    fn test_v23_regime_entry_confirm_bars_intra_bar_stability_and_bar_unlock() {
        // Item 2 end-to-end: BearContraction flip with regime_entry_confirm_bars = 2
        // must hold at 1 across multiple 3s intra-bar ticks (same last_bar_ts_ms),
        // then unlock fresh directional entries once a second closed bar arrives,
        // while never delaying exits.
        let mut cache = BarCloseCache::new();
        let bar1_ts = 1_700_000_000_000_i64;
        assert_eq!(cache.update_regime_confirm(-1, bar1_ts), 1);
        // Repeated intra-bar live ticks on the same bar1_ts stay at 1
        assert_eq!(cache.update_regime_confirm(-1, bar1_ts), 1);
        assert_eq!(cache.update_regime_confirm(-1, bar1_ts), 1);
        // Advancing bar advances confirmation to 2
        assert_eq!(cache.update_regime_confirm(-1, bar1_ts + 3_600_000), 2);
        // Flipping to Neutral/Chop resets confirmation counter to 0
        assert_eq!(cache.update_regime_confirm(0, bar1_ts + 7_200_000), 0);
        // Flipping to Bull restarts at 1
        assert_eq!(cache.update_regime_confirm(1, bar1_ts + 10_800_000), 1);

        // Integration through SignalEngine::evaluate_universe_with_cache (42-bar BearContraction universe)
        let mut cfg = ConfigMap::from_defaults();
        cfg.insert("enable_chop_carry_rv", "false");
        cfg.insert("regime_entry_confirm_bars", "2");
        cfg.insert("short_bottom_guard_mode", "bear_conjunctive");
        let sig_engine = SignalEngine::from_config_map(&cfg);

        // Asset 1: 24-bar drop + 18-bar bear-flag consolidation -> EMA8 < EMA21 < EMA55, RSI >= 36
        let mut flag_closes = Vec::with_capacity(42);
        let mut px = 130.0;
        for _ in 0..24 {
            px *= 0.9895;
            flag_closes.push(px);
        }
        flag_closes.extend_from_slice(&[
            101.4, 102.2, 101.5, 102.4, 101.7, 102.6, 101.8, 102.7, 102.0, 102.8, 102.1, 102.9,
            102.2, 103.0, 102.4, 102.8, 102.5, 101.6,
        ]);
        let bars_1: Vec<OhlcvBar> = flag_closes
            .iter()
            .enumerate()
            .map(|(i, &c)| {
                let open = if i == 0 {
                    c * 1.004
                } else {
                    flag_closes[i - 1]
                };
                OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: 1,
                    timeframe: "4h".to_string(),
                    timestamp_ms: bar1_ts + (i as i64) * 14_400_000,
                    open,
                    high: open.max(c) * 1.004,
                    low: open.min(c) * 0.996,
                    close: c,
                    volume: 25_000.0,
                    funding_rate: 0.0,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                }
            })
            .collect();
        let px1 = bars_1.last().unwrap().close;
        let mut assets = vec![sample_asset(1, "BTC", px1, 105.0, 0.0, 40_000_000.0)];
        let mut bars_by_asset = HashMap::from([(1_i64, bars_1)]);
        for id in 2..=4_i64 {
            let b = build_trend_bars(id, 130.0, -0.008, 42, 1.0);
            let p = b.last().unwrap().close;
            assets.push(sample_asset(
                id,
                &format!("BR{id}"),
                p,
                120.0,
                0.0,
                20_000_000.0,
            ));
            bars_by_asset.insert(id, b);
        }

        let mut bar_cache = BarCloseCache::new();
        // Tick 1 on bar 1 -> unconfirmed -> asset 1 fresh SHORT blocked with REGIME_BLOCKED
        let out_t1 = sig_engine.evaluate_universe_with_cache(
            &assets,
            &bars_by_asset,
            &HashMap::new(),
            &[],
            &mut bar_cache,
        );
        assert_eq!(out_t1.breadth.market_regime_label, "BEAR_CONTRACTION");
        let s1_t1 = out_t1.signals.iter().find(|s| s.asset_id == 1).unwrap();
        assert_eq!(s1_t1.target_weight, 0.0);
        assert_eq!(s1_t1.rebalance_action, ACTION_REGIME_BLOCKED);

        // Tick 2 intra-bar (same bar timestamps, only live mark nudged) -> still bar 1 -> still blocked!
        let mut assets_tick2 = assets.clone();
        assets_tick2[0].mark_price *= 0.999;
        let out_t2 = sig_engine.evaluate_universe_with_cache(
            &assets_tick2,
            &bars_by_asset,
            &HashMap::new(),
            &[],
            &mut bar_cache,
        );
        let s1_t2 = out_t2.signals.iter().find(|s| s.asset_id == 1).unwrap();
        assert_eq!(s1_t2.target_weight, 0.0);
        assert_eq!(s1_t2.rebalance_action, ACTION_REGIME_BLOCKED);

        // Append bar 2 across all 4 assets -> confirmed bars = 2 -> fresh SHORT unlocks on asset 1!
        let last_ts = bars_by_asset[&1].last().unwrap().timestamp_ms;
        for id in 1..=4_i64 {
            let b_vec = bars_by_asset.get_mut(&id).unwrap();
            let prev = b_vec.last().unwrap().close;
            let next_c = prev * 0.996;
            b_vec.push(OhlcvBar {
                id: 43,
                asset_id: id,
                timeframe: "4h".to_string(),
                timestamp_ms: last_ts + 14_400_000,
                open: prev,
                high: prev * 1.001,
                low: next_c * 0.998,
                close: next_c,
                volume: 25_000.0,
                funding_rate: 0.0,
                created_at_ms: 0,
                updated_at_ms: 0,
            });
            assets_tick2[(id - 1) as usize].mark_price = next_c;
        }
        let out_bar2 = sig_engine.evaluate_universe_with_cache(
            &assets_tick2,
            &bars_by_asset,
            &HashMap::new(),
            &[],
            &mut bar_cache,
        );
        assert!(
            out_bar2
                .signals
                .iter()
                .any(|s| s.target_weight < 0.0 && s.rebalance_action == ACTION_OPEN_SHORT),
            "Confirmed Bear bar 2 must unlock fresh OPEN_SHORT entries"
        );
    }

    #[test]
    fn test_sleeve_s4_carry_pair_separates_s4_gross_weight_from_s3_gross_weight() {
        let mut long_leg = sample_asset(101, "SOL", 150.0, 150.0, -0.0012, 30_000_000.0);
        long_leg.open_interest_usdc = 25_000_000.0;
        let mut short_leg = sample_asset(102, "AVAX", 35.0, 35.0, 0.0014, 28_000_000.0);
        short_leg.open_interest_usdc = 22_000_000.0;
        let mut neutral_btc = sample_asset(103, "BTC", 90_000.0, 90_000.0, 0.00001, 80_000_000.0);
        neutral_btc.open_interest_usdc = 60_000_000.0;

        let mut sol_bars = build_trend_bars(101, 150.0, 0.0, 25, 1.0);
        for b in &mut sol_bars {
            b.funding_rate = -0.0012;
        }
        let mut avax_bars = build_trend_bars(102, 35.0, 0.0, 25, 1.0);
        for b in &mut avax_bars {
            b.funding_rate = 0.0014;
        }
        let mut bars_by_asset = HashMap::new();
        bars_by_asset.insert(101, sol_bars);
        bars_by_asset.insert(102, avax_bars);
        bars_by_asset.insert(103, build_trend_bars(103, 90_000.0, 0.0, 25, 1.0));

        let cfg = AllocatorConfig {
            s1_carry_mom_budget: 0.0,
            s2_trend_breakout_budget: 0.0,
            s3_event_reversion_budget: 0.0,
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                enabled: true,
                budget: 0.16,
                min_spread_bps: 10.0,
                min_oi_usdc: 15_000_000.0,
                min_day_volume_usdc: 2_000_000.0,
                ..Default::default()
            },
            ..Default::default()
        };

        let engine = SignalEngine::new(cfg);
        let out = engine.evaluate_universe(
            &[long_leg, short_leg, neutral_btc],
            &bars_by_asset,
            &HashMap::new(),
            &[],
        );

        let sol_sig = out.signals.iter().find(|s| s.asset_id == 101).unwrap();
        let avax_sig = out.signals.iter().find(|s| s.asset_id == 102).unwrap();
        assert_eq!(sol_sig.event_trigger.as_deref(), Some(TRIGGER_CARRY_PAIR));
        assert_eq!(avax_sig.event_trigger.as_deref(), Some(TRIGGER_CARRY_PAIR));
        assert!(sol_sig.w_s3_event_reversion > 0.0);
        assert!(avax_sig.w_s3_event_reversion < 0.0);

        let expected_s4 = round_dp(
            (sol_sig.w_s3_event_reversion * out.leverage_multiplier).abs()
                + (avax_sig.w_s3_event_reversion * out.leverage_multiplier).abs(),
            4,
        );
        assert!(
            out.s4_gross_weight > 0.0 && (out.s4_gross_weight - expected_s4).abs() < 1e-4,
            "Expected s4_gross_weight={expected_s4}, got {}",
            out.s4_gross_weight
        );
        assert_eq!(
            out.s3_gross_weight, 0.0,
            "Sleeve 4 CARRY_PAIR weights must not be double-counted into s3_gross_weight"
        );
    }

    #[test]
    fn test_v22_engine_carry_pair_state_retention_and_compression_exit() {
        let t0 = 1_700_000_000_000_i64;
        let hour = 3_600_000_i64;
        let mk_flat_bars = |id: i64, px: f64, fr: f64| -> Vec<OhlcvBar> {
            let mut bars = build_trend_bars(id, px, 0.0, 25, 1.0);
            for b in &mut bars {
                b.funding_rate = fr;
            }
            bars
        };

        let mut long_a = sample_asset(101, "SOL", 150.0, 150.0, 0.00002, 30_000_000.0);
        long_a.open_interest_usdc = 25_000_000.0;
        long_a.updated_at_ms = t0;
        let mut short_a = sample_asset(102, "AVAX", 35.0, 35.0, 0.00042, 28_000_000.0);
        short_a.open_interest_usdc = 22_000_000.0;
        short_a.updated_at_ms = t0;

        let mut bars = HashMap::new();
        bars.insert(101, mk_flat_bars(101, 150.0, 0.00002));
        bars.insert(102, mk_flat_bars(102, 35.0, 0.00042));

        let cfg = AllocatorConfig {
            s1_carry_mom_budget: 0.0,
            s2_trend_breakout_budget: 0.0,
            s3_event_reversion_budget: 0.0,
            enable_funding_forecast_model: false,
            ..Default::default()
        };
        let engine = SignalEngine::new(cfg);

        // Cycle 1 (flat): positive-vs-higher-positive spread (4.0 bps/h) opens CARRY_PAIR and records state
        let ctx1 = PortfolioCycleContext {
            now_ms: Some(t0),
            ..Default::default()
        };
        let out1 = engine.evaluate_cycle_with_portfolio_context(
            &[long_a.clone(), short_a.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &ctx1,
        );
        let s101 = out1.signals.iter().find(|s| s.asset_id == 101).unwrap();
        let s102 = out1.signals.iter().find(|s| s.asset_id == 102).unwrap();
        assert_eq!(s101.event_trigger.as_deref(), Some(TRIGGER_CARRY_PAIR));
        assert_eq!(s102.event_trigger.as_deref(), Some(TRIGGER_CARRY_PAIR));
        assert_eq!(s101.rebalance_action, ACTION_OPEN_LONG);
        assert_eq!(s102.rebalance_action, ACTION_OPEN_SHORT);

        // Cycle 2 (+4h): caller passes held weights ONLY (without is_carry_pair); spread narrows from
        // 4.0 bps to 2.5 bps (>= 0.50 * 4.0 = 2.0 bps). In-memory carry_pair_state retains both legs!
        short_a.funding_rate_hourly = 0.00027;
        short_a.updated_at_ms = t0 + 4 * hour;
        long_a.updated_at_ms = t0 + 4 * hour;
        bars.insert(102, mk_flat_bars(102, 35.0, 0.00027));
        let held = HashMap::from([
            (
                101,
                HeldPositionContext {
                    current_weight: s101.target_weight,
                    unrealized_pnl_pct: 0.01,
                    ..Default::default()
                },
            ),
            (
                102,
                HeldPositionContext {
                    current_weight: s102.target_weight,
                    unrealized_pnl_pct: -0.01,
                    ..Default::default()
                },
            ),
        ]);
        let ctx2 = PortfolioCycleContext {
            now_ms: Some(t0 + 4 * hour),
            ..Default::default()
        };
        let out2 = engine.evaluate_cycle_with_portfolio_context(
            &[long_a.clone(), short_a.clone()],
            &bars,
            &held,
            &[],
            &ctx2,
        );
        let r101 = out2.signals.iter().find(|s| s.asset_id == 101).unwrap();
        let r102 = out2.signals.iter().find(|s| s.asset_id == 102).unwrap();
        assert_eq!(r101.event_trigger.as_deref(), Some(TRIGGER_CARRY_PAIR));
        assert_eq!(r102.event_trigger.as_deref(), Some(TRIGGER_CARRY_PAIR));
        assert_eq!(r101.rebalance_action, ACTION_HOLD);
        assert_eq!(r102.rebalance_action, ACTION_HOLD);

        // Cycle 3 (+8h): spread compresses to 1.0 bps (< 0.50 * 4.0 = 2.0 bps) -> both legs emit ACTION_CLOSE!
        short_a.funding_rate_hourly = 0.00012;
        short_a.updated_at_ms = t0 + 8 * hour;
        long_a.updated_at_ms = t0 + 8 * hour;
        bars.insert(102, mk_flat_bars(102, 35.0, 0.00012));
        let ctx3 = PortfolioCycleContext {
            now_ms: Some(t0 + 8 * hour),
            ..Default::default()
        };
        let out3 = engine.evaluate_cycle_with_portfolio_context(
            &[long_a, short_a],
            &bars,
            &held,
            &[],
            &ctx3,
        );
        let c101 = out3.signals.iter().find(|s| s.asset_id == 101).unwrap();
        let c102 = out3.signals.iter().find(|s| s.asset_id == 102).unwrap();
        assert_eq!(c101.target_weight, 0.0);
        assert_eq!(c102.target_weight, 0.0);
        assert_eq!(c101.rebalance_action, ACTION_CLOSE);
        assert_eq!(c102.rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_v22_engine_portfolio_context_vol_dynamic_budgets_and_venue_funding() {
        let btc_bars = build_trend_bars(1, 90_000.0, 0.005, 25, 1.2);
        let sol_bars = build_trend_bars(2, 160.0, 0.015, 25, 2.2);
        let btc = sample_asset(
            1,
            "BTC",
            btc_bars.last().unwrap().close,
            90_000.0,
            0.00001,
            50_000_000.0,
        );
        let sol = sample_asset(
            2,
            "SOL",
            sol_bars.last().unwrap().close * 1.01,
            160.0,
            0.00001,
            25_000_000.0,
        );
        let mut bars = HashMap::new();
        bars.insert(1, btc_bars);
        bars.insert(2, sol_bars);

        let cfg = AllocatorConfig {
            portfolio_vol_target: 0.30,
            vol_target_min_mult: 0.40,
            vol_target_max_mult: 1.40,
            max_single_asset_weight: 0.80,
            max_gross_leverage_x: 3.0,
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let engine = SignalEngine::new(cfg);

        // Realized portfolio vol override (0.25 vs 0.90) scales target weights strictly downward at higher vol
        let ctx_low_vol = PortfolioCycleContext {
            realized_portfolio_vol: Some(0.25),
            ..Default::default()
        };
        let ctx_high_vol = PortfolioCycleContext {
            realized_portfolio_vol: Some(0.90),
            ..Default::default()
        };
        let out_low = engine.evaluate_cycle_with_portfolio_context(
            &[btc.clone(), sol.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &ctx_low_vol,
        );
        let out_high = engine.evaluate_cycle_with_portfolio_context(
            &[btc.clone(), sol.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &ctx_high_vol,
        );
        assert!(
            out_low.total_gross_weight > out_high.total_gross_weight * 1.5,
            "Lower realized portfolio vol ({}) must size larger than high vol ({})",
            out_low.total_gross_weight,
            out_high.total_gross_weight
        );

        // Dynamic sleeve performance tilts S1 vs S2 gross weights accordingly
        let ctx_s1_hot = PortfolioCycleContext {
            sleeve_performance: Some(SleeveRollingPerformance {
                sharpe: [2.8, -1.0, 0.0, 0.0],
                observations: [90, 90, 90, 90],
                lookback_days: 90,
            }),
            ..Default::default()
        };
        let ctx_s2_hot = PortfolioCycleContext {
            sleeve_performance: Some(SleeveRollingPerformance {
                sharpe: [-1.0, 2.8, 0.0, 0.0],
                observations: [90, 90, 90, 90],
                lookback_days: 90,
            }),
            ..Default::default()
        };
        let out_s1_hot = engine.evaluate_cycle_with_portfolio_context(
            &[btc.clone(), sol.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &ctx_s1_hot,
        );
        let out_s2_hot = engine.evaluate_cycle_with_portfolio_context(
            &[btc.clone(), sol.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &ctx_s2_hot,
        );
        assert!(
            out_s1_hot.s1_gross_weight > out_s2_hot.s1_gross_weight,
            "Dynamic allocation must increase S1 gross when S1 Sharpe leads ({} vs {})",
            out_s1_hot.s1_gross_weight,
            out_s2_hot.s1_gross_weight
        );
        assert!(
            out_s2_hot.s2_gross_weight > out_s1_hot.s2_gross_weight,
            "Dynamic allocation must increase S2 gross when S2 Sharpe leads ({} vs {})",
            out_s2_hot.s2_gross_weight,
            out_s1_hot.s2_gross_weight
        );

        // Venue predicted funding override flows into S1 carry score
        let ctx_neg_pred = PortfolioCycleContext {
            venue_predicted_funding_by_asset: HashMap::from([(2, -0.0005)]),
            ..Default::default()
        };
        let ctx_pos_pred = PortfolioCycleContext {
            venue_predicted_funding_by_asset: HashMap::from([(2, 0.0005)]),
            ..Default::default()
        };
        let out_neg = engine.evaluate_cycle_with_portfolio_context(
            &[btc.clone(), sol.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &ctx_neg_pred,
        );
        let out_pos = engine.evaluate_cycle_with_portfolio_context(
            &[btc, sol],
            &bars,
            &HashMap::new(),
            &[],
            &ctx_pos_pred,
        );
        let sol_neg = out_neg.signals.iter().find(|s| s.asset_id == 2).unwrap();
        let sol_pos = out_pos.signals.iter().find(|s| s.asset_id == 2).unwrap();
        assert!(
            sol_neg.s1_carry_score > sol_pos.s1_carry_score,
            "Negative venue predicted funding ({}) must raise S1 carry score above positive ({})",
            sol_neg.s1_carry_score,
            sol_pos.s1_carry_score
        );
    }

    #[test]
    fn test_v22_engine_tracks_oi_history() {
        let engine = SignalEngine::default();
        let t0 = 1_700_000_000_000_i64;
        engine.record_open_interest(42, t0, 10_000_000.0);
        assert_eq!(engine.oi_change_1h_pct(42), None);
        engine.record_open_interest(42, t0 + 3_600_000, 8_800_000.0);
        assert!((engine.oi_change_1h_pct(42).unwrap() - (-0.12)).abs() < 1e-12);
    }

    #[test]
    fn test_signal_engine_carry_partner_map_and_live_oracle_premium_flag() {
        let mut long_leg = sample_asset(101, "SOL", 150.0, 150.0, -0.0012, 30_000_000.0);
        long_leg.open_interest_usdc = 25_000_000.0;
        let mut short_leg = sample_asset(102, "AVAX", 35.0, 35.0, 0.0014, 28_000_000.0);
        short_leg.open_interest_usdc = 22_000_000.0;
        let mut neutral = sample_asset(103, "BTC", 90_000.0, 90_000.0, 0.00001, 80_000_000.0);
        neutral.open_interest_usdc = 60_000_000.0;

        let mut sol_bars = build_trend_bars(101, 150.0, 0.0, 25, 1.0);
        for b in &mut sol_bars {
            b.funding_rate = -0.0012;
        }
        let mut avax_bars = build_trend_bars(102, 35.0, 0.0, 25, 1.0);
        for b in &mut avax_bars {
            b.funding_rate = 0.0014;
        }
        let mut bars_by_asset = HashMap::new();
        bars_by_asset.insert(101, sol_bars);
        bars_by_asset.insert(102, avax_bars);
        bars_by_asset.insert(103, build_trend_bars(103, 90_000.0, 0.0, 25, 1.0));

        let carry_cfg = AllocatorConfig {
            s1_carry_mom_budget: 0.0,
            s2_trend_breakout_budget: 0.0,
            s3_event_reversion_budget: 0.0,
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                enabled: true,
                budget: 0.16,
                min_spread_bps: 10.0,
                min_oi_usdc: 15_000_000.0,
                min_day_volume_usdc: 2_000_000.0,
                ..Default::default()
            },
            ..Default::default()
        };
        let carry_engine = SignalEngine::new(carry_cfg);
        let carry_out = carry_engine.evaluate_universe(
            &[long_leg.clone(), short_leg.clone(), neutral.clone()],
            &bars_by_asset,
            &HashMap::new(),
            &[],
        );
        assert_eq!(carry_out.carry_partner_by_asset.get(&101), Some(&102));
        assert_eq!(carry_out.carry_partner_by_asset.get(&102), Some(&101));
        assert!(!carry_out.carry_partner_by_asset.contains_key(&103));

        // Verify live oracle premium gating on PortfolioCycleContext:
        // Under Q4 Option B, S1 retains exact v2.2.1 behavior (uses compute_premium_index
        // regardless of has_live_oracle_premium), while S4 gates the live premium term on
        // has_live_oracle_premium so OHLCV backtests suffer 0% spread shrinkage.
        let s1_cfg = AllocatorConfig {
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                enabled: false,
                ..Default::default()
            },
            enable_funding_forecast_model: true,
            ..Default::default()
        };
        let s1_engine = SignalEngine::new(s1_cfg);
        let mut prem_btc = sample_asset(1, "BTC", 90_000.0, 90_000.0, 0.00010, 80_000_000.0);
        prem_btc.oracle_price = 90_000.0;
        let mut prem_sol = sample_asset(2, "SOL", 100.5, 100.0, 0.00010, 30_000_000.0);
        prem_sol.oracle_price = 100.0;

        let mut prem_bars = HashMap::new();
        let mut b1 = build_trend_bars(1, 90_000.0, 0.0, 25, 1.0);
        for b in &mut b1 {
            b.funding_rate = 0.00010;
        }
        let mut b2 = build_trend_bars(2, 100.0, 0.0, 25, 1.0);
        for b in &mut b2 {
            b.funding_rate = 0.00010;
        }
        prem_bars.insert(1, b1);
        prem_bars.insert(2, b2);

        let ctx_no_prem = PortfolioCycleContext {
            has_live_oracle_premium: false,
            ..Default::default()
        };
        let ctx_live_prem = PortfolioCycleContext {
            has_live_oracle_premium: true,
            ..Default::default()
        };
        let out_s1_no_prem = s1_engine.evaluate_cycle_with_portfolio_context(
            &[prem_btc.clone(), prem_sol.clone()],
            &prem_bars,
            &HashMap::new(),
            &[],
            &ctx_no_prem,
        );
        let out_s1_live_prem = s1_engine.evaluate_cycle_with_portfolio_context(
            &[prem_btc, prem_sol],
            &prem_bars,
            &HashMap::new(),
            &[],
            &ctx_live_prem,
        );
        let s1_sol_no_prem = out_s1_no_prem
            .signals
            .iter()
            .find(|s| s.asset_id == 2)
            .unwrap();
        let s1_sol_live_prem = out_s1_live_prem
            .signals
            .iter()
            .find(|s| s.asset_id == 2)
            .unwrap();
        assert!((s1_sol_no_prem.s1_carry_score - s1_sol_live_prem.s1_carry_score).abs() < 1e-12);

        // S4 carry pair gates on has_live_oracle_premium:
        // AVAX has +0.8 bps/h funding vs SOL -1.0 bps/h -> 1.8 bps/h unshrunk spread when
        // has_live_oracle_premium=false, while a -25 bps mark<oracle discount drops AVAX to
        // -0.355 bps/h vs SOL -0.606 bps/h (0.251 bps/h spread < 0.75) when has_live_oracle_premium=true.
        let mut s4_long = sample_asset(101, "SOL", 150.0, 150.0, -0.00010, 30_000_000.0);
        s4_long.open_interest_usdc = 25_000_000.0;
        let mut s4_short = sample_asset(102, "AVAX", 99.75, 99.75, 0.00008, 28_000_000.0);
        s4_short.oracle_price = 100.0;
        s4_short.open_interest_usdc = 22_000_000.0;
        let mut s4_bars = HashMap::new();
        let mut s4_b1 = build_trend_bars(101, 150.0, 0.0, 25, 1.0);
        for b in &mut s4_b1 {
            b.funding_rate = -0.00010;
        }
        let mut s4_b2 = build_trend_bars(102, 99.75, 0.0, 25, 1.0);
        for b in &mut s4_b2 {
            b.funding_rate = 0.00008;
        }
        s4_bars.insert(101, s4_b1);
        s4_bars.insert(102, s4_b2);

        let s4_prem_engine = SignalEngine::new(AllocatorConfig {
            s1_carry_mom_budget: 0.0,
            s2_trend_breakout_budget: 0.0,
            s3_event_reversion_budget: 0.0,
            enable_funding_forecast_model: true,
            ..Default::default()
        });
        let s4_no_prem = s4_prem_engine.evaluate_cycle_with_portfolio_context(
            &[s4_long.clone(), s4_short.clone()],
            &s4_bars,
            &HashMap::new(),
            &[],
            &ctx_no_prem,
        );
        assert_eq!(s4_no_prem.carry_partner_by_asset.get(&101), Some(&102));
        assert!(s4_no_prem.s4_gross_weight > 0.0);

        // Changing oracle_price when has_live_oracle_premium=false has zero effect on S4
        let mut s4_short_flat_oracle = s4_short.clone();
        s4_short_flat_oracle.oracle_price = 99.75;
        let s4_no_prem_flat = s4_prem_engine.evaluate_cycle_with_portfolio_context(
            &[s4_long.clone(), s4_short_flat_oracle],
            &s4_bars,
            &HashMap::new(),
            &[],
            &ctx_no_prem,
        );
        assert!((s4_no_prem.s4_gross_weight - s4_no_prem_flat.s4_gross_weight).abs() < 1e-12);

        // Enabling has_live_oracle_premium=true includes the -25 bps mark<oracle discount on AVAX
        let s4_live_prem = s4_prem_engine.evaluate_cycle_with_portfolio_context(
            &[s4_long, s4_short],
            &s4_bars,
            &HashMap::new(),
            &[],
            &ctx_live_prem,
        );
        assert!(s4_live_prem.carry_partner_by_asset.is_empty());
        assert_eq!(s4_live_prem.s4_gross_weight, 0.0);
    }

    #[test]
    fn test_q4_option_b_s1_preserves_v221_funding_while_s4_uses_normalized_unshrunk_funding() {
        use crate::carry_momentum::compute_s1_carry_score_with_expected;
        use crate::features::compute_funding_ewma;

        // 4h bars: 24 bars at +0.1 bps/h, final bar jumps to -1.0 bps/h (SOL) and +1.8 bps/h (AVAX).
        // Under 1h alpha (2/25), S4 unshrunk spread is only ~0.818 bps/h (24h edge 19.6 < 25.0 -> rejected).
        // Under S4 wall-clock 4h alpha (1 - 0.92^4) + unshrunk (50/65, 15/65), spread is ~1.257 bps/h (30.2 >= 25.0 -> opens!).
        let mut sol_bars = build_trend_bars(101, 150.0, 0.0, 25, 1.0);
        for b in &mut sol_bars {
            b.funding_rate = 0.00001;
        }
        sol_bars.last_mut().unwrap().funding_rate = -0.00010;

        let mut avax_bars = build_trend_bars(102, 35.0, 0.0, 25, 1.0);
        for b in &mut avax_bars {
            b.funding_rate = 0.00001;
        }
        avax_bars.last_mut().unwrap().funding_rate = 0.00018;

        let mut sol = sample_asset(101, "SOL", 150.0, 150.0, -0.00010, 30_000_000.0);
        sol.open_interest_usdc = 25_000_000.0;
        sol.oracle_price = 149.25; // +50 bps mark>oracle premium (tests S1 uses compute_premium_index)
        let mut avax = sample_asset(102, "AVAX", 35.0, 35.0, 0.00018, 28_000_000.0);
        avax.open_interest_usdc = 22_000_000.0;

        let mut bars = HashMap::new();
        bars.insert(101, sol_bars.clone());
        bars.insert(102, avax_bars.clone());

        // 1. S1 exact v2.2.1 parity (both forecast=true and forecast=false) on 4h bars
        let s1_fc_engine = SignalEngine::new(AllocatorConfig {
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                enabled: false,
                ..Default::default()
            },
            enable_funding_forecast_model: true,
            wall_clock_normalize_indicators: true,
            ..Default::default()
        });
        let out_s1_fc = s1_fc_engine.evaluate_cycle_with_portfolio_context(
            &[sol.clone(), avax.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &PortfolioCycleContext {
                has_live_oracle_premium: false,
                ..Default::default()
            },
        );
        let sol_sig_fc = out_s1_fc
            .signals
            .iter()
            .find(|s| s.asset_id == 101)
            .unwrap();
        let v221_ewma_sol = compute_funding_ewma(&sol_bars, sol.funding_rate_hourly);
        let v221_expected_sol = forecast_hourly_funding(&FundingForecastInputs {
            spot_funding: sol.funding_rate_hourly,
            ewma_24h: v221_ewma_sol,
            premium_index: Some(compute_premium_index(sol.mark_price, sol.oracle_price)),
            oi_change_1h_pct: 0.0,
            venue_predicted_funding: None,
        });
        let v221_score_fc =
            compute_s1_carry_score_with_expected(v221_expected_sol, sol_sig_fc.s1_mom_score);
        assert!(
            (sol_sig_fc.s1_carry_score - v221_score_fc).abs() < 1e-12,
            "S1 forecast score ({}) must match v2.2.1 ({v221_score_fc})",
            sol_sig_fc.s1_carry_score
        );

        let s1_nofc_engine = SignalEngine::new(AllocatorConfig {
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                enabled: false,
                ..Default::default()
            },
            enable_funding_forecast_model: false,
            wall_clock_normalize_indicators: true,
            ..Default::default()
        });
        let out_s1_nofc = s1_nofc_engine.evaluate_cycle_with_portfolio_context(
            &[sol.clone(), avax.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &PortfolioCycleContext::default(),
        );
        let sol_sig_nofc = out_s1_nofc
            .signals
            .iter()
            .find(|s| s.asset_id == 101)
            .unwrap();
        let v221_nofc_expected =
            compute_funding_expected_hourly(sol.funding_rate_hourly, v221_ewma_sol);
        let v221_score_nofc =
            compute_s1_carry_score_with_expected(v221_nofc_expected, sol_sig_nofc.s1_mom_score);
        assert!(
            (sol_sig_nofc.s1_carry_score - v221_score_nofc).abs() < 1e-12,
            "S1 non-forecast score ({}) must match v2.2.1 ({v221_score_nofc})",
            sol_sig_nofc.s1_carry_score
        );

        // 2. S4 uses normalized 4h EWMA + unshrunk forecast on 4h bars and opens the carry pair
        //    (ignoring sol's mark>oracle premium when has_live_oracle_premium=false).
        let s4_engine = SignalEngine::new(AllocatorConfig {
            s1_carry_mom_budget: 0.0,
            s2_trend_breakout_budget: 0.0,
            s3_event_reversion_budget: 0.0,
            enable_funding_forecast_model: true,
            wall_clock_normalize_indicators: true,
            ..Default::default()
        });
        let out_s4 = s4_engine.evaluate_cycle_with_portfolio_context(
            &[sol.clone(), avax.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &PortfolioCycleContext {
                has_live_oracle_premium: false,
                ..Default::default()
            },
        );
        assert_eq!(out_s4.carry_partner_by_asset.get(&101), Some(&102));
        assert_eq!(out_s4.carry_partner_by_asset.get(&102), Some(&101));
        assert!(out_s4.s4_gross_weight > 0.0);

        // Disabling wall_clock_normalize_indicators reverts S4 EWMA back to 1h alpha -> spread < 0.75 -> closed
        let s4_unnorm = SignalEngine::new(AllocatorConfig {
            s1_carry_mom_budget: 0.0,
            s2_trend_breakout_budget: 0.0,
            s3_event_reversion_budget: 0.0,
            enable_funding_forecast_model: true,
            wall_clock_normalize_indicators: false,
            ..Default::default()
        });
        let out_unnorm = s4_unnorm.evaluate_cycle_with_portfolio_context(
            &[sol, avax],
            &bars,
            &HashMap::new(),
            &[],
            &PortfolioCycleContext {
                has_live_oracle_premium: false,
                ..Default::default()
            },
        );
        assert!(out_unnorm.carry_partner_by_asset.is_empty());
        assert_eq!(out_unnorm.s4_gross_weight, 0.0);
    }

    #[test]
    fn test_s4_excludes_cooldown_and_s1_s2_active_assets_without_orphan() {
        let mk_flat = |id: i64, px: f64, fr: f64| -> Vec<OhlcvBar> {
            let mut bars = build_trend_bars(id, px, 0.0, 25, 1.0);
            for b in &mut bars {
                b.funding_rate = fr;
            }
            bars
        };
        let mut long_sol = sample_asset(101, "SOL", 150.0, 150.0, -0.0010, 30_000_000.0);
        long_sol.open_interest_usdc = 25_000_000.0;
        let mut short_avax = sample_asset(102, "AVAX", 35.0, 35.0, 0.0020, 28_000_000.0);
        short_avax.open_interest_usdc = 22_000_000.0;
        let mut short_link = sample_asset(103, "LINK", 20.0, 20.0, 0.0012, 24_000_000.0);
        short_link.open_interest_usdc = 20_000_000.0;

        let mut bars = HashMap::new();
        bars.insert(101, mk_flat(101, 150.0, -0.0010));
        bars.insert(102, mk_flat(102, 35.0, 0.0020));
        bars.insert(103, mk_flat(103, 20.0, 0.0012));

        // 1. Cooldown on best short (102 by symbol case-insensitively) -> falls back to 101 <-> 103
        let cd_avax = CooldownAssetView {
            cooldown_id: 1,
            asset_id: 999,
            symbol: "avax-usdc".to_string(),
            coin: "AVAX".to_string(),
            cooldown_type: "CARRY_PAIR_STOP".to_string(),
            reason: "stop".to_string(),
            triggered_at_ms: 1_700_000_000_000,
            expires_at_ms: 1_700_000_300_000,
            remaining_seconds: 300,
            updated_at_ms: 1_700_000_000_000,
        };
        let s4_only = SignalEngine::new(AllocatorConfig {
            s1_carry_mom_budget: 0.0,
            s2_trend_breakout_budget: 0.0,
            s3_event_reversion_budget: 0.0,
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                max_pairs: 1,
                ..Default::default()
            },
            ..Default::default()
        });
        let out_cd = s4_only.evaluate_universe(
            &[long_sol.clone(), short_avax.clone(), short_link.clone()],
            &bars,
            &HashMap::new(),
            std::slice::from_ref(&cd_avax),
        );
        assert_eq!(out_cd.carry_partner_by_asset.get(&101), Some(&103));
        assert_eq!(out_cd.carry_partner_by_asset.get(&103), Some(&101));
        assert!(!out_cd.carry_partner_by_asset.contains_key(&102));
        let avax_sig = out_cd.signals.iter().find(|s| s.asset_id == 102).unwrap();
        assert_eq!(avax_sig.rebalance_action, ACTION_COOLDOWN_BLOCKED);

        // Without 103, cooldown on 102 yields zero carry legs (never single-leg orphan 101)
        let out_cd_no_alt = s4_only.evaluate_universe(
            &[long_sol.clone(), short_avax.clone()],
            &bars,
            &HashMap::new(),
            &[cd_avax],
        );
        assert!(out_cd_no_alt.carry_partner_by_asset.is_empty());
        assert_eq!(out_cd_no_alt.s4_gross_weight, 0.0);

        // 2. S1-active asset (102 core-eligible with S1 signal; 101 & 103 event-only Tier-1) is
        //    excluded from fresh carry pairing and falls back cleanly to 101 <-> 103.
        let mut s1_long = long_sol.clone();
        s1_long.is_core_eligible = false;
        let mut s1_alt = short_link.clone();
        s1_alt.is_core_eligible = false;
        let s1_s4_engine = SignalEngine::new(AllocatorConfig {
            s1_carry_mom_budget: 0.25,
            s2_trend_breakout_budget: 0.0,
            s3_event_reversion_budget: 0.0,
            chop_carry_rv: crate::chop_carry_rv::ChopCarryRvConfig {
                enable_chop_carry_rv: false,
                ..Default::default()
            },
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                max_pairs: 1,
                ..Default::default()
            },
            ..Default::default()
        });
        let out_s1_block = s1_s4_engine.evaluate_universe(
            &[s1_long.clone(), short_avax.clone(), s1_alt],
            &bars,
            &HashMap::new(),
            &[],
        );
        assert_eq!(out_s1_block.carry_partner_by_asset.get(&101), Some(&103));
        assert_eq!(out_s1_block.carry_partner_by_asset.get(&103), Some(&101));
        assert!(!out_s1_block.carry_partner_by_asset.contains_key(&102));

        let out_s1_no_alt = s1_s4_engine.evaluate_universe(
            &[s1_long, short_avax.clone()],
            &bars,
            &HashMap::new(),
            &[],
        );
        assert!(out_s1_no_alt.carry_partner_by_asset.is_empty());
        assert_eq!(out_s1_no_alt.s4_gross_weight, 0.0);

        // 3. S2-active asset (102 trending strongly up; 101 & 103 flat) is excluded from fresh
        //    carry pairing, falling back to 101 <-> 103 and emitting zero orphans when alone.
        let mut avax_trend = build_trend_bars(102, 25.0, 0.015, 25, 2.5);
        for b in &mut avax_trend {
            b.funding_rate = 0.0020;
        }
        let mut s2_short_avax = short_avax;
        s2_short_avax.mark_price = avax_trend.last().unwrap().close * 1.02;
        s2_short_avax.oracle_price = s2_short_avax.mark_price;
        s2_short_avax.prev_day_price = 25.0;
        let mut s2_bars = bars;
        s2_bars.insert(102, avax_trend);

        let s2_s4_engine = SignalEngine::new(AllocatorConfig {
            s1_carry_mom_budget: 0.0,
            s2_trend_breakout_budget: 0.35,
            s3_event_reversion_budget: 0.0,
            chop_carry_rv: crate::chop_carry_rv::ChopCarryRvConfig {
                enable_chop_carry_rv: false,
                ..Default::default()
            },
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                max_pairs: 1,
                ..Default::default()
            },
            ..Default::default()
        });
        let out_s2_block = s2_s4_engine.evaluate_universe(
            &[long_sol.clone(), s2_short_avax.clone(), short_link],
            &s2_bars,
            &HashMap::new(),
            &[],
        );
        assert_eq!(out_s2_block.carry_partner_by_asset.get(&101), Some(&103));
        assert_eq!(out_s2_block.carry_partner_by_asset.get(&103), Some(&101));
        assert!(!out_s2_block.carry_partner_by_asset.contains_key(&102));
        let avax_s2_sig = out_s2_block
            .signals
            .iter()
            .find(|s| s.asset_id == 102)
            .unwrap();
        assert!(avax_s2_sig.w_s2_trend_breakout.abs() > 0.0);

        let out_s2_no_alt = s2_s4_engine.evaluate_universe(
            &[long_sol, s2_short_avax],
            &s2_bars,
            &HashMap::new(),
            &[],
        );
        assert!(out_s2_no_alt.carry_partner_by_asset.is_empty());
        assert_eq!(out_s2_no_alt.s4_gross_weight, 0.0);
    }

    #[test]
    fn test_s4_held_carry_legs_zero_s1_s2_s3_during_retention_and_exit() {
        let t0 = 1_700_000_000_000_i64;
        let hour = 3_600_000_i64;

        // Build bars that trigger strong S1 + S2 + non-carry S3 on 101 and 102 while keeping
        // neutral breadth (~0.5) via 103 & 104 so neither long nor short is regime-blocked.
        // Note: 101 uptrend + +8% live spike triggers S1>0, S2>0, and S3<0 simultaneously without
        // triggering downward-flush zeroing; 102 uptrend + flat mark triggers S2>0 (and S1).
        let mut sol_bars = build_trend_bars(101, 150.0, 0.015, 25, 2.5);
        for b in &mut sol_bars {
            b.funding_rate = -0.00050;
        }
        let mut avax_bars = build_trend_bars(102, 30.0, 0.015, 25, 2.5);
        for b in &mut avax_bars {
            b.funding_rate = 0.00110;
        }
        let btc_bars = build_trend_bars(103, 90_000.0, -0.010, 25, 1.0);
        let eth_bars = build_trend_bars(104, 3_000.0, -0.010, 25, 1.0);

        let mut sol = sample_asset(
            101,
            "SOL",
            sol_bars.last().unwrap().close * 1.08,
            150.0,
            -0.00050,
            30_000_000.0,
        );
        sol.open_interest_usdc = 25_000_000.0;
        sol.updated_at_ms = t0 + 4 * hour;

        let mut avax = sample_asset(
            102,
            "AVAX",
            avax_bars.last().unwrap().close * 1.02,
            30.0,
            0.00110,
            28_000_000.0,
        );
        avax.open_interest_usdc = 22_000_000.0;
        avax.updated_at_ms = t0 + 4 * hour;

        let btc = sample_asset(
            103,
            "BTC",
            btc_bars.last().unwrap().close,
            90_000.0,
            0.00001,
            80_000_000.0,
        );
        let eth = sample_asset(
            104,
            "ETH",
            eth_bars.last().unwrap().close,
            3_000.0,
            0.00001,
            60_000_000.0,
        );

        let mut bars = HashMap::new();
        bars.insert(101, sol_bars.clone());
        bars.insert(102, avax_bars.clone());
        bars.insert(103, btc_bars);
        bars.insert(104, eth_bars);

        let combined_cfg = AllocatorConfig {
            s1_carry_mom_budget: 0.45,
            s2_trend_breakout_budget: 0.35,
            s3_event_reversion_budget: 0.20,
            s3_strict_admission_enabled: false,
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                enabled: true,
                budget: 0.15,
                max_pairs: 1,
                ..Default::default()
            },
            ..Default::default()
        };

        // Sanity check: without held carry flags, S1/S2/S3 are genuinely active on 101 and 102.
        let unheld_check = SignalEngine::new(AllocatorConfig {
            carry_sleeve: crate::carry_sleeve::CarrySleeveConfig {
                enabled: false,
                ..combined_cfg.carry_sleeve
            },
            ..combined_cfg.clone()
        })
        .evaluate_cycle_with_portfolio_context(
            &[sol.clone(), avax.clone(), btc.clone(), eth.clone()],
            &bars,
            &HashMap::new(),
            &[],
            &PortfolioCycleContext {
                now_ms: Some(t0 + 4 * hour),
                ..Default::default()
            },
        );
        let raw_101 = unheld_check
            .signals
            .iter()
            .find(|s| s.asset_id == 101)
            .unwrap();
        let raw_102 = unheld_check
            .signals
            .iter()
            .find(|s| s.asset_id == 102)
            .unwrap();
        assert!(raw_101.w_s1_carry_mom.abs() > 0.0 || raw_101.w_s2_trend_breakout.abs() > 0.0);
        assert!(raw_101.w_s3_event_reversion.abs() > 0.0);
        assert!(raw_102.w_s1_carry_mom.abs() > 0.0 || raw_102.w_s2_trend_breakout.abs() > 0.0);

        // 1. Retention under strong S1/S2/S3 signals: held CARRY_PAIR legs keep zero S1/S2/non-carry S3
        //    weights and exact equal-magnitude carry weights without ACTION_REDUCE or sign flip.
        let engine = SignalEngine::new(combined_cfg);
        let held = HashMap::from([
            (
                101,
                HeldPositionContext {
                    current_weight: 0.075,
                    unrealized_pnl_pct: 0.012,
                    opened_at_ms: t0,
                    is_carry_pair: true,
                    carry_entry_spread_bps: 16.0,
                    ..Default::default()
                },
            ),
            (
                102,
                HeldPositionContext {
                    current_weight: -0.075,
                    unrealized_pnl_pct: -0.012,
                    opened_at_ms: t0,
                    is_carry_pair: true,
                    carry_entry_spread_bps: 16.0,
                    ..Default::default()
                },
            ),
        ]);
        let out_retain = engine.evaluate_cycle_with_portfolio_context(
            &[sol.clone(), avax.clone(), btc.clone(), eth.clone()],
            &bars,
            &held,
            &[],
            &PortfolioCycleContext {
                now_ms: Some(t0 + 4 * hour),
                ..Default::default()
            },
        );
        let ret_101 = out_retain
            .signals
            .iter()
            .find(|s| s.asset_id == 101)
            .unwrap();
        let ret_102 = out_retain
            .signals
            .iter()
            .find(|s| s.asset_id == 102)
            .unwrap();
        assert_eq!(ret_101.event_trigger.as_deref(), Some(TRIGGER_CARRY_PAIR));
        assert_eq!(ret_102.event_trigger.as_deref(), Some(TRIGGER_CARRY_PAIR));
        assert_eq!(ret_101.w_s1_carry_mom, 0.0);
        assert_eq!(ret_101.w_s2_trend_breakout, 0.0);
        assert_eq!(ret_102.w_s1_carry_mom, 0.0);
        assert_eq!(ret_102.w_s2_trend_breakout, 0.0);
        assert!((ret_101.target_weight - 0.075).abs() < 1e-6);
        assert!((ret_102.target_weight - (-0.075)).abs() < 1e-6);
        assert_eq!(ret_101.rebalance_action, ACTION_HOLD);
        assert_eq!(ret_102.rebalance_action, ACTION_HOLD);
        assert_ne!(ret_101.rebalance_action, ACTION_REDUCE);
        assert_ne!(ret_102.rebalance_action, ACTION_REDUCE);

        // 2. Pair exit (spread compressed to 0.0 bps < 0.50 * 16.0) while S1/S2/S3 remain active:
        //    BOTH legs must zero S1/S2/S3 and emit ACTION_CLOSE (never ACTION_REDUCE or HOLD).
        sol.funding_rate_hourly = 0.00001;
        avax.funding_rate_hourly = 0.00001;
        sol.updated_at_ms = t0 + 8 * hour;
        avax.updated_at_ms = t0 + 8 * hour;
        for b in &mut sol_bars {
            b.funding_rate = 0.00001;
        }
        for b in &mut avax_bars {
            b.funding_rate = 0.00001;
        }
        bars.insert(101, sol_bars);
        bars.insert(102, avax_bars);

        let out_exit = engine.evaluate_cycle_with_portfolio_context(
            &[sol, avax, btc, eth],
            &bars,
            &held,
            &[],
            &PortfolioCycleContext {
                now_ms: Some(t0 + 8 * hour),
                ..Default::default()
            },
        );
        let exit_101 = out_exit.signals.iter().find(|s| s.asset_id == 101).unwrap();
        let exit_102 = out_exit.signals.iter().find(|s| s.asset_id == 102).unwrap();
        assert_eq!(exit_101.target_weight, 0.0);
        assert_eq!(exit_102.target_weight, 0.0);
        assert_eq!(exit_101.w_s1_carry_mom, 0.0);
        assert_eq!(exit_101.w_s2_trend_breakout, 0.0);
        assert_eq!(exit_101.w_s3_event_reversion, 0.0);
        assert_eq!(exit_102.w_s1_carry_mom, 0.0);
        assert_eq!(exit_102.w_s2_trend_breakout, 0.0);
        assert_eq!(exit_102.w_s3_event_reversion, 0.0);
        assert_eq!(exit_101.rebalance_action, ACTION_CLOSE);
        assert_eq!(exit_102.rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_v3_signal_engine_isolates_s5_tradfi_from_crypto_s1_s4_and_tracks_s5_gross_weight() {
        let step_ms = 4 * 3_600_000_i64;
        // Shift t0 back 2 days so bar 60 closes on Wednesday 22:13 UTC (not Friday 22:13 UTC weekend)
        let t0 = 1_700_000_000_000_i64 - 2 * 86_400_000;
        let mk_bars = |asset_id: i64, closes: &[f64], half_range: f64, fr: f64| -> Vec<OhlcvBar> {
            closes
                .iter()
                .enumerate()
                .map(|(i, &c)| {
                    let open = if i == 0 { c } else { closes[i - 1] };
                    OhlcvBar {
                        id: (i + 1) as i64,
                        asset_id,
                        timeframe: "4h".to_string(),
                        timestamp_ms: t0 + (i as i64) * step_ms,
                        open,
                        high: open.max(c) * (1.0 + half_range),
                        low: open.min(c) * (1.0 - half_range),
                        close: c,
                        volume: 200_000.0,
                        funding_rate: fr,
                        created_at_ms: 0,
                        updated_at_ms: 0,
                    }
                })
                .collect()
        };
        let mk_a = |id: i64, coin: &str, px: f64, tick: f64, fr: f64| ExchangeAsset {
            id,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            asset_index: id as u32,
            sz_decimals: 3,
            tick_size: tick,
            lot_step_size: 0.001,
            max_leverage: 20.0,
            mark_price: px,
            mid_price: px,
            oracle_price: px,
            funding_rate_hourly: fr,
            day_volume_usdc: 40_000_000.0,
            open_interest_usdc: 20_000_000.0,
            prev_day_price: px,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: t0,
            updated_at_ms: t0 + 59 * step_ms,
        };

        // Bearish crypto universe (BTC/ETH/SOL/AVAX trending down -> BearContraction blocks crypto longs)
        let mut btc_c = vec![100_000.0];
        let mut eth_c = vec![3_500.0];
        let mut sol_c = vec![180.0];
        let mut avax_c = vec![40.0];
        // Inverse-BTC xyz:BRENTOIL (negative BTC beta) + low-vol xyz:EUR (16bps ATR) + xyz:NVDA (dip in 7d uptrend)
        let mut oil_c = vec![70.0];
        let mut eur_c = vec![1.10];
        let mut nvda_c = vec![100.0];
        for i in 1..60 {
            let btc_r: f64 = if i % 3 == 0 { 0.008 } else { -0.012 };
            btc_c.push(*btc_c.last().unwrap() * btc_r.exp());
            eth_c.push(*eth_c.last().unwrap() * (btc_r * 1.1).exp());
            sol_c.push(*sol_c.last().unwrap() * (btc_r * 1.2).exp());
            avax_c.push(*avax_c.last().unwrap() * (btc_r * 1.15).exp());
            oil_c.push(*oil_c.last().unwrap() * (-0.30 * btc_r).exp());
            let eur_step = if i >= 54 { -0.001 } else { 0.0002 };
            eur_c.push(*eur_c.last().unwrap() * (1.0 + eur_step));
            let nvda_step = if i >= 54 { -0.004 } else { 0.003 };
            nvda_c.push(*nvda_c.last().unwrap() * (1.0 + nvda_step));
        }

        let crypto_assets = vec![
            mk_a(1, "BTC", *btc_c.last().unwrap(), 1.0, 0.00001),
            mk_a(2, "ETH", *eth_c.last().unwrap(), 0.1, 0.00001),
            mk_a(3, "SOL", *sol_c.last().unwrap(), 0.01, 0.00001),
            mk_a(4, "AVAX", *avax_c.last().unwrap(), 0.01, 0.00001),
        ];
        let tradfi_assets = vec![
            mk_a(101, "xyz:NVDA", *nvda_c.last().unwrap(), 0.01, -0.00012),
            mk_a(102, "xyz:BRENTOIL", *oil_c.last().unwrap(), 0.01, -0.00008),
            mk_a(103, "xyz:EUR", *eur_c.last().unwrap(), 0.0001, -0.00006),
        ];
        let mut all_assets = crypto_assets.clone();
        all_assets.extend(tradfi_assets);

        let mut bars = HashMap::new();
        bars.insert(1, mk_bars(1, &btc_c, 0.008, 0.00001));
        bars.insert(2, mk_bars(2, &eth_c, 0.008, 0.00001));
        bars.insert(3, mk_bars(3, &sol_c, 0.008, 0.00001));
        bars.insert(4, mk_bars(4, &avax_c, 0.008, 0.00001));
        bars.insert(101, mk_bars(101, &nvda_c, 0.007, -0.00012));
        bars.insert(102, mk_bars(102, &oil_c, 0.007, -0.00008));
        bars.insert(103, mk_bars(103, &eur_c, 0.0008, -0.00006)); // 16 bps ATR

        let mut cfg = AllocatorConfig {
            enable_breadth_regime_gate: true,
            enable_beta_neutralization: false,
            enable_regime_budget_multipliers: false,
            corr_cluster_max_corr_threshold: 0.75,
            corr_cluster_max_same_side: 2,
            ..AllocatorConfig::default()
        };
        cfg.tradfi_sleeve.enabled = true;
        cfg.tradfi_sleeve.budget = 0.20;
        cfg.tradfi_sleeve.max_positions = 4;
        cfg.tradfi_sleeve.signal_mode = crate::TradFiSignalMode::PullbackCarry;

        let engine = SignalEngine::new(cfg.clone());
        let out_combined = engine.evaluate_universe(&all_assets, &bars, &HashMap::new(), &[]);
        let out_crypto_only = engine.evaluate_universe(&crypto_assets, &bars, &HashMap::new(), &[]);

        // Crypto breadth & eligible count must be unaffected by HIP-3 TradFi assets
        assert_eq!(
            out_combined.breadth.eligible_coin_count,
            out_crypto_only.breadth.eligible_coin_count
        );
        assert!(
            (out_combined.breadth.market_breadth_bull
                - out_crypto_only.breadth.market_breadth_bull)
                .abs()
                < 1e-9
        );

        // S5 gross weight is positive and strictly separated from S3/S4
        assert!(
            out_combined.s5_gross_weight > 0.10,
            "Expected positive s5_gross_weight, got {}",
            out_combined.s5_gross_weight
        );
        assert_eq!(
            out_combined.s3_gross_weight,
            out_crypto_only.s3_gross_weight
        );
        assert_eq!(
            out_combined.s4_gross_weight,
            out_crypto_only.s4_gross_weight
        );

        let sig_nvda = out_combined
            .signals
            .iter()
            .find(|s| s.asset_id == 101)
            .unwrap();
        let sig_oil = out_combined
            .signals
            .iter()
            .find(|s| s.asset_id == 102)
            .unwrap();
        let sig_eur = out_combined
            .signals
            .iter()
            .find(|s| s.asset_id == 103)
            .unwrap();
        assert_eq!(sig_nvda.w_s1_carry_mom, 0.0);
        assert_eq!(sig_nvda.w_s2_trend_breakout, 0.0);
        assert!(sig_nvda.target_weight > 0.0);
        assert_eq!(
            sig_nvda.event_trigger.as_deref(),
            Some(TRIGGER_TRADFI_REV_CARRY)
        );
        assert!(
            sig_oil.market_beta < -0.10,
            "xyz:BRENTOIL must preserve negative BTC beta on SignalCycleOutput, got {}",
            sig_oil.market_beta
        );
        assert!(
            sig_eur.target_weight > 0.0,
            "xyz:EUR (16bps ATR) must pass quality and open via S5"
        );

        // Disabling tradfi_sleeve zeroes S5 and cleanly emits ACTION_CLOSE for held xyz positions
        cfg.tradfi_sleeve.enabled = false;
        let engine_off = SignalEngine::new(cfg);
        let mut held_xyz = HashMap::new();
        held_xyz.insert(101, 0.08);
        let out_off = engine_off.evaluate_universe(&all_assets, &bars, &held_xyz, &[]);
        assert_eq!(out_off.s5_gross_weight, 0.0);
        let close_nvda = out_off.signals.iter().find(|s| s.asset_id == 101).unwrap();
        assert_eq!(close_nvda.target_weight, 0.0);
        assert_eq!(close_nvda.rebalance_action, ACTION_CLOSE);
    }

    #[test]
    fn test_v3_signal_engine_tradfi_held_weekend_and_deadband_hysteresis() {
        let step_ms = 4 * 3_600_000_i64;
        let wed_t0 = 1_699_401_600_000_i64; // Wed Nov 08 2023 00:00 UTC
        let sat_noon_ms = 1_700_308_800_000_i64; // Sat Nov 18 2023 12:00 UTC
        let wed_eval_ms = wed_t0 + 50 * step_ms;

        let mk_bars = |asset_id: i64, closes: &[f64], fr: f64| -> Vec<OhlcvBar> {
            closes
                .iter()
                .enumerate()
                .map(|(i, &c)| {
                    let open = if i == 0 { c } else { closes[i - 1] };
                    OhlcvBar {
                        id: (i + 1) as i64,
                        asset_id,
                        timeframe: "4h".to_string(),
                        timestamp_ms: wed_t0 + (i as i64) * step_ms,
                        open,
                        high: open.max(c) * 1.005,
                        low: open.min(c) * 0.995,
                        close: c,
                        volume: 200_000.0,
                        funding_rate: fr,
                        created_at_ms: 0,
                        updated_at_ms: 0,
                    }
                })
                .collect()
        };
        let mk_a = |id: i64, coin: &str, px: f64, fr: f64| ExchangeAsset {
            id,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            asset_index: id as u32,
            sz_decimals: 3,
            tick_size: 0.01,
            lot_step_size: 0.001,
            max_leverage: 20.0,
            mark_price: px,
            mid_price: px,
            oracle_price: px,
            funding_rate_hourly: fr,
            day_volume_usdc: 40_000_000.0,
            open_interest_usdc: 20_000_000.0,
            prev_day_price: px,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: wed_t0,
            updated_at_ms: wed_eval_ms,
        };

        let mut strong_c: Vec<f64> = (0..50).map(|i| 100.0 + (i as f64) * 0.25).collect();
        let peak = strong_c[43];
        for (i, px) in strong_c.iter_mut().enumerate().skip(44) {
            *px = peak * (1.0 - 0.02 * ((i - 43) as f64 / 6.0));
        }
        let mut mild_c = Vec::with_capacity(50);
        let mut mpx = 100.0;
        for i in 0..50 {
            let jitter = if i % 2 == 0 { 0.0040 } else { -0.00382 };
            mpx *= 1.0 + jitter;
            mild_c.push(mpx);
        }

        let btc = mk_a(1, "BTC", *strong_c.last().unwrap(), 0.00001);
        let nvda_fresh = mk_a(101, "xyz:NVDA", *strong_c.last().unwrap(), -0.00012);
        let gold_held = mk_a(102, "xyz:GOLD", *mild_c.last().unwrap(), 0.0000125);
        let slv_fresh_weak = mk_a(103, "xyz:SLV", *mild_c.last().unwrap(), 0.0000125);

        let mut bars = HashMap::new();
        bars.insert(1, mk_bars(1, &strong_c, 0.00001));
        bars.insert(101, mk_bars(101, &strong_c, -0.00012));
        bars.insert(102, mk_bars(102, &mild_c, 0.0000125));
        bars.insert(103, mk_bars(103, &mild_c, 0.0000125));

        let mut cfg = AllocatorConfig {
            enable_breadth_regime_gate: false,
            enable_beta_neutralization: false,
            ..AllocatorConfig::default()
        };
        cfg.tradfi_sleeve.enabled = true;
        cfg.tradfi_sleeve.budget = 0.12;
        cfg.tradfi_sleeve.max_positions = 3;

        let engine = SignalEngine::new(cfg);
        let held = HashMap::from([(
            102,
            HeldPositionContext {
                current_weight: 0.04,
                unrealized_pnl_pct: 0.002,
                ..Default::default()
            },
        )]);

        // Weekday cycle: held xyz:GOLD passes hold_min (0.06) while weak fresh xyz:SLV fails entry_min (0.20)
        let out_wkday = engine.evaluate_cycle_with_portfolio_context(
            &[
                btc.clone(),
                nvda_fresh.clone(),
                gold_held.clone(),
                slv_fresh_weak.clone(),
            ],
            &bars,
            &held,
            &[],
            &PortfolioCycleContext {
                now_ms: Some(wed_eval_ms),
                ..Default::default()
            },
        );
        let sig_gold_wkday = out_wkday
            .signals
            .iter()
            .find(|s| s.asset_id == 102)
            .unwrap();
        let sig_slv_wkday = out_wkday
            .signals
            .iter()
            .find(|s| s.asset_id == 103)
            .unwrap();
        let sig_nvda_wkday = out_wkday
            .signals
            .iter()
            .find(|s| s.asset_id == 101)
            .unwrap();
        assert!(sig_gold_wkday.target_weight > 0.0);
        assert_eq!(sig_slv_wkday.target_weight, 0.0);
        assert!(sig_nvda_wkday.target_weight > 0.0);

        // Weekend cycle (Sat 12:00 UTC): fresh xyz:NVDA blocked, held xyz:GOLD retained!
        let out_wknd = engine.evaluate_cycle_with_portfolio_context(
            &[btc, nvda_fresh, gold_held, slv_fresh_weak],
            &bars,
            &held,
            &[],
            &PortfolioCycleContext {
                now_ms: Some(sat_noon_ms),
                ..Default::default()
            },
        );
        let sig_nvda_wknd = out_wknd.signals.iter().find(|s| s.asset_id == 101).unwrap();
        let sig_gold_wknd = out_wknd.signals.iter().find(|s| s.asset_id == 102).unwrap();
        assert_eq!(sig_nvda_wknd.target_weight, 0.0);
        assert!(sig_gold_wknd.target_weight > 0.0);
    }

    #[test]
    fn test_pure_crypto_bit_identical_with_mid_window_xyz_listing_when_s5_disabled() {
        let mut cfg_map = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1Diversified.apply_to(&mut cfg_map);
        let engine = SignalEngine::from_config_map(&cfg_map);
        assert!(!engine.config.tradfi_sleeve.enabled);
        assert!((engine.config.corr_cluster_max_corr_threshold - 0.75).abs() < 1e-9);

        let step_ms = 4 * 3_600_000_i64;
        let t0 = 1_766_260_800_000_i64;
        let total_bars = 36_usize;

        let mk_series = |id: i64, start_px: f64, drift: f64, amp: f64, fr: f64, offset: usize| {
            let mut bars = Vec::with_capacity(total_bars - offset);
            let mut px = start_px;
            for i in offset..total_bars {
                let wave = ((i as f64) * 0.45 + (id as f64)).sin() * amp;
                let open = px;
                px = (px * (1.0 + drift + wave)).max(0.1);
                bars.push(OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: t0 + (i as i64) * step_ms,
                    open,
                    high: open.max(px) * 1.008,
                    low: open.min(px) * 0.992,
                    close: px,
                    volume: 250_000.0,
                    funding_rate: fr,
                    created_at_ms: t0 + (i as i64) * step_ms,
                    updated_at_ms: t0 + (i as i64) * step_ms,
                });
            }
            bars
        };

        let crypto_specs = [
            (1_i64, "BTC", 90_000.0, 0.002, 0.015, 0.00001),
            (2_i64, "ETH", 3_200.0, 0.003, 0.018, 0.00002),
            (3_i64, "SOL", 180.0, 0.004, 0.022, -0.00008),
            (4_i64, "AVAX", 40.0, 0.0035, 0.021, -0.00005),
            (5_i64, "LINK", 18.0, -0.001, 0.019, 0.00015),
        ];
        let mut all_crypto_bars = HashMap::new();
        for &(id, _, px0, drift, amp, fr) in &crypto_specs {
            all_crypto_bars.insert(id, mk_series(id, px0, drift, amp, fr, 0));
        }
        // xyz:EUR lists mid-window at bar 17 with non-zero funding and slightly newer timestamp
        let xyz_bars = mk_series(101, 1.10, -0.002, 0.001, -0.00020, 17);

        let mut cache_crypto = BarCloseCache::new();
        let mut cache_mixed = BarCloseCache::new();

        for bar_idx in 10..total_bars {
            let mut crypto_assets = Vec::new();
            let mut bars_crypto_slice = HashMap::new();
            for &(id, coin, _, _, _, fr) in &crypto_specs {
                let slice = &all_crypto_bars[&id][..=bar_idx];
                let last_b = slice.last().unwrap();
                crypto_assets.push(sample_asset(
                    id,
                    coin,
                    last_b.close,
                    slice[0].close,
                    fr,
                    40_000_000.0,
                ));
                bars_crypto_slice.insert(id, slice.to_vec());
            }

            let mut mixed_assets = crypto_assets.clone();
            let mut bars_mixed_slice = bars_crypto_slice.clone();
            if bar_idx >= 17 {
                let xyz_slice = &xyz_bars[..=(bar_idx - 17)];
                let last_xyz = xyz_slice.last().unwrap();
                let mut eur = sample_asset(
                    101,
                    "xyz:EUR",
                    last_xyz.close,
                    xyz_slice[0].close,
                    -0.00020,
                    25_000_000.0,
                );
                // Intentionally set newer updated_at_ms on xyz:EUR to ensure cycle_now_ms doesn't drift
                eur.updated_at_ms = last_xyz.timestamp_ms + 7_200_000;
                mixed_assets.push(eur);
                bars_mixed_slice.insert(101, xyz_slice.to_vec());
            }

            let out_crypto = engine.evaluate_universe_with_cache(
                &crypto_assets,
                &bars_crypto_slice,
                &HashMap::new(),
                &[],
                &mut cache_crypto,
            );
            let out_mixed = engine.evaluate_universe_with_cache(
                &mixed_assets,
                &bars_mixed_slice,
                &HashMap::new(),
                &[],
                &mut cache_mixed,
            );

            assert_eq!(
                out_mixed.s1_gross_weight, out_crypto.s1_gross_weight,
                "bar {bar_idx}"
            );
            assert_eq!(
                out_mixed.s2_gross_weight, out_crypto.s2_gross_weight,
                "bar {bar_idx}"
            );
            assert_eq!(
                out_mixed.s3_gross_weight, out_crypto.s3_gross_weight,
                "bar {bar_idx}"
            );
            assert_eq!(
                out_mixed.s4_gross_weight, out_crypto.s4_gross_weight,
                "bar {bar_idx}"
            );
            assert_eq!(out_mixed.s5_gross_weight, 0.0, "bar {bar_idx}");
            assert_eq!(
                out_mixed.total_gross_weight, out_crypto.total_gross_weight,
                "bar {bar_idx}"
            );
            assert_eq!(
                out_mixed.total_net_weight, out_crypto.total_net_weight,
                "bar {bar_idx}"
            );
            assert_eq!(
                out_mixed.breadth.market_breadth_bull, out_crypto.breadth.market_breadth_bull,
                "bar {bar_idx}"
            );
            assert_eq!(
                out_mixed.breadth.eligible_coin_count, out_crypto.breadth.eligible_coin_count,
                "bar {bar_idx}"
            );
            for sig_c in &out_crypto.signals {
                let sig_m = out_mixed
                    .signals
                    .iter()
                    .find(|s| s.asset_id == sig_c.asset_id)
                    .unwrap();
                assert_eq!(
                    sig_m.target_weight, sig_c.target_weight,
                    "bar {bar_idx} id={}",
                    sig_c.asset_id
                );
                assert_eq!(
                    sig_m.w_s1_carry_mom, sig_c.w_s1_carry_mom,
                    "bar {bar_idx} id={}",
                    sig_c.asset_id
                );
                assert_eq!(
                    sig_m.rebalance_action, sig_c.rebalance_action,
                    "bar {bar_idx} id={}",
                    sig_c.asset_id
                );
            }
            if bar_idx >= 17 {
                let sig_eur = out_mixed
                    .signals
                    .iter()
                    .find(|s| s.asset_id == 101)
                    .unwrap();
                assert_eq!(sig_eur.target_weight, 0.0);
                assert_eq!(sig_eur.rebalance_action, ACTION_HOLD);
            }
        }
    }

    #[test]
    fn test_tradfi_corr_map_isolated_from_crypto_when_s5_enabled() {
        let mut cfg_crypto_map = ConfigMap::from_defaults();
        aegis_core::StrategyProfile::V3MedS1Diversified.apply_to(&mut cfg_crypto_map);
        let engine_crypto = SignalEngine::from_config_map(&cfg_crypto_map);

        let mut cfg_mixed = engine_crypto.config.clone();
        cfg_mixed.tradfi_sleeve.enabled = true;
        cfg_mixed.tradfi_sleeve.budget = 0.12;
        cfg_mixed.tradfi_sleeve.max_positions = 3;
        let engine_mixed = SignalEngine::new(cfg_mixed);

        let step_ms = 4 * 3_600_000_i64;
        let t0 = 1_766_260_800_000_i64;
        let total_bars = 36_usize;

        let mk_series = |id: i64,
                         start_px: f64,
                         drift: f64,
                         amp: f64,
                         fr: f64,
                         offset: usize,
                         ts_shift: i64| {
            let mut bars = Vec::with_capacity(total_bars - offset);
            let mut px = start_px;
            for i in offset..total_bars {
                let wave = ((i as f64) * 0.45 + (id as f64)).sin() * amp;
                let open = px;
                px = (px * (1.0 + drift + wave)).max(0.1);
                let ts = t0 + (i as i64) * step_ms + ts_shift;
                bars.push(OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: id,
                    timeframe: "4h".to_string(),
                    timestamp_ms: ts,
                    open,
                    high: open.max(px) * 1.008,
                    low: open.min(px) * 0.992,
                    close: px,
                    volume: 250_000.0,
                    funding_rate: fr,
                    created_at_ms: ts,
                    updated_at_ms: ts,
                });
            }
            bars
        };

        let crypto_specs = [
            (1_i64, "BTC", 90_000.0, 0.002, 0.015, 0.00001),
            (2_i64, "ETH", 3_200.0, 0.003, 0.018, 0.00002),
            (3_i64, "SOL", 180.0, 0.004, 0.022, -0.00008),
            (4_i64, "AVAX", 40.0, 0.0035, 0.021, -0.00005),
        ];
        let mut all_crypto_bars = HashMap::new();
        for &(id, _, px0, drift, amp, fr) in &crypto_specs {
            all_crypto_bars.insert(id, mk_series(id, px0, drift, amp, fr, 0, 0));
        }
        let eur_bars = mk_series(101, 1.10, 0.002, 0.004, -0.0001, 17, 3_600_000);
        // Slightly newer bar timestamp on TradFi pair to prove crypto corr_cache_ts_ms ignores it
        let gold_bars = mk_series(102, 2_300.0, 0.0025, 0.006, -0.0001, 17, 3_600_000);

        let mut cache_crypto = BarCloseCache::new();
        let mut cache_mixed = BarCloseCache::new();

        for bar_idx in 16..total_bars {
            let mut crypto_assets = Vec::new();
            let mut bars_crypto_slice = HashMap::new();
            for &(id, coin, _, _, _, fr) in &crypto_specs {
                let slice = &all_crypto_bars[&id][..=bar_idx];
                let last_b = slice.last().unwrap();
                crypto_assets.push(sample_asset(
                    id,
                    coin,
                    last_b.close,
                    slice[0].close,
                    fr,
                    40_000_000.0,
                ));
                bars_crypto_slice.insert(id, slice.to_vec());
            }

            let mut mixed_assets = crypto_assets.clone();
            let mut bars_mixed_slice = bars_crypto_slice.clone();
            if bar_idx >= 17 {
                let eur_slice = &eur_bars[..=(bar_idx - 17)];
                let gold_slice = &gold_bars[..=(bar_idx - 17)];
                mixed_assets.push(sample_asset(
                    101,
                    "xyz:EUR",
                    eur_slice.last().unwrap().close,
                    eur_slice[0].close,
                    -0.0001,
                    25_000_000.0,
                ));
                mixed_assets.push(sample_asset(
                    102,
                    "xyz:GOLD",
                    gold_slice.last().unwrap().close,
                    gold_slice[0].close,
                    -0.0001,
                    25_000_000.0,
                ));
                bars_mixed_slice.insert(101, eur_slice.to_vec());
                bars_mixed_slice.insert(102, gold_slice.to_vec());
            }

            let _ = engine_crypto.evaluate_universe_with_cache(
                &crypto_assets,
                &bars_crypto_slice,
                &HashMap::new(),
                &[],
                &mut cache_crypto,
            );
            let _ = engine_mixed.evaluate_universe_with_cache(
                &mixed_assets,
                &bars_mixed_slice,
                &HashMap::new(),
                &[],
                &mut cache_mixed,
            );

            assert_eq!(
                cache_mixed.corr_cache_ts_ms, cache_crypto.corr_cache_ts_ms,
                "bar {bar_idx}"
            );
            assert_eq!(
                cache_mixed.corr_cache_asset_ids, cache_crypto.corr_cache_asset_ids,
                "bar {bar_idx}"
            );
            assert_eq!(
                cache_mixed.corr_map.len(),
                cache_crypto.corr_map.len(),
                "bar {bar_idx}"
            );
            for (&pair, &v_c) in &cache_crypto.corr_map {
                let v_m = cache_mixed.corr_map[&pair];
                assert!(
                    (v_m - v_c).abs() < 1e-12,
                    "bar {bar_idx} pair {pair:?}: mixed={v_m} vs crypto={v_c}"
                );
            }
            assert!(cache_mixed
                .corr_map
                .keys()
                .all(|&(a, b)| a < 100 && b < 100));

            if bar_idx >= 29 {
                assert!(
                    !cache_mixed.tradfi_corr_map.is_empty(),
                    "TradFi corr map should populate once overlapping bars >= 12"
                );
                assert!(cache_mixed
                    .tradfi_corr_map
                    .keys()
                    .all(|&(a, b)| a >= 101 && b >= 101));
                assert_eq!(
                    (cache_mixed.tradfi_corr_cache_ts_ms - t0) % step_ms,
                    3_600_000
                );
                assert_eq!((cache_mixed.corr_cache_ts_ms - t0) % step_ms, 0);
            }
        }
    }
}
