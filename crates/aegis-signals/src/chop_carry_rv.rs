//! Sleeve 3 Chop Mode: Market-Neutral EMA24 Dispersion + Carry Relative-Value Pairs (`aegis-signals::chop_carry_rv`).
//!
//! Activates exclusively inside [`crate::breadth::MarketRegime::RotationalChop`] (`univ_er_12h <= 0.34`
//! with hysteresis exit `> 0.42`) when directional trend/momentum sleeves S1 & S2 are muted.
//! Ranks Tier-1 liquid perpetuals on demeaned 24h ATR-normalized dispersion and demeaned funding carry,
//! balances unequal retained chop legs first, and emits matched `(LONG, SHORT)` pairs tagged with
//! `TRIGGER_CHOP_CARRY_RV_PAIR` (`"CHOP_CARRY_RV_PAIR"`).

use crate::allocator::HeldPositionContext;
use crate::event_reversion::EventReversionMetrics;
use crate::features::CycleFeatureCache;
use aegis_core::{ConfigMap, CooldownAssetView, ExchangeAsset, ExecutionMode};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const TRIGGER_CHOP_CARRY_RV_PAIR: &str = "CHOP_CARRY_RV_PAIR";

/// Configuration for `RotationalChop` market-neutral EMA24 dispersion + funding carry pairs.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct ChopCarryRvConfig {
    #[serde(default = "default_true")]
    pub enable_chop_carry_rv: bool,
    #[serde(default = "default_execution_mode")]
    pub execution_mode: ExecutionMode,
    #[serde(default = "default_chop_er_enter")]
    pub chop_er_enter_threshold: f64,
    #[serde(default = "default_chop_er_exit")]
    pub chop_er_exit_threshold: f64,
    #[serde(default = "default_chop_coin_er24_max")]
    pub chop_coin_er24_max: f64,
    #[serde(default = "default_chop_carry_rv_budget")]
    pub chop_carry_rv_budget: f64,
    #[serde(default = "default_chop_leg_weight")]
    pub chop_leg_weight: f64,
    #[serde(default = "default_chop_disp_weight")]
    pub chop_disp_weight: f64,
    #[serde(default = "default_chop_carry_bonus_mult")]
    pub chop_carry_bonus_mult: f64,
    #[serde(default = "default_chop_min_leg_score")]
    pub chop_min_leg_score: f64,
    #[serde(default = "default_chop_min_pair_score")]
    pub chop_min_pair_score: f64,
    #[serde(default = "default_chop_max_pairs")]
    pub chop_max_pairs: usize,
    #[serde(default = "default_chop_max_adverse_funding_hourly")]
    pub chop_max_adverse_funding_hourly: f64,
    #[serde(default = "default_chop_mainnet_max_abs_funding_hourly")]
    pub chop_mainnet_max_abs_funding_hourly: f64,
    #[serde(default = "default_chop_mainnet_min_oi_usdc")]
    pub chop_mainnet_min_oi_usdc: f64,
    #[serde(default = "default_chop_testnet_min_oi_usdc")]
    pub chop_testnet_min_oi_usdc: f64,
    #[serde(default = "default_chop_min_max_leverage")]
    pub chop_min_max_leverage: f64,
    #[serde(default = "default_chop_max_hold_hours")]
    pub chop_max_hold_hours: f64,
    #[serde(default = "default_max_entry_oracle_deviation_pct")]
    pub max_entry_oracle_deviation_pct: f64,
    #[serde(default)]
    pub chop_max_oracle_basis_bps: f64,
    #[serde(default)]
    pub chop_max_mark_mid_bps: f64,
    #[serde(default)]
    pub chop_testnet_max_abs_funding_hourly: f64,
    #[serde(default)]
    pub chop_unhedged_max_hold_hours: f64,
}

fn default_true() -> bool {
    true
}

fn default_execution_mode() -> ExecutionMode {
    ExecutionMode::Testnet
}

fn default_chop_er_enter() -> f64 {
    0.34
}

fn default_chop_er_exit() -> f64 {
    0.42
}

fn default_chop_coin_er24_max() -> f64 {
    0.34
}

fn default_chop_carry_rv_budget() -> f64 {
    0.80
}

fn default_chop_leg_weight() -> f64 {
    0.20
}

fn default_chop_disp_weight() -> f64 {
    0.85
}

fn default_chop_carry_bonus_mult() -> f64 {
    2.20
}

fn default_chop_min_leg_score() -> f64 {
    0.90
}

fn default_chop_min_pair_score() -> f64 {
    2.10
}

fn default_chop_max_pairs() -> usize {
    2
}

fn default_chop_max_adverse_funding_hourly() -> f64 {
    0.00025
}

fn default_chop_mainnet_max_abs_funding_hourly() -> f64 {
    0.00060
}

fn default_chop_mainnet_min_oi_usdc() -> f64 {
    15_000_000.0
}

fn default_chop_testnet_min_oi_usdc() -> f64 {
    50_000.0
}

fn default_chop_min_max_leverage() -> f64 {
    10.0
}

fn default_chop_max_hold_hours() -> f64 {
    18.0
}

fn default_max_entry_oracle_deviation_pct() -> f64 {
    0.015
}

impl Default for ChopCarryRvConfig {
    fn default() -> Self {
        Self {
            enable_chop_carry_rv: true,
            execution_mode: ExecutionMode::Testnet,
            chop_er_enter_threshold: 0.34,
            chop_er_exit_threshold: 0.42,
            chop_coin_er24_max: 0.34,
            chop_carry_rv_budget: 0.80,
            chop_leg_weight: 0.20,
            chop_disp_weight: 0.85,
            chop_carry_bonus_mult: 2.20,
            chop_min_leg_score: 0.90,
            chop_min_pair_score: 2.10,
            chop_max_pairs: 2,
            chop_max_adverse_funding_hourly: 0.00025,
            chop_mainnet_max_abs_funding_hourly: 0.00060,
            chop_mainnet_min_oi_usdc: 15_000_000.0,
            chop_testnet_min_oi_usdc: 50_000.0,
            chop_min_max_leverage: 10.0,
            chop_max_hold_hours: 18.0,
            max_entry_oracle_deviation_pct: 0.015,
            chop_max_oracle_basis_bps: 0.0,
            chop_max_mark_mid_bps: 0.0,
            chop_testnet_max_abs_funding_hourly: 0.0,
            chop_unhedged_max_hold_hours: 0.0,
        }
    }
}

impl ChopCarryRvConfig {
    /// Builds [`ChopCarryRvConfig`] from a `ConfigMap`, clamping each parameter to safe bounds.
    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        let chop_er_enter_threshold = cfg
            .get_f64("chop_er_enter_threshold", 0.34)
            .clamp(0.05, 0.90);
        let chop_er_exit_threshold = cfg
            .get_f64("chop_er_exit_threshold", 0.42)
            .clamp(chop_er_enter_threshold, 0.95);
        Self {
            enable_chop_carry_rv: cfg.get_bool("enable_chop_carry_rv", true),
            execution_mode: cfg.execution_mode(),
            chop_er_enter_threshold,
            chop_er_exit_threshold,
            chop_coin_er24_max: cfg.get_f64("chop_coin_er24_max", 0.34).clamp(0.05, 1.0),
            chop_carry_rv_budget: cfg.get_f64("chop_carry_rv_budget", 0.80).clamp(0.0, 2.50),
            chop_leg_weight: cfg.get_f64("chop_leg_weight", 0.20).clamp(0.01, 0.50),
            chop_disp_weight: cfg.get_f64("chop_disp_weight", 0.85).clamp(0.0, 5.0),
            chop_carry_bonus_mult: cfg.get_f64("chop_carry_bonus_mult", 2.20).clamp(0.0, 10.0),
            chop_min_leg_score: cfg.get_f64("chop_min_leg_score", 0.90).clamp(0.0, 5.0),
            chop_min_pair_score: cfg.get_f64("chop_min_pair_score", 2.10).clamp(0.0, 10.0),
            chop_max_pairs: cfg.get_usize("chop_max_pairs", 2).clamp(1, 6),
            chop_max_adverse_funding_hourly: cfg
                .get_f64("chop_max_adverse_funding_hourly", 0.00025)
                .clamp(0.0, 0.01),
            chop_mainnet_max_abs_funding_hourly: cfg
                .get_f64("chop_mainnet_max_abs_funding_hourly", 0.00060)
                .clamp(0.00005, 0.02),
            chop_mainnet_min_oi_usdc: cfg
                .get_f64("chop_mainnet_min_oi_usdc", 15_000_000.0)
                .clamp(0.0, 1e10),
            chop_testnet_min_oi_usdc: cfg
                .get_f64("chop_testnet_min_oi_usdc", 50_000.0)
                .clamp(0.0, 1e10),
            chop_min_max_leverage: cfg.get_f64("chop_min_max_leverage", 10.0).clamp(1.0, 100.0),
            chop_max_hold_hours: cfg.get_f64("chop_max_hold_hours", 18.0).clamp(1.0, 72.0),
            max_entry_oracle_deviation_pct: cfg
                .get_f64("max_entry_oracle_deviation_pct", 0.015)
                .clamp(0.001, 0.25),
            chop_max_oracle_basis_bps: cfg
                .get_f64("chop_max_oracle_basis_bps", 0.0)
                .clamp(0.0, 500.0),
            chop_max_mark_mid_bps: cfg.get_f64("chop_max_mark_mid_bps", 0.0).clamp(0.0, 500.0),
            chop_testnet_max_abs_funding_hourly: cfg
                .get_f64("chop_testnet_max_abs_funding_hourly", 0.0)
                .clamp(0.0, 0.05),
            chop_unhedged_max_hold_hours: cfg
                .get_f64("chop_unhedged_max_hold_hours", 0.0)
                .clamp(0.0, 72.0),
        }
    }
}

/// Evaluates market-neutral EMA24 dispersion + funding carry pairs across the Tier-1 pool
/// during `MarketRegime::RotationalChop`.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_chop_carry_rv_pairs(
    assets: &[ExchangeAsset],
    features: &CycleFeatureCache,
    held_contexts: &HashMap<i64, HeldPositionContext>,
    active_cooldowns: &[CooldownAssetView],
    cfg: &ChopCarryRvConfig,
    lev_mult: f64,
    max_single_asset_weight: f64,
    max_open_positions: usize,
    now_ms: i64,
) -> HashMap<i64, EventReversionMetrics> {
    struct Tier1PoolItem<'a> {
        asset: &'a ExchangeAsset,
        dev_24h: f64,
        funding: f64,
        er_24h: Option<f64>,
        alpha: f64,
    }

    let mut out = HashMap::with_capacity(assets.len());
    let eff_lev = if lev_mult.is_finite() && lev_mult > 1e-6 {
        lev_mult
    } else {
        1.0
    };
    let max_pairs = cfg.chop_max_pairs.max(1);
    let eff_leg_weight = if cfg.chop_leg_weight.is_finite()
        && cfg.chop_carry_rv_budget.is_finite()
        && max_single_asset_weight.is_finite()
    {
        cfg.chop_leg_weight
            .max(0.0)
            .min(cfg.chop_carry_rv_budget.max(0.0) / (2.0 * (max_pairs as f64)))
            .min(max_single_asset_weight.max(0.0))
    } else {
        0.0
    };

    if !cfg.enable_chop_carry_rv || eff_leg_weight <= 1e-6 || assets.is_empty() {
        for a in assets {
            let passes_quality = features
                .per_asset
                .get(&a.id)
                .is_some_and(|f| f.quality.passes_quality);
            out.insert(
                a.id,
                EventReversionMetrics {
                    asset_id: a.id,
                    symbol: a.symbol.clone(),
                    s3_funding_zscore: 0.0,
                    s3_flush_atr_mult: 0.0,
                    w_s3_event_reversion: 0.0,
                    event_trigger: None,
                    passes_quality,
                },
            );
        }
        return out;
    }

    let min_oi = if cfg.execution_mode == ExecutionMode::Live {
        cfg.chop_mainnet_min_oi_usdc
    } else {
        cfg.chop_testnet_min_oi_usdc
    };
    let mut max_oracle_dev = if cfg.max_entry_oracle_deviation_pct.is_finite() {
        cfg.max_entry_oracle_deviation_pct.max(0.0)
    } else {
        0.015
    };
    if cfg.chop_max_oracle_basis_bps.is_finite() && cfg.chop_max_oracle_basis_bps > 0.0 {
        max_oracle_dev = max_oracle_dev.min(cfg.chop_max_oracle_basis_bps / 10_000.0);
    }

    let mut pool: Vec<Tier1PoolItem<'_>> = Vec::with_capacity(assets.len());
    for a in assets {
        let Some(feat) = features.per_asset.get(&a.id) else {
            continue;
        };
        if (!a.is_core_eligible && !a.is_event_eligible) || !feat.quality.passes_quality {
            continue;
        }
        if !feat.live_px.is_finite()
            || feat.live_px <= 0.0
            || !feat.ema24_1h.is_finite()
            || feat.ema24_1h <= 0.0
            || !a.funding_rate_hourly.is_finite()
        {
            continue;
        }
        if a.oracle_price.is_finite() && a.oracle_price > 0.0 {
            let oracle_dev = (feat.live_px - a.oracle_price).abs() / a.oracle_price;
            if !oracle_dev.is_finite() || oracle_dev > max_oracle_dev {
                continue;
            }
        }
        if cfg.chop_max_mark_mid_bps.is_finite()
            && cfg.chop_max_mark_mid_bps > 0.0
            && a.mid_price.is_finite()
            && a.mid_price > 0.0
        {
            let mk_mid = (feat.live_px - a.mid_price).abs() / feat.live_px;
            if !mk_mid.is_finite() || mk_mid > cfg.chop_max_mark_mid_bps / 10_000.0 {
                continue;
            }
        }
        if !a.max_leverage.is_finite() || a.max_leverage < cfg.chop_min_max_leverage {
            continue;
        }
        if !a.open_interest_usdc.is_finite() || a.open_interest_usdc < min_oi {
            continue;
        }
        if cfg.execution_mode == ExecutionMode::Live
            && a.funding_rate_hourly.abs() > cfg.chop_mainnet_max_abs_funding_hourly
        {
            continue;
        }
        if cfg.execution_mode != ExecutionMode::Live
            && cfg.chop_testnet_max_abs_funding_hourly.is_finite()
            && cfg.chop_testnet_max_abs_funding_hourly > 0.0
            && a.funding_rate_hourly.abs() > cfg.chop_testnet_max_abs_funding_hourly
        {
            continue;
        }
        let atr_denom = feat.unfloored_atr_1h.max(feat.live_px * 0.004).max(1e-12);
        let dev_24h = (feat.live_px - feat.ema24_1h) / atr_denom;
        if !dev_24h.is_finite() {
            continue;
        }
        pool.push(Tier1PoolItem {
            asset: a,
            dev_24h,
            funding: a.funding_rate_hourly,
            er_24h: feat.er_24h,
            alpha: 0.0,
        });
    }

    if !pool.is_empty() {
        let n = pool.len() as f64;
        let mean_dev = pool.iter().map(|p| p.dev_24h).sum::<f64>() / n;
        let mean_f = pool.iter().map(|p| p.funding).sum::<f64>() / n;
        for item in &mut pool {
            let disp_term = -cfg.chop_disp_weight * (item.dev_24h - mean_dev);
            let carry_term =
                cfg.chop_carry_bonus_mult * (-(item.funding - mean_f) / 0.00025).tanh();
            let alpha = disp_term + carry_term;
            item.alpha = if alpha.is_finite() { alpha } else { 0.0 };
        }
    }

    let mut retained_longs: Vec<i64> = Vec::new();
    let mut retained_shorts: Vec<i64> = Vec::new();
    for item in &pool {
        if let Some(ctx) = held_contexts
            .get(&item.asset.id)
            .filter(|c| c.current_weight.abs() > 1e-4 && c.is_chop_pair)
        {
            let side_sign = if ctx.current_weight > 0.0 { 1.0 } else { -1.0 };
            let held_hours = if ctx.opened_at_ms > 0 && now_ms > ctx.opened_at_ms {
                (now_ms - ctx.opened_at_ms) as f64 / 3_600_000.0
            } else {
                0.0
            };
            let f_paying = (-side_sign * item.funding) >= cfg.chop_max_adverse_funding_hourly;
            let retain = side_sign * item.alpha >= -0.20
                && !(held_hours >= cfg.chop_max_hold_hours && !f_paying);
            if retain {
                if side_sign > 0.0 {
                    retained_longs.push(item.asset.id);
                } else {
                    retained_shorts.push(item.asset.id);
                }
            }
        }
    }

    let mut selected_longs: Vec<i64> = retained_longs.clone();
    let mut selected_shorts: Vec<i64> = retained_shorts.clone();
    let mut used_ids: HashSet<i64> = selected_longs
        .iter()
        .chain(selected_shorts.iter())
        .copied()
        .collect();

    let held_non_chop_count = held_contexts
        .values()
        .filter(|c| c.current_weight.abs() > 1e-4 && !c.is_chop_pair)
        .count();
    let occupied_slots = held_non_chop_count + retained_longs.len() + retained_shorts.len();
    let mut remaining_slots = max_open_positions.saturating_sub(occupied_slots);

    if pool.len() >= 4 {
        let cooldown_ids: HashSet<i64> = active_cooldowns.iter().map(|c| c.asset_id).collect();
        let cooldown_symbols: HashSet<String> = active_cooldowns
            .iter()
            .map(|c| c.symbol.to_ascii_uppercase())
            .collect();

        // `(asset_id, directional_score, day_volume_usdc)`
        let mut long_cands: Vec<(i64, f64, f64)> = Vec::new();
        let mut short_cands: Vec<(i64, f64, f64)> = Vec::new();

        for item in &pool {
            let aid = item.asset.id;
            if cooldown_ids.contains(&aid)
                || cooldown_symbols.contains(&item.asset.symbol.to_ascii_uppercase())
            {
                continue;
            }
            if held_contexts
                .get(&aid)
                .is_some_and(|c| c.current_weight.abs() > 1e-4)
            {
                continue;
            }
            if item
                .er_24h
                .is_none_or(|e| !e.is_finite() || e > cfg.chop_coin_er24_max)
            {
                continue;
            }
            if item.alpha >= cfg.chop_min_leg_score
                && item.funding <= cfg.chop_max_adverse_funding_hourly
            {
                long_cands.push((aid, item.alpha, item.asset.day_volume_usdc));
            }
            if -item.alpha >= cfg.chop_min_leg_score
                && item.funding >= -cfg.chop_max_adverse_funding_hourly
            {
                short_cands.push((aid, -item.alpha, item.asset.day_volume_usdc));
            }
        }

        let sort_cands = |v: &mut Vec<(i64, f64, f64)>| {
            v.sort_by(|a, b| {
                b.1.total_cmp(&a.1)
                    .then_with(|| b.2.total_cmp(&a.2))
                    .then_with(|| a.0.cmp(&b.0))
            });
        };
        sort_cands(&mut long_cands);
        sort_cands(&mut short_cands);

        // 1. Balance unequal retained Long vs Short counts first
        if selected_longs.len() > selected_shorts.len() {
            for &(sid, _, _) in &short_cands {
                if selected_shorts.len() >= selected_longs.len()
                    || selected_shorts.len() >= max_pairs
                    || remaining_slots < 1
                {
                    break;
                }
                if used_ids.insert(sid) {
                    selected_shorts.push(sid);
                    remaining_slots -= 1;
                }
            }
        } else if selected_shorts.len() > selected_longs.len() {
            for &(lid, _, _) in &long_cands {
                if selected_longs.len() >= selected_shorts.len()
                    || selected_longs.len() >= max_pairs
                    || remaining_slots < 1
                {
                    break;
                }
                if used_ids.insert(lid) {
                    selected_longs.push(lid);
                    remaining_slots -= 1;
                }
            }
        }

        // 1b. Evict stale unhedged retained chop legs that have remained unpaired past threshold
        if cfg.chop_unhedged_max_hold_hours.is_finite()
            && cfg.chop_unhedged_max_hold_hours > 0.0
            && selected_longs.len() != selected_shorts.len()
        {
            let excess = selected_longs.len().abs_diff(selected_shorts.len());
            let excess_is_long = selected_longs.len() > selected_shorts.len();
            let side_sign = if excess_is_long { 1.0 } else { -1.0 };
            let alpha_by_id: HashMap<i64, f64> = pool
                .iter()
                .map(|p| (p.asset.id, side_sign * p.alpha))
                .collect();
            let retained_set: HashSet<i64> = if excess_is_long {
                retained_longs.iter().copied().collect()
            } else {
                retained_shorts.iter().copied().collect()
            };
            let target_vec = if excess_is_long {
                &mut selected_longs
            } else {
                &mut selected_shorts
            };
            let mut stale_unhedged: Vec<(i64, f64)> = target_vec
                .iter()
                .copied()
                .filter(|aid| retained_set.contains(aid))
                .filter_map(|aid| {
                    let ctx = held_contexts.get(&aid)?;
                    let held_hours = if ctx.opened_at_ms > 0 && now_ms > ctx.opened_at_ms {
                        (now_ms - ctx.opened_at_ms) as f64 / 3_600_000.0
                    } else {
                        0.0
                    };
                    (held_hours >= cfg.chop_unhedged_max_hold_hours)
                        .then(|| (aid, alpha_by_id.get(&aid).copied().unwrap_or(0.0)))
                })
                .collect();
            stale_unhedged.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
            let evict_ids: HashSet<i64> = stale_unhedged
                .into_iter()
                .take(excess)
                .map(|(aid, _)| aid)
                .collect();
            if !evict_ids.is_empty() {
                target_vec.retain(|aid| !evict_ids.contains(aid));
                for aid in &evict_ids {
                    used_ids.remove(aid);
                }
                remaining_slots = remaining_slots.saturating_add(evict_ids.len());
            }
        }

        // 2. Pair best unused (LONG, SHORT) candidates up to chop_max_pairs within max_open_positions
        let mut l_idx = 0usize;
        let mut s_idx = 0usize;
        while selected_longs.len().max(selected_shorts.len()) < max_pairs && remaining_slots >= 2 {
            while l_idx < long_cands.len() && used_ids.contains(&long_cands[l_idx].0) {
                l_idx += 1;
            }
            while s_idx < short_cands.len() && used_ids.contains(&short_cands[s_idx].0) {
                s_idx += 1;
            }
            if l_idx >= long_cands.len() || s_idx >= short_cands.len() {
                break;
            }
            let (lid, l_score, _) = long_cands[l_idx];
            let (sid, s_score, _) = short_cands[s_idx];
            if lid == sid {
                if l_score >= s_score {
                    s_idx += 1;
                } else {
                    l_idx += 1;
                }
                continue;
            }
            if l_score + s_score < cfg.chop_min_pair_score {
                break;
            }
            used_ids.insert(lid);
            used_ids.insert(sid);
            selected_longs.push(lid);
            selected_shorts.push(sid);
            remaining_slots -= 2;
            l_idx += 1;
            s_idx += 1;
        }
    }

    let long_set: HashSet<i64> = selected_longs.into_iter().collect();
    let short_set: HashSet<i64> = selected_shorts.into_iter().collect();
    let pre_lev_mag = eff_leg_weight / eff_lev;

    for a in assets {
        let passes_quality = features
            .per_asset
            .get(&a.id)
            .is_some_and(|f| f.quality.passes_quality);
        let (w_s3, trigger) = if long_set.contains(&a.id) {
            (pre_lev_mag, Some(TRIGGER_CHOP_CARRY_RV_PAIR.to_string()))
        } else if short_set.contains(&a.id) {
            (-pre_lev_mag, Some(TRIGGER_CHOP_CARRY_RV_PAIR.to_string()))
        } else {
            (0.0, None)
        };
        out.insert(
            a.id,
            EventReversionMetrics {
                asset_id: a.id,
                symbol: a.symbol.clone(),
                s3_funding_zscore: 0.0,
                s3_flush_atr_mult: 0.0,
                w_s3_event_reversion: w_s3,
                event_trigger: trigger,
                passes_quality,
            },
        );
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::BarCloseCache;
    use aegis_core::OhlcvBar;

    fn mk_chop_asset(
        id: i64,
        coin: &str,
        mark_price: f64,
        funding: f64,
        oi: f64,
        max_lev: f64,
    ) -> ExchangeAsset {
        ExchangeAsset {
            id,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            asset_index: id as u32,
            sz_decimals: 2,
            tick_size: 0.01,
            lot_step_size: 0.01,
            max_leverage: max_lev,
            mark_price,
            mid_price: mark_price,
            oracle_price: mark_price,
            funding_rate_hourly: funding,
            day_volume_usdc: 25_000_000.0,
            open_interest_usdc: oi,
            prev_day_price: 100.0,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    /// Generates 25 choppy 1h bars oscillating around `100.0` (low ER12/ER24 <= 0.20)
    /// ending at `last_close`.
    fn mk_chop_1h_bars(asset_id: i64, last_close: f64) -> Vec<OhlcvBar> {
        let base_ts = 1_700_000_000_000i64;
        let mut bars: Vec<OhlcvBar> = Vec::with_capacity(25);
        for i in 0..25usize {
            let c = if i == 24 {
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
    fn test_chop_carry_rv_config_defaults_and_from_config_map() {
        let def = ChopCarryRvConfig::default();
        assert!(def.enable_chop_carry_rv);
        assert_eq!(def.execution_mode, ExecutionMode::Testnet);
        assert!((def.chop_er_enter_threshold - 0.34).abs() < 1e-12);
        assert!((def.chop_er_exit_threshold - 0.42).abs() < 1e-12);
        assert!((def.chop_coin_er24_max - 0.34).abs() < 1e-12);
        assert!((def.chop_carry_rv_budget - 0.80).abs() < 1e-12);
        assert!((def.chop_leg_weight - 0.20).abs() < 1e-12);
        assert!((def.chop_disp_weight - 0.85).abs() < 1e-12);
        assert!((def.chop_carry_bonus_mult - 2.20).abs() < 1e-12);
        assert!((def.chop_min_leg_score - 0.90).abs() < 1e-12);
        assert!((def.chop_min_pair_score - 2.10).abs() < 1e-12);
        assert_eq!(def.chop_max_pairs, 2);
        assert!((def.chop_max_adverse_funding_hourly - 0.00025).abs() < 1e-12);
        assert!((def.chop_mainnet_max_abs_funding_hourly - 0.00060).abs() < 1e-12);
        assert!((def.chop_mainnet_min_oi_usdc - 15_000_000.0).abs() < 1e-6);
        assert!((def.chop_testnet_min_oi_usdc - 50_000.0).abs() < 1e-6);
        assert!((def.chop_min_max_leverage - 10.0).abs() < 1e-9);
        assert!((def.chop_max_hold_hours - 18.0).abs() < 1e-9);
        assert!((def.max_entry_oracle_deviation_pct - 0.015).abs() < 1e-12);

        let mut cm = ConfigMap::new();
        cm.insert("execution_mode", "LIVE");
        cm.insert("enable_chop_carry_rv", "false");
        cm.insert("chop_max_pairs", "10"); // clamps to 6
        cm.insert("chop_er_enter_threshold", "0.30");
        cm.insert("chop_er_exit_threshold", "0.20"); // clamps >= enter (0.30)
        cm.insert("chop_mainnet_min_oi_usdc", "25000000");
        cm.insert("max_entry_oracle_deviation_pct", "0.02");
        let parsed = ChopCarryRvConfig::from_config_map(&cm);
        assert!(!parsed.enable_chop_carry_rv);
        assert_eq!(parsed.execution_mode, ExecutionMode::Live);
        assert_eq!(parsed.chop_max_pairs, 6);
        assert!((parsed.chop_er_enter_threshold - 0.30).abs() < 1e-12);
        assert!((parsed.chop_er_exit_threshold - 0.30).abs() < 1e-12);
        assert!((parsed.chop_mainnet_min_oi_usdc - 25_000_000.0).abs() < 1e-6);
        assert!((parsed.max_entry_oracle_deviation_pct - 0.02).abs() < 1e-12);
    }

    #[test]
    fn test_chop_carry_rv_pair_selection_mainnet_filters_and_exclusions() {
        // 6 Tier-1 coins:
        // - id 1 (L1): deep dip + negative carry -> strong LONG
        // - id 2 (L2): dip + negative carry -> second LONG
        // - id 3 (S1): spike + positive carry -> strong SHORT
        // - id 4 (S2): spike + positive carry -> second SHORT
        // - id 5 (DISTRESSED): extreme funding 0.00080 (> 0.00060 Live cap) -> rejected in Live!
        // - id 6 (LOW_OI): OI $5M (< $15M Live cap) -> rejected in Live, admitted in Testnet!
        // - id 7 (TRENDING): monotonic trend (er_24h = 1.0 > 0.34) -> excluded from new entries!
        let l1 = mk_chop_asset(1, "L1", 94.0, -0.00025, 25_000_000.0, 20.0);
        let l2 = mk_chop_asset(2, "L2", 95.0, -0.00018, 22_000_000.0, 20.0);
        let s1 = mk_chop_asset(3, "S1", 106.0, 0.00025, 25_000_000.0, 20.0);
        let s2 = mk_chop_asset(4, "S2", 105.0, 0.00018, 22_000_000.0, 20.0);
        let distressed = mk_chop_asset(5, "DIST", 106.0, 0.00080, 30_000_000.0, 20.0);
        let low_oi = mk_chop_asset(6, "LOI", 105.0, 0.00030, 5_000_000.0, 20.0);
        let trend_bars: Vec<OhlcvBar> = (0..25)
            .map(|i| {
                let c = 100.0 + (i as f64) * 0.10;
                OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id: 7,
                    timeframe: "1h".to_string(),
                    timestamp_ms: 1_700_000_000_000 + (i as i64) * 3_600_000,
                    open: c - 0.1,
                    high: c + 0.3,
                    low: c - 0.3,
                    close: c,
                    volume: 100_000.0,
                    funding_rate: 0.0,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                }
            })
            .collect();
        let trending = mk_chop_asset(
            7,
            "TRND",
            trend_bars.last().unwrap().close,
            0.00040,
            30_000_000.0,
            20.0,
        );

        let assets = vec![l1, l2, s1, s2, distressed, low_oi, trending];
        let mut bars = HashMap::new();
        bars.insert(1, mk_chop_1h_bars(1, 94.0));
        bars.insert(2, mk_chop_1h_bars(2, 95.0));
        bars.insert(3, mk_chop_1h_bars(3, 106.0));
        bars.insert(4, mk_chop_1h_bars(4, 105.0));
        bars.insert(5, mk_chop_1h_bars(5, 106.0));
        bars.insert(6, mk_chop_1h_bars(6, 105.0));
        bars.insert(7, trend_bars);

        let mut cache = BarCloseCache::new();
        let fc = CycleFeatureCache::build(&assets, &bars, &mut cache);
        assert!((fc.per_asset[&7].er_24h.unwrap() - 1.0).abs() < 1e-9);

        let live_cfg = ChopCarryRvConfig {
            execution_mode: ExecutionMode::Live,
            ..ChopCarryRvConfig::default()
        };
        let now_ms = 1_700_000_000_000 + 25 * 3_600_000;
        let res = evaluate_chop_carry_rv_pairs(
            &assets,
            &fc,
            &HashMap::new(),
            &[],
            &live_cfg,
            1.85,
            0.25,
            6,
            now_ms,
        );

        // 2 balanced pairs: L1(1), L2(2) LONG; S1(3), S2(4) SHORT
        let expected_w = 0.20 / 1.85;
        assert!((res[&1].w_s3_event_reversion - expected_w).abs() < 1e-9);
        assert!((res[&2].w_s3_event_reversion - expected_w).abs() < 1e-9);
        assert!((res[&3].w_s3_event_reversion + expected_w).abs() < 1e-9);
        assert!((res[&4].w_s3_event_reversion + expected_w).abs() < 1e-9);
        assert_eq!(
            res[&1].event_trigger.as_deref(),
            Some(TRIGGER_CHOP_CARRY_RV_PAIR)
        );
        assert_eq!(
            res[&3].event_trigger.as_deref(),
            Some(TRIGGER_CHOP_CARRY_RV_PAIR)
        );

        // Distressed (5), Low OI (6), and high-ER24 trending (7) must all get 0.0
        for id in [5, 6, 7] {
            assert_eq!(res[&id].w_s3_event_reversion, 0.0);
            assert_eq!(res[&id].event_trigger, None);
        }

        // Cooldown on L1(1) + oracle deviation on L2(2) drops remaining longs -> no pairs open (market-neutral!)
        let mut assets_oracle = assets.clone();
        assets_oracle[1].oracle_price = 100.0; // |97 - 100| / 100 = 3% > 1.5%
        let cooldown = CooldownAssetView {
            cooldown_id: 1,
            asset_id: 1,
            symbol: "L1-USDC".to_string(),
            coin: "L1".to_string(),
            cooldown_type: "STOP_OUT".to_string(),
            reason: "stop".to_string(),
            triggered_at_ms: now_ms - 60_000,
            expires_at_ms: now_ms + 600_000,
            remaining_seconds: 600,
            updated_at_ms: now_ms,
        };
        let blocked_res = evaluate_chop_carry_rv_pairs(
            &assets_oracle,
            &fc,
            &HashMap::new(),
            &[cooldown],
            &live_cfg,
            1.85,
            0.25,
            6,
            now_ms,
        );
        assert!(blocked_res
            .values()
            .all(|m| m.w_s3_event_reversion == 0.0 && m.event_trigger.is_none()));
    }

    #[test]
    fn test_chop_carry_rv_retention_time_recycle_and_unequal_side_balancing() {
        // 5 Tier-1 coins:
        // - id 1: held LONG chop leg (weak positive alpha, held 19h)
        // - id 2: flat SHORT candidate
        // - id 3: flat LONG candidate
        // - id 4: flat SHORT candidate
        // - id 5: neutral coin
        let mut a1 = mk_chop_asset(1, "H_L", 99.5, -0.00010, 20_000_000.0, 20.0);
        let a2 = mk_chop_asset(2, "S_C1", 104.0, 0.00025, 20_000_000.0, 20.0);
        let a3 = mk_chop_asset(3, "L_C1", 95.5, -0.00025, 20_000_000.0, 20.0);
        let a4 = mk_chop_asset(4, "S_C2", 103.5, 0.00020, 20_000_000.0, 20.0);
        let a5 = mk_chop_asset(5, "NEUT", 100.0, 0.0, 20_000_000.0, 20.0);

        let mut bars = HashMap::new();
        bars.insert(1, mk_chop_1h_bars(1, 99.5));
        bars.insert(2, mk_chop_1h_bars(2, 104.0));
        bars.insert(3, mk_chop_1h_bars(3, 95.5));
        bars.insert(4, mk_chop_1h_bars(4, 103.5));
        bars.insert(5, mk_chop_1h_bars(5, 100.0));

        let mut cache = BarCloseCache::new();
        let fc = CycleFeatureCache::build(
            &[a1.clone(), a2.clone(), a3.clone(), a4.clone(), a5.clone()],
            &bars,
            &mut cache,
        );
        let cfg = ChopCarryRvConfig::default();
        let now_ms = 1_700_000_000_000 + 25 * 3_600_000;

        // 1. Held 19h (>= 18h) WITHOUT paying carry (f = -0.00010 -> -side*f = +0.00010 < 0.00025) -> RECYCLED (dropped)!
        let mut held = HashMap::new();
        held.insert(
            1,
            HeldPositionContext {
                current_weight: 0.20,
                unrealized_pnl_pct: 0.0,
                entry_r0_pct: 0.026,
                opened_at_ms: now_ms - 19 * 3_600_000,
                is_chop_pair: true,
                ..Default::default()
            },
        );
        let recycled = evaluate_chop_carry_rv_pairs(
            &[a1.clone(), a2.clone(), a3.clone(), a4.clone(), a5.clone()],
            &fc,
            &held,
            &[],
            &cfg,
            1.85,
            0.25,
            6,
            now_ms,
        );
        assert_eq!(recycled[&1].w_s3_event_reversion, 0.0);
        assert_eq!(recycled[&1].event_trigger, None);

        // 2. Held 19h WITH paying carry (f = -0.00030 -> -side*f = +0.00030 >= 0.00025) -> RETAINED,
        //    and unequal retained LONG(1) is balanced by S_C1(2) FIRST before pairing!
        a1.funding_rate_hourly = -0.00030;
        // With chop_max_pairs = 1, balancing 1 retained LONG(1) picks 1 SHORT(2) and stops at 1 balanced pair (no L_C1(3))!
        let cfg_1pair = ChopCarryRvConfig {
            chop_max_pairs: 1,
            ..cfg
        };
        let balanced = evaluate_chop_carry_rv_pairs(
            &[a1, a2, a3, a4, a5],
            &fc,
            &held,
            &[],
            &cfg_1pair,
            1.85,
            0.25,
            6,
            now_ms,
        );
        assert!(balanced[&1].w_s3_event_reversion > 0.0);
        assert!(balanced[&2].w_s3_event_reversion < 0.0);
        assert_eq!(balanced[&3].w_s3_event_reversion, 0.0);
        assert_eq!(balanced[&4].w_s3_event_reversion, 0.0);
    }

    #[test]
    fn test_chop_carry_rv_v22_oracle_mid_funding_gates_and_unhedged_eviction() {
        let l1 = mk_chop_asset(1, "L1", 94.0, -0.00025, 250_000.0, 20.0);
        let l2 = mk_chop_asset(2, "L2", 94.5, -0.00020, 250_000.0, 20.0);
        let mut wide_oracle = mk_chop_asset(3, "WOR", 106.0, 0.00025, 250_000.0, 20.0);
        wide_oracle.oracle_price = 104.5; // ~143.5 bps > 100 bps chop_max_oracle_basis_bps (below 1.5% legacy)
        let mut wide_mid = mk_chop_asset(4, "WMID", 106.0, 0.00025, 250_000.0, 20.0);
        wide_mid.mid_price = 105.4; // ~56.6 bps > 40 bps chop_max_mark_mid_bps
        let distressed_tn = mk_chop_asset(5, "DST", 106.0, 0.00080, 250_000.0, 20.0); // > 6.0 bps/hr
        let s_clean = mk_chop_asset(6, "SCLN", 106.0, 0.00025, 250_000.0, 20.0);
        let neut = mk_chop_asset(7, "NEUT", 100.0, 0.0, 250_000.0, 20.0);

        let assets = vec![l1, l2, wide_oracle, wide_mid, distressed_tn, s_clean, neut];
        let mut bars = HashMap::new();
        bars.insert(1, mk_chop_1h_bars(1, 94.0));
        bars.insert(2, mk_chop_1h_bars(2, 94.5));
        for id in 3..=6i64 {
            bars.insert(id, mk_chop_1h_bars(id, 106.0));
        }
        bars.insert(7, mk_chop_1h_bars(7, 100.0));
        let mut cache = BarCloseCache::new();
        let fc = CycleFeatureCache::build(&assets, &bars, &mut cache);
        let now_ms = 1_700_000_000_000 + 25 * 3_600_000;

        let tn_cfg = ChopCarryRvConfig {
            execution_mode: ExecutionMode::Testnet,
            chop_max_oracle_basis_bps: 100.0,
            chop_max_mark_mid_bps: 40.0,
            chop_testnet_max_abs_funding_hourly: 0.00060,
            chop_unhedged_max_hold_hours: 2.0,
            ..ChopCarryRvConfig::default()
        };

        let gated = evaluate_chop_carry_rv_pairs(
            &assets,
            &fc,
            &HashMap::new(),
            &[],
            &tn_cfg,
            1.85,
            0.25,
            6,
            now_ms,
        );
        // Only L1(1) + SCLN(6) survive all 3 gates for a single balanced pair
        assert!(gated[&1].w_s3_event_reversion > 0.0);
        assert!(gated[&6].w_s3_event_reversion < 0.0);
        for blocked_id in [3, 4, 5] {
            assert_eq!(gated[&blocked_id].w_s3_event_reversion, 0.0);
            assert_eq!(gated[&blocked_id].event_trigger, None);
        }

        // Held unhedged L2(2) open 2.5h (>= 2.0h) with zero eligible SHORTs gets evicted to flat
        let mut held_unhedged = HashMap::new();
        held_unhedged.insert(
            2,
            HeldPositionContext {
                current_weight: 0.20,
                unrealized_pnl_pct: -0.005,
                entry_r0_pct: 0.026,
                opened_at_ms: now_ms - (2.5 * 3_600_000.0) as i64,
                is_chop_pair: true,
                ..Default::default()
            },
        );
        // Put SCLN(6) on cooldown so no short hedge exists to pair with L2(2)
        let cooldown_short = CooldownAssetView {
            cooldown_id: 6,
            asset_id: 6,
            symbol: "SCLN-USDC".to_string(),
            coin: "SCLN".to_string(),
            cooldown_type: "CHURN_GUARD".to_string(),
            reason: "cooldown".to_string(),
            triggered_at_ms: now_ms - 60_000,
            expires_at_ms: now_ms + 1_740_000,
            remaining_seconds: 1740,
            updated_at_ms: now_ms,
        };
        let evicted = evaluate_chop_carry_rv_pairs(
            &assets,
            &fc,
            &held_unhedged,
            &[cooldown_short],
            &tn_cfg,
            1.85,
            0.25,
            6,
            now_ms,
        );
        assert_eq!(evicted[&2].w_s3_event_reversion, 0.0);
        assert_eq!(evicted[&2].event_trigger, None);
    }
}
