//! Sleeve 4: Dedicated delta-neutral funding carry pairs (`aegis-signals::carry_sleeve`).
//!
//! Ranks liquid perpetuals by expected hourly funding, pairs the most negative-funding
//! candidates (longs, which receive funding) with the most positive-funding candidates
//! (shorts, which pay funding), and emits beta-matched, dollar-neutral pairs. The weights
//! are merged into the existing `w_s3_event_reversion` channel so the change does not
//! require a schema migration; the `CARRY_PAIR` trigger preserves attribution.

use crate::allocator::HeldPositionContext;
use aegis_core::{round_dp, ConfigMap, ExchangeAsset};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub const TRIGGER_CARRY_PAIR: &str = "CARRY_PAIR";

/// Configuration for the dedicated delta-neutral carry sleeve.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct CarrySleeveConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_budget")]
    pub budget: f64,
    #[serde(default = "default_max_pairs")]
    pub max_pairs: usize,
    #[serde(default = "default_min_spread_bps")]
    pub min_spread_bps: f64,
    #[serde(default = "default_max_pair_beta_gap")]
    pub max_pair_beta_gap: f64,
    #[serde(default = "default_min_oi_usdc")]
    pub min_oi_usdc: f64,
    #[serde(default = "default_min_day_volume_usdc")]
    pub min_day_volume_usdc: f64,
    #[serde(default = "default_max_hold_hours")]
    pub max_hold_hours: f64,
}

fn default_true() -> bool {
    true
}

fn default_budget() -> f64 {
    0.15
}

fn default_max_pairs() -> usize {
    2
}

fn default_min_spread_bps() -> f64 {
    10.0
}

fn default_max_pair_beta_gap() -> f64 {
    0.25
}

fn default_min_oi_usdc() -> f64 {
    15_000_000.0
}

fn default_min_day_volume_usdc() -> f64 {
    2_000_000.0
}

fn default_max_hold_hours() -> f64 {
    120.0
}

impl Default for CarrySleeveConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            budget: 0.15,
            max_pairs: 2,
            min_spread_bps: 10.0,
            max_pair_beta_gap: 0.25,
            min_oi_usdc: 15_000_000.0,
            min_day_volume_usdc: 2_000_000.0,
            max_hold_hours: 120.0,
        }
    }
}

impl CarrySleeveConfig {
    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        Self {
            enabled: cfg.get_bool("enable_carry_sleeve", true),
            budget: cfg.get_f64("s4_carry_budget", 0.15).clamp(0.0, 0.60),
            max_pairs: cfg.get_usize("carry_max_pairs", 2).clamp(1, 4),
            min_spread_bps: cfg.get_f64("carry_min_spread_bps", 10.0).clamp(1.0, 200.0),
            max_pair_beta_gap: cfg
                .get_f64("carry_max_pair_beta_gap", 0.25)
                .clamp(0.05, 1.00),
            min_oi_usdc: cfg
                .get_f64("carry_min_oi_usdc", 15_000_000.0)
                .clamp(0.0, 1_000_000_000.0),
            min_day_volume_usdc: cfg
                .get_f64("carry_min_day_volume_usdc", 2_000_000.0)
                .clamp(0.0, 1_000_000_000.0),
            max_hold_hours: cfg.get_f64("carry_max_hold_hours", 120.0).clamp(1.0, 720.0),
        }
    }
}

/// A matched long/short carry pair with signed portfolio weights.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CarryPair {
    pub long_asset_id: i64,
    pub short_asset_id: i64,
    pub long_weight: f64,
    pub short_weight: f64,
    pub spread_bps: f64,
}

#[derive(Debug, Clone, Copy)]
struct Candidate {
    asset_id: i64,
    funding: f64,
    beta: f64,
}

/// Evaluates the carry sleeve and returns matched pairs.
///
/// `beta_by_asset` is the market beta map already computed by Sleeve 1; when an asset is
/// missing from the map a beta of 1.0 is assumed. `held_contexts` is used only to avoid
/// re-pairing a leg that is already held in the same direction.
pub fn evaluate_carry_sleeve(
    assets: &[ExchangeAsset],
    held_contexts: &HashMap<i64, HeldPositionContext>,
    cfg: &CarrySleeveConfig,
    beta_by_asset: &HashMap<i64, f64>,
) -> Vec<CarryPair> {
    if !cfg.enabled || cfg.budget <= 1e-6 || cfg.max_pairs == 0 {
        return Vec::new();
    }

    let mut longs: Vec<Candidate> = Vec::new();
    let mut shorts: Vec<Candidate> = Vec::new();

    for asset in assets {
        if !asset.is_core_eligible && !asset.is_event_eligible {
            continue;
        }
        if !asset.mark_price.is_finite()
            || asset.mark_price <= 0.0
            || !asset.funding_rate_hourly.is_finite()
        {
            continue;
        }
        if asset.open_interest_usdc < cfg.min_oi_usdc
            || asset.day_volume_usdc < cfg.min_day_volume_usdc
        {
            continue;
        }
        if asset.max_leverage.is_finite() && asset.max_leverage < 10.0 {
            continue;
        }
        if held_contexts
            .get(&asset.id)
            .is_some_and(|c| c.current_weight.abs() > 1e-4)
        {
            continue;
        }
        let beta = beta_by_asset.get(&asset.id).copied().unwrap_or(1.0);
        let candidate = Candidate {
            asset_id: asset.id,
            funding: asset.funding_rate_hourly,
            beta,
        };
        if asset.funding_rate_hourly <= -cfg.min_spread_bps / 10_000.0 {
            longs.push(candidate);
        } else if asset.funding_rate_hourly >= cfg.min_spread_bps / 10_000.0 {
            shorts.push(candidate);
        }
    }

    if longs.is_empty() || shorts.is_empty() {
        return Vec::new();
    }

    longs.sort_by(|a, b| a.funding.total_cmp(&b.funding));
    shorts.sort_by(|a, b| b.funding.total_cmp(&a.funding));

    let mut used_shorts = vec![false; shorts.len()];
    let mut pairs: Vec<(Candidate, Candidate)> = Vec::new();
    for long in &longs {
        if pairs.len() >= cfg.max_pairs {
            break;
        }
        let mut best: Option<(usize, f64)> = None;
        for (idx, short) in shorts.iter().enumerate() {
            if used_shorts[idx] {
                continue;
            }
            let beta_gap = (short.beta - long.beta).abs();
            if beta_gap > cfg.max_pair_beta_gap {
                continue;
            }
            let spread_bps = (short.funding - long.funding) * 10_000.0;
            if spread_bps < cfg.min_spread_bps {
                continue;
            }
            let score = beta_gap - spread_bps * 0.001;
            if best.is_none_or(|(_, best_score)| score < best_score) {
                best = Some((idx, score));
            }
        }
        if let Some((idx, _)) = best {
            used_shorts[idx] = true;
            pairs.push((*long, shorts[idx]));
        }
    }

    if pairs.is_empty() {
        return Vec::new();
    }

    let leg_weight = cfg.budget / (2.0 * pairs.len() as f64);
    pairs
        .into_iter()
        .map(|(long, short)| {
            let spread_bps = (short.funding - long.funding) * 10_000.0;
            CarryPair {
                long_asset_id: long.asset_id,
                short_asset_id: short.asset_id,
                long_weight: round_dp(leg_weight, 6),
                short_weight: round_dp(-leg_weight, 6),
                spread_bps: round_dp(spread_bps, 4),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_core::ExchangeAsset;

    fn asset(id: i64, funding: f64, oi: f64, vol: f64) -> ExchangeAsset {
        ExchangeAsset {
            id,
            symbol: format!("A{id}-USDC"),
            coin: format!("A{id}"),
            asset_index: id as u32,
            sz_decimals: 4,
            tick_size: 0.01,
            lot_step_size: 0.001,
            max_leverage: 20.0,
            mark_price: 100.0,
            mid_price: 100.0,
            oracle_price: 100.0,
            prev_day_price: 100.0,
            day_volume_usdc: vol,
            open_interest_usdc: oi,
            funding_rate_hourly: funding,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }

    fn cfg() -> CarrySleeveConfig {
        CarrySleeveConfig {
            enabled: true,
            budget: 0.30,
            max_pairs: 2,
            min_spread_bps: 10.0,
            max_pair_beta_gap: 0.30,
            min_oi_usdc: 1_000_000.0,
            min_day_volume_usdc: 100_000.0,
            max_hold_hours: 120.0,
        }
    }

    #[test]
    fn pairs_negative_and_positive_funding_dollar_neutral() {
        let assets = vec![
            asset(1, -0.0010, 5_000_000.0, 500_000.0),
            asset(2, 0.0012, 5_000_000.0, 500_000.0),
            asset(3, 0.0001, 5_000_000.0, 500_000.0),
        ];
        let beta = HashMap::from([(1, 1.0), (2, 1.1), (3, 1.0)]);
        let pairs = evaluate_carry_sleeve(&assets, &HashMap::new(), &cfg(), &beta);
        assert_eq!(pairs.len(), 1);
        let p = pairs[0];
        assert_eq!(p.long_asset_id, 1);
        assert_eq!(p.short_asset_id, 2);
        assert!((p.long_weight + p.short_weight).abs() < 1e-9);
        assert!(p.spread_bps > 20.0);
    }

    #[test]
    fn skips_when_spread_too_small() {
        let assets = vec![
            asset(1, -0.0005, 5_000_000.0, 500_000.0),
            asset(2, 0.0006, 5_000_000.0, 500_000.0),
        ];
        let pairs = evaluate_carry_sleeve(&assets, &HashMap::new(), &cfg(), &HashMap::new());
        assert!(pairs.is_empty());
    }

    #[test]
    fn disabled_returns_empty() {
        let assets = vec![
            asset(1, -0.0010, 5_000_000.0, 500_000.0),
            asset(2, 0.0012, 5_000_000.0, 500_000.0),
        ];
        let mut c = cfg();
        c.enabled = false;
        let pairs = evaluate_carry_sleeve(&assets, &HashMap::new(), &c, &HashMap::new());
        assert!(pairs.is_empty());
    }
}
