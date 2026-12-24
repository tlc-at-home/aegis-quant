//! Sleeve 4: Dedicated delta-neutral funding carry pairs (`aegis-signals::carry_sleeve`).
//!
//! Ranks ALL liquid Tier-1 perpetuals by expected hourly funding, pairs the lowest-funding
//! candidates (longs, which pay the least / receive funding) with the highest-funding candidates
//! (shorts, which receive the most), and emits beta-matched, dollar-neutral pairs whenever the net
//! hourly spread clears `min_spread_bps` and the expected hold edge clears
//! `min_hold_edge_mult * round_trip_cost_bps + 1.0`. Positive-vs-higher-positive spreads are
//! allowed: neither leg needs to carry an individually extreme funding rate.
//!
//! Held carry legs are retained across cycles until an exit condition fires (max hold age,
//! sustained funding flip, spread compression, non-positive spread, or prolonged unhedged state).
//! The weights are merged into the existing `w_s3_event_reversion` channel so the change does not
//! require a schema migration; the `CARRY_PAIR` trigger preserves attribution.

use crate::allocator::HeldPositionContext;
use crate::correlation::lookup_pairwise_corr;
use aegis_core::{round_dp, ConfigMap, ExchangeAsset};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const TRIGGER_CARRY_PAIR: &str = "CARRY_PAIR";

/// Default pair round-trip cost in bps of leg notional (2 legs x (maker 1.5 + taker 4.5)).
pub const DEFAULT_CARRY_ROUND_TRIP_COST_BPS: f64 = 12.0;

/// Configuration for the dedicated delta-neutral carry sleeve.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct CarrySleeveConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_budget")]
    pub budget: f64,
    #[serde(default = "default_max_pairs")]
    pub max_pairs: usize,
    /// Minimum net hourly funding spread (bps) between short and long legs.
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
    /// Expected hold edge must clear `min_hold_edge_mult * round_trip_cost_bps + 1.0`.
    #[serde(default = "default_min_hold_edge_mult")]
    pub min_hold_edge_mult: f64,
    /// Exit when the current spread compresses below this fraction of the entry spread.
    #[serde(default = "default_spread_compress_exit_ratio")]
    pub spread_compress_exit_ratio: f64,
    /// Exit after the pair spread has been non-positive for this many hours.
    #[serde(default = "default_flip_exit_hours")]
    pub flip_exit_hours: f64,
    /// Basis stop-loss distance for carry legs (legacy, retained for backwards compatibility).
    #[serde(default = "default_sl_pct")]
    pub sl_pct: f64,
    /// Combined pair net-PnL stop-loss fraction of average leg notional (`0.0` disables).
    #[serde(default = "default_pair_sl_pct")]
    pub pair_sl_pct: f64,
    /// Fixed-fractional exchange-native single-leg catastrophe stop-loss distance.
    #[serde(default = "default_leg_emergency_sl_pct")]
    pub leg_emergency_sl_pct: f64,
    /// Maximum age (hours) for a carry leg left without a hedge partner (`0.0` disables eviction).
    #[serde(default = "default_unhedged_max_hold_hours")]
    pub unhedged_max_hold_hours: f64,
    /// Minimum trailing empirical pairwise return correlation required between long and short legs (`0.0` disables).
    #[serde(default)]
    pub min_pair_correlation: f64,
}

fn default_true() -> bool {
    true
}

fn default_budget() -> f64 {
    0.15
}

fn default_max_pairs() -> usize {
    3
}

fn default_min_spread_bps() -> f64 {
    0.75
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

fn default_min_hold_edge_mult() -> f64 {
    2.0
}

fn default_spread_compress_exit_ratio() -> f64 {
    0.50
}

fn default_flip_exit_hours() -> f64 {
    2.0
}

fn default_sl_pct() -> f64 {
    0.018
}

fn default_pair_sl_pct() -> f64 {
    0.030
}

fn default_leg_emergency_sl_pct() -> f64 {
    0.060
}

fn default_unhedged_max_hold_hours() -> f64 {
    2.0
}

impl Default for CarrySleeveConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            budget: default_budget(),
            max_pairs: default_max_pairs(),
            min_spread_bps: default_min_spread_bps(),
            max_pair_beta_gap: default_max_pair_beta_gap(),
            min_oi_usdc: default_min_oi_usdc(),
            min_day_volume_usdc: default_min_day_volume_usdc(),
            max_hold_hours: default_max_hold_hours(),
            min_hold_edge_mult: default_min_hold_edge_mult(),
            spread_compress_exit_ratio: default_spread_compress_exit_ratio(),
            flip_exit_hours: default_flip_exit_hours(),
            sl_pct: default_sl_pct(),
            pair_sl_pct: default_pair_sl_pct(),
            leg_emergency_sl_pct: default_leg_emergency_sl_pct(),
            unhedged_max_hold_hours: default_unhedged_max_hold_hours(),
            min_pair_correlation: 0.0,
        }
    }
}

impl CarrySleeveConfig {
    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        Self {
            enabled: cfg.get_bool("enable_carry_sleeve", true),
            budget: cfg.get_f64("s4_carry_budget", 0.15).clamp(0.0, 0.60),
            max_pairs: cfg.get_usize("carry_max_pairs", 3).clamp(1, 4),
            min_spread_bps: cfg.get_f64("carry_min_spread_bps", 0.75).clamp(0.1, 200.0),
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
            min_hold_edge_mult: cfg
                .get_f64("carry_min_hold_edge_mult", 2.0)
                .clamp(0.5, 10.0),
            spread_compress_exit_ratio: cfg
                .get_f64("carry_spread_compress_exit_ratio", 0.50)
                .clamp(0.1, 0.95),
            flip_exit_hours: cfg.get_f64("carry_flip_exit_hours", 2.0).clamp(0.5, 24.0),
            sl_pct: cfg.get_f64("carry_sl_pct", 0.018).clamp(0.005, 0.10),
            pair_sl_pct: cfg.get_f64("carry_pair_sl_pct", 0.030).clamp(0.0, 0.15),
            leg_emergency_sl_pct: cfg
                .get_f64("carry_leg_emergency_sl_pct", 0.060)
                .clamp(0.02, 0.25),
            unhedged_max_hold_hours: cfg
                .get_f64("carry_unhedged_max_hold_hours", 2.0)
                .clamp(0.0, 72.0),
            min_pair_correlation: cfg
                .get_f64("carry_min_pair_correlation", 0.0)
                .clamp(0.0, 0.95),
        }
    }
}

/// Computes the pair round-trip cost in bps of leg notional: both legs enter and exit once
/// (`2 * (maker_fee_bps + taker_fee_bps)`), clamping `maker_fee_bps` in `-5.0..=100.0` (signed
/// rebates allowed) and flooring final cost at `0.0`.
pub fn carry_round_trip_cost_bps(maker_fee_bps: f64, taker_fee_bps: f64) -> f64 {
    let maker = if maker_fee_bps.is_finite() {
        maker_fee_bps.clamp(-5.0, 100.0)
    } else {
        1.5
    };
    let taker = if taker_fee_bps.is_finite() {
        taker_fee_bps.clamp(0.0, 100.0)
    } else {
        4.5
    };
    (2.0 * (maker + taker)).max(0.0)
}

/// A matched long/short carry pair with signed portfolio weights.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CarryPair {
    pub long_asset_id: i64,
    pub short_asset_id: i64,
    pub long_weight: f64,
    pub short_weight: f64,
    pub spread_bps: f64,
    /// `true` when at least one leg is an already-held carry leg retained from a prior cycle.
    pub retained: bool,
}

/// A single signed carry leg (`leg_weight > 0` long, `< 0` short).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CarryLeg {
    pub asset_id: i64,
    pub leg_weight: f64,
    /// Net hourly spread (bps) of the pair this leg belongs to (reference spread when unhedged).
    pub spread_bps: f64,
    /// Opposite leg asset id (`None` for a retained leg temporarily left unhedged).
    pub partner_asset_id: Option<i64>,
    /// `true` when this leg is an already-held carry leg retained from a prior cycle.
    pub retained: bool,
}

#[derive(Debug, Clone, Copy)]
struct Candidate {
    asset_id: i64,
    funding: f64,
    beta: f64,
}

#[derive(Debug, Clone, Copy)]
struct HeldLeg {
    cand: Candidate,
    entry_spread_bps: f64,
    age_hours: f64,
}

/// Returns the pair spread (bps) when `(long, short)` passes the spread, hold-edge, beta, and optional correlation gates.
fn passes_entry_gates(
    long: &Candidate,
    short: &Candidate,
    cfg: &CarrySleeveConfig,
    round_trip_cost_bps: f64,
    corr_map_opt: Option<&HashMap<(i64, i64), f64>>,
) -> Option<f64> {
    if long.asset_id == short.asset_id {
        return None;
    }
    let spread_bps = (short.funding - long.funding) * 10_000.0;
    if !spread_bps.is_finite() || spread_bps < cfg.min_spread_bps {
        return None;
    }
    let hold_hours = 24.0_f64.min(cfg.max_hold_hours);
    if spread_bps * hold_hours < cfg.min_hold_edge_mult * round_trip_cost_bps + 1.0 {
        return None;
    }
    if (short.beta - long.beta).abs() > cfg.max_pair_beta_gap {
        return None;
    }
    if cfg.min_pair_correlation.is_finite() && cfg.min_pair_correlation > 1e-6 {
        if let Some(corr_map) = corr_map_opt {
            if !corr_map.is_empty() {
                let rho = lookup_pairwise_corr(corr_map, long.asset_id, short.asset_id);
                if rho < cfg.min_pair_correlation {
                    return None;
                }
            }
        }
    }
    Some(spread_bps)
}

/// `true` while a retained pair's current spread is positive and not compressed below
/// `spread_compress_exit_ratio * entry_spread_bps` (ratio check only when entry spread is known).
fn spread_still_alive(
    current_spread_bps: f64,
    entry_spread_bps: f64,
    cfg: &CarrySleeveConfig,
) -> bool {
    if !current_spread_bps.is_finite() || current_spread_bps <= 0.0 {
        return false;
    }
    if entry_spread_bps.is_finite() && entry_spread_bps > 0.0 {
        current_spread_bps >= cfg.spread_compress_exit_ratio * entry_spread_bps
    } else {
        true
    }
}

/// Finds the best unused opposite-side partner for `anchor` (`anchor_is_long` selects the side).
fn best_partner(
    anchor: &Candidate,
    anchor_is_long: bool,
    pool: &[Candidate],
    used: &HashSet<i64>,
    cfg: &CarrySleeveConfig,
    round_trip_cost_bps: f64,
    corr_map_opt: Option<&HashMap<(i64, i64), f64>>,
) -> Option<(usize, f64)> {
    let mut best: Option<(usize, f64, f64)> = None;
    for (idx, cand) in pool.iter().enumerate() {
        if used.contains(&cand.asset_id) || cand.asset_id == anchor.asset_id {
            continue;
        }
        let gated = if anchor_is_long {
            passes_entry_gates(anchor, cand, cfg, round_trip_cost_bps, corr_map_opt)
        } else {
            passes_entry_gates(cand, anchor, cfg, round_trip_cost_bps, corr_map_opt)
        };
        let Some(spread_bps) = gated else {
            continue;
        };
        // Highest spread wins; beta gap breaks near-ties (2 bps of spread per 1.0 of beta gap).
        let score = 2.0 * (cand.beta - anchor.beta).abs() - spread_bps;
        if best.is_none_or(|(_, best_score, _)| score < best_score) {
            best = Some((idx, score, spread_bps));
        }
    }
    best.map(|(idx, _, spread)| (idx, spread))
}

/// Evaluates the carry sleeve and returns matched pairs using spot funding as the expectation
/// (legacy entrypoint: no clock, default round-trip cost).
///
/// `beta_by_asset` is the market beta map already computed by Sleeve 1; when an asset is
/// missing from the map a beta of 1.0 is assumed.
pub fn evaluate_carry_sleeve(
    assets: &[ExchangeAsset],
    held_contexts: &HashMap<i64, HeldPositionContext>,
    cfg: &CarrySleeveConfig,
    beta_by_asset: &HashMap<i64, f64>,
) -> Vec<CarryPair> {
    evaluate_carry_sleeve_with_expected(
        assets,
        held_contexts,
        cfg,
        beta_by_asset,
        &HashMap::new(),
        0,
        DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
    )
}

/// Evaluates the carry sleeve against `expected_funding_by_asset` (falling back to spot funding)
/// and returns the hedged pairs (new and retained). Unhedged retained legs are only visible via
/// [`evaluate_carry_sleeve_legs_with_expected`].
pub fn evaluate_carry_sleeve_with_expected(
    assets: &[ExchangeAsset],
    held_contexts: &HashMap<i64, HeldPositionContext>,
    cfg: &CarrySleeveConfig,
    beta_by_asset: &HashMap<i64, f64>,
    expected_funding_by_asset: &HashMap<i64, f64>,
    now_ms: i64,
    round_trip_cost_bps: f64,
) -> Vec<CarryPair> {
    let legs = evaluate_carry_sleeve_legs_with_expected(
        assets,
        held_contexts,
        cfg,
        beta_by_asset,
        expected_funding_by_asset,
        now_ms,
        round_trip_cost_bps,
    );
    carry_legs_to_pairs(&legs)
}

/// Groups hedged [`CarryLeg`]s back into [`CarryPair`]s (unhedged legs are omitted).
pub fn carry_legs_to_pairs(legs: &[CarryLeg]) -> Vec<CarryPair> {
    let by_id: HashMap<i64, &CarryLeg> = legs.iter().map(|l| (l.asset_id, l)).collect();
    let mut pairs = Vec::new();
    for leg in legs {
        if leg.leg_weight <= 0.0 {
            continue;
        }
        let Some(partner_id) = leg.partner_asset_id else {
            continue;
        };
        let Some(short) = by_id.get(&partner_id) else {
            continue;
        };
        if short.leg_weight >= 0.0 || short.partner_asset_id != Some(leg.asset_id) {
            continue;
        }
        pairs.push(CarryPair {
            long_asset_id: leg.asset_id,
            short_asset_id: short.asset_id,
            long_weight: leg.leg_weight,
            short_weight: short.leg_weight,
            spread_bps: leg.spread_bps,
            retained: leg.retained || short.retained,
        });
    }
    pairs
}

/// Full Sleeve 4 evaluation returning signed legs, including retained held carry legs.
///
/// 1. Held carry legs (`ctx.is_carry_pair && |current_weight| > 1e-4`) are retained while
///    `age_hours < max_hold_hours`, `carry_flip_hours < flip_exit_hours`, and the current pair
///    spread stays `> 0` and `>= spread_compress_exit_ratio * entry_spread` (when known).
/// 2. A retained leg left without a partner is re-hedged with the best fresh opposite candidate;
///    otherwise it is kept unhedged until `unhedged_max_hold_hours` (`0.0` disables eviction).
/// 3. Remaining `max_pairs` slots are filled from all liquid Tier-1 assets ranked by expected
///    funding (ascending longs, descending shorts). Assets held in non-carry sleeves are excluded.
pub fn evaluate_carry_sleeve_legs_with_expected(
    assets: &[ExchangeAsset],
    held_contexts: &HashMap<i64, HeldPositionContext>,
    cfg: &CarrySleeveConfig,
    beta_by_asset: &HashMap<i64, f64>,
    expected_funding_by_asset: &HashMap<i64, f64>,
    now_ms: i64,
    round_trip_cost_bps: f64,
) -> Vec<CarryLeg> {
    evaluate_carry_sleeve_legs_with_expected_and_blocked(
        assets,
        held_contexts,
        cfg,
        beta_by_asset,
        expected_funding_by_asset,
        now_ms,
        round_trip_cost_bps,
        &HashSet::new(),
    )
}

/// Full Sleeve 4 evaluation returning signed legs, including retained held carry legs, while
/// excluding `blocked_fresh_ids` (e.g. cooldown or active directional-sleeve conflicts) from
/// fresh candidate admission (both fresh pairing and unhedged re-hedging).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_carry_sleeve_legs_with_expected_and_blocked(
    assets: &[ExchangeAsset],
    held_contexts: &HashMap<i64, HeldPositionContext>,
    cfg: &CarrySleeveConfig,
    beta_by_asset: &HashMap<i64, f64>,
    expected_funding_by_asset: &HashMap<i64, f64>,
    now_ms: i64,
    round_trip_cost_bps: f64,
    blocked_fresh_ids: &HashSet<i64>,
) -> Vec<CarryLeg> {
    evaluate_carry_sleeve_legs_with_corr(
        assets,
        held_contexts,
        cfg,
        beta_by_asset,
        expected_funding_by_asset,
        now_ms,
        round_trip_cost_bps,
        blocked_fresh_ids,
        None,
    )
}

/// Full Sleeve 4 evaluation accepting an optional causal pairwise correlation map so delta-neutral
/// carry pairs can require `corr(long, short) >= cfg.min_pair_correlation` (same-sector basis hedging).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_carry_sleeve_legs_with_corr(
    assets: &[ExchangeAsset],
    held_contexts: &HashMap<i64, HeldPositionContext>,
    cfg: &CarrySleeveConfig,
    beta_by_asset: &HashMap<i64, f64>,
    expected_funding_by_asset: &HashMap<i64, f64>,
    now_ms: i64,
    round_trip_cost_bps: f64,
    blocked_fresh_ids: &HashSet<i64>,
    corr_map_opt: Option<&HashMap<(i64, i64), f64>>,
) -> Vec<CarryLeg> {
    if !cfg.enabled || cfg.budget <= 1e-6 || cfg.max_pairs == 0 {
        return Vec::new();
    }
    let cost_bps = if round_trip_cost_bps.is_finite() && round_trip_cost_bps >= 0.0 {
        round_trip_cost_bps
    } else {
        DEFAULT_CARRY_ROUND_TRIP_COST_BPS
    };

    let mut fresh: Vec<Candidate> = Vec::new();
    let mut held_longs: Vec<HeldLeg> = Vec::new();
    let mut held_shorts: Vec<HeldLeg> = Vec::new();
    let mut used: HashSet<i64> = HashSet::new();
    let mut tier1_funding: Vec<(i64, f64)> = Vec::new();

    for asset in assets {
        let funding = expected_funding_by_asset
            .get(&asset.id)
            .copied()
            .filter(|f| f.is_finite())
            .unwrap_or(asset.funding_rate_hourly);
        let beta = beta_by_asset
            .get(&asset.id)
            .copied()
            .filter(|b| b.is_finite())
            .unwrap_or(1.0);
        let cand = Candidate {
            asset_id: asset.id,
            funding,
            beta,
        };
        let mark_ok = asset.mark_price.is_finite() && asset.mark_price > 0.0;
        let tier1 = (asset.is_core_eligible || asset.is_event_eligible)
            && mark_ok
            && funding.is_finite()
            && asset.open_interest_usdc >= cfg.min_oi_usdc
            && asset.day_volume_usdc >= cfg.min_day_volume_usdc
            && asset.max_leverage >= 10.0;
        if tier1 {
            tier1_funding.push((asset.id, funding));
        }

        let held_ctx = held_contexts
            .get(&asset.id)
            .filter(|c| c.current_weight.is_finite() && c.current_weight.abs() > 1e-4);
        if let Some(ctx) = held_ctx {
            // Held assets are never re-paired as fresh candidates.
            used.insert(asset.id);
            if !ctx.is_carry_pair || !mark_ok || !funding.is_finite() {
                continue;
            }
            let age_hours = if ctx.opened_at_ms > 0 && now_ms > ctx.opened_at_ms {
                (now_ms - ctx.opened_at_ms) as f64 / 3_600_000.0
            } else {
                0.0
            };
            if age_hours >= cfg.max_hold_hours {
                continue;
            }
            let flip_hours = if ctx.carry_flip_hours.is_finite() {
                ctx.carry_flip_hours.max(0.0)
            } else {
                0.0
            };
            if flip_hours >= cfg.flip_exit_hours {
                continue;
            }
            let leg = HeldLeg {
                cand,
                entry_spread_bps: ctx.carry_entry_spread_bps,
                age_hours,
            };
            if ctx.current_weight > 0.0 {
                held_longs.push(leg);
            } else {
                held_shorts.push(leg);
            }
            continue;
        }
        if tier1 && !blocked_fresh_ids.contains(&asset.id) {
            fresh.push(cand);
        }
    }

    // (leg candidate, signed side, partner id, spread, retained)
    let mut emitted: Vec<(i64, f64, Option<i64>, f64, bool)> = Vec::new();
    let mut slots_used = 0usize;

    // 1. Retained hedged pairs: lowest-funding held longs vs highest-funding held shorts.
    held_longs.sort_by(|a, b| a.cand.funding.total_cmp(&b.cand.funding));
    held_shorts.sort_by(|a, b| b.cand.funding.total_cmp(&a.cand.funding));
    let n_zip = held_longs.len().min(held_shorts.len());
    for i in 0..n_zip {
        let l = held_longs[i];
        let s = held_shorts[i];
        let spread_bps = (s.cand.funding - l.cand.funding) * 10_000.0;
        let entry = l.entry_spread_bps.max(s.entry_spread_bps);
        if !spread_still_alive(spread_bps, entry, cfg) {
            continue;
        }
        emitted.push((
            l.cand.asset_id,
            1.0,
            Some(s.cand.asset_id),
            spread_bps,
            true,
        ));
        emitted.push((
            s.cand.asset_id,
            -1.0,
            Some(l.cand.asset_id),
            spread_bps,
            true,
        ));
        slots_used += 1;
    }

    // 2. Unhedged retained legs: re-hedge with a fresh partner, or hold until the unhedged clock expires.
    let mut longs_sorted = fresh.clone();
    longs_sorted.sort_by(|a, b| a.funding.total_cmp(&b.funding));
    let mut shorts_sorted = fresh.clone();
    shorts_sorted.sort_by(|a, b| b.funding.total_cmp(&a.funding));
    // Reference funding for an unhedged leg: mean expected funding of the other Tier-1 assets.
    let tier1_mean_excluding = |asset_id: i64| -> Option<f64> {
        let (sum, count) = tier1_funding
            .iter()
            .filter(|(id, _)| *id != asset_id)
            .fold((0.0, 0usize), |(s, c), (_, f)| (s + f, c + 1));
        (count > 0).then_some(sum / count as f64)
    };

    let leftovers: Vec<(HeldLeg, bool)> = held_longs
        .iter()
        .skip(n_zip)
        .map(|l| (*l, true))
        .chain(held_shorts.iter().skip(n_zip).map(|s| (*s, false)))
        .collect();
    for (leg, is_long) in leftovers {
        let pool = if is_long {
            &shorts_sorted
        } else {
            &longs_sorted
        };
        if let Some((idx, spread_bps)) =
            best_partner(&leg.cand, is_long, pool, &used, cfg, cost_bps, corr_map_opt)
        {
            if spread_still_alive(spread_bps, leg.entry_spread_bps, cfg) {
                let partner = pool[idx];
                used.insert(partner.asset_id);
                let side = if is_long { 1.0 } else { -1.0 };
                emitted.push((
                    leg.cand.asset_id,
                    side,
                    Some(partner.asset_id),
                    spread_bps,
                    true,
                ));
                emitted.push((
                    partner.asset_id,
                    -side,
                    Some(leg.cand.asset_id),
                    spread_bps,
                    false,
                ));
                slots_used += 1;
                continue;
            }
        }
        if cfg.unhedged_max_hold_hours > 0.0 && leg.age_hours >= cfg.unhedged_max_hold_hours {
            continue;
        }
        let ref_spread_bps = match tier1_mean_excluding(leg.cand.asset_id) {
            Some(mean) if is_long => (mean - leg.cand.funding) * 10_000.0,
            Some(mean) => (leg.cand.funding - mean) * 10_000.0,
            None => leg.entry_spread_bps,
        };
        if !spread_still_alive(ref_spread_bps, leg.entry_spread_bps, cfg) {
            continue;
        }
        let side = if is_long { 1.0 } else { -1.0 };
        emitted.push((leg.cand.asset_id, side, None, ref_spread_bps, true));
        slots_used += 1;
    }

    // 3. Fresh pairs fill the remaining slots.
    let fresh_slots = cfg.max_pairs.saturating_sub(slots_used);
    let mut new_pairs = 0usize;
    for long in &longs_sorted {
        if new_pairs >= fresh_slots {
            break;
        }
        if used.contains(&long.asset_id) {
            continue;
        }
        let Some((idx, spread_bps)) = best_partner(
            long,
            true,
            &shorts_sorted,
            &used,
            cfg,
            cost_bps,
            corr_map_opt,
        ) else {
            continue;
        };
        let short = shorts_sorted[idx];
        used.insert(long.asset_id);
        used.insert(short.asset_id);
        emitted.push((long.asset_id, 1.0, Some(short.asset_id), spread_bps, false));
        emitted.push((short.asset_id, -1.0, Some(long.asset_id), spread_bps, false));
        new_pairs += 1;
    }

    let total_slots = slots_used + new_pairs;
    if total_slots == 0 {
        return Vec::new();
    }
    let leg_weight = cfg.budget / (2.0 * total_slots as f64);
    emitted
        .into_iter()
        .map(
            |(asset_id, side, partner_asset_id, spread_bps, retained)| CarryLeg {
                asset_id,
                leg_weight: round_dp(side * leg_weight, 6),
                spread_bps: round_dp(spread_bps, 4),
                partner_asset_id,
                retained,
            },
        )
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_core::ExchangeAsset;

    const NOW: i64 = 1_700_000_000_000;
    const HOUR: i64 = 3_600_000;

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

    fn liquid(id: i64, funding: f64) -> ExchangeAsset {
        asset(id, funding, 5_000_000.0, 500_000.0)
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
            ..CarrySleeveConfig::default()
        }
    }

    fn v22_cfg() -> CarrySleeveConfig {
        CarrySleeveConfig {
            budget: 0.30,
            min_oi_usdc: 1_000_000.0,
            min_day_volume_usdc: 100_000.0,
            ..CarrySleeveConfig::default()
        }
    }

    fn held_carry(weight: f64, entry_spread_bps: f64, age_hours: i64) -> HeldPositionContext {
        HeldPositionContext {
            current_weight: weight,
            opened_at_ms: NOW - age_hours * HOUR,
            is_carry_pair: true,
            carry_entry_spread_bps: entry_spread_bps,
            ..Default::default()
        }
    }

    fn eval(
        assets: &[ExchangeAsset],
        held: &HashMap<i64, HeldPositionContext>,
        c: &CarrySleeveConfig,
    ) -> Vec<CarryLeg> {
        evaluate_carry_sleeve_legs_with_expected(
            assets,
            held,
            c,
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
        )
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
        assert!(!p.retained);
    }

    #[test]
    fn skips_when_spread_too_small() {
        let assets = vec![liquid(1, -0.00002), liquid(2, 0.00004)];
        let pairs = evaluate_carry_sleeve(&assets, &HashMap::new(), &cfg(), &HashMap::new());
        assert!(pairs.is_empty());
    }

    #[test]
    fn disabled_returns_empty() {
        let assets = vec![liquid(1, -0.0010), liquid(2, 0.0012)];
        let mut c = cfg();
        c.enabled = false;
        let pairs = evaluate_carry_sleeve(&assets, &HashMap::new(), &c, &HashMap::new());
        assert!(pairs.is_empty());
        let mut z = cfg();
        z.budget = 0.0;
        assert!(evaluate_carry_sleeve(&assets, &HashMap::new(), &z, &HashMap::new()).is_empty());
    }

    #[test]
    fn test_v22_config_defaults_and_from_config_map_clamps() {
        let d = CarrySleeveConfig::default();
        assert!((d.min_spread_bps - 0.75).abs() < 1e-12);
        assert_eq!(d.max_pairs, 3);
        assert!((d.min_hold_edge_mult - 2.0).abs() < 1e-12);
        assert!((d.spread_compress_exit_ratio - 0.50).abs() < 1e-12);
        assert!((d.flip_exit_hours - 2.0).abs() < 1e-12);
        assert!((d.sl_pct - 0.018).abs() < 1e-12);
        assert!((d.pair_sl_pct - 0.030).abs() < 1e-12);
        assert!((d.leg_emergency_sl_pct - 0.060).abs() < 1e-12);
        assert!((d.unhedged_max_hold_hours - 2.0).abs() < 1e-12);
        assert!((d.budget - 0.15).abs() < 1e-12);

        let empty = CarrySleeveConfig::from_config_map(&ConfigMap::new());
        assert_eq!(empty, d);

        let mut cm = ConfigMap::new();
        cm.insert("carry_min_spread_bps", "0.01");
        cm.insert("carry_max_pairs", "9");
        cm.insert("carry_min_hold_edge_mult", "50");
        cm.insert("carry_spread_compress_exit_ratio", "0.99");
        cm.insert("carry_flip_exit_hours", "0.1");
        cm.insert("carry_sl_pct", "0.5");
        cm.insert("carry_pair_sl_pct", "0.5");
        cm.insert("carry_leg_emergency_sl_pct", "0.5");
        cm.insert("carry_unhedged_max_hold_hours", "100");
        let c = CarrySleeveConfig::from_config_map(&cm);
        assert!((c.min_spread_bps - 0.1).abs() < 1e-12);
        assert_eq!(c.max_pairs, 4);
        assert!((c.min_hold_edge_mult - 10.0).abs() < 1e-12);
        assert!((c.spread_compress_exit_ratio - 0.95).abs() < 1e-12);
        assert!((c.flip_exit_hours - 0.5).abs() < 1e-12);
        assert!((c.sl_pct - 0.10).abs() < 1e-12);
        assert!((c.pair_sl_pct - 0.15).abs() < 1e-12);
        assert!((c.leg_emergency_sl_pct - 0.25).abs() < 1e-12);
        assert!((c.unhedged_max_hold_hours - 72.0).abs() < 1e-12);

        let mut cm_lo = ConfigMap::new();
        cm_lo.insert("carry_pair_sl_pct", "-0.1");
        cm_lo.insert("carry_leg_emergency_sl_pct", "0.001");
        let c_lo = CarrySleeveConfig::from_config_map(&cm_lo);
        assert!((c_lo.pair_sl_pct - 0.0).abs() < 1e-12);
        assert!((c_lo.leg_emergency_sl_pct - 0.02).abs() < 1e-12);

        // Serde defaults fill missing v2.2 keys
        let parsed: CarrySleeveConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed, d);
        assert!((carry_round_trip_cost_bps(1.5, 4.5) - 12.0).abs() < 1e-12);
        assert!((carry_round_trip_cost_bps(-0.3, 2.8) - 5.0).abs() < 1e-12);
        assert_eq!(carry_round_trip_cost_bps(-5.0, 0.0), 0.0);
        assert_eq!(carry_round_trip_cost_bps(-20.0, 1.0), 0.0);
        assert!((carry_round_trip_cost_bps(f64::NAN, f64::NAN) - 12.0).abs() < 1e-12);
    }

    #[test]
    fn test_v22_positive_vs_higher_positive_spread_is_paired() {
        // Both legs positive: long pays 0.2 bps/h, short receives 2.8 bps/h -> 2.6 bps/h net spread.
        let assets = vec![liquid(1, 0.00002), liquid(2, 0.00028)];
        let pairs = evaluate_carry_sleeve_with_expected(
            &assets,
            &HashMap::new(),
            &v22_cfg(),
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
        );
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].long_asset_id, 1);
        assert_eq!(pairs[0].short_asset_id, 2);
        assert!((pairs[0].spread_bps - 2.6).abs() < 1e-9);
        assert!((pairs[0].long_weight - 0.15).abs() < 1e-9);
        assert!((pairs[0].short_weight + 0.15).abs() < 1e-9);
    }

    #[test]
    fn test_v22_hold_edge_gate_and_beta_gap_gate() {
        // 0.9 bps/h clears min_spread (0.75) but 0.9 * 24 = 21.6 < 2.0 * 12 + 1 = 25 -> rejected
        let assets = vec![liquid(1, 0.00001), liquid(2, 0.00010)];
        assert!(eval(&assets, &HashMap::new(), &v22_cfg()).is_empty());
        // Cheaper round-trip (6 bps): 21.6 >= 13 -> accepted
        let cheap = evaluate_carry_sleeve_legs_with_expected(
            &assets,
            &HashMap::new(),
            &v22_cfg(),
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            6.0,
        );
        assert_eq!(cheap.len(), 2);
        // Short max_hold_hours shrinks the edge horizon: 0.9 * 10 = 9 < 13 -> rejected
        let short_hold = CarrySleeveConfig {
            max_hold_hours: 10.0,
            ..v22_cfg()
        };
        let none = evaluate_carry_sleeve_legs_with_expected(
            &assets,
            &HashMap::new(),
            &short_hold,
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            6.0,
        );
        assert!(none.is_empty());

        // Beta gap gate
        let wide = vec![liquid(1, -0.0002), liquid(2, 0.0004)];
        let betas = HashMap::from([(1, 0.8), (2, 1.6)]);
        let gapped = evaluate_carry_sleeve_legs_with_expected(
            &wide,
            &HashMap::new(),
            &v22_cfg(),
            &betas,
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
        );
        assert!(gapped.is_empty());
    }

    #[test]
    fn test_v22_expected_funding_overrides_spot_and_liquidity_filters() {
        // Spot rates are flat; expected funding reveals the spread.
        let assets = vec![liquid(1, 0.00001), liquid(2, 0.00001)];
        let expected = HashMap::from([(1, -0.00010), (2, 0.00020)]);
        let legs = evaluate_carry_sleeve_legs_with_expected(
            &assets,
            &HashMap::new(),
            &v22_cfg(),
            &HashMap::new(),
            &expected,
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
        );
        assert_eq!(legs.len(), 2);
        assert!(legs.iter().any(|l| l.asset_id == 1 && l.leg_weight > 0.0));
        assert!(legs.iter().any(|l| l.asset_id == 2 && l.leg_weight < 0.0));
        assert!(eval(&assets, &HashMap::new(), &v22_cfg()).is_empty());

        // Low OI, low volume, and low max leverage assets are excluded from ranking.
        let mut low_oi = liquid(3, -0.0010);
        low_oi.open_interest_usdc = 10_000.0;
        let mut low_vol = liquid(4, 0.0010);
        low_vol.day_volume_usdc = 1_000.0;
        let mut low_lev = liquid(5, 0.0012);
        low_lev.max_leverage = 5.0;
        let filtered = eval(&[low_oi, low_vol, low_lev], &HashMap::new(), &v22_cfg());
        assert!(filtered.is_empty());
    }

    #[test]
    fn test_v22_ranks_all_assets_respects_max_pairs_and_excludes_non_carry_held() {
        let assets = vec![
            liquid(1, -0.00030),
            liquid(2, -0.00020),
            liquid(3, -0.00010),
            liquid(4, 0.00040),
            liquid(5, 0.00030),
            liquid(6, 0.00020),
            liquid(7, 0.00005),
            liquid(8, 0.00006),
        ];
        let c = CarrySleeveConfig {
            max_pairs: 2,
            ..v22_cfg()
        };
        let legs = eval(&assets, &HashMap::new(), &c);
        let pairs = carry_legs_to_pairs(&legs);
        assert_eq!(pairs.len(), 2);
        assert_eq!((pairs[0].long_asset_id, pairs[0].short_asset_id), (1, 4));
        assert_eq!((pairs[1].long_asset_id, pairs[1].short_asset_id), (2, 5));
        for l in &legs {
            assert!((l.leg_weight.abs() - 0.075).abs() < 1e-9);
        }

        // Asset 1 held in a directional (non-carry) sleeve is excluded from new pairs.
        let held = HashMap::from([(
            1,
            HeldPositionContext {
                current_weight: 0.10,
                ..Default::default()
            },
        )]);
        let legs_ex = eval(&assets, &held, &c);
        assert!(legs_ex.iter().all(|l| l.asset_id != 1));
        let pairs_ex = carry_legs_to_pairs(&legs_ex);
        assert_eq!(
            (pairs_ex[0].long_asset_id, pairs_ex[0].short_asset_id),
            (2, 4)
        );
    }

    #[test]
    fn test_v22_held_pair_retention_and_exit_conditions() {
        // Held pair entered at 20 bps/h; current spread 15 bps/h (>= 0.5 * 20) -> retained.
        let assets = vec![liquid(1, -0.00050), liquid(2, 0.00100)];
        let held = HashMap::from([
            (1, held_carry(0.05, 20.0, 3)),
            (2, held_carry(-0.05, 20.0, 3)),
        ]);
        let legs = eval(&assets, &held, &v22_cfg());
        assert_eq!(legs.len(), 2);
        let l1 = legs.iter().find(|l| l.asset_id == 1).unwrap();
        let l2 = legs.iter().find(|l| l.asset_id == 2).unwrap();
        assert!(l1.retained && l2.retained);
        assert!(l1.leg_weight > 0.0 && l2.leg_weight < 0.0);
        assert!((l1.spread_bps - 15.0).abs() < 1e-9);
        assert_eq!(l1.partner_asset_id, Some(2));
        let pairs = carry_legs_to_pairs(&legs);
        assert_eq!(pairs.len(), 1);
        assert!(pairs[0].retained);

        // Retention ignores min_spread / edge gates: a small but uncompressed spread stays held.
        let small = vec![liquid(1, 0.00001), liquid(2, 0.00005)];
        let held_small = HashMap::from([
            (1, held_carry(0.05, 0.6, 1)),
            (2, held_carry(-0.05, 0.6, 1)),
        ]);
        assert_eq!(eval(&small, &held_small, &v22_cfg()).len(), 2);

        // Spread compression below 50% of entry -> exit (no legs emitted, no re-entry this cycle).
        let compressed = vec![liquid(1, -0.00020), liquid(2, 0.00060)];
        assert!(eval(&compressed, &held, &v22_cfg()).is_empty());

        // Non-positive spread -> exit even without a known entry spread.
        let flipped = vec![liquid(1, 0.00030), liquid(2, 0.00010)];
        let held_no_entry = HashMap::from([
            (1, held_carry(0.05, 0.0, 1)),
            (2, held_carry(-0.05, 0.0, 1)),
        ]);
        assert!(eval(&flipped, &held_no_entry, &v22_cfg()).is_empty());

        // Funding flip clock at/after flip_exit_hours -> exit.
        let mut flip_held = held.clone();
        for ctx in flip_held.values_mut() {
            ctx.carry_flip_hours = 2.5;
        }
        assert!(eval(&assets, &flip_held, &v22_cfg()).is_empty());

        // Max hold age reached -> exit.
        let aged = HashMap::from([
            (1, held_carry(0.05, 20.0, 121)),
            (2, held_carry(-0.05, 20.0, 121)),
        ]);
        assert!(eval(&assets, &aged, &v22_cfg()).is_empty());

        // Retained pair counts against max_pairs and shares the budget with fresh pairs.
        let mut more = assets.clone();
        more.push(liquid(3, -0.00040));
        more.push(liquid(4, 0.00080));
        let legs_more = eval(&more, &held, &v22_cfg());
        assert_eq!(legs_more.len(), 4);
        for l in &legs_more {
            assert!((l.leg_weight.abs() - 0.075).abs() < 1e-9);
        }
        let one_slot = CarrySleeveConfig {
            max_pairs: 1,
            ..v22_cfg()
        };
        let legs_one = eval(&more, &held, &one_slot);
        assert_eq!(legs_one.len(), 2);
        assert!(legs_one.iter().all(|l| l.retained));
    }

    #[test]
    fn test_v22_unhedged_leg_rehedge_hold_and_eviction() {
        // Held long leg 1 lost its short partner; fresh asset 3 can re-hedge it.
        let assets = vec![liquid(1, -0.00030), liquid(3, 0.00050)];
        let held = HashMap::from([(1, held_carry(0.05, 10.0, 1))]);
        let legs = eval(&assets, &held, &v22_cfg());
        assert_eq!(legs.len(), 2);
        let l1 = legs.iter().find(|l| l.asset_id == 1).unwrap();
        let l3 = legs.iter().find(|l| l.asset_id == 3).unwrap();
        assert!(l1.retained && !l3.retained);
        assert_eq!(l1.partner_asset_id, Some(3));
        assert!(l3.leg_weight < 0.0);
        assert_eq!(carry_legs_to_pairs(&legs).len(), 1);

        // No re-hedge partner (beta gap blocks asset 9): unhedged leg held while
        // age < unhedged_max_hold_hours and its spread vs the Tier-1 mean (3.0 bps) stays alive.
        let lonely = vec![liquid(1, -0.00030), liquid(9, 0.00000)];
        let betas = HashMap::from([(1, 1.0), (9, 2.0)]);
        let eval_b = |held: &HashMap<i64, HeldPositionContext>, c: &CarrySleeveConfig| {
            evaluate_carry_sleeve_legs_with_expected(
                &lonely,
                held,
                c,
                &betas,
                &HashMap::new(),
                NOW,
                DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
            )
        };
        let held = HashMap::from([(1, held_carry(0.05, 4.0, 1))]);
        let legs_hold = eval_b(&held, &v22_cfg());
        assert_eq!(legs_hold.len(), 1);
        assert_eq!(legs_hold[0].asset_id, 1);
        assert_eq!(legs_hold[0].partner_asset_id, None);
        assert!(legs_hold[0].leg_weight > 0.0);
        assert!((legs_hold[0].spread_bps - 3.0).abs() < 1e-9);
        assert!(carry_legs_to_pairs(&legs_hold).is_empty());

        // Reference spread compressed below 50% of entry -> exit.
        let held_compressed = HashMap::from([(1, held_carry(0.05, 10.0, 1))]);
        assert!(eval_b(&held_compressed, &v22_cfg()).is_empty());

        // Unhedged for >= 2h -> evicted.
        let held_old = HashMap::from([(1, held_carry(0.05, 4.0, 3))]);
        assert!(eval_b(&held_old, &v22_cfg()).is_empty());

        // unhedged_max_hold_hours = 0.0 disables eviction.
        let no_evict = CarrySleeveConfig {
            unhedged_max_hold_hours: 0.0,
            ..v22_cfg()
        };
        assert_eq!(eval_b(&held_old, &no_evict).len(), 1);
    }

    #[test]
    fn test_blocked_fresh_assets_excluded_from_pairing_and_rehedge_with_fallback() {
        // 1. Fresh pairing: asset 2 has highest funding (+0.0010) but is blocked (cooldown/conflict).
        //    S4 must skip asset 2 and pair asset 1 (-0.0005) with next unblocked asset 3 (+0.0004).
        let assets = vec![liquid(1, -0.00050), liquid(2, 0.00100), liquid(3, 0.00040)];
        let blocked = HashSet::from([2_i64]);
        let legs = evaluate_carry_sleeve_legs_with_expected_and_blocked(
            &assets,
            &HashMap::new(),
            &v22_cfg(),
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
            &blocked,
        );
        let pairs = carry_legs_to_pairs(&legs);
        assert_eq!(pairs.len(), 1);
        assert_eq!((pairs[0].long_asset_id, pairs[0].short_asset_id), (1, 3));
        assert!(legs.iter().all(|l| l.asset_id != 2));

        // 2. When NO unblocked partner exists, blocked asset exclusion produces zero orphan legs.
        let two_only = vec![liquid(1, -0.00050), liquid(2, 0.00100)];
        let orphan_check = evaluate_carry_sleeve_legs_with_expected_and_blocked(
            &two_only,
            &HashMap::new(),
            &v22_cfg(),
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
            &blocked,
        );
        assert!(orphan_check.is_empty());

        // 3. Unhedged retained leg re-hedge: held long asset 10 skips blocked asset 2 and
        //    re-hedges with next unblocked short asset 3.
        let rehedge_assets = vec![liquid(10, -0.00040), liquid(2, 0.00100), liquid(3, 0.00050)];
        let held = HashMap::from([(10, held_carry(0.05, 10.0, 1))]);
        let rehedged = evaluate_carry_sleeve_legs_with_expected_and_blocked(
            &rehedge_assets,
            &held,
            &v22_cfg(),
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
            &blocked,
        );
        assert_eq!(rehedged.len(), 2);
        let l10 = rehedged.iter().find(|l| l.asset_id == 10).unwrap();
        let l3 = rehedged.iter().find(|l| l.asset_id == 3).unwrap();
        assert_eq!(l10.partner_asset_id, Some(3));
        assert_eq!(l3.partner_asset_id, Some(10));
        assert!(rehedged.iter().all(|l| l.asset_id != 2));

        // 4. Held unhedged leg with only a blocked partner must NOT re-hedge with the blocked asset
        //    (and cleanly exits once unhedged_max_hold_hours expires without emitting a pair).
        let blocked_only = vec![liquid(10, -0.00040), liquid(2, 0.00100)];
        let hold_unhedged = evaluate_carry_sleeve_legs_with_expected_and_blocked(
            &blocked_only,
            &held,
            &v22_cfg(),
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
            &blocked,
        );
        assert_eq!(hold_unhedged.len(), 1);
        assert_eq!(hold_unhedged[0].asset_id, 10);
        assert_eq!(hold_unhedged[0].partner_asset_id, None);

        let held_expired = HashMap::from([(10, held_carry(0.05, 10.0, 3))]);
        let expired_out = evaluate_carry_sleeve_legs_with_expected_and_blocked(
            &blocked_only,
            &held_expired,
            &v22_cfg(),
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
            &blocked,
        );
        assert!(expired_out.is_empty());
    }

    #[test]
    fn test_carry_sleeve_min_pair_correlation_gate() {
        // Asset 1 (-6 bps/hr) could pair with Asset 2 (+10 bps/hr, uncorrelated rho=0.15)
        // or Asset 3 (+6 bps/hr, correlated rho=0.80).
        let assets = vec![liquid(1, -0.00060), liquid(2, 0.00100), liquid(3, 0.00060)];
        let mut corr = HashMap::new();
        corr.insert(crate::correlation::corr_pair_key(1, 2), 0.15);
        corr.insert(crate::correlation::corr_pair_key(1, 3), 0.80);
        corr.insert(crate::correlation::corr_pair_key(2, 3), 0.20);

        // Disabled (min_pair_correlation = 0.0): picks widest spread pair (1, 2).
        let mut cfg_off = v22_cfg();
        cfg_off.min_pair_correlation = 0.0;
        let legs_off = evaluate_carry_sleeve_legs_with_corr(
            &assets,
            &HashMap::new(),
            &cfg_off,
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
            &HashSet::new(),
            Some(&corr),
        );
        let pairs_off = carry_legs_to_pairs(&legs_off);
        assert_eq!(pairs_off.len(), 1);
        assert_eq!(
            (pairs_off[0].long_asset_id, pairs_off[0].short_asset_id),
            (1, 2)
        );

        // Enabled (min_pair_correlation = 0.65): rejects uncorrelated (1, 2) and pairs correlated (1, 3).
        let mut cfg_on = v22_cfg();
        cfg_on.min_pair_correlation = 0.65;
        let legs_on = evaluate_carry_sleeve_legs_with_corr(
            &assets,
            &HashMap::new(),
            &cfg_on,
            &HashMap::new(),
            &HashMap::new(),
            NOW,
            DEFAULT_CARRY_ROUND_TRIP_COST_BPS,
            &HashSet::new(),
            Some(&corr),
        );
        let pairs_on = carry_legs_to_pairs(&legs_on);
        assert_eq!(pairs_on.len(), 1);
        assert_eq!(
            (pairs_on[0].long_asset_id, pairs_on[0].short_asset_id),
            (1, 3)
        );
    }
}
