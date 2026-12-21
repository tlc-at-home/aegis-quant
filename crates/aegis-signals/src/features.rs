//! Per-Cycle Feature Cache & Closed-Bar Indicator Memoizer (`aegis-signals::features`, Sec. 8).
//!
//! Eliminates redundant per-tick recomputation across Sleeves S1/S2/S3 and breadth calculation:
//! - Builds `btc_close_by_ts` once per cycle instead of once per asset.
//! - Computes liquidity quality, ATR, stack-allocated RSI/range position, and preliminary breadth in one pass.
//! - Memoizes closed-bar indicators (`annualized_vol`, `market_beta`, `raw_atr`, `active_bars`,
//!   72-bar range bounds, 18-bar channel, 20-bar volume average, and completed-bar EMA states)
//!   across 3-second ticks via [`BarCloseCache`] so live mark updates run in O(1) with zero Vec allocations.

use crate::breadth::{
    classify_market_regime, compute_regime_gate_state, compute_regime_gate_state_with_chop,
    effective_breadth_anchor_price, MarketBreadthSnapshot, RegimeGateConfig, RegimeGateState,
};
use crate::liquidity::{
    count_trailing_active_bars, evaluate_asset_liquidity_quality_with_bar_stats_and_floor,
    AssetLiquidityQuality, ATR_LOOKBACK_PERIOD, DEFAULT_TRADFI_MIN_RAW_ATR_BPS,
};
use aegis_core::indicators::{
    compute_annualized_vol_from_bars, compute_unfloored_atr, infer_bar_hours, timeframe_to_ms,
};
use aegis_core::{is_hip3_tradfi_coin, round_dp, ExchangeAsset, OhlcvBar};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

/// Absolute funding-rate magnitude below which a bar's `funding_rate` is treated as unpopulated.
pub const FUNDING_POPULATED_EPS: f64 = 1e-12;

/// Canonical 1-hour funding EWMA decay factor (24-hour span, half-life ~8.31h).
pub const FUNDING_EWMA_ALPHA_1H: f64 = 2.0 / 25.0;

/// Computes the wall-clock-normalized funding EWMA decay factor for `bar_hours` hours per bar,
/// matching the exact continuous-time half-life of `FUNDING_EWMA_ALPHA_1H` (`1 - (23/25)^bar_hours`).
/// Returns exact `2.0 / 25.0` on `1h` bars for bit-for-bit parity.
#[inline]
pub fn funding_ewma_alpha_for_bar_hours(bar_hours: f64) -> f64 {
    let eff_hours = if bar_hours.is_finite() && bar_hours > 0.0 {
        bar_hours.clamp(1.0 / 60.0, 24.0)
    } else {
        1.0
    };
    if (eff_hours - 1.0).abs() <= 1e-9 {
        FUNDING_EWMA_ALPHA_1H
    } else {
        (1.0 - (1.0 - FUNDING_EWMA_ALPHA_1H).powf(eff_hours)).clamp(0.001, 0.999)
    }
}

/// Causal legacy-1h-span EWMA of hourly funding (`alpha = 2 / 25` per bar), preserved bit-for-bit
/// with `v2.2.1` for S1 fallback parity (`carry_momentum`).
///
/// Live candles are upserted with `funding_rate = 0.0` until the funding backfill populates them,
/// so a bar whose `|funding_rate| <= 1e-12` is treated as unpopulated:
/// - When NO bar carries a finite non-zero funding print, returns `spot` (or `0.0` if `spot` is
///   non-finite) so unpopulated live candles never collapse the EWMA to zero.
/// - Otherwise the EWMA seeds on the first non-zero print (skipping leading `0.0` bars) and
///   steps causally across subsequent populated bars.
pub fn compute_funding_ewma(bars: &[OhlcvBar], spot: f64) -> f64 {
    compute_funding_ewma_with_bar_hours(bars, spot, 1.0)
}

/// Causal wall-clock 24h-span EWMA of hourly funding using inferred bar duration (`infer_bar_hours`).
pub fn compute_funding_ewma_wall_clock(bars: &[OhlcvBar], spot: f64) -> f64 {
    let bar_hours = if bars.is_empty() {
        1.0
    } else {
        infer_bar_hours(bars)
    };
    compute_funding_ewma_with_bar_hours(bars, spot, bar_hours)
}

/// Causal EWMA of hourly funding with an explicit `bar_hours` duration per bar.
pub fn compute_funding_ewma_with_bar_hours(bars: &[OhlcvBar], spot: f64, bar_hours: f64) -> f64 {
    let spot_safe = if spot.is_finite() { spot } else { 0.0 };
    let alpha = funding_ewma_alpha_for_bar_hours(bar_hours);
    let mut ewma = spot_safe;
    let mut have = false;
    for b in bars {
        let fr = b.funding_rate;
        if !fr.is_finite() || fr.abs() <= FUNDING_POPULATED_EPS {
            continue;
        }
        if !have {
            ewma = fr;
            have = true;
        } else {
            ewma += alpha * (fr - ewma);
        }
    }
    if have && ewma.is_finite() {
        ewma
    } else {
        spot_safe
    }
}

/// Blends spot and EWMA funding into the expected hourly funding rate (`0.25 * spot + 0.75 * ewma`).
#[inline]
pub fn compute_funding_expected_hourly(spot: f64, ewma: f64) -> f64 {
    let spot_safe = if spot.is_finite() { spot } else { 0.0 };
    let ewma_safe = if ewma.is_finite() { ewma } else { spot_safe };
    0.25 * spot_safe + 0.75 * ewma_safe
}

/// Maximum retained open-interest history window (24 hours).
pub const OI_HISTORY_MAX_AGE_MS: i64 = 24 * 3_600_000;
/// Minimum spacing between retained OI samples (60 seconds) to bound memory under 3s ticks.
pub const OI_HISTORY_MIN_SPACING_MS: i64 = 60_000;
/// Standard 1h OI change lookback.
pub const OI_CHANGE_LOOKBACK_1H_MS: i64 = 3_600_000;

/// Shared OI change computation: compares `latest` against the newest sample at or before
/// `latest_ts - lookback_ms` (iterated newest-first), rejecting references older than `2 * lookback_ms`.
fn oi_change_from_rev_iter<'a, I>(
    latest: (i64, f64),
    rev_samples: I,
    lookback_ms: i64,
) -> Option<f64>
where
    I: Iterator<Item = &'a (i64, f64)>,
{
    let (now_ts, now_oi) = latest;
    if lookback_ms <= 0 || now_ts <= 0 || !now_oi.is_finite() || now_oi <= 0.0 {
        return None;
    }
    let cutoff = now_ts.saturating_sub(lookback_ms);
    let max_age = lookback_ms.saturating_mul(2);
    for &(ts, oi) in rev_samples {
        if ts > cutoff {
            continue;
        }
        if now_ts.saturating_sub(ts) > max_age || !oi.is_finite() || oi <= 0.0 {
            return None;
        }
        let chg = (now_oi - oi) / oi;
        return chg.is_finite().then_some(chg);
    }
    None
}

/// Computes the fractional 1h OI change `(oi_now - oi_1h_ago) / oi_1h_ago` from a chronologically
/// ordered `(ts_ms, oi_usdc)` series, using its final element as "now".
/// Returns `None` when less than 1h of history exists or the reference sample is stale (`> 2h`).
pub fn compute_oi_change_1h_pct(samples: &[(i64, f64)]) -> Option<f64> {
    let latest = *samples.last()?;
    oi_change_from_rev_iter(latest, samples.iter().rev(), OI_CHANGE_LOOKBACK_1H_MS)
}

/// Per-asset rolling open-interest ring buffer of `(ts_ms, oi_usdc)` samples covering up to 24h.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AssetOiHistory {
    samples: VecDeque<(i64, f64)>,
    latest: Option<(i64, f64)>,
}

impl AssetOiHistory {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records an OI observation. Non-finite / non-positive values and out-of-order timestamps are
    /// ignored; samples closer than [`OI_HISTORY_MIN_SPACING_MS`] only refresh the latest reading.
    pub fn push(&mut self, ts_ms: i64, oi_usdc: f64) {
        if ts_ms <= 0 || !oi_usdc.is_finite() || oi_usdc <= 0.0 {
            return;
        }
        if let Some((latest_ts, _)) = self.latest {
            if ts_ms < latest_ts {
                return;
            }
        }
        self.latest = Some((ts_ms, oi_usdc));
        let append = match self.samples.back() {
            None => true,
            Some(&(back_ts, _)) => ts_ms.saturating_sub(back_ts) >= OI_HISTORY_MIN_SPACING_MS,
        };
        if append {
            self.samples.push_back((ts_ms, oi_usdc));
        }
        while let Some(&(front_ts, _)) = self.samples.front() {
            if ts_ms.saturating_sub(front_ts) > OI_HISTORY_MAX_AGE_MS {
                self.samples.pop_front();
            } else {
                break;
            }
        }
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty() && self.latest.is_none()
    }

    /// Most recent `(ts_ms, oi_usdc)` observation.
    pub fn latest(&self) -> Option<(i64, f64)> {
        self.latest
    }

    /// Oldest retained `(ts_ms, oi_usdc)` sample.
    pub fn oldest(&self) -> Option<(i64, f64)> {
        self.samples.front().copied()
    }

    /// Fractional OI change against the newest sample at least `lookback_ms` older than the latest reading.
    pub fn oi_change_fraction(&self, lookback_ms: i64) -> Option<f64> {
        let latest = self.latest?;
        oi_change_from_rev_iter(latest, self.samples.iter().rev(), lookback_ms)
    }

    /// Fractional 1h OI change (`-0.10` = OI fell 10% over the past hour).
    pub fn oi_change_1h_pct(&self) -> Option<f64> {
        self.oi_change_fraction(OI_CHANGE_LOOKBACK_1H_MS)
    }
}

/// Per-asset consecutive bar confirmation state for Lever N2 signal-exit hysteresis.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitConfirmState {
    pub count: u32,
    pub last_bar_ts_ms: i64,
}

/// Consecutive closed-bar confirmation state for macro Bull/Bear regime flips.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegimeConfirmState {
    /// `-1` = BearContraction, `0` = Neutral/Chop, `+1` = BullExpansion/BullCarry/BullTrend
    pub directional_bias: i8,
    pub consecutive_bars: u32,
    pub last_bar_ts_ms: i64,
}

/// Stack-allocated causal 14-period RSI, 72-bar lookback range position, and bounce detector.
#[inline]
pub(crate) fn compute_rsi_and_range_from_parts(
    bars_len: usize,
    last_bar_open: Option<f64>,
    last_bar_close: Option<f64>,
    min_low: f64,
    max_high: f64,
    tail_closes: &[f64],
    live_px: f64,
) -> (f64, f64, bool) {
    if bars_len == 0 || !live_px.is_finite() || live_px <= 0.0 {
        return (50.0, 0.5, false);
    }

    let span = max_high - min_low;
    let range_pos = if min_low < f64::MAX && max_high > f64::MIN && span > 1e-12 {
        ((live_px - min_low) / span).clamp(0.0, 1.0)
    } else {
        0.5
    };
    if min_low < f64::MAX && live_px < min_low * 0.995 {
        return (50.0, 0.30, false);
    }

    let rsi_14 = if bars_len >= 4 {
        let mut closes = [0.0_f64; 64];
        let copy_len = tail_closes.len().min(63);
        closes[..copy_len].copy_from_slice(&tail_closes[tail_closes.len() - copy_len..]);
        let mut len = copy_len;

        let dup_tol = (live_px * 1e-6).max(1e-12);
        if last_bar_close.is_none_or(|c| (live_px - c).abs() > dup_tol) && len < 64 {
            closes[len] = live_px;
            len += 1;
        }

        let mut gains = 0.0;
        let mut losses = 0.0;
        let diffs = len.saturating_sub(1);
        for pair in closes[..len].windows(2) {
            let diff = pair[1] - pair[0];
            if diff > 0.0 {
                gains += diff;
            } else if diff < 0.0 {
                losses += -diff;
            }
        }
        if diffs == 0 {
            50.0
        } else {
            let avg_gain = gains / (diffs as f64);
            let avg_loss = losses / (diffs as f64);
            if avg_loss <= 1e-12 && avg_gain <= 1e-12 {
                50.0
            } else if avg_loss <= 1e-12 {
                100.0
            } else {
                let rs = avg_gain / avg_loss;
                100.0 - (100.0 / (1.0 + rs))
            }
        }
    } else {
        50.0
    };

    let last_green = last_bar_open.is_some_and(|o| o.is_finite() && o > 0.0 && live_px > o * 1.001);
    let holding_above_swing_low = last_green
        && min_low > 0.0
        && min_low < f64::MAX
        && live_px >= min_low * 1.003
        && range_pos <= 0.20;
    let bouncing_from_low = (last_green && range_pos <= 0.25) || holding_above_swing_low;
    (rsi_14, range_pos, bouncing_from_low)
}

/// Computes completed-bar wall-clock-normalized range bounds and trailing chronological closes on the stack.
#[inline]
pub(crate) fn compute_range_bounds_and_rsi_tail_with_mult(
    bars: &[OhlcvBar],
    mult: f64,
) -> (f64, f64, [f64; 64], usize) {
    if bars.is_empty() {
        return (f64::MAX, f64::MIN, [0.0; 64], 0);
    }
    let eff_mult = if mult.is_finite() && mult > 0.0 {
        mult.clamp(0.25, 16.0)
    } else {
        1.0
    };
    let end = bars.len().saturating_sub(1).max(1);
    let max_range_bars = (72.0 * eff_mult).round().max(1.0) as usize;
    let range_lookback = end.min(max_range_bars);
    let range_slice = &bars[end.saturating_sub(range_lookback)..end];
    let min_low = range_slice
        .iter()
        .filter(|b| b.low.is_finite() && b.close.is_finite())
        .map(|b| b.low.min(b.close))
        .fold(f64::MAX, f64::min);
    let max_high = range_slice
        .iter()
        .filter(|b| b.high.is_finite() && b.close.is_finite())
        .map(|b| b.high.max(b.close))
        .fold(f64::MIN, f64::max);

    let rsi_period = (14.0 * eff_mult).round().clamp(4.0, 62.0) as usize;
    let tail_cap = (rsi_period + 1).min(63);
    let start_tail = bars.len().saturating_sub(tail_cap);
    let mut tail = [0.0_f64; 64];
    let mut tail_len = 0usize;
    for b in &bars[start_tail..] {
        if tail_len < tail_cap {
            tail[tail_len] = b.close.max(1e-12);
            tail_len += 1;
        }
    }
    (min_low, max_high, tail, tail_len)
}

/// Computes completed-bar range bounds and trailing closes using inferred bar duration.
#[inline]
pub(crate) fn compute_range_bounds_and_rsi_tail(bars: &[OhlcvBar]) -> (f64, f64, [f64; 64], usize) {
    let mult = (4.0 / infer_bar_hours(bars)).clamp(0.25, 16.0);
    compute_range_bounds_and_rsi_tail_with_mult(bars, mult)
}

#[inline]
fn ema_alpha(span: f64) -> f64 {
    (2.0 / (span.max(1.0) + 1.0)).clamp(0.001, 1.0)
}

#[inline]
pub(crate) fn ema_step(prev: f64, val: f64, span: f64) -> f64 {
    let alpha = ema_alpha(span);
    let v = if val.is_finite() { val } else { prev };
    alpha * v + (1.0 - alpha) * prev
}

/// Computes completed-bar EMA endpoints `(ema8, ema21, ema55, ema12)` scaled by `mult` in O(1) memory.
#[inline]
fn compute_bar_emas(bars: &[OhlcvBar], mult: f64) -> (f64, f64, f64, f64) {
    let Some(first) = bars.first() else {
        return (0.0, 0.0, 0.0, 0.0);
    };
    let eff_mult = if mult.is_finite() && mult > 0.0 {
        mult.clamp(0.25, 16.0)
    } else {
        1.0
    };
    let c0 = first.close.max(1e-12);
    let init = if c0.is_finite() { c0 } else { 0.0 };
    let (mut e8, mut e21, mut e55, mut e12) = (init, init, init, init);
    let (a8, a21, a55, a12) = (
        ema_alpha(8.0 * eff_mult),
        ema_alpha(21.0 * eff_mult),
        ema_alpha(55.0 * eff_mult),
        ema_alpha(12.0 * eff_mult),
    );
    for b in &bars[1..] {
        let c = b.close.max(1e-12);
        let finite = c.is_finite();
        let v8 = if finite { c } else { e8 };
        let v21 = if finite { c } else { e21 };
        let v55 = if finite { c } else { e55 };
        let v12 = if finite { c } else { e12 };
        e8 = a8 * v8 + (1.0 - a8) * e8;
        e21 = a21 * v21 + (1.0 - a21) * e21;
        e55 = a55 * v55 + (1.0 - a55) * e55;
        e12 = a12 * v12 + (1.0 - a12) * e12;
    }
    (e8, e21, e55, e12)
}

#[inline]
fn compute_ema24_1h_bars(bars: &[OhlcvBar], span: usize) -> f64 {
    let Some(first) = bars.first() else {
        return 0.0;
    };
    let init = first.close.max(1e-12);
    let mut ema = if init.is_finite() { init } else { 0.0 };
    let alpha = ema_alpha(span.max(2) as f64);
    for b in &bars[1..] {
        let c = b.close.max(1e-12);
        if c.is_finite() {
            ema = alpha * c + (1.0 - alpha) * ema;
        }
    }
    ema
}

#[inline]
fn extract_hourly_er_tail(bars: &[OhlcvBar], bar_hours: f64) -> ([f64; 25], usize) {
    let mut er_tail_closes = [0.0_f64; 25];
    if bars.is_empty() {
        return (er_tail_closes, 0);
    }
    let eff_hours = if bar_hours.is_finite() && bar_hours > 0.0 {
        bar_hours
    } else {
        4.0
    };
    let step_bars = (1.0 / eff_hours).round().max(1.0) as usize;
    let mut rev_buf = [0.0_f64; 25];
    let mut len = 0usize;
    let mut idx_opt = Some(bars.len() - 1);
    while let Some(idx) = idx_opt {
        if len >= 25 {
            break;
        }
        rev_buf[len] = bars[idx].close;
        len += 1;
        idx_opt = idx.checked_sub(step_bars);
    }
    for i in 0..len {
        er_tail_closes[i] = rev_buf[len - 1 - i];
    }
    (er_tail_closes, len)
}

/// Computes Kaufman Path Efficiency Ratio (`|end - start| / sum(|step_diffs|)`) over up to
/// `max_steps` hourly-sampled steps ending at `live_px`, returning `None` if `< min_steps` steps.
#[inline]
pub(crate) fn compute_er_from_tail(
    tail: &[f64],
    last_bar_close: Option<f64>,
    live_px: f64,
    max_steps: usize,
    min_steps: usize,
) -> Option<f64> {
    if tail.is_empty() || max_steps == 0 {
        return None;
    }
    let valid_live = live_px.is_finite() && live_px > 0.0;
    let dup_tol = if valid_live {
        (live_px * 1e-6).max(1e-12)
    } else {
        0.0
    };
    let append_live = valid_live
        && last_bar_close.is_none_or(|c| !c.is_finite() || (live_px - c).abs() > dup_tol);

    let mut buf = [0.0_f64; 26];
    let max_pts = (max_steps + 1).min(buf.len());
    let tail_take = if append_live {
        tail.len().min(max_pts.saturating_sub(1))
    } else {
        tail.len().min(max_pts)
    };
    if tail_take == 0 {
        return None;
    }
    let src = &tail[tail.len() - tail_take..];
    buf[..tail_take].copy_from_slice(src);
    let mut len = tail_take;
    if append_live && len < buf.len() {
        buf[len] = live_px;
        len += 1;
    }

    let steps = len.saturating_sub(1);
    if steps < min_steps {
        return None;
    }
    let pts = &buf[..len];
    if pts.iter().any(|&p| !p.is_finite() || p <= 0.0) {
        return None;
    }
    let net = (pts[len - 1] - pts[0]).abs();
    let mut path = 0.0;
    for w in pts.windows(2) {
        path += (w[1] - w[0]).abs();
    }
    if !net.is_finite() || !path.is_finite() {
        return None;
    }
    if path <= 1e-12 {
        Some(0.0)
    } else {
        Some((net / path).clamp(0.0, 1.0))
    }
}

#[inline]
fn hash_bars(bars: &[OhlcvBar], wall_clock_normalize: bool) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    let mix = |acc: &mut u64, val: u64| {
        *acc ^= val;
        *acc = acc.wrapping_mul(0x100000001b3);
    };
    mix(&mut h, wall_clock_normalize as u64);
    mix(&mut h, bars.len() as u64);
    for b in bars {
        mix(&mut h, b.timestamp_ms as u64);
        mix(&mut h, b.open.to_bits());
        mix(&mut h, b.high.to_bits());
        mix(&mut h, b.low.to_bits());
        mix(&mut h, b.close.to_bits());
        mix(&mut h, b.volume.to_bits());
        mix(&mut h, timeframe_to_ms(&b.timeframe).unwrap_or(0) as u64);
    }
    h
}

/// Memoized bar-level indicators keyed by `(asset_id, bar_fingerprint)`.
#[derive(Debug, Clone)]
pub struct CachedBarIndicators {
    pub bar_fingerprint: u64,
    pub wall_clock_normalize: bool,
    pub bar_hours: f64,
    pub norm_mult: f64,
    pub atr_4h_scale: f64,
    pub last_bar_ts_ms: i64,
    pub bars_len: usize,
    pub last_bar_open: Option<f64>,
    pub last_bar_close: Option<f64>,
    pub fourth_from_last_close: Option<f64>,
    pub raw_atr: f64,
    pub unfloored_atr_finite: Option<f64>,
    pub active_bars: usize,
    pub window_bars: usize,
    pub annualized_vol_opt: Option<f64>,
    pub min_low_72: f64,
    pub max_high_72: f64,
    pub rsi_tail_closes: [f64; 64],
    pub rsi_tail_len: usize,
    pub ema8_bars: f64,
    pub ema21_bars: f64,
    pub ema55_bars: f64,
    pub ema12_bars: f64,
    pub avg_vol_20_sum: f64,
    pub avg_vol_20_count: usize,
    pub last_bar_vol: f64,
    pub channel_high_18: f64,
    pub channel_low_18: f64,
    pub btc_fingerprint: u64,
    pub market_beta_opt: Option<f64>,
    pub ema24_span_bars: usize,
    pub ema24_1h: f64,
    pub unfloored_atr_1h: f64,
    pub er_12h: Option<f64>,
    pub er_24h: Option<f64>,
    pub(crate) er_tail_closes: [f64; 25],
    pub(crate) er_tail_len: usize,
}

/// Cross-tick memoizer for closed-bar technical indicators (`Sec. 8`), N2 exit confirmation state,
/// and `RotationalChop` hysteresis state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BarCloseCache {
    #[serde(skip)]
    entries: HashMap<i64, CachedBarIndicators>,
    #[serde(skip)]
    btc_fingerprint: u64,
    #[serde(skip)]
    btc_close_by_ts: HashMap<i64, f64>,
    #[serde(default)]
    pub(crate) exit_confirm_by_asset: HashMap<i64, ExitConfirmState>,
    #[serde(default)]
    pub in_rotational_chop: bool,
    #[serde(default)]
    pub regime_confirm: RegimeConfirmState,
    /// Rolling per-asset open-interest history (in-memory only; rebuilt after restart).
    #[serde(skip)]
    pub(crate) oi_history: HashMap<i64, AssetOiHistory>,
    /// In-memory Sleeve 4 carry leg state (entry spread, adverse-spread clock) keyed by asset id.
    #[serde(default)]
    pub carry_pair_state: HashMap<i64, CarryLegState>,
    /// Cached trailing pairwise return correlations (refreshed causally at most once per 24h bar advance).
    #[serde(skip)]
    pub(crate) corr_cache_ts_ms: i64,
    #[serde(skip)]
    pub(crate) corr_cache_lookback_days: u32,
    #[serde(skip)]
    pub(crate) corr_cache_asset_ids: Vec<i64>,
    #[serde(skip)]
    pub(crate) corr_map: HashMap<(i64, i64), f64>,
    /// Isolated trailing pairwise return correlations for HIP-3 TradFi Sleeve 5.
    #[serde(skip)]
    pub(crate) tradfi_corr_cache_ts_ms: i64,
    #[serde(skip)]
    pub(crate) tradfi_corr_cache_lookback_days: u32,
    #[serde(skip)]
    pub(crate) tradfi_corr_cache_asset_ids: Vec<i64>,
    #[serde(skip)]
    pub(crate) tradfi_corr_map: HashMap<(i64, i64), f64>,
}

/// Per-leg Sleeve 4 carry state tracked across cycles so held legs can be recognised and exited
/// on spread compression or a sustained funding flip even when the caller supplies only weights.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct CarryLegState {
    /// `+1.0` for a long carry leg, `-1.0` for a short carry leg.
    pub side: f64,
    /// Opposite leg asset id when hedged (`0` when unknown or unhedged).
    pub partner_asset_id: i64,
    /// Net hourly spread (bps) observed when the leg was first emitted.
    pub entry_spread_bps: f64,
    /// Most recent net hourly spread (bps).
    pub last_spread_bps: f64,
    /// Accumulated hours during which the spread has been non-positive (funding flip clock).
    pub flip_hours: f64,
    /// Epoch ms of the cycle that first emitted this leg.
    pub first_seen_ms: i64,
    /// Epoch ms of the most recent state update.
    pub last_update_ms: i64,
}

impl BarCloseCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.btc_fingerprint = 0;
        self.btc_close_by_ts.clear();
        self.exit_confirm_by_asset.clear();
        self.in_rotational_chop = false;
        self.regime_confirm = RegimeConfirmState::default();
        self.oi_history.clear();
        self.carry_pair_state.clear();
        self.tradfi_corr_cache_ts_ms = 0;
        self.tradfi_corr_cache_lookback_days = 0;
        self.tradfi_corr_cache_asset_ids.clear();
        self.tradfi_corr_map.clear();
    }

    /// Records an open-interest observation for `asset_id` into its rolling 24h history.
    pub fn record_open_interest(&mut self, asset_id: i64, ts_ms: i64, oi_usdc: f64) {
        self.oi_history
            .entry(asset_id)
            .or_default()
            .push(ts_ms, oi_usdc);
    }

    /// Returns the rolling OI history for `asset_id`, if any observation has been recorded.
    pub fn oi_history(&self, asset_id: i64) -> Option<&AssetOiHistory> {
        self.oi_history.get(&asset_id)
    }

    /// Fractional 1h OI change for `asset_id` (`None` until at least 1h of history exists).
    pub fn oi_change_1h_pct(&self, asset_id: i64) -> Option<f64> {
        self.oi_history
            .get(&asset_id)
            .and_then(AssetOiHistory::oi_change_1h_pct)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn exit_confirm_state(&self, asset_id: i64) -> Option<ExitConfirmState> {
        self.exit_confirm_by_asset.get(&asset_id).copied()
    }

    /// Updates closed-bar confirmation count for macro directional regime flips without
    /// double-counting multiple live 3s ticks within the same bar timestamp.
    pub fn update_regime_confirm(&mut self, bias: i8, latest_bar_ts_ms: i64) -> u32 {
        if bias == 0 {
            self.regime_confirm = RegimeConfirmState {
                directional_bias: 0,
                consecutive_bars: 0,
                last_bar_ts_ms: latest_bar_ts_ms,
            };
            return 0;
        }
        if bias != self.regime_confirm.directional_bias {
            self.regime_confirm = RegimeConfirmState {
                directional_bias: bias,
                consecutive_bars: 1,
                last_bar_ts_ms: latest_bar_ts_ms,
            };
            return 1;
        }
        if latest_bar_ts_ms > self.regime_confirm.last_bar_ts_ms {
            self.regime_confirm.consecutive_bars =
                self.regime_confirm.consecutive_bars.saturating_add(1);
            self.regime_confirm.last_bar_ts_ms = latest_bar_ts_ms;
        }
        self.regime_confirm.consecutive_bars
    }

    fn get_or_build_btc_map(&mut self, btc_bars: &[OhlcvBar]) -> (u64, &HashMap<i64, f64>) {
        let fp = hash_bars(btc_bars, false);
        if fp != self.btc_fingerprint || (btc_bars.is_empty() && !self.btc_close_by_ts.is_empty()) {
            self.btc_close_by_ts.clear();
            self.btc_close_by_ts.reserve(btc_bars.len());
            for b in btc_bars {
                if b.close.is_finite() && b.close > 0.0 {
                    self.btc_close_by_ts.insert(b.timestamp_ms, b.close);
                }
            }
            self.btc_fingerprint = fp;
        }
        (self.btc_fingerprint, &self.btc_close_by_ts)
    }

    fn get_or_compute_asset(
        &mut self,
        asset: &ExchangeAsset,
        bars: &[OhlcvBar],
        btc_fp: u64,
        btc_close_by_ts: &HashMap<i64, f64>,
        wall_clock_normalize: bool,
    ) -> CachedBarIndicators {
        let fp = hash_bars(bars, wall_clock_normalize);
        if let Some(existing) = self.entries.get(&asset.id) {
            if existing.bar_fingerprint == fp
                && existing.bars_len == bars.len()
                && existing.wall_clock_normalize == wall_clock_normalize
            {
                if existing.btc_fingerprint == btc_fp {
                    return existing.clone();
                }
                let mut updated = existing.clone();
                updated.btc_fingerprint = btc_fp;
                updated.market_beta_opt =
                    compute_market_beta_from_map(bars, btc_close_by_ts, asset);
                self.entries.insert(asset.id, updated.clone());
                return updated;
            }
        }

        let bar_hours = if wall_clock_normalize {
            infer_bar_hours(bars)
        } else {
            4.0
        };
        let norm_mult = if wall_clock_normalize {
            (4.0 / bar_hours).clamp(0.25, 16.0)
        } else {
            1.0
        };
        let atr_4h_scale = if wall_clock_normalize {
            (4.0 / bar_hours).sqrt().clamp(0.5, 4.0)
        } else {
            1.0
        };

        let raw_atr = compute_unfloored_atr(bars, ATR_LOOKBACK_PERIOD);
        let unfloored_atr_finite = compute_finite_atr_core(bars, ATR_LOOKBACK_PERIOD);
        let (active_bars, window_bars) = count_trailing_active_bars(bars);
        let annualized_vol_opt = compute_annualized_vol_from_bars(bars);
        let (min_low_72, max_high_72, rsi_tail_closes, rsi_tail_len) =
            compute_range_bounds_and_rsi_tail_with_mult(bars, norm_mult);
        let (ema8_bars, ema21_bars, ema55_bars, ema12_bars) = compute_bar_emas(bars, norm_mult);

        let vol_lookback_cap = (20.0 * norm_mult).round().max(1.0) as usize;
        let lookback_20 = bars.len().min(vol_lookback_cap);
        let recent_20 = &bars[bars.len() - lookback_20..];
        let mut avg_vol_20_sum = 0.0;
        let mut avg_vol_20_count = 0usize;
        for b in recent_20 {
            if b.volume.is_finite() && b.volume > 0.0 {
                avg_vol_20_sum += b.volume;
                avg_vol_20_count += 1;
            }
        }
        let last_bar_vol = recent_20
            .last()
            .map(|b| {
                if b.volume.is_finite() && b.volume > 0.0 {
                    b.volume
                } else {
                    0.0
                }
            })
            .unwrap_or(0.0);

        let (channel_high_18, channel_low_18) = if bars.len() >= 10 {
            let max_chan = (18.0 * norm_mult).round().max(4.0) as usize;
            let chan_len = bars.len().saturating_sub(1).clamp(4, max_chan);
            let prior_slice = &bars[bars.len() - 1 - chan_len..bars.len() - 1];
            let ch = prior_slice.iter().map(|b| b.high).fold(f64::MIN, f64::max);
            let cl = prior_slice.iter().map(|b| b.low).fold(f64::MAX, f64::min);
            (ch, cl)
        } else {
            (f64::MIN, f64::MAX)
        };

        let lookback_24h = (6.0 * norm_mult).round().max(1.0) as usize;
        let market_beta_opt = compute_market_beta_from_map(bars, btc_close_by_ts, asset);

        let eff_bar_hours = infer_bar_hours(bars);
        let ema24_span_bars = (24.0 / eff_bar_hours).round().max(2.0) as usize;
        let ema24_1h = compute_ema24_1h_bars(bars, ema24_span_bars);
        let unfloored_atr_1h = if raw_atr.is_finite() {
            raw_atr / eff_bar_hours.max(0.25).sqrt()
        } else {
            0.0
        };
        let (er_tail_closes, er_tail_len) = extract_hourly_er_tail(bars, eff_bar_hours);
        let last_close_opt = bars.last().map(|b| b.close);
        let closed_px = last_close_opt
            .filter(|c| c.is_finite() && *c > 0.0)
            .unwrap_or(0.0);
        let er_12h = compute_er_from_tail(
            &er_tail_closes[..er_tail_len],
            last_close_opt,
            closed_px,
            12,
            6,
        );
        let er_24h = compute_er_from_tail(
            &er_tail_closes[..er_tail_len],
            last_close_opt,
            closed_px,
            24,
            12,
        );

        let entry = CachedBarIndicators {
            bar_fingerprint: fp,
            wall_clock_normalize,
            bar_hours,
            norm_mult,
            atr_4h_scale,
            last_bar_ts_ms: bars.last().map(|b| b.timestamp_ms).unwrap_or(0),
            bars_len: bars.len(),
            last_bar_open: bars.last().map(|b| b.open),
            last_bar_close: bars.last().map(|b| b.close),
            fourth_from_last_close: bars
                .get(bars.len().saturating_sub(lookback_24h))
                .map(|b| b.close),
            raw_atr,
            unfloored_atr_finite,
            active_bars,
            window_bars,
            annualized_vol_opt,
            min_low_72,
            max_high_72,
            rsi_tail_closes,
            rsi_tail_len,
            ema8_bars,
            ema21_bars,
            ema55_bars,
            ema12_bars,
            avg_vol_20_sum,
            avg_vol_20_count,
            last_bar_vol,
            channel_high_18,
            channel_low_18,
            btc_fingerprint: btc_fp,
            market_beta_opt,
            ema24_span_bars,
            ema24_1h,
            unfloored_atr_1h,
            er_12h,
            er_24h,
            er_tail_closes,
            er_tail_len,
        };
        self.entries.insert(asset.id, entry.clone());
        entry
    }
}

#[inline]
pub(crate) fn compute_finite_atr_core(bars: &[OhlcvBar], period: usize) -> Option<f64> {
    if bars.len() < 2 || period == 0 {
        return None;
    }
    let lookback = period.max(2).min(bars.len() - 1);
    let start = bars.len() - lookback;
    let mut sum_tr = 0.0;
    for i in start..bars.len() {
        let cur = &bars[i];
        let prev_close = bars[i - 1].close;
        if !cur.high.is_finite() || !cur.low.is_finite() || !prev_close.is_finite() {
            return None;
        }
        let hl = (cur.high - cur.low).abs();
        let hc = (cur.high - prev_close).abs();
        let lc = (cur.low - prev_close).abs();
        sum_tr += hl.max(hc).max(lc);
    }
    Some(sum_tr / (lookback as f64))
}

/// Computes market beta relative to `BTC-USDC` using a prebuilt `btc_close_by_ts` map.
pub(crate) fn compute_market_beta_from_map(
    asset_bars: &[OhlcvBar],
    btc_close_by_ts: &HashMap<i64, f64>,
    asset: &ExchangeAsset,
) -> Option<f64> {
    if asset.coin.eq_ignore_ascii_case("BTC") || asset.symbol.eq_ignore_ascii_case("BTC-USDC") {
        return Some(1.0);
    }

    let mut aligned: Vec<(i64, f64, f64)> = asset_bars
        .iter()
        .filter(|a| a.close.is_finite() && a.close > 0.0)
        .filter_map(|a| {
            btc_close_by_ts
                .get(&a.timestamp_ms)
                .map(|&bc| (a.timestamp_ms, a.close, bc))
        })
        .collect();
    aligned.sort_by_key(|x| x.0);
    aligned.dedup_by_key(|x| x.0);

    if aligned.len() >= 8 {
        let mut a_rets = Vec::with_capacity(aligned.len() - 1);
        let mut b_rets = Vec::with_capacity(aligned.len() - 1);
        for pair in aligned.windows(2) {
            let ar = (pair[1].1 / pair[0].1).ln();
            let br = (pair[1].2 / pair[0].2).ln();
            if ar.is_finite() && br.is_finite() {
                a_rets.push(ar);
                b_rets.push(br);
            }
        }

        if a_rets.len() >= 7 {
            let m = a_rets.len() as f64;
            let mean_a = a_rets.iter().sum::<f64>() / m;
            let mean_b = b_rets.iter().sum::<f64>() / m;

            let mut cov = 0.0;
            let mut var_b = 0.0;
            for i in 0..a_rets.len() {
                let da = a_rets[i] - mean_a;
                let db = b_rets[i] - mean_b;
                cov += da * db;
                var_b += db * db;
            }
            if var_b > 1e-10 {
                let min_beta =
                    if is_hip3_tradfi_coin(&asset.coin) || is_hip3_tradfi_coin(&asset.symbol) {
                        -2.00
                    } else {
                        0.15
                    };
                let beta = (cov / var_b).clamp(min_beta, 2.80);
                return Some(round_dp(beta, 4));
            }
        }
    }
    None
}

#[inline]
pub(crate) fn fallback_beta(asset: &ExchangeAsset) -> f64 {
    if is_hip3_tradfi_coin(&asset.coin) || is_hip3_tradfi_coin(&asset.symbol) {
        return 0.25;
    }
    let default_beta = match asset.coin.as_str() {
        "ETH" => 1.12,
        "SOL" | "HYPE" | "SUI" | "AVAX" | "INJ" | "TAO" => 1.35,
        _ => 1.25,
    };
    round_dp(default_beta, 4)
}

#[inline]
pub(crate) fn fallback_annualized_vol(asset: &ExchangeAsset) -> f64 {
    if asset.prev_day_price.is_finite()
        && asset.prev_day_price > 0.0
        && asset.mark_price.is_finite()
        && asset.mark_price > 0.0
    {
        let day_ret = ((asset.mark_price / asset.prev_day_price).ln()).abs();
        let est = (day_ret * (365.0_f64).sqrt()).clamp(0.25, 2.80);
        if est.is_finite() {
            return round_dp(est, 4);
        }
    }
    0.65
}

/// Precomputed per-asset features built once per cycle by [`CycleFeatureCache`].
#[derive(Debug, Clone)]
pub struct PrecomputedAssetFeatures {
    pub asset_id: i64,
    pub live_px: f64,
    pub bar_hours: f64,
    pub norm_mult: f64,
    pub atr_4h_scale: f64,
    pub last_bar_ts_ms: i64,
    pub bars_len: usize,
    pub last_bar_open: Option<f64>,
    pub last_bar_close: Option<f64>,
    pub quality: AssetLiquidityQuality,
    pub floored_atr: f64,
    pub annualized_vol: f64,
    pub market_beta: f64,
    pub rsi_14: f64,
    pub range_pos: f64,
    pub bouncing_from_low: bool,
    pub min_low_72: f64,
    pub max_high_72: f64,
    pub rsi_tail_closes: [f64; 64],
    pub rsi_tail_len: usize,
    pub ema8_bars: f64,
    pub ema21_bars: f64,
    pub ema55_bars: f64,
    pub ema12_bars: f64,
    pub avg_vol_20_sum: f64,
    pub avg_vol_20_count: usize,
    pub last_bar_vol: f64,
    pub channel_high_18: f64,
    pub channel_low_18: f64,
    pub ema24_1h: f64,
    pub unfloored_atr_1h: f64,
    pub er_12h: Option<f64>,
    pub er_24h: Option<f64>,
    /// Legacy per-bar funding EWMA (`alpha = 2 / 25`, bit-for-bit `v2.2.1` for S1).
    pub funding_ewma_hourly: f64,
    /// Wall-clock 24h-span funding EWMA (`alpha = 1 - (23/25)^bar_hours` when normalized, for S4).
    pub funding_ewma_24h_hourly: f64,
    /// Expected hourly funding `0.25 * spot + 0.75 * funding_ewma_hourly`.
    pub funding_expected_hourly: f64,
    /// Trailing 1h fractional open-interest change (`None` until 1h of OI history exists).
    pub oi_change_1h_pct: Option<f64>,
}

/// Alias matching the v2 Mainnet-Hardened live per-asset feature bundle naming.
pub type LiveAssetFeatures = PrecomputedAssetFeatures;

/// Single-pass per-cycle feature bundle shared across S1, S2, S3, and Breadth (`Sec. 8`).
#[derive(Debug, Clone)]
pub struct CycleFeatureCache {
    pub btc_close_by_ts: HashMap<i64, f64>,
    pub per_asset: HashMap<i64, PrecomputedAssetFeatures>,
    pub prelim_breadth_bull: f64,
    pub eligible_coin_count: i32,
    pub avg_eligible_funding: f64,
    pub univ_er_12h: Option<f64>,
}

impl CycleFeatureCache {
    /// Builds all shared per-cycle features in a single universe pass with wall-clock normalization enabled.
    pub fn build<B: AsRef<[OhlcvBar]>>(
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        bar_cache: &mut BarCloseCache,
    ) -> Self {
        Self::build_with_options(assets, bars_by_asset, bar_cache, true)
    }

    /// Builds all shared per-cycle features in a single universe pass, using `bar_cache` to
    /// skip closed-bar indicator recomputation across 3-second ticks when bars have not changed.
    pub fn build_with_options<B: AsRef<[OhlcvBar]>>(
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        bar_cache: &mut BarCloseCache,
        wall_clock_normalize_indicators: bool,
    ) -> Self {
        Self::build_with_tradfi_options(
            assets,
            bars_by_asset,
            bar_cache,
            wall_clock_normalize_indicators,
            DEFAULT_TRADFI_MIN_RAW_ATR_BPS,
        )
    }

    /// Builds all shared per-cycle features with an explicit HIP-3 TradFi 4h ATR quality floor
    /// (`tradfi_min_raw_atr_bps`) while keeping crypto breadth, funding, and efficiency ratio
    /// isolated from HIP-3 TradFi instruments.
    pub fn build_with_tradfi_options<B: AsRef<[OhlcvBar]>>(
        assets: &[ExchangeAsset],
        bars_by_asset: &HashMap<i64, B>,
        bar_cache: &mut BarCloseCache,
        wall_clock_normalize_indicators: bool,
        tradfi_min_raw_atr_bps: f64,
    ) -> Self {
        let btc_bars: &[OhlcvBar] = assets
            .iter()
            .find(|a| {
                a.coin.eq_ignore_ascii_case("BTC") || a.symbol.eq_ignore_ascii_case("BTC-USDC")
            })
            .and_then(|btc| bars_by_asset.get(&btc.id))
            .map(AsRef::as_ref)
            .unwrap_or(&[]);

        let (btc_fp, btc_map_ref) = bar_cache.get_or_build_btc_map(btc_bars);
        let btc_close_by_ts = btc_map_ref.clone();

        let mut per_asset = HashMap::with_capacity(assets.len());
        let mut eligible_coin_count = 0i32;
        let mut bull_count = 0.0;
        let mut eligible_funding_sum = 0.0;
        let mut eligible_funding_count = 0usize;
        let mut tier1_er_sum = 0.0;
        let mut tier1_er_count = 0usize;
        let mut elig_er_sum = 0.0;
        let mut elig_er_count = 0usize;

        for asset in assets {
            let bars: &[OhlcvBar] = bars_by_asset
                .get(&asset.id)
                .map(AsRef::as_ref)
                .unwrap_or(&[]);

            let cached = bar_cache.get_or_compute_asset(
                asset,
                bars,
                btc_fp,
                &btc_close_by_ts,
                wall_clock_normalize_indicators,
            );

            let live_px = if asset.mark_price.is_finite() && asset.mark_price > 0.0 {
                asset.mark_price
            } else {
                cached
                    .last_bar_close
                    .filter(|c| c.is_finite() && *c > 0.0)
                    .unwrap_or(0.0)
            };

            let quality = evaluate_asset_liquidity_quality_with_bar_stats_and_floor(
                asset,
                cached.bars_len,
                cached.last_bar_close,
                cached.raw_atr,
                cached.active_bars,
                cached.window_bars,
                cached.bar_hours,
                tradfi_min_raw_atr_bps,
            );

            let safe_ref = if live_px.is_finite() && live_px > 0.0 {
                live_px.max(1e-8)
            } else {
                1.0
            };
            let atr_floor = (safe_ref * 0.012).max(1e-8);
            let floored_atr = cached
                .unfloored_atr_finite
                .map(|raw| raw * cached.atr_4h_scale)
                .unwrap_or(atr_floor)
                .max(atr_floor);

            let annualized_vol = cached
                .annualized_vol_opt
                .unwrap_or_else(|| fallback_annualized_vol(asset));
            let market_beta = cached
                .market_beta_opt
                .unwrap_or_else(|| fallback_beta(asset));

            let (rsi_14, range_pos, bouncing_from_low) = compute_rsi_and_range_from_parts(
                cached.bars_len,
                cached.last_bar_open,
                cached.last_bar_close,
                cached.min_low_72,
                cached.max_high_72,
                &cached.rsi_tail_closes[..cached.rsi_tail_len],
                live_px,
            );

            let dup_tol = if live_px.is_finite() && live_px > 0.0 {
                (live_px * 1e-6).max(1e-12)
            } else {
                0.0
            };
            let ema24_1h = if cached.bars_len == 0 {
                if live_px.is_finite() && live_px > 0.0 {
                    live_px
                } else {
                    0.0
                }
            } else if live_px.is_finite()
                && live_px > 0.0
                && cached
                    .last_bar_close
                    .is_none_or(|c| !c.is_finite() || (live_px - c).abs() > dup_tol)
            {
                ema_step(cached.ema24_1h, live_px, cached.ema24_span_bars as f64)
            } else {
                cached.ema24_1h
            };
            let unfloored_atr_1h = cached.unfloored_atr_1h;
            let er_12h = compute_er_from_tail(
                &cached.er_tail_closes[..cached.er_tail_len],
                cached.last_bar_close,
                live_px,
                12,
                6,
            );
            let er_24h = compute_er_from_tail(
                &cached.er_tail_closes[..cached.er_tail_len],
                cached.last_bar_close,
                live_px,
                24,
                12,
            );

            let is_tradfi = is_hip3_tradfi_coin(&asset.coin) || is_hip3_tradfi_coin(&asset.symbol);
            if !is_tradfi
                && (asset.is_core_eligible || asset.is_event_eligible)
                && asset.day_volume_usdc.is_finite()
                && asset.day_volume_usdc > 0.0
            {
                eligible_coin_count += 1;
                if quality.passes_quality {
                    if let Some(er) = er_12h.filter(|v| v.is_finite()) {
                        elig_er_sum += er;
                        elig_er_count += 1;
                        if asset.max_leverage.is_finite()
                            && asset.max_leverage >= 10.0
                            && asset.open_interest_usdc.is_finite()
                            && asset.open_interest_usdc >= 1_000_000.0
                        {
                            tier1_er_sum += er;
                            tier1_er_count += 1;
                        }
                    }
                }
                if asset.funding_rate_hourly.is_finite() {
                    eligible_funding_sum += asset.funding_rate_hourly;
                    eligible_funding_count += 1;
                }
                if cached.bars_len >= 4 {
                    let first = cached.fourth_from_last_close.unwrap_or(0.0).max(1e-12);
                    let last =
                        effective_breadth_anchor_price(asset.mark_price, cached.last_bar_close);
                    if last > first * 1.002 {
                        bull_count += 1.0;
                    } else if (last - first).abs() / first <= 0.002 {
                        bull_count += 0.5;
                    }
                } else if asset.prev_day_price.is_finite()
                    && asset.prev_day_price > 0.0
                    && asset.mark_price.is_finite()
                    && asset.mark_price > 0.0
                {
                    if asset.mark_price > asset.prev_day_price * 1.002 {
                        bull_count += 1.0;
                    } else if (asset.mark_price - asset.prev_day_price).abs() / asset.prev_day_price
                        <= 0.002
                    {
                        bull_count += 0.5;
                    }
                } else {
                    bull_count += 0.5;
                }
            }

            let funding_ewma_hourly =
                compute_funding_ewma_with_bar_hours(bars, asset.funding_rate_hourly, 1.0);
            let ewma_bar_hours = if wall_clock_normalize_indicators {
                cached.bar_hours
            } else {
                1.0
            };
            let funding_ewma_24h_hourly = compute_funding_ewma_with_bar_hours(
                bars,
                asset.funding_rate_hourly,
                ewma_bar_hours,
            );
            let funding_expected_hourly =
                compute_funding_expected_hourly(asset.funding_rate_hourly, funding_ewma_hourly);
            if asset.updated_at_ms > 0 {
                bar_cache.record_open_interest(
                    asset.id,
                    asset.updated_at_ms,
                    asset.open_interest_usdc,
                );
            }
            let oi_change_1h_pct = bar_cache.oi_change_1h_pct(asset.id);

            per_asset.insert(
                asset.id,
                PrecomputedAssetFeatures {
                    asset_id: asset.id,
                    live_px,
                    bar_hours: cached.bar_hours,
                    norm_mult: cached.norm_mult,
                    atr_4h_scale: cached.atr_4h_scale,
                    last_bar_ts_ms: cached.last_bar_ts_ms,
                    bars_len: cached.bars_len,
                    last_bar_open: cached.last_bar_open,
                    last_bar_close: cached.last_bar_close,
                    quality,
                    floored_atr,
                    annualized_vol,
                    market_beta,
                    rsi_14,
                    range_pos,
                    bouncing_from_low,
                    min_low_72: cached.min_low_72,
                    max_high_72: cached.max_high_72,
                    rsi_tail_closes: cached.rsi_tail_closes,
                    rsi_tail_len: cached.rsi_tail_len,
                    ema8_bars: cached.ema8_bars,
                    ema21_bars: cached.ema21_bars,
                    ema55_bars: cached.ema55_bars,
                    ema12_bars: cached.ema12_bars,
                    avg_vol_20_sum: cached.avg_vol_20_sum,
                    avg_vol_20_count: cached.avg_vol_20_count,
                    last_bar_vol: cached.last_bar_vol,
                    channel_high_18: cached.channel_high_18,
                    channel_low_18: cached.channel_low_18,
                    ema24_1h,
                    unfloored_atr_1h,
                    er_12h,
                    er_24h,
                    funding_ewma_hourly,
                    funding_ewma_24h_hourly,
                    funding_expected_hourly,
                    oi_change_1h_pct,
                },
            );
        }

        let prelim_breadth_bull = if eligible_coin_count <= 0 {
            0.50
        } else {
            round_dp(
                (bull_count / (eligible_coin_count as f64)).clamp(0.0, 1.0),
                4,
            )
        };
        let avg_eligible_funding = if eligible_funding_count == 0 {
            0.0
        } else {
            eligible_funding_sum / (eligible_funding_count as f64)
        };
        let univ_er_12h = if tier1_er_count >= 3 {
            Some((tier1_er_sum / (tier1_er_count as f64)).clamp(0.0, 1.0))
        } else if elig_er_count >= 3 {
            Some((elig_er_sum / (elig_er_count as f64)).clamp(0.0, 1.0))
        } else {
            None
        };

        Self {
            btc_close_by_ts,
            per_asset,
            prelim_breadth_bull,
            eligible_coin_count,
            avg_eligible_funding,
            univ_er_12h,
        }
    }

    /// Returns the newest closed-bar timestamp observed across cached assets in this cycle.
    pub fn latest_bar_ts_ms(&self) -> i64 {
        self.per_asset
            .values()
            .map(|f| f.last_bar_ts_ms)
            .filter(|&ts| ts > 0)
            .max()
            .unwrap_or(0)
    }

    /// Computes initial [`RegimeGateState`] prior to running sleeves.
    pub fn initial_regime_gate(&self, cfg: &RegimeGateConfig) -> RegimeGateState {
        compute_regime_gate_state(
            self.prelim_breadth_bull,
            self.eligible_coin_count,
            self.avg_eligible_funding,
            0,
            cfg,
        )
    }

    /// Computes initial [`RegimeGateState`] with `RotationalChop` hysteresis prior to running sleeves.
    pub fn initial_regime_gate_with_chop(
        &self,
        prev_in_chop: bool,
        cfg: &RegimeGateConfig,
    ) -> RegimeGateState {
        compute_regime_gate_state_with_chop(
            self.prelim_breadth_bull,
            self.eligible_coin_count,
            self.avg_eligible_funding,
            0,
            self.univ_er_12h,
            prev_in_chop,
            cfg,
        )
    }

    /// Finalizes [`MarketBreadthSnapshot`] after S3 capitulation count is known, avoiding a second breadth pass.
    pub fn finalize_breadth_snapshot(
        &self,
        beta_by_asset: &HashMap<i64, f64>,
        portfolio_weights: &HashMap<i64, f64>,
        capitulation_count: usize,
    ) -> MarketBreadthSnapshot {
        let mut beta_exposure = 0.0;
        for (asset_id, &w) in portfolio_weights {
            if w.is_finite() {
                let beta = beta_by_asset
                    .get(asset_id)
                    .copied()
                    .filter(|b| b.is_finite())
                    .unwrap_or(1.0);
                beta_exposure += w * beta;
            }
        }
        let market_regime_label = classify_market_regime(
            self.prelim_breadth_bull,
            self.avg_eligible_funding,
            capitulation_count,
        );
        MarketBreadthSnapshot {
            market_breadth_bull: self.prelim_breadth_bull,
            market_beta_exposure: round_dp(beta_exposure, 4),
            market_regime_label,
            eligible_coin_count: self.eligible_coin_count,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_asset(id: i64, coin: &str, mark_price: f64, oi: f64, max_lev: f64) -> ExchangeAsset {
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
            funding_rate_hourly: 0.0,
            day_volume_usdc: 20_000_000.0,
            open_interest_usdc: oi,
            prev_day_price: mark_price,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    fn mk_series(asset_id: i64, tf: &str, step_ms: i64, closes: &[f64]) -> Vec<OhlcvBar> {
        closes
            .iter()
            .enumerate()
            .map(|(i, &c)| {
                let open = if i == 0 { c } else { closes[i - 1] };
                OhlcvBar {
                    id: (i + 1) as i64,
                    asset_id,
                    timeframe: tf.to_string(),
                    timestamp_ms: 1_700_000_000_000 + (i as i64) * step_ms,
                    open,
                    high: open.max(c) * 1.005,
                    low: open.min(c) * 0.995,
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
    fn test_chop_features_ema24_unfloored_atr_er12_er24_and_univ_er() {
        // 1. Short history (< 6 steps) -> both er_12h and er_24h are None
        let short_closes = vec![100.0, 101.0, 102.0, 103.0, 104.0, 105.0]; // 5 steps
        let a_short = mk_asset(1, "SHORT", 105.0, 20_000_000.0, 20.0);
        let mut map = HashMap::new();
        map.insert(1, mk_series(1, "1h", 3_600_000, &short_closes));
        let mut cache = BarCloseCache::new();
        let fc_short = CycleFeatureCache::build(std::slice::from_ref(&a_short), &map, &mut cache);
        let f1 = &fc_short.per_asset[&1];
        assert_eq!(f1.er_12h, None);
        assert_eq!(f1.er_24h, None);
        assert_eq!(fc_short.univ_er_12h, None);

        // Live tick moving away from last close adds 1 step -> 6 steps -> er_12h becomes Some(1.0)
        let mut a_short_live = a_short.clone();
        a_short_live.mark_price = 106.0;
        let fc_short_live = CycleFeatureCache::build(&[a_short_live], &map, &mut cache);
        assert!((fc_short_live.per_asset[&1].er_12h.unwrap() - 1.0).abs() < 1e-9);
        assert_eq!(fc_short_live.per_asset[&1].er_24h, None);

        // 2. Alternating 1h chop series (25 bars = 24 steps) -> er_12h ~ 0, er_24h ~ 0
        let chop_closes: Vec<f64> = (0..25)
            .map(|i| if i % 2 == 0 { 100.0 } else { 102.0 })
            .collect();
        // 3. Monotonic 15m series (100 bars = 25 hours, sampled at 4-bar hourly stride) -> er_12h = 1.0, unfloored_atr_1h = 2 * raw_atr
        let trend_15m: Vec<f64> = (0..100).map(|i| 100.0 + (i as f64) * 0.25).collect();

        let a2 = mk_asset(2, "CHOP1", 100.0, 20_000_000.0, 20.0);
        let a3 = mk_asset(3, "CHOP2", 100.0, 20_000_000.0, 20.0);
        let a4 = mk_asset(
            4,
            "TREND15M",
            *trend_15m.last().unwrap(),
            20_000_000.0,
            20.0,
        );

        let mut map2 = HashMap::new();
        map2.insert(2, mk_series(2, "1h", 3_600_000, &chop_closes));
        map2.insert(3, mk_series(3, "1h", 3_600_000, &chop_closes));
        map2.insert(4, mk_series(4, "15m", 900_000, &trend_15m));

        let mut cache2 = BarCloseCache::new();
        let fc = CycleFeatureCache::build(&[a2, a3, a4], &map2, &mut cache2);
        assert!((fc.per_asset[&2].er_12h.unwrap() - 0.0).abs() < 1e-9);
        assert!((fc.per_asset[&2].er_24h.unwrap() - 0.0).abs() < 1e-9);
        assert!((fc.per_asset[&4].er_12h.unwrap() - 1.0).abs() < 1e-9);
        assert!((fc.per_asset[&4].er_24h.unwrap() - 1.0).abs() < 1e-9);
        // 15m unfloored_atr_1h = raw_atr / sqrt(0.25) = 2.0 * raw_atr
        let f4 = &fc.per_asset[&4];
        assert!((f4.unfloored_atr_1h - f4.quality.raw_atr * 2.0).abs() < 1e-9);
        // univ_er_12h = (0 + 0 + 1) / 3 = 0.333333...
        assert!((fc.univ_er_12h.unwrap() - (1.0 / 3.0)).abs() < 1e-6);

        // 4. BarCloseCache serde default for in_rotational_chop
        let empty_cache: BarCloseCache = serde_json::from_str("{}").unwrap();
        assert!(!empty_cache.in_rotational_chop);
        cache2.in_rotational_chop = true;
        let roundtrip: BarCloseCache =
            serde_json::from_str(&serde_json::to_string(&cache2).unwrap()).unwrap();
        assert!(roundtrip.in_rotational_chop);
    }

    fn with_funding(mut bars: Vec<OhlcvBar>, funding: &[f64]) -> Vec<OhlcvBar> {
        for (b, &f) in bars.iter_mut().zip(funding.iter()) {
            b.funding_rate = f;
        }
        bars
    }

    #[test]
    fn test_v22_funding_ewma_unpopulated_live_candles_fall_back_to_spot() {
        let closes = [100.0; 6];
        // 1. All unpopulated 0.0 candles -> spot (never collapses to 0.0)
        let zeros = mk_series(1, "1h", 3_600_000, &closes);
        assert!((compute_funding_ewma(&zeros, 0.00004) - 0.00004).abs() < 1e-15);
        // Non-finite spot with no populated bars -> 0.0
        assert_eq!(compute_funding_ewma(&zeros, f64::NAN), 0.0);
        // Empty bar history -> spot
        assert!((compute_funding_ewma(&[], -0.00002) - (-0.00002)).abs() < 1e-15);

        // 2. Leading 0.0 bars skipped: seed on first non-zero print then step causally
        let bars = with_funding(
            mk_series(1, "1h", 3_600_000, &closes),
            &[0.0, 0.0, 0.00010, 0.00020, f64::NAN, 0.00020],
        );
        let alpha = 2.0 / 25.0;
        let mut expected = 0.00010;
        expected += alpha * (0.00020 - expected);
        expected += alpha * (0.00020 - expected);
        assert!((compute_funding_ewma(&bars, 0.0) - expected).abs() < 1e-15);

        // 3. Trailing unpopulated live candle does not drag the EWMA toward 0.0
        let trailing = with_funding(
            mk_series(1, "1h", 3_600_000, &closes),
            &[0.00010, 0.00010, 0.00010, 0.00010, 0.00010, 0.0],
        );
        assert!((compute_funding_ewma(&trailing, 0.0) - 0.00010).abs() < 1e-15);

        // 4. Expected funding blend = 0.25 * spot + 0.75 * ewma
        assert!(
            (compute_funding_expected_hourly(0.00020, 0.00004) - (0.25 * 0.00020 + 0.75 * 0.00004))
                .abs()
                < 1e-15
        );
        assert!((compute_funding_expected_hourly(f64::NAN, 0.0001) - 0.000075).abs() < 1e-15);
    }

    #[test]
    fn test_funding_ewma_wall_clock_4h_matches_1h_half_life() {
        // 1. Exact bit-for-bit 1h parity and continuous-time decay rates across timeframes
        assert_eq!(funding_ewma_alpha_for_bar_hours(1.0), FUNDING_EWMA_ALPHA_1H);
        assert_eq!(
            funding_ewma_alpha_for_bar_hours(f64::NAN),
            FUNDING_EWMA_ALPHA_1H
        );
        assert_eq!(funding_ewma_alpha_for_bar_hours(0.0), FUNDING_EWMA_ALPHA_1H);
        assert_eq!(
            funding_ewma_alpha_for_bar_hours(-4.0),
            FUNDING_EWMA_ALPHA_1H
        );

        let alpha_15m = funding_ewma_alpha_for_bar_hours(0.25);
        assert!((alpha_15m - (1.0 - (23.0_f64 / 25.0).powf(0.25))).abs() < 1e-12);
        assert!(alpha_15m > 0.02 && alpha_15m < 0.03);

        let alpha_4h = funding_ewma_alpha_for_bar_hours(4.0);
        let expected_alpha_4h = 1.0 - 0.92_f64.powi(4);
        assert!((alpha_4h - expected_alpha_4h).abs() < 1e-12);

        let alpha_1d = funding_ewma_alpha_for_bar_hours(24.0);
        assert!((alpha_1d - (1.0 - 0.92_f64.powi(24))).abs() < 1e-12);
        assert!(alpha_1d < 1.0);

        // 2. Semigroup time-scale invariance: 4 consecutive 1h steps match 1 single 4h step
        let bars_1h = with_funding(
            mk_series(1, "1h", 3_600_000, &[100.0; 5]),
            &[0.00010, 0.00050, 0.00050, 0.00050, 0.00050],
        );
        let bars_4h = with_funding(
            mk_series(1, "4h", 14_400_000, &[100.0; 2]),
            &[0.00010, 0.00050],
        );
        let ewma_1h = compute_funding_ewma_wall_clock(&bars_1h, 0.0);
        let ewma_4h = compute_funding_ewma_wall_clock(&bars_4h, 0.0);
        assert!(
            (ewma_1h - ewma_4h).abs() < 1e-15,
            "4x 1h steps ({ewma_1h}) must match 1x 4h step ({ewma_4h}) for equal half-life"
        );
        // Legacy compute_funding_ewma stays fixed at 2/25 per bar for S1 v2.2.1 parity
        let legacy_unnorm = 0.00010 + FUNDING_EWMA_ALPHA_1H * (0.00050 - 0.00010);
        assert!((compute_funding_ewma(&bars_4h, 0.0) - legacy_unnorm).abs() < 1e-15);

        // 3. CycleFeatureCache::build_with_options keeps legacy S1 funding_ewma_hourly fixed at 2/25
        //    while funding_ewma_24h_hourly (for S4) respects wall_clock_normalize_indicators toggle
        let mut map = HashMap::new();
        map.insert(1, bars_4h.clone());
        let mut asset = mk_asset(1, "SOL", 100.0, 20_000_000.0, 20.0);
        asset.funding_rate_hourly = 0.00050;

        let mut cache_norm = BarCloseCache::new();
        let f_norm = CycleFeatureCache::build_with_options(
            std::slice::from_ref(&asset),
            &map,
            &mut cache_norm,
            true,
        );
        assert!((f_norm.per_asset[&1].funding_ewma_24h_hourly - ewma_4h).abs() < 1e-15);
        assert!((f_norm.per_asset[&1].funding_ewma_hourly - legacy_unnorm).abs() < 1e-15);
        let expected_s1_legacy = compute_funding_expected_hourly(0.00050, legacy_unnorm);
        assert!((f_norm.per_asset[&1].funding_expected_hourly - expected_s1_legacy).abs() < 1e-15);

        let mut cache_unnorm = BarCloseCache::new();
        let f_unnorm = CycleFeatureCache::build_with_options(
            std::slice::from_ref(&asset),
            &map,
            &mut cache_unnorm,
            false,
        );
        assert!((f_unnorm.per_asset[&1].funding_ewma_24h_hourly - legacy_unnorm).abs() < 1e-15);
        assert!((f_unnorm.per_asset[&1].funding_ewma_hourly - legacy_unnorm).abs() < 1e-15);
    }

    #[test]
    fn test_v22_asset_oi_history_ring_buffer_and_1h_change() {
        let t0 = 1_700_000_000_000_i64;
        let mut h = AssetOiHistory::new();
        assert!(h.is_empty());
        assert_eq!(h.oi_change_1h_pct(), None);

        // Invalid inputs ignored
        h.push(t0, f64::NAN);
        h.push(t0, -5.0);
        h.push(0, 1_000.0);
        assert!(h.is_empty());

        // 3s ticks within 60s spacing only refresh latest (bounded memory)
        h.push(t0, 10_000_000.0);
        h.push(t0 + 3_000, 10_100_000.0);
        h.push(t0 + 6_000, 10_200_000.0);
        assert_eq!(h.len(), 1);
        assert_eq!(h.latest(), Some((t0 + 6_000, 10_200_000.0)));
        // Out-of-order sample ignored
        h.push(t0 + 1_000, 1.0);
        assert_eq!(h.latest(), Some((t0 + 6_000, 10_200_000.0)));

        // < 1h of history -> None
        h.push(t0 + 30 * 60_000, 9_500_000.0);
        assert_eq!(h.oi_change_1h_pct(), None);

        // Exactly 1h after first sample -> compares against t0 sample (10.0M)
        h.push(t0 + 3_600_000, 8_500_000.0);
        let chg = h.oi_change_1h_pct().unwrap();
        assert!((chg - (8_500_000.0 - 10_000_000.0) / 10_000_000.0).abs() < 1e-12);

        // 24h eviction keeps the window bounded
        for i in 0..30_i64 {
            h.push(t0 + 3_600_000 + i * 3_600_000, 9_000_000.0 + i as f64);
        }
        let (oldest_ts, _) = h.oldest().unwrap();
        let (latest_ts, _) = h.latest().unwrap();
        assert!(latest_ts - oldest_ts <= OI_HISTORY_MAX_AGE_MS);

        // Stale reference (> 2h gap) -> None
        let mut gap = AssetOiHistory::new();
        gap.push(t0, 10_000_000.0);
        gap.push(t0 + 5 * 3_600_000, 9_000_000.0);
        assert_eq!(gap.oi_change_1h_pct(), None);

        // Slice helper parity
        let series = vec![
            (t0, 20_000_000.0),
            (t0 + 1_800_000, 19_000_000.0),
            (t0 + 3_600_000, 16_000_000.0),
        ];
        assert!((compute_oi_change_1h_pct(&series).unwrap() - (-0.20)).abs() < 1e-12);
        assert_eq!(compute_oi_change_1h_pct(&series[..2]), None);
        assert_eq!(compute_oi_change_1h_pct(&[]), None);
    }

    #[test]
    fn test_v22_cycle_features_expose_expected_funding_and_oi_change() {
        let closes: Vec<f64> = (0..12).map(|i| 100.0 + i as f64 * 0.1).collect();
        let bars = with_funding(mk_series(7, "1h", 3_600_000, &closes), &[0.0; 12]);
        let mut map = HashMap::new();
        map.insert(7, bars);

        let mut a = mk_asset(7, "OIX", 101.1, 20_000_000.0, 20.0);
        a.funding_rate_hourly = 0.00008;
        let t0 = 1_700_000_000_000_i64;
        a.updated_at_ms = t0;
        let mut cache = BarCloseCache::new();
        let f0 = CycleFeatureCache::build(std::slice::from_ref(&a), &map, &mut cache);
        let feat0 = &f0.per_asset[&7];
        // Unpopulated bars -> EWMA falls back to spot; expected = spot
        assert!((feat0.funding_ewma_hourly - 0.00008).abs() < 1e-15);
        assert!((feat0.funding_ewma_24h_hourly - 0.00008).abs() < 1e-15);
        assert!((feat0.funding_expected_hourly - 0.00008).abs() < 1e-15);
        assert_eq!(feat0.oi_change_1h_pct, None);

        // One hour later OI dropped 15% -> oi_change_1h_pct = -0.15
        a.updated_at_ms = t0 + 3_600_000;
        a.open_interest_usdc = 17_000_000.0;
        let f1 = CycleFeatureCache::build(std::slice::from_ref(&a), &map, &mut cache);
        let chg = f1.per_asset[&7].oi_change_1h_pct.unwrap();
        assert!((chg - (-0.15)).abs() < 1e-12);
        assert!((cache.oi_change_1h_pct(7).unwrap() - (-0.15)).abs() < 1e-12);
        assert_eq!(cache.oi_history(7).map(AssetOiHistory::len), Some(2));

        // OI history is in-memory only; carry state persists through serde; clear() resets both
        cache.carry_pair_state.insert(
            7,
            CarryLegState {
                side: 1.0,
                entry_spread_bps: 2.0,
                ..Default::default()
            },
        );
        let rt: BarCloseCache =
            serde_json::from_str(&serde_json::to_string(&cache).unwrap()).unwrap();
        assert!(rt.oi_history(7).is_none());
        assert_eq!(rt.carry_pair_state.get(&7).map(|s| s.side), Some(1.0));
        cache.clear();
        assert!(cache.oi_history(7).is_none());
        assert!(cache.carry_pair_state.is_empty());
    }

    #[test]
    fn test_hip3_tradfi_negative_btc_beta_fallback_and_crypto_breadth_isolation() {
        // BTC oscillates +/- 2% per 4h bar; xyz:BRENTOIL moves at -0.25x BTC (negative beta),
        // while a native crypto token with the same negative series stays clamped to +0.15.
        let mut btc_closes = vec![100_000.0];
        let mut oil_closes = vec![75.0];
        let mut neg_crypto_closes = vec![50.0];
        let rets: [f64; 20] = [
            0.02, -0.015, 0.025, -0.02, 0.018, -0.022, 0.03, -0.01, 0.015, -0.025, 0.02, 0.01,
            -0.018, 0.024, -0.012, 0.021, 0.015, 0.012, 0.014, 0.016,
        ];
        for &r in &rets {
            btc_closes.push(*btc_closes.last().unwrap() * r.exp());
            oil_closes.push(*oil_closes.last().unwrap() * (-0.25 * r).exp());
            neg_crypto_closes.push(*neg_crypto_closes.last().unwrap() * (-0.25 * r).exp());
        }

        let btc = mk_asset(1, "BTC", *btc_closes.last().unwrap(), 100_000_000.0, 40.0);
        let mut eth = mk_asset(2, "ETH", 3_100.0, 50_000_000.0, 25.0);
        eth.funding_rate_hourly = 0.00004;
        let mut sol = mk_asset(3, "SOL", 160.0, 30_000_000.0, 20.0);
        sol.funding_rate_hourly = 0.00002;
        let neg_crypto = mk_asset(
            4,
            "NEGALT",
            *neg_crypto_closes.last().unwrap(),
            10_000_000.0,
            20.0,
        );
        let mut oil = mk_asset(
            101,
            "xyz:BRENTOIL",
            *oil_closes.last().unwrap(),
            20_000_000.0,
            20.0,
        );
        oil.funding_rate_hourly = -0.00050; // extreme funding must NOT contaminate crypto avg_eligible_funding
        let mut nvda = mk_asset(102, "xyz:NVDA", 120.0, 25_000_000.0, 20.0);
        nvda.funding_rate_hourly = 0.00090;

        let eth_closes: Vec<f64> = (0..21).map(|i| 3_000.0 + i as f64 * 5.0).collect();
        let sol_closes: Vec<f64> = (0..21).map(|i| 150.0 + i as f64 * 0.5).collect();
        // Steeply falling xyz:NVDA series that would pull crypto breadth down if not isolated
        let nvda_bear_closes: Vec<f64> = (0..21).map(|i| 150.0 - i as f64 * 1.5).collect();

        let mut bars_crypto = HashMap::new();
        bars_crypto.insert(1, mk_series(1, "4h", 14_400_000, &btc_closes));
        bars_crypto.insert(2, mk_series(2, "4h", 14_400_000, &eth_closes));
        bars_crypto.insert(3, mk_series(3, "4h", 14_400_000, &sol_closes));
        bars_crypto.insert(4, mk_series(4, "4h", 14_400_000, &neg_crypto_closes));

        let mut bars_combined = bars_crypto.clone();
        bars_combined.insert(101, mk_series(101, "4h", 14_400_000, &oil_closes));
        bars_combined.insert(102, mk_series(102, "4h", 14_400_000, &nvda_bear_closes));

        let mut cache_crypto = BarCloseCache::new();
        let fc_crypto = CycleFeatureCache::build_with_tradfi_options(
            &[btc.clone(), eth.clone(), sol.clone(), neg_crypto.clone()],
            &bars_crypto,
            &mut cache_crypto,
            true,
            12.0,
        );

        let mut cache_combined = BarCloseCache::new();
        let fc_combined = CycleFeatureCache::build_with_tradfi_options(
            &[btc, eth, sol, neg_crypto, oil.clone(), nvda.clone()],
            &bars_combined,
            &mut cache_combined,
            true,
            12.0,
        );

        // 1. Negative BTC beta preserved on xyz:BRENTOIL (-0.25), clamped to +0.15 on native crypto
        let oil_beta = fc_combined.per_asset[&101].market_beta;
        let neg_crypto_beta = fc_combined.per_asset[&4].market_beta;
        assert!(
            (oil_beta - (-0.25)).abs() < 0.02,
            "xyz:BRENTOIL should preserve negative BTC beta ~ -0.25, got {oil_beta}"
        );
        assert!(
            (neg_crypto_beta - 0.15).abs() < 1e-6,
            "Native crypto beta must remain clamped to [0.15, 2.80], got {neg_crypto_beta}"
        );

        // 2. Fallback beta defaults to 0.25 for HIP-3 TradFi vs 1.25 for generic native crypto
        assert!((fallback_beta(&nvda) - 0.25).abs() < 1e-9);
        assert!((fallback_beta(&mk_asset(99, "XYZALT", 10.0, 1e6, 20.0)) - 1.25).abs() < 1e-9);

        // 3. Crypto breadth, eligible_coin_count, avg_eligible_funding, and univ_er_12h are completely isolated
        assert_eq!(
            fc_combined.eligible_coin_count,
            fc_crypto.eligible_coin_count
        );
        assert!((fc_combined.prelim_breadth_bull - fc_crypto.prelim_breadth_bull).abs() < 1e-12);
        assert!((fc_combined.avg_eligible_funding - fc_crypto.avg_eligible_funding).abs() < 1e-12);
        assert_eq!(fc_combined.univ_er_12h, fc_crypto.univ_er_12h);
    }
}
