//! Exchange equity, `userAbstraction`, and unified spot-USDC reconciliation helpers
//! (`aegis-execution::reconcile::equity`, `R14-H2`, `R14-W4`, `P0-Risk`).

use crate::http_client::{HyperliquidHttpClient, RequestOptions};
use crate::lock_guard::acquire_execution_lock;
use aegis_core::{
    is_unified_account_mode, normalize_hyperliquid_symbol, parse_hl_f64, parse_hl_f64_opt,
    parse_hl_i64_opt, round_dp, ConfigMap, Result,
};
use aegis_db::DatabaseManager;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::OnceLock;

pub const VAULT_SYNC_MIN_INTERVAL_MS: i64 = 60_000;
pub const ABSTRACTION_SYNC_MIN_INTERVAL_MS: i64 = 300_000;
pub const DEFAULT_MODE_ABSTRACTION_SYNC_MIN_INTERVAL_MS: i64 = 60_000;
pub const UNIFIED_SPOT_SYNC_MIN_INTERVAL_MS: i64 = 15_000;
pub const EQUITY_CLIFF_DROP_PCT: f64 = 0.25;
pub const EQUITY_CLIFF_MIN_BASELINE_USDC: f64 = 10.0;

/// Minimum cooldown (`60_000 ms`) after an initial forced cliff refresh before another forced
/// (`interval = 0`) REST cache bypass is permitted (`R14-W4`).
pub const CLIFF_ESCALATION_BASE_COOLDOWN_MS: i64 = 60_000;

/// Maximum exponential backoff (`300_000 ms` / 5 minutes) between consecutive forced cliff
/// REST cache bypasses (`R14-W4`).
pub const CLIFF_ESCALATION_MAX_BACKOFF_MS: i64 = 300_000;

/// Summary window (`300_000 ms` / 5 minutes) for repeated identical equity-cliff `WARN`
/// deduplication (`R14-W4`).
pub const CLIFF_WARN_DEDUP_WINDOW_MS: i64 = 300_000;

/// Hard upper bound (`<= 256`) on all per-`(db_name, wallet)` in-memory reconciliation maps (`R14-W4`).
pub const MAX_EQUITY_STATE_MAP_ENTRIES: usize = 256;

/// Hard upper bound on persisted per-coin position leverage entries in `system_config`.
pub const MAX_PERSISTED_POSITION_LEVERAGE_ENTRIES: usize = 200;

/// Per-coin Hyperliquid position leverage, margin mode, and margin locked snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PositionLeverageEntry {
    pub leverage: f64,
    pub margin_used_usdc: f64,
    pub leverage_type: String,
    pub open: bool,
    #[serde(default)]
    pub updated_at_ms: i64,
}

type ThrottleKey = (String, String);

static LAST_SPOT_SYNC_ATTEMPT_MS: OnceLock<Mutex<HashMap<ThrottleKey, i64>>> = OnceLock::new();
static LAST_ABSTRACTION_SYNC_ATTEMPT_MS: OnceLock<Mutex<HashMap<ThrottleKey, i64>>> =
    OnceLock::new();
static CLIFF_ESCALATION_STATE: OnceLock<Mutex<HashMap<ThrottleKey, CliffEscalationEntry>>> =
    OnceLock::new();
static CLIFF_WARN_DEDUP_STATE: OnceLock<Mutex<HashMap<ThrottleKey, CliffWarnDedupEntry>>> =
    OnceLock::new();

/// Distinct like-for-like equity-cliff trigger classifications (`R14-W4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EquityCliffKind {
    /// Cached mode was non-unified (`"default"`), and `perp_eq` dropped `>25%` below `prev_live_eq`
    /// (catching `default -> unifiedAccount` collateral sweeps to spot).
    DefaultModeCutover,
    /// Current `perp_eq` dropped `>25%` below `prev_perp_eq` (`live_exchange_perp_margin_equity_usdc`).
    PerpToPerp,
    /// Account is in `unifiedAccount` / `portfolioMargin` mode and candidate unified wallet equity
    /// dropped `>25%` below `prev_live_eq`.
    UnifiedToUnified,
}

impl EquityCliffKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DefaultModeCutover => "default_mode_cutover",
            Self::PerpToPerp => "perp_to_perp",
            Self::UnifiedToUnified => "unified_to_unified",
        }
    }
}

/// Outcome of recording a repeated equity-cliff `WARN` occurrence (`R14-W4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarnDedupDecision {
    /// First occurrence for this cliff key (or first occurrence after state transition / clear).
    EmitFirst,
    /// Identical repeat within the 5-minute window; suppress duplicate `WARN` emission.
    Suppress { suppressed_repeats: u64 },
    /// 5-minute summary interval elapsed while cliff remains active; emit with `(suppressed_repeats = N)`.
    EmitSummary { suppressed_repeats: u64 },
}

impl WarnDedupDecision {
    pub fn should_emit(self) -> bool {
        matches!(self, Self::EmitFirst | Self::EmitSummary { .. })
    }

    pub fn suppressed_repeats(self) -> u64 {
        match self {
            Self::EmitFirst => 0,
            Self::Suppress { suppressed_repeats } | Self::EmitSummary { suppressed_repeats } => {
                suppressed_repeats
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
struct CliffEscalationEntry {
    last_bypass_ms: i64,
    next_allowed_bypass_ms: i64,
    consecutive_triggers: u32,
    last_verification_failed: bool,
    last_touched_ms: i64,
}

/// Read-only snapshot of a `(db_name, wallet)` cliff escalation state (`R14-W4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CliffEscalationSnapshot {
    pub last_bypass_ms: i64,
    pub next_allowed_bypass_ms: i64,
    pub consecutive_triggers: u32,
    pub last_verification_failed: bool,
}

#[derive(Debug, Clone)]
struct CliffWarnDedupEntry {
    signature: (EquityCliffKind, bool),
    window_start_ms: i64,
    last_seen_ms: i64,
    suppressed_repeats: u64,
}

#[derive(Debug, Clone, Copy)]
enum EscalationDecision {
    BypassGranted,
    InCooldown { active_backoff_ms: i64 },
}

/// Computes the explicit escalation cooldown / exponential backoff (`60s -> 120s -> 240s -> 300s`)
/// after the `consecutive_triggers`-th cliff verification bypass (`R14-W4`).
pub fn compute_cliff_escalation_backoff_ms(consecutive_triggers: u32) -> i64 {
    if consecutive_triggers == 0 {
        return 0;
    }
    let shift = consecutive_triggers.saturating_sub(1).min(4);
    (CLIFF_ESCALATION_BASE_COOLDOWN_MS.saturating_mul(1_i64 << shift))
        .min(CLIFF_ESCALATION_MAX_BACKOFF_MS)
}

fn insert_bounded_timestamp(map: &mut HashMap<ThrottleKey, i64>, key: ThrottleKey, ts: i64) {
    if !map.contains_key(&key) && map.len() >= MAX_EQUITY_STATE_MAP_ENTRIES {
        if let Some(oldest_key) = map
            .iter()
            .min_by_key(|(_, &last_ts)| last_ts)
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest_key);
        }
    }
    map.insert(key, ts);
}

fn peek_failed_escalation_backoff_floor(key: &ThrottleKey, ts: i64) -> i64 {
    let map = CLIFF_ESCALATION_STATE.get_or_init(|| Mutex::new(HashMap::new()));
    let guard = map.lock();
    let Some(entry) = guard.get(key) else {
        return 0;
    };
    if entry.last_verification_failed
        && entry.next_allowed_bypass_ms > 0
        && ts >= entry.last_bypass_ms
        && ts < entry.next_allowed_bypass_ms
    {
        entry
            .next_allowed_bypass_ms
            .saturating_sub(entry.last_bypass_ms)
            .max(CLIFF_ESCALATION_BASE_COOLDOWN_MS)
    } else {
        0
    }
}

fn try_acquire_cliff_escalation_bypass(key: &ThrottleKey, ts: i64) -> EscalationDecision {
    let map = CLIFF_ESCALATION_STATE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock();
    if let Some(entry) = guard.get_mut(key) {
        entry.last_touched_ms = ts;
        if entry.next_allowed_bypass_ms > 0
            && ts >= entry.last_bypass_ms
            && ts < entry.next_allowed_bypass_ms
        {
            let active_backoff_ms = entry
                .next_allowed_bypass_ms
                .saturating_sub(entry.last_bypass_ms)
                .max(CLIFF_ESCALATION_BASE_COOLDOWN_MS);
            return EscalationDecision::InCooldown { active_backoff_ms };
        }
        entry.consecutive_triggers = entry.consecutive_triggers.saturating_add(1);
        let backoff_ms = compute_cliff_escalation_backoff_ms(entry.consecutive_triggers);
        entry.last_bypass_ms = ts;
        entry.next_allowed_bypass_ms = ts.saturating_add(backoff_ms);
        return EscalationDecision::BypassGranted;
    }

    if guard.len() >= MAX_EQUITY_STATE_MAP_ENTRIES {
        if let Some(oldest_key) = guard
            .iter()
            .min_by_key(|(_, v)| v.last_touched_ms)
            .map(|(k, _)| k.clone())
        {
            guard.remove(&oldest_key);
        }
    }
    let backoff_ms = compute_cliff_escalation_backoff_ms(1);
    guard.insert(
        key.clone(),
        CliffEscalationEntry {
            last_bypass_ms: ts,
            next_allowed_bypass_ms: ts.saturating_add(backoff_ms),
            consecutive_triggers: 1,
            last_verification_failed: false,
            last_touched_ms: ts,
        },
    );
    EscalationDecision::BypassGranted
}

fn complete_cliff_escalation_attempt(key: &ThrottleKey, verification_failed: bool) {
    let map = CLIFF_ESCALATION_STATE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock();
    if let Some(entry) = guard.get_mut(key) {
        entry.last_verification_failed = verification_failed;
    }
}

fn reset_cliff_escalation_on_clear(key: &ThrottleKey, ts: i64) {
    let map = CLIFF_ESCALATION_STATE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock();
    if let Some(entry) = guard.get_mut(key) {
        entry.consecutive_triggers = 0;
        entry.last_verification_failed = false;
        entry.last_touched_ms = ts;
    }
}

fn record_cliff_warn_occurrence(
    key: &ThrottleKey,
    cliff_kind: EquityCliffKind,
    refuse_equity_overwrite: bool,
    ts: i64,
) -> (WarnDedupDecision, Option<u64>) {
    let sig = (cliff_kind, refuse_equity_overwrite);
    let map = CLIFF_WARN_DEDUP_STATE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock();
    if let Some(entry) = guard.get_mut(key) {
        if entry.signature != sig {
            let prior = (entry.suppressed_repeats > 0).then_some(entry.suppressed_repeats);
            entry.signature = sig;
            entry.window_start_ms = ts;
            entry.last_seen_ms = ts;
            entry.suppressed_repeats = 0;
            return (WarnDedupDecision::EmitFirst, prior);
        }
        entry.last_seen_ms = ts;
        if ts < entry.window_start_ms {
            entry.window_start_ms = ts;
        }
        if ts.saturating_sub(entry.window_start_ms) >= CLIFF_WARN_DEDUP_WINDOW_MS {
            let suppressed = entry.suppressed_repeats;
            entry.window_start_ms = ts;
            entry.suppressed_repeats = 0;
            return (
                WarnDedupDecision::EmitSummary {
                    suppressed_repeats: suppressed,
                },
                None,
            );
        }
        entry.suppressed_repeats = entry.suppressed_repeats.saturating_add(1);
        return (
            WarnDedupDecision::Suppress {
                suppressed_repeats: entry.suppressed_repeats,
            },
            None,
        );
    }

    if guard.len() >= MAX_EQUITY_STATE_MAP_ENTRIES {
        if let Some(oldest_key) = guard
            .iter()
            .min_by_key(|(_, v)| v.last_seen_ms)
            .map(|(k, _)| k.clone())
        {
            guard.remove(&oldest_key);
        }
    }
    guard.insert(
        key.clone(),
        CliffWarnDedupEntry {
            signature: sig,
            window_start_ms: ts,
            last_seen_ms: ts,
            suppressed_repeats: 0,
        },
    );
    (WarnDedupDecision::EmitFirst, None)
}

fn clear_cliff_warn_state(key: &ThrottleKey) -> Option<u64> {
    let map = CLIFF_WARN_DEDUP_STATE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock();
    let removed = guard.remove(key)?;
    (removed.suppressed_repeats > 0).then_some(removed.suppressed_repeats)
}

/// Returns the current number of entries in the bounded cliff escalation state map (`<= 256`).
pub fn cliff_escalation_state_len() -> usize {
    CLIFF_ESCALATION_STATE
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .len()
}

/// Returns the current number of entries in the bounded cliff WARN deduplication map (`<= 256`).
pub fn cliff_warn_dedup_state_len() -> usize {
    CLIFF_WARN_DEDUP_STATE
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .len()
}

/// Inspects the current cliff escalation entry for `(db_name, wallet)`.
pub fn inspect_cliff_escalation_state(
    db_name: &str,
    wallet: &str,
) -> Option<CliffEscalationSnapshot> {
    let key: ThrottleKey = (db_name.to_string(), wallet.trim().to_ascii_lowercase());
    let map = CLIFF_ESCALATION_STATE.get_or_init(|| Mutex::new(HashMap::new()));
    let guard = map.lock();
    guard.get(&key).map(|e| CliffEscalationSnapshot {
        last_bypass_ms: e.last_bypass_ms,
        next_allowed_bypass_ms: e.next_allowed_bypass_ms,
        consecutive_triggers: e.consecutive_triggers,
        last_verification_failed: e.last_verification_failed,
    })
}

/// Parses a Hyperliquid `spotClearinghouseState` JSON payload returning
/// `(total_usdc, hold_usdc, available_after_maintenance_opt)`.
/// Returns `None` if `"balances"` is missing or not a JSON array (so mock `[]` responses never
/// clobber cached spot USDC).
pub fn parse_spot_usdc_details(spot_state: &Value) -> Option<(f64, f64, Option<f64>)> {
    let balances = spot_state.get("balances")?.as_array()?;
    let mut total_usdc = 0.0_f64;
    let mut hold_usdc = 0.0_f64;
    let mut usdc_token_id: Option<i64> = None;
    for entry in balances {
        let coin = entry
            .get("coin")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if coin.eq_ignore_ascii_case("USDC") {
            if usdc_token_id.is_none() {
                usdc_token_id = parse_hl_i64_opt(entry.get("token"));
            }
            if let Some(amt) = parse_hl_f64_opt(entry.get("total")) {
                if amt >= 0.0 {
                    total_usdc += amt;
                }
            }
            if let Some(hold) = parse_hl_f64_opt(entry.get("hold")) {
                if hold >= 0.0 {
                    hold_usdc += hold;
                }
            }
        }
    }
    let target_token = usdc_token_id.unwrap_or(0);
    let avail_after_maint = spot_state
        .get("tokenToAvailableAfterMaintenance")
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter().find_map(|pair| {
                let items = pair.as_array()?;
                let tid = parse_hl_i64_opt(items.first())?;
                if tid == target_token {
                    parse_hl_f64_opt(items.get(1)).filter(|v| *v >= 0.0)
                } else {
                    None
                }
            })
        });
    Some((total_usdc.max(0.0), hold_usdc.max(0.0), avail_after_maint))
}

/// Parses a Hyperliquid `spotClearinghouseState` JSON payload and sums `"USDC"` `total` balances.
/// Returns `None` if `"balances"` is missing or not a JSON array.
pub fn parse_spot_usdc_balance(spot_state: &Value) -> Option<f64> {
    parse_spot_usdc_details(spot_state).map(|(total, _, _)| total)
}

/// Extracts normalized uppercase open coin symbols and signed `szi` from `clearinghouseState`.
pub fn extract_open_coins_and_szi(ch_state: &Value) -> (HashSet<String>, HashMap<String, f64>) {
    let mut open_coins = HashSet::new();
    let mut open_szi_by_coin = HashMap::new();
    if let Some(asset_positions) = ch_state.get("assetPositions").and_then(Value::as_array) {
        for item in asset_positions {
            let pos = item.get("position").unwrap_or(item);
            let raw_coin = pos.get("coin").and_then(Value::as_str).unwrap_or("").trim();
            let szi = parse_hl_f64(pos.get("szi"));
            if !raw_coin.is_empty() && szi.abs() > 1e-9 {
                if let Ok((_, coin)) = normalize_hyperliquid_symbol(raw_coin) {
                    let coin_upper = coin.to_ascii_uppercase();
                    open_coins.insert(coin_upper.clone());
                    open_szi_by_coin.insert(coin_upper, szi);
                }
            }
        }
    }
    (open_coins, open_szi_by_coin)
}

/// Extracts `(coin_upper, leverage)` for every open position (`|szi| > 1e-9`) in
/// Hyperliquid `clearinghouseState.assetPositions` whose `leverage.type == "isolated"`.
pub fn extract_isolated_open_positions(ch_state: &Value) -> Vec<(String, u32)> {
    let mut isolated = Vec::new();
    let Some(arr) = ch_state.get("assetPositions").and_then(Value::as_array) else {
        return isolated;
    };
    for item in arr {
        let pos = item.get("position").unwrap_or(item);
        let raw_coin = pos.get("coin").and_then(Value::as_str).unwrap_or("").trim();
        let szi = parse_hl_f64(pos.get("szi"));
        if raw_coin.is_empty() || szi.abs() <= 1e-9 {
            continue;
        }
        let lev_type = pos
            .pointer("/leverage/type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if lev_type != "isolated" {
            continue;
        }
        let Ok((_, coin)) = normalize_hyperliquid_symbol(raw_coin) else {
            continue;
        };
        let coin_upper = coin.to_ascii_uppercase();
        let raw_lev = parse_hl_f64(pos.pointer("/leverage/value"));
        let lev = if raw_lev.is_finite() && raw_lev >= 1.0 {
            raw_lev.round().clamp(1.0, u32::MAX as f64) as u32
        } else {
            let margin_used = parse_hl_f64(pos.get("marginUsed")).max(0.0);
            let pos_val = parse_hl_f64(pos.get("positionValue")).abs();
            if pos_val > 0.0 && margin_used > 1e-6 {
                (pos_val / margin_used).round().clamp(1.0, 200.0) as u32
            } else {
                0
            }
        };
        isolated.push((coin_upper, lev));
    }
    isolated.sort_by(|a, b| a.0.cmp(&b.0));
    isolated
}

/// Returns `true` when Hyperliquid `clearinghouseState` contains at least one finite equity field.
pub fn has_valid_perp_equity_payload(ch_state: &Value) -> bool {
    parse_hl_f64_opt(ch_state.pointer("/marginSummary/accountValue")).is_some()
        || parse_hl_f64_opt(ch_state.pointer("/crossMarginSummary/accountValue")).is_some()
        || parse_hl_f64_opt(ch_state.get("withdrawable")).is_some()
}

/// Extracts `(perp_eq, margin_used, withdrawable)` from Hyperliquid `clearinghouseState`.
pub fn extract_perp_equity_metrics(ch_state: &Value) -> (f64, f64, f64) {
    let m_eq = parse_hl_f64(ch_state.pointer("/marginSummary/accountValue"));
    let cm_eq = parse_hl_f64(ch_state.pointer("/crossMarginSummary/accountValue"));
    let w_eq = parse_hl_f64(ch_state.get("withdrawable"));
    let perp_eq = if m_eq > 0.0 {
        m_eq
    } else if cm_eq > 0.0 {
        cm_eq
    } else {
        w_eq
    };
    let margin_used = parse_hl_f64(ch_state.pointer("/marginSummary/totalMarginUsed"));
    (perp_eq, margin_used, w_eq)
}

/// Extracts Hyperliquid perpetual maintenance margin used (`crossMaintenanceMarginUsed`, plus
/// `0.5 * marginUsed` for open `isolated` positions in `assetPositions` as a maintenance margin
/// approximation when present), guaranteed finite and `>= 0.0`.
pub fn extract_perp_maintenance_margin(ch_state: &Value) -> f64 {
    let cross_mm = parse_hl_f64_opt(ch_state.get("crossMaintenanceMarginUsed"))
        .or_else(|| {
            parse_hl_f64_opt(ch_state.pointer("/crossMarginSummary/crossMaintenanceMarginUsed"))
        })
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(0.0);

    let mut isolated_mm = 0.0_f64;
    if let Some(arr) = ch_state.get("assetPositions").and_then(Value::as_array) {
        for item in arr {
            let pos = item.get("position").unwrap_or(item);
            let lev_type = pos
                .pointer("/leverage/type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            if lev_type != "isolated" {
                continue;
            }
            if let Some(szi) = parse_hl_f64_opt(pos.get("szi")) {
                if szi.abs() <= 1e-9 {
                    continue;
                }
            }
            if let Some(margin_used) =
                parse_hl_f64_opt(pos.get("marginUsed")).filter(|v| v.is_finite() && *v > 0.0)
            {
                isolated_mm += 0.5 * margin_used;
            }
        }
    }

    let total = cross_mm + isolated_mm;
    if total.is_finite() && total > 0.0 {
        total
    } else {
        0.0
    }
}

/// Extracts per-coin leverage, margin type (`cross`/`isolated`), and `marginUsed` for every open
/// position in Hyperliquid `clearinghouseState.assetPositions`.
pub fn extract_position_leverage_map(ch_state: &Value) -> BTreeMap<String, PositionLeverageEntry> {
    let mut map = BTreeMap::new();
    if let Some(arr) = ch_state.get("assetPositions").and_then(Value::as_array) {
        for item in arr {
            let pos = item.get("position").unwrap_or(item);
            let raw_coin = pos.get("coin").and_then(Value::as_str).unwrap_or("").trim();
            let szi = parse_hl_f64(pos.get("szi"));
            if raw_coin.is_empty() || szi.abs() <= 1e-9 {
                continue;
            }
            let Ok((_, coin)) = normalize_hyperliquid_symbol(raw_coin) else {
                continue;
            };
            let coin_upper = coin.to_ascii_uppercase();
            let margin_used_usdc = round_dp(parse_hl_f64(pos.get("marginUsed")).max(0.0), 4);
            let raw_lev = parse_hl_f64(pos.pointer("/leverage/value"));
            let leverage = if raw_lev.is_finite() && raw_lev >= 1.0 {
                raw_lev
            } else {
                let position_val = parse_hl_f64(pos.get("positionValue")).abs();
                if position_val > 0.0 && margin_used_usdc > 1e-6 {
                    (position_val / margin_used_usdc).clamp(1.0, 200.0)
                } else {
                    0.0
                }
            };
            if !leverage.is_finite() || leverage < 1.0 {
                continue;
            }
            let raw_type = pos
                .pointer("/leverage/type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let leverage_type = if raw_type == "isolated" {
                "isolated".to_string()
            } else {
                "cross".to_string()
            };
            map.insert(
                coin_upper,
                PositionLeverageEntry {
                    leverage: round_dp(leverage, 2),
                    margin_used_usdc,
                    leverage_type,
                    open: true,
                    updated_at_ms: 0,
                },
            );
        }
    }
    map
}

/// Merges freshly observed open position leverages with persisted JSON, marking closed coins
/// `open: false` (zeroing `margin_used_usdc` while preserving last known `leverage` and
/// `leverage_type`). Returns `None` if nothing semantically changed, avoiding redundant DB writes.
pub fn merge_position_leverage_json(
    existing_raw: &str,
    fresh_open: &BTreeMap<String, PositionLeverageEntry>,
    ts: i64,
) -> Option<String> {
    let mut merged: BTreeMap<String, PositionLeverageEntry> = if existing_raw.trim().is_empty() {
        BTreeMap::new()
    } else {
        serde_json::from_str(existing_raw).unwrap_or_default()
    };

    let mut changed = false;

    for (coin, entry) in merged.iter_mut() {
        if !fresh_open.contains_key(coin) && (entry.open || entry.margin_used_usdc.abs() > 1e-6) {
            entry.open = false;
            entry.margin_used_usdc = 0.0;
            entry.updated_at_ms = ts;
            changed = true;
        }
    }

    for (coin, fresh) in fresh_open {
        let unchanged = merged.get(coin).is_some_and(|existing| {
            existing.open
                && existing.leverage_type == fresh.leverage_type
                && (existing.leverage - fresh.leverage).abs() < 1e-4
                && (existing.margin_used_usdc - fresh.margin_used_usdc).abs() < 1e-4
        });
        if !unchanged {
            let mut updated = fresh.clone();
            updated.updated_at_ms = ts;
            merged.insert(coin.clone(), updated);
            changed = true;
        }
    }

    if merged.len() > MAX_PERSISTED_POSITION_LEVERAGE_ENTRIES {
        let mut closed_keys: Vec<(i64, String)> = merged
            .iter()
            .filter(|(_, entry)| !entry.open)
            .map(|(coin, entry)| (entry.updated_at_ms, coin.clone()))
            .collect();
        closed_keys.sort();
        let excess = merged.len() - MAX_PERSISTED_POSITION_LEVERAGE_ENTRIES;
        for (_, coin) in closed_keys.into_iter().take(excess) {
            merged.remove(&coin);
            changed = true;
        }
    }

    if !changed || (merged.is_empty() && existing_raw.trim().is_empty()) {
        return None;
    }

    serde_json::to_string(&merged).ok()
}

#[derive(Debug, Clone)]
pub struct AccountModeFetchOutcome {
    pub mode: Option<String>,
    pub failed: bool,
}

#[derive(Debug, Clone)]
pub struct SpotUsdcFetchOutcome {
    pub details: Option<(f64, f64, Option<f64>)>,
    pub failed: bool,
}

#[derive(Debug, Clone)]
pub struct EquitySnapshotEvaluation {
    pub perp_eq: f64,
    pub perp_equity_parsed: bool,
    pub margin_used: f64,
    pub maintenance_margin_used: f64,
    pub position_leverages: BTreeMap<String, PositionLeverageEntry>,
    pub account_mode: String,
    pub fresh_account_mode: Option<String>,
    pub fresh_spot: Option<(f64, f64, Option<f64>)>,
    pub effective_wallet_eq: f64,
    pub effective_withdrawable: f64,
    pub equity_cliff_detected: bool,
    pub cliff_kind: Option<EquityCliffKind>,
    pub refuse_equity_overwrite: bool,
    pub perp_drop_pct: f64,
    pub drop_pct: f64,
    pub baseline_eq: f64,
    pub forced_refresh_bypass: bool,
    pub warn_decision: Option<WarnDedupDecision>,
    pub cleared_suppressed_repeats: Option<u64>,
}

pub fn fetch_account_mode_unlocked(
    http: &HyperliquidHttpClient,
    db_name: &str,
    cfg: &ConfigMap,
    now_ms_val: i64,
    min_interval_ms: i64,
) -> AccountModeFetchOutcome {
    if !cfg.execution_mode().is_live_or_testnet() {
        return AccountModeFetchOutcome {
            mode: None,
            failed: false,
        };
    }
    let wallet_trimmed = cfg.get_str("wallet_address", "").trim().to_string();
    if wallet_trimmed.is_empty() {
        return AccountModeFetchOutcome {
            mode: None,
            failed: false,
        };
    }
    let key: ThrottleKey = (db_name.to_string(), wallet_trimmed.to_ascii_lowercase());
    let eff_min_interval = min_interval_ms.max(0);
    {
        let map = LAST_ABSTRACTION_SYNC_ATTEMPT_MS.get_or_init(|| Mutex::new(HashMap::new()));
        let mut guard = map.lock();
        if eff_min_interval > 0 {
            if let Some(&last_attempt) = guard.get(&key) {
                if now_ms_val >= last_attempt
                    && now_ms_val.saturating_sub(last_attempt) < eff_min_interval
                {
                    return AccountModeFetchOutcome {
                        mode: None,
                        failed: false,
                    };
                }
            }
        }
        insert_bounded_timestamp(&mut guard, key, now_ms_val);
    }

    match http.fetch_user_abstraction(&wallet_trimmed, cfg) {
        Ok(Some(mode)) => AccountModeFetchOutcome {
            mode: Some(mode),
            failed: false,
        },
        Ok(None) => {
            tracing::warn!(
                "Hyperliquid userAbstraction returned empty/non-string payload; keeping cached account mode"
            );
            AccountModeFetchOutcome {
                mode: None,
                failed: true,
            }
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                "Hyperliquid userAbstraction fetch failed; keeping cached account mode"
            );
            AccountModeFetchOutcome {
                mode: None,
                failed: true,
            }
        }
    }
}

pub fn fetch_spot_usdc_details_unlocked(
    http: &HyperliquidHttpClient,
    db_name: &str,
    cfg: &ConfigMap,
    now_ms_val: i64,
    min_interval_ms: i64,
) -> SpotUsdcFetchOutcome {
    if !cfg.execution_mode().is_live_or_testnet() {
        return SpotUsdcFetchOutcome {
            details: None,
            failed: false,
        };
    }
    let wallet_trimmed = cfg.get_str("wallet_address", "").trim().to_string();
    if wallet_trimmed.is_empty() {
        return SpotUsdcFetchOutcome {
            details: None,
            failed: false,
        };
    }
    let key: ThrottleKey = (db_name.to_string(), wallet_trimmed.to_ascii_lowercase());
    let eff_min_interval = min_interval_ms.max(0);
    {
        let map = LAST_SPOT_SYNC_ATTEMPT_MS.get_or_init(|| Mutex::new(HashMap::new()));
        let mut guard = map.lock();
        if eff_min_interval > 0 {
            if let Some(&last_attempt) = guard.get(&key) {
                if now_ms_val >= last_attempt
                    && now_ms_val.saturating_sub(last_attempt) < eff_min_interval
                {
                    tracing::debug!(
                        elapsed_ms = now_ms_val.saturating_sub(last_attempt),
                        min_interval_ms = eff_min_interval,
                        "Skipping Hyperliquid spot USDC sync (in-memory throttle active)"
                    );
                    return SpotUsdcFetchOutcome {
                        details: None,
                        failed: false,
                    };
                }
            }
            let prev_sync_ms = cfg.get_i64("live_exchange_spot_synced_at_ms", 0);
            if prev_sync_ms > 0
                && now_ms_val >= prev_sync_ms
                && now_ms_val.saturating_sub(prev_sync_ms) < eff_min_interval
            {
                insert_bounded_timestamp(&mut guard, key, prev_sync_ms);
                tracing::debug!(
                    elapsed_ms = now_ms_val.saturating_sub(prev_sync_ms),
                    min_interval_ms = eff_min_interval,
                    "Skipping Hyperliquid spot USDC sync (persisted throttle active)"
                );
                return SpotUsdcFetchOutcome {
                    details: None,
                    failed: false,
                };
            }
        }
        insert_bounded_timestamp(&mut guard, key, now_ms_val);
    }

    let spot_state = match http.fetch_spot_clearinghouse_state(&wallet_trimmed, cfg) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(
                error = %e,
                "Hyperliquid spotClearinghouseState fetch failed; keeping last known cached spot USDC"
            );
            return SpotUsdcFetchOutcome {
                details: None,
                failed: true,
            };
        }
    };

    let Some((raw_usdc, hold_usdc, avail_after_maint)) = parse_spot_usdc_details(&spot_state)
    else {
        tracing::debug!(
            "Hyperliquid spotClearinghouseState payload missing 'balances' array; keeping cached spot USDC"
        );
        return SpotUsdcFetchOutcome {
            details: None,
            failed: true,
        };
    };

    SpotUsdcFetchOutcome {
        details: Some((
            round_dp(raw_usdc.max(0.0), 2),
            round_dp(hold_usdc.max(0.0), 2),
            avail_after_maint,
        )),
        failed: false,
    }
}

fn compute_candidate_wallet_equity(
    is_unified: bool,
    cached_spot: f64,
    fresh_spot: Option<(f64, f64, Option<f64>)>,
    perp_eq: f64,
    margin_used: f64,
    withdrawable: f64,
) -> (f64, f64) {
    if !is_unified {
        return (perp_eq, withdrawable);
    }
    if let Some((st, sh, avail_opt)) = fresh_spot {
        if st >= 1.0 {
            let free_spot = if sh > 0.0 {
                (st - sh).max(0.0)
            } else {
                avail_opt.unwrap_or(st).max(0.0)
            };
            return (st, free_spot.max(withdrawable));
        }
        return (perp_eq.max(st), withdrawable);
    }
    if cached_spot >= 1.0 {
        let free_spot = (cached_spot - margin_used).max(withdrawable).max(0.0);
        (cached_spot, free_spot)
    } else {
        (perp_eq, withdrawable)
    }
}

/// Evaluates equity, account mode (`userAbstraction`), and unified spot collateral strictly
/// unlocked (`R14-H2`) using like-for-like comparators, bounded REST escalation backoff, and
/// per-key repeated-`WARN` deduplication (`R14-W4`, `P0-Risk`).
pub fn evaluate_equity_snapshot_unlocked(
    http: &HyperliquidHttpClient,
    db_name: &str,
    cfg: &ConfigMap,
    ch_state: &Value,
    open_coins: &HashSet<String>,
    local_has_held: bool,
    ts: i64,
) -> EquitySnapshotEvaluation {
    let perp_equity_parsed = has_valid_perp_equity_payload(ch_state);
    let (perp_eq, margin_used, withdrawable) = extract_perp_equity_metrics(ch_state);
    let maintenance_margin_used = extract_perp_maintenance_margin(ch_state);
    let position_leverages = extract_position_leverage_map(ch_state);
    let prev_live_eq = cfg.get_f64("live_exchange_equity_usdc", 0.0).max(0.0);
    let prev_perp_eq = cfg
        .get_f64("live_exchange_perp_margin_equity_usdc", 0.0)
        .max(0.0);
    let cached_mode = cfg.get_str("live_exchange_account_mode", "default");
    let was_unified = is_unified_account_mode(&cached_mode);
    let has_held_positions = !open_coins.is_empty() || local_has_held;

    let wallet_lower = cfg
        .get_str("wallet_address", "")
        .trim()
        .to_ascii_lowercase();
    let has_live_wallet = cfg.execution_mode().is_live_or_testnet() && !wallet_lower.is_empty();
    let throttle_key: ThrottleKey = (db_name.to_string(), wallet_lower);

    // 1. Like-for-like pre-fetch checks:
    //    - DefaultModeCutover: `!was_unified` comparing `perp_eq` vs `prev_live_eq`
    //    - PerpToPerp: comparing `perp_eq` vs `prev_perp_eq`
    let perp_to_perp_drop_pct = if prev_perp_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC {
        ((prev_perp_eq - perp_eq) / prev_perp_eq).max(0.0)
    } else {
        0.0
    };
    let perp_cliff = has_held_positions
        && prev_perp_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC
        && perp_to_perp_drop_pct > EQUITY_CLIFF_DROP_PCT;

    let cutover_drop_pct = if !was_unified && prev_live_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC {
        ((prev_live_eq - perp_eq) / prev_live_eq).max(0.0)
    } else {
        0.0
    };
    let cutover_cliff = has_held_positions
        && !was_unified
        && prev_live_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC
        && cutover_drop_pct > EQUITY_CLIFF_DROP_PCT;

    let pre_cliff_kind = if cutover_cliff {
        Some(EquityCliffKind::DefaultModeCutover)
    } else if perp_cliff {
        Some(EquityCliffKind::PerpToPerp)
    } else {
        None
    };

    // 2. Explicit escalation policy decoupling cliff suspicion from unconditional REST bypass
    let mut forced_refresh_bypass = false;
    let mut backoff_floor_ms = if has_live_wallet {
        peek_failed_escalation_backoff_floor(&throttle_key, ts)
    } else {
        0
    };

    if pre_cliff_kind.is_some() && has_live_wallet {
        match try_acquire_cliff_escalation_bypass(&throttle_key, ts) {
            EscalationDecision::BypassGranted => {
                forced_refresh_bypass = true;
                backoff_floor_ms = 0;
            }
            EscalationDecision::InCooldown { active_backoff_ms } => {
                if backoff_floor_ms > 0 {
                    backoff_floor_ms = backoff_floor_ms.max(active_backoff_ms);
                }
            }
        }
    }

    let base_abstraction_interval = if was_unified {
        ABSTRACTION_SYNC_MIN_INTERVAL_MS
    } else {
        DEFAULT_MODE_ABSTRACTION_SYNC_MIN_INTERVAL_MS
    };
    let abstraction_interval = if forced_refresh_bypass {
        0
    } else {
        base_abstraction_interval.max(backoff_floor_ms)
    };

    let mut mode_outcome =
        fetch_account_mode_unlocked(http, db_name, cfg, ts, abstraction_interval);
    let mut account_mode = mode_outcome
        .mode
        .clone()
        .unwrap_or_else(|| cached_mode.clone());
    let mut is_unified = is_unified_account_mode(&account_mode);

    let base_spot_interval = if !was_unified && is_unified {
        0
    } else if is_unified {
        UNIFIED_SPOT_SYNC_MIN_INTERVAL_MS
    } else {
        VAULT_SYNC_MIN_INTERVAL_MS
    };
    let spot_interval = if forced_refresh_bypass || base_spot_interval == 0 {
        0
    } else {
        base_spot_interval.max(backoff_floor_ms)
    };
    let mut spot_outcome = fetch_spot_usdc_details_unlocked(http, db_name, cfg, ts, spot_interval);

    // 3. Evaluate candidate wallet equity & like-for-like UnifiedToUnified cliff
    let cached_spot = cfg.get_f64("live_exchange_spot_usdc", 0.0).max(0.0);
    let (mut candidate_wallet_eq, mut candidate_withdrawable) = compute_candidate_wallet_equity(
        is_unified,
        cached_spot,
        spot_outcome.details,
        perp_eq,
        margin_used,
        withdrawable,
    );

    let mut unified_drop_pct = if is_unified && prev_live_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC {
        ((prev_live_eq - candidate_wallet_eq) / prev_live_eq).max(0.0)
    } else {
        0.0
    };
    let mut unified_cliff = has_held_positions
        && is_unified
        && prev_live_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC
        && unified_drop_pct > EQUITY_CLIFF_DROP_PCT;

    if pre_cliff_kind.is_none() && unified_cliff && has_live_wallet {
        if let EscalationDecision::BypassGranted =
            try_acquire_cliff_escalation_bypass(&throttle_key, ts)
        {
            forced_refresh_bypass = true;
            if mode_outcome.mode.is_none() && !mode_outcome.failed {
                mode_outcome = fetch_account_mode_unlocked(http, db_name, cfg, ts, 0);
                account_mode = mode_outcome
                    .mode
                    .clone()
                    .unwrap_or_else(|| cached_mode.clone());
                is_unified = is_unified_account_mode(&account_mode);
            }
            if spot_outcome.details.is_none() && !spot_outcome.failed {
                spot_outcome = fetch_spot_usdc_details_unlocked(http, db_name, cfg, ts, 0);
            }
            (candidate_wallet_eq, candidate_withdrawable) = compute_candidate_wallet_equity(
                is_unified,
                cached_spot,
                spot_outcome.details,
                perp_eq,
                margin_used,
                withdrawable,
            );
            unified_drop_pct = if is_unified && prev_live_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC {
                ((prev_live_eq - candidate_wallet_eq) / prev_live_eq).max(0.0)
            } else {
                0.0
            };
            unified_cliff = has_held_positions
                && is_unified
                && prev_live_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC
                && unified_drop_pct > EQUITY_CLIFF_DROP_PCT;
        }
    }

    let cliff_kind = if let Some(kind) = pre_cliff_kind {
        Some(kind)
    } else if unified_cliff {
        Some(EquityCliffKind::UnifiedToUnified)
    } else {
        None
    };
    let equity_cliff_detected = cliff_kind.is_some();

    let wallet_eq_drop_exceeds_cliff = prev_live_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC
        && ((prev_live_eq - candidate_wallet_eq) / prev_live_eq) > EQUITY_CLIFF_DROP_PCT;
    let both_freshly_verified = mode_outcome.mode.is_some()
        && !mode_outcome.failed
        && spot_outcome.details.is_some()
        && !spot_outcome.failed;
    let refuse_equity_overwrite = equity_cliff_detected
        && (mode_outcome.failed
            || spot_outcome.failed
            || (wallet_eq_drop_exceeds_cliff && !both_freshly_verified));

    if has_live_wallet {
        if equity_cliff_detected {
            if forced_refresh_bypass {
                complete_cliff_escalation_attempt(
                    &throttle_key,
                    mode_outcome.failed || spot_outcome.failed,
                );
            }
        } else {
            reset_cliff_escalation_on_clear(&throttle_key, ts);
        }
    }

    let perp_drop_pct = if was_unified {
        perp_to_perp_drop_pct
    } else {
        let non_unified_base = prev_perp_eq.max(prev_live_eq);
        if non_unified_base > 0.0 {
            ((non_unified_base - perp_eq) / non_unified_base).max(0.0)
        } else {
            0.0
        }
    };

    let (baseline_eq, drop_pct) = match cliff_kind {
        Some(EquityCliffKind::DefaultModeCutover) => (prev_live_eq, cutover_drop_pct),
        Some(EquityCliffKind::PerpToPerp) => (prev_perp_eq, perp_to_perp_drop_pct),
        Some(EquityCliffKind::UnifiedToUnified) => (prev_live_eq, unified_drop_pct),
        None => {
            if was_unified {
                (prev_live_eq, unified_drop_pct)
            } else {
                (prev_live_eq.max(prev_perp_eq), perp_drop_pct)
            }
        }
    };

    let (effective_wallet_eq, effective_withdrawable) = if refuse_equity_overwrite {
        (prev_live_eq, withdrawable)
    } else {
        (candidate_wallet_eq, candidate_withdrawable)
    };

    // 4. Per-key repeated-WARN deduplication (5m summary window + clear reporting)
    let mut warn_decision = None;
    let mut cleared_suppressed_repeats = None;

    if let Some(kind) = cliff_kind {
        let is_benign_unified_perp_sweep = kind == EquityCliffKind::PerpToPerp
            && is_unified
            && !unified_cliff
            && !refuse_equity_overwrite;
        let (decision, prior_flushed) = if has_live_wallet {
            record_cliff_warn_occurrence(&throttle_key, kind, refuse_equity_overwrite, ts)
        } else {
            (WarnDedupDecision::EmitFirst, None)
        };
        if let Some(prior_repeats) = prior_flushed {
            tracing::info!(
                suppressed_repeats = prior_repeats,
                "Equity-cliff state transitioned (suppressed_repeats = {})",
                prior_repeats
            );
            cleared_suppressed_repeats = Some(prior_repeats);
        }
        match decision {
            WarnDedupDecision::EmitFirst => {
                if is_benign_unified_perp_sweep {
                    tracing::debug!(
                        cliff_kind = kind.as_str(),
                        baseline_eq,
                        perp_eq,
                        effective_wallet_eq,
                        drop_pct,
                        perp_drop_pct,
                        account_mode = %account_mode,
                        forced_refresh_bypass,
                        mode_failed = mode_outcome.failed,
                        spot_failed = spot_outcome.failed,
                        refuse_equity_overwrite,
                        suppressed_repeats = 0_u64,
                        "Verified benign unifiedAccount perp-to-spot margin sweep ({})",
                        kind.as_str()
                    );
                } else {
                    tracing::warn!(
                        cliff_kind = kind.as_str(),
                        baseline_eq,
                        perp_eq,
                        effective_wallet_eq,
                        drop_pct,
                        perp_drop_pct,
                        account_mode = %account_mode,
                        forced_refresh_bypass,
                        mode_failed = mode_outcome.failed,
                        spot_failed = spot_outcome.failed,
                        refuse_equity_overwrite,
                        suppressed_repeats = 0_u64,
                        "04:13 equity-cliff protection triggered ({})",
                        kind.as_str()
                    );
                }
            }
            WarnDedupDecision::EmitSummary { suppressed_repeats } => {
                if is_benign_unified_perp_sweep {
                    tracing::debug!(
                        cliff_kind = kind.as_str(),
                        baseline_eq,
                        perp_eq,
                        effective_wallet_eq,
                        drop_pct,
                        perp_drop_pct,
                        account_mode = %account_mode,
                        forced_refresh_bypass,
                        mode_failed = mode_outcome.failed,
                        spot_failed = spot_outcome.failed,
                        refuse_equity_overwrite,
                        suppressed_repeats,
                        "Verified benign unifiedAccount perp-to-spot margin sweep summary ({}) (suppressed_repeats = {})",
                        kind.as_str(),
                        suppressed_repeats
                    );
                } else {
                    tracing::warn!(
                        cliff_kind = kind.as_str(),
                        baseline_eq,
                        perp_eq,
                        effective_wallet_eq,
                        drop_pct,
                        perp_drop_pct,
                        account_mode = %account_mode,
                        forced_refresh_bypass,
                        mode_failed = mode_outcome.failed,
                        spot_failed = spot_outcome.failed,
                        refuse_equity_overwrite,
                        suppressed_repeats,
                        "04:13 equity-cliff protection still active ({}) (suppressed_repeats = {})",
                        kind.as_str(),
                        suppressed_repeats
                    );
                }
            }
            WarnDedupDecision::Suppress { suppressed_repeats } => {
                tracing::debug!(
                    cliff_kind = kind.as_str(),
                    suppressed_repeats,
                    "Suppressing repeated equity-cliff WARN within 5m deduplication window"
                );
            }
        }
        warn_decision = Some(decision);
    } else if has_live_wallet {
        if let Some(suppressed_repeats) = clear_cliff_warn_state(&throttle_key) {
            tracing::info!(
                account_mode = %account_mode,
                effective_wallet_eq,
                perp_eq,
                suppressed_repeats,
                "04:13 equity-cliff condition cleared (suppressed_repeats = {})",
                suppressed_repeats
            );
            cleared_suppressed_repeats = Some(suppressed_repeats);
        }
    }

    EquitySnapshotEvaluation {
        perp_eq,
        perp_equity_parsed,
        margin_used,
        maintenance_margin_used,
        position_leverages,
        account_mode,
        fresh_account_mode: mode_outcome.mode,
        fresh_spot: spot_outcome.details,
        effective_wallet_eq,
        effective_withdrawable,
        equity_cliff_detected,
        cliff_kind,
        refuse_equity_overwrite,
        perp_drop_pct,
        drop_pct,
        baseline_eq,
        forced_refresh_bypass,
        warn_decision,
        cleared_suppressed_repeats,
    }
}

/// Persists equity, account mode, spot USDC, and capital cap keys into MariaDB under the
/// caller's short execution lock (`Phase 3`). Refuses to overwrite `live_exchange_equity_usdc`
/// (and leaves cached mode/perp baseline intact) if `eval.refuse_equity_overwrite` is `true`
/// (`P0-Risk`, `R14-W4`).
pub fn commit_equity_snapshot_locked(
    db: &DatabaseManager,
    fresh_cfg: &ConfigMap,
    eval: &EquitySnapshotEvaluation,
    ts: i64,
    fallback_eq: f64,
) -> (f64, f64) {
    if let Some(suppressed_repeats) = eval.cleared_suppressed_repeats {
        let _ = db.log_telemetry(
            "INFO",
            "execution.reconcile.equity",
            &format!(
                "Equity-cliff condition cleared at equity=${:.2} (account_mode={}) (suppressed_repeats = {})",
                eval.effective_wallet_eq, eval.account_mode, suppressed_repeats
            ),
            None,
        );
    }

    let configured_live_eq = fresh_cfg.get_f64("live_exchange_equity_usdc", 0.0);
    let cap_unset = fresh_cfg
        .get("risk_capital_cap_usdc")
        .map(|s| s.trim().is_empty())
        .unwrap_or(true);
    let eff_cap_eq = if cap_unset && configured_live_eq > 10.0 {
        let _ = db.set_config_value(
            "risk_capital_cap_usdc",
            &format!("{configured_live_eq:.2}"),
            Some("Preserved initial capital sizing cap from legacy live_exchange_equity_usdc"),
        );
        configured_live_eq
    } else {
        fresh_cfg.get_f64("risk_capital_cap_usdc", 0.0)
    };

    if eval.refuse_equity_overwrite {
        let preserved_eq = if configured_live_eq >= 1.0 {
            round_dp(configured_live_eq, 2)
        } else {
            fallback_eq
        };
        let kind_label = eval.cliff_kind.map_or("unknown", EquityCliffKind::as_str);
        match eval.warn_decision {
            Some(WarnDedupDecision::EmitFirst) | None => {
                let _ = db.log_telemetry(
                    "WARN",
                    "execution.reconcile.equity",
                    &format!(
                        "Refused live_exchange_equity_usdc overwrite during >25% equity cliff (kind={}, baseline=${:.2}, perp=${:.2}, drop={:.1}%, preserved=${:.2}) because forced abstraction/spot verification did not complete",
                        kind_label,
                        eval.baseline_eq,
                        eval.perp_eq,
                        eval.drop_pct * 100.0,
                        preserved_eq
                    ),
                    None,
                );
            }
            Some(WarnDedupDecision::EmitSummary { suppressed_repeats }) => {
                let _ = db.log_telemetry(
                    "WARN",
                    "execution.reconcile.equity",
                    &format!(
                        "Refused live_exchange_equity_usdc overwrite during >25% equity cliff (kind={}, baseline=${:.2}, perp=${:.2}, drop={:.1}%, preserved=${:.2}) (suppressed_repeats = {})",
                        kind_label,
                        eval.baseline_eq,
                        eval.perp_eq,
                        eval.drop_pct * 100.0,
                        preserved_eq,
                        suppressed_repeats
                    ),
                    None,
                );
            }
            Some(WarnDedupDecision::Suppress { .. }) => {}
        }
        return (preserved_eq, eff_cap_eq);
    }

    let _ = db.set_config_value(
        "live_exchange_perp_margin_equity_usdc",
        &format!("{:.2}", round_dp(eval.perp_eq.max(0.0), 2)),
        Some(
            "Latest synced Hyperliquid perp clearinghouseState marginSummary.accountValue in USDC",
        ),
    );

    if let Some(ref mode) = eval.fresh_account_mode {
        let _ = db.set_config_value(
            "live_exchange_account_mode",
            mode,
            Some("Latest synced Hyperliquid userAbstraction mode (default, unifiedAccount, portfolioMargin)"),
        );
    }

    if let Some((spot_usdc, _, _)) = eval.fresh_spot {
        let _ = db.set_config_value(
            "live_exchange_spot_usdc",
            &format!("{spot_usdc:.2}"),
            Some("Latest synced Hyperliquid spot USDC balance (informational; segregated from perp margin)"),
        );
        let _ = db.set_config_value(
            "live_exchange_spot_synced_at_ms",
            &ts.to_string(),
            Some("Timestamp (ms) of latest Hyperliquid spotClearinghouseState sync"),
        );
    }

    if eval.equity_cliff_detected && !eval.refuse_equity_overwrite {
        let wallet_drop_exceeds_cliff = configured_live_eq >= EQUITY_CLIFF_MIN_BASELINE_USDC
            && ((configured_live_eq - eval.effective_wallet_eq) / configured_live_eq)
                > EQUITY_CLIFF_DROP_PCT;
        let is_benign_unified_perp_sweep = eval.cliff_kind == Some(EquityCliffKind::PerpToPerp)
            && is_unified_account_mode(&eval.account_mode)
            && !wallet_drop_exceeds_cliff
            && !eval.refuse_equity_overwrite;
        if let Some(WarnDedupDecision::EmitSummary { suppressed_repeats }) = eval.warn_decision {
            if is_benign_unified_perp_sweep {
                tracing::debug!(
                    baseline_eq = eval.baseline_eq,
                    perp_eq = eval.perp_eq,
                    effective_wallet_eq = eval.effective_wallet_eq,
                    suppressed_repeats,
                    "Benign unifiedAccount perp-to-spot margin sweep remained active during periodic summary"
                );
            } else {
                let _ = db.log_telemetry(
                    "WARN",
                    "execution.reconcile.equity",
                    &format!(
                        "Equity cliff remained active during periodic summary (kind={}, baseline=${:.2}, effective=${:.2}) (suppressed_repeats = {})",
                        eval.cliff_kind.map_or("unknown", EquityCliffKind::as_str),
                        eval.baseline_eq,
                        eval.effective_wallet_eq,
                        suppressed_repeats
                    ),
                    None,
                );
            }
        } else if is_benign_unified_perp_sweep {
            tracing::debug!(
                baseline_eq = eval.baseline_eq,
                perp_eq = eval.perp_eq,
                effective_wallet_eq = eval.effective_wallet_eq,
                "Resolved benign unifiedAccount perp-to-spot margin sweep after forced spot verification"
            );
        } else {
            tracing::info!(
                baseline_eq = eval.baseline_eq,
                perp_eq = eval.perp_eq,
                effective_wallet_eq = eval.effective_wallet_eq,
                "Resolved >25% equity cliff after forced userAbstraction/spotClearinghouseState refresh"
            );
        }
    }

    let should_persist_live_eq = eval.effective_wallet_eq.is_finite()
        && (eval.effective_wallet_eq >= 1.0 || eval.perp_equity_parsed);
    let exchange_equity_usdc = if should_persist_live_eq {
        round_dp(eval.effective_wallet_eq.max(0.0), 2)
    } else {
        fallback_eq
    };
    if should_persist_live_eq {
        let _ = db.set_config_value(
            "live_exchange_equity_usdc",
            &format!("{exchange_equity_usdc:.2}"),
            Some("Latest reconciled Hyperliquid trading equity in USDC (unified spot+perp total on unified accounts, else perp marginSummary.accountValue)"),
        );
        let _ = db.set_config_value(
            "live_exchange_equity_synced_at_ms",
            &ts.to_string(),
            Some("Timestamp (ms) of latest successful Hyperliquid clearinghouseState equity sync"),
        );
    }
    let _ = db.set_config_value(
        "live_exchange_margin_used_usdc",
        &format!("{:.2}", round_dp(eval.margin_used.max(0.0), 2)),
        Some("Latest synced Hyperliquid perp marginSummary.totalMarginUsed in USDC"),
    );
    let _ = db.set_config_value(
        "live_exchange_maintenance_margin_usdc",
        &format!("{:.2}", round_dp(eval.maintenance_margin_used.max(0.0), 2)),
        Some("Latest synced Hyperliquid perp maintenance margin used (cross + isolated approx) in USDC"),
    );
    let _ = db.set_config_value(
        "live_exchange_withdrawable_usdc",
        &format!("{:.2}", round_dp(eval.effective_withdrawable.max(0.0), 2)),
        Some("Latest synced Hyperliquid withdrawable / free margin USDC balance"),
    );

    if let Some(serialized) = merge_position_leverage_json(
        &fresh_cfg.get_str("live_exchange_position_leverage_json", ""),
        &eval.position_leverages,
        ts,
    ) {
        let _ = db.set_config_value(
            "live_exchange_position_leverage_json",
            &serialized,
            Some("Cached per-coin Hyperliquid position leverage, margin type, and marginUsed snapshot JSON synced by reconciler (read-only)"),
        );
    }

    (exchange_equity_usdc, eff_cap_eq)
}

/// Refreshes live equity snapshot at an explicit millisecond timestamp `ts` strictly unlocked
/// over HTTP (`R14-H2`, `R14-W4`, `P0-Risk`).
pub fn refresh_equity_snapshot_at_ms(
    db: &DatabaseManager,
    http: &HyperliquidHttpClient,
    cfg: &ConfigMap,
    ts: i64,
) -> Result<f64> {
    if !cfg.execution_mode().is_live_or_testnet() {
        return Ok(cfg.get_f64("initial_paper_equity_usdc", 10_000.0));
    }
    let wallet = cfg.get_str("wallet_address", "");
    if wallet.trim().is_empty() {
        return Ok(cfg.get_f64("live_exchange_equity_usdc", 0.0));
    }
    let (local_has_held, snapshot_cfg) = {
        let _guard = acquire_execution_lock();
        let held = db.get_assets_held().unwrap_or_default();
        let fresh = db.load_config_or_default();
        (!held.is_empty(), fresh)
    };
    let ch_state = http.fetch_clearinghouse_state_with_options(
        wallet.trim(),
        &snapshot_cfg,
        RequestOptions::background_sync().with_timeout_sec(http.timeout_sec.min(8)),
    )?;
    let (open_coins, _) = extract_open_coins_and_szi(&ch_state);
    let eval = evaluate_equity_snapshot_unlocked(
        http,
        db.db_name(),
        &snapshot_cfg,
        &ch_state,
        &open_coins,
        local_has_held,
        ts,
    );

    let _guard = acquire_execution_lock();
    let post_cfg = db.load_config_or_default();
    if !post_cfg.execution_mode().is_live_or_testnet() {
        return Ok(post_cfg.get_f64("live_exchange_equity_usdc", 0.0));
    }
    let fallback_eq = post_cfg.get_f64("initial_paper_equity_usdc", 10_000.0);
    let (eq, _) = commit_equity_snapshot_locked(db, &post_cfg, &eval, ts, fallback_eq);
    Ok(eq)
}

/// Refreshes live equity snapshot (`clearinghouseState` + cliff-checked `userAbstraction` +
/// `spotClearinghouseState`) strictly unlocked (`R14-H2`, `R14-W4`, `P0-Risk`).
pub fn refresh_equity_snapshot_unlocked(
    db: &DatabaseManager,
    http: &HyperliquidHttpClient,
    cfg: &ConfigMap,
) -> Result<f64> {
    refresh_equity_snapshot_at_ms(db, http, cfg, aegis_core::now_ms())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_test_support::mock_http::{MockHttpResponse, MockHttpServer};
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn test_parse_spot_usdc_balance_variants() {
        assert_eq!(parse_spot_usdc_balance(&json!([])), None);
        assert_eq!(parse_spot_usdc_balance(&json!({})), None);
        assert_eq!(parse_spot_usdc_balance(&json!({ "balances": "bad" })), None);
        assert_eq!(
            parse_spot_usdc_balance(&json!({ "balances": [] })),
            Some(0.0)
        );
        assert_eq!(
            parse_spot_usdc_balance(&json!({
                "balances": [
                    { "coin": "USDC", "total": "5000.25", "hold": "0.0" },
                    { "coin": "PURR", "total": "100.0", "hold": "0.0" },
                    { "coin": "usdc", "total": "25.50", "hold": "1.0" },
                    { "coin": "USDC", "total": "-5.0" }
                ]
            })),
            Some(5025.75)
        );
        assert_eq!(
            parse_spot_usdc_details(&json!({
                "balances": [
                    { "coin": "USDC", "token": 0, "total": "10978.37", "hold": "680.05" }
                ],
                "tokenToAvailableAfterMaintenance": [[0, "10641.56"]]
            })),
            Some((10978.37, 680.05, Some(10641.56)))
        );
    }

    #[test]
    fn test_escalation_backoff_schedule_and_map_bounds() {
        assert_eq!(compute_cliff_escalation_backoff_ms(0), 0);
        assert_eq!(compute_cliff_escalation_backoff_ms(1), 60_000);
        assert_eq!(compute_cliff_escalation_backoff_ms(2), 120_000);
        assert_eq!(compute_cliff_escalation_backoff_ms(3), 240_000);
        assert_eq!(compute_cliff_escalation_backoff_ms(4), 300_000);
        assert_eq!(compute_cliff_escalation_backoff_ms(10), 300_000);

        let base_ts = 1_750_000_000_000_i64;
        for idx in 0..300_i64 {
            let key = (format!("unit_db_{idx}"), format!("0xwallet_{idx:04}"));
            let _ = try_acquire_cliff_escalation_bypass(&key, base_ts + idx);
            let _ = record_cliff_warn_occurrence(
                &key,
                EquityCliffKind::PerpToPerp,
                true,
                base_ts + idx,
            );
            assert!(cliff_escalation_state_len() <= MAX_EQUITY_STATE_MAP_ENTRIES);
            assert!(cliff_warn_dedup_state_len() <= MAX_EQUITY_STATE_MAP_ENTRIES);
        }
        assert_eq!(cliff_escalation_state_len(), MAX_EQUITY_STATE_MAP_ENTRIES);
        assert_eq!(cliff_warn_dedup_state_len(), MAX_EQUITY_STATE_MAP_ENTRIES);
    }

    #[test]
    fn test_steady_state_unified_account_has_zero_cliff_false_positives() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();

        let abs_calls = Arc::new(AtomicUsize::new(0));
        let abs_srv = abs_calls.clone();
        let spot_calls = Arc::new(AtomicUsize::new(0));
        let spot_srv = spot_calls.clone();

        let server = MockHttpServer::start(move |req| {
            let typ = req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("");
            match typ {
                "clearinghouseState" => MockHttpResponse::ok_json(&json!({
                    "marginSummary": { "accountValue": "21.80", "totalMarginUsed": "18.50" },
                    "withdrawable": "3.30",
                    "assetPositions": [{
                        "position": { "coin": "SOL", "szi": "1.50", "entryPx": "160.0" }
                    }]
                })),
                "userAbstraction" => {
                    abs_srv.fetch_add(1, Ordering::SeqCst);
                    MockHttpResponse::ok_json(&json!("unifiedAccount"))
                }
                "spotClearinghouseState" => {
                    spot_srv.fetch_add(1, Ordering::SeqCst);
                    MockHttpResponse::ok_json(&json!({
                        "balances": [{ "coin": "USDC", "token": 0, "total": "1871.00", "hold": "18.50" }]
                    }))
                }
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        let now = 1_760_000_000_000_i64;
        db.set_config_value("execution_mode", "LIVE", None).unwrap();
        db.set_config_value("hyperliquid_mainnet_url", &server.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value(
            "wallet_address",
            "0x2222222222222222222222222222222222222222",
            None,
        )
        .unwrap();
        db.set_config_value("live_exchange_account_mode", "unifiedAccount", None)
            .unwrap();
        db.set_config_value("live_exchange_equity_usdc", "1871.00", None)
            .unwrap();
        db.set_config_value("live_exchange_perp_margin_equity_usdc", "21.84", None)
            .unwrap();
        db.set_config_value("live_exchange_spot_usdc", "1871.00", None)
            .unwrap();
        db.set_config_value("live_exchange_spot_synced_at_ms", &now.to_string(), None)
            .unwrap();

        let http = HyperliquidHttpClient::new(2);
        let cfg0 = db.load_config_or_default();
        // Prime abstraction throttle at `now`
        let _ = fetch_account_mode_unlocked(
            &http,
            db.db_name(),
            &cfg0,
            now,
            ABSTRACTION_SYNC_MIN_INTERVAL_MS,
        );
        assert_eq!(abs_calls.load(Ordering::SeqCst), 1);
        assert_eq!(spot_calls.load(Ordering::SeqCst), 0);

        let ch_state = json!({
            "marginSummary": { "accountValue": "21.80", "totalMarginUsed": "18.50" },
            "withdrawable": "3.30",
            "assetPositions": [{
                "position": { "coin": "SOL", "szi": "1.50", "entryPx": "160.0" }
            }]
        });
        let (open_coins, _) = extract_open_coins_and_szi(&ch_state);

        // Within 15s (e.g. +5s): 0 cliff, 0 abstraction calls, 0 spot calls, 0 WARNs
        let eval_5s = evaluate_equity_snapshot_unlocked(
            &http,
            db.db_name(),
            &cfg0,
            &ch_state,
            &open_coins,
            true,
            now + 5_000,
        );
        assert!(!eval_5s.equity_cliff_detected);
        assert_eq!(eval_5s.cliff_kind, None);
        assert!(!eval_5s.forced_refresh_bypass);
        assert_eq!(eval_5s.warn_decision, None);
        assert!((eval_5s.effective_wallet_eq - 1871.00).abs() < 1e-6);
        assert_eq!(abs_calls.load(Ordering::SeqCst), 1);
        assert_eq!(spot_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_equity_cliff_forces_refresh_and_refuses_overwrite_on_failure() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();

        let fail_spot = Arc::new(AtomicBool::new(false));
        let fail_spot_srv = fail_spot.clone();
        let abs_calls = Arc::new(AtomicUsize::new(0));
        let abs_srv = abs_calls.clone();
        let spot_calls = Arc::new(AtomicUsize::new(0));
        let spot_srv = spot_calls.clone();

        let server = MockHttpServer::start(move |req| {
            let typ = req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("");
            match typ {
                "clearinghouseState" => MockHttpResponse::ok_json(&json!({
                    "marginSummary": { "accountValue": "73.02", "totalMarginUsed": "60.0" },
                    "withdrawable": "13.02",
                    "assetPositions": [{
                        "position": { "coin": "BTC", "szi": "0.01", "entryPx": "90000.0" }
                    }]
                })),
                "userAbstraction" => {
                    abs_srv.fetch_add(1, Ordering::SeqCst);
                    MockHttpResponse::ok_json(&json!("unifiedAccount"))
                }
                "spotClearinghouseState" => {
                    spot_srv.fetch_add(1, Ordering::SeqCst);
                    if fail_spot_srv.load(Ordering::SeqCst) {
                        MockHttpResponse::json(503, &json!({ "error": "unavailable" }))
                    } else {
                        MockHttpResponse::ok_json(&json!({
                            "balances": [{ "coin": "USDC", "token": 0, "total": "1890.79", "hold": "60.0" }]
                        }))
                    }
                }
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        db.set_config_value("execution_mode", "LIVE", None).unwrap();
        db.set_config_value("hyperliquid_mainnet_url", &server.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value(
            "wallet_address",
            "0x1111111111111111111111111111111111111111",
            None,
        )
        .unwrap();
        db.set_config_value("live_exchange_account_mode", "default", None)
            .unwrap();
        db.set_config_value("live_exchange_equity_usdc", "1890.79", None)
            .unwrap();
        db.set_config_value("live_exchange_perp_margin_equity_usdc", "1890.79", None)
            .unwrap();
        let now = aegis_core::now_ms();
        db.set_config_value("live_exchange_spot_synced_at_ms", &now.to_string(), None)
            .unwrap();

        let http = HyperliquidHttpClient::new(2);
        // Prime steady-state abstraction throttle so normal interval would skip it!
        let cfg0 = db.load_config_or_default();
        let _ = fetch_account_mode_unlocked(&http, db.db_name(), &cfg0, now, 60_000);
        assert_eq!(abs_calls.load(Ordering::SeqCst), 1);

        // 1. Fail spot during >25% cliff -> BOTH userAbstraction & spot forced immediately, equity NOT overwritten to 73.02!
        fail_spot.store(true, Ordering::SeqCst);
        let eq1 = refresh_equity_snapshot_at_ms(&db, &http, &cfg0, now).unwrap();
        assert!((eq1 - 1890.79).abs() < 1e-6);
        assert_eq!(abs_calls.load(Ordering::SeqCst), 2);
        let spot_calls_after_fail = spot_calls.load(Ordering::SeqCst);
        assert!(spot_calls_after_fail >= 1);
        let cfg1 = db.load_config_or_default();
        assert!((cfg1.get_f64("live_exchange_equity_usdc", 0.0) - 1890.79).abs() < 1e-6);

        // 2. Inside 60s escalation cooldown (now + 15_000) -> no extra unthrottled REST calls, equity STILL protected!
        let eq_cooldown = refresh_equity_snapshot_at_ms(&db, &http, &cfg1, now + 15_000).unwrap();
        assert!((eq_cooldown - 1890.79).abs() < 1e-6);
        assert_eq!(abs_calls.load(Ordering::SeqCst), 2);
        assert_eq!(spot_calls.load(Ordering::SeqCst), spot_calls_after_fail);

        // 3. After 60s escalation cooldown (now + 60_000), spot recovers -> forced retry switches to unifiedAccount & preserves $1890.79!
        fail_spot.store(false, Ordering::SeqCst);
        let eq2 = refresh_equity_snapshot_at_ms(&db, &http, &cfg1, now + 60_000).unwrap();
        assert!((eq2 - 1890.79).abs() < 1e-6);
        assert_eq!(abs_calls.load(Ordering::SeqCst), 3);
        assert!(spot_calls.load(Ordering::SeqCst) > spot_calls_after_fail);
        let cfg2 = db.load_config_or_default();
        assert_eq!(
            cfg2.get_str("live_exchange_account_mode", ""),
            "unifiedAccount"
        );
        assert!((cfg2.get_f64("live_exchange_equity_usdc", 0.0) - 1890.79).abs() < 1e-6);
    }

    #[test]
    fn test_extract_position_leverage_map_extracts_cross_isolated_and_fallback() {
        let ch_state = json!({
            "assetPositions": [
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "PUMP",
                        "szi": "-68640.0",
                        "marginUsed": "18.07291",
                        "positionValue": "180.7291",
                        "leverage": { "type": "cross", "value": 10 }
                    }
                },
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "BTC-USDC",
                        "szi": "0.001",
                        "marginUsed": "5.0",
                        "positionValue": "100.0",
                        "leverage": { "type": "isolated", "value": "20" }
                    }
                },
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "ETH",
                        "szi": "0.1",
                        "marginUsed": "12.5",
                        "positionValue": "250.0"
                    }
                },
                {
                    "type": "oneWay",
                    "position": {
                        "coin": "NEAR",
                        "szi": "0.0",
                        "marginUsed": "0.0",
                        "leverage": { "type": "cross", "value": 20 }
                    }
                }
            ]
        });

        let map = extract_position_leverage_map(&ch_state);
        assert_eq!(map.len(), 3);
        assert!(!map.contains_key("NEAR"));

        let pump = &map["PUMP"];
        assert!((pump.leverage - 10.0).abs() < 1e-6);
        assert!((pump.margin_used_usdc - 18.0729).abs() < 1e-6);
        assert_eq!(pump.leverage_type, "cross");
        assert!(pump.open);

        let btc = &map["BTC"];
        assert!((btc.leverage - 20.0).abs() < 1e-6);
        assert!((btc.margin_used_usdc - 5.0).abs() < 1e-6);
        assert_eq!(btc.leverage_type, "isolated");
        assert!(btc.open);

        let eth = &map["ETH"];
        assert!((eth.leverage - 20.0).abs() < 1e-6);
        assert!((eth.margin_used_usdc - 12.5).abs() < 1e-6);
        assert_eq!(eth.leverage_type, "cross");
        assert!(eth.open);

        assert_eq!(
            extract_isolated_open_positions(&ch_state),
            vec![("BTC".to_string(), 20)]
        );
    }

    #[test]
    fn test_has_valid_perp_equity_payload_and_synced_zero_equity_resolution() {
        assert!(!has_valid_perp_equity_payload(&json!({})));
        assert!(!has_valid_perp_equity_payload(
            &json!({ "assetPositions": [] })
        ));
        assert!(has_valid_perp_equity_payload(&json!({
            "marginSummary": { "accountValue": "0.0", "totalMarginUsed": "0.0" }
        })));
        assert!(has_valid_perp_equity_payload(&json!({
            "crossMarginSummary": { "accountValue": "0.0" }
        })));
        assert!(has_valid_perp_equity_payload(
            &json!({ "withdrawable": "0.0" })
        ));

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert(
            "wallet_address",
            "0x3333333333333333333333333333333333333333",
        );
        cfg.insert("risk_capital_cap_usdc", "1000.00");
        // Unsynced + 0.0 -> falls back to cap (None from synced_live_equity_usdc, Some(1000.0) from resolve_live_base_equity_usdc)
        assert_eq!(cfg.synced_live_equity_usdc(), None);
        assert_eq!(
            crate::ExecutionEngine::resolve_live_base_equity_usdc(&cfg, false),
            Some(1000.0)
        );
        // Synced + 0.0 -> honors verified 0.00 without falling back to cap or paper equity
        cfg.insert("live_exchange_equity_usdc", "0.00");
        cfg.insert("live_exchange_equity_synced_at_ms", "1796480000000");
        assert_eq!(cfg.synced_live_equity_usdc(), Some(0.0));
        assert_eq!(
            crate::ExecutionEngine::resolve_live_base_equity_usdc(&cfg, false),
            Some(0.0)
        );
    }

    #[test]
    fn test_unified_to_disabled_zero_perp_persists_zero_equity_and_rejects_empty_payload() {
        assert!(!has_valid_perp_equity_payload(&json!({})));
        assert!(has_valid_perp_equity_payload(&json!({
            "marginSummary": { "accountValue": "0.0", "totalMarginUsed": "0.0" },
            "withdrawable": "0.0"
        })));

        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();
        let server = MockHttpServer::start(|req| {
            let typ = req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("");
            match typ {
                "userAbstraction" => MockHttpResponse::ok_json(&json!("disabled")),
                "spotClearinghouseState" => MockHttpResponse::ok_json(&json!({
                    "balances": [{ "coin": "USDC", "token": 0, "total": "1883.20", "hold": "0.0" }]
                })),
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        let now = 1_796_480_000_000_i64;
        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &server.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value(
            "wallet_address",
            "0x3333333333333333333333333333333333333333",
            None,
        )
        .unwrap();
        // Prior cached state from unifiedAccount before user disabled abstraction
        db.set_config_value("live_exchange_account_mode", "unifiedAccount", None)
            .unwrap();
        db.set_config_value("live_exchange_equity_usdc", "1883.20", None)
            .unwrap();
        db.set_config_value("live_exchange_spot_usdc", "1883.20", None)
            .unwrap();
        db.set_config_value("risk_capital_cap_usdc", "1000.00", None)
            .unwrap();

        let http = HyperliquidHttpClient::new(2);
        let cfg = db.load_config_or_default();
        let ch_zero = json!({
            "marginSummary": { "accountValue": "0.0", "totalMarginUsed": "0.0" },
            "withdrawable": "0.0",
            "assetPositions": []
        });
        let eval = evaluate_equity_snapshot_unlocked(
            &http,
            db.db_name(),
            &cfg,
            &ch_zero,
            &HashSet::new(),
            false,
            now,
        );
        assert!(eval.perp_equity_parsed);
        assert_eq!(eval.account_mode, "disabled");
        assert!((eval.effective_wallet_eq - 0.0).abs() < 1e-6);
        assert!(!eval.refuse_equity_overwrite);

        let (committed_eq, _) = commit_equity_snapshot_locked(&db, &cfg, &eval, now, 5000.0);
        assert!((committed_eq - 0.0).abs() < 1e-6);

        let post_cfg = db.load_config_or_default();
        assert_eq!(
            post_cfg.get_str("live_exchange_account_mode", ""),
            "disabled"
        );
        assert_eq!(post_cfg.get_str("live_exchange_equity_usdc", ""), "0.00");
        assert_eq!(
            post_cfg.get_i64("live_exchange_equity_synced_at_ms", 0),
            now
        );
        assert_eq!(post_cfg.synced_live_equity_usdc(), Some(0.0));
        assert_eq!(
            crate::ExecutionEngine::resolve_live_base_equity_usdc(&post_cfg, false),
            Some(0.0)
        );

        // Empty/unparseable ch_state payload must preserve fallback rather than overwriting with 0.0
        db.set_config_value("live_exchange_equity_usdc", "500.00", None)
            .unwrap();
        let cfg_non_empty = db.load_config_or_default();
        let eval_empty = evaluate_equity_snapshot_unlocked(
            &http,
            db.db_name(),
            &cfg_non_empty,
            &json!({}),
            &HashSet::new(),
            false,
            now + 65_000,
        );
        assert!(!eval_empty.perp_equity_parsed);
        let (preserved_eq, _) =
            commit_equity_snapshot_locked(&db, &cfg_non_empty, &eval_empty, now + 65_000, 5000.0);
        assert!((preserved_eq - 5000.0).abs() < 1e-6);
        let after_empty_cfg = db.load_config_or_default();
        assert_eq!(
            after_empty_cfg.get_str("live_exchange_equity_usdc", ""),
            "500.00"
        );
        assert_eq!(
            after_empty_cfg.get_i64("live_exchange_equity_synced_at_ms", 0),
            now
        );
    }

    #[test]
    fn test_merge_position_leverage_json_preserves_closed_and_skips_unchanged() {
        let mut tick1 = BTreeMap::new();
        tick1.insert(
            "PUMP".to_string(),
            PositionLeverageEntry {
                leverage: 10.0,
                margin_used_usdc: 18.0729,
                leverage_type: "cross".to_string(),
                open: true,
                updated_at_ms: 0,
            },
        );
        tick1.insert(
            "BTC".to_string(),
            PositionLeverageEntry {
                leverage: 20.0,
                margin_used_usdc: 5.0,
                leverage_type: "isolated".to_string(),
                open: true,
                updated_at_ms: 0,
            },
        );

        let t0 = 1_700_000_000_000i64;
        let json1 = merge_position_leverage_json("", &tick1, t0).expect("initial insert");
        assert_eq!(
            merge_position_leverage_json(&json1, &tick1, t0 + 15_000),
            None,
            "unchanged tick must not produce redundant JSON write"
        );

        // PUMP closes while BTC remains open
        let mut tick2 = BTreeMap::new();
        tick2.insert("BTC".to_string(), tick1["BTC"].clone());
        let json2 = merge_position_leverage_json(&json1, &tick2, t0 + 30_000).expect("pump closed");
        let parsed: BTreeMap<String, PositionLeverageEntry> = serde_json::from_str(&json2).unwrap();
        assert!(!parsed["PUMP"].open);
        assert!((parsed["PUMP"].margin_used_usdc - 0.0).abs() < 1e-9);
        assert!((parsed["PUMP"].leverage - 10.0).abs() < 1e-6);
        assert_eq!(parsed["PUMP"].leverage_type, "cross");
        assert_eq!(parsed["PUMP"].updated_at_ms, t0 + 30_000);
        assert!(parsed["BTC"].open);
        assert_eq!(parsed["BTC"].updated_at_ms, t0);

        // Subsequent unchanged closed+open tick also skips write
        assert_eq!(
            merge_position_leverage_json(&json2, &tick2, t0 + 45_000),
            None
        );

        // Enforce MAX_PERSISTED_POSITION_LEVERAGE_ENTRIES cap keeping open entries
        let mut seed_many = BTreeMap::new();
        for i in 0..MAX_PERSISTED_POSITION_LEVERAGE_ENTRIES {
            seed_many.insert(
                format!("OLD_{i:03}"),
                PositionLeverageEntry {
                    leverage: 10.0,
                    margin_used_usdc: 0.0,
                    leverage_type: "cross".to_string(),
                    open: false,
                    updated_at_ms: t0 + (i as i64) * 1000,
                },
            );
        }
        let seed_json = serde_json::to_string(&seed_many).unwrap();
        let mut open_one = BTreeMap::new();
        open_one.insert(
            "SOL".to_string(),
            PositionLeverageEntry {
                leverage: 10.0,
                margin_used_usdc: 12.0,
                leverage_type: "cross".to_string(),
                open: true,
                updated_at_ms: 0,
            },
        );
        let capped_json =
            merge_position_leverage_json(&seed_json, &open_one, t0 + 999_000).expect("capped");
        let capped: BTreeMap<String, PositionLeverageEntry> =
            serde_json::from_str(&capped_json).unwrap();
        assert_eq!(capped.len(), MAX_PERSISTED_POSITION_LEVERAGE_ENTRIES);
        assert!(capped.contains_key("SOL"));
        assert!(!capped.contains_key("OLD_000"));
        assert!(capped.contains_key("OLD_001"));
    }

    #[test]
    fn test_extract_perp_maintenance_margin_cross_isolated_and_invalid_inputs() {
        // 1. Empty / invalid / negative values return 0.0
        assert_eq!(extract_perp_maintenance_margin(&json!({})), 0.0);
        assert_eq!(
            extract_perp_maintenance_margin(&json!({
                "crossMaintenanceMarginUsed": "-50.0"
            })),
            0.0
        );
        assert_eq!(
            extract_perp_maintenance_margin(&json!({
                "crossMaintenanceMarginUsed": "NaN"
            })),
            0.0
        );

        // 2. Cross-only maintenance margin
        let cross_only = json!({
            "crossMaintenanceMarginUsed": "125.40",
            "assetPositions": [
                {
                    "position": {
                        "coin": "BTC",
                        "szi": "0.05",
                        "marginUsed": "450.0",
                        "leverage": { "type": "cross", "value": 10 }
                    }
                }
            ]
        });
        assert!((extract_perp_maintenance_margin(&cross_only) - 125.40).abs() < 1e-9);

        // 3. Cross + open isolated (adds 0.5 * marginUsed) + flat isolated (ignored) + negative isolated (ignored)
        let mixed = json!({
            "marginSummary": { "accountValue": "2500.00", "totalMarginUsed": "380.00" },
            "crossMaintenanceMarginUsed": "110.25",
            "withdrawable": "2120.00",
            "assetPositions": [
                {
                    "position": {
                        "coin": "ETH",
                        "szi": "0.5",
                        "marginUsed": "200.0",
                        "leverage": { "type": "cross", "value": 10 }
                    }
                },
                {
                    "position": {
                        "coin": "SOL",
                        "szi": "-2.0",
                        "marginUsed": "60.50",
                        "leverage": { "type": "isolated", "value": 20 }
                    }
                },
                {
                    "position": {
                        "coin": "AVAX",
                        "szi": "0.0",
                        "marginUsed": "40.0",
                        "leverage": { "type": "isolated", "value": 10 }
                    }
                },
                {
                    "position": {
                        "coin": "DOGE",
                        "szi": "100.0",
                        "marginUsed": "-10.0",
                        "leverage": { "type": "isolated", "value": 5 }
                    }
                }
            ]
        });
        // 110.25 + 0.5 * 60.50 = 140.50
        assert!((extract_perp_maintenance_margin(&mixed) - 140.50).abs() < 1e-9);

        // 4. Isolated-only without crossMaintenanceMarginUsed
        let iso_only = json!({
            "assetPositions": [
                {
                    "position": {
                        "coin": "BTC",
                        "szi": "0.01",
                        "marginUsed": "50.0",
                        "leverage": { "type": "isolated", "value": 20 }
                    }
                }
            ]
        });
        assert!((extract_perp_maintenance_margin(&iso_only) - 25.0).abs() < 1e-9);
    }

    #[test]
    fn test_equity_sync_persists_live_exchange_maintenance_margin_usdc() {
        let mixed = json!({
            "marginSummary": { "accountValue": "2500.00", "totalMarginUsed": "380.00" },
            "crossMaintenanceMarginUsed": "110.25",
            "withdrawable": "2120.00",
            "assetPositions": [
                {
                    "position": {
                        "coin": "SOL",
                        "szi": "-2.0",
                        "marginUsed": "60.50",
                        "leverage": { "type": "isolated", "value": 20 }
                    }
                }
            ]
        });

        // Persistence of live_exchange_maintenance_margin_usdc alongside live_exchange_margin_used_usdc
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();
        let http = HyperliquidHttpClient::new(2);
        let cfg = db.load_config_or_default();
        let now = 1_797_000_000_000_i64;
        let (open_coins, _) = extract_open_coins_and_szi(&mixed);
        let eval = evaluate_equity_snapshot_unlocked(
            &http,
            db.db_name(),
            &cfg,
            &mixed,
            &open_coins,
            false,
            now,
        );
        assert!((eval.maintenance_margin_used - 140.50).abs() < 1e-9);

        let _ = commit_equity_snapshot_locked(&db, &cfg, &eval, now, 10_000.0);
        let post_cfg = db.load_config_or_default();
        assert_eq!(
            post_cfg.get_str("live_exchange_margin_used_usdc", ""),
            "380.00"
        );
        assert_eq!(
            post_cfg.get_str("live_exchange_maintenance_margin_usdc", ""),
            "140.50"
        );
    }
}
