//! Typed JSON DTOs and MariaDB 13.0 + 7 SQL Views dashboard payload builders (`aegis-web::payloads`).

use aegis_core::{
    build_vault_info_payload_from_config, compute_drawdown_breaker_status,
    compute_equity_basis_summary, is_hip3_tradfi_coin, is_sensitive_config_key, mask_identifier,
    now_iso8601_utc, now_ms, partition_cap_epoch_holdings, round_dp, sanitize_telemetry_message,
    synthesize_fallback_snapshot, validate_core_config_key_value, AegisError, ClosedPositionView,
    ConfigMap, CooldownAssetView, DrawdownBreakerStatus as CoreDrawdownBreakerStatus,
    EquityBasisSummary, ExchangeAsset, HeldAssetView, OrderAuditRecord, OrderedAssetView,
    PnlSummary, PortfolioSnapshot, PriorityMonitorHealth, PriorityWatchView, Result, RiskTier,
    SleeveS1AssetView, SleeveS2AssetView, SleeveS3AssetView, SleeveS4AssetView, SleeveS5AssetView,
    SystemConfigRow, TelemetryLogRecord, TradingRunMode, VaultInfoPayload, VaultPositionInfo,
    IMMUTABLE_SECURITY_CONFIG_KEYS, PLATFORM_VERSION,
};
use aegis_db::DatabaseManager;
use aegis_risk::{evaluate_graduated_drawdown, DrawdownTier};
use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    OnceLock,
};

static SNAPSHOT_SEQ: AtomicU64 = AtomicU64::new(1);
static ERROR_CORRELATION_SEQ: AtomicU64 = AtomicU64::new(1);
static SERVER_BOOT_ID: OnceLock<i64> = OnceLock::new();

/// Critical dashboard sections whose failure triggers HTTP `503 Service Unavailable`
/// on `/api/v1/dashboard` and `/api/v1/state` (`R14-M22`).
pub const CRITICAL_DASHBOARD_SECTIONS: &[&str] = &[
    "database",
    "system_config",
    "portfolio_snapshot",
    "v_assets_held",
    "v_assets_ordered",
];

/// Additional internal telemetry keys marked read-only in the Web UI (matching
/// `live_exchange_margin_used_usdc`) while remaining validatable by `validate_config_key_value`.
pub const UI_READONLY_TELEMETRY_CONFIG_KEYS: &[&str] = &[
    "live_exchange_maintenance_margin_usdc",
    "drawdown_high_watermark_usdc",
];

fn default_true() -> bool {
    true
}

fn default_drawdown_tier() -> String {
    DrawdownTier::Normal.as_str().to_string()
}

fn default_gross_multiplier() -> f64 {
    DrawdownTier::Normal.gross_multiplier()
}

fn default_beta_neutralization_mode() -> String {
    "subspace_projection".to_string()
}

fn default_tradfi_dex_name() -> String {
    "xyz".to_string()
}

fn default_tradfi_max_positions() -> usize {
    4
}

fn default_tradfi_signal_mode() -> String {
    "trend_carry".to_string()
}

fn default_tradfi_min_oi_usdc() -> f64 {
    15_000_000.0
}

/// 24-hour peak-to-trough portfolio drawdown, minimum-equity ruin circuit-breaker,
/// and graduated drawdown tier telemetry (`aegis-web::payloads`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DrawdownBreakerStatus {
    #[serde(default)]
    pub tripped: bool,
    #[serde(default)]
    pub drawdown_pct: f64,
    #[serde(default)]
    pub max_daily_drawdown_pct: f64,
    #[serde(default)]
    pub peak_24h_equity_usdc: f64,
    #[serde(default)]
    pub latest_equity_usdc: f64,
    #[serde(default)]
    pub window_start_ms: i64,
    #[serde(default)]
    pub basis: String,
    #[serde(default)]
    pub ruin_halt_tripped: bool,
    #[serde(default)]
    pub min_equity_halt_usdc: f64,
    #[serde(default = "default_drawdown_tier")]
    pub drawdown_tier: String,
    #[serde(default = "default_gross_multiplier")]
    pub gross_multiplier: f64,
    #[serde(default)]
    pub high_watermark_usdc: f64,
}

impl Default for DrawdownBreakerStatus {
    fn default() -> Self {
        Self {
            tripped: false,
            drawdown_pct: 0.0,
            max_daily_drawdown_pct: 0.0,
            peak_24h_equity_usdc: 0.0,
            latest_equity_usdc: 0.0,
            window_start_ms: 0,
            basis: String::new(),
            ruin_halt_tripped: false,
            min_equity_halt_usdc: 0.0,
            drawdown_tier: default_drawdown_tier(),
            gross_multiplier: default_gross_multiplier(),
            high_watermark_usdc: 0.0,
        }
    }
}

impl From<CoreDrawdownBreakerStatus> for DrawdownBreakerStatus {
    fn from(core: CoreDrawdownBreakerStatus) -> Self {
        Self {
            tripped: core.tripped,
            drawdown_pct: core.drawdown_pct,
            max_daily_drawdown_pct: core.max_daily_drawdown_pct,
            peak_24h_equity_usdc: core.peak_24h_equity_usdc,
            latest_equity_usdc: core.latest_equity_usdc,
            window_start_ms: core.window_start_ms,
            basis: core.basis,
            ruin_halt_tripped: core.ruin_halt_tripped,
            min_equity_halt_usdc: core.min_equity_halt_usdc,
            drawdown_tier: default_drawdown_tier(),
            gross_multiplier: default_gross_multiplier(),
            high_watermark_usdc: 0.0,
        }
    }
}

/// Enriches a 24h [`aegis_core::DrawdownBreakerStatus`] with graduated drawdown tier
/// telemetry (`drawdown_tier`, `gross_multiplier`, `high_watermark_usdc`) via
/// [`aegis_risk::evaluate_graduated_drawdown`].
pub fn build_graduated_drawdown_breaker_status(
    core: CoreDrawdownBreakerStatus,
    cfg: &ConfigMap,
    uncapped_equity_usdc: f64,
) -> DrawdownBreakerStatus {
    let tier1_pct = cfg.get_f64("drawdown_tier1_pct", 0.05).clamp(0.01, 0.50);
    let tier2_pct = cfg.get_f64("drawdown_tier2_pct", 0.10).clamp(0.02, 0.75);
    let tier3_pct = cfg
        .get_f64("max_daily_drawdown_pct", 0.15)
        .clamp(0.01, 0.95);

    let effective_eq = if uncapped_equity_usdc.is_finite() && uncapped_equity_usdc > 0.0 {
        uncapped_equity_usdc
    } else if core.latest_equity_usdc.is_finite() && core.latest_equity_usdc > 0.0 {
        core.latest_equity_usdc
    } else {
        0.0
    };

    let persisted_wm = {
        let raw = cfg.get_f64("drawdown_high_watermark_usdc", 0.0);
        if raw.is_finite() && raw > 0.0 {
            raw
        } else {
            0.0
        }
    };
    let peak_24h = if core.peak_24h_equity_usdc.is_finite() && core.peak_24h_equity_usdc > 0.0 {
        core.peak_24h_equity_usdc
    } else {
        0.0
    };
    let seed_wm = persisted_wm.max(peak_24h);

    let (tier, effective_wm) = evaluate_graduated_drawdown(
        effective_eq,
        seed_wm,
        DrawdownTier::Normal,
        tier1_pct,
        tier2_pct,
        tier3_pct,
    );

    let mut status = DrawdownBreakerStatus::from(core);
    status.drawdown_tier = tier.as_str().to_string();
    status.gross_multiplier = tier.gross_multiplier();
    status.high_watermark_usdc = if effective_wm.is_finite() && effective_wm > 0.0 {
        round_dp(effective_wm, 2)
    } else {
        0.0
    };
    status
}

/// Computes `(maintenance_margin_usdc, maintenance_margin_buffer_x)` from `system_config`
/// (`live_exchange_maintenance_margin_usdc`) and uncapped equity.
pub fn compute_maintenance_margin_telemetry(
    cfg: &ConfigMap,
    uncapped_equity_usdc: f64,
) -> (f64, f64) {
    let raw_mm = cfg.get_f64("live_exchange_maintenance_margin_usdc", 0.0);
    let maintenance_margin_usdc = if raw_mm.is_finite() && raw_mm > 0.0 {
        round_dp(raw_mm, 2)
    } else {
        0.0
    };
    let maintenance_margin_buffer_x = if maintenance_margin_usdc > 0.0
        && uncapped_equity_usdc.is_finite()
        && uncapped_equity_usdc > 0.0
    {
        round_dp(uncapped_equity_usdc / maintenance_margin_usdc, 4)
    } else {
        0.0
    };
    (maintenance_margin_usdc, maintenance_margin_buffer_x)
}

/// Resolves the canonical `beta_neutralization_mode` string from `system_config`.
pub fn resolve_beta_neutralization_mode(cfg: &ConfigMap) -> String {
    match cfg
        .get_str("beta_neutralization_mode", "subspace_projection")
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "btc_hedge_leg" => "btc_hedge_leg".to_string(),
        "beta_tilt" => "beta_tilt".to_string(),
        _ => "subspace_projection".to_string(),
    }
}

/// Builds the deduplicated list of config keys advertised as read-only / immutable to the Web UI.
pub fn build_immutable_config_keys() -> Vec<String> {
    let mut keys: Vec<String> = IMMUTABLE_SECURITY_CONFIG_KEYS
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    for extra in UI_READONLY_TELEMETRY_CONFIG_KEYS {
        if !keys.iter().any(|k| k.eq_ignore_ascii_case(extra)) {
            keys.push((*extra).to_string());
        }
    }
    keys
}

/// Returns the monotonic server boot identifier for frontend restart detection (`R14-M24`).
pub fn server_boot_id() -> i64 {
    *SERVER_BOOT_ID.get_or_init(now_ms)
}

/// Allocates the next monotonic snapshot sequence number across REST and SSE (`R14-M24`).
pub fn next_snapshot_seq() -> u64 {
    SNAPSHOT_SEQ.fetch_add(1, Ordering::Relaxed)
}

/// Generates a short unique correlation reference ID for sanitized 500/503 API errors (`R14-L16`).
pub fn next_error_correlation_id() -> String {
    let seq = ERROR_CORRELATION_SEQ.fetch_add(1, Ordering::Relaxed) & 0xffff;
    format!("err-{:x}-{seq:04x}", now_ms() as u64)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub error: String,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
}

/// Explicit degraded SSE event emitted on MariaDB / critical-view outage (`R14-M22`).
/// Intentionally omits `v_assets_held`, `v_assets_ordered`, and `snapshot` so connected
/// frontends preserve dimmed last-known holdings rather than wiping them to empty arrays.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DegradedDashboardEvent {
    pub snapshot_seq: u64,
    pub generated_at_ms: i64,
    pub server_boot_id: i64,
    pub timestamp_ms: i64,
    pub degraded: bool,
    pub database_reachable: bool,
    pub degraded_sections: Vec<String>,
    pub degraded_errors: Vec<String>,
}

/// Web-enriched Sleeve 5 HIP-3 TradFi row (`v_assets_sleeve_s5`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SleeveS5Row {
    #[serde(flatten)]
    pub view: SleeveS5AssetView,
    #[serde(default)]
    pub is_core_eligible: bool,
    #[serde(default)]
    pub is_event_eligible: bool,
    #[serde(default)]
    pub is_tradfi: bool,
    #[serde(default)]
    pub direction: Option<String>,
}

/// Web-enriched `v_assets_held` row adding `is_tradfi` and `s5_weight_contrib`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeldAssetRow {
    #[serde(flatten)]
    pub view: HeldAssetView,
    #[serde(default)]
    pub is_tradfi: bool,
    #[serde(default)]
    pub s5_weight_contrib: f64,
}

/// Web-enriched `v_assets_ordered` row adding `is_tradfi` and `s5_weight_contrib`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderedAssetRow {
    #[serde(flatten)]
    pub view: OrderedAssetView,
    #[serde(default)]
    pub is_tradfi: bool,
    #[serde(default)]
    pub s5_weight_contrib: f64,
}

/// Web-enriched `v_priority_watchlist` row adding `is_tradfi`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriorityWatchRow {
    #[serde(flatten)]
    pub view: PriorityWatchView,
    #[serde(default)]
    pub is_tradfi: bool,
}

/// Resolves Sleeve 5 TradFi configuration metadata from `system_config`.
pub fn resolve_s5_config_metadata(cfg: &ConfigMap) -> (bool, String, usize, String, f64) {
    let enable_hip3_xyz_tradfi = cfg.get_bool("enable_hip3_xyz_tradfi", false);
    let raw_dex = cfg.get_str("hip3_tradfi_dex_name", "xyz");
    let lower_dex = raw_dex.trim().to_ascii_lowercase();
    let hip3_tradfi_dex_name = if !lower_dex.is_empty()
        && lower_dex.len() <= 16
        && lower_dex
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        lower_dex
    } else {
        default_tradfi_dex_name()
    };
    let tradfi_max_positions = cfg
        .get_usize("tradfi_max_positions", default_tradfi_max_positions())
        .max(1);
    let raw_mode = cfg
        .get_str("tradfi_signal_mode", "trend_carry")
        .trim()
        .to_ascii_lowercase();
    let tradfi_signal_mode = match raw_mode.as_str() {
        "pullback_carry" | "trend_carry" | "reversion_carry" => raw_mode,
        _ => default_tradfi_signal_mode(),
    };
    let raw_min_oi = cfg.get_f64(
        "tradfi_min_open_interest_usdc",
        default_tradfi_min_oi_usdc(),
    );
    let tradfi_min_open_interest_usdc = if raw_min_oi.is_finite() {
        raw_min_oi.clamp(1_000.0, 100_000_000.0)
    } else {
        default_tradfi_min_oi_usdc()
    };
    (
        enable_hip3_xyz_tradfi,
        hip3_tradfi_dex_name,
        tradfi_max_positions,
        tradfi_signal_mode,
        tradfi_min_open_interest_usdc,
    )
}

fn weight_direction(primary: f64, fallback: f64) -> Option<String> {
    if primary.is_finite() && primary > 1e-8 {
        Some("LONG".to_string())
    } else if primary.is_finite() && primary < -1e-8 {
        Some("SHORT".to_string())
    } else if fallback.is_finite() && fallback > 1e-8 {
        Some("LONG".to_string())
    } else if fallback.is_finite() && fallback < -1e-8 {
        Some("SHORT".to_string())
    } else {
        None
    }
}

/// Enriches Sleeve 5 view rows with eligibility flags, `is_tradfi`, and `direction`,
/// returning `(rows, s5_count, s5_active_count)`.
pub fn enrich_sleeve_s5_rows(
    views: Vec<SleeveS5AssetView>,
    exchange_assets: &[ExchangeAsset],
) -> (Vec<SleeveS5Row>, usize, usize) {
    let by_id: HashMap<i64, (bool, bool)> = exchange_assets
        .iter()
        .map(|a| (a.id, (a.is_core_eligible, a.is_event_eligible)))
        .collect();
    let mut s5_active_count = 0usize;
    let rows: Vec<SleeveS5Row> = views
        .into_iter()
        .map(|view| {
            let (is_core_eligible, is_event_eligible) =
                by_id.get(&view.asset_id).copied().unwrap_or((false, false));
            let is_tradfi = is_hip3_tradfi_coin(&view.coin);
            let is_active = (view.w_s5_tradfi.is_finite() && view.w_s5_tradfi.abs() > 1e-8)
                || (view.current_weight.is_finite() && view.current_weight.abs() > 1e-8);
            if is_active {
                s5_active_count += 1;
            }
            let direction = weight_direction(view.w_s5_tradfi, view.current_weight);
            SleeveS5Row {
                view,
                is_core_eligible,
                is_event_eligible,
                is_tradfi,
                direction,
            }
        })
        .collect();
    let s5_count = rows.len();
    (rows, s5_count, s5_active_count)
}

/// Enriches `v_assets_held` rows with `is_tradfi` and `s5_weight_contrib`.
/// Moves legacy `s3_weight_contrib` onto `s5_weight_contrib` for HIP-3 TradFi coins.
pub fn enrich_held_rows(held: Vec<HeldAssetView>) -> Vec<HeldAssetRow> {
    held.into_iter()
        .map(|mut view| {
            let is_tradfi = is_hip3_tradfi_coin(&view.coin);
            let s5_weight_contrib = if is_tradfi && view.s4_weight_contrib.abs() <= 1e-8 {
                if view.s3_weight_contrib.is_finite() && view.s3_weight_contrib.abs() > 1e-8 {
                    let w = view.s3_weight_contrib;
                    view.s3_weight_contrib = 0.0;
                    w
                } else if view.s1_weight_contrib.abs() <= 1e-8
                    && view.s2_weight_contrib.abs() <= 1e-8
                    && view.portfolio_weight.is_finite()
                    && view.portfolio_weight.abs() > 1e-8
                {
                    let sign = if view.side.eq_ignore_ascii_case("SHORT") {
                        -1.0
                    } else {
                        1.0
                    };
                    view.portfolio_weight.abs() * sign
                } else {
                    0.0
                }
            } else {
                0.0
            };
            HeldAssetRow {
                view,
                is_tradfi,
                s5_weight_contrib,
            }
        })
        .collect()
}

/// Enriches `v_assets_ordered` rows with `is_tradfi` and `s5_weight_contrib`.
/// Moves legacy `s3_weight_contrib` onto `s5_weight_contrib` for HIP-3 TradFi coins.
pub fn enrich_ordered_rows(ordered: Vec<OrderedAssetView>) -> Vec<OrderedAssetRow> {
    ordered
        .into_iter()
        .map(|mut view| {
            let is_tradfi = is_hip3_tradfi_coin(&view.coin);
            let s5_weight_contrib = if is_tradfi
                && view.s4_weight_contrib.abs() <= 1e-8
                && view.s3_weight_contrib.is_finite()
                && view.s3_weight_contrib.abs() > 1e-8
            {
                let w = view.s3_weight_contrib;
                view.s3_weight_contrib = 0.0;
                w
            } else {
                0.0
            };
            OrderedAssetRow {
                view,
                is_tradfi,
                s5_weight_contrib,
            }
        })
        .collect()
}

/// Enriches `v_priority_watchlist` rows with `is_tradfi`.
pub fn enrich_priority_watch_rows(rows: Vec<PriorityWatchView>) -> Vec<PriorityWatchRow> {
    rows.into_iter()
        .map(|view| {
            let is_tradfi = is_hip3_tradfi_coin(&view.coin);
            PriorityWatchRow { view, is_tradfi }
        })
        .collect()
}

/// Computes Sleeve 5 gross weight (`% of equity`, leverage-scaled) without double-counting:
/// 1) Active `TRADFI_REV_CARRY` / non-zero `w_s5_tradfi` signals (`|w_s5_tradfi * mult|`),
/// 2) Open `is_tradfi` holdings not already emitting a fresh S5 signal (`|s5_weight_contrib|`),
/// 3) Working `is_tradfi` orders not in signals or holdings (`|s5_weight_contrib|`).
pub fn compute_s5_gross_weight(
    s5_rows: &[SleeveS5Row],
    held_rows: &[HeldAssetRow],
    ordered_rows: &[OrderedAssetRow],
    leverage_multiplier: f64,
) -> f64 {
    let mult = if leverage_multiplier.is_finite() && leverage_multiplier > 0.0 {
        leverage_multiplier
    } else {
        1.0
    };
    let mut s5_signal_assets: HashSet<i64> = HashSet::new();
    let mut s5_gross = 0.0_f64;
    for row in s5_rows {
        if row.view.w_s5_tradfi.is_finite() && row.view.w_s5_tradfi.abs() > 1e-8 {
            s5_signal_assets.insert(row.view.asset_id);
            s5_gross += (row.view.w_s5_tradfi * mult).abs();
        }
    }
    let mut s5_held_assets: HashSet<i64> = HashSet::new();
    for h in held_rows {
        if h.is_tradfi
            && h.s5_weight_contrib.is_finite()
            && h.s5_weight_contrib.abs() > 1e-8
            && !s5_signal_assets.contains(&h.view.asset_id)
        {
            s5_held_assets.insert(h.view.asset_id);
            s5_gross += h.s5_weight_contrib.abs();
        }
    }
    for o in ordered_rows {
        if o.is_tradfi
            && o.s5_weight_contrib.is_finite()
            && o.s5_weight_contrib.abs() > 1e-8
            && !s5_signal_assets.contains(&o.view.asset_id)
            && !s5_held_assets.contains(&o.view.asset_id)
        {
            s5_gross += o.s5_weight_contrib.abs();
        }
    }
    round_dp(s5_gross, 4)
}

/// Computes total gross sleeve weight across S1..S5.
pub fn compute_total_gross_weight(s1: f64, s2: f64, s3: f64, s4: f64, s5: f64) -> f64 {
    let sum = [s1, s2, s3, s4, s5]
        .into_iter()
        .filter(|v| v.is_finite())
        .map(f64::abs)
        .sum::<f64>();
    round_dp(sum, 4)
}

/// Partitions active `OPEN` holdings into
/// `(crypto_open_count, tradfi_open_count, crypto_active_cap_open_count, tradfi_active_cap_open_count)`.
pub fn partition_crypto_tradfi_holdings(
    held: &[HeldAssetView],
    cap_epoch_ms: i64,
) -> (usize, usize, usize, usize) {
    let mut crypto_open = 0usize;
    let mut tradfi_open = 0usize;
    let mut crypto_active_cap = 0usize;
    let mut tradfi_active_cap = 0usize;
    for h in held {
        let is_post_cap = if cap_epoch_ms <= 0 {
            true
        } else {
            let origin_ts = h.opened_at_ms.unwrap_or(h.created_at_ms);
            origin_ts > 0 && origin_ts >= cap_epoch_ms
        };
        if is_hip3_tradfi_coin(&h.coin) {
            tradfi_open += 1;
            if is_post_cap {
                tradfi_active_cap += 1;
            }
        } else {
            crypto_open += 1;
            if is_post_cap {
                crypto_active_cap += 1;
            }
        }
    }
    (
        crypto_open,
        tradfi_open,
        crypto_active_cap,
        tradfi_active_cap,
    )
}

/// Partitions `exchange_assets` into `(crypto_asset_count, tradfi_asset_count)`.
pub fn partition_crypto_tradfi_assets(exchange_assets: &[ExchangeAsset]) -> (usize, usize) {
    let tradfi = exchange_assets
        .iter()
        .filter(|a| is_hip3_tradfi_coin(&a.coin))
        .count();
    let crypto = exchange_assets.len().saturating_sub(tradfi);
    (crypto, tradfi)
}

/// Response payload for `GET /api/v1/health`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthPayload {
    pub status: String,
    pub platform_version: String,
    pub mariadb_version: String,
    pub database_name: String,
    pub tables_count: usize,
    pub views_healthy_count: usize,
    pub views: Vec<String>,
    pub risk_tier: String,
    pub target_leverage_multiplier: f64,
    pub risk_tier_badge: String,
    pub execution_mode: String,
    #[serde(default)]
    pub trading_run_mode: String,
    #[serde(default)]
    pub trading_run_mode_badge: String,
    pub loop_cadence: String,
    pub priority_monitor_interval_ms: i64,
    pub scanner_interval_ms: i64,
    #[serde(default)]
    pub enable_hip3_xyz_tradfi: bool,
    #[serde(default = "default_tradfi_dex_name")]
    pub hip3_tradfi_dex_name: String,
    #[serde(default = "default_tradfi_max_positions")]
    pub tradfi_max_positions: usize,
    #[serde(default = "default_tradfi_signal_mode")]
    pub tradfi_signal_mode: String,
    #[serde(default = "default_tradfi_min_oi_usdc")]
    pub tradfi_min_open_interest_usdc: f64,
    pub timestamp_utc: String,
    pub timestamp_ms: i64,
}

/// Unified response payload for `GET /api/v1/dashboard`, `GET /api/v1/state`, and `/api/v1/stream`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardPayload {
    pub platform_version: String,
    pub mariadb_version: String,
    pub views_healthy_count: usize,
    pub execution_mode: String,
    #[serde(default)]
    pub trading_run_mode: String,
    #[serde(default)]
    pub trading_run_mode_badge: String,
    #[serde(default)]
    pub trading_run_mode_reason: String,
    #[serde(default)]
    pub trading_run_mode_updated_at_ms: i64,
    pub risk_tier: String,
    pub target_leverage_multiplier: f64,
    pub risk_tier_badge: String,
    pub loop_cadence: String,
    pub risk_capital_cap_updated_at_ms: i64,
    pub max_open_positions: usize,
    pub active_cap_open_count: usize,
    pub pre_cap_open_count: usize,
    #[serde(default)]
    pub crypto_open_count: usize,
    #[serde(default)]
    pub tradfi_open_count: usize,
    #[serde(default)]
    pub crypto_max_positions: usize,
    #[serde(default)]
    pub tradfi_max_positions: usize,
    #[serde(default)]
    pub crypto_active_cap_open_count: usize,
    #[serde(default)]
    pub tradfi_active_cap_open_count: usize,
    #[serde(default)]
    pub enable_hip3_xyz_tradfi: bool,
    #[serde(default = "default_tradfi_dex_name")]
    pub hip3_tradfi_dex_name: String,
    #[serde(default = "default_tradfi_signal_mode")]
    pub tradfi_signal_mode: String,
    #[serde(default = "default_tradfi_min_oi_usdc")]
    pub tradfi_min_open_interest_usdc: f64,
    pub pnl_summary: PnlSummary,
    pub vault_info: VaultInfoPayload,
    #[serde(default)]
    pub equity_basis: EquityBasisSummary,
    #[serde(default)]
    pub drawdown_breaker: DrawdownBreakerStatus,
    #[serde(default)]
    pub maintenance_margin_usdc: f64,
    #[serde(default)]
    pub maintenance_margin_buffer_x: f64,
    #[serde(default = "default_beta_neutralization_mode")]
    pub beta_neutralization_mode: String,
    #[serde(default)]
    pub attached_tpsl_order_count: usize,
    #[serde(default)]
    pub exchange_open_orders_count: usize,
    pub snapshot: PortfolioSnapshot,
    #[serde(default)]
    pub s4_gross_weight: f64,
    #[serde(default)]
    pub s5_gross_weight: f64,
    #[serde(default)]
    pub total_gross_weight: f64,
    #[serde(default)]
    pub s5_count: usize,
    #[serde(default)]
    pub s5_active_count: usize,
    #[serde(default)]
    pub crypto_asset_count: usize,
    #[serde(default)]
    pub tradfi_asset_count: usize,
    pub snapshots_history: Vec<PortfolioSnapshot>,
    pub v_assets_held: Vec<HeldAssetRow>,
    pub v_assets_ordered: Vec<OrderedAssetRow>,
    pub recent_closed_positions: Vec<ClosedPositionView>,
    pub v_assets_in_cooldown: Vec<CooldownAssetView>,
    pub v_assets_sleeve_s1: Vec<SleeveS1AssetView>,
    pub v_assets_sleeve_s2: Vec<SleeveS2AssetView>,
    pub v_assets_sleeve_s3: Vec<SleeveS3AssetView>,
    #[serde(default)]
    pub v_assets_sleeve_s4: Vec<SleeveS4AssetView>,
    #[serde(default)]
    pub v_assets_sleeve_s5: Vec<SleeveS5Row>,
    pub v_priority_watchlist: Vec<PriorityWatchRow>,
    pub exchange_assets: Vec<ExchangeAsset>,
    pub order_audit: Vec<OrderAuditRecord>,
    pub telemetry_logs: Vec<TelemetryLogRecord>,
    pub system_config: Vec<SystemConfigRow>,
    pub timestamp_ms: i64,
    #[serde(default)]
    pub snapshot_seq: u64,
    #[serde(default)]
    pub generated_at_ms: i64,
    #[serde(default)]
    pub server_boot_id: i64,
    #[serde(default)]
    pub degraded: bool,
    #[serde(default = "default_true")]
    pub database_reachable: bool,
    #[serde(default)]
    pub degraded_sections: Vec<String>,
    #[serde(default)]
    pub degraded_errors: Vec<String>,
    #[serde(default)]
    pub immutable_config_keys: Vec<String>,
    #[serde(default)]
    pub priority_monitor_health: PriorityMonitorHealth,
}

/// Request payload for `POST /api/v1/risk-tier`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskTierUpdateRequest {
    pub risk_tier: String,
    #[serde(default)]
    pub custom_leverage_multiplier: Option<f64>,
}

/// Response payload for `POST /api/v1/risk-tier`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskTierUpdateResponse {
    pub status: String,
    pub risk_tier: String,
    pub target_leverage_multiplier: f64,
    pub display_badge: String,
    pub updated_at_ms: i64,
}

/// Request payload for `POST /api/v1/run-mode`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunModeUpdateRequest {
    pub run_mode: String,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub flatten_open_positions: bool,
    #[serde(default)]
    pub cooldown_sec: Option<i64>,
}

/// Response payload for `POST /api/v1/run-mode`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunModeUpdateResponse {
    pub status: String,
    pub previous_mode: String,
    pub trading_run_mode: String,
    pub requested_mode: String,
    pub display_badge: String,
    pub fallback_to_halted: bool,
    pub working_orders_cancelled: usize,
    pub open_positions_closed: usize,
    pub remaining_open_positions: usize,
    pub remaining_working_orders: usize,
    pub realized_pnl_usdc: f64,
    pub cooldown_applied_sec: i64,
    pub reason: String,
    pub updated_at_ms: i64,
}

/// Request payload for `POST /api/v1/config` (supports single `config_key`/`config_value` or batch `updates`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConfigUpdateRequest {
    #[serde(default)]
    pub config_key: Option<String>,
    #[serde(default)]
    pub config_value: Option<Value>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub updates: Option<HashMap<String, Value>>,
}

/// Response payload for `POST /api/v1/config`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigUpdateResponse {
    pub status: String,
    pub updated_keys: Vec<String>,
    pub updated_at_ms: i64,
}

/// Request payload for `POST /api/v1/positions/close`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClosePositionRequest {
    #[serde(default)]
    pub position_id: Option<i64>,
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(default)]
    pub cooldown_sec: Option<i64>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub close_all: bool,
}

/// Response payload for `POST /api/v1/positions/close`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClosePositionResponse {
    pub status: String,
    pub position_id: i64,
    pub asset_id: i64,
    pub symbol: String,
    pub previous_status: String,
    pub new_status: String,
    pub realized_pnl_usdc: f64,
    pub cooldown_applied_sec: i64,
    pub closed_count: usize,
    pub updated_at_ms: i64,
}

/// Request payload for `POST /api/v1/reconcile`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReconcileRequest {
    #[serde(default)]
    pub close_legacy_positions: bool,
}

/// Request payload for `POST /api/v1/vault/inspect`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VaultInspectRequest {
    pub vault_address: String,
}

/// Response payload for `POST /api/v1/vault/inspect`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultInspectResponse {
    pub status: String,
    pub execution_mode: String,
    pub is_testnet: bool,
    pub found: bool,
    pub vault: Option<VaultPositionInfo>,
    pub inspected_at_ms: i64,
}

/// Response payload for `POST /api/v1/vault/sync`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultSyncResponse {
    pub status: String,
    pub execution_mode: String,
    pub synced: bool,
    pub vault_info: VaultInfoPayload,
    pub synced_at_ms: i64,
}

/// Converts a JSON `Value` into a clean configuration string.
pub fn json_value_to_config_string(val: &Value) -> String {
    match val {
        Value::String(s) => s.trim().to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// Validates a configuration update before persisting to MariaDB `system_config`.
/// Delegates canonical rules to [`aegis_core::validate_core_config_key_value`] (including W2
/// scale-in spacing & reduce breakeven hysteresis keys: `scale_in_min_atr_mult`,
/// `scale_in_min_spacing_bps`, `scale_in_reduce_cooldown_sec`, `reduce_min_net_edge_bps`)
/// and enforces SSRF checks on `discord_webhook_url`.
pub fn validate_config_key_value(key: &str, value_str: &str) -> Result<()> {
    validate_core_config_key_value(key, value_str)?;
    if key.trim().eq_ignore_ascii_case("discord_webhook_url") {
        let clean_val = value_str.trim();
        if !clean_val.is_empty() {
            let _ = aegis_alerts::validate_discord_webhook_url(clean_val)?;
        }
    }
    Ok(())
}

/// Builds `HealthPayload` by querying MariaDB 13.0 version, tables/views inventory, and active `system_config`.
/// Propagates MariaDB connectivity or schema errors rather than swallowing them.
pub fn build_health_payload(db: &DatabaseManager) -> Result<HealthPayload> {
    let mariadb_version = db.server_version()?;
    let (tables, views) = db.list_tables_and_views()?;
    let cfg = db.load_config()?;
    let tier = cfg.risk_tier();
    let mult = cfg.target_leverage_multiplier();
    let run_mode = cfg.trading_run_mode();
    let prio_ms = cfg.get_i64("priority_monitor_interval_ms", 1000);
    let scan_ms = cfg.get_i64("scanner_interval_ms", 3000);
    let loop_cadence = if run_mode.suspends_background_loops() {
        "STANDBY (Loops Paused)".to_string()
    } else {
        "1s Priority / 3s Scanner".to_string()
    };

    let (
        enable_hip3_xyz_tradfi,
        hip3_tradfi_dex_name,
        tradfi_max_positions,
        tradfi_signal_mode,
        tradfi_min_open_interest_usdc,
    ) = resolve_s5_config_metadata(&cfg);

    Ok(HealthPayload {
        status: "ok".to_string(),
        platform_version: PLATFORM_VERSION.to_string(),
        mariadb_version,
        database_name: db.db_name().to_string(),
        tables_count: tables.len(),
        views_healthy_count: views.len(),
        views,
        risk_tier: tier.as_str().to_string(),
        target_leverage_multiplier: mult,
        risk_tier_badge: tier.display_badge(Some(mult)),
        execution_mode: cfg.execution_mode().as_str().to_string(),
        trading_run_mode: run_mode.as_str().to_string(),
        trading_run_mode_badge: run_mode.display_badge().to_string(),
        loop_cadence,
        priority_monitor_interval_ms: prio_ms,
        scanner_interval_ms: scan_ms,
        enable_hip3_xyz_tradfi,
        hip3_tradfi_dex_name,
        tradfi_max_positions,
        tradfi_signal_mode,
        tradfi_min_open_interest_usdc,
        timestamp_utc: now_iso8601_utc(),
        timestamp_ms: now_ms(),
    })
}

/// Builds the `vault_info` payload purely from cached `system_config` (`live_vault_info_json`)
/// without ever issuing network calls inside HTTP/SSE handlers.
/// Always returns zeros + `vaults: []` in PAPER mode or before initial vault sync.
/// Vault equity is strictly segregated from perp equity (`snapshot.total_equity_usdc` is untouched).
pub fn build_vault_info_payload(
    cfg: &ConfigMap,
    perp_equity_usdc: f64,
    now_ms_val: i64,
) -> VaultInfoPayload {
    build_vault_info_payload_from_config(cfg, perp_equity_usdc, now_ms_val)
}

fn collect_section<T: Default>(
    res: Result<T>,
    section: &str,
    degraded_sections: &mut Vec<String>,
    degraded_errors: &mut Vec<String>,
) -> T {
    match res {
        Ok(val) => val,
        Err(err) => {
            let cid = next_error_correlation_id();
            tracing::error!(
                correlation_id = %cid,
                section = section,
                error = %err,
                "Dashboard section query failed"
            );
            degraded_sections.push(section.to_string());
            degraded_errors.push(format!("Section '{section}' unavailable (ref: {cid})"));
            T::default()
        }
    }
}

/// Builds a sanitized HTTP `503 Service Unavailable` JSON body for `/api/v1/dashboard` and `/api/v1/state` (`R14-M22`, `R14-L16`).
pub fn build_degraded_dashboard_body(
    database_reachable: bool,
    degraded_sections: Vec<String>,
    degraded_errors: Vec<String>,
    correlation_id: String,
    snapshot_seq: u64,
    generated_at_ms: i64,
    server_boot_id: i64,
) -> Value {
    json!({
        "error": "Service Unavailable",
        "detail": if database_reachable {
            "Critical dashboard telemetry sections are unavailable. Reference server logs with correlation_id."
        } else {
            "MariaDB database unavailable. Reference server logs with correlation_id."
        },
        "correlation_id": correlation_id,
        "degraded": true,
        "database_reachable": database_reachable,
        "degraded_sections": degraded_sections,
        "degraded_errors": degraded_errors,
        "snapshot_seq": snapshot_seq,
        "generated_at_ms": generated_at_ms,
        "server_boot_id": server_boot_id,
    })
}

/// Builds a sanitized SSE `DegradedDashboardEvent` JSON string omitting `v_assets_held`/`v_assets_ordered`/`snapshot`.
pub fn build_degraded_sse_event_json(
    database_reachable: bool,
    degraded_sections: Vec<String>,
    degraded_errors: Vec<String>,
    snapshot_seq: u64,
    generated_at_ms: i64,
    boot_id: i64,
) -> String {
    let ev = DegradedDashboardEvent {
        snapshot_seq,
        generated_at_ms,
        server_boot_id: boot_id,
        timestamp_ms: generated_at_ms,
        degraded: true,
        database_reachable,
        degraded_sections,
        degraded_errors,
    };
    serde_json::to_string(&ev).unwrap_or_else(|_| {
        format!(
            r#"{{"snapshot_seq":{snapshot_seq},"generated_at_ms":{generated_at_ms},"server_boot_id":{boot_id},"timestamp_ms":{generated_at_ms},"degraded":true,"database_reachable":{database_reachable},"degraded_sections":["database"],"degraded_errors":["Telemetry temporarily unavailable"]}}"#
        )
    })
}

/// Returns `true` when any section in `degraded_sections` is a critical dashboard section.
pub fn has_critical_degradation(payload: &DashboardPayload) -> bool {
    !payload.database_reachable
        || payload
            .degraded_sections
            .iter()
            .any(|s| CRITICAL_DASHBOARD_SECTIONS.contains(&s.as_str()))
}

/// Builds the unified `DashboardPayload` over a single pooled read-only MariaDB connection
/// (`load_dashboard_read_bundle`), tracking section failures without swallowing DB outages (`R14-M22`, `R14-M28`).
pub fn build_dashboard_payload(db: &DatabaseManager) -> Result<DashboardPayload> {
    let snapshot_seq = next_snapshot_seq();
    let generated_at_ms = now_ms();
    let boot_id = server_boot_id();

    let bundle = db.load_dashboard_read_bundle()?;
    let mariadb_version = bundle.mariadb_version?;
    let cfg = bundle.config?;
    let latest_snapshot_opt = bundle.latest_snapshot?;

    let mut degraded_sections = Vec::new();
    let mut degraded_errors = Vec::new();

    let (_, views) = collect_section(
        bundle.tables_and_views,
        "tables_and_views",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let tier = cfg.risk_tier();
    let mult = cfg.target_leverage_multiplier();
    let ts = generated_at_ms;

    let v_assets_held = collect_section(
        bundle.assets_held,
        "v_assets_held",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let v_assets_ordered = collect_section(
        bundle.assets_ordered,
        "v_assets_ordered",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let recent_closed_positions = collect_section(
        bundle.recent_closed_positions,
        "recent_closed_positions",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let v_assets_in_cooldown = collect_section(
        bundle.assets_in_cooldown,
        "v_assets_in_cooldown",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let v_assets_sleeve_s1 = collect_section(
        bundle.sleeve_s1,
        "v_assets_sleeve_s1",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let v_assets_sleeve_s2 = collect_section(
        bundle.sleeve_s2,
        "v_assets_sleeve_s2",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let v_assets_sleeve_s3 = collect_section(
        bundle.sleeve_s3,
        "v_assets_sleeve_s3",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let v_assets_sleeve_s4 = collect_section(
        bundle.sleeve_s4,
        "v_assets_sleeve_s4",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let raw_sleeve_s5 = collect_section(
        bundle.sleeve_s5,
        "v_assets_sleeve_s5",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let v_priority_watchlist = collect_section(
        bundle.priority_watchlist,
        "v_priority_watchlist",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let exchange_assets = collect_section(
        bundle.exchange_assets,
        "exchange_assets",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let order_audit = collect_section(
        bundle.order_audit,
        "order_audit",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let telemetry_logs = collect_section(
        bundle.telemetry_logs,
        "telemetry_logs",
        &mut degraded_sections,
        &mut degraded_errors,
    );

    let is_live_or_testnet = cfg.execution_mode().is_live_or_testnet();

    let mut snapshot = match latest_snapshot_opt {
        Some(mut s) if s.id > 0 => {
            s.risk_tier = tier.as_str().to_string();
            s.leverage_multiplier = mult;
            s
        }
        _ => synthesize_fallback_snapshot(
            &cfg,
            &v_assets_held,
            &v_assets_ordered,
            &exchange_assets,
            ts,
        ),
    };
    snapshot.risk_tier = tier.as_str().to_string();
    snapshot.leverage_multiplier = mult;

    // Derive Sleeve 4 gross weight without double-counting into Sleeve 3:
    // 1) Active CARRY_PAIR signals in v_assets_sleeve_s4 (pre-leverage w_s4_carry_pairs * mult)
    // 2) Active OPEN/WORKING Sleeve 4 legs not currently emitting a fresh CARRY_PAIR signal
    //    (evaluate_carry_sleeve skips already-held legs).
    let mut s4_signal_assets: HashSet<i64> = HashSet::new();
    let mut s4_gross = 0.0_f64;
    for row in &v_assets_sleeve_s4 {
        if row.w_s4_carry_pairs.is_finite() && row.w_s4_carry_pairs.abs() > 1e-8 {
            s4_signal_assets.insert(row.asset_id);
            s4_gross += (row.w_s4_carry_pairs * mult).abs();
        }
    }
    let mut s4_held_assets: HashSet<i64> = HashSet::new();
    for h in &v_assets_held {
        if h.s4_weight_contrib.is_finite()
            && h.s4_weight_contrib.abs() > 1e-8
            && !s4_signal_assets.contains(&h.asset_id)
        {
            s4_held_assets.insert(h.asset_id);
            s4_gross += h.s4_weight_contrib.abs();
        }
    }
    for o in &v_assets_ordered {
        if o.s4_weight_contrib.is_finite()
            && o.s4_weight_contrib.abs() > 1e-8
            && !s4_signal_assets.contains(&o.asset_id)
            && !s4_held_assets.contains(&o.asset_id)
        {
            s4_gross += o.s4_weight_contrib.abs();
        }
    }
    let s4_gross_weight = round_dp(s4_gross, 4);
    snapshot.s4_gross_weight = s4_gross_weight;

    let mut snapshots_history = collect_section(
        bundle.snapshots_history,
        "snapshots_history",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    if snapshots_history.is_empty() {
        snapshots_history.push(snapshot.clone());
    } else if let Some(last) = snapshots_history.last_mut() {
        if last.id == snapshot.id {
            last.s4_gross_weight = s4_gross_weight;
        }
    }

    let current_upnl: f64 = v_assets_held.iter().map(|h| h.unrealized_pnl_usdc).sum();
    let open_fees_funding: f64 = v_assets_held
        .iter()
        .map(|h| h.funding_accrued_usdc - h.fees_paid_usdc)
        .sum();
    let pnl_summary = collect_section(
        db.compute_pnl_summary(current_upnl, open_fees_funding, snapshot.total_equity_usdc),
        "pnl_summary",
        &mut degraded_sections,
        &mut degraded_errors,
    );

    let raw_configs = collect_section(
        bundle.system_config_rows,
        "system_config",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let system_config: Vec<SystemConfigRow> = raw_configs
        .into_iter()
        .map(|mut r| {
            if is_sensitive_config_key(&r.config_key) || r.value_type.eq_ignore_ascii_case("secret")
            {
                if r.config_value.trim().is_empty() {
                    r.config_value = "[UNSET]".to_string();
                } else if r.config_key.trim().eq_ignore_ascii_case("telegram_chat_id") {
                    r.config_value = mask_identifier(&r.config_value);
                } else {
                    r.config_value = "[FERNET_ENCRYPTED_SECRET]".to_string();
                }
            } else if r.config_key.trim().eq_ignore_ascii_case("wallet_address")
                && !r.config_value.trim().is_empty()
            {
                r.config_value = mask_identifier(&r.config_value);
            }
            r
        })
        .collect();

    let cap_epoch_ms = if is_live_or_testnet {
        cfg.get_i64("risk_capital_cap_updated_at_ms", 0)
    } else {
        0
    };
    let max_open_positions = cfg.get_usize("max_open_positions", 6).max(1);
    let (active_cap_open_count, pre_cap_open_count) =
        partition_cap_epoch_holdings(&v_assets_held, cap_epoch_ms);
    let (
        crypto_open_count,
        tradfi_open_count,
        crypto_active_cap_open_count,
        tradfi_active_cap_open_count,
    ) = partition_crypto_tradfi_holdings(&v_assets_held, cap_epoch_ms);
    let crypto_max_positions = max_open_positions;
    let (
        enable_hip3_xyz_tradfi,
        hip3_tradfi_dex_name,
        tradfi_max_positions,
        tradfi_signal_mode,
        tradfi_min_open_interest_usdc,
    ) = resolve_s5_config_metadata(&cfg);
    let (crypto_asset_count, tradfi_asset_count) = partition_crypto_tradfi_assets(&exchange_assets);

    let perp_wallet_equity_usdc = if is_live_or_testnet {
        round_dp(
            cfg.synced_live_equity_usdc()
                .unwrap_or(snapshot.total_equity_usdc),
            2,
        )
    } else {
        round_dp(snapshot.total_equity_usdc, 2)
    };
    let vault_info = build_vault_info_payload(&cfg, perp_wallet_equity_usdc, ts);
    let equity_basis =
        compute_equity_basis_summary(&cfg, &snapshot, vault_info.total_vault_equity_usdc, ts);
    let synced_at_ms = equity_basis.synced_at_ms;

    // Evaluate true 24h uncapped drawdown (never truncated by cap_epoch_ms)
    let dd_window_start = ts - 86_400_000;
    let max_dd_frac = cfg
        .get_f64("max_daily_drawdown_pct", 0.15)
        .clamp(0.01, 0.95);
    let min_halt = cfg.get_f64("min_equity_halt_usdc", 50.0);
    let dd_basis = if is_live_or_testnet {
        "UNCAPPED_WALLET_EQUITY"
    } else {
        "PAPER_EQUITY"
    };
    let dd_peak_res = if is_live_or_testnet {
        db.get_peak_and_latest_uncapped_equity_since(dd_window_start)
    } else {
        db.get_peak_and_latest_equity_since(dd_window_start)
    };
    let dd_peak_latest = collect_section(
        dd_peak_res,
        "drawdown_breaker",
        &mut degraded_sections,
        &mut degraded_errors,
    );
    let core_drawdown_breaker = compute_drawdown_breaker_status(
        dd_peak_latest,
        max_dd_frac,
        min_halt,
        dd_basis,
        dd_window_start,
    );
    let uncapped_equity_usdc = if is_live_or_testnet {
        if let Some(live_eq) = cfg.synced_live_equity_usdc() {
            live_eq
        } else if snapshot.uncapped_equity_usdc.is_finite() && snapshot.uncapped_equity_usdc > 0.0 {
            snapshot.uncapped_equity_usdc
        } else if core_drawdown_breaker.latest_equity_usdc.is_finite()
            && core_drawdown_breaker.latest_equity_usdc > 0.0
        {
            core_drawdown_breaker.latest_equity_usdc
        } else {
            equity_basis.perp_wallet_equity_usdc.max(0.0)
        }
    } else if equity_basis.perp_wallet_equity_usdc.is_finite()
        && equity_basis.perp_wallet_equity_usdc > 0.0
    {
        equity_basis.perp_wallet_equity_usdc
    } else {
        core_drawdown_breaker.latest_equity_usdc.max(0.0)
    };
    let drawdown_breaker =
        build_graduated_drawdown_breaker_status(core_drawdown_breaker, &cfg, uncapped_equity_usdc);
    let (maintenance_margin_usdc, maintenance_margin_buffer_x) =
        compute_maintenance_margin_telemetry(&cfg, uncapped_equity_usdc);
    let beta_neutralization_mode = resolve_beta_neutralization_mode(&cfg);

    let attached_tpsl_order_count: usize = v_assets_held
        .iter()
        .map(|h| {
            let has_sl = h
                .protective_stop_oid
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            let has_tp = h
                .take_profit_oid
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            usize::from(has_sl) + usize::from(has_tp)
        })
        .sum();
    let fallback_open_orders = v_assets_ordered.len() + attached_tpsl_order_count;
    let exchange_open_orders_count = if is_live_or_testnet && synced_at_ms > 0 {
        cfg.get_usize("live_exchange_open_orders_count", fallback_open_orders)
    } else {
        fallback_open_orders
    };

    let run_mode = cfg.trading_run_mode();
    let run_mode_reason = cfg.get_str("trading_run_mode_reason", "");
    let run_mode_updated_at_ms = cfg.get_i64("trading_run_mode_updated_at_ms", 0);

    let mut priority_monitor_health: PriorityMonitorHealth = cfg
        .get("priority_monitor_health_json")
        .and_then(|raw| serde_json::from_str::<PriorityMonitorHealth>(raw.trim()).ok())
        .unwrap_or_default();
    let live_tick_ms = db.live_priority_tick_ms();
    if live_tick_ms > priority_monitor_health.last_tick_at_ms
        && (priority_monitor_health.status == "HEALTHY" || priority_monitor_health.status == "IDLE")
    {
        priority_monitor_health.last_tick_at_ms = live_tick_ms;
        if priority_monitor_health.status == "IDLE" {
            priority_monitor_health.status = "HEALTHY".to_string();
        }
    }
    let prio_interval_ms = cfg.get_i64("priority_monitor_interval_ms", 1000).max(250);
    let stale_threshold_ms =
        (prio_interval_ms * 15).max(aegis_execution::HEALTH_PERSIST_HEARTBEAT_MS * 3 + 15_000);
    if run_mode.suspends_background_loops()
        && v_assets_held.is_empty()
        && v_assets_ordered.is_empty()
    {
        priority_monitor_health.is_stale = false;
        priority_monitor_health.unmonitored_alert_active = false;
        priority_monitor_health.status = "STANDBY".to_string();
    } else if priority_monitor_health.last_tick_at_ms > 0
        && ts.saturating_sub(priority_monitor_health.last_tick_at_ms) > stale_threshold_ms
        && (!v_assets_held.is_empty() || !v_assets_ordered.is_empty())
    {
        priority_monitor_health.is_stale = true;
        if priority_monitor_health.status == "HEALTHY" || priority_monitor_health.status == "IDLE" {
            priority_monitor_health.status = "UNMONITORED".to_string();
        }
    }

    let immutable_config_keys = build_immutable_config_keys();
    let degraded = !degraded_sections.is_empty();
    let loop_cadence = if run_mode.suspends_background_loops() {
        "STANDBY (Loops Paused)".to_string()
    } else {
        "1s Priority / 3s Scanner".to_string()
    };

    let (v_assets_sleeve_s5, s5_count, s5_active_count) =
        enrich_sleeve_s5_rows(raw_sleeve_s5, &exchange_assets);
    let v_assets_held = enrich_held_rows(v_assets_held);
    let v_assets_ordered = enrich_ordered_rows(v_assets_ordered);
    let v_priority_watchlist = enrich_priority_watch_rows(v_priority_watchlist);
    let s5_gross_weight =
        compute_s5_gross_weight(&v_assets_sleeve_s5, &v_assets_held, &v_assets_ordered, mult);
    let total_gross_weight = compute_total_gross_weight(
        snapshot.s1_gross_weight,
        snapshot.s2_gross_weight,
        snapshot.s3_gross_weight,
        s4_gross_weight,
        s5_gross_weight,
    );

    Ok(DashboardPayload {
        platform_version: PLATFORM_VERSION.to_string(),
        mariadb_version,
        views_healthy_count: views.len(),
        execution_mode: cfg.execution_mode().as_str().to_string(),
        trading_run_mode: run_mode.as_str().to_string(),
        trading_run_mode_badge: run_mode.display_badge().to_string(),
        trading_run_mode_reason: run_mode_reason,
        trading_run_mode_updated_at_ms: run_mode_updated_at_ms,
        risk_tier: tier.as_str().to_string(),
        target_leverage_multiplier: mult,
        risk_tier_badge: tier.display_badge(Some(mult)),
        loop_cadence,
        risk_capital_cap_updated_at_ms: cap_epoch_ms,
        max_open_positions,
        active_cap_open_count,
        pre_cap_open_count,
        crypto_open_count,
        tradfi_open_count,
        crypto_max_positions,
        tradfi_max_positions,
        crypto_active_cap_open_count,
        tradfi_active_cap_open_count,
        enable_hip3_xyz_tradfi,
        hip3_tradfi_dex_name,
        tradfi_signal_mode,
        tradfi_min_open_interest_usdc,
        pnl_summary,
        vault_info,
        equity_basis,
        drawdown_breaker,
        maintenance_margin_usdc,
        maintenance_margin_buffer_x,
        beta_neutralization_mode,
        attached_tpsl_order_count,
        exchange_open_orders_count,
        snapshot,
        s4_gross_weight,
        s5_gross_weight,
        total_gross_weight,
        s5_count,
        s5_active_count,
        crypto_asset_count,
        tradfi_asset_count,
        snapshots_history,
        v_assets_held,
        v_assets_ordered,
        recent_closed_positions,
        v_assets_in_cooldown,
        v_assets_sleeve_s1,
        v_assets_sleeve_s2,
        v_assets_sleeve_s3,
        v_assets_sleeve_s4,
        v_assets_sleeve_s5,
        v_priority_watchlist,
        exchange_assets,
        order_audit,
        telemetry_logs,
        system_config,
        timestamp_ms: ts,
        snapshot_seq,
        generated_at_ms,
        server_boot_id: boot_id,
        degraded,
        database_reachable: true,
        degraded_sections,
        degraded_errors,
        immutable_config_keys,
        priority_monitor_health,
    })
}

/// Closes an `OPEN` holding or cancels a `WORKING` order in MariaDB (and on Hyperliquid L1 via `ExecutionEngine`) and optionally inserts an asset cooldown.
pub fn execute_close_position_or_order(
    db: &DatabaseManager,
    req: &ClosePositionRequest,
) -> Result<ClosePositionResponse> {
    let reason = req
        .reason
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("MANUAL_WEB_CLOSE");
    let cooldown_sec = req.cooldown_sec.unwrap_or(3600).max(0);
    let engine = aegis_execution::ExecutionEngine::new(db.clone());

    if req.close_all {
        let held = db.get_assets_held()?;
        let ordered = db.get_assets_ordered()?;
        let total_targets = held.len() + ordered.len();
        let mut total_rpnl = 0.0;
        let mut closed_count = 0usize;
        let mut last_err: Option<AegisError> = None;

        for o in &ordered {
            match engine.close_or_cancel_position(o.position_id, reason, Some(cooldown_sec)) {
                Ok(rep) => {
                    if matches!(rep.final_status.as_str(), "CLOSED" | "CANCELLED") {
                        total_rpnl += rep.realized_pnl_usdc;
                        closed_count += 1;
                    }
                }
                Err(e) => last_err = Some(e),
            }
        }
        for h in &held {
            match engine.close_or_cancel_position(h.position_id, reason, Some(cooldown_sec)) {
                Ok(rep) => {
                    if matches!(rep.final_status.as_str(), "CLOSED" | "CANCELLED") {
                        total_rpnl += rep.realized_pnl_usdc;
                        closed_count += 1;
                    }
                }
                Err(e) => last_err = Some(e),
            }
        }

        if total_targets > 0 && closed_count == 0 {
            if let Some(err) = last_err {
                return Err(err);
            }
        }

        return Ok(ClosePositionResponse {
            status: "ok".to_string(),
            position_id: 0,
            asset_id: 0,
            symbol: "ALL".to_string(),
            previous_status: "OPEN".to_string(),
            new_status: if closed_count > 0 || total_targets == 0 {
                "CLOSED".to_string()
            } else {
                "OPEN".to_string()
            },
            realized_pnl_usdc: round_dp(total_rpnl, 4),
            cooldown_applied_sec: cooldown_sec,
            closed_count,
            updated_at_ms: now_ms(),
        });
    }

    let report = if let Some(pid) = req.position_id {
        match engine.close_or_cancel_position(pid, reason, Some(cooldown_sec)) {
            Ok(r) => r,
            Err(e) => {
                if let Some(ref raw_sym) = req.symbol {
                    if !raw_sym.trim().is_empty() {
                        engine.close_or_cancel_by_symbol(raw_sym, reason, Some(cooldown_sec))?
                    } else {
                        return Err(e);
                    }
                } else {
                    return Err(e);
                }
            }
        }
    } else if let Some(ref raw_sym) = req.symbol {
        engine.close_or_cancel_by_symbol(raw_sym, reason, Some(cooldown_sec))?
    } else {
        return Err(AegisError::Validation(
            "Either position_id, symbol, or close_all=true is required to close a position"
                .to_string(),
        ));
    };

    Ok(ClosePositionResponse {
        status: "ok".to_string(),
        position_id: report.position_id,
        asset_id: report.asset_id,
        symbol: report.symbol,
        previous_status: report.previous_status,
        new_status: report.final_status,
        realized_pnl_usdc: report.realized_pnl_usdc,
        cooldown_applied_sec: report.cooldown_inserted_sec,
        closed_count: 1,
        updated_at_ms: now_ms(),
    })
}

/// Applies a dynamic `RiskTier` update (`Conservative 0.65x`, `Standard 1.00x`, `Aggressive 1.35x`, `Extreme 1.85x`, `Custom`)
/// to MariaDB `system_config` and latest `portfolio_snapshots`.
pub fn execute_risk_tier_switch(
    db: &DatabaseManager,
    req: &RiskTierUpdateRequest,
) -> Result<RiskTierUpdateResponse> {
    let raw = req.risk_tier.trim().to_ascii_lowercase();
    let valid = matches!(
        raw.as_str(),
        "conservative"
            | "0.65x"
            | "standard"
            | "1.00x"
            | "1.0x"
            | "aggressive"
            | "1.35x"
            | "extreme"
            | "1.85x"
            | "custom"
    );
    if !valid {
        return Err(AegisError::Validation(format!(
            "Invalid risk_tier '{}': expected conservative, standard, aggressive, extreme, or custom",
            req.risk_tier
        )));
    }
    let tier = RiskTier::parse(&raw);
    if tier == RiskTier::Custom {
        if let Some(m) = req.custom_leverage_multiplier {
            if !m.is_finite() || !(0.10..=3.00).contains(&m) {
                return Err(AegisError::Validation(format!(
                    "custom_leverage_multiplier must be between 0.10 and 3.00, got {m}"
                )));
            }
        }
    }
    let mult = tier.leverage_multiplier(req.custom_leverage_multiplier);
    let risk_pct = tier.default_risk_per_trade_equity_pct(Some(mult));
    let max_w = tier.default_max_single_asset_weight(Some(mult));

    db.set_config_value(
        "risk_tier",
        tier.as_str(),
        Some("Active portfolio risk tier updated via Web UI"),
    )?;
    db.set_config_value(
        "target_leverage_multiplier",
        &format!("{mult:.2}"),
        Some("Active target leverage multiplier L_tier"),
    )?;
    db.set_config_value(
        "risk_per_trade_equity_pct",
        &format!("{risk_pct:.4}"),
        Some("Per-trade equity risk budget synchronized with risk_tier"),
    )?;
    db.set_config_value(
        "max_single_asset_weight",
        &format!("{max_w:.4}"),
        Some("Single-asset weight cap synchronized with risk_tier"),
    )?;

    // Immediately enforce max_open_positions & target_leverage_multiplier cap upon switching risk tier
    let cfg = db.load_config_or_default();
    let engine = aegis_execution::ExecutionEngine::new(db.clone());
    let base_eq = engine.resolve_effective_base_equity_usdc(&cfg);
    let _ = engine.enforce_leverage_and_position_caps();
    let _ = engine.record_portfolio_snapshot(Some(base_eq), None);

    let badge = tier.display_badge(Some(mult));
    let _ = db.log_telemetry(
        "INFO",
        "aegis-web.risk_tier",
        &format!("Switched portfolio risk tier to {} ({:.2}x)", badge, mult),
        None,
    );

    Ok(RiskTierUpdateResponse {
        status: "ok".to_string(),
        risk_tier: tier.as_str().to_string(),
        target_leverage_multiplier: mult,
        display_badge: badge,
        updated_at_ms: now_ms(),
    })
}

/// Applies an operator `TradingRunMode` transition (`ACTIVE`, `DRAIN`, `PAUSED`, `HALTED`, `STANDBY`)
/// via `ExecutionEngine::set_trading_run_mode`.
pub fn execute_run_mode_switch(
    db: &DatabaseManager,
    req: &RunModeUpdateRequest,
) -> Result<RunModeUpdateResponse> {
    let target_mode = TradingRunMode::parse_strict(&req.run_mode)?;
    let engine = aegis_execution::ExecutionEngine::new(db.clone());
    let rep = engine.set_trading_run_mode(&aegis_execution::RunModeTransitionRequest {
        mode: target_mode,
        reason: req.reason.clone(),
        flatten_open_positions: req.flatten_open_positions,
        cooldown_seconds: req.cooldown_sec,
    })?;
    let eff_mode = TradingRunMode::parse_strict(&rep.effective_mode)?;
    Ok(RunModeUpdateResponse {
        status: "ok".to_string(),
        previous_mode: rep.previous_mode,
        trading_run_mode: rep.effective_mode,
        requested_mode: rep.requested_mode,
        display_badge: eff_mode.display_badge().to_string(),
        fallback_to_halted: rep.fallback_to_halted,
        working_orders_cancelled: rep.working_orders_cancelled,
        open_positions_closed: rep.open_positions_closed,
        remaining_open_positions: rep.remaining_open_positions,
        remaining_working_orders: rep.remaining_working_orders,
        realized_pnl_usdc: rep.realized_pnl_usdc,
        cooldown_applied_sec: rep.cooldown_applied_sec,
        reason: rep.reason,
        updated_at_ms: rep.updated_at_ms,
    })
}

/// Queries live Hyperliquid `/info {"type":"vaultDetails"}` for an arbitrary validated EVM vault
/// address without mutating `system_config` or cached `live_vault_info_json`.
pub fn execute_vault_inspect(
    db: &DatabaseManager,
    req: &VaultInspectRequest,
) -> Result<VaultInspectResponse> {
    let valid_addr = aegis_core::validate_evm_address(&req.vault_address)?;
    let cfg = db.load_config_or_default();
    let mode = cfg.execution_mode();
    if !mode.is_live_or_testnet() {
        return Err(AegisError::Validation(
            "Live vault inspection is unavailable in PAPER mode; switch execution_mode to TESTNET or LIVE"
                .to_string(),
        ));
    }

    let is_testnet = aegis_execution::is_testnet_configured(&cfg);
    let wallet = cfg.get_str("wallet_address", "");
    let http = aegis_execution::HyperliquidHttpClient::new(8);
    let details_opt = http.fetch_vault_details(&valid_addr, wallet.trim(), &cfg)?;
    let ts = now_ms();
    let (found, vault) = match details_opt {
        Some(details) => {
            let parsed =
                aegis_execution::parse_vault_position_info(&valid_addr, &details, None, ts);
            (true, Some(parsed))
        }
        None => (false, None),
    };

    Ok(VaultInspectResponse {
        status: "ok".to_string(),
        execution_mode: mode.as_str().to_string(),
        is_testnet,
        found,
        vault,
        inspected_at_ms: ts,
    })
}

/// Forces an immediate Hyperliquid vault sync (`min_interval_ms = 0`) in TESTNET/LIVE mode
/// strictly without holding `execution_lock()` over network HTTP IO (`R14-H2`).
pub fn execute_vault_sync(db: &DatabaseManager) -> Result<VaultSyncResponse> {
    let cfg = db.load_config_or_default();
    let mode = cfg.execution_mode();
    let ts = now_ms();
    if !mode.is_live_or_testnet() {
        let snap_eq = db
            .get_latest_portfolio_snapshot()
            .map(|s| s.total_equity_usdc)
            .unwrap_or(0.0);
        let vault_info = build_vault_info_payload(&cfg, snap_eq, ts);
        let synced_at_ms = vault_info.synced_at_ms;
        return Ok(VaultSyncResponse {
            status: "ok".to_string(),
            execution_mode: mode.as_str().to_string(),
            synced: false,
            vault_info,
            synced_at_ms,
        });
    }

    let synced_opt = {
        let fresh_cfg = db.load_config_or_default();
        if !fresh_cfg.execution_mode().is_live_or_testnet() {
            None
        } else {
            let reconciler = aegis_execution::CutoverReconciler::new(
                db.clone(),
                aegis_execution::HyperliquidHttpClient::new(8),
            );
            reconciler.sync_vault_info_with_interval(&fresh_cfg, ts, 0, None)
        }
    };

    let post_cfg = db.load_config_or_default();
    let post_mode = post_cfg.execution_mode();
    let perp_wallet_eq = if post_mode.is_live_or_testnet() {
        round_dp(
            post_cfg.synced_live_equity_usdc().unwrap_or_else(|| {
                db.get_latest_portfolio_snapshot()
                    .map(|s| s.total_equity_usdc)
                    .unwrap_or(0.0)
            }),
            2,
        )
    } else {
        round_dp(
            db.get_latest_portfolio_snapshot()
                .map(|s| s.total_equity_usdc)
                .unwrap_or(0.0),
            2,
        )
    };
    let vault_info = build_vault_info_payload(&post_cfg, perp_wallet_eq, ts);

    match synced_opt {
        Some(snapshot) => {
            let _ = db.log_telemetry(
                "INFO",
                "aegis-web.vault_sync",
                &format!(
                    "Manual vault sync completed: {} vault(s), total_vault_equity=${:.2}",
                    snapshot.vault_count, snapshot.total_vault_equity_usdc
                ),
                None,
            );
            Ok(VaultSyncResponse {
                status: "ok".to_string(),
                execution_mode: post_mode.as_str().to_string(),
                synced: true,
                vault_info,
                synced_at_ms: snapshot.synced_at_ms,
            })
        }
        None => {
            let synced_at_ms = vault_info.synced_at_ms;
            Ok(VaultSyncResponse {
                status: "ok".to_string(),
                execution_mode: post_mode.as_str().to_string(),
                synced: false,
                vault_info,
                synced_at_ms,
            })
        }
    }
}

/// Converts an `AegisError` into a sanitized HTTP JSON response with appropriate status code (`R14-L16`).
/// Logs full error diagnostics internally under a correlation ID and never leaks raw SQL/DSNs/paths.
pub fn map_aegis_error_response(err: AegisError) -> Response {
    match err {
        AegisError::Validation(ref msg) | AegisError::Config(ref msg) => {
            let body = ApiErrorBody {
                error: StatusCode::BAD_REQUEST
                    .canonical_reason()
                    .unwrap_or("Bad Request")
                    .to_string(),
                detail: sanitize_telemetry_message(msg),
                correlation_id: None,
            };
            (StatusCode::BAD_REQUEST, Json(body)).into_response()
        }
        AegisError::SecurityViolation(ref msg) => {
            let body = ApiErrorBody {
                error: StatusCode::FORBIDDEN
                    .canonical_reason()
                    .unwrap_or("Forbidden")
                    .to_string(),
                detail: sanitize_telemetry_message(msg),
                correlation_id: None,
            };
            (StatusCode::FORBIDDEN, Json(body)).into_response()
        }
        AegisError::Database(_) => {
            let cid = next_error_correlation_id();
            tracing::error!(correlation_id = %cid, error = %err, "Database API error");
            let body = ApiErrorBody {
                error: StatusCode::SERVICE_UNAVAILABLE
                    .canonical_reason()
                    .unwrap_or("Service Unavailable")
                    .to_string(),
                detail:
                    "Database operation unavailable. Reference server logs with correlation_id."
                        .to_string(),
                correlation_id: Some(cid),
            };
            (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
        }
        _ => {
            let cid = next_error_correlation_id();
            tracing::error!(correlation_id = %cid, error = %err, "Internal API error");
            let body = ApiErrorBody {
                error: StatusCode::INTERNAL_SERVER_ERROR
                    .canonical_reason()
                    .unwrap_or("Internal Server Error")
                    .to_string(),
                detail:
                    "Internal server error occurred. Reference server logs with correlation_id."
                        .to_string(),
                correlation_id: Some(cid),
            };
            (StatusCode::INTERNAL_SERVER_ERROR, Json(body)).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_w2_scale_in_and_reduce_hysteresis_config_keys() {
        assert!(validate_config_key_value("scale_in_min_atr_mult", "0.25").is_ok());
        assert!(validate_config_key_value("scale_in_min_atr_mult", "5.5").is_err());
        assert!(validate_config_key_value("scale_in_min_spacing_bps", "15.0").is_ok());
        assert!(validate_config_key_value("scale_in_min_spacing_bps", "-5.0").is_err());
        assert!(validate_config_key_value("scale_in_reduce_cooldown_sec", "900").is_ok());
        assert!(validate_config_key_value("scale_in_reduce_cooldown_sec", "90000").is_err());
        assert!(validate_config_key_value("reduce_min_net_edge_bps", "8.0").is_ok());
        assert!(validate_config_key_value("reduce_min_net_edge_bps", "600.0").is_err());
    }

    #[test]
    fn test_validate_all_38_v22_config_keys() {
        let mut tested: HashSet<&'static str> = HashSet::new();

        // Updated v2.2 carry keys
        assert!(validate_config_key_value("carry_min_spread_bps", "0.75").is_ok());
        assert!(validate_config_key_value("carry_min_spread_bps", "0.1").is_ok());
        assert!(validate_config_key_value("carry_min_spread_bps", "200.0").is_ok());
        assert!(validate_config_key_value("carry_min_spread_bps", "0.09").is_err());
        assert!(validate_config_key_value("carry_max_pairs", "3").is_ok());
        assert!(validate_config_key_value("carry_max_pairs", "0").is_err());

        // 26 numeric v2.2 keys
        for (key, default_val, bad_low, bad_high) in [
            ("carry_min_hold_edge_mult", "2.0", "0.49", "10.01"),
            ("carry_spread_compress_exit_ratio", "0.50", "0.09", "0.96"),
            ("carry_flip_exit_hours", "2.0", "0.49", "24.01"),
            ("carry_sl_pct", "0.018", "0.0049", "0.101"),
            ("carry_unhedged_max_hold_hours", "2.0", "-0.1", "72.1"),
            ("expected_directional_hold_hours", "4.0", "0.9", "168.1"),
            ("funding_exit_defer_window_sec", "900", "-1", "3601"),
            ("s1_momentum_weight", "0.55", "-0.01", "1.01"),
            ("s1_carry_weight", "0.45", "-0.01", "1.01"),
            ("max_portfolio_sigma_pct", "0.55", "0.049", "2.001"),
            ("partial_tp_1r_trigger_r", "1.0", "0.49", "3.01"),
            ("partial_tp_1r_fraction", "0.45", "0.09", "0.76"),
            ("dynamic_sleeve_lookback_days", "90", "13", "366"),
            ("dynamic_sleeve_shrinkage", "0.50", "-0.01", "1.01"),
            ("drawdown_tier1_pct", "0.05", "0.009", "0.501"),
            ("drawdown_tier2_pct", "0.10", "0.019", "0.751"),
            ("drawdown_high_watermark_usdc", "0.0", "-1.0", "1.1e12"),
            (
                "live_exchange_maintenance_margin_usdc",
                "0.0",
                "-1.0",
                "1.1e12",
            ),
            ("min_maintenance_margin_buffer_mult", "3.0", "1.49", "10.01"),
            ("twap_min_notional_usdc", "50000.0", "99.9", "1.1e9"),
            ("twap_min_depth_fraction", "0.05", "0.0049", "1.01"),
            ("twap_duration_minutes", "15", "4", "10081"),
            ("walk_cost_impact_coeff_bps", "8.0", "-0.1", "100.1"),
            ("backtest_half_spread_bps", "1.5", "-0.1", "50.1"),
            ("backtest_impact_coeff_bps", "8.0", "-0.1", "100.1"),
            ("backtest_simulated_latency_ms", "200", "-1", "5001"),
        ] {
            tested.insert(key);
            assert!(
                validate_config_key_value(key, default_val).is_ok(),
                "{key}={default_val} must be accepted"
            );
            assert!(
                validate_config_key_value(key, bad_low).is_err(),
                "{key}={bad_low} must be rejected"
            );
            assert!(
                validate_config_key_value(key, bad_high).is_err(),
                "{key}={bad_high} must be rejected"
            );
        }

        // 11 boolean v2.2 keys
        for bool_key in [
            "enable_funding_hold_cost_gate",
            "funding_exit_timing_enabled",
            "s1_residual_momentum_enabled",
            "s2_continuous_scoring_enabled",
            "enable_funding_forecast_model",
            "partial_tp_1r_enabled",
            "enable_dynamic_sleeve_allocation",
            "enable_twap_execution",
            "twap_randomize",
            "enable_scale_order_entries",
            "backtest_enable_queue_partial_fills",
        ] {
            tested.insert(bool_key);
            assert!(
                validate_config_key_value(bool_key, "true").is_ok(),
                "{bool_key}=true must be accepted"
            );
            assert!(
                validate_config_key_value(bool_key, "false").is_ok(),
                "{bool_key}=false must be accepted"
            );
            assert!(
                validate_config_key_value(bool_key, "maybe").is_err(),
                "{bool_key}=maybe must be rejected"
            );
        }

        // 1 enum v2.2 key: beta_neutralization_mode
        tested.insert("beta_neutralization_mode");
        for mode in [
            "subspace_projection",
            "btc_hedge_leg",
            "beta_tilt",
            "BTC_HEDGE_LEG",
        ] {
            assert!(
                validate_config_key_value("beta_neutralization_mode", mode).is_ok(),
                "beta_neutralization_mode={mode} must be accepted"
            );
        }
        assert!(validate_config_key_value("beta_neutralization_mode", "invalid_mode").is_err());

        assert_eq!(tested.len(), 38, "Expected all 38 new v2.2 config keys");
    }

    #[test]
    fn test_graduated_drawdown_breaker_status_all_tiers_and_serde_backward_compat() {
        let mut cfg = ConfigMap::from_defaults();
        cfg.insert("drawdown_tier1_pct".to_string(), "0.05".to_string());
        cfg.insert("drawdown_tier2_pct".to_string(), "0.10".to_string());
        cfg.insert("max_daily_drawdown_pct".to_string(), "0.15".to_string());
        cfg.insert(
            "drawdown_high_watermark_usdc".to_string(),
            "1000.0".to_string(),
        );

        let make_core = |peak: f64, latest: f64| {
            compute_drawdown_breaker_status(
                Some((peak, latest)),
                0.15,
                50.0,
                "UNCAPPED_WALLET_EQUITY",
                1_700_000_000_000,
            )
        };

        // NORMAL (< 5% drawdown)
        let normal = build_graduated_drawdown_breaker_status(make_core(1000.0, 970.0), &cfg, 970.0);
        assert_eq!(normal.drawdown_tier, "NORMAL");
        assert!((normal.gross_multiplier - 1.0).abs() < 1e-12);
        assert!((normal.high_watermark_usdc - 1000.0).abs() < 1e-12);
        assert!(!normal.tripped);

        // TIER1_HALF_GROSS (-6% drawdown)
        let t1 = build_graduated_drawdown_breaker_status(make_core(1000.0, 940.0), &cfg, 940.0);
        assert_eq!(t1.drawdown_tier, "TIER1_HALF_GROSS");
        assert!((t1.gross_multiplier - 0.50).abs() < 1e-12);
        assert!((t1.high_watermark_usdc - 1000.0).abs() < 1e-12);

        // TIER2_QUARTER_GROSS_FREEZE_WEAKEST (-12% drawdown)
        let t2 = build_graduated_drawdown_breaker_status(make_core(1000.0, 880.0), &cfg, 880.0);
        assert_eq!(t2.drawdown_tier, "TIER2_QUARTER_GROSS_FREEZE_WEAKEST");
        assert!((t2.gross_multiplier - 0.25).abs() < 1e-12);
        assert!((t2.high_watermark_usdc - 1000.0).abs() < 1e-12);

        // TIER3_HALTED (-18% drawdown)
        let t3 = build_graduated_drawdown_breaker_status(make_core(1000.0, 820.0), &cfg, 820.0);
        assert_eq!(t3.drawdown_tier, "TIER3_HALTED");
        assert!((t3.gross_multiplier - 0.0).abs() < 1e-12);
        assert!((t3.high_watermark_usdc - 1000.0).abs() < 1e-12);
        assert!(t3.tripped);

        // Watermark advances when uncapped equity exceeds persisted watermark -> resets to NORMAL
        let new_high =
            build_graduated_drawdown_breaker_status(make_core(1000.0, 1125.5), &cfg, 1125.5);
        assert_eq!(new_high.drawdown_tier, "NORMAL");
        assert!((new_high.gross_multiplier - 1.0).abs() < 1e-12);
        assert!((new_high.high_watermark_usdc - 1125.5).abs() < 1e-12);

        // Fallback to 24h peak when persisted watermark is 0.0
        cfg.insert(
            "drawdown_high_watermark_usdc".to_string(),
            "0.0".to_string(),
        );
        let from_peak =
            build_graduated_drawdown_breaker_status(make_core(1000.0, 676.0), &cfg, 676.0);
        assert_eq!(from_peak.drawdown_tier, "TIER3_HALTED");
        assert!((from_peak.gross_multiplier - 0.0).abs() < 1e-12);
        assert!((from_peak.high_watermark_usdc - 1000.0).abs() < 1e-12);

        // JSON serialization keeps legacy flat shape + adds v2.2 fields
        let serialized = serde_json::to_value(&t2).unwrap();
        assert_eq!(serialized["basis"], "UNCAPPED_WALLET_EQUITY");
        assert_eq!(
            serialized["drawdown_tier"],
            "TIER2_QUARTER_GROSS_FREEZE_WEAKEST"
        );
        assert!((serialized["gross_multiplier"].as_f64().unwrap() - 0.25).abs() < 1e-12);
        assert!((serialized["high_watermark_usdc"].as_f64().unwrap() - 1000.0).abs() < 1e-12);

        // Backward-compatible deserialization from legacy pre-v2.2 JSON (missing 3 new fields)
        let legacy_json = json!({
            "tripped": false,
            "drawdown_pct": 2.5,
            "max_daily_drawdown_pct": 15.0,
            "peak_24h_equity_usdc": 1000.0,
            "latest_equity_usdc": 975.0,
            "window_start_ms": 1700000000000_i64,
            "basis": "UNCAPPED_WALLET_EQUITY",
            "ruin_halt_tripped": false,
            "min_equity_halt_usdc": 50.0
        });
        let parsed: DrawdownBreakerStatus = serde_json::from_value(legacy_json).unwrap();
        assert_eq!(parsed.drawdown_tier, "NORMAL");
        assert!((parsed.gross_multiplier - 1.0).abs() < 1e-12);
        assert!((parsed.high_watermark_usdc - 0.0).abs() < 1e-12);
        assert!((parsed.drawdown_pct - 2.5).abs() < 1e-12);
    }

    #[test]
    fn test_maintenance_margin_beta_mode_and_dashboard_serde_compat() {
        let mut cfg = ConfigMap::from_defaults();

        // Default zero maintenance margin -> (0.0, 0.0) without division by zero
        assert_eq!(
            compute_maintenance_margin_telemetry(&cfg, 1000.0),
            (0.0, 0.0)
        );

        // Positive maintenance margin -> uncapped_equity / maintenance_margin_usdc
        cfg.insert(
            "live_exchange_maintenance_margin_usdc".to_string(),
            "250.0".to_string(),
        );
        let (mm, buf) = compute_maintenance_margin_telemetry(&cfg, 1000.0);
        assert!((mm - 250.0).abs() < 1e-9);
        assert!((buf - 4.0).abs() < 1e-9);

        // Non-positive equity yields 0.0 buffer
        let (mm_zero_eq, buf_zero_eq) = compute_maintenance_margin_telemetry(&cfg, 0.0);
        assert!((mm_zero_eq - 250.0).abs() < 1e-9);
        assert_eq!(buf_zero_eq, 0.0);

        // Beta neutralization mode resolution
        assert_eq!(
            resolve_beta_neutralization_mode(&cfg),
            "subspace_projection"
        );
        cfg.insert(
            "beta_neutralization_mode".to_string(),
            "BTC_HEDGE_LEG".to_string(),
        );
        assert_eq!(resolve_beta_neutralization_mode(&cfg), "btc_hedge_leg");
        cfg.insert(
            "beta_neutralization_mode".to_string(),
            "beta_tilt".to_string(),
        );
        assert_eq!(resolve_beta_neutralization_mode(&cfg), "beta_tilt");
        cfg.insert(
            "beta_neutralization_mode".to_string(),
            "unexpected".to_string(),
        );
        assert_eq!(
            resolve_beta_neutralization_mode(&cfg),
            "subspace_projection"
        );

        // Read-only UI telemetry keys included alongside IMMUTABLE_SECURITY_CONFIG_KEYS
        let immut = build_immutable_config_keys();
        assert!(immut.iter().any(|k| k == "live_exchange_margin_used_usdc"));
        assert!(immut
            .iter()
            .any(|k| k == "live_exchange_maintenance_margin_usdc"));
        assert!(immut.iter().any(|k| k == "drawdown_high_watermark_usdc"));

        // DashboardPayload backward-compatible deserialization when new v2.2 fields are absent
        let legacy_dash = json!({
            "platform_version": "2.1.0",
            "mariadb_version": "13.0",
            "views_healthy_count": 7,
            "execution_mode": "PAPER",
            "risk_tier": "extreme",
            "target_leverage_multiplier": 1.85,
            "risk_tier_badge": "EXTREME (1.85x)",
            "loop_cadence": "1s Priority / 3s Scanner",
            "risk_capital_cap_updated_at_ms": 0,
            "max_open_positions": 6,
            "active_cap_open_count": 0,
            "pre_cap_open_count": 0,
            "pnl_summary": PnlSummary::default(),
            "vault_info": VaultInfoPayload::default(),
            "snapshot": synthesize_fallback_snapshot(&cfg, &[], &[], &[], 1_700_000_000_000),
            "snapshots_history": [],
            "v_assets_held": [],
            "v_assets_ordered": [],
            "recent_closed_positions": [],
            "v_assets_in_cooldown": [],
            "v_assets_sleeve_s1": [],
            "v_assets_sleeve_s2": [],
            "v_assets_sleeve_s3": [],
            "v_priority_watchlist": [],
            "exchange_assets": [],
            "order_audit": [],
            "telemetry_logs": [],
            "system_config": [],
            "timestamp_ms": 1700000000000_i64
        });
        let parsed: DashboardPayload = serde_json::from_value(legacy_dash).unwrap();
        assert_eq!(parsed.views_healthy_count, 7);
        assert_eq!(parsed.maintenance_margin_usdc, 0.0);
        assert_eq!(parsed.maintenance_margin_buffer_x, 0.0);
        assert_eq!(parsed.beta_neutralization_mode, "subspace_projection");
        assert_eq!(parsed.drawdown_breaker.drawdown_tier, "NORMAL");
        assert!((parsed.drawdown_breaker.gross_multiplier - 1.0).abs() < 1e-12);
        assert_eq!(parsed.drawdown_breaker.high_watermark_usdc, 0.0);
    }

    #[test]
    fn test_validate_v221_fee_tier_and_rebate_config_keys() {
        for tier in [
            "wood", "bronze", "silver", "gold", "platinum", "diamond", "custom", "DIAMOND",
        ] {
            assert!(validate_config_key_value("fee_tier", tier).is_ok());
        }
        assert!(validate_config_key_value("fee_tier", "invalid_tier").is_err());

        assert!(validate_config_key_value("maker_fee_bps", "0.0").is_ok());
        assert!(validate_config_key_value("taker_fee_bps", "2.8").is_ok());
        assert!(validate_config_key_value("maker_fee_bps", "-0.1").is_err());

        assert!(validate_config_key_value("maker_rebate_bps", "0.0").is_ok());
        assert!(validate_config_key_value("maker_rebate_bps", "0.3").is_ok());
        assert!(validate_config_key_value("maker_rebate_bps", "1.0").is_ok());
        assert!(validate_config_key_value("maker_rebate_bps", "-0.01").is_err());
        assert!(validate_config_key_value("maker_rebate_bps", "1.01").is_err());

        assert!(validate_config_key_value("backtest_maker_volume_share_pct", "0.0").is_ok());
        assert!(validate_config_key_value("backtest_maker_volume_share_pct", "3.0").is_ok());
        assert!(validate_config_key_value("backtest_maker_volume_share_pct", "100.0").is_ok());
        assert!(validate_config_key_value("backtest_maker_volume_share_pct", "-0.1").is_err());
        assert!(validate_config_key_value("backtest_maker_volume_share_pct", "100.1").is_err());
    }

    #[test]
    fn test_validate_s4_carry_pair_and_emergency_stop_config_keys() {
        assert!(validate_config_key_value("carry_pair_sl_pct", "0.030").is_ok());
        assert!(validate_config_key_value("carry_pair_sl_pct", "0.0").is_ok());
        assert!(validate_config_key_value("carry_pair_sl_pct", "0.15").is_ok());
        assert!(validate_config_key_value("carry_pair_sl_pct", "-0.001").is_err());
        assert!(validate_config_key_value("carry_pair_sl_pct", "0.151").is_err());

        assert!(validate_config_key_value("carry_leg_emergency_sl_pct", "0.060").is_ok());
        assert!(validate_config_key_value("carry_leg_emergency_sl_pct", "0.02").is_ok());
        assert!(validate_config_key_value("carry_leg_emergency_sl_pct", "0.25").is_ok());
        assert!(validate_config_key_value("carry_leg_emergency_sl_pct", "0.019").is_err());
        assert!(validate_config_key_value("carry_leg_emergency_sl_pct", "0.251").is_err());
    }

    fn make_test_exchange_asset(
        id: i64,
        symbol: &str,
        coin: &str,
        core: bool,
        event: bool,
    ) -> ExchangeAsset {
        ExchangeAsset {
            id,
            symbol: symbol.to_string(),
            coin: coin.to_string(),
            asset_index: id as u32,
            sz_decimals: 2,
            tick_size: 0.01,
            lot_step_size: 0.01,
            max_leverage: 20.0,
            mark_price: 100.0,
            mid_price: 100.0,
            oracle_price: 100.0,
            funding_rate_hourly: 0.0001,
            day_volume_usdc: 10_000_000.0,
            open_interest_usdc: 20_000_000.0,
            prev_day_price: 99.0,
            is_core_eligible: core,
            is_event_eligible: event,
            is_priority_watched: false,
            created_at_ms: 1_000,
            updated_at_ms: 2_000,
        }
    }

    fn make_test_held(
        pid: i64,
        aid: i64,
        coin: &str,
        side: &str,
        portfolio_weight: f64,
        s3_w: f64,
        opened_at_ms: i64,
    ) -> HeldAssetView {
        HeldAssetView {
            position_id: pid,
            asset_id: aid,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            client_order_id: format!("oid-{pid}"),
            side: side.to_string(),
            quantity: 1.0,
            committed_notional_usdc: 1000.0,
            portfolio_weight,
            entry_price: 100.0,
            mark_price: 101.0,
            protective_stop_px: 95.0,
            entry_r0: 5.0,
            protective_stop_oid: None,
            stop_distance_pct: Some(5.0),
            take_profit_px: 110.0,
            take_profit_oid: None,
            tp_distance_pct: Some(9.0),
            highest_price_seen: 101.0,
            lowest_price_seen: 99.0,
            unrealized_pnl_usdc: 10.0,
            unrealized_pnl_pct: 1.0,
            realized_pnl_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            fees_paid_usdc: 0.0,
            s1_weight_contrib: 0.0,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: s3_w,
            s4_weight_contrib: 0.0,
            latest_target_weight: portfolio_weight,
            latest_delta_weight: 0.0,
            created_at_ms: opened_at_ms,
            opened_at_ms: Some(opened_at_ms),
            updated_at_ms: opened_at_ms,
        }
    }

    fn make_test_ordered(
        pid: i64,
        aid: i64,
        symbol: &str,
        coin: &str,
        s3_w: f64,
    ) -> OrderedAssetView {
        OrderedAssetView {
            position_id: pid,
            asset_id: aid,
            symbol: symbol.to_string(),
            coin: coin.to_string(),
            client_order_id: format!("ord-{pid}"),
            exchange_order_id: None,
            side: "LONG".to_string(),
            fsm_state: "WORKING_ALO".to_string(),
            requested_quantity: 1.0,
            filled_quantity: 0.0,
            reserved_margin_usdc: 500.0,
            limit_price: 99.5,
            mid_price: 100.0,
            mark_price: 100.0,
            distance_from_mid_bps: 50.0,
            protective_stop_px: 95.0,
            take_profit_px: 110.0,
            chase_count: 0,
            s1_weight_contrib: 0.0,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: s3_w,
            s4_weight_contrib: 0.0,
            created_at_ms: 5_000,
            updated_at_ms: 5_000,
        }
    }

    #[test]
    fn test_s5_config_metadata_resolution() {
        let mut cfg = ConfigMap::from_defaults();
        let (enabled, dex, max_pos, mode, min_oi) = resolve_s5_config_metadata(&cfg);
        assert!(!enabled);
        assert_eq!(dex, "xyz");
        assert_eq!(max_pos, 4);
        assert_eq!(mode, "trend_carry");
        assert!((min_oi - 15_000_000.0).abs() < 1e-6);

        cfg.insert("enable_hip3_xyz_tradfi".to_string(), "true".to_string());
        cfg.insert("hip3_tradfi_dex_name".to_string(), "XYZ".to_string());
        cfg.insert("tradfi_max_positions".to_string(), "3".to_string());
        cfg.insert(
            "tradfi_signal_mode".to_string(),
            "PULLBACK_CARRY".to_string(),
        );
        cfg.insert(
            "tradfi_min_open_interest_usdc".to_string(),
            "20000000.0".to_string(),
        );
        let (enabled, dex, max_pos, mode, min_oi) = resolve_s5_config_metadata(&cfg);
        assert!(enabled);
        assert_eq!(dex, "xyz");
        assert_eq!(max_pos, 3);
        assert_eq!(mode, "pullback_carry");
        assert!((min_oi - 20_000_000.0).abs() < 1e-6);

        // Invalid values fall back safely
        cfg.insert("hip3_tradfi_dex_name".to_string(), "bad-dex!".to_string());
        cfg.insert("tradfi_max_positions".to_string(), "0".to_string());
        cfg.insert("tradfi_signal_mode".to_string(), "unknown".to_string());
        cfg.insert(
            "tradfi_min_open_interest_usdc".to_string(),
            "nan".to_string(),
        );
        let (_, dex, max_pos, mode, min_oi) = resolve_s5_config_metadata(&cfg);
        assert_eq!(dex, "xyz");
        assert_eq!(max_pos, 1);
        assert_eq!(mode, "trend_carry");
        assert!((min_oi - 15_000_000.0).abs() < 1e-6);
    }

    #[test]
    fn test_s5_enrichment_gross_weight_and_anti_double_count() {
        let exchange_assets = vec![
            make_test_exchange_asset(1, "BTC-USDC", "BTC", true, true),
            make_test_exchange_asset(401, "xyz:XYZ100-USDC", "xyz:XYZ100", true, false),
            make_test_exchange_asset(402, "xyz:SP500-USDC", "xyz:SP500", false, true),
            make_test_exchange_asset(403, "xyz:META-USDC", "xyz:META", true, false),
            make_test_exchange_asset(404, "xyz:NVDA-USDC", "xyz:NVDA", false, false),
        ];

        let (crypto_assets, tradfi_assets) = partition_crypto_tradfi_assets(&exchange_assets);
        assert_eq!(crypto_assets, 1);
        assert_eq!(tradfi_assets, 4);

        let s5_views = vec![
            // Active LONG S5 signal (scaled by mult = 1.5 -> 0.09)
            SleeveS5AssetView {
                asset_id: 401,
                symbol: "xyz:XYZ100-USDC".to_string(),
                coin: "xyz:XYZ100".to_string(),
                mark_price: 21_450.0,
                day_volume_usdc: 12_000_000.0,
                open_interest_usdc: 28_000_000.0,
                max_leverage: 20.0,
                funding_rate_hourly: 0.00001,
                funding_apr_pct: 8.76,
                annualized_vol: 0.24,
                market_beta: 0.32,
                w_s5_tradfi: 0.06,
                event_trigger: Some("TRADFI_REV_CARRY".to_string()),
                target_weight: 0.09,
                current_weight: 0.0,
                updated_at_ms: 10_000,
            },
            // Held SP500 with zero fresh signal -> direction falls back to current_weight (-0.07 -> SHORT)
            SleeveS5AssetView {
                asset_id: 402,
                symbol: "xyz:SP500-USDC".to_string(),
                coin: "xyz:SP500".to_string(),
                mark_price: 6_000.0,
                day_volume_usdc: 9_000_000.0,
                open_interest_usdc: 18_000_000.0,
                max_leverage: 20.0,
                funding_rate_hourly: -0.00002,
                funding_apr_pct: -17.52,
                annualized_vol: 0.18,
                market_beta: 0.25,
                w_s5_tradfi: 0.0,
                event_trigger: None,
                target_weight: -0.07,
                current_weight: -0.07,
                updated_at_ms: 10_000,
            },
            // Eligible inactive candidate
            SleeveS5AssetView {
                asset_id: 404,
                symbol: "xyz:NVDA-USDC".to_string(),
                coin: "xyz:NVDA".to_string(),
                mark_price: 140.0,
                day_volume_usdc: 15_000_000.0,
                open_interest_usdc: 22_000_000.0,
                max_leverage: 10.0,
                funding_rate_hourly: 0.0,
                funding_apr_pct: 0.0,
                annualized_vol: 0.45,
                market_beta: 0.55,
                w_s5_tradfi: 0.0,
                event_trigger: None,
                target_weight: 0.0,
                current_weight: 0.0,
                updated_at_ms: 10_000,
            },
        ];

        let (s5_rows, s5_count, s5_active_count) =
            enrich_sleeve_s5_rows(s5_views, &exchange_assets);
        assert_eq!(s5_count, 3);
        assert_eq!(s5_active_count, 2);
        assert!(s5_rows[0].is_core_eligible);
        assert!(!s5_rows[0].is_event_eligible);
        assert!(s5_rows[0].is_tradfi);
        assert_eq!(s5_rows[0].direction.as_deref(), Some("LONG"));
        assert!(!s5_rows[1].is_core_eligible);
        assert!(s5_rows[1].is_event_eligible);
        assert_eq!(s5_rows[1].direction.as_deref(), Some("SHORT"));
        assert_eq!(s5_rows[2].direction, None);

        let held_raw = vec![
            // Crypto S3 position must stay in S3
            make_test_held(1, 1, "BTC", "LONG", 0.15, 0.15, 2_000),
            // TradFi held position with legacy s3_weight_contrib -> moved to s5_weight_contrib (0.07)
            make_test_held(2, 402, "xyz:SP500", "SHORT", -0.07, -0.07, 2_000),
            // TradFi held position with zero sleeve contribs -> derived from portfolio_weight (0.05)
            make_test_held(3, 403, "xyz:META", "LONG", 0.05, 0.0, 2_000),
        ];
        let held_rows = enrich_held_rows(held_raw);
        assert!(!held_rows[0].is_tradfi);
        assert!((held_rows[0].view.s3_weight_contrib - 0.15).abs() < 1e-9);
        assert_eq!(held_rows[0].s5_weight_contrib, 0.0);

        assert!(held_rows[1].is_tradfi);
        assert_eq!(held_rows[1].view.s3_weight_contrib, 0.0);
        assert!((held_rows[1].s5_weight_contrib - (-0.07)).abs() < 1e-9);

        assert!(held_rows[2].is_tradfi);
        assert!((held_rows[2].s5_weight_contrib - 0.05).abs() < 1e-9);

        let ordered_raw = vec![
            // Overlaps active signal asset 401 -> must NOT double-count in s5_gross_weight
            make_test_ordered(10, 401, "xyz:XYZ100-USDC", "xyz:XYZ100", 0.09),
            // Overlaps held asset 403 -> must NOT double-count in s5_gross_weight
            make_test_ordered(11, 403, "xyz:META-USDC", "xyz:META", 0.05),
            // Crypto order -> ignored for s5_gross_weight
            make_test_ordered(12, 1, "BTC-USDC", "BTC", 0.10),
        ];
        let ordered_rows = enrich_ordered_rows(ordered_raw);
        assert!(ordered_rows[0].is_tradfi);
        assert_eq!(ordered_rows[0].view.s3_weight_contrib, 0.0);
        assert!((ordered_rows[0].s5_weight_contrib - 0.09).abs() < 1e-9);
        assert!(!ordered_rows[2].is_tradfi);
        assert_eq!(ordered_rows[2].s5_weight_contrib, 0.0);

        // Expected s5_gross_weight = |0.06 * 1.5| (XYZ100 sig) + |-0.07| (SP500 held) + |0.05| (META held) = 0.21
        let s5_gross = compute_s5_gross_weight(&s5_rows, &held_rows, &ordered_rows, 1.5);
        assert!((s5_gross - 0.21).abs() < 1e-6, "got {s5_gross}");

        // total_gross_weight sums |s1..s5|
        let total_gross = compute_total_gross_weight(0.20, 0.25, 0.15, 0.17, s5_gross);
        assert!((total_gross - 0.98).abs() < 1e-6, "got {total_gross}");

        // Priority watch tagging
        let pw_rows = enrich_priority_watch_rows(vec![
            PriorityWatchView {
                asset_id: 1,
                symbol: "BTC-USDC".to_string(),
                coin: "BTC".to_string(),
                mark_price: 90_000.0,
                mid_price: 90_000.0,
                funding_rate_hourly: 0.0,
                position_id: None,
                position_status: None,
                position_side: None,
                fsm_state: None,
                entry_price: None,
                requested_quantity: None,
                filled_quantity: None,
                reserved_margin_usdc: None,
                committed_notional_usdc: None,
                protective_stop_px: None,
                protective_stop_oid: None,
                take_profit_px: None,
                take_profit_oid: None,
                unrealized_pnl_usdc: None,
                target_weight: 0.0,
                event_trigger: None,
                updated_at_ms: 1,
            },
            PriorityWatchView {
                asset_id: 401,
                symbol: "xyz:XYZ100-USDC".to_string(),
                coin: "xyz:XYZ100".to_string(),
                mark_price: 21_450.0,
                mid_price: 21_450.0,
                funding_rate_hourly: 0.0,
                position_id: None,
                position_status: None,
                position_side: None,
                fsm_state: None,
                entry_price: None,
                requested_quantity: None,
                filled_quantity: None,
                reserved_margin_usdc: None,
                committed_notional_usdc: None,
                protective_stop_px: None,
                protective_stop_oid: None,
                take_profit_px: None,
                take_profit_oid: None,
                unrealized_pnl_usdc: None,
                target_weight: 0.09,
                event_trigger: Some("TRADFI_REV_CARRY".to_string()),
                updated_at_ms: 1,
            },
        ]);
        assert!(!pw_rows[0].is_tradfi);
        assert!(pw_rows[1].is_tradfi);

        // Verify flattened JSON fields match frontend contract
        let s5_json = serde_json::to_value(&s5_rows[0]).unwrap();
        assert_eq!(s5_json["symbol"], "xyz:XYZ100-USDC");
        assert_eq!(s5_json["is_core_eligible"], true);
        assert_eq!(s5_json["is_tradfi"], true);
        assert_eq!(s5_json["direction"], "LONG");
        let held_json = serde_json::to_value(&held_rows[1]).unwrap();
        assert_eq!(held_json["is_tradfi"], true);
        assert_eq!(held_json["s3_weight_contrib"], 0.0);
        assert!((held_json["s5_weight_contrib"].as_f64().unwrap() + 0.07).abs() < 1e-9);
    }

    #[test]
    fn test_partition_crypto_tradfi_holdings_and_cap_epoch() {
        let mut held = Vec::new();
        for i in 1..=6 {
            let opened = if i <= 2 { 1_000 } else { 5_000 };
            held.push(make_test_held(
                i,
                i,
                &format!("C{i}"),
                "LONG",
                0.10,
                0.0,
                opened,
            ));
        }
        for (idx, sym) in ["xyz:XYZ100", "xyz:SP500", "xyz:META"].iter().enumerate() {
            let pid = 100 + idx as i64;
            let opened = if idx == 0 { 1_000 } else { 6_000 };
            held.push(make_test_held(pid, pid, sym, "LONG", 0.05, 0.05, opened));
        }

        // Paper mode (cap_epoch_ms == 0): 6 crypto + 3 TradFi, all active
        assert_eq!(partition_crypto_tradfi_holdings(&held, 0), (6, 3, 6, 3));
        // Live mode with cap_epoch_ms == 4_000: 4 post-cap crypto + 2 post-cap TradFi
        assert_eq!(partition_crypto_tradfi_holdings(&held, 4_000), (6, 3, 4, 2));
    }

    #[test]
    fn test_health_and_dashboard_s5_serde_backward_compat() {
        let legacy_health = json!({
            "status": "ok",
            "platform_version": "3.0.0",
            "mariadb_version": "13.0",
            "database_name": "aegis_paper",
            "tables_count": 11,
            "views_healthy_count": 7,
            "views": [],
            "risk_tier": "standard",
            "target_leverage_multiplier": 1.0,
            "risk_tier_badge": "STANDARD (1.00x)",
            "execution_mode": "PAPER",
            "loop_cadence": "1s Priority / 3s Scanner",
            "priority_monitor_interval_ms": 1000,
            "scanner_interval_ms": 3000,
            "timestamp_utc": "2026-12-21T00:00:00Z",
            "timestamp_ms": 1700000000000_i64
        });
        let health: HealthPayload = serde_json::from_value(legacy_health).unwrap();
        assert!(!health.enable_hip3_xyz_tradfi);
        assert_eq!(health.hip3_tradfi_dex_name, "xyz");
        assert_eq!(health.tradfi_max_positions, 4);
        assert_eq!(health.tradfi_signal_mode, "trend_carry");
        assert!((health.tradfi_min_open_interest_usdc - 15_000_000.0).abs() < 1e-6);

        let cfg = ConfigMap::from_defaults();
        let legacy_dash = json!({
            "platform_version": "3.0.0",
            "mariadb_version": "13.0",
            "views_healthy_count": 7,
            "execution_mode": "PAPER",
            "risk_tier": "standard",
            "target_leverage_multiplier": 1.0,
            "risk_tier_badge": "STANDARD (1.00x)",
            "loop_cadence": "1s Priority / 3s Scanner",
            "risk_capital_cap_updated_at_ms": 0,
            "max_open_positions": 6,
            "active_cap_open_count": 0,
            "pre_cap_open_count": 0,
            "pnl_summary": PnlSummary::default(),
            "vault_info": VaultInfoPayload::default(),
            "snapshot": synthesize_fallback_snapshot(&cfg, &[], &[], &[], 1_700_000_000_000),
            "snapshots_history": [],
            "v_assets_held": [],
            "v_assets_ordered": [],
            "recent_closed_positions": [],
            "v_assets_in_cooldown": [],
            "v_assets_sleeve_s1": [],
            "v_assets_sleeve_s2": [],
            "v_assets_sleeve_s3": [],
            "v_priority_watchlist": [],
            "exchange_assets": [],
            "order_audit": [],
            "telemetry_logs": [],
            "system_config": [],
            "timestamp_ms": 1700000000000_i64
        });
        let dash: DashboardPayload = serde_json::from_value(legacy_dash).unwrap();
        assert_eq!(dash.s5_gross_weight, 0.0);
        assert_eq!(dash.total_gross_weight, 0.0);
        assert_eq!(dash.s5_count, 0);
        assert_eq!(dash.s5_active_count, 0);
        assert_eq!(dash.crypto_open_count, 0);
        assert_eq!(dash.tradfi_open_count, 0);
        assert_eq!(dash.crypto_asset_count, 0);
        assert_eq!(dash.tradfi_asset_count, 0);
        assert!(dash.v_assets_sleeve_s5.is_empty());
        assert_eq!(dash.hip3_tradfi_dex_name, "xyz");
        assert_eq!(dash.tradfi_signal_mode, "trend_carry");
        assert!((dash.tradfi_min_open_interest_usdc - 15_000_000.0).abs() < 1e-6);
    }
}
