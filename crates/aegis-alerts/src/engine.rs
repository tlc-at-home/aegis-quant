//! Primary Alert Engine (`aegis-alerts::engine`) orchestrating Rich HTML Telegram Cards,
//! Config-Switchable Discord Webhooks, Event Gating, Topic Routing, MariaDB `alert_queue` persistence,
//! Portfolio Digests, and 5-Minute Deduplication Guard.

use crate::discord::send_discord_webhook_with_avatar;
use crate::formatter::{
    escape_html, format_cutover_reconcile_html, format_ms_local, format_order_filled_open_html,
    format_portfolio_digest_html, format_position_closed_html, format_system_test_alert_html,
    format_working_order_placed_html, primary_sleeve_tag, resolve_five_sleeve_weights,
    AlertContext, CutoverReconcileAlert, OrderFilledOpenAlert, PortfolioDigestAlert,
    PortfolioDigestPositionItem, PositionClosedAlert, SystemTestAlert, WorkingOrderPlacedAlert,
};
use crate::queue::{
    enqueue_pending_alert, poll_and_dispatch_pending_alerts, record_delivery_receipt,
    AlertDeliveryCounters,
};
use crate::telegram::{send_telegram_html_with_options, TelegramSendOptions};
use aegis_core::{
    compute_drawdown_breaker_status, is_hip3_tradfi_coin, mask_identifier, now_iso8601_utc, now_ms,
    synthesize_fallback_snapshot, AegisError, AlertProvider, ConfigMap, Result, PLATFORM_VERSION,
};
use aegis_db::{AlertQueueInsertInput, DatabaseManager};
use mysql::params;
use mysql::prelude::*;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::OnceLock;

/// Default 5-minute (300,000 ms) deduplication cooldown window preventing repeated Telegram alerts
/// for the same `(event_type, asset_symbol / message_prefix)`.
pub const DEFAULT_ALERT_DEDUP_WINDOW_MS: i64 = 300_000;

/// Maximum number of entries retained in the process-wide in-memory deduplication cache.
pub const MAX_PROCESS_ALERT_DEDUP_ENTRIES: usize = 2048;

static PROCESS_ALERT_DEDUP_CACHE: OnceLock<Mutex<HashMap<String, i64>>> = OnceLock::new();

fn process_dedup_cache() -> &'static Mutex<HashMap<String, i64>> {
    PROCESS_ALERT_DEDUP_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Inserts a dedup timestamp into `cache`, pruning expired entries and bounding size to `MAX_PROCESS_ALERT_DEDUP_ENTRIES`.
fn cache_insert_bounded(cache: &mut HashMap<String, i64>, key: String, ts_ms: i64, cutoff_ms: i64) {
    cache.retain(|_, ts| *ts >= cutoff_ms);
    while cache.len() >= MAX_PROCESS_ALERT_DEDUP_ENTRIES && !cache.contains_key(&key) {
        if let Some(oldest_key) = cache
            .iter()
            .min_by_key(|(_, ts)| **ts)
            .map(|(k, _)| k.clone())
        {
            cache.remove(&oldest_key);
        } else {
            break;
        }
    }
    cache.insert(key, ts_ms);
}

/// Normalizes synonymous close event types (`POSITION_CLOSED_COOLDOWN` -> `POSITION_CLOSED`).
pub fn normalize_alert_event_type(event_type: &str) -> String {
    let ev = event_type.trim().to_ascii_uppercase();
    if ev == "POSITION_CLOSED_COOLDOWN" {
        "POSITION_CLOSED".to_string()
    } else {
        ev
    }
}

fn is_toggleable_risk_alert_event(ev: &str) -> bool {
    ev.starts_with("DRAWDOWN_")
        || ev.starts_with("DAILY_DRAWDOWN")
        || ev.starts_with("S5_DD_")
        || ev.starts_with("S5_DRAWDOWN")
        || ev.starts_with("S5_TRADFI_DD")
        || ev.starts_with("AUTO_DELEVERAGE")
        || ev.starts_with("PRIORITY_MONITOR")
        || matches!(
            ev,
            "RUN_MODE_CHANGED" | "CAP_EPOCH_WARNING" | "RISK_LIMIT_BREACH"
        )
}

/// Returns `true` when `event_type` is enabled under the configured alert routing toggles.
///
/// Critical halts (`RUIN_HALT`, `EMERGENCY_HALT`) and operator-triggered cards
/// (`SYSTEM_TEST_ALERT`, `PORTFOLIO_DIGEST_MANUAL`) are always enabled.
pub fn is_alert_event_enabled(cfg: &ConfigMap, event_type: &str) -> bool {
    let ev = normalize_alert_event_type(event_type);
    if matches!(
        ev.as_str(),
        "RUIN_HALT" | "EMERGENCY_HALT" | "SYSTEM_TEST_ALERT" | "PORTFOLIO_DIGEST_MANUAL"
    ) {
        return true;
    }
    if ev == "WORKING_ORDER_RESERVED" {
        return cfg.get_bool("alert_on_working_order", false);
    }
    if ev == "ORDER_FILLED_OPEN" {
        return cfg.get_bool("alert_on_open_fill", true);
    }
    if ev == "PARTIAL_TP_1R" {
        return cfg.get_bool("alert_on_partial_tp", true);
    }
    if ev.starts_with("POSITION_CLOSED") {
        return cfg.get_bool("alert_on_position_close", true);
    }
    if ev == "PORTFOLIO_DIGEST" {
        return cfg.get_bool("alert_digest_enabled", true);
    }
    if is_toggleable_risk_alert_event(&ev) {
        return cfg.get_bool("alert_on_risk_events", true);
    }
    true
}

/// Returns `true` when Telegram should suppress notification sound (`disable_notification: true`).
///
/// All `POSITION_CLOSED*` alerts (both wins and losses) and all `WARNING`/`CRITICAL`/`ERROR`
/// alerts remain audible (`false`). Other `INFO` alerts honor `alert_silent_info` (default `true`).
pub fn should_disable_notification(cfg: &ConfigMap, event_type: &str, severity: &str) -> bool {
    let ev = normalize_alert_event_type(event_type);
    if ev.starts_with("POSITION_CLOSED") {
        return false;
    }
    let sev = severity.trim().to_ascii_uppercase();
    if matches!(
        sev.as_str(),
        "WARNING" | "WARN" | "CRITICAL" | "ERROR" | "FATAL"
    ) {
        return false;
    }
    cfg.get_bool("alert_silent_info", true)
}

fn parse_positive_thread_id(cfg: &ConfigMap, key: &str) -> Option<i64> {
    let raw = cfg.get_str(key, "");
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    trimmed.parse::<i64>().ok().filter(|&id| id > 0)
}

/// Resolves the Telegram forum topic `message_thread_id` for `event_type`.
///
/// Routes Trades -> `telegram_thread_trades`, Risk/Monitor/Halt/Mode -> `telegram_thread_risk`,
/// and Digest/Test/Cutover -> `telegram_thread_digest`, each falling back to `telegram_thread_id`.
pub fn resolve_telegram_thread_id(cfg: &ConfigMap, event_type: &str) -> Option<i64> {
    let ev = normalize_alert_event_type(event_type);
    let category_key = if ev == "WORKING_ORDER_RESERVED"
        || ev == "ORDER_FILLED_OPEN"
        || ev == "PARTIAL_TP_1R"
        || ev.starts_with("POSITION_CLOSED")
    {
        Some("telegram_thread_trades")
    } else if matches!(ev.as_str(), "RUIN_HALT" | "EMERGENCY_HALT")
        || is_toggleable_risk_alert_event(&ev)
    {
        Some("telegram_thread_risk")
    } else if matches!(
        ev.as_str(),
        "PORTFOLIO_DIGEST" | "PORTFOLIO_DIGEST_MANUAL" | "SYSTEM_TEST_ALERT" | "CUTOVER_RECONCILED"
    ) {
        Some("telegram_thread_digest")
    } else {
        None
    };

    category_key
        .and_then(|k| parse_positive_thread_id(cfg, k))
        .or_else(|| parse_positive_thread_id(cfg, "telegram_thread_id"))
}

fn is_dedup_exempt_event(ev_norm: &str) -> bool {
    matches!(ev_norm, "SYSTEM_TEST_ALERT" | "PORTFOLIO_DIGEST_MANUAL")
}

/// Extracts the canonical asset symbol from `payload_json` (`"symbol"`) or from the HTML card tag
/// (`<b>Asset:</b> <code>SYMBOL</code>`).
pub fn extract_asset_symbol_from_alert(
    html_message: &str,
    payload_json: Option<&Value>,
) -> Option<String> {
    if let Some(sym) = payload_json
        .and_then(|v| v.get("symbol"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(sym.to_ascii_uppercase());
    }
    let marker = "<b>Asset:</b> <code>";
    if let Some(start_idx) = html_message.find(marker) {
        let rest = &html_message[start_idx + marker.len()..];
        if let Some(end_idx) = rest.find("</code>") {
            let sym = rest[..end_idx].trim();
            if !sym.is_empty() {
                return Some(sym.to_ascii_uppercase());
            }
        }
    }
    None
}

/// Returns the first `max_chars` characters of `s` safely on UTF-8 char boundaries.
pub fn message_prefix_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// Computes the deterministic in-memory deduplication key for an alert.
/// Normalizes `POSITION_CLOSED` and `POSITION_CLOSED_COOLDOWN` and includes `position_id`
/// (or distinct trade signature) so distinct closes on the same symbol are not suppressed.
pub fn compute_alert_dedup_key(
    event_type: &str,
    html_message: &str,
    payload_json: Option<&Value>,
) -> String {
    let ev = normalize_alert_event_type(event_type);
    let sym_opt = extract_asset_symbol_from_alert(html_message, payload_json);
    if ev == "POSITION_CLOSED" {
        let sym = sym_opt.unwrap_or_else(|| "UNKNOWN".to_string());
        if let Some(pid) = payload_json
            .and_then(|v| v.get("position_id"))
            .and_then(|p| {
                p.as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| p.as_str().map(|s| s.trim().to_string()))
                    .filter(|s| !s.is_empty())
            })
        {
            return format!("{ev}::ASSET::{sym}::POS::{pid}");
        }
        if let Some(payload) = payload_json {
            let side = payload
                .get("side")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_uppercase();
            let entry_px = payload.get("entry_price").and_then(Value::as_f64);
            let exit_px = payload.get("exit_price").and_then(Value::as_f64);
            let qty = payload.get("filled_qty").and_then(Value::as_f64);
            if let (Some(en), Some(ex), Some(q)) = (entry_px, exit_px, qty) {
                return format!("{ev}::ASSET::{sym}::{side}::{en:.6}::{ex:.6}::{q:.6}");
            }
        }
        let prefix = message_prefix_chars(html_message.trim(), 160);
        return format!("{ev}::ASSET::{sym}::MSG::{prefix}");
    }
    if let Some(sym) = sym_opt {
        format!("{ev}::ASSET::{sym}")
    } else {
        let prefix = message_prefix_chars(html_message.trim(), 160);
        format!("{ev}::MSG::{prefix}")
    }
}

/// Checks both the process-wide in-memory deduplication cache and MariaDB `alert_queue`
/// to determine whether an alert with the same canonical dedup key was already queued/delivered
/// within `window_ms` (300,000 ms). Excludes `SYSTEM_TEST_ALERT`, `PORTFOLIO_DIGEST_MANUAL`, `'SKIPPED'`, and `'FAILED'`.
pub fn is_duplicate_alert_within_window(
    db: &DatabaseManager,
    event_type: &str,
    html_message: &str,
    payload_json: Option<&Value>,
    window_ms: i64,
) -> bool {
    let ev_norm = normalize_alert_event_type(event_type);
    if is_dedup_exempt_event(&ev_norm) || window_ms <= 0 {
        return false;
    }

    let now = now_ms();
    let cutoff_ms = now.saturating_sub(window_ms);
    let dedup_key = compute_alert_dedup_key(&ev_norm, html_message, payload_json);

    // 1. Check process-wide in-memory cache first
    {
        let mut cache = process_dedup_cache().lock();
        cache.retain(|_, ts| *ts >= cutoff_ms);
        if let Some(&last_ts) = cache.get(&dedup_key) {
            if last_ts >= cutoff_ms {
                return true;
            }
        }
    }

    // 2. Check MariaDB `alert_queue` for any recent DELIVERED / PENDING / PARTIAL / DISPATCHING row
    //    (explicitly excluding SKIPPED and FAILED) and warm cache using original `created_at_ms`.
    let (ev_match_a, ev_match_b) = if ev_norm == "POSITION_CLOSED" {
        (
            "POSITION_CLOSED".to_string(),
            "POSITION_CLOSED_COOLDOWN".to_string(),
        )
    } else {
        let trimmed = event_type.trim().to_string();
        (trimmed.clone(), trimmed)
    };

    if let Ok(mut conn) = db.get_conn() {
        type AlertDedupCandidateRow = (i64, String, String, Option<String>);
        let rows: std::result::Result<Vec<AlertDedupCandidateRow>, mysql::Error> = conn.exec(
            r#"SELECT created_at_ms, event_type, message, CAST(payload_json AS CHAR)
                   FROM alert_queue
                   WHERE (event_type = :eva OR event_type = :evb)
                     AND created_at_ms >= :cutoff
                     AND status IN ('DELIVERED', 'PENDING', 'PARTIAL', 'DISPATCHING')
                   ORDER BY created_at_ms DESC, id DESC
                   LIMIT 64"#,
            params! {
                "eva" => &ev_match_a,
                "evb" => &ev_match_b,
                "cutoff" => cutoff_ms,
            },
        );

        if let Ok(candidates) = rows {
            for (orig_created_ms, row_ev, row_msg, raw_payload) in candidates {
                let row_payload = raw_payload.and_then(|s| serde_json::from_str::<Value>(&s).ok());
                let row_key = compute_alert_dedup_key(&row_ev, &row_msg, row_payload.as_ref());
                if row_key == dedup_key && orig_created_ms >= cutoff_ms {
                    let mut cache = process_dedup_cache().lock();
                    cache_insert_bounded(&mut cache, dedup_key, orig_created_ms, cutoff_ms);
                    return true;
                }
            }
        }
    }

    false
}

/// Records an alert dispatch in the process-wide in-memory deduplication cache with explicit timestamp & window.
pub fn record_alert_dedup_timestamp_with_ts(
    event_type: &str,
    html_message: &str,
    payload_json: Option<&Value>,
    ts_ms: i64,
    window_ms: i64,
) {
    let ev_norm = normalize_alert_event_type(event_type);
    if is_dedup_exempt_event(&ev_norm) || window_ms <= 0 {
        return;
    }
    let key = compute_alert_dedup_key(&ev_norm, html_message, payload_json);
    let cutoff_ms = now_ms().saturating_sub(window_ms);
    let mut cache = process_dedup_cache().lock();
    cache_insert_bounded(&mut cache, key, ts_ms, cutoff_ms);
}

/// Records an alert dispatch in the process-wide in-memory deduplication cache.
pub fn record_alert_dedup_timestamp(
    event_type: &str,
    html_message: &str,
    payload_json: Option<&Value>,
) {
    record_alert_dedup_timestamp_with_ts(
        event_type,
        html_message,
        payload_json,
        now_ms(),
        DEFAULT_ALERT_DEDUP_WINDOW_MS,
    );
}

/// Returns the current number of entries in the process-wide deduplication cache (for unit tests).
pub fn alert_dedup_cache_len_for_tests() -> usize {
    process_dedup_cache().lock().len()
}

/// Clears the in-memory deduplication cache (for unit tests).
pub fn clear_alert_dedup_cache_for_tests() {
    process_dedup_cache().lock().clear();
}

/// Structured dispatch outcome returned by all `AlertEngine` methods.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertDispatchResult {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub provider: String,
    pub telegram_sent: bool,
    pub discord_sent: bool,
    pub webhook_payload_verified: bool,
    pub queued_for_retry: bool,
    pub alert_queue_id: Option<i64>,
    pub chat_id: String,
    pub error_detail: Option<String>,
    pub title: String,
    pub severity: String,
    pub timestamp: String,
    pub html_message: String,
    pub channels: Vec<Value>,
}

impl AlertDispatchResult {
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|_| json!({}))
    }

    pub fn is_delivered(&self) -> bool {
        self.status == "DELIVERED"
    }
}

fn skipped_dispatch_result(
    provider: &str,
    reason: &str,
    event_type: &str,
    severity: &str,
    html_message: &str,
) -> AlertDispatchResult {
    AlertDispatchResult {
        status: "SKIPPED".to_string(),
        reason: Some(reason.to_string()),
        provider: provider.to_string(),
        telegram_sent: false,
        discord_sent: false,
        webhook_payload_verified: false,
        queued_for_retry: false,
        alert_queue_id: None,
        chat_id: String::new(),
        error_detail: None,
        title: event_type.to_string(),
        severity: severity.to_string(),
        timestamp: now_iso8601_utc(),
        html_message: html_message.to_string(),
        channels: Vec::new(),
    }
}

/// Primary v3.1.2 Alerting Engine backed by MariaDB `system_config` and `alert_queue`.
#[derive(Clone)]
pub struct AlertEngine {
    pub db: DatabaseManager,
    pub timeout_sec: u64,
    pub dedup_window_ms: i64,
    pub delivery_counters: AlertDeliveryCounters,
}

impl AlertEngine {
    pub fn new(db: DatabaseManager) -> Self {
        let cfg = db.load_config_or_default();
        let timeout_sec = cfg.get_usize("alert_http_timeout_sec", 10).max(2) as u64;
        let dedup_window_ms = cfg
            .get_i64("alert_dedup_window_ms", DEFAULT_ALERT_DEDUP_WINDOW_MS)
            .max(0);
        Self {
            db,
            timeout_sec,
            dedup_window_ms,
            delivery_counters: AlertDeliveryCounters::new(),
        }
    }

    /// Reads and decrypts a secret or string configuration key from a pre-loaded `ConfigMap`.
    fn decrypt_from_config(&self, cfg: &ConfigMap, key: &str, default: &str) -> String {
        let val = cfg.get_str(key, default);
        if val.starts_with("gAAAAAB") || val.starts_with("ENC:gAAAAAB") {
            self.db
                .fernet()
                .decrypt(&val)
                .unwrap_or_else(|_| default.to_string())
        } else {
            val
        }
    }

    /// Reads and decrypts a secret or string configuration key from MariaDB `system_config`.
    pub fn get_decrypted_config_value(&self, key: &str, default: &str) -> String {
        let cfg = self.db.load_config_or_default();
        self.decrypt_from_config(&cfg, key, default)
    }

    /// Internal raw HTML dispatcher allowing channel filtering so `PARTIAL` retries
    /// do not re-send to providers that already succeeded.
    pub(crate) fn dispatch_raw_html_for_channels(
        &self,
        event_type: &str,
        severity: &str,
        html_message: &str,
        allow_telegram: bool,
        allow_discord: bool,
    ) -> AlertDispatchResult {
        let cfg = self.db.load_config_or_default();
        let provider = cfg.alert_provider();
        if !is_alert_event_enabled(&cfg, event_type) {
            return skipped_dispatch_result(
                provider.as_str(),
                "ALERT_EVENT_DISABLED",
                event_type,
                severity,
                html_message,
            );
        }

        let active_timeout_sec = cfg
            .get_usize("alert_http_timeout_sec", self.timeout_sec as usize)
            .max(2) as u64;
        let tg_base = cfg.get_str("telegram_api_base_url", "https://api.telegram.org");
        let tg_token = self.decrypt_from_config(&cfg, "telegram_bot_token", "");
        let tg_chat_id = self.decrypt_from_config(&cfg, "telegram_chat_id", "");
        let discord_url = self.decrypt_from_config(&cfg, "discord_webhook_url", "");
        let discord_avatar = cfg.get_str("discord_avatar_url", "");
        let ts_utc = now_iso8601_utc();

        let provider_wants_tg = matches!(provider, AlertProvider::Telegram | AlertProvider::Both)
            || (provider == AlertProvider::Discord
                && discord_url.is_empty()
                && !tg_token.is_empty());
        let provider_wants_dc = matches!(provider, AlertProvider::Discord | AlertProvider::Both)
            && !discord_url.is_empty();

        let use_telegram = allow_telegram && provider_wants_tg;
        let use_discord = allow_discord && provider_wants_dc;

        if (!use_telegram || tg_token.is_empty()) && (!use_discord || discord_url.is_empty()) {
            return skipped_dispatch_result(
                provider.as_str(),
                "NO_ALERT_CHANNEL_CONFIGURED",
                event_type,
                severity,
                html_message,
            );
        }

        let mut channels = Vec::new();
        let mut tg_sent = false;
        let mut discord_sent = false;
        let mut any_error = false;
        let mut retriable = false;
        let mut error_detail: Option<String> = None;

        if use_telegram && !tg_token.is_empty() {
            let tg_options = TelegramSendOptions {
                disable_notification: should_disable_notification(&cfg, event_type, severity),
                message_thread_id: resolve_telegram_thread_id(&cfg, event_type),
            };
            let tg_outcome = send_telegram_html_with_options(
                &tg_base,
                &tg_token,
                &tg_chat_id,
                html_message,
                active_timeout_sec,
                tg_options,
            );
            tg_sent = tg_outcome.delivered;
            if !tg_outcome.delivered {
                any_error = true;
                retriable = retriable || tg_outcome.retriable;
                error_detail = tg_outcome.error_detail.clone();
            }
            channels.push(json!({
                "channel": "TELEGRAM",
                "parse_mode": "HTML",
                "http_status": tg_outcome.http_status,
                "chat_id": tg_outcome.masked_chat_id,
                "disable_notification": tg_options.disable_notification,
                "message_thread_id": tg_options.message_thread_id,
                "ok": tg_outcome.delivered,
                "retriable": tg_outcome.retriable,
                "error": tg_outcome.error_detail,
            }));
        }

        if use_discord && !discord_url.is_empty() {
            let avatar_opt = (!discord_avatar.trim().is_empty()).then_some(discord_avatar.trim());
            let dc_outcome = send_discord_webhook_with_avatar(
                &discord_url,
                html_message,
                active_timeout_sec,
                avatar_opt,
            );
            discord_sent = dc_outcome.delivered;
            if !dc_outcome.delivered {
                any_error = true;
                retriable = retriable || dc_outcome.retriable;
                if error_detail.is_none() {
                    error_detail = dc_outcome.error_detail.clone();
                }
            }
            channels.push(json!({
                "channel": "DISCORD",
                "http_status": dc_outcome.http_status,
                "ok": dc_outcome.delivered,
                "retriable": dc_outcome.retriable,
                "error": dc_outcome.error_detail,
            }));
        }

        let status = if (tg_sent || discord_sent) && !any_error {
            self.delivery_counters.record_delivered();
            "DELIVERED".to_string()
        } else if tg_sent || discord_sent {
            "PARTIAL".to_string()
        } else {
            if !retriable {
                self.delivery_counters.record_failed();
            }
            "ERROR".to_string()
        };

        AlertDispatchResult {
            status,
            reason: None,
            provider: provider.as_str().to_string(),
            telegram_sent: tg_sent,
            discord_sent,
            webhook_payload_verified: tg_sent || discord_sent,
            queued_for_retry: retriable && any_error,
            alert_queue_id: None,
            chat_id: mask_identifier(&tg_chat_id),
            error_detail,
            title: event_type.to_string(),
            severity: severity.to_string(),
            timestamp: ts_utc,
            html_message: html_message.to_string(),
            channels,
        }
    }

    /// Internal raw HTML dispatcher that sends directly to Telegram and/or Discord according to `alert_provider`
    /// without inserting a new row into `alert_queue` (used by both immediate dispatch and `queue.rs` retries).
    pub(crate) fn dispatch_raw_html_without_requeue(
        &self,
        event_type: &str,
        severity: &str,
        html_message: &str,
    ) -> AlertDispatchResult {
        self.dispatch_raw_html_for_channels(event_type, severity, html_message, true, true)
    }

    /// Dispatches a formatted HTML alert immediately and records its lifecycle in MariaDB `alert_queue` and `telemetry_logs`.
    /// Enforces event gating and a 5-minute (300,000 ms) in-memory and DB-backed deduplication cooldown guard
    /// (excluding `SYSTEM_TEST_ALERT` and `PORTFOLIO_DIGEST_MANUAL`), recording the dedup timestamp *after* enqueue/dispatch succeeds.
    pub fn dispatch_html_alert(
        &self,
        event_type: &str,
        severity: &str,
        html_message: &str,
        payload_json: Option<Value>,
    ) -> AlertDispatchResult {
        let cfg = self.db.load_config_or_default();
        if !is_alert_event_enabled(&cfg, event_type) {
            return skipped_dispatch_result(
                cfg.alert_provider().as_str(),
                "ALERT_EVENT_DISABLED",
                event_type,
                severity,
                html_message,
            );
        }

        let active_window_ms = cfg
            .get_i64("alert_dedup_window_ms", self.dedup_window_ms)
            .max(0);

        if is_duplicate_alert_within_window(
            &self.db,
            event_type,
            html_message,
            payload_json.as_ref(),
            active_window_ms,
        ) {
            return AlertDispatchResult {
                status: "SUPPRESSED_DUPLICATE".to_string(),
                reason: Some("DUPLICATE_WITHIN_5M_COOLDOWN".to_string()),
                provider: cfg.alert_provider().as_str().to_string(),
                telegram_sent: false,
                discord_sent: false,
                webhook_payload_verified: false,
                queued_for_retry: false,
                alert_queue_id: None,
                chat_id: String::new(),
                error_detail: None,
                title: event_type.to_string(),
                severity: severity.to_string(),
                timestamp: now_iso8601_utc(),
                html_message: html_message.to_string(),
                channels: Vec::new(),
            };
        }

        let mut res = self.dispatch_raw_html_without_requeue(event_type, severity, html_message);
        let db_status = if res.status == "DELIVERED" {
            "DELIVERED"
        } else if res.status == "SKIPPED" {
            "SKIPPED"
        } else if res.status == "PARTIAL" && res.queued_for_retry {
            "PARTIAL"
        } else if res.queued_for_retry {
            "PENDING"
        } else {
            "FAILED"
        };

        let mut stored_payload = payload_json.clone();
        if db_status == "PARTIAL" || res.telegram_sent || res.discord_sent {
            let mut obj = match stored_payload.take() {
                Some(Value::Object(map)) => map,
                Some(other) => {
                    let mut m = serde_json::Map::new();
                    m.insert("data".to_string(), other);
                    m
                }
                None => serde_json::Map::new(),
            };
            obj.insert(
                "_delivery".to_string(),
                json!({
                    "telegram_sent": res.telegram_sent,
                    "discord_sent": res.discord_sent,
                }),
            );
            stored_payload = Some(Value::Object(obj));
        }

        let insert_ts = now_ms();
        let next_retry_ms = if matches!(db_status, "PENDING" | "PARTIAL") {
            insert_ts + 1000
        } else {
            insert_ts
        };
        let dispatched_at_ms = if res.telegram_sent || res.discord_sent {
            Some(insert_ts)
        } else {
            None
        };

        let mut db_inserted = false;
        if let Ok(qid) = self
            .db
            .insert_alert_queue_record_full(&AlertQueueInsertInput {
                provider: &res.provider,
                event_type,
                severity,
                message: html_message,
                payload_json: stored_payload.as_ref(),
                status: db_status,
                attempts: 1,
                next_retry_ms,
                dispatched_at_ms,
            })
        {
            db_inserted = true;
            res.alert_queue_id = Some(qid);
            if res.telegram_sent || res.discord_sent {
                record_delivery_receipt(
                    self.db.db_name(),
                    qid,
                    res.telegram_sent,
                    res.discord_sent,
                    db_status == "DELIVERED",
                );
            }
        }

        // Record dedup key ONLY AFTER dispatch/enqueue succeeded (never on SKIPPED or FAILED)
        if db_status == "DELIVERED" || (db_inserted && matches!(db_status, "PENDING" | "PARTIAL")) {
            record_alert_dedup_timestamp_with_ts(
                event_type,
                html_message,
                payload_json.as_ref(),
                now_ms(),
                active_window_ms,
            );
        }

        let log_level = if res.status == "DELIVERED" || res.status == "SKIPPED" {
            "INFO"
        } else {
            "WARNING"
        };
        let _ = self.db.log_telemetry(
            log_level,
            "aegis-alerts",
            &format!("Alert [{severity}] {event_type} -> {}", res.status),
            Some(json!({
                "provider": res.provider,
                "status": res.status,
                "telegram_sent": res.telegram_sent,
                "discord_sent": res.discord_sent,
                "chat_id": res.chat_id,
                "error_detail": res.error_detail,
            })),
        );

        res
    }

    /// Async wrapper for `dispatch_html_alert`.
    pub async fn dispatch_html_alert_async(
        &self,
        event_type: &str,
        severity: &str,
        html_message: &str,
        payload_json: Option<Value>,
    ) -> Result<AlertDispatchResult> {
        let engine = self.clone();
        let ev = event_type.to_string();
        let sev = severity.to_string();
        let msg = html_message.to_string();
        tokio::task::spawn_blocking(move || {
            engine.dispatch_html_alert(&ev, &sev, &msg, payload_json)
        })
        .await
        .map_err(|e| AegisError::Alert(format!("dispatch_html_alert_async join failed: {e}")))
    }

    /// Enqueues an HTML alert into MariaDB `alert_queue` (`status = 'PENDING'`) for background polling,
    /// enforcing event gating and the 5-minute deduplication guard.
    pub fn enqueue_html_alert(
        &self,
        event_type: &str,
        severity: &str,
        html_message: &str,
        payload_json: Option<&Value>,
    ) -> Result<i64> {
        enqueue_pending_alert(&self.db, event_type, severity, html_message, payload_json)
    }

    /// Polls and dispatches due `PENDING` alerts from MariaDB `alert_queue`.
    pub fn poll_pending_queue(&self, batch_limit: usize) -> Result<usize> {
        poll_and_dispatch_pending_alerts(self, batch_limit)
    }

    /// Formats and dispatches a `WORKING ORDER (RESERVED)` rich HTML card.
    pub fn notify_working_order_placed(
        &self,
        alert: &WorkingOrderPlacedAlert,
    ) -> AlertDispatchResult {
        let html = format_working_order_placed_html(alert);
        let payload = serde_json::to_value(alert).ok();
        self.dispatch_html_alert("WORKING_ORDER_RESERVED", "INFO", &html, payload)
    }

    /// Formats and dispatches an `ORDER FILLED (OPEN)` rich HTML card matching Component 5 of `PLAN_V2.md`.
    pub fn notify_order_filled_open(&self, alert: &OrderFilledOpenAlert) -> AlertDispatchResult {
        let html = format_order_filled_open_html(alert);
        let payload = serde_json::to_value(alert).ok();
        self.dispatch_html_alert("ORDER_FILLED_OPEN", "INFO", &html, payload)
    }

    /// Formats and dispatches a `POSITION CLOSED` rich HTML card (`INFO` on win, `WARNING` on loss; both audible).
    pub fn notify_position_closed(&self, alert: &PositionClosedAlert) -> AlertDispatchResult {
        let html = format_position_closed_html(alert);
        let payload = serde_json::to_value(alert).ok();
        let severity = if alert.realized_pnl_usdc >= 0.0 {
            "INFO"
        } else {
            "WARNING"
        };
        self.dispatch_html_alert("POSITION_CLOSED_COOLDOWN", severity, &html, payload)
    }

    /// Formats and dispatches a `LIVE TELEMETRY & CUTOVER VERIFIED` rich HTML card after cutover reconciliation.
    pub fn notify_cutover_reconciled(&self, alert: &CutoverReconcileAlert) -> AlertDispatchResult {
        let html = format_cutover_reconcile_html(alert);
        let payload = serde_json::to_value(alert).ok();
        self.dispatch_html_alert("CUTOVER_RECONCILED", "INFO", &html, payload)
    }

    /// Builds and dispatches a live `LIVE TELEMETRY & CUTOVER VERIFIED` HTML test card using current MariaDB state.
    pub fn send_test_alert(&self) -> AlertDispatchResult {
        send_test_alert(&self.db)
    }

    /// Builds and dispatches a live `PORTFOLIO DIGEST` card using current MariaDB state.
    pub fn send_portfolio_digest(&self, scheduled_slot: Option<&str>) -> AlertDispatchResult {
        send_portfolio_digest(&self.db, scheduled_slot)
    }

    /// General-purpose alert helper formatting arbitrary title/message/details as a clean v3.1.2 HTML card.
    /// Always HTML-escapes dynamic title, severity, and message fields and omits UTC suffixes.
    pub fn send_alert(
        &self,
        title: &str,
        message: &str,
        severity: &str,
        details: Option<Value>,
    ) -> AlertDispatchResult {
        let cfg = self.db.load_config_or_default();
        let ctx = AlertContext::from_config(&cfg);
        let safe_badge = escape_html(&ctx.instance_badge);
        let icon = match severity.trim().to_ascii_uppercase().as_str() {
            "CRITICAL" | "ERROR" => "🔴",
            "WARNING" | "WARN" => "🟡",
            _ => "🛡️",
        };
        let safe_title = escape_html(title);
        let safe_msg = escape_html(message);
        let safe_sev = escape_html(severity);
        let ts_str = format_ms_local(now_ms(), ctx.tz_offset_secs);
        let html = format!(
            "{icon} <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>{safe_title}</b>\n\
━━━━━━━━━━━━━━━━━━━━━━\n\
<b>Severity:</b> <code>{safe_sev}</code>\n\n\
{safe_msg}\n\
⏱ <i>{ts_str}</i>"
        );
        self.dispatch_html_alert(title, severity, &html, details)
    }
}

fn infer_drawdown_tier_label(cfg: &ConfigMap, uncapped_eq: f64) -> String {
    let wm = cfg.get_f64("drawdown_high_watermark_usdc", 0.0);
    if wm <= 0.0 || uncapped_eq <= 0.0 || !uncapped_eq.is_finite() || uncapped_eq >= wm {
        return "NORMAL".to_string();
    }
    let dd = (wm - uncapped_eq) / wm;
    let t3 = cfg
        .get_f64("max_daily_drawdown_pct", 0.15)
        .clamp(0.01, 0.90);
    let t2 = cfg.get_f64("drawdown_tier2_pct", 0.10).clamp(0.02, 0.75);
    let t1 = cfg.get_f64("drawdown_tier1_pct", 0.05).clamp(0.01, 0.50);
    if dd >= t3 {
        "TIER3_HALTED".to_string()
    } else if dd >= t2 {
        "TIER2_0.25X".to_string()
    } else if dd >= t1 {
        "TIER1_0.50X".to_string()
    } else {
        "NORMAL".to_string()
    }
}

/// Standalone helper that loads and decrypts `telegram_bot_token` and `telegram_chat_id` from MariaDB `system_config`,
/// snapshots live portfolio/view telemetry, and dispatches a rich HTML `LIVE TELEMETRY & CUTOVER VERIFIED` card.
pub fn send_test_alert(db: &DatabaseManager) -> AlertDispatchResult {
    let cfg = db.load_config_or_default();
    let ctx = AlertContext::from_config(&cfg);
    let held = db.get_assets_held().unwrap_or_default();
    let ordered = db.get_assets_ordered().unwrap_or_default();
    let exchange_assets = db.list_exchange_assets().unwrap_or_default();
    let snap = db.get_latest_portfolio_snapshot().unwrap_or_else(|_| {
        synthesize_fallback_snapshot(&cfg, &held, &ordered, &exchange_assets, now_ms())
    });

    let mariadb_version = db
        .server_version()
        .unwrap_or_else(|_| "13.0.2-MariaDB".to_string());
    let tradfi_markets = exchange_assets
        .iter()
        .filter(|a| is_hip3_tradfi_coin(&a.coin) || is_hip3_tradfi_coin(&a.symbol))
        .count();
    let crypto_markets = exchange_assets.len().saturating_sub(tradfi_markets);
    let total_assets = exchange_assets
        .len()
        .max(snap.eligible_coin_count.max(0) as usize);

    let tradfi_open = held
        .iter()
        .filter(|h| is_hip3_tradfi_coin(&h.coin) || is_hip3_tradfi_coin(&h.symbol))
        .count();
    let crypto_open = if held.is_empty() {
        (snap.open_long_count.max(0) + snap.open_short_count.max(0)) as usize
    } else {
        held.len().saturating_sub(tradfi_open)
    };
    let crypto_cap = cfg.get_usize("max_open_positions", 6);
    let tradfi_enabled = cfg.get_bool("enable_hip3_xyz_tradfi", false);
    let tradfi_cap =
        (tradfi_enabled || tradfi_open > 0).then(|| cfg.get_usize("tradfi_max_positions", 4));
    let drawdown_tier = infer_drawdown_tier_label(&cfg, snap.uncapped_equity_usdc);

    let test_card = SystemTestAlert {
        execution_mode: cfg.execution_mode().as_str().to_string(),
        mariadb_version,
        risk_tier: cfg.risk_tier(),
        leverage_multiplier: Some(cfg.target_leverage_multiplier()),
        total_equity_usdc: snap.total_equity_usdc,
        available_cash_usdc: snap.available_cash_usdc,
        reserved_order_cash_usdc: snap.reserved_order_cash_usdc,
        committed_notional_usdc: snap.committed_notional_usdc,
        working_orders: snap.working_order_count.max(0) as usize,
        open_positions: (snap.open_long_count.max(0) + snap.open_short_count.max(0)) as usize,
        eligible_perps: total_assets,
        timestamp_ms: now_ms(),
        crypto_open: Some(crypto_open),
        crypto_cap: Some(crypto_cap),
        tradfi_open: Some(tradfi_open),
        tradfi_cap,
        crypto_markets: (!exchange_assets.is_empty()).then_some(crypto_markets),
        tradfi_markets: (!exchange_assets.is_empty()).then_some(tradfi_markets),
        drawdown_tier: Some(drawdown_tier),
        ctx: Some(ctx),
    };

    let html = format_system_test_alert_html(&test_card);
    let payload = serde_json::to_value(&test_card).ok();
    let engine = AlertEngine::new(db.clone());
    engine.dispatch_html_alert("SYSTEM_TEST_ALERT", "INFO", &html, payload)
}

/// Async version of `send_test_alert(&DatabaseManager)` for Axum web handlers (`POST /api/v1/alerts/test`).
pub async fn send_test_alert_async(db: &DatabaseManager) -> Result<AlertDispatchResult> {
    let db_clone = db.clone();
    tokio::task::spawn_blocking(move || send_test_alert(&db_clone))
        .await
        .map_err(|e| AegisError::Alert(format!("send_test_alert_async join failed: {e}")))
}

/// Returns `true` when `alert_queue` already contains a non-failed/non-skipped `PORTFOLIO_DIGEST`
/// record for `slot_key` (e.g. `"2026-12-22@08"`). Uses existing DB read methods only.
pub fn has_recent_digest_slot(db: &DatabaseManager, slot_key: &str) -> bool {
    let clean_slot = slot_key.trim();
    if clean_slot.is_empty() {
        return false;
    }
    let Ok(rows) = db.list_recent_alerts(100) else {
        return false;
    };
    rows.iter().any(|r| {
        r.event_type == "PORTFOLIO_DIGEST"
            && matches!(
                r.status.as_str(),
                "DELIVERED" | "PENDING" | "PARTIAL" | "DISPATCHING"
            )
            && r.payload_json
                .as_ref()
                .and_then(|p| p.get("digest_slot").or_else(|| p.get("scheduled_slot")))
                .and_then(Value::as_str)
                .is_some_and(|s| s.trim() == clean_slot)
    })
}

/// Builds and dispatches a `PORTFOLIO DIGEST` card using live MariaDB portfolio/PnL/holdings state.
///
/// When `scheduled_slot` is `Some(slot)` (e.g. `"2026-12-22@08"`), dispatches as `PORTFOLIO_DIGEST`
/// (gated by `alert_digest_enabled` and deduplicated by `has_recent_digest_slot`).
/// When `scheduled_slot` is `None`, dispatches as `PORTFOLIO_DIGEST_MANUAL` (always enabled, dedup-exempt).
pub fn send_portfolio_digest(
    db: &DatabaseManager,
    scheduled_slot: Option<&str>,
) -> AlertDispatchResult {
    let slot_opt = scheduled_slot.map(str::trim).filter(|s| !s.is_empty());
    let cfg = db.load_config_or_default();
    let event_type = if slot_opt.is_some() {
        "PORTFOLIO_DIGEST"
    } else {
        "PORTFOLIO_DIGEST_MANUAL"
    };
    if !is_alert_event_enabled(&cfg, event_type) {
        return skipped_dispatch_result(
            cfg.alert_provider().as_str(),
            "ALERT_EVENT_DISABLED",
            event_type,
            "INFO",
            "",
        );
    }

    if let Some(slot) = slot_opt {
        if has_recent_digest_slot(db, slot) {
            return AlertDispatchResult {
                status: "SUPPRESSED_DUPLICATE".to_string(),
                reason: Some("DIGEST_SLOT_ALREADY_SENT".to_string()),
                provider: cfg.alert_provider().as_str().to_string(),
                telegram_sent: false,
                discord_sent: false,
                webhook_payload_verified: false,
                queued_for_retry: false,
                alert_queue_id: None,
                chat_id: String::new(),
                error_detail: None,
                title: event_type.to_string(),
                severity: "INFO".to_string(),
                timestamp: now_iso8601_utc(),
                html_message: String::new(),
                channels: Vec::new(),
            };
        }
    }

    let now = now_ms();
    let ctx = AlertContext::from_config(&cfg);
    let held = db.get_assets_held().unwrap_or_default();
    let ordered = db.get_assets_ordered().unwrap_or_default();
    let snap = db
        .get_latest_portfolio_snapshot()
        .unwrap_or_else(|_| synthesize_fallback_snapshot(&cfg, &held, &ordered, &[], now));

    let upnl: f64 = held
        .iter()
        .map(|h| h.unrealized_pnl_usdc)
        .filter(|v| v.is_finite())
        .sum();
    let open_fees_funding: f64 = held
        .iter()
        .map(|h| h.funding_accrued_usdc - h.fees_paid_usdc)
        .filter(|v| v.is_finite())
        .sum();
    let pnl = db
        .compute_pnl_summary(upnl, open_fees_funding, snap.total_equity_usdc)
        .unwrap_or_default();

    let dd_since_ms = now.saturating_sub(86_400_000);
    let peak_latest = db
        .get_peak_and_latest_uncapped_equity_since(dd_since_ms)
        .ok()
        .flatten();
    let dd_status = compute_drawdown_breaker_status(
        peak_latest,
        cfg.get_f64("max_daily_drawdown_pct", 0.15),
        cfg.get_f64("min_equity_halt_usdc", 50.0),
        "UNCAPPED_WALLET_EQUITY",
        dd_since_ms,
    );
    let drawdown_tier = infer_drawdown_tier_label(&cfg, snap.uncapped_equity_usdc);

    let tradfi_open = held
        .iter()
        .filter(|h| is_hip3_tradfi_coin(&h.coin) || is_hip3_tradfi_coin(&h.symbol))
        .count();
    let crypto_open = held.len().saturating_sub(tradfi_open);
    let crypto_cap = cfg.get_usize("max_open_positions", 6);
    let tradfi_enabled = cfg.get_bool("enable_hip3_xyz_tradfi", false);
    let tradfi_cap = if tradfi_enabled || tradfi_open > 0 {
        cfg.get_usize("tradfi_max_positions", 4)
    } else {
        0
    };

    let mut s5_gross = 0.0_f64;
    let mut tradfi_s3_leak = 0.0_f64;
    for h in &held {
        if is_hip3_tradfi_coin(&h.coin) || is_hip3_tradfi_coin(&h.symbol) {
            let (w1, w2, _, w4, w5) = resolve_five_sleeve_weights(
                &h.symbol,
                h.s1_weight_contrib,
                h.s2_weight_contrib,
                h.s3_weight_contrib,
                h.s4_weight_contrib,
                0.0,
            );
            if h.s4_weight_contrib.abs() <= 1e-8 && h.s3_weight_contrib.is_finite() {
                tradfi_s3_leak += h.s3_weight_contrib.abs();
            }
            if w5.abs() > 1e-8 {
                s5_gross += w5.abs();
            } else if w1.abs() <= 1e-8
                && w2.abs() <= 1e-8
                && w4.abs() <= 1e-8
                && h.portfolio_weight.is_finite()
            {
                s5_gross += h.portfolio_weight.abs();
            }
        }
    }
    let s3_gross = (snap.s3_gross_weight.abs() - tradfi_s3_leak).max(0.0);

    let top_positions: Vec<PortfolioDigestPositionItem> = held
        .iter()
        .take(5)
        .map(|h| {
            let tag = primary_sleeve_tag(
                &h.symbol,
                h.s1_weight_contrib,
                h.s2_weight_contrib,
                h.s3_weight_contrib,
                h.s4_weight_contrib,
                0.0,
            );
            let final_tag = if tag == "None"
                && (is_hip3_tradfi_coin(&h.coin) || is_hip3_tradfi_coin(&h.symbol))
            {
                "S5 TradFi"
            } else {
                tag
            };
            PortfolioDigestPositionItem {
                symbol: h.symbol.clone(),
                side: h.side.clone(),
                unrealized_pnl_usdc: h.unrealized_pnl_usdc,
                unrealized_pnl_pct: h.unrealized_pnl_pct,
                sleeve_tag: final_tag.to_string(),
            }
        })
        .collect();

    let digest = PortfolioDigestAlert {
        scheduled_slot: slot_opt.map(str::to_string),
        total_equity_usdc: snap.total_equity_usdc,
        uncapped_equity_usdc: snap.uncapped_equity_usdc,
        available_cash_usdc: snap.available_cash_usdc,
        reserved_cash_usdc: snap.reserved_order_cash_usdc,
        committed_notional_usdc: snap.committed_notional_usdc,
        unrealized_pnl_usdc: upnl,
        daily_pnl_usdc: pnl.daily.net_pnl_usdc,
        daily_return_pct: pnl.daily.return_pct,
        weekly_pnl_usdc: pnl.weekly.net_pnl_usdc,
        weekly_return_pct: pnl.weekly.return_pct,
        ytd_pnl_usdc: pnl.ytd.net_pnl_usdc,
        ytd_return_pct: pnl.ytd.return_pct,
        gross_leverage_x: snap.gross_leverage_x,
        net_leverage_x: snap.net_leverage_x,
        drawdown_pct: dd_status.drawdown_pct,
        drawdown_tier,
        run_mode: cfg.trading_run_mode().as_str().to_string(),
        market_regime: snap.market_regime_label.clone(),
        crypto_open,
        crypto_cap,
        tradfi_open,
        tradfi_cap,
        working_orders: ordered.len().max(snap.working_order_count.max(0) as usize),
        s1_gross_weight: snap.s1_gross_weight,
        s2_gross_weight: snap.s2_gross_weight,
        s3_gross_weight: s3_gross,
        s4_gross_weight: snap.s4_gross_weight,
        s5_gross_weight: s5_gross,
        top_positions,
        timestamp_ms: now,
        ctx: Some(ctx),
    };

    let html = format_portfolio_digest_html(&digest);
    let mut payload = serde_json::to_value(&digest).ok();
    if let (Some(slot), Some(Value::Object(ref mut map))) = (slot_opt, payload.as_mut()) {
        map.insert("digest_slot".to_string(), json!(slot));
    }

    let engine = AlertEngine::new(db.clone());
    engine.dispatch_html_alert(event_type, "INFO", &html, payload)
}

/// Async version of `send_portfolio_digest(&DatabaseManager, Option<&str>)`.
pub async fn send_portfolio_digest_async(
    db: &DatabaseManager,
    scheduled_slot: Option<&str>,
) -> Result<AlertDispatchResult> {
    let db_clone = db.clone();
    let slot_owned = scheduled_slot.map(str::to_string);
    tokio::task::spawn_blocking(move || send_portfolio_digest(&db_clone, slot_owned.as_deref()))
        .await
        .map_err(|e| AegisError::Alert(format!("send_portfolio_digest_async join failed: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_core::OrderSide;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;

    static DEDUP_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn spawn_mock_telegram_server(
        expected_requests: usize,
        response_status: &'static str,
        response_body: &'static str,
    ) -> (String, Arc<AtomicUsize>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let count_cl = Arc::clone(&count);
        let handle = thread::spawn(move || {
            for _ in 0..expected_requests {
                if let Ok((mut stream, _)) = listener.accept() {
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf);
                    count_cl.fetch_add(1, Ordering::SeqCst);
                    let resp = format!(
                        "HTTP/1.1 {response_status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                        response_body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes());
                }
            }
        });
        (format!("http://{addr}"), count, handle)
    }

    #[test]
    fn test_alert_event_gating_rules() {
        let def_cfg = ConfigMap::from_defaults();
        assert!(!is_alert_event_enabled(&def_cfg, "WORKING_ORDER_RESERVED"));
        assert!(is_alert_event_enabled(&def_cfg, "ORDER_FILLED_OPEN"));
        assert!(is_alert_event_enabled(&def_cfg, "PARTIAL_TP_1R"));
        assert!(is_alert_event_enabled(&def_cfg, "POSITION_CLOSED"));
        assert!(is_alert_event_enabled(&def_cfg, "POSITION_CLOSED_COOLDOWN"));
        assert!(is_alert_event_enabled(&def_cfg, "PORTFOLIO_DIGEST"));
        assert!(is_alert_event_enabled(&def_cfg, "PORTFOLIO_DIGEST_MANUAL"));
        assert!(is_alert_event_enabled(&def_cfg, "SYSTEM_TEST_ALERT"));
        assert!(is_alert_event_enabled(&def_cfg, "RUIN_HALT"));
        assert!(is_alert_event_enabled(&def_cfg, "EMERGENCY_HALT"));
        assert!(is_alert_event_enabled(&def_cfg, "DRAWDOWN_TIER_CHANGED"));
        assert!(is_alert_event_enabled(&def_cfg, "DAILY_DRAWDOWN_HALT"));
        assert!(is_alert_event_enabled(&def_cfg, "S5_DD_BRAKE"));
        assert!(is_alert_event_enabled(&def_cfg, "S5_DRAWDOWN_BRAKE"));
        assert!(is_alert_event_enabled(
            &def_cfg,
            "PRIORITY_MONITOR_UNMONITORED"
        ));
        assert!(is_alert_event_enabled(&def_cfg, "CAP_EPOCH_WARNING"));

        // Disable all toggleable categories -> critical halts & manual triggers stay true
        let mut muted_cfg = def_cfg;
        muted_cfg.insert("alert_on_working_order", "false");
        muted_cfg.insert("alert_on_open_fill", "false");
        muted_cfg.insert("alert_on_partial_tp", "false");
        muted_cfg.insert("alert_on_position_close", "false");
        muted_cfg.insert("alert_on_risk_events", "false");
        muted_cfg.insert("alert_digest_enabled", "false");

        assert!(!is_alert_event_enabled(&muted_cfg, "ORDER_FILLED_OPEN"));
        assert!(!is_alert_event_enabled(&muted_cfg, "PARTIAL_TP_1R"));
        assert!(!is_alert_event_enabled(&muted_cfg, "POSITION_CLOSED"));
        assert!(!is_alert_event_enabled(
            &muted_cfg,
            "POSITION_CLOSED_COOLDOWN"
        ));
        assert!(!is_alert_event_enabled(&muted_cfg, "PORTFOLIO_DIGEST"));
        assert!(!is_alert_event_enabled(&muted_cfg, "DRAWDOWN_TIER_CHANGED"));
        assert!(!is_alert_event_enabled(&muted_cfg, "DAILY_DRAWDOWN_HALT"));
        assert!(!is_alert_event_enabled(&muted_cfg, "S5_DD_BRAKE"));
        assert!(!is_alert_event_enabled(&muted_cfg, "S5_DRAWDOWN_BRAKE"));
        assert!(!is_alert_event_enabled(
            &muted_cfg,
            "PRIORITY_MONITOR_UNMONITORED"
        ));
        assert!(!is_alert_event_enabled(&muted_cfg, "RUN_MODE_CHANGED"));
        assert!(!is_alert_event_enabled(&muted_cfg, "CAP_EPOCH_WARNING"));

        assert!(is_alert_event_enabled(&muted_cfg, "RUIN_HALT"));
        assert!(is_alert_event_enabled(&muted_cfg, "EMERGENCY_HALT"));
        assert!(is_alert_event_enabled(&muted_cfg, "SYSTEM_TEST_ALERT"));
        assert!(is_alert_event_enabled(
            &muted_cfg,
            "PORTFOLIO_DIGEST_MANUAL"
        ));

        muted_cfg.insert("alert_on_working_order", "true");
        assert!(is_alert_event_enabled(&muted_cfg, "WORKING_ORDER_RESERVED"));
    }

    #[test]
    fn test_should_disable_notification_rules() {
        let def_cfg = ConfigMap::from_defaults();
        // Winning AND losing closes are ALWAYS audible (disable_notification = false)
        assert!(!should_disable_notification(
            &def_cfg,
            "POSITION_CLOSED",
            "INFO"
        ));
        assert!(!should_disable_notification(
            &def_cfg,
            "POSITION_CLOSED_COOLDOWN",
            "INFO"
        ));
        assert!(!should_disable_notification(
            &def_cfg,
            "POSITION_CLOSED_COOLDOWN",
            "WARNING"
        ));

        // WARNING / CRITICAL / ERROR are ALWAYS audible
        assert!(!should_disable_notification(
            &def_cfg,
            "DRAWDOWN_TIER_CHANGED",
            "WARNING"
        ));
        assert!(!should_disable_notification(
            &def_cfg,
            "RUIN_HALT",
            "CRITICAL"
        ));
        assert!(!should_disable_notification(
            &def_cfg,
            "ORDER_FILLED_OPEN",
            "ERROR"
        ));

        // Routine INFO follows alert_silent_info (default true)
        assert!(should_disable_notification(
            &def_cfg,
            "ORDER_FILLED_OPEN",
            "INFO"
        ));
        assert!(should_disable_notification(
            &def_cfg,
            "PORTFOLIO_DIGEST",
            "INFO"
        ));

        let mut audible_cfg = def_cfg;
        audible_cfg.insert("alert_silent_info", "false");
        assert!(!should_disable_notification(
            &audible_cfg,
            "ORDER_FILLED_OPEN",
            "INFO"
        ));
        assert!(!should_disable_notification(
            &audible_cfg,
            "PORTFOLIO_DIGEST",
            "INFO"
        ));
    }

    #[test]
    fn test_resolve_telegram_thread_id_routing_and_fallback() {
        let empty = ConfigMap::from_defaults();
        assert_eq!(
            resolve_telegram_thread_id(&empty, "ORDER_FILLED_OPEN"),
            None
        );

        let mut fallback_only = empty.clone();
        fallback_only.insert("telegram_thread_id", "100");
        assert_eq!(
            resolve_telegram_thread_id(&fallback_only, "ORDER_FILLED_OPEN"),
            Some(100)
        );
        assert_eq!(
            resolve_telegram_thread_id(&fallback_only, "RUIN_HALT"),
            Some(100)
        );
        assert_eq!(
            resolve_telegram_thread_id(&fallback_only, "PORTFOLIO_DIGEST"),
            Some(100)
        );

        let mut routed = fallback_only;
        routed.insert("telegram_thread_trades", "201");
        routed.insert("telegram_thread_risk", "301");
        routed.insert("telegram_thread_digest", "401");

        assert_eq!(
            resolve_telegram_thread_id(&routed, "WORKING_ORDER_RESERVED"),
            Some(201)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "ORDER_FILLED_OPEN"),
            Some(201)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "PARTIAL_TP_1R"),
            Some(201)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "POSITION_CLOSED_COOLDOWN"),
            Some(201)
        );

        assert_eq!(resolve_telegram_thread_id(&routed, "RUIN_HALT"), Some(301));
        assert_eq!(
            resolve_telegram_thread_id(&routed, "EMERGENCY_HALT"),
            Some(301)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "RUN_MODE_CHANGED"),
            Some(301)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "DRAWDOWN_TIER_CHANGED"),
            Some(301)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "DAILY_DRAWDOWN_HALT"),
            Some(301)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "S5_DD_BRAKE"),
            Some(301)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "S5_DRAWDOWN_BRAKE"),
            Some(301)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "AUTO_DELEVERAGE_RISK_CAP"),
            Some(301)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "PRIORITY_MONITOR_UNMONITORED"),
            Some(301)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "CAP_EPOCH_WARNING"),
            Some(301)
        );

        assert_eq!(
            resolve_telegram_thread_id(&routed, "PORTFOLIO_DIGEST"),
            Some(401)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "PORTFOLIO_DIGEST_MANUAL"),
            Some(401)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "SYSTEM_TEST_ALERT"),
            Some(401)
        );
        assert_eq!(
            resolve_telegram_thread_id(&routed, "CUTOVER_RECONCILED"),
            Some(401)
        );

        assert_eq!(
            resolve_telegram_thread_id(&routed, "CUSTOM_EVENT"),
            Some(100)
        );

        // Zero / non-numeric thread IDs are ignored safely
        routed.insert("telegram_thread_trades", "0");
        assert_eq!(
            resolve_telegram_thread_id(&routed, "ORDER_FILLED_OPEN"),
            Some(100)
        );
    }

    #[test]
    fn test_dedup_exempt_events() {
        assert!(is_dedup_exempt_event(&normalize_alert_event_type(
            "SYSTEM_TEST_ALERT"
        )));
        assert!(is_dedup_exempt_event(&normalize_alert_event_type(
            "portfolio_digest_manual"
        )));
        assert!(!is_dedup_exempt_event(&normalize_alert_event_type(
            "PORTFOLIO_DIGEST"
        )));
    }

    #[test]
    fn test_extract_asset_symbol_and_dedup_key() {
        let closed = PositionClosedAlert {
            symbol: "MET-USDC".to_string(),
            side: OrderSide::Short,
            exit_reason: "PROTECTIVE_STOP_EXIT (mark=0.1753, stop=0.1726)".to_string(),
            entry_price: 0.1660,
            exit_price: 0.1753,
            filled_qty: 799.0,
            realized_pnl_usdc: -7.43,
            available_cash_usdc: 910.42,
            cooldown_type: Some("STOP_OUT".to_string()),
            cooldown_seconds: 1800,
            timestamp_ms: 1795053912000,
            ..Default::default()
        };
        let html = format_position_closed_html(&closed);
        let payload = serde_json::to_value(&closed).ok();

        assert_eq!(
            extract_asset_symbol_from_alert(&html, None),
            Some("MET-USDC".to_string())
        );
        assert_eq!(
            extract_asset_symbol_from_alert("plain message", payload.as_ref()),
            Some("MET-USDC".to_string())
        );
        let k_cd = compute_alert_dedup_key("POSITION_CLOSED_COOLDOWN", &html, payload.as_ref());
        let k_cl = compute_alert_dedup_key("POSITION_CLOSED", &html, payload.as_ref());
        assert_eq!(k_cd, k_cl);
        assert!(k_cd.starts_with("POSITION_CLOSED::ASSET::MET-USDC::SHORT::"));

        // Distinct close (different entry/qty or position_id) produces a distinct dedup key
        let mut closed_other = closed.clone();
        closed_other.entry_price = 0.2100;
        let other_payload = serde_json::to_value(&closed_other).ok();
        let k_other = compute_alert_dedup_key("POSITION_CLOSED", &html, other_payload.as_ref());
        assert_ne!(k_cd, k_other);
    }

    #[test]
    fn test_in_memory_and_db_alert_deduplication_post_send_and_skip_exclusion() {
        let _guard = DEDUP_TEST_LOCK.lock();
        clear_alert_dedup_cache_for_tests();
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let engine = AlertEngine::new(db.clone());

        let closed = PositionClosedAlert {
            symbol: "HYPE-USDC".to_string(),
            side: OrderSide::Short,
            exit_reason: "PROTECTIVE_STOP_EXIT".to_string(),
            entry_price: 39.20,
            exit_price: 41.32,
            filled_qty: 3.31,
            realized_pnl_usdc: -7.02,
            available_cash_usdc: 910.42,
            cooldown_type: Some("STOP_OUT".to_string()),
            cooldown_seconds: 1800,
            timestamp_ms: now_ms(),
            ..Default::default()
        };

        // SKIPPED dispatches (unconfigured credentials) must NOT record in dedup cache or suppress future alerts
        let skipped1 = engine.notify_position_closed(&closed);
        assert_eq!(skipped1.status, "SKIPPED");
        let skipped2 = engine.notify_position_closed(&closed);
        assert_eq!(skipped2.status, "SKIPPED");

        // Now configure mock Telegram server and dispatch -> DELIVERED records dedup AFTER send
        let (base_url, calls, srv_handle) =
            spawn_mock_telegram_server(3, "200 OK", "{\"ok\":true,\"result\":{}}");
        db.set_config_value("telegram_api_base_url", &base_url, None)
            .unwrap();
        db.set_config_value("telegram_bot_token", "123456:TOKEN", None)
            .unwrap();
        db.set_config_value("telegram_chat_id", "999888777", None)
            .unwrap();

        let delivered = engine.notify_position_closed(&closed);
        assert_eq!(delivered.status, "DELIVERED");

        // Immediate duplicate within 5m is suppressed in-memory (including synonymous POSITION_CLOSED)
        let dup_in_mem = engine.notify_position_closed(&closed);
        assert_eq!(dup_in_mem.status, "SUPPRESSED_DUPLICATE");
        let dup_synonym = engine.dispatch_html_alert(
            "POSITION_CLOSED",
            "WARNING",
            &format_position_closed_html(&closed),
            serde_json::to_value(&closed).ok(),
        );
        assert_eq!(dup_synonym.status, "SUPPRESSED_DUPLICATE");

        // Distinct position close on the same symbol is NOT suppressed
        let mut distinct = closed.clone();
        distinct.entry_price = 42.00;
        let distinct_res = engine.notify_position_closed(&distinct);
        assert_eq!(distinct_res.status, "DELIVERED");

        // Clear in-memory cache (simulating restart) -> DB DELIVERED row suppresses duplicate
        clear_alert_dedup_cache_for_tests();
        let dup_from_db = engine.notify_position_closed(&closed);
        assert_eq!(dup_from_db.status, "SUPPRESSED_DUPLICATE");

        // SYSTEM_TEST_ALERT is never suppressed by deduplication
        let test1 = engine.send_test_alert();
        assert_eq!(test1.status, "DELIVERED");
        let _ = srv_handle.join();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn test_db_cache_warming_preserves_original_created_at_ms_and_caps_2048() {
        let _guard = DEDUP_TEST_LOCK.lock();
        clear_alert_dedup_cache_for_tests();
        let db = DatabaseManager::new_isolated_test(None).unwrap();

        let msg = "<b>Asset:</b> <code>SOL-USDC</code>";
        let payload = json!({ "symbol": "SOL-USDC" });
        let old_ts = now_ms() - 295_000; // 295s old
        let mut conn = db.get_conn().unwrap();
        conn.exec_drop(
            r#"INSERT INTO alert_queue
               (provider, event_type, severity, message, payload_json, status, attempts, next_retry_ms, created_at_ms, updated_at_ms)
               VALUES ('telegram', 'ORDER_FILLED_OPEN', 'INFO', :msg, :pay, 'DELIVERED', 1, :ts, :ts, :ts)"#,
            params! {
                "msg" => msg,
                "pay" => payload.to_string(),
                "ts" => old_ts,
            },
        )
        .unwrap();

        // Within 300s window -> true, and warms cache with `old_ts` (NOT `now_ms()`)
        assert!(is_duplicate_alert_within_window(
            &db,
            "ORDER_FILLED_OPEN",
            msg,
            Some(&payload),
            300_000
        ));
        // Within 290s window -> false (proves cache retained `old_ts` rather than extending to `now_ms()`)
        assert!(!is_duplicate_alert_within_window(
            &db,
            "ORDER_FILLED_OPEN",
            msg,
            Some(&payload),
            290_000
        ));

        // Cache never exceeds MAX_PROCESS_ALERT_DEDUP_ENTRIES (2048)
        for i in 0..2150 {
            let sym = format!("CAP{i}-USDC");
            record_alert_dedup_timestamp_with_ts(
                "ORDER_FILLED_OPEN",
                &format!("<b>Asset:</b> <code>{sym}</code>"),
                Some(&json!({ "symbol": sym })),
                now_ms(),
                300_000,
            );
        }
        assert!(alert_dedup_cache_len_for_tests() <= MAX_PROCESS_ALERT_DEDUP_ENTRIES);
        clear_alert_dedup_cache_for_tests();
    }

    #[test]
    fn test_send_alert_always_escapes_html_and_never_overwrites_chat_id() {
        let _guard = DEDUP_TEST_LOCK.lock();
        clear_alert_dedup_cache_for_tests();
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let (base_url, calls, srv_handle) =
            spawn_mock_telegram_server(1, "200 OK", "{\"ok\":true,\"result\":{}}");

        db.set_config_value("telegram_api_base_url", &base_url, None)
            .unwrap();
        db.set_config_value("telegram_bot_token", "123456:TOKEN", None)
            .unwrap();
        db.set_config_value("telegram_chat_id", "555444333", None)
            .unwrap();

        let engine = AlertEngine::new(db.clone());
        let res = engine.send_alert(
            "TEST <ALERT>",
            "<b>AEGIS v2.0</b> <script>alert('xss')</script>",
            "WARNING",
            None,
        );
        assert_eq!(res.status, "DELIVERED");
        assert!(!res.html_message.contains("<script>"));
        assert!(res.html_message.contains("&lt;script&gt;"));
        assert_eq!(
            db.load_config().unwrap().get_str("telegram_chat_id", ""),
            "555444333"
        );
        let _ = srv_handle.join();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_empty_telegram_chat_id_never_auto_discovers_or_persists() {
        let _guard = DEDUP_TEST_LOCK.lock();
        clear_alert_dedup_cache_for_tests();
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();

        db.set_config_value("telegram_api_base_url", &format!("http://{addr}"), None)
            .unwrap();
        db.set_config_value("telegram_bot_token", "123456:TOKEN", None)
            .unwrap();
        db.set_config_value("telegram_chat_id", "", None).unwrap();

        let engine = AlertEngine::new(db.clone());
        let res = engine.send_test_alert();
        assert_eq!(res.status, "ERROR");
        assert!(!res.telegram_sent);
        assert!(!res.queued_for_retry);
        assert_eq!(
            db.load_config().unwrap().get_str("telegram_chat_id", ""),
            ""
        );
        assert!(
            listener.accept().is_err(),
            "AlertEngine must not issue /getUpdates or any outbound request when telegram_chat_id is empty"
        );
    }

    #[test]
    fn test_r14_l14_dispatch_html_alert_atomic_insert_sets_retry_and_dispatched_at_ms() {
        use aegis_test_support::mock_http::{MockHttpResponse, MockHttpServer};

        let _guard = DEDUP_TEST_LOCK.lock();
        clear_alert_dedup_cache_for_tests();
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let tg_srv = MockHttpServer::start_scripted([
            MockHttpResponse::ok_json(&json!({ "ok": true, "result": {} })),
            MockHttpResponse::json(503, &json!({ "ok": false, "description": "unavailable" })),
        ]);

        db.set_config_value("alert_provider", "telegram", None)
            .unwrap();
        db.set_config_value("telegram_api_base_url", &tg_srv.base_url(), None)
            .unwrap();
        db.set_config_value("telegram_bot_token", "123456:TOKEN", None)
            .unwrap();
        db.set_config_value("telegram_chat_id", "999888777", None)
            .unwrap();

        let engine = AlertEngine::new(db.clone());
        let res_ok = engine.dispatch_html_alert(
            "ORDER_FILLED_OPEN",
            "INFO",
            "<b>Asset:</b> <code>SOL-USDC</code>",
            Some(json!({ "symbol": "SOL-USDC" })),
        );
        assert_eq!(res_ok.status, "DELIVERED");
        let qid_ok = res_ok.alert_queue_id.expect("alert_queue_id must be set");
        assert!(db
            .get_alert_queue_dispatched_at_ms(qid_ok)
            .unwrap()
            .is_some());
        assert_eq!(engine.delivery_counters.delivered_count(), 1);

        let res_err = engine.dispatch_html_alert(
            "ORDER_FILLED_OPEN",
            "INFO",
            "<b>Asset:</b> <code>ETH-USDC</code>",
            Some(json!({ "symbol": "ETH-USDC" })),
        );
        assert_eq!(res_err.status, "ERROR");
        assert!(res_err.queued_for_retry);
        let qid_err = res_err.alert_queue_id.expect("alert_queue_id must be set");
        assert_eq!(db.get_alert_queue_dispatched_at_ms(qid_err).unwrap(), None);

        let rows = db.list_recent_alerts(10).unwrap();
        let row_ok = rows.iter().find(|r| r.id == qid_ok).unwrap();
        assert_eq!(row_ok.status, "DELIVERED");
        assert_eq!(row_ok.attempts, 1);
        assert_eq!(
            row_ok
                .payload_json
                .as_ref()
                .and_then(|v| v.get("_delivery"))
                .and_then(|d| d.get("telegram_sent"))
                .and_then(Value::as_bool),
            Some(true)
        );

        let row_err = rows.iter().find(|r| r.id == qid_err).unwrap();
        assert_eq!(row_err.status, "PENDING");
        assert_eq!(row_err.attempts, 1);
        assert!(row_err.next_retry_ms >= row_err.created_at_ms + 900);
    }

    #[test]
    fn test_v312_gating_digest_slot_and_routing_integration() {
        use aegis_test_support::mock_http::MockHttpServer;

        let _guard = DEDUP_TEST_LOCK.lock();
        clear_alert_dedup_cache_for_tests();
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let tg_srv = MockHttpServer::start_static(200, &json!({ "ok": true, "result": {} }));

        db.set_config_value("alert_provider", "telegram", None)
            .unwrap();
        db.set_config_value("telegram_api_base_url", &tg_srv.base_url(), None)
            .unwrap();
        db.set_config_value("telegram_bot_token", "123456:TOKEN", None)
            .unwrap();
        db.set_config_value("telegram_chat_id", "999888777", None)
            .unwrap();
        db.set_config_value("telegram_thread_digest", "404", None)
            .unwrap();
        db.set_config_value("alert_instance_label", "SANDBOX", None)
            .unwrap();

        // Disabled WORKING_ORDER_RESERVED is skipped in both enqueue and dispatch
        let engine = AlertEngine::new(db.clone());
        let qid_disabled = engine
            .enqueue_html_alert("WORKING_ORDER_RESERVED", "INFO", "<b>Test</b>", None)
            .unwrap();
        assert_eq!(qid_disabled, 0);

        // Scheduled digest dispatches into thread 404 silently and blocks duplicate slot
        let d1 = send_portfolio_digest(&db, Some("2026-12-22@08"));
        assert_eq!(d1.status, "DELIVERED");
        assert!(has_recent_digest_slot(&db, "2026-12-22@08"));
        let d2 = send_portfolio_digest(&db, Some("2026-12-22@08"));
        assert_eq!(d2.status, "SUPPRESSED_DUPLICATE");

        // Manual digest bypasses slot & dedup
        let m1 = send_portfolio_digest(&db, None);
        let m2 = send_portfolio_digest(&db, None);
        assert_eq!(m1.status, "DELIVERED");
        assert_eq!(m2.status, "DELIVERED");
        assert!(m1.html_message.contains("SANDBOX"));

        let reqs = tg_srv.requests();
        assert_eq!(reqs.len(), 3);
        for req in &reqs {
            assert_eq!(req.json_body["message_thread_id"], 404);
            assert_eq!(req.json_body["disable_notification"], true);
        }
    }
}
