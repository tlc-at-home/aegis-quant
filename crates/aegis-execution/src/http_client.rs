//! Shared Hyperliquid `/info` & `/exchange` HTTP client, host-keyed REST weight governor,
//! tiered request options, and SSRF/MITM endpoint validator (`aegis-execution::http_client`).

use crate::signing::{
    bump_nonce_high_water, next_monotonic_nonce, sign_l1_action, CancelAction, CancelWire,
    OrderAction, OrderWire, TwapCancelAction, TwapOrderAction, TwapWire, UpdateLeverageAction,
    HL_EXCHANGE_OPTIMAL_BATCH_CHUNK,
};
use aegis_core::{
    now_ms, parse_hl_f64_opt, parse_hl_i64_opt, parse_hl_u64_opt, round_dp, AegisError, ConfigMap,
    ExchangeAsset, ExecutionMode, PaperMarketDataSource, Result, L2_DEPTH_BAND_PCT,
};
use aegis_db::DatabaseManager;
use parking_lot::Mutex;
use rand::Rng;
use reqwest::blocking::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

pub const HYPERLIQUID_INFO_URL: &str = "https://api.hyperliquid.xyz/info";
pub const HYPERLIQUID_EXCHANGE_URL: &str = "https://api.hyperliquid.xyz/exchange";
pub const HYPERLIQUID_TESTNET_INFO_URL: &str = "https://api.hyperliquid-testnet.xyz/info";
pub const HYPERLIQUID_TESTNET_EXCHANGE_URL: &str = "https://api.hyperliquid-testnet.xyz/exchange";

pub const DEFAULT_HL_REST_WEIGHT_LIMIT_PER_MIN: u32 = 900;
pub const MIN_HL_REST_WEIGHT_LIMIT_PER_MIN: u32 = 300;
pub const MAX_HL_REST_WEIGHT_LIMIT_PER_MIN: u32 = 1_150;
pub const HL_REST_BURST_ALLOWANCE: f64 = 150.0;
pub const HL_GOVERNOR_FLOOR_CRITICAL: f64 = 0.0;
pub const HL_GOVERNOR_FLOOR_HIGH: f64 = 150.0;
pub const HL_GOVERNOR_FLOOR_NORMAL: f64 = 300.0;
pub const HL_GOVERNOR_FLOOR_LOW: f64 = 450.0;

/// TTL (`15 minutes = 900_000 ms`) for verified cross-margin entries in `HyperliquidHttpClient::cross_margin_cache`.
pub const CROSS_MARGIN_CACHE_TTL_MS: i64 = 15 * 60 * 1_000;

static SHARED_BLOCKING_CLIENTS: OnceLock<Mutex<HashMap<(u64, bool), Client>>> = OnceLock::new();
static HOST_GOVERNORS: OnceLock<Mutex<HashMap<String, Arc<RestWeightGovernor>>>> = OnceLock::new();

fn fallback_client(timeout_sec: u64, no_proxy: bool) -> Client {
    let mut builder = Client::builder().timeout(Duration::from_secs(timeout_sec.max(1)));
    if no_proxy {
        builder = builder.no_proxy();
    }
    builder.build().unwrap_or_else(|_| Client::new())
}

/// Returns a process-wide cached `reqwest::blocking::Client` built on a dedicated OS thread
/// so dropping inside an async runtime (`#[tokio::test]` / Axum) never panics (`R14-H2`).
pub fn shared_blocking_client(timeout_sec: u64) -> Client {
    shared_blocking_client_opts(timeout_sec, false)
}

pub fn shared_blocking_client_opts(timeout_sec: u64, no_proxy: bool) -> Client {
    let t_sec = timeout_sec.max(1);
    let cache = SHARED_BLOCKING_CLIENTS.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(existing) = cache.lock().get(&(t_sec, no_proxy)).cloned() {
        return existing;
    }
    let client = std::thread::Builder::new()
        .name("hl-http-init".into())
        .spawn(move || fallback_client(t_sec, no_proxy))
        .ok()
        .and_then(|h| h.join().ok())
        .unwrap_or_else(|| fallback_client(t_sec, no_proxy));
    let mut guard = cache.lock();
    guard
        .entry((t_sec, no_proxy))
        .or_insert_with(|| client.clone());
    client
}

/// Priority lane for Hyperliquid REST weight budgeting (`R14-H4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RequestPriority {
    Critical,
    High,
    Normal,
    Low,
}

impl RequestPriority {
    /// Minimum remaining token budget required before permitting a request in this lane.
    #[inline]
    pub const fn floor(self) -> f64 {
        match self {
            Self::Critical => HL_GOVERNOR_FLOOR_CRITICAL,
            Self::High => HL_GOVERNOR_FLOOR_HIGH,
            Self::Normal => HL_GOVERNOR_FLOOR_NORMAL,
            Self::Low => HL_GOVERNOR_FLOOR_LOW,
        }
    }
}

/// Tiered HTTP execution parameters for Hyperliquid endpoints (`R14-H2`, `R14-H4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestOptions {
    pub timeout_sec: u64,
    pub max_retries: usize,
    pub max_retry_sleep_ms: u64,
    pub priority: RequestPriority,
    pub blocking_pace: bool,
}

impl RequestOptions {
    /// Fast surveillance lane (`<= 2s` timeout, 1 retry, `<= 300ms` backoff, `High` priority).
    pub const fn surveillance() -> Self {
        Self {
            timeout_sec: 2,
            max_retries: 1,
            max_retry_sleep_ms: 300,
            priority: RequestPriority::High,
            blocking_pace: false,
        }
    }

    /// Critical surveillance lane (stop-exit reads: `<= 2s` timeout, `Critical` priority).
    pub const fn surveillance_critical() -> Self {
        Self {
            timeout_sec: 2,
            max_retries: 1,
            max_retry_sleep_ms: 300,
            priority: RequestPriority::Critical,
            blocking_pace: false,
        }
    }

    /// Exchange mutation lane (`/exchange`: `5s` timeout, `0` HTTP retries, `Critical` priority).
    pub const fn exchange_action() -> Self {
        Self {
            timeout_sec: 5,
            max_retries: 0,
            max_retry_sleep_ms: 0,
            priority: RequestPriority::Critical,
            blocking_pace: false,
        }
    }

    /// Background reconciler / sync lane (`8s` timeout, up to 2 retries, `<= 2000ms` backoff, `Normal` priority).
    pub const fn background_sync() -> Self {
        Self {
            timeout_sec: 8,
            max_retries: 2,
            max_retry_sleep_ms: 2_000,
            priority: RequestPriority::Normal,
            blocking_pace: false,
        }
    }

    /// Sheddable background lane (`8s` timeout, `Low` priority; shed immediately when below budget).
    pub const fn low_priority_sync() -> Self {
        Self {
            timeout_sec: 8,
            max_retries: 2,
            max_retry_sleep_ms: 2_000,
            priority: RequestPriority::Low,
            blocking_pace: false,
        }
    }

    /// Blocking-paced historical backfill lane (`12s` timeout, 4 retries, `Normal` priority, paces under governor instead of shedding).
    pub const fn historical_backfill() -> Self {
        Self {
            timeout_sec: 12,
            max_retries: 4,
            max_retry_sleep_ms: 5_000,
            priority: RequestPriority::Normal,
            blocking_pace: true,
        }
    }

    pub const fn with_priority(mut self, priority: RequestPriority) -> Self {
        self.priority = priority;
        self
    }

    pub const fn with_timeout_sec(mut self, timeout_sec: u64) -> Self {
        self.timeout_sec = if timeout_sec == 0 { 1 } else { timeout_sec };
        self
    }

    pub const fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub const fn with_blocking_pace(mut self, blocking_pace: bool) -> Self {
        self.blocking_pace = blocking_pace;
        self
    }
}

impl Default for RequestOptions {
    fn default() -> Self {
        Self::background_sync()
    }
}

#[derive(Debug)]
struct GovernorBucket {
    limit_per_min: u32,
    capacity: f64,
    tokens: f64,
    last_refill: Instant,
    rate_limited_until: Option<Instant>,
}

impl GovernorBucket {
    fn new(limit_per_min: u32, now: Instant) -> Self {
        let clamped = limit_per_min.clamp(
            MIN_HL_REST_WEIGHT_LIMIT_PER_MIN,
            MAX_HL_REST_WEIGHT_LIMIT_PER_MIN,
        );
        let cap = Self::compute_capacity(clamped);
        Self {
            limit_per_min: clamped,
            capacity: cap,
            tokens: cap,
            last_refill: now,
            rate_limited_until: None,
        }
    }

    #[inline]
    fn compute_capacity(limit_per_min: u32) -> f64 {
        (HL_GOVERNOR_FLOOR_LOW + HL_REST_BURST_ALLOWANCE).min(limit_per_min as f64)
    }

    #[inline]
    fn refill_rate_per_sec(&self) -> f64 {
        (self.limit_per_min as f64 / 60.0).max(1.0)
    }

    fn refill(&mut self, now: Instant) {
        let elapsed_secs = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        if elapsed_secs > 0.0 {
            self.tokens =
                (self.tokens + elapsed_secs * self.refill_rate_per_sec()).min(self.capacity);
            self.last_refill = now;
        }
        if let Some(until) = self.rate_limited_until {
            if now >= until {
                self.rate_limited_until = None;
            }
        }
    }

    fn update_limit(&mut self, limit_per_min: u32) {
        let clamped = limit_per_min.clamp(
            MIN_HL_REST_WEIGHT_LIMIT_PER_MIN,
            MAX_HL_REST_WEIGHT_LIMIT_PER_MIN,
        );
        if clamped != self.limit_per_min {
            self.limit_per_min = clamped;
            self.capacity = Self::compute_capacity(clamped);
            self.tokens = self.tokens.min(self.capacity);
        }
    }
}

/// Host-keyed Hyperliquid REST weight token-bucket governor with 4 priority lanes (`R14-H4`).
///
/// Auto-bypassed on loopback hosts (`127.0.0.1`, `localhost`, `[::1]`) unless explicitly
/// constructed via [`RestWeightGovernor::new_enforced`].
#[derive(Debug)]
pub struct RestWeightGovernor {
    bucket: Mutex<GovernorBucket>,
}

impl RestWeightGovernor {
    /// Creates an actively enforced governor for unit tests or remote hosts.
    pub fn new_enforced(limit_per_min: u32) -> Self {
        Self {
            bucket: Mutex::new(GovernorBucket::new(limit_per_min, Instant::now())),
        }
    }

    /// Returns `true` when `host` is a local loopback hostname/address.
    pub fn is_loopback_host(host: &str) -> bool {
        matches!(
            host.trim().to_ascii_lowercase().as_str(),
            "127.0.0.1" | "localhost" | "[::1]" | "::1"
        )
    }

    /// Extracts the normalized authority host from an HTTP(S) URL.
    pub fn extract_url_host(url: &str) -> String {
        let trimmed = url.trim();
        let rest = trimmed
            .strip_prefix("https://")
            .or_else(|| trimmed.strip_prefix("http://"))
            .unwrap_or(trimmed);
        let authority = rest.split('/').next().unwrap_or("");
        if authority.starts_with('[') {
            authority
                .split(']')
                .next()
                .map(|h| format!("{h}]"))
                .unwrap_or_default()
                .to_ascii_lowercase()
        } else {
            authority
                .split(':')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
        }
    }

    /// Returns the shared host-keyed governor for `url`, or `None` for loopback hosts.
    pub fn for_url(url: &str, limit_per_min: u32) -> Option<Arc<Self>> {
        let host = Self::extract_url_host(url);
        if host.is_empty() || Self::is_loopback_host(&host) {
            return None;
        }
        let registry = HOST_GOVERNORS.get_or_init(|| Mutex::new(HashMap::new()));
        let mut guard = registry.lock();
        if let Some(existing) = guard.get(&host) {
            existing.set_limit_per_min(limit_per_min);
            return Some(Arc::clone(existing));
        }
        let gov = Arc::new(Self::new_enforced(limit_per_min));
        guard.insert(host, Arc::clone(&gov));
        Some(gov)
    }

    pub fn set_limit_per_min(&self, limit_per_min: u32) {
        self.bucket.lock().update_limit(limit_per_min);
    }

    /// Returns Hyperliquid's official base REST weight for the given URL and JSON body (`R14-H4`).
    pub fn base_weight_for_request(url: &str, payload: &Value) -> u32 {
        if !is_idempotent_info_url(url) {
            let batch_len = match payload.pointer("/action/type").and_then(Value::as_str) {
                Some("order") => payload
                    .pointer("/action/orders")
                    .and_then(Value::as_array)
                    .map_or(1, Vec::len),
                Some("cancel") => payload
                    .pointer("/action/cancels")
                    .and_then(Value::as_array)
                    .map_or(1, Vec::len),
                Some("batchModify") => payload
                    .pointer("/action/modifies")
                    .and_then(Value::as_array)
                    .map_or(1, Vec::len),
                _ => 1,
            };
            return 1 + (batch_len as u32 / 40);
        }

        match payload.get("type").and_then(Value::as_str).unwrap_or("") {
            "allMids"
            | "l2Book"
            | "clearinghouseState"
            | "spotClearinghouseState"
            | "orderStatus"
            | "exchangeStatus" => 2,
            "metaAndAssetCtxs" | "meta" | "perpDexs" | "frontendOpenOrders" | "openOrders"
            | "userFills" | "userFillsByTime" | "userFunding" | "fundingHistory"
            | "userAbstraction" | "portfolio" | "userVaultEquities" | "vaultDetails"
            | "candleSnapshot" | "userFees" | "extraAgents" | "activeAssetData"
            | "predictedFundings" => 20,
            _ => 20,
        }
    }

    /// Returns Hyperliquid's post-response variable item weight debit (`R14-H4`).
    pub fn variable_item_debit(payload: &Value, resp: &Value) -> u32 {
        let Some(items) = resp.as_array() else {
            return 0;
        };
        if items.is_empty() {
            return 0;
        }
        match payload.get("type").and_then(Value::as_str).unwrap_or("") {
            "candleSnapshot" => items.len().div_ceil(60) as u32,
            "userFills" | "userFillsByTime" | "userFunding" | "fundingHistory" => {
                items.len().div_ceil(20) as u32
            }
            _ => 0,
        }
    }

    /// Attempts non-blocking weight acquisition; on insufficiency returns `Err(estimated_wait_ms)`.
    pub fn try_acquire(
        &self,
        priority: RequestPriority,
        weight: u32,
    ) -> std::result::Result<(), u64> {
        let now = Instant::now();
        let mut guard = self.bucket.lock();
        guard.refill(now);

        if priority != RequestPriority::Critical {
            if let Some(until) = guard.rate_limited_until {
                if until > now {
                    let rem_ms = until.saturating_duration_since(now).as_millis() as u64;
                    return Err(rem_ms.max(1));
                }
            }
        }

        let floor = priority.floor();
        let cost = weight as f64;
        if guard.tokens - cost >= floor {
            guard.tokens -= cost;
            Ok(())
        } else {
            let deficit = (floor + cost - guard.tokens).max(0.0);
            let wait_ms = ((deficit / guard.refill_rate_per_sec()) * 1_000.0)
                .ceil()
                .max(1.0) as u64;
            Err(wait_ms)
        }
    }

    /// Acquires weight for a request, immediately shedding `Low` requests when constrained
    /// and allowing bounded waits for higher-priority lanes.
    pub fn acquire_for_request(&self, priority: RequestPriority, weight: u32) -> bool {
        match self.try_acquire(priority, weight) {
            Ok(()) => true,
            Err(wait_ms) => {
                let max_wait = match priority {
                    RequestPriority::Low => return false,
                    RequestPriority::Normal => 300,
                    RequestPriority::High => 150,
                    RequestPriority::Critical => 300,
                };
                if wait_ms > max_wait {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(wait_ms));
                self.try_acquire(priority, weight).is_ok()
            }
        }
    }

    /// Acquires weight for a backfill/batch request by pacing up to `max_total_wait_ms`
    /// in bounded sleeps rather than shedding immediately when tokens refill cleanly.
    pub fn acquire_for_request_blocking(
        &self,
        priority: RequestPriority,
        weight: u32,
        max_total_wait_ms: u64,
    ) -> bool {
        let deadline = Instant::now() + Duration::from_millis(max_total_wait_ms.max(1));
        loop {
            match self.try_acquire(priority, weight) {
                Ok(()) => return true,
                Err(wait_ms) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return false;
                    }
                    let remaining_ms = deadline.saturating_duration_since(now).as_millis() as u64;
                    let sleep_ms = wait_ms.min(1_000).min(remaining_ms).max(1);
                    std::thread::sleep(Duration::from_millis(sleep_ms));
                }
            }
        }
    }

    /// Debits additional post-response variable item weight (clamping floor to avoid starving Critical).
    pub fn record_post_response_debit(&self, extra_weight: u32) {
        if extra_weight == 0 {
            return;
        }
        let now = Instant::now();
        let mut guard = self.bucket.lock();
        guard.refill(now);
        guard.tokens = (guard.tokens - (extra_weight as f64)).max(-300.0);
    }

    /// Opens a host-wide cooldown gate for non-critical traffic upon HTTP 429 (`R14-H4`).
    pub fn on_rate_limited(&self, retry_after_ms: u64) {
        let now = Instant::now();
        let mut guard = self.bucket.lock();
        guard.refill(now);
        let gate_ms = retry_after_ms.clamp(250, 10_000);
        let target_until = now + Duration::from_millis(gate_ms);
        guard.rate_limited_until = Some(match guard.rate_limited_until {
            Some(prev) if prev > target_until => prev,
            _ => target_until,
        });
        guard.tokens = guard.tokens.min(HL_GOVERNOR_FLOOR_HIGH);
    }

    pub fn snapshot_tokens(&self) -> f64 {
        let now = Instant::now();
        let mut guard = self.bucket.lock();
        guard.refill(now);
        guard.tokens
    }

    pub fn rate_limited_remaining_ms(&self) -> u64 {
        let now = Instant::now();
        let mut guard = self.bucket.lock();
        guard.refill(now);
        guard
            .rate_limited_until
            .map(|until| until.saturating_duration_since(now).as_millis() as u64)
            .unwrap_or(0)
    }
}

/// Validates that a Hyperliquid endpoint URL uses `https://` and an allowlisted host.
/// Loopback hosts (`127.0.0.1`, `localhost`, `[::1]`) are permitted over `http://` or `https://`
/// for offline and local mock test servers.
pub fn validate_hyperliquid_endpoint_url(url: &str, cfg: &ConfigMap) -> bool {
    let trimmed = url.trim();
    let (is_https, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        tracing::warn!(
            url = trimmed,
            "Rejected Hyperliquid URL without http/https scheme"
        );
        return false;
    };

    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        tracing::warn!(
            url = trimmed,
            "Rejected Hyperliquid URL with invalid authority"
        );
        return false;
    }

    let host = if authority.starts_with('[') {
        authority
            .split(']')
            .next()
            .map(|h| format!("{h}]"))
            .unwrap_or_default()
            .to_ascii_lowercase()
    } else {
        authority
            .split(':')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
    };

    if host == "127.0.0.1" || host == "localhost" || host == "[::1]" {
        return true;
    }

    if !is_https {
        tracing::warn!(
            url = trimmed,
            host = %host,
            "Rejected non-HTTPS remote Hyperliquid endpoint URL"
        );
        return false;
    }

    let allowed_raw = cfg.get_str(
        "hyperliquid_allowed_hosts",
        "api.hyperliquid.xyz,api.hyperliquid-testnet.xyz",
    );
    let is_allowed = allowed_raw
        .split(',')
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .any(|allowed| allowed == host);

    if !is_allowed {
        tracing::warn!(
            url = trimmed,
            host = %host,
            "Rejected untrusted Hyperliquid endpoint host not in hyperliquid_allowed_hosts"
        );
    }
    is_allowed
}

/// Returns `true` when Hyperliquid requests should route to Testnet (strictly `execution_mode != LIVE`).
pub fn is_testnet_configured(cfg: &ConfigMap) -> bool {
    cfg.execution_mode() != ExecutionMode::Live
}

/// Returns `true` when public read-only market-data requests should route to Testnet:
/// - `LIVE` -> `false` (Mainnet)
/// - `TESTNET` -> `true` (Testnet)
/// - `PAPER` -> `cfg.paper_market_data_source() != PaperMarketDataSource::Mainnet`
pub fn is_market_data_testnet(cfg: &ConfigMap) -> bool {
    match cfg.execution_mode() {
        ExecutionMode::Live => false,
        ExecutionMode::Testnet => true,
        ExecutionMode::Paper => cfg.paper_market_data_source() != PaperMarketDataSource::Mainnet,
    }
}

fn is_loopback_http_url(url: &str) -> bool {
    let lower = url.trim().to_ascii_lowercase();
    lower.starts_with("http://127.0.0.1")
        || lower.starts_with("https://127.0.0.1")
        || lower.starts_with("http://localhost")
        || lower.starts_with("https://localhost")
        || lower.starts_with("http://[::1]")
        || lower.starts_with("https://[::1]")
}

/// Returns `true` when both resolved `/info` and `/exchange` endpoints point to loopback (`127.0.0.1`, `localhost`, `[::1]`).
pub(crate) fn endpoints_are_loopback(cfg: &ConfigMap) -> bool {
    is_loopback_http_url(&resolve_info_url(cfg)) && is_loopback_http_url(&resolve_exchange_url(cfg))
}

/// Resolves and validates the public read-only market-data `/info` endpoint URL from `system_config`.
pub fn resolve_market_data_info_url(cfg: &ConfigMap) -> String {
    resolve_info_url_for_network(cfg, is_market_data_testnet(cfg))
}

/// Returns `true` when the resolved public read-only market-data `/info` endpoint points to loopback (`127.0.0.1`, `localhost`, `[::1]`).
pub(crate) fn market_data_endpoint_is_loopback(cfg: &ConfigMap) -> bool {
    is_loopback_http_url(&resolve_market_data_info_url(cfg))
}

/// Resolves and validates the Hyperliquid `/info` endpoint URL from `system_config`.
pub fn resolve_info_url(cfg: &ConfigMap) -> String {
    resolve_info_url_for_network(cfg, is_testnet_configured(cfg))
}

pub fn resolve_info_url_for_network(cfg: &ConfigMap, is_testnet: bool) -> String {
    let (candidate, canonical) = if is_testnet {
        let base = cfg.get_str(
            "hyperliquid_testnet_url",
            "https://api.hyperliquid-testnet.xyz",
        );
        let fallback = format!("{}/info", base.trim_end_matches('/'));
        let custom = cfg.get_str("hyperliquid_testnet_info_url", "");
        let cand = if custom.trim().is_empty() {
            fallback
        } else {
            custom.trim().to_string()
        };
        (cand, HYPERLIQUID_TESTNET_INFO_URL.to_string())
    } else {
        let base = cfg.get_str("hyperliquid_mainnet_url", "https://api.hyperliquid.xyz");
        let fallback = format!("{}/info", base.trim_end_matches('/'));
        let custom = cfg.get_str("hyperliquid_info_url", "");
        let cand = if custom.trim().is_empty() {
            fallback
        } else {
            custom.trim().to_string()
        };
        (cand, HYPERLIQUID_INFO_URL.to_string())
    };

    if validate_hyperliquid_endpoint_url(&candidate, cfg) {
        candidate
    } else {
        canonical
    }
}

/// Resolves and validates the Hyperliquid `/exchange` endpoint URL from `system_config`.
pub fn resolve_exchange_url(cfg: &ConfigMap) -> String {
    resolve_exchange_url_for_network(cfg, is_testnet_configured(cfg))
}

pub fn resolve_exchange_url_for_network(cfg: &ConfigMap, is_testnet: bool) -> String {
    let (candidate, canonical) = if is_testnet {
        let base = cfg.get_str(
            "hyperliquid_testnet_url",
            "https://api.hyperliquid-testnet.xyz",
        );
        let fallback = format!("{}/exchange", base.trim_end_matches('/'));
        let custom = cfg.get_str("hyperliquid_testnet_exchange_url", "");
        let cand = if custom.trim().is_empty() {
            fallback
        } else {
            custom.trim().to_string()
        };
        (cand, HYPERLIQUID_TESTNET_EXCHANGE_URL.to_string())
    } else {
        let base = cfg.get_str("hyperliquid_mainnet_url", "https://api.hyperliquid.xyz");
        let fallback = format!("{}/exchange", base.trim_end_matches('/'));
        let custom = cfg.get_str("hyperliquid_exchange_url", "");
        let cand = if custom.trim().is_empty() {
            fallback
        } else {
            custom.trim().to_string()
        };
        (cand, HYPERLIQUID_EXCHANGE_URL.to_string())
    };

    if validate_hyperliquid_endpoint_url(&candidate, cfg) {
        candidate
    } else {
        canonical
    }
}

const HL_INFO_MAX_RETRIES: usize = 2;
const HL_INFO_RETRY_BACKOFF_MS: [u64; HL_INFO_MAX_RETRIES] = [250, 650];
const HL_INFO_MAX_RETRY_AFTER_MS: u64 = 2_000;

fn is_idempotent_info_url(url: &str) -> bool {
    url.trim().trim_end_matches('/').ends_with("/info")
}

fn is_retryable_info_status(status_code: u16) -> bool {
    matches!(status_code, 429 | 502 | 503 | 504)
}

fn parse_retry_after_ms(retry_after_header: Option<&str>) -> Option<u64> {
    let raw = retry_after_header?.trim();
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(secs.saturating_mul(1_000));
    }
    if let Ok(secs_f) = raw.parse::<f64>() {
        if secs_f.is_finite() && secs_f >= 0.0 {
            return Some((secs_f * 1_000.0).round() as u64);
        }
    }
    None
}

fn compute_info_retry_backoff_ms_with_opts(
    attempt: usize,
    status_code: u16,
    retry_after_header: Option<&str>,
    max_retry_sleep_ms: u64,
    with_jitter: bool,
) -> (u64, u64) {
    let default_ms = HL_INFO_RETRY_BACKOFF_MS
        .get(attempt)
        .copied()
        .unwrap_or(650);
    let raw_ms = parse_retry_after_ms(retry_after_header).unwrap_or(default_ms);
    let jittered_ms =
        if with_jitter && raw_ms > 0 && (status_code == 429 || retry_after_header.is_some()) {
            let factor: f64 = rand::thread_rng().gen_range(0.75_f64..=1.25_f64);
            ((raw_ms as f64) * factor).round().max(0.0) as u64
        } else {
            raw_ms
        };
    (jittered_ms.min(max_retry_sleep_ms), raw_ms)
}

#[cfg(test)]
fn compute_info_retry_backoff_ms(attempt: usize, retry_after_header: Option<&str>) -> u64 {
    compute_info_retry_backoff_ms_with_opts(
        attempt,
        503,
        retry_after_header,
        HL_INFO_MAX_RETRY_AFTER_MS,
        false,
    )
    .0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HttpPostFailure {
    GovernorShed,
    RequestFailed,
}

#[allow(clippy::too_many_arguments)]
fn http_post_json_detailed(
    http_client: &Client,
    client_timeout_sec: u64,
    url: &str,
    payload: &Value,
    cfg: &ConfigMap,
    opts: RequestOptions,
    governor_override: Option<&RestWeightGovernor>,
) -> std::result::Result<Value, HttpPostFailure> {
    if crate::lock_guard::is_execution_lock_held_on_current_thread() {
        tracing::error!(
            url = url,
            "HTTP IO attempted while execution_lock is held on current thread (R14-H2 violation)"
        );
        debug_assert!(
            !crate::lock_guard::is_execution_lock_held_on_current_thread(),
            "HTTP IO forbidden under execution_lock"
        );
    }

    if !validate_hyperliquid_endpoint_url(url, cfg) {
        return Err(HttpPostFailure::RequestFailed);
    }

    let eff_timeout_sec = opts.timeout_sec.max(1);
    let is_loopback =
        url.contains("127.0.0.1") || url.contains("localhost") || url.contains("[::1]");
    let owned_client;
    let client_ref = if eff_timeout_sec == client_timeout_sec && !is_loopback {
        http_client
    } else {
        owned_client = shared_blocking_client_opts(eff_timeout_sec, is_loopback);
        &owned_client
    };

    let limit_per_min = cfg
        .get_i64(
            "hl_rest_weight_limit_per_min",
            DEFAULT_HL_REST_WEIGHT_LIMIT_PER_MIN as i64,
        )
        .clamp(
            MIN_HL_REST_WEIGHT_LIMIT_PER_MIN as i64,
            MAX_HL_REST_WEIGHT_LIMIT_PER_MIN as i64,
        ) as u32;
    let host_governor = if governor_override.is_some() {
        None
    } else {
        RestWeightGovernor::for_url(url, limit_per_min)
    };
    let active_governor: Option<&RestWeightGovernor> =
        governor_override.or(host_governor.as_deref());
    let base_weight = RestWeightGovernor::base_weight_for_request(url, payload);

    let allow_info_retry = is_idempotent_info_url(url);
    let max_attempts = if allow_info_retry {
        1 + opts.max_retries
    } else {
        1
    };

    for attempt in 0..max_attempts {
        if let Some(gov) = active_governor {
            let acquired = if opts.blocking_pace {
                let max_pace_ms = if opts.timeout_sec >= 12 {
                    30_000
                } else {
                    5_000
                };
                gov.acquire_for_request_blocking(opts.priority, base_weight, max_pace_ms)
            } else {
                gov.acquire_for_request(opts.priority, base_weight)
            };
            if !acquired {
                tracing::debug!(
                    url = url,
                    priority = ?opts.priority,
                    base_weight,
                    "Hyperliquid REST request shed by RestWeightGovernor"
                );
                return Err(HttpPostFailure::GovernorShed);
            }
        }

        let resp = match client_ref.post(url).json(payload).send() {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!(url = url, error = %e, "Hyperliquid HTTP POST request failed");
                return Err(HttpPostFailure::RequestFailed);
            }
        };
        let status = resp.status();
        if status.is_success() {
            return match resp.json::<Value>() {
                Ok(val) => {
                    if let Some(gov) = active_governor {
                        let extra = RestWeightGovernor::variable_item_debit(payload, &val);
                        gov.record_post_response_debit(extra);
                    }
                    Ok(val)
                }
                Err(e) => {
                    tracing::warn!(url = url, error = %e, "Failed to parse JSON from Hyperliquid endpoint");
                    Err(HttpPostFailure::RequestFailed)
                }
            };
        }

        let status_code = status.as_u16();
        let retry_after_hdr = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        let (backoff_ms, raw_retry_ms) = compute_info_retry_backoff_ms_with_opts(
            attempt,
            status_code,
            retry_after_hdr.as_deref(),
            opts.max_retry_sleep_ms,
            true,
        );

        if status_code == 429 {
            if let Some(gov) = active_governor {
                gov.on_rate_limited(raw_retry_ms.max(250));
            }
        }

        if allow_info_retry && attempt + 1 < max_attempts && is_retryable_info_status(status_code) {
            tracing::debug!(
                url = url,
                status = %status,
                attempt = attempt + 1,
                max_attempts = max_attempts,
                backoff_ms = backoff_ms,
                "Hyperliquid /info returned transient HTTP status; backing off before retry"
            );
            if backoff_ms > 0 {
                std::thread::sleep(Duration::from_millis(backoff_ms));
            }
            continue;
        }

        tracing::warn!(
            url = url,
            status = %status,
            attempts = attempt + 1,
            "Hyperliquid endpoint returned non-2xx HTTP status"
        );
        return Err(HttpPostFailure::RequestFailed);
    }

    Err(HttpPostFailure::RequestFailed)
}

/// Shared blocking JSON POST helper with endpoint validation, lock-discipline assertion (`R14-H2`),
/// host-keyed REST weight governor (`R14-H4`), and bounded `/info` jittered backoff.
#[allow(clippy::too_many_arguments)]
pub fn http_post_json_with_options(
    http_client: &Client,
    client_timeout_sec: u64,
    url: &str,
    payload: &Value,
    cfg: &ConfigMap,
    opts: RequestOptions,
    governor_override: Option<&RestWeightGovernor>,
) -> Option<Value> {
    http_post_json_detailed(
        http_client,
        client_timeout_sec,
        url,
        payload,
        cfg,
        opts,
        governor_override,
    )
    .ok()
}

/// Compatible default wrapper around [`http_post_json_with_options`].
pub fn http_post_json(
    http_client: &Client,
    timeout_sec: u64,
    client_timeout_sec: u64,
    url: &str,
    payload: &Value,
    cfg: &ConfigMap,
) -> Option<Value> {
    let opts = if is_idempotent_info_url(url) {
        RequestOptions {
            timeout_sec: timeout_sec.max(1),
            max_retries: HL_INFO_MAX_RETRIES,
            max_retry_sleep_ms: HL_INFO_MAX_RETRY_AFTER_MS,
            priority: RequestPriority::Normal,
            blocking_pace: false,
        }
    } else {
        RequestOptions {
            timeout_sec: timeout_sec.max(1),
            max_retries: 0,
            max_retry_sleep_ms: 0,
            priority: RequestPriority::Critical,
            blocking_pace: false,
        }
    };
    http_post_json_with_options(
        http_client,
        client_timeout_sec,
        url,
        payload,
        cfg,
        opts,
        None,
    )
}

/// Parsed acknowledgment from a Hyperliquid `/exchange` order submission.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExchangeOrderAck {
    pub accepted: bool,
    pub status: String, // "RESTING", "FILLED", "WAITING_FOR_TRIGGER", "REJECTED"
    pub exchange_order_id: Option<String>,
    pub filled_quantity: f64,
    pub avg_fill_price: f64,
    pub fee_usdc: f64,
    pub raw_error: Option<String>,
}

/// Snapshot of resting exchange open orders preserving whether full trigger metadata is present (`R14-M7`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct OpenOrdersSnapshot {
    pub orders: Vec<Value>,
    /// `true` when sourced from `frontendOpenOrders`, `false` when sourced from `openOrders` fallback.
    pub metadata_complete: bool,
}

/// Parsed Hyperliquid `orderStatus` lookup result (`R14-M1`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExchangeOrderStatus {
    pub oid: u64,
    pub status: String,
    pub orig_sz: f64,
    pub remaining_sz: f64,
    pub filled_sz: f64,
    pub limit_px: f64,
    pub avg_px: f64,
    pub is_trigger: bool,
    pub cloid: Option<String>,
}

fn parse_exchange_order_status_entry(
    entry_opt: Option<&Value>,
    requested_qty: f64,
    ref_price: f64,
    fee_bps: f64,
) -> ExchangeOrderAck {
    let Some(entry) = entry_opt else {
        return ExchangeOrderAck {
            accepted: true,
            status: "RESTING".to_string(),
            exchange_order_id: None,
            filled_quantity: 0.0,
            avg_fill_price: ref_price,
            fee_usdc: 0.0,
            raw_error: None,
        };
    };

    if let Some(err_msg) = entry.get("error").and_then(Value::as_str) {
        return ExchangeOrderAck {
            accepted: false,
            status: "REJECTED".to_string(),
            exchange_order_id: None,
            filled_quantity: 0.0,
            avg_fill_price: 0.0,
            fee_usdc: 0.0,
            raw_error: Some(err_msg.to_string()),
        };
    }

    if entry.as_str() == Some("waitingForTrigger") || entry.as_str() == Some("waitingForFill") {
        return ExchangeOrderAck {
            accepted: true,
            status: "WAITING_FOR_TRIGGER".to_string(),
            exchange_order_id: None,
            filled_quantity: 0.0,
            avg_fill_price: ref_price,
            fee_usdc: 0.0,
            raw_error: None,
        };
    }

    if let Some(waiting) = entry
        .get("waitingForTrigger")
        .or_else(|| entry.get("waitingForFill"))
    {
        let oid = parse_hl_u64_opt(waiting.get("oid")).unwrap_or(0);
        let eoid = (oid > 0).then(|| format!("hl-{oid}"));
        return ExchangeOrderAck {
            accepted: true,
            status: "WAITING_FOR_TRIGGER".to_string(),
            exchange_order_id: eoid,
            filled_quantity: 0.0,
            avg_fill_price: ref_price,
            fee_usdc: 0.0,
            raw_error: None,
        };
    }

    if let Some(resting) = entry.get("resting") {
        let oid = parse_hl_u64_opt(resting.get("oid")).unwrap_or(0);
        let eoid = (oid > 0).then(|| format!("hl-{oid}"));
        return ExchangeOrderAck {
            accepted: true,
            status: "RESTING".to_string(),
            exchange_order_id: eoid,
            filled_quantity: 0.0,
            avg_fill_price: ref_price,
            fee_usdc: 0.0,
            raw_error: None,
        };
    }

    if let Some(filled) = entry.get("filled") {
        let oid = parse_hl_u64_opt(filled.get("oid")).unwrap_or(0);
        let eoid = (oid > 0).then(|| format!("hl-{oid}"));
        let avg_px = parse_hl_f64_opt(filled.get("avgPx"))
            .filter(|&v| v > 0.0)
            .unwrap_or(ref_price);
        let total_sz = parse_hl_f64_opt(filled.get("totalSz"))
            .filter(|&v| v > 0.0)
            .unwrap_or(0.0);
        let fee = parse_hl_f64_opt(filled.get("fee"))
            .unwrap_or_else(|| round_dp(total_sz * avg_px * (fee_bps.max(0.0) / 10_000.0), 4));

        return ExchangeOrderAck {
            accepted: true,
            status: if total_sz > 0.0 {
                "FILLED".to_string()
            } else {
                "RESTING".to_string()
            },
            exchange_order_id: eoid,
            filled_quantity: total_sz,
            avg_fill_price: avg_px,
            fee_usdc: fee,
            raw_error: None,
        };
    }

    let _ = requested_qty;
    ExchangeOrderAck {
        accepted: true,
        status: "RESTING".to_string(),
        exchange_order_id: None,
        filled_quantity: 0.0,
        avg_fill_price: ref_price,
        fee_usdc: 0.0,
        raw_error: None,
    }
}

/// Parses a single Hyperliquid `/exchange` JSON response into an [`ExchangeOrderAck`].
pub fn parse_exchange_order_ack(
    resp: &Value,
    requested_qty: f64,
    ref_price: f64,
    fee_bps: f64,
) -> ExchangeOrderAck {
    let status_str = resp.get("status").and_then(Value::as_str).unwrap_or("err");
    if status_str != "ok" {
        let err_msg = resp
            .get("response")
            .map(|v| {
                v.as_str()
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| v.to_string())
            })
            .unwrap_or_else(|| "HL_EXCHANGE_STATUS_ERR".to_string());
        return ExchangeOrderAck {
            accepted: false,
            status: "REJECTED".to_string(),
            exchange_order_id: None,
            filled_quantity: 0.0,
            avg_fill_price: 0.0,
            fee_usdc: 0.0,
            raw_error: Some(err_msg),
        };
    }

    let first_opt = resp
        .pointer("/response/data/statuses")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first());
    parse_exchange_order_status_entry(first_opt, requested_qty, ref_price, fee_bps)
}

/// Parses a batched Hyperliquid `/exchange` order response into one [`ExchangeOrderAck`] per submitted order (`Sec. 11`).
pub fn parse_exchange_order_acks_batch(
    resp: &Value,
    orders_meta: &[(f64, f64, f64)],
) -> Vec<ExchangeOrderAck> {
    let status_str = resp.get("status").and_then(Value::as_str).unwrap_or("err");
    if status_str != "ok" {
        let err_msg = resp
            .get("response")
            .map(|v| {
                v.as_str()
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| v.to_string())
            })
            .unwrap_or_else(|| "HL_EXCHANGE_STATUS_ERR".to_string());
        let count = orders_meta.len().max(1);
        return vec![
            ExchangeOrderAck {
                accepted: false,
                status: "REJECTED".to_string(),
                exchange_order_id: None,
                filled_quantity: 0.0,
                avg_fill_price: 0.0,
                fee_usdc: 0.0,
                raw_error: Some(err_msg),
            };
            count
        ];
    }

    let statuses = resp
        .pointer("/response/data/statuses")
        .and_then(Value::as_array);
    orders_meta
        .iter()
        .enumerate()
        .map(|(idx, &(req_qty, ref_px, fee_bps))| {
            let entry = statuses.and_then(|arr| arr.get(idx));
            parse_exchange_order_status_entry(entry, req_qty, ref_px, fee_bps)
        })
        .collect()
}

/// Parses `(maker_fee_bps, taker_fee_bps)` from a Hyperliquid `userFees` `/info` JSON payload (`Sec. 11`).
pub fn parse_user_fee_rates_bps(raw: &Value) -> Option<(f64, f64)> {
    let taker_rate = parse_hl_f64_opt(raw.get("userCrossRate"))?;
    let maker_rate = parse_hl_f64_opt(raw.get("userAddRate"))?;
    let taker_bps = round_dp((taker_rate * 10_000.0).clamp(0.0, 100.0), 4);
    let maker_bps = round_dp((maker_rate * 10_000.0).clamp(-5.0, 100.0), 4);
    if taker_bps.is_finite() && maker_bps.is_finite() {
        Some((maker_bps, taker_bps))
    } else {
        None
    }
}

/// Parses Hyperliquid's `perpDexs` `/info` JSON response (`[null, {"name": "xyz", ...}, ...]`)
/// and returns the 1-based DEX index for `dex` so callers compute
/// `asset_index_offset = 100_000 + dex_idx * 10_000`.
pub fn parse_perp_dex_index(raw: &Value, dex: &str) -> Option<u32> {
    let target = dex.trim().to_ascii_lowercase();
    if target.is_empty() {
        return None;
    }
    let arr = raw.as_array()?;
    let has_leading_null = arr.first().is_some_and(Value::is_null);
    for (idx, item) in arr.iter().enumerate() {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if name == target {
            let dex_idx = if has_leading_null { idx } else { idx + 1 };
            return u32::try_from(dex_idx).ok().filter(|&v| v >= 1);
        }
    }
    None
}

fn parse_all_mids_map(raw: &Value) -> HashMap<String, f64> {
    let mut out = HashMap::new();
    if let Some(obj) = raw.as_object() {
        for (coin, val) in obj {
            if let Some(px) = parse_hl_f64_opt(Some(val)).filter(|&p| p > 0.0) {
                out.insert(coin.trim().to_string(), px);
            }
        }
    }
    out
}

/// Parses Hyperliquid's `predictedFundings` `/info` JSON payload into `COIN_UPPER -> HlPerp fundingRate`.
///
/// Expected schema: `[[coin, [[venueName, {"fundingRate": "...", "nextFundingTime": ...}], ...]], ...]`.
pub fn parse_predicted_fundings(raw: &Value) -> HashMap<String, f64> {
    let mut out = HashMap::new();
    let Some(entries) = raw.as_array() else {
        return out;
    };
    for entry in entries {
        let Some(pair) = entry.as_array() else {
            continue;
        };
        if pair.len() < 2 {
            continue;
        }
        let Some(coin_raw) = pair[0].as_str() else {
            continue;
        };
        let coin_upper = coin_raw.trim().to_ascii_uppercase();
        if coin_upper.is_empty() {
            continue;
        }
        let Some(venues) = pair[1].as_array() else {
            continue;
        };
        for venue_item in venues {
            let Some(venue_pair) = venue_item.as_array() else {
                continue;
            };
            if venue_pair.len() < 2 {
                continue;
            }
            let venue_name = venue_pair[0].as_str().unwrap_or("").trim();
            if !venue_name.eq_ignore_ascii_case("HlPerp") {
                continue;
            }
            if let Some(rate) = parse_hl_f64_opt(venue_pair[1].get("fundingRate")) {
                out.insert(coin_upper, rate);
                break;
            }
        }
    }
    out
}

const HL_USER_FUNDING_PAGE_LIMIT: usize = 500;
const HL_USER_FUNDING_MAX_PAGES: usize = 50;

fn funding_event_dedup_key(ev: &Value) -> (i64, String, String, String, String) {
    let time_ms = parse_hl_i64_opt(ev.get("time")).unwrap_or(0);
    let delta = ev.get("delta");
    let coin = delta
        .and_then(|d| d.get("coin"))
        .or_else(|| ev.get("coin"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_uppercase();
    let usdc = delta
        .and_then(|d| d.get("usdc"))
        .or_else(|| ev.get("usdc"))
        .map(|v| {
            v.as_str()
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|| v.to_string())
        })
        .unwrap_or_default();
    let hash = ev
        .get("hash")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let n_val = ev
        .get("n")
        .or_else(|| delta.and_then(|d| d.get("nSamples")))
        .map(|v| {
            v.as_str()
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|| v.to_string())
        })
        .unwrap_or_default();
    (time_ms, coin, usdc, hash, n_val)
}

/// Parsed top-of-book spread and 15 bps two-sided L2 depth snapshot from Hyperliquid `l2Book`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct L2BookDepthSnapshot {
    pub best_bid: f64,
    pub best_ask: f64,
    pub spread_bps: f64,
    pub bid_depth_15bps_usdc: f64,
    pub ask_depth_15bps_usdc: f64,
}

/// Parses a Hyperliquid `l2Book` JSON response into [`L2BookDepthSnapshot`].
///
/// Sums `px * sz` over bid levels within [`L2_DEPTH_BAND_PCT`] (`15 bps`) of `best_bid`
/// and ask levels within [`L2_DEPTH_BAND_PCT`] (`15 bps`) of `best_ask`.
pub fn parse_l2_book_depth(raw: &Value) -> Option<L2BookDepthSnapshot> {
    let levels = raw.get("levels").and_then(Value::as_array)?;
    if levels.len() < 2 {
        return None;
    }
    let bids = levels[0].as_array()?;
    let asks = levels[1].as_array()?;

    let best_bid = bids
        .first()
        .and_then(|lvl| parse_hl_f64_opt(lvl.get("px")))
        .filter(|&px| px > 0.0)?;
    let best_ask = asks
        .first()
        .and_then(|lvl| parse_hl_f64_opt(lvl.get("px")))
        .filter(|&px| px > 0.0)?;

    if best_ask < best_bid {
        return None;
    }
    let mid = (best_bid + best_ask) * 0.5;
    if !mid.is_finite() || mid <= 0.0 {
        return None;
    }
    let spread_bps = ((best_ask - best_bid) / mid) * 10_000.0;
    if !spread_bps.is_finite() {
        return None;
    }

    let bid_min_px = best_bid * (1.0 - L2_DEPTH_BAND_PCT - 1e-12);
    let ask_max_px = best_ask * (1.0 + L2_DEPTH_BAND_PCT + 1e-12);

    let mut bid_depth_15bps_usdc = 0.0;
    for lvl in bids {
        if let (Some(px), Some(sz)) = (
            parse_hl_f64_opt(lvl.get("px")),
            parse_hl_f64_opt(lvl.get("sz")),
        ) {
            if px > 0.0 && sz > 0.0 && px >= bid_min_px {
                bid_depth_15bps_usdc += px * sz;
            }
        }
    }

    let mut ask_depth_15bps_usdc = 0.0;
    for lvl in asks {
        if let (Some(px), Some(sz)) = (
            parse_hl_f64_opt(lvl.get("px")),
            parse_hl_f64_opt(lvl.get("sz")),
        ) {
            if px > 0.0 && sz > 0.0 && px <= ask_max_px {
                ask_depth_15bps_usdc += px * sz;
            }
        }
    }

    Some(L2BookDepthSnapshot {
        best_bid,
        best_ask,
        spread_bps,
        bid_depth_15bps_usdc,
        ask_depth_15bps_usdc,
    })
}

/// Parsed leverage mode and multiplier from Hyperliquid `/info` `activeAssetData`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActiveAssetLeverage {
    Cross(u32),
    Isolated(u32),
}

/// Outcome of [`HyperliquidHttpClient::ensure_asset_cross_margin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrossMarginCheckOutcome {
    /// Asset was already verified as cross margin within the 15-minute in-memory TTL cache.
    CachedCross(u32),
    /// Live `activeAssetData` confirmed the asset is already in cross margin.
    AlreadyCross(u32),
    /// Asset was found in isolated margin and switched to cross margin via `updateLeverage`.
    SwitchedFromIsolated { from: u32, to: u32 },
    /// `activeAssetData` could not confirm margin mode, so cross margin was enforced defensively via `updateLeverage`.
    EnforcedFallback(u32),
}

/// Parses `leverage` (`{"type": "cross" | "isolated", "value": N}`) from a Hyperliquid `activeAssetData` payload.
pub fn parse_active_asset_leverage(raw: &Value) -> Option<ActiveAssetLeverage> {
    let lev_obj = raw.get("leverage")?;
    let mode = lev_obj
        .get("type")
        .and_then(Value::as_str)?
        .trim()
        .to_ascii_lowercase();
    let val_f = parse_hl_f64_opt(lev_obj.get("value"))?;
    if !val_f.is_finite() || val_f < 1.0 {
        return None;
    }
    let val = val_f.round().clamp(1.0, u32::MAX as f64) as u32;
    match mode.as_str() {
        "cross" => Some(ActiveAssetLeverage::Cross(val)),
        "isolated" => Some(ActiveAssetLeverage::Isolated(val)),
        _ => None,
    }
}

/// Resolves the target integer cross-margin leverage from `target_cross_leverage` (`1..=50`, default `10`),
/// clamped to `asset_max_leverage` when finite and `>= 1.0`.
pub fn resolve_target_cross_leverage(asset_max_leverage: f64, cfg: &ConfigMap) -> u32 {
    let configured = cfg.get_i64("target_cross_leverage", 10).clamp(1, 50) as u32;
    if asset_max_leverage.is_finite() && asset_max_leverage >= 1.0 {
        let cap = asset_max_leverage.floor().clamp(1.0, 200.0) as u32;
        configured.min(cap).max(1)
    } else {
        configured
    }
}

/// Returns `true` when `err` indicates the request was locally shed by [`RestWeightGovernor`]
/// before reaching Hyperliquid rather than failing over HTTP/network.
pub fn is_governor_shed_error(err: &AegisError) -> bool {
    err.to_string()
        .contains("locally shed by RestWeightGovernor")
}

/// High-level Hyperliquid `/info` and `/exchange` client for Aegis Quant v2.0.
#[derive(Clone)]
pub struct HyperliquidHttpClient {
    pub timeout_sec: u64,
    client: Client,
    custom_governor: Option<Arc<RestWeightGovernor>>,
    ws_cache: Option<Arc<crate::ws_client::WsStateCache>>,
    cross_margin_cache: Arc<Mutex<HashMap<u32, (u32, i64)>>>,
}

impl HyperliquidHttpClient {
    pub fn new(timeout_sec: u64) -> Self {
        let t = timeout_sec.max(1);
        Self {
            timeout_sec: t,
            client: shared_blocking_client(t),
            custom_governor: None,
            ws_cache: None,
            cross_margin_cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Attaches an explicit [`RestWeightGovernor`] (primarily for testing rate limits against loopback mocks).
    pub fn with_governor(mut self, governor: Arc<RestWeightGovernor>) -> Self {
        self.custom_governor = Some(governor);
        self
    }

    /// Attaches a shared [`crate::ws_client::WsStateCache`] so `/exchange` order mutations
    /// automatically trigger the `1_500 ms` post-submit user-cache bypass (`R14-H4`).
    pub fn with_ws_cache(mut self, ws_cache: Arc<crate::ws_client::WsStateCache>) -> Self {
        self.ws_cache = Some(ws_cache);
        self
    }

    pub fn post_info_for_network_with_options(
        &self,
        payload: &Value,
        cfg: &ConfigMap,
        is_testnet: bool,
        opts: RequestOptions,
    ) -> Result<Value> {
        let url = resolve_info_url_for_network(cfg, is_testnet);
        http_post_json_detailed(
            &self.client,
            self.timeout_sec,
            &url,
            payload,
            cfg,
            opts,
            self.custom_governor.as_deref(),
        )
        .map_err(|failure| match failure {
            HttpPostFailure::GovernorShed => AegisError::Execution(format!(
                "Hyperliquid /info request locally shed by RestWeightGovernor at '{url}'"
            )),
            HttpPostFailure::RequestFailed => {
                AegisError::Execution(format!("Hyperliquid /info request failed at '{url}'"))
            }
        })
    }

    pub fn post_info_with_options(
        &self,
        payload: &Value,
        cfg: &ConfigMap,
        opts: RequestOptions,
    ) -> Result<Value> {
        self.post_info_for_network_with_options(payload, cfg, is_testnet_configured(cfg), opts)
    }

    /// Posts a public read-only market-data `/info` query routed via [`is_market_data_testnet`].
    pub fn post_market_data_info_with_options(
        &self,
        payload: &Value,
        cfg: &ConfigMap,
        opts: RequestOptions,
    ) -> Result<Value> {
        self.post_info_for_network_with_options(payload, cfg, is_market_data_testnet(cfg), opts)
    }

    pub fn post_info(&self, payload: &Value, cfg: &ConfigMap) -> Result<Value> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec);
        self.post_info_with_options(payload, cfg, opts)
    }

    /// Polls `metaAndAssetCtxs` on an explicit Hyperliquid network (`is_testnet = false` for Mainnet).
    pub fn fetch_meta_and_asset_ctxs_for_network(
        &self,
        cfg: &ConfigMap,
        is_testnet: bool,
        opts: RequestOptions,
    ) -> Result<Value> {
        self.post_info_for_network_with_options(
            &json!({ "type": "metaAndAssetCtxs" }),
            cfg,
            is_testnet,
            opts,
        )
    }

    /// Polls `metaAndAssetCtxs` returning universe metadata and live contexts across all 150+ Hyperliquid perps.
    pub fn fetch_meta_and_asset_ctxs(&self, cfg: &ConfigMap) -> Result<Value> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        self.post_market_data_info_with_options(&json!({ "type": "metaAndAssetCtxs" }), cfg, opts)
    }

    /// Polls Hyperliquid `/info` `perpDexs` via the market-data route and returns the 1-based DEX index
    /// for `dex` so callers compute `asset_index_offset = 100_000 + dex_idx * 10_000`.
    pub fn fetch_perp_dex_index(&self, dex: &str, cfg: &ConfigMap) -> Result<Option<u32>> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        let raw =
            self.post_market_data_info_with_options(&json!({ "type": "perpDexs" }), cfg, opts)?;
        Ok(parse_perp_dex_index(&raw, dex))
    }

    /// Polls Hyperliquid `/info` `metaAndAssetCtxs` for a HIP-3 builder DEX (`{"type": "metaAndAssetCtxs", "dex": dex}`)
    /// via the public market-data route.
    pub fn fetch_meta_and_asset_ctxs_for_dex(&self, dex: &str, cfg: &ConfigMap) -> Result<Value> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        self.post_market_data_info_with_options(
            &json!({ "type": "metaAndAssetCtxs", "dex": dex.trim() }),
            cfg,
            opts,
        )
    }

    /// Polls Hyperliquid `/info` `predictedFundings` (weight `20`, `Normal` priority) and extracts
    /// `"HlPerp"` `fundingRate` keyed by normalized uppercase coin symbol.
    pub fn fetch_predicted_fundings(&self, cfg: &ConfigMap) -> Result<HashMap<String, f64>> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        let raw = self.post_market_data_info_with_options(
            &json!({ "type": "predictedFundings" }),
            cfg,
            opts,
        )?;
        Ok(parse_predicted_fundings(&raw))
    }

    /// Polls `allMids` returning `coin -> mid_price` across all Hyperliquid markets (`Surveillance <= 2s`).
    pub fn fetch_all_mids(&self, cfg: &ConfigMap) -> Result<HashMap<String, f64>> {
        let opts = RequestOptions::surveillance().with_timeout_sec(self.timeout_sec.min(2));
        let raw =
            self.post_market_data_info_with_options(&json!({ "type": "allMids" }), cfg, opts)?;
        Ok(parse_all_mids_map(&raw))
    }

    /// Polls `allMids` for a HIP-3 builder DEX (`{"type": "allMids", "dex": dex}`) via the public
    /// market-data route (`Surveillance <= 2s`).
    pub fn fetch_all_mids_for_dex(
        &self,
        dex: &str,
        cfg: &ConfigMap,
    ) -> Result<HashMap<String, f64>> {
        let opts = RequestOptions::surveillance().with_timeout_sec(self.timeout_sec.min(2));
        let raw = self.post_market_data_info_with_options(
            &json!({ "type": "allMids", "dex": dex.trim() }),
            cfg,
            opts,
        )?;
        Ok(parse_all_mids_map(&raw))
    }

    /// Polls `l2Book` for `coin` with explicit [`RequestOptions`].
    pub fn fetch_l2_book_depth_with_options(
        &self,
        coin: &str,
        cfg: &ConfigMap,
        opts: RequestOptions,
    ) -> Result<Option<L2BookDepthSnapshot>> {
        let raw = self.post_market_data_info_with_options(
            &json!({ "type": "l2Book", "coin": coin }),
            cfg,
            opts,
        )?;
        Ok(parse_l2_book_depth(&raw))
    }

    /// Polls `l2Book` for `coin` and returns top-of-book spread and 15 bps depth snapshot if available (`Surveillance <= 2s`).
    pub fn fetch_l2_book_depth(
        &self,
        coin: &str,
        cfg: &ConfigMap,
    ) -> Result<Option<L2BookDepthSnapshot>> {
        let opts = RequestOptions::surveillance().with_timeout_sec(self.timeout_sec.min(2));
        self.fetch_l2_book_depth_with_options(coin, cfg, opts)
    }

    /// Polls `l2Book` for `coin` using `Critical` priority (for stop/exit paths).
    pub fn fetch_l2_book_critical(
        &self,
        coin: &str,
        cfg: &ConfigMap,
    ) -> Result<Option<(f64, f64)>> {
        let opts =
            RequestOptions::surveillance_critical().with_timeout_sec(self.timeout_sec.min(2));
        Ok(self
            .fetch_l2_book_depth_with_options(coin, cfg, opts)?
            .map(|snap| (snap.best_bid, snap.best_ask)))
    }

    /// Polls `l2Book` for `coin` and returns `(best_bid, best_ask)` if available (`Surveillance <= 2s`).
    pub fn fetch_l2_book(&self, coin: &str, cfg: &ConfigMap) -> Result<Option<(f64, f64)>> {
        Ok(self
            .fetch_l2_book_depth(coin, cfg)?
            .map(|snap| (snap.best_bid, snap.best_ask)))
    }

    /// Polls `candleSnapshot` on an explicit Hyperliquid network with explicit [`RequestOptions`].
    #[allow(clippy::too_many_arguments)]
    pub fn fetch_candle_snapshot_for_network(
        &self,
        coin: &str,
        interval: &str,
        start_ms: i64,
        end_ms: i64,
        cfg: &ConfigMap,
        is_testnet: bool,
        opts: RequestOptions,
    ) -> Result<Vec<Value>> {
        let payload = json!({
            "type": "candleSnapshot",
            "req": {
                "coin": coin,
                "interval": interval,
                "startTime": start_ms,
                "endTime": end_ms,
            }
        });
        let raw = self.post_info_for_network_with_options(&payload, cfg, is_testnet, opts)?;
        Ok(raw.as_array().cloned().unwrap_or_default())
    }

    /// Polls `candleSnapshot` for `(coin, interval)` between `start_ms` and `end_ms` (`Low` priority).
    pub fn fetch_candle_snapshot(
        &self,
        coin: &str,
        interval: &str,
        start_ms: i64,
        end_ms: i64,
        cfg: &ConfigMap,
    ) -> Result<Vec<Value>> {
        let opts = RequestOptions::low_priority_sync().with_timeout_sec(self.timeout_sec.min(8));
        self.fetch_candle_snapshot_for_network(
            coin,
            interval,
            start_ms,
            end_ms,
            cfg,
            is_market_data_testnet(cfg),
            opts,
        )
    }

    /// Polls paginated public `fundingHistory` for `coin` on an explicit network (`is_testnet = false` for Mainnet).
    pub fn fetch_funding_history_for_network(
        &self,
        coin: &str,
        start_ms: i64,
        end_ms: Option<i64>,
        cfg: &ConfigMap,
        is_testnet: bool,
        opts: RequestOptions,
    ) -> Result<Vec<Value>> {
        const HL_FUNDING_HISTORY_PAGE_LIMIT: usize = 500;
        const HL_FUNDING_HISTORY_MAX_PAGES: usize = 20;

        let mut cursor_ms = start_ms.max(0);
        let mut out: Vec<Value> = Vec::new();
        let mut seen_times: HashSet<i64> = HashSet::new();

        for page_idx in 0..HL_FUNDING_HISTORY_MAX_PAGES {
            if end_ms.is_some_and(|e| cursor_ms > e) {
                break;
            }
            let mut payload = json!({
                "type": "fundingHistory",
                "coin": coin,
                "startTime": cursor_ms,
            });
            if let Some(end) = end_ms {
                payload["endTime"] = json!(end.max(0));
            }
            let raw = match self.post_info_for_network_with_options(&payload, cfg, is_testnet, opts)
            {
                Ok(v) => v,
                Err(e) => {
                    if page_idx == 0 {
                        return Err(e);
                    }
                    tracing::warn!(
                        coin = coin,
                        page = page_idx,
                        cursor_ms,
                        error = %e,
                        "Hyperliquid fundingHistory pagination interrupted; returning partial history"
                    );
                    break;
                }
            };
            let page = raw.as_array().cloned().unwrap_or_default();
            let page_len = page.len();
            if page_len == 0 {
                break;
            }

            let mut max_time_ms: Option<i64> = None;
            let mut added = 0usize;
            for ev in page {
                if let Some(t) = parse_hl_i64_opt(ev.get("time")) {
                    max_time_ms = Some(max_time_ms.map_or(t, |m| m.max(t)));
                    if seen_times.insert(t) {
                        out.push(ev);
                        added += 1;
                    }
                }
            }

            if page_len < HL_FUNDING_HISTORY_PAGE_LIMIT {
                break;
            }
            let Some(page_max) = max_time_ms else {
                break;
            };
            if page_max >= cursor_ms {
                cursor_ms = page_max.saturating_add(1);
            } else if added == 0 {
                break;
            } else {
                cursor_ms = cursor_ms.saturating_add(1);
            }
        }

        Ok(out)
    }

    /// Polls `clearinghouseState` for `user_wallet` with explicit [`RequestOptions`].
    pub fn fetch_clearinghouse_state_with_options(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
        opts: RequestOptions,
    ) -> Result<Value> {
        self.post_info_with_options(
            &json!({
                "type": "clearinghouseState",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )
    }

    /// Polls `clearinghouseState` for `user_wallet` (`Surveillance <= 2s`).
    pub fn fetch_clearinghouse_state(&self, user_wallet: &str, cfg: &ConfigMap) -> Result<Value> {
        let opts = RequestOptions::surveillance().with_timeout_sec(self.timeout_sec.min(2));
        self.fetch_clearinghouse_state_with_options(user_wallet, cfg, opts)
    }

    /// Polls `spotClearinghouseState` for `user_wallet` (used for unified/spot USDC balance checks).
    pub fn fetch_spot_clearinghouse_state(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
    ) -> Result<Value> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        self.post_info_with_options(
            &json!({
                "type": "spotClearinghouseState",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )
    }

    /// Polls `userAbstraction` for `user_wallet` (e.g. `"default"`, `"unifiedAccount"`, `"portfolioMargin"`).
    /// Returns `Ok(None)` when the exchange payload is not a non-empty JSON string.
    pub fn fetch_user_abstraction(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
    ) -> Result<Option<String>> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        let raw = self.post_info_with_options(
            &json!({
                "type": "userAbstraction",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )?;
        Ok(raw
            .as_str()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()))
    }

    /// Polls `portfolio` for `user_wallet` (`Low` priority).
    pub fn fetch_user_portfolio(&self, user_wallet: &str, cfg: &ConfigMap) -> Result<Value> {
        let opts = RequestOptions::low_priority_sync().with_timeout_sec(self.timeout_sec.min(8));
        self.post_info_with_options(
            &json!({
                "type": "portfolio",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )
    }

    /// Polls `userVaultEquities` for `user_wallet` returning Hyperliquid vault equity records (`Low` priority).
    pub fn fetch_user_vault_equities(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
    ) -> Result<Vec<Value>> {
        let opts = RequestOptions::low_priority_sync().with_timeout_sec(self.timeout_sec.min(8));
        let raw = self.post_info_with_options(
            &json!({
                "type": "userVaultEquities",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )?;
        raw.as_array().cloned().ok_or_else(|| {
            AegisError::Execution(
                "Hyperliquid userVaultEquities response was not a JSON array".to_string(),
            )
        })
    }

    /// Polls `vaultDetails` for `(vault_address, user_wallet)` (`Low` priority, 4s bounded timeout).
    /// Returns `Ok(None)` when Hyperliquid responds with JSON `null` (unknown vault).
    pub fn fetch_vault_details(
        &self,
        vault_address: &str,
        user_wallet: &str,
        cfg: &ConfigMap,
    ) -> Result<Option<Value>> {
        let mut payload = json!({
            "type": "vaultDetails",
            "vaultAddress": vault_address.trim(),
        });
        if !user_wallet.trim().is_empty() {
            payload["user"] = json!(user_wallet.trim());
        }
        let opts = RequestOptions::low_priority_sync().with_timeout_sec(self.timeout_sec.min(4));
        let raw = self.post_info_with_options(&payload, cfg, opts)?;
        if raw.is_null() {
            return Ok(None);
        }
        if raw.is_object() {
            return Ok(Some(raw));
        }
        Err(AegisError::Execution(format!(
            "Hyperliquid vaultDetails response for '{}' was not a JSON object",
            vault_address.trim()
        )))
    }

    /// Polls `openOrders` for `user_wallet`.
    pub fn fetch_open_orders(&self, user_wallet: &str, cfg: &ConfigMap) -> Result<Vec<Value>> {
        let opts = RequestOptions::surveillance().with_timeout_sec(self.timeout_sec.min(2));
        self.fetch_open_orders_with_options(user_wallet, cfg, opts)
    }

    fn fetch_open_orders_with_options(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
        opts: RequestOptions,
    ) -> Result<Vec<Value>> {
        let raw = self.post_info_with_options(
            &json!({
                "type": "openOrders",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )?;
        Ok(raw.as_array().cloned().unwrap_or_default())
    }

    /// Polls `frontendOpenOrders` for `user_wallet` (includes trigger/SL/TP metadata and `oid`/`cloid`).
    pub fn fetch_frontend_open_orders(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
    ) -> Result<Vec<Value>> {
        let opts = RequestOptions::surveillance().with_timeout_sec(self.timeout_sec.min(2));
        self.fetch_frontend_open_orders_with_options(user_wallet, cfg, opts)
    }

    fn fetch_frontend_open_orders_with_options(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
        opts: RequestOptions,
    ) -> Result<Vec<Value>> {
        let raw = self.post_info_with_options(
            &json!({
                "type": "frontendOpenOrders",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )?;
        Ok(raw.as_array().cloned().unwrap_or_default())
    }

    /// Polls `frontendOpenOrders` first (`metadata_complete = true`), falling back to `openOrders`
    /// with `metadata_complete = false` so callers never mistake trigger-stripped responses for complete metadata (`R14-M7`).
    pub fn fetch_open_orders_with_metadata_opts(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
        opts: RequestOptions,
    ) -> Result<OpenOrdersSnapshot> {
        match self.fetch_frontend_open_orders_with_options(user_wallet, cfg, opts) {
            Ok(orders) => Ok(OpenOrdersSnapshot {
                orders,
                metadata_complete: true,
            }),
            Err(front_err) => {
                if is_governor_shed_error(&front_err) {
                    return Err(front_err);
                }
                tracing::warn!(
                    error = %front_err,
                    "frontendOpenOrders failed; falling back to openOrders with metadata_complete=false"
                );
                let orders = self.fetch_open_orders_with_options(user_wallet, cfg, opts)?;
                Ok(OpenOrdersSnapshot {
                    orders,
                    metadata_complete: false,
                })
            }
        }
    }

    pub fn fetch_open_orders_with_metadata(
        &self,
        user_wallet: &str,
        cfg: &ConfigMap,
    ) -> Result<OpenOrdersSnapshot> {
        let opts = RequestOptions::surveillance().with_timeout_sec(self.timeout_sec.min(2));
        self.fetch_open_orders_with_metadata_opts(user_wallet, cfg, opts)
    }

    /// Queries Hyperliquid `orderStatus` by `0x...` `cloid` hex (weight `2`) (`R14-M1`).
    /// Returns `Ok(None)` when the exchange responds with `status = "unknownOid"`.
    pub fn fetch_order_status_by_cloid(
        &self,
        user_wallet: &str,
        cloid_hex: &str,
        cfg: &ConfigMap,
    ) -> Result<Option<ExchangeOrderStatus>> {
        let opts =
            RequestOptions::surveillance_critical().with_timeout_sec(self.timeout_sec.min(2));
        let raw = self.post_info_with_options(
            &json!({
                "type": "orderStatus",
                "user": user_wallet.trim(),
                "oid": cloid_hex.trim(),
            }),
            cfg,
            opts,
        )?;

        let top_status = raw.get("status").and_then(Value::as_str).unwrap_or("");
        if top_status.eq_ignore_ascii_case("unknownOid") || raw.is_null() {
            return Ok(None);
        }

        let order_container = raw.get("order").unwrap_or(&raw);
        let inner = order_container.get("order").unwrap_or(order_container);
        let status_label = order_container
            .get("status")
            .and_then(Value::as_str)
            .or_else(|| inner.get("status").and_then(Value::as_str))
            .unwrap_or(top_status)
            .trim()
            .to_string();

        if status_label.is_empty() || status_label.eq_ignore_ascii_case("unknownOid") {
            return Ok(None);
        }

        let oid = parse_hl_u64_opt(inner.get("oid"))
            .or_else(|| parse_hl_u64_opt(order_container.get("oid")))
            .unwrap_or(0);
        let orig_sz = parse_hl_f64_opt(inner.get("origSz"))
            .or_else(|| parse_hl_f64_opt(inner.get("sz")))
            .unwrap_or(0.0);
        let remaining_sz = parse_hl_f64_opt(inner.get("sz")).unwrap_or(0.0);
        let limit_px = parse_hl_f64_opt(inner.get("limitPx")).unwrap_or(0.0);
        let avg_px = parse_hl_f64_opt(inner.get("avgPx"))
            .or_else(|| parse_hl_f64_opt(order_container.get("avgPx")))
            .filter(|&p| p > 0.0)
            .unwrap_or(limit_px);
        let filled_sz = if status_label.eq_ignore_ascii_case("filled") && remaining_sz <= 1e-12 {
            orig_sz
        } else {
            (orig_sz - remaining_sz).max(0.0)
        };
        let is_trigger = aegis_core::is_hl_trigger_order(inner);
        let cloid = inner
            .get("cloid")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        Ok(Some(ExchangeOrderStatus {
            oid,
            status: status_label,
            orig_sz,
            remaining_sz,
            filled_sz,
            limit_px,
            avg_px,
            is_trigger,
            cloid,
        }))
    }

    /// Polls `userFills` for `user_wallet` returning historical trade fills from Hyperliquid L1.
    pub fn fetch_user_fills(&self, user_wallet: &str, cfg: &ConfigMap) -> Result<Vec<Value>> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        let raw = self.post_info_with_options(
            &json!({
                "type": "userFills",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )?;
        Ok(raw.as_array().cloned().unwrap_or_default())
    }

    /// Polls `userFillsByTime` for `user_wallet` starting at `start_time_ms` (`R14-H4`, `R14-M4`).
    pub fn fetch_user_fills_by_time(
        &self,
        user_wallet: &str,
        start_time_ms: i64,
        end_time_ms: Option<i64>,
        aggregate_by_time: bool,
        cfg: &ConfigMap,
    ) -> Result<Vec<Value>> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        self.fetch_user_fills_by_time_with_options(
            user_wallet,
            start_time_ms,
            end_time_ms,
            aggregate_by_time,
            cfg,
            opts,
        )
    }

    /// Polls `userFillsByTime` for `user_wallet` starting at `start_time_ms` with explicit [`RequestOptions`].
    pub fn fetch_user_fills_by_time_with_options(
        &self,
        user_wallet: &str,
        start_time_ms: i64,
        end_time_ms: Option<i64>,
        aggregate_by_time: bool,
        cfg: &ConfigMap,
        opts: RequestOptions,
    ) -> Result<Vec<Value>> {
        let mut payload = json!({
            "type": "userFillsByTime",
            "user": user_wallet.trim(),
            "startTime": start_time_ms.max(0),
            "aggregateByTime": aggregate_by_time,
        });
        if let Some(end_ms) = end_time_ms {
            payload["endTime"] = json!(end_ms.max(0));
        }
        let raw = self.post_info_with_options(&payload, cfg, opts)?;
        Ok(raw.as_array().cloned().unwrap_or_default())
    }

    /// Polls `userFees` for `user_wallet` returning account maker/taker fee tiers (`Sec. 11`).
    pub fn fetch_user_fees(&self, user_wallet: &str, cfg: &ConfigMap) -> Result<Value> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        self.post_info_with_options(
            &json!({
                "type": "userFees",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )
    }

    /// Polls `extraAgents` for `user_wallet` returning registered API agent wallets and expiry timestamps (`Sec. 11`).
    pub fn fetch_extra_agents(&self, user_wallet: &str, cfg: &ConfigMap) -> Result<Vec<Value>> {
        let opts = RequestOptions::background_sync().with_timeout_sec(self.timeout_sec.min(8));
        let raw = self.post_info_with_options(
            &json!({
                "type": "extraAgents",
                "user": user_wallet.trim(),
            }),
            cfg,
            opts,
        )?;
        Ok(raw.as_array().cloned().unwrap_or_default())
    }

    /// Polls `userFunding` for `user_wallet` returning paginated historical funding ledger entries from Hyperliquid L1 (`Low` priority).
    pub fn fetch_user_funding(
        &self,
        user_wallet: &str,
        start_time_ms: Option<i64>,
        cfg: &ConfigMap,
    ) -> Result<Vec<Value>> {
        self.fetch_user_funding_paginated(
            user_wallet,
            start_time_ms,
            HL_USER_FUNDING_PAGE_LIMIT,
            HL_USER_FUNDING_MAX_PAGES,
            cfg,
        )
    }

    fn fetch_user_funding_paginated(
        &self,
        user_wallet: &str,
        start_time_ms: Option<i64>,
        page_limit: usize,
        max_pages: usize,
        cfg: &ConfigMap,
    ) -> Result<Vec<Value>> {
        let mut cursor_ms =
            start_time_ms.unwrap_or_else(|| (aegis_core::now_ms() - 90 * 86_400_000).max(0));
        let trimmed_user = user_wallet.trim();
        let page_limit = page_limit.max(1);
        let max_pages = max_pages.max(1);

        let mut out: Vec<Value> = Vec::new();
        let mut seen: HashSet<(i64, String, String, String, String)> = HashSet::new();
        let opts = RequestOptions::low_priority_sync().with_timeout_sec(self.timeout_sec.min(8));

        for page_idx in 0..max_pages {
            let raw = match self.post_info_with_options(
                &json!({
                    "type": "userFunding",
                    "user": trimmed_user,
                    "startTime": cursor_ms,
                }),
                cfg,
                opts,
            ) {
                Ok(v) => v,
                Err(e) => {
                    if page_idx == 0 {
                        return Err(e);
                    }
                    tracing::warn!(
                        page = page_idx,
                        cursor_ms,
                        error = %e,
                        "Hyperliquid userFunding pagination interrupted; returning partial ledger"
                    );
                    break;
                }
            };
            let page = raw.as_array().cloned().unwrap_or_default();
            let page_len = page.len();
            if page_len == 0 {
                break;
            }

            let mut max_time_ms: Option<i64> = None;
            let mut added_on_page = 0usize;
            for ev in page {
                if let Some(t) = parse_hl_i64_opt(ev.get("time")) {
                    max_time_ms = Some(max_time_ms.map_or(t, |m| m.max(t)));
                }
                if seen.insert(funding_event_dedup_key(&ev)) {
                    out.push(ev);
                    added_on_page += 1;
                }
            }

            if page_len < page_limit {
                break;
            }
            let Some(page_max) = max_time_ms else {
                break;
            };
            if page_max > cursor_ms {
                // Re-query inclusively at `page_max` so multiple coins sharing the boundary
                // timestamp past the 500-record cutoff are never skipped; `seen` deduplicates overlap.
                cursor_ms = page_max;
            } else if page_max == cursor_ms {
                // Saturated single millisecond (`>= page_limit` events at `cursor_ms`): advance past it.
                cursor_ms = page_max.saturating_add(1);
            } else if added_on_page > 0 {
                cursor_ms = cursor_ms.saturating_add(1);
            } else {
                // `page_max < cursor_ms` and zero new items: server ignored `startTime`.
                break;
            }
        }
        Ok(out)
    }

    /// Signs and posts an EIP-712 L1 action to `/exchange` with automatic single-retry on nonce collision (`5s` timeout, `0` HTTP retries).
    pub fn post_exchange_action<T: Serialize>(
        &self,
        action: &T,
        private_key: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<Value> {
        if !cfg.execution_mode().is_live_or_testnet() {
            return Err(AegisError::SecurityViolation(
                "Refused Hyperliquid /exchange action while execution_mode is PAPER".to_string(),
            ));
        }
        let is_testnet = is_testnet_configured(cfg);
        let url = resolve_exchange_url_for_network(cfg, is_testnet);
        let opts = RequestOptions::exchange_action().with_timeout_sec(self.timeout_sec.min(5));
        if let Some(ref cache) = self.ws_cache {
            cache.mark_order_submit();
        }
        for attempt in 0..2 {
            let nonce = next_monotonic_nonce(db);
            let sig = sign_l1_action(private_key, action, None, nonce, None, !is_testnet)?;
            let payload = json!({
                "action": serde_json::to_value(action).unwrap_or_default(),
                "nonce": nonce,
                "signature": {
                    "r": sig["r"],
                    "s": sig["s"],
                    "v": sig["v"],
                },
                "vaultAddress": Value::Null,
            });
            let Some(resp) = http_post_json_with_options(
                &self.client,
                self.timeout_sec,
                &url,
                &payload,
                cfg,
                opts,
                self.custom_governor.as_deref(),
            ) else {
                return Err(AegisError::Execution(format!(
                    "Hyperliquid /exchange request failed at '{url}'"
                )));
            };
            if attempt == 0 {
                let resp_lower = resp.to_string().to_ascii_lowercase();
                let is_err = resp.get("status").and_then(Value::as_str) != Some("ok");
                if is_err && resp_lower.contains("nonce") {
                    tracing::warn!(
                        nonce = nonce,
                        "Hyperliquid rejected nonce; bumping high-water mark and retrying once"
                    );
                    let _ = bump_nonce_high_water(1_000, db);
                    continue;
                }
            }
            return Ok(resp);
        }
        Err(AegisError::Execution(
            "Hyperliquid /exchange nonce retry exhausted".to_string(),
        ))
    }

    /// Submits a single [`OrderWire`] to `/exchange` and parses its [`ExchangeOrderAck`].
    /// Trigger orders (`t.trigger.is_some()`) first try `grouping = "positionTpsl"` and fall back once to `"na"`.
    #[allow(clippy::too_many_arguments)]
    pub fn submit_order_wire(
        &self,
        order: OrderWire,
        requested_qty: f64,
        ref_price: f64,
        fee_bps: f64,
        private_key: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<ExchangeOrderAck> {
        let is_trigger = order.t.trigger.is_some();
        let primary_grouping = if is_trigger { "positionTpsl" } else { "na" };
        let action = OrderAction {
            action_type: "order".to_string(),
            orders: vec![order.clone()],
            grouping: primary_grouping.to_string(),
        };
        let resp = self.post_exchange_action(&action, private_key, db, cfg)?;
        let ack = parse_exchange_order_ack(&resp, requested_qty, ref_price, fee_bps);
        if is_trigger && !ack.accepted {
            let fallback_action = OrderAction {
                action_type: "order".to_string(),
                orders: vec![order],
                grouping: "na".to_string(),
            };
            if let Ok(fb_resp) = self.post_exchange_action(&fallback_action, private_key, db, cfg) {
                return Ok(parse_exchange_order_ack(
                    &fb_resp,
                    requested_qty,
                    ref_price,
                    fee_bps,
                ));
            }
        }
        Ok(ack)
    }

    /// Submits a batch of [`OrderWire`]s to `/exchange` chunked at `<= 39` actions per signed payload (`Sec. 11`).
    pub fn submit_orders_batch(
        &self,
        orders: Vec<OrderWire>,
        orders_meta: &[(f64, f64, f64)],
        grouping: &str,
        private_key: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<Vec<ExchangeOrderAck>> {
        if orders.is_empty() {
            return Ok(Vec::new());
        }
        let mut all_acks = Vec::with_capacity(orders.len());
        let chunk_sz = HL_EXCHANGE_OPTIMAL_BATCH_CHUNK.max(1);
        for (chunk_idx, order_chunk) in orders.chunks(chunk_sz).enumerate() {
            let start = chunk_idx * chunk_sz;
            let end = (start + order_chunk.len()).min(orders_meta.len());
            let mut chunk_meta = Vec::with_capacity(order_chunk.len());
            for idx in 0..order_chunk.len() {
                if start + idx < end {
                    chunk_meta.push(orders_meta[start + idx]);
                } else {
                    chunk_meta.push((0.0, 0.0, 4.5));
                }
            }
            let action = OrderAction {
                action_type: "order".to_string(),
                orders: order_chunk.to_vec(),
                grouping: grouping.to_string(),
            };
            let resp = self.post_exchange_action(&action, private_key, db, cfg)?;
            let acks = parse_exchange_order_acks_batch(&resp, &chunk_meta);
            all_acks.extend(acks);
        }
        Ok(all_acks)
    }

    /// Submits a Hyperliquid L1 native TWAP order (`type = "twapOrder"`) to `/exchange` via `sign_l1_action`.
    pub fn submit_twap_order(
        &self,
        twap: TwapWire,
        private_key_hex: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<Value> {
        let action = TwapOrderAction::new(twap);
        self.post_exchange_action(&action, private_key_hex, db, cfg)
    }

    /// Cancels an active Hyperliquid L1 native TWAP order (`type = "twapCancel"`) via `sign_l1_action`.
    pub fn cancel_twap_order(
        &self,
        asset_index: u32,
        twap_id: u64,
        private_key_hex: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<Value> {
        let action = TwapCancelAction::new(asset_index, twap_id);
        self.post_exchange_action(&action, private_key_hex, db, cfg)
    }

    /// Submits a ladder of passive scale-order [`OrderWire`]s to `/exchange`, delegating cleanly
    /// to [`Self::submit_orders_batch`] with `grouping = "na"`.
    pub fn submit_scale_orders_batch(
        &self,
        wires: Vec<OrderWire>,
        private_key_hex: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<Value> {
        let (m, _, r) = cfg.effective_fee_rates_bps();
        let maker_fee_bps = m - r;
        let orders_meta: Vec<(f64, f64, f64)> = wires
            .iter()
            .map(|w| {
                let qty = w.s.parse::<f64>().unwrap_or(0.0).max(0.0);
                let px = w.p.parse::<f64>().unwrap_or(0.0).max(0.0);
                (qty, px, maker_fee_bps)
            })
            .collect();
        let acks = self.submit_orders_batch(wires, &orders_meta, "na", private_key_hex, db, cfg)?;
        let accepted = acks.iter().filter(|a| a.accepted).count();
        let rejected = acks.len().saturating_sub(accepted);
        let status = if acks.is_empty() || accepted > 0 {
            "ok"
        } else {
            "err"
        };
        Ok(json!({
            "status": status,
            "submitted": acks.len(),
            "accepted": accepted,
            "rejected": rejected,
            "acks": acks,
        }))
    }

    /// Cancels a resting order on Hyperliquid by `(asset_index, oid)`.
    pub fn cancel_order_wire(
        &self,
        asset_index: u32,
        oid: u64,
        private_key: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<Value> {
        self.cancel_orders_batch(
            vec![CancelWire {
                a: asset_index,
                o: oid,
            }],
            private_key,
            db,
            cfg,
        )
    }

    /// Cancels a batch of resting orders on Hyperliquid, chunked at `<= 39` actions per signed `/exchange` request (`Sec. 11`).
    pub fn cancel_orders_batch(
        &self,
        cancels: Vec<CancelWire>,
        private_key: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<Value> {
        if cancels.is_empty() {
            return Ok(json!({ "status": "ok" }));
        }
        let chunk_sz = HL_EXCHANGE_OPTIMAL_BATCH_CHUNK.max(1);
        if cancels.len() <= chunk_sz {
            let action = CancelAction {
                action_type: "cancel".to_string(),
                cancels,
            };
            return self.post_exchange_action(&action, private_key, db, cfg);
        }

        let mut merged_statuses: Vec<Value> = Vec::with_capacity(cancels.len());
        let mut last_resp = json!({ "status": "ok" });
        for chunk in cancels.chunks(chunk_sz) {
            let action = CancelAction {
                action_type: "cancel".to_string(),
                cancels: chunk.to_vec(),
            };
            let resp = self.post_exchange_action(&action, private_key, db, cfg)?;
            if resp.get("status").and_then(Value::as_str) != Some("ok") {
                return Ok(resp);
            }
            if let Some(statuses) = resp
                .pointer("/response/data/statuses")
                .and_then(Value::as_array)
            {
                merged_statuses.extend(statuses.iter().cloned());
            }
            last_resp = resp;
        }
        if !merged_statuses.is_empty() {
            Ok(json!({
                "status": "ok",
                "response": {
                    "type": "cancel",
                    "data": { "statuses": merged_statuses }
                }
            }))
        } else {
            Ok(last_resp)
        }
    }

    /// Queries Hyperliquid `/info` `activeAssetData` for `(user_wallet, coin)` and returns the parsed leverage mode.
    pub fn fetch_active_asset_data(
        &self,
        user_wallet: &str,
        coin: &str,
        cfg: &ConfigMap,
    ) -> Result<Option<ActiveAssetLeverage>> {
        let wallet_trimmed = user_wallet.trim();
        let coin_trimmed = coin.trim();
        if wallet_trimmed.is_empty() {
            return Err(AegisError::Validation(
                "wallet_address is empty for activeAssetData lookup".to_string(),
            ));
        }
        if coin_trimmed.is_empty() {
            return Err(AegisError::Validation(
                "coin is empty for activeAssetData lookup".to_string(),
            ));
        }
        let opts =
            RequestOptions::surveillance_critical().with_timeout_sec(self.timeout_sec.min(4));
        let raw = self.post_info_with_options(
            &json!({
                "type": "activeAssetData",
                "user": wallet_trimmed,
                "coin": coin_trimmed,
            }),
            cfg,
            opts,
        )?;
        Ok(parse_active_asset_leverage(&raw))
    }

    /// Submits a Hyperliquid L1 `updateLeverage` action to `/exchange` and verifies `status == "ok"`.
    pub fn update_leverage(
        &self,
        asset_index: u32,
        is_cross: bool,
        leverage: u32,
        private_key: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<Value> {
        if leverage == 0 {
            return Err(AegisError::Validation(
                "Hyperliquid updateLeverage requires leverage >= 1".to_string(),
            ));
        }
        let action = UpdateLeverageAction::new(asset_index, is_cross, leverage);
        let resp = self.post_exchange_action(&action, private_key, db, cfg)?;
        let status_str = resp.get("status").and_then(Value::as_str).unwrap_or("err");
        if status_str != "ok" {
            let err_msg = resp
                .get("response")
                .map(|v| {
                    v.as_str()
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| v.to_string())
                })
                .unwrap_or_else(|| "HL_UPDATE_LEVERAGE_STATUS_ERR".to_string());
            return Err(AegisError::Execution(format!(
                "Hyperliquid updateLeverage(asset={asset_index}, isCross={is_cross}, leverage={leverage}) rejected: {err_msg}"
            )));
        }
        Ok(resp)
    }

    /// Evicts `asset_index` from the shared cross-margin verification cache.
    pub fn invalidate_cross_margin_cache(&self, asset_index: u32) {
        self.cross_margin_cache.lock().remove(&asset_index);
    }

    fn cache_verified_cross_margin(&self, asset_index: u32, leverage: u32, verified_at_ms: i64) {
        let mut guard = self.cross_margin_cache.lock();
        if guard.len() > 512 {
            guard.retain(|_, &mut (_, ts)| {
                verified_at_ms >= ts
                    && verified_at_ms.saturating_sub(ts) < CROSS_MARGIN_CACHE_TTL_MS
            });
        }
        guard.insert(asset_index, (leverage, verified_at_ms));
    }

    /// Fail-closed pre-entry cross-margin verification and automatic isolated->cross switch.
    ///
    /// - Returns `Ok(CachedCross(lev))` immediately on a fresh (`< 15 min`) cache hit.
    /// - Queries `activeAssetData` on cache miss:
    ///   - `Cross(lev)` -> caches and returns `Ok(AlreadyCross(lev))` with zero `/exchange` calls.
    ///   - `Isolated(prev_lev)` -> calls `update_leverage(asset_index, true, target_lev)` and fails closed
    ///     with `ISOLATED_MARGIN_BLOCKED` on error.
    ///   - `Ok(None)` or `Err(_)` -> defensively calls `update_leverage(asset_index, true, target_lev)`
    ///     and fails closed with `CROSS_MARGIN_VERIFY_FAILED` on error.
    pub fn ensure_asset_cross_margin(
        &self,
        asset: &ExchangeAsset,
        wallet: &str,
        private_key: &str,
        db: Option<&DatabaseManager>,
        cfg: &ConfigMap,
    ) -> Result<CrossMarginCheckOutcome> {
        let now = now_ms();
        {
            let guard = self.cross_margin_cache.lock();
            if let Some(&(cached_lev, verified_at_ms)) = guard.get(&asset.asset_index) {
                if now >= verified_at_ms
                    && now.saturating_sub(verified_at_ms) < CROSS_MARGIN_CACHE_TTL_MS
                {
                    return Ok(CrossMarginCheckOutcome::CachedCross(cached_lev));
                }
            }
        }

        let coin = if !asset.coin.trim().is_empty() {
            asset.coin.trim()
        } else {
            asset.symbol.split('-').next().unwrap_or("").trim()
        };
        let target_lev = resolve_target_cross_leverage(asset.max_leverage, cfg);

        match self.fetch_active_asset_data(wallet, coin, cfg) {
            Ok(Some(ActiveAssetLeverage::Cross(lev))) => {
                self.cache_verified_cross_margin(asset.asset_index, lev, now_ms());
                Ok(CrossMarginCheckOutcome::AlreadyCross(lev))
            }
            Ok(Some(ActiveAssetLeverage::Isolated(prev_lev))) => {
                match self.update_leverage(
                    asset.asset_index,
                    true,
                    target_lev,
                    private_key,
                    db,
                    cfg,
                ) {
                    Ok(_) => {
                        self.cache_verified_cross_margin(asset.asset_index, target_lev, now_ms());
                        Ok(CrossMarginCheckOutcome::SwitchedFromIsolated {
                            from: prev_lev,
                            to: target_lev,
                        })
                    }
                    Err(e) => {
                        self.invalidate_cross_margin_cache(asset.asset_index);
                        Err(AegisError::Execution(format!(
                            "ISOLATED_MARGIN_BLOCKED: {} is in isolated {}x margin and updateLeverage(asset={}, isCross=true, leverage={}) failed: {e}",
                            asset.symbol, prev_lev, asset.asset_index, target_lev
                        )))
                    }
                }
            }
            Ok(None) => {
                tracing::warn!(
                    symbol = %asset.symbol,
                    asset_index = asset.asset_index,
                    target_lev,
                    "Hyperliquid activeAssetData lacked leverage mode; attempting defensive updateLeverage(isCross=true)"
                );
                match self.update_leverage(
                    asset.asset_index,
                    true,
                    target_lev,
                    private_key,
                    db,
                    cfg,
                ) {
                    Ok(_) => {
                        self.cache_verified_cross_margin(asset.asset_index, target_lev, now_ms());
                        Ok(CrossMarginCheckOutcome::EnforcedFallback(target_lev))
                    }
                    Err(e) => {
                        self.invalidate_cross_margin_cache(asset.asset_index);
                        Err(AegisError::Execution(format!(
                            "CROSS_MARGIN_VERIFY_FAILED: activeAssetData missing leverage mode for {} and updateLeverage(asset={}, isCross=true, leverage={}) failed: {e}",
                            asset.symbol, asset.asset_index, target_lev
                        )))
                    }
                }
            }
            Err(info_err) => {
                tracing::warn!(
                    symbol = %asset.symbol,
                    asset_index = asset.asset_index,
                    target_lev,
                    error = %info_err,
                    "Hyperliquid activeAssetData fetch failed; attempting defensive updateLeverage(isCross=true)"
                );
                match self.update_leverage(
                    asset.asset_index,
                    true,
                    target_lev,
                    private_key,
                    db,
                    cfg,
                ) {
                    Ok(_) => {
                        self.cache_verified_cross_margin(asset.asset_index, target_lev, now_ms());
                        Ok(CrossMarginCheckOutcome::EnforcedFallback(target_lev))
                    }
                    Err(e) => {
                        self.invalidate_cross_margin_cache(asset.asset_index);
                        Err(AegisError::Execution(format!(
                            "CROSS_MARGIN_VERIFY_FAILED: activeAssetData failed on {} ({info_err}) and updateLeverage(asset={}, isCross=true, leverage={}) failed: {e}",
                            asset.symbol, asset.asset_index, target_lev
                        )))
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_test_support::mock_http::{MockHttpResponse, MockHttpServer};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn test_url_validation_and_ack_parsing() {
        let cfg = ConfigMap::new();
        assert!(validate_hyperliquid_endpoint_url(
            "https://api.hyperliquid-testnet.xyz/info",
            &cfg
        ));
        assert!(validate_hyperliquid_endpoint_url(
            "http://127.0.0.1:18080/info",
            &cfg
        ));
        assert!(!validate_hyperliquid_endpoint_url(
            "http://api.hyperliquid.xyz/info",
            &cfg
        ));
        assert!(!validate_hyperliquid_endpoint_url(
            "https://evil.example.com/info",
            &cfg
        ));

        let resting_json = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [
                        { "resting": { "oid": 987654321u64 } }
                    ]
                }
            }
        });
        let ack = parse_exchange_order_ack(&resting_json, 1.5, 184.25, 1.5);
        assert!(ack.accepted);
        assert_eq!(ack.status, "RESTING");
        assert_eq!(ack.exchange_order_id.as_deref(), Some("hl-987654321"));

        let filled_json = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [
                        { "filled": { "oid": 123456u64, "totalSz": "14.5", "avgPx": "184.25" } }
                    ]
                }
            }
        });
        let f_ack = parse_exchange_order_ack(&filled_json, 14.5, 184.0, 1.5);
        assert!(f_ack.accepted);
        assert_eq!(f_ack.status, "FILLED");
        assert_eq!(f_ack.exchange_order_id.as_deref(), Some("hl-123456"));
        assert!((f_ack.filled_quantity - 14.5).abs() < 1e-9);
        assert!((f_ack.avg_fill_price - 184.25).abs() < 1e-9);

        // Batch ack parser handles mixed resting + rejected + waitingForTrigger statuses
        let batch_resp = json!({
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [
                        { "waitingForTrigger": { "oid": 5001u64 } },
                        { "error": "Insufficient margin" }
                    ]
                }
            }
        });
        let batch_acks =
            parse_exchange_order_acks_batch(&batch_resp, &[(1.0, 100.0, 4.5), (2.0, 200.0, 4.5)]);
        assert_eq!(batch_acks.len(), 2);
        assert!(batch_acks[0].accepted);
        assert_eq!(batch_acks[0].exchange_order_id.as_deref(), Some("hl-5001"));
        assert!(!batch_acks[1].accepted);
        assert_eq!(
            batch_acks[1].raw_error.as_deref(),
            Some("Insufficient margin")
        );
    }

    #[test]
    fn test_live_mode_routes_to_mainnet_even_with_stale_testnet_flag() {
        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "LIVE");
        cfg.insert("hyperliquid_testnet", "true");
        assert!(!is_testnet_configured(&cfg));
        assert_eq!(resolve_info_url(&cfg), HYPERLIQUID_INFO_URL);
        assert_eq!(resolve_exchange_url(&cfg), HYPERLIQUID_EXCHANGE_URL);

        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet", "false");
        assert!(is_testnet_configured(&cfg));
        assert_eq!(resolve_info_url(&cfg), HYPERLIQUID_TESTNET_INFO_URL);
    }

    #[test]
    fn test_fetch_user_funding_paginates_and_deduplicates_boundary() {
        let mut ledger: Vec<Value> = Vec::new();
        let base_ts = 1_795_000_000_000i64;
        for i in 0..498 {
            ledger.push(json!({
                "time": base_ts + i,
                "hash": format!("0x{:04x}", i),
                "delta": { "type": "funding", "coin": "BTC", "usdc": "0.10" }
            }));
        }
        let boundary1 = base_ts + 500;
        for (idx, coin) in ["ETH", "SOL", "ARB", "AVAX", "DOGE"].iter().enumerate() {
            ledger.push(json!({
                "time": boundary1,
                "hash": "0x0000",
                "delta": { "type": "funding", "coin": coin, "usdc": format!("0.2{}", idx) }
            }));
        }
        for i in 0..493 {
            ledger.push(json!({
                "time": boundary1 + 100 + i,
                "hash": format!("0x1{:04x}", i),
                "delta": { "type": "funding", "coin": "OP", "usdc": "-0.05" }
            }));
        }
        let boundary2 = boundary1 + 1_000;
        for coin in ["SUI", "TAO", "PYTH"] {
            ledger.push(json!({
                "time": boundary2,
                "hash": "0x0000",
                "delta": { "type": "funding", "coin": coin, "usdc": "0.75" }
            }));
        }
        for i in 0..4 {
            ledger.push(json!({
                "time": boundary2 + 100 + i,
                "hash": format!("0x2{:04x}", i),
                "delta": { "type": "funding", "coin": "MET", "usdc": "1.25" }
            }));
        }
        let expected_total = ledger.len();

        let requested_cursors = Arc::new(Mutex::new(Vec::<i64>::new()));
        let cursors_clone = Arc::clone(&requested_cursors);
        let ledger_arc = Arc::new(ledger);
        let ledger_clone = Arc::clone(&ledger_arc);

        let srv = MockHttpServer::start_json(move |_path, body| {
            let start_time = body.get("startTime").and_then(Value::as_i64).unwrap_or(0);
            cursors_clone.lock().push(start_time);
            let slice: Vec<Value> = ledger_clone
                .iter()
                .filter(|ev| ev["time"].as_i64().unwrap() >= start_time)
                .take(HL_USER_FUNDING_PAGE_LIMIT)
                .cloned()
                .collect();
            (200, Value::Array(slice))
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(5);
        let fetched = client
            .fetch_user_funding(
                "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23",
                Some(base_ts),
                &cfg,
            )
            .expect("paginated userFunding fetch succeeds");

        assert_eq!(fetched.len(), expected_total);
        let keys: HashSet<_> = fetched.iter().map(funding_event_dedup_key).collect();
        assert_eq!(keys.len(), expected_total);
        for coin in ["ETH", "SOL", "ARB", "AVAX", "DOGE"] {
            assert!(keys
                .iter()
                .any(|(t, c, _, _, _)| *t == boundary1 && c == coin));
        }
        for coin in ["SUI", "TAO", "PYTH"] {
            assert!(keys
                .iter()
                .any(|(t, c, _, _, _)| *t == boundary2 && c == coin));
        }
        let cursors = requested_cursors.lock().clone();
        assert_eq!(cursors, vec![base_ts, boundary1, boundary2]);
    }

    #[test]
    fn test_fetch_user_funding_saturated_ms_and_n_dedup() {
        let ledger = Arc::new(vec![
            json!({ "time": 1000, "hash": "0x0", "n": 1, "delta": { "type": "funding", "coin": "BTC", "usdc": "0.1" } }),
            json!({ "time": 1000, "hash": "0x0", "n": 2, "delta": { "type": "funding", "coin": "BTC", "usdc": "0.1" } }),
            json!({ "time": 1000, "hash": "0x0", "n": 3, "delta": { "type": "funding", "coin": "ETH", "usdc": "0.2" } }),
            json!({ "time": 2000, "hash": "0x1", "n": 4, "delta": { "type": "funding", "coin": "SOL", "usdc": "0.3" } }),
        ]);
        let ledger_clone = Arc::clone(&ledger);
        let srv = MockHttpServer::start_json(move |_path, body| {
            let start_time = body.get("startTime").and_then(Value::as_i64).unwrap_or(0);
            let slice: Vec<Value> = ledger_clone
                .iter()
                .filter(|ev| ev["time"].as_i64().unwrap() >= start_time)
                .take(3)
                .cloned()
                .collect();
            (200, Value::Array(slice))
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(5);
        let fetched = client
            .fetch_user_funding_paginated("0xabc", Some(1000), 3, 10, &cfg)
            .expect("saturated ms pagination succeeds");
        assert_eq!(fetched.len(), 4);
    }

    #[test]
    fn test_info_retry_backoff_helpers() {
        assert!(is_idempotent_info_url(
            "https://api.hyperliquid-testnet.xyz/info"
        ));
        assert!(is_idempotent_info_url("http://127.0.0.1:18080/info/"));
        assert!(!is_idempotent_info_url(
            "https://api.hyperliquid-testnet.xyz/exchange"
        ));
        assert!(!is_idempotent_info_url("http://127.0.0.1:18080/exchange/"));
        assert!(!is_idempotent_info_url("http://127.0.0.1:18080/info/other"));

        for code in [429u16, 502, 503, 504] {
            assert!(is_retryable_info_status(code));
        }
        for code in [200u16, 400, 401, 404, 500] {
            assert!(!is_retryable_info_status(code));
        }

        assert_eq!(compute_info_retry_backoff_ms(0, None), 250);
        assert_eq!(compute_info_retry_backoff_ms(1, None), 650);
        assert_eq!(
            compute_info_retry_backoff_ms(0, Some("Wed, 21 Oct 2015 07:28:00 GMT")),
            250
        );
        assert_eq!(compute_info_retry_backoff_ms(0, Some("0")), 0);
        assert_eq!(compute_info_retry_backoff_ms(0, Some("1")), 1_000);
        assert_eq!(compute_info_retry_backoff_ms(1, Some("10")), 2_000);

        // Verify jitter stays bounded in [0.75, 1.25] * 1000ms before cap
        for _ in 0..20 {
            let (ms, raw) = compute_info_retry_backoff_ms_with_opts(0, 429, Some("1"), 2_000, true);
            assert_eq!(raw, 1_000);
            assert!((750..=1_250).contains(&ms));
        }
    }

    #[test]
    fn test_http_post_json_retries_info_only_and_never_retries_exchange() {
        let info_calls = Arc::new(AtomicUsize::new(0));
        let exchange_calls = Arc::new(AtomicUsize::new(0));
        let scenario = Arc::new(Mutex::new("info_429_once"));

        let info_calls_srv = Arc::clone(&info_calls);
        let exchange_calls_srv = Arc::clone(&exchange_calls);
        let scenario_srv = Arc::clone(&scenario);

        let srv = MockHttpServer::start(move |req| {
            let mode = *scenario_srv.lock();
            if req.path == "/info" {
                let n = info_calls_srv.fetch_add(1, Ordering::SeqCst) + 1;
                return match mode {
                    "info_429_once" => {
                        if n == 1 {
                            MockHttpResponse::json(429, &json!({ "error": "rate_limited" }))
                                .with_header("Retry-After", "0")
                        } else {
                            MockHttpResponse::ok_json(&json!({ "ok": true, "attempt": n }))
                        }
                    }
                    "info_429_then_502_then_ok" => {
                        if n == 1 {
                            MockHttpResponse::json(429, &json!({ "error": "rate_limited" }))
                        } else if n == 2 {
                            MockHttpResponse::json(502, &json!({ "error": "bad_gateway" }))
                                .with_header("Retry-After", "0")
                        } else {
                            MockHttpResponse::ok_json(&json!({ "ok": true, "attempt": n }))
                        }
                    }
                    "info_retry_after_clamped" => {
                        if n == 1 {
                            MockHttpResponse::json(429, &json!({ "error": "rate_limited" }))
                                .with_header("Retry-After", "10")
                        } else {
                            MockHttpResponse::ok_json(&json!({ "clamped_ok": true, "attempt": n }))
                        }
                    }
                    "info_exhaust_503" => {
                        MockHttpResponse::json(503, &json!({ "error": "unavailable" }))
                    }
                    _ => MockHttpResponse::ok_json(&json!({ "ok": true })),
                };
            }
            if req.path == "/exchange" {
                exchange_calls_srv.fetch_add(1, Ordering::SeqCst);
                return match mode {
                    "exchange_429" => {
                        MockHttpResponse::json(429, &json!({ "error": "rate_limited" }))
                            .with_header("Retry-After", "0")
                    }
                    "exchange_502" => {
                        MockHttpResponse::json(502, &json!({ "error": "bad_gateway" }))
                    }
                    _ => MockHttpResponse::ok_json(&json!({ "status": "ok" })),
                };
            }
            MockHttpResponse::json(404, &json!({ "error": "not_found" }))
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = shared_blocking_client_opts(5, true);
        let info_url = srv.url("/info");
        let exchange_url = srv.url("/exchange");
        let payload = json!({ "type": "allMids" });

        // 1. /info retries 429 once and succeeds with JSON
        *scenario.lock() = "info_429_once";
        info_calls.store(0, Ordering::SeqCst);
        let res1 = http_post_json(&client, 5, 5, &info_url, &payload, &cfg)
            .expect("/info should succeed after 1 retry on 429");
        assert_eq!(res1, json!({ "ok": true, "attempt": 2 }));
        assert_eq!(info_calls.load(Ordering::SeqCst), 2);

        // 2. /info retries twice (429 -> 502 -> 200) and succeeds with JSON
        *scenario.lock() = "info_429_then_502_then_ok";
        info_calls.store(0, Ordering::SeqCst);
        let res2 = http_post_json(&client, 5, 5, &info_url, &payload, &cfg)
            .expect("/info should succeed after 2 retries across 429 and 502");
        assert_eq!(res2, json!({ "ok": true, "attempt": 3 }));
        assert_eq!(info_calls.load(Ordering::SeqCst), 3);

        // 3. /info honors integer Retry-After jittered & clamped to <= 2000ms (10s header does NOT sleep 10s)
        *scenario.lock() = "info_retry_after_clamped";
        info_calls.store(0, Ordering::SeqCst);
        let started = Instant::now();
        let res3 = http_post_json(&client, 5, 5, &info_url, &payload, &cfg)
            .expect("/info should succeed after clamped Retry-After");
        let elapsed = started.elapsed();
        assert_eq!(res3, json!({ "clamped_ok": true, "attempt": 2 }));
        assert_eq!(info_calls.load(Ordering::SeqCst), 2);
        assert!(elapsed >= Duration::from_millis(1_800));
        assert!(elapsed < Duration::from_secs(5));

        // 4. /info bounds retries at max 2 (3 total attempts) on persistent 503
        *scenario.lock() = "info_exhaust_503";
        info_calls.store(0, Ordering::SeqCst);
        let res4 = http_post_json(
            &client,
            5,
            5,
            &info_url,
            &json!({ "type": "frontendOpenOrders" }),
            &cfg,
        );
        assert!(res4.is_none());
        assert_eq!(info_calls.load(Ordering::SeqCst), 3);

        // 5. /exchange NEVER retries on 429 or 502
        *scenario.lock() = "exchange_429";
        exchange_calls.store(0, Ordering::SeqCst);
        let ex_429 = http_post_json(
            &client,
            5,
            5,
            &exchange_url,
            &json!({ "action": { "type": "order" } }),
            &cfg,
        );
        assert!(ex_429.is_none());
        assert_eq!(exchange_calls.load(Ordering::SeqCst), 1);

        *scenario.lock() = "exchange_502";
        exchange_calls.store(0, Ordering::SeqCst);
        let ex_502 = http_post_json(
            &client,
            5,
            5,
            &exchange_url,
            &json!({ "action": { "type": "cancel" } }),
            &cfg,
        );
        assert!(ex_502.is_none());
        assert_eq!(exchange_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_parse_l2_book_depth_multi_level_boundaries_and_malformed_books() {
        let book = json!({
            "coin": "SOL",
            "levels": [
                [
                    { "px": "100.00", "sz": "2.0", "n": 1 },
                    { "px": "99.90", "sz": "3.0", "n": 2 },
                    { "px": 99.85, "sz": 1.0, "n": 1 },
                    { "px": "99.84", "sz": "50.0", "n": 4 }
                ],
                [
                    { "px": "100.10", "sz": "1.5", "n": 1 },
                    { "px": "100.25", "sz": "2.0", "n": 2 },
                    { "px": "100.26", "sz": "100.0", "n": 5 }
                ]
            ]
        });
        let snap = parse_l2_book_depth(&book).expect("valid multi-level l2Book should parse");
        assert!((snap.best_bid - 100.0).abs() < 1e-9);
        assert!((snap.best_ask - 100.10).abs() < 1e-9);
        let expected_spread_bps = ((100.10 - 100.0) / 100.05) * 10_000.0;
        assert!((snap.spread_bps - expected_spread_bps).abs() < 1e-6);
        let expected_bid_depth = 100.0 * 2.0 + 99.90 * 3.0 + 99.85 * 1.0;
        let expected_ask_depth = 100.10 * 1.5 + 100.25 * 2.0;
        assert!((snap.bid_depth_15bps_usdc - expected_bid_depth).abs() < 1e-6);
        assert!((snap.ask_depth_15bps_usdc - expected_ask_depth).abs() < 1e-6);

        let locked = json!({
            "levels": [
                [{ "px": "10.0", "sz": "5.0" }],
                [{ "px": "10.0", "sz": "4.0" }]
            ]
        });
        let locked_snap = parse_l2_book_depth(&locked).expect("locked book should parse");
        assert!((locked_snap.spread_bps - 0.0).abs() < 1e-9);
        assert!((locked_snap.bid_depth_15bps_usdc - 50.0).abs() < 1e-6);
        assert!((locked_snap.ask_depth_15bps_usdc - 40.0).abs() < 1e-6);

        let wide = json!({
            "levels": [
                [{ "px": "0.009973", "sz": "50000" }],
                [{ "px": "0.010027", "sz": "50000" }]
            ]
        });
        let wide_snap = parse_l2_book_depth(&wide).expect("wide book should parse");
        assert!((wide_snap.spread_bps - 54.0).abs() < 1e-6);

        let no_sz = json!({
            "levels": [
                [{ "px": "100.0" }],
                [{ "px": "100.1" }]
            ]
        });
        let no_sz_snap = parse_l2_book_depth(&no_sz).expect("px-only book should parse");
        assert!((no_sz_snap.best_bid - 100.0).abs() < 1e-9);
        assert!((no_sz_snap.best_ask - 100.1).abs() < 1e-9);
        assert_eq!(no_sz_snap.bid_depth_15bps_usdc, 0.0);
        assert_eq!(no_sz_snap.ask_depth_15bps_usdc, 0.0);

        for bad in [
            json!({}),
            json!({ "levels": [] }),
            json!({ "levels": [[{"px": "100.0", "sz": "1.0"}]] }),
            json!({ "levels": [[], [{"px": "100.0", "sz": "1.0"}]] }),
            json!({ "levels": [[{"px": "100.0", "sz": "1.0"}], []] }),
            json!({ "levels": [[{"px": "101.0", "sz": "1.0"}], [{"px": "100.0", "sz": "1.0"}]] }),
            json!({ "levels": [[{"px": "0.0", "sz": "1.0"}], [{"px": "100.0", "sz": "1.0"}]] }),
            json!({ "levels": [[{"px": "bad", "sz": "1.0"}], [{"px": "100.0", "sz": "1.0"}]] }),
        ] {
            assert!(
                parse_l2_book_depth(&bad).is_none(),
                "Expected None for malformed/empty book: {bad}"
            );
        }
    }

    #[test]
    fn test_fetch_l2_book_depth_and_bbo_delegation() {
        let srv = MockHttpServer::start_json(|_path, body| {
            let coin = body.get("coin").and_then(Value::as_str).unwrap_or("");
            if coin == "SOL" {
                (
                    200,
                    json!({
                        "levels": [
                            [{"px": "184.20", "sz": "2.0"}, {"px": "183.50", "sz": "50.0"}],
                            [{"px": "184.29", "sz": "3.0"}, {"px": "185.00", "sz": "50.0"}]
                        ]
                    }),
                )
            } else {
                (200, json!({ "levels": [[], []] }))
            }
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(5);
        let depth = client
            .fetch_l2_book_depth("SOL", &cfg)
            .unwrap()
            .expect("SOL depth snapshot");
        assert!((depth.best_bid - 184.20).abs() < 1e-9);
        assert!((depth.best_ask - 184.29).abs() < 1e-9);
        assert!((depth.bid_depth_15bps_usdc - 368.40).abs() < 1e-6);
        assert!((depth.ask_depth_15bps_usdc - 552.87).abs() < 1e-6);

        let bbo = client
            .fetch_l2_book("SOL", &cfg)
            .unwrap()
            .expect("SOL BBO tuple");
        assert_eq!(bbo, (depth.best_bid, depth.best_ask));
        assert!(client.fetch_l2_book_depth("EMPTY", &cfg).unwrap().is_none());
    }

    #[test]
    fn test_fetch_user_vault_equities_and_vault_details() {
        let srv = MockHttpServer::start_json(|_path, body| {
            let typ = body.get("type").and_then(Value::as_str).unwrap_or("");
            match typ {
                "userVaultEquities" => {
                    let user = body.get("user").and_then(Value::as_str).unwrap_or("");
                    if user == "0xbad" {
                        (200, json!({ "error": "unexpected object" }))
                    } else {
                        (
                            200,
                            json!([{
                                "vaultAddress": "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303",
                                "equity": "202.400584",
                                "lockedUntilTimestamp": 1_793_779_590_878i64
                            }]),
                        )
                    }
                }
                "vaultDetails" => {
                    let addr = body
                        .get("vaultAddress")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if addr == "0x0000000000000000000000000000000000000000" {
                        (200, Value::Null)
                    } else {
                        (
                            200,
                            json!({
                                "name": "Hyperliquidity Provider (HLP)",
                                "vaultAddress": addr,
                                "leader": "0x677d831aef5328190852e24f13c46cac05f984e7",
                                "isClosed": false,
                                "apr": 0.0814,
                                "followerState": {
                                    "vaultEquity": "202.400584",
                                    "pnl": "0.92",
                                    "allTimePnl": "1.34",
                                    "daysFollowing": 25,
                                    "lockupUntil": 1_793_779_590_878i64
                                }
                            }),
                        )
                    }
                }
                _ => (404, json!({ "error": "unknown" })),
            }
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(5);
        let eqs = client
            .fetch_user_vault_equities("0x2c7536e3605d9c16a7a3d7b1898e529396a65c23", &cfg)
            .expect("userVaultEquities succeeds");
        assert_eq!(eqs.len(), 1);
        assert_eq!(
            eqs[0]["vaultAddress"],
            "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303"
        );

        assert!(client.fetch_user_vault_equities("0xbad", &cfg).is_err());

        let det = client
            .fetch_vault_details(
                "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303",
                "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23",
                &cfg,
            )
            .expect("vaultDetails succeeds")
            .expect("vaultDetails object present");
        assert_eq!(det["name"], "Hyperliquidity Provider (HLP)");

        let null_det = client
            .fetch_vault_details(
                "0x0000000000000000000000000000000000000000",
                "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23",
                &cfg,
            )
            .expect("null vaultDetails returns Ok(None)");
        assert!(null_det.is_none());
    }

    #[test]
    fn test_r14_h4_rest_weight_governor_priority_lanes_variable_debits_and_loopback_bypass() {
        // Loopback hosts auto-bypass
        assert!(RestWeightGovernor::for_url("http://127.0.0.1:8080/info", 900).is_none());
        assert!(RestWeightGovernor::for_url("http://localhost:8080/info", 900).is_none());
        assert!(RestWeightGovernor::for_url("http://[::1]:8080/info", 900).is_none());
        assert!(RestWeightGovernor::for_url("https://api.hyperliquid.xyz/info", 900).is_some());

        let gov = Arc::new(RestWeightGovernor::new_enforced(900));
        assert!((gov.snapshot_tokens() - 600.0).abs() < 1e-6);

        // Drain Low priority (floor 450): 7 requests * 20 = 140 -> 460 remaining, 8th (20 -> 440 < 450) sheds!
        for _ in 0..7 {
            assert!(gov.try_acquire(RequestPriority::Low, 20).is_ok());
        }
        assert!(gov.try_acquire(RequestPriority::Low, 20).is_err());

        // Variable item debit (e.g. 121 candles -> ceil(121/60) = 3)
        let candle_req = json!({ "type": "candleSnapshot" });
        let candle_resp = Value::Array(vec![json!({}); 121]);
        assert_eq!(
            RestWeightGovernor::variable_item_debit(&candle_req, &candle_resp),
            3
        );
        let fills_req = json!({ "type": "userFillsByTime" });
        let fills_resp = Value::Array(vec![json!({}); 41]);
        assert_eq!(
            RestWeightGovernor::variable_item_debit(&fills_req, &fills_resp),
            3
        );

        // Normal (floor 300) and High (floor 150) remain available; Critical (floor 0) retains 150 exclusive reserve!
        assert!(gov.try_acquire(RequestPriority::Normal, 20).is_ok());
        for _ in 0..14 {
            let _ = gov.try_acquire(RequestPriority::High, 20);
        }
        assert!(gov.try_acquire(RequestPriority::High, 20).is_err());
        assert!(gov.try_acquire(RequestPriority::Critical, 20).is_ok());
        assert!(gov.try_acquire(RequestPriority::Critical, 2).is_ok());

        // Wire governor to MockHttpServer and verify Low candleSnapshot is shed while Critical passes
        let srv = MockHttpServer::start_json(|path, _body| {
            if path == "/exchange" {
                (200, json!({ "status": "ok" }))
            } else {
                (200, json!([]))
            }
        });
        let gov2 = Arc::new(RestWeightGovernor::new_enforced(900));
        // Exhaust tokens down to ~455 (above Low floor by only 5)
        for _ in 0..7 {
            let _ = gov2.try_acquire(RequestPriority::Low, 20);
        }
        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");
        let client = HyperliquidHttpClient::new(5).with_governor(Arc::clone(&gov2));
        // CandleSnapshot (weight 20, Low) sheds immediately without hitting server!
        assert!(client
            .fetch_candle_snapshot("BTC", "1h", 0, 1000, &cfg)
            .is_err());
        assert_eq!(srv.request_count(), 0);
        // Critical l2Book (weight 2) still hits server!
        let _ = client.fetch_l2_book_critical("BTC", &cfg);
        assert_eq!(srv.request_count(), 1);
    }

    #[test]
    fn test_r14_m7_m1_sec11_open_orders_metadata_order_status_fees_agents_and_39_chunking() {
        let srv = MockHttpServer::start(move |req| {
            if req.path == "/info" {
                match req
                    .json_body
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                {
                    "frontendOpenOrders" => {
                        if req.json_body.get("user").and_then(Value::as_str) == Some("0xfailfront")
                        {
                            MockHttpResponse::json(500, &json!({ "error": "boom" }))
                        } else {
                            MockHttpResponse::ok_json(&json!([{ "coin": "ETH", "oid": 11 }]))
                        }
                    }
                    "openOrders" => {
                        MockHttpResponse::ok_json(&json!([{ "coin": "ETH", "oid": 22 }]))
                    }
                    "orderStatus" => {
                        match req
                            .json_body
                            .get("oid")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                        {
                            "0xunknown" => {
                                MockHttpResponse::ok_json(&json!({ "status": "unknownOid" }))
                            }
                            _ => MockHttpResponse::ok_json(&json!({
                                "status": "order",
                                "order": {
                                    "status": "filled",
                                    "order": {
                                        "oid": 77777u64,
                                        "origSz": "10.0",
                                        "sz": "0.0",
                                        "limitPx": "180.0",
                                        "avgPx": "179.95",
                                        "cloid": "0xfilled"
                                    }
                                }
                            })),
                        }
                    }
                    "userFillsByTime" => {
                        MockHttpResponse::ok_json(&json!([{ "coin": "ETH", "px": "180.0" }]))
                    }
                    "userFees" => MockHttpResponse::ok_json(&json!({
                        "userCrossRate": "0.00042",
                        "userAddRate": "0.00012"
                    })),
                    "extraAgents" => MockHttpResponse::ok_json(
                        &json!([{ "name": "aegis", "address": "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23", "validUntil": 9999999999999i64 }]),
                    ),
                    _ => MockHttpResponse::ok_json(&json!([])),
                }
            } else {
                let n = req
                    .json_body
                    .pointer("/action/orders")
                    .and_then(Value::as_array)
                    .map(Vec::len)
                    .or_else(|| {
                        req.json_body
                            .pointer("/action/cancels")
                            .and_then(Value::as_array)
                            .map(Vec::len)
                    })
                    .unwrap_or(1);
                let statuses: Vec<Value> = (0..n)
                    .map(|i| json!({ "resting": { "oid": (1000 + i) as u64 } }))
                    .collect();
                MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": statuses } }
                }))
            }
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(5);

        let front = client
            .fetch_open_orders_with_metadata("0xok", &cfg)
            .unwrap();
        assert!(front.metadata_complete);
        assert_eq!(front.orders.len(), 1);

        let fallback = client
            .fetch_open_orders_with_metadata("0xfailfront", &cfg)
            .unwrap();
        assert!(!fallback.metadata_complete);
        assert_eq!(fallback.orders.len(), 1);

        assert!(client
            .fetch_order_status_by_cloid("0xok", "0xunknown", &cfg)
            .unwrap()
            .is_none());
        let filled = client
            .fetch_order_status_by_cloid("0xok", "0xfilled", &cfg)
            .unwrap()
            .unwrap();
        assert_eq!(filled.oid, 77777);
        assert_eq!(filled.status, "filled");
        assert!((filled.filled_sz - 10.0).abs() < 1e-6);
        assert!((filled.avg_px - 179.95).abs() < 1e-6);

        assert_eq!(
            client
                .fetch_user_fills_by_time("0xok", 1000, None, true, &cfg)
                .unwrap()
                .len(),
            1
        );
        let fees = client.fetch_user_fees("0xok", &cfg).unwrap();
        assert_eq!(parse_user_fee_rates_bps(&fees), Some((1.2, 4.2)));
        assert_eq!(client.fetch_extra_agents("0xok", &cfg).unwrap().len(), 1);

        // 45 cancels chunked at 39 -> 2 /exchange calls (39 + 6)
        srv.clear_requests();
        let pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let cancels: Vec<CancelWire> = (1..=45).map(|o| CancelWire { a: 0, o }).collect();
        let cancel_res = client.cancel_orders_batch(cancels, pk, None, &cfg).unwrap();
        assert_eq!(
            cancel_res
                .pointer("/response/data/statuses")
                .and_then(Value::as_array)
                .map(Vec::len),
            Some(45)
        );
        let ex_reqs: Vec<_> = srv
            .requests()
            .into_iter()
            .filter(|r| r.path == "/exchange")
            .collect();
        assert_eq!(ex_reqs.len(), 2);
        assert_eq!(
            ex_reqs[0]
                .json_body
                .pointer("/action/cancels")
                .and_then(Value::as_array)
                .map(Vec::len),
            Some(39)
        );
        assert_eq!(
            ex_reqs[1]
                .json_body
                .pointer("/action/cancels")
                .and_then(Value::as_array)
                .map(Vec::len),
            Some(6)
        );
    }

    #[test]
    #[should_panic(expected = "HTTP IO forbidden under execution_lock")]
    fn test_r14_h2_debug_assert_catches_http_under_execution_lock() {
        let srv = MockHttpServer::start_static(200, &json!({}));
        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(2);
        let _guard = crate::lock_guard::acquire_execution_lock();
        let _ = client.fetch_all_mids(&cfg);
    }

    #[test]
    fn test_funding_history_pagination_variable_debit_and_blocking_pace() {
        let fh_req = json!({ "type": "fundingHistory" });
        assert_eq!(
            RestWeightGovernor::base_weight_for_request(
                "https://api.hyperliquid.xyz/info",
                &fh_req
            ),
            20
        );
        assert_eq!(
            RestWeightGovernor::variable_item_debit(&fh_req, &Value::Array(vec![json!({}); 41])),
            3
        );

        let srv = MockHttpServer::start_json(|_path, body| {
            let typ = body.get("type").and_then(Value::as_str).unwrap_or("");
            if typ != "fundingHistory" {
                return (404, json!({}));
            }
            let start_t = body.get("startTime").and_then(Value::as_i64).unwrap_or(0);
            if start_t == 1_000 {
                let page: Vec<Value> = (0..500i64)
                    .map(|i| {
                        json!({
                            "coin": "BTC",
                            "fundingRate": "0.0000125",
                            "time": 1_000 + i * 3_600_000,
                        })
                    })
                    .collect();
                (200, Value::Array(page))
            } else {
                (
                    200,
                    json!([
                        { "coin": "BTC", "fundingRate": "0.00002", "time": start_t },
                        { "coin": "BTC", "fundingRate": "0.00003", "time": start_t + 3_600_000 }
                    ]),
                )
            }
        });

        let gov = Arc::new(RestWeightGovernor::new_enforced(900));
        // Drain below Normal floor (300) slightly, then confirm blocking_pace waits for refill
        for _ in 0..16 {
            let _ = gov.try_acquire(RequestPriority::Normal, 20);
        }
        assert!(gov.try_acquire(RequestPriority::Normal, 20).is_err());

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_mainnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(5).with_governor(Arc::clone(&gov));
        let history = client
            .fetch_funding_history_for_network(
                "BTC",
                1_000,
                None,
                &cfg,
                false,
                RequestOptions::historical_backfill(),
            )
            .expect("paginated fundingHistory succeeds with blocking pace");
        assert_eq!(history.len(), 502);
        assert_eq!(srv.request_count(), 2);
    }

    #[test]
    fn test_governor_shed_error_skips_open_orders_fallback_while_http_500_falls_back() {
        let srv = MockHttpServer::start(move |req| {
            let typ = req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("");
            match typ {
                "frontendOpenOrders" => {
                    if req.json_body.get("user").and_then(Value::as_str) == Some("0xfailfront") {
                        MockHttpResponse::json(500, &json!({ "error": "boom" }))
                    } else {
                        MockHttpResponse::ok_json(&json!([{ "coin": "ETH", "oid": 11 }]))
                    }
                }
                "openOrders" => MockHttpResponse::ok_json(&json!([{ "coin": "ETH", "oid": 22 }])),
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        // Drain High lane (floor 150) down to 160 tokens so weight-20 frontendOpenOrders sheds (> 150ms wait).
        let gov = Arc::new(RestWeightGovernor::new_enforced(900));
        for _ in 0..22 {
            assert!(gov.try_acquire(RequestPriority::High, 20).is_ok());
        }
        assert!(gov.try_acquire(RequestPriority::High, 20).is_err());

        let shed_client = HyperliquidHttpClient::new(5).with_governor(Arc::clone(&gov));
        let shed_err = shed_client
            .fetch_open_orders_with_metadata("0xfailfront", &cfg)
            .expect_err("governor-shed frontendOpenOrders must fail without fallback");
        assert!(
            is_governor_shed_error(&shed_err),
            "expected governor shed error, got: {shed_err}"
        );
        assert_eq!(
            srv.request_count(),
            0,
            "neither frontendOpenOrders nor fallback openOrders should hit HTTP when locally shed"
        );

        // HTTP 500 is NOT a governor shed error and must still fall back to openOrders.
        let fresh_client = HyperliquidHttpClient::new(5);
        let http_err = fresh_client
            .fetch_frontend_open_orders("0xfailfront", &cfg)
            .expect_err("HTTP 500 must error on frontendOpenOrders");
        assert!(
            !is_governor_shed_error(&http_err),
            "HTTP 500 must not be classified as governor shed: {http_err}"
        );
        srv.clear_requests();

        let fallback = fresh_client
            .fetch_open_orders_with_metadata("0xfailfront", &cfg)
            .expect("HTTP 500 on frontendOpenOrders must fall back to openOrders");
        assert!(!fallback.metadata_complete);
        assert_eq!(fallback.orders.len(), 1);
        assert_eq!(
            fallback.orders[0].get("oid").and_then(Value::as_u64),
            Some(22)
        );
        assert_eq!(srv.request_count(), 2);
    }

    #[test]
    fn test_with_blocking_pace_paces_across_token_refill_cleanly() {
        let srv = MockHttpServer::start_json(|_path, body| {
            let typ = body.get("type").and_then(Value::as_str).unwrap_or("");
            if typ == "userFillsByTime" {
                (200, json!([{ "coin": "SOL", "px": "70.0" }]))
            } else {
                (404, json!({}))
            }
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let non_blocking = RequestOptions::background_sync().with_timeout_sec(5);
        assert!(!non_blocking.blocking_pace);
        let blocking = non_blocking.with_blocking_pace(true);
        assert!(blocking.blocking_pace);
        assert_eq!(blocking.timeout_sec, 5);

        // Drain Normal lane (floor 300) down to 300 tokens -> deficit 20 tokens (~1.34s refill at 900/min).
        let gov = Arc::new(RestWeightGovernor::new_enforced(900));
        for _ in 0..15 {
            assert!(gov.try_acquire(RequestPriority::Normal, 20).is_ok());
        }
        assert!(gov.try_acquire(RequestPriority::Normal, 20).is_err());

        let client = HyperliquidHttpClient::new(5).with_governor(Arc::clone(&gov));
        let shed_err = client
            .fetch_user_fills_by_time_with_options("0xok", 1_000, None, false, &cfg, non_blocking)
            .expect_err("non-blocking Normal request should shed immediately above 300ms wait");
        assert!(is_governor_shed_error(&shed_err));
        assert_eq!(srv.request_count(), 0);

        let fills = client
            .fetch_user_fills_by_time_with_options("0xok", 1_000, None, false, &cfg, blocking)
            .expect("with_blocking_pace(true) should pace cleanly across token refill (<5s cap)");
        assert_eq!(fills.len(), 1);
        assert_eq!(srv.request_count(), 1);
    }

    #[test]
    fn test_ensure_asset_cross_margin_switches_isolated_caches_and_fails_closed() {
        // 1. Governor weights for activeAssetData (20) and updateLeverage (1)
        assert_eq!(
            RestWeightGovernor::base_weight_for_request(
                "https://api.hyperliquid.xyz/info",
                &json!({ "type": "activeAssetData", "user": "0x1", "coin": "BTC" })
            ),
            20
        );
        assert_eq!(
            RestWeightGovernor::base_weight_for_request(
                "https://api.hyperliquid.xyz/exchange",
                &json!({ "action": { "type": "updateLeverage", "asset": 0, "isCross": true, "leverage": 10 } })
            ),
            1
        );

        // 2. parse_active_asset_leverage & resolve_target_cross_leverage
        assert_eq!(
            parse_active_asset_leverage(&json!({ "leverage": { "type": "cross", "value": 20 } })),
            Some(ActiveAssetLeverage::Cross(20))
        );
        assert_eq!(
            parse_active_asset_leverage(
                &json!({ "leverage": { "type": "isolated", "value": "40" } })
            ),
            Some(ActiveAssetLeverage::Isolated(40))
        );
        assert_eq!(parse_active_asset_leverage(&json!([])), None);
        assert_eq!(
            parse_active_asset_leverage(&json!({ "leverage": { "type": "cross", "value": 0 } })),
            None
        );
        assert_eq!(
            parse_active_asset_leverage(&json!({ "leverage": { "type": "other", "value": 10 } })),
            None
        );

        let mut lev_cfg = ConfigMap::new();
        assert_eq!(resolve_target_cross_leverage(40.0, &lev_cfg), 10);
        assert_eq!(resolve_target_cross_leverage(5.0, &lev_cfg), 5);
        assert_eq!(resolve_target_cross_leverage(0.0, &lev_cfg), 10);
        lev_cfg.insert("target_cross_leverage", "25");
        assert_eq!(resolve_target_cross_leverage(40.0, &lev_cfg), 25);
        assert_eq!(resolve_target_cross_leverage(15.0, &lev_cfg), 15);
        lev_cfg.insert("target_cross_leverage", "99");
        assert_eq!(resolve_target_cross_leverage(100.0, &lev_cfg), 50);

        let make_asset = |coin: &str, idx: u32, max_lev: f64| ExchangeAsset {
            id: (idx + 1) as i64,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            asset_index: idx,
            sz_decimals: 4,
            tick_size: 0.5,
            lot_step_size: 0.0001,
            max_leverage: max_lev,
            mark_price: 90_000.0,
            mid_price: 90_000.0,
            oracle_price: 90_000.0,
            funding_rate_hourly: 0.0,
            day_volume_usdc: 100_000.0,
            open_interest_usdc: 100_000.0,
            prev_day_price: 90_000.0,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: false,
            created_at_ms: 0,
            updated_at_ms: 0,
        };

        let btc_mode = Arc::new(Mutex::new("isolated_40"));
        let fail_update_for_asset = Arc::new(Mutex::new(HashSet::<u32>::new()));
        let update_actions = Arc::new(Mutex::new(Vec::<Value>::new()));

        let btc_mode_srv = Arc::clone(&btc_mode);
        let fail_upd_srv = Arc::clone(&fail_update_for_asset);
        let upd_actions_srv = Arc::clone(&update_actions);

        let srv = MockHttpServer::start(move |req| {
            if req.path == "/exchange" {
                let action = req.json_body.get("action").cloned().unwrap_or(Value::Null);
                upd_actions_srv.lock().push(action.clone());
                let asset_idx = action.get("asset").and_then(Value::as_u64).unwrap_or(999) as u32;
                if fail_upd_srv.lock().contains(&asset_idx) {
                    return MockHttpResponse::ok_json(&json!({
                        "status": "err",
                        "response": "Cannot change leverage mode while position is open."
                    }));
                }
                if asset_idx == 0 {
                    *btc_mode_srv.lock() = "cross_10";
                }
                return MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": { "type": "default" }
                }));
            }

            let typ = req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("");
            if typ == "activeAssetData" {
                let coin = req
                    .json_body
                    .get("coin")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                return match coin {
                    "BTC" => match *btc_mode_srv.lock() {
                        "isolated_40" => MockHttpResponse::ok_json(&json!({
                            "coin": "BTC",
                            "leverage": { "type": "isolated", "value": 40 }
                        })),
                        _ => MockHttpResponse::ok_json(&json!({
                            "coin": "BTC",
                            "leverage": { "type": "cross", "value": 10 }
                        })),
                    },
                    "ETH" => MockHttpResponse::ok_json(&json!({
                        "coin": "ETH",
                        "leverage": { "type": "cross", "value": 20 }
                    })),
                    "SOL" => MockHttpResponse::ok_json(&json!({
                        "coin": "SOL",
                        "leverage": { "type": "isolated", "value": 25 }
                    })),
                    "DOGE" => MockHttpResponse::json(500, &json!({ "error": "upstream_err" })),
                    _ => MockHttpResponse::ok_json(&json!({})),
                };
            }
            MockHttpResponse::ok_json(&json!([]))
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");
        cfg.insert("target_cross_leverage", "10");

        let wallet = "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23";
        let pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let client = HyperliquidHttpClient::new(5);
        let cloned_client = client.clone();

        let btc = make_asset("BTC", 0, 40.0);
        let eth = make_asset("ETH", 1, 25.0);
        let sol = make_asset("SOL", 3, 20.0);
        let doge = make_asset("DOGE", 4, 5.0);

        // 3. BTC isolated 40x -> switches via updateLeverage(0, true, 10)
        let out_btc_1 = client
            .ensure_asset_cross_margin(&btc, wallet, pk, None, &cfg)
            .expect("isolated BTC switches to cross 10x");
        assert_eq!(
            out_btc_1,
            CrossMarginCheckOutcome::SwitchedFromIsolated { from: 40, to: 10 }
        );
        assert_eq!(
            update_actions.lock().last(),
            Some(&json!({
                "type": "updateLeverage",
                "asset": 0,
                "isCross": true,
                "leverage": 10
            }))
        );

        // 4. Shared cache hit on cloned client makes ZERO HTTP calls
        srv.clear_requests();
        let out_btc_cached = cloned_client
            .ensure_asset_cross_margin(&btc, wallet, pk, None, &cfg)
            .expect("cached BTC returns immediately");
        assert_eq!(out_btc_cached, CrossMarginCheckOutcome::CachedCross(10));
        assert_eq!(srv.request_count(), 0);

        // 5. Cache invalidation forces live re-check (now AlreadyCross with ZERO /exchange calls)
        client.invalidate_cross_margin_cache(btc.asset_index);
        let out_btc_recheck = cloned_client
            .ensure_asset_cross_margin(&btc, wallet, pk, None, &cfg)
            .expect("re-checked BTC is already cross");
        assert_eq!(out_btc_recheck, CrossMarginCheckOutcome::AlreadyCross(10));
        assert_eq!(srv.request_count(), 1);
        assert_eq!(update_actions.lock().len(), 1);

        // 6. TTL expiry (> 15 min) also triggers re-query
        {
            let mut guard = client.cross_margin_cache.lock();
            guard.insert(
                btc.asset_index,
                (10, now_ms() - CROSS_MARGIN_CACHE_TTL_MS - 1),
            );
        }
        srv.clear_requests();
        let out_btc_expired = client
            .ensure_asset_cross_margin(&btc, wallet, pk, None, &cfg)
            .expect("expired cache re-queries activeAssetData");
        assert_eq!(out_btc_expired, CrossMarginCheckOutcome::AlreadyCross(10));
        assert_eq!(srv.request_count(), 1);

        // 7. ETH already cross 20x -> accepted as-is with zero /exchange calls
        let upd_before_eth = update_actions.lock().len();
        let out_eth = client
            .ensure_asset_cross_margin(&eth, wallet, pk, None, &cfg)
            .expect("cross ETH accepted as-is");
        assert_eq!(out_eth, CrossMarginCheckOutcome::AlreadyCross(20));
        assert_eq!(update_actions.lock().len(), upd_before_eth);

        // 8. Isolated SOL when updateLeverage is rejected -> FAIL CLOSED and do NOT cache
        fail_update_for_asset.lock().insert(sol.asset_index);
        let sol_err = client
            .ensure_asset_cross_margin(&sol, wallet, pk, None, &cfg)
            .expect_err("isolated SOL with rejected updateLeverage must fail closed");
        assert!(
            sol_err.to_string().contains("ISOLATED_MARGIN_BLOCKED"),
            "unexpected error: {sol_err}"
        );
        assert!(!client
            .cross_margin_cache
            .lock()
            .contains_key(&sol.asset_index));

        // 9. Unreachable activeAssetData on DOGE (max_leverage=5) -> defensive fallback clamps to 5x
        let out_doge = client
            .ensure_asset_cross_margin(&doge, wallet, pk, None, &cfg)
            .expect("fallback updateLeverage succeeds with clamped 5x");
        assert_eq!(out_doge, CrossMarginCheckOutcome::EnforcedFallback(5));
        assert_eq!(
            update_actions.lock().last(),
            Some(&json!({
                "type": "updateLeverage",
                "asset": 4,
                "isCross": true,
                "leverage": 5
            }))
        );

        // 10. Unreachable activeAssetData AND failed updateLeverage -> FAIL CLOSED
        client.invalidate_cross_margin_cache(doge.asset_index);
        fail_update_for_asset.lock().insert(doge.asset_index);
        let doge_err = client
            .ensure_asset_cross_margin(&doge, wallet, pk, None, &cfg)
            .expect_err("failed activeAssetData + failed updateLeverage must fail closed");
        assert!(
            doge_err.to_string().contains("CROSS_MARGIN_VERIFY_FAILED"),
            "unexpected error: {doge_err}"
        );
        assert!(!client
            .cross_margin_cache
            .lock()
            .contains_key(&doge.asset_index));
    }

    #[test]
    fn test_fetch_predicted_fundings_parses_hlperp_uppercase_and_enforces_governor() {
        assert_eq!(
            RestWeightGovernor::base_weight_for_request(
                "https://api.hyperliquid.xyz/info",
                &json!({ "type": "predictedFundings" })
            ),
            20
        );

        let srv = MockHttpServer::start_json(|path, body| {
            assert_eq!(path, "/info");
            assert_eq!(
                body.get("type").and_then(Value::as_str),
                Some("predictedFundings")
            );
            (
                200,
                json!([
                    [
                        "BTC",
                        [
                            ["BinPerp", { "fundingRate": "0.0001", "nextFundingTime": 1_700_006_400_000i64 }],
                            ["HlPerp", { "fundingRate": "0.0000125", "nextFundingTime": 1_700_003_600_000i64 }],
                            ["BybitPerp", { "fundingRate": "0.00009" }]
                        ]
                    ],
                    [
                        " eth ",
                        [
                            ["HlPerp", { "fundingRate": "-0.000025", "nextFundingTime": 1_700_003_600_000i64 }]
                        ]
                    ],
                    [
                        "SOL",
                        [
                            ["HlPerp", null],
                            ["BinPerp", { "fundingRate": "0.0002" }]
                        ]
                    ],
                    [
                        "DOGE",
                        [
                            ["HlPerp", { "fundingRate": "NaN" }]
                        ]
                    ],
                    [
                        "kPEPE",
                        [
                            ["HlPerp", { "fundingRate": 0.00005 }]
                        ]
                    ]
                ]),
            )
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(5);
        let predicted = client
            .fetch_predicted_fundings(&cfg)
            .expect("predictedFundings fetch succeeds");
        assert_eq!(predicted.len(), 3);
        assert!((predicted["BTC"] - 0.0000125).abs() < 1e-12);
        assert!((predicted["ETH"] - (-0.000025)).abs() < 1e-12);
        assert!((predicted["KPEPE"] - 0.00005).abs() < 1e-12);
        assert!(!predicted.contains_key("SOL"));
        assert!(!predicted.contains_key("DOGE"));
        assert_eq!(srv.request_count(), 1);

        // Governor enforcement: drain Normal lane (floor 300) so weight-20 request sheds locally
        srv.clear_requests();
        let gov = Arc::new(RestWeightGovernor::new_enforced(900));
        for _ in 0..15 {
            assert!(gov.try_acquire(RequestPriority::Normal, 20).is_ok());
        }
        let governed_client = HyperliquidHttpClient::new(5).with_governor(Arc::clone(&gov));
        let err = governed_client
            .fetch_predicted_fundings(&cfg)
            .expect_err("governor-constrained predictedFundings should shed");
        assert!(is_governor_shed_error(&err));
        assert_eq!(srv.request_count(), 0);
    }

    #[test]
    fn test_submit_and_cancel_twap_order_and_scale_orders_batch() {
        use crate::signing::{build_scale_order_wires, build_twap_order_wire};

        let captured: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_srv = Arc::clone(&captured);

        let srv = MockHttpServer::start(move |req| {
            assert_eq!(req.path, "/exchange");
            captured_srv.lock().push(req.json_body.clone());
            let act_type = req
                .json_body
                .pointer("/action/type")
                .and_then(Value::as_str)
                .unwrap_or("");
            match act_type {
                "twapOrder" => MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": {
                        "type": "twapOrder",
                        "data": { "status": { "running": { "twapId": 77742u64 } } }
                    }
                })),
                "twapCancel" => MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": {
                        "type": "twapCancel",
                        "data": { "status": "success" }
                    }
                })),
                "order" => {
                    let n = req
                        .json_body
                        .pointer("/action/orders")
                        .and_then(Value::as_array)
                        .map(Vec::len)
                        .unwrap_or(0);
                    let statuses: Vec<Value> = (0..n)
                        .map(|i| {
                            if i + 1 == n {
                                json!({ "error": "Post only order would have immediately matched" })
                            } else {
                                json!({ "resting": { "oid": (9000 + i) as u64 } })
                            }
                        })
                        .collect();
                    MockHttpResponse::ok_json(&json!({
                        "status": "ok",
                        "response": {
                            "type": "order",
                            "data": { "statuses": statuses }
                        }
                    }))
                }
                _ => MockHttpResponse::json(400, &json!({ "error": "unexpected action" })),
            }
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_testnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");
        cfg.insert("maker_fee_bps", "1.5");

        let pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let client = HyperliquidHttpClient::new(5);

        // 1. submit_twap_order
        let twap = build_twap_order_wire(0, true, 0.75, 90_000.0, 0.0001, 4, false, 15, true)
            .expect("valid TWAP wire");
        let twap_resp = client
            .submit_twap_order(twap, pk, None, &cfg)
            .expect("submit_twap_order succeeds");
        assert_eq!(twap_resp["status"], "ok");
        assert_eq!(
            twap_resp.pointer("/response/data/status/running/twapId"),
            Some(&json!(77742))
        );

        // 2. cancel_twap_order
        let cancel_resp = client
            .cancel_twap_order(0, 77742, pk, None, &cfg)
            .expect("cancel_twap_order succeeds");
        assert_eq!(cancel_resp["status"], "ok");
        assert_eq!(
            cancel_resp.pointer("/response/data/status"),
            Some(&json!("success"))
        );

        // 3. submit_scale_orders_batch (empty batch performs zero HTTP calls)
        let empty_resp = client
            .submit_scale_orders_batch(Vec::new(), pk, None, &cfg)
            .expect("empty scale batch succeeds");
        assert_eq!(empty_resp["status"], "ok");
        assert_eq!(empty_resp["submitted"], 0);
        assert_eq!(captured.lock().len(), 2);

        // 4. submit_scale_orders_batch (4 passive ALO rungs)
        let scale_wires = build_scale_order_wires(
            3,
            true,
            4.0,
            150.0,
            0.01,
            0.01,
            2,
            4,
            4.0,
            20.0,
            false,
            Some("scale-sol"),
        );
        assert_eq!(scale_wires.len(), 4);
        let batch_resp = client
            .submit_scale_orders_batch(scale_wires, pk, None, &cfg)
            .expect("submit_scale_orders_batch succeeds");
        assert_eq!(batch_resp["status"], "ok");
        assert_eq!(batch_resp["submitted"], 4);
        assert_eq!(batch_resp["accepted"], 3);
        assert_eq!(batch_resp["rejected"], 1);
        let acks = batch_resp["acks"].as_array().expect("acks array");
        assert_eq!(acks.len(), 4);
        assert_eq!(acks[0]["exchange_order_id"], "hl-9000");
        assert_eq!(acks[3]["accepted"], false);

        // Verify signed payloads captured by mock /exchange
        let reqs = captured.lock();
        assert_eq!(reqs.len(), 3);
        assert_eq!(
            reqs[0]["action"],
            json!({
                "type": "twapOrder",
                "twap": { "a": 0, "b": true, "s": "0.75", "r": false, "m": 15, "t": true }
            })
        );
        assert!(reqs[0]
            .pointer("/signature/r")
            .and_then(Value::as_str)
            .is_some());
        assert_eq!(
            reqs[1]["action"],
            json!({ "type": "twapCancel", "a": 0, "t": 77742 })
        );
        assert!(reqs[1]
            .pointer("/signature/r")
            .and_then(Value::as_str)
            .is_some());
        assert_eq!(reqs[2].pointer("/action/type"), Some(&json!("order")));
        assert_eq!(reqs[2].pointer("/action/grouping"), Some(&json!("na")));
        assert_eq!(
            reqs[2]
                .pointer("/action/orders")
                .and_then(Value::as_array)
                .map(Vec::len),
            Some(4)
        );
    }

    #[test]
    fn test_parse_user_fee_rates_bps_tiers_and_maker_rebates() {
        // Wood tier: 1.5 bps maker / 4.5 bps taker
        let wood = json!({
            "userAddRate": "0.00015",
            "userCrossRate": "0.00045"
        });
        assert_eq!(parse_user_fee_rates_bps(&wood), Some((1.5, 4.5)));

        // Platinum tier: 0.0 bps maker / 2.8 bps taker
        let platinum = json!({
            "userAddRate": "0.0",
            "userCrossRate": "0.00028"
        });
        assert_eq!(parse_user_fee_rates_bps(&platinum), Some((0.0, 2.8)));

        // Signed maker rebate: -0.00002 -> -0.2 bps maker rebate preserved
        let rebate = json!({
            "userAddRate": "-0.00002",
            "userCrossRate": "0.00028"
        });
        assert_eq!(parse_user_fee_rates_bps(&rebate), Some((-0.2, 2.8)));

        // Clamping bounds: maker in [-5.0, 100.0], taker in [0.0, 100.0]
        let extreme = json!({
            "userAddRate": "-0.001",
            "userCrossRate": "-0.0001"
        });
        assert_eq!(parse_user_fee_rates_bps(&extreme), Some((-5.0, 0.0)));
    }

    #[test]
    fn test_v3_paper_market_data_routing_hip3_dex_and_exchange_hard_block() {
        use crate::signing::{build_limit_order_wire, build_twap_order_wire};

        // 1. Fail-safe routing table across LIVE / TESTNET / PAPER + {offline, testnet, mainnet}
        let mut live_cfg = ConfigMap::from_defaults();
        live_cfg.insert("execution_mode", "LIVE");
        assert!(!is_testnet_configured(&live_cfg));
        assert!(!is_market_data_testnet(&live_cfg));
        assert_eq!(
            resolve_market_data_info_url(&live_cfg),
            HYPERLIQUID_INFO_URL
        );

        let mut testnet_cfg = ConfigMap::from_defaults();
        testnet_cfg.insert("execution_mode", "TESTNET");
        assert!(is_testnet_configured(&testnet_cfg));
        assert!(is_market_data_testnet(&testnet_cfg));
        assert_eq!(
            resolve_market_data_info_url(&testnet_cfg),
            HYPERLIQUID_TESTNET_INFO_URL
        );

        let mut paper_offline = ConfigMap::from_defaults();
        paper_offline.insert("execution_mode", "PAPER");
        paper_offline.insert("paper_market_data_source", "offline");
        assert!(is_testnet_configured(&paper_offline));
        assert!(is_market_data_testnet(&paper_offline));
        assert_eq!(
            resolve_info_url(&paper_offline),
            HYPERLIQUID_TESTNET_INFO_URL
        );
        assert_eq!(
            resolve_exchange_url(&paper_offline),
            HYPERLIQUID_TESTNET_EXCHANGE_URL
        );
        assert_eq!(
            resolve_market_data_info_url(&paper_offline),
            HYPERLIQUID_TESTNET_INFO_URL
        );

        let mut paper_testnet = ConfigMap::from_defaults();
        paper_testnet.insert("execution_mode", "PAPER");
        paper_testnet.insert("paper_market_data_source", "testnet");
        assert!(is_testnet_configured(&paper_testnet));
        assert!(is_market_data_testnet(&paper_testnet));
        assert_eq!(
            resolve_market_data_info_url(&paper_testnet),
            HYPERLIQUID_TESTNET_INFO_URL
        );

        let mut paper_mainnet = ConfigMap::from_defaults();
        paper_mainnet.insert("execution_mode", "PAPER");
        paper_mainnet.insert("paper_market_data_source", "mainnet");
        // Execution/account routing stays strictly fail-safe on Testnet in PAPER
        assert!(is_testnet_configured(&paper_mainnet));
        assert_eq!(
            resolve_info_url(&paper_mainnet),
            HYPERLIQUID_TESTNET_INFO_URL
        );
        assert_eq!(
            resolve_exchange_url(&paper_mainnet),
            HYPERLIQUID_TESTNET_EXCHANGE_URL
        );
        // Public read-only market-data routing targets Mainnet
        assert!(!is_market_data_testnet(&paper_mainnet));
        assert_eq!(
            resolve_market_data_info_url(&paper_mainnet),
            HYPERLIQUID_INFO_URL
        );

        // 2. parse_perp_dex_index handles canonical `[null, ...]` and non-null arrays
        let perp_dexs_payload = json!([
            null,
            { "name": "xyz", "fullName": "TradeXYZ" },
            { "name": "flx", "fullName": "Felix" }
        ]);
        assert_eq!(parse_perp_dex_index(&perp_dexs_payload, "xyz"), Some(1));
        assert_eq!(parse_perp_dex_index(&perp_dexs_payload, "XYZ"), Some(1));
        assert_eq!(parse_perp_dex_index(&perp_dexs_payload, "flx"), Some(2));
        assert_eq!(parse_perp_dex_index(&perp_dexs_payload, "unknown"), None);
        assert_eq!(
            parse_perp_dex_index(&json!([{ "name": "xyz" }]), "xyz"),
            Some(1)
        );

        // 3. Separate Mainnet vs Testnet loopback mock servers proving exact split routing + 0 /exchange traffic
        let mainnet_srv = MockHttpServer::start_json(|path, body| {
            assert_eq!(
                path, "/info",
                "PAPER + mainnet must NEVER hit Mainnet /exchange"
            );
            let typ = body.get("type").and_then(Value::as_str).unwrap_or("");
            let dex = body.get("dex").and_then(Value::as_str);
            match (typ, dex) {
                ("perpDexs", _) => (200, json!([null, { "name": "xyz" }, { "name": "flx" }])),
                ("metaAndAssetCtxs", None) => (
                    200,
                    json!([
                        { "universe": [{ "name": "BTC", "szDecimals": 5, "maxLeverage": 40 }] },
                        [{ "markPx": "95000.0", "midPx": "95000.0", "oraclePx": "95000.0" }]
                    ]),
                ),
                ("metaAndAssetCtxs", Some("xyz")) => (
                    200,
                    json!([
                        { "universe": [{ "name": "xyz:NVDA", "szDecimals": 2, "maxLeverage": 10 }] },
                        [{ "markPx": "135.5", "midPx": "135.5", "oraclePx": "135.5" }]
                    ]),
                ),
                ("predictedFundings", _) => (
                    200,
                    json!([["BTC", [["HlPerp", { "fundingRate": "0.0000125" }]]]]),
                ),
                ("allMids", None) => (200, json!({ "BTC": "95000.5" })),
                ("allMids", Some("xyz")) => (200, json!({ "xyz:NVDA": "135.75" })),
                ("l2Book", _) => (
                    200,
                    json!({
                        "coin": "BTC",
                        "levels": [
                            [{ "px": "94999.0", "sz": "2.0" }],
                            [{ "px": "95001.0", "sz": "2.0" }]
                        ]
                    }),
                ),
                ("candleSnapshot", _) => (
                    200,
                    json!([{ "t": 1_750_000_000_000i64, "o": "94900", "h": "95100", "l": "94800", "c": "95000", "v": "10.0" }]),
                ),
                _ => (404, json!({ "error": "unexpected mainnet query" })),
            }
        });

        let testnet_srv = MockHttpServer::start_json(|path, body| {
            assert_eq!(
                path, "/info",
                "PAPER mode must NEVER send /exchange even to Testnet"
            );
            let typ = body.get("type").and_then(Value::as_str).unwrap_or("");
            if typ == "clearinghouseState" {
                (
                    200,
                    json!({
                        "marginSummary": { "accountValue": "1000.0" },
                        "assetPositions": []
                    }),
                )
            } else {
                (404, json!({ "error": "unexpected testnet query" }))
            }
        });

        let mut split_cfg = ConfigMap::from_defaults();
        split_cfg.insert("execution_mode", "PAPER");
        split_cfg.insert("paper_market_data_source", "mainnet");
        split_cfg.insert("hyperliquid_mainnet_url", mainnet_srv.base_url());
        split_cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");
        assert!(
            market_data_endpoint_is_loopback(&split_cfg),
            "loopback mainnet URL must satisfy market_data_endpoint_is_loopback even when testnet URL is remote"
        );
        assert!(
            !endpoints_are_loopback(&split_cfg),
            "endpoints_are_loopback must remain false while testnet /exchange is remote"
        );
        split_cfg.insert("hyperliquid_testnet_url", testnet_srv.base_url());

        let client = HyperliquidHttpClient::new(5);

        // All 6 public read-only market-data methods + 3 HIP-3 DEX methods hit mainnet_srv ONLY
        assert!(client.fetch_meta_and_asset_ctxs(&split_cfg).is_ok());
        assert_eq!(
            client.fetch_predicted_fundings(&split_cfg).unwrap()["BTC"],
            0.0000125
        );
        assert_eq!(client.fetch_all_mids(&split_cfg).unwrap()["BTC"], 95_000.5);
        assert!(client
            .fetch_l2_book_depth("BTC", &split_cfg)
            .unwrap()
            .is_some());
        assert_eq!(
            client
                .fetch_candle_snapshot(
                    "BTC",
                    "4h",
                    1_749_000_000_000,
                    1_750_000_000_000,
                    &split_cfg
                )
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            client.fetch_perp_dex_index("xyz", &split_cfg).unwrap(),
            Some(1)
        );
        assert!(client
            .fetch_meta_and_asset_ctxs_for_dex("xyz", &split_cfg)
            .is_ok());
        assert_eq!(
            client.fetch_all_mids_for_dex("xyz", &split_cfg).unwrap()["xyz:NVDA"],
            135.75
        );
        assert_eq!(mainnet_srv.request_count(), 8);
        assert_eq!(testnet_srv.request_count(), 0);

        // User/account /info stays on post_info_with_options -> testnet_srv
        assert!(client
            .fetch_clearinghouse_state("0x2c7536e3605d9c16a7a3d7b1898e529396a65c23", &split_cfg)
            .is_ok());
        assert_eq!(mainnet_srv.request_count(), 8);
        assert_eq!(testnet_srv.request_count(), 1);

        // 4. CRITICAL DEFENSE-IN-DEPTH: /exchange hard-rejects PAPER with SecurityViolation & 0 HTTP calls
        mainnet_srv.clear_requests();
        testnet_srv.clear_requests();
        let pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let order_wire =
            build_limit_order_wire(0, true, 95_000.0, 0.01, 0.5, 0.0001, 5, false, "Alo", None);
        let twap_wire =
            build_twap_order_wire(0, true, 0.5, 95_000.0, 0.0001, 5, false, 15, true).unwrap();

        for test_cfg in [&split_cfg, &paper_offline] {
            let err_order = client
                .submit_order_wire(order_wire.clone(), 0.01, 95_000.0, 1.5, pk, None, test_cfg)
                .expect_err("submit_order_wire must fail closed in PAPER");
            assert!(matches!(err_order, AegisError::SecurityViolation(_)));

            let err_twap = client
                .submit_twap_order(twap_wire.clone(), pk, None, test_cfg)
                .expect_err("submit_twap_order must fail closed in PAPER");
            assert!(matches!(err_twap, AegisError::SecurityViolation(_)));

            let err_cancel = client
                .cancel_order_wire(0, 12345, pk, None, test_cfg)
                .expect_err("cancel_order_wire must fail closed in PAPER");
            assert!(matches!(err_cancel, AegisError::SecurityViolation(_)));

            let err_lev = client
                .update_leverage(0, true, 10, pk, None, test_cfg)
                .expect_err("update_leverage must fail closed in PAPER");
            assert!(matches!(err_lev, AegisError::SecurityViolation(_)));
        }
        assert_eq!(
            mainnet_srv.request_count(),
            0,
            "zero HTTP requests may be sent to Mainnet during blocked PAPER /exchange calls"
        );
        assert_eq!(
            testnet_srv.request_count(),
            0,
            "zero HTTP requests may be sent to Testnet during blocked PAPER /exchange calls"
        );
    }
}
