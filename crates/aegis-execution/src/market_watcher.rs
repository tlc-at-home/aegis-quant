//! 3-Second Full-Exchange Scanner (`aegis-execution::market_watcher`).
//!
//! Polls Hyperliquid `metaAndAssetCtxs` across all 150+ perpetuals (falling back
//! to `allMids` only when `midPx` is absent), normalizes all symbols to canonical
//! `"<COIN>-USDC"`, updates `exchange_assets`, expires finished cooldowns in
//! `asset_cooldowns`, and incrementally refreshes 1h/4h OHLCV bars (`R14-H4`, `P0-Liq`).

use crate::http_client::{is_market_data_testnet, HyperliquidHttpClient, RequestOptions};
use crate::signing::infer_tick_size;
use crate::ws_client::{
    build_ws_subscription_set_from_assets, WsActiveAssetCtx, WsStateCache, WsSubscriptionSet,
    WS_ACTIVE_CTX_FRESH_MS, WS_CANDLE_FRESH_MS, WS_MIDS_FRESH_MS,
};
use aegis_core::indicators::timeframe_to_ms;
use aegis_core::{
    hip3_dex_prefix, is_hip3_tradfi_coin, normalize_hyperliquid_symbol, now_ms, parse_hl_f64,
    parse_hl_f64_opt, parse_hl_i64_opt, round_dp, ConfigMap, ExchangeAsset, Result,
};
use aegis_db::{AssetUpsertInput, BarUpsertInput, DatabaseManager};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const CANDLE_1H_TTL_MS: i64 = 300_000;
const CANDLE_4H_TTL_MS: i64 = 900_000;
const CANDLE_POST_BOUNDARY_TRIGGER_MS: i64 = 15_000;
const CANDLE_INCREMENTAL_DB_MIN_BARS: usize = 48;
const DEFAULT_CANDLE_REFRESH_MAX_ASSETS: usize = 30;
const MAX_CANDLE_ASSETS_PER_3S_TICK: usize = 2;
const META_UNIVERSE_DISCOVERY_INTERVAL_MS: i64 = 60_000;
const FUNDING_HISTORY_TTL_MS: i64 = 900_000;
const FUNDING_HISTORY_RETRY_MS: i64 = 60_000;
const FUNDING_HISTORY_LOOKBACK_MS: i64 = 72 * 3_600_000;
const MAX_FUNDING_HISTORY_ASSETS_PER_3S_TICK: usize = 2;
const PREDICTED_FUNDINGS_TTL_MS: i64 = 60_000;
const HIP3_PERP_DEX_INDEX_TTL_MS: i64 = 3_600_000;

/// Resolves the hourly funding rate to store on an ingested candle bar:
/// - Preserves any explicit non-zero `f` reported by the candle payload.
/// - Stamps `live_funding_rate_hourly` when `f` is absent/zero on the currently open bar
///   (`bar_ts_ms <= now && now < bar_ts_ms + tf_ms`).
/// - Leaves historical settled bars at `0.0` so `bars_repo::upsert_ohlcv_bars` preserves
///   causally backfilled funding rates.
pub fn stamp_candle_funding_rate(
    raw_funding: f64,
    bar_ts_ms: i64,
    now: i64,
    tf_ms: i64,
    live_funding_rate_hourly: f64,
) -> f64 {
    if raw_funding.is_finite() && raw_funding.abs() > 1e-12 {
        return raw_funding;
    }
    if bar_ts_ms > 0
        && tf_ms > 0
        && bar_ts_ms <= now
        && now < bar_ts_ms.saturating_add(tf_ms)
        && live_funding_rate_hourly.is_finite()
    {
        return live_funding_rate_hourly;
    }
    0.0
}

/// Parses Hyperliquid `fundingHistory` JSON events into sorted, deduplicated `(time_ms, funding_rate)` pairs.
pub fn parse_funding_history_events(raw_events: &[Value]) -> Vec<(i64, f64)> {
    let mut by_ts: HashMap<i64, f64> = HashMap::with_capacity(raw_events.len());
    for ev in raw_events {
        if let (Some(t), Some(fr)) = (
            parse_hl_i64_opt(ev.get("time")),
            parse_hl_f64_opt(ev.get("fundingRate")),
        ) {
            if t > 0 && fr.is_finite() {
                by_ts.insert(t, fr);
            }
        }
    }
    let mut events: Vec<(i64, f64)> = by_ts.into_iter().collect();
    events.sort_by_key(|&(t, _)| t);
    events
}

/// Parses per-asset `premium` values from Hyperliquid `metaAndAssetCtxs`, keyed by normalized uppercase coin.
pub fn parse_asset_premiums_from_meta(meta_ctxs: &Value) -> HashMap<String, f64> {
    let mut out = HashMap::new();
    let Some(arr) = meta_ctxs.as_array() else {
        return out;
    };
    if arr.len() < 2 {
        return out;
    }
    let Some(universe) = arr[0].get("universe").and_then(Value::as_array) else {
        return out;
    };
    let Some(ctxs) = arr[1].as_array() else {
        return out;
    };
    for (u, c) in universe.iter().zip(ctxs.iter()) {
        if u.get("isDelisted")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            continue;
        }
        let raw_name = u.get("name").and_then(Value::as_str).unwrap_or("").trim();
        if raw_name.is_empty() {
            continue;
        }
        let Ok((_, coin)) = normalize_hyperliquid_symbol(raw_name) else {
            continue;
        };
        if let Some(premium) = parse_hl_f64_opt(c.get("premium")).filter(|v| v.is_finite()) {
            out.insert(coin.to_ascii_uppercase(), premium);
        }
    }
    out
}

/// Selects up to `max_per_tick` due assets for throttled `fundingHistory` backfill:
/// prioritizes active held assets first, then top eligible Tier-1 assets by 24h volume,
/// respecting the per-asset `ttl_ms` cadence (`15 min` default).
pub fn select_funding_backfill_due_assets(
    assets: &[ExchangeAsset],
    active_asset_ids: &HashSet<i64>,
    last_backfill_ms: &HashMap<i64, i64>,
    now: i64,
    ttl_ms: i64,
    max_pool_assets: usize,
    max_per_tick: usize,
) -> Vec<ExchangeAsset> {
    if max_per_tick == 0 || assets.is_empty() {
        return Vec::new();
    }
    let eff_ttl = ttl_ms.max(0);
    let mut active_pool: Vec<ExchangeAsset> = Vec::new();
    let mut tier1_pool: Vec<ExchangeAsset> = Vec::new();
    for asset in assets {
        if active_asset_ids.contains(&asset.id) {
            active_pool.push(asset.clone());
        } else if asset.is_core_eligible || asset.is_priority_watched {
            tier1_pool.push(asset.clone());
        }
    }
    tier1_pool.sort_by(|a, b| {
        (!a.is_core_eligible)
            .cmp(&!b.is_core_eligible)
            .then_with(|| b.day_volume_usdc.total_cmp(&a.day_volume_usdc))
    });
    tier1_pool.truncate(max_pool_assets);

    let mut due: Vec<(ExchangeAsset, bool, i64)> = Vec::new();
    for asset in active_pool.into_iter().chain(tier1_pool) {
        let last_ts = last_backfill_ms.get(&asset.id).copied();
        let is_due = match last_ts {
            None => true,
            Some(prev) => now.saturating_sub(prev) >= eff_ttl,
        };
        if is_due {
            let is_active = active_asset_ids.contains(&asset.id);
            due.push((asset, is_active, last_ts.unwrap_or(0)));
        }
    }
    due.sort_by(|(a, a_active, a_ts), (b, b_active, b_ts)| {
        (!a_active)
            .cmp(&!b_active)
            .then_with(|| a_ts.cmp(b_ts))
            .then_with(|| b.day_volume_usdc.total_cmp(&a.day_volume_usdc))
    });
    due.into_iter()
        .take(max_per_tick)
        .map(|(a, _, _)| a)
        .collect()
}

struct RawParsedAsset {
    coin: String,
    asset_index: u32,
    sz_decimals: u32,
    max_leverage: f64,
    mark_price: f64,
    mid_price: f64,
    oracle_price: f64,
    funding_rate_hourly: f64,
    day_volume_usdc: f64,
    open_interest_usdc: f64,
    prev_day_price: f64,
}

fn finalize_asset_upsert_inputs(
    parsed: Vec<RawParsedAsset>,
    cfg: &ConfigMap,
    prev_eligibility: Option<&HashMap<String, (bool, bool)>>,
    active_symbols: Option<&HashSet<String>>,
) -> Vec<AssetUpsertInput> {
    let is_testnet = is_market_data_testnet(cfg);
    let (core_min_vol, event_min_vol, core_min_oi, event_min_oi) = if is_testnet {
        (
            cfg.get_f64("testnet_core_min_day_volume_usdc", 50_000.0)
                .max(0.0),
            cfg.get_f64("testnet_event_min_day_volume_usdc", 50_000.0)
                .max(0.0),
            cfg.get_f64("testnet_core_min_open_interest_usdc", 50_000.0)
                .max(0.0),
            cfg.get_f64("testnet_event_min_open_interest_usdc", 50_000.0)
                .max(0.0),
        )
    } else {
        (
            cfg.get_f64("core_min_day_volume_usdc", 2_000_000.0)
                .max(0.0),
            cfg.get_f64("event_min_day_volume_usdc", 500_000.0).max(0.0),
            cfg.get_f64("core_min_open_interest_usdc", 5_000_000.0)
                .max(0.0),
            cfg.get_f64("event_min_open_interest_usdc", 100_000.0)
                .max(0.0),
        )
    };
    let tradfi_min_vol = cfg
        .get_f64("tradfi_min_day_volume_usdc", 500_000.0)
        .max(0.0);
    let tradfi_min_oi = cfg
        .get_f64("tradfi_min_open_interest_usdc", 15_000_000.0)
        .max(0.0);
    let exit_mult = cfg
        .get_f64("eligibility_exit_hysteresis_mult", 0.75)
        .clamp(0.50, 1.00);

    let mut inputs = Vec::with_capacity(parsed.len());
    for p in parsed {
        let lot_step_size = 10_f64.powi(-(p.sz_decimals as i32)).max(1e-6);
        let tick_size = infer_tick_size(p.mark_price, p.sz_decimals);

        let sym_key = normalize_hyperliquid_symbol(&p.coin)
            .map(|(sym, _)| sym)
            .unwrap_or_else(|_| format!("{}-USDC", p.coin.to_ascii_uppercase()));
        let sym_upper = sym_key.to_ascii_uppercase();
        let (eff_core_min_vol, eff_event_min_vol, eff_core_min_oi, eff_event_min_oi) =
            if is_hip3_tradfi_coin(&sym_key) {
                (tradfi_min_vol, tradfi_min_vol, tradfi_min_oi, tradfi_min_oi)
            } else {
                (core_min_vol, event_min_vol, core_min_oi, event_min_oi)
            };
        let (was_core, was_event) = prev_eligibility
            .and_then(|m| m.get(&sym_key).or_else(|| m.get(&sym_upper)))
            .copied()
            .unwrap_or((false, false));
        let is_active =
            active_symbols.is_some_and(|s| s.contains(&sym_key) || s.contains(&sym_upper));

        let had_core = was_core || is_active;
        let had_event = was_event || is_active;
        let has_live_volume = p.day_volume_usdc > 0.0;

        let passes_core_liquidity = if had_core {
            has_live_volume
                && p.day_volume_usdc >= eff_core_min_vol * exit_mult
                && p.open_interest_usdc >= eff_core_min_oi * exit_mult
        } else {
            has_live_volume
                && p.day_volume_usdc >= eff_core_min_vol
                && p.open_interest_usdc >= eff_core_min_oi
        };
        let passes_event_liquidity = if had_event {
            has_live_volume
                && p.day_volume_usdc >= eff_event_min_vol * exit_mult
                && p.open_interest_usdc >= eff_event_min_oi * exit_mult
        } else {
            has_live_volume
                && p.day_volume_usdc >= eff_event_min_vol
                && p.open_interest_usdc >= eff_event_min_oi
        };
        let is_core = passes_core_liquidity;
        let is_event = is_core || passes_event_liquidity;

        let day_change_pct = if p.prev_day_price > 0.0 {
            ((p.mark_price - p.prev_day_price) / p.prev_day_price).abs()
        } else {
            0.0
        };
        let is_prio = is_event && (p.funding_rate_hourly.abs() >= 0.0004 || day_change_pct >= 0.08);

        inputs.push(AssetUpsertInput {
            raw_symbol_or_coin: p.coin,
            asset_index: p.asset_index,
            sz_decimals: p.sz_decimals,
            tick_size,
            lot_step_size,
            max_leverage: p.max_leverage,
            mark_price: p.mark_price,
            mid_price: p.mid_price,
            oracle_price: p.oracle_price,
            funding_rate_hourly: p.funding_rate_hourly,
            day_volume_usdc: p.day_volume_usdc,
            open_interest_usdc: p.open_interest_usdc,
            prev_day_price: p.prev_day_price,
            is_core_eligible: is_core,
            is_event_eligible: is_event,
            is_priority_watched: is_prio,
        });
    }
    inputs
}

fn is_timeframe_sync_due(last_sync_ms: Option<i64>, now: i64, tf_ms: i64, ttl_ms: i64) -> bool {
    let Some(last) = last_sync_ms else {
        return true;
    };
    if now.saturating_sub(last) >= ttl_ms {
        return true;
    }
    let boundary_trigger_ms = (now / tf_ms) * tf_ms + CANDLE_POST_BOUNDARY_TRIGGER_MS;
    now >= boundary_trigger_ms && last < boundary_trigger_ms
}

/// Summary of a single 3-second full-exchange scanner tick.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarketScanReport {
    pub scanned_at_ms: i64,
    pub total_assets_upserted: usize,
    pub core_eligible_count: usize,
    pub event_eligible_count: usize,
    pub priority_watched_count: usize,
    pub expired_cooldowns: u64,
    pub bars_refreshed_assets: usize,
    pub live_exchange_connected: bool,
}

/// 3-Second Full-Exchange Market Watcher.
#[derive(Clone)]
pub struct MarketWatcher {
    pub db: DatabaseManager,
    pub http: HyperliquidHttpClient,
    last_bar_sync_ms: Arc<Mutex<HashMap<(i64, String), i64>>>,
    last_meta_rest_poll_ms: Arc<Mutex<i64>>,
    last_funding_backfill_ms: Arc<Mutex<HashMap<i64, i64>>>,
    cached_predicted_fundings: Arc<Mutex<(i64, HashMap<String, f64>)>>,
    cached_asset_premiums: Arc<Mutex<HashMap<String, f64>>>,
    cached_hip3_dex_indices: Arc<Mutex<HashMap<String, (u32, i64)>>>,
    ws_cache: Option<Arc<WsStateCache>>,
    ws_sub_tx: Option<Arc<tokio::sync::watch::Sender<WsSubscriptionSet>>>,
}

impl MarketWatcher {
    pub fn new(db: DatabaseManager, http: HyperliquidHttpClient) -> Self {
        Self {
            db,
            http,
            last_bar_sync_ms: Arc::new(Mutex::new(HashMap::new())),
            last_meta_rest_poll_ms: Arc::new(Mutex::new(0)),
            last_funding_backfill_ms: Arc::new(Mutex::new(HashMap::new())),
            cached_predicted_fundings: Arc::new(Mutex::new((0, HashMap::new()))),
            cached_asset_premiums: Arc::new(Mutex::new(HashMap::new())),
            cached_hip3_dex_indices: Arc::new(Mutex::new(HashMap::new())),
            ws_cache: None,
            ws_sub_tx: None,
        }
    }

    /// Returns `true` when `(asset_id, timeframe)` is due for a candle REST refresh under
    /// split TTLs (`1h` = 300s, `4h` = 900s) or 15s post-boundary triggers.
    pub fn is_candle_sync_due_for_asset(&self, asset_id: i64, timeframe: &str, now: i64) -> bool {
        let tf = timeframe.trim();
        let tf_ms = timeframe_to_ms(tf).unwrap_or(14_400_000);
        let ttl_ms = if tf == "1h" {
            CANDLE_1H_TTL_MS
        } else {
            CANDLE_4H_TTL_MS
        };
        let last = self
            .last_bar_sync_ms
            .lock()
            .get(&(asset_id, tf.to_string()))
            .copied();
        is_timeframe_sync_due(last, now, tf_ms, ttl_ms)
    }

    /// Marks `(asset_id, timeframe)` as synced at `ts_ms` so newly listed coins with fewer than
    /// `fetch_limit` bars do not hammer REST every 3s during extended 4h warmup.
    pub fn mark_candle_synced(&self, asset_id: i64, timeframe: &str, ts_ms: i64) {
        self.last_bar_sync_ms
            .lock()
            .insert((asset_id, timeframe.trim().to_string()), ts_ms);
    }

    fn resolve_hip3_dex_index(&self, dex: &str, now: i64, cfg: &ConfigMap) -> Option<u32> {
        let dex_key = dex.trim().to_ascii_lowercase();
        if dex_key.is_empty() {
            return None;
        }
        {
            let guard = self.cached_hip3_dex_indices.lock();
            if let Some(&(idx, fetched_at)) = guard.get(&dex_key) {
                if now >= fetched_at && now.saturating_sub(fetched_at) < HIP3_PERP_DEX_INDEX_TTL_MS
                {
                    return Some(idx);
                }
            }
        }
        match self.http.fetch_perp_dex_index(&dex_key, cfg) {
            Ok(Some(idx)) => {
                self.cached_hip3_dex_indices
                    .lock()
                    .insert(dex_key, (idx, now));
                Some(idx)
            }
            Ok(None) => {
                tracing::warn!(
                    dex = %dex_key,
                    "HIP-3 builder DEX not found in Hyperliquid perpDexs response"
                );
                None
            }
            Err(err) => {
                tracing::debug!(
                    dex = %dex_key,
                    error = %err,
                    "Failed fetching Hyperliquid perpDexs for HIP-3 asset index offset"
                );
                self.cached_hip3_dex_indices
                    .lock()
                    .get(&dex_key)
                    .map(|&(idx, _)| idx)
            }
        }
    }

    /// Returns the latest cached `predictedFundings` map (`COIN_UPPER -> HlPerp hourly rate`).
    pub fn cached_predicted_fundings(&self) -> HashMap<String, f64> {
        self.cached_predicted_fundings.lock().1.clone()
    }

    /// Maps cached `predictedFundings` onto `asset_id` keys for live signal evaluation cycles.
    pub fn cached_predicted_fundings_by_asset(
        &self,
        assets: &[ExchangeAsset],
    ) -> HashMap<i64, f64> {
        let guard = self.cached_predicted_fundings.lock();
        if guard.1.is_empty() {
            return HashMap::new();
        }
        let mut out = HashMap::with_capacity(assets.len().min(guard.1.len()));
        for asset in assets {
            if let Some(&rate) = guard.1.get(&asset.coin.to_ascii_uppercase()) {
                if rate.is_finite() {
                    out.insert(asset.id, rate);
                }
            }
        }
        out
    }

    /// Returns the latest cached `metaAndAssetCtxs` `premium` values keyed by uppercase coin.
    pub fn cached_asset_premiums(&self) -> HashMap<String, f64> {
        self.cached_asset_premiums.lock().clone()
    }

    /// Best-effort throttled refresh of Hyperliquid `/info` `predictedFundings` (60s cadence).
    pub fn refresh_predicted_fundings_if_due(
        &self,
        now: i64,
        live_connected: bool,
        cfg: &ConfigMap,
    ) -> usize {
        if !live_connected || !crate::engine::is_live_market_data_active(&self.db, cfg) {
            return 0;
        }
        {
            let guard = self.cached_predicted_fundings.lock();
            if guard.0 > 0 && now.saturating_sub(guard.0) < PREDICTED_FUNDINGS_TTL_MS {
                return 0;
            }
        }
        match self.http.fetch_predicted_fundings(cfg) {
            Ok(parsed) => {
                let count = parsed.len();
                let mut guard = self.cached_predicted_fundings.lock();
                guard.0 = now;
                if !parsed.is_empty() {
                    guard.1 = parsed;
                }
                count
            }
            Err(err) => {
                tracing::debug!(
                    error = %err,
                    "Best-effort predictedFundings refresh failed; keeping cached rates"
                );
                let mut guard = self.cached_predicted_fundings.lock();
                guard.0 = now;
                0
            }
        }
    }

    /// Attaches a shared [`WsStateCache`] so `allMids`, `activeAssetCtx`, and WS candles
    /// are consumed directly when fresh, reducing `metaAndAssetCtxs` REST polling to 60s.
    pub fn with_ws_cache(mut self, ws_cache: Arc<WsStateCache>) -> Self {
        self.ws_cache = Some(ws_cache);
        self
    }

    /// Attaches a `watch::Sender<WsSubscriptionSet>` to dynamically synchronize Market WS
    /// `activeAssetCtx`/`candle`/`l2Book` subscriptions as active/priority/top-30 coins change.
    pub fn with_ws_subscriptions(
        mut self,
        ws_sub_tx: Arc<tokio::sync::watch::Sender<WsSubscriptionSet>>,
    ) -> Self {
        self.ws_sub_tx = Some(ws_sub_tx);
        self
    }

    /// Executes a single 3-second full-exchange scan:
    /// 1. Polls Hyperliquid `metaAndAssetCtxs` + `allMids` (or uses fallback seed if offline & DB empty).
    /// 2. Normalizes symbols to `"<COIN>-USDC"` and applies 24h volume + open-interest liquidity floors to assign `is_core_eligible` / `is_event_eligible`.
    /// 3. Upserts all assets into MariaDB `exchange_assets`.
    /// 4. Expires finished cooldowns in `asset_cooldowns`.
    /// 5. Incrementally refreshes 1h and 4h OHLCV bars for core/event/priority and active held/ordered assets.
    pub fn run_3s_exchange_scan(&self) -> Result<MarketScanReport> {
        let cfg = self.db.load_config_or_default();
        let ts = now_ms();

        let expired_cooldowns = self.db.expire_finished_cooldowns().unwrap_or(0);

        let existing_assets = self.db.list_exchange_assets().unwrap_or_default();
        let prev_eligibility: HashMap<String, (bool, bool)> = existing_assets
            .iter()
            .map(|a| (a.symbol.clone(), (a.is_core_eligible, a.is_event_eligible)))
            .collect();

        let mut active_asset_ids: HashSet<i64> = HashSet::new();
        let mut active_symbols: HashSet<String> = HashSet::new();
        for h in self.db.get_assets_held().unwrap_or_default() {
            active_asset_ids.insert(h.asset_id);
            active_symbols.insert(h.symbol);
        }
        for o in self.db.get_assets_ordered().unwrap_or_default() {
            active_asset_ids.insert(o.asset_id);
            active_symbols.insert(o.symbol);
        }

        let (mut raw_inputs, live_connected) = match self.fetch_live_asset_inputs_with_prev(
            &cfg,
            Some(&prev_eligibility),
            Some(&active_symbols),
        ) {
            Some(list) if !list.is_empty() => (list, true),
            _ => {
                if existing_assets.is_empty() {
                    (Self::build_offline_fallback_assets(), false)
                } else {
                    (Vec::new(), false)
                }
            }
        };

        // Preserve 1s priority surveillance on any currently held or working-order symbol even if
        // its live 24h volume/OI dips below Core/Event eligibility floors.
        if !active_symbols.is_empty() {
            for input in &mut raw_inputs {
                if let Ok((sym, _)) = normalize_hyperliquid_symbol(&input.raw_symbol_or_coin) {
                    if active_symbols.contains(&sym) {
                        input.is_priority_watched = true;
                    }
                }
            }
        }

        let mut total_upserted = 0usize;
        let mut core_count = 0usize;
        let mut event_count = 0usize;
        let mut prio_count = 0usize;
        let mut upserted_prio_symbols: HashSet<String> = HashSet::new();

        if self.db.upsert_exchange_assets_batch(&raw_inputs).is_ok() {
            for input in &raw_inputs {
                total_upserted += 1;
                if input.is_core_eligible {
                    core_count += 1;
                }
                if input.is_event_eligible {
                    event_count += 1;
                }
                if input.is_priority_watched {
                    prio_count += 1;
                    if let Ok((sym, _)) = normalize_hyperliquid_symbol(&input.raw_symbol_or_coin) {
                        upserted_prio_symbols.insert(sym);
                    }
                }
            }
        } else {
            for input in &raw_inputs {
                if self.db.upsert_exchange_asset(input).is_ok() {
                    total_upserted += 1;
                    if input.is_core_eligible {
                        core_count += 1;
                    }
                    if input.is_event_eligible {
                        event_count += 1;
                    }
                    if input.is_priority_watched {
                        prio_count += 1;
                        if let Ok((sym, _)) =
                            normalize_hyperliquid_symbol(&input.raw_symbol_or_coin)
                        {
                            upserted_prio_symbols.insert(sym);
                        }
                    }
                }
            }
        }

        // Clear stale `is_priority_watched` flags on assets that are no longer held, ordered, or extreme-dislocated
        if let Ok(existing) = self.db.list_exchange_assets() {
            let mut prio_clears: Vec<(i64, bool)> = Vec::new();
            for a in &existing {
                if !a.is_priority_watched || active_asset_ids.contains(&a.id) {
                    continue;
                }
                if live_connected {
                    if !upserted_prio_symbols.contains(&a.symbol) {
                        prio_clears.push((a.id, false));
                    }
                } else if raw_inputs.is_empty() {
                    let day_chg = if a.prev_day_price > 0.0 {
                        ((a.mark_price - a.prev_day_price) / a.prev_day_price).abs()
                    } else {
                        0.0
                    };
                    if a.funding_rate_hourly.abs() < 0.0004 && day_chg < 0.08 {
                        prio_clears.push((a.id, false));
                    }
                }
            }
            let _ = self.db.set_assets_priority_watch_batch(&prio_clears);
        }

        if total_upserted == 0 {
            if let Ok(existing) = self.db.list_exchange_assets() {
                total_upserted = existing.len();
                core_count = existing.iter().filter(|a| a.is_core_eligible).count();
                event_count = existing.iter().filter(|a| a.is_event_eligible).count();
                prio_count = existing.iter().filter(|a| a.is_priority_watched).count();
            }
        }

        if let Some(ref sub_tx) = self.ws_sub_tx {
            if let Ok(all_assets) = self.db.list_exchange_assets() {
                let candle_max = cfg.get_usize(
                    "candle_refresh_max_assets",
                    DEFAULT_CANDLE_REFRESH_MAX_ASSETS,
                );
                let next_set = build_ws_subscription_set_from_assets(
                    &all_assets,
                    &active_asset_ids,
                    candle_max,
                );
                sub_tx.send_if_modified(|cur| {
                    if *cur != next_set {
                        *cur = next_set;
                        true
                    } else {
                        false
                    }
                });
            }
        }

        let (fetch_4h, _) = crate::engine::required_4h_candle_limits(&cfg);
        let bars_refreshed = self
            .refresh_bars_for_eligible_assets(
                MAX_CANDLE_ASSETS_PER_3S_TICK,
                fetch_4h,
                live_connected,
                &cfg,
            )
            .unwrap_or(0);

        let _ = self.backfill_funding_for_eligible_assets_at(
            ts,
            MAX_FUNDING_HISTORY_ASSETS_PER_3S_TICK,
            live_connected,
            &cfg,
        );
        self.refresh_predicted_fundings_if_due(ts, live_connected, &cfg);

        Ok(MarketScanReport {
            scanned_at_ms: ts,
            total_assets_upserted: total_upserted,
            core_eligible_count: core_count,
            event_eligible_count: event_count,
            priority_watched_count: prio_count,
            expired_cooldowns,
            bars_refreshed_assets: bars_refreshed,
            live_exchange_connected: live_connected,
        })
    }

    /// Parses live `metaAndAssetCtxs` or fresh Market WS cache (`allMids` + `activeAssetCtx`) into
    /// normalized [`AssetUpsertInput`] records, reducing REST `metaAndAssetCtxs` polling to 60s
    /// universe discovery whenever Market WS is connected and fresh (`R14-H4` Phase 2).
    pub fn fetch_live_asset_inputs(&self, cfg: &ConfigMap) -> Option<Vec<AssetUpsertInput>> {
        self.fetch_live_asset_inputs_with_prev(cfg, None, None)
    }

    /// Parses live `metaAndAssetCtxs` or fresh Market WS cache (`allMids` + `activeAssetCtx`) with
    /// optional prior eligibility state and active held/ordered symbols for Schmitt-trigger
    /// exit hysteresis.
    pub fn fetch_live_asset_inputs_with_prev(
        &self,
        cfg: &ConfigMap,
        prev_eligibility: Option<&HashMap<String, (bool, bool)>>,
        active_symbols: Option<&HashSet<String>>,
    ) -> Option<Vec<AssetUpsertInput>> {
        if !crate::engine::is_live_market_data_active(&self.db, cfg) {
            return None;
        }
        let now = now_ms();
        let ws_mids = self
            .ws_cache
            .as_ref()
            .and_then(|c| c.get_fresh_all_mids_at(now, WS_MIDS_FRESH_MS));
        let ws_ctxs = self
            .ws_cache
            .as_ref()
            .and_then(|c| c.get_fresh_active_asset_ctxs_map_at(now, WS_ACTIVE_CTX_FRESH_MS));
        let ws_market_fresh = self
            .ws_cache
            .as_ref()
            .is_some_and(|c| c.is_market_ws_connected())
            && (ws_mids.is_some() || ws_ctxs.is_some());

        let existing_assets = self.db.list_exchange_assets().unwrap_or_default();
        let hip3_enabled =
            cfg.get_bool("enable_hip3_xyz_tradfi", false) && !is_market_data_testnet(cfg);
        let missing_hip3_assets =
            hip3_enabled && !existing_assets.iter().any(|a| is_hip3_tradfi_coin(&a.coin));
        let last_meta_ms = *self.last_meta_rest_poll_ms.lock();
        if ws_market_fresh
            && !existing_assets.is_empty()
            && !missing_hip3_assets
            && last_meta_ms > 0
            && now.saturating_sub(last_meta_ms) < META_UNIVERSE_DISCOVERY_INTERVAL_MS
        {
            let inputs = Self::build_asset_inputs_from_ws_overlay(
                &existing_assets,
                ws_mids.as_ref(),
                ws_ctxs.as_ref(),
                cfg,
                prev_eligibility,
                active_symbols,
            );
            if !inputs.is_empty() {
                return Some(inputs);
            }
        }

        let Ok(meta_ctxs) = self.http.fetch_meta_and_asset_ctxs(cfg) else {
            if ws_market_fresh && !existing_assets.is_empty() {
                let inputs = Self::build_asset_inputs_from_ws_overlay(
                    &existing_assets,
                    ws_mids.as_ref(),
                    ws_ctxs.as_ref(),
                    cfg,
                    prev_eligibility,
                    active_symbols,
                );
                if !inputs.is_empty() {
                    return Some(inputs);
                }
            }
            return None;
        };
        *self.last_meta_rest_poll_ms.lock() = now;

        let mut premiums = parse_asset_premiums_from_meta(&meta_ctxs);

        let has_ctx_mids = meta_ctxs
            .as_array()
            .and_then(|arr| arr.get(1))
            .and_then(Value::as_array)
            .is_some_and(|ctxs| {
                ctxs.iter()
                    .any(|c| parse_hl_f64_opt(c.get("midPx")).is_some_and(|p| p > 0.0))
            });
        let mids = if let Some(ref m) = ws_mids {
            m.clone()
        } else if has_ctx_mids {
            HashMap::new()
        } else {
            self.http.fetch_all_mids(cfg).unwrap_or_default()
        };
        let mut parsed =
            Self::parse_raw_assets_from_meta_ctxs(&meta_ctxs, &mids, ws_ctxs.as_ref(), 0, None);

        if hip3_enabled {
            let dex_raw = cfg.get_str("hip3_tradfi_dex_name", "xyz");
            let dex_name = if dex_raw.trim().is_empty() {
                "xyz".to_string()
            } else {
                dex_raw.trim().to_ascii_lowercase()
            };
            if let Some(dex_idx) = self.resolve_hip3_dex_index(&dex_name, now, cfg) {
                if let Ok(dex_meta_ctxs) =
                    self.http.fetch_meta_and_asset_ctxs_for_dex(&dex_name, cfg)
                {
                    premiums.extend(parse_asset_premiums_from_meta(&dex_meta_ctxs));
                    let dex_mids = if let Some(ref wm) = ws_mids {
                        if wm.keys().any(|k| {
                            hip3_dex_prefix(k).is_some_and(|p| p.eq_ignore_ascii_case(&dex_name))
                        }) {
                            wm.clone()
                        } else {
                            self.http
                                .fetch_all_mids_for_dex(&dex_name, cfg)
                                .unwrap_or_default()
                        }
                    } else {
                        self.http
                            .fetch_all_mids_for_dex(&dex_name, cfg)
                            .unwrap_or_default()
                    };
                    let offset = 100_000u32.saturating_add(dex_idx.saturating_mul(10_000));
                    let dex_parsed = Self::parse_raw_assets_from_meta_ctxs(
                        &dex_meta_ctxs,
                        &dex_mids,
                        ws_ctxs.as_ref(),
                        offset,
                        Some(&dex_name),
                    );
                    let mut seen_coins: HashSet<String> =
                        parsed.iter().map(|p| p.coin.to_ascii_uppercase()).collect();
                    for item in dex_parsed {
                        if seen_coins.insert(item.coin.to_ascii_uppercase()) {
                            parsed.push(item);
                        }
                    }
                }
            }
        }

        if !premiums.is_empty() {
            *self.cached_asset_premiums.lock() = premiums;
        }
        if parsed.is_empty() {
            return None;
        }
        Some(finalize_asset_upsert_inputs(
            parsed,
            cfg,
            prev_eligibility,
            active_symbols,
        ))
    }

    fn build_asset_inputs_from_ws_overlay(
        existing: &[ExchangeAsset],
        ws_mids: Option<&HashMap<String, f64>>,
        ws_ctxs: Option<&HashMap<String, WsActiveAssetCtx>>,
        cfg: &ConfigMap,
        prev_eligibility: Option<&HashMap<String, (bool, bool)>>,
        active_symbols: Option<&HashSet<String>>,
    ) -> Vec<AssetUpsertInput> {
        let mut parsed = Vec::with_capacity(existing.len());
        for asset in existing {
            let coin_upper = asset.coin.to_ascii_uppercase();
            let ctx_opt = ws_ctxs.and_then(|m| m.get(&coin_upper));
            let ws_mid_opt = ws_mids
                .and_then(|m| m.get(&asset.coin).or_else(|| m.get(&coin_upper)))
                .copied()
                .filter(|&p| p > 0.0);

            let mark_price = ctx_opt
                .map(|c| c.mark_px)
                .filter(|&p| p > 0.0)
                .or(ws_mid_opt)
                .unwrap_or(asset.mark_price);
            if mark_price <= 0.0 {
                continue;
            }
            let mid_price = ws_mid_opt
                .or_else(|| ctx_opt.map(|c| c.mid_px).filter(|&p| p > 0.0))
                .unwrap_or(if asset.mid_price > 0.0 {
                    asset.mid_price
                } else {
                    mark_price
                });
            let oracle_price = ctx_opt.map(|c| c.oracle_px).filter(|&p| p > 0.0).unwrap_or(
                if asset.oracle_price > 0.0 {
                    asset.oracle_price
                } else {
                    mark_price
                },
            );
            let prev_day_price = ctx_opt
                .map(|c| c.prev_day_px)
                .filter(|&p| p > 0.0)
                .unwrap_or(if asset.prev_day_price > 0.0 {
                    asset.prev_day_price
                } else {
                    mark_price
                });
            let funding_rate_hourly = ctx_opt
                .map(|c| c.funding_rate_hourly)
                .unwrap_or(asset.funding_rate_hourly);
            let day_volume_usdc = ctx_opt
                .map(|c| round_dp(c.day_ntl_vlm.max(0.0), 2))
                .unwrap_or(asset.day_volume_usdc);
            let open_interest_usdc = ctx_opt
                .filter(|c| c.open_interest > 0.0)
                .map(|c| round_dp(c.open_interest * mark_price, 2))
                .unwrap_or(asset.open_interest_usdc);

            parsed.push(RawParsedAsset {
                coin: asset.coin.clone(),
                asset_index: asset.asset_index,
                sz_decimals: asset.sz_decimals,
                max_leverage: asset.max_leverage,
                mark_price,
                mid_price,
                oracle_price,
                funding_rate_hourly,
                day_volume_usdc,
                open_interest_usdc,
                prev_day_price,
            });
        }
        finalize_asset_upsert_inputs(parsed, cfg, prev_eligibility, active_symbols)
    }

    /// Pure parser and 24h volume + open-interest liquidity gate for Hyperliquid `metaAndAssetCtxs` + `allMids`.
    pub fn parse_live_asset_inputs(
        meta_ctxs: &Value,
        mids: &HashMap<String, f64>,
        cfg: &ConfigMap,
    ) -> Option<Vec<AssetUpsertInput>> {
        Self::parse_live_asset_inputs_with_ws_ctx(meta_ctxs, mids, None, cfg, None, None)
    }

    fn parse_raw_assets_from_meta_ctxs(
        meta_ctxs: &Value,
        mids: &HashMap<String, f64>,
        ws_ctxs: Option<&HashMap<String, WsActiveAssetCtx>>,
        asset_index_offset: u32,
        dex_prefix: Option<&str>,
    ) -> Vec<RawParsedAsset> {
        let Some(arr) = meta_ctxs.as_array() else {
            return Vec::new();
        };
        if arr.len() < 2 {
            return Vec::new();
        }
        let Some(universe) = arr[0].get("universe").and_then(Value::as_array) else {
            return Vec::new();
        };
        let Some(ctxs) = arr[1].as_array() else {
            return Vec::new();
        };

        let mut parsed = Vec::with_capacity(universe.len());
        for (idx, (u, c)) in universe.iter().zip(ctxs.iter()).enumerate() {
            if u.get("isDelisted")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                continue;
            }
            let raw_name = u.get("name").and_then(Value::as_str).unwrap_or("").trim();
            if raw_name.is_empty() {
                continue;
            }
            let qualified_name = match dex_prefix {
                Some(dex) if !raw_name.contains(':') => format!("{dex}:{raw_name}"),
                _ => raw_name.to_string(),
            };
            let Ok((_, coin)) = normalize_hyperliquid_symbol(&qualified_name) else {
                continue;
            };
            let coin_upper = coin.to_ascii_uppercase();
            let ws_ctx_opt = ws_ctxs.and_then(|m| m.get(&coin_upper));

            let sz_decimals = u
                .get("szDecimals")
                .and_then(Value::as_u64)
                .unwrap_or(2)
                .min(6) as u32;
            let max_leverage = u
                .get("maxLeverage")
                .and_then(|v| v.as_f64().or_else(|| v.as_u64().map(|n| n as f64)))
                .unwrap_or(20.0)
                .max(1.0);

            let mark_px = ws_ctx_opt
                .map(|w| w.mark_px)
                .filter(|&p| p > 0.0)
                .unwrap_or_else(|| parse_hl_f64(c.get("markPx")));
            let ctx_mid_px = ws_ctx_opt
                .map(|w| w.mid_px)
                .filter(|&p| p > 0.0)
                .unwrap_or_else(|| parse_hl_f64(c.get("midPx")));
            let live_mid = mids
                .get(raw_name)
                .copied()
                .or_else(|| mids.get(&qualified_name).copied())
                .or_else(|| mids.get(&coin).copied())
                .or_else(|| mids.get(&coin_upper).copied())
                .filter(|v| *v > 0.0)
                .unwrap_or(if ctx_mid_px > 0.0 {
                    ctx_mid_px
                } else {
                    mark_px
                });
            let eff_mark = if mark_px > 0.0 { mark_px } else { live_mid };
            if eff_mark <= 0.0 {
                continue;
            }
            let oracle_px = ws_ctx_opt
                .map(|w| w.oracle_px)
                .filter(|&p| p > 0.0)
                .unwrap_or_else(|| {
                    let o = parse_hl_f64(c.get("oraclePx"));
                    if o > 0.0 {
                        o
                    } else {
                        eff_mark
                    }
                });
            let prev_day_px = ws_ctx_opt
                .map(|w| w.prev_day_px)
                .filter(|&p| p > 0.0)
                .unwrap_or_else(|| {
                    let p = parse_hl_f64(c.get("prevDayPx"));
                    if p > 0.0 {
                        p
                    } else {
                        eff_mark
                    }
                });
            let funding_hourly = ws_ctx_opt
                .map(|w| w.funding_rate_hourly)
                .unwrap_or_else(|| parse_hl_f64(c.get("funding")));
            let day_vol_usdc = ws_ctx_opt
                .map(|w| w.day_ntl_vlm)
                .filter(|&v| v > 0.0)
                .unwrap_or_else(|| parse_hl_f64(c.get("dayNtlVlm")).max(0.0));
            let oi_coins = ws_ctx_opt
                .map(|w| w.open_interest)
                .filter(|&v| v > 0.0)
                .unwrap_or_else(|| parse_hl_f64(c.get("openInterest")).max(0.0));
            let oi_usdc = round_dp(oi_coins * eff_mark, 2);

            parsed.push(RawParsedAsset {
                coin,
                asset_index: asset_index_offset.saturating_add(idx as u32),
                sz_decimals,
                max_leverage,
                mark_price: eff_mark,
                mid_price: if live_mid > 0.0 { live_mid } else { eff_mark },
                oracle_price: oracle_px,
                funding_rate_hourly: funding_hourly,
                day_volume_usdc: round_dp(day_vol_usdc, 2),
                open_interest_usdc: oi_usdc,
                prev_day_price: prev_day_px,
            });
        }
        parsed
    }

    fn parse_live_asset_inputs_with_ws_ctx(
        meta_ctxs: &Value,
        mids: &HashMap<String, f64>,
        ws_ctxs: Option<&HashMap<String, WsActiveAssetCtx>>,
        cfg: &ConfigMap,
        prev_eligibility: Option<&HashMap<String, (bool, bool)>>,
        active_symbols: Option<&HashSet<String>>,
    ) -> Option<Vec<AssetUpsertInput>> {
        let parsed = Self::parse_raw_assets_from_meta_ctxs(meta_ctxs, mids, ws_ctxs, 0, None);
        if parsed.is_empty() {
            return None;
        }
        Some(finalize_asset_upsert_inputs(
            parsed,
            cfg,
            prev_eligibility,
            active_symbols,
        ))
    }

    /// Refreshes 1h and 4h OHLCV bars for up to `max_assets_per_tick` active, priority-watched,
    /// and top `candle_refresh_max_assets` eligible assets using split TTLs (`1h` = 300s, `4h` = 900s)
    /// plus 15s post-boundary triggers and incremental lookback (`R14-H4`).
    pub fn refresh_bars_for_eligible_assets(
        &self,
        max_assets_per_tick: usize,
        lookback_bars: usize,
        live_connected: bool,
        cfg: &ConfigMap,
    ) -> Result<usize> {
        self.refresh_bars_for_eligible_assets_at(
            now_ms(),
            max_assets_per_tick,
            lookback_bars,
            live_connected,
            cfg,
        )
    }

    /// Timestamp-parameterized variant of [`Self::refresh_bars_for_eligible_assets`] enabling
    /// deterministic boundary and split-TTL verification.
    pub fn refresh_bars_for_eligible_assets_at(
        &self,
        now: i64,
        max_assets_per_tick: usize,
        lookback_bars: usize,
        live_connected: bool,
        cfg: &ConfigMap,
    ) -> Result<usize> {
        if max_assets_per_tick == 0 {
            return Ok(0);
        }
        let assets = self.db.list_exchange_assets()?;
        if assets.is_empty() {
            return Ok(0);
        }

        let active_asset_ids: HashSet<i64> = self
            .db
            .get_assets_held()
            .unwrap_or_default()
            .into_iter()
            .map(|h| h.asset_id)
            .chain(
                self.db
                    .get_assets_ordered()
                    .unwrap_or_default()
                    .into_iter()
                    .map(|o| o.asset_id),
            )
            .collect();

        let candle_refresh_max_assets = cfg
            .get_usize(
                "candle_refresh_max_assets",
                DEFAULT_CANDLE_REFRESH_MAX_ASSETS,
            )
            .clamp(5, 150);

        let mut priority_or_active: Vec<ExchangeAsset> = Vec::new();
        let mut volume_eligible: Vec<ExchangeAsset> = Vec::new();
        for asset in assets {
            if active_asset_ids.contains(&asset.id) || asset.is_priority_watched {
                priority_or_active.push(asset);
            } else if asset.is_core_eligible || asset.is_event_eligible {
                volume_eligible.push(asset);
            }
        }
        volume_eligible.sort_by(|a, b| b.day_volume_usdc.total_cmp(&a.day_volume_usdc));
        volume_eligible.truncate(candle_refresh_max_assets);

        let mut refresh_set = priority_or_active;
        refresh_set.extend(volume_eligible);

        let (cfg_fetch_4h, _) = crate::engine::required_4h_candle_limits(cfg);
        let lookback_1h = lookback_bars.max(CANDLE_INCREMENTAL_DB_MIN_BARS);
        let lookback_4h = lookback_bars
            .max(cfg_fetch_4h)
            .max(CANDLE_INCREMENTAL_DB_MIN_BARS);
        let ws_min_bars_4h = if cfg_fetch_4h > 72 {
            cfg_fetch_4h
        } else {
            CANDLE_INCREMENTAL_DB_MIN_BARS
        };

        let mut due_candidates: Vec<(ExchangeAsset, bool, bool, i64)> = Vec::new();
        let mut ws_refreshed_asset_ids: HashSet<i64> = HashSet::new();
        let mut ws_sync_timestamps: Vec<((i64, String), i64)> = Vec::new();
        {
            let guard = self.last_bar_sync_ms.lock();
            for asset in refresh_set {
                let last_1h = guard.get(&(asset.id, "1h".to_string())).copied();
                let last_4h = guard.get(&(asset.id, "4h".to_string())).copied();
                let mut needs_1h = is_timeframe_sync_due(last_1h, now, 3_600_000, CANDLE_1H_TTL_MS);
                let mut needs_4h =
                    is_timeframe_sync_due(last_4h, now, 14_400_000, CANDLE_4H_TTL_MS);

                if let Some(ref ws_cache) = self.ws_cache {
                    if ws_cache.is_market_ws_connected() {
                        for (tf, tf_ms, last_sync, needs_flag, min_bars_req) in [
                            (
                                "1h",
                                3_600_000i64,
                                last_1h,
                                &mut needs_1h,
                                CANDLE_INCREMENTAL_DB_MIN_BARS,
                            ),
                            ("4h", 14_400_000i64, last_4h, &mut needs_4h, ws_min_bars_4h),
                        ] {
                            if let Some((ws_bars, ws_ts)) = ws_cache.get_fresh_candles_at(
                                &asset.coin,
                                tf,
                                now,
                                WS_CANDLE_FRESH_MS,
                            ) {
                                let existing_bars = self
                                    .db
                                    .get_ohlcv_bars(asset.id, tf, min_bars_req)
                                    .unwrap_or_default();
                                let has_enough = existing_bars.len() >= min_bars_req
                                    || ws_bars.len() >= min_bars_req;
                                let no_gap = existing_bars.last().is_none_or(|db_last| {
                                    ws_bars.first().is_none_or(|ws_first| {
                                        ws_first.timestamp_ms.saturating_sub(db_last.timestamp_ms)
                                            <= tf_ms
                                    })
                                });
                                if ws_ts > last_sync.unwrap_or(0) || existing_bars.is_empty() {
                                    let inputs: Vec<BarUpsertInput> = ws_bars
                                        .iter()
                                        .map(|b| BarUpsertInput {
                                            asset_id: asset.id,
                                            timeframe: tf.to_string(),
                                            timestamp_ms: b.timestamp_ms,
                                            open: b.open,
                                            high: b.high,
                                            low: b.low,
                                            close: b.close,
                                            volume: b.volume,
                                            funding_rate: stamp_candle_funding_rate(
                                                b.funding_rate,
                                                b.timestamp_ms,
                                                now,
                                                tf_ms,
                                                asset.funding_rate_hourly,
                                            ),
                                        })
                                        .collect();
                                    if !inputs.is_empty()
                                        && self.db.upsert_ohlcv_bars(&inputs).is_ok()
                                    {
                                        ws_refreshed_asset_ids.insert(asset.id);
                                    }
                                }
                                if has_enough && no_gap {
                                    *needs_flag = false;
                                    ws_sync_timestamps.push(((asset.id, tf.to_string()), now));
                                }
                            }
                        }
                    }
                }

                if !needs_1h && !needs_4h {
                    continue;
                }
                let earliest_last = match (needs_1h, needs_4h) {
                    (true, true) => last_1h.unwrap_or(0).min(last_4h.unwrap_or(0)),
                    (true, false) => last_1h.unwrap_or(0),
                    (false, true) => last_4h.unwrap_or(0),
                    (false, false) => i64::MAX,
                };
                due_candidates.push((asset, needs_1h, needs_4h, earliest_last));
            }
        }
        if !ws_sync_timestamps.is_empty() {
            let mut guard = self.last_bar_sync_ms.lock();
            for (k, ts_val) in ws_sync_timestamps {
                guard.insert(k, ts_val);
            }
        }

        due_candidates.sort_by(|(a, _, _, a_ts), (b, _, _, b_ts)| {
            (!active_asset_ids.contains(&a.id))
                .cmp(&!active_asset_ids.contains(&b.id))
                .then_with(|| (!a.is_priority_watched).cmp(&!b.is_priority_watched))
                .then_with(|| a_ts.cmp(b_ts))
                .then_with(|| b.day_volume_usdc.total_cmp(&a.day_volume_usdc))
        });

        let mut rest_refreshed_ids: HashSet<i64> = HashSet::new();
        for (asset, needs_1h, needs_4h, _) in due_candidates.into_iter().take(max_assets_per_tick) {
            for (tf, due, tf_lookback) in
                [("1h", needs_1h, lookback_1h), ("4h", needs_4h, lookback_4h)]
            {
                if !due {
                    continue;
                }
                let bars =
                    self.fetch_or_synthesize_bars(&asset, tf, tf_lookback, live_connected, cfg);
                if !bars.is_empty() {
                    let _ = self.db.upsert_ohlcv_bars(&bars);
                }
                self.last_bar_sync_ms
                    .lock()
                    .insert((asset.id, tf.to_string()), now);
            }
            rest_refreshed_ids.insert(asset.id);
        }

        Ok(ws_refreshed_asset_ids.union(&rest_refreshed_ids).count())
    }

    /// Backfills trailing 72h Hyperliquid `fundingHistory` into `ohlcv_bars` (`"1h"` and `"4h"`)
    /// for up to `max_assets_per_tick` active held + top Tier-1 assets on a 15-minute per-asset cadence.
    pub fn backfill_funding_for_eligible_assets(
        &self,
        max_assets_per_tick: usize,
        live_connected: bool,
        cfg: &ConfigMap,
    ) -> Result<usize> {
        self.backfill_funding_for_eligible_assets_at(
            now_ms(),
            max_assets_per_tick,
            live_connected,
            cfg,
        )
    }

    /// Timestamp-parameterized variant of [`Self::backfill_funding_for_eligible_assets`].
    pub fn backfill_funding_for_eligible_assets_at(
        &self,
        now: i64,
        max_assets_per_tick: usize,
        live_connected: bool,
        cfg: &ConfigMap,
    ) -> Result<usize> {
        if !live_connected
            || max_assets_per_tick == 0
            || !crate::engine::is_live_market_data_active(&self.db, cfg)
        {
            return Ok(0);
        }
        let assets = self.db.list_exchange_assets()?;
        if assets.is_empty() {
            return Ok(0);
        }
        let active_asset_ids: HashSet<i64> = self
            .db
            .get_assets_held()
            .unwrap_or_default()
            .into_iter()
            .map(|h| h.asset_id)
            .collect();
        let max_pool = cfg
            .get_usize(
                "candle_refresh_max_assets",
                DEFAULT_CANDLE_REFRESH_MAX_ASSETS,
            )
            .clamp(5, 150);
        let due_assets = {
            let guard = self.last_funding_backfill_ms.lock();
            select_funding_backfill_due_assets(
                &assets,
                &active_asset_ids,
                &guard,
                now,
                FUNDING_HISTORY_TTL_MS,
                max_pool,
                max_assets_per_tick,
            )
        };
        if due_assets.is_empty() {
            return Ok(0);
        }

        let is_testnet = is_market_data_testnet(cfg);
        let start_ms = now.saturating_sub(FUNDING_HISTORY_LOOKBACK_MS);
        let opts =
            RequestOptions::low_priority_sync().with_timeout_sec(self.http.timeout_sec.min(8));
        let mut backfilled_assets = 0usize;

        for asset in due_assets {
            match self.http.fetch_funding_history_for_network(
                &asset.coin,
                start_ms,
                Some(now),
                cfg,
                is_testnet,
                opts,
            ) {
                Ok(raw_events) => {
                    let events = parse_funding_history_events(&raw_events);
                    if !events.is_empty() {
                        let _ = self
                            .db
                            .backfill_ohlcv_funding_rates(asset.id, "1h", &events);
                        let _ = self
                            .db
                            .backfill_ohlcv_funding_rates(asset.id, "4h", &events);
                        backfilled_assets += 1;
                    }
                    self.last_funding_backfill_ms.lock().insert(asset.id, now);
                }
                Err(err) => {
                    tracing::debug!(
                        coin = %asset.coin,
                        error = %err,
                        "Throttled fundingHistory backfill failed; backing off 60s"
                    );
                    let retry_stamp = now
                        .saturating_sub(FUNDING_HISTORY_TTL_MS)
                        .saturating_add(FUNDING_HISTORY_RETRY_MS);
                    self.last_funding_backfill_ms
                        .lock()
                        .insert(asset.id, retry_stamp);
                }
            }
        }

        Ok(backfilled_assets)
    }

    pub fn fetch_or_synthesize_bars(
        &self,
        asset: &ExchangeAsset,
        timeframe: &str,
        lookback_bars: usize,
        live_connected: bool,
        cfg: &ConfigMap,
    ) -> Vec<BarUpsertInput> {
        Self::fetch_or_synthesize_bars_for_db(
            &self.db,
            &self.http,
            asset,
            timeframe,
            lookback_bars,
            live_connected,
            cfg,
        )
    }

    pub fn fetch_or_synthesize_bars_for_db(
        db: &DatabaseManager,
        http: &HyperliquidHttpClient,
        asset: &ExchangeAsset,
        timeframe: &str,
        lookback_bars: usize,
        live_connected: bool,
        cfg: &ConfigMap,
    ) -> Vec<BarUpsertInput> {
        let tf_ms = timeframe_to_ms(timeframe).unwrap_or(3_600_000);
        let now = now_ms();
        let full_start_ms = now - (lookback_bars as i64 + 6) * tf_ms;
        let incremental_min_bars = if lookback_bars >= 120 {
            lookback_bars
        } else {
            CANDLE_INCREMENTAL_DB_MIN_BARS
        };
        let start_ms = if live_connected {
            let existing_bars = db
                .get_ohlcv_bars(asset.id, timeframe, incremental_min_bars)
                .unwrap_or_default();
            if existing_bars.len() >= incremental_min_bars {
                existing_bars
                    .last()
                    .map(|b| (b.timestamp_ms - 2 * tf_ms).max(0))
                    .unwrap_or(full_start_ms)
            } else {
                full_start_ms
            }
        } else {
            full_start_ms
        };

        let is_live_mode = crate::engine::is_live_market_data_active(db, cfg);

        if live_connected {
            if let Ok(raw_list) =
                http.fetch_candle_snapshot(&asset.coin, timeframe, start_ms, now, cfg)
            {
                let mut live_bars = Vec::with_capacity(raw_list.len());
                for item in &raw_list {
                    let t = item.get("t").and_then(Value::as_i64).unwrap_or(0);
                    let o = parse_hl_f64(item.get("o"));
                    let h = parse_hl_f64(item.get("h"));
                    let l = parse_hl_f64(item.get("l"));
                    let c = parse_hl_f64(item.get("c"));
                    let v = parse_hl_f64(item.get("v"));
                    let raw_f = parse_hl_f64(item.get("f"));
                    let f =
                        stamp_candle_funding_rate(raw_f, t, now, tf_ms, asset.funding_rate_hourly);
                    if t > 0 && c > 0.0 {
                        live_bars.push(BarUpsertInput {
                            asset_id: asset.id,
                            timeframe: timeframe.to_string(),
                            timestamp_ms: t,
                            open: if o > 0.0 { o } else { c },
                            high: if h > 0.0 { h } else { c },
                            low: if l > 0.0 { l } else { c },
                            close: c,
                            volume: v.max(0.0),
                            funding_rate: f,
                        });
                    }
                }
                if is_live_mode {
                    return live_bars;
                }
                if live_bars.len() >= 24 {
                    return live_bars;
                }
            }
        }

        if is_live_mode {
            tracing::debug!(
                symbol = %asset.symbol,
                timeframe = timeframe,
                "Skipping synthetic bar generation in live market-data mode on transient candle snapshot failure"
            );
            return Vec::new();
        }

        Self::generate_anchored_bars(
            asset.id,
            &asset.symbol,
            timeframe,
            lookback_bars,
            asset.mark_price,
            asset.prev_day_price,
            asset.funding_rate_hourly,
            asset.day_volume_usdc,
        )
    }

    /// Generates deterministic historical OHLCV bars anchored to the asset's current `mark_price`
    /// and `prev_day_price` when Testnet `candleSnapshot` history is sparse or in offline test mode.
    #[allow(clippy::too_many_arguments)]
    pub fn generate_anchored_bars(
        asset_id: i64,
        symbol: &str,
        timeframe: &str,
        num_bars: usize,
        current_price: f64,
        prev_day_price: f64,
        funding_rate_hourly: f64,
        day_volume_usdc: f64,
    ) -> Vec<BarUpsertInput> {
        let count = num_bars.max(24);
        let tf_ms = timeframe_to_ms(timeframe).unwrap_or(3_600_000);
        let now_aligned = (now_ms() / tf_ms) * tf_ms;
        let start_ms = now_aligned - ((count.saturating_sub(1)) as i64) * tf_ms;

        let target_px = current_price.max(0.0001);
        let prev_px = if prev_day_price > 0.0 {
            prev_day_price
        } else {
            target_px * 0.985
        };
        let day_ret = (target_px / prev_px).ln().clamp(-0.35, 0.35);
        let per_bar_drift = day_ret / 24.0;

        let mut hasher = Sha256::new();
        hasher.update(format!("{symbol}:{timeframe}").as_bytes());
        let digest = hasher.finalize();
        let mut rng = u64::from_le_bytes(digest[0..8].try_into().unwrap_or([1; 8]));
        let mut next_unit = || -> f64 {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (((rng >> 11) as f64) / ((1u64 << 53) as f64)) - 0.5
        };

        let mut prices = vec![target_px; count];
        for i in (0..count.saturating_sub(1)).rev() {
            let noise = next_unit() * 0.012;
            let step = (per_bar_drift + noise).clamp(-0.06, 0.06);
            prices[i] = (prices[i + 1] / (1.0 + step)).max(target_px * 0.25);
        }

        let base_bar_vol = (day_volume_usdc.max(50_000.0) / 24.0) / target_px;
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let ts = start_ms + (i as i64) * tf_ms;
            let close = prices[i];
            let open = if i > 0 { prices[i - 1] } else { close * 0.998 };
            let spread = close * (0.004 + next_unit().abs() * 0.008);
            let high = open.max(close) + spread;
            let low = (open.min(close) - spread).max(close * 0.5);
            let vol_mult = 0.75 + next_unit().abs() * 1.1;
            out.push(BarUpsertInput {
                asset_id,
                timeframe: timeframe.to_string(),
                timestamp_ms: ts,
                open: round_dp(open, 6),
                high: round_dp(high, 6),
                low: round_dp(low, 6),
                close: round_dp(close, 6),
                volume: round_dp(base_bar_vol * vol_mult, 4),
                funding_rate: funding_rate_hourly,
            });
        }
        out
    }

    /// Deterministic fallback perpetual universe used when running offline unit tests without network access.
    pub fn build_offline_fallback_assets() -> Vec<AssetUpsertInput> {
        let seeds = [
            (
                "BTC",
                0u32,
                5u32,
                40.0,
                92450.0,
                90800.0,
                0.000014,
                1_450_000_000.0,
                620_000_000.0,
            ),
            (
                "ETH",
                1,
                4,
                40.0,
                3180.0,
                3110.0,
                0.000012,
                820_000_000.0,
                340_000_000.0,
            ),
            (
                "SOL",
                2,
                2,
                20.0,
                184.25,
                177.40,
                0.000028,
                540_000_000.0,
                210_000_000.0,
            ),
            (
                "HYPE",
                3,
                2,
                20.0,
                28.40,
                26.90,
                0.000045,
                310_000_000.0,
                125_000_000.0,
            ),
            (
                "SUI",
                4,
                1,
                20.0,
                3.42,
                3.25,
                0.000022,
                180_000_000.0,
                74_000_000.0,
            ),
            (
                "AVAX",
                5,
                2,
                20.0,
                34.80,
                33.90,
                0.000011,
                120_000_000.0,
                52_000_000.0,
            ),
            (
                "LINK",
                6,
                1,
                20.0,
                18.65,
                18.10,
                0.000015,
                95_000_000.0,
                44_000_000.0,
            ),
            (
                "DOGE",
                7,
                0,
                20.0,
                0.365,
                0.382,
                -0.000018,
                260_000_000.0,
                88_000_000.0,
            ),
            (
                "XRP",
                8,
                0,
                20.0,
                2.45,
                2.38,
                0.000019,
                290_000_000.0,
                110_000_000.0,
            ),
            (
                "AAVE",
                9,
                2,
                20.0,
                285.0,
                274.0,
                0.000021,
                78_000_000.0,
                36_000_000.0,
            ),
            (
                "TAO",
                10,
                3,
                20.0,
                520.0,
                498.0,
                0.000032,
                68_000_000.0,
                29_000_000.0,
            ),
            (
                "INJ",
                11,
                1,
                20.0,
                24.50,
                25.10,
                -0.000014,
                52_000_000.0,
                22_000_000.0,
            ),
            (
                "TIA",
                12,
                1,
                20.0,
                5.40,
                5.65,
                -0.000025,
                48_000_000.0,
                19_000_000.0,
            ),
            (
                "ARB",
                13,
                1,
                20.0,
                0.92,
                0.95,
                -0.000012,
                62_000_000.0,
                27_000_000.0,
            ),
            (
                "OP",
                14,
                1,
                20.0,
                1.78,
                1.82,
                -0.000010,
                55_000_000.0,
                23_000_000.0,
            ),
            (
                "NEAR",
                15,
                1,
                20.0,
                5.85,
                5.70,
                0.000016,
                64_000_000.0,
                26_000_000.0,
            ),
            (
                "PENDLE",
                16,
                0,
                20.0,
                5.12,
                4.88,
                0.000029,
                42_000_000.0,
                18_000_000.0,
            ),
            (
                "RENDER",
                17,
                1,
                20.0,
                7.85,
                7.50,
                0.000024,
                46_000_000.0,
                20_000_000.0,
            ),
            (
                "JUP",
                18,
                0,
                20.0,
                1.12,
                1.08,
                0.000018,
                39_000_000.0,
                17_000_000.0,
            ),
            (
                "WIF",
                19,
                0,
                20.0,
                2.35,
                2.52,
                -0.000035,
                85_000_000.0,
                31_000_000.0,
            ),
        ];

        seeds
            .into_iter()
            .map(
                |(coin, idx, sz_dec, max_lev, mark, prev, funding, vol, oi)| {
                    let lot_step = 10_f64.powi(-(sz_dec as i32)).max(1e-6);
                    let tick = infer_tick_size(mark, sz_dec);
                    AssetUpsertInput {
                        raw_symbol_or_coin: coin.to_string(),
                        asset_index: idx,
                        sz_decimals: sz_dec,
                        tick_size: tick,
                        lot_step_size: lot_step,
                        max_leverage: max_lev,
                        mark_price: mark,
                        mid_price: mark,
                        oracle_price: mark,
                        funding_rate_hourly: funding,
                        day_volume_usdc: vol,
                        open_interest_usdc: oi,
                        prev_day_price: prev,
                        is_core_eligible: true,
                        is_event_eligible: true,
                        is_priority_watched: idx < 4,
                    }
                },
            )
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_core::OrderSide;
    use aegis_db::ExchangeOpenPositionSyncInput;
    use aegis_test_support::mock_http::MockHttpServer;
    use serde_json::json;

    fn build_meta_and_ctxs(rows: &[(&str, f64, f64, f64, f64, f64)]) -> Value {
        let mut universe = Vec::with_capacity(rows.len());
        let mut ctxs = Vec::with_capacity(rows.len());
        for (name, mark_px, prev_day_px, funding, day_vol_usdc, oi_usdc) in rows {
            let oi_coins = if *mark_px > 0.0 {
                oi_usdc / mark_px
            } else {
                0.0
            };
            universe.push(json!({
                "name": name,
                "szDecimals": 2,
                "maxLeverage": 20,
            }));
            ctxs.push(json!({
                "markPx": format!("{mark_px}"),
                "midPx": format!("{mark_px}"),
                "oraclePx": format!("{mark_px}"),
                "prevDayPx": format!("{prev_day_px}"),
                "funding": format!("{funding}"),
                "dayNtlVlm": format!("{day_vol_usdc}"),
                "openInterest": format!("{oi_coins}"),
            }));
        }
        json!([{ "universe": universe }, ctxs])
    }

    #[test]
    fn test_testnet_liquidity_and_oi_eligibility_gating() {
        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("core_min_day_volume_usdc", "2000000.0");
        cfg.insert("event_min_day_volume_usdc", "500000.0");

        let payload = build_meta_and_ctxs(&[
            // Dead & thin Testnet coins must NEVER pass default $50k vol / $50k OI floors
            ("WIF", 2.24, 2.00, 0.0005, 79.0, 100_000.0),
            ("kSHIB", 0.02, 0.02, 0.00001, 1_750.0, 120_000.0),
            ("THINOLD", 1.0, 1.0, 0.00001, 5_000.0, 10_000.0),
            ("MIDVOL", 10.0, 10.0, 0.00001, 25_000.0, 60_000.0),
            // Active Testnet coins meeting default >= $50k vol & >= $50k OI
            ("BTC", 90_000.0, 89_000.0, 0.00001, 250_000.0, 1_000_000.0),
            ("INJ", 27.5, 25.0, 0.00002, 50_000.0, 50_000.0),
            // High volume but OI below Testnet $50k floor -> rejected
            ("LOWOI", 10.0, 10.0, 0.00001, 80_000.0, 45_000.0),
        ]);

        let parsed = MarketWatcher::parse_live_asset_inputs(&payload, &HashMap::new(), &cfg)
            .expect("parsed testnet inputs");
        let by_coin: HashMap<&str, &AssetUpsertInput> = parsed
            .iter()
            .map(|a| (a.raw_symbol_or_coin.as_str(), a))
            .collect();

        assert!(!by_coin["WIF"].is_core_eligible);
        assert!(!by_coin["WIF"].is_event_eligible);
        assert!(!by_coin["WIF"].is_priority_watched);

        assert!(!by_coin["kSHIB"].is_core_eligible);
        assert!(!by_coin["kSHIB"].is_event_eligible);

        assert!(!by_coin["THINOLD"].is_core_eligible);
        assert!(!by_coin["THINOLD"].is_event_eligible);

        assert!(!by_coin["MIDVOL"].is_core_eligible);
        assert!(!by_coin["MIDVOL"].is_event_eligible);

        assert!(by_coin["BTC"].is_core_eligible);
        assert!(by_coin["BTC"].is_event_eligible);

        assert!(by_coin["INJ"].is_core_eligible);
        assert!(by_coin["INJ"].is_event_eligible);
        assert!(by_coin["INJ"].is_priority_watched);

        assert!(!by_coin["LOWOI"].is_core_eligible);
        assert!(!by_coin["LOWOI"].is_event_eligible);

        // Explicit testnet_* keys must control Testnet thresholds without silent .min(5_000) clamping
        cfg.insert("testnet_core_min_day_volume_usdc", "100000.0");
        cfg.insert("testnet_event_min_day_volume_usdc", "60000.0");
        cfg.insert("testnet_core_min_open_interest_usdc", "100000.0");
        cfg.insert("testnet_event_min_open_interest_usdc", "60000.0");
        let custom_payload = build_meta_and_ctxs(&[
            ("COREOK", 10.0, 10.0, 0.0, 120_000.0, 120_000.0),
            ("EVOK", 10.0, 10.0, 0.0, 75_000.0, 75_000.0),
            ("BELOW", 10.0, 10.0, 0.0, 50_000.0, 50_000.0),
        ]);
        let custom = MarketWatcher::parse_live_asset_inputs(&custom_payload, &HashMap::new(), &cfg)
            .expect("parsed custom testnet inputs");
        let custom_map: HashMap<&str, &AssetUpsertInput> = custom
            .iter()
            .map(|a| (a.raw_symbol_or_coin.as_str(), a))
            .collect();
        assert!(custom_map["COREOK"].is_core_eligible);
        assert!(!custom_map["EVOK"].is_core_eligible);
        assert!(custom_map["EVOK"].is_event_eligible);
        assert!(!custom_map["BELOW"].is_core_eligible);
        assert!(!custom_map["BELOW"].is_event_eligible);
    }

    #[test]
    fn test_mainnet_liquidity_and_oi_eligibility_gating() {
        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "LIVE");
        cfg.insert("core_min_day_volume_usdc", "2000000.0");
        cfg.insert("event_min_day_volume_usdc", "500000.0");

        let payload = build_meta_and_ctxs(&[
            (
                "BTC",
                90_000.0,
                89_000.0,
                0.00001,
                500_000_000.0,
                200_000_000.0,
            ),
            ("ARB", 1.0, 1.0, 0.00001, 2_000_000.0, 5_000_000.0),
            ("INJ", 25.0, 25.0, 0.00001, 1_200_000.0, 150_000.0),
            // High volume, OI below Mainnet $100k Event floor -> rejected
            ("LOWOIMAIN", 5.0, 5.0, 0.00001, 5_000_000.0, 99_000.0),
            // Core volume, OI in [$100k, $5M) -> Event-only
            ("MIDMAIN", 5.0, 5.0, 0.00001, 3_000_000.0, 4_000_000.0),
            // Testnet-grade volume/OI must NOT qualify on Mainnet even in a tiny universe
            ("THINMAIN", 2.0, 2.0, 0.00001, 50_000.0, 50_000.0),
        ]);

        let parsed = MarketWatcher::parse_live_asset_inputs(&payload, &HashMap::new(), &cfg)
            .expect("parsed mainnet inputs");
        let by_coin: HashMap<&str, &AssetUpsertInput> = parsed
            .iter()
            .map(|a| (a.raw_symbol_or_coin.as_str(), a))
            .collect();

        assert!(by_coin["BTC"].is_core_eligible);
        assert!(by_coin["BTC"].is_event_eligible);

        assert!(by_coin["ARB"].is_core_eligible);
        assert!(by_coin["ARB"].is_event_eligible);

        assert!(!by_coin["INJ"].is_core_eligible);
        assert!(by_coin["INJ"].is_event_eligible);

        assert!(!by_coin["LOWOIMAIN"].is_core_eligible);
        assert!(!by_coin["LOWOIMAIN"].is_event_eligible);

        assert!(!by_coin["MIDMAIN"].is_core_eligible);
        assert!(by_coin["MIDMAIN"].is_event_eligible);

        assert!(!by_coin["THINMAIN"].is_core_eligible);
        assert!(!by_coin["THINMAIN"].is_event_eligible);
    }

    #[test]
    fn test_refresh_bars_preserves_active_held_ineligible_position() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();
        db.set_config_value("execution_mode", "PAPER", None)
            .unwrap();
        let watcher = MarketWatcher::new(db.clone(), HyperliquidHttpClient::new(5));

        // Insert two assets that have fallen below Core/Event eligibility and are not priority-watched
        let met_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "MET".to_string(),
                asset_index: 42,
                sz_decimals: 1,
                tick_size: 0.001,
                lot_step_size: 0.1,
                max_leverage: 10.0,
                mark_price: 1.25,
                mid_price: 1.25,
                oracle_price: 1.25,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 800.0,
                open_interest_usdc: 2_000.0,
                prev_day_price: 1.24,
                is_core_eligible: false,
                is_event_eligible: false,
                is_priority_watched: false,
            })
            .unwrap();
        let wif_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "WIF".to_string(),
                asset_index: 43,
                sz_decimals: 0,
                tick_size: 0.001,
                lot_step_size: 1.0,
                max_leverage: 10.0,
                mark_price: 2.0,
                mid_price: 2.0,
                oracle_price: 2.0,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 79.0,
                open_interest_usdc: 100_000.0,
                prev_day_price: 2.0,
                is_core_eligible: false,
                is_event_eligible: false,
                is_priority_watched: false,
            })
            .unwrap();

        // Hold an open position on MET so protective stops/closes still require fresh ATR bars
        db.sync_open_position_from_exchange_v2(&ExchangeOpenPositionSyncInput {
            asset_id: met_id,
            coin: "MET",
            side: OrderSide::Long,
            entry_price: 1.20,
            mark_price: 1.25,
            quantity: 50.0,
            committed_notional_usdc: 62.5,
            unrealized_pnl_usdc: 0.0,
            portfolio_weight: 0.06,
            protective_stop_px: 1.15,
            take_profit_px: 1.35,
            funding_accrued_usdc: 0.0,
            opened_at_ms: Some(now_ms() - 600_000),
        })
        .unwrap();

        let cfg = db.load_config_or_default();
        let refreshed = watcher
            .refresh_bars_for_eligible_assets(4, 48, false, &cfg)
            .unwrap();
        assert_eq!(refreshed, 1);
        assert!(db.get_ohlcv_bars(met_id, "1h", 72).unwrap().len() >= 24);
        assert!(db.get_ohlcv_bars(met_id, "4h", 72).unwrap().len() >= 24);
        assert!(db.get_ohlcv_bars(wif_id, "1h", 72).unwrap().is_empty());
    }

    #[test]
    fn test_fetch_live_asset_inputs_skips_all_mids_when_mid_px_present_and_falls_back_when_absent()
    {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();

        // Case 1: metaAndAssetCtxs includes midPx -> allMids MUST NOT be called
        let server_with_mids = MockHttpServer::start_json(|_, body| {
            let req_type = body.get("type").and_then(Value::as_str).unwrap_or("");
            if req_type == "metaAndAssetCtxs" {
                (
                    200,
                    build_meta_and_ctxs(&[(
                        "BTC",
                        90_000.0,
                        89_000.0,
                        0.0,
                        500_000_000.0,
                        200_000_000.0,
                    )]),
                )
            } else {
                (200, json!({ "BTC": "90001.0" }))
            }
        });
        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "LIVE");
        cfg.insert("hyperliquid_mainnet_url", server_with_mids.base_url());
        cfg.insert("hyperliquid_info_url", server_with_mids.url("/info"));
        cfg.insert(
            "hyperliquid_exchange_url",
            server_with_mids.url("/exchange"),
        );

        let watcher = MarketWatcher::new(db.clone(), HyperliquidHttpClient::new(2));
        let parsed = watcher.fetch_live_asset_inputs(&cfg).expect("parsed");
        assert_eq!(parsed.len(), 1);
        let types_called: Vec<String> = server_with_mids
            .requests()
            .into_iter()
            .filter_map(|r| {
                r.json_body
                    .get("type")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .collect();
        assert_eq!(types_called, vec!["metaAndAssetCtxs"]);

        // Case 2: metaAndAssetCtxs omits midPx -> falls back to allMids
        let server_no_mids = MockHttpServer::start_json(|_, body| {
            let req_type = body.get("type").and_then(Value::as_str).unwrap_or("");
            if req_type == "metaAndAssetCtxs" {
                (
                    200,
                    json!([
                        { "universe": [{ "name": "BTC", "szDecimals": 5, "maxLeverage": 40 }] },
                        [{
                            "markPx": "90000.0",
                            "oraclePx": "90000.0",
                            "prevDayPx": "89000.0",
                            "funding": "0.0",
                            "dayNtlVlm": "500000000.0",
                            "openInterest": "2000.0"
                        }]
                    ]),
                )
            } else {
                (200, json!({ "BTC": "90050.0" }))
            }
        });
        cfg.insert("hyperliquid_mainnet_url", server_no_mids.base_url());
        cfg.insert("hyperliquid_info_url", server_no_mids.url("/info"));
        cfg.insert("hyperliquid_exchange_url", server_no_mids.url("/exchange"));
        let parsed_fb = watcher
            .fetch_live_asset_inputs(&cfg)
            .expect("parsed fallback");
        assert!((parsed_fb[0].mid_price - 90_050.0).abs() < 1e-6);
        let fb_types: Vec<String> = server_no_mids
            .requests()
            .into_iter()
            .filter_map(|r| {
                r.json_body
                    .get("type")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .collect();
        assert_eq!(fb_types, vec!["metaAndAssetCtxs", "allMids"]);
    }

    #[test]
    fn test_split_candle_ttls_boundaries_incremental_lookback_and_refresh_cap() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();

        // Seed 7 eligible assets (plus 1 active & 1 priority-watched) with candle_refresh_max_assets=5
        // Verify active + priority + top-5 by volume are in refresh set, while lowest-volume 2 are skipped.
        let mut asset_ids = Vec::new();
        for i in 0..8 {
            let vol = (i as f64 + 1.0) * 1_000_000.0;
            let id = db
                .upsert_exchange_asset(&AssetUpsertInput {
                    raw_symbol_or_coin: format!("C{i}"),
                    asset_index: i as u32,
                    sz_decimals: 2,
                    tick_size: 0.01,
                    lot_step_size: 0.01,
                    max_leverage: 20.0,
                    mark_price: 100.0,
                    mid_price: 100.0,
                    oracle_price: 100.0,
                    funding_rate_hourly: 0.0,
                    day_volume_usdc: vol,
                    open_interest_usdc: 500_000.0,
                    prev_day_price: 99.0,
                    is_core_eligible: true,
                    is_event_eligible: true,
                    is_priority_watched: i == 0,
                })
                .unwrap();
            asset_ids.push(id);
        }
        // Seed 48 existing 1h bars for C7 so incremental lookback triggers (`latest - 2 * 3_600_000`)
        let latest_1h_ts = 1_700_000_000_000i64 - (1_700_000_000_000i64 % 3_600_000);
        let seed_bars: Vec<BarUpsertInput> = (0..48)
            .map(|idx| BarUpsertInput {
                asset_id: asset_ids[7],
                timeframe: "1h".to_string(),
                timestamp_ms: latest_1h_ts - ((47 - idx) as i64) * 3_600_000,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.5,
                volume: 1000.0,
                funding_rate: 0.0,
            })
            .collect();
        db.upsert_ohlcv_bars(&seed_bars).unwrap();

        let server = MockHttpServer::start_json(|_, body| {
            let interval = body
                .pointer("/req/interval")
                .and_then(Value::as_str)
                .unwrap_or("1h");
            let tf_ms = if interval == "4h" {
                14_400_000
            } else {
                3_600_000
            };
            let t0 = now_ms() - tf_ms;
            (
                200,
                json!([
                    { "t": t0, "o": "100", "h": "101", "l": "99", "c": "100.5", "v": "500" }
                ]),
            )
        });

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "LIVE");
        cfg.insert("hyperliquid_info_url", server.url("/info"));
        cfg.insert("candle_refresh_max_assets", "5");

        let watcher = MarketWatcher::new(db, HyperliquidHttpClient::new(2));

        // Base time aligned to 4h boundary + 20s
        let base_4h = 1_700_006_400_000i64; // divisible by 14_400_000
        assert_eq!(base_4h % 14_400_000, 0);
        let t0 = base_4h + 20_000;

        // Tick 1: max_assets_per_tick=2 refreshes C0 (priority) + C7 (highest volume)
        let n1 = watcher
            .refresh_bars_for_eligible_assets_at(t0, 2, 48, true, &cfg)
            .unwrap();
        assert_eq!(n1, 2);

        let reqs_after_t0 = server.requests();
        let c7_1h_req = reqs_after_t0
            .iter()
            .find(|r| {
                r.json_body.pointer("/req/coin").and_then(Value::as_str) == Some("C7")
                    && r.json_body.pointer("/req/interval").and_then(Value::as_str) == Some("1h")
            })
            .expect("C7 1h candle request");
        assert_eq!(
            c7_1h_req
                .json_body
                .pointer("/req/startTime")
                .and_then(Value::as_i64),
            Some(latest_1h_ts - 2 * 3_600_000)
        );

        server.clear_requests();
        // Refresh remaining 4 assets in the cap (C6, C5, C4, C3) -> C1 & C2 excluded (6 total: C0 priority + top 5 C7..C3)
        let n_rest = watcher
            .refresh_bars_for_eligible_assets_at(t0 + 1_000, 10, 48, true, &cfg)
            .unwrap();
        assert_eq!(n_rest, 4);

        server.clear_requests();
        // At t0 + 100s (< 300s 1h TTL, < next hour boundary): zero due
        assert_eq!(
            watcher
                .refresh_bars_for_eligible_assets_at(t0 + 100_000, 10, 48, true, &cfg)
                .unwrap(),
            0
        );

        // At t0 + 305s (>= 300s 1h TTL, < 900s 4h TTL): ONLY 1h candles refresh (6 requests, 0 4h requests)
        assert_eq!(
            watcher
                .refresh_bars_for_eligible_assets_at(t0 + 305_000, 10, 48, true, &cfg)
                .unwrap(),
            6
        );
        let intervals_305: Vec<String> = server
            .requests()
            .into_iter()
            .filter_map(|r| {
                r.json_body
                    .pointer("/req/interval")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .collect();
        assert_eq!(intervals_305.len(), 6);
        assert!(intervals_305.iter().all(|iv| iv == "1h"));

        server.clear_requests();
        // At base_4h + 3_600_000 + 20_000 (1h boundary + 20s, last 4h synced at base_4h + 20s -> > 900s AND 1h boundary crossed):
        // Verify post-hour boundary trigger refreshes 1h even if last 1h was 100s ago!
        let pre_boundary = base_4h + 3_500_000;
        let _ = watcher
            .refresh_bars_for_eligible_assets_at(pre_boundary, 10, 48, true, &cfg)
            .unwrap();
        server.clear_requests();
        let post_1h_boundary = base_4h + 3_600_000 + 20_000;
        assert_eq!(
            watcher
                .refresh_bars_for_eligible_assets_at(post_1h_boundary, 10, 48, true, &cfg)
                .unwrap(),
            6
        );
    }

    #[test]
    fn test_eligibility_schmitt_trigger_hysteresis_prevents_boundary_flicker() {
        // Part 1: Pure Schmitt-trigger gating on Testnet ($50k entry floor, 0.75 mult -> $37.5k exit floor)
        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("testnet_core_min_day_volume_usdc", "50000.0");
        cfg.insert("testnet_event_min_day_volume_usdc", "50000.0");
        cfg.insert("testnet_core_min_open_interest_usdc", "50000.0");
        cfg.insert("testnet_event_min_open_interest_usdc", "50000.0");
        cfg.insert("eligibility_exit_hysteresis_mult", "0.75");

        let payload = build_meta_and_ctxs(&[
            // New asset at $49.8k (< $50k) -> must stay ineligible
            ("NEWBNB", 600.0, 600.0, 0.0, 49_800.0, 100_000.0),
            // Previously Core+Event eligible at $49.8k (>= $37.5k) -> stays eligible
            ("BNB", 600.0, 600.0, 0.0, 49_800.0, 100_000.0),
            // Previously eligible at exact $37.5k vol & OI exit floor -> stays eligible
            ("EDGE", 10.0, 10.0, 0.0, 37_500.0, 37_500.0),
            // Previously eligible dropping to $35k vol (< $37.5k) -> becomes ineligible
            ("DROP", 10.0, 10.0, 0.0, 35_000.0, 100_000.0),
            // Previously eligible dropping to $35k OI (< $37.5k) -> becomes ineligible
            ("DROPOI", 10.0, 10.0, 0.0, 45_000.0, 35_000.0),
            // Held asset (not in prev_eligibility, in active_symbols) at $40k (>= $37.5k) -> stays eligible
            ("HELD", 20.0, 20.0, 0.0, 40_000.0, 40_000.0),
            // Dead zero-volume asset that is BOTH previously eligible AND held -> MUST drop out
            ("DEAD", 5.0, 5.0, 0.0, 0.0, 100_000.0),
            // k-prefix canonical symbol previously eligible at $49.8k -> stays eligible
            ("kPEPE", 0.01, 0.01, 0.0, 49_800.0, 100_000.0),
        ]);

        let mut prev_eligibility: HashMap<String, (bool, bool)> = HashMap::new();
        prev_eligibility.insert("BNB-USDC".to_string(), (true, true));
        prev_eligibility.insert("EDGE-USDC".to_string(), (true, true));
        prev_eligibility.insert("DROP-USDC".to_string(), (true, true));
        prev_eligibility.insert("DROPOI-USDC".to_string(), (true, true));
        prev_eligibility.insert("DEAD-USDC".to_string(), (true, true));
        prev_eligibility.insert("kPEPE-USDC".to_string(), (true, true));

        let mut active_symbols: HashSet<String> = HashSet::new();
        active_symbols.insert("HELD-USDC".to_string());
        active_symbols.insert("DEAD-USDC".to_string());

        let parsed = MarketWatcher::parse_live_asset_inputs_with_ws_ctx(
            &payload,
            &HashMap::new(),
            None,
            &cfg,
            Some(&prev_eligibility),
            Some(&active_symbols),
        )
        .expect("parsed testnet hysteresis inputs");
        let by_coin: HashMap<&str, &AssetUpsertInput> = parsed
            .iter()
            .map(|a| (a.raw_symbol_or_coin.as_str(), a))
            .collect();

        assert!(!by_coin["NEWBNB"].is_core_eligible);
        assert!(!by_coin["NEWBNB"].is_event_eligible);

        assert!(by_coin["BNB"].is_core_eligible);
        assert!(by_coin["BNB"].is_event_eligible);

        assert!(by_coin["EDGE"].is_core_eligible);
        assert!(by_coin["EDGE"].is_event_eligible);

        assert!(!by_coin["DROP"].is_core_eligible);
        assert!(!by_coin["DROP"].is_event_eligible);

        assert!(!by_coin["DROPOI"].is_core_eligible);
        assert!(!by_coin["DROPOI"].is_event_eligible);

        assert!(by_coin["HELD"].is_core_eligible);
        assert!(by_coin["HELD"].is_event_eligible);

        assert!(!by_coin["DEAD"].is_core_eligible);
        assert!(!by_coin["DEAD"].is_event_eligible);

        assert!(by_coin["kPEPE"].is_core_eligible);
        assert!(by_coin["kPEPE"].is_event_eligible);

        // Part 2: Symmetric Event-only hysteresis on Mainnet ($2M/$5M Core, $500k/$100k Event -> $375k/$75k Event exit)
        let mut mainnet_cfg = ConfigMap::new();
        mainnet_cfg.insert("execution_mode", "LIVE");
        mainnet_cfg.insert("eligibility_exit_hysteresis_mult", "0.75");
        let mainnet_payload = build_meta_and_ctxs(&[
            // Previously Event-only at $1.6M/$200k: must NOT enter Core (< $2M), stays Event
            ("EVONLY", 10.0, 10.0, 0.0, 1_600_000.0, 200_000.0),
            // Previously Event-only at $400k/$80k (>= $375k/$75k): stays Event
            ("EVSTAY", 10.0, 10.0, 0.0, 400_000.0, 80_000.0),
            // Previously Event-only at $350k/$80k (< $375k): drops out
            ("EVDROP", 10.0, 10.0, 0.0, 350_000.0, 80_000.0),
        ]);
        let mut mainnet_prev = HashMap::new();
        mainnet_prev.insert("EVONLY-USDC".to_string(), (false, true));
        mainnet_prev.insert("EVSTAY-USDC".to_string(), (false, true));
        mainnet_prev.insert("EVDROP-USDC".to_string(), (false, true));

        let mainnet_parsed = MarketWatcher::parse_live_asset_inputs_with_ws_ctx(
            &mainnet_payload,
            &HashMap::new(),
            None,
            &mainnet_cfg,
            Some(&mainnet_prev),
            None,
        )
        .expect("parsed mainnet hysteresis inputs");
        let m_by_coin: HashMap<&str, &AssetUpsertInput> = mainnet_parsed
            .iter()
            .map(|a| (a.raw_symbol_or_coin.as_str(), a))
            .collect();
        assert!(!m_by_coin["EVONLY"].is_core_eligible);
        assert!(m_by_coin["EVONLY"].is_event_eligible);
        assert!(!m_by_coin["EVSTAY"].is_core_eligible);
        assert!(m_by_coin["EVSTAY"].is_event_eligible);
        assert!(!m_by_coin["EVDROP"].is_core_eligible);
        assert!(!m_by_coin["EVDROP"].is_event_eligible);

        // Part 3: Multiplier clamping (0.10 -> 0.50; 1.50 -> 1.00) and zero-volume guard even with 0 floor
        let mut clamp_low_cfg = cfg.clone();
        clamp_low_cfg.insert("eligibility_exit_hysteresis_mult", "0.10");
        let clamp_payload = build_meta_and_ctxs(&[
            // Clamped to 0.50 -> $25k exit floor: $25k passes, $24k fails
            ("BNB", 600.0, 600.0, 0.0, 25_000.0, 25_000.0),
            ("DROP", 10.0, 10.0, 0.0, 24_000.0, 100_000.0),
        ]);
        let clamp_low = MarketWatcher::parse_live_asset_inputs_with_ws_ctx(
            &clamp_payload,
            &HashMap::new(),
            None,
            &clamp_low_cfg,
            Some(&prev_eligibility),
            None,
        )
        .expect("parsed clamped-low inputs");
        let cl_map: HashMap<&str, &AssetUpsertInput> = clamp_low
            .iter()
            .map(|a| (a.raw_symbol_or_coin.as_str(), a))
            .collect();
        assert!(cl_map["BNB"].is_core_eligible);
        assert!(!cl_map["DROP"].is_core_eligible);

        let mut zero_floor_cfg = cfg.clone();
        zero_floor_cfg.insert("testnet_core_min_day_volume_usdc", "0.0");
        zero_floor_cfg.insert("testnet_event_min_day_volume_usdc", "0.0");
        let dead_only = build_meta_and_ctxs(&[("DEAD", 5.0, 5.0, 0.0, 0.0, 100_000.0)]);
        let dead_parsed = MarketWatcher::parse_live_asset_inputs_with_ws_ctx(
            &dead_only,
            &HashMap::new(),
            None,
            &zero_floor_cfg,
            Some(&prev_eligibility),
            Some(&active_symbols),
        )
        .expect("parsed dead zero-floor inputs");
        assert!(!dead_parsed[0].is_core_eligible);
        assert!(!dead_parsed[0].is_event_eligible);

        // Part 4: WS overlay path applies identical Schmitt-trigger hysteresis
        let make_existing = |coin: &str, was_core: bool, was_event: bool| ExchangeAsset {
            id: 1,
            symbol: format!("{coin}-USDC"),
            coin: coin.to_string(),
            asset_index: 1,
            sz_decimals: 2,
            tick_size: 0.01,
            lot_step_size: 0.01,
            max_leverage: 20.0,
            mark_price: 100.0,
            mid_price: 100.0,
            oracle_price: 100.0,
            funding_rate_hourly: 0.0,
            day_volume_usdc: 55_000.0,
            open_interest_usdc: 100_000.0,
            prev_day_price: 100.0,
            is_core_eligible: was_core,
            is_event_eligible: was_event,
            is_priority_watched: false,
            created_at_ms: 0,
            updated_at_ms: 0,
        };
        let existing_ws = vec![
            make_existing("BNB", true, true),
            make_existing("NEWBNB", false, false),
            make_existing("DROP", true, true),
            make_existing("DEAD", true, true),
        ];
        let mut ws_ctxs = HashMap::new();
        for (coin, vol) in [
            ("BNB", 49_800.0),
            ("NEWBNB", 49_800.0),
            ("DROP", 35_000.0),
            ("DEAD", 0.0),
        ] {
            ws_ctxs.insert(
                coin.to_string(),
                WsActiveAssetCtx {
                    coin: coin.to_string(),
                    mark_px: 100.0,
                    oracle_px: 100.0,
                    mid_px: 100.0,
                    prev_day_px: 100.0,
                    funding_rate_hourly: 0.0,
                    open_interest: 1_000.0,
                    day_ntl_vlm: vol,
                },
            );
        }
        let ws_out = MarketWatcher::build_asset_inputs_from_ws_overlay(
            &existing_ws,
            None,
            Some(&ws_ctxs),
            &cfg,
            Some(&prev_eligibility),
            Some(&active_symbols),
        );
        let ws_by_coin: HashMap<&str, &AssetUpsertInput> = ws_out
            .iter()
            .map(|a| (a.raw_symbol_or_coin.as_str(), a))
            .collect();
        assert!(ws_by_coin["BNB"].is_core_eligible);
        assert!(!ws_by_coin["NEWBNB"].is_core_eligible);
        assert!(!ws_by_coin["DROP"].is_core_eligible);
        assert!(!ws_by_coin["DEAD"].is_core_eligible);
        assert!(!ws_by_coin["DEAD"].is_event_eligible);
    }

    #[test]
    fn test_run_3s_exchange_scan_applies_eligibility_hysteresis_from_db() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();

        let shared_payload = Arc::new(Mutex::new(build_meta_and_ctxs(&[
            ("BNB", 600.0, 600.0, 0.0, 55_000.0, 100_000.0),
            ("NEWCOIN", 10.0, 10.0, 0.0, 49_800.0, 100_000.0),
            ("HELD", 20.0, 20.0, 0.0, 49_800.0, 100_000.0),
            ("DEAD", 5.0, 5.0, 0.0, 55_000.0, 100_000.0),
        ])));
        let server_payload = Arc::clone(&shared_payload);
        let server = MockHttpServer::start_json(move |_, body| {
            let req_type = body.get("type").and_then(Value::as_str).unwrap_or("");
            if req_type == "metaAndAssetCtxs" {
                (200, server_payload.lock().clone())
            } else {
                (200, json!([]))
            }
        });

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &server.base_url(), None)
            .unwrap();
        db.set_config_value("eligibility_exit_hysteresis_mult", "0.75", None)
            .unwrap();

        let watcher = MarketWatcher::new(db.clone(), HyperliquidHttpClient::new(2));

        // Scan 1: BNB & DEAD qualify at $55k; NEWCOIN & HELD at $49.8k stay ineligible initially
        let r1 = watcher.run_3s_exchange_scan().unwrap();
        assert!(r1.live_exchange_connected);
        let assets1: HashMap<String, ExchangeAsset> = db
            .list_exchange_assets()
            .unwrap()
            .into_iter()
            .map(|a| (a.symbol.clone(), a))
            .collect();
        assert!(assets1["BNB-USDC"].is_core_eligible);
        assert!(!assets1["NEWCOIN-USDC"].is_core_eligible);
        assert!(!assets1["HELD-USDC"].is_core_eligible);
        assert!(assets1["DEAD-USDC"].is_core_eligible);

        // Open held positions on HELD-USDC and DEAD-USDC so both are in active_symbols
        db.sync_open_position_from_exchange_v2(&ExchangeOpenPositionSyncInput {
            asset_id: assets1["HELD-USDC"].id,
            coin: "HELD",
            side: OrderSide::Long,
            entry_price: 20.0,
            mark_price: 20.0,
            quantity: 5.0,
            committed_notional_usdc: 100.0,
            unrealized_pnl_usdc: 0.0,
            portfolio_weight: 0.05,
            protective_stop_px: 18.0,
            take_profit_px: 22.0,
            funding_accrued_usdc: 0.0,
            opened_at_ms: Some(now_ms() - 60_000),
        })
        .unwrap();
        db.sync_open_position_from_exchange_v2(&ExchangeOpenPositionSyncInput {
            asset_id: assets1["DEAD-USDC"].id,
            coin: "DEAD",
            side: OrderSide::Long,
            entry_price: 5.0,
            mark_price: 5.0,
            quantity: 10.0,
            committed_notional_usdc: 50.0,
            unrealized_pnl_usdc: 0.0,
            portfolio_weight: 0.05,
            protective_stop_px: 4.5,
            take_profit_px: 5.5,
            funding_accrued_usdc: 0.0,
            opened_at_ms: Some(now_ms() - 60_000),
        })
        .unwrap();

        // Scan 2: BNB dips to $49.8k -> stays eligible via prev_eligibility; NEWCOIN stays ineligible;
        // HELD at $40k -> stays eligible via active_symbols; DEAD at $0.0 -> drops out even while held
        *shared_payload.lock() = build_meta_and_ctxs(&[
            ("BNB", 600.0, 600.0, 0.0, 49_800.0, 100_000.0),
            ("NEWCOIN", 10.0, 10.0, 0.0, 49_800.0, 100_000.0),
            ("HELD", 20.0, 20.0, 0.0, 40_000.0, 40_000.0),
            ("DEAD", 5.0, 5.0, 0.0, 0.0, 100_000.0),
        ]);
        watcher.run_3s_exchange_scan().unwrap();
        let assets2: HashMap<String, ExchangeAsset> = db
            .list_exchange_assets()
            .unwrap()
            .into_iter()
            .map(|a| (a.symbol.clone(), a))
            .collect();
        assert!(assets2["BNB-USDC"].is_core_eligible);
        assert!(assets2["BNB-USDC"].is_event_eligible);
        assert!(!assets2["NEWCOIN-USDC"].is_core_eligible);
        assert!(assets2["HELD-USDC"].is_core_eligible);
        assert!(assets2["HELD-USDC"].is_event_eligible);
        assert!(!assets2["DEAD-USDC"].is_core_eligible);
        assert!(!assets2["DEAD-USDC"].is_event_eligible);

        // Scan 3: BNB drops to $35k (< $37.5k exit floor) -> becomes ineligible
        *shared_payload.lock() = build_meta_and_ctxs(&[
            ("BNB", 600.0, 600.0, 0.0, 35_000.0, 100_000.0),
            ("NEWCOIN", 10.0, 10.0, 0.0, 49_800.0, 100_000.0),
            ("HELD", 20.0, 20.0, 0.0, 40_000.0, 40_000.0),
            ("DEAD", 5.0, 5.0, 0.0, 0.0, 100_000.0),
        ]);
        watcher.run_3s_exchange_scan().unwrap();
        let assets3: HashMap<String, ExchangeAsset> = db
            .list_exchange_assets()
            .unwrap()
            .into_iter()
            .map(|a| (a.symbol.clone(), a))
            .collect();
        assert!(!assets3["BNB-USDC"].is_core_eligible);
        assert!(!assets3["BNB-USDC"].is_event_eligible);

        // Scan 4: BNB bounces back to $49.8k after dropping out -> requires full $50k to re-enter
        *shared_payload.lock() = build_meta_and_ctxs(&[
            ("BNB", 600.0, 600.0, 0.0, 49_800.0, 100_000.0),
            ("NEWCOIN", 10.0, 10.0, 0.0, 49_800.0, 100_000.0),
            ("HELD", 20.0, 20.0, 0.0, 40_000.0, 40_000.0),
            ("DEAD", 5.0, 5.0, 0.0, 0.0, 100_000.0),
        ]);
        watcher.run_3s_exchange_scan().unwrap();
        let assets4: HashMap<String, ExchangeAsset> = db
            .list_exchange_assets()
            .unwrap()
            .into_iter()
            .map(|a| (a.symbol.clone(), a))
            .collect();
        assert!(!assets4["BNB-USDC"].is_core_eligible);
        assert!(!assets4["BNB-USDC"].is_event_eligible);
    }

    #[test]
    fn test_v22_stamp_candle_funding_rate_open_vs_settled_and_explicit() {
        let tf_ms = 3_600_000_i64;
        let open_ts = 1_700_000_000_000_i64;
        let now = open_ts + 1_200_000; // 20 min inside open bar
        let settled_ts = open_ts - tf_ms;

        // Open bar with zero/absent "f" gets live funding rate
        assert!(
            (stamp_candle_funding_rate(0.0, open_ts, now, tf_ms, 0.00015) - 0.00015).abs() < 1e-12
        );
        // Historical settled bar with zero "f" stays 0.0 so bars_repo preserves backfilled funding
        assert_eq!(
            stamp_candle_funding_rate(0.0, settled_ts, now, tf_ms, 0.00015),
            0.0
        );
        // Explicit non-zero "f" on any bar is preserved untouched
        assert!(
            (stamp_candle_funding_rate(-0.00022, settled_ts, now, tf_ms, 0.00015) - (-0.00022))
                .abs()
                < 1e-12
        );
        assert!(
            (stamp_candle_funding_rate(0.00031, open_ts, now, tf_ms, 0.00015) - 0.00031).abs()
                < 1e-12
        );
    }

    #[test]
    fn test_v22_parse_funding_history_and_meta_premiums() {
        let raw_events = vec![
            json!({ "coin": "BTC", "fundingRate": "0.00003", "time": 1_700_007_200_000i64 }),
            json!({ "coin": "BTC", "fundingRate": "0.00001", "time": 1_700_003_600_000i64 }),
            json!({ "coin": "BTC", "fundingRate": "0.00002", "time": 1_700_003_600_000i64 }),
            json!({ "coin": "BTC", "fundingRate": "NaN", "time": 1_700_010_800_000i64 }),
        ];
        let parsed = parse_funding_history_events(&raw_events);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].0, 1_700_003_600_000);
        assert!((parsed[0].1 - 0.00002).abs() < 1e-12);
        assert_eq!(parsed[1].0, 1_700_007_200_000);
        assert!((parsed[1].1 - 0.00003).abs() < 1e-12);

        let meta = json!([
            {
                "universe": [
                    { "name": "btc", "szDecimals": 5, "maxLeverage": 40 },
                    { "name": "ETH", "szDecimals": 4, "maxLeverage": 40 },
                    { "name": "DEAD", "szDecimals": 2, "maxLeverage": 10, "isDelisted": true }
                ]
            },
            [
                { "markPx": "90000", "premium": "0.00045" },
                { "markPx": "3000", "premium": "-0.00018" },
                { "markPx": "1.0", "premium": "0.005" }
            ]
        ]);
        let premiums = parse_asset_premiums_from_meta(&meta);
        assert_eq!(premiums.len(), 2);
        assert!((premiums["BTC"] - 0.00045).abs() < 1e-12);
        assert!((premiums["ETH"] - (-0.00018)).abs() < 1e-12);
        assert!(!premiums.contains_key("DEAD"));
    }

    #[test]
    fn test_v22_select_funding_backfill_due_assets_throttling_and_priority() {
        let mk_asset = |id: i64, coin: &str, vol: f64, is_core: bool| ExchangeAsset {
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
            funding_rate_hourly: 0.0001,
            day_volume_usdc: vol,
            open_interest_usdc: vol * 0.5,
            prev_day_price: 100.0,
            is_core_eligible: is_core,
            is_event_eligible: is_core,
            is_priority_watched: false,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        };
        let assets = vec![
            mk_asset(1, "BTC", 500_000_000.0, true),
            mk_asset(2, "ETH", 300_000_000.0, true),
            mk_asset(3, "HELD", 5_000_000.0, false),
            mk_asset(4, "SOL", 200_000_000.0, true),
        ];
        let active: HashSet<i64> = [3].into_iter().collect();
        let now = 1_700_001_000_000_i64;
        let mut last = HashMap::new();
        // BTC synced 5m ago (not due under 15m TTL); HELD & ETH never synced
        last.insert(1, now - 300_000);

        let due = select_funding_backfill_due_assets(
            &assets,
            &active,
            &last,
            now,
            FUNDING_HISTORY_TTL_MS,
            30,
            2,
        );
        assert_eq!(due.len(), 2, "must cap at 2 assets per 3s tick");
        assert_eq!(due[0].id, 3, "active held asset must be prioritized first");
        assert_eq!(
            due[1].id, 2,
            "highest-volume due Tier-1 asset (ETH) must come next while BTC is throttled"
        );

        // Once 15m elapses for BTC, it becomes due again
        last.insert(3, now);
        last.insert(2, now);
        last.insert(4, now);
        let due_later = select_funding_backfill_due_assets(
            &assets,
            &active,
            &last,
            now + 650_000,
            FUNDING_HISTORY_TTL_MS,
            30,
            2,
        );
        assert_eq!(due_later.len(), 1);
        assert_eq!(due_later[0].id, 1);
    }

    #[test]
    fn test_v3_paper_mainnet_liquidity_floors_and_hip3_dex_parsing() {
        let native_meta = json!([
            {
                "universe": [
                    { "name": "BTC", "szDecimals": 5, "maxLeverage": 40 },
                    { "name": "SMALL", "szDecimals": 2, "maxLeverage": 10 }
                ]
            },
            [
                {
                    "markPx": "90000.0",
                    "midPx": "90000.0",
                    "oraclePx": "90000.0",
                    "prevDayPx": "89000.0",
                    "funding": "0.00001",
                    "dayNtlVlm": "50000000.0",
                    "openInterest": "1000.0"
                },
                {
                    "markPx": "1.0",
                    "midPx": "1.0",
                    "oraclePx": "1.0",
                    "prevDayPx": "1.0",
                    "funding": "0.00001",
                    "dayNtlVlm": "100000.0",
                    "openInterest": "60000.0"
                }
            ]
        ]);

        // 1. PAPER + offline preserves Testnet $50k floors (SMALL passes)
        let mut paper_offline = ConfigMap::from_defaults();
        paper_offline.insert("execution_mode", "PAPER");
        paper_offline.insert("paper_market_data_source", "offline");
        let offline_parsed =
            MarketWatcher::parse_live_asset_inputs(&native_meta, &HashMap::new(), &paper_offline)
                .expect("offline parse succeeds");
        let small_offline = offline_parsed
            .iter()
            .find(|a| a.raw_symbol_or_coin == "SMALL")
            .unwrap();
        assert!(small_offline.is_core_eligible);
        assert!(small_offline.is_event_eligible);

        // 2. PAPER + mainnet enforces Mainnet $2M/$500k liquidity floors (BTC passes, SMALL fails)
        let mut paper_mainnet = ConfigMap::from_defaults();
        paper_mainnet.insert("execution_mode", "PAPER");
        paper_mainnet.insert("paper_market_data_source", "mainnet");
        let mainnet_parsed =
            MarketWatcher::parse_live_asset_inputs(&native_meta, &HashMap::new(), &paper_mainnet)
                .expect("mainnet parse succeeds");
        let btc_mainnet = mainnet_parsed
            .iter()
            .find(|a| a.raw_symbol_or_coin == "BTC")
            .unwrap();
        let small_mainnet = mainnet_parsed
            .iter()
            .find(|a| a.raw_symbol_or_coin == "SMALL")
            .unwrap();
        assert!(btc_mainnet.is_core_eligible);
        assert!(btc_mainnet.is_event_eligible);
        assert!(!small_mainnet.is_core_eligible);
        assert!(!small_mainnet.is_event_eligible);

        // 3. HIP-3 xyz DEX parsing: asset_index = 100_000 + dex_idx * 10_000 + local_idx + TradFi floors
        let xyz_meta = json!([
            {
                "universe": [
                    { "name": "xyz:EUR", "szDecimals": 1, "maxLeverage": 20 },
                    { "name": "TINY", "szDecimals": 2, "maxLeverage": 10 }
                ]
            },
            [
                {
                    "markPx": "1.08",
                    "midPx": "1.08",
                    "oraclePx": "1.08",
                    "prevDayPx": "1.07",
                    "funding": "0.00001",
                    "dayNtlVlm": "600000.0",
                    "openInterest": "15000000.0"
                },
                {
                    "markPx": "10.0",
                    "midPx": "10.0",
                    "oraclePx": "10.0",
                    "prevDayPx": "10.0",
                    "funding": "0.00001",
                    "dayNtlVlm": "200000.0",
                    "openInterest": "20000.0"
                }
            ]
        ]);
        let dex_mids = HashMap::from([("xyz:EUR".to_string(), 1.082)]);
        let raw_xyz = MarketWatcher::parse_raw_assets_from_meta_ctxs(
            &xyz_meta,
            &dex_mids,
            None,
            110_000,
            Some("xyz"),
        );
        assert_eq!(raw_xyz.len(), 2);
        assert_eq!(raw_xyz[0].coin, "xyz:EUR");
        assert_eq!(raw_xyz[0].asset_index, 110_000);
        assert!((raw_xyz[0].mid_price - 1.082).abs() < 1e-9);
        assert_eq!(raw_xyz[1].coin, "xyz:TINY");
        assert_eq!(raw_xyz[1].asset_index, 110_001);

        let finalized_xyz = finalize_asset_upsert_inputs(raw_xyz, &paper_mainnet, None, None);
        let eur = finalized_xyz
            .iter()
            .find(|a| a.raw_symbol_or_coin == "xyz:EUR")
            .unwrap();
        let tiny = finalized_xyz
            .iter()
            .find(|a| a.raw_symbol_or_coin == "xyz:TINY")
            .unwrap();
        // $600k vol / $16.2M OI passes TradFi $500k/$15M floors under PAPER + mainnet
        assert!(eur.is_core_eligible);
        assert!(eur.is_event_eligible);
        // $200k vol fails TradFi $500k floor
        assert!(!tiny.is_core_eligible);
        assert!(!tiny.is_event_eligible);
    }
}
