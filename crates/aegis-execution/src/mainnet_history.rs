//! Hyperliquid Mainnet Public Historical Candle & Funding Fetcher (`aegis-execution::mainnet_history`).
//!
//! Fetches public `metaAndAssetCtxs`, `candleSnapshot`, and paginated `fundingHistory`
//! directly from Hyperliquid Mainnet (`is_testnet = false`) under the host-keyed
//! [`RestWeightGovernor`] using blocking backfill pacing (`RequestOptions::historical_backfill()`).

use crate::http_client::{parse_perp_dex_index, HyperliquidHttpClient, RequestOptions};
use crate::market_watcher::MarketWatcher;
use aegis_core::indicators::timeframe_to_ms;
use aegis_core::{
    normalize_hyperliquid_symbol, now_ms, parse_hl_f64, parse_hl_f64_opt, parse_hl_i64_opt,
    AegisError, ConfigMap, ExchangeAsset, OhlcvBar, Result,
};
use aegis_db::AssetUpsertInput;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// Options controlling Hyperliquid Mainnet historical dataset fetching.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MainnetHistoryFetchOptions {
    pub days: usize,
    pub timeframe: String,
    pub warmup_bars: usize,
    pub max_assets: usize,
}

impl Default for MainnetHistoryFetchOptions {
    fn default() -> Self {
        Self {
            days: 7,
            timeframe: "4h".to_string(),
            warmup_bars: 72,
            max_assets: 30,
        }
    }
}

/// Raw Mainnet historical universe, completed candles, and hourly funding events prior to causal assembly.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MainnetRawHistory {
    pub fetched_at_ms: i64,
    pub until_ms: i64,
    pub eval_start_ms: i64,
    pub fetch_since_ms: i64,
    pub timeframe: String,
    pub total_exchange_perps: usize,
    pub total_core_eligible: usize,
    pub total_event_eligible: usize,
    pub assets: Vec<ExchangeAsset>,
    pub bars_by_asset: HashMap<i64, Vec<OhlcvBar>>,
    pub funding_events: HashMap<i64, Vec<(i64, f64)>>,
}

/// Qualifies unprefixed HIP-3 universe names with `{dex_name}:` while keeping all universe
/// indices intact (including `isDelisted` entries) so `asset_index = offset + idx` matches Hyperliquid.
fn qualify_dex_meta_ctxs(meta_ctxs: &Value, dex_name: &str) -> Value {
    let mut cloned = meta_ctxs.clone();
    if let Some(arr) = cloned.as_array_mut() {
        if let Some(universe) = arr
            .get_mut(0)
            .and_then(|meta| meta.get_mut("universe"))
            .and_then(Value::as_array_mut)
        {
            for entry in universe {
                let raw_name_opt = entry
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                if let Some(raw_name) = raw_name_opt {
                    if !raw_name.contains(':') {
                        if let Some(obj) = entry.as_object_mut() {
                            obj.insert(
                                "name".to_string(),
                                Value::String(format!("{dex_name}:{raw_name}")),
                            );
                        }
                    }
                }
            }
        }
    }
    cloned
}

/// Ensures `allMids` map entries from a HIP-3 builder DEX are resolvable both with and without `{dex_name}:`.
fn qualify_dex_mids(raw_mids: HashMap<String, f64>, dex_name: &str) -> HashMap<String, f64> {
    let mut out = HashMap::with_capacity(raw_mids.len().saturating_mul(2));
    for (k, v) in raw_mids {
        if !k.contains(':') {
            out.insert(format!("{dex_name}:{k}"), v);
            out.insert(format!("{}:{}", dex_name, k.to_ascii_uppercase()), v);
        }
        out.insert(k, v);
    }
    out
}

/// Fetches eligible Mainnet HIP-3 DEX assets (`hip3_tradfi_dex_name`, default `"xyz"`)
/// using the exact Mainnet liquidity thresholds and `100_000 + dex_idx * 10_000` index offset.
fn fetch_hip3_dex_eligible_inputs(
    http: &HyperliquidHttpClient,
    mainnet_cfg: &ConfigMap,
    backfill_opts: RequestOptions,
) -> Result<(usize, usize, usize, Vec<AssetUpsertInput>)> {
    let dex_raw = mainnet_cfg.get_str("hip3_tradfi_dex_name", "xyz");
    let dex_name = if dex_raw.trim().is_empty() {
        "xyz".to_string()
    } else {
        dex_raw.trim().to_ascii_lowercase()
    };

    let raw_perp_dexs = http.post_info_for_network_with_options(
        &json!({ "type": "perpDexs" }),
        mainnet_cfg,
        false,
        backfill_opts,
    )?;
    let dex_idx = parse_perp_dex_index(&raw_perp_dexs, &dex_name).ok_or_else(|| {
        AegisError::Execution(format!(
            "HIP-3 builder DEX '{dex_name}' not found in Hyperliquid Mainnet perpDexs response"
        ))
    })?;

    let dex_meta_ctxs = http.post_info_for_network_with_options(
        &json!({ "type": "metaAndAssetCtxs", "dex": dex_name.as_str() }),
        mainnet_cfg,
        false,
        backfill_opts,
    )?;
    let valid_shape = dex_meta_ctxs.as_array().is_some_and(|arr| {
        arr.len() >= 2
            && arr[0].get("universe").and_then(Value::as_array).is_some()
            && arr[1].is_array()
    });
    if !valid_shape {
        return Err(AegisError::Execution(format!(
            "Failed to parse Hyperliquid Mainnet metaAndAssetCtxs for HIP-3 DEX '{dex_name}'"
        )));
    }

    let qualified_meta_ctxs = qualify_dex_meta_ctxs(&dex_meta_ctxs, &dex_name);
    let has_all_ctx_mids = qualified_meta_ctxs
        .as_array()
        .and_then(|arr| arr.get(1))
        .and_then(Value::as_array)
        .is_some_and(|ctxs| {
            !ctxs.is_empty()
                && ctxs
                    .iter()
                    .all(|c| parse_hl_f64_opt(c.get("midPx")).is_some_and(|p| p > 0.0))
        });
    let dex_mids = if has_all_ctx_mids {
        HashMap::new()
    } else {
        let raw_mids = http
            .fetch_all_mids_for_dex(&dex_name, mainnet_cfg)
            .unwrap_or_default();
        qualify_dex_mids(raw_mids, &dex_name)
    };

    let mut dex_parsed =
        MarketWatcher::parse_live_asset_inputs(&qualified_meta_ctxs, &dex_mids, mainnet_cfg)
            .unwrap_or_default();
    let offset = 100_000u32.saturating_add(dex_idx.saturating_mul(10_000));
    for item in &mut dex_parsed {
        item.asset_index = offset.saturating_add(item.asset_index);
    }

    let dex_total = dex_parsed.len();
    let dex_core = dex_parsed.iter().filter(|a| a.is_core_eligible).count();
    let dex_event = dex_parsed.iter().filter(|a| a.is_event_eligible).count();

    let mut dex_eligible: Vec<AssetUpsertInput> = dex_parsed
        .into_iter()
        .filter(|a| a.is_core_eligible || a.is_event_eligible)
        .collect();
    dex_eligible.sort_by(|a, b| b.day_volume_usdc.total_cmp(&a.day_volume_usdc));

    Ok((dex_total, dex_core, dex_event, dex_eligible))
}

/// Fetches Hyperliquid Mainnet public market metadata, completed OHLCV candles, and funding history.
pub fn fetch_mainnet_raw_history(
    http: &HyperliquidHttpClient,
    cfg: &ConfigMap,
    opts: &MainnetHistoryFetchOptions,
) -> Result<MainnetRawHistory> {
    fetch_mainnet_raw_history_at(http, cfg, opts, now_ms())
}

/// Timestamp-parameterized variant of [`fetch_mainnet_raw_history`] for deterministic testing.
pub fn fetch_mainnet_raw_history_at(
    http: &HyperliquidHttpClient,
    cfg: &ConfigMap,
    opts: &MainnetHistoryFetchOptions,
    now: i64,
) -> Result<MainnetRawHistory> {
    let tf = opts.timeframe.trim();
    if !matches!(tf, "1h" | "4h") {
        return Err(AegisError::Validation(format!(
            "Unsupported Mainnet backtest timeframe '{tf}' (expected '1h' or '4h')"
        )));
    }
    let bar_ms = timeframe_to_ms(tf)
        .ok_or_else(|| AegisError::Validation(format!("Unsupported timeframe '{tf}'")))?;

    let until_ms = (now / bar_ms) * bar_ms;
    let eval_days = opts.days.max(5);
    let eval_start_ms = until_ms.saturating_sub((eval_days as i64) * 86_400_000);
    let warmup = opts.warmup_bars.clamp(24, 500);
    let fetch_since_ms = eval_start_ms.saturating_sub((warmup as i64) * bar_ms);

    let mut mainnet_cfg = cfg.clone();
    mainnet_cfg.insert("execution_mode", "LIVE");

    let backfill_opts = RequestOptions::historical_backfill();
    let meta_ctxs =
        http.fetch_meta_and_asset_ctxs_for_network(&mainnet_cfg, false, backfill_opts)?;
    let parsed = MarketWatcher::parse_live_asset_inputs(&meta_ctxs, &HashMap::new(), &mainnet_cfg)
        .ok_or_else(|| {
            AegisError::Execution(
                "Failed to parse Hyperliquid Mainnet metaAndAssetCtxs universe".to_string(),
            )
        })?;

    let mut total_exchange_perps = parsed.len();
    let mut total_core_eligible = parsed.iter().filter(|a| a.is_core_eligible).count();
    let mut total_event_eligible = parsed.iter().filter(|a| a.is_event_eligible).count();

    let mut eligible: Vec<AssetUpsertInput> = parsed
        .into_iter()
        .filter(|a| a.is_core_eligible || a.is_event_eligible)
        .collect();
    eligible.sort_by(|a, b| b.day_volume_usdc.total_cmp(&a.day_volume_usdc));

    let max_assets = opts.max_assets.clamp(1, 150);
    let btc_pos = eligible.iter().position(|a| {
        normalize_hyperliquid_symbol(&a.raw_symbol_or_coin)
            .map(|(_, c)| c.eq_ignore_ascii_case("BTC"))
            .unwrap_or(false)
    });
    if eligible.len() > max_assets {
        if let Some(pos) = btc_pos {
            if pos >= max_assets {
                let btc_item = eligible.remove(pos);
                eligible.truncate(max_assets.saturating_sub(1));
                eligible.push(btc_item);
            } else {
                eligible.truncate(max_assets);
            }
        } else {
            eligible.truncate(max_assets);
        }
    }

    if mainnet_cfg.get_bool("enable_hip3_xyz_tradfi", false) {
        let (dex_total, dex_core, dex_event, dex_eligible) =
            fetch_hip3_dex_eligible_inputs(http, &mainnet_cfg, backfill_opts)?;
        total_exchange_perps += dex_total;
        total_core_eligible += dex_core;
        total_event_eligible += dex_event;

        let mut seen_coins: HashSet<String> = eligible
            .iter()
            .filter_map(|a| {
                normalize_hyperliquid_symbol(&a.raw_symbol_or_coin)
                    .ok()
                    .map(|(_, c)| c.to_ascii_uppercase())
            })
            .collect();
        for item in dex_eligible {
            if let Ok((_, coin)) = normalize_hyperliquid_symbol(&item.raw_symbol_or_coin) {
                if seen_coins.insert(coin.to_ascii_uppercase()) {
                    eligible.push(item);
                }
            }
        }
    }

    if eligible.is_empty() {
        return Err(AegisError::Validation(
            "Zero eligible Hyperliquid Mainnet assets found under Mainnet liquidity thresholds"
                .to_string(),
        ));
    }

    let mut assets: Vec<ExchangeAsset> = Vec::with_capacity(eligible.len());
    let mut bars_by_asset: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
    let mut funding_events: HashMap<i64, Vec<(i64, f64)>> = HashMap::new();

    for (idx, input) in eligible.into_iter().enumerate() {
        let asset_id = (idx + 1) as i64;
        let Ok((symbol, coin)) = normalize_hyperliquid_symbol(&input.raw_symbol_or_coin) else {
            continue;
        };
        let asset = ExchangeAsset {
            id: asset_id,
            symbol,
            coin: coin.clone(),
            asset_index: input.asset_index,
            sz_decimals: input.sz_decimals,
            tick_size: input.tick_size,
            lot_step_size: input.lot_step_size,
            max_leverage: input.max_leverage,
            mark_price: input.mark_price,
            mid_price: input.mid_price,
            oracle_price: input.oracle_price,
            funding_rate_hourly: input.funding_rate_hourly,
            day_volume_usdc: input.day_volume_usdc,
            open_interest_usdc: input.open_interest_usdc,
            prev_day_price: input.prev_day_price,
            is_core_eligible: input.is_core_eligible,
            is_event_eligible: input.is_event_eligible,
            is_priority_watched: input.is_priority_watched,
            created_at_ms: until_ms,
            updated_at_ms: until_ms,
        };

        let raw_candles = match http.fetch_candle_snapshot_for_network(
            &coin,
            tf,
            fetch_since_ms,
            until_ms.saturating_sub(1),
            &mainnet_cfg,
            false,
            backfill_opts,
        ) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(
                    coin = %coin,
                    timeframe = tf,
                    error = %e,
                    "Skipping Mainnet asset after candleSnapshot fetch error"
                );
                continue;
            }
        };

        let mut parsed_bars: Vec<OhlcvBar> = Vec::with_capacity(raw_candles.len());
        for item in &raw_candles {
            let t = parse_hl_i64_opt(item.get("t")).unwrap_or(0);
            let o = parse_hl_f64(item.get("o"));
            let h = parse_hl_f64(item.get("h"));
            let l = parse_hl_f64(item.get("l"));
            let c = parse_hl_f64(item.get("c"));
            let v = parse_hl_f64(item.get("v"));
            if t >= fetch_since_ms
                && t.saturating_add(bar_ms) <= until_ms
                && c.is_finite()
                && c > 0.0
            {
                let open = if o.is_finite() && o > 0.0 { o } else { c };
                let high = if h.is_finite() && h > 0.0 {
                    h.max(open).max(c)
                } else {
                    open.max(c)
                };
                let low = if l.is_finite() && l > 0.0 {
                    l.min(open).min(c)
                } else {
                    open.min(c)
                };
                parsed_bars.push(OhlcvBar {
                    id: 0,
                    asset_id,
                    timeframe: tf.to_string(),
                    timestamp_ms: t,
                    open,
                    high,
                    low,
                    close: c,
                    volume: if v.is_finite() { v.max(0.0) } else { 0.0 },
                    funding_rate: 0.0,
                    created_at_ms: t,
                    updated_at_ms: t,
                });
            }
        }
        parsed_bars.sort_by_key(|b| b.timestamp_ms);
        parsed_bars.dedup_by_key(|b| b.timestamp_ms);
        for (b_idx, bar) in parsed_bars.iter_mut().enumerate() {
            bar.id = (b_idx + 1) as i64;
        }
        if parsed_bars.is_empty() {
            tracing::warn!(
                coin = %coin,
                timeframe = tf,
                "Skipping Mainnet asset with zero completed candles in requested window"
            );
            continue;
        }

        let mut coin_funding: Vec<(i64, f64)> = Vec::new();
        match http.fetch_funding_history_for_network(
            &coin,
            fetch_since_ms,
            Some(until_ms),
            &mainnet_cfg,
            false,
            backfill_opts,
        ) {
            Ok(raw_funding) => {
                for ev in &raw_funding {
                    if let (Some(t), Some(fr)) = (
                        parse_hl_i64_opt(ev.get("time")),
                        parse_hl_f64_opt(ev.get("fundingRate")),
                    ) {
                        if t >= fetch_since_ms && t < until_ms && fr.is_finite() {
                            coin_funding.push((t, fr));
                        }
                    }
                }
                coin_funding.sort_by_key(|&(t, _)| t);
            }
            Err(e) => {
                tracing::warn!(
                    coin = %coin,
                    error = %e,
                    "Failed fetching fundingHistory for Mainnet asset; continuing with zero funding"
                );
            }
        }

        assets.push(asset);
        bars_by_asset.insert(asset_id, parsed_bars);
        if !coin_funding.is_empty() {
            funding_events.insert(asset_id, coin_funding);
        }
    }

    if bars_by_asset.is_empty() {
        return Err(AegisError::Execution(format!(
            "Failed to fetch any completed Mainnet candles for timeframe '{tf}'"
        )));
    }

    Ok(MainnetRawHistory {
        fetched_at_ms: now,
        until_ms,
        eval_start_ms,
        fetch_since_ms,
        timeframe: tf.to_string(),
        total_exchange_perps,
        total_core_eligible,
        total_event_eligible,
        assets,
        bars_by_asset,
        funding_events,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_test_support::mock_http::MockHttpServer;
    use serde_json::{json, Value};

    #[test]
    fn test_fetch_mainnet_raw_history_applies_mainnet_thresholds_and_excludes_forming_candle() {
        let bar_ms = 14_400_000i64;
        let now_ts = 1_750_000_000_000i64 + 1_800_000; // 30m into forming candle
        let until_ms = (now_ts / bar_ms) * bar_ms;
        let fetch_since_ms = until_ms - (7 * 86_400_000 + 24 * bar_ms);

        let srv = MockHttpServer::start_json(move |_path, body| {
            let typ = body.get("type").and_then(Value::as_str).unwrap_or("");
            match typ {
                "metaAndAssetCtxs" => (
                    200,
                    json!([
                        {
                            "universe": [
                                { "name": "BTC", "szDecimals": 5, "maxLeverage": 40 },
                                { "name": "TINY", "szDecimals": 2, "maxLeverage": 10 }
                            ]
                        },
                        [
                            {
                                "markPx": "60000.0",
                                "midPx": "60000.0",
                                "oraclePx": "60000.0",
                                "prevDayPx": "59500.0",
                                "funding": "0.0000125",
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
                    ]),
                ),
                "candleSnapshot" => {
                    let mut candles = Vec::new();
                    let total_completed = (until_ms - fetch_since_ms) / bar_ms;
                    for i in 0..total_completed {
                        let t = fetch_since_ms + i * bar_ms;
                        candles.push(json!({
                            "t": t,
                            "T": t + bar_ms - 1,
                            "s": "BTC",
                            "i": "4h",
                            "o": "60000.0",
                            "h": "60200.0",
                            "l": "59800.0",
                            "c": "60100.0",
                            "v": "500.0"
                        }));
                    }
                    // Include a still-forming candle at t == until_ms which MUST be filtered out
                    candles.push(json!({
                        "t": until_ms,
                        "T": until_ms + bar_ms - 1,
                        "s": "BTC",
                        "i": "4h",
                        "o": "60100.0",
                        "h": "69999.0",
                        "l": "59999.0",
                        "c": "69999.0",
                        "v": "10.0"
                    }));
                    (200, Value::Array(candles))
                }
                "fundingHistory" => (
                    200,
                    json!([
                        {
                            "coin": "BTC",
                            "fundingRate": "0.000025",
                            "time": fetch_since_ms + 3_600_000
                        },
                        {
                            "coin": "BTC",
                            "fundingRate": "0.000999",
                            "time": until_ms
                        }
                    ]),
                ),
                _ => (404, json!({})),
            }
        });

        let mut cfg = ConfigMap::from_defaults();
        // Even with TESTNET configured, mainnet history fetch enforces Mainnet $2M/$500k thresholds
        cfg.insert("execution_mode", "TESTNET");
        cfg.insert("hyperliquid_mainnet_url", srv.base_url());
        cfg.insert("hyperliquid_allowed_hosts", "127.0.0.1");

        let client = HyperliquidHttpClient::new(5);
        let opts = MainnetHistoryFetchOptions {
            days: 7,
            timeframe: "4h".to_string(),
            warmup_bars: 24,
            max_assets: 10,
        };
        let raw = fetch_mainnet_raw_history_at(&client, &cfg, &opts, now_ts)
            .expect("mainnet raw history succeeds");

        assert_eq!(raw.total_exchange_perps, 2);
        assert_eq!(raw.total_core_eligible, 1);
        assert_eq!(raw.total_event_eligible, 1);
        // TINY ($100k vol) passes Testnet ($50k) but MUST be excluded by Mainnet thresholds ($500k)
        assert_eq!(raw.assets.len(), 1);
        assert_eq!(raw.assets[0].coin, "BTC");
        assert_eq!(raw.until_ms, until_ms);

        let btc_bars = raw.bars_by_asset.get(&raw.assets[0].id).unwrap();
        assert_eq!(btc_bars.len(), 7 * 6 + 24);
        assert!(btc_bars.iter().all(|b| b.timestamp_ms < until_ms));
        assert!((btc_bars.last().unwrap().close - 60100.0).abs() < 1e-6);

        let btc_funding = raw.funding_events.get(&raw.assets[0].id).unwrap();
        assert_eq!(btc_funding.len(), 1);
        assert!((btc_funding[0].1 - 0.000025).abs() < 1e-9);

        // Verify warmup_bars > 240 (up to 500) is honored and upper-clamped at 500
        let bar_ms_1h = 3_600_000i64;
        let until_1h = (now_ts / bar_ms_1h) * bar_ms_1h;
        let eval_start_1h = until_1h - 5 * 86_400_000;
        let clamped_opts = MainnetHistoryFetchOptions {
            days: 5,
            timeframe: "1h".to_string(),
            warmup_bars: 600,
            max_assets: 10,
        };
        let raw_1h = fetch_mainnet_raw_history_at(&client, &cfg, &clamped_opts, now_ts)
            .expect("mainnet raw history with 600 warmup_bars clamps to 500");
        assert_eq!(raw_1h.eval_start_ms, eval_start_1h);
        assert_eq!(raw_1h.fetch_since_ms, eval_start_1h - 500 * bar_ms_1h);
    }

    #[test]
    fn test_fetch_mainnet_raw_history_truncates_native_then_appends_hip3_xyz() {
        use std::sync::{Arc, Mutex};
        type RecordedRequestLog = Arc<Mutex<Vec<(String, Option<String>, Option<String>)>>>;

        let bar_ms = 14_400_000i64;
        let now_ts = 1_750_000_000_000i64 + 1_800_000;
        let until_ms = (now_ts / bar_ms) * bar_ms;
        let fetch_since_ms = until_ms - (5 * 86_400_000 + 24 * bar_ms);

        let recorded_reqs: RecordedRequestLog = Arc::new(Mutex::new(Vec::new()));
        let recorded_reqs_srv = Arc::clone(&recorded_reqs);

        let srv = MockHttpServer::start_json(move |_path, body| {
            let typ = body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let dex = body.get("dex").and_then(Value::as_str).map(str::to_string);
            let coin = body
                .pointer("/req/coin")
                .or_else(|| body.get("coin"))
                .and_then(Value::as_str)
                .map(str::to_string);
            recorded_reqs_srv
                .lock()
                .unwrap()
                .push((typ.clone(), dex.clone(), coin.clone()));

            match (typ.as_str(), dex.as_deref()) {
                ("perpDexs", _) => (200, json!([null, { "name": "xyz" }, { "name": "flx" }])),
                ("metaAndAssetCtxs", None) => (
                    200,
                    json!([
                        {
                            "universe": [
                                { "name": "ETH", "szDecimals": 4, "maxLeverage": 25 },
                                { "name": "SOL", "szDecimals": 2, "maxLeverage": 20 },
                                { "name": "DOGE", "szDecimals": 0, "maxLeverage": 10 },
                                { "name": "BTC", "szDecimals": 5, "maxLeverage": 40 },
                                { "name": "DUST", "szDecimals": 2, "maxLeverage": 10 }
                            ]
                        },
                        [
                            {
                                "markPx": "3000.0", "midPx": "3000.0", "oraclePx": "3000.0",
                                "prevDayPx": "2950.0", "funding": "0.00001",
                                "dayNtlVlm": "90000000.0", "openInterest": "2000.0"
                            },
                            {
                                "markPx": "150.0", "midPx": "150.0", "oraclePx": "150.0",
                                "prevDayPx": "148.0", "funding": "0.00001",
                                "dayNtlVlm": "60000000.0", "openInterest": "30000.0"
                            },
                            {
                                "markPx": "0.2", "midPx": "0.2", "oraclePx": "0.2",
                                "prevDayPx": "0.19", "funding": "0.00001",
                                "dayNtlVlm": "30000000.0", "openInterest": "10000000.0"
                            },
                            {
                                "markPx": "60000.0", "midPx": "60000.0", "oraclePx": "60000.0",
                                "prevDayPx": "59500.0", "funding": "0.0000125",
                                "dayNtlVlm": "20000000.0", "openInterest": "200.0"
                            },
                            {
                                "markPx": "1.0", "midPx": "1.0", "oraclePx": "1.0",
                                "prevDayPx": "1.0", "funding": "0.00001",
                                "dayNtlVlm": "100000.0", "openInterest": "50000.0"
                            }
                        ]
                    ]),
                ),
                ("metaAndAssetCtxs", Some("xyz")) => (
                    200,
                    json!([
                        {
                            "universe": [
                                { "name": "xyz:NVDA", "szDecimals": 2, "maxLeverage": 10 },
                                { "name": "DELISTED", "szDecimals": 2, "maxLeverage": 10, "isDelisted": true },
                                { "name": "EUR", "szDecimals": 1, "maxLeverage": 20 },
                                { "name": "xyz:LOWVOL", "szDecimals": 2, "maxLeverage": 10 }
                            ]
                        },
                        [
                            {
                                "markPx": "135.5", "midPx": "135.5", "oraclePx": "135.5",
                                "prevDayPx": "134.0", "funding": "-0.00001",
                                "dayNtlVlm": "8000000.0", "openInterest": "150000.0"
                            },
                            {
                                "markPx": "10.0", "midPx": "10.0", "oraclePx": "10.0",
                                "prevDayPx": "10.0", "funding": "0.0",
                                "dayNtlVlm": "5000000.0", "openInterest": "50000.0"
                            },
                            {
                                "markPx": "1.08", "midPx": null, "oraclePx": "1.08",
                                "prevDayPx": "1.078", "funding": "-0.000005",
                                "dayNtlVlm": "700000.0", "openInterest": "15000000.0"
                            },
                            {
                                "markPx": "50.0", "midPx": "50.0", "oraclePx": "50.0",
                                "prevDayPx": "50.0", "funding": "0.0",
                                "dayNtlVlm": "200000.0", "openInterest": "1000.0"
                            }
                        ]
                    ]),
                ),
                ("allMids", Some("xyz")) => (200, json!({ "EUR": "1.082", "xyz:NVDA": "135.5" })),
                ("candleSnapshot", _) => {
                    let req_coin = coin.as_deref().unwrap_or("BTC");
                    let px = match req_coin {
                        "ETH" => "3000.0",
                        "BTC" => "60000.0",
                        "xyz:NVDA" => "135.5",
                        "xyz:EUR" => "1.08",
                        _ => "10.0",
                    };
                    let mut candles = Vec::new();
                    let total_completed = (until_ms - fetch_since_ms) / bar_ms;
                    for i in 0..total_completed {
                        let t = fetch_since_ms + i * bar_ms;
                        candles.push(json!({
                            "t": t,
                            "T": t + bar_ms - 1,
                            "s": req_coin,
                            "i": "4h",
                            "o": px,
                            "h": px,
                            "l": px,
                            "c": px,
                            "v": "500.0"
                        }));
                    }
                    (200, Value::Array(candles))
                }
                ("fundingHistory", _) => {
                    let req_coin = coin.as_deref().unwrap_or("BTC");
                    (
                        200,
                        json!([
                            {
                                "coin": req_coin,
                                "fundingRate": "-0.00001",
                                "time": fetch_since_ms + 3_600_000
                            }
                        ]),
                    )
                }
                _ => (404, json!({})),
            }
        });

        let client = HyperliquidHttpClient::new(5);
        let opts = MainnetHistoryFetchOptions {
            days: 5,
            timeframe: "4h".to_string(),
            warmup_bars: 24,
            max_assets: 2,
        };

        // 1. Pure-crypto (enable_hip3_xyz_tradfi = false): truncates native to 2 (ETH + BTC preserved), zero perpDexs calls
        let mut cfg_crypto = ConfigMap::from_defaults();
        cfg_crypto.insert("execution_mode", "PAPER");
        cfg_crypto.insert("paper_market_data_source", "testnet");
        cfg_crypto.insert("hyperliquid_mainnet_url", srv.base_url());
        cfg_crypto.insert("hyperliquid_allowed_hosts", "127.0.0.1");
        cfg_crypto.insert("enable_hip3_xyz_tradfi", "false");

        let raw_crypto = fetch_mainnet_raw_history_at(&client, &cfg_crypto, &opts, now_ts)
            .expect("pure-crypto fetch succeeds");
        assert_eq!(raw_crypto.total_exchange_perps, 5);
        assert_eq!(raw_crypto.total_core_eligible, 4);
        assert_eq!(raw_crypto.total_event_eligible, 4);
        let crypto_coins: Vec<&str> = raw_crypto.assets.iter().map(|a| a.coin.as_str()).collect();
        assert_eq!(crypto_coins, vec!["ETH", "BTC"]);
        assert!(
            recorded_reqs
                .lock()
                .unwrap()
                .iter()
                .all(|(t, _, _)| t != "perpDexs"),
            "pure-crypto mode must never call perpDexs"
        );

        // 2. HIP-3 enabled: truncates native to max_assets=2 (ETH + BTC) then appends ALL eligible xyz assets (2) -> 4 total!
        recorded_reqs.lock().unwrap().clear();
        let mut cfg_xyz = cfg_crypto.clone();
        cfg_xyz.insert("enable_hip3_xyz_tradfi", "true");

        let raw_combined = fetch_mainnet_raw_history_at(&client, &cfg_xyz, &opts, now_ts)
            .expect("combined native + xyz fetch succeeds");
        assert_eq!(raw_combined.total_exchange_perps, 8);
        assert_eq!(raw_combined.total_core_eligible, 6);
        assert_eq!(raw_combined.total_event_eligible, 6);

        let combined_coins: Vec<&str> = raw_combined
            .assets
            .iter()
            .map(|a| a.coin.as_str())
            .collect();
        assert_eq!(
            combined_coins,
            vec!["ETH", "BTC", "xyz:NVDA", "xyz:EUR"],
            "must preserve truncated native=2 and append all eligible xyz=2 for total 4"
        );

        let nvda = raw_combined
            .assets
            .iter()
            .find(|a| a.coin == "xyz:NVDA")
            .unwrap();
        assert_eq!(nvda.symbol, "xyz:NVDA-USDC");
        assert_eq!(nvda.asset_index, 110_000);

        let eur = raw_combined
            .assets
            .iter()
            .find(|a| a.coin == "xyz:EUR")
            .unwrap();
        assert_eq!(eur.symbol, "xyz:EUR-USDC");
        // Index 2 in universe (after 1 delisted slot at idx 1) -> 110_002, with allMids fallback
        assert_eq!(eur.asset_index, 110_002);
        assert!((eur.mid_price - 1.082).abs() < 1e-9);

        for asset in &raw_combined.assets {
            assert_eq!(
                raw_combined.bars_by_asset.get(&asset.id).map(Vec::len),
                Some(5 * 6 + 24),
                "missing completed bars for {}",
                asset.coin
            );
            assert_eq!(
                raw_combined.funding_events.get(&asset.id).map(Vec::len),
                Some(1),
                "missing funding history for {}",
                asset.coin
            );
        }

        let reqs = recorded_reqs.lock().unwrap();
        assert!(reqs
            .iter()
            .any(|(t, _, c)| t == "candleSnapshot" && c.as_deref() == Some("xyz:NVDA")));
        assert!(reqs
            .iter()
            .any(|(t, _, c)| t == "fundingHistory" && c.as_deref() == Some("xyz:NVDA")));
        assert!(reqs
            .iter()
            .any(|(t, _, c)| t == "candleSnapshot" && c.as_deref() == Some("xyz:EUR")));
        assert!(reqs
            .iter()
            .any(|(t, _, c)| t == "fundingHistory" && c.as_deref() == Some("xyz:EUR")));
    }
}
