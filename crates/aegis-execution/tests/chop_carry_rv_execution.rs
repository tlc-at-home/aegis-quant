//! Integration tests for Sleeve 3 `CHOP_CARRY_RV_PAIR` execution (`crates/aegis-execution/tests/chop_carry_rv_execution.rs`).
//!
//! Covers:
//! (a) `finalize_fill_to_open` preserving exact `2.0%` TP / `2.6%` SL on `CHOP_CARRY_RV_PAIR`
//!     even when large 4h ATR bars exist,
//! (b) Leg 2 bypassing `min_entry_interval_sec` + N6 funding deferral and using `ChaseToIoc`
//!     while Leg 1 keeps `MakerOnly` when `maker_first_low_urgency_entries = true`,
//! (c) `PriorityMonitor` carry-aware stagnation exemption (`is_earning_chop_carry` -> exempt
//!     from `chop_max_hold_hours` stagnation stop; non-carry chop legs honor `chop_max_hold_hours`
//!     instead of global `stagnation_time_stop_hours`), and
//! (d) `process_signal_exits_unlocked` disabling `bypass_for_loser` on contrarian chop legs.

use aegis_core::{now_ms, ExchangeAsset, OrderSide, RiskTier};
use aegis_db::{AssetUpsertInput, BarUpsertInput, DatabaseManager, ExchangeOpenPositionSyncInput};
use aegis_execution::{ChaseStepOutcome, ExecutionEngine};
use aegis_signals::{
    MarketBreadthSnapshot, SignalCycleOutput, SleeveSignalInput, ACTION_CLOSE, ACTION_OPEN_LONG,
    ACTION_OPEN_SHORT, TRIGGER_CHOP_CARRY_RV_PAIR,
};
use aegis_test_support::mock_http::{MockHttpResponse, MockHttpServer};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

const TEST_WALLET: &str = "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23";
const TEST_PK: &str = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";

fn fresh_chop_db() -> DatabaseManager {
    let db = DatabaseManager::new_isolated_test(None).expect("isolated test db");
    db.init_schema().expect("init schema");
    db.set_config_value("risk_capital_cap_usdc", "0.0", None)
        .unwrap();
    db.set_config_value("initial_paper_equity_usdc", "10000.0", None)
        .unwrap();
    db
}

fn configure_live_loopback(db: &DatabaseManager, base_url: &str) {
    db.set_config_value("execution_mode", "TESTNET", None)
        .unwrap();
    db.set_config_value("hyperliquid_testnet_url", base_url, None)
        .unwrap();
    db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
        .unwrap();
    db.set_config_value("wallet_address", TEST_WALLET, None)
        .unwrap();
    db.set_config_value("private_key", TEST_PK, None).unwrap();
    db.set_config_value("live_exchange_equity_usdc", "10000.0", None)
        .unwrap();
    db.set_config_value(
        "live_exchange_equity_synced_at_ms",
        &now_ms().to_string(),
        None,
    )
    .unwrap();
    db.set_config_value("maker_fee_bps", "1.5", None).unwrap();
    db.set_config_value("taker_fee_bps", "4.5", None).unwrap();
}

#[allow(clippy::too_many_arguments)]
fn upsert_perp(
    db: &DatabaseManager,
    coin: &str,
    asset_index: u32,
    sz_decimals: u32,
    tick_size: f64,
    lot_step_size: f64,
    px: f64,
    funding_rate_hourly: f64,
) -> ExchangeAsset {
    let id = db
        .upsert_exchange_asset(&AssetUpsertInput {
            raw_symbol_or_coin: coin.to_string(),
            asset_index,
            sz_decimals,
            tick_size,
            lot_step_size,
            max_leverage: 20.0,
            mark_price: px,
            mid_price: px,
            oracle_price: px,
            funding_rate_hourly,
            day_volume_usdc: 25_000_000.0,
            open_interest_usdc: 20_000_000.0,
            prev_day_price: px,
            is_core_eligible: true,
            is_event_eligible: true,
            is_priority_watched: true,
        })
        .unwrap();
    db.get_asset_by_id(id).unwrap().unwrap()
}

fn seed_wide_4h_bars(db: &DatabaseManager, asset: &ExchangeAsset, now: i64) {
    // 5% range bars (~5% ATR -> default 2.2x SL = 11%, 2.8x TP = 14%) to prove chop uses 2.6%/2.0%.
    let bars: Vec<BarUpsertInput> = (0..20)
        .map(|i| BarUpsertInput {
            asset_id: asset.id,
            timeframe: "4h".to_string(),
            timestamp_ms: now - (20 - i) * 14_400_000,
            open: asset.mark_price,
            high: asset.mark_price * 1.025,
            low: asset.mark_price * 0.975,
            close: asset.mark_price,
            volume: 10_000.0,
            funding_rate: asset.funding_rate_hourly,
        })
        .collect();
    db.upsert_ohlcv_bars(&bars).unwrap();
}

fn make_chop_sig(
    asset: &ExchangeAsset,
    target_w: f64,
    current_w: f64,
    action: &str,
) -> SleeveSignalInput {
    SleeveSignalInput {
        asset_id: asset.id,
        symbol: asset.symbol.clone(),
        coin: asset.coin.clone(),
        mark_price: asset.mark_price,
        day_volume_usdc: asset.day_volume_usdc,
        funding_rate_hourly: asset.funding_rate_hourly,
        annualized_vol: 0.40,
        market_beta: 1.0,
        s1_mom_score: 0.0,
        s1_carry_score: 0.0,
        s2_trend_alignment: 0,
        s2_vol_surge_ratio: 1.0,
        s3_funding_zscore: 0.0,
        s3_flush_atr_mult: 0.0,
        w_s1_carry_mom: 0.0,
        w_s2_trend_breakout: 0.0,
        w_s3_event_reversion: target_w / 2.0,
        raw_combined_weight: target_w / 2.0,
        target_weight: target_w,
        current_weight: current_w,
        delta_weight: target_w - current_w,
        event_trigger: Some(TRIGGER_CHOP_CARRY_RV_PAIR.to_string()),
        rebalance_action: action.to_string(),
    }
}

fn make_s1_sig(
    asset: &ExchangeAsset,
    target_w: f64,
    current_w: f64,
    action: &str,
) -> SleeveSignalInput {
    SleeveSignalInput {
        asset_id: asset.id,
        symbol: asset.symbol.clone(),
        coin: asset.coin.clone(),
        mark_price: asset.mark_price,
        day_volume_usdc: asset.day_volume_usdc,
        funding_rate_hourly: asset.funding_rate_hourly,
        annualized_vol: 0.45,
        market_beta: 1.0,
        s1_mom_score: 1.4,
        s1_carry_score: 0.5,
        s2_trend_alignment: 1,
        s2_vol_surge_ratio: 1.5,
        s3_funding_zscore: 0.0,
        s3_flush_atr_mult: 0.0,
        w_s1_carry_mom: target_w,
        w_s2_trend_breakout: 0.0,
        w_s3_event_reversion: 0.0,
        raw_combined_weight: target_w,
        target_weight: target_w,
        current_weight: current_w,
        delta_weight: target_w - current_w,
        event_trigger: None,
        rebalance_action: action.to_string(),
    }
}

fn make_sig_out(signals: Vec<SleeveSignalInput>) -> SignalCycleOutput {
    SignalCycleOutput {
        risk_tier: RiskTier::Aggressive,
        leverage_multiplier: 2.0,
        breadth: MarketBreadthSnapshot {
            eligible_coin_count: signals.len().max(1) as i32,
            market_breadth_bull: 0.50,
            market_beta_exposure: 0.0,
            market_regime_label: "ROTATIONAL_CHOP".to_string(),
        },
        s1_gross_weight: 0.0,
        s2_gross_weight: 0.0,
        s3_gross_weight: 0.40,
        s4_gross_weight: 0.0,
        s5_gross_weight: 0.0,
        total_gross_weight: 0.40,
        total_net_weight: 0.0,
        signals,
        carry_partner_by_asset: std::collections::HashMap::new(),
    }
}

#[test]
fn test_chop_pair_leg2_bypasses_entry_interval_n6_uses_chase_to_ioc_and_preserves_tp_sl() {
    let db = fresh_chop_db();
    let ioc_coins: Arc<Mutex<Vec<(i64, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let ch_positions: Arc<Mutex<HashMap<String, (f64, f64)>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let ioc_srv = Arc::clone(&ioc_coins);
    let ch_srv = Arc::clone(&ch_positions);

    let srv = MockHttpServer::start(move |req| {
        if req.path == "/exchange" {
            let act_type = req
                .json_body
                .pointer("/action/type")
                .and_then(Value::as_str)
                .unwrap_or("");
            if act_type == "cancel" {
                return MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": { "type": "cancel", "data": { "statuses": ["success"] } }
                }));
            }
            let orders = req
                .json_body
                .pointer("/action/orders")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let mut statuses = Vec::new();
            for (idx, ord) in orders.iter().enumerate() {
                let asset_idx = ord.get("a").and_then(Value::as_i64).unwrap_or(-1);
                let is_ioc = ord.pointer("/t/limit/tif").and_then(Value::as_str) == Some("Ioc");
                let is_trigger = ord.get("t").and_then(|t| t.get("trigger")).is_some();
                if is_ioc {
                    let sz = ord.get("s").and_then(Value::as_str).unwrap_or("1");
                    let px = ord.get("p").and_then(Value::as_str).unwrap_or("2000.0");
                    ioc_srv.lock().push((asset_idx, px.to_string()));
                    statuses.push(json!({
                        "filled": { "totalSz": sz, "avgPx": px, "oid": 88200 + idx }
                    }));
                } else if is_trigger {
                    statuses.push(json!({ "resting": { "oid": 88300 + idx } }));
                } else {
                    statuses.push(json!({ "resting": { "oid": 88100 + idx } }));
                }
            }
            return MockHttpResponse::ok_json(&json!({
                "status": "ok",
                "response": { "type": "order", "data": { "statuses": statuses } }
            }));
        }

        let info_type = req
            .json_body
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("");
        match info_type {
            "activeAssetData" => MockHttpResponse::ok_json(&json!({
                "leverage": { "type": "cross", "value": 10 }
            })),
            "l2Book" => {
                let coin = req
                    .json_body
                    .get("coin")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let (bid, ask) = match coin {
                    "SOL" => ("99.98", "100.02"),
                    "ETH" => ("1999.80", "2000.20"),
                    "DOGE" => ("0.1998", "0.2002"),
                    _ => ("49998.0", "50002.0"),
                };
                MockHttpResponse::ok_json(&json!({
                    "levels": [
                        [{ "px": bid, "sz": "1000.0" }],
                        [{ "px": ask, "sz": "1000.0" }]
                    ]
                }))
            }
            "clearinghouseState" => {
                let positions: Vec<Value> = ch_srv
                    .lock()
                    .iter()
                    .map(|(coin, (szi, px))| {
                        json!({
                            "position": {
                                "coin": coin,
                                "szi": format!("{szi}"),
                                "entryPx": format!("{px}"),
                                "positionValue": format!("{:.4}", szi.abs() * px)
                            }
                        })
                    })
                    .collect();
                MockHttpResponse::ok_json(&json!({
                    "marginSummary": { "accountValue": "10000.0" },
                    "assetPositions": positions
                }))
            }
            _ => MockHttpResponse::ok_json(&json!([])),
        }
    });

    configure_live_loopback(&db, &srv.base_url());
    db.set_config_value("maker_first_low_urgency_entries", "true", None)
        .unwrap();
    db.set_config_value("min_entry_interval_sec", "7200", None)
        .unwrap();
    db.set_config_value("funding_entry_timing_enabled", "true", None)
        .unwrap();
    db.set_config_value("funding_entry_defer_min_rate_hourly", "0.0001", None)
        .unwrap();
    db.set_config_value("funding_entry_defer_window_sec", "900", None)
        .unwrap();
    db.set_config_value("max_alo_chase_ticks", "2", None)
        .unwrap();
    db.set_config_value("maker_only_rest_ttl_ms", "90000", None)
        .unwrap();

    let now = now_ms();
    // Timestamp at :55 of the current UTC hour -> 300s before :00 funding settlement (inside 900s N6 window)
    let t_55 = (now - now.rem_euclid(3_600_000)) + 3_300_000;

    // SOL (Long) earns carry (-0.0003); ETH (Short) pays adverse funding (-0.0003 -> Short*rate = +0.0003 >= 0.0001)
    let sol = upsert_perp(&db, "SOL", 3, 2, 0.01, 0.01, 100.0, -0.0003);
    let eth = upsert_perp(&db, "ETH", 4, 3, 0.1, 0.001, 2_000.0, -0.0003);
    let btc = upsert_perp(&db, "BTC", 1, 4, 0.1, 0.0001, 50_000.0, 0.0);
    let doge = upsert_perp(&db, "DOGE", 12, 0, 0.0001, 1.0, 0.20, -0.0003);
    seed_wide_4h_bars(&db, &sol, now);
    seed_wide_4h_bars(&db, &eth, now);

    let engine = ExecutionEngine::new(db.clone());

    // 1. Cycle 1: Leg 1 (SOL Long) places WORKING order with MakerOnly urgency
    let sig_sol = make_chop_sig(&sol, 0.20, 0.0, ACTION_OPEN_LONG);
    let rep1 = engine
        .execute_signal_rebalance_at(&make_sig_out(vec![sig_sol]), 10_000.0, Some(t_55))
        .unwrap();
    assert_eq!(rep1.working_orders_placed, 1);
    let leg1_pid = rep1.placed_position_ids[0];

    // Record max_alo_chase_ticks (=2) on Leg 1 -> MakerOnly MUST stay resting and NOT send IOC!
    for idx in 1..=2 {
        db.record_working_order_chase(
            leg1_pid,
            99.99,
            "CHASING_ALO",
            Some("88100"),
            &format!("chase {idx}"),
        )
        .unwrap();
    }
    let ord1 = db
        .get_assets_ordered()
        .unwrap()
        .into_iter()
        .find(|o| o.position_id == leg1_pid)
        .unwrap();
    let leg1_step = engine.chaser.advance_working_order(&ord1).unwrap();
    assert!(
        matches!(leg1_step, ChaseStepOutcome::Resting { .. }),
        "Leg 1 (MakerOnly) must stay resting instead of escalating to IOC, got {leg1_step:?}"
    );
    assert!(
        ioc_coins.lock().is_empty(),
        "Leg 1 must not trigger any IOC order"
    );

    // 2. Cycle 2 (5s later, well inside min_entry_interval_sec=7200 and inside N6 :55 window):
    //    Signal output includes BOTH non-chop BTC Long (higher weight 0.30) AND chop Leg 2 ETH Short (-0.20).
    //    BTC must be skipped by min_entry_interval_sec, while ETH Short bypasses min_entry_interval_sec & N6!
    let sig_btc = make_s1_sig(&btc, 0.30, 0.0, ACTION_OPEN_LONG);
    let sig_eth = make_chop_sig(&eth, -0.20, 0.0, ACTION_OPEN_SHORT);
    let rep2 = engine
        .execute_signal_rebalance_at(
            &make_sig_out(vec![sig_btc, sig_eth]),
            10_000.0,
            Some(t_55 + 5_000),
        )
        .unwrap();
    assert_eq!(rep2.working_orders_placed, 1);
    let leg2_pid = rep2.placed_position_ids[0];
    let leg2_pos = db.get_position_by_id(leg2_pid).unwrap().unwrap();
    assert_eq!(
        leg2_pos.asset_id, eth.id,
        "Leg 2 hedge must execute while non-hedge BTC is blocked by min_entry_interval_sec"
    );

    // Record max_alo_chase_ticks (=2) on Leg 2 -> ChaseToIoc MUST escalate to IOC and fill OPEN
    // with exact 2.0% TP / 2.6% SL despite 5% 4h ATR bars!
    for idx in 1..=2 {
        db.record_working_order_chase(
            leg2_pid,
            2000.1,
            "CHASING_ALO",
            Some("88100"),
            &format!("chase {idx}"),
        )
        .unwrap();
    }
    let ord2 = db
        .get_assets_ordered()
        .unwrap()
        .into_iter()
        .find(|o| o.position_id == leg2_pid)
        .unwrap();
    let leg2_step = engine.chaser.advance_working_order(&ord2).unwrap();
    assert!(
        matches!(leg2_step, ChaseStepOutcome::FilledOpen { .. }),
        "Leg 2 (ChaseToIoc) must escalate to IOC and fill OPEN, got {leg2_step:?}"
    );
    assert!(
        ioc_coins.lock().iter().any(|(aidx, _)| *aidx == 4),
        "Leg 2 must submit IOC order for ETH (asset_index=4)"
    );

    let leg2_open = db.get_position_by_id(leg2_pid).unwrap().unwrap();
    assert_eq!(leg2_open.status, "OPEN");
    let expected_sl = leg2_open.entry_price * 1.026;
    let expected_tp = leg2_open.entry_price * 0.980;
    assert!(
        (leg2_open.protective_stop_px - expected_sl).abs() < 0.25,
        "Expected 2.6% SL (~{expected_sl}), got {}",
        leg2_open.protective_stop_px
    );
    assert!(
        (leg2_open.take_profit_px - expected_tp).abs() < 0.25,
        "Expected 2.0% TP (~{expected_tp}), got {}",
        leg2_open.take_profit_px
    );

    // 3. Cycle 3: Once Leg 1 (+$2,000 working) & Leg 2 (-$2,000 open) are balanced (net chop ~ 0),
    //    a fresh Pair 2 Leg 1 (DOGE Long) inside min_entry_interval_sec MUST be blocked!
    let sig_doge = make_chop_sig(&doge, 0.20, 0.0, ACTION_OPEN_LONG);
    let rep3 = engine
        .execute_signal_rebalance_at(&make_sig_out(vec![sig_doge]), 10_000.0, Some(t_55 + 10_000))
        .unwrap();
    assert_eq!(
        rep3.working_orders_placed, 0,
        "Balanced chop pair must not bypass min_entry_interval_sec for Pair 2 Leg 1"
    );
}

#[test]
fn test_priority_monitor_chop_carry_aware_stagnation_exemption() {
    let db = fresh_chop_db();
    // Global stagnation = 5h, chop max hold = 18h, carry hold min rate = 2.5 bps/hr
    db.set_config_value("stagnation_time_stop_hours", "5.0", None)
        .unwrap();
    db.set_config_value("chop_max_hold_hours", "18.0", None)
        .unwrap();
    db.set_config_value("chop_max_adverse_funding_hourly", "0.00025", None)
        .unwrap();
    db.set_config_value("passive_close_rest_sec", "0", None)
        .unwrap();

    // 1. SOL Long: funding = -0.0004 (earns +4 bps/hr >= 2.5 bps/hr) -> EXEMPT even at 20h!
    // 2. ETH Long: funding = 0.0 (not earning carry), held 10h (> 5h global, < 18h chop_max_hold) -> STAYS OPEN!
    // 3. AVAX Short: funding = +0.0001 (earns only 1 bp/hr < 2.5 bps/hr), held 20h (>= 18h) -> EXITS!
    let sol = upsert_perp(&db, "SOL", 3, 2, 0.01, 0.01, 100.0, -0.0004);
    let eth = upsert_perp(&db, "ETH", 4, 3, 0.1, 0.001, 2_000.0, 0.0);
    let avax = upsert_perp(&db, "AVAX", 12, 2, 0.01, 0.01, 20.0, 0.0001);

    let engine = ExecutionEngine::new(db.clone());
    let now = now_ms();

    let place_and_open_chop = |asset: &ExchangeAsset, side: OrderSide, qty: f64| {
        let pid = engine
            .chaser
            .place_working_order(&aegis_execution::NewWorkingOrderRequest {
                asset: asset.clone(),
                side,
                requested_quantity: qty,
                reserved_margin_usdc: asset.mark_price * qty * 0.5,
                portfolio_weight: 0.20 * side.sign(),
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.20 * side.sign(),
                protective_stop_px: asset.mark_price * (1.0 - side.sign() * 0.026),
                reason: TRIGGER_CHOP_CARRY_RV_PAIR.to_string(),
                bypass_entry_interval: true,
                entry_urgency: aegis_execution::EntryUrgency::MakerOnly,
                is_scale_in: false,
            })
            .unwrap();
        let ord = db
            .get_assets_ordered()
            .unwrap()
            .into_iter()
            .find(|o| o.position_id == pid)
            .unwrap();
        let out = engine.chaser.advance_working_order(&ord).unwrap();
        assert!(matches!(out, ChaseStepOutcome::FilledOpen { .. }));
        pid
    };

    let sol_pid = place_and_open_chop(&sol, OrderSide::Long, 20.0);
    let eth_pid = place_and_open_chop(&eth, OrderSide::Long, 1.0);
    let avax_pid = place_and_open_chop(&avax, OrderSide::Short, 100.0);

    // Backdate opened_at_ms directly via sync_open_position_from_exchange_v2 or DB? Wait: check if
    // sync_open_position_from_exchange_v2 preserves order_audit! Let's check: sync updates opened_at_ms on existing position.
    for (pid, asset, side, qty, age_h) in [
        (sol_pid, &sol, OrderSide::Long, 20.0, 20_i64),
        (eth_pid, &eth, OrderSide::Long, 1.0, 10_i64),
        (avax_pid, &avax, OrderSide::Short, 100.0, 20_i64),
    ] {
        let pos = db.get_position_by_id(pid).unwrap().unwrap();
        db.sync_open_position_from_exchange_v2(&ExchangeOpenPositionSyncInput {
            asset_id: asset.id,
            coin: &asset.coin,
            side,
            entry_price: pos.entry_price,
            mark_price: asset.mark_price,
            quantity: qty,
            committed_notional_usdc: pos.committed_notional_usdc,
            unrealized_pnl_usdc: 0.0,
            portfolio_weight: pos.portfolio_weight,
            protective_stop_px: pos.protective_stop_px,
            take_profit_px: pos.take_profit_px,
            funding_accrued_usdc: 0.0,
            opened_at_ms: Some(now - age_h * 3_600_000),
        })
        .unwrap();
    }

    // Tick 1: Only AVAX (non-carry-earning, 20h >= 18h) exits with STAGNATION_TIME_STOP_SHORT!
    let rep1 = engine.priority_monitor.run_1s_priority_tick().unwrap();
    assert_eq!(rep1.stops_triggered_closed, 1);
    assert_eq!(
        db.get_position_by_id(sol_pid).unwrap().unwrap().status,
        "OPEN"
    );
    assert_eq!(
        db.get_position_by_id(eth_pid).unwrap().unwrap().status,
        "OPEN"
    );
    let avax_closed = db.get_position_by_id(avax_pid).unwrap().unwrap();
    assert_eq!(avax_closed.status, "CLOSED");
    assert_eq!(
        avax_closed.exit_reason.as_deref(),
        Some("STAGNATION_TIME_STOP_SHORT")
    );

    // Tick 2: Flip SOL funding to +0.0001 (adverse/no longer earning carry) -> SOL (held 20h >= 18h) now triggers STAGNATION_TIME_STOP_LONG!
    upsert_perp(&db, "SOL", 3, 2, 0.01, 0.01, 100.0, 0.0001);
    let rep2 = engine.priority_monitor.run_1s_priority_tick().unwrap();
    assert_eq!(rep2.stops_triggered_closed, 1);
    let sol_closed = db.get_position_by_id(sol_pid).unwrap().unwrap();
    assert_eq!(sol_closed.status, "CLOSED");
    assert_eq!(
        sol_closed.exit_reason.as_deref(),
        Some("STAGNATION_TIME_STOP_LONG")
    );
    assert_eq!(
        db.get_position_by_id(eth_pid).unwrap().unwrap().status,
        "OPEN"
    );
}

#[test]
fn test_chop_process_signal_exits_disables_early_loser_bypass() {
    let db = fresh_chop_db();
    db.set_config_value("min_position_hold_sec", "3600", None)
        .unwrap();
    db.set_config_value("early_loser_invalidation_enabled", "true", None)
        .unwrap();
    db.set_config_value("early_loser_min_hold_sec", "120", None)
        .unwrap();
    db.set_config_value("early_loser_max_loss_pct", "0.009", None)
        .unwrap();
    db.set_config_value("passive_close_rest_sec", "0", None)
        .unwrap();

    let sol = upsert_perp(&db, "SOL", 3, 2, 0.01, 0.01, 100.0, -0.0003);
    let btc = upsert_perp(&db, "BTC", 1, 4, 0.01, 0.0001, 100.0, 0.0);
    let engine = ExecutionEngine::new(db.clone());
    let now = now_ms();

    let open_pos = |asset: &ExchangeAsset, reason: &str| {
        let pid = engine
            .chaser
            .place_working_order(&aegis_execution::NewWorkingOrderRequest {
                asset: asset.clone(),
                side: OrderSide::Long,
                requested_quantity: 10.0,
                reserved_margin_usdc: 500.0,
                portfolio_weight: 0.10,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.10,
                protective_stop_px: 97.4,
                reason: reason.to_string(),
                bypass_entry_interval: true,
                entry_urgency: aegis_execution::EntryUrgency::MakerOnly,
                is_scale_in: false,
            })
            .unwrap();
        let ord = db
            .get_assets_ordered()
            .unwrap()
            .into_iter()
            .find(|o| o.position_id == pid)
            .unwrap();
        assert!(matches!(
            engine.chaser.advance_working_order(&ord).unwrap(),
            ChaseStepOutcome::FilledOpen { .. }
        ));
        pid
    };

    let chop_pid = open_pos(&sol, TRIGGER_CHOP_CARRY_RV_PAIR);
    let s1_pid = open_pos(&btc, "OPEN_LONG");

    // Mark both down -1.5% (below early loser threshold -0.9%) and held 300s (>= 120s, < 3600s min_hold)
    let sol_down = upsert_perp(&db, "SOL", 3, 2, 0.01, 0.01, 98.5, -0.0003);
    let btc_down = upsert_perp(&db, "BTC", 1, 4, 0.1, 0.0001, 98.5, 0.0);
    for (pid, asset) in [(chop_pid, &sol_down), (s1_pid, &btc_down)] {
        let pos = db.get_position_by_id(pid).unwrap().unwrap();
        db.sync_open_position_from_exchange_v2(&ExchangeOpenPositionSyncInput {
            asset_id: asset.id,
            coin: &asset.coin,
            side: OrderSide::Long,
            entry_price: pos.entry_price,
            mark_price: 98.5,
            quantity: 10.0,
            committed_notional_usdc: pos.committed_notional_usdc,
            unrealized_pnl_usdc: -15.0,
            portfolio_weight: 0.10,
            protective_stop_px: pos.protective_stop_px,
            take_profit_px: pos.take_profit_px,
            funding_accrued_usdc: 0.0,
            opened_at_ms: Some(now - 300_000),
        })
        .unwrap();
    }

    let sig_sol_close = make_chop_sig(&sol_down, 0.0, 0.10, ACTION_CLOSE);
    let sig_btc_close = make_s1_sig(&btc_down, 0.0, 0.10, ACTION_CLOSE);
    let rep = engine
        .execute_signal_rebalance_at(
            &make_sig_out(vec![sig_sol_close, sig_btc_close]),
            10_000.0,
            Some(now),
        )
        .unwrap();

    assert_eq!(rep.positions_closed, 1);
    assert_eq!(rep.closed_position_ids, vec![s1_pid]);
    assert_eq!(
        db.get_position_by_id(chop_pid).unwrap().unwrap().status,
        "OPEN",
        "Contrarian chop pair leg must suppress early-loser bypass under min_position_hold_sec"
    );
    assert_eq!(
        db.get_position_by_id(s1_pid).unwrap().unwrap().status,
        "CLOSED"
    );
}
