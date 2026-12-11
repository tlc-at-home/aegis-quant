//! Dynamic Cutover & Live 1:1 Hyperliquid Exchange Reconciliation (`aegis-execution::reconcile`,
//! `R14-H2`, `R14-M7`, `R14-M29`, `P0-Risk`, `P1-Acct`, Sec. 11).
//!
//! Executes strictly via a 4-phase lock discipline (`acquire_execution_lock` -> unlocked HTTP ->
//! re-validated DB commit -> unlocked batched TP/SL sync), while offloading `portfolio`,
//! `vaultDetails`, incremental watermarked `userFunding`, `userFees`, and `extraAgents` to
//! [`AuxiliarySyncWorker`].

pub mod auxiliary;
pub mod equity;
pub mod ledger;
pub mod orders;
pub mod positions;

pub use auxiliary::{
    parse_hl_portfolio_pnl, parse_vault_position_info, parse_vault_position_info_with_raw_equity,
    AuxiliarySyncReport, AuxiliarySyncWorker, AUX_SYNC_INTERVAL_MS, EXTRA_AGENT_EXPIRY_WARN_MS,
    MAX_VAULTS_TO_FETCH, USER_FEES_SYNC_INTERVAL_MS,
};
pub use equity::{
    extract_isolated_open_positions, parse_spot_usdc_balance, parse_spot_usdc_details,
    ABSTRACTION_SYNC_MIN_INTERVAL_MS, DEFAULT_MODE_ABSTRACTION_SYNC_MIN_INTERVAL_MS,
    EQUITY_CLIFF_DROP_PCT, EQUITY_CLIFF_MIN_BASELINE_USDC, UNIFIED_SPOT_SYNC_MIN_INTERVAL_MS,
    VAULT_SYNC_MIN_INTERVAL_MS,
};
pub use orders::{find_orphan_orders_to_cancel, find_orphan_orders_to_cancel_with_metadata};

use crate::http_client::{
    is_testnet_configured, CrossMarginCheckOutcome, HyperliquidHttpClient, OpenOrdersSnapshot,
    RequestOptions,
};
use crate::lock_guard::acquire_execution_lock;
use crate::ws_client::WsStateCache;
use aegis_core::{
    extract_hl_oid, mask_identifier, now_ms, CachedHlPortfolioPnl, ConfigMap, ExchangeAsset,
    ExecutionMode, HeldAssetView, Result, VaultInfoPayload,
};
use aegis_db::{BarUpsertInput, DatabaseManager};
use aegis_risk::RiskLimitsConfig;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use equity::{
    commit_equity_snapshot_locked, evaluate_equity_snapshot_unlocked, extract_open_coins_and_szi,
    fetch_account_mode_unlocked, fetch_spot_usdc_details_unlocked,
    refresh_equity_snapshot_unlocked,
};
use ledger::{
    compute_fifo_closed_orders_and_funding, fetch_windowed_fills_with_ws_unlocked,
    group_db_funding_records, FifoFundingReplayOutput, ReconcileLedgerCache,
    LEDGER_REPLAY_MIN_INTERVAL_MS,
};
use orders::{build_orphan_cancel_plan, index_open_orders};
use positions::{
    collect_meta_coins_needed, commit_positions_and_ledger_locked, fetch_meta_catalog_unlocked,
    prepare_exchange_positions_unlocked, sync_tpsl_unlocked,
};

const RECONCILE_WARN_DEDUP_WINDOW_MS: i64 = 60_000;
const RECONCILE_INFO_HEARTBEAT_INTERVAL_MS: i64 = 60_000;
const ISOLATED_POS_ALERT_DEDUP_WINDOW_MS: i64 = 300_000;
const STARTUP_CROSS_MARGIN_SWEEP_LIMIT: usize = 20;

type ReconcileWarnDedupMap = HashMap<(String, String), (i64, u32)>;
type ReconcileInfoHeartbeatMap = HashMap<(String, String), (i64, usize, String)>;
type IsolatedPosAlertDedupMap = HashMap<(String, String, String), (i64, u32)>;

/// Structured report produced by [`CutoverReconciler::run_cutover_reconciliation`].
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CutoverReconcileReport {
    pub reconciled_at_ms: i64,
    pub execution_mode: String,
    pub is_testnet: bool,
    pub wallet_address: String,
    pub exchange_reachable: bool,
    pub exchange_equity_usdc: f64,
    pub stale_orders_found: usize,
    pub stale_orders_cancelled: usize,
    pub legacy_positions_found: usize,
    pub legacy_positions_closed: usize,
    pub legacy_positions_adopted: usize,
    pub local_orphans_closed: usize,
    #[serde(default)]
    pub carry_peer_close_ids: Vec<i64>,
    pub details: Vec<String>,
}

/// Dynamic Cutover & Live 1:1 Exchange State Reconciler.
#[derive(Clone)]
pub struct CutoverReconciler {
    pub db: DatabaseManager,
    pub http: HyperliquidHttpClient,
    in_flight_position_ops: Arc<Mutex<HashSet<i64>>>,
    ledger_cache: Arc<Mutex<HashMap<(String, String), ReconcileLedgerCache>>>,
    ws_cache: Option<Arc<WsStateCache>>,
    warn_dedup: Arc<Mutex<ReconcileWarnDedupMap>>,
    info_heartbeat: Arc<Mutex<ReconcileInfoHeartbeatMap>>,
    isolated_pos_alert_dedup: Arc<Mutex<IsolatedPosAlertDedupMap>>,
    startup_cross_margin_swept: Arc<AtomicBool>,
}

impl CutoverReconciler {
    pub fn new(db: DatabaseManager, http: HyperliquidHttpClient) -> Self {
        Self {
            db,
            http,
            in_flight_position_ops: Arc::new(Mutex::new(HashSet::new())),
            ledger_cache: Arc::new(Mutex::new(HashMap::new())),
            ws_cache: None,
            warn_dedup: Arc::new(Mutex::new(HashMap::new())),
            info_heartbeat: Arc::new(Mutex::new(HashMap::new())),
            isolated_pos_alert_dedup: Arc::new(Mutex::new(HashMap::new())),
            startup_cross_margin_swept: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Attaches a shared in-flight position operation set from [`crate::ExecutionEngine`] so
    /// unlocked closes/cancels are never misclassified as flat during Phase-3 DB commits (`R14-H2`).
    pub fn with_in_flight_position_ops(
        mut self,
        in_flight_position_ops: Arc<Mutex<HashSet<i64>>>,
    ) -> Self {
        self.in_flight_position_ops = in_flight_position_ops;
        self
    }

    /// Attaches a shared [`WsStateCache`] so steady-state reconciliation consumes fresh User WS
    /// snapshots when connected & gap-filled and runs an immediate REST gap-fill on WS reconnect (`R14-H4`).
    pub fn with_ws_cache(mut self, ws_cache: Arc<WsStateCache>) -> Self {
        self.ws_cache = Some(ws_cache);
        self
    }

    /// Performs a lightweight steady-state 1:1 synchronization of MariaDB `positions` against live
    /// Hyperliquid `clearinghouseState`, `openOrders`, and windowed `userFillsByTime` (`15s` loop).
    pub fn sync_db_with_hyperliquid(&self) -> Result<CutoverReconcileReport> {
        self.run_reconciliation_internal(false, false)
    }

    /// Queries live Hyperliquid `clearinghouseState`, `openOrders`, and windowed `userFillsByTime`,
    /// cancels stale/untracked open orders (when `metadata_complete == true`), closes legacy positions
    /// when requested via [`crate::close_ladder::submit_reduce_only_close_ladder`], and reconciles
    /// open/closed positions 1:1 into MariaDB without holding `execution_lock()` over HTTP IO (`R14-H2`).
    pub fn run_cutover_reconciliation(
        &self,
        close_legacy_positions: bool,
    ) -> Result<CutoverReconcileReport> {
        self.run_reconciliation_internal(close_legacy_positions, true)
    }

    /// Refreshes equity snapshot (`clearinghouseState` + cliff-checked `userAbstraction` +
    /// `spotClearinghouseState`) strictly without holding `execution_lock()` over network IO (`P0-Risk`).
    pub fn refresh_equity_snapshot(&self, cfg: &ConfigMap) -> Result<f64> {
        refresh_equity_snapshot_unlocked(&self.db, &self.http, cfg)
    }

    /// Evaluates whether a `clearinghouseState` unavailable `WARN` telemetry row should be
    /// emitted at `ts_ms`, throttling repeated background failures within a 60s window while
    /// always logging immediately when `force_log == true` or on first failure in 60s.
    fn evaluate_warn_dedup(
        &self,
        cache_key: &(String, String),
        ts_ms: i64,
        force_log: bool,
    ) -> Option<u32> {
        let mut guard = self.warn_dedup.lock();
        if !guard.contains_key(cache_key) && guard.len() >= 256 {
            guard.clear();
        }
        match guard.get_mut(cache_key) {
            Some((last_logged_ms, suppressed_repeats)) => {
                if force_log
                    || ts_ms.saturating_sub(*last_logged_ms) >= RECONCILE_WARN_DEDUP_WINDOW_MS
                {
                    let prior_suppressed = *suppressed_repeats;
                    *last_logged_ms = ts_ms;
                    *suppressed_repeats = 0;
                    Some(prior_suppressed)
                } else {
                    *suppressed_repeats = suppressed_repeats.saturating_add(1);
                    None
                }
            }
            None => {
                guard.insert(cache_key.clone(), (ts_ms, 0));
                Some(0)
            }
        }
    }

    /// Evaluates whether the `Hyperliquid 1:1 reconciliation complete` `INFO` telemetry row
    /// should be emitted at `snapshot_ts_ms`, suppressing idle background repeats within 60s.
    fn evaluate_info_heartbeat(
        &self,
        cache_key: &(String, String),
        snapshot_ts_ms: i64,
        report: &CutoverReconcileReport,
        force_ledger_replay: bool,
    ) -> bool {
        let mut guard = self.info_heartbeat.lock();
        if !guard.contains_key(cache_key) && guard.len() >= 256 {
            guard.clear();
        }
        let has_mutation = report.stale_orders_cancelled > 0
            || report.legacy_positions_closed > 0
            || report.local_orphans_closed > 0;
        let should_log = match guard.get(cache_key) {
            None => true,
            Some((last_logged_ms, prev_open_synced, prev_mode)) => {
                force_ledger_replay
                    || has_mutation
                    || *prev_open_synced != report.legacy_positions_adopted
                    || *prev_mode != report.execution_mode
                    || snapshot_ts_ms.saturating_sub(*last_logged_ms)
                        >= RECONCILE_INFO_HEARTBEAT_INTERVAL_MS
            }
        };
        if should_log {
            guard.insert(
                cache_key.clone(),
                (
                    snapshot_ts_ms,
                    report.legacy_positions_adopted,
                    report.execution_mode.clone(),
                ),
            );
        }
        should_log
    }

    /// Evaluates whether an `ISOLATED_MARGIN_OPEN_POSITION` `ERROR` telemetry alert should be emitted
    /// for `(db_name, wallet, coin_upper)` at `ts_ms`, suppressing repeats within 5 minutes.
    fn evaluate_isolated_alert_dedup(
        &self,
        cache_key: &(String, String),
        coin_upper: &str,
        ts_ms: i64,
    ) -> Option<u32> {
        let key = (
            cache_key.0.clone(),
            cache_key.1.clone(),
            coin_upper.to_string(),
        );
        let mut guard = self.isolated_pos_alert_dedup.lock();
        if !guard.contains_key(&key) && guard.len() >= 256 {
            guard.clear();
        }
        match guard.get_mut(&key) {
            Some((last_logged_ms, suppressed_repeats)) => {
                if ts_ms.saturating_sub(*last_logged_ms) >= ISOLATED_POS_ALERT_DEDUP_WINDOW_MS {
                    let prior_suppressed = *suppressed_repeats;
                    *last_logged_ms = ts_ms;
                    *suppressed_repeats = 0;
                    Some(prior_suppressed)
                } else {
                    *suppressed_repeats = suppressed_repeats.saturating_add(1);
                    None
                }
            }
            None => {
                guard.insert(key, (ts_ms, 0));
                Some(0)
            }
        }
    }

    fn clear_resolved_isolated_alert_dedup(
        &self,
        cache_key: &(String, String),
        active_isolated_coins: &HashSet<String>,
    ) {
        let mut guard = self.isolated_pos_alert_dedup.lock();
        guard.retain(|(db_name, wallet, coin), _| {
            !(db_name == &cache_key.0
                && wallet == &cache_key.1
                && !active_isolated_coins.contains(coin))
        });
    }

    fn run_reconciliation_internal(
        &self,
        close_legacy_positions: bool,
        force_ledger_replay: bool,
    ) -> Result<CutoverReconcileReport> {
        // Phase 1: Short lock (<2ms) to snapshot config, local held/ordered views, assets, and funding
        let (
            snapshot_ts_ms,
            cfg,
            mode,
            is_testnet,
            wallet,
            private_key,
            fallback_eq,
            local_held_before,
            local_ordered_before,
            assets_by_id,
            mut assets_by_symbol,
            db_funding_records,
        ) = {
            let _exec_guard = acquire_execution_lock();
            let ts = now_ms();
            let cfg = self.db.load_config_or_default();
            let _ = crate::engine::validate_cap_epoch_with_db(&self.db, &cfg, !force_ledger_replay);
            let mode = cfg.execution_mode();
            let is_testnet = is_testnet_configured(&cfg);
            let wallet = cfg.get_str("wallet_address", "");
            let private_key = cfg.get_str("private_key", "");
            let fallback_eq = cfg.get_f64("initial_paper_equity_usdc", 10_000.0);

            if mode == ExecutionMode::Paper || wallet.trim().is_empty() {
                let report = CutoverReconcileReport {
                    reconciled_at_ms: ts,
                    execution_mode: mode.as_str().to_string(),
                    is_testnet,
                    wallet_address: mask_identifier(&wallet),
                    exchange_reachable: false,
                    exchange_equity_usdc: fallback_eq,
                    details: vec![format!(
                        "Cutover reconciliation ran in {} mode (wallet_configured={})",
                        mode.as_str(),
                        !wallet.trim().is_empty()
                    )],
                    ..Default::default()
                };
                let _ = self.db.log_telemetry(
                    "INFO",
                    "execution.reconcile",
                    "Cutover reconciliation completed in PAPER / local mode",
                    Some(serde_json::to_value(&report).unwrap_or_default()),
                );
                return Ok(report);
            }

            let local_held_before = self.db.get_assets_held().unwrap_or_default();
            let local_ordered_before = self.db.get_assets_ordered().unwrap_or_default();
            let assets_list = self.db.list_exchange_assets().unwrap_or_default();
            let mut assets_by_id: HashMap<i64, ExchangeAsset> =
                HashMap::with_capacity(assets_list.len());
            let mut assets_by_symbol: HashMap<String, ExchangeAsset> =
                HashMap::with_capacity(assets_list.len() * 2);
            for a in assets_list {
                assets_by_symbol.insert(a.symbol.to_ascii_uppercase(), a.clone());
                assets_by_symbol.insert(a.coin.to_ascii_uppercase(), a.clone());
                assets_by_id.insert(a.id, a);
            }
            let db_funding_records = self.db.list_all_funding_events().unwrap_or_default();

            (
                ts,
                cfg,
                mode,
                is_testnet,
                wallet,
                private_key,
                fallback_eq,
                local_held_before,
                local_ordered_before,
                assets_by_id,
                assets_by_symbol,
                db_funding_records,
            )
        };

        let initial_report_eq = cfg.synced_live_equity_usdc().unwrap_or(fallback_eq);
        let mut report = CutoverReconcileReport {
            reconciled_at_ms: snapshot_ts_ms,
            execution_mode: mode.as_str().to_string(),
            is_testnet,
            wallet_address: mask_identifier(&wallet),
            exchange_reachable: false,
            exchange_equity_usdc: initial_report_eq,
            ..Default::default()
        };

        // Phase 2: Unlocked HTTP IO (ZERO execution_lock()), consuming fresh User WS when connected & gap-filled
        let cache_key = (
            self.db.db_name().to_string(),
            wallet.trim().to_ascii_lowercase(),
        );
        let user_reconnect_seq = self
            .ws_cache
            .as_ref()
            .map(|c| c.user_reconnect_count())
            .unwrap_or(0);
        let needs_gap_fill = self
            .ws_cache
            .as_ref()
            .is_some_and(|c| c.needs_rest_gap_reconcile());
        let bg_opts = RequestOptions::background_sync()
            .with_timeout_sec(self.http.timeout_sec.min(8))
            .with_blocking_pace(needs_gap_fill || force_ledger_replay);
        let ws_disconnected_since = self
            .ws_cache
            .as_ref()
            .map(|c| c.user_disconnected_since_ms())
            .unwrap_or(0);
        let ws_user_ready = !force_ledger_replay
            && !close_legacy_positions
            && self
                .ws_cache
                .as_ref()
                .is_some_and(|c| c.is_user_ws_ready_for_reconcile());

        let ws_ch_opt = if ws_user_ready {
            self.ws_cache
                .as_ref()
                .and_then(|c| c.get_fresh_clearinghouse_state_if_gap_filled())
        } else {
            None
        };
        let ch_state = if let Some(ws_ch) = ws_ch_opt {
            report.exchange_reachable = true;
            ws_ch
        } else {
            match self
                .http
                .fetch_clearinghouse_state_with_options(&wallet, &cfg, bg_opts)
            {
                Ok(val) => {
                    report.exchange_reachable = true;
                    val
                }
                Err(e) => {
                    report
                        .details
                        .push(format!("Clearinghouse state unreachable: {e}"));
                    let phase_label = if force_ledger_replay {
                        "cutover"
                    } else {
                        "background 15s sync"
                    };
                    if let Some(suppressed_repeats) =
                        self.evaluate_warn_dedup(&cache_key, snapshot_ts_ms, force_ledger_replay)
                    {
                        let mut details_json =
                            serde_json::to_value(&report).unwrap_or_else(|_| json!({}));
                        if suppressed_repeats > 0 {
                            if let Some(obj) = details_json.as_object_mut() {
                                obj.insert(
                                    "suppressed_repeats".to_string(),
                                    json!(suppressed_repeats),
                                );
                            }
                        }
                        let _ = self.db.log_telemetry(
                            "WARN",
                            "execution.reconcile",
                            &format!(
                                "Hyperliquid clearinghouseState unavailable during {phase_label}: {e}"
                            ),
                            Some(details_json),
                        );
                    }
                    return Ok(report);
                }
            }
        };

        let (open_coins, open_szi_by_coin) = extract_open_coins_and_szi(&ch_state);
        let isolated_open_positions = extract_isolated_open_positions(&ch_state);
        let isolated_coins_set: HashSet<String> = isolated_open_positions
            .iter()
            .map(|(coin, _)| coin.clone())
            .collect();
        self.clear_resolved_isolated_alert_dedup(&cache_key, &isolated_coins_set);
        for (iso_coin, iso_lev) in &isolated_open_positions {
            if let Some(asset) = assets_by_symbol.get(iso_coin) {
                self.http.invalidate_cross_margin_cache(asset.asset_index);
            }
            let detail = format!(
                "ISOLATED_MARGIN_OPEN_POSITION: {iso_coin} has an open position in isolated {iso_lev}x margin (Hyperliquid forbids switching margin mode until flat)"
            );
            report.details.push(detail.clone());
            if let Some(suppressed_repeats) =
                self.evaluate_isolated_alert_dedup(&cache_key, iso_coin, snapshot_ts_ms)
            {
                tracing::error!(
                    coin = %iso_coin,
                    leverage = iso_lev,
                    suppressed_repeats,
                    "{detail}"
                );
                let mut payload = json!({
                    "event": "ISOLATED_MARGIN_OPEN_POSITION",
                    "coin": iso_coin,
                    "leverage": iso_lev,
                });
                if suppressed_repeats > 0 {
                    if let Some(obj) = payload.as_object_mut() {
                        obj.insert("suppressed_repeats".to_string(), json!(suppressed_repeats));
                    }
                }
                let _ =
                    self.db
                        .log_telemetry("ERROR", "execution.reconcile", &detail, Some(payload));
            }
        }
        let equity_eval = evaluate_equity_snapshot_unlocked(
            &self.http,
            self.db.db_name(),
            &cfg,
            &ch_state,
            &open_coins,
            !local_held_before.is_empty(),
            snapshot_ts_ms,
        );
        if let Some((spot_total, _, _)) = equity_eval.fresh_spot {
            report.details.push(format!(
                "Synced Hyperliquid spot USDC balance (${spot_total:.2}, account_mode={})",
                equity_eval.account_mode
            ));
        }

        let ws_orders_opt = if ws_user_ready {
            self.ws_cache
                .as_ref()
                .and_then(|c| c.get_fresh_open_orders())
                .filter(|s| s.metadata_complete)
        } else {
            None
        };
        let (open_orders_snap_opt, open_orders_fetch_ok) = if let Some(ws_orders) = ws_orders_opt {
            (Some(ws_orders), true)
        } else {
            match self
                .http
                .fetch_open_orders_with_metadata_opts(&wallet, &cfg, bg_opts)
            {
                Ok(snap) => (Some(snap), true),
                Err(_) => (None, false),
            }
        };
        let open_orders_snap = open_orders_snap_opt.unwrap_or(OpenOrdersSnapshot {
            orders: Vec::new(),
            metadata_complete: false,
        });

        let mut orders_index = index_open_orders(&open_orders_snap.orders);
        let orphan_plan = build_orphan_cancel_plan(
            &open_orders_snap,
            &orders_index,
            &open_coins,
            &open_szi_by_coin,
            &local_held_before,
            &local_ordered_before,
            &assets_by_id,
            &assets_by_symbol,
            snapshot_ts_ms,
            close_legacy_positions,
        );
        report.stale_orders_found = orphan_plan.orphan_count;

        let mut cancelled_oid_set: HashSet<u64> = HashSet::new();
        if !private_key.is_empty() && !orphan_plan.batch_cancels.is_empty() {
            if self
                .http
                .cancel_orders_batch(
                    orphan_plan.batch_cancels.clone(),
                    &private_key,
                    Some(&self.db),
                    &cfg,
                )
                .is_ok()
            {
                report.stale_orders_cancelled = orphan_plan.batch_cancels.len();
                for oid in orphan_plan.cancelled_oid_candidates {
                    orders_index.resting_exchange_oids.remove(&oid);
                    cancelled_oid_set.insert(oid);
                }
            }
            report.details.push(format!(
                "Cancelled {}/{} resting orphan orders on Hyperliquid",
                report.stale_orders_cancelled, report.stale_orders_found
            ));
        }
        let remaining_open_orders_vec: Vec<Value> = open_orders_snap
            .orders
            .into_iter()
            .filter(|ord| {
                extract_hl_oid(ord)
                    .map(|id| !cancelled_oid_set.contains(&id))
                    .unwrap_or(true)
            })
            .collect();
        let remaining_open_orders_snap = OpenOrdersSnapshot {
            orders: remaining_open_orders_vec,
            metadata_complete: open_orders_snap.metadata_complete,
        };

        let existing_open_by_coin: HashMap<String, HeldAssetView> = local_held_before
            .iter()
            .map(|h| (h.coin.to_ascii_uppercase(), h.clone()))
            .collect();
        let earliest_local_open_ms = local_held_before
            .iter()
            .filter_map(|h| h.opened_at_ms.filter(|&t| t > 0))
            .min();

        let (parsed_fills_by_coin, user_fills_fetch_ok, should_run_ledger_replay) = {
            let mut cache_map = self.ledger_cache.lock();
            if cache_map.len() > 32 {
                cache_map.clear();
            }
            let cache_entry = cache_map.entry(cache_key.clone()).or_default();
            let fills_res = fetch_windowed_fills_with_ws_unlocked(
                &self.http,
                &wallet,
                cache_entry,
                self.ws_cache.as_deref(),
                force_ledger_replay || needs_gap_fill,
                ws_disconnected_since,
                earliest_local_open_ms,
                snapshot_ts_ms,
                &cfg,
                bg_opts,
            );
            let pos_delta_or_flat = cache_entry.prev_open_szi_by_coin != open_szi_by_coin
                || local_held_before
                    .iter()
                    .any(|h| !open_coins.contains(&h.coin.to_ascii_uppercase()));
            let replay_due = force_ledger_replay
                || pos_delta_or_flat
                || snapshot_ts_ms.saturating_sub(cache_entry.last_replay_ms)
                    >= LEDGER_REPLAY_MIN_INTERVAL_MS;
            match fills_res {
                Ok(map) => (map, true, replay_due),
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "Hyperliquid userFillsByTime fetch failed; preserving existing reconciled ledger"
                    );
                    (Default::default(), false, false)
                }
            }
        };

        if needs_gap_fill
            && report.exchange_reachable
            && open_orders_fetch_ok
            && user_fills_fetch_ok
        {
            if let Some(ref ws_cache) = self.ws_cache {
                ws_cache.try_clear_rest_gap_reconcile(user_reconnect_seq);
            }
        }

        let funding_by_coin = group_db_funding_records(&db_funding_records);
        let replay_out = if user_fills_fetch_ok {
            compute_fifo_closed_orders_and_funding(
                &parsed_fills_by_coin,
                &funding_by_coin,
                &open_szi_by_coin,
            )
        } else {
            FifoFundingReplayOutput::default()
        };
        if !user_fills_fetch_ok {
            report.details.push(
                "Skipped closed-trade and funding_events overwrite because userFillsByTime fetch failed (preserving cached funding)"
                    .to_string(),
            );
        }

        let limits = RiskLimitsConfig::from_config_map(&cfg);
        let mut meta_catalog = None;
        let prepared_positions = prepare_exchange_positions_unlocked(
            &self.http,
            &self.db,
            &ch_state,
            &assets_by_symbol,
            &existing_open_by_coin,
            &mut meta_catalog,
            open_orders_fetch_ok.then_some(&remaining_open_orders_snap),
            &private_key,
            limits.taker_fee_bps,
            close_legacy_positions,
            &cfg,
        );
        report.legacy_positions_found = prepared_positions.len();

        if meta_catalog.is_none()
            && collect_meta_coins_needed(&prepared_positions, &replay_out, &assets_by_symbol)
        {
            meta_catalog = Some(fetch_meta_catalog_unlocked(&self.http, &cfg));
        }

        // Pre-fetch/synthesize signal_timeframe ATR bars unlocked for exchange-adopted holdings
        let signal_tf_raw = cfg.get_str("signal_timeframe", "4h");
        let wall_clock_norm = cfg.get_bool("wall_clock_normalize_indicators", true);
        let (atr_tf, atr_query_limit, _, _) =
            crate::engine::atr_params_for_timeframe(&signal_tf_raw, wall_clock_norm);
        let mut prefetched_bars_by_coin: HashMap<String, Vec<BarUpsertInput>> = HashMap::new();
        let use_live_candles = crate::engine::is_live_exchange_active(&self.db, &cfg);
        for prep in &prepared_positions {
            if prep.closed_on_exchange {
                continue;
            }
            if let Some(asset) = assets_by_symbol
                .get(&prep.symbol.to_ascii_uppercase())
                .or_else(|| assets_by_symbol.get(&prep.coin_upper))
            {
                let _ = crate::engine::resolve_signal_matched_atr_unlocked(
                    &self.db,
                    &self.http,
                    Some(asset),
                    asset.id,
                    &cfg,
                    prep.mark_px,
                    limits.protective_stop_default_pct,
                );
            } else {
                let meta = meta_catalog
                    .as_ref()
                    .and_then(|m| m.get(&prep.coin_upper).copied())
                    .unwrap_or((0, 2, 20.0));
                let temp_asset = positions::synthetic_asset_from_meta(
                    &prep.coin,
                    &prep.symbol,
                    prep.mark_px,
                    meta,
                );
                let bars = crate::market_watcher::MarketWatcher::fetch_or_synthesize_bars_for_db(
                    &self.db,
                    &self.http,
                    &temp_asset,
                    &atr_tf,
                    atr_query_limit.max(72),
                    use_live_candles,
                    &cfg,
                );
                if !bars.is_empty() {
                    prefetched_bars_by_coin.insert(prep.coin_upper.clone(), bars);
                }
            }
        }

        // Phase 3: Short lock (<10ms) re-validating execution_mode and committing DB state
        let (post_cfg, tpsl_syncs) = {
            let _exec_guard = acquire_execution_lock();
            let post_cfg = self.db.load_config_or_default();
            if post_cfg.execution_mode() == ExecutionMode::Paper {
                report.details.push(
                    "Aborted Phase-3 reconcile DB commit because execution_mode switched to PAPER"
                        .to_string(),
                );
                return Ok(report);
            }

            let in_flight_positions: HashSet<i64> = self.in_flight_position_ops.lock().clone();
            let post_fallback_eq = post_cfg.get_f64("initial_paper_equity_usdc", fallback_eq);
            let (exchange_equity_usdc, eff_cap_eq) = commit_equity_snapshot_locked(
                &self.db,
                &post_cfg,
                &equity_eval,
                snapshot_ts_ms,
                post_fallback_eq,
            );
            report.exchange_equity_usdc = exchange_equity_usdc;

            if open_orders_fetch_ok {
                let _ = self.db.set_config_value(
                    "live_exchange_open_orders_count",
                    &remaining_open_orders_snap.orders.len().to_string(),
                    Some("Total resting Hyperliquid open orders from last reconcile (entry ALO + SL/TP triggers + passive closes)"),
                );
            }

            let commit_res = commit_positions_and_ledger_locked(
                &self.db,
                &post_cfg,
                snapshot_ts_ms,
                exchange_equity_usdc,
                eff_cap_eq,
                &open_coins,
                &orders_index.resting_exchange_oids,
                &orders_index.cloid_to_oid,
                open_orders_fetch_ok,
                &orphan_plan.active_chasing_partial_coins,
                &prepared_positions,
                &existing_open_by_coin,
                &parsed_fills_by_coin,
                &replay_out,
                user_fills_fetch_ok,
                should_run_ledger_replay,
                meta_catalog.as_ref(),
                &mut assets_by_symbol,
                &prefetched_bars_by_coin,
                &in_flight_positions,
                close_legacy_positions,
                &mut report.details,
            )?;
            report.legacy_positions_closed = commit_res.legacy_positions_closed;
            report.legacy_positions_adopted = commit_res.legacy_positions_adopted;
            report.local_orphans_closed = commit_res.local_orphans_closed;
            report.carry_peer_close_ids = commit_res.carry_peer_close_ids;
            let mut tpsl_syncs = commit_res.tpsl_syncs;

            {
                let mut cache_map = self.ledger_cache.lock();
                if let Some(cache_entry) = cache_map.get_mut(&cache_key) {
                    cache_entry.prev_open_szi_by_coin = open_szi_by_coin.clone();
                    if should_run_ledger_replay && user_fills_fetch_ok {
                        cache_entry.last_replay_ms = snapshot_ts_ms;
                    }
                }
            }

            let live_in_flight = self.in_flight_position_ops.lock().clone();
            let carry_peer_set: HashSet<i64> =
                report.carry_peer_close_ids.iter().copied().collect();
            tpsl_syncs.retain(|t| {
                !live_in_flight.contains(&t.position_id) && !carry_peer_set.contains(&t.position_id)
            });
            (post_cfg, tpsl_syncs)
        };

        // Phase 4: Unlocked batched TP/SL synchronization
        for (iso_coin, _) in &isolated_open_positions {
            if let Some(asset) = assets_by_symbol.get(iso_coin) {
                self.http.invalidate_cross_margin_cache(asset.asset_index);
            }
        }
        sync_tpsl_unlocked(
            &self.http,
            &self.db,
            &tpsl_syncs,
            open_orders_fetch_ok.then_some(&remaining_open_orders_snap),
            &post_cfg,
        );

        // Startup / once-per-boot cross-margin sweep: proactively repair up to 20 flat core-eligible
        // assets from isolated -> cross on explicit cutover (`force_ledger_replay == true`) or once
        // on the first reachable `sync_db_with_hyperliquid()` pass after daemon boot.
        if crate::engine::is_live_exchange_active(&self.db, &post_cfg)
            && !private_key.trim().is_empty()
            && post_cfg.get_bool("enforce_cross_margin_before_entry", true)
            && (force_ledger_replay || !self.startup_cross_margin_swept.load(Ordering::Acquire))
        {
            let mut flat_core_assets: Vec<ExchangeAsset> = assets_by_id
                .values()
                .filter(|a| {
                    a.is_core_eligible && !open_coins.contains(&a.coin.to_ascii_uppercase())
                })
                .cloned()
                .collect();
            let should_sweep = !flat_core_assets.is_empty()
                && if force_ledger_replay {
                    self.startup_cross_margin_swept
                        .store(true, Ordering::SeqCst);
                    true
                } else {
                    self.startup_cross_margin_swept
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                };
            if should_sweep {
                flat_core_assets.sort_by(|a, b| {
                    b.day_volume_usdc
                        .total_cmp(&a.day_volume_usdc)
                        .then_with(|| a.asset_index.cmp(&b.asset_index))
                });
                flat_core_assets.truncate(STARTUP_CROSS_MARGIN_SWEEP_LIMIT);

                for asset in flat_core_assets {
                    match self.http.ensure_asset_cross_margin(
                        &asset,
                        &wallet,
                        &private_key,
                        Some(&self.db),
                        &post_cfg,
                    ) {
                        Ok(CrossMarginCheckOutcome::SwitchedFromIsolated { from, to }) => {
                            let detail = format!(
                                "Startup cross-margin repair: switched {} from isolated {}x to cross {}x via updateLeverage",
                                asset.symbol, from, to
                            );
                            tracing::info!(
                                symbol = %asset.symbol,
                                asset_index = asset.asset_index,
                                from_leverage = from,
                                to_leverage = to,
                                "{detail}"
                            );
                            report.details.push(detail.clone());
                            let _ = self.db.log_telemetry(
                                "WARN",
                                "execution.reconcile",
                                &detail,
                                Some(json!({
                                    "event": "STARTUP_CROSS_MARGIN_REPAIRED",
                                    "symbol": asset.symbol,
                                    "coin": asset.coin,
                                    "asset_index": asset.asset_index,
                                    "from_mode": "isolated",
                                    "from_leverage": from,
                                    "to_mode": "cross",
                                    "to_leverage": to,
                                })),
                            );
                        }
                        Ok(CrossMarginCheckOutcome::EnforcedFallback(to)) => {
                            let detail = format!(
                                "Startup cross-margin repair: enforced cross {}x on {} via fallback updateLeverage",
                                to, asset.symbol
                            );
                            tracing::info!(
                                symbol = %asset.symbol,
                                asset_index = asset.asset_index,
                                to_leverage = to,
                                "{detail}"
                            );
                            report.details.push(detail.clone());
                            let _ = self.db.log_telemetry(
                                "INFO",
                                "execution.reconcile",
                                &detail,
                                Some(json!({
                                    "event": "STARTUP_CROSS_MARGIN_REPAIRED",
                                    "symbol": asset.symbol,
                                    "coin": asset.coin,
                                    "asset_index": asset.asset_index,
                                    "to_mode": "cross",
                                    "to_leverage": to,
                                })),
                            );
                        }
                        Ok(
                            CrossMarginCheckOutcome::CachedCross(_)
                            | CrossMarginCheckOutcome::AlreadyCross(_),
                        ) => {}
                        Err(e) => {
                            let detail = format!(
                                "Startup cross-margin check failed on {}: {e}",
                                asset.symbol
                            );
                            tracing::warn!(
                                symbol = %asset.symbol,
                                asset_index = asset.asset_index,
                                error = %e,
                                "{detail}"
                            );
                            report.details.push(detail.clone());
                            let _ = self.db.log_telemetry(
                                "WARN",
                                "execution.reconcile",
                                &detail,
                                Some(json!({
                                    "event": "STARTUP_CROSS_MARGIN_CHECK_FAILED",
                                    "symbol": asset.symbol,
                                    "coin": asset.coin,
                                    "asset_index": asset.asset_index,
                                    "error": e.to_string(),
                                })),
                            );
                        }
                    }
                }
            }
        }

        if self.evaluate_info_heartbeat(&cache_key, snapshot_ts_ms, &report, force_ledger_replay) {
            let _ = self.db.log_telemetry(
                "INFO",
                "execution.reconcile",
                &format!(
                    "Hyperliquid 1:1 reconciliation complete: mode={}, equity=${:.2}, orders_cancelled={}/{}, open_positions_synced={}, local_flat_closed={}",
                    report.execution_mode,
                    report.exchange_equity_usdc,
                    report.stale_orders_cancelled,
                    report.stale_orders_found,
                    report.legacy_positions_adopted,
                    report.local_orphans_closed
                ),
                Some(json!(report)),
            );
        }

        Ok(report)
    }

    // Backwards-compatible public methods preserved for callers/tests (all strictly unlocked over HTTP)

    pub fn sync_account_mode_if_due(&self, cfg: &ConfigMap, now_ms_val: i64) -> Option<String> {
        let cached_mode = cfg.get_str("live_exchange_account_mode", "default");
        let interval = if aegis_core::is_unified_account_mode(&cached_mode) {
            ABSTRACTION_SYNC_MIN_INTERVAL_MS
        } else {
            DEFAULT_MODE_ABSTRACTION_SYNC_MIN_INTERVAL_MS
        };
        self.sync_account_mode_with_interval(cfg, now_ms_val, interval)
    }

    pub fn sync_account_mode_with_interval(
        &self,
        cfg: &ConfigMap,
        now_ms_val: i64,
        min_interval_ms: i64,
    ) -> Option<String> {
        let outcome = fetch_account_mode_unlocked(
            &self.http,
            self.db.db_name(),
            cfg,
            now_ms_val,
            min_interval_ms,
        );
        let mode = outcome.mode?;
        let _guard = acquire_execution_lock();
        if self
            .db
            .set_config_value(
                "live_exchange_account_mode",
                &mode,
                Some("Latest synced Hyperliquid userAbstraction mode (default, unifiedAccount, portfolioMargin)"),
            )
            .is_err()
        {
            return None;
        }
        Some(mode)
    }

    pub fn sync_spot_usdc_if_due(&self, cfg: &ConfigMap, now_ms_val: i64) -> Option<f64> {
        self.sync_spot_usdc_with_interval(cfg, now_ms_val, VAULT_SYNC_MIN_INTERVAL_MS)
    }

    pub fn sync_spot_usdc_with_interval(
        &self,
        cfg: &ConfigMap,
        now_ms_val: i64,
        min_interval_ms: i64,
    ) -> Option<f64> {
        let outcome = fetch_spot_usdc_details_unlocked(
            &self.http,
            self.db.db_name(),
            cfg,
            now_ms_val,
            min_interval_ms,
        );
        let (spot_usdc, _, _) = outcome.details?;
        let _guard = acquire_execution_lock();
        self.db
            .set_config_value(
                "live_exchange_spot_usdc",
                &format!("{spot_usdc:.2}"),
                Some("Latest synced Hyperliquid spot USDC balance (informational; segregated from perp margin)"),
            )
            .ok()?;
        let _ = self.db.set_config_value(
            "live_exchange_spot_synced_at_ms",
            &now_ms_val.to_string(),
            Some("Timestamp (ms) of latest Hyperliquid spotClearinghouseState sync"),
        );
        Some(spot_usdc)
    }

    pub fn sync_portfolio_pnl_if_due(
        &self,
        cfg: &ConfigMap,
        now_ms_val: i64,
    ) -> Option<CachedHlPortfolioPnl> {
        AuxiliarySyncWorker::new(self.db.clone(), self.http.clone())
            .sync_portfolio_pnl_if_due(cfg, now_ms_val)
    }

    pub fn sync_portfolio_pnl_with_interval(
        &self,
        cfg: &ConfigMap,
        now_ms_val: i64,
        min_interval_ms: i64,
    ) -> Option<CachedHlPortfolioPnl> {
        AuxiliarySyncWorker::new(self.db.clone(), self.http.clone())
            .sync_portfolio_pnl_with_interval(cfg, now_ms_val, min_interval_ms)
    }

    pub fn sync_vault_info_if_due(
        &self,
        cfg: &ConfigMap,
        now_ms_val: i64,
        perp_equity_override: Option<f64>,
    ) -> Option<VaultInfoPayload> {
        AuxiliarySyncWorker::new(self.db.clone(), self.http.clone()).sync_vault_info_if_due(
            cfg,
            now_ms_val,
            perp_equity_override,
        )
    }

    pub fn sync_vault_info_with_interval(
        &self,
        cfg: &ConfigMap,
        now_ms_val: i64,
        min_interval_ms: i64,
        perp_equity_override: Option<f64>,
    ) -> Option<VaultInfoPayload> {
        AuxiliarySyncWorker::new(self.db.clone(), self.http.clone()).sync_vault_info_with_interval(
            cfg,
            now_ms_val,
            min_interval_ms,
            perp_equity_override,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_test_support::mock_http::{MockHttpResponse, MockHttpServer};

    #[test]
    fn test_reconcile_warn_dedup_and_info_heartbeat_state_machine() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let reconciler = CutoverReconciler::new(db, HyperliquidHttpClient::new(2));
        let key = ("test_db".to_string(), "0xabc".to_string());
        let t0 = 1_760_000_000_000_i64;

        // WARN dedup: first background failure logs immediately, repeats within 60s are suppressed,
        // 60_000 ms boundary emits with suppressed_repeats, and force_log (cutover) always emits.
        assert_eq!(reconciler.evaluate_warn_dedup(&key, t0, false), Some(0));
        assert_eq!(
            reconciler.evaluate_warn_dedup(&key, t0 + 15_000, false),
            None
        );
        assert_eq!(
            reconciler.evaluate_warn_dedup(&key, t0 + 30_000, false),
            None
        );
        assert_eq!(
            reconciler.evaluate_warn_dedup(&key, t0 + 59_999, false),
            None
        );
        assert_eq!(
            reconciler.evaluate_warn_dedup(&key, t0 + 60_000, false),
            Some(3)
        );
        assert_eq!(
            reconciler.evaluate_warn_dedup(&key, t0 + 75_000, false),
            None
        );
        assert_eq!(
            reconciler.evaluate_warn_dedup(&key, t0 + 80_000, true),
            Some(1)
        );
        assert_eq!(
            reconciler.evaluate_warn_dedup(&key, t0 + 81_000, true),
            Some(0)
        );

        // INFO heartbeat: first pass logs; identical idle passes within 60s are suppressed;
        // mutations, position count change, mode change, force_ledger_replay, and >= 60s emit.
        let mut rep = CutoverReconcileReport {
            execution_mode: "TESTNET".to_string(),
            legacy_positions_adopted: 2,
            ..Default::default()
        };
        assert!(reconciler.evaluate_info_heartbeat(&key, t0, &rep, false));
        assert!(!reconciler.evaluate_info_heartbeat(&key, t0 + 15_000, &rep, false));
        assert!(!reconciler.evaluate_info_heartbeat(&key, t0 + 30_000, &rep, false));

        rep.stale_orders_cancelled = 1;
        assert!(reconciler.evaluate_info_heartbeat(&key, t0 + 40_000, &rep, false));
        rep.stale_orders_cancelled = 0;
        assert!(!reconciler.evaluate_info_heartbeat(&key, t0 + 55_000, &rep, false));

        rep.legacy_positions_closed = 1;
        assert!(reconciler.evaluate_info_heartbeat(&key, t0 + 60_000, &rep, false));
        rep.legacy_positions_closed = 0;

        rep.local_orphans_closed = 1;
        assert!(reconciler.evaluate_info_heartbeat(&key, t0 + 65_000, &rep, false));
        rep.local_orphans_closed = 0;

        rep.legacy_positions_adopted = 3;
        assert!(reconciler.evaluate_info_heartbeat(&key, t0 + 70_000, &rep, false));

        rep.execution_mode = "LIVE".to_string();
        assert!(reconciler.evaluate_info_heartbeat(&key, t0 + 75_000, &rep, false));

        assert!(reconciler.evaluate_info_heartbeat(&key, t0 + 80_000, &rep, true));
        assert!(!reconciler.evaluate_info_heartbeat(&key, t0 + 139_999, &rep, false));
        assert!(reconciler.evaluate_info_heartbeat(&key, t0 + 140_000, &rep, false));
    }

    #[test]
    fn test_reconcile_warn_dedup_and_info_heartbeat_with_db_and_mock_http() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();

        let fail_ch = Arc::new(AtomicBool::new(true));
        let fail_ch_srv = fail_ch.clone();
        let server = MockHttpServer::start(move |req| {
            let typ = req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("");
            match typ {
                "clearinghouseState" => {
                    if fail_ch_srv.load(Ordering::SeqCst) {
                        MockHttpResponse::json(400, &json!({ "error": "unavailable" }))
                    } else {
                        MockHttpResponse::ok_json(&json!({
                            "marginSummary": { "accountValue": "1969.92", "totalMarginUsed": "0.0" },
                            "withdrawable": "1969.92",
                            "assetPositions": []
                        }))
                    }
                }
                "userAbstraction" => MockHttpResponse::ok_json(&json!("default")),
                "spotClearinghouseState" => MockHttpResponse::ok_json(&json!({ "balances": [] })),
                "meta" => MockHttpResponse::ok_json(&json!({ "universe": [] })),
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &server.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value(
            "wallet_address",
            "0x1111111111111111111111111111111111111111",
            None,
        )
        .unwrap();
        db.set_config_value("initial_paper_equity_usdc", "5000.0", None)
            .unwrap();
        db.set_config_value("live_exchange_equity_usdc", "1969.92", None)
            .unwrap();

        let reconciler = CutoverReconciler::new(db.clone(), HyperliquidHttpClient::new(2));

        // 1. Repeated background failures within 60s: only 1 WARN logged, using live_exchange_equity_usdc
        let err_rep1 = reconciler.sync_db_with_hyperliquid().unwrap();
        assert!(!err_rep1.exchange_reachable);
        assert!((err_rep1.exchange_equity_usdc - 1969.92).abs() < 1e-6);

        let err_rep2 = reconciler.sync_db_with_hyperliquid().unwrap();
        assert!(!err_rep2.exchange_reachable);
        assert!((err_rep2.exchange_equity_usdc - 1969.92).abs() < 1e-6);

        let warn_rows_after_bg: Vec<_> = db
            .list_recent_telemetry(50)
            .unwrap()
            .into_iter()
            .filter(|r| r.level == "WARN" && r.component == "execution.reconcile")
            .collect();
        assert_eq!(warn_rows_after_bg.len(), 1);
        assert!(warn_rows_after_bg[0]
            .message
            .contains("Hyperliquid clearinghouseState unavailable during background 15s sync:"));
        let det0 = warn_rows_after_bg[0].details_json.as_ref().unwrap();
        assert!((det0["exchange_equity_usdc"].as_f64().unwrap() - 1969.92).abs() < 1e-6);
        assert!(det0.get("suppressed_repeats").is_none());

        // 2. Cutover failure immediately logs WARN and carries suppressed_repeats = 1
        let _ = reconciler.run_cutover_reconciliation(false).unwrap();
        let warn_rows_after_cutover: Vec<_> = db
            .list_recent_telemetry(50)
            .unwrap()
            .into_iter()
            .filter(|r| r.level == "WARN" && r.component == "execution.reconcile")
            .collect();
        assert_eq!(warn_rows_after_cutover.len(), 2);
        assert!(warn_rows_after_cutover[0]
            .message
            .contains("Hyperliquid clearinghouseState unavailable during cutover:"));
        assert_eq!(
            warn_rows_after_cutover[0].details_json.as_ref().unwrap()["suppressed_repeats"]
                .as_u64(),
            Some(1)
        );

        // 3. Exchange recovers: 3 rapid background syncs emit only 1 INFO row; cutover emits a 2nd
        fail_ch.store(false, Ordering::SeqCst);
        for _ in 0..3 {
            let ok_rep = reconciler.sync_db_with_hyperliquid().unwrap();
            assert!(ok_rep.exchange_reachable);
        }
        let info_rows_after_bg: Vec<_> = db
            .list_recent_telemetry(50)
            .unwrap()
            .into_iter()
            .filter(|r| r.level == "INFO" && r.component == "execution.reconcile")
            .collect();
        assert_eq!(info_rows_after_bg.len(), 1);

        let _ = reconciler.run_cutover_reconciliation(false).unwrap();
        let info_rows_after_cutover: Vec<_> = db
            .list_recent_telemetry(50)
            .unwrap()
            .into_iter()
            .filter(|r| r.level == "INFO" && r.component == "execution.reconcile")
            .collect();
        assert_eq!(info_rows_after_cutover.len(), 2);
    }

    #[test]
    fn test_startup_reconcile_repairs_flat_isolated_asset_and_alerts_on_open_isolated() {
        use aegis_db::AssetUpsertInput;

        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();

        let seed_asset = |coin: &str, idx: u32, max_lev: f64, px: f64, vol: f64, core: bool| {
            let id = db
                .upsert_exchange_asset(&AssetUpsertInput {
                    raw_symbol_or_coin: coin.to_string(),
                    asset_index: idx,
                    sz_decimals: 2,
                    tick_size: 0.01,
                    lot_step_size: 0.01,
                    max_leverage: max_lev,
                    mark_price: px,
                    mid_price: px,
                    oracle_price: px,
                    funding_rate_hourly: 0.0,
                    day_volume_usdc: vol,
                    open_interest_usdc: vol * 0.5,
                    prev_day_price: px,
                    is_core_eligible: core,
                    is_event_eligible: core,
                    is_priority_watched: false,
                })
                .unwrap();
            db.get_asset_by_id(id).unwrap().unwrap()
        };

        let _btc = seed_asset("BTC", 0, 40.0, 90_000.0, 500_000.0, true);
        let eth = seed_asset("ETH", 1, 25.0, 3_000.0, 400_000.0, true);
        let _sol = seed_asset("SOL", 3, 20.0, 180.0, 200_000.0, true);
        let _doge = seed_asset("DOGE", 4, 10.0, 0.20, 900_000.0, false);

        let aa_queried: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let update_lev_calls: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let eth_prewarm_cross = Arc::new(AtomicBool::new(true));

        let aa_srv = Arc::clone(&aa_queried);
        let upd_srv = Arc::clone(&update_lev_calls);
        let eth_prewarm_srv = Arc::clone(&eth_prewarm_cross);

        let server = MockHttpServer::start(move |req| {
            if req.path == "/exchange" {
                let action = req.json_body.get("action").cloned().unwrap_or(Value::Null);
                if action.get("type").and_then(Value::as_str) == Some("updateLeverage") {
                    upd_srv.lock().push(action);
                    return MockHttpResponse::ok_json(&json!({
                        "status": "ok",
                        "response": { "type": "default" }
                    }));
                }
                return MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": [{ "waitingForTrigger": { "oid": 9001u64 } }] } }
                }));
            }

            let typ = req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("");
            match typ {
                "clearinghouseState" => MockHttpResponse::ok_json(&json!({
                    "marginSummary": { "accountValue": "2000.0", "totalMarginUsed": "60.0" },
                    "withdrawable": "1940.0",
                    "assetPositions": [{
                        "type": "oneWay",
                        "position": {
                            "coin": "ETH",
                            "szi": "0.5",
                            "entryPx": "3000.0",
                            "positionValue": "1500.0",
                            "marginUsed": "60.0",
                            "leverage": { "type": "isolated", "value": 25 }
                        }
                    }]
                })),
                "userAbstraction" => MockHttpResponse::ok_json(&json!("default")),
                "spotClearinghouseState" => MockHttpResponse::ok_json(&json!({ "balances": [] })),
                "frontendOpenOrders" | "openOrders" => MockHttpResponse::ok_json(&json!([])),
                "userFillsByTime" => MockHttpResponse::ok_json(&json!([])),
                "activeAssetData" => {
                    let coin = req
                        .json_body
                        .get("coin")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    aa_srv.lock().push(coin.clone());
                    match coin.as_str() {
                        "BTC" => MockHttpResponse::ok_json(&json!({
                            "coin": "BTC",
                            "leverage": { "type": "isolated", "value": 40 }
                        })),
                        "ETH" => {
                            if eth_prewarm_srv.load(Ordering::SeqCst) {
                                MockHttpResponse::ok_json(&json!({
                                    "coin": "ETH",
                                    "leverage": { "type": "cross", "value": 20 }
                                }))
                            } else {
                                MockHttpResponse::ok_json(&json!({
                                    "coin": "ETH",
                                    "leverage": { "type": "isolated", "value": 25 }
                                }))
                            }
                        }
                        _ => MockHttpResponse::ok_json(&json!({
                            "coin": coin,
                            "leverage": { "type": "cross", "value": 20 }
                        })),
                    }
                }
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        let wallet = "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23";
        let pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &server.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value("wallet_address", wallet, None).unwrap();
        db.set_config_value("private_key", pk, None).unwrap();
        db.set_config_value("enforce_cross_margin_before_entry", "true", None)
            .unwrap();
        db.set_config_value("target_cross_leverage", "10", None)
            .unwrap();

        let http = HyperliquidHttpClient::new(5);
        let cfg = db.load_config_or_default();

        // Pre-warm ETH in the cross-margin cache to prove reconcile invalidates it when ETH is isolated
        let prewarm = http
            .ensure_asset_cross_margin(&eth, wallet, pk, Some(&db), &cfg)
            .unwrap();
        assert_eq!(prewarm, CrossMarginCheckOutcome::AlreadyCross(20));
        eth_prewarm_cross.store(false, Ordering::SeqCst);
        aa_queried.lock().clear();

        let reconciler = CutoverReconciler::new(db.clone(), http.clone());

        // 1. Startup cutover sweeps flat core-eligible assets (BTC, SOL) sorted by day_volume DESC,
        //    repairs BTC isolated 40x -> cross 10x, skips open ETH & non-core DOGE, and alerts on open isolated ETH.
        let rep = reconciler.run_cutover_reconciliation(false).unwrap();
        assert!(rep.exchange_reachable);
        assert_eq!(
            *aa_queried.lock(),
            vec!["BTC".to_string(), "SOL".to_string()]
        );
        assert_eq!(
            *update_lev_calls.lock(),
            vec![json!({
                "type": "updateLeverage",
                "asset": 0,
                "isCross": true,
                "leverage": 10
            })]
        );
        assert!(rep.details.iter().any(|d| d.contains("BTC-USDC")
            && d.contains("isolated 40x")
            && d.contains("cross 10x")));
        assert!(rep
            .details
            .iter()
            .any(|d| d.contains("ISOLATED_MARGIN_OPEN_POSITION") && d.contains("ETH")));

        let telemetry = db.list_recent_telemetry(50).unwrap();
        let iso_err_rows: Vec<_> = telemetry
            .iter()
            .filter(|r| {
                r.level == "ERROR"
                    && r.component == "execution.reconcile"
                    && r.message.contains("ISOLATED_MARGIN_OPEN_POSITION")
            })
            .collect();
        assert_eq!(iso_err_rows.len(), 1);
        let repair_rows: Vec<_> = telemetry
            .iter()
            .filter(|r| {
                r.component == "execution.reconcile"
                    && r.message.contains("Startup cross-margin repair")
                    && r.message.contains("BTC-USDC")
            })
            .collect();
        assert_eq!(repair_rows.len(), 1);

        // Verify ETH cache entry was invalidated: querying ETH again hits activeAssetData instead of CachedCross
        aa_queried.lock().clear();
        let _ = http.fetch_active_asset_data(wallet, "ETH", &cfg).unwrap();
        aa_queried.lock().clear();
        // Calling ensure_asset_cross_margin on ETH now must NOT return CachedCross(20)
        let eth_after = http
            .ensure_asset_cross_margin(&eth, wallet, pk, Some(&db), &cfg)
            .unwrap();
        assert_eq!(
            eth_after,
            CrossMarginCheckOutcome::SwitchedFromIsolated { from: 25, to: 10 }
        );
        assert_eq!(*aa_queried.lock(), vec!["ETH".to_string()]);

        // 2. Immediate steady-state sync deduplicates ISOLATED_MARGIN_OPEN_POSITION ERROR telemetry
        //    and does NOT run the startup flat-asset sweep.
        aa_queried.lock().clear();
        update_lev_calls.lock().clear();
        let _sync_rep = reconciler.sync_db_with_hyperliquid().unwrap();
        assert!(aa_queried.lock().is_empty());
        assert!(update_lev_calls.lock().is_empty());
        let iso_err_after_sync: Vec<_> = db
            .list_recent_telemetry(50)
            .unwrap()
            .into_iter()
            .filter(|r| {
                r.level == "ERROR"
                    && r.component == "execution.reconcile"
                    && r.message.contains("ISOLATED_MARGIN_OPEN_POSITION")
            })
            .collect();
        assert_eq!(
            iso_err_after_sync.len(),
            1,
            "duplicate ISOLATED_MARGIN_OPEN_POSITION ERROR telemetry must be suppressed within dedup window"
        );

        // 3. Startup sweep caps at STARTUP_CROSS_MARGIN_SWEEP_LIMIT (20) flat core assets sorted by day_volume DESC
        for i in 10u32..32u32 {
            let vol = 1_000_000.0 + (i as f64) * 10_000.0;
            let _ = seed_asset(&format!("TKN{i}"), i, 10.0, 5.0, vol, true);
        }
        // Invalidate BTC & SOL caches so all flat core assets are eligible to be queried on cutover
        http.invalidate_cross_margin_cache(0);
        http.invalidate_cross_margin_cache(3);
        aa_queried.lock().clear();
        let _rep_capped = reconciler.run_cutover_reconciliation(false).unwrap();
        let queried = aa_queried.lock().clone();
        assert_eq!(queried.len(), STARTUP_CROSS_MARGIN_SWEEP_LIMIT);
        assert_eq!(queried.first().map(String::as_str), Some("TKN31"));
        assert_eq!(queried.last().map(String::as_str), Some("TKN12"));
        assert!(!queried.contains(&"TKN11".to_string()));
        assert!(!queried.contains(&"TKN10".to_string()));
    }

    #[test]
    fn test_first_sync_runs_once_per_boot_cross_margin_sweep_and_skips_second_sync() {
        use aegis_db::AssetUpsertInput;

        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();

        let _ = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "BTC".to_string(),
                asset_index: 0,
                sz_decimals: 4,
                tick_size: 0.5,
                lot_step_size: 0.0001,
                max_leverage: 40.0,
                mark_price: 90_000.0,
                mid_price: 90_000.0,
                oracle_price: 90_000.0,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 500_000.0,
                open_interest_usdc: 250_000.0,
                prev_day_price: 90_000.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: false,
            })
            .unwrap();

        let fail_ch = Arc::new(AtomicBool::new(true));
        let aa_queried: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let update_lev_calls: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));

        let fail_ch_srv = Arc::clone(&fail_ch);
        let aa_srv = Arc::clone(&aa_queried);
        let upd_srv = Arc::clone(&update_lev_calls);

        let server = MockHttpServer::start(move |req| {
            if req.path == "/exchange" {
                let action = req.json_body.get("action").cloned().unwrap_or(Value::Null);
                if action.get("type").and_then(Value::as_str) == Some("updateLeverage") {
                    upd_srv.lock().push(action);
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
            match typ {
                "clearinghouseState" => {
                    if fail_ch_srv.load(Ordering::SeqCst) {
                        MockHttpResponse::json(503, &json!({ "error": "boot_transient" }))
                    } else {
                        MockHttpResponse::ok_json(&json!({
                            "marginSummary": { "accountValue": "2000.0", "totalMarginUsed": "0.0" },
                            "withdrawable": "2000.0",
                            "assetPositions": []
                        }))
                    }
                }
                "userAbstraction" => MockHttpResponse::ok_json(&json!("default")),
                "spotClearinghouseState" => MockHttpResponse::ok_json(&json!({ "balances": [] })),
                "frontendOpenOrders" | "openOrders" | "userFillsByTime" => {
                    MockHttpResponse::ok_json(&json!([]))
                }
                "activeAssetData" => {
                    let coin = req
                        .json_body
                        .get("coin")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    aa_srv.lock().push(coin.clone());
                    MockHttpResponse::ok_json(&json!({
                        "coin": coin,
                        "leverage": { "type": "isolated", "value": 40 }
                    }))
                }
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        let wallet = "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23";
        let pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &server.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value("wallet_address", wallet, None).unwrap();
        db.set_config_value("private_key", pk, None).unwrap();
        db.set_config_value("enforce_cross_margin_before_entry", "true", None)
            .unwrap();
        db.set_config_value("target_cross_leverage", "10", None)
            .unwrap();

        let http = HyperliquidHttpClient::new(5);
        let reconciler = CutoverReconciler::new(db.clone(), http.clone());

        // 1. Unreachable first sync must NOT trip startup_cross_margin_swept
        let unreach = reconciler.sync_db_with_hyperliquid().unwrap();
        assert!(!unreach.exchange_reachable);
        assert!(!reconciler
            .startup_cross_margin_swept
            .load(Ordering::Acquire));
        assert!(aa_queried.lock().is_empty());

        // 2. First reachable sync_db_with_hyperliquid() (force_ledger_replay == false) sweeps once
        //    and switches flat isolated BTC 40x -> cross 10x.
        fail_ch.store(false, Ordering::SeqCst);
        let sync1 = reconciler.sync_db_with_hyperliquid().unwrap();
        assert!(sync1.exchange_reachable);
        assert!(reconciler
            .startup_cross_margin_swept
            .load(Ordering::Acquire));
        assert_eq!(*aa_queried.lock(), vec!["BTC".to_string()]);
        assert_eq!(
            *update_lev_calls.lock(),
            vec![json!({
                "type": "updateLeverage",
                "asset": 0,
                "isCross": true,
                "leverage": 10
            })]
        );
        assert!(sync1.details.iter().any(|d| d.contains("BTC-USDC")
            && d.contains("isolated 40x")
            && d.contains("cross 10x")));

        // 3. Subsequent 15s sync_db_with_hyperliquid() skips sweep even if cache is invalidated
        http.invalidate_cross_margin_cache(0);
        aa_queried.lock().clear();
        update_lev_calls.lock().clear();
        let sync2 = reconciler.sync_db_with_hyperliquid().unwrap();
        assert!(sync2.exchange_reachable);
        assert!(aa_queried.lock().is_empty());
        assert!(update_lev_calls.lock().is_empty());
    }

    #[test]
    fn test_s4_reconcile_carry_working_promotion_flat_peer_close_and_dual_flat() {
        use aegis_core::OrderSide;
        use aegis_db::OidUpdate;

        let db = DatabaseManager::new_isolated_test(None).unwrap();
        db.init_schema().unwrap();
        db.set_config_value("carry_leg_emergency_sl_pct", "0.060", None)
            .unwrap();

        let mk_asset = |coin: &str, idx: u32| -> i64 {
            db.upsert_exchange_asset(&aegis_db::AssetUpsertInput {
                raw_symbol_or_coin: coin.to_string(),
                asset_index: idx,
                sz_decimals: 2,
                tick_size: 0.01,
                lot_step_size: 0.01,
                max_leverage: 20.0,
                mark_price: 100.0,
                mid_price: 100.0,
                oracle_price: 100.0,
                funding_rate_hourly: 0.0,
                day_volume_usdc: 20_000_000.0,
                open_interest_usdc: 20_000_000.0,
                prev_day_price: 100.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: true,
            })
            .unwrap()
        };

        let btc_id = mk_asset("BTC", 0);
        let eth_id = mk_asset("ETH", 1);
        let sol_id = mk_asset("SOL", 2);
        let avax_id = mk_asset("AVAX", 3);

        // 1. In-place WORKING carry promotion preserves take_profit_px = 0.0 and places SL trigger only
        let w_btc = db
            .create_working_order(&aegis_db::WorkingOrderInput {
                asset_id: btc_id,
                client_order_id: "v2-cp-0x1-1000-l-1".to_string(),
                side: OrderSide::Long,
                limit_price: 100.0,
                requested_quantity: 5.0,
                reserved_margin_usdc: 500.0,
                portfolio_weight: 0.1,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: 0.1,
                protective_stop_px: 94.0,
                take_profit_px: Some(0.0),
                exchange_order_id: Some("hl-801".to_string()),
                reason: aegis_signals::TRIGGER_CARRY_PAIR.to_string(),
            })
            .unwrap();
        // Also ETH open carry peer (missing SL OID so Phase 3 queues it in tpsl_syncs, then flat BTC leaves ETH open)
        let o_eth = db
            .create_working_order(&aegis_db::WorkingOrderInput {
                asset_id: eth_id,
                client_order_id: "v2-cp-0x1-1000-s-2".to_string(),
                side: OrderSide::Short,
                limit_price: 100.0,
                requested_quantity: 5.0,
                reserved_margin_usdc: 500.0,
                portfolio_weight: -0.1,
                s1_weight_contrib: 0.0,
                s2_weight_contrib: 0.0,
                s3_weight_contrib: -0.1,
                protective_stop_px: 106.0,
                take_profit_px: Some(0.0),
                exchange_order_id: Some("hl-802".to_string()),
                reason: aegis_signals::TRIGGER_CARRY_PAIR.to_string(),
            })
            .unwrap();
        db.promote_working_to_open_with_options(
            o_eth,
            100.0,
            5.0,
            0.1,
            106.0,
            Some(0.0),
            Some("hl-802"),
            "FILLED",
            true,
        )
        .unwrap();

        let step = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let step_srv = Arc::clone(&step);
        let placed_triggers = Arc::new(Mutex::new(Vec::<(u64, String)>::new()));
        let trig_srv = Arc::clone(&placed_triggers);

        let srv = MockHttpServer::start(move |req| {
            if req.path == "/exchange" {
                let mut statuses = Vec::new();
                if let Some(arr) = req
                    .json_body
                    .pointer("/action/orders")
                    .and_then(Value::as_array)
                {
                    for o in arr {
                        let a = o.get("a").and_then(Value::as_u64).unwrap_or(99);
                        if let Some(tpsl) = o.pointer("/t/trigger/tpsl").and_then(Value::as_str) {
                            trig_srv.lock().push((a, tpsl.to_string()));
                            statuses.push(json!({ "waitingForTrigger": { "oid": 55000 + a } }));
                        } else {
                            statuses.push(json!({ "filled": { "totalSz": "5.0", "avgPx": "100.0", "oid": 56000 + a } }));
                        }
                    }
                }
                return MockHttpResponse::ok_json(&json!({
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": statuses } }
                }));
            }
            let cur_step = step_srv.load(std::sync::atomic::Ordering::SeqCst);
            let typ = req
                .json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("");
            match typ {
                "clearinghouseState" => {
                    let asset_positions = match cur_step {
                        // Step 0: BTC filled (promotes w_btc in-place!) and ETH open
                        0 => vec![
                            json!({ "position": { "coin": "BTC", "szi": "5.0", "entryPx": "100.0", "positionValue": "500.0", "unrealizedPnl": "0.0" } }),
                            json!({ "position": { "coin": "ETH", "szi": "-5.0", "entryPx": "100.0", "positionValue": "500.0", "unrealizedPnl": "0.0" } }),
                        ],
                        // Step 1: BTC flat on exchange, ETH still open -> carry_peer_close_ids == [o_eth], Phase 4 prunes ETH!
                        1 => vec![
                            json!({ "position": { "coin": "ETH", "szi": "-5.0", "entryPx": "100.0", "positionValue": "500.0", "unrealizedPnl": "0.0" } }),
                        ],
                        // Step 2: SOL & AVAX dual-leg simultaneous flat -> assetPositions empty -> 0 bogus peer closes!
                        _ => vec![],
                    };
                    MockHttpResponse::ok_json(&json!({
                        "marginSummary": { "accountValue": "10000.0", "totalMarginUsed": "500.0" },
                        "withdrawable": "9500.0",
                        "assetPositions": asset_positions
                    }))
                }
                "userAbstraction" => MockHttpResponse::ok_json(&json!("default")),
                "spotClearinghouseState" => MockHttpResponse::ok_json(&json!({ "balances": [] })),
                "frontendOpenOrders" | "openOrders" | "userFillsByTime" => {
                    MockHttpResponse::ok_json(&json!([]))
                }
                _ => MockHttpResponse::ok_json(&json!([])),
            }
        });

        let wallet = "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23";
        let pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        db.set_config_value("execution_mode", "TESTNET", None)
            .unwrap();
        db.set_config_value("hyperliquid_testnet_url", &srv.base_url(), None)
            .unwrap();
        db.set_config_value("hyperliquid_allowed_hosts", "127.0.0.1", None)
            .unwrap();
        db.set_config_value("wallet_address", wallet, None).unwrap();
        db.set_config_value("private_key", pk, None).unwrap();
        db.set_config_value("enforce_cross_margin_before_entry", "false", None)
            .unwrap();

        let http = HyperliquidHttpClient::new(5);
        let reconciler = CutoverReconciler::new(db.clone(), http);

        // Step 0: In-place WORKING carry promotion preserves take_profit_px == 0.0 and places SL only
        let rep0 = reconciler.sync_db_with_hyperliquid().unwrap();
        assert!(rep0.carry_peer_close_ids.is_empty());
        let btc_pos = db.get_position_by_id(w_btc).unwrap().unwrap();
        assert_eq!(btc_pos.status, "OPEN");
        assert_eq!(btc_pos.take_profit_px, 0.0);
        assert_eq!(btc_pos.take_profit_oid, None);
        assert!((btc_pos.protective_stop_px - 94.0).abs() < 0.05);
        {
            let trigs = placed_triggers.lock();
            assert!(trigs.iter().all(|(_, kind)| kind == "sl"));
            assert!(trigs.iter().any(|(a, kind)| *a == 0 && kind == "sl"));
        }

        // Step 1: Clear ETH SL OID so Phase 3 would queue ETH for Phase 4, then BTC goes flat on exchange!
        db.update_position_tpsl_orders(o_eth, 106.0, OidUpdate::Clear, 0.0, OidUpdate::Clear)
            .unwrap();
        placed_triggers.lock().clear();
        step.store(1, std::sync::atomic::Ordering::SeqCst);

        let rep1 = reconciler.sync_db_with_hyperliquid().unwrap();
        assert_eq!(
            db.get_position_by_id(w_btc).unwrap().unwrap().status,
            "CLOSED"
        );
        assert_eq!(
            db.get_position_by_id(w_btc)
                .unwrap()
                .unwrap()
                .exit_reason
                .as_deref(),
            Some("EXCHANGE_RECONCILED_FLAT")
        );
        assert_eq!(rep1.carry_peer_close_ids, vec![o_eth]);
        assert!(
            placed_triggers.lock().is_empty(),
            "Phase 4 tpsl_syncs must prune carry_peer_close_ids (ETH) before sync_tpsl_unlocked"
        );

        // Close ETH cleanly to prepare Step 2
        db.close_position(o_eth, 100.0, 0.1, "CARRY_PEER_STOPPED")
            .unwrap();

        // Step 2: Simultaneous dual-leg flat -> BOTH close as EXCHANGE_RECONCILED_FLAT with 0 bogus peer closes!
        let mk_open_carry = |aid: i64, coid: &str, side: OrderSide| {
            let pid = db
                .create_working_order(&aegis_db::WorkingOrderInput {
                    asset_id: aid,
                    client_order_id: coid.to_string(),
                    side,
                    limit_price: 100.0,
                    requested_quantity: 4.0,
                    reserved_margin_usdc: 400.0,
                    portfolio_weight: 0.1 * side.sign(),
                    s1_weight_contrib: 0.0,
                    s2_weight_contrib: 0.0,
                    s3_weight_contrib: 0.1 * side.sign(),
                    protective_stop_px: if side == OrderSide::Long { 94.0 } else { 106.0 },
                    take_profit_px: Some(0.0),
                    exchange_order_id: Some(format!("hl-e-{coid}")),
                    reason: aegis_signals::TRIGGER_CARRY_PAIR.to_string(),
                })
                .unwrap();
            db.promote_working_to_open_with_options(
                pid,
                100.0,
                4.0,
                0.1,
                if side == OrderSide::Long { 94.0 } else { 106.0 },
                Some(0.0),
                Some(&format!("hl-e-{coid}")),
                "FILLED",
                true,
            )
            .unwrap();
            pid
        };
        let s_sol = mk_open_carry(sol_id, "v2-cp-2x3-2000-l-1", OrderSide::Long);
        let s_avax = mk_open_carry(avax_id, "v2-cp-2x3-2000-s-2", OrderSide::Short);

        step.store(2, std::sync::atomic::Ordering::SeqCst);
        let rep2 = reconciler.sync_db_with_hyperliquid().unwrap();
        assert!(
            rep2.carry_peer_close_ids.is_empty(),
            "simultaneous dual-leg flat must emit 0 bogus peer closes, got {:?}",
            rep2.carry_peer_close_ids
        );
        assert_eq!(
            db.get_position_by_id(s_sol).unwrap().unwrap().status,
            "CLOSED"
        );
        assert_eq!(
            db.get_position_by_id(s_avax).unwrap().unwrap().status,
            "CLOSED"
        );
    }
}
