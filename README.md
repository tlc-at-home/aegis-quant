# Aegis Quant (`v2.2.1`) — Hyperliquid L1 Four-Sleeve Quantitative Trading Platform

**Aegis Quant v2.2.1** is an autonomous, self-custodial quantitative perpetuals trading platform written in Rust (`2021` edition, Tokio async runtime, Axum REST/SSE web server, and MariaDB 13.0 Rolling / 12.3 LTS InnoDB) for **Hyperliquid L1**.

---

## 1. Architecture Overview

### 1.1 Four-Sleeve Alpha Allocator (`S1 / S2 / S3 / S4`) & Dynamic Portfolio Controls
Capital is allocated dynamically across four complementary sleeves and scaled by the active portfolio `risk_tier`, realized volatility targeting, and switchable beta neutralization:

- **Sleeve 1 — Cross-Sectional Orthogonal Carry & Residual Momentum (`s1_carry_mom_budget = 0.40`)**: Blends BTC-residualized cross-sectional momentum (`s1_momentum_weight = 0.55`, `s1_residual_momentum_enabled = true`) with an orthogonal pure funding carry score (`s1_carry_weight = 0.45`), breadth-gating and range-bottom short protection (`short_bottom_guard_mode`).
- **Sleeve 2 — Breadth-Confirmed Multi-Speed Trend & Live 3s Breakout (`s2_trend_breakout_budget = 0.35`)**: Evaluates EMA trend alignment, 20-bar breakout levels, continuous ATR-normalized trend gap scoring (`s2_continuous_scoring_enabled = true`), and 3-second volume surges gated by macro breadth.
- **Sleeve 3 — Event Reversion & RotationalChop Pairs (`s3_event_reversion_budget = 0.10`)**: Screens perpetuals for extreme funding z-scores (`s3_funding_zscore`), capitulation ATR flushes (`s3_flush_atr_mult`) with green-candle bounce confirmation, and forced-selling 1h open-interest drops (`oi_change_1h_pct <= -0.10` with `flush_atr <= -1.8` and negative funding via `AssetOiHistory`); also manages `CHOP_CARRY_RV_PAIR` relative-value pairs during `RotationalChop`.
- **Sleeve 4 — Delta-Neutral Funding Carry Pairs (`s4_carry_budget = 0.15`, `enable_carry_sleeve = true`)**: Pairs under-priced or negative-funding longs against rich positive-funding shorts (`CARRY_PAIR`) across Tier-1 liquid perps (`carry_min_oi_usdc = 15000000.0`, `carry_min_day_volume_usdc = 2000000.0`, `max_leverage >= 10.0`).
  - Ranks candidates by expected hourly funding (supporting both negative-vs-positive and positive-vs-higher-positive spreads) with `carry_min_spread_bps = 0.75`, `carry_max_pairs = 3`, `carry_max_pair_beta_gap = 0.25`, and `carry_min_hold_edge_mult = 2.0`.
  - Retains active pairs cleanly and exits on spread compression (`carry_spread_compress_exit_ratio = 0.50`), sustained spread inversion (`carry_flip_exit_hours = 2.0`), max hold (`carry_max_hold_hours = 120.0`), fixed basis stop (`carry_sl_pct = 0.018`), or unhedged leg timeout (`carry_unhedged_max_hold_hours = 2.0`).
- **Dynamic Sleeve Allocation (`enable_dynamic_sleeve_allocation = true`)**: Tilts sleeve budgets by trailing 90-day Sharpe ratio shrunk toward static budget priors (`dynamic_sleeve_lookback_days = 90`, `dynamic_sleeve_shrinkage = 0.50`).
- **Switchable Portfolio Beta Neutralization (`enable_beta_neutralization = true`, `beta_neutralization_mode`)**: Parameter-driven across three testable modes: `subspace_projection` (default), `btc_hedge_leg`, and `beta_tilt`.
- **Realized Portfolio Volatility Targeting (`portfolio_vol_target = 0.30`)**: Scales gross portfolio exposure from realized EWMA portfolio return volatility (`compute_portfolio_ewma_vol`), clamped within `[vol_target_min_mult = 0.40, vol_target_max_mult = 1.40]`.

### 1.2 Funding Pipeline, Predictive Forecast & Carry-Aware Execution Gates
- **Causal Funding Ingestion & Backfill**: `upsert_ohlcv_bars` preserves existing non-zero `funding_rate` values when WS/snapshot candles report `0.0`. `MarketWatcher` stamps live funding onto the currently open candle bar, runs throttled 15-minute `fundingHistory` backfills (72h lookback, prioritizing held assets), and caches Hyperliquid `premium` and `predictedFundings`.
- **Predictive Funding Forecast (`enable_funding_forecast_model = true`, `funding_forecast.rs`)**: `compute_funding_ewma` skips unpopulated zero bars (falling back to spot funding), and `forecast_hourly_funding` blends funding EWMA, venue-predicted or clamped premium funding, spot funding, and 1h OI pressure (`oi_change_1h_pct`), validated out-of-sample with `compute_spearman_rank_ic`.
- **Hold-Cost & Settlement Timing Gates**:
  - **Hold-Cost vs Edge Gate (`enable_funding_hold_cost_gate = true`, `expected_directional_hold_hours = 4.0`)**: Rejects fresh directional S1/S2 entries whose expected cumulative adverse funding exceeds `50%` of expected gross edge (`passes_funding_hold_cost_gate`), alongside the hard adverse ceiling `max_adverse_entry_funding_rate_hourly = 0.0003`.
  - **Settlement Entry/Exit Timing**: `funding_entry_timing_enabled = true` defers adverse entries within `funding_entry_defer_window_sec = 900` of `:00 UTC` settlement; `funding_exit_timing_enabled = true` defers favorable-carry non-emergency exits within `funding_exit_defer_window_sec = 900` and accelerates severe adverse closes to immediate IOC.

### 1.3 Risk Tiers, Portfolio Covariance Ceiling, Graduated Drawdown & 1R Partial TP
- **Selectable Risk Tiers (`POST /api/v1/risk-tier`)**: `conservative` (`0.65x`), `standard` (`1.00x`, default seed and fallback default: `max_single_asset_weight = 0.15`, `risk_per_trade_equity_pct = 0.006`, `max_portfolio_heat_pct = 0.08`), `aggressive` (`1.35x`), `extreme` (`1.85x`), and `custom` (`0.10x`–`3.00x`), paired with `take_profit_atr_mult = 3.8`, `take_profit_default_pct = 0.070`, and `breakeven_trigger_r = 0.80`.
- **Capital Sizing Cap & Cutoff Epoch (`risk_capital_cap_usdc`, `risk_capital_cap_updated_at_ms`)**: `live_exchange_equity_usdc` tracks Hyperliquid Perp `marginSummary.accountValue`. Operators can cap sizing equity via `risk_capital_cap_usdc` (`0` disables, `1000.0` default); pre-cap holdings (`opened_at_ms < risk_capital_cap_updated_at_ms`) remain isolated from cap-driven deleveraging while daily drawdown and ruin-halt limits evaluate against **uncapped** wallet equity.
- **30-Day Empirical Covariance Sigma Gate (`max_portfolio_sigma_pct = 0.55`)**: `compute_covariance_matrix_30d` computes trailing 30-day Ledoit-Wolf-shrunk covariance toward `portfolio_risk_correlation = 0.60` while filtering corrupt single-bar price discontinuities (`|ln(r)| > 1.10`). `apply_covariance_sigma_gate` scales down oversized entries, blocks risk-increasing additions at the ceiling, and still permits variance-reducing hedges.
- **Graduated Drawdown State Machine**: Tracks uncapped `drawdown_high_watermark_usdc` with strictly upward-ratcheting tiers (`DrawdownTier`): Tier 0 (`1.0x`), Tier 1 `-5%` (`drawdown_tier1_pct = 0.05`, `0.50x` gross), Tier 2 `-10%` (`drawdown_tier2_pct = 0.10`, `0.25x` gross + freezes weakest rolling-Sharpe sleeve), Tier 3 `-15%` (`max_daily_drawdown_pct = 0.15`, halts new entries), resetting only when uncapped equity reclaims the high-watermark.
- **3x Maintenance-Margin Liquidation Buffer (`min_maintenance_margin_buffer_mult = 3.0`)**: Reconciles `live_exchange_maintenance_margin_usdc`, blocks risk-increasing entries below `3.0x` maintenance margin, and targets highest-maintenance-margin holdings via `AUTO_DELEVERAGE_LIQ_BUFFER`.
- **1R Partial Take-Profit (`partial_tp_1r_enabled = true`, `partial_tp_1r_trigger_r = 1.0`, `partial_tp_1r_fraction = 0.45`)**: Trims `45%` of directional `OPEN` positions once unrealized excursion hits `+1.0R` (`order_audit.reason = 'PARTIAL_TP_1R'`), locks breakeven SL, and trails the runner.

### 1.4 Execution, Walk-Cost Sizing, Native TWAP / Scale Orders & 1:1 Reconciliation
- **Two-Tier Runtime Loops**:
  - **1s Priority Loop**: Monitors `WORKING` Maker Limit Chaser (`Alo`) orders (margin reserved in `reserved_margin_usdc`), promotes fills to `OPEN` (`committed_notional_usdc`), manages Hyperliquid Stop-Limit & Take-Profit-Limit triggers (`protective_stop_oid` & `take_profit_oid`), runs 1R partial TP trims, and ratchets profit-gated trailing stops.
  - **3s Exchange Scanner**: Consumes Hyperliquid 2-connection WebSocket (`Market` + `User`) streams with weight-governed REST fallback across 150+ perpetuals, refreshes OI history and funding feeds, runs S1–S4 evaluation, and dispatches rebalances.
- **Walk-Cost L2 Sizing, Native TWAP & Scale-Order Routing**: `cap_order_notional_by_walk_cost` caps single-shot notional (`walk_cost_impact_coeff_bps = 8.0`) against 15-bps L2 depth so walk cost stays within `50%` of expected edge, routes qualifying orders through native Hyperliquid `twapOrder` / `twapCancel` (`enable_twap_execution = true`, `twap_min_notional_usdc = 50000.0`, `twap_min_depth_fraction = 0.05`, `twap_duration_minutes = 15`, `twap_randomize = true`), and splits qualifying passive S2 entries across laddered post-only `Alo` scale orders (`enable_scale_order_entries = true`) with multi-rung protection and batch cancellation.
- **Hyperliquid 6-Tier Fee Schedule & Maker Rebates**: `fee_tier` (`wood` default, `bronze`, `silver`, `gold`, `platinum`, `diamond`, or `custom`) applies Hyperliquid's 14-day weighted volume perp schedule (`1.5/4.5` down to `0.0/2.6` bps maker/taker), alongside `0.1-0.3 bps` passive maker rebates via `maker_rebate_bps` (or `backtest_maker_volume_share_pct` in backtests; live `userFees` sync preserves signed negative `live_exchange_maker_fee_bps` rebates).
- **1:1 Reconciliation (`aegis-quant cutover` / `POST /api/v1/reconcile`)**: Reconciles `clearinghouseState`, `frontendOpenOrders`/`openOrders`, `userFillsByTime`, and `userFunding` (`cumFunding.sinceOpen`), preserving true `opened_at_ms`, funding attribution, multi-IOC close-epoch aggregation, opening+closing fees, and local `order_audit` history.

---

## 2. Persistence: MariaDB 13.0 Rolling, 7 First-Class SQL Views & Derived `v_assets_sleeve_s4`

Defined in [`sql/schema_v2_mariadb.sql`](sql/schema_v2_mariadb.sql):

- **11 InnoDB Tables** (`DECIMAL` money/price/qty precision, `CHECK` constraints, and foreign keys; zero SQL DDL changes between `v2.1` and `v2.2`):
  1. `system_config` — Runtime config & Fernet (`AES-128-CBC + HMAC-SHA256`) encrypted secrets
  2. `exchange_assets` — 150+ Hyperliquid perpetual instruments (`BTC-USDC`, `SOL-USDC`, `kPEPE-USDC`, etc.)
  3. `asset_cooldowns` — Post-stop, manual close, volatility shock, and churn-guard blocks
  4. `ohlcv_bars` — 1m–1d candle history (10 supported Hyperliquid timeframes; `upsert_ohlcv_bars` preserves non-zero `funding_rate` backfill values)
  5. `sleeve_signals` — Per-asset S1/S2/S3/S4 scores, target weights, and event triggers (`CARRY_PAIR` carries S4 weights cleanly without altering S3 attribution)
  6. `positions` — Unified `WORKING`, `OPEN`, `CLOSED`, `CANCELLED` lifecycle & SL/TP OIDs
  7. `order_audit` — 1s Maker Limit Chaser state-transition and `PARTIAL_TP_1R` audit trail (`ON DELETE SET NULL`)
  8. `portfolio_snapshots` — Equity (`total_equity_usdc` & `uncapped_equity_usdc`), cash, reserved/committed capital, leverage, and sleeve attribution curve
  9. `telemetry_logs` — Secret-redacted operational logs
  10. `alert_queue` — Persistent Telegram/Discord retry queue (`PENDING`, `DISPATCHING`, `PARTIAL`, `DELIVERED`, `SKIPPED`, `FAILED`)
  11. `funding_events` — Reconciled Hyperliquid per-event funding ledger for windowed open-position PnL attribution
- **7 First-Class SQL Views** (`views_healthy_count == 7`):
  1. `v_assets_held` — Active `OPEN` positions with mark, signed SL/TP distances, and sleeve weights
  2. `v_assets_ordered` — Active `WORKING` orders with reserved margin and side-aware mid distance (bps)
  3. `v_assets_in_cooldown` — Currently active cooldown blocks and remaining seconds
  4. `v_assets_sleeve_s1` — Sleeve 1 carry-momentum rankings
  5. `v_assets_sleeve_s2` — Sleeve 2 trend & breakout rankings
  6. `v_assets_sleeve_s3` — Sleeve 3 event-reversion rankings (excludes `CARRY_PAIR` weights and triggers)
  7. `v_priority_watchlist` — Deduplicated 1s surveillance universe
- **Derived Sleeve 4 Query (`v_assets_sleeve_s4`)**:
  - `DatabaseManager::get_sleeve_s4_view()` in `crates/aegis-db/src/views_repo.rs` queries `sleeve_signals` + `exchange_assets` with parameterized live `carry_min_oi_usdc` and `carry_min_day_volume_usdc` bounds to power `DashboardPayload.v_assets_sleeve_s4` and `s4_gross_weight` in the Web UI while keeping the 7-view zero-DDL upgrade contract intact.

---

## 3. 11-Crate Workspace Layout (`crates/*`)

| Crate | Responsibility |
| --- | --- |
| `crates/aegis-core` | Domain models, `RiskTier`/`ExecutionMode`/`AlertProvider`, Hyperliquid symbol normalization (`kPEPE`), UTC helpers, shared indicators/HL parsers, secret redaction, `v2.2` config validation bounds, and `IMMUTABLE_SECURITY_CONFIG_KEYS` |
| `crates/aegis-db` | MariaDB connection pool (`AEGIS_DB_URL` required; isolated test DB helper), schema/index migrations, Fernet vault (`0600` keyfile / `LoadCredential`), transactional position FSM, non-zero `funding_rate` preservation + backfill helpers, 7 SQL View queries + parameterized `get_sleeve_s4_view()`, 5-query cached multi-horizon PnL, and batched retention pruning |
| `crates/aegis-signals` | S1 orthogonal carry & BTC-residual momentum (`carry_momentum.rs`), S2 continuous trend-breakout (`trend_breakout.rs`), S3 event-reversion with `-10%` 1h OI-drop detection (`event_reversion.rs`), S4 delta-neutral funding carry pairs (`carry_sleeve.rs`), predictive funding forecast (`funding_forecast.rs`), `RotationalChop` RV pairs (`chop_carry_rv.rs`), `AssetOiHistory` (`features.rs`), liquidity quality filters (`liquidity.rs`), breadth gate (`breadth.rs`), and multi-sleeve allocator with switchable `BetaNeutralizationMode`, realized EWMA vol target, and dynamic 90d Sharpe budgets (`allocator.rs`, `engine.rs`) |
| `crates/aegis-risk` | Portfolio ledger evaluation, conservative-to-extreme leverage caps, per-asset leverage caps, risk-parity sizing, ruin halt, carry basis stop (`for_carry_pair()`), 30d Ledoit-Wolf empirical covariance matrix & sigma cap (`|ln(r)| <= 1.10` outlier filter), graduated drawdown state machine (`DrawdownTier`), profit-gated trailing SL/TP + stagnation stop, and 1R partial take-profit evaluation |
| `crates/aegis-alerts` | HTML Telegram & Markdown Discord formatters (`allowed_mentions` disabled), safe HTML truncation, atomic `FOR UPDATE SKIP LOCKED` queue claiming, per-channel `PARTIAL` retry, and bounded 5-minute dedup |
| `crates/aegis-execution` | Hyperliquid EIP-712/MsgPack signing (`TwapWire`/`twapOrder`/`twapCancel` and passive scale wires), lease-backed nonces, 2-conn WebSocket manager + weight-governed HTTP client (`predictedFundings`, `fundingHistory`), 3s scanner + 15m causal funding backfill, 1s priority monitor & ALO order chaser, walk-cost L2 sizing (`estimate_walk_cost_bps`, `cap_order_notional_by_walk_cost`), funding-aware entry/exit timing & hold-cost gates, 3x maintenance-margin `AUTO_DELEVERAGE_LIQ_BUFFER`, 1R partial TP trims, Stop-Limit/TP-Limit trigger manager, and 1:1 exchange reconciler |
| `crates/aegis-backtest` | Isolated walk-forward multi-sleeve simulator supporting synthetic, `--source mainnet`, and causal `--source db` historical datasets with depth-impact slippage, latency drift, queue partial fills, live parity gates, Deflated Sharpe Ratio (`compute_deflated_sharpe_ratio`), survivorship warnings, S1–S4 fee/funding attribution, and multi-mode comparison runners |
| `crates/aegis-telemetry` | Tracing subscriber and dedicated non-blocking OS-thread batch telemetry writer |
| `crates/aegis-web` | Axum REST API, shared 1.5s `tokio::sync::watch` SSE broadcaster, loopback-by-default bearer/cookie auth, trusted proxy CIDR allowlist, strict CSP (`script-src 'self'`, `style-src 'self'`), CSRF Origin/Host protection, ETag static assets, modular Obsidian UI (`web/static/js/`) featuring the Sleeve 4 tab, drawdown-tier & maintenance-margin telemetry, and `beta_neutralization_mode` selector |
| `crates/aegis-cli` | `aegis-quant` binary orchestrating daemon lifecycle (`SIGINT`/`SIGTERM` graceful shutdown + hourly retention pruning), DB init/backup/prune/key-migration, cutover, alerts, `config sync-roadmap`, multi-suite backtest CLI (`--cost-stress-suite`, `--capacity-curve`, `--compare-carry`, `--beta-mode`, `--compare-beta-modes`), and status |
| `crates/aegis-test-support` | Shared loopback mock HTTP and WebSocket servers for deterministic integration testing |

---

## 4. Build, CLI Flags, Backtest Suites & Web API

### 4.1 Build
Pass `CARGO_TARGET_DIR="$PWD/target"` when compiling locally so build artifacts do not fill `/tmp` tmpfs:
```bash
CARGO_TARGET_DIR="$PWD/target" cargo build --release --workspace --locked
cp target/release/aegis-quant bin/aegis-quant
```

### 4.2 `aegis-quant` Global Flags & Subcommands
Global options:
- `--db <PATH>` (alias `--db-path <PATH>`): Path anchor for `.aegis_master_key` and optional legacy SQLite migration; MariaDB DSN is configured via `AEGIS_DB_URL`
- `--json`: Emit machine-readable JSON output
- `--once`: Run a single 3s scan + 1s priority tick + signal cycle and exit
- `--host <IP>` / `--port <PORT>`: WebUI bind address and port (default `127.0.0.1:8000`)
- `--allow-remote-bind`: Permit non-loopback WebUI binding (e.g. `0.0.0.0`)
- `--no-web`: Run trading daemon without embedded WebUI server

Subcommands:
```bash
# Start unified daemon (1s Priority + 3s Scanner + Hourly Retention Prune + WebUI on :8000; default command)
./bin/aegis-quant run --host 127.0.0.1 --port 8000

# Read-only DB status / help (does not mutate MariaDB)
./bin/aegis-quant db

# Generate Fernet key, initialize schema + auto-provision encrypted web_api_token, migrate SQLite, prune, or snapshot
./bin/aegis-quant db --generate-key
./bin/aegis-quant db --init --migrate
./bin/aegis-quant db --init --force --confirm-destructive-reset   # Interactive TTY prompts for `DROP <db_name>`
./bin/aegis-quant db --prune
./bin/aegis-quant db --migrate-legacy-key
./bin/aegis-quant db --backup

# Compare or apply non-secret v2.2.1 strategy defaults in system_config (defaults to --dry-run)
./bin/aegis-quant config sync-roadmap --dry-run
./bin/aegis-quant config sync-roadmap --apply

# Run 1:1 Hyperliquid reconciliation, seed perp universe & signals
./bin/aegis-quant cutover
./bin/aegis-quant cutover --close-legacy

# Read-only alert_queue summary vs live formatted HTML test card
./bin/aegis-quant alert
./bin/aegis-quant alert --test

# Multi-sleeve walk-forward backtest (synthetic, persisted MariaDB, or Mainnet API history)
./bin/aegis-quant backtest --days 365
./bin/aegis-quant backtest --days 365 --source db --timeframe 1h
./bin/aegis-quant backtest --days 730 --source mainnet --timeframe 4h --cost-stress-suite --trials 12
./bin/aegis-quant backtest --days 730 --source mainnet --fee-tier platinum --maker-volume-share-pct 3.0
./bin/aegis-quant backtest --days 365 --source mainnet --capacity-curve
./bin/aegis-quant backtest --days 730 --source mainnet --compare-carry
./bin/aegis-quant backtest --days 365 --source mainnet --compare-beta-modes
./bin/aegis-quant backtest --days 365 --beta-mode btc_hedge_leg --walk-forward-folds 4
./bin/aegis-quant backtest --days 365 --sensitivity-grid

# Print live MariaDB health, 7 SQL Views counts & snapshot status
./bin/aegis-quant status --json
```

### 4.3 Web Dashboard & REST/SSE API (`crates/aegis-web`)
- **UI (`web/static/{index.html,styles.css,app.js,js/*.js}`)**: Modular vanilla ES modules (`script-src 'self'`), zero `innerHTML` or inline `style=` attributes (`style-src 'self'; style-src-attr 'none'`), local browser timestamps, Sleeve 4 Carry Pairs tab (`v_assets_sleeve_s4`), drawdown tier and maintenance-margin buffer readouts, `fee_tier` and `beta_neutralization_mode` dropdowns in Config, confirmation prompts on position/order closes, active `v_assets_in_cooldown` blocks, MariaDB outage & surveillance alert banners, uncapped vs capped equity comparison, and bearer login modal on `401`/`auth_expired`.
- **Unauthenticated Probe**: `GET /api/v1/health` (returns HTTP `503 Service Unavailable` with sanitized correlation ID if MariaDB ping/query fails).
- **Authentication (Loopback Auth-by-Default)**: `POST /api/v1/auth/login` (exchanges `web_api_token` for `HttpOnly; SameSite=Strict` `aegis_session` cookie) and `POST /api/v1/auth/logout`. Authentication is required on **all** `/api/v1/*` routes (`GET` and `POST`, except `/api/v1/health` and `/api/v1/auth/login`) **including on `127.0.0.1` loopback**, unless explicitly disabled via DB-immutable `web_auth_enabled=false`. `aegis-quant db --init` auto-provisions a random 32-byte Fernet-encrypted `web_api_token` if unset/empty and displays it once during provisioning (never logged in steady-state daemon runs). Forwarded proxy headers (`X-Forwarded-For`, `X-Forwarded-Proto`) are accepted right-to-left only from `web_trusted_proxies` CIDRs.
- **Read & Stream Endpoints**: `GET /api/v1/dashboard`, `GET /api/v1/state`, `GET /api/v1/stream` (shared 1.5s `watch` SSE broadcaster with continuous session re-validation). Payloads include `v_assets_sleeve_s4`, `s4_gross_weight`, `drawdown_breaker`, `maintenance_margin_usdc`, `maintenance_margin_buffer_x`, and `beta_neutralization_mode`.
- **Mutating Endpoints (CSRF `Origin`/`Referer` vs `Host` enforced)**: `POST /api/v1/run-mode` (5-state Operator Run-Mode & Kill-Switch: `ACTIVE`, `DRAIN`, `PAUSED`, `HALTED`, `STANDBY`), `POST /api/v1/risk-tier`, `POST /api/v1/config` (typed bounds & key validation), `POST /api/v1/alerts/test`, `POST /api/v1/positions/close`, `POST /api/v1/reconcile`, `POST /api/v1/vault/inspect`, `POST /api/v1/vault/sync`.

---

## 5. Production Deployment, Upgrades, Hyperliquid Wallet & Security (`deploy/`)

### 5.1 Database DSN, MariaDB 13.0 Configuration & VM Upgrades
- **`AEGIS_DB_URL` Requirement**: Compiled binaries and deployment scripts contain zero hardcoded default database credentials. Production requires `AEGIS_DB_URL` (loaded from `0600 root:root` `/etc/aegis-quant.env` or `$CREDENTIALS_DIRECTORY/aegis_db_url`). Automated tests use `AEGIS_TEST_DB_URL` (falling back to `AEGIS_DB_URL`) for isolated `aegis_quant_test_*` databases.
- [`deploy/99-aegis-mariadb.cnf`](deploy/99-aegis-mariadb.cnf): Binds MariaDB to `127.0.0.1`, enforces `default_time_zone = '+00:00'`, **`innodb_flush_log_at_trx_commit = 1`** (full per-transaction ACID durability), **`innodb_log_file_size = 256M`** (MariaDB 10.9–13.0.2's active dynamically-resizeable redo-log variable; note `innodb_redo_log_size` does not exist in MariaDB 13.0.2 and `innodb_redo_log_capacity` applies only to Oracle MySQL 8), and `innodb_lock_wait_timeout = 10`.
- [`deploy/aegis-quant.service`](deploy/aegis-quant.service): Hardened `systemd` unit loading `AEGIS_DB_URL` from `0600` `/etc/aegis-quant.env`, `LoadCredential=aegis_master_key:...`, `ProtectClock=true`, `ProtectKernelLogs=true`, `SystemCallFilter=@system-service`, and socket-only MariaDB access (`-/var/lib/mysql/mysql.sock`).
- [`deploy/bootstrap_vm.sh`](deploy/bootstrap_vm.sh): Automates `chronyd`, `firewalld`, Btrfs `chattr +C /var/lib/mysql`, GPG-verified MariaDB installation (`gpgcheck=1`, `repo_gpgcheck=1`, verified MariaDB signing key fingerprint `177F4010FE56CA3336300305F1656F24C74CD1D8`), `LimitNOFILE=65536`, 36-char CSPRNG DB password in `0600` `/etc/aegis-quant.env`, least-privilege `aegis_quant.*` grants (no `DROP`, `SUPER`, `FILE`, `PROCESS`, or wildcard test grants unless `--enable-dev-test-grants`), daily compressed `mariadb-dump` timer (`aegis-mariadb-backup.timer`), and `aegis-quant.service` verification.
- [`deploy/upgrade_vm.sh`](deploy/upgrade_vm.sh): Automates safe in-place upgrades (`sudo deploy/upgrade_vm.sh [branch-or-ref] [--sync-config]`), resolving the default branch dynamically from `origin/HEAD` (falling back to `v2.2`), building a locked release binary on build hosts (with SELinux `bin_t` labeling), creating timestamped backups (`/home/fedora/aegis/bin/aegis-quant.bak.<UTC>` alongside `aegis-quant.prev`), optionally syncing non-secret `v2.2.1` defaults via `--sync-config` (`db --init`, `config sync-roadmap --dry-run`, `config sync-roadmap --apply`), restarting `aegis-quant.service`, and verifying `/api/v1/health` (up to 30s) plus `status --json` (`views_healthy_count == 7` and active `risk_tier`). On minimal runtime-only VMs without `rustc`/`cargo`, deploy a locally built locked release binary over SSH to `/home/fedora/aegis/bin/aegis-quant` with `chcon -t bin_t`.
- **Branch Protection (`~DEFAULT_BRANCH`)**: Protect `~DEFAULT_BRANCH` using a GitHub repository ruleset requiring pull requests and the `rust-test-and-build` CI check from [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

### 5.2 Hyperliquid API Agent Wallet & Monitoring-Only Vault Configuration
- **Trade-Only API Agent Wallet Setup & Expiry Best Practice**:
  1. Keep your master Hyperliquid L1 account (`wallet_address`) cold; approve a dedicated **Trade-Only API Agent Wallet** on Hyperliquid under `More -> API` (`hyperliquid_agent_address`).
  2. Store **only the Trade-Only API Agent private key** in `system_config.private_key` (Fernet-encrypted); never store a withdrawal-capable master private key on the trading host.
  3. Hyperliquid API agent approvals carry an expiration window (up to 180 days). Rotate and re-register a fresh agent wallet before expiration; Aegis Quant queries `extraAgents` at startup and raises a warning if the active signer is unregistered or expires within 7 days.
- **Monitoring-Only `hyperliquid_vault_address`**:
  - `hyperliquid_vault_address` (alongside `vault_role`, `vault_target_allocation_pct`, and `vault_profit_sweep_threshold_usdc`) is strictly **monitoring-only**: all live trading `/exchange` payloads always set `vaultAddress: null`, and vault deposits remain informational and segregated from perp sizing margin (`live_exchange_equity_usdc`).

---

## 6. Verification

```bash
CARGO_TARGET_DIR="$PWD/target" cargo fmt --all -- --check
CARGO_TARGET_DIR="$PWD/target" cargo clippy --workspace --all-targets --locked -- -D warnings
AEGIS_TEST_DB_URL="mysql://user:pass@127.0.0.1:3306/aegis_quant" \
  AEGIS_DB_URL="mysql://user:pass@127.0.0.1:3306/aegis_quant" \
  CARGO_TARGET_DIR="$PWD/target" cargo test --workspace --locked -- --test-threads=4
bash -n deploy/bootstrap_vm.sh
bash -n deploy/upgrade_vm.sh
node --check web/static/app.js
for f in web/static/js/*.js; do node --input-type=module --check < "$f"; done
mariadbd --defaults-file=deploy/99-aegis-mariadb.cnf --verbose --help >/dev/null
```
