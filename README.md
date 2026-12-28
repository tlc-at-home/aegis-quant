<p align="left">
  <img src="web/static/assets/aegis-icon-192.png" alt="Aegis Quant" width="72" height="72" />
</p>

# Aegis Quant (`v3.2.0` / Release `v3.2.4`) — Hyperliquid L1 Five-Sleeve Quantitative Trading Platform

**Aegis Quant** is an autonomous, self-custodial quantitative perpetuals trading platform written in Rust (`2021` edition, Tokio async runtime, Axum REST/SSE web server, and MariaDB `13.2` OCI / `13.0` Rolling / `12.3` LTS InnoDB) for **Hyperliquid L1** (native crypto perps and opt-in HIP-3 `xyz` TradFi perps).

- **Platform binary version (`Cargo.toml` / `PLATFORM_VERSION`):** `3.2.0`
- **Latest GitHub Release tag:** [`v3.2.4`](https://github.com/tlc-at-home/aegis-quant/releases/tag/v3.2.4) (prebuilt `almalinux:8` `aarch64`/`x86_64` tarballs with `GLIBC <= 2.28`; `v3.2.1`–`v3.2.4` were OCI packaging, CI pipeline, docs, and deploy-script releases without bumping `Cargo.toml`)
- **Documentation:** [CHANGELOG.md](CHANGELOG.md) · [docs/V3_PAPER_MAINNET_TRIAL.md](docs/V3_PAPER_MAINNET_TRIAL.md) · [docs/OCI_LIVE_DEPLOYMENT.md](docs/OCI_LIVE_DEPLOYMENT.md) · [PLAN_V2.md](PLAN_V2.md) (historical `v2.0`–`v2.2` spec)

---

## 1. Architecture Overview

### 1.1 Five-Sleeve Alpha Allocator (`S1–S5`), Correlation Anti-Clustering & Strategy Profiles
Capital allocates dynamically across five modular sleeves, scaled by active `risk_tier`, realized volatility targeting, causal pairwise correlation anti-clustering, and switchable beta neutralization. Existing `v2.2.2` defaults remain intact in `default_v2_system_config_seeds()` so live databases never alter behavior silently on upgrade.

- **Sleeve 1 — Cross-Sectional Orthogonal Carry & Multi-Horizon Momentum (`s1_carry_mom_budget`)**: Blends cross-sectional momentum with an orthogonal funding carry score (`s1_momentum_weight`, `s1_carry_weight`, `s1_residual_momentum_enabled`) and supports three selectable momentum horizons via `s1_momentum_horizon_mode`:
  - `fast` (default): Legacy `1d / 3d / 7d` horizons.
  - `medium`: Horizon-volatility-scaled `7d / 14d / 21d` trend horizons (`42 / 84 / 126` `4h` bars; validated in `v3-meds1-diversified`).
  - `blend`: Intermediate `3d / 7d / 21d` horizons.
- **Sleeve 2 — Breadth-Confirmed Multi-Speed Trend & Live 3s Breakout (`s2_trend_breakout_budget`)**: Evaluates EMA trend alignment, 20-bar breakout levels, continuous ATR-normalized trend gap scoring (`s2_continuous_scoring_enabled = true`), and 3-second volume surges gated by macro breadth.
- **Sleeve 3 — Event Reversion & `RotationalChop` Pairs (`s3_event_reversion_budget`)**: Screens perpetuals for extreme funding z-scores (`s3_funding_zscore`), capitulation ATR flushes (`s3_flush_atr_mult`) with green-candle bounce confirmation, and forced-selling 1h open-interest drops (`oi_change_1h_pct <= -0.10` with `flush_atr <= -1.8` and negative funding via `AssetOiHistory`); also manages `CHOP_CARRY_RV_PAIR` relative-value pairs during `RotationalChop`. `CAPITULATION_FLUSH` entry priority boosts and `ChaseToIoc` taker escalation are gated on `|w_s3_event_reversion| > 1e-6`, keeping S1 entries `MakerOnly` when S3 is disabled (`0.00`).
- **Sleeve 4 — Delta-Neutral Funding Carry Pairs (`s4_carry_budget`, `enable_carry_sleeve`)**: Pairs under-priced or negative-funding longs against rich positive-funding shorts (`CARRY_PAIR`) across Tier-1 liquid perps (`carry_min_oi_usdc = 15000000.0`, `carry_min_day_volume_usdc = 2000000.0`, `max_leverage >= 10.0`).
  - Enforces two-tier pair-spread stops (`carry_pair_sl_pct = 0.030`, `carry_leg_emergency_sl_pct = 0.060`), atomic pair entry/exit, pre-signal unhedged cleanup (`carry_unhedged_max_hold_hours = 2.0`), zero `take_profit_px` preservation, and optional trailing pairwise correlation gating (`carry_min_pair_correlation`, `0.0` default; `0.65` in `v3-meds1-multi-sleeve`) alongside `carry_max_pair_beta_gap = 0.25`.
- **Sleeve 5 — Opt-In HIP-3 `xyz` TradFi Sleeve (`enable_hip3_xyz_tradfi = false`)**: Trades TradeXYZ (`hip3_tradfi_dex_name = "xyz"`) TradFi perpetuals (`xyz:NVDA`, `xyz:SP500`, `xyz:BRENTOIL`, `xyz:EUR`, etc.) isolated from crypto sleeves (`event_trigger = 'TRADFI_REV_CARRY'`).
  - Defaults to `tradfi_signal_mode = "trend_carry"` (selectable: `trend_carry`, `pullback_carry`, `reversion_carry`), blending 1-day mean reversion (`tradfi_reversion_weight = 0.45`), 24-hour expected funding carry (`tradfi_carry_weight = 0.30`), and 7-day trend (`tradfi_trend_7d_weight = 0.25`) with `s5_tradfi_budget = 0.20` and `tradfi_max_positions = 4`.
  - Adds 21 zero-DDL `tradfi_*` controls (`v3.1.0`), including dedicated stops/TPs (`tradfi_stop_atr_mult = 5.0`, `tradfi_stop_default_pct = 0.080`, `tradfi_min_stop_pct = 0.0025`, `tradfi_tp_atr_mult = 12.0`, `tradfi_tp_default_pct = 0.250`, `tradfi_breakeven_trigger_r = 1.50`), entry/hold thresholds (`tradfi_entry_min_composite = 0.20`, `tradfi_hold_min_composite = 0.06`, `tradfi_shock_veto_atr = 2.25`, `tradfi_sizing_vol_floor = 0.15`, `tradfi_max_single_weight = 0.06`, `tradfi_min_edge_to_cost_mult = 2.5`), weekend entry blocking (`tradfi_block_weekend_entries = true`), `tradfi_signal_exit_confirm_bars = 2`, `tradfi_stop_out_cooldown_sec = 14400`, and a per-sleeve 7-day / `5%` drawdown brake (`tradfi_sleeve_max_drawdown_pct = 0.05`).
  - Uses TradFi liquidity and ATR floors (`tradfi_min_raw_atr_bps = 12.0` vs crypto `35.0`, `tradfi_min_day_volume_usdc = 500000.0`, `tradfi_min_open_interest_usdc = 15000000.0`), allows negative BTC beta (`[-2.00, 2.80]`, `0.25` fallback), isolates `xyz:*` assets from crypto macro breadth, Tier 1/2 drawdown scaling, Tier 2 weakest-sleeve freeze, 30d covariance sigma checks, and funding hold-cost gating, partitions portfolio heat across crypto vs TradFi, and bypasses crypto directional gates while respecting single-asset, gross leverage, cooldown, and correlation-cluster caps.
- **Causal 30-Day Pairwise Correlation Anti-Clustering (`crates/aegis-signals/src/correlation.rs`)**: Refreshes causal trailing log-return correlations daily (with outlier filtering and `< 60`-bar shrinkage) to cap fresh same-direction entries per correlated cluster (`corr_cluster_max_corr_threshold`, `corr_cluster_max_same_side = 2`, `corr_cluster_lookback_days = 30`) without force-closing held positions; optionally applies smooth inverse-sqrt cluster weight scaling (`enable_correlation_cluster_diversification`, `corr_cluster_strength`, `corr_cluster_power`).
- **First-Class Strategy Profiles (`StrategyProfile`)**: Activate validated parameter sets consistently across live/paper MariaDB (`aegis-quant config apply-profile`) and backtests (`aegis-quant backtest --profile`):
  - `v3-meds1-diversified` (**Primary Recommended Profile**; alias `MedS1_pos6_cap75_k2`): Medium-horizon S1 (`7d/14d/21d`), 30d correlation cap (`rho >= 0.75`, `k = 2`), 6 slots (`max_single_asset_weight = 0.18`), uncapped trend runners (`v3.0.0`: `+89.83%`, `Sharpe +2.76`, `OOS +48.97%` on Native-30; `+69.77%`, `OOS +48.88%` on Native-40; `v3.2.0` `$5M` OI + `15%` BE cap: `+57.63%`, `SR 1.85`, `MaxDD 9.88%`, `6/6` WF OOS `+29.67%`).
  - `v3-meds1-multi-sleeve`: Medium-horizon S1 (`0.80`) + S2 (`0.20`) + S4 carry (`0.15`, `carry_min_pair_correlation = 0.65`), 8 slots, `max_single_asset_weight = 0.15`.
  - `v3-meds1-with-xyz` (**Validated Combined Crypto + HIP-3 `xyz` Profile, `C62 Opt1`**): Extends `v3-meds1-diversified` with Sleeve 5 HIP-3 `xyz` `trend_carry` (`enable_hip3_xyz_tradfi = true`, `s1_carry_mom_budget = 0.88`, `s5_tradfi_budget = 0.12`, `tradfi_max_positions = 3`, `max_open_positions = 6`, `max_single_asset_weight = 0.18`, `tradfi_min_open_interest_usdc = 15000000.0` default, 7d/5% S5 drawdown brake). In `v3.1.0` benchmarks: `+46.02%`, `SR 1.75`, `MaxDD 10.56%`, `OOS +40.71%`, `MeanSR 1.46`; in `v3.2.0` (`$5M` crypto OI + `15%` BE cap, Candidate A winner): **`+51.62%`**, **`SR 1.80`**, **`MaxDD 9.45%`**, `PF 1.35`, `2x +42.12%` / `3x +43.08%`, **`6-fold WF OOS +43.54%`**, **`MeanSR 1.90`**, **`WorstDD 7.77%`** (`5/6` wins).
  - `v2-legacy`: Conservative `v2.2.2` four-sleeve defaults.
- **Dynamic Sleeve Allocation, Beta Neutralization & Realized Volatility Targeting**: Tilts sleeve budgets by trailing 90-day Sharpe ratio (`enable_dynamic_sleeve_allocation`), supports three `beta_neutralization_mode` options (`subspace_projection`, `btc_hedge_leg`, `beta_tilt`), and targets realized EWMA volatility (`portfolio_vol_target = 0.30`, clamped `[0.40, 1.40]`).

### 1.2 Funding Pipeline, Predictive Forecast & Carry-Aware Execution Gates
- **Causal Funding Ingestion & Backfill**: `upsert_ohlcv_bars` preserves non-zero `funding_rate` values when WS/snapshot candles report `0.0`. `MarketWatcher` stamps live funding onto the open bar, runs 15-minute `fundingHistory` backfills (72h lookback, prioritizing held assets), and caches Hyperliquid `premium` and `predictedFundings`.
- **Predictive Funding Forecast (`enable_funding_forecast_model = true`, `funding_forecast.rs`)**: Blends normalized funding EWMA, venue-predicted or clamped premium funding, spot funding, and 1h OI pressure (`oi_change_1h_pct`), with isolated unshrunk forecasts for Sleeve 4 carry legs.
- **Hold-Cost & Settlement Timing Gates**: Blocks fresh directional S1/S2 entries when expected cumulative adverse funding exceeds `50%` of gross edge (`enable_funding_hold_cost_gate = true`, `expected_directional_hold_hours = 4.0`, hard cap `max_adverse_entry_funding_rate_hourly = 0.0003`), defers adverse entries near `:00 UTC` settlement (`funding_entry_timing_enabled`), and defers favorable-carry non-emergency exits (`funding_exit_timing_enabled`).

### 1.3 Risk Tiers, Portfolio Covariance Ceiling, Graduated Drawdown & 1R Partial TP
- **Selectable Risk Tiers (`POST /api/v1/risk-tier`)**: `conservative` (`0.65x`), `standard` (`1.00x` default), `aggressive` (`1.35x`), `extreme` (`1.85x`), and `custom` (`0.10x`–`3.00x`).
- **Capital Sizing Cap & Cutoff Epoch (`risk_capital_cap_usdc`, `risk_capital_cap_updated_at_ms`)**: Caps sizing equity (`0.0` disables, `1000.0` default) while isolating pre-cap holdings from cap-driven deleveraging and evaluating drawdown/ruin limits on uncapped equity.
- **30-Day Empirical Covariance Sigma Gate (`max_portfolio_sigma_pct = 0.55`)**: Uses Ledoit-Wolf shrinkage with single-bar price discontinuity filtering (`|ln(r)| > 1.10`) to scale oversized entries, block risk-increasing adds at the ceiling, and allow variance-reducing hedges.
- **Graduated Drawdown State Machine & S5 Brake**: Ratchets crypto gross exposure across Tier 0 (`1.0x`), Tier 1 `-5%` (`0.50x`), Tier 2 `-10%` (`0.25x` + freezes weakest rolling-Sharpe crypto sleeve), and Tier 3 `-15%` (halts new entries), resetting only on new uncapped equity highs. Sleeve 5 TradFi is isolated from Tier 1/2 scaling and weakest-sleeve freezing, and uses its own 7-day / `5%` drawdown circuit breaker (`tradfi_sleeve_max_drawdown_pct = 0.05`) while still obeying Tier 3, 24h DD halt, and `RUIN_HALT`.
- **3x Maintenance-Margin Liquidation Buffer & 1R Partial TP**: Enforces `min_maintenance_margin_buffer_mult = 3.0` (`AUTO_DELEVERAGE_LIQ_BUFFER`) and optional `+1.0R` partial take-profit trims (`partial_tp_1r_enabled`).
- **Liquidity Floor, Breakeven Cap, Causal Chop Profit-Lock & Signal-First Catastrophe Stop (`v3.2.0`)**:
  - Mainnet crypto core eligibility defaults to `$5M` open interest (`core_min_open_interest_usdc = 5000000.0`; Testnet remains `50000.0`), and breakeven ratchets cap at `15%` of entry price (`breakeven_trigger_max_pct = 0.15`, bounds `0.0..=0.25`).
  - **Opt-In Chop-Regime Profit-Lock Ratchet** (`chop_profit_lock_enabled = false`, `chop_profit_lock_mfe_pct = 0.10`, `chop_profit_lock_pullback_ratio = 0.40`, `chop_profit_lock_min_floor_pct = 0.02`): Causally locks crypto gains in `DEFENSIVE_CHOP` / `NEUTRAL_ROTATION` once MFE clears threshold, strictly isolated from S4 carry pairs and S5 TradFi.
  - **Opt-In Signal-First Catastrophe Stop** (`signal_first_catastrophe_stop_enabled = false`, `catastrophe_stop_pct = 0.30`): Decouples initial exchange-native crypto stop placement to a hard catastrophe floor while preserving canonical ATR `entry_r0` for take-profit, Chandelier trailing, breakeven ratchets, and portfolio heat (isolated from S4/S5).

### 1.4 Execution, Live Read-Only Mainnet `PAPER` Mode, Multi-DEX Ingestion & Dynamic `4h` Lookback
- **Two-Tier Runtime Loops**:
  - **1s Priority Loop**: Monitors `WORKING` Maker Limit Chaser (`Alo`) orders, promotes fills to `OPEN`, manages Hyperliquid Stop-Limit & Take-Profit-Limit triggers, runs 1R partial TP trims, and ratchets profit-gated trailing stops.
  - **3s Exchange Scanner**: Consumes Hyperliquid 2-connection WebSocket (`Market` + `User`) streams with weight-governed REST fallback across 150+ native perps plus opt-in HIP-3 `xyz` perps, refreshes OI history and funding feeds, runs S1–S5 evaluation, and dispatches rebalances.
- **Live Read-Only Mainnet `PAPER` Mode (`paper_market_data_source = offline | testnet | mainnet`)**:
  - Decouples public market feeds (`is_live_market_data_active`, `is_market_data_testnet`) from exchange order routing (`is_live_exchange_active`).
  - Streams live Mainnet `/info` and Market WS (`wss://api.hyperliquid.xyz/ws`) into a local MariaDB paper ledger while hard-rejecting `/exchange` actions (`AegisError::SecurityViolation`), disabling User WS even if `wallet_address` is configured, gating native TWAP and live ALO scale orders strictly on `is_live_exchange_active`, and running read-only L2 spread/depth/oracle gates and single-shot walk-cost sizing.
  - Follow [docs/V3_PAPER_MAINNET_TRIAL.md](docs/V3_PAPER_MAINNET_TRIAL.md) to run an isolated `aegis_paper` instance on port `8001` alongside port `8000`, or [docs/OCI_LIVE_DEPLOYMENT.md](docs/OCI_LIVE_DEPLOYMENT.md) for prebuilt Oracle Linux 10 OCI deployments.
- **HIP-3 Multi-DEX Ingestion & Dynamic `4h` Candle Lookback (`>= 200` Bars)**:
  - Queries `{"type": "perpDexs"}` for HIP-3 DEX offsets (`100_000 + dex_idx * 10_000 + local_idx`), fetches `metaAndAssetCtxs`/`allMids` per DEX, and merges per-DEX `allMids` WebSocket channels in `WsStateCache` without wiping native crypto mids.
  - Computes dynamic `4h` bar lookbacks via `required_4h_candle_limits(cfg)`: keeps `(72, 96)` for legacy `fast` configs and scales to `fetch = max(200, corr_days * 6 + 24).min(1120)` / `query = (fetch + 24).min(1152)` (`(204, 228)` at 30d) with TTL-throttled warmup whenever medium/blend S1, correlation caps, carry pair correlation, or HIP-3 `xyz` is active.
- **Walk-Cost L2 Sizing, Native TWAP, Scale Orders, 6-Tier Fees & 1:1 Reconciliation**: Caps single-shot notional against 15-bps L2 depth, routes large live orders via native Hyperliquid `twapOrder`/`twapCancel` and passive S2 entries via multi-rung `Alo` scale orders, models Hyperliquid's `wood`–`diamond` fee schedule + maker rebates, and reconciles live accounts 1:1 via `aegis-quant cutover` / `POST /api/v1/reconcile`.

---

## 2. Persistence: MariaDB (`13.2` OCI / `13.0` Rolling / `12.3` LTS), 7 First-Class SQL Views & Derived `S4`/`S5` Queries

Defined in [`sql/schema_v2_mariadb.sql`](sql/schema_v2_mariadb.sql) (zero table DDL changes from `v2.1`/`v2.2` through `v3.2.0` / release `v3.2.4`; `crates/aegis-db` auto-detects `/var/lib/mysql/mysql.sock` and `/run/mysqld/mysqld.sock` for local connections and sorts paper funding updates by `position_id` with InnoDB `1213` deadlock retries):

- **11 InnoDB Tables** (`DECIMAL` money/price/qty precision, `CHECK` constraints, and foreign keys):
  1. `system_config` — Runtime config & Fernet (`AES-128-CBC + HMAC-SHA256`) encrypted secrets
  2. `exchange_assets` — 150+ native Hyperliquid perps plus opt-in HIP-3 `xyz:*` TradFi instruments
  3. `asset_cooldowns` — Post-stop, manual close, volatility shock, and churn-guard blocks
  4. `ohlcv_bars` — 1m–1d candle history (10 timeframes; preserves non-zero `funding_rate` backfill values)
  5. `sleeve_signals` — Per-asset S1–S5 scores, target weights, and event triggers (`CARRY_PAIR` carries S4 weights; `TRADFI_REV_CARRY` carries S5 weights)
  6. `positions` — Unified `WORKING`, `OPEN`, `CLOSED`, `CANCELLED` lifecycle & SL/TP OIDs
  7. `order_audit` — 1s Maker Limit Chaser state-transition and `PARTIAL_TP_1R` audit trail (`ON DELETE SET NULL`)
  8. `portfolio_snapshots` — Equity (`total_equity_usdc` & `uncapped_equity_usdc`), cash, reserved/committed capital, leverage, and sleeve attribution curve
  9. `telemetry_logs` — Secret-redacted operational logs
  10. `alert_queue` — Persistent Telegram/Discord retry queue (`PENDING`, `DISPATCHING`, `PARTIAL`, `DELIVERED`, `SKIPPED`, `FAILED`)
  11. `funding_events` — Reconciled live Hyperliquid and deterministic `PAPER` (`paper:<pos_id>:<hour_ms>`) hourly funding ledger
- **7 First-Class SQL Views** (`views_healthy_count == 7`):
  1. `v_assets_held` — Active `OPEN` positions with mark, signed SL/TP distances, and sleeve weights
  2. `v_assets_ordered` — Active `WORKING` orders with reserved margin and side-aware mid distance (bps)
  3. `v_assets_in_cooldown` — Currently active cooldown blocks and remaining seconds
  4. `v_assets_sleeve_s1` — Sleeve 1 carry-momentum rankings
  5. `v_assets_sleeve_s2` — Sleeve 2 trend & breakout rankings
  6. `v_assets_sleeve_s3` — Sleeve 3 event-reversion rankings (excludes both `CARRY_PAIR` and `TRADFI_REV_CARRY`)
  7. `v_priority_watchlist` — Deduplicated 1s surveillance universe
- **Derived Sleeve 4 & Sleeve 5 Queries (`crates/aegis-db/src/views_repo.rs`)**:
  - `DatabaseManager::get_sleeve_s4_view()` queries `sleeve_signals` + `exchange_assets` with parameterized `carry_min_oi_usdc` and `carry_min_day_volume_usdc` bounds (`SleeveS4AssetView`).
  - `DatabaseManager::get_sleeve_s5_view()` queries HIP-3 `xyz` TradFi candidates (`TRADFI_REV_CARRY` / `xyz:*`) returning `SleeveS5AssetView` (bundled on `DashboardReadBundle.sleeve_s5`) while keeping the 7-view zero-DDL upgrade contract intact.

---

## 3. 11-Crate Workspace Layout (`crates/*`)

| Crate | Responsibility |
| --- | --- |
| `crates/aegis-core` | Domain models, `RiskTier`/`ExecutionMode`/`PaperMarketDataSource`/`StrategyProfile`/`AlertProvider`, Hyperliquid & HIP-3 symbol normalization (`kPEPE`, `xyz:NVDA`, `hip3_dex_prefix`, `is_hip3_tradfi_coin`), `SleeveS5AssetView`, UTC helpers, indicators, secret redaction, `v3.2.0` config validation bounds, and `IMMUTABLE_SECURITY_CONFIG_KEYS` |
| `crates/aegis-db` | MariaDB connection pool (`AEGIS_DB_URL` required, portable `/var/lib/mysql/mysql.sock` & `/run/mysqld/mysqld.sock` socket detection), schema/view migrations, Fernet vault (`0600` keyfile / `LoadCredential`), transactional position FSM, deadlock-retried sorted-`position_id` paper funding updates, non-zero `funding_rate` preservation, 7 SQL View queries + derived `get_sleeve_s4_view()` and `get_sleeve_s5_view()`, cached multi-horizon PnL, and batched retention pruning |
| `crates/aegis-signals` | S1 orthogonal carry & multi-horizon momentum (`carry_momentum.rs`: `fast`/`medium`/`blend`), S2 continuous trend-breakout (`trend_breakout.rs`), S3 event-reversion (`event_reversion.rs`), S4 carry pairs with correlation gate (`carry_sleeve.rs`), S5 HIP-3 `xyz` TradFi sleeve (`tradfi_sleeve.rs`: `trend_carry` / `pullback_carry` / `reversion_carry`, 21 `tradfi_*` controls), causal 30d pairwise correlation & anti-clustering (`correlation.rs`), predictive funding forecast (`funding_forecast.rs`), `RotationalChop` RV pairs (`chop_carry_rv.rs`), per-asset-class ATR floors (`liquidity.rs`), crypto-isolated breadth & TradFi negative BTC beta (`features.rs`, `breadth.rs`), and five-sleeve allocator (`allocator.rs`, `engine.rs`) |
| `crates/aegis-risk` | Portfolio ledger evaluation, risk-tier & per-asset leverage caps, risk-parity sizing, ruin halt, two-tier S4 carry pair-spread stop (`for_carry_pair()`), S5 TradFi isolation (`for_tradfi_sleeve()`), 30d Ledoit-Wolf empirical covariance sigma cap, graduated drawdown state machine (`DrawdownTier`), profit-gated trailing SL/TP + stagnation stop, causal chop-regime profit-lock ratchet (`is_chop_profit_lock_regime`), signal-first catastrophe stop decoupling (`compute_initial_protective_stop_and_r0`), and 1R partial take-profit |
| `crates/aegis-alerts` | `v3.1.2` Telegram HTML & Discord Markdown alert engine (`allowed_mentions` disabled): 15 zero-DDL config controls (`alert_instance_label`, `alert_timezone_offset`, `alert_silent_info`, granular event toggles, `alert_digest_enabled`, `alert_digest_hours_local`, `telegram_thread_*` forum topic routing, `discord_avatar_url`), mobile `<= 34`-char `<pre>` cards, scheduled/manual Portfolio Digests (`has_recent_digest_slot`), safe HTML truncation, atomic `FOR UPDATE SKIP LOCKED` queue claiming, per-channel `PARTIAL` retry, and 5-minute dedup |
| `crates/aegis-execution` | Hyperliquid EIP-712/MsgPack signing with fail-closed `PAPER` `/exchange` rejection (`SecurityViolation`), lease-backed nonces, 2-conn WebSocket manager (Market WS in `PAPER + mainnet`/`testnet`, User WS disabled in `PAPER`, merged per-DEX `allMids`), multi-DEX `perpDexs` HTTP ingestion, dynamic `4h` candle lookback (`required_4h_candle_limits`), `$5M` Mainnet crypto OI eligibility, S3 `CAPITULATION_FLUSH` priority/IOC gating, 3s scanner + 15m funding backfill, 1s priority monitor (with causal chop-regime profit lock) & ALO chaser (canonical `entry_r0` catastrophe-stop parity), walk-cost L2 sizing, native TWAP/scale orders, funding-aware gates, 3x maintenance-margin deleverage, and 1:1 exchange reconciler |
| `crates/aegis-backtest` | Isolated walk-forward five-sleeve simulator (`synthetic`, `--source mainnet`, `--source db`, `--load-dataset`) with depth-impact slippage, latency drift, queue partial fills, live parity gates (causal chop profit-lock, catastrophe stop, S3 `CAPITULATION_FLUSH` gate, dynamic OI re-filtering), Deflated Sharpe Ratio, survivorship warnings, S1–S5 fee/funding attribution (`s5_attribution_usdc`), and multi-mode comparison runners |
| `crates/aegis-telemetry` | Tracing subscriber and dedicated non-blocking OS-thread batch telemetry writer |
| `crates/aegis-web` | Axum REST API, shared 1.5s `tokio::sync::watch` SSE broadcaster, loopback-by-default bearer/cookie auth, trusted proxy CIDR allowlist, strict CSP, CSRF Origin/Host protection, embedded AQ Shield icons & PWA manifest with SHA-256 ETags (`assets.rs`, `resolve_brand_asset`), `POST /api/v1/alerts/digest`, `S5 TradFi` / partitioned cap / `Market Scanner` payloads, and modular Obsidian UI (`web/static/js/`) |
| `crates/aegis-cli` | `aegis-quant` binary orchestrating daemon lifecycle (`SIGINT`/`SIGTERM` shutdown, scheduled digest runner, + hourly retention pruning), DB init/backup/prune/key-migration, cutover, alerts (`--test`, `--digest`), `config sync-roadmap`, `config apply-profile`, five-sleeve backtest CLI (`--profile`, `--enable-hip3-xyz`, `--tradfi-signal-mode`, `--s5-tradfi-budget`, `--s1-budget`, `--max-gross-leverage`, `--tradfi-min-oi`, `--tradfi-max-positions`, `--s1-horizon-mode`, `--corr-cluster-threshold`, `--corr-cluster-max-same-side`, `--carry-min-pair-corr`, `--enable-corr-cluster-div`, `--core-min-oi`, `--breakeven-max-pct`, `--chop-profit-lock`, `--chop-lock-mfe-pct`, `--chop-lock-pullback`, `--signal-first-catastrophe-stop`, `--catastrophe-stop-pct`, `--eval-start-ms`, `--eval-end-ms`, `--save-dataset`, `--load-dataset`, `--cost-stress-suite`, `--capacity-curve`, `--compare-carry`, `--beta-mode`, `--compare-beta-modes`), and status |
| `crates/aegis-test-support` | Shared loopback mock HTTP and WebSocket servers for deterministic integration testing |

---

## 4. Build, CLI Flags, Strategy Profiles, Backtests & Web API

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

# Compare or apply non-secret strategy defaults (preserves execution_mode & paper_market_data_source)
./bin/aegis-quant config sync-roadmap --dry-run
./bin/aegis-quant config sync-roadmap --apply

# Preview or apply a canonical v3.2.0 strategy preset profile (defaults to --dry-run)
# Profiles: v3-meds1-diversified | v3-meds1-multi-sleeve | v3-meds1-with-xyz | v2-legacy
./bin/aegis-quant config apply-profile v3-meds1-diversified --dry-run
./bin/aegis-quant config apply-profile v3-meds1-diversified --apply
./bin/aegis-quant config apply-profile v3-meds1-with-xyz --dry-run

# Run 1:1 Hyperliquid reconciliation, seed perp universe & signals
./bin/aegis-quant cutover
./bin/aegis-quant cutover --close-legacy

# Read-only alert_queue summary, live formatted HTML test card, or manual Portfolio Digest
./bin/aegis-quant alert
./bin/aegis-quant alert --test
./bin/aegis-quant alert --digest

# Five-sleeve walk-forward backtests (synthetic, MariaDB, Mainnet API, or saved JSON dataset)
./bin/aegis-quant backtest --days 365 --source mainnet --timeframe 4h --profile v3-meds1-diversified --trials 25
./bin/aegis-quant backtest --days 365 --source mainnet --timeframe 4h --profile v3-meds1-with-xyz --enable-hip3-xyz \
  --tradfi-signal-mode trend_carry --s1-budget 0.88 --s5-tradfi-budget 0.12 --tradfi-min-oi 15000000 --tradfi-max-positions 3 \
  --cost-stress-suite
./bin/aegis-quant backtest --days 365 --source mainnet --timeframe 4h --profile v3-meds1-with-xyz \
  --core-min-oi 5000000 --breakeven-max-pct 0.15 --max-gross-leverage 1.00 \
  --chop-profit-lock true --chop-lock-mfe-pct 0.10 --chop-lock-pullback 0.40 \
  --signal-first-catastrophe-stop true --catastrophe-stop-pct 0.30
./bin/aegis-quant backtest --days 365 --source mainnet --timeframe 4h --max-assets 30 \
  --s1-horizon-mode medium --corr-cluster-threshold 0.75 --corr-cluster-max-same-side 2 \
  --carry-min-pair-corr 0.65 --enable-corr-cluster-div false
./bin/aegis-quant backtest --days 365 --source db --timeframe 1h
./bin/aegis-quant backtest --days 730 --source mainnet --fee-tier platinum --maker-volume-share-pct 3.0
./bin/aegis-quant backtest --days 365 --source mainnet --capacity-curve
./bin/aegis-quant backtest --days 730 --source mainnet --compare-carry
./bin/aegis-quant backtest --days 365 --source mainnet --compare-beta-modes
./bin/aegis-quant backtest --days 365 --beta-mode btc_hedge_leg --walk-forward-folds 6 --train-days 60 --test-days 45
./bin/aegis-quant backtest --days 365 --sensitivity-grid

# Print live MariaDB health, 7 SQL Views counts & snapshot status
./bin/aegis-quant status --json
```

### 4.3 Web Dashboard & REST/SSE API (`crates/aegis-web`)
- **UI (`web/static/{index.html,styles.css,app.js,js/*.js}`)**: Modular vanilla ES modules (`script-src 'self'`), zero `innerHTML` or inline `style=` attributes (`style-src 'self'; style-src-attr 'none'`), AQ Shield brand icons & PWA manifest (`/favicon.ico`, `/favicon-32x32.png`, `/apple-touch-icon.png`, `/site.webmanifest`, `/assets/aegis-icon-{192,512}.png` with SHA-256 ETags and Firefox cache-busting), local browser timestamps, `S4 Carry Pairs` (`v_assets_sleeve_s4`) and `S5 TradFi` (`v_assets_sleeve_s5`) tabs, `Market Scanner` (`crypto_asset_count` / `tradfi_asset_count`), partitioned open-position cap badges (`crypto_open_count`/`crypto_max_positions` and `tradfi_open_count`/`tradfi_max_positions`), `Sleeves S1–S5` config vault categories (including `v3.2.0` liquidity/exit controls and `v3.1.2` alert/digest keys), `Send Portfolio Digest` button (`#btn-telegram-digest`), drawdown tier and maintenance-margin buffer readouts, `fee_tier` and `beta_neutralization_mode` controls, confirmation prompts on position/order closes, active `v_assets_in_cooldown` blocks, MariaDB outage & surveillance alert banners, uncapped vs capped equity comparison, and bearer login modal on `401`/`auth_expired`.
- **Unauthenticated Probe**: `GET /api/v1/health` (returns HTTP `503 Service Unavailable` with sanitized correlation ID if MariaDB ping/query fails).
- **Authentication (Loopback Auth-by-Default)**: `POST /api/v1/auth/login` (exchanges `web_api_token` for `HttpOnly; SameSite=Strict` `aegis_session` cookie) and `POST /api/v1/auth/logout`. Authentication is required on **all** `/api/v1/*` routes (`GET` and `POST`, except `/api/v1/health` and `/api/v1/auth/login`) **including on `127.0.0.1` loopback**, unless explicitly disabled via DB-immutable `web_auth_enabled=false`. `aegis-quant db --init` auto-provisions a random 32-byte Fernet-encrypted `web_api_token` if unset/empty and displays it once during provisioning. Forwarded proxy headers (`X-Forwarded-For`, `X-Forwarded-Proto`) are accepted right-to-left only from `web_trusted_proxies` CIDRs.
- **Read & Stream Endpoints**: `GET /api/v1/dashboard`, `GET /api/v1/state`, `GET /api/v1/stream` (shared 1.5s `watch` SSE broadcaster with continuous session re-validation). Payloads include `v_assets_sleeve_s4`, `v_assets_sleeve_s5`, `s4_gross_weight`, `s5_gross_weight`, `total_gross_weight`, `crypto_open_count`, `crypto_max_positions`, `tradfi_open_count`, `tradfi_max_positions`, `crypto_asset_count`, `tradfi_asset_count`, `drawdown_breaker`, `maintenance_margin_usdc`, `maintenance_margin_buffer_x`, and `beta_neutralization_mode`.
- **Mutating Endpoints (CSRF `Origin`/`Referer` vs `Host` enforced)**: `POST /api/v1/run-mode` (5-state Operator Run-Mode & Kill-Switch: `ACTIVE`, `DRAIN`, `PAUSED`, `HALTED`, `STANDBY`), `POST /api/v1/risk-tier`, `POST /api/v1/config` (typed bounds & key validation), `POST /api/v1/alerts/test`, `POST /api/v1/alerts/digest`, `POST /api/v1/positions/close`, `POST /api/v1/reconcile`, `POST /api/v1/vault/inspect`, `POST /api/v1/vault/sync`.

---

## 5. Production Deployment, Upgrades, Hyperliquid Wallet & Security (`deploy/`)

### 5.1 Database DSN, MariaDB 13.0 Configuration & VM Upgrades
- **`AEGIS_DB_URL` Requirement**: Compiled binaries and deployment scripts contain zero hardcoded default database credentials. Production requires `AEGIS_DB_URL` (loaded from `0600 root:root` `/etc/aegis-quant.env` or `$CREDENTIALS_DIRECTORY/aegis_db_url`). Automated tests use `AEGIS_TEST_DB_URL` (falling back to `AEGIS_DB_URL`) for isolated `aegis_quant_test_*` databases.
- [`deploy/99-aegis-mariadb.cnf`](deploy/99-aegis-mariadb.cnf): Binds MariaDB to `127.0.0.1`, enforces `default_time_zone = '+00:00'`, **`innodb_flush_log_at_trx_commit = 1`** (full per-transaction ACID durability), **`innodb_log_file_size = 256M`** (MariaDB 10.9–13.0.2 dynamically-resizeable redo-log variable), and `innodb_lock_wait_timeout = 10`.
- [`deploy/aegis-quant.service`](deploy/aegis-quant.service): Hardened `systemd` unit loading `AEGIS_DB_URL` from `0600` `/etc/aegis-quant.env`, `LoadCredential=aegis_master_key:...`, `ProtectClock=true`, `ProtectKernelLogs=true`, `SystemCallFilter=@system-service`, and socket-only MariaDB access (`-/var/lib/mysql/mysql.sock`).
- [`deploy/bootstrap_vm.sh`](deploy/bootstrap_vm.sh): Automates `chronyd`, `firewalld`, Btrfs `chattr +C /var/lib/mysql`, GPG-verified MariaDB installation (`gpgcheck=1`, `repo_gpgcheck=1`, verified MariaDB signing key fingerprint `177F4010FE56CA3336300305F1656F24C74CD1D8`), `LimitNOFILE=65536`, 36-char CSPRNG DB password in `0600` `/etc/aegis-quant.env`, least-privilege `aegis_quant.*` grants, daily compressed `mariadb-dump` timer (`aegis-mariadb-backup.timer`), and `aegis-quant.service` verification.
- [`deploy/upgrade_vm.sh`](deploy/upgrade_vm.sh): Automates safe in-place upgrades (`sudo deploy/upgrade_vm.sh [branch-or-ref] [--sync-config]`), building a locked release binary on build hosts (with SELinux `bin_t` labeling), creating timestamped backups, optionally syncing non-secret strategy defaults via `--sync-config` (`db --init`, `config sync-roadmap --dry-run`, `config sync-roadmap --apply`), restarting `aegis-quant.service`, and verifying `/api/v1/health` plus `status --json` (`views_healthy_count == 7`).
- **OCI Live Deployment & Migration ([`docs/OCI_LIVE_DEPLOYMENT.md`](docs/OCI_LIVE_DEPLOYMENT.md))**: Prebuilt `aarch64`/`x86_64` Oracle Linux 10 deployment ([`deploy/install_oci.sh`](deploy/install_oci.sh), [`deploy/upgrade_oci.sh`](deploy/upgrade_oci.sh), [`deploy/aegis-quant-oci.service`](deploy/aegis-quant-oci.service)) defaulting to MariaDB `13.2`, FHS layout (`/opt/aegis-quant`, `/var/lib/aegis-quant`, `/etc/aegis-quant/aegis-quant.env`), portable local Unix socket detection (`/var/lib/mysql/mysql.sock` or `/run/mysqld/mysqld.sock`), OL 10.2 `os-release` subshell sourcing (`AEGIS_VERSION`), MariaDB `13.2` `--user=mysql` + temp `--datadir` config validation, SELinux `Enforcing` `bin_t` labeling with `ReadWritePaths` excluding socket files (PR #19), and zero-split-brain Stage 1 `--standby` rehearsal + Stage 2 `--activate` cutover via [`deploy/migrate_oci.sh`](deploy/migrate_oci.sh).
- **Releases & CI/CD**:
  - [`.github/workflows/release.yml`](.github/workflows/release.yml): Builds `almalinux:8` `aarch64` and `x86_64` release tarballs (`GLIBC <= 2.28`, Python 3.6-compatible `readelf` check, `CARGO_TARGET_DIR="$PWD/target"`), standalone `install_oci.sh`, and `SHA256SUMS.txt` on `v*` tags (latest published release: [`v3.2.4`](https://github.com/tlc-at-home/aegis-quant/releases/tag/v3.2.4)).
  - [`.github/workflows/ci.yml`](.github/workflows/ci.yml): Runs secret hygiene checks, JS syntax checks, `bash -n` on all 5 deployment scripts, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings`, `>= 340` MariaDB-backed workspace tests, and a locked release build.
- **Branch Protection (`~DEFAULT_BRANCH`)**: Protect `~DEFAULT_BRANCH` using a GitHub repository ruleset requiring pull requests and the `rust-test-and-build` CI check from [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

### 5.2 Hyperliquid API Agent Wallet & Monitoring-Only Vault Configuration
- **Trade-Only API Agent Wallet Setup & Expiry Best Practice**:
  1. Keep your master Hyperliquid L1 account (`wallet_address`) cold; approve a dedicated **Trade-Only API Agent Wallet** on Hyperliquid under `More -> API` (`hyperliquid_agent_address`).
  2. Store **only the Trade-Only API Agent private key** in `system_config.private_key` (Fernet-encrypted); never store a withdrawal-capable master private key on the trading host.
  3. Hyperliquid API agent approvals expire after up to 180 days. Rotate and re-register a fresh agent wallet before expiration; Aegis Quant queries `extraAgents` at startup and warns when the active signer is unregistered or expires within 7 days.
- **Monitoring-Only `hyperliquid_vault_address`**:
  - `hyperliquid_vault_address` (alongside `vault_role`, `vault_target_allocation_pct`, and `vault_profit_sweep_threshold_usdc`) is strictly **monitoring-only**: all live trading `/exchange` payloads always set `vaultAddress: null`, and vault deposits remain segregated from perp sizing margin (`live_exchange_equity_usdc`).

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
bash -n deploy/install_oci.sh
bash -n deploy/upgrade_oci.sh
bash -n deploy/migrate_oci.sh
node --check web/static/app.js
for f in web/static/js/*.js; do node --input-type=module --check < "$f"; done
mariadbd --defaults-file=deploy/99-aegis-mariadb.cnf --verbose --help >/dev/null
```
