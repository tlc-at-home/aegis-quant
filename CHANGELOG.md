# Changelog

All notable changes to **Aegis Quant** appear in this file.

This project uses [Semantic Versioning](https://semver.org/).

---

## [3.2.5] - 2026-12-31

Patches PAPER-mode equity vs. multi-horizon PnL card parity and fixes the WebUI `[hidden]` CSS override on the `Uncapped Wallet` legend item, bumping `Cargo.toml` and `PLATFORM_VERSION` from `3.2.0` to `3.2.5` (PR #23; zero database schema DDL changes).

### Fixed
- **Paper Equity & Multi-Horizon PnL Card Parity (`aegis-db`, `aegis-execution`)**:
  - Added `sum_open_unbooked_fees_funding_usdc()` in `crates/aegis-db/src/positions_repo.rs` using a `LEFT JOIN` over `order_audit WHERE to_state = 'PARTIAL_CLOSE'` so partial-close fees already subtracted from `realized_pnl_usdc` are never double-counted (`funding_accrued_usdc - GREATEST(fees_paid_usdc - partial_fees, 0)`).
  - Updated all three PAPER-mode equity calculations in `crates/aegis-execution/src/engine.rs` (`resolve_effective_base_equity_usdc_for_db`, `compute_ruin_halt_uncapped_equity`, and `record_portfolio_snapshot`) to include `open_unbooked_ff`.
  - Updated `compute_pnl_summary_uncached()` in `crates/aegis-db/src/portfolio_repo.rs` to include `OPEN`-position partial-close `realized_pnl_usdc` per window using `PARTIAL_CLOSE` `order_audit` timestamps across horizon boundaries (keeping `trade_count` and `win_count` counting `CLOSED` rows only), and to use unallocated open fees/funding in both `LOCAL_LEDGER` and `HL_PORTFOLIO` when `!open_positions.is_empty()`.
- **WebUI `[hidden]` CSS & Uncapped Wallet Legend (`web/static`, `aegis-web`)**:
  - Added `.legend-item[hidden] { display: none; }` right after `.legend-item` and defensive `[popover].pnl-breakdown-popover[hidden] { display: none; }` in `web/static/styles.css`.
  - Updated `web/static/js/charts.js` to guard `liveUncappedVal > 0` before fallback and sync `#legend-uncapped-val` unconditionally so it never displays stale `$0.00`.
  - Added DB-free served-asset integration test `test_web_static_css_honors_hidden_and_uncapped_legend_sync` in `crates/aegis-web/tests/web_integration.rs`.
- **Version Bump & Backup Compatibility**:
  - Bumped workspace `Cargo.toml`, `Cargo.lock`, `PLATFORM_VERSION`, `platform_version` seed, and WebUI version labels/cache-busters to `3.2.5`.
  - Added `"3.2.0"` to the legacy version allow-list in `crates/aegis-db/src/backup.rs` so existing `3.2.0` JSON backups pass structural verification.

---

## [3.2.4] - 2026-12-28

Latest GitHub Release tag publishing PR #19's Oracle Linux 10.2 / SELinux OCI fixes, PR #20's documentation sync, and Fedora deploy-script version label cleanup (no binary logic or database schema changes; `Cargo.toml` / `PLATFORM_VERSION` remains `3.2.0`).

### Fixes & Maintenance
- **OL 10.2 `os-release`, MariaDB `13.2` Config Validation & SELinux `ReadWritePaths` (PR #19)**:
  - Renamed `VERSION` to `AEGIS_VERSION` and read `/etc/os-release` inside subshells in `deploy/install_oci.sh` so Oracle Linux 10.2 `VERSION="10.2"` does not overwrite `--version`.
  - Passed `--user=mysql` and a temporary `mysql`-owned `--datadir` (`MARIADB_VALIDATE_DIR`, cleaned up immediately and via `EXIT` trap) to `mariadbd --validate-config` (and fallback) so idempotent re-runs do not contend on `/var/lib/mysql/aria_log_control`.
  - Removed `-/var/lib/mysql/mysql.sock` and `-/run/mysqld/mysqld.sock` from `ReadWritePaths` in `deploy/aegis-quant-oci.service` to fix SELinux `226/NAMESPACE` `mounton` denials on `mysqld_db_t:sock_file`.
- **Documentation Sync (PR #20)**:
  - Updated `README.md`, `CHANGELOG.md`, `docs/OCI_LIVE_DEPLOYMENT.md`, `docs/V3_PAPER_MAINNET_TRIAL.md`, and `PLAN_V2.md` to match `v3.2.0`, `v3.2.1`–`v3.2.3`, and recent features.
- **Deploy Script Label & Default Branch Cleanup**:
  - Removed stale `v2.2` labels from `deploy/aegis-quant.service` and `deploy/bootstrap_vm.sh`.
  - Changed the `deploy/upgrade_vm.sh` default branch fallback from `v2.2` to `main`.

---

## [3.2.3] - 2026-12-24

Latest GitHub Release tag delivering multi-arch `almalinux:8` release tarballs (`aarch64`, `x86_64`), standalone `install_oci.sh`, and `SHA256SUMS.txt` (`Cargo.toml` / `PLATFORM_VERSION` remains `3.2.0`).

### Fixes
- **Python 3.6 `readelf` Compatibility in Release Workflow (PR #18)**:
  - Replaced `subprocess.check_output(..., text=True)` with `.decode("utf-8", "replace")` and replaced nested f-strings with `.format(...)` in `.github/workflows/release.yml` so the `GLIBC <= 2.28` compatibility check runs on AlmaLinux 8's Python 3.6.

---

## [3.2.2] - 2026-12-24

Release workflow fix ensuring multi-arch `almalinux:8` release binaries build into the workspace target directory (`Cargo.toml` / `PLATFORM_VERSION` remains `3.2.0`).

### Fixes
- **Release Workflow `CARGO_TARGET_DIR` Override (PR #17)**:
  - Forced `CARGO_TARGET_DIR="$PWD/target"` and `defaults.run.shell: bash` in `.github/workflows/release.yml` so release builds land at `target/release/aegis-quant` instead of `.cargo/config.toml`'s `/tmp/aegis-cargo-target`.

---

## [3.2.1] - 2026-12-24

OCI packaging, AlmaLinux 8 multi-arch release pipeline, MariaDB `13.2` deployment/migration tooling, and portable local MariaDB Unix socket detection (`Cargo.toml` / `PLATFORM_VERSION` remains `3.2.0`; zero DDL changes).

### Added & Fixed (PR #16)
- **AlmaLinux 8 Release Pipeline (`.github/workflows/release.yml`)**:
  - Builds `aarch64-unknown-linux-gnu` and `x86_64-unknown-linux-gnu` release tarballs inside `almalinux:8` (`GLIBC <= 2.28`) on `v*` tags, attaches standalone `install_oci.sh`, and publishes `SHA256SUMS.txt`.
- **OCI FHS Deployment & Zero-Split-Brain Migration Tooling**:
  - Added hardened `aegis` FHS systemd unit (`deploy/aegis-quant-oci.service`), MariaDB `13.2` installer (`deploy/install_oci.sh`), SHA-256 verified upgrader (`deploy/upgrade_oci.sh`), encrypted Fedora-to-OCI migration tool with Stage 1 Triple Lock (`PAPER + offline + STANDBY`) (`deploy/migrate_oci.sh`), and placeholder-only runbook ([docs/OCI_LIVE_DEPLOYMENT.md](docs/OCI_LIVE_DEPLOYMENT.md)).
  - Added `bash -n` syntax validation for `install_oci.sh`, `upgrade_oci.sh`, and `migrate_oci.sh` in `.github/workflows/ci.yml`.
- **Portable MariaDB Unix Socket Detection & Clippy Fix**:
  - Added local Unix socket auto-detection (`/var/lib/mysql/mysql.sock` and `/run/mysqld/mysqld.sock`) with unit tests in `crates/aegis-db/src/engine.rs`.
  - Replaced `then(|| ...)` with `then_some(...)` in `crates/aegis-signals/src/carry_sleeve.rs` to satisfy `rustc 1.101.0` `clippy::unnecessary_lazy_evaluations`.

---

## [3.2.0] - 2026-12-22

Minor release tightening Mainnet crypto liquidity and breakeven defaults (`$5M` OI floor, `15%` breakeven trigger cap), introducing 6 opt-in zero-DDL chop-regime profit-lock and signal-first catastrophe-stop controls with 1:1 live/paper/backtest parity, gating S3 `CAPITULATION_FLUSH` execution escalation on active S3 weight, and adding `v3.2.0` backtest CLI flags (zero MariaDB DDL changes; 45-key `StrategyProfile` schema preserved).

### Core Config, Risk & Exit Engine (Zero DDL Changes)
- **Raised Mainnet Crypto OI Floor (`$5M`)**:
  - Updated Mainnet seed and `MarketWatcher` fallback default for `core_min_open_interest_usdc` from `250000.0` (`$250k`) to **`5000000.0`** (`$5M`), keeping Testnet at `50000.0`.
  - Updated `aegis-backtest` so cached Mainnet datasets (`--load-dataset`) re-evaluate crypto eligibility against the configured `core_min_open_interest_usdc`.
- **Capped Breakeven Trigger (`15%` Max)**:
  - Raised default `breakeven_trigger_max_pct` from `0.0` (uncapped) to **`0.15`** (`15%` of entry price) and widened validation/clamp bounds from `0.0..=0.15` to **`0.0..=0.25`** across `aegis-core` and `aegis-risk`.
- **6 New Zero-DDL `system_config` Keys (Chop Profit-Lock Ratchet & Signal-First Catastrophe Stop)**:
  - `chop_profit_lock_enabled` (`false` default, `bool`): Enable deterministic chop-regime profit-lock ratchet on crypto positions in `DEFENSIVE_CHOP` / `NEUTRAL_ROTATION`.
  - `chop_profit_lock_mfe_pct` (`0.10`, `0.03..=0.50`): Minimum MFE fraction of entry price arming the chop-regime profit lock.
  - `chop_profit_lock_pullback_ratio` (`0.40`, `0.15..=0.80`): Peak MFE pullback fraction triggering stop lock (`0.40` locks `60%` of MFE).
  - `chop_profit_lock_min_floor_pct` (`0.02`, `0.005..=0.20`): Minimum locked profit fraction of entry price when chop-regime profit lock arms.
  - `signal_first_catastrophe_stop_enabled` (`false` default, `bool`): Decouple initial crypto protective stop to a hard catastrophe floor while preserving canonical ATR `entry_r0` for take-profit, Chandelier trailing, breakeven ratchets, and portfolio heat.
  - `catastrophe_stop_pct` (`0.30`, `0.15..=0.50`): Hard exchange-native catastrophe stop fraction of entry price when `signal_first_catastrophe_stop_enabled = true`.
  - Enforced strict Sleeve 4 (`for_carry_pair()`) and Sleeve 5 (`for_tradfi_sleeve()`) isolation (`chop_profit_lock_enabled = false`, `signal_first_catastrophe_stop_enabled = false`).
- **Live / Paper / Backtest Stop Engine Parity (`aegis-risk`, `aegis-execution`, `aegis-backtest`)**:
  - Added `is_chop_profit_lock_regime(label)` (`DEFENSIVE_CHOP` / `NEUTRAL_ROTATION`) and `StopEvaluationInput.is_chop_regime`, resolved once per 1s tick in `PriorityMonitor` from `portfolio_snapshots` and strictly causally from the prior closed bar in `aegis-backtest` (zero lookahead).
  - Added `resolve_catastrophe_stop_distance` and `compute_initial_protective_stop_and_r0`, wired across `order_chaser.rs` and `aegis-backtest` so initial `protective_stop_px` uses the catastrophe floor while `entry_r0`, take-profit distance, and prospective portfolio-heat checks preserve canonical `5 * ATR`.

### Execution, Backtest CLI & WebUI
- **S3 `CAPITULATION_FLUSH` Execution Gate**:
  - Gated `CAPITULATION_FLUSH` entry queue priority boost and `ChaseToIoc` taker escalation on `sig.w_s3_event_reversion.abs() > 1e-6` in both live/paper execution (`aegis-execution/src/engine.rs`) and backtest parity (`aegis-backtest/src/engine.rs`), keeping S1 entries `MakerOnly` with zero priority reordering when Sleeve 3 is disabled (`budget = 0.00`).
- **Backtest CLI Flags (`aegis-cli`)**:
  - Added `--core-min-oi`, `--breakeven-max-pct`, `--chop-profit-lock`, `--chop-lock-mfe-pct`, `--chop-lock-pullback`, `--signal-first-catastrophe-stop`, and `--catastrophe-stop-pct` to `aegis-quant backtest`.
- **WebUI System Config Vault & Version Bump**:
  - Added `core_min_open_interest_usdc`, `breakeven_trigger_max_pct`, `chop_profit_lock_*`, `signal_first_catastrophe_stop_enabled`, and `catastrophe_stop_pct` to `PRIORITY_CONFIG_KEYS` and category routing in `web/static/js/config.js` (`Risk & Leverage` for exit/stop keys, avoiding `sleeves` misclassification for `chop_profit_lock_*`; dual `Execution & Chaser` / `Risk & Leverage` visibility for `core_min_open_interest_usdc`).
  - Bumped workspace version, `PLATFORM_VERSION`, WebUI cache-busting query strings and fallback, integration assertions, `deploy/upgrade_vm.sh`, and documentation to `3.2.0`.
- **Firefox Pinned-Tab Favicon Cache Fix (PR #14)**:
  - Busted Firefox pinned-tab favicon cache query strings and removed `sizes="any"` on `favicon.ico` in `web/static/index.html`.

### Verified Post-Code Mainnet Benchmarks (`365d` `4h` through `2026-12-22`, `$10,000` Equity, `--trials 25`, Wood Fees)

| Candidate (`v3-meds1-with-xyz` unless noted) | 1x Return / SR / MaxDD | 2x / 3x Return | 6-Fold WF OOS / MeanSR / WorstDD (Wins) | Recent Chop Slice (`--eval-start-ms 1797177600000`) |
| --- | --- | --- | --- | --- |
| **Baseline Invariance** (`--core-min-oi 250000 --breakeven-max-pct 0.0`) | `+15.93%` / `0.84` / `10.87%` (PF `1.17`, DSR `0.123`) | `+40.32%` / `+15.91%` | `+24.34%` / `1.25` / `9.02%` (`4/6`) | `-2.09%` (DD `4.87%`, PF `1.54`, `15t`) |
| **Candidate A (`v3.2.0` default: `$5M` OI + `be_max = 0.15`) — WINNER** | **`+51.62%` / `1.80` / `9.45%` (PF `1.35`, DSR `0.423`)** | **`+42.12%` / `+43.08%`** | **`+43.54%` / `1.90` / `7.77%` (`5/6`)** | `-2.56%` (DD `3.57%`, PF `0.43`, `16t`) |
| **Candidate B** (`A` + `--chop-profit-lock true`) | `+14.40%` / `0.93` / `11.73%` (PF `1.15`, DSR `0.143`) | `+19.35%` / `+30.08%` | `+25.85%` / `1.34` / `8.07%` (`5/6`) | `-1.94%` (DD `3.13%`, PF `1.11`, `18t`) |
| **Candidate C** (`A` + `--signal-first-catastrophe-stop true --catastrophe-stop-pct 0.30`) | `+46.43%` / `1.70` / `8.17%` (PF `1.33`, DSR `0.382`) | `+60.25%` / `+52.45%` | `+24.45%` / `1.26` / `9.72%` (`4/6`) | `-2.56%` (DD `3.57%`, PF `0.43`, `16t`) |
| **Candidate D** (`A` + chop profit-lock + catastrophe stop `0.30`) | `+29.79%` / `1.49` / `12.40%` (PF `1.30`, DSR `0.305`) | `+25.81%` / `+19.58%` | `+23.38%` / `1.22` / `8.24%` (`5/6`) | `-1.94%` (DD `3.13%`, PF `1.11`, `18t`) |
| **Pure Crypto** (`v3-meds1-diversified`, `$5M` OI + `be_max = 0.15`) | `+57.63%` / `1.85` / `9.88%` (PF `1.39`, DSR `0.442`) | `+53.16%` / `+49.61%` | `+29.67%` / `1.42` / `9.33%` (`6/6`) | `-0.75%` (DD `2.77%`, PF `0.30`, `7t`) |

- **Winning `aegis_paper` Configuration — Candidate A (`v3.2.0` defaults)**: `core_min_open_interest_usdc = 5000000.0`, `breakeven_trigger_max_pct = 0.15`, `chop_profit_lock_enabled = false`, `signal_first_catastrophe_stop_enabled = false`. Candidate A dominated 6-fold OOS walk-forward (`+43.54%`, `MeanSR 1.90`, `WorstDD 7.77%`, `5/6` wins) with a balanced Long (`+$1,895`) / Short (`+$1,737`) book and resilient `3x` cost stress (`+43.08%`). Keep `chop_profit_lock_enabled = false` and `signal_first_catastrophe_stop_enabled = false` as opt-in tools.

### Upgrade Guide (`v3.1.2` -> `v3.2.0`)
1. Build or deploy the `v3.2.0` `aegis-quant` release binary.
2. Run `aegis-quant db --init` to seed the 6 new chop-profit-lock and catastrophe-stop keys and update `platform_version` to `3.2.0` (zero DDL changes; existing custom values and open positions remain intact).
3. On existing databases previously seeded with `core_min_open_interest_usdc = 250000.0` or `breakeven_trigger_max_pct = 0.0`, preview `aegis-quant config sync-roadmap --dry-run` or update those keys explicitly in MariaDB / WebUI to adopt the `v3.2.0` `$5M` OI floor and `15%` breakeven cap.
4. Restart `aegis-quant` / `aegis-paper` and hard-refresh the WebUI.

---

## [3.1.2] - 2026-12-22

Patch release delivering the Telegram & Discord alert engine revision, scheduled/manual Portfolio Digest cards, and official AQ Shield brand icons across the WebUI and PWA manifest (zero DDL changes, zero trading logic changes).

### Fixes & Improvements
- **Telegram & Discord Alert Engine Revision (`aegis-core`, `aegis-alerts`, `aegis-web`)**:
  - Added 15 zero-DDL `system_config` controls for instance labeling (`alert_instance_label`), local timezone offset formatting without UTC clutter (`alert_timezone_offset`), silent info delivery (`alert_silent_info`), granular event toggles (`alert_on_working_order`, `alert_on_open_fill`, `alert_on_partial_tp`, `alert_on_position_close`, `alert_on_risk_events`), scheduled digests (`alert_digest_enabled`, `alert_digest_hours_local`), Telegram forum topic routing (`telegram_thread_id`, `telegram_thread_trades`, `telegram_thread_risk`, `telegram_thread_digest`), and Discord webhook avatars (`discord_avatar_url`).
  - Standardized mobile-friendly `<= 34`-character `<pre>` cards with `🛡️`, `🟢`, `🎯`, `🔴`, `🟠`, `📊`, and `🟡` headers, accurate 5-sleeve TradFi weight resolution, scheduled CLI digest runner (`has_recent_digest_slot`), `aegis-quant alert --digest`, and one-click `Send Portfolio Digest` dispatch via `POST /api/v1/alerts/digest` (`#btn-telegram-digest`).
- **AQ Shield Brand Icons & WebUI Integration**:
  - Generated antialiased circular AQ shield PNG/ICO assets (`aegis-icon-512.png`, `aegis-icon-192.png`, `favicon-32x32.png`, multi-size `favicon.ico`, opaque `apple-touch-icon.png`) and `site.webmanifest`.
  - Embedded all brand assets with SHA-256 ETag support in `aegis-web::assets` (`resolve_brand_asset`), exposed `/favicon.ico`, `/favicon-32x32.png`, `/apple-touch-icon.png`, `/site.webmanifest`, and `/assets/:filename`, wired `<head>` icon/manifest metadata, and updated the navbar `.brand-emblem`, `#auth-login-modal` header, and `README.md` badge cleanly under strict CSP (`style-src-attr 'none'`).

### Upgrade Guide (`v3.1.1` -> `v3.1.2`)
1. Build or deploy the `v3.1.2` `aegis-quant` release binary.
2. Run `aegis-quant db --init` to seed the 15 new alert configuration keys and update `platform_version` to `3.1.2` (zero DDL changes; existing custom values and open positions remain intact).
3. Restart `aegis-quant` / `aegis-paper` and hard-refresh the WebUI.

---

## [3.1.1] — 2026-12-21

Patch release adding full Sleeve 5 (`S5 TradFi`) WebUI visibility, partitioned crypto/TradFi cap and scanner labels, and `PLATFORM_VERSION` runtime telemetry cleanup (zero DDL changes, zero trading logic changes).

### Fixes & Improvements
- **WebUI Sleeve 5 Visibility & Partitioned Labels**:
  - Added the `S5 TradFi` tab (`v_assets_sleeve_s5[]`) with `xyz:*` OI, volume, funding, mark price, eligibility, and signal/weight fields.
  - Added `S5 TRADFI` to the multi-sleeve attribution legend, bars, summary cards, and `Total Gross` calculation (`s5_gross_weight` + `total_gross_weight`).
  - Partitioned the active open-holdings cap badge (`crypto_open_count`/`crypto_max_positions` and `tradfi_open_count`/`tradfi_max_positions`) so `6 + 3` is no longer shown against crypto `max_open_positions = 6`.
  - Updated header/tab copy from `4-Sleeve` to `5-Sleeve` and from `Perp Scanner` / `PERPS` to `Market Scanner` with crypto/TradFi market counts (`crypto_asset_count`, `tradfi_asset_count`).
- **Telemetry, Alert & CLI Version Cleanup**:
  - Replaced stale hardcoded `v2.2` / `v2.0` runtime strings across `aegis-cli` daemon start/stop/signal logs, `aegis-alerts` Telegram/Discord cards and webhook username, `aegis-execution` alert cards, and `aegis-web` startup log with `v{PLATFORM_VERSION}` (`v3.1.1`).
  - Removed stale `v2.2:` prefixes from `aegis-execution` debug/warn log messages and updated `aegis-cli` `run` help text.
  - Preserved `StrategyProfile::V2Legacy` (`v2-legacy`), `v2-` `client_order_id` prefixes, and `SCHEMA_MIGRATION_VERSION = "2.2.0"` unchanged.
- **Version Bump**:
  - Updated workspace crates (`Cargo.toml`, `Cargo.lock`), `PLATFORM_VERSION`, `system_config` seed/description, WebUI fallback, CLI help, `README.md`, `docs/V3_PAPER_MAINNET_TRIAL.md`, and `deploy/upgrade_vm.sh` to `3.1.1`.

### Upgrade Guide (`v3.1.0` -> `v3.1.1`)
1. Build or deploy the `v3.1.1` `aegis-quant` release binary.
2. Run `aegis-quant db --init` to update `platform_version` and its description to `3.1.1` (zero DDL changes; existing custom config values and positions remain intact).
3. Restart `aegis-quant` / `aegis-paper` and hard-refresh the WebUI.

---

## [3.1.0] — 2026-12-21

Validated HIP-3 `xyz` TradFi Sleeve 5 (`trend_carry`) upgrade with cross-sleeve isolation, zero DDL changes, and `C62 Opt1` (`0.88 / 0.12 @ 1.00x`, `$15M` OI default).

### Highlights
- **Sleeve 5 `trend_carry` Signal & `C62 Opt1` Defaults**:
  - Updated `StrategyProfile::V3MedS1WithXyz` (`v3-meds1-with-xyz`, 45-key schema preserved) to `s1_carry_mom_budget = 0.88`, `s5_tradfi_budget = 0.12`, `tradfi_max_positions = 3`, `max_open_positions = 6`, and `max_single_asset_weight = 0.18`.
  - Raised default `tradfi_min_open_interest_usdc` from `100000.0` to **`15000000.0`** (`$15M` Tier-1 OI) in `aegis-core`, `aegis-db`, `aegis-signals`, and `aegis-execution`.
- **21 Zero-DDL `tradfi_*` System Config Keys**:
  - Added and validated `tradfi_signal_mode` (`trend_carry` default), `tradfi_stop_atr_mult` (`5.0`), `tradfi_stop_default_pct` (`0.080`), `tradfi_max_stop_pct` (`0.0`), `tradfi_min_stop_pct` (`0.0025`), `tradfi_tp_atr_mult` (`12.0`), `tradfi_tp_default_pct` (`0.250`), `tradfi_max_tp_pct` (`0.0`), `tradfi_breakeven_trigger_r` (`1.50`), `tradfi_stagnation_time_stop_hours` (`0.0`), `tradfi_stop_out_cooldown_sec` (`14400`), `tradfi_early_loser_invalidation_enabled` (`false`), `tradfi_signal_exit_confirm_bars` (`2`), `tradfi_entry_min_composite` (`0.20`), `tradfi_hold_min_composite` (`0.06`), `tradfi_shock_veto_atr` (`2.25`), `tradfi_sizing_vol_floor` (`0.15`), `tradfi_max_single_weight` (`0.06`), `tradfi_min_edge_to_cost_mult` (`2.5`), `tradfi_block_weekend_entries` (`true`), and `tradfi_sleeve_max_drawdown_pct` (`0.05`).
- **Cross-Sleeve Isolation & 7d/5% S5 Drawdown Brake (Round 4 Live/Paper/Backtest Parity)**:
  - Isolated Sleeve 5 from crypto `dd_gross_mult` Tier 1/2 scaling (keeping Tier 3, 24h DD halt, and `RUIN_HALT` strictly active), exempted S5 from Tier 2 `frozen_weakest_sleeve`, isolated 30-day covariance sigma checks to crypto positions, partitioned portfolio heat across crypto vs TradFi, and exempted S5 from crypto funding hold-cost gating.
  - Added the per-sleeve 7-day / `5%` S5 drawdown circuit breaker (`tradfi_sleeve_max_drawdown_pct = 0.05`) in both backtest and live/paper execution.
- **Paper Funding Deadlock Prevention (PR #10)**:
  - Sorted `paper` funding updates by `position_id` and added InnoDB `1213` deadlock retries in `crates/aegis-db/src/positions_repo.rs` (with integration test coverage).
- **Version Bump**:
  - Updated workspace crates, `PLATFORM_VERSION`, `system_config` seed/description, WebUI fallback, CLI help, and deployment scripts to `3.1.0`.

### Verified Round 4 Mainnet Benchmarks (365d `4h`, `$10,000` Equity, `--trials 25`, Wood Fees)
- **Gate 1 — Pure Crypto Invariance (`v3-meds1-diversified`, `N40/C62/C92` bit-exact)**:
  - `1x`: `+34.17%` | `SR 1.43` | `MaxDD 12.10%` | `PF 1.34` | `364` trades | `0` halts
  - `6-fold WF (60d/45d)`: `+23.76%` | `MeanSR 0.92` | `WorstDD 11.28%` | `4/6` wins
- **`C62 Opt1` (`v3-meds1-with-xyz`, `0.88 / 0.12 @ 1.00x`, `$15M` OI default, `trend_carry`) — PASSES ALL 5 GATES**:
  - `1x`: **`+46.02%`** | **`SR 1.75`** | **`MaxDD 10.56%`** | `PF 1.35` | `623` trades | `S5 +$825.49` (`251` trades, `0` dead months) | `0` halts
  - `2x / 3x`: `+24.48%` (`SR 1.22`, `S5 +$695.36`) / `+22.03%` (`SR 1.12`, `S5 +$638.97`)
  - `6-fold WF (60d/45d)`: **`+40.71%`** | **`MeanSR 1.46`** | **`WorstDD 9.13%`** | **`5/6` wins** | **`S5_OOS +$419.45`** (`186` trades, positive in all 6 folds)

### Upgrade Guide (`v3.0.0` -> `v3.1.0`)
1. Build or deploy the `v3.1.0` `aegis-quant` release binary.
2. Run `aegis-quant db --init` to seed the 21 new `tradfi_*` keys and update `platform_version` to `3.1.0` (zero DDL changes; existing custom values remain intact).
3. On databases previously seeded with `tradfi_min_open_interest_usdc = 100000.0`, run `aegis-quant config sync-roadmap --dry-run` / explicitly update `tradfi_min_open_interest_usdc` to `15000000.0` if desired, and preview `aegis-quant config apply-profile v3-meds1-with-xyz --dry-run` before `--apply`.

---

## [3.0.0] — Merged in PR #9 (untagged)

Major strategy, multi-asset, and paper-trading release built on 365-day Hyperliquid Mainnet research.

### Major Additions

#### 1. Live Read-Only Mainnet `PAPER` Mode (`paper_market_data_source`)
- Add `paper_market_data_source` (`offline` default, `testnet`, or `mainnet`) in `system_config`.
- Decouple public market-data routing (`is_live_market_data_active`, `is_market_data_testnet`) from live exchange order routing (`is_live_exchange_active`, `is_testnet_configured`).
- Stream live Hyperliquid Mainnet `/info` REST endpoints and Market WebSocket (`wss://api.hyperliquid.xyz/ws`) into a local MariaDB paper ledger when `execution_mode = 'PAPER'` and `paper_market_data_source = 'mainnet'`.
- Run read-only L2 spread, depth, and oracle entry gates plus single-shot walk-cost sizing against live books while settling fills, stops, take-profits, and hourly funding locally in MariaDB.
- Protect `paper_market_data_source` from accidental resets during `aegis-quant config sync-roadmap`.

#### 2. Dynamic `4h` Candle Lookback Scaling (`>= 200` Bars)
- Replace hardcoded `72`/`96` `4h` candle limits with `required_4h_candle_limits(cfg)`.
- Keep legacy `(72, 96)` fetch/query limits when `s1_momentum_horizon_mode = 'fast'` and all `v3.0.0` correlation and HIP-3 `xyz` features remain disabled.
- Scale lookback dynamically to `fetch = max(200, corr_days * 6 + 24).min(1120)` and `query = (fetch + 24).min(1152)` (`(204, 228)` at the default 30-day window) whenever medium/blend S1, correlation anti-clustering, S4 carry pair correlation gating, or HIP-3 `xyz` is active.
- Throttle extended `4h` warmup requests via `MarketWatcher` so newly listed tokens with fewer than `204` bars do not hammer REST endpoints.

#### 3. Medium-Horizon Sleeve 1 (`7d / 14d / 21d`)
- Add `S1HorizonMode` (`s1_momentum_horizon_mode`) with three profiles:
  - `fast` (default): Legacy `1d / 3d / 7d` momentum horizons.
  - `medium`: Horizon-volatility-scaled `7d / 14d / 21d` trend horizons (`42 / 84 / 126` 4h bars).
  - `blend`: Intermediate `3d / 7d / 21d` horizons.
- Support CLI backtest overrides via `--s1-horizon-mode`.

#### 4. Causal 30-Day Pairwise Correlation Anti-Clustering Cap
- Add `crates/aegis-signals/src/correlation.rs` to compute daily-refreshed causal pairwise log-return correlations (`compute_pairwise_correlations`) with single-bar outlier filtering and `< 60`-bar shrinkage.
- Add greedy same-side correlation-cluster entry capping (`select_diversified_candidates`) controlled by:
  - `corr_cluster_max_corr_threshold` (`0.0` disables; `0.75` validated in `v3-meds1-diversified`).
  - `corr_cluster_max_same_side` (`2` default; caps concurrent same-direction assets in a correlated cluster without force-closing already held positions).
  - `corr_cluster_lookback_days` (`30` default; range `5..=180`).
- Add optional smooth inverse-sqrt cluster weight scaling (`enable_correlation_cluster_diversification`, `corr_cluster_strength`, `corr_cluster_power`).
- Add CLI backtest flags `--corr-cluster-threshold`, `--corr-cluster-max-same-side`, and `--enable-corr-cluster-div`.

#### 5. Sleeve 4 Carry Pair Correlation Gate
- Add `carry_min_pair_correlation` (`0.0` default; range `0.0..=0.95`) in `evaluate_carry_sleeve_legs_with_corr`.
- Require long and short carry-pair legs to clear a minimum trailing pairwise return correlation alongside `carry_max_pair_beta_gap`.
- On unmodified `v2.2.2`, setting `carry_min_pair_correlation = 0.65` reduced Sleeve 4 loss from `-$159` to `-$9` on Native-30 and from `-$188` to `-$9` on Native-40.
- Add CLI backtest flag `--carry-min-pair-corr`.

#### 6. HIP-3 `xyz` TradFi Sleeve (`S5`) & Multi-DEX Support
- Add opt-in multi-DEX Hyperliquid ingestion for TradeXYZ (`dex: "xyz"`) perpetuals behind `enable_hip3_xyz_tradfi` (`false` default) and `hip3_tradfi_dex_name` (`"xyz"` default).
- Resolve dynamic HIP-3 asset indices via `{"type": "perpDexs"}` (`100_000 + dex_idx * 10_000 + local_idx`), fetch `metaAndAssetCtxs` and `allMids` per DEX, and merge per-DEX WebSocket `allMids` feeds in `WsStateCache` without overwriting native crypto mids.
- Extend `normalize_hyperliquid_symbol` to preserve HIP-3 DEX prefixes (`"xyz:NVDA"` / `"XYZ:NVDA-USDC"` -> `("xyz:NVDA-USDC", "xyz:NVDA")`) alongside `hip3_dex_prefix` and `is_hip3_tradfi_coin`.
- Add `crates/aegis-signals/src/tradfi_sleeve.rs` (`evaluate_sleeve_s5_tradfi`, `TRIGGER_TRADFI_REV_CARRY = "TRADFI_REV_CARRY"`):
  - Blends 1-day mean reversion (`tradfi_reversion_weight = 0.45`), 24-hour funding carry (`tradfi_carry_weight = 0.30`), and 7-day trend (`tradfi_trend_7d_weight = 0.25`) with inverse-volatility targeting (safe `0.08` vol floor) and 30-day correlation anti-clustering.
  - Configures sleeve budget and liquidity floors via `s5_tradfi_budget` (`0.20`), `tradfi_max_positions` (`4`), `tradfi_min_raw_atr_bps` (`12.0` bps vs crypto `35.0` bps), `tradfi_min_day_volume_usdc` (`500000.0`), and `tradfi_min_open_interest_usdc` (`100000.0`).
  - Allows negative BTC beta (`[-2.00, 2.80]` clamp, `0.25` fallback) for energy and FX assets such as `xyz:BRENTOIL` and isolates `xyz:*` assets from crypto macro breadth (`prelim_breadth_bull`, `avg_eligible_funding`, `univ_er_12h`).
  - Bypasses crypto `BearContraction` / `RotationalChop` directional gates while respecting per-asset caps, gross leverage ceilings, cooldowns, and correlation-cluster caps.
- Preserve zero MariaDB table DDL breakage (11 InnoDB tables + 7 SQL views):
  - Store S5 target weights on `sleeve_signals` with `event_trigger = 'TRADFI_REV_CARRY'`.
  - Update `v_assets_sleeve_s3` (`CREATE OR REPLACE VIEW`) to exclude both `'CARRY_PAIR'` and `'TRADFI_REV_CARRY'`.
  - Add derived `DatabaseManager::get_sleeve_s5_view()` in `crates/aegis-db/src/views_repo.rs`.
- Add `s5_attribution_usdc` and `"S5"` sleeve breakdown reporting in `aegis-backtest` plus `--enable-hip3-xyz` in `aegis-quant backtest`.

#### 7. First-Class Strategy Profiles (`config apply-profile` & `backtest --profile`)
- Add `StrategyProfile` in `aegis-core` as a single source of truth shared by `aegis-quant config apply-profile <profile> [--dry-run | --apply]` and `aegis-quant backtest --profile <profile>` (accepting canonical names and aliases like `MedS1_pos6_cap75_k2`, `v3-xyz`, and `v2.2.2`):
  - `v3-meds1-diversified` (**Primary Recommended Profile**): Validated `MedS1_pos6_cap75_k2` profile (`s1_momentum_horizon_mode = medium`, `rho >= 0.75`, `k = 2`, 6 slots, `max_single_asset_weight = 0.18`, uncapped trend runners).
  - `v3-meds1-multi-sleeve`: Medium-horizon S1 (`0.80`) + S2 (`0.20`) + S4 carry (`0.15`, `carry_min_pair_correlation = 0.65`), 8 slots, `max_single_asset_weight = 0.15`.
  - `v3-meds1-with-xyz` (**Opt-In Paper-Trial Profile**): `v3-meds1-diversified` combined with HIP-3 `xyz` TradFi Sleeve S5 (`enable_hip3_xyz_tradfi = true`, `s5_tradfi_budget = 0.20`, `tradfi_max_positions = 4`, `max_open_positions = 10`, `max_single_asset_weight = 0.15`).
  - `v2-legacy`: Conservative `v2.2.2` four-sleeve baseline.
- Keep `default_v2_system_config_seeds()` anchored to conservative `v2.2.2` strategy defaults so existing live databases never change behavior silently on upgrade.

---

### Execution Safety Guarantees (`PAPER` Mode)

1. `is_live_exchange_active(db, cfg)` remains `false` whenever `execution_mode == PAPER`.
2. `is_testnet_configured(cfg)` and `resolve_exchange_url(cfg)` never resolve `PAPER` traffic to Mainnet `/exchange`.
3. `HyperliquidHttpClient::post_exchange_action` rejects any call in `PAPER` mode with `Err(AegisError::SecurityViolation)` before nonce allocation, EIP-712 signing, or network I/O.
4. `HyperliquidWsManager` forces an empty wallet in `PAPER` mode at startup and on config reload, keeping User WS disabled even if `wallet_address` exists in `system_config`.
5. Native TWAP (`submit_twap_order`), live ALO scale-order batches (`submit_scale_orders_batch`), and exchange reconciliation remain strictly gated on `is_live_exchange_active`.

---

### Empirical 365-Day Hyperliquid Mainnet Validation Summary

All benchmarks ran in the production Rust `aegis-backtest` engine on 365-day Hyperliquid Mainnet `4h` data (`2,190` bars, real hourly funding, depth-based slippage, Wood fees, `trials = 25` DSR adjustment, `$10,000` initial equity):

#### Full-Year 365-Day A/B Comparison

| Universe | Profile | Return | Sharpe | Sortino | DSR | MaxDD | Calmar | PF | Trades |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Native-30** | `v2.2.2_baseline` | `-9.56%` | `-2.11` | `-2.67` | `0.000` | `12.20%` | `-0.78` | `0.81` | `689` |
| **Native-30** | `MedS1_pos6_none` (no cluster cap) | `+76.21%` | `+2.52` | `+4.17` | `0.739` | `12.16%` | `+6.27` | `1.77` | `421` |
| **Native-30** | **`MedS1_pos6_cap75_k2`** (`v3-meds1-diversified`) | **`+89.83%`** | **`+2.76`** | **`+4.52`** | **`0.813`** | **`10.02%`** | **`+8.97`** | **`1.82`** | **`428`** |
| **Native-40** | `v2.2.2_baseline` | `-10.77%` | `-2.36` | `-2.95` | `0.000` | `11.68%` | `-0.92` | `0.79` | `699` |
| **Native-40** | `MedS1_pos6_none` (no cluster cap) | `+47.02%` | `+1.89` | `+3.01` | `0.496` | `12.99%` | `+3.62` | `1.49` | `407` |
| **Native-40** | **`MedS1_pos6_cap75_k2`** (`v3-meds1-diversified`) | **`+69.77%`** | **`+2.29`** | **`+3.73`** | **`0.656`** | **`10.58%`** | **`+6.59`** | **`1.64`** | **`427`** |
| **Native-40** | `MultiSleeve_S1S2S4c65_cap75` (`v3-meds1-multi-sleeve`) | `+67.68%` | `+2.26` | — | `0.605` | `10.11%` | — | — | — |

#### Rolling Walk-Forward Out-of-Sample (`6 Folds x 45d OOS, 60d Train`) & Stress Checks

| Universe | Profile | OOS Compounded | Mean OOS Sharpe | Worst Fold DD | OOS PF | Winning Folds | 3x Cost Stress |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| **Native-30** | `v2.2.2_baseline` | `-23.42%` | `-4.68` | `10.27%` | `0.74` | `0/6` | — |
| **Native-30** | `MedS1_pos6_none` | `+22.66%` | `+0.55` | `12.80%` | `1.25` | `4/6` | — |
| **Native-30** | **`MedS1_pos6_cap75_k2`** | **`+48.97%`** | **`+1.86`** | **`11.83%`** | **`1.46`** | **`4/6`** | **`+70.44%` (`SR +2.43`)** |
| **Native-30** | `MultiSleeve_S1S2S4c65_cap75` | `+41.99%` | `+1.36` | `10.48%` | `1.34` | `4/6` | — |
| **Native-40** | `v2.2.2_baseline` | `-25.71%` | `-5.33` | `8.93%` | `0.72` | `1/6` | — |
| **Native-40** | `MedS1_pos6_none` | `+13.45%` | `+0.18` | `11.45%` | `1.20` | `3/6` | — |
| **Native-40** | **`MedS1_pos6_cap75_k2`** | **`+48.88%`** | **`+1.82`** | **`10.70%`** | **`1.42`** | **`4/6`** | **`+86.78%` (`SR +2.64`)** |

- **Capital Capacity (`Native-30 MedS1_pos6_cap75_k2`)**: `+85.12%` (`Sharpe +2.66`) at `$1M` and `+69.74%` (`Sharpe +2.41`) at `$5M`.
- **Parameter Plateau**: `32 / 32` tested grid cells across `max_open_positions in {6, 8, 10, 12}` and `corr_cluster_max_corr_threshold in {0.0, 0.70, 0.75, 0.80}` (`k = 2`) finished profitable (`Sharpe +0.90` to `+3.03`).

#### HIP-3 `xyz` TradFi Sleeve (`S5`) 365-Day Backtest Validation (45-Key `StrategyProfile`, `--trials 25`)

| Universe & Profile | Cost | Return | Sharpe | Sortino | DSR | MaxDD | PF | WR | Trades | S1 Attr | S5 Attr (Trades / Fees / Fund) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **XYZ-22** `S5` standalone (`v3-meds1-with-xyz`, `0.20` budget) | **1x** | `-7.64%` | `-1.44` | `-1.98` | `0.000` | `10.18%` | `0.81` | `59.43%` | `976` | `$+0.00` | `$-764.45` (`976` / `$262.9` / `$+90.3`) |
| **XYZ-22** `S5` standalone (`v3-meds1-with-xyz`, `0.20` budget) | **2x** | `-7.72%` | `-1.92` | `-2.52` | `0.000` | `10.04%` | `0.67` | `54.18%` | `478` | `$+0.00` | `$-772.33` (`478` / `$307.5` / `$+25.9`) |
| **XYZ-22** `S5` standalone (`v3-meds1-with-xyz`, `0.20` budget) | **3x** | `-8.39%` | `-2.28` | `-3.04` | `0.000` | `10.44%` | `0.60` | `49.56%` | `458` | `$+0.00` | `$-838.94` (`458` / `$411.9` / `$+23.6`) |
| **Combined-62** `v3-meds1-diversified` (pure crypto) | **1x** | **`+61.82%`** | **`+2.05`** | **`+3.15`** | `0.521` | `10.78%` | **`1.56`** | `55.15%` | `408` | `$+6,182.23` | `$+0.00` (`0`) |
| **Combined-62** `v3-meds1-diversified` (pure crypto) | **2x** | **`+72.16%`** | **`+2.34`** | **`+3.74`** | `0.638` | `10.15%` | **`1.63`** | `55.53%` | `416` | `$+7,215.67` | `$+0.00` (`0`) |
| **Combined-62** `v3-meds1-diversified` (pure crypto) | **3x** | **`+72.41%`** | **`+2.39`** | **`+3.85`** | `0.656` | `10.59%` | **`1.67`** | `55.88%` | `417` | `$+7,241.04` | `$+0.00` (`0`) |
| **Combined-62** `v3-meds1-with-xyz` (Crypto + S5)\* | **1x** | `+10.63%` | `+0.64` | `+0.94` | `0.086` | `15.30%` | `1.08` | `49.40%` | `587` | `$+1,258.49` | `$-195.11` (`130` / `$48.7` / `$+17.4`) |
| **Combined-62** `v3-meds1-with-xyz` (Crypto + S5) | **2x** | `+39.37%` | `+1.42` | `+2.09` | `0.281` | `10.15%` | `1.21` | `49.32%` | `888` | `$+4,374.42` | `$-437.35` (`181` / `$136.6` / `$+66.5`) |
| **Combined-62** `v3-meds1-with-xyz` (Crypto + S5) | **3x** | `+39.00%` | `+1.55` | `+2.33` | `0.326` | `10.54%` | `1.26` | `47.84%` | `834` | `$+4,175.04` | `$-274.91` (`131` / `$144.6` / `$+42.6`) |

*\*On `Combined-62` `v3-meds1-with-xyz` at `1x`, intra-year MaxDD reached `15.30%`, triggering `847` Tier-3 drawdown-halt bars (`max_daily_drawdown_pct = 0.15`). Runs at `2x`/`3x` avoided the halt (`0` halt bars, `MaxDD 10.15%/10.54%`, `+39.37%/+39.00%`) yet still trailed pure crypto `v3-meds1-diversified` (`+61.82%` to `+72.41%`).*

| Universe & Profile (`6 Folds x 45d OOS, 60d Train`) | OOS Compounded | Mean OOS Return | Mean OOS Sharpe | Worst Fold DD | OOS PF | OOS Trades | Winning Folds | Per-Fold OOS Returns (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **XYZ-22** `S5` standalone (`v3-meds1-with-xyz`) | `-0.74%` | `-0.06%` | `-0.25` | `7.08%` | `1.01` | `1,372` | `3/6` | `[-1.73, +4.69, -1.03, -6.66, +2.19, +2.20]` |
| **Combined-62** `v3-meds1-diversified` (pure crypto) | **`+48.88%`** | **`+7.22%`** | **`+1.82`** | `10.70%` | **`1.42`** | `325` | **`4/6`** | `[-0.86, +5.57, +13.32, -2.81, +23.62, +4.48]` |
| **Combined-62** `v3-meds1-with-xyz` (Crypto + S5) | `-1.98%` | `+0.43%` | `-0.61` | `11.18%` | `1.02` | `620` | `1/6` | `[-4.45, -0.41, -7.92, -9.38, +29.21, -4.46]` |

- **Honest S5 Gate Verdict**: Standalone `XYZ-22` S5 signal exits (`CLOSE + FLIP + REDUCE + TP`) earned `+$1,325.24` (`65.0%` win rate across `871` exits, plus `$+90.3` funding), and 6-fold OOS finished near breakeven (`-0.74%`, `PF 1.01`, `3/6` winning folds). However, pairing a 1d mean-reversion sleeve with `v3-meds1-with-xyz`'s wide `5.0 ATR` crypto trend stops and disabled early-loser invalidation produced `105` tail stop-outs (`-$2,089.69`) and negative full-year standalone return (`-7.64%` at 1x, `-8.39%` at 3x). On `Combined-62`, pure crypto `v3-meds1-diversified` decisively outperformed `v3-meds1-with-xyz` across every metric (`+61.82%` / `SR +2.05` / `OOS +48.88%` vs `+10.63%` / `SR +0.64` / `OOS -1.98%` at 1x, and `+72.16%`–`+72.41%` vs `+39.37%`–`+39.00%` at 2x–3x), matching `Native-40` OOS bit-for-bit. Therefore `enable_hip3_xyz_tradfi` stays `false` by default, `v3-meds1-diversified` is the primary recommended profile, and `v3-meds1-with-xyz` ships strictly as an opt-in experimental paper-trial profile.
- **Research Caveats**: The 365-day dataset (`2025-12` to `2026-12`) was predominantly a crypto bear market (`BTC`/`alts` fell `-49%` to `-72%`), and public Hyperliquid history excludes delisted contracts. Validate forward behavior in live read-only Mainnet `PAPER` mode before increasing live capital.

---

### Upgrade Guide (`v2.2.2` -> `v3.0.0`)

1. Build the locked release binary with `CARGO_TARGET_DIR="$PWD/target" cargo build --release --workspace --locked`.
2. Run `aegis-quant db --init` against your MariaDB database. This refreshes `v_assets_sleeve_s3`, seeds new opt-in `v3.0.0` keys with safe disabled defaults, and updates `platform_version` to `3.0.0` without altering any existing table schema or live strategy overrides.
3. To trial `v3.0.0` strategies safely on live Mainnet feeds before modifying production, follow [docs/V3_PAPER_MAINNET_TRIAL.md](docs/V3_PAPER_MAINNET_TRIAL.md).
4. To activate a `v3.0.0` profile on a target database, preview with `aegis-quant config apply-profile <profile> --dry-run` and apply with `--apply`.

---

## [2.2.2] — Baseline

Production four-sleeve Hyperliquid L1 baseline (`S1` Carry-Momentum, `S2` Trend-Breakout, `S3` Event-Reversion / `RotationalChop`, and `S4` Delta-Neutral Carry Pairs) on MariaDB 13.0 Rolling (11 InnoDB tables + 7 SQL views + derived `v_assets_sleeve_s4`).

### Highlights
- **Sleeve 4 Carry Pair Risk & Execution Parity**:
  - Implement two-tier carry pair-spread stop (`carry_pair_sl_pct = 0.030`) and single-leg catastrophe stop (`carry_leg_emergency_sl_pct = 0.060`) in `aegis-risk`, `aegis-execution`, and `aegis-backtest`.
  - Enforce atomic pair entry, atomic peer exit, pre-signal unhedged leg cleanup (`carry_unhedged_max_hold_hours = 2.0`), and zero `take_profit_px` preservation for `CARRY_PAIR` positions across all DB write paths.
  - Isolate normalized 4h funding EWMA and unshrunk funding forecast for Sleeve 4 carry legs while excluding active carry legs from conflicting directional sleeves.
- **Core Platform (`v2.2.0`–`v2.2.2`)**:
  - Four-sleeve allocator with 90-day dynamic Sharpe budget tilting, switchable `BetaNeutralizationMode` (`subspace_projection`, `btc_hedge_leg`, `beta_tilt`), realized EWMA volatility targeting, 30-day Ledoit-Wolf empirical covariance sigma gate (with single-bar price discontinuity filtering), graduated drawdown tiers (`-5% / -10% / -15%`), 3x maintenance-margin liquidation buffer, and 1R partial take-profit.
  - Hyperliquid 6-tier fee schedule (`wood` through `diamond`), signed live maker rebates, walk-cost L2 sizing, native Hyperliquid TWAP (`twapOrder`/`twapCancel`), multi-rung passive ALO scale orders, 2-connection WebSocket manager, and 1:1 exchange reconciliation.
  - Loopback-by-default authenticated Axum REST/SSE dashboard (`web/static/`) and hardened `systemd`/MariaDB deployment automation (`deploy/`).
