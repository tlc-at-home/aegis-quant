# Aegis Quant `v3.2.0` (Release `v3.2.4`) — Live Read-Only Mainnet `PAPER` Trial Runbook

This runbook configures an isolated `v3.2.0` paper-trading instance (`aegis_paper`) on port `8001`. It streams live Hyperliquid Mainnet market data while keeping your production `aegis_quant` database and port `8000` untouched.

> [!NOTE]
> `Cargo.toml` and `PLATFORM_VERSION` remain `3.2.0` (so `--version` and `/api/v1/health` report `3.2.0`), while the latest GitHub Release tag is [`v3.2.4`](https://github.com/tlc-at-home/aegis-quant/releases/tag/v3.2.4) (OCI packaging, CI, docs, and deploy-script updates). For prebuilt `aarch64`/`x86_64` Oracle Linux 10 deployments with MariaDB `13.2` and `aegis-ctl`, see [OCI_LIVE_DEPLOYMENT.md](OCI_LIVE_DEPLOYMENT.md).

---

## 1. Safety Guarantees & Prerequisites

In `PAPER` mode with `paper_market_data_source = 'mainnet'`, Aegis Quant enforces these hard boundaries:

- **Read-only Mainnet feeds:** `MarketWatcher`, `PriorityMonitor`, and Market WebSocket read live Hyperliquid Mainnet `/info` and `wss://api.hyperliquid.xyz/ws` feeds.
- **Hard `/exchange` block:** `is_live_exchange_active` stays `false`. `HyperliquidHttpClient::post_exchange_action` rejects every `/exchange` call with `SecurityViolation` before nonce allocation, signing, or network I/O.
- **User WS disabled:** `HyperliquidWsManager` forces an empty wallet in `PAPER` mode, even if `wallet_address` exists in `system_config`.
- **Local paper accounting:** Fills, stops, take-profits, and hourly funding accrual run locally in MariaDB (`aegis_paper`). Live L2 spread, depth, oracle, and single-shot walk-cost entry gates remain active.

### Build the `v3.2.0` Release Binary

Run this command from the repository root. Always set `CARGO_TARGET_DIR` so build artifacts do not fill `/tmp`:

```bash
CARGO_TARGET_DIR="$PWD/target" cargo build --release --workspace --locked
```

Confirm the binary version prints `3.2.0`:

```bash
./target/release/aegis-quant --version
```

---

## 2. Create Isolated MariaDB Database (`aegis_paper`) & Master Key (`./data/paper/`)

Keep the paper database and Fernet master key completely separate from production `./data/.aegis_master_key` and `aegis_quant`.

1. Create the dedicated paper data directory with `0700` permissions:

```bash
mkdir -p ./data/paper
chmod 700 ./data/paper
```

2. Generate a dedicated CSPRNG Fernet master key for the paper instance:

```bash
(umask 0077; ./target/release/aegis-quant db --generate-key > ./data/paper/.aegis_master_key)
chmod 600 ./data/paper/.aegis_master_key
```

3. Generate a strong 36-character MariaDB password and store it in your current shell:

```bash
PAPER_DB_PASS="$(umask 0077; openssl rand -base64 48 | tr -dc 'A-Za-z0-9' | head -c 36)"
export AEGIS_PAPER_DB_URL="mysql://aegis_paper:${PAPER_DB_PASS}@127.0.0.1:3306/aegis_paper"
```

4. Provision the isolated `aegis_paper` database and least-privilege `aegis_paper` user in MariaDB:

```bash
sudo mariadb <<SQL
CREATE DATABASE IF NOT EXISTS aegis_paper
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER IF NOT EXISTS 'aegis_paper'@'localhost' IDENTIFIED BY '${PAPER_DB_PASS}';
CREATE USER IF NOT EXISTS 'aegis_paper'@'127.0.0.1' IDENTIFIED BY '${PAPER_DB_PASS}';
ALTER USER 'aegis_paper'@'localhost' IDENTIFIED BY '${PAPER_DB_PASS}';
ALTER USER 'aegis_paper'@'127.0.0.1' IDENTIFIED BY '${PAPER_DB_PASS}';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, CREATE VIEW, SHOW VIEW, LOCK TABLES
  ON aegis_paper.* TO 'aegis_paper'@'localhost';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, CREATE VIEW, SHOW VIEW, LOCK TABLES
  ON aegis_paper.* TO 'aegis_paper'@'127.0.0.1';
FLUSH PRIVILEGES;
SQL
```

5. Optional: Save the paper DSN to a restricted `0600` file for reuse across shells:

```bash
(umask 0077; printf 'AEGIS_DB_URL=%s\n' "${AEGIS_PAPER_DB_URL}" > ./data/paper/aegis_paper.env)
chmod 600 ./data/paper/aegis_paper.env
```

---

## 3. Initialize Schema & Seed Defaults

Run `db --init` with `--db ./data/paper/aegis_paper.anchor`. The `--db` flag anchors key lookup to `./data/paper/.aegis_master_key` without creating a SQLite file.

```bash
AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant --db ./data/paper/aegis_paper.anchor db --init
```

Save the one-time `web_api_token` printed during initialization. You will use it to sign in to `http://127.0.0.1:8001`.

Verify that all 11 tables and 7 SQL views initialized cleanly:

```bash
AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant --db ./data/paper/aegis_paper.anchor status --json
```

---

## 4. Configure Mainnet `PAPER` Mode & Apply a `v3.2.0` Profile

### 4.1 Apply Paper Runtime Settings

Set `PAPER` mode, Mainnet read-only market data, uncapped paper sizing (`risk_capital_cap_usdc = 0.0`), `$10,000` starting paper equity, and dedicated port `8001`:

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper <<'SQL'
UPDATE system_config
SET config_value = CASE config_key
    WHEN 'execution_mode'            THEN 'PAPER'
    WHEN 'paper_market_data_source'  THEN 'mainnet'
    WHEN 'risk_capital_cap_usdc'     THEN '0.0'
    WHEN 'initial_paper_equity_usdc' THEN '10000.0'
    WHEN 'web_server_port'           THEN '8001'
    ELSE config_value
  END,
  updated_at_ms = UNIX_TIMESTAMP() * 1000
WHERE config_key IN (
  'execution_mode',
  'paper_market_data_source',
  'risk_capital_cap_usdc',
  'initial_paper_equity_usdc',
  'web_server_port'
);
SQL
```

### 4.2 Activate a Strategy Profile via CLI (Recommended)

Choose **one** profile for this paper instance:

- **Option A — Pure Crypto (`v3-meds1-diversified` / `MedS1_pos6_cap75_k2`):** Validated medium-horizon S1 (`7d/14d/21d`) with 30-day correlation anti-clustering (`rho >= 0.75`, max `2` same-side per cluster).

```bash
# Preview changes first (dry-run)
AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant --db ./data/paper/aegis_paper.anchor \
  config apply-profile v3-meds1-diversified --dry-run

# Apply changes to aegis_paper
AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant --db ./data/paper/aegis_paper.anchor \
  config apply-profile v3-meds1-diversified --apply
```

- **Option B — Crypto + HIP-3 `xyz` TradFi (`v3-meds1-with-xyz`, `C62 Opt1`):** Extends `v3-meds1-diversified` with Sleeve 5 TradeXYZ TradFi `trend_carry` perpetuals (`enable_hip3_xyz_tradfi = true`, `s1_carry_mom_budget = 0.88`, `s5_tradfi_budget = 0.12`, `tradfi_max_positions = 3`, `max_open_positions = 6` crypto slots, `max_single_asset_weight = 0.18`).

```bash
# Preview changes first (dry-run)
AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant --db ./data/paper/aegis_paper.anchor \
  config apply-profile v3-meds1-with-xyz --dry-run

# Apply changes to aegis_paper
AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant --db ./data/paper/aegis_paper.anchor \
  config apply-profile v3-meds1-with-xyz --apply
```

> **Note:** `StrategyProfile::parse_strict` also accepts aliases such as `MedS1_pos6_cap75_k2` (`v3-meds1-diversified`) and `v3-xyz` (`v3-meds1-with-xyz`). Profiles `v3-meds1-multi-sleeve` (`S1 0.80` + `S2 0.20` + `S4 0.15` with `carry_min_pair_correlation = 0.65`) and `v2-legacy` are also available through `config apply-profile`.
>
> **`v3.2.0` Liquidity & Exit Controls:** Fresh `v3.2.0` databases seed `core_min_open_interest_usdc = 5000000.0` (`$5M` Mainnet crypto OI floor), `breakeven_trigger_max_pct = 0.15` (`15%` breakeven cap), and 6 opt-in zero-DDL keys (`chop_profit_lock_enabled`, `chop_profit_lock_mfe_pct`, `chop_profit_lock_pullback_ratio`, `chop_profit_lock_min_floor_pct`, `signal_first_catastrophe_stop_enabled`, `catastrophe_stop_pct` — all disabled by default and isolated from S4/S5). Existing pre-`v3.2.0` paper databases keep their prior values on `db --init`; update `core_min_open_interest_usdc` / `breakeven_trigger_max_pct` explicitly (or preview `config sync-roadmap --dry-run`) to adopt the new defaults.

### 4.3 Direct SQL Fallback (Optional)

If you prefer applying profile overrides directly in MariaDB instead of using `config apply-profile`, run the SQL below. It mirrors all 45 keys in `StrategyProfile::V3MedS1Diversified::config_overrides()`.

1. Apply `v3-meds1-diversified` (`MedS1_pos6_cap75_k2`):

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper <<'SQL'
UPDATE system_config
SET config_value = CASE config_key
    WHEN 's1_momentum_horizon_mode'                 THEN 'medium'
    WHEN 's1_residual_momentum_enabled'             THEN 'false'
    WHEN 's1_momentum_weight'                       THEN '0.70'
    WHEN 's1_carry_weight'                          THEN '0.30'
    WHEN 'enable_correlation_cluster_diversification' THEN 'false'
    WHEN 'corr_cluster_max_corr_threshold'          THEN '0.75'
    WHEN 'corr_cluster_max_same_side'               THEN '2'
    WHEN 'corr_cluster_lookback_days'               THEN '30'
    WHEN 's1_carry_mom_budget'                      THEN '1.00'
    WHEN 's2_trend_breakout_budget'                 THEN '0.00'
    WHEN 's3_event_reversion_budget'                THEN '0.00'
    WHEN 'enable_chop_carry_rv'                     THEN 'false'
    WHEN 'enable_carry_sleeve'                      THEN 'false'
    WHEN 's4_carry_budget'                          THEN '0.00'
    WHEN 'carry_min_pair_correlation'               THEN '0.0'
    WHEN 'enable_hip3_xyz_tradfi'                   THEN 'false'
    WHEN 's5_tradfi_budget'                         THEN '0.20'
    WHEN 'tradfi_max_positions'                     THEN '4'
    WHEN 'enable_breadth_regime_gate'               THEN 'false'
    WHEN 'enable_beta_neutralization'               THEN 'false'
    WHEN 'enable_regime_budget_multipliers'         THEN 'false'
    WHEN 'enable_dynamic_sleeve_allocation'         THEN 'false'
    WHEN 'risk_per_trade_equity_pct'                THEN '0.0'
    WHEN 'max_entry_24h_extension_pct'              THEN '0.0'
    WHEN 'max_entry_ema24_atr_dev'                  THEN '0.0'
    WHEN 'enable_funding_hold_cost_gate'            THEN 'false'
    WHEN 'max_adverse_entry_funding_rate_hourly'    THEN '0.0'
    WHEN 'max_open_positions'                       THEN '6'
    WHEN 'max_single_asset_weight'                  THEN '0.18'
    WHEN 'max_net_exposure_ratio_of_gross'          THEN '1.0'
    WHEN 'solo_s1_max_weight'                       THEN '0.0'
    WHEN 'signal_exit_confirm_bars'                 THEN '2'
    WHEN 'stagnation_time_stop_hours'               THEN '0.0'
    WHEN 'partial_tp_1r_enabled'                    THEN 'false'
    WHEN 'profit_lock_tier2_trigger_pct'            THEN '0.0'
    WHEN 'profit_lock_tier3_trigger_pct'            THEN '0.0'
    WHEN 'max_take_profit_pct'                      THEN '0.0'
    WHEN 'take_profit_atr_mult'                     THEN '12.0'
    WHEN 'take_profit_default_pct'                  THEN '0.50'
    WHEN 'protective_stop_atr_mult'                 THEN '5.0'
    WHEN 'protective_stop_default_pct'              THEN '0.15'
    WHEN 'max_protective_stop_pct'                  THEN '0.0'
    WHEN 'breakeven_trigger_r'                      THEN '1.50'
    WHEN 'early_loser_invalidation_enabled'         THEN 'false'
    WHEN 'short_bottom_guard_mode'                  THEN 'conjunctive'
    ELSE config_value
  END,
  updated_at_ms = UNIX_TIMESTAMP() * 1000
WHERE config_key IN (
  's1_momentum_horizon_mode', 's1_residual_momentum_enabled',
  's1_momentum_weight', 's1_carry_weight',
  'enable_correlation_cluster_diversification',
  'corr_cluster_max_corr_threshold', 'corr_cluster_max_same_side', 'corr_cluster_lookback_days',
  's1_carry_mom_budget', 's2_trend_breakout_budget', 's3_event_reversion_budget',
  'enable_chop_carry_rv', 'enable_carry_sleeve', 's4_carry_budget', 'carry_min_pair_correlation',
  'enable_hip3_xyz_tradfi', 's5_tradfi_budget', 'tradfi_max_positions',
  'enable_breadth_regime_gate', 'enable_beta_neutralization', 'enable_regime_budget_multipliers',
  'enable_dynamic_sleeve_allocation', 'risk_per_trade_equity_pct',
  'max_entry_24h_extension_pct', 'max_entry_ema24_atr_dev',
  'enable_funding_hold_cost_gate', 'max_adverse_entry_funding_rate_hourly',
  'max_open_positions', 'max_single_asset_weight',
  'max_net_exposure_ratio_of_gross', 'solo_s1_max_weight',
  'signal_exit_confirm_bars', 'stagnation_time_stop_hours',
  'partial_tp_1r_enabled', 'profit_lock_tier2_trigger_pct', 'profit_lock_tier3_trigger_pct', 'max_take_profit_pct',
  'take_profit_atr_mult', 'take_profit_default_pct',
  'protective_stop_atr_mult', 'protective_stop_default_pct', 'max_protective_stop_pct',
  'breakeven_trigger_r', 'early_loser_invalidation_enabled', 'short_bottom_guard_mode'
);
SQL
```

2. Optional overlay to upgrade the SQL above to `v3-meds1-with-xyz` (`C62 Opt1`: `0.88` S1 / `0.12` S5, `6` crypto slots + `3` TradFi slots, `0.18` max weight):

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper <<'SQL'
UPDATE system_config
SET config_value = CASE config_key
    WHEN 's1_carry_mom_budget'     THEN '0.88'
    WHEN 'enable_hip3_xyz_tradfi'  THEN 'true'
    WHEN 's5_tradfi_budget'        THEN '0.12'
    WHEN 'tradfi_max_positions'    THEN '3'
    WHEN 'max_open_positions'      THEN '6'
    WHEN 'max_single_asset_weight' THEN '0.18'
    ELSE config_value
  END,
  updated_at_ms = UNIX_TIMESTAMP() * 1000
WHERE config_key IN (
  's1_carry_mom_budget',
  'enable_hip3_xyz_tradfi',
  's5_tradfi_budget',
  'tradfi_max_positions',
  'max_open_positions',
  'max_single_asset_weight'
);
SQL
```

---

## 5. Launch the Paper Daemon on Dedicated Port `8001`

1. Run a single-cycle smoke check (`--once`) to verify Mainnet discovery and candle warmup before starting the continuous loop:

```bash
RUST_LOG=info AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant \
  --db ./data/paper/aegis_paper.anchor \
  --once
```

2. Start the paper daemon bound to `127.0.0.1:8001` (foreground):

```bash
RUST_LOG=info AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant \
  --db ./data/paper/aegis_paper.anchor \
  run --host 127.0.0.1 --port 8001
```

3. Or run detached with a dedicated log file:

```bash
mkdir -p ./logs
nohup env RUST_LOG=info AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant \
  --db ./data/paper/aegis_paper.anchor \
  run --host 127.0.0.1 --port 8001 \
  > ./logs/aegis_paper_8001.log 2>&1 &
echo $! > ./data/paper/aegis_paper.pid
```

Open the WebUI at `http://127.0.0.1:8001` and log in with the `web_api_token` printed in Section 3.

---

## 6. Post-Launch Verification Checks

Run these five checks 30–60 seconds after startup so the 3-second scanner and Market WS have warmed up.

### Check 1: Health Endpoint (`/api/v1/health`)

```bash
curl -sS http://127.0.0.1:8001/api/v1/health | jq '{
  status,
  platform_version,
  database_name,
  execution_mode,
  trading_run_mode,
  tables_count,
  views_healthy_count
}'
```

Expected values:
- `status`: `"ok"`
- `platform_version`: `"3.2.0"`
- `database_name`: `"aegis_paper"`
- `execution_mode`: `"PAPER"`
- `tables_count`: `11`
- `views_healthy_count`: `7`

### Check 2: WebSocket Status (`ws_stream_status_json`)

```bash
mariadb -N -B -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper -e \
  "SELECT config_value FROM system_config WHERE config_key = 'ws_stream_status_json';" \
  | jq '{enabled, ws_url_redacted, market_connected, user_connected, market_subscription_count, user_subscription_count, status}'
```

Expected values:
- `enabled`: `true`
- `ws_url_redacted`: `"wss://api.hyperliquid.xyz/ws"`
- `market_connected`: `true`
- `user_connected`: `false`
- `user_subscription_count`: `0`

### Check 3: Zero `/exchange` Requests & No Live Exchange Orders

1. Confirm `system_config` routes strictly to `PAPER` + `mainnet`:

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper -e "
SELECT config_key, config_value
FROM system_config
WHERE config_key IN ('execution_mode', 'paper_market_data_source', 'web_server_port', 'risk_capital_cap_usdc', 'initial_paper_equity_usdc', 'enable_hip3_xyz_tradfi');
"
```

2. Confirm `telemetry_logs` and the daemon log contain zero `/exchange` submissions or `SecurityViolation` attempts:

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper -e "
SELECT level, component, message, created_at_ms
FROM telemetry_logs
WHERE message LIKE '%/exchange%' OR message LIKE '%SecurityViolation%'
ORDER BY id DESC
LIMIT 20;
"
```

```bash
grep -E '/exchange|SecurityViolation' ./logs/aegis_paper_8001.log || echo "OK: zero /exchange attempts logged"
```

3. Confirm paper positions never record live Hyperliquid exchange order or trigger IDs:

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper -e "
SELECT id, status, side, client_order_id, exchange_order_id, protective_stop_oid, take_profit_oid
FROM positions
WHERE (exchange_order_id IS NOT NULL AND exchange_order_id <> '')
   OR (protective_stop_oid IS NOT NULL AND protective_stop_oid <> '')
   OR (take_profit_oid IS NOT NULL AND take_profit_oid <> '')
LIMIT 20;
"
```

Expected result: `0` rows returned.

### Check 4: Dynamic `4h` Candle Lookback (`>= 200` Bars in `ohlcv_bars`)

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper -e "
SELECT
  COUNT(*) AS assets_with_4h_bars,
  SUM(CASE WHEN bar_cnt >= 200 THEN 1 ELSE 0 END) AS assets_ge_200_bars,
  MIN(bar_cnt) AS min_bars,
  MAX(bar_cnt) AS max_bars
FROM (
  SELECT asset_id, COUNT(*) AS bar_cnt
  FROM ohlcv_bars
  WHERE timeframe = '4h'
  GROUP BY asset_id
) t;
"
```

Expected result: Mature eligible assets reach `>= 200` bars (`204` bars at default `corr_cluster_lookback_days = 30`). Newly listed tokens with shorter Mainnet history may hold fewer than `200` bars.

If running `v3-meds1-with-xyz`, also verify HIP-3 `xyz` asset ingestion:

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper -e "
SELECT symbol, coin, asset_index, mark_price, day_volume_usdc, open_interest_usdc, is_core_eligible
FROM exchange_assets
WHERE coin LIKE 'xyz:%'
ORDER BY day_volume_usdc DESC
LIMIT 15;
"
```

### Check 5: Paper Funding Accrual (`funding_events`)

Once at least one `OPEN` paper position crosses a `:00 UTC` hourly settlement, `sync_paper_funding_events` accrues deterministic funding on the 60-second funding sync cycle (`dedup_key` formatted as `paper:<position_id>:<hour_ts_ms>`).

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper -e "
SELECT id, coin, FROM_UNIXTIME(event_time_ms / 1000) AS settlement_utc,
       usdc, position_szi, funding_rate, dedup_key
FROM funding_events
WHERE dedup_key LIKE 'paper:%'
ORDER BY event_time_ms DESC
LIMIT 20;
"
```

Verify cumulative funding updates on open paper positions:

```bash
mariadb -u aegis_paper -p"${PAPER_DB_PASS}" -h 127.0.0.1 aegis_paper -e "
SELECT p.id, a.symbol, p.side, p.status, p.funding_accrued_usdc, p.unrealized_pnl_usdc
FROM positions p
JOIN exchange_assets a ON a.id = p.asset_id
WHERE p.status = 'OPEN'
ORDER BY p.id DESC;
"
```

### Check 6: WebUI `S5 TradFi` Visibility & Manual Portfolio Digest (Optional)

- In the WebUI (`http://127.0.0.1:8001`), confirm the AQ Shield icons load, `Market Scanner` shows partitioned crypto and TradFi counts, the open-holdings cap badge separates crypto (`crypto_open_count`/`crypto_max_positions`) from TradFi (`tradfi_open_count`/`tradfi_max_positions`), and the `S5 TradFi` tab renders when `enable_hip3_xyz_tradfi = true`.
- To verify the `v3.1.2` alert/digest pipeline manually when Telegram or Discord credentials are configured:

```bash
AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant --db ./data/paper/aegis_paper.anchor alert --digest
```

*(Local MariaDB connections auto-detect `/var/lib/mysql/mysql.sock` and `/run/mysqld/mysqld.sock` since `v3.2.1`.)*

---

## 7. Empirical Reference Benchmarks & HIP-3 `xyz` (`S5`) Validation

### 7.1 Validated Native Crypto Baseline (`v3-meds1-diversified`)

Reference 365-day Hyperliquid Mainnet backtest results (`aegis-backtest`, `$10,000` equity, real hourly funding, Wood fees, `trials = 25`):

| Universe | Profile | 365d Return | Sharpe | MaxDD | 6-Fold OOS Return | Mean OOS Sharpe | 3x Cost Stress |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| **Native-30** | `v2.2.2_baseline` | `-9.56%` | `-2.11` | `12.20%` | `-23.42%` | `-4.68` | — |
| **Native-30** | `v3-meds1-diversified` (`MedS1_pos6_cap75_k2`) | **`+89.83%`** | **`+2.76`** | **`10.02%`** | **`+48.97%`** | **`+1.86`** | `+70.44%` (`SR +2.43`) |
| **Native-40** | `v2.2.2_baseline` | `-10.77%` | `-2.36` | `11.68%` | `-25.71%` | `-5.33` | — |
| **Native-40** | `v3-meds1-diversified` (`MedS1_pos6_cap75_k2`) | **`+69.77%`** | **`+2.29`** | **`10.58%`** | **`+48.88%`** | **`+1.82`** | `+86.78%` (`SR +2.64`) |

### 7.2 Historical `v3.0.0` HIP-3 `xyz` (`S5`) Empirical Backtest Validation

All historical S5 results below ran in the earlier `v3.0.0` `aegis-quant` binary (pre-`trend_carry` / `$15M` OI default, `aegis-backtest`, 45-key `StrategyProfile`, `--trials 25`) on 365-day Hyperliquid Mainnet `4h` datasets (`XYZ-22` and `Combined-62`, `$10,000` starting equity, real hourly funding, depth-based slippage, Wood fees):

#### Full 365-Day + `1x / 2x / 3x` Cost Stress (`--cost-stress-suite`)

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

*\*On `Combined-62` `v3-meds1-with-xyz` at `1x` cost, intra-year MaxDD reached `15.30%`, triggering `847` Tier-3 drawdown-halt bars (`max_daily_drawdown_pct = 0.15`). Runs at `2x`/`3x` avoided the halt (`0` halt bars, `MaxDD 10.15%/10.54%`, `+39.37%/+39.00%`) yet still trailed pure crypto `v3-meds1-diversified` (`+61.82%` to `+72.41%`).*

#### Rolling 6-Fold Walk-Forward OOS (`--walk-forward-folds 6 --train-days 60 --test-days 45`)

| Universe & Profile | OOS Compounded | Mean OOS Return | Mean OOS Sharpe | Worst Fold DD | OOS PF | OOS Trades | Winning Folds | Per-Fold OOS Returns (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **XYZ-22** `S5` standalone (`v3-meds1-with-xyz`) | `-0.74%` | `-0.06%` | `-0.25` | `7.08%` | `1.01` | `1,372` | `3/6` | `[-1.73, +4.69, -1.03, -6.66, +2.19, +2.20]` |
| **Combined-62** `v3-meds1-diversified` (pure crypto) | **`+48.88%`** | **`+7.22%`** | **`+1.82`** | `10.70%` | **`1.42`** | `325` | **`4/6`** | `[-0.86, +5.57, +13.32, -2.81, +23.62, +4.48]` |
| **Combined-62** `v3-meds1-with-xyz` (Crypto + S5) | `-1.98%` | `+0.43%` | `-0.61` | `11.18%` | `1.02` | `620` | `1/6` | `[-4.45, -0.41, -7.92, -9.38, +29.21, -4.46]` |

#### Empirical Profile Guidance

- **Primary recommended profile (`v3-meds1-diversified`):** Outperforms `v3-meds1-with-xyz` across every metric (`+61.82%` to `+72.41%`, `Sharpe +2.05` to `+2.39`, `MaxDD 10.15%–10.78%` across 1x–3x cost stress on `Combined-62`). On 6-fold OOS, `Combined-62` `v3-meds1-diversified` matched `Native-40` bit-for-bit (`+48.88%`, `MeanSR +1.82`, `PF 1.42`, `4/6` winning folds), confirming clean HIP-3 TradFi isolation when `enable_hip3_xyz_tradfi = false`.
- **Opt-in experimental paper-trial profile (`v3-meds1-with-xyz`):** Standalone `XYZ-22` S5 signal exits (`CLOSE + FLIP + REDUCE + TP`) earned **`+$1,325.24`** (`65.0%` win rate across `871` exits, plus `$+90.3` funding), and 6-fold OOS finished near breakeven (`-0.74%`, `PF 1.01`, `3/6` winning folds). However, pairing a 1d mean-reversion sleeve with `v3-meds1-with-xyz`'s wide `5.0 ATR` crypto trend stops and disabled early-loser invalidation produced `105` tail stop-outs (`-$2,089.69`) and negative full-year standalone return (`-7.64%` at 1x, `-8.39%` at 3x), dragging `Combined-62` OOS down to `-1.98%`. Keep `enable_hip3_xyz_tradfi = false` in production and run `v3-meds1-with-xyz` strictly in isolated `PAPER` trials until dedicated tighter TradFi stop rules are validated.

### 7.3 `v3.1.0` Validated `C62 Opt1` (`trend_carry`, `$15M` OI Default) Results

In `v3.1.0`, `v3-meds1-with-xyz` (`s1_carry_mom_budget = 0.88`, `s5_tradfi_budget = 0.12`, `tradfi_max_positions = 3`, `max_open_positions = 6`, `max_single_asset_weight = 0.18`), `tradfi_signal_mode = trend_carry`, `tradfi_min_open_interest_usdc = 15000000.0` default, 21 zero-DDL `tradfi_*` keys, Round 4 cross-sleeve isolation, and the 7d/`5%` S5 drawdown brake passed all 5 Mainnet gates (`365d` `4h`, `$10,000` equity, `--trials 25`, Wood fees):

| Config | 1x Return / SR / MaxDD | 1x S5 Attr (Tr / WR) | 2x / 3x Return (S5) | 6-Fold OOS / MeanSR / WorstDD | OOS S5 (Wins) |
| --- | --- | --- | --- | --- | --- |
| **Gate 1 Pure Crypto** (`v3-meds1-diversified`, bit-exact) | `+34.17%` / `1.43` / `12.10%` | `$+0.00` (`0`) | `+19.85%` / `+35.19%` | `+23.76%` / `0.92` / `11.28%` | `$+0.00` (`4/6`) |
| **`C62 Opt1`** (`v3-meds1-with-xyz`, `$15M` OI default) | **`+46.02%` / `1.75` / `10.56%`** | **`+$825.49`** (`251` / `45.4%`) | `+24.48%` (`+$695.36`) / `+22.03%` (`+$638.97`) | **`+40.71%` / `1.46` / `9.13%`** | **`+$419.45`** (`5/6`, positive in all 6 folds) |

*Note: Existing databases previously seeded with `tradfi_min_open_interest_usdc = 100000.0` should explicitly set `tradfi_min_open_interest_usdc = 15000000.0` (or preview `config sync-roadmap --dry-run`) because `config apply-profile` only updates the 45-key `StrategyProfile` table.*

### 7.4 `v3.2.0` Verified Post-Code Mainnet Validation (`$5M` Crypto OI, `15%` Breakeven Cap, Chop Profit-Lock & Catastrophe Stop)

End-to-end results from the `v3.2.0` release binary on the 365-day Hyperliquid Mainnet `4h` dataset through `2026-12-22` (`$10,000` equity, `--trials 25`, Wood fees, `--cost-stress-suite`, 6-fold WF `60d/45d`, and recent chop slice `--eval-start-ms 1797177600000`):

| Candidate (`v3-meds1-with-xyz` unless noted) | 1x Return / SR / MaxDD | 2x / 3x Return | 6-Fold WF OOS / MeanSR / WorstDD (Wins) | Recent Chop Slice (`--eval-start-ms 1797177600000`) |
| --- | --- | --- | --- | --- |
| **Baseline Invariance** (`--core-min-oi 250000 --breakeven-max-pct 0.0`) | `+15.93%` / `0.84` / `10.87%` (PF `1.17`, DSR `0.123`) | `+40.32%` / `+15.91%` | `+24.34%` / `1.25` / `9.02%` (`4/6`) | `-2.09%` (DD `4.87%`, PF `1.54`, `15t`) |
| **Candidate A (`v3.2.0` default: `$5M` OI + `be_max = 0.15`) — WINNER** | **`+51.62%` / `1.80` / `9.45%` (PF `1.35`, DSR `0.423`)** | **`+42.12%` / `+43.08%`** | **`+43.54%` / `1.90` / `7.77%` (`5/6`)** | `-2.56%` (DD `3.57%`, PF `0.43`, `16t`) |
| **Candidate B** (`A` + `--chop-profit-lock true`) | `+14.40%` / `0.93` / `11.73%` (PF `1.15`, DSR `0.143`) | `+19.35%` / `+30.08%` | `+25.85%` / `1.34` / `8.07%` (`5/6`) | `-1.94%` (DD `3.13%`, PF `1.11`, `18t`) |
| **Candidate C** (`A` + `--signal-first-catastrophe-stop true --catastrophe-stop-pct 0.30`) | `+46.43%` / `1.70` / `8.17%` (PF `1.33`, DSR `0.382`) | `+60.25%` / `+52.45%` | `+24.45%` / `1.26` / `9.72%` (`4/6`) | `-2.56%` (DD `3.57%`, PF `0.43`, `16t`) |
| **Candidate D** (`A` + chop profit-lock + catastrophe stop `0.30`) | `+29.79%` / `1.49` / `12.40%` (PF `1.30`, DSR `0.305`) | `+25.81%` / `+19.58%` | `+23.38%` / `1.22` / `8.24%` (`5/6`) | `-1.94%` (DD `3.13%`, PF `1.11`, `18t`) |
| **Pure Crypto** (`v3-meds1-diversified`, `$5M` OI + `be_max = 0.15`) | `+57.63%` / `1.85` / `9.88%` (PF `1.39`, DSR `0.442`) | `+53.16%` / `+49.61%` | `+29.67%` / `1.42` / `9.33%` (`6/6`) | `-0.75%` (DD `2.77%`, PF `0.30`, `7t`) |

**Recommended `aegis_paper` Configuration — Candidate A (`v3.2.0` defaults):** Set `core_min_open_interest_usdc = 5000000.0` and `breakeven_trigger_max_pct = 0.15`, while keeping `chop_profit_lock_enabled = false` and `signal_first_catastrophe_stop_enabled = false` as opt-in tools. Candidate A dominated 6-fold OOS walk-forward (`+43.54%`, `MeanSR 1.90`, `WorstDD 7.77%`, `5/6` wins) with a balanced Long (`+$1,895`) / Short (`+$1,737`) book and resilient `3x` cost stress (`+43.08%`).

*Note: Existing databases seeded prior to `v3.2.0` should explicitly update `core_min_open_interest_usdc = 5000000.0` and `breakeven_trigger_max_pct = 0.15` (or preview `config sync-roadmap --dry-run`) to adopt the `v3.2.0` defaults.*

---

## 8. Stopping or Resetting the Paper Trial

1. Stop the detached paper daemon cleanly (`SIGTERM`):

```bash
kill -TERM "$(cat ./data/paper/aegis_paper.pid)"
```

2. To wipe and reinitialize only the paper database (leaving production `aegis_quant` untouched):

```bash
AEGIS_DB_URL="${AEGIS_PAPER_DB_URL}" \
  ./target/release/aegis-quant --db ./data/paper/aegis_paper.anchor \
  db --init --force
```

Type `DROP aegis_paper` at the interactive prompt, then re-run Section 4 to reapply `PAPER` mode and your chosen profile.
