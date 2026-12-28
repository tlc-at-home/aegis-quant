# Aegis Quant — OCI Live Deployment & Zero-Split-Brain Migration Runbook

This runbook deploys **Aegis Quant** (binary version `3.2.0`; latest GitHub Release tag [`v3.2.3`](https://github.com/tlc-at-home/aegis-quant/releases/tag/v3.2.3)) onto **Oracle Linux 10** (`aarch64` / `VM.Standard.A1.Flex`, or `x86_64`) using prebuilt `almalinux:8` release tarballs (`GLIBC <= 2.28`) and migrates state from an existing Fedora VM with zero split-brain risk.

> [!NOTE]
> `Cargo.toml` and `PLATFORM_VERSION` remain `3.2.0` because `v3.2.1`–`v3.2.3` were OCI packaging and CI pipeline releases. On `main` (post-`v3.2.3`), PR #19 fixed Oracle Linux 10.2 `os-release` sourcing, MariaDB `13.2` config validation, and SELinux `ReadWritePaths`; use `deploy/install_oci.sh` and `deploy/aegis-quant-oci.service` from `main` (or the next release after `v3.2.3`) on Oracle Linux 10.2.

---

## 1. Target Architecture & FHS Layout (Oracle Linux 10)

The OCI host runs the compiled `aegis-quant` binary directly without installing Rust, Cargo, or build toolchains on the production VM.

| Component | Path / Setting | Ownership & Mode | Notes |
| --- | --- | --- | --- |
| Service account | `aegis` (`nologin`, home `/var/lib/aegis-quant`) | System user/group | Dedicated unprivileged daemon account |
| Release tree | `/opt/aegis-quant/{bin,deploy,sql}` | `root:root`, binary `0755` | SELinux `bin_t` on `/opt/aegis-quant/bin/aegis-quant` |
| Operator CLI wrapper | `/usr/local/bin/aegis-ctl` | `0750 root:root` | SELinux `bin_t`; sources `/etc/aegis-quant/aegis-quant.env`, exports `AEGIS_ROOT=/var/lib/aegis-quant`, execs `/opt/aegis-quant/bin/aegis-quant --db /var/lib/aegis-quant/data/aegis_quant.db "$@"` |
| Runtime root & data | `/var/lib/aegis-quant`, `/var/lib/aegis-quant/data` | `0750` / `0700 aegis:aegis` | Holds `.aegis_master_key` (`0600 aegis:aegis`) and `backups/` (`0700`) |
| Logs directory | `/var/log/aegis-quant` | `0750 aegis:aegis` | Service also logs to `journald` |
| Environment file | `/etc/aegis-quant/aegis-quant.env` | `0600 root:root` | Stores `RUST_LOG=info`, `AEGIS_ROOT=/var/lib/aegis-quant`, and `AEGIS_DB_URL` |
| MariaDB backups | `/var/backups/aegis-mariadb` | `0700 root:root` | Compressed daily `mariadb-dump` archives (`0600`, 14-day retention) |
| MariaDB server | `13.2` default (`--mariadb-version` / `--use-distro-mariadb`) | `127.0.0.1:3306` | GPG-verified official MariaDB repo; auto-detected local Unix socket (`/var/lib/mysql/mysql.sock` or `/run/mysqld/mysqld.sock`); auto-tuned `innodb_buffer_pool_size` (`>= 10240 MiB` -> `2G`, `>= 5120` -> `1G`, `>= 2560` -> `512M`, else `256M`); `install_oci.sh` validates config via `--user=mysql` and a temp `--datadir` (PR #19) |
| Systemd unit | `/etc/systemd/system/aegis-quant.service` | `0644 root:root` | Installed from `/opt/aegis-quant/deploy/aegis-quant-oci.service`; `LoadCredential=aegis_master_key:...`, `UMask=0077`, `ProtectSystem=strict`, `ProtectHome=true`, `ReadWritePaths=/var/lib/aegis-quant/data -/var/log/aegis-quant` (omits MariaDB socket files to avoid SELinux `226/NAMESPACE` `mounton` denials on `mysqld_db_t:sock_file`), `MemoryDenyWriteExecute=true`, `SystemCallFilter=@system-service` |
| WebUI listener | `http://127.0.0.1:8000` | Loopback only | Requires `web_api_token` login (`HttpOnly; SameSite=Strict` cookie); never exposed publicly |
| SELinux | `Enforcing` | `bin_t` fcontext | Persistent `semanage fcontext` + `restorecon` applied by `install_oci.sh` and `upgrade_oci.sh` |

---

## 2. Pre-Flight OCI Console & Host Checks

Complete these checks in the OCI Console (`<COMPARTMENT_NAME>`, `<VCN_NAME>`, `<SUBNET_NAME>`) before bootstrapping the instance:

1. **VCN Security List & NSG Rules (Inbound TCP `22` Only):**
   - Allow inbound **TCP `22`** solely from your operator IP CIDR (`<OPERATOR_CIDR>/32`).
   - **Never open TCP `8000` (WebUI) or TCP `3306` (MariaDB)** in the VCN Security List, NSG, or host `firewalld`.
   - Keep outbound **TCP `443`** open for Hyperliquid REST/WebSocket feeds (`api.hyperliquid.xyz`), GitHub Releases, and OS/MariaDB package repositories.

2. **Enable OCI Boot Volume Backup Policy:**
   - Open **Compute -> Instances -> `<INSTANCE_NAME>` -> Boot Volume**.
   - Attach an **OCI Boot Volume Backup Policy** (scheduled daily/weekly snapshots) before importing live credentials or running live trading.

3. **Verify Host SELinux & OCI `chronyd` Time Sync:**
   - Connect via SSH and confirm SELinux is `Enforcing` and `chronyd` syncs against OCI's link-local NTP endpoint (`169.254.169.254`):

```bash
ssh -i <SSH_PRIVATE_KEY_PATH> opc@<OCI_PUBLIC_IP>
getenforce
chronyc tracking
chronyc sources -v
```

Accurate UTC synchronization is required for Hyperliquid API nonces and Fernet tokens.

---

## 3. One-Command Bootstrap (`install_oci.sh`)

Run `install_oci.sh` with `--mariadb-version 13.2 --skip-start` so MariaDB, the `aegis` user, `/opt/aegis-quant`, `/usr/local/bin/aegis-ctl`, SELinux labels, and backup timers are configured cleanly before migrating Fedora state.

### Option A — Download & Verify Standalone `install_oci.sh` from GitHub Releases

> [!IMPORTANT]
> The published `v3.2.3` release asset `install_oci.sh` predates PR #19 (OL 10.2 `os-release` sourcing, `AEGIS_VERSION`, `--user=mysql` + temp `--datadir` MariaDB `13.2` validation, and SELinux `ReadWritePaths`). Until a release after `v3.2.3` is published, use `deploy/install_oci.sh` and `deploy/aegis-quant-oci.service` from `main` on Oracle Linux 10.2.

```bash
curl -fsSL https://github.com/tlc-at-home/aegis-quant/releases/latest/download/install_oci.sh -o install_oci.sh
curl -fsSL https://github.com/tlc-at-home/aegis-quant/releases/latest/download/SHA256SUMS.txt -o SHA256SUMS.txt
sha256sum -c --ignore-missing SHA256SUMS.txt
sudo bash install_oci.sh --mariadb-version 13.2 --skip-start
```

### Option B — Install from a Local Verified Release Tarball

```bash
sha256sum -c SHA256SUMS.txt
sudo bash deploy/install_oci.sh \
  --tarball ./aegis-quant-vX.Y.Z-linux-aarch64.tar.gz \
  --sha256-file ./SHA256SUMS.txt \
  --mariadb-version 13.2 \
  --skip-start
```

Useful installer flags:
- `--version <vX.Y.Z|latest>` (default `latest`, currently `v3.2.3`; stored as `AEGIS_VERSION` so `/etc/os-release` cannot clobber it): GitHub Release tag to install. Note that `aegis-quant --version` prints `3.2.0` for `v3.2.1`–`v3.2.3`.
- `--mariadb-version <ver>` (default `13.2`): Official GPG-verified MariaDB Server major.minor series.
- `--use-distro-mariadb`: Install the OS distribution MariaDB package instead of the upstream MariaDB repository.
- `--skip-start`: Install and enable `aegis-quant.service` without starting the trading daemon (recommended before Stage 1 migration).
- `--repo <owner/repo>` (default `tlc-at-home/aegis-quant`): Override source repository for release downloads.

### Verify Bootstrap State

Confirm services, SELinux mode/contexts, loopback bindings, firewall rules, and Hyperliquid connectivity:

```bash
getenforce
ls -Z /opt/aegis-quant/bin/aegis-quant /usr/local/bin/aegis-ctl /usr/local/bin/aegis-mariadb-backup.sh
systemctl is-active mariadb.service chronyd.service firewalld.service aegis-mariadb-backup.timer
systemctl is-enabled aegis-quant.service
sudo firewall-cmd --list-all
ss -tlnp | grep -E '3306|8000'
curl -fsS -o /dev/null -w "dns=%{time_namelookup}s connect=%{time_connect}s tls=%{time_appconnect}s total=%{time_total}s\n" \
  -H "Content-Type: application/json" -d '{"type":"meta"}' https://api.hyperliquid.xyz/info
```

Expected state:
- `getenforce` prints `Enforcing` and binaries carry `bin_t`.
- `mariadb.service`, `chronyd.service`, `firewalld.service`, and `aegis-mariadb-backup.timer` are `active`.
- `aegis-quant.service` is `enabled` (`inactive` because of `--skip-start`).
- `firewalld` permits only `ssh`; MariaDB listens only on `127.0.0.1:3306`; port `8000` is not yet listening.
- `install_oci.sh` also runs the Hyperliquid `/info` RTT probe at step `[9/9]`.

---

## 4. Stage 1 Safe Rehearsal (Zero Split-Brain Risk)

Rehearse the full database and encrypted secret migration on OCI **while the Fedora live instance keeps trading undisturbed**.

### Why `STANDBY` Alone Is Insufficient When Open Positions Exist

In `crates/aegis-execution/src/engine.rs`, setting `trading_run_mode = 'STANDBY'` suspends the 3s scanner, 15s reconciler, 60s auxiliary sync, and Market WebSocket subscriptions. However, the **1s `PriorityMonitor` includes a safety fail-safe**: whenever `OPEN` positions or `WORKING` orders exist in MariaDB, `PriorityMonitor` remains active even in `STANDBY` to enforce protective stops and order chasing.

If an imported live snapshot retains `execution_mode = 'LIVE'` alongside open positions, `PriorityMonitor` would still be authorized (`is_live_exchange_active == true`) to post live `/exchange` stop or cancel requests using the copied `private_key`—creating a split-brain conflict with the live Fedora host. Furthermore, leaving `paper_market_data_source = 'mainnet'` would stream live marks into the rehearsal database and mutate local paper positions immediately.

To eliminate split-brain risk completely, `deploy/migrate_oci.sh import --standby` (the default import mode) enforces a **Triple Lock** in `system_config` and asserts all three keys via SQL before starting `aegis-quant.service`:

1. `execution_mode = 'PAPER'` — hard-blocks all `/exchange` payloads (`is_live_exchange_active == false` -> `SecurityViolation` fail-closed guard).
2. `paper_market_data_source = 'offline'` — disables live Hyperliquid `/info` and Market WebSocket feeds so copied positions remain frozen.
3. `trading_run_mode = 'STANDBY'` (with `trading_run_mode_reason = 'OCI Stage 1 rehearsal lock (PAPER + offline + STANDBY)'`) — suspends background polling loops and clears WS subscriptions.

### Stage 1 Exact Commands

1. **Export a live snapshot on the Fedora source host** (uses `mariadb-dump --single-transaction --routines --events --triggers --hex-blob`, captures `.aegis_master_key`, records SHA-256 checksums + 11-table row counts in `manifest.json`, and encrypts with AES-256-CBC PBKDF2 600,000 iterations; copy `deploy/migrate_oci.sh` from the release tarball or repo checkout if Fedora is on an older commit):

```bash
sudo /home/fedora/aegis/deploy/migrate_oci.sh export \
  --allow-live-snapshot \
  --source-root /home/fedora/aegis \
  --out /tmp/aegis-rehearsal.enc
```

Enter a strong passphrase interactively (or pass `--passphrase-file <PASSPHRASE_FILE>` with `0600` permissions so secrets never appear in process arguments).

2. **Transfer the encrypted bundle to OCI and delete the temporary copy on Fedora:**

```bash
scp -i <SSH_PRIVATE_KEY_PATH> /tmp/aegis-rehearsal.enc opc@<OCI_PUBLIC_IP>:/tmp/aegis-rehearsal.enc
rm -f /tmp/aegis-rehearsal.enc
```

3. **Import in `--standby` rehearsal mode on the OCI host:**

```bash
sudo /opt/aegis-quant/deploy/migrate_oci.sh import \
  --in /tmp/aegis-rehearsal.enc \
  --standby
rm -f /tmp/aegis-rehearsal.enc
```

Confirm `migrate_oci.sh` reports verified manifest checksums, 11/11 table row-count parity, the active Triple Lock (`PAPER + offline + STANDBY`), HTTP `200` on `/api/v1/health`, and `views_healthy_count == 7`.

4. **Open an SSH tunnel from your local workstation to inspect the loopback WebUI:**

```bash
ssh -i <SSH_PRIVATE_KEY_PATH> -N -L 8000:127.0.0.1:8000 opc@<OCI_PUBLIC_IP>
```

Open `http://127.0.0.1:8000` in your browser.

### Stage 1 Verification Checklist

Verify every item below on OCI before planning Stage 2 cutover:

- **WebUI Login (`web_api_token`):** Sign in at `http://127.0.0.1:8000` using your existing Fedora `web_api_token`. Successful login proves the migrated `.aegis_master_key` decrypted `web_api_token`.
- **Fernet Secret Decryption & Status:** Run `sudo /usr/local/bin/aegis-ctl status --json`. It fails closed if critical Fernet secrets (`web_api_token`, `private_key`) cannot decrypt. Confirm `"execution_mode": "PAPER"` and `"trading_run_mode": "STANDBY"`.
- **All 7 SQL Views Healthy:** Confirm `"views_healthy_count": 7` in both `curl -fsS http://127.0.0.1:8000/api/v1/health` and `sudo /usr/local/bin/aegis-ctl status --json`.
- **Historical Positions & PnL Parity:** Compare `OPEN` / `CLOSED` positions, `portfolio_snapshots` equity curve, and realized/unrealized PnL in the OCI WebUI against the Fedora dashboard.
- **Hyperliquid RTT Probe & Zero Exchange Traffic:** Confirm clean latency to `https://api.hyperliquid.xyz/info` and inspect `sudo journalctl -u aegis-quant.service -n 50 --no-pager` to confirm zero `/exchange` or decryption error entries.

---

## 5. Optional Private Mesh Remote WebUI Access (Tailscale / WireGuard)

Keep `aegis-quant.service` bound to `127.0.0.1:8000` and keep VCN port `8000` closed publicly. To reach the WebUI remotely without manual SSH port forwarding each time, use an encrypted private mesh:

- **Tailscale (Recommended):**
  1. Join the OCI instance to your tailnet (`sudo tailscale up --ssh` or standard `sudo tailscale up`).
  2. Connect over the tailnet using SSH port forwarding (`ssh -N -L 8000:127.0.0.1:8000 opc@<OCI_TAILSCALE_IP>`), **or** publish loopback `127.0.0.1:8000` strictly to your tailnet via `sudo tailscale serve --bg http://127.0.0.1:8000`.
  3. Keep `web_api_token` authentication enabled. If forwarding proxy headers locally, `web_trusted_proxies` in `system_config` remains empty unless explicitly configured with trusted proxy CIDRs.
- **WireGuard:**
  1. Configure `wg0` (`<WG_SUBNET>`) between your operator workstation and OCI (opening only the WireGuard UDP port on `firewalld`/VCN if OCI acts as the listener).
  2. Tunnel WebUI traffic with `ssh -N -L 8000:127.0.0.1:8000 opc@<OCI_WG_IP>` without changing `--host 127.0.0.1` or opening TCP `8000` on the public interface.

---

## 6. Stage 2 Atomic Live Cutover

Never allow both Fedora and OCI to run in `LIVE` mode at the same time. Execute these steps in strict order:

1. **Stop and disable `aegis-quant.service` on the Fedora source host FIRST:**

```bash
sudo systemctl disable --now aegis-quant.service
systemctl is-active aegis-quant.service || echo "Fedora service stopped"
systemctl is-enabled aegis-quant.service || echo "Fedora service disabled"
pgrep -a aegis-quant || echo "Zero running aegis-quant processes"
```

2. **Take the final quiesced export on Fedora (omit `--allow-live-snapshot` so the script enforces that the service is stopped) and copy to OCI:**

```bash
sudo /home/fedora/aegis/deploy/migrate_oci.sh export \
  --source-root /home/fedora/aegis \
  --out /tmp/aegis-cutover.enc
scp -i <SSH_PRIVATE_KEY_PATH> /tmp/aegis-cutover.enc opc@<OCI_PUBLIC_IP>:/tmp/aegis-cutover.enc
rm -f /tmp/aegis-cutover.enc
```

3. **Import and activate on OCI (`--activate` preserves the Fedora `LIVE` / `ACTIVE` runtime configuration):**

```bash
sudo /opt/aegis-quant/deploy/migrate_oci.sh import \
  --in /tmp/aegis-cutover.enc \
  --activate
rm -f /tmp/aegis-cutover.enc
```

4. **Verify live status and run 1:1 Hyperliquid reconciliation on OCI:**

```bash
sudo /usr/local/bin/aegis-ctl status --json
sudo /usr/local/bin/aegis-ctl cutover
sudo journalctl -u aegis-quant.service -n 50 --no-pager
```

Confirm:
- `status --json` reports `views_healthy_count == 7`, `execution_mode = "LIVE"`, and `trading_run_mode = "ACTIVE"`.
- `cutover` reconciles live Hyperliquid `clearinghouseState` positions, `openOrders`, and `extraAgents` 1:1 with zero unexpected position closes or discrepancies.
- Retain the stopped Fedora database and `.aegis_master_key` untouched for at least 7 days as an offline cold fallback.

---

## 7. Ongoing Operations & Fast Rollback

### 7.1 Zero-Build Upgrades (`upgrade_oci.sh`)

`upgrade_oci.sh` verifies SHA-256 release checksums, takes a pre-upgrade compressed `mariadb-dump` into `/var/backups/aegis-mariadb/`, backs up `/opt/aegis-quant/bin/aegis-quant` to `aegis-quant.prev` and a timestamped archive, installs updated binaries/scripts/SQL with SELinux `bin_t` labels, restarts `aegis-quant.service`, and checks `/api/v1/health` + `views_healthy_count == 7`:

```bash
# Upgrade to the latest GitHub Release (currently v3.2.3)
sudo /opt/aegis-quant/deploy/upgrade_oci.sh latest

# Upgrade to a pinned release tag and sync non-secret strategy defaults
sudo /opt/aegis-quant/deploy/upgrade_oci.sh v3.2.3 --sync-config
```

### 7.2 Daily MariaDB Backup Verification

`aegis-mariadb-backup.timer` invokes `/usr/local/bin/aegis-mariadb-backup.sh` daily, writing `0600` gzipped logical dumps to `/var/backups/aegis-mariadb/` and pruning files older than 14 days:

```bash
systemctl list-timers aegis-mariadb-backup.timer
sudo ls -lh /var/backups/aegis-mariadb/
sudo bash -c 'gzip -t /var/backups/aegis-mariadb/aegis_quant_*.sql.gz'
# Optional on-demand backup outside the daily timer:
sudo /usr/local/bin/aegis-mariadb-backup.sh
```

### 7.3 180-Day Hyperliquid Trade-Only API Agent Rotation

Hyperliquid API agent approvals expire after up to 180 days (see [README.md Section 5.2](../README.md#52-hyperliquid-api-agent-wallet--monitoring-only-vault-configuration)). Aegis Quant checks `extraAgents` at startup and logs a warning if the active signer is unregistered or expires within 7 days.

Rotate before expiry:
1. Keep your master wallet (`wallet_address`) cold; authorize a fresh **Trade-Only API Agent Wallet** in Hyperliquid under `More -> API`.
2. Update `private_key` (stored Fernet-encrypted in `system_config`) and `hyperliquid_agent_address` via the WebUI Settings panel (or `POST /api/v1/config`).
3. Restart the service and verify startup logs show clean `extraAgents` validation:

```bash
sudo systemctl restart aegis-quant.service
sudo journalctl -u aegis-quant.service -n 40 --no-pager
```

### 7.4 Fast Rollback

- **Binary rollback on OCI** (if an upgrade fails health or view checks):

```bash
sudo cp -a /opt/aegis-quant/bin/aegis-quant.prev /opt/aegis-quant/bin/aegis-quant
sudo restorecon -v /opt/aegis-quant/bin/aegis-quant
sudo systemctl restart aegis-quant.service
sudo /usr/local/bin/aegis-ctl status --json
```

- **Database rollback on OCI** (from a daily dump `aegis_quant_<STAMP>.sql.gz`, pre-upgrade dump `aegis_quant_pre_upgrade_<STAMP>.sql.gz`, or pre-import snapshot under `/var/backups/aegis-mariadb/pre-import-<UTC>/`):

```bash
sudo systemctl stop aegis-quant.service
sudo zcat /var/backups/aegis-mariadb/<BACKUP_FILE>.sql.gz | sudo mariadb aegis_quant
# If restoring across a key change from pre-import-<UTC>/, also restore .aegis_master_key.bak (0600 aegis:aegis) + restorecon
sudo systemctl start aegis-quant.service
sudo /usr/local/bin/aegis-ctl status --json
```

- **Emergency failback to Fedora:** Stop and disable `aegis-quant.service` on OCI **first** (`sudo systemctl disable --now aegis-quant.service`), migrate back any post-cutover state if trades occurred on OCI, then run `sudo systemctl enable --now aegis-quant.service` and `aegis-quant cutover` on Fedora.
