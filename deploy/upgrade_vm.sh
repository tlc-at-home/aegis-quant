#!/usr/bin/env bash
# Upgrade the Aegis Quant binary on a provisioned VM and restart the service.
#
# Usage:
#   sudo deploy/upgrade_vm.sh [branch-or-ref] [--sync-config]
#
# Assumes the host was provisioned with deploy/bootstrap_vm.sh:
#   - AEGIS_ROOT=/home/fedora/aegis (source checkout and cargo target)
#   - binary installed at /home/fedora/aegis/bin/aegis-quant
#   - systemd unit aegis-quant.service
set -euo pipefail

REF=""
SYNC_CONFIG=0
for arg in "$@"; do
  case "${arg}" in
    --sync-config)
      SYNC_CONFIG=1
      ;;
    -h|--help)
      echo "Usage: sudo deploy/upgrade_vm.sh [branch-or-ref] [--sync-config]"
      exit 0
      ;;
    -*)
      echo "ERROR: Unknown option '${arg}'" >&2
      echo "Usage: sudo deploy/upgrade_vm.sh [branch-or-ref] [--sync-config]" >&2
      exit 2
      ;;
    *)
      if [[ -z "${REF}" ]]; then
        REF="${arg}"
      else
        echo "ERROR: Unexpected extra positional argument '${arg}'" >&2
        exit 2
      fi
      ;;
  esac
done
REF="${REF:-v2.2}"

AEGIS_ROOT="${AEGIS_ROOT:-/home/fedora/aegis}"
export CARGO_TARGET_DIR="${AEGIS_ROOT}/target"
DATA_DIR="${AEGIS_ROOT}/data"
BIN_DIR="${AEGIS_ROOT}/bin"
ENV_FILE="${AEGIS_ENV_FILE:-/etc/aegis-quant.env}"
SERVICE="aegis-quant.service"

if [[ -z "${AEGIS_DB_URL:-}" && -r "${ENV_FILE}" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
fi

if [[ -z "${CARGO:-}" ]]; then
  if [[ -n "${SUDO_USER:-}" && -x "/home/${SUDO_USER}/.cargo/bin/cargo" ]]; then
    CARGO="/home/${SUDO_USER}/.cargo/bin/cargo"
  elif [[ -x "${HOME}/.cargo/bin/cargo" ]]; then
    CARGO="${HOME}/.cargo/bin/cargo"
  else
    CARGO="$(command -v cargo)"
  fi
fi

if [[ ! -d "${AEGIS_ROOT}/.git" ]]; then
  echo "ERROR: ${AEGIS_ROOT} is not a git checkout" >&2
  exit 1
fi

echo "[1/6] Fetching ${REF}"
git config --global --add safe.directory "${AEGIS_ROOT}" 2>/dev/null || true
git -C "${AEGIS_ROOT}" fetch --all --prune
git -C "${AEGIS_ROOT}" checkout "${REF}"
git -C "${AEGIS_ROOT}" pull --ff-only

if [[ -n "${AEGIS_TEST_DB_URL:-}" ]]; then
  echo "[2/6] Running full workspace library unit tests (AEGIS_TEST_DB_URL set)"
  "${CARGO}" test --workspace --lib --manifest-path "${AEGIS_ROOT}/Cargo.toml"
else
  echo "[2/6] Running non-DB workspace library unit tests (set AEGIS_TEST_DB_URL to run DB-backed tests)"
  "${CARGO}" test -p aegis-core -p aegis-db -p aegis-signals -p aegis-risk -p aegis-backtest -p aegis-web --lib --manifest-path "${AEGIS_ROOT}/Cargo.toml"
fi

echo "[3/6] Building release binary"
"${CARGO}" build --release --workspace --manifest-path "${AEGIS_ROOT}/Cargo.toml"

echo "[4/6] Backing up previous binary and installing new release binary"
mkdir -p "${BIN_DIR}"
if [[ -f "${BIN_DIR}/aegis-quant" ]]; then
  cp -a "${BIN_DIR}/aegis-quant" "${BIN_DIR}/aegis-quant.prev"
fi
install -m 0755 "${AEGIS_ROOT}/target/release/aegis-quant" "${BIN_DIR}/aegis-quant"
chcon -t bin_t "${BIN_DIR}/aegis-quant" 2>/dev/null || true

if [[ "${SYNC_CONFIG}" -eq 1 ]]; then
  echo "[4b/6] Syncing v2.2 system_config defaults (--sync-config)"
  "${BIN_DIR}/aegis-quant" --db "${DATA_DIR}/aegis_quant.db" db --init
  if command -v mariadb >/dev/null 2>&1; then
    DB_NAME="$(python3 -c '
import os, re, urllib.parse
url = os.environ.get("AEGIS_DB_URL", "")
parsed = urllib.parse.urlparse(url)
db = parsed.path.lstrip("/") if parsed.path else ""
print(db if re.fullmatch(r"[A-Za-z0-9_]+", db) else "aegis_quant")
')"
    TS_MS="$(date +%s%3N)"
    mariadb "${DB_NAME}" <<SQL
UPDATE system_config SET config_value = '0.40', updated_at_ms = ${TS_MS} WHERE config_key = 's1_carry_mom_budget';
UPDATE system_config SET config_value = '0.35', updated_at_ms = ${TS_MS} WHERE config_key = 's2_trend_breakout_budget';
UPDATE system_config SET config_value = '0.10', updated_at_ms = ${TS_MS} WHERE config_key = 's3_event_reversion_budget';
UPDATE system_config SET config_value = '0.15', updated_at_ms = ${TS_MS} WHERE config_key = 's4_carry_budget';
UPDATE system_config SET config_value = '0.75', updated_at_ms = ${TS_MS} WHERE config_key = 'carry_min_spread_bps';
UPDATE system_config SET config_value = '3', updated_at_ms = ${TS_MS} WHERE config_key = 'carry_max_pairs';
SQL
  fi
fi

echo "[5/6] Restarting ${SERVICE}"
systemctl restart "${SERVICE}"

echo "[6/6] Verifying service and database health (views_healthy_count == 7)"
systemctl is-active "${SERVICE}"
STATUS_JSON="$("${BIN_DIR}/aegis-quant" --db "${DATA_DIR}/aegis_quant.db" status --json)"
echo "${STATUS_JSON}"
VIEWS_HEALTHY="$(printf '%s' "${STATUS_JSON}" | python3 -c '
import json, sys
data = json.load(sys.stdin)
health = data.get("health", data)
print(health.get("views_healthy_count", -1))
')"
if [[ "${VIEWS_HEALTHY}" != "7" ]]; then
  echo "ERROR: Expected views_healthy_count == 7, got '${VIEWS_HEALTHY}'." >&2
  echo "Rollback hint: cp -a \"${BIN_DIR}/aegis-quant.prev\" \"${BIN_DIR}/aegis-quant\" && systemctl restart \"${SERVICE}\"" >&2
  exit 1
fi
echo "Verified views_healthy_count == 7"
journalctl -u "${SERVICE}" -n 20 --no-pager
