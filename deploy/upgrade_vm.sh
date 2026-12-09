#!/usr/bin/env bash
# Upgrade the Aegis Quant binary on a provisioned VM and restart the service.
#
# Usage:
#   sudo deploy/upgrade_vm.sh [branch-or-ref]
#
# Assumes the host was provisioned with deploy/bootstrap_vm.sh:
#   - AEGIS_ROOT=/home/fedora/aegis (source checkout and cargo target)
#   - binary installed at /home/fedora/aegis/bin/aegis-quant
#   - systemd unit aegis-quant.service
set -euo pipefail

REF="${1:-main}"
AEGIS_ROOT="${AEGIS_ROOT:-/home/fedora/aegis}"
BIN_DIR="${AEGIS_ROOT}/bin"
SERVICE="aegis-quant.service"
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

echo "[1/5] Fetching ${REF}"
git config --global --add safe.directory "${AEGIS_ROOT}" 2>/dev/null || true
git -C "${AEGIS_ROOT}" fetch --all --prune
git -C "${AEGIS_ROOT}" checkout "${REF}"
git -C "${AEGIS_ROOT}" pull --ff-only

echo "[2/5] Building release binary"
"${CARGO}" build --release --workspace --manifest-path "${AEGIS_ROOT}/Cargo.toml"

echo "[3/5] Installing binary"
mkdir -p "${BIN_DIR}"
install -m 0755 "${AEGIS_ROOT}/target/release/aegis-quant" "${BIN_DIR}/aegis-quant"
chcon -t bin_t "${BIN_DIR}/aegis-quant" 2>/dev/null || true

echo "[4/5] Restarting ${SERVICE}"
systemctl restart "${SERVICE}"

echo "[5/5] Verifying service and database health"
systemctl is-active "${SERVICE}"
"${BIN_DIR}/aegis-quant" status --json
journalctl -u "${SERVICE}" -n 20 --no-pager
