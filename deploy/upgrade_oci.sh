#!/usr/bin/env bash
# =============================================================================
# Aegis Quant — OCI In-Place Release Upgrade Script
# Usage:
#   sudo /opt/aegis-quant/deploy/upgrade_oci.sh [vX.Y.Z|latest] [--tarball <path>] [--sha256-file <path>] [--sync-config] [--repo <owner/repo>]
# =============================================================================
set -euo pipefail

AEGIS_OPT_DIR="/opt/aegis-quant"
AEGIS_BIN_DIR="${AEGIS_OPT_DIR}/bin"
AEGIS_DEPLOY_DIR="${AEGIS_OPT_DIR}/deploy"
AEGIS_SQL_DIR="${AEGIS_OPT_DIR}/sql"
BACKUP_DIR="/var/backups/aegis-mariadb"
ENV_FILE="/etc/aegis-quant/aegis-quant.env"
SYSTEMD_DIR="/etc/systemd/system"
SERVICE="aegis-quant.service"
CTL_BIN="/usr/local/bin/aegis-ctl"
BACKUP_SCRIPT="/usr/local/bin/aegis-mariadb-backup.sh"

VERSION="latest"
VERSION_SET=0
TARBALL_PATH=""
SHA256_FILE=""
SYNC_CONFIG=0
REPO="${REPO:-tlc-at-home/aegis-quant}"

usage() {
    cat <<'EOF'
Usage:
  sudo /opt/aegis-quant/deploy/upgrade_oci.sh [vX.Y.Z|latest] [OPTIONS]

Options:
  --tarball <path>       Upgrade from a local release tarball
  --sha256-file <path>   Verify --tarball against a SHA256SUMS file
  --sync-config          Run aegis-ctl db --init and config sync-roadmap (--dry-run/--apply)
  --repo <owner/repo>    GitHub repository (default: tlc-at-home/aegis-quant)
  -h, --help             Show this help message and exit
EOF
}

require_arg_value() {
    local flag="$1"
    if [ "$#" -lt 2 ] || [ -z "$2" ]; then
        echo "ERROR: ${flag} requires a non-empty argument" >&2
        exit 2
    fi
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --tarball)
            require_arg_value "$1" "${2:-}"
            TARBALL_PATH="$2"
            shift 2
            ;;
        --sha256-file)
            require_arg_value "$1" "${2:-}"
            SHA256_FILE="$2"
            shift 2
            ;;
        --sync-config)
            SYNC_CONFIG=1
            shift
            ;;
        --repo)
            require_arg_value "$1" "${2:-}"
            REPO="$2"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        -*)
            echo "ERROR: Unknown option '$1'" >&2
            usage >&2
            exit 2
            ;;
        *)
            if [ "${VERSION_SET}" -eq 0 ]; then
                VERSION="$1"
                VERSION_SET=1
                shift
            else
                echo "ERROR: Unexpected extra positional argument '$1'" >&2
                usage >&2
                exit 2
            fi
            ;;
    esac
done

if ! [[ "${REPO}" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]]; then
    echo "ERROR: Invalid --repo '${REPO}' (expected owner/repo)" >&2
    exit 2
fi
if ! [[ "${VERSION}" =~ ^[A-Za-z0-9._-]+$ ]]; then
    echo "ERROR: Invalid version '${VERSION}'" >&2
    exit 2
fi
if [ -n "${TARBALL_PATH}" ] && [ ! -f "${TARBALL_PATH}" ]; then
    echo "ERROR: Tarball not found: ${TARBALL_PATH}" >&2
    exit 1
fi
if [ -n "${SHA256_FILE}" ] && [ ! -f "${SHA256_FILE}" ]; then
    echo "ERROR: SHA-256 file not found: ${SHA256_FILE}" >&2
    exit 1
fi

if [ "${EUID:-$(id -u)}" -eq 0 ]; then
    SUDO=""
elif command -v sudo >/dev/null 2>&1; then
    SUDO="sudo"
else
    echo "ERROR: Run upgrade_oci.sh as root or with sudo." >&2
    exit 1
fi

if ${SUDO} test ! -r "${ENV_FILE}"; then
    echo "ERROR: ${ENV_FILE} not found. Run install_oci.sh first." >&2
    exit 1
fi

ARCH="$(uname -m)"
case "${ARCH}" in
    aarch64|x86_64) ;;
    *)
        echo "ERROR: Unsupported architecture '${ARCH}' (expected aarch64 or x86_64)." >&2
        exit 1
        ;;
esac

TMP_WORK_DIR="$(mktemp -d)"
chmod 0700 "${TMP_WORK_DIR}"
DB_BACKUP_TMP=""
cleanup() {
    if [ -n "${DB_BACKUP_TMP:-}" ] && ${SUDO} test -e "${DB_BACKUP_TMP}"; then
        ${SUDO} rm -f "${DB_BACKUP_TMP}" || true
    fi
    if [ -n "${TMP_WORK_DIR:-}" ] && [ -d "${TMP_WORK_DIR}" ]; then
        rm -rf "${TMP_WORK_DIR}"
    fi
}
trap cleanup EXIT

verify_tarball_checksum() {
    local tarball="$1"
    local sha_file="$2"
    local tb_base
    tb_base="$(basename "${tarball}")"
    local matched_line
    matched_line="$(
        python3 - "${sha_file}" "${tb_base}" "${tarball}" <<'PY'
import pathlib, re, sys

sha_path, tb_base, tarball = sys.argv[1], sys.argv[2], sys.argv[3]
lines = [ln.strip() for ln in pathlib.Path(sha_path).read_text(encoding="utf-8").splitlines() if ln.strip()]
matches = []
for ln in lines:
    m = re.fullmatch(r"([0-9a-fA-F]{64})\s+[* ]?(.+)", ln)
    if not m:
        continue
    digest, fname = m.group(1), m.group(2).strip()
    if pathlib.Path(fname).name == tb_base:
        matches.append(f"{digest}  {tarball}")

if not matches and len(lines) == 1:
    m = re.fullmatch(r"([0-9a-fA-F]{64})", lines[0])
    if m:
        matches.append(f"{m.group(1)}  {tarball}")

if len(matches) != 1:
    raise SystemExit(
        f"ERROR: Expected exactly 1 SHA-256 entry for '{tb_base}' in '{sha_path}', found {len(matches)}"
    )
print(matches[0])
PY
    )"
    printf '%s\n' "${matched_line}" | sha256sum -c -
}

resolve_extracted_root() {
    local extract_dir="$1"
    if [ -f "${extract_dir}/bin/aegis-quant" ] && [ -f "${extract_dir}/sql/schema_v2_mariadb.sql" ]; then
        printf '%s\n' "${extract_dir}"
        return 0
    fi
    local candidate=""
    local matches=0
    local d
    for d in "${extract_dir}"/*; do
        if [ -d "${d}" ] && [ -f "${d}/bin/aegis-quant" ] && [ -f "${d}/sql/schema_v2_mariadb.sql" ]; then
            candidate="${d}"
            matches=$((matches + 1))
        fi
    done
    if [ "${matches}" -eq 1 ]; then
        printf '%s\n' "${candidate}"
        return 0
    fi
    return 1
}

resolve_latest_tag() {
    local repo="$1"
    local eff_url=""
    eff_url="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${repo}/releases/latest" || true)"
    if [[ "${eff_url}" =~ /releases/tag/([^/?#]+)$ ]]; then
        printf '%s\n' "${BASH_REMATCH[1]}"
        return 0
    fi
    local api_json="${TMP_WORK_DIR}/latest_release.json"
    curl -fsSL -H "Accept: application/vnd.github+json" \
        "https://api.github.com/repos/${repo}/releases/latest" -o "${api_json}"
    python3 - "${api_json}" <<'PY'
import json, sys
data = json.load(open(sys.argv[1], encoding="utf-8"))
tag = str(data.get("tag_name") or "").strip()
if not tag:
    raise SystemExit("ERROR: Could not resolve latest release tag_name")
print(tag)
PY
}

# =============================================================================
# [1/5] Resolve and verify release tarball
# =============================================================================
echo "[1/5] Resolving and verifying release artifacts..."

EXTRACT_DIR="${TMP_WORK_DIR}/extract"
mkdir -p "${EXTRACT_DIR}"

if [ -n "${TARBALL_PATH}" ]; then
    if [ -n "${SHA256_FILE}" ]; then
        verify_tarball_checksum "${TARBALL_PATH}" "${SHA256_FILE}"
    else
        echo "WARNING: --tarball provided without --sha256-file; skipping tarball checksum verification."
    fi
    tar -xzf "${TARBALL_PATH}" -C "${EXTRACT_DIR}"
else
    if [ "${VERSION}" = "latest" ]; then
        TAG="$(resolve_latest_tag "${REPO}")"
    else
        TAG="${VERSION}"
    fi
    if ! [[ "${TAG}" =~ ^[A-Za-z0-9._-]+$ ]]; then
        echo "ERROR: Resolved release tag '${TAG}' contains unsafe characters." >&2
        exit 1
    fi
    TARBALL_NAME="aegis-quant-${TAG}-linux-${ARCH}.tar.gz"
    DL_DIR="${TMP_WORK_DIR}/dl"
    mkdir -p "${DL_DIR}"
    TARBALL_DL="${DL_DIR}/${TARBALL_NAME}"
    SHA_DL="${DL_DIR}/SHA256SUMS.txt"

    echo "Downloading ${TARBALL_NAME} and SHA256SUMS.txt from ${REPO} (${TAG})..."
    curl -fsSL "https://github.com/${REPO}/releases/download/${TAG}/${TARBALL_NAME}" -o "${TARBALL_DL}"
    curl -fsSL "https://github.com/${REPO}/releases/download/${TAG}/SHA256SUMS.txt" -o "${SHA_DL}"
    verify_tarball_checksum "${TARBALL_DL}" "${SHA_DL}"
    tar -xzf "${TARBALL_DL}" -C "${EXTRACT_DIR}"
fi

STAGE_DIR="$(resolve_extracted_root "${EXTRACT_DIR}")" || {
    echo "ERROR: Release tarball does not contain expected bin/aegis-quant and sql/schema_v2_mariadb.sql layout." >&2
    exit 1
}

for req in "bin/aegis-quant" "deploy/aegis-quant-oci.service" "sql/schema_v2_mariadb.sql"; do
    if [ ! -f "${STAGE_DIR}/${req}" ]; then
        echo "ERROR: Missing required release file: ${STAGE_DIR}/${req}" >&2
        exit 1
    fi
done

# =============================================================================
# [2/5] Pre-upgrade compressed MariaDB logical backup (0600)
# =============================================================================
echo "[2/5] Creating pre-upgrade MariaDB backup in ${BACKUP_DIR}..."

if ${SUDO} test -L "${BACKUP_DIR}"; then
    echo "ERROR: Refusing symlink backup directory: ${BACKUP_DIR}" >&2
    exit 1
fi
${SUDO} install -d -m 0700 -o root -g root "${BACKUP_DIR}"

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
DB_BACKUP_OUT="${BACKUP_DIR}/aegis_quant_pre_upgrade_${STAMP}.sql.gz"
DB_BACKUP_TMP="$(${SUDO} mktemp "${BACKUP_DIR}/.aegis_quant_pre_upgrade_${STAMP}.XXXXXX.tmp")"
(
    umask 0077
    ${SUDO} chmod 0600 "${DB_BACKUP_TMP}"
    ${SUDO} chown root:root "${DB_BACKUP_TMP}"
    ${SUDO} mariadb-dump --single-transaction --routines --events --triggers --hex-blob aegis_quant \
        | gzip -c \
        | ${SUDO} tee "${DB_BACKUP_TMP}" >/dev/null
    ${SUDO} mv -n "${DB_BACKUP_TMP}" "${DB_BACKUP_OUT}"
)
DB_BACKUP_TMP=""
echo "Pre-upgrade DB backup saved: ${DB_BACKUP_OUT}"

# =============================================================================
# [3/5] Backup current binary and install updated release files + SELinux
# =============================================================================
echo "[3/5] Backing up existing binary and installing new release..."

${SUDO} install -d -m 0755 -o root -g root "${AEGIS_BIN_DIR}" "${AEGIS_DEPLOY_DIR}" "${AEGIS_SQL_DIR}"
if [ -f "${AEGIS_BIN_DIR}/aegis-quant" ]; then
    ${SUDO} cp -a "${AEGIS_BIN_DIR}/aegis-quant" "${AEGIS_BIN_DIR}/aegis-quant.prev"
    ${SUDO} cp -a "${AEGIS_BIN_DIR}/aegis-quant" "${AEGIS_BIN_DIR}/aegis-quant.bak.${STAMP}"
fi

${SUDO} install -m 0755 -o root -g root "${STAGE_DIR}/bin/aegis-quant" "${AEGIS_BIN_DIR}/aegis-quant"
if [ -d "${STAGE_DIR}/deploy" ]; then
    for f in "${STAGE_DIR}/deploy"/*; do
        [ -f "${f}" ] || continue
        base="$(basename "${f}")"
        if [[ "${base}" == *.sh ]]; then
            ${SUDO} install -m 0755 -o root -g root "${f}" "${AEGIS_DEPLOY_DIR}/${base}"
        else
            ${SUDO} install -m 0644 -o root -g root "${f}" "${AEGIS_DEPLOY_DIR}/${base}"
        fi
    done
fi
${SUDO} install -m 0644 -o root -g root "${STAGE_DIR}/sql/schema_v2_mariadb.sql" "${AEGIS_SQL_DIR}/schema_v2_mariadb.sql"

if [ -f "${AEGIS_DEPLOY_DIR}/aegis-quant-oci.service" ]; then
    if ! ${SUDO} cmp -s "${AEGIS_DEPLOY_DIR}/aegis-quant-oci.service" "${SYSTEMD_DIR}/${SERVICE}"; then
        ${SUDO} install -m 0644 -o root -g root "${AEGIS_DEPLOY_DIR}/aegis-quant-oci.service" "${SYSTEMD_DIR}/${SERVICE}"
        if command -v restorecon >/dev/null 2>&1; then
            ${SUDO} restorecon -v "${SYSTEMD_DIR}/${SERVICE}" 2>/dev/null || true
        fi
        ${SUDO} systemctl daemon-reload
    fi
fi

if command -v semanage >/dev/null 2>&1; then
    ${SUDO} semanage fcontext -a -t bin_t "${AEGIS_BIN_DIR}(/.*)?" 2>/dev/null \
        || ${SUDO} semanage fcontext -m -t bin_t "${AEGIS_BIN_DIR}(/.*)?" 2>/dev/null \
        || true
    ${SUDO} semanage fcontext -a -t bin_t "${CTL_BIN}" 2>/dev/null \
        || ${SUDO} semanage fcontext -m -t bin_t "${CTL_BIN}" 2>/dev/null \
        || true
    ${SUDO} semanage fcontext -a -t bin_t "${BACKUP_SCRIPT}" 2>/dev/null \
        || ${SUDO} semanage fcontext -m -t bin_t "${BACKUP_SCRIPT}" 2>/dev/null \
        || true
fi
if command -v restorecon >/dev/null 2>&1; then
    ${SUDO} restorecon -Rv "${AEGIS_BIN_DIR}" "${CTL_BIN}" "${BACKUP_SCRIPT}" 2>/dev/null || true
fi

if [ "${SYNC_CONFIG}" -eq 1 ]; then
    echo "[3b/5] Syncing non-secret strategy defaults (--sync-config)..."
    ${SUDO} "${CTL_BIN}" db --init
    ${SUDO} "${CTL_BIN}" config sync-roadmap --dry-run
    ${SUDO} "${CTL_BIN}" config sync-roadmap --apply
fi

# =============================================================================
# [4/5] Restart systemd service
# =============================================================================
echo "[4/5] Restarting ${SERVICE}..."
${SUDO} systemctl restart "${SERVICE}"

# =============================================================================
# [5/5] Verify health and views_healthy_count == 7
# =============================================================================
echo "[5/5] Verifying ${SERVICE}, /api/v1/health, and views_healthy_count == 7..."

print_rollback_hint() {
    echo "Rollback hint:" >&2
    echo "  sudo cp -a \"${AEGIS_BIN_DIR}/aegis-quant.prev\" \"${AEGIS_BIN_DIR}/aegis-quant\" \\" >&2
    echo "    && sudo restorecon -v \"${AEGIS_BIN_DIR}/aegis-quant\" 2>/dev/null || true \\" >&2
    echo "    && sudo systemctl restart \"${SERVICE}\"" >&2
    echo "DB pre-upgrade backup: ${DB_BACKUP_OUT}" >&2
}

${SUDO} systemctl is-active --quiet "${SERVICE}" || {
    echo "ERROR: ${SERVICE} is not active after restart." >&2
    print_rollback_hint
    ${SUDO} journalctl -u "${SERVICE}" -n 40 --no-pager >&2 || true
    exit 1
}

HEALTHY=0
HEALTH_JSON=""
for _ in $(seq 1 30); do
    if HEALTH_JSON="$(curl -fsS http://127.0.0.1:8000/api/v1/health 2>/dev/null)"; then
        HEALTHY=1
        break
    fi
    sleep 1
done

if [ "${HEALTHY}" -ne 1 ]; then
    echo "ERROR: WebUI health probe http://127.0.0.1:8000/api/v1/health failed to respond within 30s." >&2
    print_rollback_hint
    ${SUDO} journalctl -u "${SERVICE}" -n 40 --no-pager >&2 || true
    exit 1
fi
echo "${HEALTH_JSON}"

STATUS_JSON="$(${SUDO} "${CTL_BIN}" status --json)"
read -r VIEWS_HEALTHY ACTIVE_MODE ACTIVE_RUN_MODE ACTIVE_TIER < <(
    printf '%s' "${STATUS_JSON}" | python3 -c '
import json, sys
data = json.load(sys.stdin)
health = data.get("health", data)
views = health.get("views_healthy_count", -1)
mode = str(health.get("execution_mode") or "unknown").strip() or "unknown"
run_mode = str(health.get("trading_run_mode") or "unknown").strip() or "unknown"
tier = str(health.get("risk_tier") or "unknown").strip() or "unknown"
print(views, mode, run_mode, tier)
'
)

if [ "${VIEWS_HEALTHY}" != "7" ]; then
    echo "ERROR: Expected views_healthy_count == 7, got '${VIEWS_HEALTHY}'." >&2
    print_rollback_hint
    exit 1
fi

echo "Verified /api/v1/health, views_healthy_count == 7 (mode=${ACTIVE_MODE} run_mode=${ACTIVE_RUN_MODE} risk_tier=${ACTIVE_TIER})"
${SUDO} journalctl -u "${SERVICE}" -n 20 --no-pager || true
