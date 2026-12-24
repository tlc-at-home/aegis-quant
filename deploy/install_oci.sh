#!/usr/bin/env bash
# =============================================================================
# Aegis Quant — Idempotent OCI Production Installer
# Targets Oracle Linux 10 (el10 aarch64/x86_64), OL 8/9, and Debian/Ubuntu.
# Supports standalone execution (including stdin pipe) and extracted tarballs.
# =============================================================================
set -euo pipefail

AEGIS_USER="aegis"
AEGIS_GROUP="aegis"
AEGIS_OPT_DIR="/opt/aegis-quant"
AEGIS_BIN_DIR="${AEGIS_OPT_DIR}/bin"
AEGIS_DEPLOY_DIR="${AEGIS_OPT_DIR}/deploy"
AEGIS_SQL_DIR="${AEGIS_OPT_DIR}/sql"
AEGIS_ROOT="/var/lib/aegis-quant"
AEGIS_DATA_DIR="${AEGIS_ROOT}/data"
AEGIS_DATA_BACKUPS_DIR="${AEGIS_DATA_DIR}/backups"
AEGIS_LOG_DIR="/var/log/aegis-quant"
AEGIS_ETC_DIR="/etc/aegis-quant"
ENV_FILE="${AEGIS_ETC_DIR}/aegis-quant.env"
KEY_PATH="${AEGIS_DATA_DIR}/.aegis_master_key"
DB_ANCHOR="${AEGIS_DATA_DIR}/aegis_quant.db"
BACKUP_DIR="/var/backups/aegis-mariadb"
SYSTEMD_DIR="/etc/systemd/system"
CTL_BIN="/usr/local/bin/aegis-ctl"
BACKUP_SCRIPT="/usr/local/bin/aegis-mariadb-backup.sh"

MARIADB_RPM_GPG_URL="https://supplychain.mariadb.com/MariaDB-Server-GPG-KEY"
MARIADB_RPM_GPG_PATH="/etc/pki/rpm-gpg/MariaDB-Server-GPG-KEY"
MARIADB_APT_KEYRING="/usr/share/keyrings/mariadb-keyring.gpg"
MARIADB_GPG_FPR="177F4010FE56CA3336300305F1656F24C74CD1D8"

AEGIS_VERSION="${AEGIS_VERSION:-latest}"
VERSION_EXPLICIT=0
TARBALL_PATH=""
SHA256_FILE=""
MARIADB_VERSION="${MARIADB_VERSION:-13.2}"
USE_DISTRO_MARIADB=0
SKIP_START=0
REPO="${REPO:-tlc-at-home/aegis-quant}"

usage() {
    cat <<'EOF'
Usage: install_oci.sh [OPTIONS]

Options:
  --version <vX.Y.Z|latest>   Release tag to install (default: latest)
  --tarball <path>            Install from a local release tarball
  --sha256-file <path>        Verify --tarball against a SHA256SUMS file
  --mariadb-version <ver>     MariaDB major.minor version (default: 13.2)
  --use-distro-mariadb        Install OS-provided MariaDB packages instead of MariaDB repo
  --skip-start                Install and enable systemd unit without starting it
  --repo <owner/repo>         GitHub repository (default: tlc-at-home/aegis-quant)
  -h, --help                  Show this help message and exit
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
        --version)
            require_arg_value "$1" "${2:-}"
            AEGIS_VERSION="$2"
            VERSION_EXPLICIT=1
            shift 2
            ;;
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
        --mariadb-version)
            require_arg_value "$1" "${2:-}"
            MARIADB_VERSION="$2"
            shift 2
            ;;
        --use-distro-mariadb)
            USE_DISTRO_MARIADB=1
            shift
            ;;
        --skip-start)
            SKIP_START=1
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
        *)
            echo "ERROR: Unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if ! [[ "${REPO}" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]]; then
    echo "ERROR: Invalid --repo '${REPO}' (expected owner/repo)" >&2
    exit 2
fi
if ! [[ "${AEGIS_VERSION}" =~ ^[A-Za-z0-9._-]+$ ]]; then
    echo "ERROR: Invalid --version '${AEGIS_VERSION}'" >&2
    exit 2
fi
if ! [[ "${MARIADB_VERSION}" =~ ^[0-9]+\.[0-9]+$ ]]; then
    echo "ERROR: Invalid --mariadb-version '${MARIADB_VERSION}' (expected major.minor)" >&2
    exit 1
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
    echo "ERROR: Run install_oci.sh as root or with sudo available." >&2
    exit 1
fi

SCRIPT_PATH="${BASH_SOURCE[0]:-}"
BUNDLE_ROOT=""
if [ -n "${SCRIPT_PATH}" ] && [ -f "${SCRIPT_PATH}" ]; then
    SCRIPT_DIR="$(cd "$(dirname "${SCRIPT_PATH}")" && pwd)"
    BUNDLE_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
fi

TMP_WORK_DIR="$(mktemp -d)"
chmod 0700 "${TMP_WORK_DIR}"
MARIADB_VALIDATE_DIR=""
cleanup() {
    if [ -n "${MARIADB_VALIDATE_DIR:-}" ] && [ -d "${MARIADB_VALIDATE_DIR}" ]; then
        ${SUDO} rm -rf "${MARIADB_VALIDATE_DIR}" || true
    fi
    if [ -n "${TMP_WORK_DIR:-}" ] && [ -d "${TMP_WORK_DIR}" ]; then
        rm -rf "${TMP_WORK_DIR}"
    fi
}
trap cleanup EXIT

# =============================================================================
# [1/9] Detect OS, architecture, RAM, and CPUs
# =============================================================================
echo "[1/9] Detecting OS, architecture, memory, and CPU topology..."

if [ ! -r /etc/os-release ]; then
    echo "ERROR: /etc/os-release is missing; cannot identify OS." >&2
    exit 1
fi
# shellcheck disable=SC1091
OS_ID="$( (set +u; source /etc/os-release; printf '%s' "${ID:-unknown}") )"
# shellcheck disable=SC1091
OS_ID_LIKE="$( (set +u; source /etc/os-release; printf '%s' "${ID_LIKE:-}") )"
# shellcheck disable=SC1091
OS_VERSION_ID="$( (set +u; source /etc/os-release; printf '%s' "${VERSION_ID:-}") )"
# shellcheck disable=SC1091
OS_CODENAME="$( (set +u; source /etc/os-release; printf '%s' "${VERSION_CODENAME:-}") )"
OS_FAMILY=""
EL_MAJOR=""

case "${OS_ID}" in
    ol|rhel|centos|almalinux|rocky|fedora)
        OS_FAMILY="el"
        ;;
    debian|ubuntu)
        OS_FAMILY="debian"
        ;;
    *)
        if [[ " ${OS_ID_LIKE} " =~ (rhel|fedora|centos) ]]; then
            OS_FAMILY="el"
        elif [[ " ${OS_ID_LIKE} " =~ (debian|ubuntu) ]]; then
            OS_FAMILY="debian"
        else
            echo "ERROR: Unsupported OS '${OS_ID}' (${OS_ID_LIKE}). Supported: Oracle Linux 8/9/10, RHEL-family, Debian/Ubuntu." >&2
            exit 1
        fi
        ;;
esac

if [ "${OS_FAMILY}" = "el" ]; then
    if [ "${OS_ID}" = "fedora" ]; then
        EL_MAJOR="9"
    else
        EL_MAJOR="${OS_VERSION_ID%%.*}"
    fi
    if ! [[ "${EL_MAJOR}" =~ ^[0-9]+$ ]]; then
        echo "ERROR: Could not parse EL major version from VERSION_ID='${OS_VERSION_ID}'" >&2
        exit 1
    fi
else
    if [ -z "${OS_CODENAME}" ] && command -v lsb_release >/dev/null 2>&1; then
        OS_CODENAME="$(lsb_release -cs)"
    fi
    if [ -z "${OS_CODENAME}" ]; then
        echo "ERROR: Could not determine Debian/Ubuntu VERSION_CODENAME." >&2
        exit 1
    fi
fi

ARCH="$(uname -m)"
case "${ARCH}" in
    aarch64|x86_64) ;;
    *)
        echo "ERROR: Unsupported architecture '${ARCH}' (expected aarch64 or x86_64)." >&2
        exit 1
        ;;
esac

MEM_MIB="$(awk '/^MemTotal:/ {printf "%d", int($2 / 1024); exit}' /proc/meminfo)"
CPUS="$(nproc)"
if ! [[ "${MEM_MIB}" =~ ^[0-9]+$ ]] || [ "${MEM_MIB}" -le 0 ]; then
    echo "ERROR: Could not detect system memory from /proc/meminfo." >&2
    exit 1
fi
if ! [[ "${CPUS}" =~ ^[0-9]+$ ]] || [ "${CPUS}" -le 0 ]; then
    CPUS=1
fi

echo "Detected: os=${OS_ID} family=${OS_FAMILY} el_major=${EL_MAJOR:-n/a} arch=${ARCH} ram_mib=${MEM_MIB} cpus=${CPUS} mariadb=${MARIADB_VERSION}"

# =============================================================================
# [2/9] Install base packages and enable chronyd (preserve OCI NTP config)
# =============================================================================
echo "[2/9] Installing system dependencies and verifying chrony time synchronization..."

if [ "${OS_FAMILY}" = "el" ]; then
    BASE_PKGS=(chrony curl firewalld gzip openssl gnupg2 tar python3 policycoreutils-python-utils)
    if ${SUDO} dnf install --help 2>&1 | grep -q -- '--skip-unavailable'; then
        ${SUDO} dnf install -y --skip-unavailable "${BASE_PKGS[@]}"
    else
        ${SUDO} dnf install -y "${BASE_PKGS[@]}"
    fi
    ${SUDO} systemctl enable --now chronyd.service
else
    ${SUDO} apt-get update -qq
    ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        chrony curl firewalld gzip openssl gnupg tar python3 ca-certificates
    ${SUDO} systemctl enable --now chrony.service 2>/dev/null || ${SUDO} systemctl enable --now chronyd.service
fi

# Preserve OCI 169.254.169.254 NTP config; only verify tracking status.
chronyc tracking || true

# =============================================================================
# [3/9] Enable firewalld with only ssh allowed (never expose 8000 or 3306)
# =============================================================================
echo "[3/9] Configuring firewalld (SSH only; WebUI :8000 and MariaDB :3306 remain loopback-only)..."

${SUDO} systemctl enable --now firewalld.service
${SUDO} firewall-cmd --permanent --add-service=ssh
${SUDO} firewall-cmd --permanent --remove-port=8000/tcp >/dev/null 2>&1 || true
${SUDO} firewall-cmd --permanent --remove-port=3306/tcp >/dev/null 2>&1 || true
${SUDO} firewall-cmd --reload

# =============================================================================
# [4/9] Prepare /var/lib/mysql and install MariaDB
# =============================================================================
echo "[4/9] Preparing /var/lib/mysql and installing MariaDB..."

${SUDO} mkdir -p /var/lib/mysql
# Set NOCOW before MariaDB initializes InnoDB tablespaces (safe no-op on XFS/ext4)
${SUDO} chattr +C /var/lib/mysql 2>/dev/null || true

fetch_and_verify_mariadb_gpg_key() {
    local dest_key="$1"
    local gpg_home="${TMP_WORK_DIR}/gnupg"
    mkdir -p "${gpg_home}"
    chmod 0700 "${gpg_home}"

    curl -fsSL "${MARIADB_RPM_GPG_URL}" -o "${dest_key}"
    local actual_fpr
    actual_fpr="$(gpg --homedir "${gpg_home}" --batch --show-keys --with-colons "${dest_key}" | awk -F: '$1 == "fpr" {print $10; exit}')"
    if [ "${actual_fpr}" != "${MARIADB_GPG_FPR}" ]; then
        echo "ERROR: MariaDB GPG key fingerprint mismatch: got '${actual_fpr}', expected '${MARIADB_GPG_FPR}'" >&2
        exit 1
    fi
}

if [ "${USE_DISTRO_MARIADB}" -eq 1 ]; then
    if [ "${OS_FAMILY}" = "el" ]; then
        ${SUDO} dnf install -y mariadb-server mariadb
    else
        ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get install -y mariadb-server mariadb-client
    fi
else
    if [ "${OS_FAMILY}" = "el" ]; then
        GPG_HOME_CHECK="${TMP_WORK_DIR}/gnupg_check"
        mkdir -p "${GPG_HOME_CHECK}"
        chmod 0700 "${GPG_HOME_CHECK}"

        if [ ! -f "${MARIADB_RPM_GPG_PATH}" ]; then
            TMP_GPG_KEY="${TMP_WORK_DIR}/MariaDB-Server-GPG-KEY"
            fetch_and_verify_mariadb_gpg_key "${TMP_GPG_KEY}"
            ${SUDO} install -d -m 0755 -o root -g root /etc/pki/rpm-gpg
            ${SUDO} install -m 0644 -o root -g root "${TMP_GPG_KEY}" "${MARIADB_RPM_GPG_PATH}"
        else
            EXISTING_FPR="$(gpg --homedir "${GPG_HOME_CHECK}" --batch --show-keys --with-colons "${MARIADB_RPM_GPG_PATH}" | awk -F: '$1 == "fpr" {print $10; exit}')"
            if [ "${EXISTING_FPR}" != "${MARIADB_GPG_FPR}" ]; then
                echo "ERROR: Existing ${MARIADB_RPM_GPG_PATH} fingerprint mismatch: '${EXISTING_FPR}'" >&2
                exit 1
            fi
        fi

        ${SUDO} rpm --import "${MARIADB_RPM_GPG_PATH}"
        REPOMD_URL="https://dlm.mariadb.com/repo/mariadb-server/${MARIADB_VERSION}/yum/rhel/${EL_MAJOR}/${ARCH}/repodata/repomd.xml"
        if ! curl -fsSL -o /dev/null "${REPOMD_URL}"; then
            echo "ERROR: MariaDB ${MARIADB_VERSION} repository metadata not reachable at ${REPOMD_URL}." >&2
            echo "Hint: Verify --mariadb-version or re-run with --use-distro-mariadb." >&2
            exit 1
        fi

        ${SUDO} tee /etc/yum.repos.d/mariadb.repo >/dev/null <<EOF
[mariadb-main]
name = MariaDB Server
baseurl = https://dlm.mariadb.com/repo/mariadb-server/${MARIADB_VERSION}/yum/rhel/${EL_MAJOR}/${ARCH}
gpgkey = file://${MARIADB_RPM_GPG_PATH}
gpgcheck = 1
repo_gpgcheck = 1
enabled = 1
module_hotfixes = 1
EOF
        ${SUDO} chmod 0644 /etc/yum.repos.d/mariadb.repo
        ${SUDO} dnf install -y --allowerasing MariaDB-server MariaDB-client
    else
        TMP_GPG_KEY="${TMP_WORK_DIR}/MariaDB-Server-GPG-KEY"
        fetch_and_verify_mariadb_gpg_key "${TMP_GPG_KEY}"
        APT_RELEASE_URL="https://dlm.mariadb.com/repo/mariadb-server/${MARIADB_VERSION}/repo/${OS_ID}/dists/${OS_CODENAME}/Release"
        if ! curl -fsSL -o /dev/null "${APT_RELEASE_URL}"; then
            echo "ERROR: MariaDB ${MARIADB_VERSION} apt repository metadata not reachable at ${APT_RELEASE_URL}." >&2
            echo "Hint: Verify --mariadb-version or re-run with --use-distro-mariadb." >&2
            exit 1
        fi
        ${SUDO} install -d -m 0755 -o root -g root /usr/share/keyrings
        gpg --homedir "${TMP_WORK_DIR}/gnupg" --batch --yes --dearmor -o "${TMP_WORK_DIR}/mariadb-keyring.gpg" "${TMP_GPG_KEY}"
        ${SUDO} install -m 0644 -o root -g root "${TMP_WORK_DIR}/mariadb-keyring.gpg" "${MARIADB_APT_KEYRING}"
        ${SUDO} tee /etc/apt/sources.list.d/mariadb.list >/dev/null <<EOF
deb [signed-by=${MARIADB_APT_KEYRING}] https://dlm.mariadb.com/repo/mariadb-server/${MARIADB_VERSION}/repo/${OS_ID} ${OS_CODENAME} main
EOF
        ${SUDO} chmod 0644 /etc/apt/sources.list.d/mariadb.list
        ${SUDO} apt-get update -qq
        ${SUDO} env DEBIAN_FRONTEND=noninteractive apt-get install -y mariadb-server mariadb-client
    fi
fi

# =============================================================================
# [5/9] Configure hardware-tuned MariaDB, validate config, and start service
# =============================================================================
echo "[5/9] Writing hardware-tuned MariaDB config and enabling mariadb.service..."

if [ "${MEM_MIB}" -ge 10240 ]; then
    BUFFER_POOL="2G"
elif [ "${MEM_MIB}" -ge 5120 ]; then
    BUFFER_POOL="1G"
elif [ "${MEM_MIB}" -ge 2560 ]; then
    BUFFER_POOL="512M"
else
    BUFFER_POOL="256M"
fi

if [ "${CPUS}" -lt 2 ]; then
    IO_THREADS=2
elif [ "${CPUS}" -gt 4 ]; then
    IO_THREADS=4
else
    IO_THREADS="${CPUS}"
fi

if [ "${OS_FAMILY}" = "el" ]; then
    MARIADB_CNF_DIR="/etc/my.cnf.d"
else
    MARIADB_CNF_DIR="/etc/mysql/mariadb.conf.d"
fi
MARIADB_CNF_PATH="${MARIADB_CNF_DIR}/99-aegis-mariadb.cnf"

${SUDO} mkdir -p "${MARIADB_CNF_DIR}"
${SUDO} tee "${MARIADB_CNF_PATH}" >/dev/null <<EOF
[mysqld]
bind-address                    = 127.0.0.1
default_time_zone               = '+00:00'
innodb_buffer_pool_size         = ${BUFFER_POOL}
innodb_log_file_size            = 256M
innodb_flush_log_at_trx_commit  = 1
innodb_lock_wait_timeout        = 10
innodb_io_capacity              = 2000
innodb_io_capacity_max          = 4000
innodb_read_io_threads          = ${IO_THREADS}
innodb_write_io_threads         = ${IO_THREADS}
skip_name_resolve               = ON
max_connections                 = 128
thread_cache_size               = 32
table_open_cache                = 2048
character_set_server            = utf8mb4
collation_server                = utf8mb4_unicode_ci
EOF
${SUDO} chmod 0644 "${MARIADB_CNF_PATH}"

if mariadbd_bin="$(command -v mariadbd 2>/dev/null || true)" && [ -n "${mariadbd_bin}" ]; then
    :
else
    mariadbd_bin=""
    for cand in /usr/sbin/mariadbd /usr/libexec/mariadbd /usr/sbin/mysqld; do
        if ${SUDO} test -x "${cand}"; then
            mariadbd_bin="${cand}"
            break
        fi
    done
fi
if [ -z "${mariadbd_bin}" ]; then
    echo "ERROR: mariadbd binary not found after MariaDB installation." >&2
    exit 1
fi

MARIADB_VALIDATE_DIR="$(${SUDO} mktemp -d /tmp/aegis-mariadb-validate.XXXXXX)"
${SUDO} chmod 0700 "${MARIADB_VALIDATE_DIR}"
MARIADB_VALIDATE_USER_ARGS=()
if id -u mysql >/dev/null 2>&1; then
    MARIADB_VALIDATE_USER_ARGS=(--user=mysql)
    ${SUDO} chown mysql:mysql "${MARIADB_VALIDATE_DIR}"
fi
if ${SUDO} "${mariadbd_bin}" --help --verbose 2>/dev/null | grep -q -- '--validate-config'; then
    ${SUDO} "${mariadbd_bin}" --defaults-file="${MARIADB_CNF_PATH}" "${MARIADB_VALIDATE_USER_ARGS[@]}" --datadir="${MARIADB_VALIDATE_DIR}" --validate-config
else
    ${SUDO} "${mariadbd_bin}" --defaults-file="${MARIADB_CNF_PATH}" "${MARIADB_VALIDATE_USER_ARGS[@]}" --datadir="${MARIADB_VALIDATE_DIR}" --verbose --help >/dev/null
fi
${SUDO} rm -rf "${MARIADB_VALIDATE_DIR}"
MARIADB_VALIDATE_DIR=""

${SUDO} mkdir -p "${SYSTEMD_DIR}/mariadb.service.d"
${SUDO} tee "${SYSTEMD_DIR}/mariadb.service.d/limits.conf" >/dev/null <<'EOF'
[Service]
LimitNOFILE=65536
EOF
${SUDO} chmod 0644 "${SYSTEMD_DIR}/mariadb.service.d/limits.conf"
${SUDO} systemctl daemon-reload
${SUDO} systemctl enable --now mariadb.service
${SUDO} systemctl restart mariadb.service

DB_READY=0
for _ in $(seq 1 15); do
    if ${SUDO} mariadb -e "SELECT 1" >/dev/null 2>&1; then
        DB_READY=1
        break
    fi
    sleep 1
done
if [ "${DB_READY}" -ne 1 ]; then
    echo "ERROR: mariadb.service failed to respond to SELECT 1 after restart." >&2
    exit 1
fi

# =============================================================================
# [6/9] Create system user, FHS directories, 0600 env file, and DB grants
# =============================================================================
echo "[6/9] Provisioning system user '${AEGIS_USER}', FHS directories, env file, and DB grants..."

NOLOGIN_SHELL="$(command -v nologin || echo /sbin/nologin)"
if ! getent group "${AEGIS_GROUP}" >/dev/null 2>&1; then
    ${SUDO} groupadd --system "${AEGIS_GROUP}"
fi
if ! id -u "${AEGIS_USER}" >/dev/null 2>&1; then
    ${SUDO} useradd --system --gid "${AEGIS_GROUP}" \
        --home-dir "${AEGIS_ROOT}" --no-create-home \
        --shell "${NOLOGIN_SHELL}" \
        --comment "Aegis Quant Trading Service" "${AEGIS_USER}"
fi

${SUDO} install -d -m 0755 -o root -g root "${AEGIS_OPT_DIR}" "${AEGIS_BIN_DIR}" "${AEGIS_DEPLOY_DIR}" "${AEGIS_SQL_DIR}"
${SUDO} install -d -m 0750 -o "${AEGIS_USER}" -g "${AEGIS_GROUP}" "${AEGIS_ROOT}" "${AEGIS_LOG_DIR}"
${SUDO} install -d -m 0700 -o "${AEGIS_USER}" -g "${AEGIS_GROUP}" "${AEGIS_DATA_DIR}" "${AEGIS_DATA_BACKUPS_DIR}"
${SUDO} install -d -m 0750 -o root -g root "${AEGIS_ETC_DIR}"
${SUDO} install -d -m 0700 -o root -g root "${BACKUP_DIR}"

EXISTING_DB_URL=""
if ${SUDO} test -f "${ENV_FILE}"; then
    EXISTING_DB_URL="$(${SUDO} awk -F= '/^AEGIS_DB_URL=/{sub(/^[^=]*=/,""); print; exit}' "${ENV_FILE}" || true)"
fi

NEW_DB_PASS=""
if [ -n "${EXISTING_DB_URL}" ]; then
    echo "Preserving existing AEGIS_DB_URL in ${ENV_FILE}"
    if ! ${SUDO} grep -q '^AEGIS_ROOT=' "${ENV_FILE}"; then
        printf 'AEGIS_ROOT=%s\n' "${AEGIS_ROOT}" | ${SUDO} tee -a "${ENV_FILE}" >/dev/null
    fi
    if ! ${SUDO} grep -q '^RUST_LOG=' "${ENV_FILE}"; then
        printf 'RUST_LOG=info\n' | ${SUDO} tee -a "${ENV_FILE}" >/dev/null
    fi
else
    NEW_DB_PASS="$(
        umask 0077
        openssl rand -base64 48 | tr -dc 'A-Za-z0-9' | head -c 36
    )"
    if [ "${#NEW_DB_PASS}" -ne 36 ]; then
        echo "ERROR: Failed to generate 36-character CSPRNG MariaDB password." >&2
        exit 1
    fi
    TARGET_DB_URL="mysql://aegis:${NEW_DB_PASS}@127.0.0.1:3306/aegis_quant"
    (
        umask 0077
        ${SUDO} install -m 0600 -o root -g root /dev/null "${ENV_FILE}"
        ${SUDO} tee "${ENV_FILE}" >/dev/null <<EOF
RUST_LOG=info
AEGIS_ROOT=${AEGIS_ROOT}
AEGIS_DB_URL=${TARGET_DB_URL}
EOF
    )
    unset TARGET_DB_URL
fi
${SUDO} chown root:root "${ENV_FILE}"
${SUDO} chmod 0600 "${ENV_FILE}"

if [ -n "${NEW_DB_PASS}" ]; then
    ${SUDO} mariadb <<SQL
CREATE DATABASE IF NOT EXISTS aegis_quant CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER IF NOT EXISTS 'aegis'@'localhost' IDENTIFIED BY '${NEW_DB_PASS}';
CREATE USER IF NOT EXISTS 'aegis'@'127.0.0.1' IDENTIFIED BY '${NEW_DB_PASS}';
ALTER USER 'aegis'@'localhost' IDENTIFIED BY '${NEW_DB_PASS}';
ALTER USER 'aegis'@'127.0.0.1' IDENTIFIED BY '${NEW_DB_PASS}';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, CREATE VIEW, SHOW VIEW, LOCK TABLES ON aegis_quant.* TO 'aegis'@'localhost';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, CREATE VIEW, SHOW VIEW, LOCK TABLES ON aegis_quant.* TO 'aegis'@'127.0.0.1';
FLUSH PRIVILEGES;
SQL
    unset NEW_DB_PASS
else
    # Ensure DB exists and grants/users remain provisioned even if MariaDB was re-initialized while .env persisted.
    ${SUDO} python3 - "${ENV_FILE}" <<'PY' | ${SUDO} mariadb
import re, sys, urllib.parse

env_path = sys.argv[1]
db_url = ""
with open(env_path, "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if line.startswith("AEGIS_DB_URL="):
            db_url = line.split("=", 1)[1].strip().strip('"').strip("'")
            break

parsed = urllib.parse.urlparse(db_url)
user = parsed.username or "aegis"
passwd = urllib.parse.unquote(parsed.password or "")
db_name = (parsed.path or "/aegis_quant").lstrip("/") or "aegis_quant"
if not re.fullmatch(r"[A-Za-z0-9_]+", user) or not re.fullmatch(r"[A-Za-z0-9_]+", db_name):
    raise SystemExit("Unsafe database user or name in AEGIS_DB_URL")

esc_pass = passwd.replace("\\", "\\\\").replace("'", "\\'")
print(f"CREATE DATABASE IF NOT EXISTS `{db_name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;")
for host in ("localhost", "127.0.0.1"):
    if passwd:
        print(f"CREATE USER IF NOT EXISTS '{user}'@'{host}' IDENTIFIED BY '{esc_pass}';")
    print(
        f"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, "
        f"CREATE VIEW, SHOW VIEW, LOCK TABLES ON `{db_name}`.* TO '{user}'@'{host}';"
    )
print("FLUSH PRIVILEGES;")
PY
fi

# =============================================================================
# [7/9] Download/verify release bundle, install files, aegis-ctl, SELinux bin_t
# =============================================================================
echo "[7/9] Installing Aegis Quant release binary, scripts, aegis-ctl, and SELinux contexts..."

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

STAGE_DIR=""
if [ -n "${TARBALL_PATH}" ]; then
    if [ -n "${SHA256_FILE}" ]; then
        verify_tarball_checksum "${TARBALL_PATH}" "${SHA256_FILE}"
    else
        echo "WARNING: --tarball provided without --sha256-file; skipping tarball checksum verification."
    fi
    EXTRACT_DIR="${TMP_WORK_DIR}/extract"
    mkdir -p "${EXTRACT_DIR}"
    tar -xzf "${TARBALL_PATH}" -C "${EXTRACT_DIR}"
    STAGE_DIR="$(resolve_extracted_root "${EXTRACT_DIR}")" || {
        echo "ERROR: Extracted tarball does not contain expected bin/aegis-quant and sql/schema_v2_mariadb.sql layout." >&2
        exit 1
    }
elif [ "${VERSION_EXPLICIT}" -eq 0 ] \
    && [ -n "${BUNDLE_ROOT}" ] \
    && [ -x "${BUNDLE_ROOT}/bin/aegis-quant" ] \
    && [ -f "${BUNDLE_ROOT}/deploy/aegis-quant-oci.service" ] \
    && [ -f "${BUNDLE_ROOT}/sql/schema_v2_mariadb.sql" ]; then
    echo "Installing from extracted release directory: ${BUNDLE_ROOT}"
    STAGE_DIR="${BUNDLE_ROOT}"
else
    if [ "${AEGIS_VERSION}" = "latest" ]; then
        TAG="$(resolve_latest_tag "${REPO}")"
    else
        TAG="${AEGIS_VERSION}"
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

    EXTRACT_DIR="${TMP_WORK_DIR}/extract"
    mkdir -p "${EXTRACT_DIR}"
    tar -xzf "${TARBALL_DL}" -C "${EXTRACT_DIR}"
    STAGE_DIR="$(resolve_extracted_root "${EXTRACT_DIR}")" || {
        echo "ERROR: Extracted release ${TARBALL_NAME} does not contain expected bin/aegis-quant and sql/schema_v2_mariadb.sql layout." >&2
        exit 1
    }
fi

for req in "bin/aegis-quant" "deploy/aegis-quant-oci.service" "sql/schema_v2_mariadb.sql"; do
    if [ ! -f "${STAGE_DIR}/${req}" ]; then
        echo "ERROR: Missing required release file: ${STAGE_DIR}/${req}" >&2
        exit 1
    fi
done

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

${SUDO} tee "${CTL_BIN}" >/dev/null <<EOF
#!/usr/bin/env bash
set -euo pipefail
if [ ! -r "${ENV_FILE}" ]; then
    echo "ERROR: Cannot read ${ENV_FILE} (run with sudo)" >&2
    exit 1
fi
set -a
# shellcheck disable=SC1090,SC1091
source "${ENV_FILE}"
set +a
export AEGIS_ROOT="${AEGIS_ROOT}"
exec "${AEGIS_BIN_DIR}/aegis-quant" --db "${DB_ANCHOR}" "\$@"
EOF
${SUDO} chown root:root "${CTL_BIN}"
${SUDO} chmod 0750 "${CTL_BIN}"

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
    ${SUDO} restorecon -Rv "${AEGIS_BIN_DIR}" "${CTL_BIN}" 2>/dev/null || true
fi

# =============================================================================
# [8/9] Master key, schema initialization, and daily MariaDB backup timer
# =============================================================================
echo "[8/9] Provisioning Fernet master key, applying MariaDB schema, and installing backup timer..."

if ${SUDO} test ! -s "${KEY_PATH}"; then
    (
        umask 0077
        ${SUDO} install -m 0600 -o "${AEGIS_USER}" -g "${AEGIS_GROUP}" /dev/null "${KEY_PATH}"
        "${AEGIS_BIN_DIR}/aegis-quant" db --generate-key | ${SUDO} tee "${KEY_PATH}" >/dev/null
    )
fi
${SUDO} chown "${AEGIS_USER}:${AEGIS_GROUP}" "${KEY_PATH}"
${SUDO} chmod 0600 "${KEY_PATH}"
if command -v restorecon >/dev/null 2>&1; then
    ${SUDO} restorecon -v "${KEY_PATH}" 2>/dev/null || true
fi

${SUDO} mariadb aegis_quant < "${AEGIS_SQL_DIR}/schema_v2_mariadb.sql"
${SUDO} "${CTL_BIN}" db --init

${SUDO} tee "${BACKUP_SCRIPT}" >/dev/null <<EOF
#!/usr/bin/env bash
set -euo pipefail
umask 0077
[ ! -L "${BACKUP_DIR}" ] || {
    echo "ERROR: Refusing symlink backup directory: ${BACKUP_DIR}" >&2
    exit 1
}
install -d -m 0700 -o root -g root "${BACKUP_DIR}"
STAMP="\$(date -u +%Y%m%dT%H%M%SZ)"
OUT="${BACKUP_DIR}/aegis_quant_\${STAMP}.sql.gz"
TMP="\$(mktemp "${BACKUP_DIR}/.aegis_quant_\${STAMP}.XXXXXX.tmp")"
trap 'rm -f "\${TMP:-}"' EXIT
mariadb-dump --single-transaction --routines --events --triggers --hex-blob aegis_quant | gzip -c >| "\${TMP}"
chmod 0600 "\${TMP}"
mv -n "\${TMP}" "\${OUT}"
find "${BACKUP_DIR}" -maxdepth 1 -type f -name 'aegis_quant_*.sql.gz' -mtime +14 -delete
EOF
${SUDO} chown root:root "${BACKUP_SCRIPT}"
${SUDO} chmod 0750 "${BACKUP_SCRIPT}"

${SUDO} tee "${SYSTEMD_DIR}/aegis-mariadb-backup.service" >/dev/null <<EOF
[Unit]
Description=Daily compressed mariadb-dump backup for Aegis Quant
After=mariadb.service

[Service]
Type=oneshot
ExecStart=${BACKUP_SCRIPT}
ProtectHome=true
PrivateTmp=true
NoNewPrivileges=true
EOF
${SUDO} chmod 0644 "${SYSTEMD_DIR}/aegis-mariadb-backup.service"

${SUDO} tee "${SYSTEMD_DIR}/aegis-mariadb-backup.timer" >/dev/null <<'EOF'
[Unit]
Description=Daily timer for Aegis Quant MariaDB logical backups

[Timer]
OnCalendar=daily
RandomizedDelaySec=300
Persistent=true

[Install]
WantedBy=timers.target
EOF
${SUDO} chmod 0644 "${SYSTEMD_DIR}/aegis-mariadb-backup.timer"

if command -v restorecon >/dev/null 2>&1; then
    ${SUDO} restorecon -v "${BACKUP_SCRIPT}" \
        "${SYSTEMD_DIR}/aegis-mariadb-backup.service" \
        "${SYSTEMD_DIR}/aegis-mariadb-backup.timer" 2>/dev/null || true
fi
${SUDO} systemctl daemon-reload
${SUDO} systemctl enable --now aegis-mariadb-backup.timer

# =============================================================================
# [9/9] Install hardened systemd service, verify health, and probe Hyperliquid
# =============================================================================
echo "[9/9] Installing aegis-quant.service and running verification probes..."

${SUDO} install -m 0644 -o root -g root "${AEGIS_DEPLOY_DIR}/aegis-quant-oci.service" "${SYSTEMD_DIR}/aegis-quant.service"
if command -v restorecon >/dev/null 2>&1; then
    ${SUDO} restorecon -v "${SYSTEMD_DIR}/aegis-quant.service" 2>/dev/null || true
fi
${SUDO} systemctl daemon-reload
${SUDO} systemctl enable aegis-quant.service

if [ "${SKIP_START}" -eq 0 ]; then
    ${SUDO} systemctl restart aegis-quant.service
    echo "Waiting up to 30s for http://127.0.0.1:8000/api/v1/health..."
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
        echo "ERROR: Aegis Quant health endpoint failed to respond within 30s." >&2
        ${SUDO} journalctl -u aegis-quant.service -n 40 --no-pager >&2 || true
        exit 1
    fi
    echo "Health response: ${HEALTH_JSON}"

    STATUS_JSON="$(${SUDO} "${CTL_BIN}" status --json)"
    VIEWS_HEALTHY="$(
        printf '%s' "${STATUS_JSON}" | python3 -c '
import json, sys
data = json.load(sys.stdin)
health = data.get("health", data)
print(health.get("views_healthy_count", -1))
'
    )"
    if [ "${VIEWS_HEALTHY}" != "7" ]; then
        echo "ERROR: Expected views_healthy_count == 7, got '${VIEWS_HEALTHY}'." >&2
        exit 1
    fi
    echo "Verified views_healthy_count == 7"
else
    echo "Skipping service start (--skip-start). Start later with: sudo systemctl start aegis-quant.service"
fi

echo "Running read-only Hyperliquid Mainnet RTT probe..."
curl -fsS -o /dev/null \
    -w "Hyperliquid RTT (/info meta): dns=%{time_namelookup}s connect=%{time_connect}s tls=%{time_appconnect}s total=%{time_total}s http=%{http_code}\n" \
    -H "Content-Type: application/json" \
    -d '{"type":"meta"}' \
    https://api.hyperliquid.xyz/info \
    || echo "WARNING: Hyperliquid /info RTT probe failed (check outbound DNS/HTTPS)."

echo "=== Aegis Quant OCI Installation Complete ==="
