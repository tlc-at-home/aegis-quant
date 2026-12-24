#!/usr/bin/env bash
# =============================================================================
# Aegis Quant — Encrypted State Migration Tool (Fedora VM -> OCI Instance)
# Subcommands:
#   export  Create AES-256-CBC (PBKDF2 600k iter) bundle of MariaDB dump + Fernet key + manifest
#   import  Verify checksums, restore MariaDB + Fernet key, enforce Stage 1 --standby triple lock
# =============================================================================
set -euo pipefail

CANONICAL_TABLES=(
    "system_config"
    "exchange_assets"
    "asset_cooldowns"
    "ohlcv_bars"
    "sleeve_signals"
    "positions"
    "order_audit"
    "portfolio_snapshots"
    "telemetry_logs"
    "alert_queue"
    "funding_events"
)

OCI_DATA_DIR="/var/lib/aegis-quant/data"
OCI_KEY_PATH="${OCI_DATA_DIR}/.aegis_master_key"
OCI_ENV_FILE="/etc/aegis-quant/aegis-quant.env"
OCI_CTL_BIN="/usr/local/bin/aegis-ctl"
OCI_BIN="/opt/aegis-quant/bin/aegis-quant"
OCI_DB_ANCHOR="${OCI_DATA_DIR}/aegis_quant.db"
BACKUP_DIR="/var/backups/aegis-mariadb"
SERVICE="aegis-quant.service"

usage() {
    cat <<'EOF'
Usage:
  migrate_oci.sh export [OPTIONS]
  migrate_oci.sh import [OPTIONS]

export options:
  --out <bundle.enc>         Output encrypted bundle path (default: ./aegis-migration-<UTC>.enc)
  --source-root <dir>        Source Aegis root directory (default: /home/fedora/aegis)
  --db-name <name>           Source MariaDB database name (default: aegis_quant)
  --allow-live-snapshot      Allow export while aegis-quant.service is active (Stage 1 rehearsal)
  --passphrase-file <path>   File containing OpenSSL passphrase (omit for interactive prompt)

import options:
  --in <bundle.enc>          Input encrypted bundle path (required)
  --standby                  Enforce Stage 1 lock: PAPER + offline + STANDBY (default)
  --activate                 Preserve imported execution_mode / trading_run_mode for live cutover
  --no-start                 Do not start aegis-quant.service after import
  --db-name <name>           Target MariaDB database name (default: aegis_quant)
  --passphrase-file <path>   File containing OpenSSL passphrase (omit for interactive prompt)
  -h, --help                 Show this help message and exit
EOF
}

require_arg_value() {
    local flag="$1"
    if [ "$#" -lt 2 ] || [ -z "$2" ]; then
        echo "ERROR: ${flag} requires a non-empty argument" >&2
        exit 2
    fi
}

if [ "$#" -eq 0 ]; then
    usage >&2
    exit 2
fi

SUBCMD="$1"
case "${SUBCMD}" in
    -h|--help)
        usage
        exit 0
        ;;
    export|import)
        shift
        ;;
    *)
        echo "ERROR: Unknown subcommand '${SUBCMD}' (expected 'export' or 'import')" >&2
        usage >&2
        exit 2
        ;;
esac

if [ "${EUID:-$(id -u)}" -eq 0 ]; then
    SUDO=""
elif command -v sudo >/dev/null 2>&1; then
    SUDO="sudo"
else
    echo "ERROR: Run migrate_oci.sh as root or with sudo." >&2
    exit 1
fi

TMP_WORK_DIR="$(mktemp -d)"
chmod 0700 "${TMP_WORK_DIR}"
PRE_DUMP_TMP=""
cleanup() {
    if [ -n "${PRE_DUMP_TMP:-}" ] && ${SUDO} test -e "${PRE_DUMP_TMP}"; then
        ${SUDO} rm -f "${PRE_DUMP_TMP}" || true
    fi
    if [ -n "${TMP_WORK_DIR:-}" ] && [ -d "${TMP_WORK_DIR}" ]; then
        rm -rf "${TMP_WORK_DIR}"
    fi
}
trap cleanup EXIT

validate_fernet_key_file() {
    local key_path="$1"
    python3 - "${key_path}" <<'PY'
import base64, hashlib, pathlib, re, sys

raw = pathlib.Path(sys.argv[1]).read_bytes().strip()
if not raw:
    raise SystemExit("ERROR: Fernet master key file is empty")
try:
    text = raw.decode("ascii")
except UnicodeDecodeError as e:
    raise SystemExit(f"ERROR: Fernet master key is not valid ASCII: {e}")

if not re.fullmatch(r"[A-Za-z0-9_-]{43}=", text):
    raise SystemExit(
        f"ERROR: Fernet master key must be a 44-char URL-safe base64 string (got len={len(text)})"
    )
decoded = base64.urlsafe_b64decode(text.encode("ascii"))
if len(decoded) != 32:
    raise SystemExit(f"ERROR: Decoded Fernet master key must be 32 bytes (got {len(decoded)})")

retired_v1 = base64.urlsafe_b64encode(hashlib.sha256(b"AegisQuant-v2-Local-Vault-Key!").digest()).decode("ascii")
retired_v2 = base64.urlsafe_b64encode(hashlib.sha256(b"AegisQuant-v2-Default-Master-Key!").digest()).decode("ascii")
if text in (retired_v1, retired_v2):
    raise SystemExit("ERROR: Refusing retired public fallback Fernet key")
PY
}

validate_passphrase_file() {
    local pfile="$1"
    if [ ! -f "${pfile}" ] || [ ! -r "${pfile}" ]; then
        echo "ERROR: Passphrase file does not exist or is not readable: ${pfile}" >&2
        exit 1
    fi
    if [ ! -s "${pfile}" ]; then
        echo "ERROR: Passphrase file is empty: ${pfile}" >&2
        exit 1
    fi
}

cmd_export() {
    local out_file=""
    local source_root="/home/fedora/aegis"
    local db_name="aegis_quant"
    local allow_live=0
    local pass_file=""

    while [ "$#" -gt 0 ]; do
        case "$1" in
            --out)
                require_arg_value "$1" "${2:-}"
                out_file="$2"
                shift 2
                ;;
            --source-root)
                require_arg_value "$1" "${2:-}"
                source_root="$2"
                shift 2
                ;;
            --db-name)
                require_arg_value "$1" "${2:-}"
                db_name="$2"
                shift 2
                ;;
            --allow-live-snapshot)
                allow_live=1
                shift
                ;;
            --passphrase-file)
                require_arg_value "$1" "${2:-}"
                pass_file="$2"
                shift 2
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            *)
                echo "ERROR: Unknown export option '$1'" >&2
                usage >&2
                exit 2
                ;;
        esac
    done

    if ! [[ "${db_name}" =~ ^[A-Za-z0-9_]+$ ]]; then
        echo "ERROR: Invalid --db-name '${db_name}' (alphanumeric and underscore only)" >&2
        exit 2
    fi
    if [ -n "${pass_file}" ]; then
        validate_passphrase_file "${pass_file}"
    fi

    local stamp
    stamp="$(date -u +%Y%m%dT%H%M%SZ)"
    if [ -z "${out_file}" ]; then
        out_file="./aegis-migration-${stamp}.enc"
    fi
    if [ -L "${out_file}" ]; then
        echo "ERROR: Refusing symlink output path: ${out_file}" >&2
        exit 1
    fi

    if systemctl is-active --quiet "${SERVICE}" 2>/dev/null; then
        if [ "${allow_live}" -ne 1 ]; then
            echo "ERROR: ${SERVICE} is currently active. Stop & disable it for Stage 2 cutover, or pass --allow-live-snapshot for Stage 1 rehearsal." >&2
            exit 1
        fi
        echo "WARNING: Exporting live snapshot while ${SERVICE} is active (--allow-live-snapshot)."
    fi

    local src_key="${source_root}/data/.aegis_master_key"
    if ${SUDO} test ! -f "${src_key}"; then
        echo "ERROR: Master key file not found at ${src_key}" >&2
        exit 1
    fi

    local work_stage="${TMP_WORK_DIR}/export"
    mkdir -p "${work_stage}"
    chmod 0700 "${work_stage}"

    umask 0077
    ${SUDO} cat "${src_key}" > "${work_stage}/master.key"
    chmod 0600 "${work_stage}/master.key"
    validate_fernet_key_file "${work_stage}/master.key"

    echo "Dumping MariaDB database '${db_name}'..."
    ${SUDO} mariadb-dump --single-transaction --routines --events --triggers --hex-blob "${db_name}" \
        > "${work_stage}/dump.sql"
    chmod 0600 "${work_stage}/dump.sql"
    if [ ! -s "${work_stage}/dump.sql" ]; then
        echo "ERROR: mariadb-dump produced an empty dump.sql." >&2
        exit 1
    fi

    local mariadb_ver
    mariadb_ver="$(${SUDO} mariadb -N -B -e "SELECT VERSION()" "${db_name}")"

    local aegis_ver="unknown"
    if ${SUDO} test -x "${source_root}/bin/aegis-quant"; then
        aegis_ver="$(${SUDO} "${source_root}/bin/aegis-quant" --version 2>/dev/null | head -n1 || true)"
    elif ${SUDO} test -x "${OCI_BIN}"; then
        aegis_ver="$(${SUDO} "${OCI_BIN}" --version 2>/dev/null | head -n1 || true)"
    fi
    if [ -z "${aegis_ver}" ] || [ "${aegis_ver}" = "unknown" ]; then
        aegis_ver="$(${SUDO} mariadb -N -B -e "SELECT config_value FROM system_config WHERE config_key='platform_version' LIMIT 1" "${db_name}" 2>/dev/null || echo "unknown")"
    fi

    local count_sql=""
    local tbl
    for tbl in "${CANONICAL_TABLES[@]}"; do
        if [ -n "${count_sql}" ]; then
            count_sql="${count_sql} UNION ALL "
        fi
        count_sql="${count_sql}SELECT '${tbl}' AS tbl_name, COUNT(*) AS row_cnt FROM \`${tbl}\`"
    done
    local live_counts_tsv="${work_stage}/live_counts.tsv"
    ${SUDO} mariadb -N -B -e "${count_sql}" "${db_name}" > "${live_counts_tsv}"

    python3 - "${work_stage}/dump.sql" "${work_stage}/master.key" "${live_counts_tsv}" "${work_stage}/manifest.json" \
        "${db_name}" "${mariadb_ver}" "${aegis_ver}" "${allow_live}" "${CANONICAL_TABLES[@]}" <<'PY'
import datetime, hashlib, json, pathlib, re, sys

dump_path = pathlib.Path(sys.argv[1])
key_path = pathlib.Path(sys.argv[2])
live_counts_path = pathlib.Path(sys.argv[3])
manifest_path = pathlib.Path(sys.argv[4])
db_name = sys.argv[5]
mariadb_ver = sys.argv[6].strip()
aegis_ver = sys.argv[7].strip()
allow_live = sys.argv[8] == "1"
canonical_tables = sys.argv[9:]

live_counts = {}
for line in live_counts_path.read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    name, cnt = line.split("\t", 1)
    live_counts[name.strip()] = int(cnt.strip())

missing_live = [t for t in canonical_tables if t not in live_counts]
if missing_live:
    raise SystemExit(f"ERROR: Missing canonical tables in source DB '{db_name}': {missing_live}")

def count_rows_in_dump(sql_path, tables):
    counts = {t: 0 for t in tables}
    seen_ddl = set()
    table_set = set(tables)
    create_re = re.compile(r"^CREATE TABLE\s+(?:IF NOT EXISTS\s+)?`([^`]+)`")
    insert_re = re.compile(r"^INSERT\s+(?:IGNORE\s+)?INTO\s+`([^`]+)`\s+VALUES\s*(.*)$", re.DOTALL)

    active_table = None
    in_string = False
    escaped = False
    depth = 0

    with sql_path.open("r", encoding="utf-8", errors="replace") as f:
        for line in f:
            if active_table is None:
                m_ddl = create_re.match(line)
                if m_ddl and m_ddl.group(1) in table_set:
                    seen_ddl.add(m_ddl.group(1))
                    continue
                m_ins = insert_re.match(line)
                if m_ins and m_ins.group(1) in table_set:
                    active_table = m_ins.group(1)
                    in_string = False
                    escaped = False
                    depth = 0
                    segment = m_ins.group(2)
                else:
                    continue
            else:
                segment = line

            for ch in segment:
                if in_string:
                    if escaped:
                        escaped = False
                    elif ch == "\\":
                        escaped = True
                    elif ch == "'":
                        in_string = False
                else:
                    if ch == "'":
                        in_string = True
                    elif ch == "(":
                        if depth == 0:
                            counts[active_table] += 1
                        depth += 1
                    elif ch == ")":
                        if depth > 0:
                            depth -= 1
                    elif ch == ";" and depth == 0:
                        active_table = None
                        break
    return counts, seen_ddl

dump_counts, seen_ddl = count_rows_in_dump(dump_path, canonical_tables)
missing_ddl = [t for t in canonical_tables if t not in seen_ddl]
if missing_ddl:
    raise SystemExit(f"ERROR: dump.sql is missing CREATE TABLE definitions for: {missing_ddl}")

if not allow_live:
    mismatches = {
        t: (live_counts[t], dump_counts[t])
        for t in canonical_tables
        if live_counts[t] != dump_counts[t]
    }
    if mismatches:
        raise SystemExit(
            f"ERROR: Table row count mismatch between stopped DB and dump.sql: {mismatches}"
        )
else:
    deltas = {
        t: (dump_counts[t], live_counts[t])
        for t in canonical_tables
        if dump_counts[t] != live_counts[t]
    }
    if deltas:
        print(
            f"NOTE: Live snapshot captured consistent dump.sql counts while live DB advanced slightly: {deltas}",
            file=sys.stderr,
        )

def sha256_file(p):
    h = hashlib.sha256()
    with p.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()

manifest = {
    "schema_version": 1,
    "exported_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "allow_live_snapshot": allow_live,
    "db_name": db_name,
    "mariadb_version": mariadb_ver,
    "aegis_version": aegis_ver,
    "dump_sha256": sha256_file(dump_path),
    "master_key_sha256": sha256_file(key_path),
    "table_counts": dump_counts,
}
manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
PY
    chmod 0600 "${work_stage}/manifest.json"

    tar -czf "${work_stage}/bundle.tar.gz" -C "${work_stage}" dump.sql master.key manifest.json
    chmod 0600 "${work_stage}/bundle.tar.gz"

    echo "Encrypting migration bundle with AES-256-CBC (PBKDF2 600,000 iterations)..."
    local enc_tmp="${work_stage}/bundle.enc"
    if [ -n "${pass_file}" ]; then
        openssl enc -aes-256-cbc -pbkdf2 -iter 600000 -salt \
            -pass "file:${pass_file}" \
            -in "${work_stage}/bundle.tar.gz" -out "${enc_tmp}"
    else
        openssl enc -aes-256-cbc -pbkdf2 -iter 600000 -salt \
            -in "${work_stage}/bundle.tar.gz" -out "${enc_tmp}"
    fi
    chmod 0600 "${enc_tmp}"

    local out_dir
    out_dir="$(dirname "${out_file}")"
    mkdir -p "${out_dir}"
    mv -f "${enc_tmp}" "${out_file}"
    chmod 0600 "${out_file}"

    local out_sha
    out_sha="$(sha256sum "${out_file}" | awk '{print $1}')"
    echo "=== Export Complete ==="
    echo "Bundle      : ${out_file} (mode 0600)"
    echo "Bundle SHA  : ${out_sha}"
    echo "Live Snap   : ${allow_live}"
    echo "MariaDB Ver : ${mariadb_ver}"
    echo "Aegis Ver   : ${aegis_ver}"
    python3 - "${work_stage}/manifest.json" <<'PY'
import json, sys
m = json.load(open(sys.argv[1], encoding="utf-8"))
total = sum(m["table_counts"].values())
print(f"Table Counts: {total} total rows across {len(m['table_counts'])} tables")
for k, v in m["table_counts"].items():
    print(f"  - {k}: {v}")
PY
}

cmd_import() {
    local in_file=""
    local mode="standby"
    local saw_standby=0
    local saw_activate=0
    local no_start=0
    local db_name="aegis_quant"
    local pass_file=""

    while [ "$#" -gt 0 ]; do
        case "$1" in
            --in)
                require_arg_value "$1" "${2:-}"
                in_file="$2"
                shift 2
                ;;
            --standby)
                saw_standby=1
                mode="standby"
                shift
                ;;
            --activate)
                saw_activate=1
                mode="activate"
                shift
                ;;
            --no-start)
                no_start=1
                shift
                ;;
            --db-name)
                require_arg_value "$1" "${2:-}"
                db_name="$2"
                shift 2
                ;;
            --passphrase-file)
                require_arg_value "$1" "${2:-}"
                pass_file="$2"
                shift 2
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            *)
                echo "ERROR: Unknown import option '$1'" >&2
                usage >&2
                exit 2
                ;;
        esac
    done

    if [ -z "${in_file}" ]; then
        echo "ERROR: import requires --in <bundle.enc>" >&2
        usage >&2
        exit 2
    fi
    if [ ! -f "${in_file}" ]; then
        echo "ERROR: Input bundle not found: ${in_file}" >&2
        exit 1
    fi
    if [ "${saw_standby}" -eq 1 ] && [ "${saw_activate}" -eq 1 ]; then
        echo "ERROR: Cannot combine --standby and --activate; choose one import mode." >&2
        exit 2
    fi
    if ! [[ "${db_name}" =~ ^[A-Za-z0-9_]+$ ]]; then
        echo "ERROR: Invalid --db-name '${db_name}' (alphanumeric and underscore only)" >&2
        exit 2
    fi
    if [ -n "${pass_file}" ]; then
        validate_passphrase_file "${pass_file}"
    fi

    if systemctl is-active --quiet "${SERVICE}" 2>/dev/null; then
        echo "Stopping ${SERVICE} prior to state import..."
        ${SUDO} systemctl stop "${SERVICE}"
    fi

    local work_stage="${TMP_WORK_DIR}/import"
    local extract_dir="${work_stage}/extracted"
    mkdir -p "${work_stage}" "${extract_dir}"
    chmod 0700 "${work_stage}" "${extract_dir}"

    umask 0077
    echo "Decrypting migration bundle..."
    if [ -n "${pass_file}" ]; then
        openssl enc -d -aes-256-cbc -pbkdf2 -iter 600000 \
            -pass "file:${pass_file}" \
            -in "${in_file}" -out "${work_stage}/bundle.tar.gz"
    else
        openssl enc -d -aes-256-cbc -pbkdf2 -iter 600000 \
            -in "${in_file}" -out "${work_stage}/bundle.tar.gz"
    fi
    chmod 0600 "${work_stage}/bundle.tar.gz"

    # Reject unsafe tar members before extracting
    python3 - "${work_stage}/bundle.tar.gz" <<'PY'
import sys, tarfile
with tarfile.open(sys.argv[1], "r:gz") as tf:
    names = []
    for member in tf.getmembers():
        if not member.isreg() or member.name.startswith("/") or ".." in member.name.split("/"):
            raise SystemExit(f"ERROR: Unsafe tar entry rejected: {member.name}")
        names.append(member.name)
    required = {"dump.sql", "master.key", "manifest.json"}
    if not required.issubset(set(names)):
        raise SystemExit(f"ERROR: Missing required files in bundle: {sorted(required - set(names))}")
PY

    tar --no-same-owner --no-same-permissions -xzf "${work_stage}/bundle.tar.gz" -C "${extract_dir}"
    chmod 0600 "${extract_dir}/dump.sql" "${extract_dir}/master.key" "${extract_dir}/manifest.json"

    echo "Verifying manifest checksums and Fernet master key..."
    python3 - "${extract_dir}/manifest.json" "${extract_dir}/dump.sql" "${extract_dir}/master.key" "${CANONICAL_TABLES[@]}" <<'PY'
import hashlib, json, pathlib, sys

manifest = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
dump_path = pathlib.Path(sys.argv[2])
key_path = pathlib.Path(sys.argv[3])
canonical_tables = sys.argv[4:]

def sha256_file(p):
    h = hashlib.sha256()
    with p.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()

actual_dump_sha = sha256_file(dump_path)
actual_key_sha = sha256_file(key_path)
if actual_dump_sha != manifest.get("dump_sha256"):
    raise SystemExit("ERROR: dump.sql SHA-256 mismatch against manifest.json")
if actual_key_sha != manifest.get("master_key_sha256"):
    raise SystemExit("ERROR: master.key SHA-256 mismatch against manifest.json")

tc = manifest.get("table_counts") or {}
missing = [t for t in canonical_tables if t not in tc]
if missing:
    raise SystemExit(f"ERROR: manifest.json missing canonical table_counts keys: {missing}")
PY
    validate_fernet_key_file "${extract_dir}/master.key"

    # Backup existing OCI DB and .aegis_master_key
    if ${SUDO} test -L "${BACKUP_DIR}"; then
        echo "ERROR: Refusing symlink backup directory: ${BACKUP_DIR}" >&2
        exit 1
    fi
    local stamp
    stamp="$(date -u +%Y%m%dT%H%M%SZ)"
    local pre_import_dir="${BACKUP_DIR}/pre-import-${stamp}"
    ${SUDO} install -d -m 0700 -o root -g root "${BACKUP_DIR}" "${pre_import_dir}"

    if ${SUDO} mariadb -N -B -e "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='${db_name}'" | grep -qx "${db_name}"; then
        PRE_DUMP_TMP="$(${SUDO} mktemp "${pre_import_dir}/.pre_import_${db_name}.XXXXXX.tmp")"
        ${SUDO} chmod 0600 "${PRE_DUMP_TMP}"
        ${SUDO} chown root:root "${PRE_DUMP_TMP}"
        ${SUDO} mariadb-dump --single-transaction --routines --events --triggers --hex-blob "${db_name}" \
            | gzip -c \
            | ${SUDO} tee "${PRE_DUMP_TMP}" >/dev/null
        ${SUDO} mv -n "${PRE_DUMP_TMP}" "${pre_import_dir}/${db_name}.sql.gz"
        PRE_DUMP_TMP=""
    fi
    if ${SUDO} test -f "${OCI_KEY_PATH}"; then
        ${SUDO} install -m 0600 -o root -g root "${OCI_KEY_PATH}" "${pre_import_dir}/.aegis_master_key.bak"
    fi
    echo "Pre-import OCI backup saved under: ${pre_import_dir}"

    # Install Fernet master key
    ${SUDO} install -d -m 0700 -o aegis -g aegis "${OCI_DATA_DIR}"
    ${SUDO} install -m 0600 -o aegis -g aegis "${extract_dir}/master.key" "${OCI_KEY_PATH}"
    if command -v restorecon >/dev/null 2>&1; then
        ${SUDO} restorecon -v "${OCI_KEY_PATH}" 2>/dev/null || true
    fi

    # Drop/recreate DB, restore least-privilege 'aegis' grants, and import dump.sql
    echo "Recreating database '${db_name}', restoring least-privilege grants, and importing dump.sql..."
    if ${SUDO} test -r "${OCI_ENV_FILE}"; then
        ${SUDO} python3 - "${OCI_ENV_FILE}" "${db_name}" <<'PY' | ${SUDO} mariadb
import re, sys, urllib.parse

env_path, target_db = sys.argv[1], sys.argv[2]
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
if not re.fullmatch(r"[A-Za-z0-9_]+", user):
    raise SystemExit("Unsafe database username in AEGIS_DB_URL")

esc_pass = passwd.replace("\\", "\\\\").replace("'", "\\'")
print(f"DROP DATABASE IF EXISTS `{target_db}`;")
print(f"CREATE DATABASE `{target_db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;")
for host in ("localhost", "127.0.0.1"):
    if passwd:
        print(f"CREATE USER IF NOT EXISTS '{user}'@'{host}' IDENTIFIED BY '{esc_pass}';")
    print(
        f"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, "
        f"CREATE VIEW, SHOW VIEW, LOCK TABLES ON `{target_db}`.* TO '{user}'@'{host}';"
    )
print("FLUSH PRIVILEGES;")
PY
    else
        ${SUDO} mariadb <<SQL
DROP DATABASE IF EXISTS \`${db_name}\`;
CREATE DATABASE \`${db_name}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, CREATE VIEW, SHOW VIEW, LOCK TABLES ON \`${db_name}\`.* TO 'aegis'@'localhost';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES, CREATE VIEW, SHOW VIEW, LOCK TABLES ON \`${db_name}\`.* TO 'aegis'@'127.0.0.1';
FLUSH PRIVILEGES;
SQL
    fi

    ${SUDO} mariadb "${db_name}" < "${extract_dir}/dump.sql"

    # Verify all 11 table row counts right after dump import
    local count_sql=""
    local tbl
    for tbl in "${CANONICAL_TABLES[@]}"; do
        if [ -n "${count_sql}" ]; then
            count_sql="${count_sql} UNION ALL "
        fi
        count_sql="${count_sql}SELECT '${tbl}' AS tbl_name, COUNT(*) AS row_cnt FROM \`${tbl}\`"
    done
    local imported_counts_tsv="${work_stage}/imported_counts.tsv"
    ${SUDO} mariadb -N -B -e "${count_sql}" "${db_name}" > "${imported_counts_tsv}"

    python3 - "${extract_dir}/manifest.json" "${imported_counts_tsv}" "${CANONICAL_TABLES[@]}" <<'PY'
import json, pathlib, sys

manifest = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
imported = {}
for line in pathlib.Path(sys.argv[2]).read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    name, cnt = line.split("\t", 1)
    imported[name.strip()] = int(cnt.strip())

expected = manifest["table_counts"]
canonical_tables = sys.argv[3:]
mismatches = {}
for t in canonical_tables:
    exp_v = int(expected.get(t, -1))
    act_v = imported.get(t, -2)
    if exp_v != act_v:
        mismatches[t] = (exp_v, act_v)

if mismatches:
    raise SystemExit(f"ERROR: Post-import table row count mismatch (expected, actual): {mismatches}")
print(f"Verified all {len(canonical_tables)} canonical table row counts match manifest.json.")
PY

    # Run aegis-ctl db --init (migrates schema/views cleanly with OCI 'aegis' definer)
    echo "Running schema/view initialization..."
    if [ "${db_name}" = "aegis_quant" ] && ${SUDO} test -x "${OCI_CTL_BIN}"; then
        ${SUDO} "${OCI_CTL_BIN}" db --init
    elif ${SUDO} test -r "${OCI_ENV_FILE}" && ${SUDO} test -x "${OCI_BIN}"; then
        ${SUDO} python3 - "${OCI_ENV_FILE}" "${OCI_BIN}" "${OCI_DB_ANCHOR}" "${db_name}" <<'PY'
import os, subprocess, sys, urllib.parse

env_path, bin_path, anchor_path, target_db = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
env = os.environ.copy()
with open(env_path, "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip('"').strip("'")

if "AEGIS_DB_URL" in env:
    p = urllib.parse.urlparse(env["AEGIS_DB_URL"])
    env["AEGIS_DB_URL"] = urllib.parse.urlunparse(p._replace(path=f"/{target_db}"))
env["AEGIS_ROOT"] = "/var/lib/aegis-quant"
subprocess.run([bin_path, "--db", anchor_path, "db", "--init"], env=env, check=True)
PY
    else
        echo "ERROR: ${OCI_CTL_BIN} / ${OCI_BIN} not installed. Run install_oci.sh first." >&2
        exit 1
    fi

    # Re-verify post-db-init row counts (data tables exact; system_config >= manifest if new defaults seeded)
    local post_init_tsv="${work_stage}/post_init_counts.tsv"
    ${SUDO} mariadb -N -B -e "${count_sql}" "${db_name}" > "${post_init_tsv}"
    python3 - "${extract_dir}/manifest.json" "${post_init_tsv}" "${CANONICAL_TABLES[@]}" <<'PY'
import json, pathlib, sys

manifest = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
actual = {}
for line in pathlib.Path(sys.argv[2]).read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    name, cnt = line.split("\t", 1)
    actual[name.strip()] = int(cnt.strip())

expected = manifest["table_counts"]
canonical_tables = sys.argv[3:]
for t in canonical_tables:
    exp_v = int(expected[t])
    act_v = actual.get(t, -1)
    if t == "system_config":
        if act_v < exp_v:
            raise SystemExit(f"ERROR: system_config shrank after db --init: expected>={exp_v}, got {act_v}")
    elif act_v != exp_v:
        raise SystemExit(f"ERROR: Table '{t}' count changed after db --init: expected={exp_v}, got {act_v}")
PY

    if [ "${mode}" = "standby" ]; then
        echo "Applying Stage 1 Split-Brain Triple Lock (execution_mode=PAPER, paper_market_data_source=offline, trading_run_mode=STANDBY)..."
        local now_ms
        now_ms="$(python3 -c 'import time; print(int(time.time() * 1000))')"
        ${SUDO} mariadb "${db_name}" <<SQL
INSERT INTO system_config (config_key, config_value, value_type, description, created_at_ms, updated_at_ms)
VALUES
  ('execution_mode', 'PAPER', 'string', 'Execution routing mode: PAPER, TESTNET, or LIVE', ${now_ms}, ${now_ms}),
  ('paper_market_data_source', 'offline', 'string', 'Market-data feed for PAPER mode: offline, testnet, or mainnet', ${now_ms}, ${now_ms}),
  ('trading_run_mode', 'STANDBY', 'string', 'Operator runtime control mode: ACTIVE, DRAIN, PAUSED, HALTED, or STANDBY', ${now_ms}, ${now_ms}),
  ('trading_run_mode_reason', 'OCI Stage 1 rehearsal lock (PAPER + offline + STANDBY)', 'string', 'Operator reason or audit note for the latest trading_run_mode transition', ${now_ms}, ${now_ms}),
  ('trading_run_mode_updated_at_ms', '${now_ms}', 'int', 'Timestamp (ms) of the latest trading_run_mode transition (read-only)', ${now_ms}, ${now_ms})
ON DUPLICATE KEY UPDATE
  config_value = VALUES(config_value),
  value_type = VALUES(value_type),
  updated_at_ms = VALUES(updated_at_ms);
SQL

        local verify_modes_tsv="${work_stage}/verify_modes.tsv"
        ${SUDO} mariadb -N -B "${db_name}" \
            -e "SELECT config_key, config_value FROM system_config WHERE config_key IN ('execution_mode','paper_market_data_source','trading_run_mode','trading_run_mode_reason');" \
            > "${verify_modes_tsv}"

        python3 - "${verify_modes_tsv}" <<'PY'
import pathlib, sys

vals = {}
for line in pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    k, v = line.split("\t", 1)
    vals[k.strip()] = v.strip()

expected = {
    "execution_mode": "PAPER",
    "paper_market_data_source": "offline",
    "trading_run_mode": "STANDBY",
    "trading_run_mode_reason": "OCI Stage 1 rehearsal lock (PAPER + offline + STANDBY)",
}
for k, exp in expected.items():
    if vals.get(k) != exp:
        raise SystemExit(
            f"ERROR: Split-brain safety assertion failed for '{k}': expected '{exp}', got '{vals.get(k)}'"
        )
print("Verified SQL triple lock:", vals)
PY
    else
        echo "Mode --activate selected: preserving imported execution_mode and trading_run_mode."
    fi

    if [ "${no_start}" -eq 0 ]; then
        echo "Starting ${SERVICE} and verifying health..."
        ${SUDO} systemctl start "${SERVICE}"
        local healthy=0
        local health_json=""
        for _ in $(seq 1 30); do
            if health_json="$(curl -fsS http://127.0.0.1:8000/api/v1/health 2>/dev/null)"; then
                healthy=1
                break
            fi
            sleep 1
        done
        if [ "${healthy}" -ne 1 ]; then
            echo "ERROR: ${SERVICE} failed health probe within 30s." >&2
            ${SUDO} journalctl -u "${SERVICE}" -n 40 --no-pager >&2 || true
            exit 1
        fi
        echo "${health_json}"

        local status_json
        if [ "${db_name}" = "aegis_quant" ] && ${SUDO} test -x "${OCI_CTL_BIN}"; then
            status_json="$(${SUDO} "${OCI_CTL_BIN}" status --json)"
        else
            status_json="$(${SUDO} python3 - "${OCI_ENV_FILE}" "${OCI_BIN}" "${OCI_DB_ANCHOR}" "${db_name}" <<'PY'
import os, subprocess, sys, urllib.parse
env_path, bin_path, anchor_path, target_db = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
env = os.environ.copy()
with open(env_path, "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
if "AEGIS_DB_URL" in env:
    p = urllib.parse.urlparse(env["AEGIS_DB_URL"])
    env["AEGIS_DB_URL"] = urllib.parse.urlunparse(p._replace(path=f"/{target_db}"))
env["AEGIS_ROOT"] = "/var/lib/aegis-quant"
out = subprocess.check_output([bin_path, "--db", anchor_path, "status", "--json"], env=env, text=True)
print(out, end="")
PY
)"
        fi

        local active_summary
        active_summary="$(
            printf '%s' "${status_json}" | python3 -c '
import json, sys
data = json.load(sys.stdin)
health = data.get("health", data)
views = health.get("views_healthy_count", -1)
if views != 7:
    raise SystemExit(f"ERROR: Expected views_healthy_count == 7, got {views}")
exec_mode = health.get("execution_mode")
run_mode = health.get("trading_run_mode")
risk_tier = health.get("risk_tier")
print(f"views_healthy_count={views} execution_mode={exec_mode} trading_run_mode={run_mode} risk_tier={risk_tier}")
'
        )"
        local paper_src
        paper_src="$(${SUDO} mariadb -N -B "${db_name}" -e "SELECT config_value FROM system_config WHERE config_key='paper_market_data_source' LIMIT 1" || echo "unknown")"
        echo "=== Import Complete (${mode}) ==="
        echo "${active_summary} paper_market_data_source=${paper_src}"
    else
        local db_modes
        db_modes="$(${SUDO} mariadb -N -B "${db_name}" -e "SELECT config_key, config_value FROM system_config WHERE config_key IN ('execution_mode','paper_market_data_source','trading_run_mode')" | tr '\n' ' ')"
        echo "=== Import Complete (--no-start, ${mode}) ==="
        echo "Configured DB modes: ${db_modes}"
    fi
}

case "${SUBCMD}" in
    export)
        cmd_export "$@"
        ;;
    import)
        cmd_import "$@"
        ;;
esac
