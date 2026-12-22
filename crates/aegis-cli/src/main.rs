//! Unified Aegis Quant v2.0 CLI & Daemon Orchestrator (`aegis-quant`).
//!
//! Wires `aegis-db` (MariaDB 13.0 Rolling + 7 SQL Views), `aegis-execution` (1s Priority Loop + 3s Exchange Scanner),
//! `aegis-web` (Commercial Animated Web Dashboard & Real-Time SSE Server), `aegis-alerts` (Rich HTML Telegram Alerts),
//! `aegis-backtest` (Multi-Sleeve S1/S2/S3 Walk-Forward Simulation), and `aegis-telemetry`.

use aegis_alerts::{
    has_recent_digest_slot, send_portfolio_digest, send_test_alert, AlertDispatchResult,
};
use aegis_backtest::dataset::{assemble_db_dataset, slice_dataset_window, HistoricalDataset};
use aegis_backtest::{
    BacktestEngine, BacktestReport, BetaModeComparisonReport, CapacityCurvePoint,
    CarryComparisonReport, CostStressSuiteReport, SensitivityGridReport, WalkForwardReport,
};
use aegis_core::indicators::timeframe_to_ms;
use aegis_core::{
    default_v2_system_config_seeds, is_immutable_security_config_key, is_sensitive_config_key,
    now_ms, parse_alert_digest_hours, parse_alert_timezone_offset, resolve_project_root,
    sanitize_telemetry_message, validate_core_config_key_value, AegisError, AlertQueueRecord,
    ConfigMap, HyperliquidFeeTier, Result, RiskTier, StrategyProfile, PLATFORM_VERSION,
};
use aegis_db::{
    create_mariadb_backup, generate_fernet_key, master_key_file_for_db, validate_fernet_key,
    verify_latest_backup, write_master_key_file, BackupVerificationReport, DatabaseManager,
    DestructiveResetToken, FernetCipher, RetentionPolicy, RetentionPruneReport,
};
use aegis_execution::{
    fetch_mainnet_raw_history, ExecutionEngine, HyperliquidHttpClient, MainnetHistoryFetchOptions,
};
use aegis_telemetry::{init_tracing, TelemetryBus};
use aegis_web::{build_dashboard_payload, build_health_payload, serve_web_with_shutdown};
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
enum BacktestSource {
    Db,
    Mainnet,
    Synthetic,
}

impl BacktestSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Db => "db",
            Self::Mainnet => "mainnet",
            Self::Synthetic => "synthetic",
        }
    }
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
enum BacktestTimeframe {
    #[value(name = "1h")]
    H1,
    #[value(name = "4h")]
    H4,
}

impl BacktestTimeframe {
    fn as_str(self) -> &'static str {
        match self {
            Self::H1 => "1h",
            Self::H4 => "4h",
        }
    }
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
enum BacktestBetaMode {
    #[value(name = "subspace_projection")]
    SubspaceProjection,
    #[value(name = "btc_hedge_leg")]
    BtcHedgeLeg,
    #[value(name = "beta_tilt")]
    BetaTilt,
}

impl BacktestBetaMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::SubspaceProjection => "subspace_projection",
            Self::BtcHedgeLeg => "btc_hedge_leg",
            Self::BetaTilt => "beta_tilt",
        }
    }
}

#[derive(Subcommand, Debug, Clone)]
enum ConfigCommand {
    /// Compare or sync non-secret strategy keys in `system_config` against v3.2.0 defaults (defaults to --dry-run)
    SyncRoadmap {
        /// Show diff of changed strategy keys without writing to MariaDB (default when neither flag is passed)
        #[arg(long)]
        dry_run: bool,

        /// Apply changed non-secret strategy keys to MariaDB `system_config`
        #[arg(long)]
        apply: bool,
    },

    /// Apply a canonical v3.2.0 strategy preset profile (`v3-meds1-diversified`, `v3-meds1-multi-sleeve`, `v3-meds1-with-xyz`, `v2-legacy`) to `system_config` (defaults to --dry-run)
    ApplyProfile {
        /// Strategy profile name (e.g. `v3-meds1-diversified`, `v3-meds1-multi-sleeve`, `v3-meds1-with-xyz`, `v2-legacy`)
        profile: String,

        /// Show diff of changed profile strategy keys without writing to MariaDB (default when neither flag is passed)
        #[arg(long)]
        dry_run: bool,

        /// Apply changed non-secret profile strategy keys to MariaDB `system_config`
        #[arg(long)]
        apply: bool,
    },
}

#[derive(Parser, Debug)]
#[command(
    name = "aegis-quant",
    version = PLATFORM_VERSION,
    about = concat!(
        "Aegis Quant v",
        env!("CARGO_PKG_VERSION"),
        " Autonomous Web3 DEX Quantitative Trading Platform (Hyperliquid L1 + MariaDB 13.0)"
    )
)]
struct Cli {
    /// Path anchor for .aegis_master_key and optional legacy SQLite migration; MariaDB DSN is configured via AEGIS_DB_URL
    #[arg(long = "db", visible_alias = "db-path", global = true)]
    db: Option<PathBuf>,

    /// Emit machine-readable JSON output
    #[arg(long, global = true)]
    json: bool,

    /// Run a single 3s exchange scan + 1s priority tick + multi-sleeve signal cycle and exit
    #[arg(long, global = true)]
    once: bool,

    /// WebUI bind host (defaults to `127.0.0.1`)
    #[arg(long, global = true, default_value = "127.0.0.1")]
    host: String,

    /// Explicitly allow binding the WebUI server to a non-loopback network interface (`0.0.0.0`)
    #[arg(long, global = true)]
    allow_remote_bind: bool,

    /// WebUI bind port (defaults to `8000`)
    #[arg(long, global = true, default_value_t = 8000)]
    port: u16,

    /// Disable embedded Axum WebUI server when running the daemon
    #[arg(long, global = true)]
    no_web: bool,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand, Debug, Clone)]
#[allow(clippy::large_enum_variant)]
enum Commands {
    /// Start the unified Aegis Quant daemon (1s Priority Loop + 3s Exchange Scanner + WebUI on :8000)
    Run,

    /// Initialize MariaDB 13.0 schema (11 InnoDB tables + 7 SQL Views), migrate preserved credentials, prune retention, or backup
    Db {
        /// Initialize MariaDB 13.0 schema (11 tables + 7 views), seed defaults, and auto-provision `web_api_token` if unset
        #[arg(long)]
        init: bool,

        /// Force drop and recreate MariaDB tables and views during `--init` (requires interactive `DROP <db>` or `--confirm-destructive-reset`)
        #[arg(long)]
        force: bool,

        /// Explicitly authorize non-interactive destructive schema reset (`--init --force`) without a TTY prompt
        #[arg(long)]
        confirm_destructive_reset: bool,

        /// Explicitly migrate preserved credentials from `data/aegis_quant.db` into MariaDB `system_config`
        #[arg(long)]
        migrate: bool,

        /// Create a logical 11-table MariaDB snapshot backup (0600) and verify it
        #[arg(long)]
        backup: bool,

        /// Execute batched retention pruning across historical MariaDB tables
        #[arg(long)]
        prune: bool,

        /// Re-encrypt `system_config` secrets from a legacy SHA-256 passphrase cipher to a strict 32-byte Fernet master key
        #[arg(long)]
        migrate_legacy_key: bool,

        /// Generate a fresh 32-byte URL-safe base64 Fernet master key
        #[arg(long)]
        generate_key: bool,
    },

    /// Run dynamic Hyperliquid Testnet/Mainnet 1:1 exchange reconciliation, seed 150+ perp assets & initial S1/S2/S3 signals
    Cutover {
        /// Close any open legacy/dust positions on Hyperliquid during cutover instead of 1:1 adopting/syncing them
        #[arg(long)]
        close_legacy: bool,
    },

    /// Inspect recent `alert_queue` deliveries (read-only), dispatch a live test alert (`--test`), or dispatch a live portfolio digest (`--digest`)
    #[command(visible_alias = "alerts")]
    Alert {
        /// Send live formatted HTML test card to Telegram/Discord
        #[arg(long)]
        test: bool,

        /// Send live formatted HTML Portfolio Digest card (`PORTFOLIO_DIGEST_MANUAL`) to Telegram/Discord
        #[arg(long)]
        digest: bool,
    },

    /// Inspect, sync, or apply non-secret v3.2.0 strategy presets in MariaDB `system_config`
    Config {
        #[command(subcommand)]
        action: ConfigCommand,
    },

    /// Run Multi-Sleeve (S1 Carry-Mom, S2 Trend-Breakout, S3 Event-Reversion, S4 Carry, S5 TradFi) walk-forward backtest
    Backtest {
        /// Historical simulation window in days (1-1460)
        #[arg(long, default_value_t = 730)]
        days: usize,

        /// Historical data source (`db` loads MariaDB; `mainnet` fetches Hyperliquid Mainnet public API; `synthetic` uses deterministic generator)
        #[arg(long, value_enum, default_value_t = BacktestSource::Synthetic)]
        source: BacktestSource,

        /// Candle timeframe (`1h` or `4h`) used with `--source db` or `--source mainnet`
        #[arg(long, value_enum, default_value_t = BacktestTimeframe::H4)]
        timeframe: BacktestTimeframe,

        /// Maximum top-volume eligible Mainnet assets to fetch with `--source mainnet` (1-150)
        #[arg(long, default_value_t = 30)]
        max_assets: usize,

        /// Warmup bars preceding the evaluation window (1-500)
        #[arg(long, default_value_t = 72)]
        warmup_bars: usize,

        /// Optional risk-tier override for sensitivity analysis (`conservative`, `standard`, `aggressive`, `extreme`, `custom`)
        #[arg(long)]
        risk_tier: Option<String>,

        /// Optional starting equity override in USDC (>= 100.0)
        #[arg(long)]
        equity: Option<f64>,

        /// Optional override for `profit_gate_signal_exits` (`true` or `false`)
        #[arg(long)]
        profit_gate: Option<bool>,

        /// Optional override for `max_open_positions` (1-100)
        #[arg(long)]
        max_open_positions: Option<usize>,

        /// Optional override for `min_entry_interval_sec` in seconds (0-86400)
        #[arg(long)]
        min_entry_interval_sec: Option<i64>,

        /// Optional override for `stagnation_time_stop_hours` (0.0-168.0; 0 disables stagnation stop)
        #[arg(long)]
        stagnation_hours: Option<f64>,

        /// Optional override for `risk_per_trade_equity_pct` (0.0-0.05; 0 disables risk-budget cap)
        #[arg(long)]
        risk_per_trade_pct: Option<f64>,

        /// Optional path to save the assembled `HistoricalDataset` JSON for deterministic replay
        #[arg(long)]
        save_dataset: Option<PathBuf>,

        /// Optional path to load a saved `HistoricalDataset` JSON directly (bypassing network/DB fetch)
        #[arg(long)]
        load_dataset: Option<PathBuf>,

        /// Optional inclusive evaluation window start timestamp in epoch milliseconds (retains prior bars as warmup)
        #[arg(long)]
        eval_start_ms: Option<i64>,

        /// Optional exclusive evaluation window end timestamp in epoch milliseconds
        #[arg(long)]
        eval_end_ms: Option<i64>,

        /// Run `N` rolling out-of-sample walk-forward folds (`1..=50`) instead of a single pass
        #[arg(long)]
        walk_forward_folds: Option<usize>,

        /// Rolling walk-forward in-sample/warmup window in days (default: 14)
        #[arg(long, default_value_t = 14)]
        train_days: usize,

        /// Rolling walk-forward out-of-sample test window in days (default: 7)
        #[arg(long, default_value_t = 7)]
        test_days: usize,

        /// Run the 3x3 sensitivity matrix (`stagnation_hours in [12, 16, 24]` x `risk_per_trade_pct in [1.5%, 2.0%, 2.5%]`)
        #[arg(long)]
        sensitivity_grid: bool,

        /// Lever N1: enable directional chop/neutral regime budget multipliers (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        regime_budget_mult: Option<bool>,

        /// Lever N2: consecutive bars required to confirm a non-emergency signal exit (`1..=5`)
        #[arg(long)]
        exit_confirm_bars: Option<usize>,

        /// Lever N3: close to flat instead of direct single-step side flips (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        suppress_flips: Option<bool>,

        /// Lever N5: cap portfolio net exposure as a fraction of gross exposure (`0.10..=1.0`)
        #[arg(long)]
        net_exposure_cap: Option<f64>,

        /// Lever N4: route low-urgency entries as resting passive maker-only orders (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        maker_first_entries: Option<bool>,

        /// Lever N6: defer adverse-funding non-flip entries near hourly funding settlement (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        funding_timing: Option<bool>,

        /// Parity cap on maximum new entries allowed per signal bar (`0..=100`; 0 disables cap)
        #[arg(long)]
        max_entries_per_bar: Option<usize>,

        /// Immediately close non-chop directional positions inside RotationalChop on counter breadth (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        chop_exit_counter_breadth: Option<bool>,

        /// Breadth threshold triggering counter-breadth exit for directional SHORTs inside RotationalChop (`0.45..=0.95`)
        #[arg(long)]
        chop_short_exit_breadth: Option<f64>,

        /// Consecutive closed bars required before fresh Bull/Bear macro entries (`1..=6`)
        #[arg(long)]
        regime_confirm_bars: Option<usize>,

        /// Max same-direction 72h range-extreme extension allowed for fresh non-S3 entries (`0.0..=0.50`)
        #[arg(long)]
        max_entry_72h_ext: Option<f64>,

        /// Run the 1x / 2x / 3x execution cost-stress suite (fees + depth-based walk-cost slippage)
        #[arg(long)]
        cost_stress_suite: bool,

        /// Run the multi-equity market-impact capacity curve ($10k -> $5M)
        #[arg(long)]
        capacity_curve: bool,

        /// Compare strategy performance with Sleeve 4 delta-neutral carry enabled vs disabled
        #[arg(long)]
        compare_carry: bool,

        /// Override portfolio beta neutralization mode (`subspace_projection`, `btc_hedge_leg`, or `beta_tilt`)
        #[arg(long, value_enum)]
        beta_mode: Option<BacktestBetaMode>,

        /// Run all 3 portfolio beta neutralization modes head-to-head (`subspace_projection` vs `btc_hedge_leg` vs `beta_tilt`)
        #[arg(long)]
        compare_beta_modes: bool,

        /// Number of independent strategy trials evaluated for Deflated Sharpe Ratio adjustment (`1..=10000`)
        #[arg(long, default_value_t = 1)]
        trials: usize,

        /// Optional Hyperliquid perpetual fee tier override (`wood`, `bronze`, `silver`, `gold`, `platinum`, `diamond`)
        #[arg(long)]
        fee_tier: Option<String>,

        /// Optional explicit maker rebate override in basis points (0.0-1.0)
        #[arg(long)]
        maker_rebate_bps: Option<f64>,

        /// Optional 14-day maker volume share percentage for backtest rebate tier resolution (0.0-100.0)
        #[arg(long)]
        maker_volume_share_pct: Option<f64>,

        /// Optional Sleeve 1 momentum lookback horizon profile (`fast`, `medium`, or `blend`)
        #[arg(long)]
        s1_horizon_mode: Option<String>,

        /// Optional pairwise correlation threshold capping same-direction correlated entries (`0.0..=0.99`; 0 disables)
        #[arg(long)]
        corr_cluster_threshold: Option<f64>,

        /// Optional max concurrent same-direction assets allowed per correlated cluster (`1..=20`)
        #[arg(long)]
        corr_cluster_max_same_side: Option<usize>,

        /// Optional minimum trailing pairwise correlation required for Sleeve 4 carry pairs (`0.0..=0.95`; 0 disables)
        #[arg(long)]
        carry_min_pair_corr: Option<f64>,

        /// Optional smooth inverse-correlation-cluster weight scaling toggle (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        enable_corr_cluster_div: Option<bool>,

        /// Optional v3.2.0 strategy preset profile applied before explicit CLI flags (`v3-meds1-diversified`, `v3-meds1-multi-sleeve`, `v3-meds1-with-xyz`, `v2-legacy`)
        #[arg(long)]
        profile: Option<String>,

        /// Optional HIP-3 `xyz` TradFi Sleeve S5 toggle (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        enable_hip3_xyz: Option<bool>,

        /// Optional Sleeve 5 TradFi signal construction mode (`pullback_carry`, `trend_carry`, or `reversion_carry`)
        #[arg(long)]
        tradfi_signal_mode: Option<String>,

        /// Optional Sleeve 5 HIP-3 TradFi gross weight budget (`0.0..=1.50`)
        #[arg(long)]
        s5_tradfi_budget: Option<f64>,

        /// Optional Sleeve 1 Carry-Momentum gross weight budget (`0.0..=1.50`)
        #[arg(long)]
        s1_budget: Option<f64>,

        /// Optional hard portfolio gross leverage ceiling (`0.20..=5.00`; also sets custom target leverage unless `--risk-tier` is given)
        #[arg(long)]
        max_gross_leverage: Option<f64>,

        /// Optional minimum open interest in USDC for Sleeve 5 HIP-3 TradFi eligibility (`0.0..=1_000_000_000.0`)
        #[arg(long)]
        tradfi_min_oi: Option<f64>,

        /// Optional maximum concurrent Sleeve 5 HIP-3 TradFi positions (`1..=20`)
        #[arg(long)]
        tradfi_max_positions: Option<usize>,

        /// Optional minimum open interest in USDC for Mainnet Core crypto eligibility (`1000.0..=100000000.0`)
        #[arg(long)]
        core_min_oi: Option<f64>,

        /// Optional breakeven trigger max percentage cap of entry price (`0.0..=0.25`; 0 disables cap)
        #[arg(long)]
        breakeven_max_pct: Option<f64>,

        /// Optional deterministic chop-regime profit-lock ratchet toggle (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        chop_profit_lock: Option<bool>,

        /// Optional minimum MFE fraction of entry price arming chop-regime profit lock (`0.03..=0.50`)
        #[arg(long)]
        chop_lock_mfe_pct: Option<f64>,

        /// Optional peak MFE pullback fraction triggering chop-regime stop lock (`0.15..=0.80`)
        #[arg(long)]
        chop_lock_pullback: Option<f64>,

        /// Optional signal-first catastrophe stop floor decoupling toggle (`true` or `false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        signal_first_catastrophe_stop: Option<bool>,

        /// Optional hard catastrophe stop fraction of entry price when `--signal-first-catastrophe-stop` is enabled (`0.15..=0.50`)
        #[arg(long)]
        catastrophe_stop_pct: Option<f64>,
    },

    /// Print live MariaDB 13.0 health, 7 SQL Views summary, risk tier, and portfolio snapshot status
    Status,
}

#[derive(Debug, Clone)]
struct DbCommandOptions {
    init: bool,
    force: bool,
    confirm_destructive_reset: bool,
    migrate: bool,
    backup: bool,
    prune: bool,
    migrate_legacy_key: bool,
}

impl DbCommandOptions {
    fn is_read_only_bare(&self) -> bool {
        !self.init && !self.migrate && !self.backup && !self.prune && !self.migrate_legacy_key
    }
}

struct DbCommandOutcome {
    read_only_status: bool,
    credentials_migrated: Option<usize>,
    legacy_secrets_rotated: Option<usize>,
    wrote_new_keyfile: bool,
    web_api_token_provisioned: bool,
    one_time_web_api_token: Option<String>,
    prune_report: Option<RetentionPruneReport>,
    backup_report: Option<BackupVerificationReport>,
    health: aegis_web::HealthPayload,
}

enum AlertCommandOutcome {
    ReadOnlySummary {
        recent: Vec<AlertQueueRecord>,
        status_counts: BTreeMap<String, usize>,
    },
    LiveTest(Box<AlertDispatchResult>),
    LiveDigest(Box<AlertDispatchResult>),
}

/// Validates that the WebUI bind address is loopback unless remote bind is permitted.
pub fn validate_bind_host(
    db: &DatabaseManager,
    host: &str,
    allow_remote_bind_flag: bool,
) -> Result<String> {
    let cfg = db.load_config_or_default();
    let effective_host = if host.trim().is_empty() {
        cfg.get_str("web_bind_host", "127.0.0.1")
    } else {
        host.trim().to_string()
    };
    let is_loopback = effective_host == "127.0.0.1"
        || effective_host == "::1"
        || effective_host.eq_ignore_ascii_case("localhost");
    if is_loopback {
        return Ok(effective_host);
    }

    let env_allow = std::env::var("AEGIS_ALLOW_REMOTE_BIND")
        .ok()
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    let db_allow = cfg.get_bool("web_allow_remote_bind", false);

    if allow_remote_bind_flag || env_allow || db_allow {
        Ok(effective_host)
    } else {
        Err(AegisError::SecurityViolation(format!(
            "Refusing to bind WebUI to non-loopback address '{effective_host}' without --allow-remote-bind"
        )))
    }
}

/// Rejects `db --force` without `--init` immediately before opening a database connection (`R14-H6`).
fn validate_db_command_flags(init: bool, force: bool) -> Result<()> {
    if force && !init {
        return Err(AegisError::Validation(
            "Refusing --force without --init: destructive schema reset requires explicit `--init --force`"
                .to_string(),
        ));
    }
    Ok(())
}

/// Authorizes a destructive schema reset (`R14-H6`), requiring either an ephemeral test DB,
/// `--confirm-destructive-reset`, or interactive TTY confirmation typing exact `DROP <db_name>`.
fn authorize_destructive_reset_with_io<R: BufRead>(
    db_name: &str,
    is_ephemeral: bool,
    confirm_destructive_reset: bool,
    stdin_is_tty: bool,
    json_mode: bool,
    reader: &mut R,
) -> Result<DestructiveResetToken> {
    if is_ephemeral {
        return Ok(DestructiveResetToken::ephemeral_test_only());
    }
    if !confirm_destructive_reset {
        if !(stdin_is_tty && !json_mode) {
            return Err(AegisError::SecurityViolation(
                "Non-interactive destructive reset requires --confirm-destructive-reset"
                    .to_string(),
            ));
        }
        let expected = format!("DROP {db_name}");
        eprint!(
            "WARNING: This will permanently DROP all 7 views and 11 tables in MariaDB database '{db_name}'.\n\
             Type '{expected}' to confirm: "
        );
        let _ = std::io::stderr().flush();
        let mut line = String::new();
        reader.read_line(&mut line).map_err(AegisError::Io)?;
        if line.trim() != expected {
            return Err(AegisError::SecurityViolation(format!(
                "Destructive reset aborted: confirmation input did not match '{expected}'"
            )));
        }
    }
    Ok(DestructiveResetToken::confirm_for_db(db_name))
}

fn generate_random_api_token() -> String {
    loop {
        let candidate = generate_fernet_key();
        if !candidate.starts_with("gAAAAAB") {
            return candidate;
        }
    }
}

fn resolve_anchor_path(anchor: Option<&Path>) -> PathBuf {
    anchor
        .map(Path::to_path_buf)
        .unwrap_or_else(|| resolve_project_root().join("data").join("aegis_quant.db"))
}

fn resolve_legacy_passphrase_key_b64<R: BufRead>(
    anchor_path: &Path,
    stdin_is_tty: bool,
    json_mode: bool,
    reader: &mut R,
) -> Result<String> {
    let mut raw_opt: Option<String> = None;
    for env_name in ["AEGIS_LEGACY_MASTER_KEY", "AEGIS_LEGACY_PASSPHRASE"] {
        if let Ok(val) = std::env::var(env_name) {
            let trimmed = val.trim().to_string();
            if !trimmed.is_empty() {
                raw_opt = Some(trimmed);
                break;
            }
        }
    }

    if raw_opt.is_none() {
        let key_file = master_key_file_for_db(anchor_path);
        if key_file.is_file() {
            if let Ok(bytes) = std::fs::read(&key_file) {
                if validate_fernet_key(&bytes).is_err() {
                    let s = String::from_utf8_lossy(&bytes).trim().to_string();
                    if !s.is_empty() {
                        raw_opt = Some(s);
                    }
                }
            }
        }
    }

    if raw_opt.is_none() && stdin_is_tty && !json_mode {
        eprint!("Enter legacy Fernet passphrase or key to migrate: ");
        let _ = std::io::stderr().flush();
        let mut line = String::new();
        reader.read_line(&mut line).map_err(AegisError::Io)?;
        let trimmed = line.trim().to_string();
        if !trimmed.is_empty() {
            raw_opt = Some(trimmed);
        }
    }

    let raw = raw_opt.ok_or_else(|| {
        AegisError::Validation(
            "Missing legacy key source: set AEGIS_LEGACY_MASTER_KEY, store legacy passphrase in .aegis_master_key, or run interactively in a TTY"
                .to_string(),
        )
    })?;

    if let Ok(strict_b64) = validate_fernet_key(raw.as_bytes()) {
        Ok(strict_b64)
    } else {
        let cipher = FernetCipher::from_legacy_sha256_passphrase(&raw)?;
        Ok(cipher.key_b64().to_string())
    }
}

fn connect_and_migrate_legacy_key(
    anchor: Option<&Path>,
    json_mode: bool,
) -> Result<(DatabaseManager, usize, bool)> {
    let anchor_buf = resolve_anchor_path(anchor);
    let stdin = std::io::stdin();
    let is_tty = stdin.is_terminal();
    let mut locked_stdin = stdin.lock();
    let old_key_b64 =
        resolve_legacy_passphrase_key_b64(&anchor_buf, is_tty, json_mode, &mut locked_stdin)?;

    if let Ok(db_strict) = DatabaseManager::connect(anchor, None) {
        if db_strict.has_external_master_key() && db_strict.fernet().key_b64() != old_key_b64 {
            let new_key_b64 = db_strict.fernet().key_b64().to_string();
            let rotated = db_strict.rotate_fernet_master_key(&old_key_b64, &new_key_b64)?;
            return Ok((db_strict, rotated, false));
        }
    }

    let db_old = DatabaseManager::connect(anchor, Some(&old_key_b64))?;
    let new_key_b64 = generate_fernet_key();
    let rotated = db_old.rotate_fernet_master_key(&old_key_b64, &new_key_b64)?;
    let key_file = master_key_file_for_db(&anchor_buf);
    write_master_key_file(&key_file, &new_key_b64)?;
    Ok((db_old, rotated, true))
}

fn execute_db_command_with_io<R: BufRead>(
    db: &DatabaseManager,
    anchor: Option<&Path>,
    opts: &DbCommandOptions,
    stdin_is_tty: bool,
    json_mode: bool,
    reader: &mut R,
) -> Result<DbCommandOutcome> {
    validate_db_command_flags(opts.init, opts.force)?;

    if opts.is_read_only_bare() {
        let health = build_health_payload(db)?;
        return Ok(DbCommandOutcome {
            read_only_status: true,
            credentials_migrated: None,
            legacy_secrets_rotated: None,
            wrote_new_keyfile: false,
            web_api_token_provisioned: false,
            one_time_web_api_token: None,
            prune_report: None,
            backup_report: None,
            health,
        });
    }

    if opts.init {
        if opts.force {
            let token = authorize_destructive_reset_with_io(
                db.db_name(),
                db.is_ephemeral_test_db(),
                opts.confirm_destructive_reset,
                stdin_is_tty,
                json_mode,
                reader,
            )?;
            db.reset_schema_destructive(token)?;
        } else {
            db.init_schema()?;
        }
    }

    let credentials_migrated = if opts.migrate {
        let sqlite_path = resolve_anchor_path(anchor);
        Some(db.migrate_legacy_sqlite_credentials(&sqlite_path)?)
    } else {
        None
    };

    let mut web_api_token_provisioned = false;
    let mut one_time_web_api_token = None;
    if opts.init {
        let cfg = db.load_config()?;
        let existing = cfg.get("web_api_token").map(|s| s.trim()).unwrap_or("");
        if existing.is_empty() {
            let tok = generate_random_api_token();
            db.set_config_value(
                "web_api_token",
                &tok,
                Some("Auto-provisioned 32-byte Fernet-encrypted Web API bearer token"),
            )?;
            web_api_token_provisioned = true;
            one_time_web_api_token = Some(tok);
        }
    }

    let prune_report = if opts.prune {
        let cfg = db.load_config_or_default();
        let policy = RetentionPolicy::from_config(&cfg);
        Some(db.prune_retention(&policy)?)
    } else {
        None
    };

    let backup_report = if opts.backup {
        let _path = create_mariadb_backup(db)?;
        Some(verify_latest_backup(db)?)
    } else {
        None
    };

    let health = build_health_payload(db)?;
    Ok(DbCommandOutcome {
        read_only_status: false,
        credentials_migrated,
        legacy_secrets_rotated: None,
        wrote_new_keyfile: false,
        web_api_token_provisioned,
        one_time_web_api_token,
        prune_report,
        backup_report,
        health,
    })
}

fn validate_alert_flags(test: bool, digest: bool) -> Result<()> {
    if test && digest {
        return Err(AegisError::Validation(
            "Cannot combine --test and --digest; choose one alert dispatch mode".to_string(),
        ));
    }
    Ok(())
}

fn execute_alert_command(
    db: &DatabaseManager,
    test: bool,
    digest: bool,
) -> Result<AlertCommandOutcome> {
    validate_alert_flags(test, digest)?;
    if test {
        db.init_schema()?;
        return Ok(AlertCommandOutcome::LiveTest(Box::new(send_test_alert(db))));
    }
    if digest {
        db.init_schema()?;
        return Ok(AlertCommandOutcome::LiveDigest(Box::new(
            send_portfolio_digest(db, None),
        )));
    }
    let recent = db.list_recent_alerts(10)?;
    let mut status_counts: BTreeMap<String, usize> = BTreeMap::new();
    for item in &recent {
        *status_counts.entry(item.status.clone()).or_insert(0) += 1;
    }
    Ok(AlertCommandOutcome::ReadOnlySummary {
        recent,
        status_counts,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SyncRoadmapDiffItem {
    key: String,
    value_type: String,
    current_value: Option<String>,
    target_value: String,
    description: String,
    action: &'static str,
}

#[derive(Debug, Clone)]
struct SyncRoadmapReport {
    dry_run: bool,
    applied: bool,
    total_seed_keys: usize,
    protected_keys_skipped: usize,
    unchanged_keys: usize,
    changes: Vec<SyncRoadmapDiffItem>,
    applied_count: usize,
}

/// Strictly protects secrets, credentials, operator routing/vault/cap/mode controls,
/// and live exchange/runtime telemetry keys from `config sync-roadmap` and `config apply-profile` overwrites (`v3.0`).
fn is_sync_roadmap_protected_key(key: &str) -> bool {
    let k = key.trim().to_ascii_lowercase();
    if is_sensitive_config_key(&k) || is_immutable_security_config_key(&k) {
        return true;
    }
    matches!(
        k.as_str(),
        "wallet_address"
            | "private_key"
            | "execution_mode"
            | "paper_market_data_source"
            | "web_api_token"
            | "alert_provider"
            | "discord_avatar_url"
            | "drawdown_high_watermark_usdc"
            | "initial_paper_equity_usdc"
    ) || k.starts_with("telegram_")
        || k.starts_with("discord_")
        || k.starts_with("alert_")
        || k.starts_with("hyperliquid_")
        || k.starts_with("vault_")
        || k.starts_with("risk_capital_cap_")
        || k.starts_with("trading_run_mode")
        || k.starts_with("live_exchange_")
        || k.starts_with("web_")
}

fn values_semantically_equal(value_type: &str, current: &str, target: &str) -> bool {
    let cur = current.trim();
    let tgt = target.trim();
    if cur == tgt {
        return true;
    }
    match value_type.trim().to_ascii_lowercase().as_str() {
        "float" => match (cur.parse::<f64>(), tgt.parse::<f64>()) {
            (Ok(a), Ok(b)) if a.is_finite() && b.is_finite() => (a - b).abs() <= 1e-12,
            _ => false,
        },
        "int" => match (cur.parse::<i64>(), tgt.parse::<i64>()) {
            (Ok(a), Ok(b)) => a == b,
            _ => false,
        },
        "bool" => {
            let parse_b = |s: &str| match s.to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" | "on" => Some(true),
                "false" | "0" | "no" | "off" => Some(false),
                _ => None,
            };
            matches!((parse_b(cur), parse_b(tgt)), (Some(a), Some(b)) if a == b)
        }
        _ => cur.eq_ignore_ascii_case(tgt),
    }
}

fn validate_sync_roadmap_flags(dry_run: bool, apply: bool) -> Result<bool> {
    if dry_run && apply {
        return Err(AegisError::Validation(
            "Cannot combine --dry-run and --apply; choose one mode".to_string(),
        ));
    }
    Ok(apply)
}

fn compute_sync_roadmap_diff(current: &ConfigMap, apply: bool) -> SyncRoadmapReport {
    let seeds = default_v2_system_config_seeds();
    let total_seed_keys = seeds.len();
    let mut protected_keys_skipped = 0usize;
    let mut unchanged_keys = 0usize;
    let mut changes = Vec::new();

    for (key, target_val, value_type, description) in seeds {
        if is_sync_roadmap_protected_key(key) {
            protected_keys_skipped += 1;
            continue;
        }
        match current.get(key) {
            Some(cur_val) if values_semantically_equal(value_type, cur_val, target_val) => {
                unchanged_keys += 1;
            }
            Some(cur_val) => {
                changes.push(SyncRoadmapDiffItem {
                    key: key.to_string(),
                    value_type: value_type.to_string(),
                    current_value: Some(cur_val.trim().to_string()),
                    target_value: target_val.to_string(),
                    description: description.to_string(),
                    action: "UPDATE",
                });
            }
            None => {
                changes.push(SyncRoadmapDiffItem {
                    key: key.to_string(),
                    value_type: value_type.to_string(),
                    current_value: None,
                    target_value: target_val.to_string(),
                    description: description.to_string(),
                    action: "ADD",
                });
            }
        }
    }

    SyncRoadmapReport {
        dry_run: !apply,
        applied: apply,
        total_seed_keys,
        protected_keys_skipped,
        unchanged_keys,
        changes,
        applied_count: 0,
    }
}

fn execute_sync_roadmap_command(
    db: &DatabaseManager,
    dry_run: bool,
    apply: bool,
) -> Result<SyncRoadmapReport> {
    let do_apply = validate_sync_roadmap_flags(dry_run, apply)?;
    let current = db.load_config()?;
    let mut report = compute_sync_roadmap_diff(&current, do_apply);
    if do_apply {
        for item in &report.changes {
            if is_sync_roadmap_protected_key(&item.key) {
                continue;
            }
            db.set_config_value(&item.key, &item.target_value, Some(&item.description))?;
            report.applied_count += 1;
        }
    }
    Ok(report)
}

fn print_sync_roadmap_report(report: &SyncRoadmapReport, json_mode: bool) -> anyhow::Result<()> {
    if json_mode {
        let diff_rows: Vec<serde_json::Value> = report
            .changes
            .iter()
            .map(|c| {
                json!({
                    "action": c.action,
                    "key": c.key,
                    "value_type": c.value_type,
                    "current_value": c.current_value,
                    "target_value": c.target_value,
                    "description": c.description,
                })
            })
            .collect();
        let out = json!({
            "status": "ok",
            "command": "config sync-roadmap",
            "platform_version": PLATFORM_VERSION,
            "dry_run": report.dry_run,
            "applied": report.applied,
            "total_seed_keys": report.total_seed_keys,
            "protected_keys_skipped": report.protected_keys_skipped,
            "unchanged_keys": report.unchanged_keys,
            "changed_count": report.changes.len(),
            "applied_count": report.applied_count,
            "changes": diff_rows,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }

    let mode_label = if report.applied { "APPLIED" } else { "DRY-RUN" };
    println!(
        "AEGIS QUANT v{} // CONFIG SYNC-ROADMAP ({} | changes={} | unchanged={} | protected_skipped={})",
        PLATFORM_VERSION,
        mode_label,
        report.changes.len(),
        report.unchanged_keys,
        report.protected_keys_skipped
    );
    if report.changes.is_empty() {
        println!(
            "All non-secret strategy keys already match v{PLATFORM_VERSION} roadmap defaults."
        );
        return Ok(());
    }
    println!(
        "  {:<6} | {:<40} | {:<22} | {:<22}",
        "Action", "Key", "Current", "Target"
    );
    for item in &report.changes {
        let cur_disp = item.current_value.as_deref().unwrap_or("<missing>");
        println!(
            "  {:<6} | {:<40} | {:<22} | {:<22}",
            item.action, item.key, cur_disp, item.target_value
        );
    }
    if report.applied {
        println!(
            "Applied {} non-secret strategy key updates to MariaDB `system_config`.",
            report.applied_count
        );
    } else {
        println!(
            "Dry-run only (0 keys written). Re-run with `aegis-quant config sync-roadmap --apply` to update."
        );
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct ApplyProfileReport {
    profile: StrategyProfile,
    dry_run: bool,
    applied: bool,
    total_profile_keys: usize,
    protected_keys_skipped: usize,
    unchanged_keys: usize,
    changes: Vec<SyncRoadmapDiffItem>,
    applied_count: usize,
}

fn compute_apply_profile_diff(
    profile: StrategyProfile,
    current: &ConfigMap,
    apply: bool,
) -> ApplyProfileReport {
    let seed_meta: BTreeMap<&'static str, (&'static str, &'static str)> =
        default_v2_system_config_seeds()
            .into_iter()
            .map(|(k, _, value_type, desc)| (k, (value_type, desc)))
            .collect();
    let overrides = profile.config_overrides();
    let total_profile_keys = overrides.len();
    let mut protected_keys_skipped = 0usize;
    let mut unchanged_keys = 0usize;
    let mut changes = Vec::new();

    for (key, target_val) in overrides {
        if is_sync_roadmap_protected_key(key) {
            protected_keys_skipped += 1;
            continue;
        }
        let (value_type, description) = seed_meta.get(key).copied().unwrap_or(("string", ""));
        match current.get(key) {
            Some(cur_val) if values_semantically_equal(value_type, cur_val, target_val) => {
                unchanged_keys += 1;
            }
            Some(cur_val) => {
                changes.push(SyncRoadmapDiffItem {
                    key: key.to_string(),
                    value_type: value_type.to_string(),
                    current_value: Some(cur_val.trim().to_string()),
                    target_value: target_val.to_string(),
                    description: description.to_string(),
                    action: "UPDATE",
                });
            }
            None => {
                changes.push(SyncRoadmapDiffItem {
                    key: key.to_string(),
                    value_type: value_type.to_string(),
                    current_value: None,
                    target_value: target_val.to_string(),
                    description: description.to_string(),
                    action: "ADD",
                });
            }
        }
    }

    ApplyProfileReport {
        profile,
        dry_run: !apply,
        applied: apply,
        total_profile_keys,
        protected_keys_skipped,
        unchanged_keys,
        changes,
        applied_count: 0,
    }
}

fn execute_apply_profile_command(
    db: &DatabaseManager,
    profile_raw: &str,
    dry_run: bool,
    apply: bool,
) -> Result<ApplyProfileReport> {
    let do_apply = validate_sync_roadmap_flags(dry_run, apply)?;
    let profile = StrategyProfile::parse_strict(profile_raw)?;
    let current = db.load_config()?;
    let mut report = compute_apply_profile_diff(profile, &current, do_apply);
    if do_apply {
        for item in &report.changes {
            if is_sync_roadmap_protected_key(&item.key) {
                continue;
            }
            let desc = (!item.description.is_empty()).then_some(item.description.as_str());
            db.set_config_value(&item.key, &item.target_value, desc)?;
            report.applied_count += 1;
        }
    }
    Ok(report)
}

fn print_apply_profile_report(report: &ApplyProfileReport, json_mode: bool) -> anyhow::Result<()> {
    if json_mode {
        let diff_rows: Vec<serde_json::Value> = report
            .changes
            .iter()
            .map(|c| {
                json!({
                    "action": c.action,
                    "key": c.key,
                    "value_type": c.value_type,
                    "current_value": c.current_value,
                    "target_value": c.target_value,
                    "description": c.description,
                })
            })
            .collect();
        let out = json!({
            "status": "ok",
            "command": "config apply-profile",
            "platform_version": PLATFORM_VERSION,
            "profile": report.profile.as_str(),
            "profile_description": report.profile.description(),
            "dry_run": report.dry_run,
            "applied": report.applied,
            "total_profile_keys": report.total_profile_keys,
            "protected_keys_skipped": report.protected_keys_skipped,
            "unchanged_keys": report.unchanged_keys,
            "changed_count": report.changes.len(),
            "applied_count": report.applied_count,
            "changes": diff_rows,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }

    let mode_label = if report.applied { "APPLIED" } else { "DRY-RUN" };
    println!(
        "AEGIS QUANT v{} // CONFIG APPLY-PROFILE '{}' ({} | changes={} | unchanged={} | protected_skipped={})",
        PLATFORM_VERSION,
        report.profile.as_str(),
        mode_label,
        report.changes.len(),
        report.unchanged_keys,
        report.protected_keys_skipped
    );
    println!("Profile : {}", report.profile.description());
    if report.changes.is_empty() {
        println!(
            "All non-secret strategy keys already match profile '{}'.",
            report.profile.as_str()
        );
        return Ok(());
    }
    println!(
        "  {:<6} | {:<40} | {:<22} | {:<22}",
        "Action", "Key", "Current", "Target"
    );
    for item in &report.changes {
        let cur_disp = item.current_value.as_deref().unwrap_or("<missing>");
        println!(
            "  {:<6} | {:<40} | {:<22} | {:<22}",
            item.action, item.key, cur_disp, item.target_value
        );
    }
    if report.applied {
        println!(
            "Applied {} profile '{}' strategy key updates to MariaDB `system_config`.",
            report.applied_count,
            report.profile.as_str()
        );
    } else {
        println!(
            "Dry-run only (0 keys written). Re-run with `aegis-quant config apply-profile {} --apply` to update.",
            report.profile.as_str()
        );
    }
    Ok(())
}

struct BacktestRunOptions {
    days: usize,
    source: BacktestSource,
    timeframe: BacktestTimeframe,
    max_assets: usize,
    warmup_bars: usize,
    risk_tier: Option<String>,
    equity: Option<f64>,
    profit_gate: Option<bool>,
    max_open_positions: Option<usize>,
    min_entry_interval_sec: Option<i64>,
    stagnation_hours: Option<f64>,
    risk_per_trade_pct: Option<f64>,
    save_dataset: Option<PathBuf>,
    load_dataset: Option<PathBuf>,
    eval_start_ms: Option<i64>,
    eval_end_ms: Option<i64>,
    walk_forward_folds: Option<usize>,
    train_days: usize,
    test_days: usize,
    sensitivity_grid: bool,
    regime_budget_mult: Option<bool>,
    exit_confirm_bars: Option<usize>,
    suppress_flips: Option<bool>,
    net_exposure_cap: Option<f64>,
    maker_first_entries: Option<bool>,
    funding_timing: Option<bool>,
    max_entries_per_bar: Option<usize>,
    chop_exit_counter_breadth: Option<bool>,
    chop_short_exit_breadth: Option<f64>,
    regime_confirm_bars: Option<usize>,
    max_entry_72h_ext: Option<f64>,
    cost_stress_suite: bool,
    capacity_curve: bool,
    compare_carry: bool,
    beta_mode: Option<BacktestBetaMode>,
    compare_beta_modes: bool,
    trials: usize,
    fee_tier: Option<String>,
    maker_rebate_bps: Option<f64>,
    maker_volume_share_pct: Option<f64>,
    s1_horizon_mode: Option<String>,
    corr_cluster_threshold: Option<f64>,
    corr_cluster_max_same_side: Option<usize>,
    carry_min_pair_corr: Option<f64>,
    enable_corr_cluster_div: Option<bool>,
    profile: Option<String>,
    enable_hip3_xyz: Option<bool>,
    tradfi_signal_mode: Option<String>,
    s5_tradfi_budget: Option<f64>,
    s1_budget: Option<f64>,
    max_gross_leverage: Option<f64>,
    tradfi_min_oi: Option<f64>,
    tradfi_max_positions: Option<usize>,
    core_min_oi: Option<f64>,
    breakeven_max_pct: Option<f64>,
    chop_profit_lock: Option<bool>,
    chop_lock_mfe_pct: Option<f64>,
    chop_lock_pullback: Option<f64>,
    signal_first_catastrophe_stop: Option<bool>,
    catastrophe_stop_pct: Option<f64>,
}

enum BacktestCommandOutcome {
    Single(Box<BacktestReport>),
    WalkForward(WalkForwardReport),
    SensitivityGrid(SensitivityGridReport),
    CostStressSuite(Box<CostStressSuiteReport>),
    CapacityCurve(Vec<CapacityCurvePoint>),
    CarryComparison(Box<CarryComparisonReport>),
    BetaModeComparison(Box<BetaModeComparisonReport>),
}

fn validate_backtest_run_options(opts: &BacktestRunOptions) -> Result<()> {
    if !(1..=1460).contains(&opts.days) {
        return Err(AegisError::Validation(format!(
            "Invalid --days '{}': must be within 1..=1460",
            opts.days
        )));
    }
    if !(1..=10_000).contains(&opts.trials) {
        return Err(AegisError::Validation(format!(
            "Invalid --trials '{}': must be within 1..=10000",
            opts.trials
        )));
    }
    let active_modes = (opts.sensitivity_grid as usize)
        + (opts.walk_forward_folds.is_some() as usize)
        + (opts.cost_stress_suite as usize)
        + (opts.capacity_curve as usize)
        + (opts.compare_carry as usize)
        + (opts.compare_beta_modes as usize);
    if active_modes > 1 {
        return Err(AegisError::Validation(
            "Cannot combine multiple multi-run backtest modes (--sensitivity-grid, --walk-forward-folds, --cost-stress-suite, --capacity-curve, --compare-carry, --compare-beta-modes) in one run"
                .to_string(),
        ));
    }
    if let (Some(start), Some(end)) = (opts.eval_start_ms, opts.eval_end_ms) {
        if start >= end {
            return Err(AegisError::Validation(format!(
                "Invalid evaluation window: --eval-start-ms ({start}) must be strictly less than --eval-end-ms ({end})"
            )));
        }
    }
    if let Some(folds) = opts.walk_forward_folds {
        if !(1..=50).contains(&folds) {
            return Err(AegisError::Validation(format!(
                "Invalid --walk-forward-folds '{folds}': must be within 1..=50"
            )));
        }
        if opts.train_days == 0 || opts.test_days == 0 {
            return Err(AegisError::Validation(
                "Invalid walk-forward window: --train-days and --test-days must be >= 1"
                    .to_string(),
            ));
        }
    }
    Ok(())
}

fn apply_backtest_config_overrides(cfg: &mut ConfigMap, opts: &BacktestRunOptions) -> Result<()> {
    validate_backtest_run_options(opts)?;

    if !(1..=500).contains(&opts.warmup_bars) {
        return Err(AegisError::Validation(format!(
            "Invalid --warmup-bars '{}': must be within 1..=500",
            opts.warmup_bars
        )));
    }
    cfg.insert("backtest_warmup_bars", opts.warmup_bars.to_string());
    cfg.insert("signal_timeframe", opts.timeframe.as_str());

    if let Some(ref profile_raw) = opts.profile {
        StrategyProfile::parse_strict(profile_raw)?.apply_to(cfg);
    }

    if let Some(ref tier_raw) = opts.risk_tier {
        let normalized = tier_raw.trim().to_ascii_lowercase();
        if !matches!(
            normalized.as_str(),
            "conservative" | "standard" | "aggressive" | "extreme" | "custom"
        ) {
            return Err(AegisError::Validation(format!(
                "Invalid --risk-tier '{tier_raw}' (expected conservative, standard, aggressive, extreme, or custom)"
            )));
        }
        let tier = RiskTier::parse(&normalized);
        let custom_mult =
            (tier == RiskTier::Custom).then(|| cfg.get_f64("target_leverage_multiplier", 1.85));
        let mult = tier.leverage_multiplier(custom_mult);
        cfg.insert("risk_tier", normalized);
        cfg.insert("target_leverage_multiplier", format!("{mult:.2}"));
        if opts.risk_per_trade_pct.is_none() {
            cfg.insert(
                "risk_per_trade_equity_pct",
                format!("{:.4}", tier.default_risk_per_trade_equity_pct(Some(mult))),
            );
        }
        cfg.insert(
            "max_single_asset_weight",
            format!("{:.4}", tier.default_max_single_asset_weight(Some(mult))),
        );
    }
    if let Some(eq) = opts.equity {
        if !eq.is_finite() || eq < 100.0 {
            return Err(AegisError::Validation(format!(
                "Invalid --equity '{eq}': must be finite and >= 100.0 USDC"
            )));
        }
        cfg.insert("initial_paper_equity_usdc", format!("{eq}"));
    }
    if let Some(pg) = opts.profit_gate {
        cfg.insert(
            "profit_gate_signal_exits",
            if pg { "true" } else { "false" },
        );
    }
    if let Some(v) = opts.max_open_positions {
        if !(1..=100).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --max-open-positions '{v}': must be within 1..=100"
            )));
        }
        cfg.insert("max_open_positions", v.to_string());
    }
    if let Some(v) = opts.min_entry_interval_sec {
        if !(0..=86_400).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --min-entry-interval-sec '{v}': must be within 0..=86400"
            )));
        }
        cfg.insert("min_entry_interval_sec", v.to_string());
    }
    if let Some(v) = opts.stagnation_hours {
        if !v.is_finite() || !(0.0..=168.0).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --stagnation-hours '{v}': must be finite and within 0.0..=168.0"
            )));
        }
        cfg.insert("stagnation_time_stop_hours", format!("{v}"));
    }
    if let Some(v) = opts.risk_per_trade_pct {
        if !v.is_finite() || !(0.0..=0.05).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --risk-per-trade-pct '{v}': must be finite and within 0.0..=0.05"
            )));
        }
        cfg.insert("risk_per_trade_equity_pct", format!("{v}"));
    }
    if let Some(v) = opts.regime_budget_mult {
        cfg.insert(
            "enable_regime_budget_multipliers",
            if v { "true" } else { "false" },
        );
    }
    if let Some(v) = opts.exit_confirm_bars {
        if !(1..=5).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --exit-confirm-bars '{v}': must be within 1..=5"
            )));
        }
        cfg.insert("signal_exit_confirm_bars", v.to_string());
    }
    if let Some(v) = opts.suppress_flips {
        cfg.insert("suppress_direct_flips", if v { "true" } else { "false" });
    }
    if let Some(v) = opts.net_exposure_cap {
        if !v.is_finite() || !(0.10..=1.0).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --net-exposure-cap '{v}': must be finite and within 0.10..=1.0"
            )));
        }
        cfg.insert("max_net_exposure_ratio_of_gross", format!("{v}"));
    }
    if let Some(v) = opts.maker_first_entries {
        cfg.insert(
            "maker_first_low_urgency_entries",
            if v { "true" } else { "false" },
        );
    }
    if let Some(v) = opts.funding_timing {
        cfg.insert(
            "funding_entry_timing_enabled",
            if v { "true" } else { "false" },
        );
    }
    if let Some(v) = opts.max_entries_per_bar {
        if v > 100 {
            return Err(AegisError::Validation(format!(
                "Invalid --max-entries-per-bar '{v}': must be within 0..=100"
            )));
        }
        cfg.insert("max_entries_per_bar", v.to_string());
    }
    if let Some(v) = opts.chop_exit_counter_breadth {
        cfg.insert(
            "chop_exit_counter_breadth_directional",
            if v { "true" } else { "false" },
        );
    }
    if let Some(v) = opts.chop_short_exit_breadth {
        if !v.is_finite() || !(0.45..=0.95).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --chop-short-exit-breadth '{v}': must be finite and within 0.45..=0.95"
            )));
        }
        cfg.insert("chop_directional_short_exit_breadth", format!("{v}"));
    }
    if let Some(v) = opts.regime_confirm_bars {
        if !(1..=6).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --regime-confirm-bars '{v}': must be within 1..=6"
            )));
        }
        cfg.insert("regime_entry_confirm_bars", v.to_string());
    }
    if let Some(v) = opts.max_entry_72h_ext {
        if !v.is_finite() || !(0.0..=0.50).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --max-entry-72h-ext '{v}': must be finite and within 0.0..=0.50"
            )));
        }
        cfg.insert("max_entry_72h_extension_pct", format!("{v}"));
    }
    cfg.insert("backtest_num_trials", opts.trials.to_string());
    if let Some(mode) = opts.beta_mode {
        cfg.insert("enable_beta_neutralization", "true");
        cfg.insert("beta_neutralization_mode", mode.as_str());
    }
    if let Some(ref tier_raw) = opts.fee_tier {
        let tier = HyperliquidFeeTier::parse(tier_raw).ok_or_else(|| {
            AegisError::Validation(format!(
                "Invalid --fee-tier '{tier_raw}' (expected wood, bronze, silver, gold, platinum, or diamond)"
            ))
        })?;
        let (maker_bps, taker_bps) = tier.perpetual_fee_rates_bps();
        cfg.insert("fee_tier", tier.as_str());
        cfg.insert("maker_fee_bps", format!("{maker_bps:.1}"));
        cfg.insert("taker_fee_bps", format!("{taker_bps:.1}"));
    }
    if let Some(v) = opts.maker_rebate_bps {
        if !v.is_finite() || !(0.0..=1.0).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --maker-rebate-bps '{v}': must be finite and within 0.0..=1.0"
            )));
        }
        cfg.insert("maker_rebate_bps", format!("{v}"));
    }
    if let Some(v) = opts.maker_volume_share_pct {
        if !v.is_finite() || !(0.0..=100.0).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --maker-volume-share-pct '{v}': must be finite and within 0.0..=100.0"
            )));
        }
        cfg.insert("backtest_maker_volume_share_pct", format!("{v}"));
    }
    if let Some(ref mode_raw) = opts.s1_horizon_mode {
        let normalized = mode_raw.trim().to_ascii_lowercase();
        if !matches!(normalized.as_str(), "fast" | "medium" | "blend") {
            return Err(AegisError::Validation(format!(
                "Invalid --s1-horizon-mode '{mode_raw}': expected fast, medium, or blend"
            )));
        }
        cfg.insert("s1_momentum_horizon_mode", normalized);
    }
    if let Some(v) = opts.corr_cluster_threshold {
        if !v.is_finite() || !(0.0..=0.99).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --corr-cluster-threshold '{v}': must be finite and within 0.0..=0.99"
            )));
        }
        cfg.insert("corr_cluster_max_corr_threshold", format!("{v}"));
    }
    if let Some(v) = opts.corr_cluster_max_same_side {
        if !(1..=20).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --corr-cluster-max-same-side '{v}': must be within 1..=20"
            )));
        }
        cfg.insert("corr_cluster_max_same_side", v.to_string());
    }
    if let Some(v) = opts.carry_min_pair_corr {
        if !v.is_finite() || !(0.0..=0.95).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --carry-min-pair-corr '{v}': must be finite and within 0.0..=0.95"
            )));
        }
        cfg.insert("carry_min_pair_correlation", format!("{v}"));
    }
    if let Some(v) = opts.enable_corr_cluster_div {
        cfg.insert(
            "enable_correlation_cluster_diversification",
            if v { "true" } else { "false" },
        );
    }
    if let Some(v) = opts.enable_hip3_xyz {
        cfg.insert("enable_hip3_xyz_tradfi", if v { "true" } else { "false" });
    }
    if let Some(ref mode_raw) = opts.tradfi_signal_mode {
        let normalized = mode_raw.trim().to_ascii_lowercase();
        validate_core_config_key_value("tradfi_signal_mode", &normalized)?;
        cfg.insert("tradfi_signal_mode", normalized);
    }
    if let Some(v) = opts.s5_tradfi_budget {
        if !v.is_finite() || !(0.0..=1.50).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --s5-tradfi-budget '{v}': must be finite and within 0.0..=1.50"
            )));
        }
        cfg.insert("s5_tradfi_budget", format!("{v}"));
    }
    if let Some(v) = opts.s1_budget {
        if !v.is_finite() || !(0.0..=1.50).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --s1-budget '{v}': must be finite and within 0.0..=1.50"
            )));
        }
        cfg.insert("s1_carry_mom_budget", format!("{v}"));
    }
    if let Some(v) = opts.max_gross_leverage {
        if !v.is_finite() || !(0.20..=5.00).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --max-gross-leverage '{v}': must be finite and within 0.20..=5.00"
            )));
        }
        cfg.insert("max_gross_leverage_x", format!("{v}"));
        let allow_custom_tier = opts
            .risk_tier
            .as_deref()
            .is_none_or(|t| RiskTier::parse(t) == RiskTier::Custom);
        if allow_custom_tier {
            cfg.insert("risk_tier", "custom");
            cfg.insert(
                "target_leverage_multiplier",
                format!("{}", v.clamp(0.10, 3.00)),
            );
        }
    }
    if let Some(v) = opts.tradfi_min_oi {
        if !v.is_finite() || !(0.0..=1_000_000_000.0).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --tradfi-min-oi '{v}': must be finite and within 0.0..=1000000000.0"
            )));
        }
        cfg.insert("tradfi_min_open_interest_usdc", format!("{v}"));
    }
    if let Some(v) = opts.tradfi_max_positions {
        if !(1..=20).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --tradfi-max-positions '{v}': must be within 1..=20"
            )));
        }
        cfg.insert("tradfi_max_positions", v.to_string());
    }
    if let Some(v) = opts.core_min_oi {
        if !v.is_finite() || !(1_000.0..=100_000_000.0).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --core-min-oi '{v}': must be finite and within 1000.0..=100000000.0"
            )));
        }
        cfg.insert("core_min_open_interest_usdc", format!("{v}"));
    }
    if let Some(v) = opts.breakeven_max_pct {
        if !v.is_finite() || !(0.0..=0.25).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --breakeven-max-pct '{v}': must be finite and within 0.0..=0.25"
            )));
        }
        cfg.insert("breakeven_trigger_max_pct", format!("{v}"));
    }
    if let Some(v) = opts.chop_profit_lock {
        cfg.insert("chop_profit_lock_enabled", if v { "true" } else { "false" });
    }
    if let Some(v) = opts.chop_lock_mfe_pct {
        if !v.is_finite() || !(0.03..=0.50).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --chop-lock-mfe-pct '{v}': must be finite and within 0.03..=0.50"
            )));
        }
        cfg.insert("chop_profit_lock_mfe_pct", format!("{v}"));
    }
    if let Some(v) = opts.chop_lock_pullback {
        if !v.is_finite() || !(0.15..=0.80).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --chop-lock-pullback '{v}': must be finite and within 0.15..=0.80"
            )));
        }
        cfg.insert("chop_profit_lock_pullback_ratio", format!("{v}"));
    }
    if let Some(v) = opts.signal_first_catastrophe_stop {
        cfg.insert(
            "signal_first_catastrophe_stop_enabled",
            if v { "true" } else { "false" },
        );
    }
    if let Some(v) = opts.catastrophe_stop_pct {
        if !v.is_finite() || !(0.15..=0.50).contains(&v) {
            return Err(AegisError::Validation(format!(
                "Invalid --catastrophe-stop-pct '{v}': must be finite and within 0.15..=0.50"
            )));
        }
        cfg.insert("catastrophe_stop_pct", format!("{v}"));
    }
    Ok(())
}

fn save_historical_dataset_json(path: &Path, dataset: &HistoricalDataset) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(AegisError::Io)?;
    }
    let json_text = serde_json::to_string(dataset)
        .map_err(|e| AegisError::Validation(format!("Failed serializing dataset JSON: {e}")))?;
    std::fs::write(path, json_text).map_err(AegisError::Io)
}

fn load_historical_dataset_json(path: &Path) -> Result<HistoricalDataset> {
    let raw = std::fs::read_to_string(path).map_err(AegisError::Io)?;
    serde_json::from_str::<HistoricalDataset>(&raw).map_err(|e| {
        AegisError::Validation(format!(
            "Failed parsing dataset JSON '{}': {e}",
            path.display()
        ))
    })
}

fn resolve_backtest_dataset(
    db_opt: Option<&DatabaseManager>,
    cfg: &ConfigMap,
    bt: &BacktestEngine,
    opts: &BacktestRunOptions,
) -> Result<HistoricalDataset> {
    let raw_dataset = if let Some(ref load_path) = opts.load_dataset {
        load_historical_dataset_json(load_path)?
    } else {
        match opts.source {
            BacktestSource::Synthetic => {
                let (assets, bars_by_asset) =
                    BacktestEngine::generate_canonical_dataset(opts.days, bt.config.warmup_bars);
                HistoricalDataset {
                    source: "synthetic".to_string(),
                    timeframe: "4h".to_string(),
                    eval_start_ms: None,
                    eval_end_ms: None,
                    assets,
                    bars_by_asset,
                }
            }
            BacktestSource::Db => {
                let db = db_opt.ok_or_else(|| {
                    AegisError::Validation(
                        "MariaDB connection required for --source db".to_string(),
                    )
                })?;
                let tf_str = opts.timeframe.as_str();
                let bar_ms = timeframe_to_ms(tf_str).ok_or_else(|| {
                    AegisError::Validation(format!("Unsupported timeframe '{tf_str}'"))
                })?;
                let until_ms = now_ms();
                let warmup_ms = (bt.config.warmup_bars as i64 + 12).saturating_mul(bar_ms);
                let window_ms = (opts.days.max(5) as i64).saturating_mul(86_400_000);
                let since_ms = until_ms.saturating_sub(window_ms.saturating_add(warmup_ms));

                let assets = db.list_exchange_assets()?;
                let bars_by_asset = db.get_ohlcv_bars_window(tf_str, since_ms, until_ms)?;
                let funding_events = db.list_funding_events_window(since_ms, until_ms)?;
                let min_bars = bt.config.warmup_bars.saturating_add(2);
                assemble_db_dataset(assets, bars_by_asset, funding_events, min_bars)?
            }
            BacktestSource::Mainnet => {
                let http = HyperliquidHttpClient::new(12);
                let fetch_opts = MainnetHistoryFetchOptions {
                    days: opts.days,
                    timeframe: opts.timeframe.as_str().to_string(),
                    warmup_bars: opts.warmup_bars,
                    max_assets: opts.max_assets,
                };
                let raw = fetch_mainnet_raw_history(&http, cfg, &fetch_opts)?;
                let mut dataset =
                    assemble_db_dataset(raw.assets, raw.bars_by_asset, raw.funding_events, 24)?;
                dataset.source = "mainnet".to_string();
                dataset.eval_start_ms = Some(raw.eval_start_ms);
                dataset
            }
        }
    };

    if let Some(ref save_path) = opts.save_dataset {
        save_historical_dataset_json(save_path, &raw_dataset)?;
    }

    if opts.eval_start_ms.is_some() || opts.eval_end_ms.is_some() {
        slice_dataset_window(&raw_dataset, opts.eval_start_ms, opts.eval_end_ms)
    } else {
        Ok(raw_dataset)
    }
}

fn run_backtest_command_with_options(
    db_opt: Option<&DatabaseManager>,
    opts: BacktestRunOptions,
) -> Result<BacktestCommandOutcome> {
    let mut cfg = if let Some(db) = db_opt {
        if opts.source == BacktestSource::Db && opts.load_dataset.is_none() {
            db.init_schema()?;
        }
        db.load_config_or_default()
    } else {
        ConfigMap::from_defaults()
    };

    apply_backtest_config_overrides(&mut cfg, &opts)?;

    let bt = BacktestEngine::from_config_map(&cfg, opts.days);
    let dataset = resolve_backtest_dataset(db_opt, &cfg, &bt, &opts)?;

    if opts.sensitivity_grid {
        return Ok(BacktestCommandOutcome::SensitivityGrid(
            bt.run_sensitivity_grid(&dataset)?,
        ));
    }
    if opts.cost_stress_suite {
        return Ok(BacktestCommandOutcome::CostStressSuite(Box::new(
            bt.run_cost_stress_suite(&dataset)?,
        )));
    }
    if opts.capacity_curve {
        return Ok(BacktestCommandOutcome::CapacityCurve(
            bt.run_capacity_curve(&dataset, &[])?,
        ));
    }
    if opts.compare_carry {
        return Ok(BacktestCommandOutcome::CarryComparison(Box::new(
            bt.run_carry_comparison(&dataset)?,
        )));
    }
    if opts.compare_beta_modes {
        return Ok(BacktestCommandOutcome::BetaModeComparison(Box::new(
            bt.run_beta_mode_comparison(&dataset)?,
        )));
    }
    if let Some(folds) = opts.walk_forward_folds {
        return Ok(BacktestCommandOutcome::WalkForward(
            bt.run_walk_forward_folds(&dataset, folds, opts.train_days, opts.test_days)?,
        ));
    }
    if opts.load_dataset.is_none()
        && opts.source == BacktestSource::Synthetic
        && opts.eval_start_ms.is_none()
        && opts.eval_end_ms.is_none()
    {
        return Ok(BacktestCommandOutcome::Single(Box::new(
            bt.run_default_simulation()?,
        )));
    }
    Ok(BacktestCommandOutcome::Single(Box::new(
        bt.run_dataset(&dataset)?,
    )))
}

#[cfg_attr(not(test), allow(dead_code))]
fn run_backtest_with_options(
    db_opt: Option<&DatabaseManager>,
    opts: BacktestRunOptions,
) -> Result<BacktestReport> {
    match run_backtest_command_with_options(db_opt, opts)? {
        BacktestCommandOutcome::Single(rep) => Ok(*rep),
        BacktestCommandOutcome::WalkForward(_)
        | BacktestCommandOutcome::SensitivityGrid(_)
        | BacktestCommandOutcome::CostStressSuite(_)
        | BacktestCommandOutcome::CapacityCurve(_)
        | BacktestCommandOutcome::CarryComparison(_)
        | BacktestCommandOutcome::BetaModeComparison(_) => Err(AegisError::Validation(
            "Expected single BacktestReport outcome".to_string(),
        )),
    }
}

#[cfg_attr(not(test), allow(dead_code))]
fn run_backtest_blocking(
    db: &DatabaseManager,
    days: usize,
    source: BacktestSource,
    timeframe: BacktestTimeframe,
) -> Result<BacktestReport> {
    run_backtest_with_options(
        Some(db),
        BacktestRunOptions {
            days,
            source,
            timeframe,
            max_assets: 30,
            warmup_bars: 24,
            risk_tier: None,
            equity: None,
            profit_gate: None,
            max_open_positions: None,
            min_entry_interval_sec: None,
            stagnation_hours: None,
            risk_per_trade_pct: None,
            save_dataset: None,
            load_dataset: None,
            eval_start_ms: None,
            eval_end_ms: None,
            walk_forward_folds: None,
            train_days: 14,
            test_days: 7,
            sensitivity_grid: false,
            regime_budget_mult: None,
            exit_confirm_bars: None,
            suppress_flips: None,
            net_exposure_cap: None,
            maker_first_entries: None,
            funding_timing: None,
            max_entries_per_bar: None,
            chop_exit_counter_breadth: None,
            chop_short_exit_breadth: None,
            regime_confirm_bars: None,
            max_entry_72h_ext: None,
            cost_stress_suite: false,
            capacity_curve: false,
            compare_carry: false,
            beta_mode: None,
            compare_beta_modes: false,
            trials: 1,
            fee_tier: None,
            maker_rebate_bps: None,
            maker_volume_share_pct: None,
            s1_horizon_mode: None,
            corr_cluster_threshold: None,
            corr_cluster_max_same_side: None,
            carry_min_pair_corr: None,
            enable_corr_cluster_div: None,
            profile: None,
            enable_hip3_xyz: None,
            tradfi_signal_mode: None,
            s5_tradfi_budget: None,
            s1_budget: None,
            max_gross_leverage: None,
            tradfi_min_oi: None,
            tradfi_max_positions: None,
            core_min_oi: None,
            breakeven_max_pct: None,
            chop_profit_lock: None,
            chop_lock_mfe_pct: None,
            chop_lock_pullback: None,
            signal_first_catastrophe_stop: None,
            catastrophe_stop_pct: None,
        },
    )
}

fn format_backtest_sleeves_summary(report: &BacktestReport) -> String {
    if report.s5_attribution_usdc.abs() > 1e-6 || report.sleeve_breakdown.contains_key("S5") {
        format!(
            "Sleeves : S1 Carry-Mom ${:+.2} | S2 Trend ${:+.2} | S3 Event ${:+.2} | S4 Carry ${:+.2} | S5 TradFi ${:+.2}",
            report.s1_attribution_usdc,
            report.s2_attribution_usdc,
            report.s3_attribution_usdc,
            report.s4_attribution_usdc,
            report.s5_attribution_usdc
        )
    } else {
        format!(
            "Sleeves : S1 Carry-Mom ${:+.2} | S2 Trend ${:+.2} | S3 Event ${:+.2} | S4 Carry ${:+.2}",
            report.s1_attribution_usdc,
            report.s2_attribution_usdc,
            report.s3_attribution_usdc,
            report.s4_attribution_usdc
        )
    }
}

fn print_db_outcome(outcome: &DbCommandOutcome, json_mode: bool) -> anyhow::Result<()> {
    if json_mode {
        let out = json!({
            "status": "ok",
            "command": "db",
            "read_only": outcome.read_only_status,
            "mariadb_version": outcome.health.mariadb_version,
            "database": outcome.health.database_name,
            "tables_count": outcome.health.tables_count,
            "views_healthy_count": outcome.health.views_healthy_count,
            "risk_tier": outcome.health.risk_tier,
            "target_leverage_multiplier": outcome.health.target_leverage_multiplier,
            "credentials_migrated": outcome.credentials_migrated,
            "legacy_secrets_rotated": outcome.legacy_secrets_rotated,
            "wrote_new_keyfile": outcome.wrote_new_keyfile,
            "web_api_token_provisioned": outcome.web_api_token_provisioned,
            "prune_report": outcome.prune_report,
            "backup": outcome.backup_report,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }

    if outcome.read_only_status {
        println!(
            "AEGIS QUANT v{} // MariaDB Status (read-only: {} | db={} | {} tables | {} views | tier={} {:.2}x)",
            PLATFORM_VERSION,
            outcome.health.mariadb_version,
            outcome.health.database_name,
            outcome.health.tables_count,
            outcome.health.views_healthy_count,
            outcome.health.risk_tier,
            outcome.health.target_leverage_multiplier
        );
        println!(
            "No mutations performed. Available modes: --init [--force], --migrate, --backup, --prune, --migrate-legacy-key, --generate-key"
        );
        return Ok(());
    }

    println!(
        "AEGIS QUANT v{} // MariaDB Maintenance Complete ({} | db={} | {} tables | {} views | tier={} {:.2}x)",
        PLATFORM_VERSION,
        outcome.health.mariadb_version,
        outcome.health.database_name,
        outcome.health.tables_count,
        outcome.health.views_healthy_count,
        outcome.health.risk_tier,
        outcome.health.target_leverage_multiplier
    );
    if let Some(migrated) = outcome.credentials_migrated {
        println!("Legacy SQLite credentials migrated: {migrated}");
    }
    if let Some(rotated) = outcome.legacy_secrets_rotated {
        println!(
            "Legacy Fernet secrets rotated to strict 32-byte key: {rotated} (keyfile_updated={})",
            outcome.wrote_new_keyfile
        );
    }
    if let Some(ref rep) = outcome.prune_report {
        println!(
            "Retention pruned : {} rows (snaps={}, tel={}, audit={}, cd={}, alerts={}, bars={}, funding={})",
            rep.total_deleted,
            rep.snapshots_deleted,
            rep.telemetry_deleted,
            rep.order_audit_deleted,
            rep.cooldowns_deleted,
            rep.alert_queue_deleted,
            rep.ohlcv_bars_deleted,
            rep.funding_events_deleted
        );
    }
    if let Some(ref rep) = outcome.backup_report {
        println!(
            "Backup verified  : {} ({} tables)",
            rep.backup_path.display(),
            rep.table_counts.len()
        );
    }
    if outcome.web_api_token_provisioned {
        if let Some(ref tok) = outcome.one_time_web_api_token {
            println!(
                "Auto-provisioned Fernet-encrypted `web_api_token` in MariaDB `system_config`."
            );
            println!(
                "One-time Web API bearer token (save securely; not logged in steady state): {tok}"
            );
        }
    }
    Ok(())
}

fn sanitize_alert_dispatch_result(res: &AlertDispatchResult) -> AlertDispatchResult {
    let mut sanitized = res.clone();
    if !sanitized.chat_id.is_empty()
        && !sanitized.chat_id.contains("***")
        && !sanitized.chat_id.contains("...")
    {
        sanitized.chat_id = aegis_core::mask_identifier(&sanitized.chat_id);
    }
    sanitized.error_detail = sanitized
        .error_detail
        .as_deref()
        .map(sanitize_telemetry_message);
    for ch in &mut sanitized.channels {
        if let Some(obj) = ch.as_object_mut() {
            if let Some(err) = obj.get("error").and_then(|v| v.as_str()) {
                obj.insert("error".to_string(), json!(sanitize_telemetry_message(err)));
            }
            if let Some(cid) = obj.get("chat_id").and_then(|v| v.as_str()) {
                if !cid.is_empty() && !cid.contains("***") && !cid.contains("...") {
                    obj.insert(
                        "chat_id".to_string(),
                        json!(aegis_core::mask_identifier(cid)),
                    );
                }
            }
        }
    }
    sanitized
}

fn print_live_alert_dispatch(
    res: &AlertDispatchResult,
    header_label: &str,
    include_chat_id: bool,
    json_mode: bool,
) -> anyhow::Result<()> {
    let sanitized = sanitize_alert_dispatch_result(res);
    if json_mode {
        println!("{}", serde_json::to_string_pretty(&sanitized)?);
        return Ok(());
    }
    if include_chat_id {
        println!(
            "AEGIS QUANT v{} // {}: status={} provider={} telegram_sent={} discord_sent={} chat_id={}",
            PLATFORM_VERSION,
            header_label,
            sanitized.status,
            sanitized.provider,
            sanitized.telegram_sent,
            sanitized.discord_sent,
            sanitized.chat_id
        );
    } else {
        println!(
            "AEGIS QUANT v{} // {}: status={} provider={} telegram_sent={} discord_sent={}",
            PLATFORM_VERSION,
            header_label,
            sanitized.status,
            sanitized.provider,
            sanitized.telegram_sent,
            sanitized.discord_sent
        );
    }
    if let Some(queue_id) = sanitized.alert_queue_id {
        println!("Queue ID: {queue_id}");
    }
    if let Some(ref reason) = sanitized.reason {
        println!("Reason: {reason}");
    }
    if let Some(ref err) = sanitized.error_detail {
        println!("Detail: {err}");
    }
    Ok(())
}

fn print_alert_outcome(outcome: &AlertCommandOutcome, json_mode: bool) -> anyhow::Result<()> {
    match outcome {
        AlertCommandOutcome::LiveTest(res) => {
            print_live_alert_dispatch(res, "HTML ALERT DISPATCH", true, json_mode)?;
        }
        AlertCommandOutcome::LiveDigest(res) => {
            print_live_alert_dispatch(res, "PORTFOLIO DIGEST DISPATCH", false, json_mode)?;
        }
        AlertCommandOutcome::ReadOnlySummary {
            recent,
            status_counts,
        } => {
            if json_mode {
                let out = json!({
                    "status": "ok",
                    "mode": "read_only_summary",
                    "live_alert_sent": false,
                    "recent_count": recent.len(),
                    "status_counts": status_counts,
                    "recent_alerts": recent,
                    "hint": "Pass --test for a live test alert or --digest for a live portfolio digest",
                });
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!(
                    "AEGIS QUANT v{} // ALERT QUEUE SUMMARY (read-only | recent={} | counts={:?})",
                    PLATFORM_VERSION,
                    recent.len(),
                    status_counts
                );
                for item in recent {
                    println!(
                        "  #{} [{}] {} {} status={} attempts={}",
                        item.id,
                        item.provider,
                        item.severity,
                        item.event_type,
                        item.status,
                        item.attempts
                    );
                }
                println!("No live alert sent. Pass `--test` or `--digest` to dispatch a live card: `aegis-quant alert --test` | `aegis-quant alert --digest`");
            }
        }
    }
    Ok(())
}

const MAX_IN_MEMORY_DIGEST_SLOTS: usize = 64;

fn compute_local_digest_slot(ts_ms: i64, tz_offset_secs: i32) -> (String, u32) {
    let safe_ms = ts_ms.max(0);
    let clamped_offset = i64::from(tz_offset_secs.clamp(-43_200, 50_400));
    let local_secs = safe_ms.div_euclid(1000) + clamped_offset;
    let days_since_epoch = local_secs.div_euclid(86_400);
    let secs_of_day = local_secs.rem_euclid(86_400);
    let local_hour = (secs_of_day / 3600) as u32;

    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = y + if month <= 2 { 1 } else { 0 };

    (
        format!("{year:04}-{month:02}-{day:02}T{local_hour:02}"),
        local_hour,
    )
}

fn resolve_due_digest_slot(cfg: &ConfigMap, ts_ms: i64) -> Option<String> {
    if !cfg.get_bool("alert_digest_enabled", true) {
        return None;
    }
    let tz_raw = cfg.get_str("alert_timezone_offset", "+10:00");
    let tz_offset_secs = match parse_alert_timezone_offset(&tz_raw) {
        Ok(secs) => secs,
        Err(e) => {
            tracing::warn!(
                error = %e,
                raw = %tz_raw,
                "Invalid alert_timezone_offset; falling back to +10:00 (36000s)"
            );
            36_000
        }
    };
    let hours_raw = cfg.get_str("alert_digest_hours_local", "08,20");
    let digest_hours = match parse_alert_digest_hours(&hours_raw) {
        Ok(hours) => hours,
        Err(e) => {
            tracing::warn!(
                error = %e,
                raw = %hours_raw,
                "Invalid alert_digest_hours_local; falling back to [8, 20]"
            );
            vec![8, 20]
        }
    };
    let (slot_key, local_hour) = compute_local_digest_slot(ts_ms, tz_offset_secs);
    digest_hours.contains(&local_hour).then_some(slot_key)
}

fn record_sent_digest_slot(sent_slots: &mut HashSet<String>, slot_key: String) {
    if sent_slots.len() >= MAX_IN_MEMORY_DIGEST_SLOTS && !sent_slots.contains(&slot_key) {
        sent_slots.clear();
    }
    sent_slots.insert(slot_key);
}

fn run_portfolio_digest_tick(
    db: &DatabaseManager,
    telemetry: &TelemetryBus,
    sent_slots: &mut HashSet<String>,
) {
    let cfg = db.load_config_or_default();
    let Some(slot_key) = resolve_due_digest_slot(&cfg, now_ms()) else {
        return;
    };
    if sent_slots.contains(&slot_key) {
        return;
    }
    if has_recent_digest_slot(db, &slot_key) {
        record_sent_digest_slot(sent_slots, slot_key);
        return;
    }

    let res = send_portfolio_digest(db, Some(&slot_key));
    record_sent_digest_slot(sent_slots, slot_key.clone());

    let detail = res
        .error_detail
        .as_deref()
        .or(res.reason.as_deref())
        .map(sanitize_telemetry_message);
    let payload = json!({
        "slot_key": slot_key,
        "status": res.status,
        "provider": res.provider,
        "telegram_sent": res.telegram_sent,
        "discord_sent": res.discord_sent,
        "alert_queue_id": res.alert_queue_id,
        "detail": detail,
    });

    match res.status.as_str() {
        "DELIVERED" => {
            tracing::info!(
                slot_key = %slot_key,
                provider = %res.provider,
                telegram_sent = res.telegram_sent,
                discord_sent = res.discord_sent,
                "Scheduled portfolio digest dispatched"
            );
            telemetry.publish_event(
                "INFO",
                "aegis-cli.digest",
                &format!("Dispatched scheduled portfolio digest for slot {slot_key}"),
                Some(payload),
            );
        }
        "PARTIAL" | "ERROR" => {
            tracing::warn!(
                slot_key = %slot_key,
                status = %res.status,
                provider = %res.provider,
                detail = ?detail,
                "Scheduled portfolio digest dispatch reported non-OK status"
            );
            telemetry.publish_event(
                "WARN",
                "aegis-cli.digest",
                &format!(
                    "Scheduled portfolio digest slot {slot_key} status={}",
                    res.status
                ),
                Some(payload),
            );
        }
        _ => {
            tracing::debug!(
                slot_key = %slot_key,
                status = %res.status,
                reason = ?res.reason,
                "Scheduled portfolio digest skipped or suppressed"
            );
        }
    }
}

fn spawn_portfolio_digest_task(
    db: DatabaseManager,
    telemetry: TelemetryBus,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut sent_slots: HashSet<String> = HashSet::new();
        loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.wait_for(|v| *v) => break,
                _ = tokio::time::sleep(Duration::from_secs(60)) => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            let db_pass = db.clone();
            let tel_pass = telemetry.clone();
            let mut slots_pass = std::mem::take(&mut sent_slots);
            match tokio::task::spawn_blocking(move || {
                run_portfolio_digest_tick(&db_pass, &tel_pass, &mut slots_pass);
                slots_pass
            })
            .await
            {
                Ok(updated_slots) => sent_slots = updated_slots,
                Err(e) => {
                    tracing::warn!(error = %e, "Scheduled portfolio digest task panicked/cancelled");
                }
            }
        }
    })
}

fn spawn_retention_maintenance_task(
    db: DatabaseManager,
    telemetry: TelemetryBus,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|v| *v) => return,
            _ = tokio::time::sleep(Duration::from_secs(120)) => {}
        }

        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let db_pass = db.clone();
            let res = tokio::task::spawn_blocking(move || {
                let cfg = db_pass.load_config_or_default();
                let interval_sec = cfg
                    .get_i64("retention_prune_interval_sec", 3600)
                    .clamp(300, 86_400) as u64;
                let policy = RetentionPolicy::from_config(&cfg);
                let report = db_pass.prune_retention(&policy)?;
                Ok::<(u64, RetentionPruneReport), AegisError>((interval_sec, report))
            })
            .await;

            let next_interval_sec = match res {
                Ok(Ok((interval_sec, report))) => {
                    if report.total_deleted > 0 {
                        tracing::info!(
                            total_deleted = report.total_deleted,
                            snapshots = report.snapshots_deleted,
                            telemetry = report.telemetry_deleted,
                            order_audit = report.order_audit_deleted,
                            cooldowns = report.cooldowns_deleted,
                            alert_queue = report.alert_queue_deleted,
                            ohlcv_bars = report.ohlcv_bars_deleted,
                            funding_events = report.funding_events_deleted,
                            "Scheduled retention prune pass deleted expired rows"
                        );
                        telemetry.publish_event(
                            "INFO",
                            "aegis-cli.retention",
                            &format!(
                                "Scheduled retention prune deleted {} expired rows",
                                report.total_deleted
                            ),
                            serde_json::to_value(&report).ok(),
                        );
                    }
                    interval_sec
                }
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "Scheduled retention prune pass failed");
                    3600
                }
                Err(e) => {
                    tracing::warn!(error = %e, "Scheduled retention prune task panicked/cancelled");
                    3600
                }
            };

            tokio::select! {
                biased;
                _ = shutdown_rx.wait_for(|v| *v) => break,
                _ = tokio::time::sleep(Duration::from_secs(next_interval_sec)) => {}
            }
        }
    })
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("Received SIGINT/Ctrl-C; shutting down Aegis Quant v{PLATFORM_VERSION} daemon...");
            }
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                tracing::info!("Received SIGTERM; shutting down Aegis Quant v{PLATFORM_VERSION} daemon...");
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("Received Ctrl-C; shutting down Aegis Quant v{PLATFORM_VERSION} daemon...");
    }
}

async fn run_db_subcommand(cli: &Cli, opts: DbCommandOptions) -> anyhow::Result<()> {
    validate_db_command_flags(opts.init, opts.force)?;

    let anchor_clone = cli.db.clone();
    let json_mode = cli.json;
    let outcome = tokio::task::spawn_blocking(move || -> anyhow::Result<DbCommandOutcome> {
        let (db, legacy_rotated, wrote_keyfile) = if opts.migrate_legacy_key {
            let (db_migrated, cnt, wrote) =
                connect_and_migrate_legacy_key(anchor_clone.as_deref(), json_mode)?;
            (db_migrated, Some(cnt), wrote)
        } else {
            (
                DatabaseManager::connect(anchor_clone.as_deref(), None)?,
                None,
                false,
            )
        };

        let stdin = std::io::stdin();
        let is_tty = stdin.is_terminal();
        let mut locked_stdin = stdin.lock();
        let mut outcome = execute_db_command_with_io(
            &db,
            anchor_clone.as_deref(),
            &opts,
            is_tty,
            json_mode,
            &mut locked_stdin,
        )?;
        outcome.legacy_secrets_rotated = legacy_rotated;
        outcome.wrote_new_keyfile = wrote_keyfile;
        Ok(outcome)
    })
    .await??;

    print_db_outcome(&outcome, cli.json)
}

async fn run_daemon_subcommand(cli: &Cli, db: DatabaseManager) -> anyhow::Result<()> {
    let db_init = db.clone();
    let (telemetry, engine) =
        tokio::task::spawn_blocking(move || -> Result<(TelemetryBus, ExecutionEngine)> {
            db_init.init_schema()?;
            let telemetry = TelemetryBus::new(db_init.clone());
            let engine = ExecutionEngine::new(db_init);
            Ok((telemetry, engine))
        })
        .await??;

    if cli.once {
        let eng = engine.clone();
        let report = tokio::task::spawn_blocking(move || eng.run_single_cycle(true)).await??;
        telemetry.publish_event(
            "INFO",
            "aegis-cli.once",
            &format!("Completed single v{PLATFORM_VERSION} execution cycle"),
            serde_json::to_value(&report).ok(),
        );
        let tel_flush = telemetry.clone();
        let _ = tokio::task::spawn_blocking(move || {
            tel_flush.shutdown_and_flush(Duration::from_secs(5))
        })
        .await;

        if cli.json {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else {
            println!(
                "AEGIS QUANT v{} // SINGLE CYCLE COMPLETE: Perps={} | Signals={} | Equity=${:.2}",
                PLATFORM_VERSION,
                report.market_scan.total_assets_upserted,
                report.signals_evaluated,
                report.snapshot.total_equity_usdc
            );
        }
        return Ok(());
    }

    let db_count = db.clone();
    let (existing_count, suspends_startup_cutover) = tokio::task::spawn_blocking(move || {
        let count = db_count
            .list_exchange_assets()
            .map(|v| v.len())
            .unwrap_or(0);
        let suspends = db_count
            .load_config_or_default()
            .trading_run_mode()
            .suspends_background_loops();
        (count, suspends)
    })
    .await
    .unwrap_or((0, false));
    if existing_count == 0 && !suspends_startup_cutover {
        let eng = engine.clone();
        let _ = tokio::task::spawn_blocking(move || eng.run_cutover_reconciliation(false)).await;
    }

    let db_bind = db.clone();
    let host_arg = cli.host.clone();
    let allow_remote = cli.allow_remote_bind;
    let bind_host =
        tokio::task::spawn_blocking(move || validate_bind_host(&db_bind, &host_arg, allow_remote))
            .await??;

    let runtime_shutdown_tx = engine.spawn_background_runtime();
    let (web_shutdown_tx, web_shutdown_rx) = tokio::sync::watch::channel(false);
    let (maint_shutdown_tx, maint_shutdown_rx) = tokio::sync::watch::channel(false);
    let maint_task =
        spawn_retention_maintenance_task(db.clone(), telemetry.clone(), maint_shutdown_rx);
    let (digest_shutdown_tx, digest_shutdown_rx) = tokio::sync::watch::channel(false);
    let digest_task =
        spawn_portfolio_digest_task(db.clone(), telemetry.clone(), digest_shutdown_rx);

    telemetry.publish_event(
        "INFO",
        "aegis-cli.daemon",
        &format!(
            "Aegis Quant v{PLATFORM_VERSION} daemon started (1s Priority / 3s Scanner | web=http://{}:{})",
            bind_host, cli.port
        ),
        None,
    );

    if cli.no_web {
        wait_for_shutdown_signal().await;
        let _ = runtime_shutdown_tx.send(true);
        let _ = web_shutdown_tx.send(true);
        let _ = maint_shutdown_tx.send(true);
        let _ = digest_shutdown_tx.send(true);
    } else {
        let web_db = db.clone();
        let host_clone = bind_host.clone();
        let port = cli.port;
        let mut web_task = tokio::spawn(async move {
            serve_web_with_shutdown(web_db, &host_clone, port, web_shutdown_rx).await
        });
        let mut web_already_exited = false;

        tokio::select! {
            _ = wait_for_shutdown_signal() => {}
            res = &mut web_task => {
                web_already_exited = true;
                if let Ok(Err(e)) = res {
                    tracing::error!(error = %e, "Web server terminated with error");
                }
            }
        }

        let _ = runtime_shutdown_tx.send(true);
        let _ = web_shutdown_tx.send(true);
        let _ = maint_shutdown_tx.send(true);
        let _ = digest_shutdown_tx.send(true);

        if !web_already_exited {
            match tokio::time::timeout(Duration::from_secs(5), web_task).await {
                Ok(Ok(Err(e))) => {
                    tracing::error!(error = %e, "Web server shutdown error");
                }
                Err(_) => {
                    tracing::warn!("Timed out waiting for Web server teardown");
                }
                _ => {}
            }
        }
    }

    if tokio::time::timeout(Duration::from_secs(5), maint_task)
        .await
        .is_err()
    {
        tracing::warn!("Timed out waiting for retention maintenance task teardown");
    }

    if tokio::time::timeout(Duration::from_secs(5), digest_task)
        .await
        .is_err()
    {
        tracing::warn!("Timed out waiting for portfolio digest task teardown");
    }

    // Wait for background 1s/3s runtime thread to finish its current tick and drop its receiver
    if tokio::time::timeout(Duration::from_secs(5), runtime_shutdown_tx.closed())
        .await
        .is_err()
    {
        tracing::warn!("Timed out waiting for background runtime thread teardown");
    }

    let tel_end = telemetry.clone();
    let _ = tokio::task::spawn_blocking(move || {
        let _ = tel_end.log_sync(
            "INFO",
            "aegis-cli.daemon",
            &format!("Aegis Quant v{PLATFORM_VERSION} daemon shut down cleanly"),
            None,
        );
        tel_end.shutdown_and_flush(Duration::from_secs(5));
    })
    .await;

    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let cli = Cli::parse();

    if let Some(Commands::Db {
        init,
        force,
        generate_key: true,
        ..
    }) = cli.command
    {
        validate_db_command_flags(init, force)?;
        let key = generate_fernet_key();
        if cli.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({ "fernet_key": key }))?
            );
        } else {
            println!("{key}");
        }
        return Ok(());
    }

    if let Some(Commands::Db {
        init,
        force,
        confirm_destructive_reset,
        migrate,
        backup,
        prune,
        migrate_legacy_key,
        generate_key: false,
    }) = cli.command
    {
        return run_db_subcommand(
            &cli,
            DbCommandOptions {
                init,
                force,
                confirm_destructive_reset,
                migrate,
                backup,
                prune,
                migrate_legacy_key,
            },
        )
        .await;
    }

    if let Some(Commands::Backtest {
        days,
        source,
        timeframe,
        max_assets,
        warmup_bars,
        risk_tier,
        equity,
        profit_gate,
        max_open_positions,
        min_entry_interval_sec,
        stagnation_hours,
        risk_per_trade_pct,
        save_dataset,
        load_dataset,
        eval_start_ms,
        eval_end_ms,
        walk_forward_folds,
        train_days,
        test_days,
        sensitivity_grid,
        regime_budget_mult,
        exit_confirm_bars,
        suppress_flips,
        net_exposure_cap,
        maker_first_entries,
        funding_timing,
        max_entries_per_bar,
        chop_exit_counter_breadth,
        chop_short_exit_breadth,
        regime_confirm_bars,
        max_entry_72h_ext,
        cost_stress_suite,
        capacity_curve,
        compare_carry,
        beta_mode,
        compare_beta_modes,
        trials,
        fee_tier,
        maker_rebate_bps,
        maker_volume_share_pct,
        s1_horizon_mode,
        corr_cluster_threshold,
        corr_cluster_max_same_side,
        carry_min_pair_corr,
        enable_corr_cluster_div,
        profile,
        enable_hip3_xyz,
        tradfi_signal_mode,
        s5_tradfi_budget,
        s1_budget,
        max_gross_leverage,
        tradfi_min_oi,
        tradfi_max_positions,
        core_min_oi,
        breakeven_max_pct,
        chop_profit_lock,
        chop_lock_mfe_pct,
        chop_lock_pullback,
        signal_first_catastrophe_stop,
        catastrophe_stop_pct,
    }) = cli.command.clone()
    {
        let anchor_clone = cli.db.clone();
        let outcome =
            tokio::task::spawn_blocking(move || -> anyhow::Result<BacktestCommandOutcome> {
                let requires_db = source == BacktestSource::Db && load_dataset.is_none();
                let has_db_url = std::env::var("AEGIS_DB_URL")
                    .ok()
                    .is_some_and(|v| !v.trim().is_empty());
                let db_opt = if requires_db || has_db_url {
                    Some(DatabaseManager::connect(anchor_clone.as_deref(), None)?)
                } else {
                    None
                };
                let outcome = run_backtest_command_with_options(
                    db_opt.as_ref(),
                    BacktestRunOptions {
                        days,
                        source,
                        timeframe,
                        max_assets,
                        warmup_bars,
                        risk_tier,
                        equity,
                        profit_gate,
                        max_open_positions,
                        min_entry_interval_sec,
                        stagnation_hours,
                        risk_per_trade_pct,
                        save_dataset,
                        load_dataset,
                        eval_start_ms,
                        eval_end_ms,
                        walk_forward_folds,
                        train_days,
                        test_days,
                        sensitivity_grid,
                        regime_budget_mult,
                        exit_confirm_bars,
                        suppress_flips,
                        net_exposure_cap,
                        maker_first_entries,
                        funding_timing,
                        max_entries_per_bar,
                        chop_exit_counter_breadth,
                        chop_short_exit_breadth,
                        regime_confirm_bars,
                        max_entry_72h_ext,
                        cost_stress_suite,
                        capacity_curve,
                        compare_carry,
                        beta_mode,
                        compare_beta_modes,
                        trials,
                        fee_tier,
                        maker_rebate_bps,
                        maker_volume_share_pct,
                        s1_horizon_mode,
                        corr_cluster_threshold,
                        corr_cluster_max_same_side,
                        carry_min_pair_corr,
                        enable_corr_cluster_div,
                        profile,
                        enable_hip3_xyz,
                        tradfi_signal_mode,
                        s5_tradfi_budget,
                        s1_budget,
                        max_gross_leverage,
                        tradfi_min_oi,
                        tradfi_max_positions,
                        core_min_oi,
                        breakeven_max_pct,
                        chop_profit_lock,
                        chop_lock_mfe_pct,
                        chop_lock_pullback,
                        signal_first_catastrophe_stop,
                        catastrophe_stop_pct,
                    },
                )?;
                Ok(outcome)
            })
            .await??;

        match outcome {
            BacktestCommandOutcome::Single(report) => {
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    println!(
                        "AEGIS QUANT v{} // MULTI-SLEEVE WALK-FORWARD BACKTEST ({} days | tf={} | src={} | Tier={} {:.2}x | Beta={})",
                        PLATFORM_VERSION,
                        report.days_evaluated,
                        report.timeframe,
                        source.as_str(),
                        report.risk_tier,
                        report.leverage_multiplier,
                        report.beta_neutralization_mode
                    );
                    println!(
                        "Equity  : ${:.2} -> ${:.2} USDC ({:+.2}%)",
                        report.initial_equity_usdc,
                        report.final_equity_usdc,
                        report.total_return_pct
                    );
                    println!(
                        "Metrics : Sharpe {:.2} | DSR {:.3} | Sortino {:.2} | MaxDD {:.2}% | WinRate {:.1}% | PF {:.2} | Trades {}",
                        report.sharpe_ratio,
                        report.deflated_sharpe_ratio,
                        report.sortino_ratio,
                        report.max_drawdown_pct,
                        report.win_rate_pct,
                        report.profit_factor,
                        report.total_trades
                    );
                    println!(
                        "Book    : Long {} ({:.1}% WR, ${:+.2}) | Short {} ({:.1}% WR, ${:+.2})",
                        report.long_trades,
                        report.long_win_rate,
                        report.long_pnl_usdc,
                        report.short_trades,
                        report.short_win_rate,
                        report.short_pnl_usdc
                    );
                    println!("{}", format_backtest_sleeves_summary(&report));
                    println!(
                        "Costs   : Fees ${:.2} | Rebates ${:+.2} | Funding ${:+.2} | AvgWalk {:.2}bps | PartialFills {} | Stops {} | Stag {} | Assets {} | Bars {}",
                        report.total_fees_usdc,
                        report.total_maker_rebates_usdc,
                        report.total_funding_usdc,
                        report.avg_walk_cost_bps,
                        report.partial_fill_count,
                        report.stop_out_count,
                        report.stagnation_stop_count,
                        report.assets_evaluated,
                        report.bars_evaluated
                    );
                    if !report.sleeve_breakdown.is_empty() {
                        println!("Sleeve Attribution:");
                        for (label, s) in &report.sleeve_breakdown {
                            println!(
                                "  {:<4} trades={:<4} WR={:>5.1}% Gross=${:>+9.2} Fees=${:>7.2} Fund=${:>+8.2} Net=${:>+9.2}",
                                label,
                                s.trade_count,
                                s.win_rate_pct,
                                s.gross_pnl_usdc,
                                s.fees_usdc,
                                s.funding_usdc,
                                s.net_pnl_usdc
                            );
                        }
                    }
                    if !report.regime_breakdown.is_empty() {
                        println!("Regimes :");
                        for (label, attr) in &report.regime_breakdown {
                            println!(
                                "  {:<20} bars={:<4} trades={:<3} WR={:>5.1}% Long=${:>+8.2} Short=${:>+8.2} Total=${:>+8.2}",
                                label,
                                attr.bars,
                                attr.trades,
                                attr.win_rate_pct,
                                attr.long_pnl_usdc,
                                attr.short_pnl_usdc,
                                attr.total_pnl_usdc
                            );
                        }
                    }
                    if !report.exit_reason_breakdown.is_empty() {
                        println!("Exits   :");
                        for (reason, summary) in &report.exit_reason_breakdown {
                            println!(
                                "  {:<26} count={:<4} wins={:<3} WR={:>5.1}% Net=${:>+8.2}",
                                reason,
                                summary.count,
                                summary.wins,
                                summary.win_rate_pct,
                                summary.net_pnl_usdc
                            );
                        }
                    }
                    if let Some(ref w) = report.short_window_warning {
                        println!("Notice  : {w}");
                    }
                    if let Some(ref warning) = report.survivorship_bias_warning {
                        println!("Notice  : {warning}");
                    }
                }
            }
            BacktestCommandOutcome::WalkForward(wf) => {
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&wf)?);
                } else {
                    println!(
                        "AEGIS QUANT v{} // ROLLING WALK-FORWARD ({} folds | train={}d | test={}d | src={})",
                        PLATFORM_VERSION,
                        wf.folds_requested,
                        wf.train_days,
                        wf.test_days,
                        source.as_str()
                    );
                    println!(
                        "OOS Agg : CompRet {:+.2}% | MeanRet {:+.2}% | MeanSharpe {:.2} | WorstDD {:.2}% | WinRate {:.1}% | PF {:.2} | Trades {}",
                        wf.oos_compounded_return_pct,
                        wf.oos_mean_return_pct,
                        wf.oos_mean_sharpe,
                        wf.oos_worst_drawdown_pct,
                        wf.oos_win_rate_pct,
                        wf.oos_profit_factor,
                        wf.oos_total_trades
                    );
                    println!(
                        "OOS Book: Long ${:+.2} | Short ${:+.2}",
                        wf.oos_long_pnl_usdc, wf.oos_short_pnl_usdc
                    );
                    for fold in &wf.folds {
                        println!(
                            "  Fold {:<2}: Train {:>+6.2}% (Sh {:>5.2}) | Test {:>+6.2}% (Sh {:>5.2}, DD {:>5.2}%, PF {:>4.2}, Trades {})",
                            fold.fold_index,
                            fold.train_report.total_return_pct,
                            fold.train_report.sharpe_ratio,
                            fold.test_report.total_return_pct,
                            fold.test_report.sharpe_ratio,
                            fold.test_report.max_drawdown_pct,
                            fold.test_report.profit_factor,
                            fold.test_report.total_trades
                        );
                    }
                }
            }
            BacktestCommandOutcome::SensitivityGrid(grid) => {
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&grid)?);
                } else {
                    println!(
                        "AEGIS QUANT v{} // 3x3 SENSITIVITY GRID (stagnation_hours x risk_per_trade_pct | src={})",
                        PLATFORM_VERSION,
                        source.as_str()
                    );
                    println!(
                        "  {:>7} | {:>7} | {:>8} | {:>6} | {:>7} | {:>6} | {:>5} | {:>6} | {:>5} | {:>9} | {:>9}",
                        "Stag(h)", "Risk(%)", "Ret(%)", "Sharpe", "MaxDD%", "PF", "WR%", "Trades", "Stag#", "Long$", "Short$"
                    );
                    for cell in &grid.cells {
                        println!(
                            "  {:>7.1} | {:>6.2}% | {:>+7.2}% | {:>6.2} | {:>6.2}% | {:>6.2} | {:>4.1}% | {:>6} | {:>5} | {:>+9.2} | {:>+9.2}",
                            cell.stagnation_hours,
                            cell.risk_per_trade_pct * 100.0,
                            cell.total_return_pct,
                            cell.sharpe_ratio,
                            cell.max_drawdown_pct,
                            cell.profit_factor,
                            cell.win_rate_pct,
                            cell.total_trades,
                            cell.stagnation_stop_count,
                            cell.long_pnl_usdc,
                            cell.short_pnl_usdc
                        );
                    }
                }
            }
            BacktestCommandOutcome::CostStressSuite(suite) => {
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&suite)?);
                } else {
                    println!(
                        "AEGIS QUANT v{} // COST-STRESS SUITE (1x / 2x / 3x | src={})",
                        PLATFORM_VERSION,
                        source.as_str()
                    );
                    println!(
                        "  {:<6} | {:>8} | {:>6} | {:>6} | {:>7} | {:>5} | {:>5} | {:>6} | {:>8} | {:>8}",
                        "Stress", "Ret(%)", "Sharpe", "DSR", "MaxDD%", "PF", "WR%", "Trades", "Fees$", "Walk(bp)"
                    );
                    for (label, rep) in [
                        ("1.0x", &suite.base_1x),
                        ("2.0x", &suite.stress_2x),
                        ("3.0x", &suite.stress_3x),
                    ] {
                        println!(
                            "  {:<6} | {:>+7.2}% | {:>6.2} | {:>6.3} | {:>6.2}% | {:>5.2} | {:>4.1}% | {:>6} | {:>8.2} | {:>8.2}",
                            label,
                            rep.total_return_pct,
                            rep.sharpe_ratio,
                            rep.deflated_sharpe_ratio,
                            rep.max_drawdown_pct,
                            rep.profit_factor,
                            rep.win_rate_pct,
                            rep.total_trades,
                            rep.total_fees_usdc,
                            rep.avg_walk_cost_bps
                        );
                    }
                }
            }
            BacktestCommandOutcome::CapacityCurve(points) => {
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&points)?);
                } else {
                    println!(
                        "AEGIS QUANT v{} // CAPACITY CURVE ANALYSIS (src={})",
                        PLATFORM_VERSION,
                        source.as_str()
                    );
                    println!(
                        "  {:>12} | {:>10} | {:>8} | {:>6} | {:>12} | {:>7}",
                        "Equity($)", "DepthRatio", "Ret(%)", "Sharpe", "NetPnL($)", "MaxDD%"
                    );
                    for pt in &points {
                        println!(
                            "  {:>12.0} | {:>10.4} | {:>+7.2}% | {:>6.2} | {:>+12.2} | {:>6.2}%",
                            pt.initial_equity_usdc,
                            pt.avg_order_depth_ratio,
                            pt.total_return_pct,
                            pt.sharpe_ratio,
                            pt.net_pnl_usdc,
                            pt.max_drawdown_pct
                        );
                    }
                }
            }
            BacktestCommandOutcome::CarryComparison(cmp) => {
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&cmp)?);
                } else {
                    println!(
                        "AEGIS QUANT v{} // SLEEVE 4 CARRY ABLATION COMPARISON (src={})",
                        PLATFORM_VERSION,
                        source.as_str()
                    );
                    println!(
                        "  {:<14} | {:>8} | {:>6} | {:>6} | {:>7} | {:>5} | {:>6} | {:>9}",
                        "Mode", "Ret(%)", "Sharpe", "DSR", "MaxDD%", "PF", "Trades", "S4 PnL$"
                    );
                    for (label, rep) in [
                        ("With Carry", &cmp.with_carry),
                        ("Without Carry", &cmp.without_carry),
                    ] {
                        println!(
                            "  {:<14} | {:>+7.2}% | {:>6.2} | {:>6.3} | {:>6.2}% | {:>5.2} | {:>6} | {:>+9.2}",
                            label,
                            rep.total_return_pct,
                            rep.sharpe_ratio,
                            rep.deflated_sharpe_ratio,
                            rep.max_drawdown_pct,
                            rep.profit_factor,
                            rep.total_trades,
                            rep.s4_attribution_usdc
                        );
                    }
                    println!(
                        "Carry Delta : Sharpe {:+.2} | Return {:+.2}% | MaxDD {:+.2}%",
                        cmp.carry_delta_sharpe,
                        cmp.carry_delta_return_pct,
                        cmp.carry_delta_max_dd_pct
                    );
                }
            }
            BacktestCommandOutcome::BetaModeComparison(cmp) => {
                if cli.json {
                    println!("{}", serde_json::to_string_pretty(&cmp)?);
                } else {
                    println!(
                        "AEGIS QUANT v{} // BETA NEUTRALIZATION MODE COMPARISON (src={})",
                        PLATFORM_VERSION,
                        source.as_str()
                    );
                    println!(
                        "  {:<20} | {:>8} | {:>6} | {:>7} | {:>6} | {:>7} | {:>5} | {:>5} | {:>6} | {:>9} | {:>9}",
                        "Beta Mode", "Ret(%)", "Sharpe", "Sortino", "DSR", "MaxDD%", "PF", "WR%", "Trades", "Long$", "Short$"
                    );
                    for (label, rep) in [
                        ("subspace_projection", &cmp.subspace_projection),
                        ("btc_hedge_leg", &cmp.btc_hedge_leg),
                        ("beta_tilt", &cmp.beta_tilt),
                    ] {
                        println!(
                            "  {:<20} | {:>+7.2}% | {:>6.2} | {:>7.2} | {:>6.3} | {:>6.2}% | {:>5.2} | {:>4.1}% | {:>6} | {:>+9.2} | {:>+9.2}",
                            label,
                            rep.total_return_pct,
                            rep.sharpe_ratio,
                            rep.sortino_ratio,
                            rep.deflated_sharpe_ratio,
                            rep.max_drawdown_pct,
                            rep.profit_factor,
                            rep.win_rate_pct,
                            rep.total_trades,
                            rep.long_pnl_usdc,
                            rep.short_pnl_usdc
                        );
                    }
                }
            }
        }
        return Ok(());
    }

    if let Some(Commands::Config { ref action }) = cli.command {
        match action {
            ConfigCommand::SyncRoadmap { dry_run, apply } => {
                validate_sync_roadmap_flags(*dry_run, *apply)?;
            }
            ConfigCommand::ApplyProfile {
                profile,
                dry_run,
                apply,
            } => {
                validate_sync_roadmap_flags(*dry_run, *apply)?;
                StrategyProfile::parse_strict(profile)?;
            }
        }
    }

    let anchor_clone = cli.db.clone();
    let db = tokio::task::spawn_blocking(move || {
        DatabaseManager::connect(anchor_clone.as_deref(), None)
    })
    .await??;

    match cli.command.clone().unwrap_or(Commands::Run) {
        Commands::Db { .. } | Commands::Backtest { .. } => Ok(()),

        Commands::Config { action } => match action {
            ConfigCommand::SyncRoadmap { dry_run, apply } => {
                validate_sync_roadmap_flags(dry_run, apply)?;
                let db_clone = db.clone();
                let report = tokio::task::spawn_blocking(move || {
                    execute_sync_roadmap_command(&db_clone, dry_run, apply)
                })
                .await??;
                print_sync_roadmap_report(&report, cli.json)
            }
            ConfigCommand::ApplyProfile {
                profile,
                dry_run,
                apply,
            } => {
                validate_sync_roadmap_flags(dry_run, apply)?;
                StrategyProfile::parse_strict(&profile)?;
                let db_clone = db.clone();
                let report = tokio::task::spawn_blocking(move || {
                    execute_apply_profile_command(&db_clone, &profile, dry_run, apply)
                })
                .await??;
                print_apply_profile_report(&report, cli.json)
            }
        },

        Commands::Cutover { close_legacy } => {
            let db_clone = db.clone();
            let report = tokio::task::spawn_blocking(move || -> Result<_> {
                db_clone.init_schema()?;
                let engine = ExecutionEngine::new(db_clone);
                engine.run_cutover_reconciliation(close_legacy)
            })
            .await??;

            if cli.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "AEGIS QUANT v{} // CUTOVER RECONCILIATION COMPLETE",
                    PLATFORM_VERSION
                );
                println!(
                    "Exchange Perps Seeded : {} (Core: {} | Event: {} | Priority: {})",
                    report.market_scan.total_assets_upserted,
                    report.market_scan.core_eligible_count,
                    report.market_scan.event_eligible_count,
                    report.market_scan.priority_watched_count
                );
                println!(
                    "Legacy Orders/Pos     : Cancelled {} stale orders | Closed {} / Adopted {} positions",
                    report.reconcile.stale_orders_cancelled,
                    report.reconcile.legacy_positions_closed,
                    report.reconcile.legacy_positions_adopted
                );
                println!(
                    "Signals & Equity      : {} sleeve signals evaluated | Equity=${:.2} USDC | Alert={}",
                    report.signals_evaluated,
                    report.snapshot.total_equity_usdc,
                    report.alert_status
                );
            }
            Ok(())
        }

        Commands::Alert { test, digest } => {
            let db_clone = db.clone();
            let outcome =
                tokio::task::spawn_blocking(move || execute_alert_command(&db_clone, test, digest))
                    .await??;
            print_alert_outcome(&outcome, cli.json)
        }

        Commands::Status => {
            let db_clone = db.clone();
            let (health, dash) = tokio::task::spawn_blocking(move || -> Result<_> {
                let health = build_health_payload(&db_clone)?;
                let dash = build_dashboard_payload(&db_clone)?;
                Ok((health, dash))
            })
            .await??;

            let out = json!({
                "health": health,
                "snapshot": dash.snapshot,
                "counts": {
                    "v_assets_held": dash.v_assets_held.len(),
                    "v_assets_ordered": dash.v_assets_ordered.len(),
                    "v_assets_in_cooldown": dash.v_assets_in_cooldown.len(),
                    "v_assets_sleeve_s1": dash.v_assets_sleeve_s1.len(),
                    "v_assets_sleeve_s2": dash.v_assets_sleeve_s2.len(),
                    "v_assets_sleeve_s3": dash.v_assets_sleeve_s3.len(),
                    "v_assets_sleeve_s4": dash.v_assets_sleeve_s4.len(),
                    "v_priority_watchlist": dash.v_priority_watchlist.len(),
                    "exchange_assets": dash.exchange_assets.len(),
                }
            });
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!(
                    "AEGIS QUANT v{} // STATUS: {} ({} | Mode={} | RunMode={} | Tier={} {:.2}x)",
                    PLATFORM_VERSION,
                    health.status.to_uppercase(),
                    health.mariadb_version,
                    health.execution_mode,
                    health.trading_run_mode,
                    health.risk_tier.to_uppercase(),
                    health.target_leverage_multiplier
                );
                println!(
                    "Equity: ${:.2} | Avail Cash: ${:.2} | Reserved (WORKING): ${:.2} ({}) | Committed (OPEN): ${:.2} ({}L/{}S)",
                    dash.snapshot.total_equity_usdc,
                    dash.snapshot.available_cash_usdc,
                    dash.snapshot.reserved_order_cash_usdc,
                    dash.v_assets_ordered.len(),
                    dash.snapshot.committed_notional_usdc,
                    dash.snapshot.open_long_count,
                    dash.snapshot.open_short_count
                );
                println!(
                    "Views : Held={} | Ordered={} | Cooldown={} | S1={} | S2={} | S3={} | S4={} | PriorityWatch={} | Perps={}",
                    dash.v_assets_held.len(),
                    dash.v_assets_ordered.len(),
                    dash.v_assets_in_cooldown.len(),
                    dash.v_assets_sleeve_s1.len(),
                    dash.v_assets_sleeve_s2.len(),
                    dash.v_assets_sleeve_s3.len(),
                    dash.v_assets_sleeve_s4.len(),
                    dash.v_priority_watchlist.len(),
                    dash.exchange_assets.len()
                );
            }
            Ok(())
        }

        Commands::Run => run_daemon_subcommand(&cli, db).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aegis_db::is_encrypted_value;
    use std::io::Cursor;

    #[test]
    fn test_cli_v2_subcommands_and_flags_parsing() {
        let cli_run = Cli::try_parse_from([
            "aegis-quant",
            "--host",
            "0.0.0.0",
            "--port",
            "8000",
            "--allow-remote-bind",
        ])
        .unwrap();
        assert_eq!(cli_run.host, "0.0.0.0");
        assert_eq!(cli_run.port, 8000);
        assert!(cli_run.allow_remote_bind);

        let cli_db = Cli::try_parse_from([
            "aegis-quant",
            "db",
            "--init",
            "--migrate",
            "--prune",
            "--migrate-legacy-key",
            "--confirm-destructive-reset",
        ])
        .unwrap();
        assert!(matches!(
            cli_db.command,
            Some(Commands::Db {
                init: true,
                migrate: true,
                prune: true,
                migrate_legacy_key: true,
                confirm_destructive_reset: true,
                ..
            })
        ));

        let cli_cutover = Cli::try_parse_from(["aegis-quant", "cutover"]).unwrap();
        assert!(matches!(
            cli_cutover.command,
            Some(Commands::Cutover {
                close_legacy: false
            })
        ));

        let cli_alert = Cli::try_parse_from(["aegis-quant", "alert", "--test"]).unwrap();
        assert!(matches!(
            cli_alert.command,
            Some(Commands::Alert {
                test: true,
                digest: false
            })
        ));

        let cli_alert_digest = Cli::try_parse_from(["aegis-quant", "alert", "--digest"]).unwrap();
        assert!(matches!(
            cli_alert_digest.command,
            Some(Commands::Alert {
                test: false,
                digest: true
            })
        ));
        assert!(validate_alert_flags(false, false).is_ok());
        assert!(validate_alert_flags(true, false).is_ok());
        assert!(validate_alert_flags(false, true).is_ok());
        assert!(matches!(
            validate_alert_flags(true, true),
            Err(AegisError::Validation(_))
        ));

        let cli_bt_default =
            Cli::try_parse_from(["aegis-quant", "backtest", "--days", "45"]).unwrap();
        assert!(matches!(
            cli_bt_default.command,
            Some(Commands::Backtest {
                days: 45,
                source: BacktestSource::Synthetic,
                timeframe: BacktestTimeframe::H4,
                max_assets: 30,
                warmup_bars: 72,
                risk_tier: None,
                equity: None,
                profit_gate: None,
                max_open_positions: None,
                min_entry_interval_sec: None,
                stagnation_hours: None,
                risk_per_trade_pct: None,
                save_dataset: None,
                load_dataset: None,
                eval_start_ms: None,
                eval_end_ms: None,
                walk_forward_folds: None,
                train_days: 14,
                test_days: 7,
                sensitivity_grid: false,
                regime_budget_mult: None,
                exit_confirm_bars: None,
                suppress_flips: None,
                net_exposure_cap: None,
                maker_first_entries: None,
                funding_timing: None,
                max_entries_per_bar: None,
                chop_exit_counter_breadth: None,
                chop_short_exit_breadth: None,
                regime_confirm_bars: None,
                max_entry_72h_ext: None,
                cost_stress_suite: false,
                capacity_curve: false,
                compare_carry: false,
                beta_mode: None,
                compare_beta_modes: false,
                trials: 1,
                fee_tier: None,
                maker_rebate_bps: None,
                maker_volume_share_pct: None,
                s1_horizon_mode: None,
                corr_cluster_threshold: None,
                corr_cluster_max_same_side: None,
                carry_min_pair_corr: None,
                enable_corr_cluster_div: None,
                profile: None,
                enable_hip3_xyz: None,
                tradfi_signal_mode: None,
                s5_tradfi_budget: None,
                s1_budget: None,
                max_gross_leverage: None,
                tradfi_min_oi: None,
                tradfi_max_positions: None,
                core_min_oi: None,
                breakeven_max_pct: None,
                chop_profit_lock: None,
                chop_lock_mfe_pct: None,
                chop_lock_pullback: None,
                signal_first_catastrophe_stop: None,
                catastrophe_stop_pct: None,
            })
        ));

        let cli_bt_db = Cli::try_parse_from([
            "aegis-quant",
            "backtest",
            "--source",
            "db",
            "--timeframe",
            "1h",
        ])
        .unwrap();
        assert!(matches!(
            cli_bt_db.command,
            Some(Commands::Backtest {
                days: 730,
                source: BacktestSource::Db,
                timeframe: BacktestTimeframe::H1,
                fee_tier: None,
                maker_rebate_bps: None,
                maker_volume_share_pct: None,
                ..
            })
        ));

        let cli_bt_mainnet = Cli::try_parse_from([
            "aegis-quant",
            "backtest",
            "--source",
            "mainnet",
            "--days",
            "7",
            "--timeframe",
            "4h",
            "--max-assets",
            "42",
            "--warmup-bars",
            "72",
            "--risk-tier",
            "standard",
            "--equity",
            "25000",
            "--profit-gate",
            "true",
            "--max-open-positions",
            "10",
            "--min-entry-interval-sec",
            "0",
            "--stagnation-hours",
            "12.5",
            "--risk-per-trade-pct",
            "0.015",
            "--save-dataset",
            "/tmp/ds.json",
            "--load-dataset",
            "/tmp/ds_in.json",
            "--eval-start-ms",
            "1700000000000",
            "--eval-end-ms",
            "1700604800000",
            "--walk-forward-folds",
            "3",
            "--train-days",
            "21",
            "--test-days",
            "5",
            "--regime-budget-mult",
            "--exit-confirm-bars",
            "2",
            "--suppress-flips",
            "true",
            "--net-exposure-cap",
            "0.60",
            "--maker-first-entries",
            "true",
            "--funding-timing",
            "--max-entries-per-bar",
            "4",
            "--fee-tier",
            "platinum",
            "--maker-rebate-bps",
            "0.25",
            "--maker-volume-share-pct",
            "3.0",
            "--s1-horizon-mode",
            "medium",
            "--corr-cluster-threshold",
            "0.75",
            "--corr-cluster-max-same-side",
            "2",
            "--carry-min-pair-corr",
            "0.65",
            "--enable-corr-cluster-div",
            "--profile",
            "v3-meds1-with-xyz",
            "--enable-hip3-xyz",
            "--tradfi-signal-mode",
            "trend_carry",
            "--s5-tradfi-budget",
            "0.15",
            "--s1-budget",
            "0.85",
            "--max-gross-leverage",
            "1.15",
            "--tradfi-min-oi",
            "250000",
            "--tradfi-max-positions",
            "5",
            "--core-min-oi",
            "5000000",
            "--breakeven-max-pct",
            "0.15",
            "--chop-profit-lock",
            "--chop-lock-mfe-pct",
            "0.12",
            "--chop-lock-pullback",
            "0.35",
            "--signal-first-catastrophe-stop",
            "true",
            "--catastrophe-stop-pct",
            "0.30",
        ])
        .unwrap();
        match cli_bt_mainnet.command {
            Some(Commands::Backtest {
                days,
                source,
                timeframe,
                max_assets,
                warmup_bars,
                risk_tier,
                equity,
                profit_gate,
                max_open_positions,
                min_entry_interval_sec,
                stagnation_hours,
                risk_per_trade_pct,
                save_dataset,
                load_dataset,
                eval_start_ms,
                eval_end_ms,
                walk_forward_folds,
                train_days,
                test_days,
                sensitivity_grid,
                regime_budget_mult,
                exit_confirm_bars,
                suppress_flips,
                net_exposure_cap,
                maker_first_entries,
                funding_timing,
                max_entries_per_bar,
                chop_exit_counter_breadth: _,
                chop_short_exit_breadth: _,
                regime_confirm_bars: _,
                max_entry_72h_ext: _,
                cost_stress_suite: _,
                capacity_curve: _,
                compare_carry: _,
                beta_mode: _,
                compare_beta_modes: _,
                trials: _,
                fee_tier,
                maker_rebate_bps,
                maker_volume_share_pct,
                s1_horizon_mode,
                corr_cluster_threshold,
                corr_cluster_max_same_side,
                carry_min_pair_corr,
                enable_corr_cluster_div,
                profile,
                enable_hip3_xyz,
                tradfi_signal_mode,
                s5_tradfi_budget,
                s1_budget,
                max_gross_leverage,
                tradfi_min_oi,
                tradfi_max_positions,
                core_min_oi,
                breakeven_max_pct,
                chop_profit_lock,
                chop_lock_mfe_pct,
                chop_lock_pullback,
                signal_first_catastrophe_stop,
                catastrophe_stop_pct,
            }) => {
                assert_eq!(s1_horizon_mode.as_deref(), Some("medium"));
                assert_eq!(corr_cluster_threshold, Some(0.75));
                assert_eq!(corr_cluster_max_same_side, Some(2));
                assert_eq!(carry_min_pair_corr, Some(0.65));
                assert_eq!(enable_corr_cluster_div, Some(true));
                assert_eq!(profile.as_deref(), Some("v3-meds1-with-xyz"));
                assert_eq!(enable_hip3_xyz, Some(true));
                assert_eq!(tradfi_signal_mode.as_deref(), Some("trend_carry"));
                assert_eq!(s5_tradfi_budget, Some(0.15));
                assert_eq!(s1_budget, Some(0.85));
                assert_eq!(max_gross_leverage, Some(1.15));
                assert_eq!(tradfi_min_oi, Some(250_000.0));
                assert_eq!(tradfi_max_positions, Some(5));
                assert_eq!(core_min_oi, Some(5_000_000.0));
                assert_eq!(breakeven_max_pct, Some(0.15));
                assert_eq!(chop_profit_lock, Some(true));
                assert_eq!(chop_lock_mfe_pct, Some(0.12));
                assert_eq!(chop_lock_pullback, Some(0.35));
                assert_eq!(signal_first_catastrophe_stop, Some(true));
                assert_eq!(catastrophe_stop_pct, Some(0.30));
                assert_eq!(days, 7);
                assert_eq!(source, BacktestSource::Mainnet);
                assert_eq!(timeframe, BacktestTimeframe::H4);
                assert_eq!(max_assets, 42);
                assert_eq!(warmup_bars, 72);
                assert_eq!(risk_tier.as_deref(), Some("standard"));
                assert_eq!(equity, Some(25_000.0));
                assert_eq!(profit_gate, Some(true));
                assert_eq!(max_open_positions, Some(10));
                assert_eq!(min_entry_interval_sec, Some(0));
                assert_eq!(stagnation_hours, Some(12.5));
                assert_eq!(risk_per_trade_pct, Some(0.015));
                assert_eq!(save_dataset, Some(PathBuf::from("/tmp/ds.json")));
                assert_eq!(load_dataset, Some(PathBuf::from("/tmp/ds_in.json")));
                assert_eq!(eval_start_ms, Some(1_700_000_000_000));
                assert_eq!(eval_end_ms, Some(1_700_604_800_000));
                assert_eq!(walk_forward_folds, Some(3));
                assert_eq!(train_days, 21);
                assert_eq!(test_days, 5);
                assert!(!sensitivity_grid);
                assert_eq!(regime_budget_mult, Some(true));
                assert_eq!(exit_confirm_bars, Some(2));
                assert_eq!(suppress_flips, Some(true));
                assert_eq!(net_exposure_cap, Some(0.60));
                assert_eq!(maker_first_entries, Some(true));
                assert_eq!(funding_timing, Some(true));
                assert_eq!(max_entries_per_bar, Some(4));
                assert_eq!(fee_tier.as_deref(), Some("platinum"));
                assert_eq!(maker_rebate_bps, Some(0.25));
                assert_eq!(maker_volume_share_pct, Some(3.0));
            }
            _ => panic!("expected Backtest command"),
        }

        let cli_bt_grid = Cli::try_parse_from([
            "aegis-quant",
            "backtest",
            "--sensitivity-grid",
            "--regime-budget-mult",
            "false",
            "--enable-hip3-xyz",
            "false",
        ])
        .unwrap();
        assert!(matches!(
            cli_bt_grid.command,
            Some(Commands::Backtest {
                sensitivity_grid: true,
                regime_budget_mult: Some(false),
                enable_hip3_xyz: Some(false),
                ..
            })
        ));

        assert!(Cli::try_parse_from([
            "aegis-quant",
            "backtest",
            "--source",
            "db",
            "--timeframe",
            "5m",
        ])
        .is_err());

        let cli_status = Cli::try_parse_from(["aegis-quant", "status", "--json"]).unwrap();
        assert!(cli_status.json);
        assert!(matches!(cli_status.command, Some(Commands::Status)));
    }

    #[test]
    fn test_backtest_cli_overrides_validation_and_config_propagation() {
        let base_opts = || BacktestRunOptions {
            days: 14,
            source: BacktestSource::Synthetic,
            timeframe: BacktestTimeframe::H4,
            max_assets: 42,
            warmup_bars: 72,
            risk_tier: None,
            equity: None,
            profit_gate: None,
            max_open_positions: None,
            min_entry_interval_sec: None,
            stagnation_hours: None,
            risk_per_trade_pct: None,
            save_dataset: None,
            load_dataset: None,
            eval_start_ms: None,
            eval_end_ms: None,
            walk_forward_folds: None,
            train_days: 14,
            test_days: 7,
            sensitivity_grid: false,
            regime_budget_mult: None,
            exit_confirm_bars: None,
            suppress_flips: None,
            net_exposure_cap: None,
            maker_first_entries: None,
            funding_timing: None,
            max_entries_per_bar: None,
            chop_exit_counter_breadth: None,
            chop_short_exit_breadth: None,
            regime_confirm_bars: None,
            max_entry_72h_ext: None,
            cost_stress_suite: false,
            capacity_curve: false,
            compare_carry: false,
            beta_mode: None,
            compare_beta_modes: false,
            trials: 1,
            fee_tier: None,
            maker_rebate_bps: None,
            maker_volume_share_pct: None,
            s1_horizon_mode: None,
            corr_cluster_threshold: None,
            corr_cluster_max_same_side: None,
            carry_min_pair_corr: None,
            enable_corr_cluster_div: None,
            profile: None,
            enable_hip3_xyz: None,
            tradfi_signal_mode: None,
            s5_tradfi_budget: None,
            s1_budget: None,
            max_gross_leverage: None,
            tradfi_min_oi: None,
            tradfi_max_positions: None,
            core_min_oi: None,
            breakeven_max_pct: None,
            chop_profit_lock: None,
            chop_lock_mfe_pct: None,
            chop_lock_pullback: None,
            signal_first_catastrophe_stop: None,
            catastrophe_stop_pct: None,
        };

        let mut cfg = ConfigMap::from_defaults();
        let mut valid_opts = base_opts();
        valid_opts.warmup_bars = 480;
        valid_opts.max_open_positions = Some(10);
        valid_opts.min_entry_interval_sec = Some(0);
        valid_opts.stagnation_hours = Some(12.5);
        valid_opts.risk_per_trade_pct = Some(0.015);
        valid_opts.regime_budget_mult = Some(true);
        valid_opts.exit_confirm_bars = Some(3);
        valid_opts.suppress_flips = Some(true);
        valid_opts.net_exposure_cap = Some(0.55);
        valid_opts.maker_first_entries = Some(true);
        valid_opts.funding_timing = Some(true);
        valid_opts.max_entries_per_bar = Some(2);
        valid_opts.chop_exit_counter_breadth = Some(true);
        valid_opts.chop_short_exit_breadth = Some(0.58);
        valid_opts.regime_confirm_bars = Some(2);
        valid_opts.max_entry_72h_ext = Some(0.12);
        valid_opts.fee_tier = Some("GOLD".to_string());
        valid_opts.maker_rebate_bps = Some(0.2);
        valid_opts.maker_volume_share_pct = Some(1.5);
        valid_opts.s1_horizon_mode = Some("MEDIUM".to_string());
        valid_opts.corr_cluster_threshold = Some(0.75);
        valid_opts.corr_cluster_max_same_side = Some(2);
        valid_opts.carry_min_pair_corr = Some(0.65);
        valid_opts.enable_corr_cluster_div = Some(true);
        valid_opts.enable_hip3_xyz = Some(true);
        apply_backtest_config_overrides(&mut cfg, &valid_opts).unwrap();
        assert_eq!(cfg.get_str("s1_momentum_horizon_mode", ""), "medium");
        assert!((cfg.get_f64("corr_cluster_max_corr_threshold", -1.0) - 0.75).abs() < 1e-9);
        assert_eq!(cfg.get_usize("corr_cluster_max_same_side", 0), 2);
        assert!((cfg.get_f64("carry_min_pair_correlation", -1.0) - 0.65).abs() < 1e-9);
        assert!(cfg.get_bool("enable_correlation_cluster_diversification", false));
        assert!(cfg.get_bool("enable_hip3_xyz_tradfi", false));
        assert_eq!(cfg.get_str("fee_tier", ""), "gold");
        assert!((cfg.get_f64("maker_fee_bps", -1.0) - 0.4).abs() < 1e-9);
        assert!((cfg.get_f64("taker_fee_bps", -1.0) - 3.0).abs() < 1e-9);
        assert!((cfg.get_f64("maker_rebate_bps", -1.0) - 0.2).abs() < 1e-9);
        assert!((cfg.get_f64("backtest_maker_volume_share_pct", -1.0) - 1.5).abs() < 1e-9);
        assert_eq!(cfg.get_i64("backtest_warmup_bars", 0), 480);
        assert_eq!(cfg.get_usize("max_open_positions", 0), 10);
        assert_eq!(cfg.get_i64("min_entry_interval_sec", -1), 0);
        assert!((cfg.get_f64("stagnation_time_stop_hours", -1.0) - 12.5).abs() < 1e-9);
        assert!((cfg.get_f64("risk_per_trade_equity_pct", -1.0) - 0.015).abs() < 1e-9);
        assert!(cfg.get_bool("enable_regime_budget_multipliers", false));
        assert_eq!(cfg.get_i64("signal_exit_confirm_bars", 0), 3);
        assert!(cfg.get_bool("suppress_direct_flips", false));
        assert!((cfg.get_f64("max_net_exposure_ratio_of_gross", -1.0) - 0.55).abs() < 1e-9);
        assert!(cfg.get_bool("maker_first_low_urgency_entries", false));
        assert!(cfg.get_bool("funding_entry_timing_enabled", false));
        assert_eq!(cfg.get_usize("max_entries_per_bar", 0), 2);
        assert!(cfg.get_bool("chop_exit_counter_breadth_directional", false));
        assert!((cfg.get_f64("chop_directional_short_exit_breadth", -1.0) - 0.58).abs() < 1e-9);
        assert_eq!(cfg.get_i64("regime_entry_confirm_bars", 0), 2);
        assert!((cfg.get_f64("max_entry_72h_extension_pct", -1.0) - 0.12).abs() < 1e-9);

        let bt = BacktestEngine::from_config_map(&cfg, 14);
        assert_eq!(bt.config.warmup_bars, 480);
        assert_eq!(bt.config.max_open_positions, 10);
        assert_eq!(bt.config.min_entry_interval_sec, 0);
        assert!((bt.config.risk_limits.stagnation_time_stop_hours - 12.5).abs() < 1e-9);
        assert!((bt.config.risk_limits.risk_per_trade_equity_pct - 0.015).abs() < 1e-9);
        assert!(bt.config.maker_first_low_urgency_entries);
        assert!(bt.config.funding_entry_timing_enabled);
        assert_eq!(bt.config.max_entries_per_bar, 2);
        assert_eq!(bt.config.fee_tier, Some(HyperliquidFeeTier::Gold));
        assert!((bt.config.maker_fee_bps - 0.4).abs() < 1e-9);
        assert!((bt.config.taker_fee_bps - 3.0).abs() < 1e-9);
        assert!((bt.config.effective_maker_rebate_bps() - 0.2).abs() < 1e-9);
        assert!((bt.config.effective_maker_fee_bps() - 0.2).abs() < 1e-9);

        // Volume-share fallback applies when explicit maker_rebate_bps is not provided
        let mut share_cfg = ConfigMap::from_defaults();
        let share_opts = BacktestRunOptions {
            fee_tier: Some("platinum".to_string()),
            maker_volume_share_pct: Some(3.0),
            ..base_opts()
        };
        apply_backtest_config_overrides(&mut share_cfg, &share_opts).unwrap();
        let share_bt = BacktestEngine::from_config_map(&share_cfg, 14);
        assert_eq!(share_bt.config.fee_tier, Some(HyperliquidFeeTier::Platinum));
        assert!((share_bt.config.effective_maker_rebate_bps() - 0.3).abs() < 1e-9);
        assert!((share_bt.config.effective_maker_fee_bps() - (-0.3)).abs() < 1e-9);

        // Tier-sync verification: Conservative -> 0.4% risk_per_trade & 0.15 max_single_asset_weight;
        // Standard -> 0.6% & 0.15; Aggressive -> 0.8% & 0.20; Extreme -> 1.0% & 0.25;
        // Explicit --risk-per-trade-pct must NOT be overwritten by --risk-tier sync.
        for (tier_name, exp_risk, exp_max_w) in [
            ("conservative", 0.004, 0.15),
            ("standard", 0.006, 0.15),
            ("aggressive", 0.008, 0.20),
            ("extreme", 0.010, 0.25),
        ] {
            let mut tc = ConfigMap::from_defaults();
            let topts = BacktestRunOptions {
                risk_tier: Some(tier_name.to_string()),
                ..base_opts()
            };
            apply_backtest_config_overrides(&mut tc, &topts).unwrap();
            assert!(
                (tc.get_f64("risk_per_trade_equity_pct", -1.0) - exp_risk).abs() < 1e-9,
                "tier {tier_name} risk sync mismatch"
            );
            assert!(
                (tc.get_f64("max_single_asset_weight", -1.0) - exp_max_w).abs() < 1e-9,
                "tier {tier_name} max_single_asset_weight sync mismatch"
            );
        }
        let mut override_tc = ConfigMap::from_defaults();
        let override_opts = BacktestRunOptions {
            risk_tier: Some("conservative".to_string()),
            risk_per_trade_pct: Some(0.018),
            ..base_opts()
        };
        apply_backtest_config_overrides(&mut override_tc, &override_opts).unwrap();
        assert!((override_tc.get_f64("risk_per_trade_equity_pct", -1.0) - 0.018).abs() < 1e-9);
        assert!((override_tc.get_f64("max_single_asset_weight", -1.0) - 0.15).abs() < 1e-9);

        // Boundary valid checks
        for (opts, exp_warmup, exp_stag) in [
            (
                BacktestRunOptions {
                    warmup_bars: 1,
                    max_open_positions: Some(1),
                    min_entry_interval_sec: Some(0),
                    stagnation_hours: Some(0.0),
                    risk_per_trade_pct: Some(0.0),
                    exit_confirm_bars: Some(1),
                    net_exposure_cap: Some(0.10),
                    max_entries_per_bar: Some(0),
                    ..base_opts()
                },
                1,
                0.0,
            ),
            (
                BacktestRunOptions {
                    warmup_bars: 500,
                    max_open_positions: Some(100),
                    min_entry_interval_sec: Some(86_400),
                    stagnation_hours: Some(168.0),
                    risk_per_trade_pct: Some(0.05),
                    exit_confirm_bars: Some(5),
                    net_exposure_cap: Some(1.0),
                    max_entries_per_bar: Some(100),
                    ..base_opts()
                },
                500,
                168.0,
            ),
        ] {
            let mut c = ConfigMap::from_defaults();
            assert!(apply_backtest_config_overrides(&mut c, &opts).is_ok());
            let bt_bound = BacktestEngine::from_config_map(&c, 14);
            assert_eq!(bt_bound.config.warmup_bars, exp_warmup);
            assert!(
                (bt_bound.config.risk_limits.stagnation_time_stop_hours - exp_stag).abs() < 1e-9
            );
        }

        // Out-of-range / non-finite / incompatible validation errors
        let invalid_cases = [
            BacktestRunOptions {
                warmup_bars: 0,
                ..base_opts()
            },
            BacktestRunOptions {
                warmup_bars: 501,
                ..base_opts()
            },
            BacktestRunOptions {
                max_open_positions: Some(0),
                ..base_opts()
            },
            BacktestRunOptions {
                max_open_positions: Some(101),
                ..base_opts()
            },
            BacktestRunOptions {
                min_entry_interval_sec: Some(-1),
                ..base_opts()
            },
            BacktestRunOptions {
                min_entry_interval_sec: Some(86_401),
                ..base_opts()
            },
            BacktestRunOptions {
                stagnation_hours: Some(-0.1),
                ..base_opts()
            },
            BacktestRunOptions {
                stagnation_hours: Some(168.1),
                ..base_opts()
            },
            BacktestRunOptions {
                stagnation_hours: Some(f64::NAN),
                ..base_opts()
            },
            BacktestRunOptions {
                stagnation_hours: Some(f64::INFINITY),
                ..base_opts()
            },
            BacktestRunOptions {
                risk_per_trade_pct: Some(-0.001),
                ..base_opts()
            },
            BacktestRunOptions {
                risk_per_trade_pct: Some(0.051),
                ..base_opts()
            },
            BacktestRunOptions {
                risk_per_trade_pct: Some(f64::NAN),
                ..base_opts()
            },
            BacktestRunOptions {
                risk_per_trade_pct: Some(f64::NEG_INFINITY),
                ..base_opts()
            },
            BacktestRunOptions {
                exit_confirm_bars: Some(0),
                ..base_opts()
            },
            BacktestRunOptions {
                exit_confirm_bars: Some(6),
                ..base_opts()
            },
            BacktestRunOptions {
                net_exposure_cap: Some(0.09),
                ..base_opts()
            },
            BacktestRunOptions {
                net_exposure_cap: Some(1.01),
                ..base_opts()
            },
            BacktestRunOptions {
                net_exposure_cap: Some(f64::NAN),
                ..base_opts()
            },
            BacktestRunOptions {
                max_entries_per_bar: Some(101),
                ..base_opts()
            },
            BacktestRunOptions {
                eval_start_ms: Some(2_000),
                eval_end_ms: Some(2_000),
                ..base_opts()
            },
            BacktestRunOptions {
                sensitivity_grid: true,
                walk_forward_folds: Some(2),
                ..base_opts()
            },
            BacktestRunOptions {
                walk_forward_folds: Some(0),
                ..base_opts()
            },
            BacktestRunOptions {
                chop_short_exit_breadth: Some(0.44),
                ..base_opts()
            },
            BacktestRunOptions {
                chop_short_exit_breadth: Some(0.96),
                ..base_opts()
            },
            BacktestRunOptions {
                regime_confirm_bars: Some(0),
                ..base_opts()
            },
            BacktestRunOptions {
                regime_confirm_bars: Some(7),
                ..base_opts()
            },
            BacktestRunOptions {
                max_entry_72h_ext: Some(-0.01),
                ..base_opts()
            },
            BacktestRunOptions {
                max_entry_72h_ext: Some(0.51),
                ..base_opts()
            },
            BacktestRunOptions {
                fee_tier: Some("titanium".to_string()),
                ..base_opts()
            },
            BacktestRunOptions {
                fee_tier: Some("custom".to_string()),
                ..base_opts()
            },
            BacktestRunOptions {
                maker_rebate_bps: Some(-0.01),
                ..base_opts()
            },
            BacktestRunOptions {
                maker_rebate_bps: Some(1.01),
                ..base_opts()
            },
            BacktestRunOptions {
                maker_rebate_bps: Some(f64::NAN),
                ..base_opts()
            },
            BacktestRunOptions {
                maker_volume_share_pct: Some(-0.1),
                ..base_opts()
            },
            BacktestRunOptions {
                maker_volume_share_pct: Some(100.1),
                ..base_opts()
            },
            BacktestRunOptions {
                maker_volume_share_pct: Some(f64::INFINITY),
                ..base_opts()
            },
            BacktestRunOptions {
                s1_horizon_mode: Some("invalid".to_string()),
                ..base_opts()
            },
            BacktestRunOptions {
                corr_cluster_threshold: Some(1.0),
                ..base_opts()
            },
            BacktestRunOptions {
                corr_cluster_max_same_side: Some(0),
                ..base_opts()
            },
            BacktestRunOptions {
                carry_min_pair_corr: Some(0.96),
                ..base_opts()
            },
            BacktestRunOptions {
                profile: Some("nonexistent-profile".to_string()),
                ..base_opts()
            },
        ];
        for opts in invalid_cases {
            let mut c = ConfigMap::from_defaults();
            assert!(matches!(
                apply_backtest_config_overrides(&mut c, &opts),
                Err(AegisError::Validation(_))
            ));
        }

        // End-to-end execution via CLI runner: sensitivity grid + walk-forward folds
        let grid_out = run_backtest_command_with_options(
            None,
            BacktestRunOptions {
                days: 10,
                warmup_bars: 24,
                sensitivity_grid: true,
                ..base_opts()
            },
        )
        .unwrap();
        assert!(matches!(
            grid_out,
            BacktestCommandOutcome::SensitivityGrid(ref g) if g.cells.len() == 9
        ));

        let wf_out = run_backtest_command_with_options(
            None,
            BacktestRunOptions {
                days: 28,
                warmup_bars: 24,
                walk_forward_folds: Some(2),
                train_days: 14,
                test_days: 7,
                ..base_opts()
            },
        )
        .unwrap();
        assert!(matches!(
            wf_out,
            BacktestCommandOutcome::WalkForward(ref w) if w.folds.len() == 2
        ));
    }

    #[test]
    fn test_validate_bind_host_loopback_and_remote() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        assert_eq!(
            validate_bind_host(&db, "127.0.0.1", false).unwrap(),
            "127.0.0.1"
        );
        assert!(validate_bind_host(&db, "0.0.0.0", false).is_err());
        assert_eq!(validate_bind_host(&db, "0.0.0.0", true).unwrap(), "0.0.0.0");
    }

    #[test]
    fn test_r14_h6_db_force_guards_reject_without_init_and_non_tty() {
        // 1. db --force without --init rejected immediately
        let parsed_force_only = Cli::try_parse_from(["aegis-quant", "db", "--force"]).unwrap();
        assert!(matches!(
            parsed_force_only.command,
            Some(Commands::Db {
                init: false,
                force: true,
                ..
            })
        ));
        assert!(matches!(
            validate_db_command_flags(false, true),
            Err(AegisError::Validation(_))
        ));

        // 2. Non-TTY db --init --force on non-ephemeral DB rejected without --confirm-destructive-reset
        let mut empty_in = Cursor::new(b"" as &[u8]);
        assert!(matches!(
            authorize_destructive_reset_with_io(
                "aegis_quant",
                false,
                false,
                false,
                false,
                &mut empty_in,
            ),
            Err(AegisError::SecurityViolation(_))
        ));

        // 3. TTY + --json rejected without --confirm-destructive-reset
        let mut drop_in = Cursor::new(b"DROP aegis_quant\n" as &[u8]);
        assert!(matches!(
            authorize_destructive_reset_with_io(
                "aegis_quant",
                false,
                false,
                true,
                true,
                &mut drop_in,
            ),
            Err(AegisError::SecurityViolation(_))
        ));

        // 4. TTY with mismatched input rejected
        let mut wrong_in = Cursor::new(b"DROP wrong_db\n" as &[u8]);
        assert!(matches!(
            authorize_destructive_reset_with_io(
                "aegis_quant",
                false,
                false,
                true,
                false,
                &mut wrong_in,
            ),
            Err(AegisError::SecurityViolation(_))
        ));

        // 5. Exact TTY confirmation or --confirm-destructive-reset succeeds
        let mut exact_in = Cursor::new(b"DROP aegis_quant\n" as &[u8]);
        assert!(authorize_destructive_reset_with_io(
            "aegis_quant",
            false,
            false,
            true,
            false,
            &mut exact_in,
        )
        .is_ok());
        assert!(authorize_destructive_reset_with_io(
            "aegis_quant",
            false,
            true,
            false,
            false,
            &mut empty_in,
        )
        .is_ok());
    }

    #[test]
    fn test_r14_l19_db_init_provisions_encrypted_web_api_token_and_bare_db_is_read_only() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();

        // Bare db must be strictly read-only and never provision or overwrite web_api_token
        let mut empty_in = Cursor::new(b"" as &[u8]);
        let bare_out = execute_db_command_with_io(
            &db,
            None,
            &DbCommandOptions {
                init: false,
                force: false,
                confirm_destructive_reset: false,
                migrate: false,
                backup: false,
                prune: false,
                migrate_legacy_key: false,
            },
            false,
            false,
            &mut empty_in,
        )
        .unwrap();
        assert!(bare_out.read_only_status);
        assert!(!bare_out.web_api_token_provisioned);
        assert_eq!(db.load_config().unwrap().get_str("web_api_token", ""), "");

        // First db --init provisions random 32-byte Fernet-encrypted web_api_token
        let init_out = execute_db_command_with_io(
            &db,
            None,
            &DbCommandOptions {
                init: true,
                force: false,
                confirm_destructive_reset: false,
                migrate: false,
                backup: false,
                prune: false,
                migrate_legacy_key: false,
            },
            false,
            false,
            &mut empty_in,
        )
        .unwrap();
        assert!(init_out.web_api_token_provisioned);
        let provisioned_tok = init_out.one_time_web_api_token.clone().unwrap();
        assert!(provisioned_tok.len() >= 32);

        let raw_row = db
            .list_system_config_rows()
            .unwrap()
            .into_iter()
            .find(|r| r.config_key == "web_api_token")
            .unwrap();
        assert!(is_encrypted_value(&raw_row.config_value));
        assert_eq!(
            db.load_config().unwrap().get_str("web_api_token", ""),
            provisioned_tok
        );

        // Second db --init preserves existing web_api_token without rotating or printing it
        let second_init = execute_db_command_with_io(
            &db,
            None,
            &DbCommandOptions {
                init: true,
                force: false,
                confirm_destructive_reset: false,
                migrate: false,
                backup: false,
                prune: false,
                migrate_legacy_key: false,
            },
            false,
            false,
            &mut empty_in,
        )
        .unwrap();
        assert!(!second_init.web_api_token_provisioned);
        assert!(second_init.one_time_web_api_token.is_none());
        assert_eq!(
            db.load_config().unwrap().get_str("web_api_token", ""),
            provisioned_tok
        );
    }

    #[test]
    fn test_r14_l19_alert_without_test_is_read_only() {
        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let outcome_empty = execute_alert_command(&db, false, false).unwrap();
        assert!(matches!(
            outcome_empty,
            AlertCommandOutcome::ReadOnlySummary { ref recent, .. } if recent.is_empty()
        ));
        assert!(db.list_recent_alerts(10).unwrap().is_empty());

        db.insert_alert_queue_record(
            "telegram",
            "SYSTEM_TEST",
            "INFO",
            "Stored notice",
            None,
            "DELIVERED",
        )
        .unwrap();

        let outcome_existing = execute_alert_command(&db, false, false).unwrap();
        match outcome_existing {
            AlertCommandOutcome::ReadOnlySummary {
                recent,
                status_counts,
            } => {
                assert_eq!(recent.len(), 1);
                assert_eq!(status_counts.get("DELIVERED").copied(), Some(1));
            }
            AlertCommandOutcome::LiveTest(_) | AlertCommandOutcome::LiveDigest(_) => {
                panic!("alert without --test or --digest must be read-only")
            }
        }
        assert_eq!(db.list_recent_alerts(10).unwrap().len(), 1);
    }

    #[test]
    fn test_r14_m15_backtest_source_db_loads_persisted_bars_and_fails_loudly_when_empty() {
        use aegis_db::{AssetUpsertInput, BarUpsertInput, FundingEventUpsertInput};

        let db = DatabaseManager::new_isolated_test(None).unwrap();
        let empty_err =
            run_backtest_blocking(&db, 10, BacktestSource::Db, BacktestTimeframe::H1).unwrap_err();
        assert!(matches!(empty_err, AegisError::Validation(_)));

        let btc_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "BTC".to_string(),
                asset_index: 0,
                sz_decimals: 4,
                tick_size: 1.0,
                lot_step_size: 0.001,
                max_leverage: 40.0,
                mark_price: 92_000.0,
                mid_price: 92_000.0,
                oracle_price: 92_000.0,
                funding_rate_hourly: 0.00001,
                day_volume_usdc: 50_000_000.0,
                open_interest_usdc: 20_000_000.0,
                prev_day_price: 91_000.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: false,
            })
            .unwrap();
        let eth_id = db
            .upsert_exchange_asset(&AssetUpsertInput {
                raw_symbol_or_coin: "ETH".to_string(),
                asset_index: 1,
                sz_decimals: 3,
                tick_size: 0.1,
                lot_step_size: 0.01,
                max_leverage: 25.0,
                mark_price: 3_200.0,
                mid_price: 3_200.0,
                oracle_price: 3_200.0,
                funding_rate_hourly: 0.00001,
                day_volume_usdc: 35_000_000.0,
                open_interest_usdc: 15_000_000.0,
                prev_day_price: 3_150.0,
                is_core_eligible: true,
                is_event_eligible: true,
                is_priority_watched: false,
            })
            .unwrap();

        let now = now_ms();
        let step_1h = 3_600_000i64;
        let start = now - 48 * step_1h;
        let mut bars = Vec::new();
        for i in 0..45i64 {
            let ts = start + i * step_1h;
            let btc_px = 90_000.0 + (i as f64) * 120.0;
            let eth_px = 3_000.0 + (i as f64) * 8.0;
            bars.push(BarUpsertInput {
                asset_id: btc_id,
                timeframe: "1h".to_string(),
                timestamp_ms: ts,
                open: btc_px,
                high: btc_px * 1.005,
                low: btc_px * 0.995,
                close: btc_px * 1.002,
                volume: 1_500_000.0,
                funding_rate: 0.0,
            });
            bars.push(BarUpsertInput {
                asset_id: eth_id,
                timeframe: "1h".to_string(),
                timestamp_ms: ts,
                open: eth_px,
                high: eth_px * 1.006,
                low: eth_px * 0.994,
                close: eth_px * 1.003,
                volume: 900_000.0,
                funding_rate: 0.0,
            });
        }
        db.upsert_ohlcv_bars(&bars).unwrap();
        db.upsert_funding_events_batch(&[FundingEventUpsertInput {
            asset_id: btc_id,
            coin: "BTC".to_string(),
            event_time_ms: start + 30 * step_1h + 600_000,
            usdc: -1.5,
            remaining_usdc: 0.0,
            position_szi: 0.1,
            funding_rate: 0.00002,
            dedup_key: "cli_bt_test_funding_1".to_string(),
        }])
        .unwrap();

        let report =
            run_backtest_blocking(&db, 10, BacktestSource::Db, BacktestTimeframe::H1).unwrap();
        assert_eq!(report.timeframe, "1h");
        assert!(report.bars_evaluated >= 15);
        assert!(report.days_evaluated >= 1);
    }

    #[test]
    fn test_r14_l9_resolve_legacy_passphrase_key_from_keyfile_and_rotate() {
        let legacy_pass = "legacy-non-base64-passphrase-for-test";
        let legacy_cipher = FernetCipher::from_legacy_sha256_passphrase(legacy_pass).unwrap();
        let old_b64 = legacy_cipher.key_b64().to_string();

        let tmp_dir = std::env::temp_dir().join(format!("aegis_cli_leg_{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let anchor = tmp_dir.join("aegis_quant.db");
        let keyfile = master_key_file_for_db(&anchor);
        std::fs::write(&keyfile, format!("{legacy_pass}\n")).unwrap();

        let mut empty_in = Cursor::new(b"" as &[u8]);
        let resolved_b64 =
            resolve_legacy_passphrase_key_b64(&anchor, false, false, &mut empty_in).unwrap();
        assert_eq!(resolved_b64, old_b64);

        let db = DatabaseManager::new_isolated_test(Some(&old_b64)).unwrap();
        db.set_config_value("web_api_token", "super-secret-token-xyz", None)
            .unwrap();
        let new_b64 = generate_fernet_key();
        let rotated = db.rotate_fernet_master_key(&old_b64, &new_b64).unwrap();
        assert!(rotated >= 1);
        assert_eq!(
            db.load_config().unwrap().get_str("web_api_token", ""),
            "super-secret-token-xyz"
        );
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn test_v22_cli_backtest_flags_and_config_sync_roadmap_parsing() {
        // 1. config sync-roadmap defaults to dry-run (neither flag set), parses --dry-run and --apply
        let cli_default = Cli::try_parse_from(["aegis-quant", "config", "sync-roadmap"]).unwrap();
        assert!(matches!(
            cli_default.command,
            Some(Commands::Config {
                action: ConfigCommand::SyncRoadmap {
                    dry_run: false,
                    apply: false,
                }
            })
        ));
        assert!(!validate_sync_roadmap_flags(false, false).unwrap());
        assert!(!validate_sync_roadmap_flags(true, false).unwrap());
        assert!(validate_sync_roadmap_flags(false, true).unwrap());
        assert!(matches!(
            validate_sync_roadmap_flags(true, true),
            Err(AegisError::Validation(_))
        ));

        let cli_apply =
            Cli::try_parse_from(["aegis-quant", "config", "sync-roadmap", "--apply"]).unwrap();
        assert!(matches!(
            cli_apply.command,
            Some(Commands::Config {
                action: ConfigCommand::SyncRoadmap {
                    dry_run: false,
                    apply: true,
                }
            })
        ));

        // 2. Backtest v2.2 flags: --days 1460, --trials, --beta-mode, and 4 suite modes
        let cli_1460 = Cli::try_parse_from([
            "aegis-quant",
            "backtest",
            "--days",
            "1460",
            "--trials",
            "25",
            "--beta-mode",
            "btc_hedge_leg",
            "--cost-stress-suite",
        ])
        .unwrap();
        assert!(matches!(
            cli_1460.command,
            Some(Commands::Backtest {
                days: 1460,
                trials: 25,
                beta_mode: Some(BacktestBetaMode::BtcHedgeLeg),
                cost_stress_suite: true,
                capacity_curve: false,
                compare_carry: false,
                compare_beta_modes: false,
                ..
            })
        ));

        for (flag, mode_name) in [
            ("subspace_projection", BacktestBetaMode::SubspaceProjection),
            ("btc_hedge_leg", BacktestBetaMode::BtcHedgeLeg),
            ("beta_tilt", BacktestBetaMode::BetaTilt),
        ] {
            let parsed =
                Cli::try_parse_from(["aegis-quant", "backtest", "--beta-mode", flag]).unwrap();
            assert!(matches!(
                parsed.command,
                Some(Commands::Backtest { beta_mode: Some(m), .. }) if m == mode_name
            ));
        }
        assert!(
            Cli::try_parse_from(["aegis-quant", "backtest", "--beta-mode", "unknown_mode"])
                .is_err()
        );

        let cli_cap = Cli::try_parse_from(["aegis-quant", "backtest", "--capacity-curve"]).unwrap();
        assert!(matches!(
            cli_cap.command,
            Some(Commands::Backtest {
                days: 730,
                capacity_curve: true,
                ..
            })
        ));
        let cli_carry =
            Cli::try_parse_from(["aegis-quant", "backtest", "--compare-carry"]).unwrap();
        assert!(matches!(
            cli_carry.command,
            Some(Commands::Backtest {
                compare_carry: true,
                ..
            })
        ));
        let cli_beta_cmp =
            Cli::try_parse_from(["aegis-quant", "backtest", "--compare-beta-modes"]).unwrap();
        assert!(matches!(
            cli_beta_cmp.command,
            Some(Commands::Backtest {
                compare_beta_modes: true,
                ..
            })
        ));

        // 3. Validation bounds (--days 1..=1460, --trials 1..=10000, mutual exclusivity)
        let base = || BacktestRunOptions {
            days: 10,
            source: BacktestSource::Synthetic,
            timeframe: BacktestTimeframe::H4,
            max_assets: 30,
            warmup_bars: 20,
            risk_tier: None,
            equity: None,
            profit_gate: None,
            max_open_positions: None,
            min_entry_interval_sec: None,
            stagnation_hours: None,
            risk_per_trade_pct: None,
            save_dataset: None,
            load_dataset: None,
            eval_start_ms: None,
            eval_end_ms: None,
            walk_forward_folds: None,
            train_days: 14,
            test_days: 7,
            sensitivity_grid: false,
            regime_budget_mult: None,
            exit_confirm_bars: None,
            suppress_flips: None,
            net_exposure_cap: None,
            maker_first_entries: None,
            funding_timing: None,
            max_entries_per_bar: None,
            chop_exit_counter_breadth: None,
            chop_short_exit_breadth: None,
            regime_confirm_bars: None,
            max_entry_72h_ext: None,
            cost_stress_suite: false,
            capacity_curve: false,
            compare_carry: false,
            beta_mode: None,
            compare_beta_modes: false,
            trials: 1,
            fee_tier: None,
            maker_rebate_bps: None,
            maker_volume_share_pct: None,
            s1_horizon_mode: None,
            corr_cluster_threshold: None,
            corr_cluster_max_same_side: None,
            carry_min_pair_corr: None,
            enable_corr_cluster_div: None,
            profile: None,
            enable_hip3_xyz: None,
            tradfi_signal_mode: None,
            s5_tradfi_budget: None,
            s1_budget: None,
            max_gross_leverage: None,
            tradfi_min_oi: None,
            tradfi_max_positions: None,
            core_min_oi: None,
            breakeven_max_pct: None,
            chop_profit_lock: None,
            chop_lock_mfe_pct: None,
            chop_lock_pullback: None,
            signal_first_catastrophe_stop: None,
            catastrophe_stop_pct: None,
        };

        let mut cfg_ok = ConfigMap::from_defaults();
        let ok_1460 = BacktestRunOptions {
            days: 1460,
            trials: 50,
            beta_mode: Some(BacktestBetaMode::BetaTilt),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg_ok, &ok_1460).unwrap();
        assert_eq!(cfg_ok.get_usize("backtest_num_trials", 0), 50);
        assert_eq!(cfg_ok.get_str("beta_neutralization_mode", ""), "beta_tilt");
        assert!(cfg_ok.get_bool("enable_beta_neutralization", false));

        for bad in [
            BacktestRunOptions { days: 0, ..base() },
            BacktestRunOptions {
                days: 1461,
                ..base()
            },
            BacktestRunOptions {
                trials: 0,
                ..base()
            },
            BacktestRunOptions {
                trials: 10_001,
                ..base()
            },
            BacktestRunOptions {
                cost_stress_suite: true,
                compare_carry: true,
                ..base()
            },
            BacktestRunOptions {
                capacity_curve: true,
                compare_beta_modes: true,
                ..base()
            },
        ] {
            let mut c = ConfigMap::from_defaults();
            assert!(matches!(
                apply_backtest_config_overrides(&mut c, &bad),
                Err(AegisError::Validation(_))
            ));
        }

        // 4. End-to-end non-DB execution of all 4 new CLI backtest modes
        let stress_out = run_backtest_command_with_options(
            None,
            BacktestRunOptions {
                cost_stress_suite: true,
                ..base()
            },
        )
        .unwrap();
        assert!(matches!(
            stress_out,
            BacktestCommandOutcome::CostStressSuite(_)
        ));

        let cap_out = run_backtest_command_with_options(
            None,
            BacktestRunOptions {
                capacity_curve: true,
                ..base()
            },
        )
        .unwrap();
        assert!(matches!(
            cap_out,
            BacktestCommandOutcome::CapacityCurve(ref pts) if pts.len() == 5
        ));

        let carry_out = run_backtest_command_with_options(
            None,
            BacktestRunOptions {
                compare_carry: true,
                ..base()
            },
        )
        .unwrap();
        assert!(matches!(
            carry_out,
            BacktestCommandOutcome::CarryComparison(_)
        ));

        let beta_out = run_backtest_command_with_options(
            None,
            BacktestRunOptions {
                compare_beta_modes: true,
                ..base()
            },
        )
        .unwrap();
        assert!(matches!(
            beta_out,
            BacktestCommandOutcome::BetaModeComparison(_)
        ));
    }

    #[test]
    fn test_v22_config_sync_roadmap_key_filter_safety_and_diff() {
        // Every protected key class MUST be strictly skipped even when customized
        let protected_keys = [
            "wallet_address",
            "private_key",
            "telegram_bot_token",
            "telegram_chat_id",
            "telegram_api_base_url",
            "discord_webhook_url",
            "execution_mode",
            "paper_market_data_source",
            "hyperliquid_testnet",
            "hyperliquid_mainnet_url",
            "hyperliquid_testnet_url",
            "hyperliquid_allowed_hosts",
            "hyperliquid_vault_address",
            "vault_role",
            "vault_target_allocation_pct",
            "vault_profit_sweep_threshold_usdc",
            "vault_notes",
            "risk_capital_cap_usdc",
            "risk_capital_cap_updated_at_ms",
            "trading_run_mode",
            "trading_run_mode_reason",
            "trading_run_mode_updated_at_ms",
            "web_api_token",
            "web_bind_host",
            "web_server_port",
            "live_exchange_equity_usdc",
            "live_exchange_margin_used_usdc",
            "live_exchange_maintenance_margin_usdc",
            "live_exchange_spot_usdc",
            "drawdown_high_watermark_usdc",
            "enforce_master_key",
            "platform_version",
        ];
        for k in protected_keys {
            assert!(
                is_sync_roadmap_protected_key(k),
                "Key '{k}' MUST be protected from config sync-roadmap overwrites"
            );
        }

        // Simulate a customized v2.1 DB config with real credentials, live state, and drifted strategy keys
        let mut db_cfg = ConfigMap::from_defaults();
        db_cfg.insert(
            "wallet_address",
            "0x1111111111111111111111111111111111111111",
        );
        db_cfg.insert("private_key", "super_secret_pk");
        db_cfg.insert("telegram_bot_token", "123456:ABC-DEF");
        db_cfg.insert("telegram_chat_id", "-100999888777");
        db_cfg.insert(
            "discord_webhook_url",
            "https://discord.com/api/webhooks/1/2",
        );
        db_cfg.insert("execution_mode", "LIVE");
        db_cfg.insert("paper_market_data_source", "mainnet");
        db_cfg.insert("hyperliquid_testnet", "false");
        db_cfg.insert("vault_role", "operator");
        db_cfg.insert("risk_capital_cap_usdc", "2500.0");
        db_cfg.insert("trading_run_mode", "PAUSED");
        db_cfg.insert("web_api_token", "prod_bearer_token");
        db_cfg.insert("live_exchange_equity_usdc", "14321.50");
        db_cfg.insert("live_exchange_maintenance_margin_usdc", "850.25");
        db_cfg.insert("drawdown_high_watermark_usdc", "15000.0");

        // Drift 4 strategy keys + remove 1 new v2.2 strategy key + use equivalent float format on 1 key
        db_cfg.insert("s1_carry_mom_budget", "0.50");
        db_cfg.insert("s4_carry_budget", "0.05");
        db_cfg.insert("carry_min_spread_bps", "5.0");
        db_cfg.insert("beta_neutralization_mode", "beta_tilt");
        db_cfg.insert("s2_trend_breakout_budget", "0.3500"); // semantically equal to "0.35"
        db_cfg.0.remove("partial_tp_1r_enabled");

        let dry = compute_sync_roadmap_diff(&db_cfg, false);
        assert!(dry.dry_run && !dry.applied);
        assert_eq!(dry.applied_count, 0);
        assert!(dry.protected_keys_skipped >= 20);

        // None of the protected keys may ever appear in changes!
        for change in &dry.changes {
            assert!(
                !is_sync_roadmap_protected_key(&change.key),
                "Protected key '{}' leaked into sync-roadmap diff!",
                change.key
            );
        }

        // Exactly the 4 drifted keys (UPDATE) + 1 missing key (ADD) should appear; "0.3500" must NOT diff!
        let by_key: BTreeMap<&str, &SyncRoadmapDiffItem> =
            dry.changes.iter().map(|c| (c.key.as_str(), c)).collect();
        assert_eq!(by_key.len(), 5, "Unexpected diff keys: {:?}", by_key.keys());
        assert_eq!(by_key["s1_carry_mom_budget"].action, "UPDATE");
        assert_eq!(by_key["s1_carry_mom_budget"].target_value, "0.40");
        assert_eq!(by_key["s4_carry_budget"].target_value, "0.15");
        assert_eq!(by_key["carry_min_spread_bps"].target_value, "0.75");
        assert_eq!(
            by_key["beta_neutralization_mode"].target_value,
            "subspace_projection"
        );
        assert_eq!(by_key["partial_tp_1r_enabled"].action, "ADD");
        assert_eq!(by_key["partial_tp_1r_enabled"].target_value, "true");
        assert!(!by_key.contains_key("s2_trend_breakout_budget"));

        // Verify v2.2.1 defaults stay intact in roadmap sync targets
        db_cfg.insert("risk_tier", "extreme");
        db_cfg.insert("take_profit_atr_mult", "2.8");
        db_cfg.insert("breakeven_trigger_r", "0.40");
        db_cfg.insert("enable_scale_order_entries", "false");
        let app_a = compute_sync_roadmap_diff(&db_cfg, false);
        let app_map: BTreeMap<&str, &str> = app_a
            .changes
            .iter()
            .map(|c| (c.key.as_str(), c.target_value.as_str()))
            .collect();
        assert_eq!(app_map["risk_tier"], "standard");
        assert_eq!(app_map["take_profit_atr_mult"], "3.8");
        assert_eq!(app_map["breakeven_trigger_r"], "0.80");
        assert_eq!(app_map["enable_scale_order_entries"], "true");
    }

    #[test]
    fn test_v30_config_apply_profile_parsing_diff_and_safety() {
        // 1. CLI parsing for config apply-profile (dry-run default, --dry-run, --apply, --json)
        let cli_default = Cli::try_parse_from([
            "aegis-quant",
            "config",
            "apply-profile",
            "v3-meds1-diversified",
        ])
        .unwrap();
        assert!(matches!(
            cli_default.command,
            Some(Commands::Config {
                action: ConfigCommand::ApplyProfile {
                    ref profile,
                    dry_run: false,
                    apply: false,
                }
            }) if profile == "v3-meds1-diversified"
        ));

        let cli_dry = Cli::try_parse_from([
            "aegis-quant",
            "config",
            "apply-profile",
            "MedS1_pos6_cap75_k2",
            "--dry-run",
            "--json",
        ])
        .unwrap();
        assert!(cli_dry.json);
        assert!(matches!(
            cli_dry.command,
            Some(Commands::Config {
                action: ConfigCommand::ApplyProfile {
                    ref profile,
                    dry_run: true,
                    apply: false,
                }
            }) if profile == "MedS1_pos6_cap75_k2"
        ));

        let cli_apply = Cli::try_parse_from([
            "aegis-quant",
            "config",
            "apply-profile",
            "v3-meds1-with-xyz",
            "--apply",
        ])
        .unwrap();
        assert!(matches!(
            cli_apply.command,
            Some(Commands::Config {
                action: ConfigCommand::ApplyProfile {
                    ref profile,
                    dry_run: false,
                    apply: true,
                }
            }) if profile == "v3-meds1-with-xyz"
        ));

        // Missing profile positional argument must fail CLI parsing
        assert!(Cli::try_parse_from(["aegis-quant", "config", "apply-profile"]).is_err());

        // Reject invalid profile names and --dry-run + --apply together
        assert!(matches!(
            StrategyProfile::parse_strict("invalid-profile"),
            Err(AegisError::Validation(_))
        ));
        assert!(matches!(
            validate_sync_roadmap_flags(true, true),
            Err(AegisError::Validation(_))
        ));

        // 2. Diff calculation and strict protection of secrets / execution_mode / paper_market_data_source
        let mut db_cfg = ConfigMap::from_defaults();
        db_cfg.insert(
            "wallet_address",
            "0x1111111111111111111111111111111111111111",
        );
        db_cfg.insert("private_key", "super_secret_pk");
        db_cfg.insert("web_api_token", "prod_bearer_token");
        db_cfg.insert("execution_mode", "LIVE");
        db_cfg.insert("paper_market_data_source", "mainnet");
        db_cfg.insert("corr_cluster_max_corr_threshold", "0.7500"); // semantically equal to 0.75
        db_cfg.0.remove("s1_momentum_horizon_mode"); // missing key -> ADD

        for profile in [
            StrategyProfile::V2Legacy,
            StrategyProfile::V3MedS1Diversified,
            StrategyProfile::V3MedS1MultiSleeve,
            StrategyProfile::V3MedS1WithXyz,
        ] {
            let report = compute_apply_profile_diff(profile, &db_cfg, false);
            assert!(report.dry_run && !report.applied);
            assert_eq!(report.applied_count, 0);
            assert_eq!(report.protected_keys_skipped, 0);
            assert_eq!(
                report.total_profile_keys,
                report.unchanged_keys + report.changes.len()
            );
            for item in &report.changes {
                assert!(
                    !is_sync_roadmap_protected_key(&item.key),
                    "Protected key '{}' leaked into apply-profile diff for '{}'",
                    item.key,
                    profile.as_str()
                );
            }
        }

        // Verify V3MedS1Diversified diff semantics (ADD vs UPDATE vs semantically unchanged float)
        let div_diff =
            compute_apply_profile_diff(StrategyProfile::V3MedS1Diversified, &db_cfg, false);
        let div_by_key: BTreeMap<&str, &SyncRoadmapDiffItem> = div_diff
            .changes
            .iter()
            .map(|c| (c.key.as_str(), c))
            .collect();
        assert_eq!(div_by_key["s1_momentum_horizon_mode"].action, "ADD");
        assert_eq!(
            div_by_key["s1_momentum_horizon_mode"].target_value,
            "medium"
        );
        assert_eq!(div_by_key["s1_carry_mom_budget"].action, "UPDATE");
        assert_eq!(div_by_key["s1_carry_mom_budget"].target_value, "1.00");
        assert_eq!(div_by_key["max_single_asset_weight"].target_value, "0.18");
        assert!(!div_by_key.contains_key("corr_cluster_max_corr_threshold"));
        assert!(!div_by_key.contains_key("execution_mode"));
        assert!(!div_by_key.contains_key("paper_market_data_source"));

        // Verify V3MedS1WithXyz enables HIP-3 xyz and sets 6 crypto + 3 TradFi slots (0.88 S1 / 0.12 S5)
        let xyz_diff = compute_apply_profile_diff(StrategyProfile::V3MedS1WithXyz, &db_cfg, false);
        let xyz_by_key: BTreeMap<&str, &SyncRoadmapDiffItem> = xyz_diff
            .changes
            .iter()
            .map(|c| (c.key.as_str(), c))
            .collect();
        assert_eq!(xyz_by_key["enable_hip3_xyz_tradfi"].action, "UPDATE");
        assert_eq!(xyz_by_key["enable_hip3_xyz_tradfi"].target_value, "true");
        assert_eq!(xyz_by_key["s1_carry_mom_budget"].target_value, "0.88");
        assert_eq!(xyz_by_key["s5_tradfi_budget"].target_value, "0.12");
        assert_eq!(xyz_by_key["tradfi_max_positions"].target_value, "3");
        assert_eq!(xyz_by_key["max_single_asset_weight"].target_value, "0.18");
        assert!(!xyz_by_key.contains_key("max_open_positions")); // matches default 6

        // Idempotence after applying profile in-memory: 0 diffs and protected keys stay intact
        StrategyProfile::V3MedS1WithXyz.apply_to(&mut db_cfg);
        assert_eq!(db_cfg.get_usize("max_open_positions", 0), 6);
        let after = compute_apply_profile_diff(StrategyProfile::V3MedS1WithXyz, &db_cfg, false);
        assert!(after.changes.is_empty());
        assert_eq!(after.unchanged_keys, after.total_profile_keys);
        assert_eq!(db_cfg.get_str("execution_mode", ""), "LIVE");
        assert_eq!(db_cfg.get_str("paper_market_data_source", ""), "mainnet");
        assert_eq!(db_cfg.get_str("private_key", ""), "super_secret_pk");
    }

    #[test]
    fn test_v30_backtest_profile_and_enable_hip3_xyz_precedence() {
        let base = || BacktestRunOptions {
            days: 14,
            source: BacktestSource::Synthetic,
            timeframe: BacktestTimeframe::H4,
            max_assets: 30,
            warmup_bars: 72,
            risk_tier: None,
            equity: None,
            profit_gate: None,
            max_open_positions: None,
            min_entry_interval_sec: None,
            stagnation_hours: None,
            risk_per_trade_pct: None,
            save_dataset: None,
            load_dataset: None,
            eval_start_ms: None,
            eval_end_ms: None,
            walk_forward_folds: None,
            train_days: 14,
            test_days: 7,
            sensitivity_grid: false,
            regime_budget_mult: None,
            exit_confirm_bars: None,
            suppress_flips: None,
            net_exposure_cap: None,
            maker_first_entries: None,
            funding_timing: None,
            max_entries_per_bar: None,
            chop_exit_counter_breadth: None,
            chop_short_exit_breadth: None,
            regime_confirm_bars: None,
            max_entry_72h_ext: None,
            cost_stress_suite: false,
            capacity_curve: false,
            compare_carry: false,
            beta_mode: None,
            compare_beta_modes: false,
            trials: 1,
            fee_tier: None,
            maker_rebate_bps: None,
            maker_volume_share_pct: None,
            s1_horizon_mode: None,
            corr_cluster_threshold: None,
            corr_cluster_max_same_side: None,
            carry_min_pair_corr: None,
            enable_corr_cluster_div: None,
            profile: None,
            enable_hip3_xyz: None,
            tradfi_signal_mode: None,
            s5_tradfi_budget: None,
            s1_budget: None,
            max_gross_leverage: None,
            tradfi_min_oi: None,
            tradfi_max_positions: None,
            core_min_oi: None,
            breakeven_max_pct: None,
            chop_profit_lock: None,
            chop_lock_mfe_pct: None,
            chop_lock_pullback: None,
            signal_first_catastrophe_stop: None,
            catastrophe_stop_pct: None,
        };

        // 1. Profile alone applies canonical MedS1_pos6_cap75_k2 settings
        let mut cfg_profile_only = ConfigMap::from_defaults();
        let opts_profile_only = BacktestRunOptions {
            profile: Some("MedS1_pos6_cap75_k2".to_string()),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg_profile_only, &opts_profile_only).unwrap();
        assert_eq!(
            cfg_profile_only.get_str("s1_momentum_horizon_mode", ""),
            "medium"
        );
        assert_eq!(cfg_profile_only.get_usize("max_open_positions", 0), 6);
        assert!(
            (cfg_profile_only.get_f64("corr_cluster_max_corr_threshold", -1.0) - 0.75).abs() < 1e-9
        );
        assert_eq!(
            cfg_profile_only.get_usize("corr_cluster_max_same_side", 0),
            2
        );
        assert!((cfg_profile_only.get_f64("max_single_asset_weight", -1.0) - 0.18).abs() < 1e-9);
        assert!(!cfg_profile_only.get_bool("enable_hip3_xyz_tradfi", true));

        // 2. Explicit CLI flags override profile values (profile runs BEFORE explicit flags)
        let mut cfg_overridden = ConfigMap::from_defaults();
        let opts_overridden = BacktestRunOptions {
            profile: Some("v3-meds1-diversified".to_string()),
            max_open_positions: Some(9),
            corr_cluster_threshold: Some(0.85),
            corr_cluster_max_same_side: Some(3),
            enable_hip3_xyz: Some(true),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg_overridden, &opts_overridden).unwrap();
        // Profile-only key preserved:
        assert_eq!(
            cfg_overridden.get_str("s1_momentum_horizon_mode", ""),
            "medium"
        );
        assert!((cfg_overridden.get_f64("s1_carry_mom_budget", -1.0) - 1.00).abs() < 1e-9);
        // Explicit flags win over profile:
        assert_eq!(cfg_overridden.get_usize("max_open_positions", 0), 9);
        assert!(
            (cfg_overridden.get_f64("corr_cluster_max_corr_threshold", -1.0) - 0.85).abs() < 1e-9
        );
        assert_eq!(cfg_overridden.get_usize("corr_cluster_max_same_side", 0), 3);
        assert!(cfg_overridden.get_bool("enable_hip3_xyz_tradfi", false));

        // 3. Explicit --enable-hip3-xyz false overrides v3-meds1-with-xyz profile's true
        let mut cfg_xyz_disabled = ConfigMap::from_defaults();
        let opts_xyz_disabled = BacktestRunOptions {
            profile: Some("v3-meds1-with-xyz".to_string()),
            enable_hip3_xyz: Some(false),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg_xyz_disabled, &opts_xyz_disabled).unwrap();
        assert_eq!(cfg_xyz_disabled.get_usize("max_open_positions", 0), 6);
        assert!((cfg_xyz_disabled.get_f64("s1_carry_mom_budget", -1.0) - 0.88).abs() < 1e-9);
        assert!((cfg_xyz_disabled.get_f64("s5_tradfi_budget", -1.0) - 0.12).abs() < 1e-9);
        assert_eq!(cfg_xyz_disabled.get_usize("tradfi_max_positions", 0), 3);
        assert!((cfg_xyz_disabled.get_f64("max_single_asset_weight", -1.0) - 0.18).abs() < 1e-9);
        assert!(!cfg_xyz_disabled.get_bool("enable_hip3_xyz_tradfi", true));
    }

    #[test]
    fn test_v30_backtest_tradfi_and_leverage_cli_flags_and_precedence() {
        let base = || BacktestRunOptions {
            days: 14,
            source: BacktestSource::Synthetic,
            timeframe: BacktestTimeframe::H4,
            max_assets: 30,
            warmup_bars: 72,
            risk_tier: None,
            equity: None,
            profit_gate: None,
            max_open_positions: None,
            min_entry_interval_sec: None,
            stagnation_hours: None,
            risk_per_trade_pct: None,
            save_dataset: None,
            load_dataset: None,
            eval_start_ms: None,
            eval_end_ms: None,
            walk_forward_folds: None,
            train_days: 14,
            test_days: 7,
            sensitivity_grid: false,
            regime_budget_mult: None,
            exit_confirm_bars: None,
            suppress_flips: None,
            net_exposure_cap: None,
            maker_first_entries: None,
            funding_timing: None,
            max_entries_per_bar: None,
            chop_exit_counter_breadth: None,
            chop_short_exit_breadth: None,
            regime_confirm_bars: None,
            max_entry_72h_ext: None,
            cost_stress_suite: false,
            capacity_curve: false,
            compare_carry: false,
            beta_mode: None,
            compare_beta_modes: false,
            trials: 1,
            fee_tier: None,
            maker_rebate_bps: None,
            maker_volume_share_pct: None,
            s1_horizon_mode: None,
            corr_cluster_threshold: None,
            corr_cluster_max_same_side: None,
            carry_min_pair_corr: None,
            enable_corr_cluster_div: None,
            profile: None,
            enable_hip3_xyz: None,
            tradfi_signal_mode: None,
            s5_tradfi_budget: None,
            s1_budget: None,
            max_gross_leverage: None,
            tradfi_min_oi: None,
            tradfi_max_positions: None,
            core_min_oi: None,
            breakeven_max_pct: None,
            chop_profit_lock: None,
            chop_lock_mfe_pct: None,
            chop_lock_pullback: None,
            signal_first_catastrophe_stop: None,
            catastrophe_stop_pct: None,
        };

        // 1. CLI parsing for all 6 flags
        let parsed = Cli::try_parse_from([
            "aegis-quant",
            "backtest",
            "--profile",
            "v3-meds1-with-xyz",
            "--tradfi-signal-mode",
            "REVERSION_CARRY",
            "--s5-tradfi-budget",
            "0.22",
            "--s1-budget",
            "0.93",
            "--max-gross-leverage",
            "1.15",
            "--tradfi-min-oi",
            "250000",
            "--tradfi-max-positions",
            "5",
        ])
        .unwrap();
        assert!(matches!(
            parsed.command,
            Some(Commands::Backtest {
                ref profile,
                ref tradfi_signal_mode,
                s5_tradfi_budget: Some(b5),
                s1_budget: Some(b1),
                max_gross_leverage: Some(lev),
                tradfi_min_oi: Some(min_oi),
                tradfi_max_positions: Some(max_pos),
                ..
            }) if profile.as_deref() == Some("v3-meds1-with-xyz")
                && tradfi_signal_mode.as_deref() == Some("REVERSION_CARRY")
                && (b5 - 0.22).abs() < 1e-9
                && (b1 - 0.93).abs() < 1e-9
                && (lev - 1.15).abs() < 1e-9
                && (min_oi - 250_000.0).abs() < 1e-9
                && max_pos == 5
        ));

        // 2. Explicit flags override V3MedS1WithXyz and --max-gross-leverage 1.15 sets Custom 1.15x
        let mut cfg = ConfigMap::from_defaults();
        let opts = BacktestRunOptions {
            profile: Some("v3-meds1-with-xyz".to_string()),
            tradfi_signal_mode: Some("TREND_CARRY".to_string()),
            s5_tradfi_budget: Some(0.22),
            s1_budget: Some(0.93),
            max_gross_leverage: Some(1.15),
            tradfi_min_oi: Some(0.0),
            tradfi_max_positions: Some(5),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg, &opts).unwrap();
        assert_eq!(cfg.get_str("tradfi_signal_mode", ""), "trend_carry");
        assert!((cfg.get_f64("s5_tradfi_budget", -1.0) - 0.22).abs() < 1e-9);
        assert!((cfg.get_f64("s1_carry_mom_budget", -1.0) - 0.93).abs() < 1e-9);
        assert!((cfg.get_f64("max_gross_leverage_x", -1.0) - 1.15).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_min_open_interest_usdc", -1.0) - 0.0).abs() < 1e-9);
        assert_eq!(cfg.get_usize("tradfi_max_positions", 0), 5);
        assert_eq!(cfg.get_str("risk_tier", ""), "custom");
        assert!((cfg.target_leverage_multiplier() - 1.15).abs() < 1e-9);
        // Preserves profile's crypto position slots and single-asset cap:
        assert_eq!(cfg.get_usize("max_open_positions", 0), 6);
        assert!((cfg.get_f64("max_single_asset_weight", -1.0) - 0.18).abs() < 1e-9);

        let alloc = aegis_signals::AllocatorConfig::from_config_map(&cfg);
        assert_eq!(alloc.risk_tier, RiskTier::Custom);
        assert!((alloc.effective_leverage_multiplier() - 1.15).abs() < 1e-9);
        assert!((alloc.max_gross_leverage_x - 1.15).abs() < 1e-9);
        assert!((alloc.s1_carry_mom_budget - 0.93).abs() < 1e-9);
        assert!((alloc.tradfi_sleeve.budget - 0.22).abs() < 1e-9);
        assert_eq!(alloc.tradfi_sleeve.max_positions, 5);

        let mut cfg_oi = ConfigMap::from_defaults();
        let opts_oi = BacktestRunOptions {
            profile: Some("v3-meds1-with-xyz".to_string()),
            tradfi_min_oi: Some(1_000_000_000.0),
            tradfi_max_positions: Some(1),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg_oi, &opts_oi).unwrap();
        assert!(
            (cfg_oi.get_f64("tradfi_min_open_interest_usdc", -1.0) - 1_000_000_000.0).abs() < 1e-6
        );
        assert_eq!(cfg_oi.get_usize("tradfi_max_positions", 0), 1);

        let mut cfg_max_pos = ConfigMap::from_defaults();
        let opts_max_pos = BacktestRunOptions {
            tradfi_max_positions: Some(20),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg_max_pos, &opts_max_pos).unwrap();
        assert_eq!(cfg_max_pos.get_usize("tradfi_max_positions", 0), 20);

        let risk = aegis_risk::RiskLimitsConfig::from_config_map(&cfg);
        assert!((risk.target_leverage_multiplier - 1.15).abs() < 1e-9);
        assert!((risk.max_gross_leverage_x - 1.15).abs() < 1e-9);

        // 3. Explicit --risk-tier takes precedence over --max-gross-leverage for risk_tier & target_leverage_multiplier
        let mut cfg_tier = ConfigMap::from_defaults();
        let opts_tier = BacktestRunOptions {
            risk_tier: Some("aggressive".to_string()),
            max_gross_leverage: Some(1.15),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg_tier, &opts_tier).unwrap();
        assert_eq!(cfg_tier.get_str("risk_tier", ""), "aggressive");
        assert!((cfg_tier.target_leverage_multiplier() - 1.35).abs() < 1e-9);
        assert!((cfg_tier.get_f64("max_gross_leverage_x", -1.0) - 1.15).abs() < 1e-9);

        // 4. Explicit --risk-tier custom WITH --max-gross-leverage lifts custom target multiplier too
        let mut cfg_custom_tier = ConfigMap::from_defaults();
        let opts_custom_tier = BacktestRunOptions {
            risk_tier: Some("custom".to_string()),
            max_gross_leverage: Some(1.25),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg_custom_tier, &opts_custom_tier).unwrap();
        assert_eq!(cfg_custom_tier.get_str("risk_tier", ""), "custom");
        assert!((cfg_custom_tier.target_leverage_multiplier() - 1.25).abs() < 1e-9);
        assert!((cfg_custom_tier.get_f64("max_gross_leverage_x", -1.0) - 1.25).abs() < 1e-9);

        // 5. Bounds & enum validation errors
        for bad in [
            BacktestRunOptions {
                tradfi_signal_mode: Some("invalid_mode".to_string()),
                ..base()
            },
            BacktestRunOptions {
                tradfi_signal_mode: Some("".to_string()),
                ..base()
            },
            BacktestRunOptions {
                s5_tradfi_budget: Some(-0.01),
                ..base()
            },
            BacktestRunOptions {
                s5_tradfi_budget: Some(1.51),
                ..base()
            },
            BacktestRunOptions {
                s5_tradfi_budget: Some(f64::NAN),
                ..base()
            },
            BacktestRunOptions {
                s1_budget: Some(-0.01),
                ..base()
            },
            BacktestRunOptions {
                s1_budget: Some(1.51),
                ..base()
            },
            BacktestRunOptions {
                s1_budget: Some(f64::INFINITY),
                ..base()
            },
            BacktestRunOptions {
                max_gross_leverage: Some(0.19),
                ..base()
            },
            BacktestRunOptions {
                max_gross_leverage: Some(5.01),
                ..base()
            },
            BacktestRunOptions {
                max_gross_leverage: Some(f64::NAN),
                ..base()
            },
            BacktestRunOptions {
                tradfi_min_oi: Some(-1.0),
                ..base()
            },
            BacktestRunOptions {
                tradfi_min_oi: Some(1_000_000_000.1),
                ..base()
            },
            BacktestRunOptions {
                tradfi_min_oi: Some(f64::NAN),
                ..base()
            },
            BacktestRunOptions {
                tradfi_max_positions: Some(0),
                ..base()
            },
            BacktestRunOptions {
                tradfi_max_positions: Some(21),
                ..base()
            },
        ] {
            let mut c = ConfigMap::from_defaults();
            assert!(matches!(
                apply_backtest_config_overrides(&mut c, &bad),
                Err(AegisError::Validation(_))
            ));
        }
    }

    #[test]
    fn test_v30_backtest_sleeves_summary_includes_s5_tradfi_when_active() {
        let mut rep = BacktestEngine::from_config_map(&ConfigMap::from_defaults(), 5)
            .run_default_simulation()
            .unwrap();
        rep.s1_attribution_usdc = 100.0;
        rep.s2_attribution_usdc = -12.5;
        rep.s3_attribution_usdc = 4.25;
        rep.s4_attribution_usdc = 7.75;
        rep.s5_attribution_usdc = 0.0;
        rep.sleeve_breakdown.remove("S5");

        let without_s5 = format_backtest_sleeves_summary(&rep);
        assert_eq!(
            without_s5,
            "Sleeves : S1 Carry-Mom $+100.00 | S2 Trend $-12.50 | S3 Event $+4.25 | S4 Carry $+7.75"
        );

        rep.s5_attribution_usdc = 42.5;
        let with_s5_pnl = format_backtest_sleeves_summary(&rep);
        assert_eq!(
            with_s5_pnl,
            "Sleeves : S1 Carry-Mom $+100.00 | S2 Trend $-12.50 | S3 Event $+4.25 | S4 Carry $+7.75 | S5 TradFi $+42.50"
        );

        rep.s5_attribution_usdc = 0.0;
        rep.sleeve_breakdown
            .insert("S5".to_string(), Default::default());
        let with_s5_breakdown = format_backtest_sleeves_summary(&rep);
        assert!(with_s5_breakdown.ends_with("| S5 TradFi $+0.00"));
    }

    #[test]
    fn test_v312_sync_roadmap_protects_alert_and_discord_avatar_keys() {
        for key in [
            "alert_provider",
            "alert_instance_label",
            "alert_timezone_offset",
            "alert_silent_info",
            "alert_on_working_order",
            "alert_on_open_fill",
            "alert_on_partial_tp",
            "alert_on_position_close",
            "alert_on_risk_events",
            "alert_digest_enabled",
            "alert_digest_hours_local",
            " ALERT_DIGEST_ENABLED ",
            "telegram_thread_id",
            "telegram_thread_trades",
            "telegram_thread_risk",
            "telegram_thread_digest",
            "discord_avatar_url",
            " DISCORD_AVATAR_URL ",
        ] {
            assert!(
                is_sync_roadmap_protected_key(key),
                "Expected '{key}' to be protected from sync-roadmap/apply-profile"
            );
        }
        assert!(!is_sync_roadmap_protected_key("s1_carry_mom_budget"));
        assert!(!is_sync_roadmap_protected_key("enable_hip3_xyz_tradfi"));
    }

    #[test]
    fn test_v312_digest_slot_computation_and_matching_helpers() {
        // 1. Verify compute_local_digest_slot matches aegis_alerts::format_ms_local across offsets & rollovers
        let samples_ms: &[i64] = &[
            1_709_164_799_000, // 2024-02-28T23:59:59Z -> +10:00 is 2024-02-29T09 (leap day)
            1_798_729_200_000, // 2026-12-31T15:00:00Z -> +10:00 is 2027-01-01T01 (year rollover)
            1_797_890_400_000, // 2026-12-21T22:00:00Z -> +10:00 is 2026-12-22T08
        ];
        for &ts_ms in samples_ms {
            for tz in [-18_000, 0, 19_800, 36_000] {
                let (slot, hour) = compute_local_digest_slot(ts_ms, tz);
                let formatted = aegis_alerts::format_ms_local(ts_ms, tz);
                let expected_slot = format!("{}T{}", &formatted[..10], &formatted[11..13]);
                let expected_hour: u32 = formatted[11..13].parse().unwrap();
                assert_eq!(slot, expected_slot);
                assert_eq!(hour, expected_hour);
            }
        }

        // 2. Default config (+10:00, hours 08,20) matches 2026-12-21T22:00:00Z (08:00 +10:00)
        let mut cfg = ConfigMap::from_defaults();
        let ts_22z = 1_797_890_400_000_i64; // 2026-12-22T08 in +10:00
        assert_eq!(
            resolve_due_digest_slot(&cfg, ts_22z).as_deref(),
            Some("2026-12-22T08")
        );
        assert_eq!(
            resolve_due_digest_slot(&cfg, ts_22z + 3_600_000), // 09:00 +10:00
            None
        );

        // 3. Disabled digest returns None even inside matching hour
        cfg.insert("alert_digest_enabled", "false");
        assert_eq!(resolve_due_digest_slot(&cfg, ts_22z), None);

        // 4. Custom timezone & hours match accurately
        cfg.insert("alert_digest_enabled", "true");
        cfg.insert("alert_timezone_offset", "-05:00");
        cfg.insert("alert_digest_hours_local", "17");
        assert_eq!(
            resolve_due_digest_slot(&cfg, ts_22z).as_deref(),
            Some("2026-12-21T17")
        );

        // 5. In-memory slot deduplication & bounded retention
        let mut seen = HashSet::new();
        for i in 0..MAX_IN_MEMORY_DIGEST_SLOTS {
            record_sent_digest_slot(&mut seen, format!("2026-11-{i:02}T08"));
        }
        assert_eq!(seen.len(), MAX_IN_MEMORY_DIGEST_SLOTS);
        // Re-recording an existing slot does not trigger eviction
        record_sent_digest_slot(&mut seen, "2026-11-22T08".to_string());
        assert_eq!(seen.len(), MAX_IN_MEMORY_DIGEST_SLOTS);
        // Recording a 65th distinct slot clears older entries and retains the new slot
        record_sent_digest_slot(&mut seen, "2026-12-22T08".to_string());
        assert!(seen.contains("2026-12-22T08"));
        assert_eq!(seen.len(), 1);
    }

    #[test]
    fn test_v312_sanitize_alert_dispatch_result_masks_secrets() {
        let raw = AlertDispatchResult {
            status: "ERROR".to_string(),
            reason: Some("FAILED".to_string()),
            provider: "telegram".to_string(),
            telegram_sent: false,
            discord_sent: false,
            webhook_payload_verified: false,
            queued_for_retry: false,
            alert_queue_id: None,
            chat_id: "-100999888777".to_string(),
            error_detail: Some(
                "Bad token gAAAAABsecret123 and key 0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                    .to_string(),
            ),
            title: "PORTFOLIO_DIGEST_MANUAL".to_string(),
            severity: "INFO".to_string(),
            timestamp: "2026-12-22T00:00:00Z".to_string(),
            html_message: "<b>Digest</b>".to_string(),
            channels: vec![json!({
                "channel": "TELEGRAM",
                "chat_id": "-100999888777",
                "error": "gAAAAABleak456",
            })],
        };
        let safe = sanitize_alert_dispatch_result(&raw);
        let serialized = serde_json::to_string(&safe).unwrap();
        assert!(!serialized.contains("-100999888777"));
        assert!(!serialized.contains("gAAAAAB"));
        assert!(!serialized.contains("0123456789abcdef0123456789abcdef"));
        assert!(serialized.contains("[REDACTED_FERNET_TOKEN]"));
        assert!(serialized.contains("[REDACTED_HEX_KEY]"));
    }

    #[test]
    fn test_v320_backtest_cli_flags_parsing_validation_and_propagation() {
        let base = || BacktestRunOptions {
            days: 14,
            source: BacktestSource::Synthetic,
            timeframe: BacktestTimeframe::H4,
            max_assets: 30,
            warmup_bars: 72,
            risk_tier: None,
            equity: None,
            profit_gate: None,
            max_open_positions: None,
            min_entry_interval_sec: None,
            stagnation_hours: None,
            risk_per_trade_pct: None,
            save_dataset: None,
            load_dataset: None,
            eval_start_ms: None,
            eval_end_ms: None,
            walk_forward_folds: None,
            train_days: 14,
            test_days: 7,
            sensitivity_grid: false,
            regime_budget_mult: None,
            exit_confirm_bars: None,
            suppress_flips: None,
            net_exposure_cap: None,
            maker_first_entries: None,
            funding_timing: None,
            max_entries_per_bar: None,
            chop_exit_counter_breadth: None,
            chop_short_exit_breadth: None,
            regime_confirm_bars: None,
            max_entry_72h_ext: None,
            cost_stress_suite: false,
            capacity_curve: false,
            compare_carry: false,
            beta_mode: None,
            compare_beta_modes: false,
            trials: 1,
            fee_tier: None,
            maker_rebate_bps: None,
            maker_volume_share_pct: None,
            s1_horizon_mode: None,
            corr_cluster_threshold: None,
            corr_cluster_max_same_side: None,
            carry_min_pair_corr: None,
            enable_corr_cluster_div: None,
            profile: None,
            enable_hip3_xyz: None,
            tradfi_signal_mode: None,
            s5_tradfi_budget: None,
            s1_budget: None,
            max_gross_leverage: None,
            tradfi_min_oi: None,
            tradfi_max_positions: None,
            core_min_oi: None,
            breakeven_max_pct: None,
            chop_profit_lock: None,
            chop_lock_mfe_pct: None,
            chop_lock_pullback: None,
            signal_first_catastrophe_stop: None,
            catastrophe_stop_pct: None,
        };

        // 1. CLI parsing supports bare boolean flags (`--chop-profit-lock`, `--signal-first-catastrophe-stop`)
        //    as well as explicit `false` values.
        let parsed_bare = Cli::try_parse_from([
            "aegis-quant",
            "backtest",
            "--core-min-oi",
            "250000",
            "--breakeven-max-pct",
            "0.0",
            "--chop-profit-lock",
            "--chop-lock-mfe-pct",
            "0.08",
            "--chop-lock-pullback",
            "0.45",
            "--signal-first-catastrophe-stop",
            "--catastrophe-stop-pct",
            "0.35",
        ])
        .unwrap();
        assert!(matches!(
            parsed_bare.command,
            Some(Commands::Backtest {
                core_min_oi: Some(oi),
                breakeven_max_pct: Some(be),
                chop_profit_lock: Some(true),
                chop_lock_mfe_pct: Some(mfe),
                chop_lock_pullback: Some(pb),
                signal_first_catastrophe_stop: Some(true),
                catastrophe_stop_pct: Some(cat),
                ..
            }) if (oi - 250_000.0).abs() < 1e-9
                && be.abs() < 1e-9
                && (mfe - 0.08).abs() < 1e-9
                && (pb - 0.45).abs() < 1e-9
                && (cat - 0.35).abs() < 1e-9
        ));

        let parsed_false = Cli::try_parse_from([
            "aegis-quant",
            "backtest",
            "--chop-profit-lock",
            "false",
            "--signal-first-catastrophe-stop",
            "false",
        ])
        .unwrap();
        assert!(matches!(
            parsed_false.command,
            Some(Commands::Backtest {
                chop_profit_lock: Some(false),
                signal_first_catastrophe_stop: Some(false),
                ..
            })
        ));

        // 2. Config propagation into ConfigMap and RiskLimitsConfig
        let mut cfg = ConfigMap::from_defaults();
        let opts = BacktestRunOptions {
            profile: Some("v3-meds1-with-xyz".to_string()),
            core_min_oi: Some(250_000.0),
            breakeven_max_pct: Some(0.20),
            chop_profit_lock: Some(true),
            chop_lock_mfe_pct: Some(0.12),
            chop_lock_pullback: Some(0.35),
            signal_first_catastrophe_stop: Some(true),
            catastrophe_stop_pct: Some(0.32),
            ..base()
        };
        apply_backtest_config_overrides(&mut cfg, &opts).unwrap();
        assert!((cfg.get_f64("core_min_open_interest_usdc", -1.0) - 250_000.0).abs() < 1e-9);
        assert!((cfg.get_f64("breakeven_trigger_max_pct", -1.0) - 0.20).abs() < 1e-9);
        assert!(cfg.get_bool("chop_profit_lock_enabled", false));
        assert!((cfg.get_f64("chop_profit_lock_mfe_pct", -1.0) - 0.12).abs() < 1e-9);
        assert!((cfg.get_f64("chop_profit_lock_pullback_ratio", -1.0) - 0.35).abs() < 1e-9);
        assert!(cfg.get_bool("signal_first_catastrophe_stop_enabled", false));
        assert!((cfg.get_f64("catastrophe_stop_pct", -1.0) - 0.32).abs() < 1e-9);

        let limits = aegis_risk::RiskLimitsConfig::from_config_map(&cfg);
        assert!((limits.breakeven_trigger_max_pct - 0.20).abs() < 1e-9);
        assert!(limits.chop_profit_lock_enabled);
        assert!((limits.chop_profit_lock_mfe_pct - 0.12).abs() < 1e-9);
        assert!((limits.chop_profit_lock_pullback_ratio - 0.35).abs() < 1e-9);
        assert!(limits.signal_first_catastrophe_stop_enabled);
        assert!((limits.catastrophe_stop_pct - 0.32).abs() < 1e-9);

        // 3. Out-of-bounds & non-finite validation errors
        for bad in [
            BacktestRunOptions {
                core_min_oi: Some(999.0),
                ..base()
            },
            BacktestRunOptions {
                core_min_oi: Some(100_000_000.1),
                ..base()
            },
            BacktestRunOptions {
                core_min_oi: Some(f64::NAN),
                ..base()
            },
            BacktestRunOptions {
                breakeven_max_pct: Some(-0.01),
                ..base()
            },
            BacktestRunOptions {
                breakeven_max_pct: Some(0.26),
                ..base()
            },
            BacktestRunOptions {
                chop_lock_mfe_pct: Some(0.02),
                ..base()
            },
            BacktestRunOptions {
                chop_lock_mfe_pct: Some(0.51),
                ..base()
            },
            BacktestRunOptions {
                chop_lock_pullback: Some(0.14),
                ..base()
            },
            BacktestRunOptions {
                chop_lock_pullback: Some(0.81),
                ..base()
            },
            BacktestRunOptions {
                catastrophe_stop_pct: Some(0.14),
                ..base()
            },
            BacktestRunOptions {
                catastrophe_stop_pct: Some(0.51),
                ..base()
            },
            BacktestRunOptions {
                catastrophe_stop_pct: Some(f64::INFINITY),
                ..base()
            },
        ] {
            let mut c = ConfigMap::from_defaults();
            assert!(matches!(
                apply_backtest_config_overrides(&mut c, &bad),
                Err(AegisError::Validation(_))
            ));
        }
    }
}
