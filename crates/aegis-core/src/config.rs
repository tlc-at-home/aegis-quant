//! Canonical v2.0 configuration domain types, risk tiers, symbol normalization, and seed defaults (`aegis-core::config`).

use crate::errors::{AegisError, Result};
use crate::security::{
    is_immutable_security_config_key, validate_evm_address, validate_private_key,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub const PLATFORM_NAME: &str = "Aegis Quant";
pub const PLATFORM_VERSION: &str = "3.2.0";

/// Selectable portfolio leverage / risk appetite tier (`Conservative`, `Standard`, `Aggressive`, `Extreme`, `Custom`).
/// Seeded by default at `Standard (1.00x)` per Rev 3.1 architecture spec.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RiskTier {
    Conservative,
    Standard,
    Aggressive,
    Extreme,
    Custom,
}

impl RiskTier {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "conservative" | "0.65x" => Self::Conservative,
            "standard" | "1.00x" | "1.0x" => Self::Standard,
            "aggressive" | "1.35x" => Self::Aggressive,
            "extreme" | "1.85x" => Self::Extreme,
            "custom" => Self::Custom,
            _ => Self::Standard,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Conservative => "conservative",
            Self::Standard => "standard",
            Self::Aggressive => "aggressive",
            Self::Extreme => "extreme",
            Self::Custom => "custom",
        }
    }

    pub fn display_badge(&self, custom_mult: Option<f64>) -> String {
        let m = self.leverage_multiplier(custom_mult);
        match self {
            Self::Conservative => format!("🛡️ CONSERVATIVE ({m:.2}x)"),
            Self::Standard => format!("⚖️ STANDARD ({m:.2}x)"),
            Self::Aggressive => format!("⚡ AGGRESSIVE ({m:.2}x)"),
            Self::Extreme => format!("🔥 EXTREME ({m:.2}x)"),
            Self::Custom => format!("🎛️ CUSTOM ({m:.2}x)"),
        }
    }

    pub fn leverage_multiplier(&self, custom_override: Option<f64>) -> f64 {
        match self {
            Self::Conservative => 0.65,
            Self::Standard => 1.00,
            Self::Aggressive => 1.35,
            Self::Extreme => 1.85,
            Self::Custom => custom_override
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(1.85)
                .clamp(0.10, 3.00),
        }
    }

    pub fn default_risk_per_trade_equity_pct(&self, custom_mult: Option<f64>) -> f64 {
        match self {
            Self::Conservative => 0.004,
            Self::Standard => 0.006,
            Self::Aggressive => 0.008,
            Self::Extreme => 0.010,
            Self::Custom => (0.010
                * custom_mult
                    .filter(|v| v.is_finite() && *v > 0.0)
                    .unwrap_or(1.0))
            .clamp(0.0025, 0.05),
        }
    }

    pub fn default_max_single_asset_weight(&self, custom_mult: Option<f64>) -> f64 {
        match self {
            Self::Conservative => 0.15,
            Self::Standard => 0.15,
            Self::Aggressive => 0.20,
            Self::Extreme => 0.25,
            Self::Custom => (0.15
                * custom_mult
                    .filter(|v| v.is_finite() && *v > 0.0)
                    .unwrap_or(1.0)
                    .max(1.0))
            .clamp(0.15, 0.35),
        }
    }
}

/// Execution routing mode (`PAPER`, `TESTNET`, `LIVE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ExecutionMode {
    Paper,
    Testnet,
    Live,
}

impl ExecutionMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_uppercase().as_str() {
            "LIVE" | "MAINNET" => Self::Live,
            "TESTNET" => Self::Testnet,
            _ => Self::Paper,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Paper => "PAPER",
            Self::Testnet => "TESTNET",
            Self::Live => "LIVE",
        }
    }

    pub fn is_live_or_testnet(&self) -> bool {
        matches!(self, Self::Testnet | Self::Live)
    }
}

/// Market-data feed source used when `execution_mode == PAPER` (`offline` [default], `testnet`, `mainnet`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PaperMarketDataSource {
    #[default]
    Offline,
    Testnet,
    Mainnet,
}

impl PaperMarketDataSource {
    /// Strict parser rejecting unknown sources with [`AegisError::Validation`].
    pub fn parse_strict(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "offline" => Ok(Self::Offline),
            "testnet" => Ok(Self::Testnet),
            "mainnet" => Ok(Self::Mainnet),
            other => Err(AegisError::Validation(format!(
                "Invalid paper_market_data_source '{other}': expected offline, testnet, or mainnet"
            ))),
        }
    }

    /// Fault-tolerant parser defaulting unrecognized values safely to `Offline`.
    pub fn parse(raw: &str) -> Self {
        Self::parse_strict(raw).unwrap_or(Self::Offline)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::Testnet => "testnet",
            Self::Mainnet => "mainnet",
        }
    }

    /// Returns `true` when `PAPER` mode consumes live read-only public market feeds (`testnet` or `mainnet`).
    pub fn is_live_feed(&self) -> bool {
        matches!(self, Self::Testnet | Self::Mainnet)
    }
}

/// Canonical Aegis Quant v3.0.0 strategy preset profiles shared by CLI `config apply-profile` and `backtest --profile`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StrategyProfile {
    #[serde(rename = "v2-legacy")]
    V2Legacy,
    #[serde(rename = "v3-meds1-diversified")]
    V3MedS1Diversified,
    #[serde(rename = "v3-meds1-multi-sleeve")]
    V3MedS1MultiSleeve,
    #[serde(rename = "v3-meds1-with-xyz")]
    V3MedS1WithXyz,
}

impl StrategyProfile {
    /// Strict parser accepting canonical profile names and documented research aliases.
    pub fn parse_strict(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "v2-legacy" | "v2_legacy" | "legacy" | "v2.2.2" => Ok(Self::V2Legacy),
            "v3-meds1-diversified"
            | "v3_meds1_diversified"
            | "meds1_pos6_cap75_k2"
            | "meds1-pos6-cap75-k2" => Ok(Self::V3MedS1Diversified),
            "v3-meds1-multi-sleeve" | "v3_meds1_multi_sleeve" | "multisleeve_s1s2s4c65_cap75" => {
                Ok(Self::V3MedS1MultiSleeve)
            }
            "v3-meds1-with-xyz" | "v3_meds1_with_xyz" | "meds1-with-xyz" | "v3-xyz" => {
                Ok(Self::V3MedS1WithXyz)
            }
            other => Err(AegisError::Validation(format!(
                "Invalid strategy profile '{other}': expected one of {}",
                Self::all_names().join(", ")
            ))),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::V2Legacy => "v2-legacy",
            Self::V3MedS1Diversified => "v3-meds1-diversified",
            Self::V3MedS1MultiSleeve => "v3-meds1-multi-sleeve",
            Self::V3MedS1WithXyz => "v3-meds1-with-xyz",
        }
    }

    pub fn description(&self) -> &'static str {
        match self {
            Self::V2Legacy => {
                "Conservative v2.2.2 baseline defaults (fast S1 1d/3d/7d, S1-S4 active, chop RV enabled, HIP-3 xyz disabled)"
            }
            Self::V3MedS1Diversified => {
                "Validated MedS1_pos6_cap75_k2 profile (medium S1 7d/14d/21d, 30d corr cluster cap rho>=0.75 k=2, 6 slots, uncapped runners)"
            }
            Self::V3MedS1MultiSleeve => {
                "Multi-sleeve v3 profile (S1 0.80 + S2 0.20 + S4 carry 0.15 with pair corr>=0.65, 30d cluster cap, 8 slots)"
            }
            Self::V3MedS1WithXyz => {
                "Combined Crypto + HIP-3 xyz TradFi profile (MedS1_pos6_cap75_k2 0.88 + S5 TradFi 0.12 budget, 6 crypto + 3 TradFi slots)"
            }
        }
    }

    pub fn all_names() -> &'static [&'static str] {
        &[
            "v3-meds1-diversified",
            "v3-meds1-multi-sleeve",
            "v3-meds1-with-xyz",
            "v2-legacy",
        ]
    }

    /// Returns the canonical `(config_key, config_value)` override table for this profile.
    pub fn config_overrides(&self) -> Vec<(&'static str, &'static str)> {
        match self {
            Self::V2Legacy => vec![
                ("s1_momentum_horizon_mode", "fast"),
                ("s1_residual_momentum_enabled", "true"),
                ("s1_momentum_weight", "0.55"),
                ("s1_carry_weight", "0.45"),
                ("enable_correlation_cluster_diversification", "false"),
                ("corr_cluster_max_corr_threshold", "0.0"),
                ("corr_cluster_max_same_side", "2"),
                ("corr_cluster_lookback_days", "30"),
                ("s1_carry_mom_budget", "0.40"),
                ("s2_trend_breakout_budget", "0.35"),
                ("s3_event_reversion_budget", "0.10"),
                ("enable_chop_carry_rv", "true"),
                ("enable_carry_sleeve", "true"),
                ("s4_carry_budget", "0.15"),
                ("carry_min_pair_correlation", "0.0"),
                ("enable_hip3_xyz_tradfi", "false"),
                ("s5_tradfi_budget", "0.20"),
                ("tradfi_max_positions", "4"),
                ("enable_breadth_regime_gate", "true"),
                ("enable_beta_neutralization", "true"),
                ("enable_regime_budget_multipliers", "true"),
                ("enable_dynamic_sleeve_allocation", "true"),
                ("risk_per_trade_equity_pct", "0.006"),
                ("max_entry_24h_extension_pct", "0.07"),
                ("max_entry_ema24_atr_dev", "2.5"),
                ("enable_funding_hold_cost_gate", "true"),
                ("max_adverse_entry_funding_rate_hourly", "0.0003"),
                ("max_open_positions", "6"),
                ("max_single_asset_weight", "0.15"),
                ("max_net_exposure_ratio_of_gross", "0.6"),
                ("solo_s1_max_weight", "0.10"),
                ("signal_exit_confirm_bars", "1"),
                ("stagnation_time_stop_hours", "12.0"),
                ("partial_tp_1r_enabled", "true"),
                ("profit_lock_tier2_trigger_pct", "0.025"),
                ("profit_lock_tier3_trigger_pct", "0.036"),
                ("max_take_profit_pct", "0.085"),
                ("take_profit_atr_mult", "3.8"),
                ("take_profit_default_pct", "0.070"),
                ("protective_stop_atr_mult", "2.2"),
                ("protective_stop_default_pct", "0.04"),
                ("max_protective_stop_pct", "0.055"),
                ("breakeven_trigger_r", "0.80"),
                ("early_loser_invalidation_enabled", "true"),
                ("short_bottom_guard_mode", "disjunctive"),
            ],
            Self::V3MedS1Diversified => vec![
                ("s1_momentum_horizon_mode", "medium"),
                ("s1_residual_momentum_enabled", "false"),
                ("s1_momentum_weight", "0.70"),
                ("s1_carry_weight", "0.30"),
                ("enable_correlation_cluster_diversification", "false"),
                ("corr_cluster_max_corr_threshold", "0.75"),
                ("corr_cluster_max_same_side", "2"),
                ("corr_cluster_lookback_days", "30"),
                ("s1_carry_mom_budget", "1.00"),
                ("s2_trend_breakout_budget", "0.00"),
                ("s3_event_reversion_budget", "0.00"),
                ("enable_chop_carry_rv", "false"),
                ("enable_carry_sleeve", "false"),
                ("s4_carry_budget", "0.00"),
                ("carry_min_pair_correlation", "0.0"),
                ("enable_hip3_xyz_tradfi", "false"),
                ("s5_tradfi_budget", "0.20"),
                ("tradfi_max_positions", "4"),
                ("enable_breadth_regime_gate", "false"),
                ("enable_beta_neutralization", "false"),
                ("enable_regime_budget_multipliers", "false"),
                ("enable_dynamic_sleeve_allocation", "false"),
                ("risk_per_trade_equity_pct", "0.0"),
                ("max_entry_24h_extension_pct", "0.0"),
                ("max_entry_ema24_atr_dev", "0.0"),
                ("enable_funding_hold_cost_gate", "false"),
                ("max_adverse_entry_funding_rate_hourly", "0.0"),
                ("max_open_positions", "6"),
                ("max_single_asset_weight", "0.18"),
                ("max_net_exposure_ratio_of_gross", "1.0"),
                ("solo_s1_max_weight", "0.0"),
                ("signal_exit_confirm_bars", "2"),
                ("stagnation_time_stop_hours", "0.0"),
                ("partial_tp_1r_enabled", "false"),
                ("profit_lock_tier2_trigger_pct", "0.0"),
                ("profit_lock_tier3_trigger_pct", "0.0"),
                ("max_take_profit_pct", "0.0"),
                ("take_profit_atr_mult", "12.0"),
                ("take_profit_default_pct", "0.50"),
                ("protective_stop_atr_mult", "5.0"),
                ("protective_stop_default_pct", "0.15"),
                ("max_protective_stop_pct", "0.0"),
                ("breakeven_trigger_r", "1.50"),
                ("early_loser_invalidation_enabled", "false"),
                ("short_bottom_guard_mode", "conjunctive"),
            ],
            Self::V3MedS1MultiSleeve => vec![
                ("s1_momentum_horizon_mode", "medium"),
                ("s1_residual_momentum_enabled", "false"),
                ("s1_momentum_weight", "0.70"),
                ("s1_carry_weight", "0.30"),
                ("enable_correlation_cluster_diversification", "false"),
                ("corr_cluster_max_corr_threshold", "0.75"),
                ("corr_cluster_max_same_side", "2"),
                ("corr_cluster_lookback_days", "30"),
                ("s1_carry_mom_budget", "0.80"),
                ("s2_trend_breakout_budget", "0.20"),
                ("s3_event_reversion_budget", "0.00"),
                ("enable_chop_carry_rv", "false"),
                ("enable_carry_sleeve", "true"),
                ("s4_carry_budget", "0.15"),
                ("carry_min_pair_correlation", "0.65"),
                ("enable_hip3_xyz_tradfi", "false"),
                ("s5_tradfi_budget", "0.20"),
                ("tradfi_max_positions", "4"),
                ("enable_breadth_regime_gate", "false"),
                ("enable_beta_neutralization", "false"),
                ("enable_regime_budget_multipliers", "false"),
                ("enable_dynamic_sleeve_allocation", "false"),
                ("risk_per_trade_equity_pct", "0.0"),
                ("max_entry_24h_extension_pct", "0.0"),
                ("max_entry_ema24_atr_dev", "0.0"),
                ("enable_funding_hold_cost_gate", "false"),
                ("max_adverse_entry_funding_rate_hourly", "0.0"),
                ("max_open_positions", "8"),
                ("max_single_asset_weight", "0.15"),
                ("max_net_exposure_ratio_of_gross", "1.0"),
                ("solo_s1_max_weight", "0.0"),
                ("signal_exit_confirm_bars", "2"),
                ("stagnation_time_stop_hours", "0.0"),
                ("partial_tp_1r_enabled", "false"),
                ("profit_lock_tier2_trigger_pct", "0.0"),
                ("profit_lock_tier3_trigger_pct", "0.0"),
                ("max_take_profit_pct", "0.0"),
                ("take_profit_atr_mult", "12.0"),
                ("take_profit_default_pct", "0.50"),
                ("protective_stop_atr_mult", "5.0"),
                ("protective_stop_default_pct", "0.15"),
                ("max_protective_stop_pct", "0.0"),
                ("breakeven_trigger_r", "1.50"),
                ("early_loser_invalidation_enabled", "false"),
                ("short_bottom_guard_mode", "conjunctive"),
            ],
            Self::V3MedS1WithXyz => vec![
                ("s1_momentum_horizon_mode", "medium"),
                ("s1_residual_momentum_enabled", "false"),
                ("s1_momentum_weight", "0.70"),
                ("s1_carry_weight", "0.30"),
                ("enable_correlation_cluster_diversification", "false"),
                ("corr_cluster_max_corr_threshold", "0.75"),
                ("corr_cluster_max_same_side", "2"),
                ("corr_cluster_lookback_days", "30"),
                ("s1_carry_mom_budget", "0.88"),
                ("s2_trend_breakout_budget", "0.00"),
                ("s3_event_reversion_budget", "0.00"),
                ("enable_chop_carry_rv", "false"),
                ("enable_carry_sleeve", "false"),
                ("s4_carry_budget", "0.00"),
                ("carry_min_pair_correlation", "0.0"),
                ("enable_hip3_xyz_tradfi", "true"),
                ("s5_tradfi_budget", "0.12"),
                ("tradfi_max_positions", "3"),
                ("enable_breadth_regime_gate", "false"),
                ("enable_beta_neutralization", "false"),
                ("enable_regime_budget_multipliers", "false"),
                ("enable_dynamic_sleeve_allocation", "false"),
                ("risk_per_trade_equity_pct", "0.0"),
                ("max_entry_24h_extension_pct", "0.0"),
                ("max_entry_ema24_atr_dev", "0.0"),
                ("enable_funding_hold_cost_gate", "false"),
                ("max_adverse_entry_funding_rate_hourly", "0.0"),
                ("max_open_positions", "6"),
                ("max_single_asset_weight", "0.18"),
                ("max_net_exposure_ratio_of_gross", "1.0"),
                ("solo_s1_max_weight", "0.0"),
                ("signal_exit_confirm_bars", "2"),
                ("stagnation_time_stop_hours", "0.0"),
                ("partial_tp_1r_enabled", "false"),
                ("profit_lock_tier2_trigger_pct", "0.0"),
                ("profit_lock_tier3_trigger_pct", "0.0"),
                ("max_take_profit_pct", "0.0"),
                ("take_profit_atr_mult", "12.0"),
                ("take_profit_default_pct", "0.50"),
                ("protective_stop_atr_mult", "5.0"),
                ("protective_stop_default_pct", "0.15"),
                ("max_protective_stop_pct", "0.0"),
                ("breakeven_trigger_r", "1.50"),
                ("early_loser_invalidation_enabled", "false"),
                ("short_bottom_guard_mode", "conjunctive"),
            ],
        }
    }

    /// Applies all profile overrides into `cfg`.
    pub fn apply_to(&self, cfg: &mut ConfigMap) {
        for (k, v) in self.config_overrides() {
            cfg.insert(k, v);
        }
    }
}

/// Operator-controlled graduated runtime mode (`ACTIVE`, `DRAIN`, `PAUSED`, `HALTED`, `STANDBY`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum TradingRunMode {
    Active,
    Drain,
    Paused,
    Halted,
    Standby,
}

impl TradingRunMode {
    /// Strict parser rejecting unknown mode strings with [`AegisError::Validation`].
    pub fn parse_strict(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ACTIVE" => Ok(Self::Active),
            "DRAIN" => Ok(Self::Drain),
            "PAUSED" => Ok(Self::Paused),
            "HALTED" => Ok(Self::Halted),
            "STANDBY" => Ok(Self::Standby),
            other => Err(AegisError::Validation(format!(
                "Invalid trading_run_mode '{other}': expected ACTIVE, DRAIN, PAUSED, HALTED, or STANDBY"
            ))),
        }
    }

    /// Fault-tolerant parser defaulting unrecognized values safely to `Active`.
    pub fn parse(raw: &str) -> Self {
        Self::parse_strict(raw).unwrap_or(Self::Active)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Drain => "DRAIN",
            Self::Paused => "PAUSED",
            Self::Halted => "HALTED",
            Self::Standby => "STANDBY",
        }
    }

    pub fn display_badge(&self) -> &'static str {
        match self {
            Self::Active => "🟢 ACTIVE",
            Self::Drain => "🟡 DRAIN (CLOSE-ONLY)",
            Self::Paused => "🟠 PAUSED (HOLD)",
            Self::Halted => "🔴 HALTED (KILL-SWITCH)",
            Self::Standby => "⚪ STANDBY (LOOPS PAUSED)",
        }
    }

    /// Returns `true` only when new entries, scale-ins, and flip re-entries are permitted.
    pub fn allows_new_entries(&self) -> bool {
        matches!(self, Self::Active)
    }

    /// Returns `true` when automated signal exits (`CLOSE`, `REDUCE`, and close-part of `FLIP`) are permitted.
    pub fn allows_signal_exits(&self) -> bool {
        matches!(self, Self::Active | Self::Drain)
    }

    /// Returns `true` when background trading/polling loops may suspend (`STANDBY` requires flat book).
    pub fn suspends_background_loops(&self) -> bool {
        matches!(self, Self::Standby)
    }
}

/// Primary alert provider (`telegram` default, config-switchable to `discord` or `both`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AlertProvider {
    Telegram,
    Discord,
    Both,
}

impl AlertProvider {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "discord" => Self::Discord,
            "both" => Self::Both,
            _ => Self::Telegram,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Telegram => "telegram",
            Self::Discord => "discord",
            Self::Both => "both",
        }
    }
}

/// Hyperliquid perpetual 14-day weighted volume fee schedule tiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HyperliquidFeeTier {
    Wood,
    Bronze,
    Silver,
    Gold,
    Platinum,
    Diamond,
}

impl HyperliquidFeeTier {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "wood" => Some(Self::Wood),
            "bronze" => Some(Self::Bronze),
            "silver" => Some(Self::Silver),
            "gold" => Some(Self::Gold),
            "platinum" => Some(Self::Platinum),
            "diamond" => Some(Self::Diamond),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Wood => "wood",
            Self::Bronze => "bronze",
            Self::Silver => "silver",
            Self::Gold => "gold",
            Self::Platinum => "platinum",
            Self::Diamond => "diamond",
        }
    }

    pub fn from_14d_weighted_volume_usdc(volume_usdc: f64) -> Self {
        if !volume_usdc.is_finite() || volume_usdc < 5_000_000.0 {
            Self::Wood
        } else if volume_usdc >= 2_000_000_000.0 {
            Self::Diamond
        } else if volume_usdc >= 500_000_000.0 {
            Self::Platinum
        } else if volume_usdc >= 100_000_000.0 {
            Self::Gold
        } else if volume_usdc >= 25_000_000.0 {
            Self::Silver
        } else {
            Self::Bronze
        }
    }

    pub fn perpetual_fee_rates_bps(&self) -> (f64, f64) {
        match self {
            Self::Wood => (1.5, 4.5),
            Self::Bronze => (1.2, 4.0),
            Self::Silver => (0.8, 3.5),
            Self::Gold => (0.4, 3.0),
            Self::Platinum => (0.0, 2.8),
            Self::Diamond => (0.0, 2.6),
        }
    }
}

/// Returns Hyperliquid perpetual maker rebate in basis points from 14-day maker volume share percentage.
pub fn hyperliquid_maker_rebate_bps(maker_volume_share_pct: f64) -> f64 {
    if !maker_volume_share_pct.is_finite() || maker_volume_share_pct < 0.5 {
        0.0
    } else if maker_volume_share_pct >= 3.0 {
        0.3
    } else if maker_volume_share_pct >= 1.5 {
        0.2
    } else {
        0.1
    }
}

const HYPERLIQUID_K_PREFIX_COINS: &[&str] = &[
    "kPEPE", "kBONK", "kSHIB", "kFLOKI", "kLUNC", "kNEIRO", "kDOGS",
];

/// Extracts the HIP-3 perpetual DEX namespace prefix (e.g., `"xyz"` from `"xyz:NVDA"` or `"xyz:NVDA-USDC"`).
/// Returns `None` for native Hyperliquid perpetuals (`"BTC"`, `"BTC-USDC"`, `"BTC/USDC:USDC"`, `"kPEPE"`).
pub fn hip3_dex_prefix(coin_or_symbol: &str) -> Option<&str> {
    let trimmed = coin_or_symbol.trim();
    if trimmed.is_empty() {
        return None;
    }
    let base_part = trimmed.split('/').next().unwrap_or(trimmed).trim();
    let (raw_dex, raw_rest) = base_part.split_once(':')?;
    let dex = raw_dex.trim();
    let rest = raw_rest.trim();
    if !dex.is_ascii() || !rest.is_ascii() || rest.contains(':') {
        return None;
    }
    let ticker = if rest.len() > 5 && rest[rest.len() - 5..].eq_ignore_ascii_case("-usdc") {
        rest[..rest.len() - 5].trim()
    } else {
        rest
    };
    if dex.is_empty()
        || dex.len() > 16
        || !dex.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        || ticker.is_empty()
        || !ticker
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return None;
    }
    Some(dex)
}

/// Returns `true` when `coin_or_symbol` belongs to a HIP-3 TradFi DEX namespace (e.g., `"xyz:NVDA"` or `"xyz:BRENTOIL-USDC"`).
pub fn is_hip3_tradfi_coin(coin_or_symbol: &str) -> bool {
    hip3_dex_prefix(coin_or_symbol).is_some()
}

/// Normalizes any Hyperliquid coin or legacy symbol (`"BTC"`, `"BTC/USDC:USDC"`, `"BTC-USDC"`, `"kPEPE"`,
/// or HIP-3 DEX-prefixed `"xyz:NVDA"`, `"XYZ:NVDA-USDC"`) into canonical `(symbol, coin)` tuple:
/// `("BTC-USDC", "BTC")` or `("xyz:NVDA-USDC", "xyz:NVDA")`.
pub fn normalize_hyperliquid_symbol(raw: &str) -> Result<(String, String)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AegisError::Validation("Symbol cannot be empty".to_string()));
    }
    let base_part = trimmed.split('/').next().unwrap_or(trimmed).trim();
    if let Some((raw_dex, raw_rest)) = base_part.split_once(':') {
        let dex = raw_dex.trim();
        let rest = raw_rest.trim();
        if !dex.is_ascii() || !rest.is_ascii() || rest.contains(':') {
            return Err(AegisError::Validation(format!(
                "Invalid Hyperliquid coin symbol '{raw}'"
            )));
        }
        let ticker = if rest.len() > 5 && rest[rest.len() - 5..].eq_ignore_ascii_case("-usdc") {
            rest[..rest.len() - 5].trim()
        } else {
            rest
        };
        if dex.is_empty()
            || dex.len() > 16
            || !dex.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            || ticker.is_empty()
            || !ticker
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(AegisError::Validation(format!(
                "Invalid Hyperliquid coin symbol '{raw}'"
            )));
        }
        let coin = format!(
            "{}:{}",
            dex.to_ascii_lowercase(),
            ticker.to_ascii_uppercase()
        );
        let symbol = format!("{coin}-USDC");
        return Ok((symbol, coin));
    }

    let coin_part = base_part
        .split(['-', ':'])
        .next()
        .unwrap_or(base_part)
        .trim();
    if coin_part.is_empty()
        || !coin_part
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(AegisError::Validation(format!(
            "Invalid Hyperliquid coin symbol '{raw}'"
        )));
    }
    let coin = if let Some(canonical_k) = HYPERLIQUID_K_PREFIX_COINS
        .iter()
        .find(|&&c| c.eq_ignore_ascii_case(coin_part))
    {
        (*canonical_k).to_string()
    } else if coin_part.starts_with('k')
        && coin_part.len() > 1
        && coin_part
            .chars()
            .nth(1)
            .is_some_and(|c| c.is_ascii_uppercase())
    {
        format!("k{}", coin_part[1..].to_ascii_uppercase())
    } else {
        coin_part.to_ascii_uppercase()
    };
    let symbol = format!("{coin}-USDC");
    Ok((symbol, coin))
}

/// Typed key-value configuration snapshot loaded from MariaDB `system_config`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConfigMap(pub HashMap<String, String>);

impl ConfigMap {
    pub fn new() -> Self {
        Self(HashMap::new())
    }

    pub fn from_map(map: HashMap<String, String>) -> Self {
        Self(
            map.into_iter()
                .map(|(k, v)| (k.trim().to_ascii_lowercase(), v))
                .collect(),
        )
    }

    /// Populates a `ConfigMap` from `default_v2_system_config_seeds()`.
    pub fn from_defaults() -> Self {
        let mut cfg = Self::new();
        for (k, v, _, _) in default_v2_system_config_seeds() {
            cfg.insert(k, v);
        }
        cfg
    }

    pub fn insert(&mut self, key: impl Into<String>, val: impl Into<String>) {
        self.0
            .insert(key.into().trim().to_ascii_lowercase(), val.into());
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.0
            .get(key)
            .or_else(|| self.0.get(&key.trim().to_ascii_lowercase()))
    }

    pub fn get_str(&self, key: &str, default: &str) -> String {
        self.get(key)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| default.to_string())
    }

    pub fn get_f64(&self, key: &str, default: f64) -> f64 {
        self.get(key)
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .unwrap_or(default)
    }

    pub fn get_i64(&self, key: &str, default: i64) -> i64 {
        self.get(key)
            .and_then(|s| s.trim().parse::<i64>().ok())
            .unwrap_or(default)
    }

    pub fn get_usize(&self, key: &str, default: usize) -> usize {
        self.get(key)
            .and_then(|s| s.trim().parse::<usize>().ok())
            .unwrap_or(default)
    }

    pub fn get_bool(&self, key: &str, default: bool) -> bool {
        self.get(key)
            .map(|s| match s.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" | "on" => true,
                "false" | "0" | "no" | "off" => false,
                _ => default,
            })
            .unwrap_or(default)
    }

    pub fn risk_tier(&self) -> RiskTier {
        RiskTier::parse(&self.get_str("risk_tier", "standard"))
    }

    /// Resolves `(maker_fee_bps, taker_fee_bps, maker_rebate_bps)` from live exchange fees,
    /// Hyperliquid fee tier schedule, or explicit static overrides.
    pub fn effective_fee_rates_bps(&self) -> (f64, f64, f64) {
        if self.get_f64("live_exchange_taker_fee_bps", 0.0) > 0.0 {
            let live_maker = self
                .get_f64("live_exchange_maker_fee_bps", 0.0)
                .clamp(-5.0, 100.0);
            let live_taker = self
                .get_f64("live_exchange_taker_fee_bps", 0.0)
                .clamp(0.0, 100.0);
            if live_maker < 0.0 {
                return (0.0, live_taker, (-live_maker).clamp(0.0, 5.0));
            }
            return (live_maker, live_taker, 0.0);
        }

        let tier_defaults = self
            .get("fee_tier")
            .and_then(|s| HyperliquidFeeTier::parse(s))
            .map(|t| t.perpetual_fee_rates_bps())
            .unwrap_or((1.5, 4.5));
        let maker = self
            .get_f64("maker_fee_bps", tier_defaults.0)
            .clamp(0.0, 100.0);
        let taker = self
            .get_f64("taker_fee_bps", tier_defaults.1)
            .clamp(0.0, 100.0);
        let explicit_rebate = self.get_f64("maker_rebate_bps", 0.0).clamp(0.0, 1.0);
        let rebate = if explicit_rebate > 0.0 {
            explicit_rebate
        } else {
            hyperliquid_maker_rebate_bps(
                self.get_f64("backtest_maker_volume_share_pct", 0.0)
                    .clamp(0.0, 100.0),
            )
        };
        (maker, taker, rebate)
    }

    pub fn target_leverage_multiplier(&self) -> f64 {
        let tier = self.risk_tier();
        let custom = self
            .get("target_leverage_multiplier")
            .and_then(|v| v.trim().parse::<f64>().ok());
        if tier == RiskTier::Custom {
            tier.leverage_multiplier(custom)
        } else {
            tier.leverage_multiplier(None)
        }
    }

    pub fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::parse(&self.get_str("execution_mode", "TESTNET"))
    }

    pub fn paper_market_data_source(&self) -> PaperMarketDataSource {
        PaperMarketDataSource::parse(&self.get_str("paper_market_data_source", "offline"))
    }

    pub fn trading_run_mode(&self) -> TradingRunMode {
        TradingRunMode::parse(&self.get_str("trading_run_mode", "ACTIVE"))
    }

    pub fn alert_provider(&self) -> AlertProvider {
        AlertProvider::parse(&self.get_str("alert_provider", "telegram"))
    }

    /// Returns the reconciled live/testnet trading equity in USDC when either a positive
    /// `live_exchange_equity_usdc` or a positive `live_exchange_equity_synced_at_ms` exists,
    /// so a verified `$0.00` balance is never overwritten by paper/cap fallbacks.
    pub fn synced_live_equity_usdc(&self) -> Option<f64> {
        let live_eq = self.get_f64("live_exchange_equity_usdc", 0.0);
        let synced_at = self.get_i64("live_exchange_equity_synced_at_ms", 0);
        if live_eq.is_finite() && (live_eq > 0.0 || synced_at > 0) {
            Some(live_eq.max(0.0))
        } else {
            None
        }
    }
}

/// Resolves the workspace root directory.
pub fn resolve_project_root() -> PathBuf {
    if let Ok(env_root) = std::env::var("AEGIS_ROOT") {
        let p = PathBuf::from(env_root.trim());
        if p.is_dir() {
            return p;
        }
    }
    if let Ok(manifest_dir) = std::env::var("CARGO_MANIFEST_DIR") {
        let p = Path::new(&manifest_dir);
        if let Some(root) = p.parent().and_then(|parent| parent.parent()) {
            if root.join("Cargo.toml").is_file() {
                return root.to_path_buf();
            }
        }
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// Returns `true` when Hyperliquid `userAbstraction` indicates unified/portfolio collateral
/// where `spotClearinghouseState` USDC `total` already encompasses perp margin allocation.
pub fn is_unified_account_mode(mode: &str) -> bool {
    matches!(
        mode.trim().to_ascii_lowercase().as_str(),
        "unifiedaccount" | "portfoliomargin"
    )
}

/// Canonical default v2.0 `system_config` seed entries (`(key, value, value_type, description)`).
pub fn default_v2_system_config_seeds(
) -> Vec<(&'static str, &'static str, &'static str, &'static str)> {
    vec![
        ("platform_version", "3.2.0", "string", "Aegis Quant v3.2.0 Modular Five-Sleeve Engine"),
        ("execution_mode", "TESTNET", "string", "Execution routing mode: PAPER, TESTNET, or LIVE"),
        ("paper_market_data_source", "offline", "string", "Market-data feed for PAPER mode: offline (local DB only), testnet, or mainnet (read-only public feeds; /exchange and User WS stay blocked)"),
        ("trading_run_mode", "ACTIVE", "string", "Operator runtime control mode: ACTIVE, DRAIN (close-only), PAUSED (hold, SL/TP active), HALTED (flattened kill-switch), or STANDBY (flat + background loops suspended)"),
        ("trading_run_mode_reason", "", "string", "Operator reason or audit note for the latest trading_run_mode transition"),
        ("trading_run_mode_updated_at_ms", "0", "int", "Timestamp (ms) of the latest trading_run_mode transition (read-only)"),
        ("hyperliquid_testnet", "true", "bool", "Route orders and info queries to Hyperliquid Testnet when true"),
        ("hyperliquid_mainnet_url", "https://api.hyperliquid.xyz", "string", "Hyperliquid Mainnet API base URL"),
        ("hyperliquid_testnet_url", "https://api.hyperliquid-testnet.xyz", "string", "Hyperliquid Testnet API base URL"),
        ("hyperliquid_allowed_hosts", "api.hyperliquid.xyz,api.hyperliquid-testnet.xyz", "string", "Allowlisted Hyperliquid API hosts"),
        ("risk_tier", "standard", "string", "Active portfolio risk tier: conservative (0.65x), standard (1.00x; recommended default), aggressive (1.35x), extreme (1.85x), custom"),
        ("target_leverage_multiplier", "1.00", "float", "Active target leverage multiplier L_tier seeded at Standard (1.00x; 1.00 recommended)"),
        ("max_gross_leverage_x", "2.50", "float", "Hard portfolio gross leverage ceiling (2.50x)"),
        ("max_open_positions", "6", "int", "Hard cap on total concurrent active positions (OPEN + WORKING combined)"),
        ("min_entry_interval_sec", "150", "int", "Minimum cooldown interval in seconds between opening new positions (150s default)"),
        ("max_single_asset_weight", "0.15", "float", "Maximum single-asset portfolio weight cap (15% of equity at standard tier; 0.15 recommended)"),
        ("min_rebalance_delta_weight", "0.025", "float", "Minimum weight delta (2.5% of equity) required to submit a rebalance order"),
        ("min_order_notional_usdc", "12.0", "float", "Hyperliquid minimum order notional floor in USDC ($12.00)"),
        ("initial_paper_equity_usdc", "10000.0", "float", "Default starting equity in USDC for PAPER mode or empty account fallback"),
        ("live_exchange_equity_usdc", "0.0", "float", "Live Hyperliquid perp accountValue in USDC continuously synced by reconciler"),
        ("live_exchange_equity_synced_at_ms", "0", "int", "Timestamp (ms) of latest successful Hyperliquid clearinghouseState equity sync"),
        ("live_exchange_margin_used_usdc", "0.0", "float", "Latest synced Hyperliquid perp marginSummary.totalMarginUsed in USDC"),
        ("live_exchange_maintenance_margin_usdc", "0.0", "float", "Latest synced Hyperliquid perp maintenance margin used in USDC"),
        ("min_maintenance_margin_buffer_mult", "3.0", "float", "Minimum ratio of live equity to maintenance margin required before blocking risk-increasing entries (1.5-10.0)"),
        ("live_exchange_withdrawable_usdc", "0.0", "float", "Latest synced Hyperliquid perp withdrawable USDC balance"),
        ("live_exchange_open_orders_count", "0", "int", "Total resting Hyperliquid open orders from last reconcile (entry ALO + SL/TP triggers + passive closes)"),
        ("live_exchange_spot_usdc", "0.0", "float", "Latest synced Hyperliquid spot USDC balance (informational; segregated from perp margin)"),
        ("live_exchange_spot_synced_at_ms", "0", "int", "Timestamp (ms) of latest Hyperliquid spotClearinghouseState sync"),
        ("live_exchange_account_mode", "default", "string", "Latest synced Hyperliquid userAbstraction mode (default, unifiedAccount, portfolioMargin)"),
        ("live_exchange_perp_margin_equity_usdc", "0.0", "float", "Latest synced Hyperliquid perp clearinghouseState marginSummary.accountValue in USDC"),
        ("live_exchange_portfolio_pnl_json", "", "json", "Cached Hyperliquid portfolio perpDay/perpWeek/perpMonth/perpAllTime PnL snapshot JSON synced by reconciler (read-only)"),
        ("live_exchange_position_leverage_json", "", "json", "Cached per-coin Hyperliquid position leverage, margin type, and marginUsed snapshot JSON synced by reconciler (read-only)"),
        ("live_exchange_maker_fee_bps", "0.0", "float", "Synced account Hyperliquid maker fee tier in bps (signed; negative values credit maker rebates when live_exchange_taker_fee_bps > 0; read-only)"),
        ("live_exchange_taker_fee_bps", "0.0", "float", "Synced account Hyperliquid taker fee tier in bps (0 falls back to static taker_fee_bps; read-only)"),
        ("live_vault_info_json", "", "json", "Cached Hyperliquid vault portfolio snapshot JSON synced by reconciler (read-only; segregated from perp margin)"),
        ("priority_monitor_health_json", "", "json", "Cached 1s PriorityMonitor surveillance health snapshot JSON (read-only)"),
        ("ws_stream_status_json", "", "json", "Cached Hyperliquid WebSocket Market+User stream health snapshot JSON (read-only)"),
        ("hyperliquid_vault_address", "", "string", "Configured Hyperliquid Vault EVM address (0x...) tracked alongside active wallet vault deposits"),
        ("vault_role", "follower", "string", "Vault operating role: follower (Barbell/HLP), operator (Aegis-led User Vault), or none"),
        ("vault_target_allocation_pct", "0.0", "float", "Target percentage of combined wallet equity allocated to Hyperliquid vaults (0-100%, informational barbell benchmark)"),
        ("vault_profit_sweep_threshold_usdc", "0.0", "float", "Realized perp profit threshold in USDC (0 disables) for operator vault profit-sweep reminders"),
        ("vault_notes", "", "string", "Operator vault thesis, mandate, and maintenance notes (plain text, max 500 chars)"),
        ("risk_capital_cap_usdc", "1000.0", "float", "Optional user portfolio capital sizing cap in USDC (0 disables cap)"),
        ("risk_capital_cap_updated_at_ms", "0", "int", "Cutoff timestamp (ms; 0 disables legacy isolation) below which pre-cap holdings are excluded from active cap deleverage"),
        ("min_position_hold_sec", "900", "int", "Minimum hold duration in seconds before signal closes or auto-deleverage may target a newly filled position"),
        ("profit_gate_signal_exits", "false", "bool", "Block signal-driven CLOSE exits while estimated net PnL (after fees/funding) is below signal_exit_min_net_profit_pct; hard SL/TP/trailing stops and FLIP remain unrestricted"),
        ("signal_exit_min_net_profit_pct", "0.0025", "float", "Minimum estimated net profit fraction of entry notional (0.25% default) required before signal CLOSE may exit an open position when profit_gate_signal_exits=true"),
        ("max_entry_spread_bps", "10.0", "float", "Maximum allowed L2 bid-ask spread in basis points for new WORKING orders (10.0 bps default)"),
        ("max_entry_oracle_deviation_pct", "0.015", "float", "Maximum fractional divergence allowed between entry mid/mark price and oracle price (1.5% default)"),
        ("max_entry_mark_mid_bps", "40.0", "float", "Maximum mark-vs-mid dislocation in basis points allowed for fresh non-chop entries (0.0 disables; 40.0 recommended)"),
        ("min_entry_l2_depth_mult", "1.5", "float", "Minimum 15bps L2 book depth multiplier relative to target order notional on both sides"),
        ("min_entry_l2_depth_usdc", "150.0", "float", "Minimum absolute 15bps L2 book depth floor in USDC on both bid and ask sides"),
        ("max_daily_drawdown_pct", "0.15", "float", "Maximum 24h peak-to-trough uncapped equity drawdown fraction before halting new entries"),
        ("drawdown_tier1_pct", "0.05", "float", "Peak-to-trough drawdown threshold ratcheting gross exposure multiplier to 0.50x (5% default; 0.01-0.50)"),
        ("drawdown_tier2_pct", "0.10", "float", "Peak-to-trough drawdown threshold ratcheting gross exposure multiplier to 0.25x and freezing weakest sleeve (10% default; 0.02-0.75)"),
        ("drawdown_high_watermark_usdc", "0.0", "float", "Persisted uncapped equity high-watermark in USDC tracked by the graduated drawdown state machine"),
        ("min_equity_halt_usdc", "50.0", "float", "Minimum live equity floor in USDC below which ruin-halt blocks all new entries (R14-M12)"),
        ("risk_per_trade_equity_pct", "0.006", "float", "Risk-parity per-trade equity risk budget fraction (0.6% standard default; matches the 15% weight cap at a 4% stop; 0.0 disables the cap; 0.006 recommended)"),
        ("max_portfolio_heat_pct", "0.08", "float", "Maximum correlation-aware aggregate open stop-loss risk as a fraction of equity (8% default; 0.08 recommended)"),
        ("auto_deleverage_confirm_ticks", "2", "int", "Consecutive breach ticks required before AUTO_DELEVERAGE closes OPEN holdings (1-5)"),
        ("scanner_interval_ms", "3000", "int", "Full-exchange 150+ perp scanner cadence in milliseconds (3s)"),
        ("priority_monitor_interval_ms", "1000", "int", "High-frequency priority watchlist & active order monitor cadence in milliseconds (1s)"),
        ("core_min_day_volume_usdc", "2000000.0", "float", "Minimum 24h USDC volume on Mainnet ($2M) for Core S1/S2 eligibility"),
        ("event_min_day_volume_usdc", "500000.0", "float", "Minimum 24h USDC volume on Mainnet ($500k) for Event S3 eligibility"),
        ("core_min_open_interest_usdc", "5000000.0", "float", "Minimum open interest on Mainnet ($5M) for Core S1/S2 eligibility"),
        ("event_min_open_interest_usdc", "100000.0", "float", "Minimum open interest on Mainnet ($100k) for Event S3 eligibility"),
        ("testnet_core_min_day_volume_usdc", "50000.0", "float", "Minimum 24h USDC volume on Testnet ($50k) for Core S1/S2 eligibility"),
        ("testnet_event_min_day_volume_usdc", "50000.0", "float", "Minimum 24h USDC volume on Testnet ($50k) for Event S3 eligibility"),
        ("testnet_core_min_open_interest_usdc", "50000.0", "float", "Minimum open interest on Testnet ($50k) for Core S1/S2 eligibility"),
        ("testnet_event_min_open_interest_usdc", "50000.0", "float", "Minimum open interest on Testnet ($50k) for Event S3 eligibility"),
        ("eligibility_exit_hysteresis_mult", "0.75", "float", "Schmitt-trigger exit liquidity floor multiplier for already-eligible or held assets (0.50-1.00; 0.75 = stay eligible down to 75% of entry vol/OI floor)"),
        ("enforce_cross_margin_before_entry", "true", "bool", "Enforce Hyperliquid cross margin via activeAssetData + updateLeverage before placing any flat live entry order (fail closed on error)"),
        ("target_cross_leverage", "10", "int", "Target cross-margin leverage integer (1-50, clamped to asset max_leverage) sent when switching isolated assets to cross margin"),
        ("s1_carry_mom_budget", "0.40", "float", "Sleeve 1 (Cross-Sectional Carry-Momentum & Beta Hedge) base portfolio weight budget"),
        ("s2_trend_breakout_budget", "0.35", "float", "Sleeve 2 (Breadth-Confirmed Multi-Speed Trend & Live 3s Breakout) base portfolio weight budget"),
        ("s3_event_reversion_budget", "0.10", "float", "Sleeve 3 (Live Capitulation Flush & Funding Dislocation) base portfolio weight budget"),
        ("s1_residual_momentum_enabled", "true", "bool", "Use BTC-residualized returns for Sleeve 1 cross-sectional momentum scoring when BTC bars are available"),
        ("s1_momentum_weight", "0.55", "float", "Explicit blend weight on Sleeve 1 momentum score relative to orthogonal carry score (0.0-1.0)"),
        ("s1_carry_weight", "0.45", "float", "Explicit blend weight on Sleeve 1 orthogonal funding carry score relative to momentum score (0.0-1.0)"),
        ("s1_momentum_horizon_mode", "fast", "string", "Sleeve 1 momentum lookback profile: fast (1d/3d/7d legacy), medium (7d/14d/21d horizon-scaled), or blend (3d/7d/21d)"),
        ("s2_continuous_scoring_enabled", "true", "bool", "Enable continuous ATR-normalized trend gap scoring in Sleeve 2 alongside discrete trend alignment"),
        ("enable_funding_forecast_model", "true", "bool", "Enable predictive hourly funding forecast model blending EWMA, predicted/premium, spot, and OI pressure"),
        ("enable_dynamic_sleeve_allocation", "true", "bool", "Dynamically tilt sleeve budgets toward trailing risk-adjusted Sharpe shrunk toward static priors"),
        ("dynamic_sleeve_lookback_days", "90", "int", "Trailing lookback window in days for dynamic sleeve Sharpe estimation (14-365)"),
        ("dynamic_sleeve_shrinkage", "0.50", "float", "Shrinkage weight toward static sleeve budget priors in dynamic allocation (0.0-1.0)"),
        ("enable_carry_sleeve", "true", "bool", "Enable the dedicated delta-neutral funding carry sleeve (Sleeve 4)"),
        ("s4_carry_budget", "0.15", "float", "Sleeve 4 delta-neutral carry sleeve gross portfolio weight budget (0.15 default)"),
        ("carry_max_pairs", "3", "int", "Maximum simultaneous delta-neutral carry pairs (1-4)"),
        ("carry_min_spread_bps", "0.75", "float", "Minimum net long/short hourly funding spread in bps required to open a carry pair (0.75 bps/hr default)"),
        ("carry_min_hold_edge_mult", "2.0", "float", "Minimum expected 24h carry spread multiple over round-trip execution cost required to open a carry pair (0.5-10.0)"),
        ("carry_spread_compress_exit_ratio", "0.50", "float", "Minimum fraction of entry funding spread below which an open carry pair exits on spread compression (0.10-0.95)"),
        ("carry_flip_exit_hours", "2.0", "float", "Maximum consecutive hours a carry pair funding spread may remain inverted before exiting (0.5-24.0)"),
        ("carry_sl_pct", "0.018", "float", "Legacy fixed fractional protective basis stop-loss distance for Sleeve 4 carry pair legs (1.8% default; superseded by carry_pair_sl_pct and carry_leg_emergency_sl_pct)"),
        ("carry_pair_sl_pct", "0.030", "float", "Combined net-PnL (basis + accrued funding) stop-loss fraction of average leg notional for Sleeve 4 carry pairs (0.0 disables; 0.030 recommended)"),
        ("carry_leg_emergency_sl_pct", "0.060", "float", "Fixed fractional exchange-native single-leg catastrophe stop-loss distance for Sleeve 4 carry legs (0.02-0.25; 0.060 recommended)"),
        ("carry_unhedged_max_hold_hours", "2.0", "float", "Maximum hold hours to retain an unhedged Sleeve 4 carry leg when no opposite hedge exists (0.0 disables; 2.0 recommended)"),
        ("carry_max_pair_beta_gap", "0.25", "float", "Maximum absolute market-beta gap between the two legs of a carry pair"),
        ("carry_min_pair_correlation", "0.0", "float", "Minimum trailing pairwise return correlation required between Sleeve 4 carry pair legs (0.0 disables; 0.0-0.95)"),
        ("carry_min_oi_usdc", "15000000.0", "float", "Minimum open interest in USDC for carry-pair candidates ($15M)"),
        ("carry_min_day_volume_usdc", "2000000.0", "float", "Minimum 24h USDC volume for carry-pair candidates ($2M)"),
        ("carry_max_hold_hours", "120.0", "float", "Maximum hold hours before recycling a carry pair (5 days)"),
        ("enable_hip3_xyz_tradfi", "false", "bool", "Enable HIP-3 TradFi multi-DEX ingestion and dedicated Sleeve 5 (1d reversion, 24h carry, and 7d trend)"),
        ("hip3_tradfi_dex_name", "xyz", "string", "HIP-3 perpetual DEX namespace ingested for Sleeve 5 TradFi assets (lowercase [a-z0-9_], 1-16 chars)"),
        ("s5_tradfi_budget", "0.20", "float", "Sleeve 5 (HIP-3 TradFi Reversion, Carry & 7d Trend) gross portfolio weight budget (0.0-1.50)"),
        ("tradfi_reversion_weight", "0.45", "float", "Sleeve 5 blend weight on 1-day mean reversion component (0.0-1.0)"),
        ("tradfi_carry_weight", "0.30", "float", "Sleeve 5 blend weight on 24-hour funding carry component (0.0-1.0)"),
        ("tradfi_trend_7d_weight", "0.25", "float", "Sleeve 5 blend weight on 7-day trend component (0.0-1.0)"),
        ("tradfi_max_positions", "4", "int", "Maximum concurrent Sleeve 5 HIP-3 TradFi positions (1-20)"),
        ("tradfi_min_raw_atr_bps", "12.0", "float", "Minimum 4h raw ATR volatility floor in bps for HIP-3 TradFi liquidity admission (2.0-100.0)"),
        ("tradfi_min_day_volume_usdc", "500000.0", "float", "Minimum 24h USDC volume for HIP-3 TradFi Sleeve 5 eligibility ($500k default)"),
        ("tradfi_min_open_interest_usdc", "15000000.0", "float", "Minimum open interest in USDC for HIP-3 TradFi Sleeve 5 eligibility ($15M default; C62 Opt1)"),
        ("tradfi_stop_atr_mult", "5.0", "float", "Sleeve 5 HIP-3 TradFi ATR multiplier for protective stop-loss (0.5-6.0)"),
        ("tradfi_stop_default_pct", "0.080", "float", "Sleeve 5 HIP-3 TradFi fallback protective stop-loss percentage (0.003-0.15)"),
        ("tradfi_max_stop_pct", "0.0", "float", "Sleeve 5 HIP-3 TradFi hard cap on protective stop-loss percentage (0.0 disables; 0.0-0.25)"),
        ("tradfi_min_stop_pct", "0.0025", "float", "Sleeve 5 HIP-3 TradFi minimum stop floor fraction for FX and equity indices (0.0005-0.05)"),
        ("tradfi_tp_atr_mult", "12.0", "float", "Sleeve 5 HIP-3 TradFi ATR multiplier for take-profit target (1.0-15.0)"),
        ("tradfi_tp_default_pct", "0.250", "float", "Sleeve 5 HIP-3 TradFi fallback take-profit percentage (0.005-0.30)"),
        ("tradfi_max_tp_pct", "0.0", "float", "Sleeve 5 HIP-3 TradFi hard cap on take-profit percentage (0.0 disables; 0.0-0.40)"),
        ("tradfi_breakeven_trigger_r", "1.50", "float", "Sleeve 5 HIP-3 TradFi breakeven ratchet trigger multiple of initial risk R0 (0.25-1.50)"),
        ("tradfi_stagnation_time_stop_hours", "0.0", "float", "Sleeve 5 HIP-3 TradFi stagnation time-stop max hold hours for low-MFE trades (0.0 disables; 0.0-168.0)"),
        ("tradfi_stop_out_cooldown_sec", "14400", "int", "Sleeve 5 HIP-3 TradFi cooldown seconds after stop-out (0-86400)"),
        ("tradfi_early_loser_invalidation_enabled", "false", "bool", "Enable Sleeve 5 HIP-3 TradFi early-loser invalidation independently of crypto S1"),
        ("tradfi_signal_exit_confirm_bars", "2", "int", "Consecutive closed bars required before non-emergency Sleeve 5 ACTION_CLOSE (1-5)"),
        ("tradfi_signal_mode", "trend_carry", "string", "Sleeve 5 signal construction mode: pullback_carry, trend_carry, or reversion_carry"),
        ("tradfi_entry_min_composite", "0.20", "float", "Minimum absolute composite score required to open a fresh Sleeve 5 position (0.0-0.95)"),
        ("tradfi_hold_min_composite", "0.06", "float", "Minimum absolute composite score required to continue holding an open Sleeve 5 position (0.0-0.95)"),
        ("tradfi_shock_veto_atr", "2.25", "float", "ATR shock excursion threshold beyond which Sleeve 5 vetoes counter-shock reversion (0.5-10.0)"),
        ("tradfi_sizing_vol_floor", "0.15", "float", "Annualized volatility floor used in Sleeve 5 inverse-vol weight sizing (0.02-1.00)"),
        ("tradfi_max_single_weight", "0.06", "float", "Maximum gross portfolio weight allocated to any single Sleeve 5 HIP-3 TradFi asset (0.01-0.50)"),
        ("tradfi_min_edge_to_cost_mult", "2.5", "float", "Minimum 1-day asset volatility multiple over round-trip cost required for fresh Sleeve 5 entries (0.0-20.0)"),
        ("tradfi_block_weekend_entries", "true", "bool", "Block fresh Sleeve 5 entries during TradFi weekend closure (Fri 21:00 UTC - Sun 22:00 UTC)"),
        ("tradfi_sleeve_max_drawdown_pct", "0.05", "float", "Per-sleeve Sleeve 5 drawdown circuit breaker as fraction of initial equity (0.0 disables; 0.0-0.50)"),
        ("enable_correlation_cluster_diversification", "false", "bool", "Apply causal same-direction inverse-correlation-cluster weight scaling across directional candidates"),
        ("corr_cluster_strength", "1.0", "float", "Penalty strength on same-side pairwise return correlation load when cluster diversification is enabled (0.0-5.0)"),
        ("corr_cluster_power", "2.0", "float", "Exponent applied to positive pairwise return correlations in cluster load penalty (1.0-4.0)"),
        ("corr_cluster_lookback_days", "30", "int", "Trailing lookback window in days for causal pairwise return correlation estimation (5-180)"),
        ("corr_cluster_max_corr_threshold", "0.0", "float", "Pairwise correlation threshold above which fresh same-direction entries are capped per cluster (0.0 disables; 0.0-0.99)"),
        ("corr_cluster_max_same_side", "2", "int", "Maximum concurrent same-direction assets allowed within a correlated cluster above corr_cluster_max_corr_threshold (1-20)"),
        ("enable_beta_neutralization", "true", "bool", "Scale same-side exposure on high-beta names toward the portfolio beta-neutral projection"),
        ("beta_neutralization_mode", "subspace_projection", "string", "Portfolio beta neutralization mode: subspace_projection, btc_hedge_leg, or beta_tilt"),
        ("max_portfolio_sigma_pct", "0.55", "float", "Maximum annualized portfolio covariance volatility ceiling (55% default; 0.05-2.00)"),
        ("portfolio_vol_target", "0.30", "float", "Target annualised portfolio volatility for the gross multiplier (0 disables)"),
        ("vol_target_min_mult", "0.40", "float", "Minimum volatility-target gross multiplier"),
        ("vol_target_max_mult", "1.40", "float", "Maximum volatility-target gross multiplier"),
        ("portfolio_risk_correlation", "0.60", "float", "Average pairwise correlation used for correlation-aware portfolio heat (0-1)"),
        ("enable_chop_carry_rv", "true", "bool", "Enable RotationalChop regime detection and Sleeve 3 market-neutral EMA24 dispersion + carry pairs"),
        ("chop_er_enter_threshold", "0.34", "float", "Universe 12h Kaufman Efficiency Ratio threshold at or below which RotationalChop activates"),
        ("chop_er_exit_threshold", "0.42", "float", "Universe 12h Kaufman Efficiency Ratio threshold above which RotationalChop exits (hysteresis)"),
        ("chop_coin_er24_max", "0.34", "float", "Maximum per-coin 24h Efficiency Ratio allowed for new CHOP_CARRY_RV_PAIR legs"),
        ("chop_carry_rv_budget", "0.80", "float", "Maximum post-leverage gross portfolio weight budget across CHOP_CARRY_RV_PAIR legs"),
        ("chop_leg_weight", "0.20", "float", "Target post-leverage portfolio weight magnitude per leg in CHOP_CARRY_RV_PAIR"),
        ("chop_disp_weight", "0.85", "float", "Weight on demeaned 24h EMA ATR-dispersion term in CHOP_CARRY_RV_PAIR alpha"),
        ("chop_carry_bonus_mult", "2.20", "float", "Multiplier on tanh(-demeaned_funding / 0.00025) carry bonus in CHOP_CARRY_RV_PAIR alpha"),
        ("chop_min_leg_score", "0.90", "float", "Minimum single-leg directional alpha score required for CHOP_CARRY_RV_PAIR selection"),
        ("chop_min_pair_score", "2.10", "float", "Minimum combined (alpha_long - alpha_short) spread required to open a matched CHOP_CARRY_RV_PAIR"),
        ("chop_max_pairs", "2", "int", "Maximum simultaneous matched Long/Short pairs in RotationalChop (1-6)"),
        ("chop_tp_pct", "0.020", "float", "Fixed fractional take-profit distance for CHOP_CARRY_RV_PAIR legs (2.0% default)"),
        ("chop_sl_pct", "0.026", "float", "Fixed fractional protective stop-loss distance for CHOP_CARRY_RV_PAIR legs (2.6% default)"),
        ("chop_max_adverse_funding_hourly", "0.00025", "float", "Maximum adverse hourly funding rate tolerated on a CHOP_CARRY_RV_PAIR leg (2.5 bps/hr)"),
        ("chop_mainnet_max_abs_funding_hourly", "0.00060", "float", "Mainnet distress filter: max absolute hourly funding rate allowed on LIVE chop pair candidates (6.0 bps/hr)"),
        ("chop_mainnet_min_oi_usdc", "15000000.0", "float", "Minimum open interest in USDC required for LIVE Mainnet Tier-1 chop pair candidates ($15M)"),
        ("chop_testnet_min_oi_usdc", "50000.0", "float", "Minimum open interest in USDC required for TESTNET/PAPER chop pair candidates ($50k)"),
        ("chop_min_max_leverage", "10.0", "float", "Minimum exchange max_leverage required for Tier-1 chop pair candidates (10x)"),
        ("chop_max_hold_hours", "18.0", "float", "Maximum hold hours before recycling non-carry-earning CHOP_CARRY_RV_PAIR legs"),
        ("chop_exit_cooldown_sec", "1800", "int", "Minimum post-exit cooldown in seconds for CHOP_CARRY_RV_PAIR legs across TP, stop-out, signal close, and exchange-flat exits (1800 recommended)"),
        ("chop_max_oracle_basis_bps", "100.0", "float", "Maximum mark-vs-oracle basis in bps permitted for CHOP_CARRY_RV_PAIR pool admission (0.0 falls back to max_entry_oracle_deviation_pct; 100.0 recommended)"),
        ("chop_max_mark_mid_bps", "40.0", "float", "Maximum mark-vs-mid dislocation in bps permitted for CHOP_CARRY_RV_PAIR pool admission (0.0 disables; 40.0 recommended)"),
        ("chop_testnet_max_abs_funding_hourly", "0.0", "float", "Testnet/paper distress filter: max absolute hourly funding rate allowed on chop pair candidates (0.0 disables; 0.00060 recommended)"),
        ("chop_unhedged_max_hold_hours", "0.0", "float", "Maximum hold hours to retain an unhedged CHOP_CARRY_RV_PAIR leg when no opposite hedge exists (0.0 disables; 2.0 recommended)"),
        ("chop_suppress_in_bear_breadth", "false", "bool", "Suppress RotationalChop activation when underlying macro breadth is BearContraction"),
        ("chop_exit_counter_breadth_directional", "false", "bool", "Immediately close non-chop directional positions inside RotationalChop when breadth flips strongly against them"),
        ("chop_directional_short_exit_breadth", "0.55", "float", "Breadth threshold at or above which non-chop directional SHORTs close inside RotationalChop (symmetric 1.0 - x closes LONGs)"),
        ("regime_entry_confirm_bars", "1", "int", "Consecutive closed bars in a new Bull/Bear macro regime bias before opening fresh directional S1/S2 entries (1-6)"),
        ("require_s2_confirm_longs_outside_bull", "false", "bool", "Require S2 bullish trend alignment (> 0) for fresh non-S3 LONG entries outside bull regimes"),
        ("solo_s1_max_weight", "0.10", "float", "Maximum post-leverage weight cap for unconfirmed solo-S1 entries when S2 trend alignment is 0 (0.0 disables; 0.10 recommended)"),
        ("max_entry_24h_extension_pct", "0.07", "float", "Maximum same-direction 24h price extension fraction allowed for fresh non-S3 entries (0.0 disables; 0.07 recommended)"),
        ("max_entry_72h_extension_pct", "0.0", "float", "Maximum same-direction 72h range-extreme extension fraction allowed for fresh non-S3 entries when near 72h extreme (0.0 disables; 0.12 recommended)"),
        ("max_entry_ema24_atr_dev", "2.5", "float", "Maximum same-direction EMA24 ATR-deviation multiple allowed for fresh non-S3 entries (0.0 disables; 2.5 recommended)"),
        ("short_bottom_guard_mode", "disjunctive", "string", "Short range-bottom guard mode for S1/S2 ('disjunctive' baseline, 'bear_conjunctive' recommended for BearContraction bear-flag continuation, or 'conjunctive')"),
        ("enable_breadth_regime_gate", "true", "bool", "Gate counter-regime short/long entries when market breadth signals strong expansion/contraction"),
        ("breadth_bull_block_shorts_threshold", "0.68", "float", "Bullish breadth threshold above which counter-regime short entries are blocked"),
        ("breadth_bear_block_longs_threshold", "0.32", "float", "Bearish breadth threshold below which counter-regime long entries are blocked"),
        ("early_loser_invalidation_enabled", "true", "bool", "Allow immediate exit of underwater losers on trend/momentum invalidation without holding full 900s floor"),
        ("early_loser_r0_mult", "0.25", "float", "Fraction of initial entry_r0 stop distance required before early_loser_invalidation bypasses min_position_hold_sec (0.05-1.0)"),
        ("early_loser_max_loss_pct", "0.009", "float", "Maximum fractional loss hurdle cap for early_loser_invalidation bypass (0.003-0.10)"),
        ("early_loser_min_hold_sec", "120", "int", "Minimum hold duration in seconds before early_loser_invalidation may bypass min_position_hold_sec (60-14400)"),
        ("hysteresis_s1_reversal_mom_threshold", "0.08", "float", "Held-position S1 momentum reversal magnitude threshold"),
        ("hysteresis_s1_support_composite_threshold", "0.025", "float", "Held-position S1 composite support threshold"),
        ("protective_stop_atr_mult", "2.2", "float", "Protective trailing stop distance multiplier in ATR units"),
        ("protective_stop_default_pct", "0.04", "float", "Default protective stop distance fraction of entry price (4.0%)"),
        ("max_protective_stop_pct", "0.055", "float", "Maximum protective 1R stop distance fraction of reference price (0.0 disables cap; 0.055 recommended)"),
        ("breakeven_trigger_r", "0.80", "float", "MFE excursion multiple in R-units activating the breakeven stop lock (0.80 recommended)"),
        ("breakeven_trigger_max_pct", "0.15", "float", "Maximum excursion fraction of entry price required to arm Tier-1 profit-lock (0.0 disables cap; 0.15 recommended)"),
        ("breakeven_lock_r", "0.05", "float", "Profit lock multiple in R-units applied when breakeven tier activates"),
        ("breakeven_min_lock_pct", "0.0", "float", "Minimum fee-safe profit-lock distance fraction from entry price once excursion >= 2x floor (0.0-0.05)"),
        ("profit_lock_tier2_trigger_pct", "0.025", "float", "Mid-runner MFE excursion fraction arming Tier-2 percentage profit-lock (0.0 disables; 0.025 recommended)"),
        ("profit_lock_tier2_floor_pct", "0.010", "float", "Minimum profit-lock distance fraction locked when Tier-2 triggers (0.0 disables; 0.010 recommended)"),
        ("profit_lock_tier3_trigger_pct", "0.036", "float", "Strong-runner MFE excursion fraction arming Tier-3 percentage profit-lock (0.0 disables; 0.036 recommended)"),
        ("profit_lock_tier3_floor_pct", "0.020", "float", "Minimum profit-lock distance fraction locked when Tier-3 triggers (0.0 disables; 0.020 recommended)"),
        ("chop_profit_lock_enabled", "false", "bool", "Enable deterministic chop-regime profit-lock ratchet on crypto positions in DEFENSIVE_CHOP/NEUTRAL_ROTATION"),
        ("chop_profit_lock_mfe_pct", "0.10", "float", "Minimum MFE fraction of entry price arming chop-regime profit lock (0.03-0.50)"),
        ("chop_profit_lock_pullback_ratio", "0.40", "float", "Peak MFE pullback fraction triggering chop-regime stop lock; 0.40 locks 60% of MFE (0.15-0.80)"),
        ("chop_profit_lock_min_floor_pct", "0.02", "float", "Minimum locked profit fraction of entry price when chop-regime profit lock arms (0.005-0.20)"),
        ("signal_first_catastrophe_stop_enabled", "false", "bool", "Decouple initial crypto protective stop to a hard catastrophe floor while keeping canonical ATR entry_r0 for Chandelier trailing and heat"),
        ("catastrophe_stop_pct", "0.30", "float", "Hard exchange-native catastrophe stop fraction of entry price when signal_first_catastrophe_stop_enabled=true (0.15-0.50)"),
        ("stagnation_time_stop_hours", "12.0", "float", "Hours open below stagnation_min_mfe_r before closing stagnant position (0 disables)"),
        ("stagnation_min_mfe_r", "0.35", "float", "Minimum MFE in R-units required to keep a trade exempt from stagnation time-stop"),
        ("take_profit_atr_mult", "3.8", "float", "Take-profit target distance multiplier in ATR units (~1.73x reward-to-risk vs 2.2x ATR stop; 3.8 recommended)"),
        ("take_profit_default_pct", "0.070", "float", "Default take-profit target distance fraction of entry price (7.0%; ~1.75x vs 4.0% default stop; 0.070 recommended)"),
        ("max_take_profit_pct", "0.085", "float", "Maximum take-profit target distance fraction of reference price (0.0 disables cap; 0.085 recommended)"),
        ("partial_tp_1r_enabled", "true", "bool", "Take partial take-profit on directional positions once unrealized excursion reaches partial_tp_1r_trigger_r"),
        ("partial_tp_1r_trigger_r", "1.0", "float", "Unrealized excursion multiple in R-units triggering partial take-profit trim (0.5-3.0)"),
        ("partial_tp_1r_fraction", "0.45", "float", "Fraction of open directional position closed on 1R partial take-profit trigger (0.10-0.75)"),
        ("stop_out_cooldown_sec", "1800", "int", "Post-stop-out asset cooldown duration in seconds (30 minutes)"),
        ("max_alo_chase_ticks", "3", "int", "Maximum 1-second ALO maker limit chase attempts before IOC crossing or cancel"),
        ("alo_chase_threshold_bps", "8.0", "float", "Mid-price drift threshold in basis points triggering a 1s ALO limit price chase"),
        ("max_alo_chase_drift_bps", "60.0", "float", "Maximum cumulative ALO chase drift in bps from initial working limit price before abort"),
        ("max_alo_oracle_drift_bps", "150.0", "float", "Maximum ALO chase drift in bps from oracle price before abort"),
        ("chase_reject_cooldown_sec", "300", "int", "CHURN_GUARD cooldown in seconds after chase abort, repeated rejects, or ALO expiries"),
        ("entry_ioc_max_slippage_bps", "25.0", "float", "Maximum adverse slippage in bps allowed on entry chase-to-IOC escalation"),
        ("sl_trigger_limit_band_bps", "100.0", "float", "Stop-Limit protective trigger limit slippage band in bps (1.0% default)"),
        ("passive_close_rest_sec", "8", "int", "Seconds to rest maker-first reduce-only close order before IOC ladder escalation"),
        ("priority_unmonitored_alert_ticks", "10", "int", "Consecutive degraded 1s priority monitor ticks before firing CRITICAL unmonitored alert"),
        ("hl_reject_backoff_threshold", "3", "int", "Exchange rejects within 15m window triggering chase_reject_cooldown_sec"),
        ("alo_expiry_backoff_threshold", "2", "int", "ALO expiries within 30m window triggering full chase_reject_cooldown_sec"),
        ("trigger_oracle_fallback_basis_bps", "50.0", "float", "Mark-vs-oracle basis threshold in bps switching 1s surveillance to oracle price"),
        ("emergency_ioc_breach_pct", "0.015", "float", "Stop-breach gap fraction bypassing passive close wait for immediate IOC exit"),
        ("hl_rest_weight_limit_per_min", "900", "int", "Self-imposed Hyperliquid REST weight budget per minute (300-1150)"),
        ("candle_refresh_max_assets", "30", "int", "Maximum non-active top-volume assets refreshed per candle cycle"),
        ("backtest_warmup_bars", "24", "int", "Number of warmup bars preceding backtest evaluation window (1-500)"),
        ("backtest_cost_stress_mult", "1.0", "float", "Cost-stress multiplier applied to backtest maker/taker fees and slippage (1.0-5.0)"),
        ("backtest_half_spread_bps", "1.5", "float", "Simulated half bid-ask spread in bps applied to backtest fill execution modeling (0.0-50.0)"),
        ("backtest_impact_coeff_bps", "8.0", "float", "Simulated square-root market impact coefficient in bps for backtest fill modeling (0.0-100.0)"),
        ("backtest_simulated_latency_ms", "200", "int", "Simulated order submission latency in milliseconds for backtest fill modeling (0-5000)"),
        ("backtest_enable_queue_partial_fills", "true", "bool", "Simulate passive maker queue priority and partial fills during historical backtests"),
        ("backtest_maker_volume_share_pct", "0.0", "float", "Simulated 14-day Hyperliquid maker volume share percentage for backtest rebate tier resolution (0.0-100.0; >=0.5% -> 0.1 bps, >=1.5% -> 0.2 bps, >=3.0% -> 0.3 bps)"),
        ("enable_twap_execution", "true", "bool", "Route large or thin-book orders via Hyperliquid native TWAP slices when walk-cost thresholds trigger"),
        ("twap_min_notional_usdc", "50000.0", "float", "Minimum order notional in USDC triggering native Hyperliquid TWAP execution ($50k default)"),
        ("twap_min_depth_fraction", "0.05", "float", "Minimum order notional fraction of 15bps L2 depth triggering native Hyperliquid TWAP execution (0.005-1.0)"),
        ("twap_duration_minutes", "15", "int", "Default Hyperliquid native TWAP execution duration in minutes (5-10080)"),
        ("twap_randomize", "true", "bool", "Randomize Hyperliquid native TWAP slice timing intervals to reduce footprint"),
        ("enable_scale_order_entries", "true", "bool", "Split qualifying passive S2 trend entries across laddered post-only ALO scale limit orders"),
        ("walk_cost_impact_coeff_bps", "8.0", "float", "Square-root market impact coefficient in bps used by live order walk-cost capping (0.0-100.0)"),
        ("signal_timeframe", "4h", "string", "Canonical bar timeframe used for multi-sleeve signal generation and ATR stops (1m, 5m, 15m, 1h, 4h, 1d)"),
        ("wall_clock_normalize_indicators", "true", "bool", "Normalize indicator lookbacks by bar duration wall-clock time across timeframes"),
        ("s3_strict_admission_enabled", "true", "bool", "Enforce strict Sleeve 3 capitulation flush and funding dislocation admission filters"),
        ("enable_scale_in_out_rebalance", "true", "bool", "Allow incremental scale-in and scale-out rebalance orders on existing open positions"),
        ("scale_in_min_atr_mult", "0.25", "float", "Minimum ATR multiple spacing required between same-side scale-in entries (0.25 ATR default)"),
        ("scale_in_min_spacing_bps", "15.0", "float", "Minimum price spacing floor in basis points between same-side scale-in entries (15.0 bps default)"),
        ("scale_in_reduce_cooldown_sec", "900", "int", "Minimum cooldown in seconds after a scale-in fill before a non-emergency ACTION_REDUCE trim (900s default)"),
        ("reduce_min_net_edge_bps", "8.0", "float", "Minimum net profit edge in basis points above round-trip fees required for non-emergency ACTION_REDUCE trims (8.0 bps default)"),
        ("enforce_slot_spread_weight_cap", "false", "bool", "Cap per-position weight by slot-spread leverage quota when enabled"),
        ("max_entries_per_bar", "0", "int", "Maximum new entries permitted per signal bar (0 disables bar-level cap)"),
        ("enable_regime_budget_multipliers", "true", "bool", "Apply directional regime multipliers in chop and neutral breadth regimes"),
        ("chop_long_weight_mult", "0.50", "float", "Long target weight multiplier in CHOP regime when regime budget multipliers are enabled"),
        ("chop_short_weight_mult", "0.65", "float", "Short target weight multiplier in CHOP regime when regime budget multipliers are enabled"),
        ("neutral_long_weight_mult", "0.65", "float", "Long target weight multiplier in NEUTRAL regime when regime budget multipliers are enabled"),
        ("signal_exit_confirm_bars", "1", "int", "Consecutive signal bars required to confirm a signal-driven close exit (1-5)"),
        ("suppress_direct_flips", "false", "bool", "Close existing position instead of direct single-step side flip when true"),
        ("max_net_exposure_ratio_of_gross", "0.6", "float", "Maximum allowed net exposure as a fraction of total gross exposure (0.10-1.0)"),
        ("maker_first_low_urgency_entries", "true", "bool", "Prefer resting maker-only post-only entries for low-urgency rebalances"),
        ("maker_only_rest_ttl_ms", "60000", "int", "Maximum resting TTL in milliseconds for maker-only low-urgency entries (5000-600000)"),
        ("funding_entry_timing_enabled", "true", "bool", "Defer entries shortly before adverse hourly funding settlement when enabled"),
        ("funding_entry_defer_min_rate_hourly", "0.0001", "float", "Minimum adverse hourly funding rate threshold triggering entry deferral (0.0-0.05)"),
        ("funding_entry_defer_window_sec", "900", "int", "Seconds before hourly funding settlement within which adverse entries are deferred (0-3600)"),
        ("enable_funding_hold_cost_gate", "true", "bool", "Block fresh directional entries when projected holding funding cost erodes expected signal edge"),
        ("expected_directional_hold_hours", "4.0", "float", "Expected directional holding horizon in hours used to estimate cumulative funding carry cost (1.0-168.0)"),
        ("funding_exit_timing_enabled", "true", "bool", "Defer non-emergency signal exits shortly before favorable hourly funding settlement when enabled"),
        ("funding_exit_defer_window_sec", "900", "int", "Seconds before hourly funding settlement within which favorable-carry signal exits are deferred (0-3600)"),
        ("max_adverse_entry_funding_rate_hourly", "0.0003", "float", "Hard ceiling on adverse hourly funding rate blocking non-S3 entries (0.0 disables hard cap; 0.0003 recommended)"),
        ("hl_websocket_enabled", "true", "bool", "Enable 2-connection Hyperliquid WebSocket Market+User cache with REST fallback"),
        ("retention_snapshots_days", "7", "int", "Days to retain intraday portfolio_snapshots (daily YTD anchors preserved 400d)"),
        ("retention_telemetry_days", "14", "int", "Days to retain telemetry_logs rows"),
        ("retention_order_audit_days", "30", "int", "Days to retain order_audit rows for closed/cancelled positions"),
        ("retention_cooldowns_days", "14", "int", "Days to retain inactive asset_cooldowns rows"),
        ("retention_alert_queue_days", "30", "int", "Days to retain terminal alert_queue rows"),
        ("retention_ohlcv_bars_days", "180", "int", "Days to retain ohlcv_bars rows beyond active open positions"),
        ("retention_funding_events_days", "365", "int", "Days to retain settled funding_events rows"),
        ("retention_prune_interval_sec", "3600", "int", "Automated DB retention prune cadence in seconds"),
        ("retention_prune_batch_size", "1000", "int", "Batch delete size per retention prune pass"),
        ("fee_tier", "wood", "string", "Hyperliquid perpetual fee tier schedule: wood, bronze, silver, gold, platinum, diamond, or custom"),
        ("maker_fee_bps", "1.5", "float", "Hyperliquid perpetual maker fee in basis points (1.5 bps)"),
        ("taker_fee_bps", "4.5", "float", "Hyperliquid perpetual taker fee in basis points (4.5 bps)"),
        ("maker_rebate_bps", "0.0", "float", "Maker rebate in basis points credited on passive resting fills (0.0 at base Wood tier; 0.1/0.2/0.3 bps at 0.5%/1.5%/3.0% maker volume share)"),
        ("alert_provider", "telegram", "string", "Primary real-time alert provider: telegram (HTML cards), discord, or both"),
        ("alert_instance_label", "", "string", "Optional short instance label appended to alert headers (max 32 printable ASCII chars)"),
        ("alert_timezone_offset", "+10:00", "string", "Local timezone offset for alert footer timestamps (e.g. +10:00, AEST, UTC, -05:00)"),
        ("alert_silent_info", "true", "bool", "Send routine INFO Telegram alerts silently (disable_notification=true); closes and warnings remain audible"),
        ("alert_on_working_order", "false", "bool", "Emit alerts when working ALO orders are placed/reserved"),
        ("alert_on_open_fill", "true", "bool", "Emit alerts when an order fills into an OPEN position"),
        ("alert_on_partial_tp", "true", "bool", "Emit alerts on 1R partial take-profit trims"),
        ("alert_on_position_close", "true", "bool", "Emit alerts when a position closes"),
        ("alert_on_risk_events", "true", "bool", "Emit alerts for drawdown, S5 brake, ADL, run-mode, cap-epoch, and monitor events"),
        ("alert_digest_enabled", "true", "bool", "Enable scheduled local-time portfolio digest alerts"),
        ("alert_digest_hours_local", "08,20", "string", "Comma-separated local hours (0-23) when scheduled portfolio digests are dispatched"),
        ("telegram_api_base_url", "https://api.telegram.org", "string", "Telegram Bot API base endpoint URL"),
        ("telegram_bot_token", "", "secret", "Fernet-encrypted Telegram Bot API token"),
        ("telegram_chat_id", "", "string", "Telegram target chat ID for real-time operational notifications"),
        ("telegram_thread_id", "", "string", "Default Telegram forum topic message_thread_id (optional positive integer)"),
        ("telegram_thread_trades", "", "string", "Optional Telegram forum topic message_thread_id override for trade alerts"),
        ("telegram_thread_risk", "", "string", "Optional Telegram forum topic message_thread_id override for risk/halt/mode/monitor alerts"),
        ("telegram_thread_digest", "", "string", "Optional Telegram forum topic message_thread_id override for digest/test/cutover alerts"),
        ("discord_webhook_url", "", "secret", "Fernet-encrypted Discord webhook URL"),
        ("discord_avatar_url", "", "string", "Optional HTTPS avatar image URL for Discord webhook alert messages (max 512 chars)"),
        ("wallet_address", "", "string", "Hyperliquid L1 master wallet EVM address (0x...)"),
        ("private_key", "", "secret", "Fernet-encrypted Trade-Only API Agent Wallet Private Key"),
        ("web_api_token", "", "secret", "Fernet-encrypted Web API Bearer token"),
        ("web_bind_host", "127.0.0.1", "string", "WebUI listening interface"),
        ("web_server_port", "8000", "int", "WebUI REST + SSE server listening port"),
        ("web_allow_remote_bind", "false", "bool", "Allow WebUI binding to non-loopback address without --allow-remote-bind"),
        ("web_trusted_proxies", "", "string", "Comma-separated CIDR/IP allowlist of trusted reverse proxies for X-Forwarded-* headers"),
        ("enforce_master_key", "true", "bool", "Require external or keyfile Fernet master key"),
    ]
}

fn parse_f64_bounded(key: &str, raw: &str, min: f64, max: f64) -> Result<f64> {
    let val = raw.trim().parse::<f64>().map_err(|_| {
        AegisError::Validation(format!("'{key}' must be a valid number, got '{raw}'"))
    })?;
    if !val.is_finite() || val < min || val > max {
        return Err(AegisError::Validation(format!(
            "'{key}' must be between {min} and {max}, got {val}"
        )));
    }
    Ok(val)
}

fn parse_i64_bounded(key: &str, raw: &str, min: i64, max: i64) -> Result<i64> {
    let val = raw.trim().parse::<i64>().map_err(|_| {
        AegisError::Validation(format!("'{key}' must be a valid integer, got '{raw}'"))
    })?;
    if val < min || val > max {
        return Err(AegisError::Validation(format!(
            "'{key}' must be between {min} and {max}, got {val}"
        )));
    }
    Ok(val)
}

fn parse_bool_strict(key: &str, raw: &str) -> Result<()> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "false" => Ok(()),
        _ => Err(AegisError::Validation(format!(
            "'{key}' must be 'true' or 'false', got '{raw}'"
        ))),
    }
}

/// Parses an alert display timezone offset string into seconds east of UTC within `[-43200, +50400]`.
///
/// Supports `UTC`, `Z`, `AEST` (`+36000`), `UTC+10`, `UTC-5`, `+10:00`, `-05:00`, and `+05:30`.
pub fn parse_alert_timezone_offset(raw: &str) -> Result<i32> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AegisError::Validation(
            "alert_timezone_offset cannot be empty".to_string(),
        ));
    }
    let upper = trimmed.to_ascii_uppercase();
    if upper == "UTC" || upper == "Z" {
        return Ok(0);
    }
    if upper == "AEST" {
        return Ok(36_000);
    }
    let offset_part = if let Some(rest) = upper.strip_prefix("UTC") {
        if !(rest.starts_with('+') || rest.starts_with('-')) {
            return Err(AegisError::Validation(format!(
                "Invalid alert_timezone_offset '{trimmed}': expected UTC+H, UTC-H, +HH:MM, -HH:MM, AEST, UTC, or Z"
            )));
        }
        rest
    } else {
        upper.as_str()
    };

    let sign = if offset_part.starts_with('+') {
        1_i32
    } else if offset_part.starts_with('-') {
        -1_i32
    } else {
        return Err(AegisError::Validation(format!(
            "Invalid alert_timezone_offset '{trimmed}': expected UTC, Z, AEST, or signed offset (+10:00, -05:00, UTC+10)"
        )));
    };
    let digits = &offset_part[1..];
    if digits.is_empty() {
        return Err(AegisError::Validation(format!(
            "Invalid alert_timezone_offset '{trimmed}': missing hour digits"
        )));
    }

    let (hours, mins): (i32, i32) = if let Some((h_str, m_str)) = digits.split_once(':') {
        if h_str.is_empty()
            || h_str.len() > 2
            || !h_str.bytes().all(|b| b.is_ascii_digit())
            || m_str.len() != 2
            || !m_str.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(AegisError::Validation(format!(
                "Invalid alert_timezone_offset '{trimmed}': expected +HH:MM or -HH:MM"
            )));
        }
        let h: i32 = h_str.parse().map_err(|_| {
            AegisError::Validation(format!("Invalid hour in alert_timezone_offset '{trimmed}'"))
        })?;
        let m: i32 = m_str.parse().map_err(|_| {
            AegisError::Validation(format!(
                "Invalid minute in alert_timezone_offset '{trimmed}'"
            ))
        })?;
        if m >= 60 {
            return Err(AegisError::Validation(format!(
                "Invalid minute '{m}' in alert_timezone_offset '{trimmed}': must be < 60"
            )));
        }
        (h, m)
    } else {
        if digits.len() > 2 || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(AegisError::Validation(format!(
                "Invalid alert_timezone_offset '{trimmed}': expected +H, +HH, or +HH:MM"
            )));
        }
        let h: i32 = digits.parse().map_err(|_| {
            AegisError::Validation(format!("Invalid hour in alert_timezone_offset '{trimmed}'"))
        })?;
        (h, 0)
    };

    let total_secs = sign * (hours * 3600 + mins * 60);
    if !(-43_200..=50_400).contains(&total_secs) {
        return Err(AegisError::Validation(format!(
            "alert_timezone_offset '{trimmed}' ({total_secs}s) is outside [-43200, +50400]"
        )));
    }
    Ok(total_secs)
}

/// Parses comma-separated local digest hours (`0..=23`) into sorted unique hours (1..=12 entries).
pub fn parse_alert_digest_hours(raw: &str) -> Result<Vec<u32>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AegisError::Validation(
            "alert_digest_hours_local must contain 1 to 12 hours in 0..=23".to_string(),
        ));
    }
    let mut hours = Vec::new();
    for part in trimmed.split(',') {
        let token = part.trim();
        if token.is_empty() || token.len() > 2 || !token.bytes().all(|b| b.is_ascii_digit()) {
            return Err(AegisError::Validation(format!(
                "Invalid hour token '{token}' in alert_digest_hours_local: expected 0..=23"
            )));
        }
        let h: u32 = token.parse().map_err(|_| {
            AegisError::Validation(format!(
                "Invalid hour token '{token}' in alert_digest_hours_local"
            ))
        })?;
        if h > 23 {
            return Err(AegisError::Validation(format!(
                "alert_digest_hours_local hour '{h}' is out of range 0..=23"
            )));
        }
        hours.push(h);
    }
    hours.sort_unstable();
    hours.dedup();
    if hours.is_empty() || hours.len() > 12 {
        return Err(AegisError::Validation(format!(
            "alert_digest_hours_local must contain 1 to 12 unique hours, got {}",
            hours.len()
        )));
    }
    Ok(hours)
}

/// Canonical single-source validator for `system_config` key/value updates (`#18` Sec B).
///
/// Enforces key syntax, immutable security/internal-state rejection (`SecurityViolation`),
/// raw ciphertext envelope rejection, enum membership, and bounded numeric ranges.
pub fn validate_core_config_key_value(key: &str, value_str: &str) -> Result<()> {
    let clean_key = key.trim();
    let clean_val = value_str.trim();

    if clean_key.is_empty() || clean_key.len() > 128 {
        return Err(AegisError::Validation(
            "config_key must be between 1 and 128 characters".to_string(),
        ));
    }
    if !clean_key
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic())
        || !clean_key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(AegisError::Validation(format!(
            "Invalid config_key '{clean_key}': must start with an ASCII letter and contain only [A-Za-z0-9_]"
        )));
    }

    if is_immutable_security_config_key(clean_key) {
        return Err(AegisError::SecurityViolation(format!(
            "Configuration key '{clean_key}' is an immutable security or internal state key and cannot be modified via Web API"
        )));
    }

    if clean_val.starts_with("gAAAAAB") || clean_val.starts_with("ENC:") {
        return Err(AegisError::Validation(format!(
            "Configuration value for '{clean_key}' cannot be a raw encrypted ciphertext envelope"
        )));
    }

    let lower_key = clean_key.to_ascii_lowercase();
    match lower_key.as_str() {
        "execution_mode" => {
            if !matches!(
                clean_val.to_ascii_uppercase().as_str(),
                "PAPER" | "TESTNET" | "LIVE"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid execution_mode '{clean_val}': expected PAPER, TESTNET, or LIVE"
                )));
            }
        }
        "paper_market_data_source" => {
            let _ = PaperMarketDataSource::parse_strict(clean_val)?;
        }
        "trading_run_mode" => {
            let _ = TradingRunMode::parse_strict(clean_val)?;
        }
        "trading_run_mode_reason" => {
            if clean_val.chars().count() > 240 {
                return Err(AegisError::Validation(
                    "trading_run_mode_reason must be at most 240 characters".to_string(),
                ));
            }
            if value_str.chars().any(|c| c.is_ascii_control()) {
                return Err(AegisError::Validation(
                    "trading_run_mode_reason must not contain ASCII control characters".to_string(),
                ));
            }
        }
        "risk_tier" => {
            if !matches!(
                clean_val.to_ascii_lowercase().as_str(),
                "conservative" | "standard" | "aggressive" | "extreme" | "custom"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid risk_tier '{clean_val}': expected conservative, standard, aggressive, extreme, or custom"
                )));
            }
        }
        "alert_provider" => {
            if !matches!(
                clean_val.to_ascii_lowercase().as_str(),
                "telegram" | "discord" | "both"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid alert_provider '{clean_val}': expected telegram, discord, or both"
                )));
            }
        }
        "alert_instance_label" => {
            if value_str.chars().any(|c| c.is_ascii_control())
                || clean_val.len() > 32
                || !clean_val.chars().all(|c| (' '..='~').contains(&c))
            {
                return Err(AegisError::Validation(
                    "alert_instance_label must be <= 32 printable ASCII characters".to_string(),
                ));
            }
        }
        "alert_timezone_offset" => {
            let _ = parse_alert_timezone_offset(clean_val)?;
        }
        "alert_digest_hours_local" => {
            let _ = parse_alert_digest_hours(clean_val)?;
        }
        "telegram_thread_id"
        | "telegram_thread_trades"
        | "telegram_thread_risk"
        | "telegram_thread_digest" => {
            if !clean_val.is_empty() {
                if !clean_val.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(AegisError::Validation(format!(
                        "{clean_key} must be empty or a positive integer (> 0)"
                    )));
                }
                parse_i64_bounded(clean_key, clean_val, 1, i64::MAX)?;
            }
        }
        "discord_avatar_url" => {
            if value_str.chars().any(|c| c.is_control()) {
                return Err(AegisError::Validation(
                    "discord_avatar_url must not contain control characters".to_string(),
                ));
            }
            if !clean_val.is_empty() {
                let after_scheme = clean_val.strip_prefix("https://").unwrap_or("");
                let host_part = after_scheme.split('/').next().unwrap_or("");
                if !clean_val.starts_with("https://")
                    || host_part.is_empty()
                    || clean_val.chars().count() > 512
                    || clean_val.chars().any(char::is_whitespace)
                {
                    return Err(AegisError::Validation(
                        "discord_avatar_url must be empty or an https:// URL <= 512 chars without whitespace"
                            .to_string(),
                    ));
                }
            }
        }
        "auto_rebalance_enabled"
        | "alert_silent_info"
        | "alert_on_working_order"
        | "alert_on_open_fill"
        | "alert_on_partial_tp"
        | "alert_on_position_close"
        | "alert_on_risk_events"
        | "alert_digest_enabled"
        | "profit_gate_signal_exits"
        | "hl_websocket_enabled"
        | "enable_breadth_regime_gate"
        | "early_loser_invalidation_enabled"
        | "wall_clock_normalize_indicators"
        | "s3_strict_admission_enabled"
        | "enable_scale_in_out_rebalance"
        | "enforce_slot_spread_weight_cap"
        | "enable_regime_budget_multipliers"
        | "suppress_direct_flips"
        | "maker_first_low_urgency_entries"
        | "funding_entry_timing_enabled"
        | "enable_chop_carry_rv"
        | "require_s2_confirm_longs_outside_bull"
        | "chop_suppress_in_bear_breadth"
        | "chop_exit_counter_breadth_directional"
        | "enforce_cross_margin_before_entry"
        | "enable_carry_sleeve"
        | "enable_beta_neutralization"
        | "enable_funding_hold_cost_gate"
        | "funding_exit_timing_enabled"
        | "s1_residual_momentum_enabled"
        | "s2_continuous_scoring_enabled"
        | "enable_funding_forecast_model"
        | "partial_tp_1r_enabled"
        | "enable_dynamic_sleeve_allocation"
        | "enable_twap_execution"
        | "twap_randomize"
        | "enable_scale_order_entries"
        | "backtest_enable_queue_partial_fills"
        | "enable_correlation_cluster_diversification"
        | "enable_hip3_xyz_tradfi"
        | "tradfi_early_loser_invalidation_enabled"
        | "tradfi_block_weekend_entries"
        | "chop_profit_lock_enabled"
        | "signal_first_catastrophe_stop_enabled" => {
            parse_bool_strict(clean_key, clean_val)?;
        }
        "hip3_tradfi_dex_name" => {
            if clean_val.is_empty()
                || clean_val.len() > 16
                || !clean_val
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            {
                return Err(AegisError::Validation(format!(
                    "Invalid hip3_tradfi_dex_name '{clean_val}': must match [a-z0-9_]{{1,16}}"
                )));
            }
        }
        "s5_tradfi_budget" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1.50)?;
        }
        "tradfi_reversion_weight" | "tradfi_carry_weight" | "tradfi_trend_7d_weight" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1.0)?;
        }
        "tradfi_max_positions" => {
            parse_i64_bounded(clean_key, clean_val, 1, 20)?;
        }
        "tradfi_min_raw_atr_bps" => {
            parse_f64_bounded(clean_key, clean_val, 2.0, 100.0)?;
        }
        "tradfi_min_day_volume_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 10_000_000_000.0)?;
        }
        "tradfi_min_open_interest_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1_000_000_000.0)?;
        }
        "tradfi_stop_atr_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.5, 6.0)?;
        }
        "tradfi_stop_default_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.003, 0.15)?;
        }
        "tradfi_max_stop_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.25)?;
        }
        "tradfi_min_stop_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0005, 0.05)?;
        }
        "tradfi_tp_atr_mult" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 15.0)?;
        }
        "tradfi_tp_default_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.005, 0.30)?;
        }
        "tradfi_max_tp_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.40)?;
        }
        "tradfi_breakeven_trigger_r" => {
            parse_f64_bounded(clean_key, clean_val, 0.25, 1.50)?;
        }
        "tradfi_stagnation_time_stop_hours" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 168.0)?;
        }
        "tradfi_stop_out_cooldown_sec" => {
            parse_i64_bounded(clean_key, clean_val, 0, 86_400)?;
        }
        "tradfi_signal_exit_confirm_bars" => {
            parse_i64_bounded(clean_key, clean_val, 1, 5)?;
        }
        "tradfi_signal_mode" => {
            if !matches!(
                clean_val.to_ascii_lowercase().as_str(),
                "pullback_carry" | "trend_carry" | "reversion_carry"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid tradfi_signal_mode '{clean_val}': expected pullback_carry, trend_carry, or reversion_carry"
                )));
            }
        }
        "tradfi_entry_min_composite" | "tradfi_hold_min_composite" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.95)?;
        }
        "tradfi_shock_veto_atr" => {
            parse_f64_bounded(clean_key, clean_val, 0.5, 10.0)?;
        }
        "tradfi_sizing_vol_floor" => {
            parse_f64_bounded(clean_key, clean_val, 0.02, 1.00)?;
        }
        "tradfi_max_single_weight" => {
            parse_f64_bounded(clean_key, clean_val, 0.01, 0.50)?;
        }
        "tradfi_min_edge_to_cost_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 20.0)?;
        }
        "tradfi_sleeve_max_drawdown_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.50)?;
        }
        "s1_momentum_horizon_mode" => {
            if !matches!(
                clean_val.to_ascii_lowercase().as_str(),
                "fast" | "medium" | "blend"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid s1_momentum_horizon_mode '{clean_val}': expected fast, medium, or blend"
                )));
            }
        }
        "corr_cluster_strength" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 5.0)?;
        }
        "corr_cluster_power" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 4.0)?;
        }
        "corr_cluster_lookback_days" => {
            parse_i64_bounded(clean_key, clean_val, 5, 180)?;
        }
        "corr_cluster_max_corr_threshold" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.99)?;
        }
        "corr_cluster_max_same_side" => {
            parse_i64_bounded(clean_key, clean_val, 1, 20)?;
        }
        "carry_min_pair_correlation" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.95)?;
        }
        "beta_neutralization_mode" => {
            if !matches!(
                clean_val.to_ascii_lowercase().as_str(),
                "subspace_projection" | "btc_hedge_leg" | "beta_tilt"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid beta_neutralization_mode '{clean_val}': expected subspace_projection, btc_hedge_leg, or beta_tilt"
                )));
            }
        }
        "signal_timeframe" => {
            if !matches!(clean_val, "1m" | "5m" | "15m" | "1h" | "4h" | "1d") {
                return Err(AegisError::Validation(format!(
                    "Invalid signal_timeframe '{clean_val}': expected one of 1m, 5m, 15m, 1h, 4h, 1d"
                )));
            }
        }
        "signal_exit_min_net_profit_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.50)?;
        }
        "wallet_address" | "hyperliquid_agent_address" | "hyperliquid_vault_address" => {
            if !clean_val.is_empty() {
                let _ = validate_evm_address(clean_val)?;
            }
        }
        "vault_role" => {
            if !matches!(
                clean_val.to_ascii_lowercase().as_str(),
                "follower" | "operator" | "none"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid vault_role '{clean_val}': expected follower, operator, or none"
                )));
            }
        }
        "vault_target_allocation_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 100.0)?;
        }
        "vault_profit_sweep_threshold_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 10_000_000.0)?;
        }
        "vault_notes" => {
            if clean_val.chars().count() > 500 {
                return Err(AegisError::Validation(
                    "vault_notes must be at most 500 characters".to_string(),
                ));
            }
            if value_str
                .chars()
                .any(|c| c.is_ascii_control() && !matches!(c, '\n' | '\r' | '\t'))
            {
                return Err(AegisError::Validation(
                    "vault_notes must not contain ASCII control characters".to_string(),
                ));
            }
        }
        "private_key" => {
            if clean_val.is_empty() {
                return Err(AegisError::Validation(
                    "private_key cannot be cleared to empty via Web API".to_string(),
                ));
            }
            let _ = validate_private_key(clean_val)?;
        }
        "telegram_bot_token" => {
            if clean_val.is_empty()
                || !clean_val.contains(':')
                || clean_val.chars().any(char::is_whitespace)
            {
                return Err(AegisError::Validation(
                    "telegram_bot_token must be a valid non-empty bot token containing ':'"
                        .to_string(),
                ));
            }
        }
        "telegram_chat_id" => {
            if !clean_val.is_empty()
                && (clean_val.len() > 64
                    || clean_val.chars().any(char::is_whitespace)
                    || clean_val.contains('<')
                    || clean_val.contains('>'))
            {
                return Err(AegisError::Validation(
                    "Invalid telegram_chat_id format".to_string(),
                ));
            }
        }
        "discord_webhook_url" => {
            if !clean_val.is_empty()
                && (!clean_val.starts_with("https://")
                    || clean_val.chars().any(char::is_whitespace))
            {
                return Err(AegisError::Validation(
                    "discord_webhook_url must start with https:// and contain no whitespace"
                        .to_string(),
                ));
            }
        }
        "gemini_api_key" => {
            if clean_val.is_empty() || clean_val.chars().any(char::is_whitespace) {
                return Err(AegisError::Validation(
                    "gemini_api_key must be non-empty without whitespace".to_string(),
                ));
            }
        }
        "target_leverage_multiplier" => {
            parse_f64_bounded(clean_key, clean_val, 0.10, 3.00)?;
        }
        "max_gross_leverage_x" => {
            parse_f64_bounded(clean_key, clean_val, 0.20, 5.00)?;
        }
        "max_single_asset_weight" => {
            parse_f64_bounded(clean_key, clean_val, 0.01, 1.00)?;
        }
        "min_rebalance_delta_weight" => {
            parse_f64_bounded(clean_key, clean_val, 0.001, 0.50)?;
        }
        "min_order_notional_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 10.0, 100_000.0)?;
        }
        "initial_paper_equity_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 100.0, 100_000_000.0)?;
        }
        "live_exchange_equity_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 100_000_000.0)?;
        }
        "risk_capital_cap_usdc" => {
            let v = parse_f64_bounded(clean_key, clean_val, 0.0, 100_000_000.0)?;
            if v > 0.0 && v < 10.0 {
                return Err(AegisError::Validation(
                    "risk_capital_cap_usdc must be 0 (disabled) or at least $10.00".to_string(),
                ));
            }
        }
        "core_min_day_volume_usdc" | "event_min_day_volume_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 10_000_000_000.0)?;
        }
        "testnet_core_min_day_volume_usdc"
        | "testnet_event_min_day_volume_usdc"
        | "testnet_core_min_open_interest_usdc"
        | "testnet_event_min_open_interest_usdc"
        | "core_min_open_interest_usdc"
        | "event_min_open_interest_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 1_000.0, 100_000_000.0)?;
        }
        "eligibility_exit_hysteresis_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.50, 1.00)?;
        }
        "target_cross_leverage" => {
            parse_i64_bounded(clean_key, clean_val, 1, 50)?;
        }
        "s1_carry_mom_budget" | "s2_trend_breakout_budget" | "s3_event_reversion_budget" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1.50)?;
        }
        "chop_er_enter_threshold" => {
            parse_f64_bounded(clean_key, clean_val, 0.05, 0.95)?;
        }
        "chop_er_exit_threshold" | "chop_coin_er24_max" => {
            parse_f64_bounded(clean_key, clean_val, 0.05, 1.00)?;
        }
        "chop_carry_rv_budget" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 2.50)?;
        }
        "chop_leg_weight" => {
            parse_f64_bounded(clean_key, clean_val, 0.01, 0.50)?;
        }
        "chop_disp_weight" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 5.0)?;
        }
        "chop_carry_bonus_mult" | "chop_min_leg_score" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 10.0)?;
        }
        "chop_min_pair_score" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 20.0)?;
        }
        "chop_max_pairs" => {
            parse_i64_bounded(clean_key, clean_val, 1, 6)?;
        }
        "chop_tp_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.004, 0.10)?;
        }
        "chop_sl_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.006, 0.15)?;
        }
        "chop_max_adverse_funding_hourly" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.01)?;
        }
        "chop_mainnet_max_abs_funding_hourly" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.05)?;
        }
        "chop_mainnet_min_oi_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1_000_000_000.0)?;
        }
        "chop_testnet_min_oi_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 100_000_000.0)?;
        }
        "chop_min_max_leverage" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 100.0)?;
        }
        "chop_max_hold_hours" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 72.0)?;
        }
        "chop_exit_cooldown_sec" => {
            parse_i64_bounded(clean_key, clean_val, 0, 86_400)?;
        }
        "chop_max_oracle_basis_bps" | "chop_max_mark_mid_bps" | "max_entry_mark_mid_bps" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 500.0)?;
        }
        "chop_directional_short_exit_breadth" => {
            parse_f64_bounded(clean_key, clean_val, 0.45, 0.95)?;
        }
        "regime_entry_confirm_bars" => {
            parse_i64_bounded(clean_key, clean_val, 1, 6)?;
        }
        "chop_testnet_max_abs_funding_hourly" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.05)?;
        }
        "chop_unhedged_max_hold_hours" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 72.0)?;
        }
        "solo_s1_max_weight" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1.0)?;
        }
        "max_entry_24h_extension_pct" | "max_entry_72h_extension_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.50)?;
        }
        "max_entry_ema24_atr_dev" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 10.0)?;
        }
        "short_bottom_guard_mode" => {
            if !matches!(
                clean_val.to_ascii_lowercase().as_str(),
                "disjunctive" | "bear_conjunctive" | "conjunctive"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid short_bottom_guard_mode '{clean_val}': expected disjunctive, bear_conjunctive, or conjunctive"
                )));
            }
        }
        "protective_stop_atr_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.5, 15.0)?;
        }
        "protective_stop_default_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.002, 0.50)?;
        }
        "max_protective_stop_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.25)?;
        }
        "take_profit_atr_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.5, 30.0)?;
        }
        "take_profit_default_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.002, 2.00)?;
        }
        "max_take_profit_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.50)?;
        }
        "alo_chase_threshold_bps" => {
            parse_f64_bounded(clean_key, clean_val, 0.5, 500.0)?;
        }
        "max_alo_chase_drift_bps" => {
            parse_f64_bounded(clean_key, clean_val, 5.0, 300.0)?;
        }
        "max_alo_oracle_drift_bps" => {
            parse_f64_bounded(clean_key, clean_val, 20.0, 500.0)?;
        }
        "chase_reject_cooldown_sec" => {
            parse_i64_bounded(clean_key, clean_val, 30, 3_600)?;
        }
        "entry_ioc_max_slippage_bps" => {
            parse_f64_bounded(clean_key, clean_val, 5.0, 200.0)?;
        }
        "sl_trigger_limit_band_bps" => {
            parse_f64_bounded(clean_key, clean_val, 20.0, 350.0)?;
        }
        "passive_close_rest_sec" => {
            parse_i64_bounded(clean_key, clean_val, 0, 60)?;
        }
        "priority_unmonitored_alert_ticks" => {
            parse_i64_bounded(clean_key, clean_val, 3, 300)?;
        }
        "hl_reject_backoff_threshold" => {
            parse_i64_bounded(clean_key, clean_val, 1, 20)?;
        }
        "alo_expiry_backoff_threshold" => {
            parse_i64_bounded(clean_key, clean_val, 1, 10)?;
        }
        "trigger_oracle_fallback_basis_bps" => {
            parse_f64_bounded(clean_key, clean_val, 10.0, 500.0)?;
        }
        "emergency_ioc_breach_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.005, 0.05)?;
        }
        "max_entry_oracle_deviation_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.002, 0.05)?;
        }
        "min_entry_l2_depth_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.25, 10.0)?;
        }
        "min_entry_l2_depth_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 25.0, 50_000.0)?;
        }
        "auto_deleverage_confirm_ticks" => {
            parse_i64_bounded(clean_key, clean_val, 1, 5)?;
        }
        "hl_rest_weight_limit_per_min" => {
            parse_i64_bounded(clean_key, clean_val, 300, 1_150)?;
        }
        "candle_refresh_max_assets" => {
            parse_i64_bounded(clean_key, clean_val, 5, 150)?;
        }
        "backtest_cost_stress_mult" => {
            let v = clean_val.parse::<f64>().map_err(|_| {
                AegisError::Validation(format!("Invalid backtest_cost_stress_mult: {clean_val}"))
            })?;
            if !v.is_finite() || !(1.0..=5.0).contains(&v) {
                return Err(AegisError::Validation(format!(
                    "backtest_cost_stress_mult must be between 1.0 and 5.0, got {clean_val}"
                )));
            }
        }
        "backtest_warmup_bars" => {
            parse_i64_bounded(clean_key, clean_val, 1, 500)?;
        }
        "breadth_bull_block_shorts_threshold" => {
            parse_f64_bounded(clean_key, clean_val, 0.55, 0.95)?;
        }
        "breadth_bear_block_longs_threshold" => {
            parse_f64_bounded(clean_key, clean_val, 0.05, 0.45)?;
        }
        "breakeven_trigger_r" => {
            parse_f64_bounded(clean_key, clean_val, 0.15, 1.50)?;
        }
        "breakeven_trigger_max_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.25)?;
        }
        "breakeven_lock_r" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.50)?;
        }
        "breakeven_min_lock_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.05)?;
        }
        "profit_lock_tier2_trigger_pct" | "profit_lock_tier3_floor_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.25)?;
        }
        "profit_lock_tier2_floor_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.15)?;
        }
        "profit_lock_tier3_trigger_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.35)?;
        }
        "chop_profit_lock_mfe_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.03, 0.50)?;
        }
        "chop_profit_lock_pullback_ratio" => {
            parse_f64_bounded(clean_key, clean_val, 0.15, 0.80)?;
        }
        "chop_profit_lock_min_floor_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.005, 0.20)?;
        }
        "catastrophe_stop_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.15, 0.50)?;
        }
        "stagnation_time_stop_hours" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 168.0)?;
        }
        "stagnation_min_mfe_r" => {
            parse_f64_bounded(clean_key, clean_val, 0.05, 2.0)?;
        }
        "hysteresis_s1_reversal_mom_threshold" => {
            parse_f64_bounded(clean_key, clean_val, 0.01, 0.50)?;
        }
        "hysteresis_s1_support_composite_threshold" => {
            parse_f64_bounded(clean_key, clean_val, 0.005, 0.25)?;
        }
        "early_loser_r0_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.05, 1.0)?;
        }
        "early_loser_max_loss_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.003, 0.10)?;
        }
        "early_loser_min_hold_sec" => {
            parse_i64_bounded(clean_key, clean_val, 60, 14_400)?;
        }
        "risk_per_trade_equity_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.05)?;
        }
        "max_portfolio_heat_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.01, 1.0)?;
        }
        "max_entries_per_bar" => {
            parse_i64_bounded(clean_key, clean_val, 0, 100)?;
        }
        "chop_long_weight_mult" | "chop_short_weight_mult" | "neutral_long_weight_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1.0)?;
        }
        "signal_exit_confirm_bars" => {
            parse_i64_bounded(clean_key, clean_val, 1, 5)?;
        }
        "max_net_exposure_ratio_of_gross" => {
            parse_f64_bounded(clean_key, clean_val, 0.10, 1.0)?;
        }
        "portfolio_risk_correlation" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1.0)?;
        }
        "portfolio_vol_target" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 2.0)?;
        }
        "vol_target_min_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.10, 1.0)?;
        }
        "vol_target_max_mult" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 3.0)?;
        }
        "s4_carry_budget" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.60)?;
        }
        "carry_max_pairs" => {
            parse_i64_bounded(clean_key, clean_val, 1, 4)?;
        }
        "carry_min_spread_bps" => {
            parse_f64_bounded(clean_key, clean_val, 0.1, 200.0)?;
        }
        "carry_min_hold_edge_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.5, 10.0)?;
        }
        "carry_spread_compress_exit_ratio" => {
            parse_f64_bounded(clean_key, clean_val, 0.1, 0.95)?;
        }
        "carry_flip_exit_hours" => {
            parse_f64_bounded(clean_key, clean_val, 0.5, 24.0)?;
        }
        "carry_sl_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.005, 0.10)?;
        }
        "carry_pair_sl_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.15)?;
        }
        "carry_leg_emergency_sl_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.02, 0.25)?;
        }
        "carry_unhedged_max_hold_hours" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 72.0)?;
        }
        "expected_directional_hold_hours" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 168.0)?;
        }
        "funding_exit_defer_window_sec" => {
            parse_i64_bounded(clean_key, clean_val, 0, 3_600)?;
        }
        "s1_momentum_weight" | "s1_carry_weight" | "dynamic_sleeve_shrinkage" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1.0)?;
        }
        "max_portfolio_sigma_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.05, 2.00)?;
        }
        "partial_tp_1r_trigger_r" => {
            parse_f64_bounded(clean_key, clean_val, 0.5, 3.0)?;
        }
        "partial_tp_1r_fraction" => {
            parse_f64_bounded(clean_key, clean_val, 0.10, 0.75)?;
        }
        "dynamic_sleeve_lookback_days" => {
            parse_i64_bounded(clean_key, clean_val, 14, 365)?;
        }
        "drawdown_tier1_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.01, 0.50)?;
        }
        "drawdown_tier2_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.02, 0.75)?;
        }
        "drawdown_high_watermark_usdc" | "live_exchange_maintenance_margin_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1e12)?;
        }
        "min_maintenance_margin_buffer_mult" => {
            parse_f64_bounded(clean_key, clean_val, 1.5, 10.0)?;
        }
        "twap_min_notional_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 100.0, 1e9)?;
        }
        "twap_min_depth_fraction" => {
            parse_f64_bounded(clean_key, clean_val, 0.005, 1.0)?;
        }
        "twap_duration_minutes" => {
            parse_i64_bounded(clean_key, clean_val, 5, 10_080)?;
        }
        "walk_cost_impact_coeff_bps" | "backtest_impact_coeff_bps" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 100.0)?;
        }
        "backtest_half_spread_bps" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 50.0)?;
        }
        "backtest_simulated_latency_ms" => {
            parse_i64_bounded(clean_key, clean_val, 0, 5_000)?;
        }
        "carry_max_pair_beta_gap" => {
            parse_f64_bounded(clean_key, clean_val, 0.05, 1.0)?;
        }
        "carry_min_oi_usdc" | "carry_min_day_volume_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1_000_000_000.0)?;
        }
        "carry_max_hold_hours" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 720.0)?;
        }
        "maker_only_rest_ttl_ms" => {
            parse_i64_bounded(clean_key, clean_val, 5_000, 600_000)?;
        }
        "funding_entry_defer_min_rate_hourly" | "max_adverse_entry_funding_rate_hourly" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 0.05)?;
        }
        "funding_entry_defer_window_sec" => {
            parse_i64_bounded(clean_key, clean_val, 0, 3_600)?;
        }
        "min_equity_halt_usdc" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 100_000.0)?;
        }
        "retention_snapshots_days"
        | "retention_telemetry_days"
        | "retention_order_audit_days"
        | "retention_cooldowns_days"
        | "retention_alert_queue_days" => {
            parse_i64_bounded(clean_key, clean_val, 1, 365)?;
        }
        "retention_ohlcv_bars_days" | "retention_funding_events_days" => {
            parse_i64_bounded(clean_key, clean_val, 30, 1_095)?;
        }
        "retention_prune_interval_sec" => {
            parse_i64_bounded(clean_key, clean_val, 300, 86_400)?;
        }
        "retention_prune_batch_size" => {
            parse_i64_bounded(clean_key, clean_val, 100, 5_000)?;
        }
        "fee_tier" => {
            if !matches!(
                clean_val.to_ascii_lowercase().as_str(),
                "wood" | "bronze" | "silver" | "gold" | "platinum" | "diamond" | "custom"
            ) {
                return Err(AegisError::Validation(format!(
                    "Invalid fee_tier '{clean_val}': expected wood, bronze, silver, gold, platinum, diamond, or custom"
                )));
            }
        }
        "maker_fee_bps" | "taker_fee_bps" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 100.0)?;
        }
        "maker_rebate_bps" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 1.0)?;
        }
        "backtest_maker_volume_share_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 100.0)?;
        }
        "max_entry_spread_bps" => {
            parse_f64_bounded(clean_key, clean_val, 1.0, 500.0)?;
        }
        "max_daily_drawdown_pct" => {
            parse_f64_bounded(clean_key, clean_val, 0.01, 0.95)?;
        }
        "max_open_positions" => {
            parse_i64_bounded(clean_key, clean_val, 1, 50)?;
        }
        "min_entry_interval_sec" | "min_position_hold_sec" | "scale_in_reduce_cooldown_sec" => {
            parse_i64_bounded(clean_key, clean_val, 0, 86_400)?;
        }
        "scale_in_min_atr_mult" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 5.0)?;
        }
        "scale_in_min_spacing_bps" | "reduce_min_net_edge_bps" => {
            parse_f64_bounded(clean_key, clean_val, 0.0, 500.0)?;
        }
        "scanner_interval_ms" => {
            parse_i64_bounded(clean_key, clean_val, 500, 60_000)?;
        }
        "priority_monitor_interval_ms" => {
            parse_i64_bounded(clean_key, clean_val, 250, 10_000)?;
        }
        "stop_out_cooldown_sec" => {
            parse_i64_bounded(clean_key, clean_val, 60, 604_800)?;
        }
        "max_alo_chase_ticks" => {
            parse_i64_bounded(clean_key, clean_val, 1, 50)?;
        }
        "alert_dedup_window_ms" => {
            parse_i64_bounded(clean_key, clean_val, 0, 86_400_000)?;
        }
        "alert_http_timeout_sec" => {
            parse_i64_bounded(clean_key, clean_val, 2, 60)?;
        }
        "telemetry_queue_capacity" => {
            parse_i64_bounded(clean_key, clean_val, 64, 65_536)?;
        }
        "web_server_port" => {
            parse_i64_bounded(clean_key, clean_val, 1024, 65535)?;
        }
        _ => {
            return Err(AegisError::Validation(format!(
                "Unknown or unsupported configuration key '{clean_key}'"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_canonical_symbol_normalization() {
        assert_eq!(
            normalize_hyperliquid_symbol("BTC").unwrap(),
            ("BTC-USDC".to_string(), "BTC".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("SOL/USDC:USDC").unwrap(),
            ("SOL-USDC".to_string(), "SOL".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("eth-usdc").unwrap(),
            ("ETH-USDC".to_string(), "ETH".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kPEPE/USDC:USDC").unwrap(),
            ("kPEPE-USDC".to_string(), "kPEPE".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kpepe").unwrap(),
            ("kPEPE-USDC".to_string(), "kPEPE".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("KPEPE-USDC").unwrap(),
            ("kPEPE-USDC".to_string(), "kPEPE".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kbonk").unwrap(),
            ("kBONK-USDC".to_string(), "kBONK".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("KSHIB").unwrap(),
            ("kSHIB-USDC".to_string(), "kSHIB".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kfloki").unwrap(),
            ("kFLOKI-USDC".to_string(), "kFLOKI".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("klunc").unwrap(),
            ("kLUNC-USDC".to_string(), "kLUNC".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kneiro").unwrap(),
            ("kNEIRO-USDC".to_string(), "kNEIRO".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kdogs").unwrap(),
            ("kDOGS-USDC".to_string(), "kDOGS".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kaito").unwrap(),
            ("KAITO-USDC".to_string(), "KAITO".to_string())
        );
    }

    #[test]
    fn test_risk_tier_standard_default_and_safe_parse_fallback() {
        let cfg = ConfigMap::new();
        assert_eq!(cfg.risk_tier(), RiskTier::Standard);
        assert!((cfg.target_leverage_multiplier() - 1.00).abs() < 1e-9);

        assert_eq!(RiskTier::parse("unknown_tier"), RiskTier::Standard);
        assert_eq!(RiskTier::parse(""), RiskTier::Standard);

        let mut custom_cfg = ConfigMap::new();
        custom_cfg.insert("risk_tier", "custom");
        custom_cfg.insert("target_leverage_multiplier", " 1.25 ");
        assert!((custom_cfg.target_leverage_multiplier() - 1.25).abs() < 1e-9);
    }

    #[test]
    fn test_default_seeds_contain_cap_and_safe_bind() {
        let seeds = default_v2_system_config_seeds();
        let find = |k: &str| seeds.iter().find(|(key, ..)| *key == k).map(|s| s.1);

        // Tier-1 & R14-H1 updated seed defaults
        assert_eq!(find("platform_version"), Some("3.2.0"));
        assert_eq!(find("risk_capital_cap_usdc"), Some("1000.0"));
        assert_eq!(find("risk_capital_cap_updated_at_ms"), Some("0"));
        assert_eq!(find("max_single_asset_weight"), Some("0.15"));
        assert_eq!(find("min_position_hold_sec"), Some("900"));
        assert_eq!(find("profit_gate_signal_exits"), Some("false"));
        assert_eq!(find("signal_exit_min_net_profit_pct"), Some("0.0025"));
        assert_eq!(find("max_entry_spread_bps"), Some("10.0"));
        assert_eq!(find("s1_carry_mom_budget"), Some("0.40"));
        assert_eq!(find("s2_trend_breakout_budget"), Some("0.35"));
        assert_eq!(find("s3_event_reversion_budget"), Some("0.10"));
        assert_eq!(find("s4_carry_budget"), Some("0.15"));
        assert_eq!(find("carry_min_spread_bps"), Some("0.75"));
        assert_eq!(find("carry_max_pairs"), Some("3"));
        assert_eq!(find("carry_min_hold_edge_mult"), Some("2.0"));
        assert_eq!(find("carry_spread_compress_exit_ratio"), Some("0.50"));
        assert_eq!(find("carry_flip_exit_hours"), Some("2.0"));
        assert_eq!(find("carry_sl_pct"), Some("0.018"));
        assert_eq!(find("carry_pair_sl_pct"), Some("0.030"));
        assert_eq!(find("carry_leg_emergency_sl_pct"), Some("0.060"));
        assert_eq!(find("carry_unhedged_max_hold_hours"), Some("2.0"));
        assert_eq!(find("enable_funding_hold_cost_gate"), Some("true"));
        assert_eq!(find("expected_directional_hold_hours"), Some("4.0"));
        assert_eq!(find("funding_exit_timing_enabled"), Some("true"));
        assert_eq!(find("funding_exit_defer_window_sec"), Some("900"));
        assert_eq!(find("s1_residual_momentum_enabled"), Some("true"));
        assert_eq!(find("s1_momentum_weight"), Some("0.55"));
        assert_eq!(find("s1_carry_weight"), Some("0.45"));
        assert_eq!(find("s2_continuous_scoring_enabled"), Some("true"));
        assert_eq!(find("enable_funding_forecast_model"), Some("true"));
        assert_eq!(
            find("beta_neutralization_mode"),
            Some("subspace_projection")
        );
        assert_eq!(find("max_portfolio_sigma_pct"), Some("0.55"));
        assert_eq!(find("partial_tp_1r_enabled"), Some("true"));
        assert_eq!(find("partial_tp_1r_trigger_r"), Some("1.0"));
        assert_eq!(find("partial_tp_1r_fraction"), Some("0.45"));
        assert_eq!(find("enable_dynamic_sleeve_allocation"), Some("true"));
        assert_eq!(find("dynamic_sleeve_lookback_days"), Some("90"));
        assert_eq!(find("dynamic_sleeve_shrinkage"), Some("0.50"));
        assert_eq!(find("drawdown_tier1_pct"), Some("0.05"));
        assert_eq!(find("drawdown_tier2_pct"), Some("0.10"));
        assert_eq!(find("drawdown_high_watermark_usdc"), Some("0.0"));
        assert_eq!(find("live_exchange_maintenance_margin_usdc"), Some("0.0"));
        assert_eq!(find("min_maintenance_margin_buffer_mult"), Some("3.0"));
        assert_eq!(find("enable_twap_execution"), Some("true"));
        assert_eq!(find("twap_min_notional_usdc"), Some("50000.0"));
        assert_eq!(find("twap_min_depth_fraction"), Some("0.05"));
        assert_eq!(find("twap_duration_minutes"), Some("15"));
        assert_eq!(find("twap_randomize"), Some("true"));
        assert_eq!(find("enable_scale_order_entries"), Some("true"));
        assert_eq!(find("walk_cost_impact_coeff_bps"), Some("8.0"));
        assert_eq!(find("backtest_half_spread_bps"), Some("1.5"));
        assert_eq!(find("backtest_impact_coeff_bps"), Some("8.0"));
        assert_eq!(find("backtest_simulated_latency_ms"), Some("200"));
        assert_eq!(find("backtest_enable_queue_partial_fills"), Some("true"));
        assert_eq!(find("backtest_maker_volume_share_pct"), Some("0.0"));
        assert_eq!(find("risk_tier"), Some("standard"));
        assert_eq!(find("target_leverage_multiplier"), Some("1.00"));
        assert_eq!(find("enable_chop_carry_rv"), Some("true"));
        assert_eq!(find("chop_er_enter_threshold"), Some("0.34"));
        assert_eq!(find("chop_er_exit_threshold"), Some("0.42"));
        assert_eq!(find("chop_coin_er24_max"), Some("0.34"));
        assert_eq!(find("chop_carry_rv_budget"), Some("0.80"));
        assert_eq!(find("chop_leg_weight"), Some("0.20"));
        assert_eq!(find("chop_disp_weight"), Some("0.85"));
        assert_eq!(find("chop_carry_bonus_mult"), Some("2.20"));
        assert_eq!(find("chop_min_leg_score"), Some("0.90"));
        assert_eq!(find("chop_min_pair_score"), Some("2.10"));
        assert_eq!(find("chop_max_pairs"), Some("2"));
        assert_eq!(find("chop_tp_pct"), Some("0.020"));
        assert_eq!(find("chop_sl_pct"), Some("0.026"));
        assert_eq!(find("chop_max_adverse_funding_hourly"), Some("0.00025"));
        assert_eq!(find("chop_mainnet_max_abs_funding_hourly"), Some("0.00060"));
        assert_eq!(find("chop_mainnet_min_oi_usdc"), Some("15000000.0"));
        assert_eq!(find("chop_testnet_min_oi_usdc"), Some("50000.0"));
        assert_eq!(find("chop_min_max_leverage"), Some("10.0"));
        assert_eq!(find("chop_max_hold_hours"), Some("18.0"));
        assert_eq!(find("chop_exit_cooldown_sec"), Some("1800"));
        assert_eq!(find("chop_max_oracle_basis_bps"), Some("100.0"));
        assert_eq!(find("chop_max_mark_mid_bps"), Some("40.0"));
        assert_eq!(find("chop_testnet_max_abs_funding_hourly"), Some("0.0"));
        assert_eq!(find("chop_unhedged_max_hold_hours"), Some("0.0"));
        assert_eq!(find("chop_suppress_in_bear_breadth"), Some("false"));
        assert_eq!(find("chop_exit_counter_breadth_directional"), Some("false"));
        assert_eq!(find("chop_directional_short_exit_breadth"), Some("0.55"));
        assert_eq!(find("regime_entry_confirm_bars"), Some("1"));
        assert_eq!(find("require_s2_confirm_longs_outside_bull"), Some("false"));
        assert_eq!(find("solo_s1_max_weight"), Some("0.10"));
        assert_eq!(find("max_entry_24h_extension_pct"), Some("0.07"));
        assert_eq!(find("max_entry_72h_extension_pct"), Some("0.0"));
        assert_eq!(find("max_entry_ema24_atr_dev"), Some("2.5"));
        assert_eq!(find("max_entry_mark_mid_bps"), Some("40.0"));
        assert_eq!(find("short_bottom_guard_mode"), Some("disjunctive"));
        assert_eq!(find("profit_lock_tier2_trigger_pct"), Some("0.025"));
        assert_eq!(find("profit_lock_tier2_floor_pct"), Some("0.010"));
        assert_eq!(find("profit_lock_tier3_trigger_pct"), Some("0.036"));
        assert_eq!(find("profit_lock_tier3_floor_pct"), Some("0.020"));
        assert_eq!(find("max_alo_chase_ticks"), Some("3"));
        assert_eq!(find("alo_chase_threshold_bps"), Some("8.0"));

        // New P0/P1/R14 canonical seeds
        assert_eq!(find("max_alo_chase_drift_bps"), Some("60.0"));
        assert_eq!(find("max_alo_oracle_drift_bps"), Some("150.0"));
        assert_eq!(find("chase_reject_cooldown_sec"), Some("300"));
        assert_eq!(find("entry_ioc_max_slippage_bps"), Some("25.0"));
        assert_eq!(find("sl_trigger_limit_band_bps"), Some("100.0"));
        assert_eq!(find("passive_close_rest_sec"), Some("8"));
        assert_eq!(find("priority_unmonitored_alert_ticks"), Some("10"));
        assert_eq!(find("hl_reject_backoff_threshold"), Some("3"));
        assert_eq!(find("alo_expiry_backoff_threshold"), Some("2"));
        assert_eq!(find("trigger_oracle_fallback_basis_bps"), Some("50.0"));
        assert_eq!(find("emergency_ioc_breach_pct"), Some("0.015"));
        assert_eq!(find("max_entry_oracle_deviation_pct"), Some("0.015"));
        assert_eq!(find("min_entry_l2_depth_mult"), Some("1.5"));
        assert_eq!(find("min_entry_l2_depth_usdc"), Some("150.0"));
        assert_eq!(find("testnet_core_min_day_volume_usdc"), Some("50000.0"));
        assert_eq!(find("testnet_event_min_day_volume_usdc"), Some("50000.0"));
        assert_eq!(find("testnet_core_min_open_interest_usdc"), Some("50000.0"));
        assert_eq!(
            find("testnet_event_min_open_interest_usdc"),
            Some("50000.0")
        );
        assert_eq!(find("core_min_open_interest_usdc"), Some("5000000.0"));
        assert_eq!(find("event_min_open_interest_usdc"), Some("100000.0"));
        assert_eq!(find("eligibility_exit_hysteresis_mult"), Some("0.75"));
        assert_eq!(find("enforce_cross_margin_before_entry"), Some("true"));
        assert_eq!(find("target_cross_leverage"), Some("10"));
        assert_eq!(find("auto_deleverage_confirm_ticks"), Some("2"));
        assert_eq!(find("hl_rest_weight_limit_per_min"), Some("900"));
        assert_eq!(find("candle_refresh_max_assets"), Some("30"));
        assert_eq!(find("backtest_warmup_bars"), Some("24"));
        assert_eq!(find("hl_websocket_enabled"), Some("true"));
        assert_eq!(find("enable_breadth_regime_gate"), Some("true"));
        assert_eq!(find("breadth_bull_block_shorts_threshold"), Some("0.68"));
        assert_eq!(find("breadth_bear_block_longs_threshold"), Some("0.32"));
        assert_eq!(find("breakeven_trigger_r"), Some("0.80"));
        assert_eq!(find("breakeven_trigger_max_pct"), Some("0.15"));
        assert_eq!(find("breakeven_lock_r"), Some("0.05"));
        assert_eq!(find("breakeven_min_lock_pct"), Some("0.0"));
        assert_eq!(find("stagnation_time_stop_hours"), Some("12.0"));
        assert_eq!(find("stagnation_min_mfe_r"), Some("0.35"));
        assert_eq!(find("early_loser_invalidation_enabled"), Some("true"));
        assert_eq!(find("early_loser_r0_mult"), Some("0.25"));
        assert_eq!(find("early_loser_max_loss_pct"), Some("0.009"));
        assert_eq!(find("early_loser_min_hold_sec"), Some("120"));
        assert_eq!(find("max_protective_stop_pct"), Some("0.055"));
        assert_eq!(find("max_take_profit_pct"), Some("0.085"));
        assert_eq!(find("hysteresis_s1_reversal_mom_threshold"), Some("0.08"));
        assert_eq!(
            find("hysteresis_s1_support_composite_threshold"),
            Some("0.025")
        );
        assert_eq!(find("risk_per_trade_equity_pct"), Some("0.006"));
        assert_eq!(find("max_portfolio_heat_pct"), Some("0.08"));
        assert_eq!(find("signal_timeframe"), Some("4h"));
        assert_eq!(find("wall_clock_normalize_indicators"), Some("true"));
        assert_eq!(find("s3_strict_admission_enabled"), Some("true"));
        assert_eq!(find("enable_scale_in_out_rebalance"), Some("true"));
        assert_eq!(find("enforce_slot_spread_weight_cap"), Some("false"));
        assert_eq!(find("max_entries_per_bar"), Some("0"));
        assert_eq!(find("enable_regime_budget_multipliers"), Some("true"));
        assert_eq!(find("chop_long_weight_mult"), Some("0.50"));
        assert_eq!(find("chop_short_weight_mult"), Some("0.65"));
        assert_eq!(find("neutral_long_weight_mult"), Some("0.65"));
        assert_eq!(find("signal_exit_confirm_bars"), Some("1"));
        assert_eq!(find("suppress_direct_flips"), Some("false"));
        assert_eq!(find("max_net_exposure_ratio_of_gross"), Some("0.6"));
        assert_eq!(find("maker_first_low_urgency_entries"), Some("true"));
        assert_eq!(find("maker_only_rest_ttl_ms"), Some("60000"));
        assert_eq!(find("funding_entry_timing_enabled"), Some("true"));
        assert_eq!(find("funding_entry_defer_min_rate_hourly"), Some("0.0001"));
        assert_eq!(find("funding_entry_defer_window_sec"), Some("900"));
        assert_eq!(
            find("max_adverse_entry_funding_rate_hourly"),
            Some("0.0003")
        );
        assert_eq!(find("min_equity_halt_usdc"), Some("50.0"));
        assert_eq!(find("retention_snapshots_days"), Some("7"));
        assert_eq!(find("retention_telemetry_days"), Some("14"));
        assert_eq!(find("retention_order_audit_days"), Some("30"));
        assert_eq!(find("retention_cooldowns_days"), Some("14"));
        assert_eq!(find("retention_alert_queue_days"), Some("30"));
        assert_eq!(find("retention_ohlcv_bars_days"), Some("180"));
        assert_eq!(find("retention_funding_events_days"), Some("365"));
        assert_eq!(find("retention_prune_interval_sec"), Some("3600"));
        assert_eq!(find("retention_prune_batch_size"), Some("1000"));
        assert_eq!(find("web_trusted_proxies"), Some(""));
        assert_eq!(find("priority_monitor_health_json"), Some(""));
        assert_eq!(find("ws_stream_status_json"), Some(""));
        assert_eq!(find("live_exchange_maker_fee_bps"), Some("0.0"));
        assert_eq!(find("live_exchange_taker_fee_bps"), Some("0.0"));
        assert_eq!(find("fee_tier"), Some("wood"));
        assert_eq!(find("maker_fee_bps"), Some("1.5"));
        assert_eq!(find("taker_fee_bps"), Some("4.5"));
        assert_eq!(find("maker_rebate_bps"), Some("0.0"));

        // Preserved seeds
        assert_eq!(find("core_min_day_volume_usdc"), Some("2000000.0"));
        assert_eq!(find("event_min_day_volume_usdc"), Some("500000.0"));
        assert_eq!(find("max_daily_drawdown_pct"), Some("0.15"));
        assert_eq!(find("web_allow_remote_bind"), Some("false"));
        assert_eq!(find("stop_out_cooldown_sec"), Some("1800"));
        assert_eq!(find("take_profit_atr_mult"), Some("3.8"));
        assert_eq!(find("take_profit_default_pct"), Some("0.070"));
        assert_eq!(find("live_vault_info_json"), Some(""));
        assert_eq!(find("hyperliquid_vault_address"), Some(""));
        assert_eq!(find("vault_role"), Some("follower"));
        assert_eq!(find("vault_target_allocation_pct"), Some("0.0"));
        assert_eq!(find("vault_profit_sweep_threshold_usdc"), Some("0.0"));
        assert_eq!(find("vault_notes"), Some(""));
        assert_eq!(find("live_exchange_equity_synced_at_ms"), Some("0"));
        assert_eq!(find("live_exchange_margin_used_usdc"), Some("0.0"));
        assert_eq!(find("live_exchange_withdrawable_usdc"), Some("0.0"));
        assert_eq!(find("live_exchange_open_orders_count"), Some("0"));
        assert_eq!(find("live_exchange_spot_usdc"), Some("0.0"));
        assert_eq!(find("live_exchange_spot_synced_at_ms"), Some("0"));
        assert_eq!(find("live_exchange_account_mode"), Some("default"));
        assert_eq!(find("live_exchange_perp_margin_equity_usdc"), Some("0.0"));
        assert_eq!(find("live_exchange_portfolio_pnl_json"), Some(""));
        assert_eq!(find("live_exchange_position_leverage_json"), Some(""));

        // Ensure zero duplicate keys and every non-immutable, non-empty-secret seed validates
        let mut seen = std::collections::HashSet::new();
        for (k, v, _, _) in &seeds {
            assert!(seen.insert(*k), "duplicate seed key {k}");
            if is_immutable_security_config_key(k) {
                assert!(matches!(
                    validate_core_config_key_value(k, v),
                    Err(AegisError::SecurityViolation(_))
                ));
            } else if !matches!(*k, "private_key" | "telegram_bot_token") {
                assert!(
                    validate_core_config_key_value(k, v).is_ok(),
                    "seed {k}={v} failed validation"
                );
            }
        }
    }

    #[test]
    fn test_validate_core_config_key_value_bounds_and_security() {
        assert!(validate_core_config_key_value("max_alo_chase_drift_bps", "60.0").is_ok());
        assert!(validate_core_config_key_value("max_alo_chase_drift_bps", "301.0").is_err());
        assert!(validate_core_config_key_value("risk_per_trade_equity_pct", "0.0").is_ok());
        assert!(validate_core_config_key_value("risk_per_trade_equity_pct", "0.06").is_err());
        assert!(validate_core_config_key_value("retention_ohlcv_bars_days", "29").is_err());
        assert!(validate_core_config_key_value("retention_ohlcv_bars_days", "180").is_ok());
        assert!(validate_core_config_key_value("backtest_warmup_bars", "0").is_err());
        assert!(validate_core_config_key_value("backtest_warmup_bars", "1").is_ok());
        assert!(validate_core_config_key_value("backtest_warmup_bars", "500").is_ok());
        assert!(validate_core_config_key_value("backtest_warmup_bars", "501").is_err());
        assert!(validate_core_config_key_value("stagnation_time_stop_hours", "168.0").is_ok());
        assert!(validate_core_config_key_value("stagnation_time_stop_hours", "168.1").is_err());
        assert!(validate_core_config_key_value("hl_websocket_enabled", "maybe").is_err());
        assert!(matches!(
            validate_core_config_key_value("schema_migration_version", "2.2.0"),
            Err(AegisError::SecurityViolation(_))
        ));

        for tf in ["1m", "5m", "15m", "1h", "4h", "1d"] {
            assert!(validate_core_config_key_value("signal_timeframe", tf).is_ok());
        }
        assert!(validate_core_config_key_value("signal_timeframe", "30m").is_err());
        assert!(validate_core_config_key_value("max_portfolio_heat_pct", "0.01").is_ok());
        assert!(validate_core_config_key_value("max_portfolio_heat_pct", "1.0").is_ok());
        assert!(validate_core_config_key_value("max_portfolio_heat_pct", "0.009").is_err());
        assert!(validate_core_config_key_value("max_portfolio_heat_pct", "1.01").is_err());
        assert!(validate_core_config_key_value("max_entries_per_bar", "0").is_ok());
        assert!(validate_core_config_key_value("max_entries_per_bar", "100").is_ok());
        assert!(validate_core_config_key_value("max_entries_per_bar", "101").is_err());
        assert!(validate_core_config_key_value("chop_long_weight_mult", "0.0").is_ok());
        assert!(validate_core_config_key_value("chop_long_weight_mult", "1.01").is_err());
        assert!(validate_core_config_key_value("signal_exit_confirm_bars", "1").is_ok());
        assert!(validate_core_config_key_value("signal_exit_confirm_bars", "5").is_ok());
        assert!(validate_core_config_key_value("signal_exit_confirm_bars", "0").is_err());
        assert!(validate_core_config_key_value("signal_exit_confirm_bars", "6").is_err());
        assert!(validate_core_config_key_value("max_net_exposure_ratio_of_gross", "0.10").is_ok());
        assert!(validate_core_config_key_value("max_net_exposure_ratio_of_gross", "0.09").is_err());
        assert!(validate_core_config_key_value("maker_only_rest_ttl_ms", "5000").is_ok());
        assert!(validate_core_config_key_value("maker_only_rest_ttl_ms", "600000").is_ok());
        assert!(validate_core_config_key_value("maker_only_rest_ttl_ms", "4999").is_err());
        assert!(validate_core_config_key_value("maker_only_rest_ttl_ms", "600001").is_err());
        assert!(
            validate_core_config_key_value("funding_entry_defer_min_rate_hourly", "0.05").is_ok()
        );
        assert!(
            validate_core_config_key_value("funding_entry_defer_min_rate_hourly", "0.051").is_err()
        );
        assert!(validate_core_config_key_value("funding_entry_defer_window_sec", "3600").is_ok());
        assert!(validate_core_config_key_value("funding_entry_defer_window_sec", "3601").is_err());
        assert!(validate_core_config_key_value("early_loser_r0_mult", "0.05").is_ok());
        assert!(validate_core_config_key_value("early_loser_r0_mult", "1.0").is_ok());
        assert!(validate_core_config_key_value("early_loser_r0_mult", "0.049").is_err());
        assert!(validate_core_config_key_value("early_loser_r0_mult", "1.01").is_err());
        assert!(validate_core_config_key_value("early_loser_max_loss_pct", "0.003").is_ok());
        assert!(validate_core_config_key_value("early_loser_max_loss_pct", "0.10").is_ok());
        assert!(validate_core_config_key_value("early_loser_max_loss_pct", "0.0029").is_err());
        assert!(validate_core_config_key_value("early_loser_max_loss_pct", "0.101").is_err());
        assert!(validate_core_config_key_value("scale_in_min_atr_mult", "0.25").is_ok());
        assert!(validate_core_config_key_value("scale_in_min_atr_mult", "5.0").is_ok());
        assert!(validate_core_config_key_value("scale_in_min_atr_mult", "-0.01").is_err());
        assert!(validate_core_config_key_value("scale_in_min_atr_mult", "5.01").is_err());
        assert!(validate_core_config_key_value("scale_in_min_spacing_bps", "15.0").is_ok());
        assert!(validate_core_config_key_value("scale_in_min_spacing_bps", "500.0").is_ok());
        assert!(validate_core_config_key_value("scale_in_min_spacing_bps", "-1.0").is_err());
        assert!(validate_core_config_key_value("scale_in_min_spacing_bps", "500.1").is_err());
        assert!(validate_core_config_key_value("scale_in_reduce_cooldown_sec", "900").is_ok());
        assert!(validate_core_config_key_value("scale_in_reduce_cooldown_sec", "86400").is_ok());
        assert!(validate_core_config_key_value("scale_in_reduce_cooldown_sec", "-1").is_err());
        assert!(validate_core_config_key_value("scale_in_reduce_cooldown_sec", "86401").is_err());
        assert!(validate_core_config_key_value("reduce_min_net_edge_bps", "8.0").is_ok());
        assert!(validate_core_config_key_value("reduce_min_net_edge_bps", "500.0").is_ok());
        assert!(validate_core_config_key_value("reduce_min_net_edge_bps", "-0.1").is_err());
        assert!(validate_core_config_key_value("reduce_min_net_edge_bps", "500.1").is_err());

        // v2.1 Trading & VM Health Remediation config keys
        assert!(validate_core_config_key_value("max_protective_stop_pct", "0.055").is_ok());
        assert!(validate_core_config_key_value("max_protective_stop_pct", "0.055").is_ok());
        assert!(validate_core_config_key_value("max_protective_stop_pct", "0.25").is_ok());
        assert!(validate_core_config_key_value("max_protective_stop_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("max_protective_stop_pct", "0.251").is_err());

        assert!(validate_core_config_key_value("max_take_profit_pct", "0.085").is_ok());
        assert!(validate_core_config_key_value("max_take_profit_pct", "0.085").is_ok());
        assert!(validate_core_config_key_value("max_take_profit_pct", "0.50").is_ok());
        assert!(validate_core_config_key_value("max_take_profit_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("max_take_profit_pct", "0.501").is_err());

        assert!(validate_core_config_key_value("breakeven_trigger_max_pct", "0.0").is_ok());
        assert!(validate_core_config_key_value("breakeven_trigger_max_pct", "0.018").is_ok());
        assert!(validate_core_config_key_value("breakeven_trigger_max_pct", "0.15").is_ok());
        assert!(validate_core_config_key_value("breakeven_trigger_max_pct", "0.25").is_ok());
        assert!(validate_core_config_key_value("breakeven_trigger_max_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("breakeven_trigger_max_pct", "0.251").is_err());

        assert!(validate_core_config_key_value("breakeven_min_lock_pct", "0.0").is_ok());
        assert!(validate_core_config_key_value("breakeven_min_lock_pct", "0.0035").is_ok());
        assert!(validate_core_config_key_value("breakeven_min_lock_pct", "0.05").is_ok());
        assert!(validate_core_config_key_value("breakeven_min_lock_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("breakeven_min_lock_pct", "0.051").is_err());

        assert!(validate_core_config_key_value("early_loser_min_hold_sec", "60").is_ok());
        assert!(validate_core_config_key_value("early_loser_min_hold_sec", "120").is_ok());
        assert!(validate_core_config_key_value("early_loser_min_hold_sec", "900").is_ok());
        assert!(validate_core_config_key_value("early_loser_min_hold_sec", "14400").is_ok());
        assert!(validate_core_config_key_value("early_loser_min_hold_sec", "59").is_err());
        assert!(validate_core_config_key_value("early_loser_min_hold_sec", "14401").is_err());

        assert!(
            validate_core_config_key_value("max_adverse_entry_funding_rate_hourly", "0.0003")
                .is_ok()
        );
        assert!(
            validate_core_config_key_value("max_adverse_entry_funding_rate_hourly", "0.0003")
                .is_ok()
        );
        assert!(
            validate_core_config_key_value("max_adverse_entry_funding_rate_hourly", "0.05").is_ok()
        );
        assert!(
            validate_core_config_key_value("max_adverse_entry_funding_rate_hourly", "-0.0001")
                .is_err()
        );
        assert!(
            validate_core_config_key_value("max_adverse_entry_funding_rate_hourly", "0.051")
                .is_err()
        );

        // RotationalChop & Sleeve 3 CHOP_CARRY_RV_PAIR config keys
        assert!(validate_core_config_key_value("enable_chop_carry_rv", "true").is_ok());
        assert!(validate_core_config_key_value("enable_chop_carry_rv", "false").is_ok());
        assert!(validate_core_config_key_value("enable_chop_carry_rv", "maybe").is_err());

        assert!(validate_core_config_key_value("chop_max_pairs", "1").is_ok());
        assert!(validate_core_config_key_value("chop_max_pairs", "6").is_ok());
        assert!(validate_core_config_key_value("chop_max_pairs", "0").is_err());
        assert!(validate_core_config_key_value("chop_max_pairs", "7").is_err());

        assert!(validate_core_config_key_value("chop_er_enter_threshold", "0.34").is_ok());
        assert!(validate_core_config_key_value("chop_er_enter_threshold", "0.04").is_err());
        assert!(validate_core_config_key_value("chop_er_enter_threshold", "0.96").is_err());
        assert!(validate_core_config_key_value("chop_er_enter_threshold", "NaN").is_err());

        assert!(validate_core_config_key_value("chop_er_exit_threshold", "0.42").is_ok());
        assert!(validate_core_config_key_value("chop_er_exit_threshold", "1.01").is_err());
        assert!(validate_core_config_key_value("chop_coin_er24_max", "0.34").is_ok());
        assert!(validate_core_config_key_value("chop_coin_er24_max", "0.04").is_err());
        assert!(validate_core_config_key_value("chop_coin_er24_max", "1.01").is_err());

        assert!(validate_core_config_key_value("chop_carry_rv_budget", "0.80").is_ok());
        assert!(validate_core_config_key_value("chop_carry_rv_budget", "-0.01").is_err());
        assert!(validate_core_config_key_value("chop_carry_rv_budget", "2.51").is_err());
        assert!(validate_core_config_key_value("chop_leg_weight", "0.20").is_ok());
        assert!(validate_core_config_key_value("chop_leg_weight", "0.005").is_err());
        assert!(validate_core_config_key_value("chop_leg_weight", "0.51").is_err());
        assert!(validate_core_config_key_value("chop_disp_weight", "0.85").is_ok());
        assert!(validate_core_config_key_value("chop_disp_weight", "5.1").is_err());
        assert!(validate_core_config_key_value("chop_carry_bonus_mult", "2.20").is_ok());
        assert!(validate_core_config_key_value("chop_carry_bonus_mult", "10.1").is_err());
        assert!(validate_core_config_key_value("chop_min_leg_score", "0.90").is_ok());
        assert!(validate_core_config_key_value("chop_min_leg_score", "10.1").is_err());
        assert!(validate_core_config_key_value("chop_min_pair_score", "2.10").is_ok());
        assert!(validate_core_config_key_value("chop_min_pair_score", "20.1").is_err());

        assert!(validate_core_config_key_value("chop_tp_pct", "0.004").is_ok());
        assert!(validate_core_config_key_value("chop_tp_pct", "0.10").is_ok());
        assert!(validate_core_config_key_value("chop_tp_pct", "0.0039").is_err());
        assert!(validate_core_config_key_value("chop_tp_pct", "0.101").is_err());

        assert!(validate_core_config_key_value("chop_sl_pct", "0.006").is_ok());
        assert!(validate_core_config_key_value("chop_sl_pct", "0.15").is_ok());
        assert!(validate_core_config_key_value("chop_sl_pct", "0.0059").is_err());
        assert!(validate_core_config_key_value("chop_sl_pct", "0.151").is_err());

        assert!(
            validate_core_config_key_value("chop_max_adverse_funding_hourly", "0.00025").is_ok()
        );
        assert!(
            validate_core_config_key_value("chop_max_adverse_funding_hourly", "0.011").is_err()
        );
        assert!(
            validate_core_config_key_value("chop_mainnet_max_abs_funding_hourly", "0.00060")
                .is_ok()
        );
        assert!(
            validate_core_config_key_value("chop_mainnet_max_abs_funding_hourly", "0.051").is_err()
        );

        assert!(validate_core_config_key_value("chop_mainnet_min_oi_usdc", "15000000.0").is_ok());
        assert!(validate_core_config_key_value("chop_mainnet_min_oi_usdc", "-1.0").is_err());
        assert!(validate_core_config_key_value("chop_testnet_min_oi_usdc", "50000.0").is_ok());
        assert!(validate_core_config_key_value("chop_testnet_min_oi_usdc", "-1.0").is_err());

        assert!(validate_core_config_key_value("chop_min_max_leverage", "10.0").is_ok());
        assert!(validate_core_config_key_value("chop_min_max_leverage", "0.9").is_err());
        assert!(validate_core_config_key_value("chop_min_max_leverage", "101.0").is_err());

        assert!(validate_core_config_key_value("chop_max_hold_hours", "1.0").is_ok());
        assert!(validate_core_config_key_value("chop_max_hold_hours", "72.0").is_ok());
        assert!(validate_core_config_key_value("chop_max_hold_hours", "0.9").is_err());
        assert!(validate_core_config_key_value("chop_max_hold_hours", "72.1").is_err());

        // v2.2 Profit-Improvement & Surveillance Config Keys
        assert!(validate_core_config_key_value("solo_s1_max_weight", "0.10").is_ok());
        assert!(validate_core_config_key_value("solo_s1_max_weight", "0.10").is_ok());
        assert!(validate_core_config_key_value("solo_s1_max_weight", "1.0").is_ok());
        assert!(validate_core_config_key_value("solo_s1_max_weight", "-0.01").is_err());
        assert!(validate_core_config_key_value("solo_s1_max_weight", "1.01").is_err());

        assert!(validate_core_config_key_value("max_entry_24h_extension_pct", "0.07").is_ok());
        assert!(validate_core_config_key_value("max_entry_24h_extension_pct", "0.07").is_ok());
        assert!(validate_core_config_key_value("max_entry_24h_extension_pct", "0.50").is_ok());
        assert!(validate_core_config_key_value("max_entry_24h_extension_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("max_entry_24h_extension_pct", "0.501").is_err());

        assert!(validate_core_config_key_value("max_entry_ema24_atr_dev", "2.5").is_ok());
        assert!(validate_core_config_key_value("max_entry_ema24_atr_dev", "2.5").is_ok());
        assert!(validate_core_config_key_value("max_entry_ema24_atr_dev", "10.0").is_ok());
        assert!(validate_core_config_key_value("max_entry_ema24_atr_dev", "-0.1").is_err());
        assert!(validate_core_config_key_value("max_entry_ema24_atr_dev", "10.1").is_err());

        assert!(validate_core_config_key_value("short_bottom_guard_mode", "disjunctive").is_ok());
        assert!(
            validate_core_config_key_value("short_bottom_guard_mode", "bear_conjunctive").is_ok()
        );
        assert!(validate_core_config_key_value("short_bottom_guard_mode", "conjunctive").is_ok());
        assert!(
            validate_core_config_key_value("short_bottom_guard_mode", "  BEAR_CONJUNCTIVE  ")
                .is_ok()
        );
        assert!(validate_core_config_key_value("short_bottom_guard_mode", "Conjunctive").is_ok());
        assert!(
            validate_core_config_key_value("short_bottom_guard_mode", "bear_bounce_only").is_err()
        );
        assert!(validate_core_config_key_value("short_bottom_guard_mode", "disabled").is_err());
        assert!(validate_core_config_key_value("short_bottom_guard_mode", "").is_err());
        assert!(validate_core_config_key_value("short_bottom_guard_mode", "invalid").is_err());

        assert!(validate_core_config_key_value("profit_lock_tier2_trigger_pct", "0.025").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier2_trigger_pct", "0.025").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier2_trigger_pct", "0.25").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier2_trigger_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("profit_lock_tier2_trigger_pct", "0.251").is_err());

        assert!(validate_core_config_key_value("profit_lock_tier2_floor_pct", "0.010").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier2_floor_pct", "0.010").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier2_floor_pct", "0.15").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier2_floor_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("profit_lock_tier2_floor_pct", "0.151").is_err());

        assert!(validate_core_config_key_value("profit_lock_tier3_trigger_pct", "0.036").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier3_trigger_pct", "0.036").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier3_trigger_pct", "0.35").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier3_trigger_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("profit_lock_tier3_trigger_pct", "0.351").is_err());

        assert!(validate_core_config_key_value("profit_lock_tier3_floor_pct", "0.020").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier3_floor_pct", "0.020").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier3_floor_pct", "0.25").is_ok());
        assert!(validate_core_config_key_value("profit_lock_tier3_floor_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("profit_lock_tier3_floor_pct", "0.251").is_err());

        assert!(validate_core_config_key_value("chop_exit_cooldown_sec", "0").is_ok());
        assert!(validate_core_config_key_value("chop_exit_cooldown_sec", "1800").is_ok());
        assert!(validate_core_config_key_value("chop_exit_cooldown_sec", "86400").is_ok());
        assert!(validate_core_config_key_value("chop_exit_cooldown_sec", "-1").is_err());
        assert!(validate_core_config_key_value("chop_exit_cooldown_sec", "86401").is_err());

        assert!(validate_core_config_key_value("chop_max_oracle_basis_bps", "100.0").is_ok());
        assert!(validate_core_config_key_value("chop_max_oracle_basis_bps", "100.0").is_ok());
        assert!(validate_core_config_key_value("chop_max_oracle_basis_bps", "500.0").is_ok());
        assert!(validate_core_config_key_value("chop_max_oracle_basis_bps", "-0.1").is_err());
        assert!(validate_core_config_key_value("chop_max_oracle_basis_bps", "500.1").is_err());

        assert!(validate_core_config_key_value("chop_max_mark_mid_bps", "40.0").is_ok());
        assert!(validate_core_config_key_value("chop_max_mark_mid_bps", "40.0").is_ok());
        assert!(validate_core_config_key_value("chop_max_mark_mid_bps", "500.0").is_ok());
        assert!(validate_core_config_key_value("chop_max_mark_mid_bps", "-0.1").is_err());
        assert!(validate_core_config_key_value("chop_max_mark_mid_bps", "500.1").is_err());

        assert!(
            validate_core_config_key_value("chop_testnet_max_abs_funding_hourly", "0.0").is_ok()
        );
        assert!(
            validate_core_config_key_value("chop_testnet_max_abs_funding_hourly", "0.00060")
                .is_ok()
        );
        assert!(
            validate_core_config_key_value("chop_testnet_max_abs_funding_hourly", "0.05").is_ok()
        );
        assert!(
            validate_core_config_key_value("chop_testnet_max_abs_funding_hourly", "-0.0001")
                .is_err()
        );
        assert!(
            validate_core_config_key_value("chop_testnet_max_abs_funding_hourly", "0.051").is_err()
        );

        assert!(validate_core_config_key_value("chop_unhedged_max_hold_hours", "0.0").is_ok());
        assert!(validate_core_config_key_value("chop_unhedged_max_hold_hours", "2.0").is_ok());
        assert!(validate_core_config_key_value("chop_unhedged_max_hold_hours", "72.0").is_ok());
        assert!(validate_core_config_key_value("chop_unhedged_max_hold_hours", "-0.1").is_err());
        assert!(validate_core_config_key_value("chop_unhedged_max_hold_hours", "72.1").is_err());

        for bool_key in [
            "require_s2_confirm_longs_outside_bull",
            "chop_suppress_in_bear_breadth",
            "chop_exit_counter_breadth_directional",
            "enforce_cross_margin_before_entry",
        ] {
            assert!(validate_core_config_key_value(bool_key, "true").is_ok());
            assert!(validate_core_config_key_value(bool_key, "false").is_ok());
            assert!(validate_core_config_key_value(bool_key, "yes").is_err());
        }

        assert!(validate_core_config_key_value("target_cross_leverage", "1").is_ok());
        assert!(validate_core_config_key_value("target_cross_leverage", "10").is_ok());
        assert!(validate_core_config_key_value("target_cross_leverage", "50").is_ok());
        assert!(validate_core_config_key_value("target_cross_leverage", "0").is_err());
        assert!(validate_core_config_key_value("target_cross_leverage", "51").is_err());

        assert!(validate_core_config_key_value("eligibility_exit_hysteresis_mult", "0.50").is_ok());
        assert!(validate_core_config_key_value("eligibility_exit_hysteresis_mult", "0.75").is_ok());
        assert!(validate_core_config_key_value("eligibility_exit_hysteresis_mult", "1.00").is_ok());
        assert!(
            validate_core_config_key_value("eligibility_exit_hysteresis_mult", "0.49").is_err()
        );
        assert!(
            validate_core_config_key_value("eligibility_exit_hysteresis_mult", "1.01").is_err()
        );

        // v2.3 Anti-Whipsaw, Multi-Day Exhaustion, and Thin-Liquidity Config Keys
        assert!(
            validate_core_config_key_value("chop_directional_short_exit_breadth", "0.45").is_ok()
        );
        assert!(
            validate_core_config_key_value("chop_directional_short_exit_breadth", "0.55").is_ok()
        );
        assert!(
            validate_core_config_key_value("chop_directional_short_exit_breadth", "0.95").is_ok()
        );
        assert!(
            validate_core_config_key_value("chop_directional_short_exit_breadth", "0.44").is_err()
        );
        assert!(
            validate_core_config_key_value("chop_directional_short_exit_breadth", "0.96").is_err()
        );

        assert!(validate_core_config_key_value("regime_entry_confirm_bars", "1").is_ok());
        assert!(validate_core_config_key_value("regime_entry_confirm_bars", "2").is_ok());
        assert!(validate_core_config_key_value("regime_entry_confirm_bars", "6").is_ok());
        assert!(validate_core_config_key_value("regime_entry_confirm_bars", "0").is_err());
        assert!(validate_core_config_key_value("regime_entry_confirm_bars", "7").is_err());

        assert!(validate_core_config_key_value("max_entry_72h_extension_pct", "0.0").is_ok());
        assert!(validate_core_config_key_value("max_entry_72h_extension_pct", "0.12").is_ok());
        assert!(validate_core_config_key_value("max_entry_72h_extension_pct", "0.50").is_ok());
        assert!(validate_core_config_key_value("max_entry_72h_extension_pct", "-0.001").is_err());
        assert!(validate_core_config_key_value("max_entry_72h_extension_pct", "0.501").is_err());

        assert!(validate_core_config_key_value("max_entry_mark_mid_bps", "40.0").is_ok());
        assert!(validate_core_config_key_value("max_entry_mark_mid_bps", "40.0").is_ok());
        assert!(validate_core_config_key_value("max_entry_mark_mid_bps", "500.0").is_ok());
        assert!(validate_core_config_key_value("max_entry_mark_mid_bps", "-0.1").is_err());
        assert!(validate_core_config_key_value("max_entry_mark_mid_bps", "500.1").is_err());

        // v2.2 Modular Multi-Sleeve, Carry, Risk, TWAP & Backtest Config Keys
        assert!(validate_core_config_key_value("carry_min_spread_bps", "0.1").is_ok());
        assert!(validate_core_config_key_value("carry_min_spread_bps", "0.75").is_ok());
        assert!(validate_core_config_key_value("carry_min_spread_bps", "200.0").is_ok());
        assert!(validate_core_config_key_value("carry_min_spread_bps", "0.09").is_err());
        assert!(validate_core_config_key_value("carry_min_spread_bps", "200.1").is_err());

        assert!(validate_core_config_key_value("carry_max_pairs", "1").is_ok());
        assert!(validate_core_config_key_value("carry_max_pairs", "3").is_ok());
        assert!(validate_core_config_key_value("carry_max_pairs", "4").is_ok());
        assert!(validate_core_config_key_value("carry_max_pairs", "0").is_err());
        assert!(validate_core_config_key_value("carry_max_pairs", "5").is_err());

        assert!(validate_core_config_key_value("carry_pair_sl_pct", "0.030").is_ok());
        assert!(validate_core_config_key_value("carry_leg_emergency_sl_pct", "0.060").is_ok());

        for (k, ok_lo, ok_hi, err_lo, err_hi) in [
            ("carry_min_hold_edge_mult", "0.5", "10.0", "0.49", "10.01"),
            (
                "carry_spread_compress_exit_ratio",
                "0.1",
                "0.95",
                "0.09",
                "0.96",
            ),
            ("carry_flip_exit_hours", "0.5", "24.0", "0.49", "24.01"),
            ("carry_sl_pct", "0.005", "0.10", "0.0049", "0.101"),
            ("carry_pair_sl_pct", "0.0", "0.15", "-0.001", "0.151"),
            (
                "carry_leg_emergency_sl_pct",
                "0.02",
                "0.25",
                "0.019",
                "0.251",
            ),
            (
                "carry_unhedged_max_hold_hours",
                "0.0",
                "72.0",
                "-0.1",
                "72.1",
            ),
            (
                "expected_directional_hold_hours",
                "1.0",
                "168.0",
                "0.9",
                "168.1",
            ),
            ("s1_momentum_weight", "0.0", "1.0", "-0.01", "1.01"),
            ("s1_carry_weight", "0.0", "1.0", "-0.01", "1.01"),
            ("max_portfolio_sigma_pct", "0.05", "2.00", "0.049", "2.001"),
            ("partial_tp_1r_trigger_r", "0.5", "3.0", "0.49", "3.01"),
            ("partial_tp_1r_fraction", "0.10", "0.75", "0.09", "0.76"),
            ("dynamic_sleeve_shrinkage", "0.0", "1.0", "-0.01", "1.01"),
            ("drawdown_tier1_pct", "0.01", "0.50", "0.009", "0.501"),
            ("drawdown_tier2_pct", "0.02", "0.75", "0.019", "0.751"),
            (
                "drawdown_high_watermark_usdc",
                "0.0",
                "1e12",
                "-1.0",
                "1.1e12",
            ),
            (
                "live_exchange_maintenance_margin_usdc",
                "0.0",
                "1e12",
                "-1.0",
                "1.1e12",
            ),
            (
                "min_maintenance_margin_buffer_mult",
                "1.5",
                "10.0",
                "1.49",
                "10.01",
            ),
            ("twap_min_notional_usdc", "100.0", "1e9", "99.9", "1.1e9"),
            ("twap_min_depth_fraction", "0.005", "1.0", "0.0049", "1.01"),
            (
                "walk_cost_impact_coeff_bps",
                "0.0",
                "100.0",
                "-0.1",
                "100.1",
            ),
            ("backtest_half_spread_bps", "0.0", "50.0", "-0.1", "50.1"),
            ("backtest_impact_coeff_bps", "0.0", "100.0", "-0.1", "100.1"),
            ("funding_exit_defer_window_sec", "0", "3600", "-1", "3601"),
            ("dynamic_sleeve_lookback_days", "14", "365", "13", "366"),
            ("twap_duration_minutes", "5", "10080", "4", "10081"),
            ("backtest_simulated_latency_ms", "0", "5000", "-1", "5001"),
        ] {
            assert!(
                validate_core_config_key_value(k, ok_lo).is_ok(),
                "{k}={ok_lo} should be ok"
            );
            assert!(
                validate_core_config_key_value(k, ok_hi).is_ok(),
                "{k}={ok_hi} should be ok"
            );
            assert!(
                validate_core_config_key_value(k, err_lo).is_err(),
                "{k}={err_lo} should fail"
            );
            assert!(
                validate_core_config_key_value(k, err_hi).is_err(),
                "{k}={err_hi} should fail"
            );
        }

        for bool_key in [
            "enable_funding_hold_cost_gate",
            "funding_exit_timing_enabled",
            "s1_residual_momentum_enabled",
            "s2_continuous_scoring_enabled",
            "enable_funding_forecast_model",
            "partial_tp_1r_enabled",
            "enable_dynamic_sleeve_allocation",
            "enable_twap_execution",
            "twap_randomize",
            "enable_scale_order_entries",
            "backtest_enable_queue_partial_fills",
        ] {
            assert!(validate_core_config_key_value(bool_key, "true").is_ok());
            assert!(validate_core_config_key_value(bool_key, "false").is_ok());
            assert!(validate_core_config_key_value(bool_key, "yes").is_err());
        }

        for mode in [
            "subspace_projection",
            "btc_hedge_leg",
            "beta_tilt",
            "SUBSPACE_PROJECTION",
        ] {
            assert!(validate_core_config_key_value("beta_neutralization_mode", mode).is_ok());
        }
        assert!(validate_core_config_key_value("beta_neutralization_mode", "invalid").is_err());
    }

    #[test]
    fn test_risk_tier_scaled_risk_budget_and_weight_defaults() {
        assert!(
            (RiskTier::Conservative.default_risk_per_trade_equity_pct(None) - 0.004).abs() < 1e-9
        );
        assert!((RiskTier::Standard.default_risk_per_trade_equity_pct(None) - 0.006).abs() < 1e-9);
        assert!(
            (RiskTier::Aggressive.default_risk_per_trade_equity_pct(None) - 0.008).abs() < 1e-9
        );
        assert!((RiskTier::Extreme.default_risk_per_trade_equity_pct(None) - 0.010).abs() < 1e-9);
        assert!(
            (RiskTier::Custom.default_risk_per_trade_equity_pct(Some(1.5)) - 0.015).abs() < 1e-9
        );
        assert!(
            (RiskTier::Custom.default_risk_per_trade_equity_pct(Some(0.1)) - 0.0025).abs() < 1e-9
        );
        assert!(
            (RiskTier::Custom.default_risk_per_trade_equity_pct(Some(10.0)) - 0.05).abs() < 1e-9
        );
        assert!(
            (RiskTier::Custom.default_risk_per_trade_equity_pct(Some(f64::NAN)) - 0.010).abs()
                < 1e-9
        );

        assert!((RiskTier::Conservative.default_max_single_asset_weight(None) - 0.15).abs() < 1e-9);
        assert!((RiskTier::Standard.default_max_single_asset_weight(None) - 0.15).abs() < 1e-9);
        assert!((RiskTier::Aggressive.default_max_single_asset_weight(None) - 0.20).abs() < 1e-9);
        assert!((RiskTier::Extreme.default_max_single_asset_weight(None) - 0.25).abs() < 1e-9);
        assert!((RiskTier::Custom.default_max_single_asset_weight(Some(0.5)) - 0.15).abs() < 1e-9);
        assert!((RiskTier::Custom.default_max_single_asset_weight(Some(1.5)) - 0.225).abs() < 1e-9);
        assert!((RiskTier::Custom.default_max_single_asset_weight(Some(3.0)) - 0.35).abs() < 1e-9);
        assert!(
            (RiskTier::Custom.default_max_single_asset_weight(Some(f64::NAN)) - 0.15).abs() < 1e-9
        );
    }

    #[test]
    fn test_is_unified_account_mode() {
        assert!(is_unified_account_mode("unifiedAccount"));
        assert!(is_unified_account_mode(" unifiedaccount "));
        assert!(is_unified_account_mode("portfolioMargin"));
        assert!(is_unified_account_mode("PORTFOLIOMARGIN"));
        assert!(!is_unified_account_mode("default"));
        assert!(!is_unified_account_mode("standard"));
        assert!(!is_unified_account_mode(""));
    }

    #[test]
    fn test_config_map_case_insensitive_normalization() {
        let mut raw = HashMap::new();
        raw.insert(" RISK_TIER ".to_string(), "custom".to_string());
        raw.insert("TARGET_LEVERAGE_MULTIPLIER".to_string(), "1.45".to_string());
        raw.insert("MAX_OPEN_POSITIONS".to_string(), "4".to_string());
        raw.insert("WEB_AUTH_ENABLED".to_string(), "true".to_string());
        let mut cfg = ConfigMap::from_map(raw);
        cfg.insert(" Risk_Capital_Cap_Usdc ", "2500.5");
        cfg.insert("MIN_ENTRY_INTERVAL_SEC", "90");

        assert_eq!(cfg.get("risk_tier").map(String::as_str), Some("custom"));
        assert_eq!(cfg.get("RISK_TIER").map(String::as_str), Some("custom"));
        assert_eq!(cfg.get_str("RISK_TIER", ""), "custom");
        assert!((cfg.target_leverage_multiplier() - 1.45).abs() < 1e-9);
        assert!((cfg.get_f64("RISK_CAPITAL_CAP_USDC", 0.0) - 2500.5).abs() < 1e-9);
        assert_eq!(cfg.get_i64("min_entry_interval_sec", 0), 90);
        assert_eq!(cfg.get_usize("max_open_positions", 0), 4);
        assert!(cfg.get_bool("web_auth_enabled", false));
        assert!(cfg.get_bool("WEB_AUTH_ENABLED", false));
    }

    #[test]
    fn test_config_map_from_defaults() {
        let cfg = ConfigMap::from_defaults();
        assert_eq!(cfg.risk_tier(), RiskTier::Standard);
        assert_eq!(cfg.trading_run_mode(), TradingRunMode::Active);
        assert_eq!(cfg.get_str("platform_version", ""), "3.2.0");
        assert!((cfg.get_f64("core_min_day_volume_usdc", 0.0) - 2_000_000.0).abs() < 1e-6);
    }

    #[test]
    fn test_config_seed_defaults_match_documented_recommendations() {
        const OPT_IN_ALLOWLIST: &[&str] = &[
            "chop_testnet_max_abs_funding_hourly",
            "chop_unhedged_max_hold_hours",
            "max_entry_72h_extension_pct",
        ];

        let seeds = default_v2_system_config_seeds();
        let mut checked_count = 0usize;
        let mut allowlisted_seen = std::collections::HashSet::new();

        for (key, seed_val, _, desc) in &seeds {
            let tokens: Vec<&str> = desc.split_whitespace().collect();
            for pair in tokens.windows(2) {
                let curr_word = pair[1].trim_matches(|c: char| !c.is_ascii_alphanumeric());
                if !curr_word.eq_ignore_ascii_case("recommended") {
                    continue;
                }
                let prev_clean = pair[0]
                    .trim_matches(|c: char| matches!(c, '(' | ')' | ';' | ',' | ':' | '[' | ']'));
                let Ok(rec_num) = prev_clean.parse::<f64>() else {
                    continue;
                };
                if !rec_num.is_finite() {
                    continue;
                }

                if OPT_IN_ALLOWLIST.contains(key) {
                    allowlisted_seen.insert(*key);
                    continue;
                }

                let seed_num = seed_val.parse::<f64>().unwrap_or_else(|e| {
                    panic!(
                        "seed '{key}' has numeric recommendation '{prev_clean}' in description but non-numeric default '{seed_val}': {e}"
                    )
                });
                assert!(
                    (seed_num - rec_num).abs() < 1e-12,
                    "Config seed drift for '{key}': seed default is '{seed_val}' ({seed_num}), but description documents '{prev_clean} recommended' ({desc})"
                );
                checked_count += 1;
            }
        }

        assert!(
            checked_count >= 14,
            "Expected drift lint to verify >= 14 numeric recommended seeds, checked {checked_count}"
        );
        for allowed_key in OPT_IN_ALLOWLIST {
            assert!(
                allowlisted_seen.contains(allowed_key),
                "Allowlisted key '{allowed_key}' was not matched by drift lint; remove stale allowlist entry"
            );
        }
    }

    #[test]
    fn test_trading_run_mode_parse_gates_and_validation() {
        assert_eq!(
            TradingRunMode::parse_strict("active").unwrap(),
            TradingRunMode::Active
        );
        assert_eq!(
            TradingRunMode::parse_strict(" DRAIN ").unwrap(),
            TradingRunMode::Drain
        );
        assert_eq!(
            TradingRunMode::parse_strict("paused").unwrap(),
            TradingRunMode::Paused
        );
        assert_eq!(
            TradingRunMode::parse_strict("HALTED").unwrap(),
            TradingRunMode::Halted
        );
        assert_eq!(
            TradingRunMode::parse_strict("Standby").unwrap(),
            TradingRunMode::Standby
        );
        assert!(TradingRunMode::parse_strict("STOPPED").is_err());
        assert_eq!(TradingRunMode::parse("garbage"), TradingRunMode::Active);

        assert!(TradingRunMode::Active.allows_new_entries());
        assert!(TradingRunMode::Active.allows_signal_exits());
        assert!(!TradingRunMode::Active.suspends_background_loops());

        assert!(!TradingRunMode::Drain.allows_new_entries());
        assert!(TradingRunMode::Drain.allows_signal_exits());
        assert!(!TradingRunMode::Drain.suspends_background_loops());

        assert!(!TradingRunMode::Paused.allows_new_entries());
        assert!(!TradingRunMode::Paused.allows_signal_exits());
        assert!(!TradingRunMode::Paused.suspends_background_loops());

        assert!(!TradingRunMode::Halted.allows_new_entries());
        assert!(!TradingRunMode::Halted.allows_signal_exits());
        assert!(!TradingRunMode::Halted.suspends_background_loops());

        assert!(!TradingRunMode::Standby.allows_new_entries());
        assert!(!TradingRunMode::Standby.allows_signal_exits());
        assert!(TradingRunMode::Standby.suspends_background_loops());

        for mode in ["ACTIVE", "drain", "Paused", "HALTED", "standby"] {
            assert!(validate_core_config_key_value("trading_run_mode", mode).is_ok());
        }
        assert!(validate_core_config_key_value("trading_run_mode", "UNKNOWN").is_err());
        assert!(validate_core_config_key_value("trading_run_mode_reason", "").is_ok());
        assert!(
            validate_core_config_key_value("trading_run_mode_reason", "Scheduled maintenance")
                .is_ok()
        );
        assert!(
            validate_core_config_key_value("trading_run_mode_reason", &"x".repeat(241)).is_err()
        );
        assert!(validate_core_config_key_value("trading_run_mode_reason", "bad\ncontrol").is_err());
        assert!(matches!(
            validate_core_config_key_value("trading_run_mode_updated_at_ms", "12345"),
            Err(AegisError::SecurityViolation(_))
        ));
    }

    #[test]
    fn test_hyperliquid_fee_tier_rebate_validation_and_effective_fee_rates() {
        // 1. HyperliquidFeeTier parsing, serialization, volume mapping, and fee schedules
        for (raw, tier, as_str, expected_rates) in [
            ("wood", HyperliquidFeeTier::Wood, "wood", (1.5, 4.5)),
            (" BRONZE ", HyperliquidFeeTier::Bronze, "bronze", (1.2, 4.0)),
            ("Silver", HyperliquidFeeTier::Silver, "silver", (0.8, 3.5)),
            ("GOLD", HyperliquidFeeTier::Gold, "gold", (0.4, 3.0)),
            (
                "platinum",
                HyperliquidFeeTier::Platinum,
                "platinum",
                (0.0, 2.8),
            ),
            (
                "Diamond",
                HyperliquidFeeTier::Diamond,
                "diamond",
                (0.0, 2.6),
            ),
        ] {
            assert_eq!(HyperliquidFeeTier::parse(raw), Some(tier));
            assert_eq!(tier.as_str(), as_str);
            assert_eq!(tier.perpetual_fee_rates_bps(), expected_rates);
            let json = serde_json::to_string(&tier).unwrap();
            assert_eq!(json, format!("\"{as_str}\""));
            let roundtrip: HyperliquidFeeTier = serde_json::from_str(&json).unwrap();
            assert_eq!(roundtrip, tier);
        }
        assert_eq!(HyperliquidFeeTier::parse("custom"), None);
        assert_eq!(HyperliquidFeeTier::parse(""), None);

        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(f64::NAN),
            HyperliquidFeeTier::Wood
        );
        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(f64::INFINITY),
            HyperliquidFeeTier::Wood
        );
        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(-100.0),
            HyperliquidFeeTier::Wood
        );
        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(4_999_999.99),
            HyperliquidFeeTier::Wood
        );
        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(5_000_000.0),
            HyperliquidFeeTier::Bronze
        );
        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(25_000_000.0),
            HyperliquidFeeTier::Silver
        );
        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(100_000_000.0),
            HyperliquidFeeTier::Gold
        );
        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(500_000_000.0),
            HyperliquidFeeTier::Platinum
        );
        assert_eq!(
            HyperliquidFeeTier::from_14d_weighted_volume_usdc(2_000_000_000.0),
            HyperliquidFeeTier::Diamond
        );

        // 2. Maker rebate tiers
        assert_eq!(hyperliquid_maker_rebate_bps(f64::NAN), 0.0);
        assert_eq!(hyperliquid_maker_rebate_bps(f64::INFINITY), 0.0);
        assert_eq!(hyperliquid_maker_rebate_bps(-1.0), 0.0);
        assert_eq!(hyperliquid_maker_rebate_bps(0.49), 0.0);
        assert!((hyperliquid_maker_rebate_bps(0.5) - 0.1).abs() < 1e-12);
        assert!((hyperliquid_maker_rebate_bps(1.49) - 0.1).abs() < 1e-12);
        assert!((hyperliquid_maker_rebate_bps(1.5) - 0.2).abs() < 1e-12);
        assert!((hyperliquid_maker_rebate_bps(2.99) - 0.2).abs() < 1e-12);
        assert!((hyperliquid_maker_rebate_bps(3.0) - 0.3).abs() < 1e-12);

        // 3. ConfigMap::effective_fee_rates_bps()
        assert_eq!(ConfigMap::new().effective_fee_rates_bps(), (1.5, 4.5, 0.0));
        assert_eq!(
            ConfigMap::from_defaults().effective_fee_rates_bps(),
            (1.5, 4.5, 0.0)
        );

        let mut tier_cfg = ConfigMap::new();
        tier_cfg.insert("fee_tier", "platinum");
        tier_cfg.insert("backtest_maker_volume_share_pct", "2.0");
        assert_eq!(tier_cfg.effective_fee_rates_bps(), (0.0, 2.8, 0.2));

        // Explicit maker_rebate_bps (>0) overrides backtest_maker_volume_share_pct and clamps to 1.0
        tier_cfg.insert("maker_rebate_bps", "0.25");
        assert_eq!(tier_cfg.effective_fee_rates_bps(), (0.0, 2.8, 0.25));
        tier_cfg.insert("maker_rebate_bps", "3.0");
        assert_eq!(tier_cfg.effective_fee_rates_bps(), (0.0, 2.8, 1.0));

        // Custom / explicit maker_fee_bps and taker_fee_bps fallback
        let mut custom_cfg = ConfigMap::new();
        custom_cfg.insert("fee_tier", "custom");
        assert_eq!(custom_cfg.effective_fee_rates_bps(), (1.5, 4.5, 0.0));
        custom_cfg.insert("maker_fee_bps", "0.9");
        custom_cfg.insert("taker_fee_bps", "3.2");
        assert_eq!(custom_cfg.effective_fee_rates_bps(), (0.9, 3.2, 0.0));

        // Synced live exchange fees supersede static schedule; negative maker fee encodes rebate up to 5.0 bps
        let mut live_pos = tier_cfg.clone();
        live_pos.insert("live_exchange_maker_fee_bps", "1.1");
        live_pos.insert("live_exchange_taker_fee_bps", "3.4");
        assert_eq!(live_pos.effective_fee_rates_bps(), (1.1, 3.4, 0.0));

        let mut live_rebate = tier_cfg;
        live_rebate.insert("live_exchange_maker_fee_bps", "-0.3");
        live_rebate.insert("live_exchange_taker_fee_bps", "2.6");
        assert_eq!(live_rebate.effective_fee_rates_bps(), (0.0, 2.6, 0.3));

        live_rebate.insert("live_exchange_maker_fee_bps", "-9.0");
        live_rebate.insert("live_exchange_taker_fee_bps", "150.0");
        assert_eq!(live_rebate.effective_fee_rates_bps(), (0.0, 100.0, 5.0));

        // 4. Key/value validator coverage for v2.2.1 fee keys
        for tier in [
            "wood", "bronze", "silver", "gold", "platinum", "diamond", "custom", "PLATINUM",
        ] {
            assert!(validate_core_config_key_value("fee_tier", tier).is_ok());
        }
        assert!(validate_core_config_key_value("fee_tier", "titanium").is_err());

        assert!(validate_core_config_key_value("maker_rebate_bps", "0.0").is_ok());
        assert!(validate_core_config_key_value("maker_rebate_bps", "1.0").is_ok());
        assert!(validate_core_config_key_value("maker_rebate_bps", "-0.01").is_err());
        assert!(validate_core_config_key_value("maker_rebate_bps", "1.01").is_err());

        assert!(validate_core_config_key_value("backtest_maker_volume_share_pct", "0.0").is_ok());
        assert!(validate_core_config_key_value("backtest_maker_volume_share_pct", "3.0").is_ok());
        assert!(validate_core_config_key_value("backtest_maker_volume_share_pct", "100.0").is_ok());
        assert!(validate_core_config_key_value("backtest_maker_volume_share_pct", "-0.1").is_err());
        assert!(
            validate_core_config_key_value("backtest_maker_volume_share_pct", "100.1").is_err()
        );
    }

    #[test]
    fn test_correlation_diversification_and_s1_horizon_seeds_and_validation() {
        let cfg = ConfigMap::from_defaults();
        assert_eq!(cfg.get_str("s1_momentum_horizon_mode", ""), "fast");
        assert!(!cfg.get_bool("enable_correlation_cluster_diversification", true));
        assert!((cfg.get_f64("corr_cluster_strength", -1.0) - 1.0).abs() < 1e-9);
        assert!((cfg.get_f64("corr_cluster_power", -1.0) - 2.0).abs() < 1e-9);
        assert_eq!(cfg.get_i64("corr_cluster_lookback_days", 0), 30);
        assert!((cfg.get_f64("corr_cluster_max_corr_threshold", -1.0) - 0.0).abs() < 1e-9);
        assert_eq!(cfg.get_usize("corr_cluster_max_same_side", 0), 2);
        assert!((cfg.get_f64("carry_min_pair_correlation", -1.0) - 0.0).abs() < 1e-9);

        for mode in ["fast", "medium", "blend", "MEDIUM"] {
            assert!(validate_core_config_key_value("s1_momentum_horizon_mode", mode).is_ok());
        }
        assert!(validate_core_config_key_value("s1_momentum_horizon_mode", "slow").is_err());

        assert!(validate_core_config_key_value(
            "enable_correlation_cluster_diversification",
            "true"
        )
        .is_ok());
        assert!(validate_core_config_key_value(
            "enable_correlation_cluster_diversification",
            "yes"
        )
        .is_err());

        assert!(validate_core_config_key_value("corr_cluster_strength", "0.0").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_strength", "5.0").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_strength", "-0.1").is_err());
        assert!(validate_core_config_key_value("corr_cluster_strength", "5.1").is_err());

        assert!(validate_core_config_key_value("corr_cluster_power", "1.0").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_power", "4.0").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_power", "0.5").is_err());
        assert!(validate_core_config_key_value("corr_cluster_power", "4.5").is_err());

        assert!(validate_core_config_key_value("corr_cluster_lookback_days", "5").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_lookback_days", "180").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_lookback_days", "4").is_err());
        assert!(validate_core_config_key_value("corr_cluster_lookback_days", "181").is_err());

        assert!(validate_core_config_key_value("corr_cluster_max_corr_threshold", "0.0").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_max_corr_threshold", "0.75").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_max_corr_threshold", "0.99").is_ok());
        assert!(
            validate_core_config_key_value("corr_cluster_max_corr_threshold", "-0.01").is_err()
        );
        assert!(validate_core_config_key_value("corr_cluster_max_corr_threshold", "1.0").is_err());

        assert!(validate_core_config_key_value("corr_cluster_max_same_side", "1").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_max_same_side", "20").is_ok());
        assert!(validate_core_config_key_value("corr_cluster_max_same_side", "0").is_err());
        assert!(validate_core_config_key_value("corr_cluster_max_same_side", "21").is_err());

        assert!(validate_core_config_key_value("carry_min_pair_correlation", "0.0").is_ok());
        assert!(validate_core_config_key_value("carry_min_pair_correlation", "0.65").is_ok());
        assert!(validate_core_config_key_value("carry_min_pair_correlation", "0.95").is_ok());
        assert!(validate_core_config_key_value("carry_min_pair_correlation", "-0.01").is_err());
        assert!(validate_core_config_key_value("carry_min_pair_correlation", "0.96").is_err());
    }

    #[test]
    fn test_paper_market_data_source_parse_and_config_map() {
        assert_eq!(
            PaperMarketDataSource::default(),
            PaperMarketDataSource::Offline
        );
        for (raw, expected, as_str, is_live) in [
            ("offline", PaperMarketDataSource::Offline, "offline", false),
            (
                "  OFFLINE ",
                PaperMarketDataSource::Offline,
                "offline",
                false,
            ),
            ("testnet", PaperMarketDataSource::Testnet, "testnet", true),
            ("Testnet", PaperMarketDataSource::Testnet, "testnet", true),
            ("mainnet", PaperMarketDataSource::Mainnet, "mainnet", true),
            (" MAINNET ", PaperMarketDataSource::Mainnet, "mainnet", true),
        ] {
            assert_eq!(PaperMarketDataSource::parse_strict(raw).unwrap(), expected);
            assert_eq!(PaperMarketDataSource::parse(raw), expected);
            assert_eq!(expected.as_str(), as_str);
            assert_eq!(expected.is_live_feed(), is_live);

            let json = serde_json::to_string(&expected).unwrap();
            assert_eq!(json, format!("\"{as_str}\""));
            let roundtrip: PaperMarketDataSource = serde_json::from_str(&json).unwrap();
            assert_eq!(roundtrip, expected);
        }

        assert!(PaperMarketDataSource::parse_strict("").is_err());
        assert!(PaperMarketDataSource::parse_strict("live").is_err());
        assert!(PaperMarketDataSource::parse_strict("local").is_err());
        assert_eq!(
            PaperMarketDataSource::parse("garbage"),
            PaperMarketDataSource::Offline
        );

        let empty = ConfigMap::new();
        assert_eq!(
            empty.paper_market_data_source(),
            PaperMarketDataSource::Offline
        );
        let mut cfg = ConfigMap::from_defaults();
        assert_eq!(
            cfg.paper_market_data_source(),
            PaperMarketDataSource::Offline
        );
        cfg.insert("paper_market_data_source", "mainnet");
        assert_eq!(
            cfg.paper_market_data_source(),
            PaperMarketDataSource::Mainnet
        );
        cfg.insert("paper_market_data_source", "testnet");
        assert_eq!(
            cfg.paper_market_data_source(),
            PaperMarketDataSource::Testnet
        );
    }

    #[test]
    fn test_hip3_symbol_normalization_and_helpers() {
        // HIP-3 DEX-prefixed coins normalize to lowercase <dex>:UPPERCASE<ticker>
        assert_eq!(
            normalize_hyperliquid_symbol("xyz:NVDA").unwrap(),
            ("xyz:NVDA-USDC".to_string(), "xyz:NVDA".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("XYZ:NVDA-USDC").unwrap(),
            ("xyz:NVDA-USDC".to_string(), "xyz:NVDA".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("xyz:brentoil-usdc").unwrap(),
            ("xyz:BRENTOIL-USDC".to_string(), "xyz:BRENTOIL".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol(" XYZ:SP500/USDC:USDC ").unwrap(),
            ("xyz:SP500-USDC".to_string(), "xyz:SP500".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("dex_2:kweb").unwrap(),
            ("dex_2:KWEB-USDC".to_string(), "dex_2:KWEB".to_string())
        );

        // Legacy CCXT and k-prefix native coins remain unchanged
        assert_eq!(
            normalize_hyperliquid_symbol("BTC/USDC:USDC").unwrap(),
            ("BTC-USDC".to_string(), "BTC".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kPEPE/USDC:USDC").unwrap(),
            ("kPEPE-USDC".to_string(), "kPEPE".to_string())
        );
        assert_eq!(
            normalize_hyperliquid_symbol("kPEPE").unwrap(),
            ("kPEPE-USDC".to_string(), "kPEPE".to_string())
        );

        // Helper functions
        assert_eq!(hip3_dex_prefix("xyz:NVDA"), Some("xyz"));
        assert_eq!(hip3_dex_prefix("xyz:NVDA-USDC"), Some("xyz"));
        assert_eq!(hip3_dex_prefix("XYZ:BRENTOIL-usdc"), Some("XYZ"));
        assert_eq!(hip3_dex_prefix("xyz:NVDA/USDC:USDC"), Some("xyz"));
        assert_eq!(hip3_dex_prefix("BTC"), None);
        assert_eq!(hip3_dex_prefix("BTC-USDC"), None);
        assert_eq!(hip3_dex_prefix("BTC/USDC:USDC"), None);
        assert_eq!(hip3_dex_prefix("kPEPE/USDC:USDC"), None);
        assert_eq!(hip3_dex_prefix("xyz:"), None);
        assert_eq!(hip3_dex_prefix(":NVDA"), None);
        assert_eq!(hip3_dex_prefix("xyz:-USDC"), None);
        assert_eq!(hip3_dex_prefix("xyz:NVDA:extra"), None);

        assert!(is_hip3_tradfi_coin("xyz:NVDA"));
        assert!(is_hip3_tradfi_coin("XYZ:BRENTOIL-USDC"));
        assert!(is_hip3_tradfi_coin("flx:EUR"));
        assert!(!is_hip3_tradfi_coin("BTC"));
        assert!(!is_hip3_tradfi_coin("BTC-USDC"));
        assert!(!is_hip3_tradfi_coin("BTC/USDC:USDC"));
        assert!(!is_hip3_tradfi_coin("kPEPE"));

        // Invalid HIP-3 symbols must fail validation cleanly
        for bad in [
            "",
            "xyz:",
            ":NVDA",
            "xyz:-USDC",
            "xyz:NVDA:USDC",
            "xyz:NVDA-BAD",
            "bad-dex:NVDA",
            "abcdefghijklmnopq:NVDA",
            "xyz:NVDA!",
        ] {
            assert!(
                normalize_hyperliquid_symbol(bad).is_err(),
                "expected invalid symbol '{bad}' to fail"
            );
        }
    }

    #[test]
    fn test_strategy_profiles_parse_overrides_and_validate() {
        assert_eq!(PLATFORM_VERSION, "3.2.0");

        let profiles = [
            StrategyProfile::V2Legacy,
            StrategyProfile::V3MedS1Diversified,
            StrategyProfile::V3MedS1MultiSleeve,
            StrategyProfile::V3MedS1WithXyz,
        ];

        let all_names = StrategyProfile::all_names();
        assert_eq!(all_names.len(), 4);
        for name in all_names {
            let parsed = StrategyProfile::parse_strict(name).unwrap();
            assert_eq!(parsed.as_str(), *name);
            assert!(!parsed.description().is_empty());
        }

        // Alias parsing and invalid rejection
        assert_eq!(
            StrategyProfile::parse_strict("MedS1_pos6_cap75_k2").unwrap(),
            StrategyProfile::V3MedS1Diversified
        );
        assert_eq!(
            StrategyProfile::parse_strict("v2.2.2").unwrap(),
            StrategyProfile::V2Legacy
        );
        assert_eq!(
            StrategyProfile::parse_strict("v3-xyz").unwrap(),
            StrategyProfile::V3MedS1WithXyz
        );
        assert!(StrategyProfile::parse_strict("unknown-profile").is_err());

        let seeds = default_v2_system_config_seeds();
        let seed_map: HashMap<&str, &str> = seeds.iter().map(|(k, v, _, _)| (*k, *v)).collect();

        let mut union_keys = std::collections::HashSet::new();
        for profile in profiles {
            let json = serde_json::to_string(&profile).unwrap();
            assert_eq!(json, format!("\"{}\"", profile.as_str()));
            let roundtrip: StrategyProfile = serde_json::from_str(&json).unwrap();
            assert_eq!(roundtrip, profile);

            let overrides = profile.config_overrides();
            assert!(!overrides.is_empty());
            let mut seen = std::collections::HashSet::new();
            for (k, v) in &overrides {
                assert!(
                    seen.insert(*k),
                    "duplicate override key '{k}' in profile {}",
                    profile.as_str()
                );
                assert!(
                    seed_map.contains_key(k),
                    "override key '{k}' in profile {} is not seeded in default_v2_system_config_seeds()",
                    profile.as_str()
                );
                assert!(
                    validate_core_config_key_value(k, v).is_ok(),
                    "override {k}={v} in profile {} failed validate_core_config_key_value",
                    profile.as_str()
                );
                union_keys.insert(*k);
            }
        }

        // V2Legacy must cover the union of all profile keys and match default_v2_system_config_seeds()
        let legacy_map: HashMap<&str, &str> = StrategyProfile::V2Legacy
            .config_overrides()
            .into_iter()
            .collect();
        for key in &union_keys {
            let legacy_val = legacy_map.get(key).unwrap_or_else(|| {
                panic!("V2Legacy is missing key '{key}' modified by another profile")
            });
            assert_eq!(
                Some(*legacy_val),
                seed_map.get(key).copied(),
                "V2Legacy override for '{key}' drifted from default_v2_system_config_seeds()"
            );
        }

        // Spot-check key overrides on V3MedS1Diversified (MedS1_pos6_cap75_k2)
        assert_eq!(
            StrategyProfile::V3MedS1Diversified.config_overrides().len(),
            45
        );
        assert_eq!(StrategyProfile::V2Legacy.config_overrides().len(), 45);
        let mut div_cfg = ConfigMap::from_defaults();
        StrategyProfile::V3MedS1Diversified.apply_to(&mut div_cfg);
        assert_eq!(div_cfg.get_str("s1_momentum_horizon_mode", ""), "medium");
        assert!(!div_cfg.get_bool("s1_residual_momentum_enabled", true));
        assert!((div_cfg.get_f64("s1_momentum_weight", 0.0) - 0.70).abs() < 1e-9);
        assert!((div_cfg.get_f64("s1_carry_weight", 0.0) - 0.30).abs() < 1e-9);
        assert!((div_cfg.get_f64("corr_cluster_max_corr_threshold", 0.0) - 0.75).abs() < 1e-9);
        assert_eq!(div_cfg.get_usize("corr_cluster_max_same_side", 0), 2);
        assert_eq!(div_cfg.get_i64("corr_cluster_lookback_days", 0), 30);
        assert!((div_cfg.get_f64("s1_carry_mom_budget", 0.0) - 1.00).abs() < 1e-9);
        assert!((div_cfg.get_f64("s2_trend_breakout_budget", 1.0) - 0.00).abs() < 1e-9);
        assert!((div_cfg.get_f64("s3_event_reversion_budget", 1.0) - 0.00).abs() < 1e-9);
        assert!(!div_cfg.get_bool("enable_chop_carry_rv", true));
        assert!(!div_cfg.get_bool("enable_carry_sleeve", true));
        assert!(!div_cfg.get_bool("enable_hip3_xyz_tradfi", true));
        assert!(!div_cfg.get_bool("enable_dynamic_sleeve_allocation", true));
        assert!((div_cfg.get_f64("risk_per_trade_equity_pct", 1.0) - 0.0).abs() < 1e-9);
        assert!((div_cfg.get_f64("max_entry_24h_extension_pct", 1.0) - 0.0).abs() < 1e-9);
        assert!((div_cfg.get_f64("max_entry_ema24_atr_dev", 1.0) - 0.0).abs() < 1e-9);
        assert!(!div_cfg.get_bool("enable_funding_hold_cost_gate", true));
        assert!((div_cfg.get_f64("max_adverse_entry_funding_rate_hourly", 1.0) - 0.0).abs() < 1e-9);
        assert_eq!(div_cfg.get_usize("max_open_positions", 0), 6);
        assert!((div_cfg.get_f64("max_single_asset_weight", 0.0) - 0.18).abs() < 1e-9);
        assert_eq!(
            div_cfg.get_str("short_bottom_guard_mode", ""),
            "conjunctive"
        );

        // Spot-check V3MedS1MultiSleeve
        assert_eq!(
            StrategyProfile::V3MedS1MultiSleeve.config_overrides().len(),
            45
        );
        let mut multi_cfg = ConfigMap::from_defaults();
        StrategyProfile::V3MedS1MultiSleeve.apply_to(&mut multi_cfg);
        assert!((multi_cfg.get_f64("s1_carry_mom_budget", 0.0) - 0.80).abs() < 1e-9);
        assert!((multi_cfg.get_f64("s2_trend_breakout_budget", 0.0) - 0.20).abs() < 1e-9);
        assert!(multi_cfg.get_bool("enable_carry_sleeve", false));
        assert!((multi_cfg.get_f64("s4_carry_budget", 0.0) - 0.15).abs() < 1e-9);
        assert!((multi_cfg.get_f64("carry_min_pair_correlation", 0.0) - 0.65).abs() < 1e-9);
        assert!(!multi_cfg.get_bool("enable_dynamic_sleeve_allocation", true));
        assert!((multi_cfg.get_f64("risk_per_trade_equity_pct", 1.0) - 0.0).abs() < 1e-9);
        assert_eq!(multi_cfg.get_usize("max_open_positions", 0), 8);
        assert!((multi_cfg.get_f64("max_single_asset_weight", 0.0) - 0.15).abs() < 1e-9);

        // Spot-check V3MedS1WithXyz
        assert_eq!(StrategyProfile::V3MedS1WithXyz.config_overrides().len(), 45);
        let mut xyz_cfg = ConfigMap::from_defaults();
        StrategyProfile::V3MedS1WithXyz.apply_to(&mut xyz_cfg);
        assert!(xyz_cfg.get_bool("enable_hip3_xyz_tradfi", false));
        assert!((xyz_cfg.get_f64("s1_carry_mom_budget", 0.0) - 0.88).abs() < 1e-9);
        assert!((xyz_cfg.get_f64("s5_tradfi_budget", 0.0) - 0.12).abs() < 1e-9);
        assert_eq!(xyz_cfg.get_usize("tradfi_max_positions", 0), 3);
        assert_eq!(xyz_cfg.get_usize("max_open_positions", 0), 6);
        assert!((xyz_cfg.get_f64("max_single_asset_weight", 0.0) - 0.18).abs() < 1e-9);
        assert_eq!(xyz_cfg.get_str("s1_momentum_horizon_mode", ""), "medium");
        assert!((xyz_cfg.get_f64("corr_cluster_max_corr_threshold", 0.0) - 0.75).abs() < 1e-9);
        assert!(!xyz_cfg.get_bool("enable_dynamic_sleeve_allocation", true));
        assert!((xyz_cfg.get_f64("risk_per_trade_equity_pct", 1.0) - 0.0).abs() < 1e-9);
    }

    #[test]
    fn test_v3_paper_and_hip3_tradfi_seeds_and_validation() {
        let cfg = ConfigMap::from_defaults();
        assert_eq!(cfg.get_str("paper_market_data_source", ""), "offline");
        assert!(!cfg.get_bool("enable_hip3_xyz_tradfi", true));
        assert_eq!(cfg.get_str("hip3_tradfi_dex_name", ""), "xyz");
        assert!((cfg.get_f64("s5_tradfi_budget", -1.0) - 0.20).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_reversion_weight", -1.0) - 0.45).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_carry_weight", -1.0) - 0.30).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_trend_7d_weight", -1.0) - 0.25).abs() < 1e-9);
        assert_eq!(cfg.get_usize("tradfi_max_positions", 0), 4);
        assert!((cfg.get_f64("tradfi_min_raw_atr_bps", -1.0) - 12.0).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_min_day_volume_usdc", -1.0) - 500_000.0).abs() < 1e-6);
        assert!((cfg.get_f64("tradfi_min_open_interest_usdc", -1.0) - 15_000_000.0).abs() < 1e-6);
        assert_eq!(cfg.get_str("tradfi_signal_mode", ""), "trend_carry");
        assert!((cfg.get_f64("tradfi_stop_atr_mult", -1.0) - 5.0).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_stop_default_pct", -1.0) - 0.080).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_max_stop_pct", -1.0) - 0.0).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_min_stop_pct", -1.0) - 0.0025).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_tp_atr_mult", -1.0) - 12.0).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_tp_default_pct", -1.0) - 0.250).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_max_tp_pct", -1.0) - 0.0).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_breakeven_trigger_r", -1.0) - 1.50).abs() < 1e-9);
        assert!((cfg.get_f64("tradfi_stagnation_time_stop_hours", -1.0) - 0.0).abs() < 1e-9);
        assert_eq!(cfg.get_i64("tradfi_stop_out_cooldown_sec", -1), 14_400);
        assert!(!cfg.get_bool("tradfi_early_loser_invalidation_enabled", true));
        assert_eq!(cfg.get_i64("tradfi_signal_exit_confirm_bars", 0), 2);
        assert!((cfg.get_f64("tradfi_sleeve_max_drawdown_pct", -1.0) - 0.05).abs() < 1e-9);

        // paper_market_data_source
        for valid in ["offline", "testnet", "mainnet", "MAINNET", " Testnet "] {
            assert!(validate_core_config_key_value("paper_market_data_source", valid).is_ok());
        }
        for invalid in ["", "live", "local", "paper"] {
            assert!(validate_core_config_key_value("paper_market_data_source", invalid).is_err());
        }

        // enable_hip3_xyz_tradfi
        assert!(validate_core_config_key_value("enable_hip3_xyz_tradfi", "true").is_ok());
        assert!(validate_core_config_key_value("enable_hip3_xyz_tradfi", "false").is_ok());
        assert!(validate_core_config_key_value("enable_hip3_xyz_tradfi", "1").is_err());

        // hip3_tradfi_dex_name ([a-z0-9_]{1,16})
        for valid in ["xyz", "a", "dex_123", "abcdefghijklmnop"] {
            assert!(validate_core_config_key_value("hip3_tradfi_dex_name", valid).is_ok());
        }
        for invalid in ["", "XYZ", "xyz-1", "xyz:nvda", "abcdefghijklmnopq", "xy z"] {
            assert!(
                validate_core_config_key_value("hip3_tradfi_dex_name", invalid).is_err(),
                "expected hip3_tradfi_dex_name='{invalid}' to fail"
            );
        }

        // Numeric bounds for all Sleeve 5 TradFi keys
        for (k, ok_lo, ok_hi, err_lo, err_hi) in [
            ("s5_tradfi_budget", "0.0", "1.50", "-0.01", "1.51"),
            ("tradfi_reversion_weight", "0.0", "1.0", "-0.01", "1.01"),
            ("tradfi_carry_weight", "0.0", "1.0", "-0.01", "1.01"),
            ("tradfi_trend_7d_weight", "0.0", "1.0", "-0.01", "1.01"),
            ("tradfi_max_positions", "1", "20", "0", "21"),
            ("tradfi_min_raw_atr_bps", "2.0", "100.0", "1.99", "100.01"),
            (
                "tradfi_min_day_volume_usdc",
                "0.0",
                "10000000000.0",
                "-1.0",
                "10000000001.0",
            ),
            (
                "tradfi_min_open_interest_usdc",
                "0.0",
                "1000000000.0",
                "-0.1",
                "1000000000.1",
            ),
            ("tradfi_stop_atr_mult", "0.5", "6.0", "0.49", "6.01"),
            (
                "tradfi_stop_default_pct",
                "0.003",
                "0.15",
                "0.0029",
                "0.151",
            ),
            ("tradfi_max_stop_pct", "0.0", "0.25", "-0.01", "0.251"),
            ("tradfi_min_stop_pct", "0.0005", "0.05", "0.0004", "0.051"),
            ("tradfi_tp_atr_mult", "1.0", "15.0", "0.99", "15.01"),
            ("tradfi_tp_default_pct", "0.005", "0.30", "0.0049", "0.301"),
            ("tradfi_max_tp_pct", "0.0", "0.40", "-0.01", "0.401"),
            ("tradfi_breakeven_trigger_r", "0.25", "1.50", "0.24", "1.51"),
            (
                "tradfi_stagnation_time_stop_hours",
                "0.0",
                "168.0",
                "-0.1",
                "168.1",
            ),
            ("tradfi_stop_out_cooldown_sec", "0", "86400", "-1", "86401"),
            ("tradfi_signal_exit_confirm_bars", "1", "5", "0", "6"),
            ("tradfi_entry_min_composite", "0.0", "0.95", "-0.01", "0.96"),
            ("tradfi_hold_min_composite", "0.0", "0.95", "-0.01", "0.96"),
            ("tradfi_shock_veto_atr", "0.5", "10.0", "0.49", "10.01"),
            ("tradfi_sizing_vol_floor", "0.02", "1.00", "0.019", "1.01"),
            ("tradfi_max_single_weight", "0.01", "0.50", "0.009", "0.51"),
            (
                "tradfi_min_edge_to_cost_mult",
                "0.0",
                "20.0",
                "-0.1",
                "20.1",
            ),
            (
                "tradfi_sleeve_max_drawdown_pct",
                "0.0",
                "0.50",
                "-0.01",
                "0.51",
            ),
        ] {
            assert!(
                validate_core_config_key_value(k, ok_lo).is_ok(),
                "{k}={ok_lo} should be ok"
            );
            assert!(
                validate_core_config_key_value(k, ok_hi).is_ok(),
                "{k}={ok_hi} should be ok"
            );
            assert!(
                validate_core_config_key_value(k, err_lo).is_err(),
                "{k}={err_lo} should fail"
            );
            assert!(
                validate_core_config_key_value(k, err_hi).is_err(),
                "{k}={err_hi} should fail"
            );
        }

        // tradfi_early_loser_invalidation_enabled, tradfi_block_weekend_entries, tradfi_signal_mode
        for k in [
            "tradfi_early_loser_invalidation_enabled",
            "tradfi_block_weekend_entries",
        ] {
            assert!(validate_core_config_key_value(k, "true").is_ok());
            assert!(validate_core_config_key_value(k, "false").is_ok());
            assert!(validate_core_config_key_value(k, "1").is_err());
        }
        for valid in [
            "pullback_carry",
            "trend_carry",
            "reversion_carry",
            "TREND_CARRY",
        ] {
            assert!(validate_core_config_key_value("tradfi_signal_mode", valid).is_ok());
        }
        for invalid in ["", "momentum", "mean_reversion"] {
            assert!(validate_core_config_key_value("tradfi_signal_mode", invalid).is_err());
        }
    }

    #[test]
    fn test_v312_alert_config_seeds_parsers_and_validation() {
        let seeds = default_v2_system_config_seeds();
        let find = |k: &str| seeds.iter().find(|(key, ..)| *key == k).map(|s| s.1);

        assert_eq!(find("platform_version"), Some("3.2.0"));
        assert_eq!(find("alert_instance_label"), Some(""));
        assert_eq!(find("alert_timezone_offset"), Some("+10:00"));
        assert_eq!(find("alert_silent_info"), Some("true"));
        assert_eq!(find("alert_on_working_order"), Some("false"));
        assert_eq!(find("alert_on_open_fill"), Some("true"));
        assert_eq!(find("alert_on_partial_tp"), Some("true"));
        assert_eq!(find("alert_on_position_close"), Some("true"));
        assert_eq!(find("alert_on_risk_events"), Some("true"));
        assert_eq!(find("alert_digest_enabled"), Some("true"));
        assert_eq!(find("alert_digest_hours_local"), Some("08,20"));
        assert_eq!(find("telegram_thread_id"), Some(""));
        assert_eq!(find("telegram_thread_trades"), Some(""));
        assert_eq!(find("telegram_thread_risk"), Some(""));
        assert_eq!(find("telegram_thread_digest"), Some(""));
        assert_eq!(find("discord_avatar_url"), Some(""));

        // parse_alert_timezone_offset
        assert_eq!(parse_alert_timezone_offset("UTC").unwrap(), 0);
        assert_eq!(parse_alert_timezone_offset(" z ").unwrap(), 0);
        assert_eq!(parse_alert_timezone_offset("AEST").unwrap(), 36_000);
        assert_eq!(parse_alert_timezone_offset("UTC+10").unwrap(), 36_000);
        assert_eq!(parse_alert_timezone_offset("UTC-5").unwrap(), -18_000);
        assert_eq!(parse_alert_timezone_offset("+10:00").unwrap(), 36_000);
        assert_eq!(parse_alert_timezone_offset("-05:00").unwrap(), -18_000);
        assert_eq!(parse_alert_timezone_offset("+05:30").unwrap(), 19_800);
        assert_eq!(parse_alert_timezone_offset("+14:00").unwrap(), 50_400);
        assert_eq!(parse_alert_timezone_offset("-12:00").unwrap(), -43_200);
        for bad_tz in [
            "",
            "UTC+15",
            "+14:01",
            "-12:01",
            "+10:60",
            "UTC10",
            "America/New_York",
            "10:00",
        ] {
            assert!(
                parse_alert_timezone_offset(bad_tz).is_err(),
                "expected invalid tz '{bad_tz}' to fail"
            );
        }

        // parse_alert_digest_hours
        assert_eq!(parse_alert_digest_hours("08,20").unwrap(), vec![8, 20]);
        assert_eq!(
            parse_alert_digest_hours(" 20, 08 , 8, 0 ").unwrap(),
            vec![0, 8, 20]
        );
        assert_eq!(
            parse_alert_digest_hours("0,2,4,6,8,10,12,14,16,18,20,22").unwrap(),
            vec![0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22]
        );
        for bad_hours in [
            "",
            "   ",
            "24",
            "-1",
            "+8",
            "08,,20",
            "08,20,",
            "0,1,2,3,4,5,6,7,8,9,10,11,12",
        ] {
            assert!(
                parse_alert_digest_hours(bad_hours).is_err(),
                "expected invalid digest hours '{bad_hours}' to fail"
            );
        }

        // Validators
        assert!(validate_core_config_key_value("alert_instance_label", "").is_ok());
        assert!(validate_core_config_key_value("alert_instance_label", "PROD-A1").is_ok());
        assert!(validate_core_config_key_value("alert_instance_label", &"A".repeat(32)).is_ok());
        assert!(validate_core_config_key_value("alert_instance_label", &"A".repeat(33)).is_err());
        assert!(validate_core_config_key_value("alert_instance_label", "BAD\nLINE").is_err());
        assert!(validate_core_config_key_value("alert_instance_label", "NONASCII-🛡️").is_err());

        for bool_key in [
            "alert_silent_info",
            "alert_on_working_order",
            "alert_on_open_fill",
            "alert_on_partial_tp",
            "alert_on_position_close",
            "alert_on_risk_events",
            "alert_digest_enabled",
        ] {
            assert!(validate_core_config_key_value(bool_key, "true").is_ok());
            assert!(validate_core_config_key_value(bool_key, "false").is_ok());
            assert!(validate_core_config_key_value(bool_key, "1").is_err());
            assert!(validate_core_config_key_value(bool_key, "yes").is_err());
        }

        assert!(validate_core_config_key_value("alert_timezone_offset", "AEST").is_ok());
        assert!(validate_core_config_key_value("alert_timezone_offset", "+10:00").is_ok());
        assert!(validate_core_config_key_value("alert_timezone_offset", "+15:00").is_err());
        assert!(validate_core_config_key_value("alert_digest_hours_local", "08,20").is_ok());
        assert!(validate_core_config_key_value("alert_digest_hours_local", "25").is_err());

        for thread_key in [
            "telegram_thread_id",
            "telegram_thread_trades",
            "telegram_thread_risk",
            "telegram_thread_digest",
        ] {
            assert!(validate_core_config_key_value(thread_key, "").is_ok());
            assert!(validate_core_config_key_value(thread_key, "12345").is_ok());
            assert!(validate_core_config_key_value(thread_key, "0").is_err());
            assert!(validate_core_config_key_value(thread_key, "-10").is_err());
            assert!(validate_core_config_key_value(thread_key, "+10").is_err());
            assert!(validate_core_config_key_value(thread_key, "abc").is_err());
        }

        assert!(validate_core_config_key_value("discord_avatar_url", "").is_ok());
        assert!(validate_core_config_key_value(
            "discord_avatar_url",
            "https://cdn.example.com/aegis-icon-192.png"
        )
        .is_ok());
        assert!(validate_core_config_key_value(
            "discord_avatar_url",
            "http://cdn.example.com/aegis.png"
        )
        .is_err());
        assert!(validate_core_config_key_value("discord_avatar_url", "https://").is_err());
        assert!(validate_core_config_key_value(
            "discord_avatar_url",
            "https://cdn.example.com/bad url.png"
        )
        .is_err());
        assert!(validate_core_config_key_value(
            "discord_avatar_url",
            &format!("https://cdn.example.com/{}", "a".repeat(500))
        )
        .is_err());
    }

    #[test]
    fn test_v320_chop_profit_lock_and_catastrophe_stop_seeds_and_validation() {
        assert_eq!(PLATFORM_VERSION, "3.2.0");
        let seeds = default_v2_system_config_seeds();
        let find = |k: &str| seeds.iter().find(|(key, ..)| *key == k).map(|s| s.1);

        assert_eq!(find("platform_version"), Some("3.2.0"));
        assert_eq!(find("core_min_open_interest_usdc"), Some("5000000.0"));
        assert_eq!(find("breakeven_trigger_max_pct"), Some("0.15"));
        assert_eq!(find("chop_profit_lock_enabled"), Some("false"));
        assert_eq!(find("chop_profit_lock_mfe_pct"), Some("0.10"));
        assert_eq!(find("chop_profit_lock_pullback_ratio"), Some("0.40"));
        assert_eq!(find("chop_profit_lock_min_floor_pct"), Some("0.02"));
        assert_eq!(find("signal_first_catastrophe_stop_enabled"), Some("false"));
        assert_eq!(find("catastrophe_stop_pct"), Some("0.30"));

        let cfg = ConfigMap::from_defaults();
        assert!((cfg.get_f64("core_min_open_interest_usdc", 0.0) - 5_000_000.0).abs() < 1e-6);
        assert!((cfg.get_f64("breakeven_trigger_max_pct", 0.0) - 0.15).abs() < 1e-12);
        assert!(!cfg.get_bool("chop_profit_lock_enabled", true));
        assert!((cfg.get_f64("chop_profit_lock_mfe_pct", 0.0) - 0.10).abs() < 1e-12);
        assert!((cfg.get_f64("chop_profit_lock_pullback_ratio", 0.0) - 0.40).abs() < 1e-12);
        assert!((cfg.get_f64("chop_profit_lock_min_floor_pct", 0.0) - 0.02).abs() < 1e-12);
        assert!(!cfg.get_bool("signal_first_catastrophe_stop_enabled", true));
        assert!((cfg.get_f64("catastrophe_stop_pct", 0.0) - 0.30).abs() < 1e-12);

        for bool_key in [
            "chop_profit_lock_enabled",
            "signal_first_catastrophe_stop_enabled",
        ] {
            assert!(validate_core_config_key_value(bool_key, "true").is_ok());
            assert!(validate_core_config_key_value(bool_key, "false").is_ok());
            assert!(validate_core_config_key_value(bool_key, "1").is_err());
            assert!(validate_core_config_key_value(bool_key, "yes").is_err());
        }

        for (k, ok_lo, ok_mid, ok_hi, err_lo, err_hi) in [
            (
                "breakeven_trigger_max_pct",
                "0.0",
                "0.15",
                "0.25",
                "-0.001",
                "0.251",
            ),
            (
                "chop_profit_lock_mfe_pct",
                "0.03",
                "0.10",
                "0.50",
                "0.029",
                "0.501",
            ),
            (
                "chop_profit_lock_pullback_ratio",
                "0.15",
                "0.40",
                "0.80",
                "0.149",
                "0.801",
            ),
            (
                "chop_profit_lock_min_floor_pct",
                "0.005",
                "0.02",
                "0.20",
                "0.0049",
                "0.201",
            ),
            (
                "catastrophe_stop_pct",
                "0.15",
                "0.30",
                "0.50",
                "0.149",
                "0.501",
            ),
        ] {
            assert!(
                validate_core_config_key_value(k, ok_lo).is_ok(),
                "{k}={ok_lo} should be ok"
            );
            assert!(
                validate_core_config_key_value(k, ok_mid).is_ok(),
                "{k}={ok_mid} should be ok"
            );
            assert!(
                validate_core_config_key_value(k, ok_hi).is_ok(),
                "{k}={ok_hi} should be ok"
            );
            assert!(
                validate_core_config_key_value(k, err_lo).is_err(),
                "{k}={err_lo} should fail"
            );
            assert!(
                validate_core_config_key_value(k, err_hi).is_err(),
                "{k}={err_hi} should fail"
            );
            assert!(
                validate_core_config_key_value(k, "NaN").is_err(),
                "{k}=NaN should fail"
            );
        }
    }
}
