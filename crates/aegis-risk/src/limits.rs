//! Risk limits, tick/lot precision rounding, and Order-to-Open capital ledger accounting (`aegis-risk::limits`).
//!
//! Enforces the strict Order-to-Open Capital Lifecycle:
//! - `WORKING` orders reserve margin (`reserved_margin_usdc`), keeping `committed_notional_usdc = 0.0`.
//! - `OPEN` holdings commit capital (`committed_notional_usdc`) deducted from `available_cash_usdc`, releasing `reserved_margin_usdc = 0.0`.

use aegis_core::{
    round_dp, ConfigMap, HeldAssetView, OrderSide, OrderedAssetView, PositionRecord,
    PositionStatus, RiskTier,
};
use serde::{Deserialize, Serialize};

/// Risk limits and sizing configuration loaded from `system_config` or defaults.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskLimitsConfig {
    pub risk_tier: RiskTier,
    pub target_leverage_multiplier: f64,
    pub max_gross_leverage_x: f64,
    pub max_single_asset_weight: f64,
    pub min_rebalance_delta_weight: f64,
    pub min_order_notional_usdc: f64,
    pub protective_stop_atr_mult: f64,
    pub protective_stop_default_pct: f64,
    pub take_profit_atr_mult: f64,
    pub take_profit_default_pct: f64,
    pub stop_out_cooldown_sec: i64,
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
    #[serde(default)]
    pub maker_rebate_bps: f64,
    #[serde(default = "default_breakeven_trigger_r")]
    pub breakeven_trigger_r: f64,
    #[serde(default = "default_breakeven_lock_r")]
    pub breakeven_lock_r: f64,
    #[serde(default = "default_stagnation_time_stop_hours")]
    pub stagnation_time_stop_hours: f64,
    #[serde(default = "default_stagnation_min_mfe_r")]
    pub stagnation_min_mfe_r: f64,
    #[serde(default = "default_risk_per_trade_equity_pct")]
    pub risk_per_trade_equity_pct: f64,
    #[serde(default = "default_max_portfolio_heat_pct")]
    pub max_portfolio_heat_pct: f64,
    #[serde(default = "default_portfolio_risk_correlation")]
    pub portfolio_risk_correlation: f64,
    #[serde(default = "default_min_equity_halt_usdc")]
    pub min_equity_halt_usdc: f64,
    #[serde(default)]
    pub max_protective_stop_pct: f64,
    #[serde(default)]
    pub max_take_profit_pct: f64,
    #[serde(default)]
    pub breakeven_trigger_max_pct: f64,
    #[serde(default)]
    pub breakeven_min_lock_pct: f64,
    #[serde(default)]
    pub profit_lock_tier2_trigger_pct: f64,
    #[serde(default)]
    pub profit_lock_tier2_floor_pct: f64,
    #[serde(default)]
    pub profit_lock_tier3_trigger_pct: f64,
    #[serde(default)]
    pub profit_lock_tier3_floor_pct: f64,
    #[serde(default = "default_chop_tp_pct")]
    pub chop_tp_pct: f64,
    #[serde(default = "default_chop_sl_pct")]
    pub chop_sl_pct: f64,
    #[serde(default = "default_chop_max_hold_hours")]
    pub chop_max_hold_hours: f64,
    #[serde(default = "default_chop_carry_hold_min_rate_hourly")]
    pub chop_carry_hold_min_rate_hourly: f64,
    #[serde(default = "default_chop_exit_cooldown_sec")]
    pub chop_exit_cooldown_sec: i64,
    #[serde(default)]
    pub allow_sub_1r_tp: bool,
    #[serde(default = "default_carry_sl_pct")]
    pub carry_sl_pct: f64,
    #[serde(default = "default_carry_pair_sl_pct")]
    pub carry_pair_sl_pct: f64,
    #[serde(default = "default_carry_leg_emergency_sl_pct")]
    pub carry_leg_emergency_sl_pct: f64,
    #[serde(default)]
    pub is_carry_pair_mode: bool,
    #[serde(default = "default_carry_max_hold_hours")]
    pub carry_max_hold_hours: f64,
    #[serde(default = "default_max_portfolio_sigma_pct")]
    pub max_portfolio_sigma_pct: f64,
    #[serde(default = "default_partial_tp_1r_enabled")]
    pub partial_tp_1r_enabled: bool,
    #[serde(default = "default_partial_tp_1r_trigger_r")]
    pub partial_tp_1r_trigger_r: f64,
    #[serde(default = "default_partial_tp_1r_fraction")]
    pub partial_tp_1r_fraction: f64,
    #[serde(default = "default_drawdown_tier1_pct")]
    pub drawdown_tier1_pct: f64,
    #[serde(default = "default_drawdown_tier2_pct")]
    pub drawdown_tier2_pct: f64,
    #[serde(default = "default_min_maintenance_margin_buffer_mult")]
    pub min_maintenance_margin_buffer_mult: f64,
    #[serde(default = "default_tradfi_stop_atr_mult")]
    pub tradfi_stop_atr_mult: f64,
    #[serde(default = "default_tradfi_stop_default_pct")]
    pub tradfi_stop_default_pct: f64,
    #[serde(default = "default_tradfi_max_stop_pct")]
    pub tradfi_max_stop_pct: f64,
    #[serde(default = "default_tradfi_min_stop_pct")]
    pub tradfi_min_stop_pct: f64,
    #[serde(default = "default_tradfi_tp_atr_mult")]
    pub tradfi_tp_atr_mult: f64,
    #[serde(default = "default_tradfi_tp_default_pct")]
    pub tradfi_tp_default_pct: f64,
    #[serde(default = "default_tradfi_max_tp_pct")]
    pub tradfi_max_tp_pct: f64,
    #[serde(default = "default_tradfi_breakeven_trigger_r")]
    pub tradfi_breakeven_trigger_r: f64,
    #[serde(default = "default_tradfi_stagnation_time_stop_hours")]
    pub tradfi_stagnation_time_stop_hours: f64,
    #[serde(default = "default_tradfi_stop_out_cooldown_sec")]
    pub tradfi_stop_out_cooldown_sec: i64,
    #[serde(default)]
    pub is_tradfi_sleeve_mode: bool,
    #[serde(default)]
    pub chop_profit_lock_enabled: bool,
    #[serde(default = "default_chop_profit_lock_mfe_pct")]
    pub chop_profit_lock_mfe_pct: f64,
    #[serde(default = "default_chop_profit_lock_pullback_ratio")]
    pub chop_profit_lock_pullback_ratio: f64,
    #[serde(default = "default_chop_profit_lock_min_floor_pct")]
    pub chop_profit_lock_min_floor_pct: f64,
    #[serde(default)]
    pub signal_first_catastrophe_stop_enabled: bool,
    #[serde(default = "default_catastrophe_stop_pct")]
    pub catastrophe_stop_pct: f64,
}

fn default_breakeven_trigger_r() -> f64 {
    0.80
}

fn default_breakeven_lock_r() -> f64 {
    0.05
}

fn default_stagnation_time_stop_hours() -> f64 {
    12.0
}

fn default_stagnation_min_mfe_r() -> f64 {
    0.35
}

fn default_risk_per_trade_equity_pct() -> f64 {
    0.006
}

fn default_max_portfolio_heat_pct() -> f64 {
    0.08
}

fn default_portfolio_risk_correlation() -> f64 {
    0.60
}

fn default_min_equity_halt_usdc() -> f64 {
    50.0
}

fn default_chop_tp_pct() -> f64 {
    0.020
}

fn default_chop_sl_pct() -> f64 {
    0.026
}

fn default_chop_max_hold_hours() -> f64 {
    18.0
}

fn default_chop_carry_hold_min_rate_hourly() -> f64 {
    0.00025
}

fn default_chop_exit_cooldown_sec() -> i64 {
    1800
}

fn default_carry_sl_pct() -> f64 {
    0.018
}

fn default_carry_pair_sl_pct() -> f64 {
    0.030
}

fn default_carry_leg_emergency_sl_pct() -> f64 {
    0.060
}

fn default_carry_max_hold_hours() -> f64 {
    120.0
}

fn default_max_portfolio_sigma_pct() -> f64 {
    0.55
}

fn default_partial_tp_1r_enabled() -> bool {
    true
}

fn default_partial_tp_1r_trigger_r() -> f64 {
    1.0
}

fn default_partial_tp_1r_fraction() -> f64 {
    0.45
}

fn default_drawdown_tier1_pct() -> f64 {
    0.05
}

fn default_drawdown_tier2_pct() -> f64 {
    0.10
}

fn default_min_maintenance_margin_buffer_mult() -> f64 {
    3.0
}

fn default_tradfi_stop_atr_mult() -> f64 {
    5.0
}

fn default_tradfi_stop_default_pct() -> f64 {
    0.080
}

fn default_tradfi_max_stop_pct() -> f64 {
    0.0
}

fn default_tradfi_min_stop_pct() -> f64 {
    0.0025
}

fn default_tradfi_tp_atr_mult() -> f64 {
    12.0
}

fn default_tradfi_tp_default_pct() -> f64 {
    0.250
}

fn default_tradfi_max_tp_pct() -> f64 {
    0.0
}

fn default_tradfi_breakeven_trigger_r() -> f64 {
    1.50
}

fn default_tradfi_stagnation_time_stop_hours() -> f64 {
    0.0
}

fn default_tradfi_stop_out_cooldown_sec() -> i64 {
    14_400
}

fn default_chop_profit_lock_mfe_pct() -> f64 {
    0.10
}

fn default_chop_profit_lock_pullback_ratio() -> f64 {
    0.40
}

fn default_chop_profit_lock_min_floor_pct() -> f64 {
    0.02
}

fn default_catastrophe_stop_pct() -> f64 {
    0.30
}

#[inline]
fn sanitize_f64(value: f64, min: f64, max: f64, default: f64) -> f64 {
    if value.is_finite() {
        value.clamp(min, max)
    } else {
        default
    }
}

impl Default for RiskLimitsConfig {
    fn default() -> Self {
        Self {
            risk_tier: RiskTier::Standard,
            target_leverage_multiplier: 1.00,
            max_gross_leverage_x: 2.50,
            max_single_asset_weight: 0.15,
            min_rebalance_delta_weight: 0.025,
            min_order_notional_usdc: 12.0,
            protective_stop_atr_mult: 2.2,
            protective_stop_default_pct: 0.04,
            take_profit_atr_mult: 3.8,
            take_profit_default_pct: 0.070,
            stop_out_cooldown_sec: 1800,
            maker_fee_bps: 1.5,
            taker_fee_bps: 4.5,
            maker_rebate_bps: 0.0,
            breakeven_trigger_r: 0.80,
            breakeven_lock_r: 0.05,
            stagnation_time_stop_hours: 12.0,
            stagnation_min_mfe_r: 0.35,
            risk_per_trade_equity_pct: 0.006,
            max_portfolio_heat_pct: 0.08,
            portfolio_risk_correlation: 0.60,
            min_equity_halt_usdc: 50.0,
            max_protective_stop_pct: 0.0,
            max_take_profit_pct: 0.0,
            breakeven_trigger_max_pct: 0.0,
            breakeven_min_lock_pct: 0.0,
            profit_lock_tier2_trigger_pct: 0.0,
            profit_lock_tier2_floor_pct: 0.0,
            profit_lock_tier3_trigger_pct: 0.0,
            profit_lock_tier3_floor_pct: 0.0,
            chop_tp_pct: 0.020,
            chop_sl_pct: 0.026,
            chop_max_hold_hours: 18.0,
            chop_carry_hold_min_rate_hourly: 0.00025,
            chop_exit_cooldown_sec: 1800,
            allow_sub_1r_tp: false,
            carry_sl_pct: 0.018,
            carry_pair_sl_pct: 0.030,
            carry_leg_emergency_sl_pct: 0.060,
            is_carry_pair_mode: false,
            carry_max_hold_hours: 120.0,
            max_portfolio_sigma_pct: 0.55,
            partial_tp_1r_enabled: true,
            partial_tp_1r_trigger_r: 1.0,
            partial_tp_1r_fraction: 0.45,
            drawdown_tier1_pct: 0.05,
            drawdown_tier2_pct: 0.10,
            min_maintenance_margin_buffer_mult: 3.0,
            tradfi_stop_atr_mult: 5.0,
            tradfi_stop_default_pct: 0.080,
            tradfi_max_stop_pct: 0.0,
            tradfi_min_stop_pct: 0.0025,
            tradfi_tp_atr_mult: 12.0,
            tradfi_tp_default_pct: 0.250,
            tradfi_max_tp_pct: 0.0,
            tradfi_breakeven_trigger_r: 1.50,
            tradfi_stagnation_time_stop_hours: 0.0,
            tradfi_stop_out_cooldown_sec: 14_400,
            is_tradfi_sleeve_mode: false,
            chop_profit_lock_enabled: false,
            chop_profit_lock_mfe_pct: 0.10,
            chop_profit_lock_pullback_ratio: 0.40,
            chop_profit_lock_min_floor_pct: 0.02,
            signal_first_catastrophe_stop_enabled: false,
            catastrophe_stop_pct: 0.30,
        }
    }
}

impl RiskLimitsConfig {
    /// Returns the net maker fee in basis points after subtracting any credited maker rebate.
    pub fn effective_maker_fee_bps(&self) -> f64 {
        let maker = if self.maker_fee_bps.is_finite() {
            self.maker_fee_bps.max(0.0)
        } else {
            0.0
        };
        let rebate = if self.maker_rebate_bps.is_finite() {
            self.maker_rebate_bps.clamp(0.0, 5.0)
        } else {
            0.0
        };
        maker - rebate
    }

    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        let risk_tier = cfg.risk_tier();
        let target_leverage_multiplier = cfg.target_leverage_multiplier();
        let default_max_weight =
            risk_tier.default_max_single_asset_weight(Some(target_leverage_multiplier));
        let default_risk_pct =
            risk_tier.default_risk_per_trade_equity_pct(Some(target_leverage_multiplier));
        let (eff_maker_fee_bps, eff_taker_fee_bps, eff_maker_rebate_bps) =
            cfg.effective_fee_rates_bps();
        Self {
            risk_tier,
            target_leverage_multiplier,
            max_gross_leverage_x: cfg.get_f64("max_gross_leverage_x", 2.50).clamp(0.20, 5.00),
            max_single_asset_weight: cfg
                .get_f64("max_single_asset_weight", default_max_weight)
                .clamp(0.01, 1.00),
            min_rebalance_delta_weight: cfg
                .get_f64("min_rebalance_delta_weight", 0.025)
                .clamp(0.005, 0.25),
            min_order_notional_usdc: cfg.get_f64("min_order_notional_usdc", 12.0).max(10.0),
            protective_stop_atr_mult: cfg
                .get_f64("protective_stop_atr_mult", 2.2)
                .clamp(0.5, 10.0),
            protective_stop_default_pct: cfg
                .get_f64("protective_stop_default_pct", 0.04)
                .clamp(0.005, 0.35),
            take_profit_atr_mult: cfg.get_f64("take_profit_atr_mult", 3.8).clamp(1.0, 20.0),
            take_profit_default_pct: cfg
                .get_f64("take_profit_default_pct", 0.070)
                .clamp(0.01, 0.80),
            stop_out_cooldown_sec: cfg.get_i64("stop_out_cooldown_sec", 1800).max(60),
            maker_fee_bps: eff_maker_fee_bps,
            taker_fee_bps: eff_taker_fee_bps,
            maker_rebate_bps: eff_maker_rebate_bps,
            breakeven_trigger_r: cfg.get_f64("breakeven_trigger_r", 0.80).clamp(0.15, 1.50),
            breakeven_lock_r: cfg.get_f64("breakeven_lock_r", 0.05).clamp(0.0, 0.50),
            stagnation_time_stop_hours: cfg
                .get_f64("stagnation_time_stop_hours", 12.0)
                .clamp(0.0, 168.0),
            stagnation_min_mfe_r: cfg.get_f64("stagnation_min_mfe_r", 0.35).clamp(0.05, 2.0),
            risk_per_trade_equity_pct: cfg
                .get_f64("risk_per_trade_equity_pct", default_risk_pct)
                .clamp(0.0, 0.05),
            max_portfolio_heat_pct: cfg
                .get_f64("max_portfolio_heat_pct", 0.08)
                .clamp(0.01, 1.00),
            portfolio_risk_correlation: cfg
                .get_f64("portfolio_risk_correlation", 0.60)
                .clamp(0.0, 1.0),
            min_equity_halt_usdc: cfg
                .get_f64("min_equity_halt_usdc", 50.0)
                .clamp(1.0, 100_000.0),
            max_protective_stop_pct: cfg.get_f64("max_protective_stop_pct", 0.0).clamp(0.0, 0.25),
            max_take_profit_pct: cfg.get_f64("max_take_profit_pct", 0.0).clamp(0.0, 0.50),
            breakeven_trigger_max_pct: cfg
                .get_f64("breakeven_trigger_max_pct", 0.0)
                .clamp(0.0, 0.25),
            breakeven_min_lock_pct: cfg.get_f64("breakeven_min_lock_pct", 0.0).clamp(0.0, 0.05),
            profit_lock_tier2_trigger_pct: cfg
                .get_f64("profit_lock_tier2_trigger_pct", 0.0)
                .clamp(0.0, 0.25),
            profit_lock_tier2_floor_pct: cfg
                .get_f64("profit_lock_tier2_floor_pct", 0.0)
                .clamp(0.0, 0.15),
            profit_lock_tier3_trigger_pct: cfg
                .get_f64("profit_lock_tier3_trigger_pct", 0.0)
                .clamp(0.0, 0.35),
            profit_lock_tier3_floor_pct: cfg
                .get_f64("profit_lock_tier3_floor_pct", 0.0)
                .clamp(0.0, 0.25),
            chop_tp_pct: cfg.get_f64("chop_tp_pct", 0.020).clamp(0.004, 0.10),
            chop_sl_pct: cfg.get_f64("chop_sl_pct", 0.026).clamp(0.006, 0.15),
            chop_max_hold_hours: cfg.get_f64("chop_max_hold_hours", 18.0).clamp(1.0, 72.0),
            chop_carry_hold_min_rate_hourly: cfg
                .get_f64("chop_max_adverse_funding_hourly", 0.00025)
                .clamp(0.0, 0.01),
            chop_exit_cooldown_sec: cfg.get_i64("chop_exit_cooldown_sec", 1800).clamp(0, 86_400),
            allow_sub_1r_tp: false,
            carry_sl_pct: cfg.get_f64("carry_sl_pct", 0.018).clamp(0.005, 0.10),
            carry_pair_sl_pct: cfg.get_f64("carry_pair_sl_pct", 0.030).clamp(0.0, 0.15),
            carry_leg_emergency_sl_pct: cfg
                .get_f64("carry_leg_emergency_sl_pct", 0.060)
                .clamp(0.02, 0.25),
            is_carry_pair_mode: false,
            carry_max_hold_hours: cfg.get_f64("carry_max_hold_hours", 120.0).clamp(1.0, 720.0),
            max_portfolio_sigma_pct: cfg
                .get_f64("max_portfolio_sigma_pct", 0.55)
                .clamp(0.05, 2.00),
            partial_tp_1r_enabled: cfg.get_bool("partial_tp_1r_enabled", true),
            partial_tp_1r_trigger_r: cfg.get_f64("partial_tp_1r_trigger_r", 1.0).clamp(0.5, 3.0),
            partial_tp_1r_fraction: cfg
                .get_f64("partial_tp_1r_fraction", 0.45)
                .clamp(0.10, 0.75),
            drawdown_tier1_pct: cfg.get_f64("drawdown_tier1_pct", 0.05).clamp(0.01, 0.50),
            drawdown_tier2_pct: cfg.get_f64("drawdown_tier2_pct", 0.10).clamp(0.02, 0.75),
            min_maintenance_margin_buffer_mult: cfg
                .get_f64("min_maintenance_margin_buffer_mult", 3.0)
                .clamp(1.5, 10.0),
            tradfi_stop_atr_mult: cfg.get_f64("tradfi_stop_atr_mult", 5.0).clamp(0.5, 6.0),
            tradfi_stop_default_pct: cfg
                .get_f64("tradfi_stop_default_pct", 0.080)
                .clamp(0.003, 0.15),
            tradfi_max_stop_pct: cfg.get_f64("tradfi_max_stop_pct", 0.0).clamp(0.0, 0.25),
            tradfi_min_stop_pct: cfg
                .get_f64("tradfi_min_stop_pct", 0.0025)
                .clamp(0.0005, 0.05),
            tradfi_tp_atr_mult: cfg.get_f64("tradfi_tp_atr_mult", 12.0).clamp(1.0, 15.0),
            tradfi_tp_default_pct: cfg
                .get_f64("tradfi_tp_default_pct", 0.250)
                .clamp(0.005, 0.30),
            tradfi_max_tp_pct: cfg.get_f64("tradfi_max_tp_pct", 0.0).clamp(0.0, 0.40),
            tradfi_breakeven_trigger_r: cfg
                .get_f64("tradfi_breakeven_trigger_r", 1.50)
                .clamp(0.25, 1.50),
            tradfi_stagnation_time_stop_hours: cfg
                .get_f64("tradfi_stagnation_time_stop_hours", 0.0)
                .clamp(0.0, 168.0),
            tradfi_stop_out_cooldown_sec: cfg
                .get_i64("tradfi_stop_out_cooldown_sec", 14_400)
                .clamp(0, 86_400),
            is_tradfi_sleeve_mode: false,
            chop_profit_lock_enabled: cfg.get_bool("chop_profit_lock_enabled", false),
            chop_profit_lock_mfe_pct: cfg
                .get_f64("chop_profit_lock_mfe_pct", 0.10)
                .clamp(0.03, 0.50),
            chop_profit_lock_pullback_ratio: cfg
                .get_f64("chop_profit_lock_pullback_ratio", 0.40)
                .clamp(0.15, 0.80),
            chop_profit_lock_min_floor_pct: cfg
                .get_f64("chop_profit_lock_min_floor_pct", 0.02)
                .clamp(0.005, 0.20),
            signal_first_catastrophe_stop_enabled: cfg
                .get_bool("signal_first_catastrophe_stop_enabled", false),
            catastrophe_stop_pct: cfg.get_f64("catastrophe_stop_pct", 0.30).clamp(0.15, 0.50),
        }
    }

    /// Returns a cloned [`RiskLimitsConfig`] scoped to `CHOP_CARRY_RV_PAIR` legs:
    /// fixed fractional SL (`chop_sl_pct`), sub-1R TP (`chop_tp_pct`), and `chop_max_hold_hours`.
    pub fn for_chop_carry_rv(&self) -> Self {
        let sl_pct = sanitize_f64(self.chop_sl_pct, 0.006, 0.15, 0.026);
        let tp_pct = sanitize_f64(self.chop_tp_pct, 0.004, 0.10, 0.020);
        let hold_hours = sanitize_f64(self.chop_max_hold_hours, 1.0, 72.0, 18.0);
        Self {
            is_tradfi_sleeve_mode: false,
            allow_sub_1r_tp: true,
            chop_profit_lock_enabled: false,
            signal_first_catastrophe_stop_enabled: false,
            protective_stop_default_pct: sl_pct,
            max_protective_stop_pct: sl_pct,
            take_profit_default_pct: tp_pct,
            max_take_profit_pct: tp_pct,
            stagnation_time_stop_hours: hold_hours,
            profit_lock_tier2_trigger_pct: 0.0,
            profit_lock_tier2_floor_pct: 0.0,
            profit_lock_tier3_trigger_pct: 0.0,
            profit_lock_tier3_floor_pct: 0.0,
            ..self.clone()
        }
    }

    /// Returns a cloned [`RiskLimitsConfig`] scoped to Sleeve 4 delta-neutral `CARRY_PAIR` legs:
    /// fixed-fractional exchange-native emergency stop (`carry_leg_emergency_sl_pct`),
    /// single-leg TP/stagnation/1R-partial-TP/breakeven/profit-lock ratchets disabled so pair
    /// exits are governed by `carry_pair_sl_pct` and signal spread exits.
    pub fn for_carry_pair(&self) -> Self {
        let emergency_sl_pct = sanitize_f64(self.carry_leg_emergency_sl_pct, 0.02, 0.25, 0.060);
        Self {
            is_tradfi_sleeve_mode: false,
            is_carry_pair_mode: true,
            chop_profit_lock_enabled: false,
            signal_first_catastrophe_stop_enabled: false,
            protective_stop_default_pct: emergency_sl_pct,
            max_protective_stop_pct: emergency_sl_pct,
            take_profit_default_pct: 0.0,
            max_take_profit_pct: 0.0,
            stagnation_time_stop_hours: 0.0,
            partial_tp_1r_enabled: false,
            breakeven_trigger_max_pct: 0.0,
            breakeven_min_lock_pct: 0.0,
            profit_lock_tier2_trigger_pct: 0.0,
            profit_lock_tier2_floor_pct: 0.0,
            profit_lock_tier3_trigger_pct: 0.0,
            profit_lock_tier3_floor_pct: 0.0,
            ..self.clone()
        }
    }

    /// Returns a cloned [`RiskLimitsConfig`] scoped to Sleeve 5 HIP-3 TradFi positions:
    /// activates `is_tradfi_sleeve_mode`, hydrates stop/TP/breakeven/stagnation/cooldown settings
    /// from `tradfi_*` configuration fields, sets `stagnation_min_mfe_r = 0.40`, and disables 1R partial TP.
    pub fn for_tradfi_sleeve(&self) -> Self {
        Self {
            is_tradfi_sleeve_mode: true,
            allow_sub_1r_tp: false,
            is_carry_pair_mode: false,
            chop_profit_lock_enabled: false,
            signal_first_catastrophe_stop_enabled: false,
            protective_stop_atr_mult: sanitize_f64(self.tradfi_stop_atr_mult, 0.5, 6.0, 5.0),
            protective_stop_default_pct: sanitize_f64(
                self.tradfi_stop_default_pct,
                0.003,
                0.15,
                0.080,
            ),
            max_protective_stop_pct: sanitize_f64(self.tradfi_max_stop_pct, 0.0, 0.25, 0.0),
            tradfi_min_stop_pct: sanitize_f64(self.tradfi_min_stop_pct, 0.0005, 0.05, 0.0025),
            take_profit_atr_mult: sanitize_f64(self.tradfi_tp_atr_mult, 1.0, 15.0, 12.0),
            take_profit_default_pct: sanitize_f64(self.tradfi_tp_default_pct, 0.005, 0.30, 0.250),
            max_take_profit_pct: sanitize_f64(self.tradfi_max_tp_pct, 0.0, 0.40, 0.0),
            breakeven_trigger_r: sanitize_f64(self.tradfi_breakeven_trigger_r, 0.25, 1.50, 1.50),
            stagnation_time_stop_hours: sanitize_f64(
                self.tradfi_stagnation_time_stop_hours,
                0.0,
                168.0,
                0.0,
            ),
            stagnation_min_mfe_r: 0.40,
            stop_out_cooldown_sec: self.tradfi_stop_out_cooldown_sec.clamp(0, 86_400),
            partial_tp_1r_enabled: false,
            ..self.clone()
        }
    }
}

/// Returns `true` when an active `CHOP_CARRY_RV_PAIR` leg is earning at least `min_rate_hourly`
/// from hourly funding (`-side.sign() * funding_rate_hourly >= min_rate_hourly.max(0.0)`).
#[inline]
pub fn is_earning_chop_carry(
    side: OrderSide,
    funding_rate_hourly: f64,
    min_rate_hourly: f64,
) -> bool {
    min_rate_hourly.is_finite()
        && funding_rate_hourly.is_finite()
        && (-side.sign() * funding_rate_hourly) >= min_rate_hourly.max(0.0)
}

/// Real-time capital accounting snapshot enforcing the Order-to-Open Capital Lifecycle.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapitalLedgerState {
    pub total_equity_usdc: f64,
    pub available_cash_usdc: f64,
    pub reserved_order_cash_usdc: f64,
    pub committed_notional_usdc: f64,
    pub net_notional_usdc: f64,
    pub unrealized_pnl_usdc: f64,
    pub gross_leverage_x: f64,
    pub net_leverage_x: f64,
    pub working_order_count: i32,
    pub open_long_count: i32,
    pub open_short_count: i32,
    #[serde(default)]
    pub is_insolvent: bool,
}

impl CapitalLedgerState {
    /// Returns `true` when equity is non-finite, insolvent (`<= 0`), or strictly below `min_equity_halt_usdc` (`R14-M12`).
    pub fn is_ruin_halted(&self, min_equity_halt_usdc: f64) -> bool {
        let floor = if min_equity_halt_usdc.is_finite() && min_equity_halt_usdc > 0.0 {
            min_equity_halt_usdc
        } else {
            50.0
        };
        !self.total_equity_usdc.is_finite()
            || self.is_insolvent
            || self.total_equity_usdc <= 0.0
            || self.total_equity_usdc < floor
    }
}

impl Default for CapitalLedgerState {
    fn default() -> Self {
        Self {
            total_equity_usdc: 10_000.0,
            available_cash_usdc: 10_000.0,
            reserved_order_cash_usdc: 0.0,
            committed_notional_usdc: 0.0,
            net_notional_usdc: 0.0,
            unrealized_pnl_usdc: 0.0,
            gross_leverage_x: 0.0,
            net_leverage_x: 0.0,
            working_order_count: 0,
            open_long_count: 0,
            open_short_count: 0,
            is_insolvent: false,
        }
    }
}

/// Rounds a price to the exchange `tick_size` step (`round_down = true` floors to tick, `false` ceilings to tick).
#[inline]
pub fn round_to_tick(price: f64, tick_size: f64, round_down: bool) -> f64 {
    if !price.is_finite() || price <= 0.0 {
        return 0.0;
    }
    let step = if tick_size.is_finite() && tick_size > 0.0 {
        tick_size
    } else {
        0.0001
    };
    let units = price / step;
    let rounded = if round_down {
        (units + 1e-9).floor() * step
    } else {
        (units - 1e-9).ceil() * step
    };
    round_dp(rounded.max(step), 8)
}

/// Rounds an order quantity down to the exchange `lot_step_size`.
#[inline]
pub fn round_to_lot(quantity: f64, lot_step_size: f64) -> f64 {
    if !quantity.is_finite() || quantity <= 0.0 {
        return 0.0;
    }
    let step = if lot_step_size.is_finite() && lot_step_size > 0.0 {
        lot_step_size
    } else {
        0.01
    };
    let rounded = ((quantity / step) + 1e-9).floor() * step;
    round_dp(rounded.max(0.0), 8)
}

/// Computes the margin (`reserved_margin_usdc`) reserved when placing a `WORKING` order.
#[inline]
pub fn compute_reserved_margin_usdc(order_notional_usdc: f64, leverage_multiplier: f64) -> f64 {
    if !order_notional_usdc.is_finite() || order_notional_usdc <= 0.0 {
        return 0.0;
    }
    let eff_lev = if leverage_multiplier.is_finite() {
        leverage_multiplier.clamp(0.1, 20.0)
    } else {
        1.0
    };
    round_dp(order_notional_usdc / eff_lev, 4)
}

/// Computes the committed notional (`committed_notional_usdc`) spent when a `WORKING` order is confirmed `OPEN`.
#[inline]
pub fn compute_committed_notional_usdc(fill_price: f64, filled_quantity: f64) -> f64 {
    if !fill_price.is_finite()
        || !filled_quantity.is_finite()
        || fill_price <= 0.0
        || filled_quantity <= 0.0
    {
        return 0.0;
    }
    round_dp(fill_price * filled_quantity.abs(), 4)
}

#[allow(clippy::too_many_arguments)]
fn finalize_capital_ledger(
    base_cash_equity_usdc: f64,
    eff_lev: f64,
    reserved_order_cash_usdc: f64,
    committed_notional_usdc: f64,
    net_notional_usdc: f64,
    unrealized_pnl_usdc: f64,
    working_order_count: i32,
    open_long_count: i32,
    open_short_count: i32,
) -> CapitalLedgerState {
    let base_finite = base_cash_equity_usdc.is_finite();
    let base_eq = if base_finite {
        base_cash_equity_usdc
    } else {
        0.0
    };
    let safe_upnl = if unrealized_pnl_usdc.is_finite() {
        unrealized_pnl_usdc
    } else {
        0.0
    };
    let raw_total_eq = base_eq + safe_upnl;
    let is_insolvent = !base_finite || !raw_total_eq.is_finite() || raw_total_eq <= 0.0;
    let total_equity_usdc = if raw_total_eq.is_finite() {
        round_dp(raw_total_eq, 4)
    } else {
        0.0
    };
    let committed_margin_used = committed_notional_usdc / eff_lev;
    let available_cash_usdc = round_dp(
        (total_equity_usdc - committed_margin_used - reserved_order_cash_usdc).max(0.0),
        4,
    );
    let (gross_leverage_x, net_leverage_x) = if total_equity_usdc > 1e-6 {
        (
            round_dp(committed_notional_usdc / total_equity_usdc, 4),
            round_dp(net_notional_usdc / total_equity_usdc, 4),
        )
    } else if committed_notional_usdc > 0.0 {
        let net_sign = if net_notional_usdc > 0.0 {
            1.0
        } else if net_notional_usdc < 0.0 {
            -1.0
        } else {
            0.0
        };
        (999.99, net_sign * 999.99)
    } else {
        (0.0, 0.0)
    };

    CapitalLedgerState {
        total_equity_usdc,
        available_cash_usdc,
        reserved_order_cash_usdc: round_dp(reserved_order_cash_usdc, 4),
        committed_notional_usdc: round_dp(committed_notional_usdc, 4),
        net_notional_usdc: round_dp(net_notional_usdc, 4),
        unrealized_pnl_usdc: round_dp(safe_upnl, 4),
        gross_leverage_x,
        net_leverage_x,
        working_order_count,
        open_long_count,
        open_short_count,
        is_insolvent,
    }
}

/// Computes the unified `CapitalLedgerState` from a base cash/realized equity floor and active `PositionRecord` rows.
/// - `WORKING` orders add to `reserved_order_cash_usdc` without adding to `committed_notional_usdc`.
/// - `OPEN` positions add to `committed_notional_usdc` and `unrealized_pnl_usdc`.
pub fn compute_capital_ledger(
    base_cash_equity_usdc: f64,
    positions: &[PositionRecord],
    leverage_multiplier: f64,
) -> CapitalLedgerState {
    let eff_lev = if leverage_multiplier.is_finite() {
        leverage_multiplier.clamp(0.1, 20.0)
    } else {
        1.0
    };

    let mut reserved_order_cash_usdc = 0.0;
    let mut committed_notional_usdc = 0.0;
    let mut net_notional_usdc = 0.0;
    let mut unrealized_pnl_usdc = 0.0;
    let mut working_order_count = 0;
    let mut open_long_count = 0;
    let mut open_short_count = 0;

    for pos in positions {
        match PositionStatus::parse(&pos.status) {
            PositionStatus::Working => {
                working_order_count += 1;
                let res = if pos.reserved_margin_usdc > 0.0 {
                    pos.reserved_margin_usdc
                } else {
                    compute_reserved_margin_usdc(pos.entry_price * pos.requested_quantity, eff_lev)
                };
                reserved_order_cash_usdc += res;
            }
            PositionStatus::Open => {
                let Ok(side) = OrderSide::parse(&pos.side) else {
                    tracing::error!(
                        position_id = pos.id,
                        side = %pos.side,
                        "Skipping position with invalid OrderSide in compute_capital_ledger"
                    );
                    continue;
                };
                match side {
                    OrderSide::Long => open_long_count += 1,
                    OrderSide::Short => open_short_count += 1,
                }
                let comm = if pos.committed_notional_usdc > 0.0 {
                    pos.committed_notional_usdc
                } else {
                    compute_committed_notional_usdc(pos.entry_price, pos.filled_quantity)
                };
                committed_notional_usdc += comm;
                net_notional_usdc += comm * side.sign();
                unrealized_pnl_usdc += pos.unrealized_pnl_usdc;
            }
            PositionStatus::Closed | PositionStatus::Cancelled => {}
        }
    }

    finalize_capital_ledger(
        base_cash_equity_usdc,
        eff_lev,
        reserved_order_cash_usdc,
        committed_notional_usdc,
        net_notional_usdc,
        unrealized_pnl_usdc,
        working_order_count,
        open_long_count,
        open_short_count,
    )
}

/// Computes `CapitalLedgerState` directly from the MariaDB `v_assets_held` and `v_assets_ordered` view structs.
pub fn compute_capital_ledger_from_views(
    base_cash_equity_usdc: f64,
    held_assets: &[HeldAssetView],
    ordered_assets: &[OrderedAssetView],
    leverage_multiplier: f64,
) -> CapitalLedgerState {
    let eff_lev = if leverage_multiplier.is_finite() {
        leverage_multiplier.clamp(0.1, 20.0)
    } else {
        1.0
    };

    let reserved_order_cash_usdc: f64 = ordered_assets
        .iter()
        .map(|o| {
            if o.reserved_margin_usdc > 0.0 {
                o.reserved_margin_usdc
            } else {
                compute_reserved_margin_usdc(o.limit_price * o.requested_quantity, eff_lev)
            }
        })
        .sum();

    let mut committed_notional_usdc = 0.0;
    let mut net_notional_usdc = 0.0;
    let mut unrealized_pnl_usdc = 0.0;
    let mut open_long_count = 0;
    let mut open_short_count = 0;

    for h in held_assets {
        let Ok(side) = OrderSide::parse(&h.side) else {
            tracing::error!(
                position_id = h.position_id,
                side = %h.side,
                "Skipping held asset with invalid OrderSide in compute_capital_ledger_from_views"
            );
            continue;
        };
        match side {
            OrderSide::Long => open_long_count += 1,
            OrderSide::Short => open_short_count += 1,
        }
        let comm = if h.committed_notional_usdc > 0.0 {
            h.committed_notional_usdc
        } else {
            compute_committed_notional_usdc(h.entry_price, h.quantity)
        };
        committed_notional_usdc += comm;
        net_notional_usdc += comm * side.sign();
        unrealized_pnl_usdc += h.unrealized_pnl_usdc;
    }

    finalize_capital_ledger(
        base_cash_equity_usdc,
        eff_lev,
        reserved_order_cash_usdc,
        committed_notional_usdc,
        net_notional_usdc,
        unrealized_pnl_usdc,
        ordered_assets.len() as i32,
        open_long_count,
        open_short_count,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_risk_limits_defaults_and_config_map_clamping() {
        let defaults = RiskLimitsConfig::default();
        assert_eq!(defaults.risk_tier, RiskTier::Standard);
        assert!((defaults.target_leverage_multiplier - 1.00).abs() < 1e-9);
        assert!((defaults.max_single_asset_weight - 0.15).abs() < 1e-9);
        assert!((defaults.protective_stop_atr_mult - 2.2).abs() < 1e-9);
        assert!((defaults.protective_stop_default_pct - 0.04).abs() < 1e-9);
        assert!((defaults.take_profit_atr_mult - 3.8).abs() < 1e-9);
        assert!((defaults.take_profit_default_pct - 0.070).abs() < 1e-9);
        assert!((defaults.breakeven_trigger_r - 0.80).abs() < 1e-9);
        assert!((defaults.breakeven_lock_r - 0.05).abs() < 1e-9);
        assert!((defaults.stagnation_time_stop_hours - 12.0).abs() < 1e-9);
        assert!((defaults.stagnation_min_mfe_r - 0.35).abs() < 1e-9);
        assert!((defaults.risk_per_trade_equity_pct - 0.006).abs() < 1e-9);
        assert!((defaults.max_portfolio_heat_pct - 0.08).abs() < 1e-9);
        assert!((defaults.min_equity_halt_usdc - 50.0).abs() < 1e-9);
        assert_eq!(defaults.maker_rebate_bps, 0.0);
        assert_eq!(defaults.max_protective_stop_pct, 0.0);
        assert_eq!(defaults.max_take_profit_pct, 0.0);
        assert_eq!(defaults.breakeven_trigger_max_pct, 0.0);
        assert_eq!(defaults.breakeven_min_lock_pct, 0.0);
        assert_eq!(defaults.profit_lock_tier2_trigger_pct, 0.0);
        assert_eq!(defaults.profit_lock_tier2_floor_pct, 0.0);
        assert_eq!(defaults.profit_lock_tier3_trigger_pct, 0.0);
        assert_eq!(defaults.profit_lock_tier3_floor_pct, 0.0);
        assert!((defaults.chop_tp_pct - 0.020).abs() < 1e-9);
        assert!((defaults.chop_sl_pct - 0.026).abs() < 1e-9);
        assert!((defaults.chop_max_hold_hours - 18.0).abs() < 1e-9);
        assert!((defaults.chop_carry_hold_min_rate_hourly - 0.00025).abs() < 1e-9);
        assert_eq!(defaults.chop_exit_cooldown_sec, 1800);
        assert!(!defaults.allow_sub_1r_tp);

        let empty_cfg = ConfigMap::new();
        let from_empty = RiskLimitsConfig::from_config_map(&empty_cfg);
        assert_eq!(from_empty.risk_tier, RiskTier::Standard);
        assert!((from_empty.target_leverage_multiplier - 1.00).abs() < 1e-9);
        assert!((from_empty.max_single_asset_weight - 0.15).abs() < 1e-9);
        assert!((from_empty.risk_per_trade_equity_pct - 0.006).abs() < 1e-9);
        assert!((from_empty.stagnation_time_stop_hours - 12.0).abs() < 1e-9);
        assert!((from_empty.max_portfolio_heat_pct - 0.08).abs() < 1e-9);
        assert!((from_empty.take_profit_atr_mult - 3.8).abs() < 1e-9);
        assert!((from_empty.take_profit_default_pct - 0.070).abs() < 1e-9);
        assert!((from_empty.breakeven_trigger_r - 0.80).abs() < 1e-9);
        assert_eq!(from_empty.max_protective_stop_pct, 0.0);
        assert_eq!(from_empty.max_take_profit_pct, 0.0);
        assert_eq!(from_empty.breakeven_trigger_max_pct, 0.0);
        assert_eq!(from_empty.breakeven_min_lock_pct, 0.0);

        // Tier-aware fallback when risk_per_trade_equity_pct / max_single_asset_weight absent
        for (tier_str, exp_risk, exp_weight) in [
            ("conservative", 0.004, 0.15),
            ("standard", 0.006, 0.15),
            ("aggressive", 0.008, 0.20),
            ("extreme", 0.010, 0.25),
        ] {
            let mut tier_cfg = ConfigMap::new();
            tier_cfg.insert("risk_tier", tier_str);
            let lim = RiskLimitsConfig::from_config_map(&tier_cfg);
            assert!((lim.risk_per_trade_equity_pct - exp_risk).abs() < 1e-9);
            assert!((lim.max_single_asset_weight - exp_weight).abs() < 1e-9);
        }

        // Custom tier fallback scales by target_leverage_multiplier, and explicit overrides win
        let mut custom_tier = ConfigMap::new();
        custom_tier.insert("risk_tier", "custom");
        custom_tier.insert("target_leverage_multiplier", "1.50");
        let custom_lim = RiskLimitsConfig::from_config_map(&custom_tier);
        assert!((custom_lim.risk_per_trade_equity_pct - 0.015).abs() < 1e-9);
        assert!((custom_lim.max_single_asset_weight - 0.225).abs() < 1e-9);
        custom_tier.insert("risk_per_trade_equity_pct", "0.03");
        custom_tier.insert("max_single_asset_weight", "0.18");
        let override_lim = RiskLimitsConfig::from_config_map(&custom_tier);
        assert!((override_lim.risk_per_trade_equity_pct - 0.03).abs() < 1e-9);
        assert!((override_lim.max_single_asset_weight - 0.18).abs() < 1e-9);

        let mut custom = ConfigMap::new();
        custom.insert("take_profit_atr_mult", "0.2");
        custom.insert("take_profit_default_pct", "1.5");
        custom.insert("stagnation_time_stop_hours", "168.0");
        custom.insert("max_portfolio_heat_pct", "2.0");
        let clamped_low_high = RiskLimitsConfig::from_config_map(&custom);
        assert!((clamped_low_high.take_profit_atr_mult - 1.0).abs() < 1e-9);
        assert!((clamped_low_high.take_profit_default_pct - 0.80).abs() < 1e-9);
        assert!((clamped_low_high.stagnation_time_stop_hours - 168.0).abs() < 1e-9);
        assert!((clamped_low_high.max_portfolio_heat_pct - 1.0).abs() < 1e-9);

        let mut over_max = ConfigMap::new();
        over_max.insert("stagnation_time_stop_hours", "200.0");
        over_max.insert("max_protective_stop_pct", "0.99");
        over_max.insert("max_take_profit_pct", "0.99");
        over_max.insert("breakeven_trigger_max_pct", "0.99");
        over_max.insert("breakeven_min_lock_pct", "0.99");
        let clamped_stagnation = RiskLimitsConfig::from_config_map(&over_max);
        assert!((clamped_stagnation.stagnation_time_stop_hours - 168.0).abs() < 1e-9);
        assert!((clamped_stagnation.max_protective_stop_pct - 0.25).abs() < 1e-9);
        assert!((clamped_stagnation.max_take_profit_pct - 0.50).abs() < 1e-9);
        assert!((clamped_stagnation.breakeven_trigger_max_pct - 0.25).abs() < 1e-9);
        assert!((clamped_stagnation.breakeven_min_lock_pct - 0.05).abs() < 1e-9);

        let mut v21_prod = ConfigMap::new();
        v21_prod.insert("max_protective_stop_pct", "0.055");
        v21_prod.insert("max_take_profit_pct", "0.085");
        v21_prod.insert("breakeven_trigger_max_pct", "0.018");
        v21_prod.insert("breakeven_min_lock_pct", "0.0035");
        v21_prod.insert("profit_lock_tier2_trigger_pct", "0.025");
        v21_prod.insert("profit_lock_tier2_floor_pct", "0.010");
        v21_prod.insert("profit_lock_tier3_trigger_pct", "0.036");
        v21_prod.insert("profit_lock_tier3_floor_pct", "0.020");
        v21_prod.insert("chop_exit_cooldown_sec", "1800");
        let prod_lim = RiskLimitsConfig::from_config_map(&v21_prod);
        assert!((prod_lim.max_protective_stop_pct - 0.055).abs() < 1e-9);
        assert!((prod_lim.max_take_profit_pct - 0.085).abs() < 1e-9);
        assert!((prod_lim.breakeven_trigger_max_pct - 0.018).abs() < 1e-9);
        assert!((prod_lim.breakeven_min_lock_pct - 0.0035).abs() < 1e-9);
        assert!((prod_lim.profit_lock_tier2_trigger_pct - 0.025).abs() < 1e-9);
        assert!((prod_lim.profit_lock_tier2_floor_pct - 0.010).abs() < 1e-9);
        assert!((prod_lim.profit_lock_tier3_trigger_pct - 0.036).abs() < 1e-9);
        assert!((prod_lim.profit_lock_tier3_floor_pct - 0.020).abs() < 1e-9);
        assert_eq!(prod_lim.chop_exit_cooldown_sec, 1800);

        let prod_chop_scoped = prod_lim.for_chop_carry_rv();
        assert_eq!(prod_chop_scoped.profit_lock_tier2_trigger_pct, 0.0);
        assert_eq!(prod_chop_scoped.profit_lock_tier2_floor_pct, 0.0);
        assert_eq!(prod_chop_scoped.profit_lock_tier3_trigger_pct, 0.0);
        assert_eq!(prod_chop_scoped.profit_lock_tier3_floor_pct, 0.0);
        assert_eq!(prod_chop_scoped.chop_exit_cooldown_sec, 1800);

        // Chop Carry RV config clamping & for_chop_carry_rv()
        let mut chop_bounds = ConfigMap::new();
        chop_bounds.insert("chop_tp_pct", "0.001");
        chop_bounds.insert("chop_sl_pct", "0.99");
        chop_bounds.insert("chop_max_hold_hours", "100.0");
        chop_bounds.insert("chop_max_adverse_funding_hourly", "0.05");
        chop_bounds.insert("chop_exit_cooldown_sec", "999999");
        chop_bounds.insert("profit_lock_tier2_trigger_pct", "0.99");
        chop_bounds.insert("profit_lock_tier2_floor_pct", "0.99");
        chop_bounds.insert("profit_lock_tier3_trigger_pct", "0.99");
        chop_bounds.insert("profit_lock_tier3_floor_pct", "0.99");
        let chop_clamped = RiskLimitsConfig::from_config_map(&chop_bounds);
        assert!((chop_clamped.chop_tp_pct - 0.004).abs() < 1e-9);
        assert!((chop_clamped.chop_sl_pct - 0.15).abs() < 1e-9);
        assert!((chop_clamped.chop_max_hold_hours - 72.0).abs() < 1e-9);
        assert!((chop_clamped.chop_carry_hold_min_rate_hourly - 0.01).abs() < 1e-9);
        assert_eq!(chop_clamped.chop_exit_cooldown_sec, 86_400);
        assert!((chop_clamped.profit_lock_tier2_trigger_pct - 0.25).abs() < 1e-9);
        assert!((chop_clamped.profit_lock_tier2_floor_pct - 0.15).abs() < 1e-9);
        assert!((chop_clamped.profit_lock_tier3_trigger_pct - 0.35).abs() < 1e-9);
        assert!((chop_clamped.profit_lock_tier3_floor_pct - 0.25).abs() < 1e-9);
        assert!(!chop_clamped.allow_sub_1r_tp);

        let chop_scoped = defaults.for_chop_carry_rv();
        assert!(chop_scoped.allow_sub_1r_tp);
        assert!((chop_scoped.protective_stop_default_pct - 0.026).abs() < 1e-9);
        assert!((chop_scoped.max_protective_stop_pct - 0.026).abs() < 1e-9);
        assert!((chop_scoped.take_profit_default_pct - 0.020).abs() < 1e-9);
        assert!((chop_scoped.max_take_profit_pct - 0.020).abs() < 1e-9);
        assert!((chop_scoped.stagnation_time_stop_hours - 18.0).abs() < 1e-9);
    }

    #[test]
    fn test_is_earning_chop_carry() {
        // Long earns when funding <= -min_rate_hourly
        assert!(is_earning_chop_carry(OrderSide::Long, -0.00025, 0.00025));
        assert!(is_earning_chop_carry(OrderSide::Long, -0.00050, 0.00025));
        assert!(!is_earning_chop_carry(OrderSide::Long, -0.00024, 0.00025));
        assert!(!is_earning_chop_carry(OrderSide::Long, 0.00030, 0.00025));

        // Short earns when funding >= min_rate_hourly
        assert!(is_earning_chop_carry(OrderSide::Short, 0.00025, 0.00025));
        assert!(is_earning_chop_carry(OrderSide::Short, 0.00050, 0.00025));
        assert!(!is_earning_chop_carry(OrderSide::Short, 0.00024, 0.00025));
        assert!(!is_earning_chop_carry(OrderSide::Short, -0.00030, 0.00025));

        // Negative min_rate clamped to 0.0; non-finite rejected
        assert!(is_earning_chop_carry(OrderSide::Long, 0.0, -0.001));
        assert!(!is_earning_chop_carry(OrderSide::Long, f64::NAN, 0.00025));
        assert!(!is_earning_chop_carry(
            OrderSide::Short,
            f64::INFINITY,
            0.00025
        ));
    }

    #[test]
    fn test_tick_and_lot_rounding() {
        assert_eq!(round_to_tick(100.123, 0.05, true), 100.10);
        assert_eq!(round_to_tick(100.123, 0.05, false), 100.15);
        assert_eq!(round_to_tick(100.10, 0.05, true), 100.10);
        assert_eq!(round_to_tick(100.10, 0.05, false), 100.10);
        assert_eq!(round_to_tick(f64::NAN, 0.01, true), 0.0);
        assert_eq!(round_to_lot(1.299, 0.1), 1.2);
        assert_eq!(round_to_lot(-5.0, 0.1), 0.0);
    }

    #[test]
    fn test_r14_m12_ledger_tracks_negative_equity_and_ruin_halt() {
        let neg_flat = compute_capital_ledger(-125.0, &[], 1.85);
        assert_eq!(neg_flat.total_equity_usdc, -125.0);
        assert!(neg_flat.is_insolvent);
        assert!(neg_flat.is_ruin_halted(50.0));
        assert_eq!(neg_flat.gross_leverage_x, 0.0);

        let pos_below_floor = compute_capital_ledger(40.0, &[], 1.85);
        assert_eq!(pos_below_floor.total_equity_usdc, 40.0);
        assert!(!pos_below_floor.is_insolvent);
        assert!(pos_below_floor.is_ruin_halted(50.0));

        let view_held = HeldAssetView {
            position_id: 1,
            asset_id: 1,
            symbol: "BTC-USDC".to_string(),
            coin: "BTC".to_string(),
            client_order_id: "c1".to_string(),
            side: "LONG".to_string(),
            quantity: 0.01,
            committed_notional_usdc: 1000.0,
            portfolio_weight: 0.5,
            entry_price: 100_000.0,
            mark_price: 50_000.0,
            protective_stop_px: 95_000.0,
            entry_r0: 5_000.0,
            protective_stop_oid: None,
            stop_distance_pct: None,
            take_profit_px: 110_000.0,
            take_profit_oid: None,
            tp_distance_pct: None,
            highest_price_seen: 100_000.0,
            lowest_price_seen: 50_000.0,
            unrealized_pnl_usdc: -500.0,
            unrealized_pnl_pct: -50.0,
            realized_pnl_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            fees_paid_usdc: 0.0,
            s1_weight_contrib: 0.5,
            s2_weight_contrib: 0.0,
            s3_weight_contrib: 0.0,
            s4_weight_contrib: 0.0,
            latest_target_weight: 0.5,
            latest_delta_weight: 0.0,
            created_at_ms: 0,
            opened_at_ms: Some(1000),
            updated_at_ms: 1000,
        };
        let view_insolvent = compute_capital_ledger_from_views(200.0, &[view_held], &[], 1.85);
        assert_eq!(view_insolvent.total_equity_usdc, -300.0);
        assert!(view_insolvent.is_insolvent);
        assert!(view_insolvent.is_ruin_halted(50.0));
        assert_eq!(view_insolvent.gross_leverage_x, 999.99);
    }

    #[test]
    fn test_v22_risk_fields_defaults_config_parsing_and_clamping() {
        // v2.2.1 defaults: TP 3.8x ATR, breakeven 0.80R
        let defaults = RiskLimitsConfig::default();
        assert!((defaults.take_profit_atr_mult - 3.8).abs() < 1e-12);
        assert!((defaults.breakeven_trigger_r - 0.80).abs() < 1e-12);
        assert!((defaults.carry_sl_pct - 0.018).abs() < 1e-12);
        assert!((defaults.carry_pair_sl_pct - 0.030).abs() < 1e-12);
        assert!((defaults.carry_leg_emergency_sl_pct - 0.060).abs() < 1e-12);
        assert!(!defaults.is_carry_pair_mode);
        assert!((defaults.carry_max_hold_hours - 120.0).abs() < 1e-12);
        assert!((defaults.max_portfolio_sigma_pct - 0.55).abs() < 1e-12);
        assert!(defaults.partial_tp_1r_enabled);
        assert!((defaults.partial_tp_1r_trigger_r - 1.0).abs() < 1e-12);
        assert!((defaults.partial_tp_1r_fraction - 0.45).abs() < 1e-12);
        assert!((defaults.drawdown_tier1_pct - 0.05).abs() < 1e-12);
        assert!((defaults.drawdown_tier2_pct - 0.10).abs() < 1e-12);
        assert!((defaults.min_maintenance_margin_buffer_mult - 3.0).abs() < 1e-12);

        let from_empty = RiskLimitsConfig::from_config_map(&ConfigMap::new());
        assert!((from_empty.take_profit_atr_mult - 3.8).abs() < 1e-12);
        assert!((from_empty.breakeven_trigger_r - 0.80).abs() < 1e-12);
        assert!((from_empty.carry_sl_pct - 0.018).abs() < 1e-12);
        assert!((from_empty.carry_pair_sl_pct - 0.030).abs() < 1e-12);
        assert!((from_empty.carry_leg_emergency_sl_pct - 0.060).abs() < 1e-12);
        assert!(!from_empty.is_carry_pair_mode);
        assert!((from_empty.carry_max_hold_hours - 120.0).abs() < 1e-12);
        assert!((from_empty.max_portfolio_sigma_pct - 0.55).abs() < 1e-12);
        assert!(from_empty.partial_tp_1r_enabled);
        assert!((from_empty.partial_tp_1r_trigger_r - 1.0).abs() < 1e-12);
        assert!((from_empty.partial_tp_1r_fraction - 0.45).abs() < 1e-12);
        assert!((from_empty.drawdown_tier1_pct - 0.05).abs() < 1e-12);
        assert!((from_empty.drawdown_tier2_pct - 0.10).abs() < 1e-12);
        assert!((from_empty.min_maintenance_margin_buffer_mult - 3.0).abs() < 1e-12);

        // Seeded canonical config values parse through unchanged
        let from_seeds = RiskLimitsConfig::from_config_map(&ConfigMap::from_defaults());
        assert!((from_seeds.take_profit_atr_mult - 3.8).abs() < 1e-12);
        assert!((from_seeds.breakeven_trigger_r - 0.80).abs() < 1e-12);
        assert!((from_seeds.carry_max_hold_hours - 120.0).abs() < 1e-12);

        // In-range overrides
        let mut in_range = ConfigMap::new();
        in_range.insert("carry_sl_pct", "0.025");
        in_range.insert("carry_pair_sl_pct", "0.035");
        in_range.insert("carry_leg_emergency_sl_pct", "0.080");
        in_range.insert("carry_max_hold_hours", "48");
        in_range.insert("max_portfolio_sigma_pct", "0.15");
        in_range.insert("partial_tp_1r_enabled", "false");
        in_range.insert("partial_tp_1r_trigger_r", "1.5");
        in_range.insert("partial_tp_1r_fraction", "0.30");
        in_range.insert("drawdown_tier1_pct", "0.04");
        in_range.insert("drawdown_tier2_pct", "0.08");
        in_range.insert("min_maintenance_margin_buffer_mult", "4.0");
        let parsed = RiskLimitsConfig::from_config_map(&in_range);
        assert!((parsed.carry_sl_pct - 0.025).abs() < 1e-12);
        assert!((parsed.carry_pair_sl_pct - 0.035).abs() < 1e-12);
        assert!((parsed.carry_leg_emergency_sl_pct - 0.080).abs() < 1e-12);
        assert!(!parsed.is_carry_pair_mode);
        assert!((parsed.carry_max_hold_hours - 48.0).abs() < 1e-12);
        assert!((parsed.max_portfolio_sigma_pct - 0.15).abs() < 1e-12);
        assert!(!parsed.partial_tp_1r_enabled);
        assert!((parsed.partial_tp_1r_trigger_r - 1.5).abs() < 1e-12);
        assert!((parsed.partial_tp_1r_fraction - 0.30).abs() < 1e-12);
        assert!((parsed.drawdown_tier1_pct - 0.04).abs() < 1e-12);
        assert!((parsed.drawdown_tier2_pct - 0.08).abs() < 1e-12);
        assert!((parsed.min_maintenance_margin_buffer_mult - 4.0).abs() < 1e-12);

        // Upper-bound clamping
        let mut too_high = ConfigMap::new();
        too_high.insert("carry_sl_pct", "0.50");
        too_high.insert("carry_pair_sl_pct", "0.50");
        too_high.insert("carry_leg_emergency_sl_pct", "0.50");
        too_high.insert("carry_max_hold_hours", "10000");
        too_high.insert("max_portfolio_sigma_pct", "2.99");
        too_high.insert("partial_tp_1r_trigger_r", "9.0");
        too_high.insert("partial_tp_1r_fraction", "0.95");
        too_high.insert("drawdown_tier1_pct", "0.90");
        too_high.insert("drawdown_tier2_pct", "0.95");
        too_high.insert("min_maintenance_margin_buffer_mult", "50");
        let high = RiskLimitsConfig::from_config_map(&too_high);
        assert!((high.carry_sl_pct - 0.10).abs() < 1e-12);
        assert!((high.carry_pair_sl_pct - 0.15).abs() < 1e-12);
        assert!((high.carry_leg_emergency_sl_pct - 0.25).abs() < 1e-12);
        assert!((high.carry_max_hold_hours - 720.0).abs() < 1e-12);
        assert!((high.max_portfolio_sigma_pct - 2.00).abs() < 1e-12);
        assert!((high.partial_tp_1r_trigger_r - 3.0).abs() < 1e-12);
        assert!((high.partial_tp_1r_fraction - 0.75).abs() < 1e-12);
        assert!((high.drawdown_tier1_pct - 0.50).abs() < 1e-12);
        assert!((high.drawdown_tier2_pct - 0.75).abs() < 1e-12);
        assert!((high.min_maintenance_margin_buffer_mult - 10.0).abs() < 1e-12);

        // Lower-bound clamping and garbage fallback
        let mut too_low = ConfigMap::new();
        too_low.insert("carry_sl_pct", "0.0001");
        too_low.insert("carry_pair_sl_pct", "-0.01");
        too_low.insert("carry_leg_emergency_sl_pct", "0.001");
        too_low.insert("carry_max_hold_hours", "0.0");
        too_low.insert("max_portfolio_sigma_pct", "0.0");
        too_low.insert("partial_tp_1r_enabled", "not-a-bool");
        too_low.insert("partial_tp_1r_trigger_r", "0.1");
        too_low.insert("partial_tp_1r_fraction", "0.01");
        too_low.insert("drawdown_tier1_pct", "0.0");
        too_low.insert("drawdown_tier2_pct", "abc");
        too_low.insert("min_maintenance_margin_buffer_mult", "1.0");
        let low = RiskLimitsConfig::from_config_map(&too_low);
        assert!((low.carry_sl_pct - 0.005).abs() < 1e-12);
        assert_eq!(low.carry_pair_sl_pct, 0.0);
        assert!((low.carry_leg_emergency_sl_pct - 0.02).abs() < 1e-12);
        assert!((low.carry_max_hold_hours - 1.0).abs() < 1e-12);
        assert!((low.max_portfolio_sigma_pct - 0.05).abs() < 1e-12);
        assert!(low.partial_tp_1r_enabled);
        assert!((low.partial_tp_1r_trigger_r - 0.5).abs() < 1e-12);
        assert!((low.partial_tp_1r_fraction - 0.10).abs() < 1e-12);
        assert!((low.drawdown_tier1_pct - 0.01).abs() < 1e-12);
        assert!((low.drawdown_tier2_pct - 0.10).abs() < 1e-12);
        assert!((low.min_maintenance_margin_buffer_mult - 1.5).abs() < 1e-12);
    }

    #[test]
    fn test_v22_risk_limits_serde_defaults_for_missing_fields() {
        // Older serialized snapshots (pre-v2.2) without the new keys must deserialize with v2.2 defaults
        let mut value = serde_json::to_value(RiskLimitsConfig::default()).unwrap();
        let obj = value.as_object_mut().unwrap();
        for key in [
            "maker_rebate_bps",
            "breakeven_trigger_r",
            "risk_per_trade_equity_pct",
            "max_portfolio_heat_pct",
            "chop_exit_cooldown_sec",
            "carry_sl_pct",
            "carry_pair_sl_pct",
            "carry_leg_emergency_sl_pct",
            "is_carry_pair_mode",
            "carry_max_hold_hours",
            "max_portfolio_sigma_pct",
            "partial_tp_1r_enabled",
            "partial_tp_1r_trigger_r",
            "partial_tp_1r_fraction",
            "drawdown_tier1_pct",
            "drawdown_tier2_pct",
            "min_maintenance_margin_buffer_mult",
        ] {
            assert!(obj.remove(key).is_some(), "missing serialized key {key}");
        }
        let parsed: RiskLimitsConfig = serde_json::from_value(value).unwrap();
        assert_eq!(parsed.maker_rebate_bps, 0.0);
        assert!((parsed.risk_per_trade_equity_pct - 0.006).abs() < 1e-12);
        assert!((parsed.max_portfolio_heat_pct - 0.08).abs() < 1e-12);
        assert_eq!(parsed.chop_exit_cooldown_sec, 1800);
        assert!((parsed.carry_sl_pct - 0.018).abs() < 1e-12);
        assert!((parsed.carry_pair_sl_pct - 0.030).abs() < 1e-12);
        assert!((parsed.carry_leg_emergency_sl_pct - 0.060).abs() < 1e-12);
        assert!(!parsed.is_carry_pair_mode);
        assert!((parsed.carry_max_hold_hours - 120.0).abs() < 1e-12);
        assert!((parsed.max_portfolio_sigma_pct - 0.55).abs() < 1e-12);
        assert!(parsed.partial_tp_1r_enabled);
        assert!((parsed.partial_tp_1r_trigger_r - 1.0).abs() < 1e-12);
        assert!((parsed.partial_tp_1r_fraction - 0.45).abs() < 1e-12);
        assert!((parsed.drawdown_tier1_pct - 0.05).abs() < 1e-12);
        assert!((parsed.drawdown_tier2_pct - 0.10).abs() < 1e-12);
        assert!((parsed.min_maintenance_margin_buffer_mult - 3.0).abs() < 1e-12);
        assert!((parsed.take_profit_atr_mult - 3.8).abs() < 1e-12);
        assert!((parsed.breakeven_trigger_r - 0.80).abs() < 1e-12);
    }

    #[test]
    fn test_for_carry_pair_scopes_basis_stop_and_disables_runner_exits() {
        let mut prod = ConfigMap::new();
        prod.insert("max_protective_stop_pct", "0.055");
        prod.insert("max_take_profit_pct", "0.085");
        prod.insert("breakeven_trigger_max_pct", "0.018");
        prod.insert("breakeven_min_lock_pct", "0.0035");
        prod.insert("profit_lock_tier2_trigger_pct", "0.025");
        prod.insert("profit_lock_tier2_floor_pct", "0.010");
        prod.insert("profit_lock_tier3_trigger_pct", "0.036");
        prod.insert("profit_lock_tier3_floor_pct", "0.020");
        prod.insert("stagnation_time_stop_hours", "12.0");
        prod.insert("carry_sl_pct", "0.022");
        prod.insert("carry_pair_sl_pct", "0.035");
        prod.insert("carry_leg_emergency_sl_pct", "0.080");
        let base = RiskLimitsConfig::from_config_map(&prod);
        assert!(!base.is_carry_pair_mode);
        assert!(base.partial_tp_1r_enabled);
        assert!((base.profit_lock_tier2_trigger_pct - 0.025).abs() < 1e-12);

        let carry = base.for_carry_pair();
        assert!(carry.is_carry_pair_mode);
        assert!((carry.protective_stop_default_pct - 0.080).abs() < 1e-12);
        assert!((carry.max_protective_stop_pct - 0.080).abs() < 1e-12);
        assert_eq!(carry.take_profit_default_pct, 0.0);
        assert_eq!(carry.max_take_profit_pct, 0.0);
        assert_eq!(carry.stagnation_time_stop_hours, 0.0);
        assert!(!carry.partial_tp_1r_enabled);
        assert_eq!(carry.breakeven_trigger_max_pct, 0.0);
        assert_eq!(carry.breakeven_min_lock_pct, 0.0);
        assert_eq!(carry.profit_lock_tier2_trigger_pct, 0.0);
        assert_eq!(carry.profit_lock_tier2_floor_pct, 0.0);
        assert_eq!(carry.profit_lock_tier3_trigger_pct, 0.0);
        assert_eq!(carry.profit_lock_tier3_floor_pct, 0.0);

        // Everything else is inherited unchanged (incl. v2.2.1 defaults and carry_pair_sl_pct)
        assert!(!carry.allow_sub_1r_tp);
        assert!((carry.take_profit_atr_mult - 3.8).abs() < 1e-12);
        assert!((carry.breakeven_trigger_r - 0.80).abs() < 1e-12);
        assert!((carry.carry_sl_pct - 0.022).abs() < 1e-12);
        assert!((carry.carry_pair_sl_pct - 0.035).abs() < 1e-12);
        assert!((carry.carry_leg_emergency_sl_pct - 0.080).abs() < 1e-12);
        assert!((carry.carry_max_hold_hours - base.carry_max_hold_hours).abs() < 1e-12);
        assert!((carry.max_portfolio_sigma_pct - base.max_portfolio_sigma_pct).abs() < 1e-12);
        assert_eq!(carry.stop_out_cooldown_sec, base.stop_out_cooldown_sec);
        assert_eq!(carry.risk_tier, base.risk_tier);

        // Base limits are not mutated by scoping
        assert!(!base.is_carry_pair_mode);
        assert!(base.partial_tp_1r_enabled);
        assert!((base.protective_stop_atr_mult - 2.2).abs() < 1e-12);
        assert!((base.stagnation_time_stop_hours - 12.0).abs() < 1e-12);
        assert!((base.take_profit_default_pct - 0.070).abs() < 1e-12);
        assert!((base.max_take_profit_pct - 0.085).abs() < 1e-12);

        // Default carry_leg_emergency_sl_pct (6.0%) and non-finite / out-of-range clamps [0.02, 0.25]
        let default_carry = RiskLimitsConfig::default().for_carry_pair();
        assert!(default_carry.is_carry_pair_mode);
        assert!((default_carry.protective_stop_default_pct - 0.060).abs() < 1e-12);
        assert!((default_carry.max_protective_stop_pct - 0.060).abs() < 1e-12);
        assert!((default_carry.carry_pair_sl_pct - 0.030).abs() < 1e-12);
        assert_eq!(default_carry.take_profit_default_pct, 0.0);
        assert_eq!(default_carry.max_take_profit_pct, 0.0);

        let nan_carry = RiskLimitsConfig {
            carry_leg_emergency_sl_pct: f64::NAN,
            ..RiskLimitsConfig::default()
        }
        .for_carry_pair();
        assert!((nan_carry.protective_stop_default_pct - 0.060).abs() < 1e-12);
        assert!((nan_carry.max_protective_stop_pct - 0.060).abs() < 1e-12);

        let tight_carry = RiskLimitsConfig {
            carry_leg_emergency_sl_pct: 0.005,
            ..RiskLimitsConfig::default()
        }
        .for_carry_pair();
        assert!((tight_carry.protective_stop_default_pct - 0.02).abs() < 1e-12);
        assert!((tight_carry.max_protective_stop_pct - 0.02).abs() < 1e-12);

        let wide_carry = RiskLimitsConfig {
            carry_leg_emergency_sl_pct: 0.50,
            ..RiskLimitsConfig::default()
        }
        .for_carry_pair();
        assert!((wide_carry.protective_stop_default_pct - 0.25).abs() < 1e-12);
        assert!((wide_carry.max_protective_stop_pct - 0.25).abs() < 1e-12);
    }

    #[test]
    fn test_effective_maker_fee_bps_and_rebate_hydration() {
        let mut lim = RiskLimitsConfig::default();
        assert!((lim.effective_maker_fee_bps() - 1.5).abs() < 1e-12);

        // Positive fee minus rebate
        lim.maker_rebate_bps = 0.2;
        assert!((lim.effective_maker_fee_bps() - 1.3).abs() < 1e-12);

        // Platinum tier (0 maker fee) with 0.3 bps rebate -> -0.3 bps net maker fee
        lim.maker_fee_bps = 0.0;
        lim.maker_rebate_bps = 0.3;
        assert!((lim.effective_maker_fee_bps() - (-0.3)).abs() < 1e-12);

        // Negative maker_fee_bps floors at 0.0 and rebate clamps at 5.0
        lim.maker_fee_bps = -2.0;
        lim.maker_rebate_bps = 9.0;
        assert!((lim.effective_maker_fee_bps() - (-5.0)).abs() < 1e-12);

        // Non-finite guards
        lim.maker_fee_bps = f64::NAN;
        lim.maker_rebate_bps = f64::NAN;
        assert_eq!(lim.effective_maker_fee_bps(), 0.0);

        // Hydration from ConfigMap fee_tier + backtest_maker_volume_share_pct
        let mut tier_cfg = ConfigMap::new();
        tier_cfg.insert("fee_tier", "platinum");
        tier_cfg.insert("backtest_maker_volume_share_pct", "3.0");
        let from_tier = RiskLimitsConfig::from_config_map(&tier_cfg);
        assert_eq!(from_tier.maker_fee_bps, 0.0);
        assert!((from_tier.taker_fee_bps - 2.8).abs() < 1e-12);
        assert!((from_tier.maker_rebate_bps - 0.3).abs() < 1e-12);
        assert!((from_tier.effective_maker_fee_bps() - (-0.3)).abs() < 1e-12);

        // Hydration from live synced signed maker rebate
        let mut live_cfg = ConfigMap::new();
        live_cfg.insert("live_exchange_maker_fee_bps", "-0.3");
        live_cfg.insert("live_exchange_taker_fee_bps", "2.6");
        let from_live = RiskLimitsConfig::from_config_map(&live_cfg);
        assert_eq!(from_live.maker_fee_bps, 0.0);
        assert!((from_live.taker_fee_bps - 2.6).abs() < 1e-12);
        assert!((from_live.maker_rebate_bps - 0.3).abs() < 1e-12);
        assert!((from_live.effective_maker_fee_bps() - (-0.3)).abs() < 1e-12);
    }

    #[test]
    fn test_tradfi_risk_fields_defaults_config_parsing_clamping_serde_and_scoping() {
        let defaults = RiskLimitsConfig::default();
        assert!(!defaults.is_tradfi_sleeve_mode);
        assert!((defaults.tradfi_stop_atr_mult - 5.0).abs() < 1e-12);
        assert!((defaults.tradfi_stop_default_pct - 0.080).abs() < 1e-12);
        assert_eq!(defaults.tradfi_max_stop_pct, 0.0);
        assert!((defaults.tradfi_min_stop_pct - 0.0025).abs() < 1e-12);
        assert!((defaults.tradfi_tp_atr_mult - 12.0).abs() < 1e-12);
        assert!((defaults.tradfi_tp_default_pct - 0.250).abs() < 1e-12);
        assert_eq!(defaults.tradfi_max_tp_pct, 0.0);
        assert!((defaults.tradfi_breakeven_trigger_r - 1.50).abs() < 1e-12);
        assert_eq!(defaults.tradfi_stagnation_time_stop_hours, 0.0);
        assert_eq!(defaults.tradfi_stop_out_cooldown_sec, 14_400);

        for cfg in [ConfigMap::new(), ConfigMap::from_defaults()] {
            let hydrated = RiskLimitsConfig::from_config_map(&cfg);
            assert!(!hydrated.is_tradfi_sleeve_mode);
            assert!((hydrated.tradfi_stop_atr_mult - 5.0).abs() < 1e-12);
            assert!((hydrated.tradfi_stop_default_pct - 0.080).abs() < 1e-12);
            assert_eq!(hydrated.tradfi_max_stop_pct, 0.0);
            assert!((hydrated.tradfi_min_stop_pct - 0.0025).abs() < 1e-12);
            assert!((hydrated.tradfi_tp_atr_mult - 12.0).abs() < 1e-12);
            assert!((hydrated.tradfi_tp_default_pct - 0.250).abs() < 1e-12);
            assert_eq!(hydrated.tradfi_max_tp_pct, 0.0);
            assert!((hydrated.tradfi_breakeven_trigger_r - 1.50).abs() < 1e-12);
            assert_eq!(hydrated.tradfi_stagnation_time_stop_hours, 0.0);
            assert_eq!(hydrated.tradfi_stop_out_cooldown_sec, 14_400);
        }

        // Default wide trend scoping preserves 0.0 uncapped max caps and 0.0h stagnation
        let default_scoped = defaults.for_tradfi_sleeve();
        assert!(default_scoped.is_tradfi_sleeve_mode);
        assert!(!default_scoped.allow_sub_1r_tp);
        assert!(!default_scoped.is_carry_pair_mode);
        assert!((default_scoped.protective_stop_atr_mult - 5.0).abs() < 1e-12);
        assert!((default_scoped.protective_stop_default_pct - 0.080).abs() < 1e-12);
        assert_eq!(default_scoped.max_protective_stop_pct, 0.0);
        assert!((default_scoped.tradfi_min_stop_pct - 0.0025).abs() < 1e-12);
        assert!((default_scoped.take_profit_atr_mult - 12.0).abs() < 1e-12);
        assert!((default_scoped.take_profit_default_pct - 0.250).abs() < 1e-12);
        assert_eq!(default_scoped.max_take_profit_pct, 0.0);
        assert!((default_scoped.breakeven_trigger_r - 1.50).abs() < 1e-12);
        assert_eq!(default_scoped.stagnation_time_stop_hours, 0.0);
        assert!((default_scoped.stagnation_min_mfe_r - 0.40).abs() < 1e-12);
        assert_eq!(default_scoped.stop_out_cooldown_sec, 14_400);
        assert!(!default_scoped.partial_tp_1r_enabled);

        // In-range overrides
        let mut custom = ConfigMap::new();
        custom.insert("tradfi_stop_atr_mult", "2.5");
        custom.insert("tradfi_stop_default_pct", "0.015");
        custom.insert("tradfi_max_stop_pct", "0.045");
        custom.insert("tradfi_min_stop_pct", "0.0015");
        custom.insert("tradfi_tp_atr_mult", "4.0");
        custom.insert("tradfi_tp_default_pct", "0.035");
        custom.insert("tradfi_max_tp_pct", "0.080");
        custom.insert("tradfi_breakeven_trigger_r", "0.95");
        custom.insert("tradfi_stagnation_time_stop_hours", "48.0");
        custom.insert("tradfi_stop_out_cooldown_sec", "7200");
        let parsed = RiskLimitsConfig::from_config_map(&custom);
        assert!(!parsed.is_tradfi_sleeve_mode);
        assert!((parsed.tradfi_stop_atr_mult - 2.5).abs() < 1e-12);
        assert!((parsed.tradfi_stop_default_pct - 0.015).abs() < 1e-12);
        assert!((parsed.tradfi_max_stop_pct - 0.045).abs() < 1e-12);
        assert!((parsed.tradfi_min_stop_pct - 0.0015).abs() < 1e-12);
        assert!((parsed.tradfi_tp_atr_mult - 4.0).abs() < 1e-12);
        assert!((parsed.tradfi_tp_default_pct - 0.035).abs() < 1e-12);
        assert!((parsed.tradfi_max_tp_pct - 0.080).abs() < 1e-12);
        assert!((parsed.tradfi_breakeven_trigger_r - 0.95).abs() < 1e-12);
        assert!((parsed.tradfi_stagnation_time_stop_hours - 48.0).abs() < 1e-12);
        assert_eq!(parsed.tradfi_stop_out_cooldown_sec, 7200);

        // Upper-bound clamping
        let mut high_cfg = ConfigMap::new();
        high_cfg.insert("tradfi_stop_atr_mult", "12.0");
        high_cfg.insert("tradfi_stop_default_pct", "0.50");
        high_cfg.insert("tradfi_max_stop_pct", "0.90");
        high_cfg.insert("tradfi_min_stop_pct", "0.50");
        high_cfg.insert("tradfi_tp_atr_mult", "30.0");
        high_cfg.insert("tradfi_tp_default_pct", "0.90");
        high_cfg.insert("tradfi_max_tp_pct", "0.95");
        high_cfg.insert("tradfi_breakeven_trigger_r", "3.0");
        high_cfg.insert("tradfi_stagnation_time_stop_hours", "500.0");
        high_cfg.insert("tradfi_stop_out_cooldown_sec", "999999");
        let high = RiskLimitsConfig::from_config_map(&high_cfg);
        assert!((high.tradfi_stop_atr_mult - 6.0).abs() < 1e-12);
        assert!((high.tradfi_stop_default_pct - 0.15).abs() < 1e-12);
        assert!((high.tradfi_max_stop_pct - 0.25).abs() < 1e-12);
        assert!((high.tradfi_min_stop_pct - 0.05).abs() < 1e-12);
        assert!((high.tradfi_tp_atr_mult - 15.0).abs() < 1e-12);
        assert!((high.tradfi_tp_default_pct - 0.30).abs() < 1e-12);
        assert!((high.tradfi_max_tp_pct - 0.40).abs() < 1e-12);
        assert!((high.tradfi_breakeven_trigger_r - 1.50).abs() < 1e-12);
        assert!((high.tradfi_stagnation_time_stop_hours - 168.0).abs() < 1e-12);
        assert_eq!(high.tradfi_stop_out_cooldown_sec, 86_400);

        // Lower-bound clamping and garbage fallback
        let mut low_cfg = ConfigMap::new();
        low_cfg.insert("tradfi_stop_atr_mult", "0.1");
        low_cfg.insert("tradfi_stop_default_pct", "0.0001");
        low_cfg.insert("tradfi_max_stop_pct", "-0.05");
        low_cfg.insert("tradfi_min_stop_pct", "0.00001");
        low_cfg.insert("tradfi_tp_atr_mult", "0.2");
        low_cfg.insert("tradfi_tp_default_pct", "0.0001");
        low_cfg.insert("tradfi_max_tp_pct", "-0.1");
        low_cfg.insert("tradfi_breakeven_trigger_r", "0.05");
        low_cfg.insert("tradfi_stagnation_time_stop_hours", "-5.0");
        low_cfg.insert("tradfi_stop_out_cooldown_sec", "-100");
        let low = RiskLimitsConfig::from_config_map(&low_cfg);
        assert!((low.tradfi_stop_atr_mult - 0.5).abs() < 1e-12);
        assert!((low.tradfi_stop_default_pct - 0.003).abs() < 1e-12);
        assert_eq!(low.tradfi_max_stop_pct, 0.0);
        assert!((low.tradfi_min_stop_pct - 0.0005).abs() < 1e-12);
        assert!((low.tradfi_tp_atr_mult - 1.0).abs() < 1e-12);
        assert!((low.tradfi_tp_default_pct - 0.005).abs() < 1e-12);
        assert_eq!(low.tradfi_max_tp_pct, 0.0);
        assert!((low.tradfi_breakeven_trigger_r - 0.25).abs() < 1e-12);
        assert_eq!(low.tradfi_stagnation_time_stop_hours, 0.0);
        assert_eq!(low.tradfi_stop_out_cooldown_sec, 0);

        let mut nan_cfg = ConfigMap::new();
        nan_cfg.insert("tradfi_stop_atr_mult", "NaN");
        nan_cfg.insert("tradfi_stop_out_cooldown_sec", "bad");
        let fallback = RiskLimitsConfig::from_config_map(&nan_cfg);
        assert!((fallback.tradfi_stop_atr_mult - 5.0).abs() < 1e-12);
        assert_eq!(fallback.tradfi_stop_out_cooldown_sec, 14_400);

        // Serde backward compatibility when all TradFi keys are missing
        let mut value = serde_json::to_value(RiskLimitsConfig::default()).unwrap();
        let obj = value.as_object_mut().unwrap();
        for key in [
            "tradfi_stop_atr_mult",
            "tradfi_stop_default_pct",
            "tradfi_max_stop_pct",
            "tradfi_min_stop_pct",
            "tradfi_tp_atr_mult",
            "tradfi_tp_default_pct",
            "tradfi_max_tp_pct",
            "tradfi_breakeven_trigger_r",
            "tradfi_stagnation_time_stop_hours",
            "tradfi_stop_out_cooldown_sec",
            "is_tradfi_sleeve_mode",
        ] {
            assert!(obj.remove(key).is_some(), "missing serialized key {key}");
        }
        let deser: RiskLimitsConfig = serde_json::from_value(value).unwrap();
        assert!(!deser.is_tradfi_sleeve_mode);
        assert!((deser.tradfi_stop_atr_mult - 5.0).abs() < 1e-12);
        assert!((deser.tradfi_stop_default_pct - 0.080).abs() < 1e-12);
        assert_eq!(deser.tradfi_max_stop_pct, 0.0);
        assert!((deser.tradfi_min_stop_pct - 0.0025).abs() < 1e-12);
        assert!((deser.tradfi_tp_atr_mult - 12.0).abs() < 1e-12);
        assert!((deser.tradfi_tp_default_pct - 0.250).abs() < 1e-12);
        assert_eq!(deser.tradfi_max_tp_pct, 0.0);
        assert!((deser.tradfi_breakeven_trigger_r - 1.50).abs() < 1e-12);
        assert_eq!(deser.tradfi_stagnation_time_stop_hours, 0.0);
        assert_eq!(deser.tradfi_stop_out_cooldown_sec, 14_400);

        // Explicit capped/stagnation override scoping via for_tradfi_sleeve()
        let scoped = parsed.for_tradfi_sleeve();
        assert!(scoped.is_tradfi_sleeve_mode);
        assert!(!scoped.allow_sub_1r_tp);
        assert!(!scoped.is_carry_pair_mode);
        assert!((scoped.protective_stop_atr_mult - 2.5).abs() < 1e-12);
        assert!((scoped.protective_stop_default_pct - 0.015).abs() < 1e-12);
        assert!((scoped.max_protective_stop_pct - 0.045).abs() < 1e-12);
        assert!((scoped.tradfi_min_stop_pct - 0.0015).abs() < 1e-12);
        assert!((scoped.take_profit_atr_mult - 4.0).abs() < 1e-12);
        assert!((scoped.take_profit_default_pct - 0.035).abs() < 1e-12);
        assert!((scoped.max_take_profit_pct - 0.080).abs() < 1e-12);
        assert!((scoped.breakeven_trigger_r - 0.95).abs() < 1e-12);
        assert!((scoped.stagnation_time_stop_hours - 48.0).abs() < 1e-12);
        assert!((scoped.stagnation_min_mfe_r - 0.40).abs() < 1e-12);
        assert_eq!(scoped.stop_out_cooldown_sec, 7200);
        assert!(!scoped.partial_tp_1r_enabled);
        // Base remains unmutated
        assert!(!parsed.is_tradfi_sleeve_mode);
        assert!(parsed.partial_tp_1r_enabled);
        assert!((parsed.protective_stop_atr_mult - 2.2).abs() < 1e-12);

        // Non-finite / negative fields fall back cleanly in for_tradfi_sleeve() (preserving 0.0 uncapped & 0h stagnation)
        let nan_scoped = RiskLimitsConfig {
            tradfi_stop_atr_mult: f64::NAN,
            tradfi_stop_default_pct: f64::INFINITY,
            tradfi_max_stop_pct: f64::NEG_INFINITY,
            tradfi_min_stop_pct: f64::NAN,
            tradfi_tp_atr_mult: f64::NAN,
            tradfi_tp_default_pct: f64::NAN,
            tradfi_max_tp_pct: f64::NAN,
            tradfi_breakeven_trigger_r: f64::NAN,
            tradfi_stagnation_time_stop_hours: -5.0,
            tradfi_stop_out_cooldown_sec: -42,
            ..RiskLimitsConfig::default()
        }
        .for_tradfi_sleeve();
        assert!(nan_scoped.is_tradfi_sleeve_mode);
        assert!((nan_scoped.protective_stop_atr_mult - 5.0).abs() < 1e-12);
        assert!((nan_scoped.protective_stop_default_pct - 0.080).abs() < 1e-12);
        assert_eq!(nan_scoped.max_protective_stop_pct, 0.0);
        assert!((nan_scoped.tradfi_min_stop_pct - 0.0025).abs() < 1e-12);
        assert!((nan_scoped.take_profit_atr_mult - 12.0).abs() < 1e-12);
        assert!((nan_scoped.take_profit_default_pct - 0.250).abs() < 1e-12);
        assert_eq!(nan_scoped.max_take_profit_pct, 0.0);
        assert!((nan_scoped.breakeven_trigger_r - 1.50).abs() < 1e-12);
        assert_eq!(nan_scoped.stagnation_time_stop_hours, 0.0);
        assert_eq!(nan_scoped.stop_out_cooldown_sec, 0);
    }

    #[test]
    fn test_v320_chop_profit_lock_catastrophe_stop_hydration_clamping_serde_and_sleeve_isolation() {
        // 1. Struct defaults
        let defaults = RiskLimitsConfig::default();
        assert!(!defaults.chop_profit_lock_enabled);
        assert!((defaults.chop_profit_lock_mfe_pct - 0.10).abs() < 1e-12);
        assert!((defaults.chop_profit_lock_pullback_ratio - 0.40).abs() < 1e-12);
        assert!((defaults.chop_profit_lock_min_floor_pct - 0.02).abs() < 1e-12);
        assert!(!defaults.signal_first_catastrophe_stop_enabled);
        assert!((defaults.catastrophe_stop_pct - 0.30).abs() < 1e-12);

        // 2. Hydration from ConfigMap::new() vs ConfigMap::from_defaults()
        let from_empty = RiskLimitsConfig::from_config_map(&ConfigMap::new());
        assert_eq!(from_empty.breakeven_trigger_max_pct, 0.0);
        assert!(!from_empty.chop_profit_lock_enabled);
        assert!((from_empty.chop_profit_lock_mfe_pct - 0.10).abs() < 1e-12);
        assert!((from_empty.chop_profit_lock_pullback_ratio - 0.40).abs() < 1e-12);
        assert!((from_empty.chop_profit_lock_min_floor_pct - 0.02).abs() < 1e-12);
        assert!(!from_empty.signal_first_catastrophe_stop_enabled);
        assert!((from_empty.catastrophe_stop_pct - 0.30).abs() < 1e-12);

        let from_seeds = RiskLimitsConfig::from_config_map(&ConfigMap::from_defaults());
        assert!((from_seeds.breakeven_trigger_max_pct - 0.15).abs() < 1e-12);
        assert!(!from_seeds.chop_profit_lock_enabled);
        assert!((from_seeds.chop_profit_lock_mfe_pct - 0.10).abs() < 1e-12);
        assert!((from_seeds.chop_profit_lock_pullback_ratio - 0.40).abs() < 1e-12);
        assert!((from_seeds.chop_profit_lock_min_floor_pct - 0.02).abs() < 1e-12);
        assert!(!from_seeds.signal_first_catastrophe_stop_enabled);
        assert!((from_seeds.catastrophe_stop_pct - 0.30).abs() < 1e-12);

        // 3. In-range overrides
        let mut custom = ConfigMap::new();
        custom.insert("breakeven_trigger_max_pct", "0.22");
        custom.insert("chop_profit_lock_enabled", "true");
        custom.insert("chop_profit_lock_mfe_pct", "0.14");
        custom.insert("chop_profit_lock_pullback_ratio", "0.35");
        custom.insert("chop_profit_lock_min_floor_pct", "0.03");
        custom.insert("signal_first_catastrophe_stop_enabled", "true");
        custom.insert("catastrophe_stop_pct", "0.35");
        let hydrated = RiskLimitsConfig::from_config_map(&custom);
        assert!((hydrated.breakeven_trigger_max_pct - 0.22).abs() < 1e-12);
        assert!(hydrated.chop_profit_lock_enabled);
        assert!((hydrated.chop_profit_lock_mfe_pct - 0.14).abs() < 1e-12);
        assert!((hydrated.chop_profit_lock_pullback_ratio - 0.35).abs() < 1e-12);
        assert!((hydrated.chop_profit_lock_min_floor_pct - 0.03).abs() < 1e-12);
        assert!(hydrated.signal_first_catastrophe_stop_enabled);
        assert!((hydrated.catastrophe_stop_pct - 0.35).abs() < 1e-12);

        // 4. Lower and upper clamps + non-finite fallback
        let mut low_cfg = ConfigMap::new();
        low_cfg.insert("breakeven_trigger_max_pct", "-0.5");
        low_cfg.insert("chop_profit_lock_mfe_pct", "0.001");
        low_cfg.insert("chop_profit_lock_pullback_ratio", "0.01");
        low_cfg.insert("chop_profit_lock_min_floor_pct", "0.0001");
        low_cfg.insert("catastrophe_stop_pct", "0.05");
        let low = RiskLimitsConfig::from_config_map(&low_cfg);
        assert_eq!(low.breakeven_trigger_max_pct, 0.0);
        assert!((low.chop_profit_lock_mfe_pct - 0.03).abs() < 1e-12);
        assert!((low.chop_profit_lock_pullback_ratio - 0.15).abs() < 1e-12);
        assert!((low.chop_profit_lock_min_floor_pct - 0.005).abs() < 1e-12);
        assert!((low.catastrophe_stop_pct - 0.15).abs() < 1e-12);

        let mut high_cfg = ConfigMap::new();
        high_cfg.insert("breakeven_trigger_max_pct", "0.90");
        high_cfg.insert("chop_profit_lock_mfe_pct", "0.99");
        high_cfg.insert("chop_profit_lock_pullback_ratio", "0.99");
        high_cfg.insert("chop_profit_lock_min_floor_pct", "0.99");
        high_cfg.insert("catastrophe_stop_pct", "0.99");
        let high = RiskLimitsConfig::from_config_map(&high_cfg);
        assert!((high.breakeven_trigger_max_pct - 0.25).abs() < 1e-12);
        assert!((high.chop_profit_lock_mfe_pct - 0.50).abs() < 1e-12);
        assert!((high.chop_profit_lock_pullback_ratio - 0.80).abs() < 1e-12);
        assert!((high.chop_profit_lock_min_floor_pct - 0.20).abs() < 1e-12);
        assert!((high.catastrophe_stop_pct - 0.50).abs() < 1e-12);

        let mut bad_cfg = ConfigMap::new();
        bad_cfg.insert("chop_profit_lock_enabled", "not-a-bool");
        bad_cfg.insert("chop_profit_lock_mfe_pct", "NaN");
        bad_cfg.insert("chop_profit_lock_pullback_ratio", "inf");
        bad_cfg.insert("chop_profit_lock_min_floor_pct", "bad");
        bad_cfg.insert("signal_first_catastrophe_stop_enabled", "maybe");
        bad_cfg.insert("catastrophe_stop_pct", "NaN");
        let bad = RiskLimitsConfig::from_config_map(&bad_cfg);
        assert!(!bad.chop_profit_lock_enabled);
        assert!((bad.chop_profit_lock_mfe_pct - 0.10).abs() < 1e-12);
        assert!((bad.chop_profit_lock_pullback_ratio - 0.40).abs() < 1e-12);
        assert!((bad.chop_profit_lock_min_floor_pct - 0.02).abs() < 1e-12);
        assert!(!bad.signal_first_catastrophe_stop_enabled);
        assert!((bad.catastrophe_stop_pct - 0.30).abs() < 1e-12);

        // 5. Serde backward JSON compatibility when all 6 v3.2.0 fields are absent
        let mut value = serde_json::to_value(RiskLimitsConfig::default()).unwrap();
        let obj = value.as_object_mut().unwrap();
        for key in [
            "chop_profit_lock_enabled",
            "chop_profit_lock_mfe_pct",
            "chop_profit_lock_pullback_ratio",
            "chop_profit_lock_min_floor_pct",
            "signal_first_catastrophe_stop_enabled",
            "catastrophe_stop_pct",
        ] {
            assert!(obj.remove(key).is_some(), "missing serialized key {key}");
        }
        let deser: RiskLimitsConfig = serde_json::from_value(value).unwrap();
        assert!(!deser.chop_profit_lock_enabled);
        assert!((deser.chop_profit_lock_mfe_pct - 0.10).abs() < 1e-12);
        assert!((deser.chop_profit_lock_pullback_ratio - 0.40).abs() < 1e-12);
        assert!((deser.chop_profit_lock_min_floor_pct - 0.02).abs() < 1e-12);
        assert!(!deser.signal_first_catastrophe_stop_enabled);
        assert!((deser.catastrophe_stop_pct - 0.30).abs() < 1e-12);

        // 6. Round 4 sleeve isolation: S4 (carry), S5 (TradFi), and chop-carry-RV disable both flags
        let carry = hydrated.for_carry_pair();
        assert!(carry.is_carry_pair_mode);
        assert!(!carry.chop_profit_lock_enabled);
        assert!(!carry.signal_first_catastrophe_stop_enabled);

        let tradfi = hydrated.for_tradfi_sleeve();
        assert!(tradfi.is_tradfi_sleeve_mode);
        assert!(!tradfi.chop_profit_lock_enabled);
        assert!(!tradfi.signal_first_catastrophe_stop_enabled);

        let chop_rv = hydrated.for_chop_carry_rv();
        assert!(chop_rv.allow_sub_1r_tp);
        assert!(!chop_rv.chop_profit_lock_enabled);
        assert!(!chop_rv.signal_first_catastrophe_stop_enabled);

        // Base hydrated config remains unmutated
        assert!(hydrated.chop_profit_lock_enabled);
        assert!(hydrated.signal_first_catastrophe_stop_enabled);
    }
}
