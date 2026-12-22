//! Walk-Forward Backtest Configuration & Performance Report DTOs (`aegis-backtest::config`).

use aegis_core::{
    hyperliquid_maker_rebate_bps, ConfigMap, HyperliquidFeeTier, PortfolioSnapshot, PositionRecord,
    RiskTier,
};
use aegis_risk::RiskLimitsConfig;
use aegis_signals::AllocatorConfig;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Configuration for the multi-sleeve walk-forward simulation (`R14-M14`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestConfig {
    pub initial_equity_usdc: f64,
    pub risk_tier: RiskTier,
    pub days: usize,
    pub warmup_bars: usize,
    #[serde(default = "default_timeframe")]
    pub timeframe: String,
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
    #[serde(default)]
    pub fee_tier: Option<HyperliquidFeeTier>,
    #[serde(default)]
    pub maker_rebate_bps: f64,
    #[serde(default)]
    pub maker_volume_share_pct: f64,
    pub slippage_bps: f64,
    /// Multiplies maker fee, taker fee, and slippage for cost-stress testing (1.0 = base).
    #[serde(default = "default_cost_stress_mult")]
    pub cost_stress_mult: f64,
    pub stop_out_cooldown_bars: usize,
    #[serde(default)]
    pub stop_out_cooldown_override_bars: Option<usize>,
    pub allocator: AllocatorConfig,
    pub risk_limits: RiskLimitsConfig,
    #[serde(default = "default_max_open_positions")]
    pub max_open_positions: usize,
    #[serde(default = "default_min_position_hold_sec")]
    pub min_position_hold_sec: i64,
    #[serde(default = "default_min_entry_interval_sec")]
    pub min_entry_interval_sec: i64,
    #[serde(default)]
    pub profit_gate_signal_exits: bool,
    #[serde(default = "default_signal_exit_min_net_profit_pct")]
    pub signal_exit_min_net_profit_pct: f64,
    #[serde(default = "default_max_daily_drawdown_pct")]
    pub max_daily_drawdown_pct: f64,
    #[serde(default = "default_max_alo_chase_ticks")]
    pub max_alo_chase_ticks: u32,
    #[serde(default = "default_max_alo_chase_drift_bps")]
    pub max_alo_chase_drift_bps: f64,
    #[serde(default = "default_chase_reject_cooldown_sec")]
    pub chase_reject_cooldown_sec: i64,
    #[serde(default = "default_entry_ioc_max_slippage_bps")]
    pub entry_ioc_max_slippage_bps: f64,
    #[serde(default = "default_true")]
    pub wall_clock_normalize_indicators: bool,
    #[serde(default = "default_true")]
    pub enable_scale_in_out_rebalance: bool,
    #[serde(default)]
    pub enforce_slot_spread_weight_cap: bool,
    #[serde(default)]
    pub max_entries_per_bar: usize,
    #[serde(default = "default_true")]
    pub maker_first_low_urgency_entries: bool,
    #[serde(default = "default_maker_only_rest_ttl_ms")]
    pub maker_only_rest_ttl_ms: i64,
    #[serde(default = "default_true")]
    pub funding_entry_timing_enabled: bool,
    #[serde(default = "default_funding_entry_defer_min_rate_hourly")]
    pub funding_entry_defer_min_rate_hourly: f64,
    #[serde(default = "default_funding_entry_defer_window_sec")]
    pub funding_entry_defer_window_sec: i64,
    #[serde(default = "default_half_spread_bps")]
    pub half_spread_bps: f64,
    #[serde(default = "default_impact_coeff_bps")]
    pub impact_coeff_bps: f64,
    #[serde(default = "default_simulated_latency_ms")]
    pub simulated_latency_ms: i64,
    #[serde(default = "default_true")]
    pub enable_queue_partial_fills: bool,
    #[serde(default = "default_true")]
    pub enable_funding_hold_cost_gate: bool,
    #[serde(default = "default_expected_directional_hold_hours")]
    pub expected_directional_hold_hours: f64,
    #[serde(default = "default_true")]
    pub funding_exit_timing_enabled: bool,
    #[serde(default = "default_funding_exit_defer_window_sec")]
    pub funding_exit_defer_window_sec: i64,
    #[serde(default = "default_num_trials")]
    pub num_trials: usize,
    #[serde(default = "ConfigMap::from_defaults")]
    pub raw_config: ConfigMap,
}

fn default_timeframe() -> String {
    "4h".to_string()
}

fn default_cost_stress_mult() -> f64 {
    1.0
}

fn default_true() -> bool {
    true
}

fn default_max_open_positions() -> usize {
    6
}

fn default_min_position_hold_sec() -> i64 {
    900
}

fn default_min_entry_interval_sec() -> i64 {
    150
}

fn default_signal_exit_min_net_profit_pct() -> f64 {
    0.0025
}

fn default_max_daily_drawdown_pct() -> f64 {
    0.15
}

fn default_max_alo_chase_ticks() -> u32 {
    3
}

fn default_max_alo_chase_drift_bps() -> f64 {
    60.0
}

fn default_chase_reject_cooldown_sec() -> i64 {
    300
}

fn default_entry_ioc_max_slippage_bps() -> f64 {
    25.0
}

fn default_maker_only_rest_ttl_ms() -> i64 {
    60_000
}

fn default_funding_entry_defer_min_rate_hourly() -> f64 {
    0.0001
}

fn default_funding_entry_defer_window_sec() -> i64 {
    900
}

fn default_half_spread_bps() -> f64 {
    1.5
}

fn default_impact_coeff_bps() -> f64 {
    8.0
}

fn default_simulated_latency_ms() -> i64 {
    200
}

fn default_expected_directional_hold_hours() -> f64 {
    4.0
}

fn default_funding_exit_defer_window_sec() -> i64 {
    900
}

fn default_num_trials() -> usize {
    1
}

impl Default for BacktestConfig {
    fn default() -> Self {
        Self {
            initial_equity_usdc: 10_000.0,
            risk_tier: RiskTier::Standard,
            days: 730,
            warmup_bars: 24,
            timeframe: default_timeframe(),
            maker_fee_bps: 1.5,
            taker_fee_bps: 4.5,
            fee_tier: None,
            maker_rebate_bps: 0.0,
            maker_volume_share_pct: 0.0,
            slippage_bps: 4.0,
            cost_stress_mult: 1.0,
            stop_out_cooldown_bars: 4,
            stop_out_cooldown_override_bars: None,
            allocator: AllocatorConfig::default(),
            risk_limits: RiskLimitsConfig::default(),
            max_open_positions: 6,
            min_position_hold_sec: 900,
            min_entry_interval_sec: 150,
            profit_gate_signal_exits: false,
            signal_exit_min_net_profit_pct: 0.0025,
            max_daily_drawdown_pct: 0.15,
            max_alo_chase_ticks: 3,
            max_alo_chase_drift_bps: 60.0,
            chase_reject_cooldown_sec: 300,
            entry_ioc_max_slippage_bps: 25.0,
            wall_clock_normalize_indicators: true,
            enable_scale_in_out_rebalance: true,
            enforce_slot_spread_weight_cap: false,
            max_entries_per_bar: 0,
            maker_first_low_urgency_entries: true,
            maker_only_rest_ttl_ms: 60_000,
            funding_entry_timing_enabled: true,
            funding_entry_defer_min_rate_hourly: 0.0001,
            funding_entry_defer_window_sec: 900,
            half_spread_bps: default_half_spread_bps(),
            impact_coeff_bps: default_impact_coeff_bps(),
            simulated_latency_ms: default_simulated_latency_ms(),
            enable_queue_partial_fills: true,
            enable_funding_hold_cost_gate: true,
            expected_directional_hold_hours: default_expected_directional_hold_hours(),
            funding_exit_timing_enabled: true,
            funding_exit_defer_window_sec: default_funding_exit_defer_window_sec(),
            num_trials: default_num_trials(),
            raw_config: ConfigMap::from_defaults(),
        }
    }
}

impl BacktestConfig {
    /// Returns effective maker rebate in bps (explicit `maker_rebate_bps` if > 0 else volume-share
    /// tier schedule), attenuated by `cost_stress_mult` so cost stress strictly worsens net economics.
    pub fn effective_maker_rebate_bps(&self) -> f64 {
        let base_rebate = if self.maker_rebate_bps.is_finite() && self.maker_rebate_bps > 0.0 {
            self.maker_rebate_bps.clamp(0.0, 5.0)
        } else {
            hyperliquid_maker_rebate_bps(self.maker_volume_share_pct)
        };
        let stress_div = if self.cost_stress_mult.is_finite() && self.cost_stress_mult > 1.0 {
            self.cost_stress_mult
        } else {
            1.0
        };
        base_rebate / stress_div
    }

    /// Returns signed effective maker fee in bps (`maker_fee_bps - effective_maker_rebate_bps()`).
    /// Negative values represent a net maker cash rebate credit on resting fills.
    pub fn effective_maker_fee_bps(&self) -> f64 {
        let base = if self.maker_fee_bps.is_finite() {
            self.maker_fee_bps
        } else {
            0.0
        };
        base - self.effective_maker_rebate_bps()
    }

    /// Constructs a [`BacktestConfig`] hydrated with full v2.2.1 production seed defaults.
    pub fn production_defaults(days: usize) -> Self {
        Self::from_config_map(&ConfigMap::from_defaults(), days)
    }

    pub fn from_config_map(cfg: &ConfigMap, days: usize) -> Self {
        let allocator = AllocatorConfig::from_config_map(cfg);
        let risk_limits = RiskLimitsConfig::from_config_map(cfg);
        let cost_stress_mult = cfg
            .get_f64("backtest_cost_stress_mult", 1.0)
            .clamp(1.0, 5.0);
        let (eff_maker, eff_taker, eff_rebate) = cfg.effective_fee_rates_bps();
        let fee_tier = cfg
            .get("fee_tier")
            .and_then(|s| HyperliquidFeeTier::parse(s));
        let maker_volume_share_pct = cfg
            .get_f64("backtest_maker_volume_share_pct", 0.0)
            .clamp(0.0, 100.0);
        Self {
            initial_equity_usdc: cfg
                .get_f64("initial_paper_equity_usdc", 10_000.0)
                .max(100.0),
            risk_tier: allocator.risk_tier,
            days: days.max(5),
            warmup_bars: cfg.get_i64("backtest_warmup_bars", 24).clamp(1, 500) as usize,
            timeframe: cfg.get_str("signal_timeframe", "4h"),
            maker_fee_bps: eff_maker * cost_stress_mult,
            taker_fee_bps: eff_taker * cost_stress_mult,
            fee_tier,
            maker_rebate_bps: eff_rebate,
            maker_volume_share_pct,
            slippage_bps: 4.0 * cost_stress_mult,
            cost_stress_mult,
            stop_out_cooldown_bars: 4,
            stop_out_cooldown_override_bars: None,
            allocator,
            risk_limits,
            max_open_positions: cfg.get_usize("max_open_positions", 6).clamp(1, 100),
            min_position_hold_sec: cfg.get_i64("min_position_hold_sec", 900).clamp(0, 86_400),
            min_entry_interval_sec: cfg.get_i64("min_entry_interval_sec", 150).clamp(0, 86_400),
            profit_gate_signal_exits: cfg.get_bool("profit_gate_signal_exits", false),
            signal_exit_min_net_profit_pct: cfg
                .get_f64("signal_exit_min_net_profit_pct", 0.0025)
                .clamp(0.0, 0.50),
            max_daily_drawdown_pct: cfg
                .get_f64("max_daily_drawdown_pct", 0.15)
                .clamp(0.01, 0.95),
            max_alo_chase_ticks: cfg.get_usize("max_alo_chase_ticks", 3).clamp(1, 50) as u32,
            max_alo_chase_drift_bps: cfg
                .get_f64("max_alo_chase_drift_bps", 60.0)
                .clamp(5.0, 300.0),
            chase_reject_cooldown_sec: cfg
                .get_i64("chase_reject_cooldown_sec", 300)
                .clamp(30, 3_600),
            entry_ioc_max_slippage_bps: cfg
                .get_f64("entry_ioc_max_slippage_bps", 25.0)
                .clamp(5.0, 200.0),
            wall_clock_normalize_indicators: cfg.get_bool("wall_clock_normalize_indicators", true),
            enable_scale_in_out_rebalance: cfg.get_bool("enable_scale_in_out_rebalance", true),
            enforce_slot_spread_weight_cap: cfg.get_bool("enforce_slot_spread_weight_cap", false),
            max_entries_per_bar: cfg.get_i64("max_entries_per_bar", 0).clamp(0, 100) as usize,
            maker_first_low_urgency_entries: cfg.get_bool("maker_first_low_urgency_entries", true),
            maker_only_rest_ttl_ms: cfg
                .get_i64("maker_only_rest_ttl_ms", 60_000)
                .clamp(5_000, 600_000),
            funding_entry_timing_enabled: cfg.get_bool("funding_entry_timing_enabled", true),
            funding_entry_defer_min_rate_hourly: cfg
                .get_f64("funding_entry_defer_min_rate_hourly", 0.0001)
                .clamp(0.0, 0.05),
            funding_entry_defer_window_sec: cfg
                .get_i64("funding_entry_defer_window_sec", 900)
                .clamp(0, 3_600),
            half_spread_bps: cfg
                .get_f64("backtest_half_spread_bps", default_half_spread_bps())
                .clamp(0.0, 50.0),
            impact_coeff_bps: cfg
                .get_f64("backtest_impact_coeff_bps", default_impact_coeff_bps())
                .clamp(0.0, 100.0),
            simulated_latency_ms: cfg
                .get_i64(
                    "backtest_simulated_latency_ms",
                    default_simulated_latency_ms(),
                )
                .clamp(0, 5_000),
            enable_queue_partial_fills: cfg.get_bool("backtest_enable_queue_partial_fills", true),
            enable_funding_hold_cost_gate: cfg.get_bool("enable_funding_hold_cost_gate", true),
            expected_directional_hold_hours: cfg
                .get_f64(
                    "expected_directional_hold_hours",
                    default_expected_directional_hold_hours(),
                )
                .clamp(1.0, 168.0),
            funding_exit_timing_enabled: cfg.get_bool("funding_exit_timing_enabled", true),
            funding_exit_defer_window_sec: cfg
                .get_i64(
                    "funding_exit_defer_window_sec",
                    default_funding_exit_defer_window_sec(),
                )
                .clamp(0, 3_600),
            num_trials: cfg
                .get_usize("backtest_num_trials", default_num_trials())
                .clamp(1, 10_000),
            raw_config: cfg.clone(),
        }
    }
}

/// Per-regime simulation performance attribution breakdown (`market_regime_label`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RegimeAttribution {
    pub bars: usize,
    pub trades: usize,
    pub winning_trades: usize,
    pub win_rate_pct: f64,
    pub long_trades: usize,
    pub long_pnl_usdc: f64,
    pub short_trades: usize,
    pub short_pnl_usdc: f64,
    pub total_pnl_usdc: f64,
}

/// Per-exit-reason closed trade attribution summary (`exit_reason`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ExitReasonSummary {
    pub count: usize,
    pub wins: usize,
    pub win_rate_pct: f64,
    pub net_pnl_usdc: f64,
}

/// Per-sleeve (S1/S2/S3/S4/S5) performance, fee, and funding attribution breakdown (`v3.0`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct SleeveAttributionBreakdown {
    pub net_pnl_usdc: f64,
    pub gross_pnl_usdc: f64,
    pub fees_usdc: f64,
    pub funding_usdc: f64,
    #[serde(default)]
    pub maker_rebates_usdc: f64,
    pub trade_count: usize,
    pub winning_trades: usize,
    pub win_rate_pct: f64,
}

/// Canonical default starting equities for capacity curve scaling analysis (`v2.2`).
pub const CAPACITY_CURVE_EQUITIES_USDC: [f64; 5] =
    [10_000.0, 50_000.0, 250_000.0, 1_000_000.0, 5_000_000.0];

/// Comprehensive multi-sleeve walk-forward backtest tear sheet & performance report.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestReport {
    pub platform_version: String,
    pub risk_tier: String,
    pub leverage_multiplier: f64,
    pub initial_equity_usdc: f64,
    pub final_equity_usdc: f64,
    pub total_return_pct: f64,
    pub sharpe_ratio: f64,
    pub sortino_ratio: f64,
    pub max_drawdown_pct: f64,
    pub win_rate_pct: f64,
    pub profit_factor: f64,
    pub total_trades: usize,
    pub winning_trades: usize,
    pub losing_trades: usize,
    #[serde(default)]
    pub long_trades: usize,
    #[serde(default)]
    pub long_win_rate: f64,
    #[serde(default)]
    pub long_pnl_usdc: f64,
    #[serde(default)]
    pub short_trades: usize,
    #[serde(default)]
    pub short_win_rate: f64,
    #[serde(default)]
    pub short_pnl_usdc: f64,
    pub stop_out_count: usize,
    pub cooldown_blocks: usize,
    pub s1_attribution_usdc: f64,
    pub s2_attribution_usdc: f64,
    pub s3_attribution_usdc: f64,
    #[serde(default)]
    pub s4_attribution_usdc: f64,
    #[serde(default)]
    pub s5_attribution_usdc: f64,
    #[serde(default)]
    pub sleeve_breakdown: BTreeMap<String, SleeveAttributionBreakdown>,
    #[serde(default)]
    pub deflated_sharpe_ratio: f64,
    #[serde(default)]
    pub survivorship_bias_warning: Option<String>,
    #[serde(default)]
    pub short_window_warning: Option<String>,
    #[serde(default)]
    pub partial_fill_count: usize,
    #[serde(default)]
    pub avg_walk_cost_bps: f64,
    #[serde(default)]
    pub beta_neutralization_mode: String,
    pub total_fees_usdc: f64,
    #[serde(default)]
    pub total_maker_rebates_usdc: f64,
    pub total_funding_usdc: f64,
    pub bars_evaluated: usize,
    pub assets_evaluated: usize,
    #[serde(default)]
    pub days_evaluated: usize,
    #[serde(default)]
    pub timeframe: String,
    #[serde(default)]
    pub drawdown_halt_bars: usize,
    #[serde(default)]
    pub ruin_halted: bool,
    #[serde(default)]
    pub profit_gate_blocks: usize,
    #[serde(default)]
    pub stagnation_stop_count: usize,
    #[serde(default)]
    pub chase_abort_count: usize,
    #[serde(default)]
    pub ioc_escalations: usize,
    #[serde(default)]
    pub max_positions_blocks: usize,
    #[serde(default)]
    pub entry_interval_blocks: usize,
    #[serde(default)]
    pub regime_breakdown: BTreeMap<String, RegimeAttribution>,
    #[serde(default)]
    pub exit_reason_breakdown: BTreeMap<String, ExitReasonSummary>,
    pub equity_curve: Vec<PortfolioSnapshot>,
    pub closed_positions: Vec<PositionRecord>,
}

pub type BacktestTearSheet = BacktestReport;

/// 1x / 2x / 3x execution cost-stress suite output (`v2.2`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CostStressSuiteReport {
    pub base_1x: BacktestReport,
    pub stress_2x: BacktestReport,
    pub stress_3x: BacktestReport,
}

/// Single point on the strategy equity capacity curve (`v2.2`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapacityCurvePoint {
    pub initial_equity_usdc: f64,
    pub avg_order_depth_ratio: f64,
    pub total_return_pct: f64,
    pub sharpe_ratio: f64,
    pub net_pnl_usdc: f64,
    pub max_drawdown_pct: f64,
}

/// Head-to-head Sleeve 4 delta-neutral carry sleeve ablation report (`v2.2`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarryComparisonReport {
    pub with_carry: BacktestReport,
    pub without_carry: BacktestReport,
    pub carry_delta_sharpe: f64,
    pub carry_delta_return_pct: f64,
    pub carry_delta_max_dd_pct: f64,
}

/// Head-to-head comparison of all 3 switchable portfolio beta neutralization modes (`v2.2`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BetaModeComparisonReport {
    pub subspace_projection: BacktestReport,
    pub btc_hedge_leg: BacktestReport,
    pub beta_tilt: BacktestReport,
}

/// Single rolling walk-forward fold containing in-sample train and out-of-sample test reports.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalkForwardFoldReport {
    pub fold_index: usize,
    pub train_start_ms: i64,
    pub train_end_ms: i64,
    pub test_start_ms: i64,
    pub test_end_ms: i64,
    pub train_report: BacktestReport,
    pub test_report: BacktestReport,
}

/// Aggregated rolling walk-forward validation report across `N` out-of-sample folds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalkForwardReport {
    pub folds_requested: usize,
    pub train_days: usize,
    pub test_days: usize,
    pub folds: Vec<WalkForwardFoldReport>,
    pub oos_compounded_return_pct: f64,
    pub oos_mean_return_pct: f64,
    pub oos_mean_sharpe: f64,
    pub oos_worst_drawdown_pct: f64,
    pub oos_total_trades: usize,
    pub oos_win_rate_pct: f64,
    pub oos_profit_factor: f64,
    pub oos_long_pnl_usdc: f64,
    pub oos_short_pnl_usdc: f64,
}

/// Canonical 3x3 sensitivity grid axes (`stagnation_time_stop_hours` x `risk_per_trade_equity_pct`).
pub const SENSITIVITY_STAGNATION_HOURS: [f64; 3] = [12.0, 16.0, 24.0];
pub const SENSITIVITY_RISK_PER_TRADE_PCT: [f64; 3] = [0.015, 0.020, 0.025];

/// Single cell of the 3x3 stagnation-hours x risk-per-trade sensitivity matrix.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SensitivityGridCell {
    pub stagnation_hours: f64,
    pub risk_per_trade_pct: f64,
    pub total_return_pct: f64,
    pub sharpe_ratio: f64,
    pub sortino_ratio: f64,
    pub max_drawdown_pct: f64,
    pub win_rate_pct: f64,
    pub profit_factor: f64,
    pub total_trades: usize,
    pub stagnation_stop_count: usize,
    pub stop_out_count: usize,
    pub long_pnl_usdc: f64,
    pub short_pnl_usdc: f64,
    pub report: BacktestReport,
}

/// Complete 3x3 parameter sensitivity matrix output.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SensitivityGridReport {
    pub stagnation_hours_axis: Vec<f64>,
    pub risk_per_trade_pct_axis: Vec<f64>,
    pub cells: Vec<SensitivityGridCell>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cost_stress_multiplier_scales_fees_and_slippage() {
        let mut cfg = ConfigMap::from_defaults();
        cfg.insert("backtest_cost_stress_mult", "3.0");
        let bt = BacktestConfig::from_config_map(&cfg, 30);
        assert!((bt.maker_fee_bps - 4.5).abs() < 1e-9);
        assert!((bt.taker_fee_bps - 13.5).abs() < 1e-9);
        assert!((bt.slippage_bps - 12.0).abs() < 1e-9);
    }

    #[test]
    fn test_backtest_config_warmup_bars_from_config_map_clamping() {
        let default_cfg = BacktestConfig::from_config_map(&ConfigMap::new(), 30);
        assert_eq!(default_cfg.warmup_bars, 24);
        assert_eq!(
            default_cfg.allocator.short_bottom_guard_mode,
            aegis_signals::ShortBottomGuardMode::Disjunctive
        );
        assert!(default_cfg.enable_scale_in_out_rebalance);
        assert!(!default_cfg.enforce_slot_spread_weight_cap);
        assert_eq!(default_cfg.max_entries_per_bar, 0);
        assert!(default_cfg.maker_first_low_urgency_entries);
        assert_eq!(default_cfg.maker_only_rest_ttl_ms, 60_000);
        assert!(default_cfg.funding_entry_timing_enabled);
        assert!((default_cfg.funding_entry_defer_min_rate_hourly - 0.0001).abs() < 1e-12);
        assert_eq!(default_cfg.funding_entry_defer_window_sec, 900);

        let mut cfg = ConfigMap::new();
        cfg.insert("backtest_warmup_bars", "480");
        cfg.insert("signal_timeframe", "1h");
        cfg.insert("enable_scale_in_out_rebalance", "false");
        cfg.insert("enforce_slot_spread_weight_cap", "true");
        cfg.insert("max_entries_per_bar", "3");
        cfg.insert("maker_first_low_urgency_entries", "false");
        cfg.insert("maker_only_rest_ttl_ms", "120000");
        cfg.insert("funding_entry_timing_enabled", "false");
        cfg.insert("funding_entry_defer_min_rate_hourly", "0.00025");
        cfg.insert("funding_entry_defer_window_sec", "600");
        cfg.insert("short_bottom_guard_mode", "bear_conjunctive");
        let parsed = BacktestConfig::from_config_map(&cfg, 30);
        assert_eq!(
            parsed.allocator.short_bottom_guard_mode,
            aegis_signals::ShortBottomGuardMode::BearConjunctive
        );
        assert_eq!(parsed.warmup_bars, 480);
        assert_eq!(parsed.timeframe, "1h");
        assert!(!parsed.enable_scale_in_out_rebalance);
        assert!(parsed.enforce_slot_spread_weight_cap);
        assert_eq!(parsed.max_entries_per_bar, 3);
        assert!(!parsed.maker_first_low_urgency_entries);
        assert_eq!(parsed.maker_only_rest_ttl_ms, 120_000);
        assert!(!parsed.funding_entry_timing_enabled);
        assert!((parsed.funding_entry_defer_min_rate_hourly - 0.00025).abs() < 1e-12);
        assert_eq!(parsed.funding_entry_defer_window_sec, 600);

        cfg.insert("backtest_warmup_bars", "0");
        assert_eq!(BacktestConfig::from_config_map(&cfg, 30).warmup_bars, 1);

        cfg.insert("backtest_warmup_bars", "900");
        assert_eq!(BacktestConfig::from_config_map(&cfg, 30).warmup_bars, 500);
    }

    #[test]
    fn test_production_defaults_v22_realism_fields_and_serde_compat() {
        let def = BacktestConfig::default();
        assert_eq!(def.risk_tier, RiskTier::Standard);
        assert_eq!(def.days, 730);
        assert_eq!(def.fee_tier, None);
        assert_eq!(def.maker_rebate_bps, 0.0);
        assert_eq!(def.maker_volume_share_pct, 0.0);
        assert!(def.maker_first_low_urgency_entries);
        assert!(def.funding_entry_timing_enabled);

        let prod = BacktestConfig::production_defaults(90);
        assert_eq!(prod.days, 90);
        // v2.2.1 Standard tier & exit defaults
        assert_eq!(prod.risk_tier, RiskTier::Standard);
        assert!((prod.risk_limits.take_profit_atr_mult - 3.8).abs() < 1e-9);
        assert!((prod.risk_limits.take_profit_default_pct - 0.070).abs() < 1e-9);
        assert!((prod.risk_limits.breakeven_trigger_r - 0.80).abs() < 1e-9);
        // v3.2.0 breakeven max cap, chop profit lock, and catastrophe stop seed defaults
        assert!((prod.risk_limits.breakeven_trigger_max_pct - 0.15).abs() < 1e-9);
        assert!(!prod.risk_limits.chop_profit_lock_enabled);
        assert!((prod.risk_limits.chop_profit_lock_mfe_pct - 0.10).abs() < 1e-9);
        assert!((prod.risk_limits.chop_profit_lock_pullback_ratio - 0.40).abs() < 1e-9);
        assert!((prod.risk_limits.chop_profit_lock_min_floor_pct - 0.02).abs() < 1e-9);
        assert!(!prod.risk_limits.signal_first_catastrophe_stop_enabled);
        assert!((prod.risk_limits.catastrophe_stop_pct - 0.30).abs() < 1e-9);
        // v2.2 production seed defaults hydrated
        assert!((prod.half_spread_bps - 1.5).abs() < 1e-9);
        assert!((prod.impact_coeff_bps - 8.0).abs() < 1e-9);
        assert_eq!(prod.simulated_latency_ms, 200);
        assert!(prod.enable_queue_partial_fills);
        assert!(prod.enable_funding_hold_cost_gate);
        assert!((prod.expected_directional_hold_hours - 4.0).abs() < 1e-9);
        assert!(prod.funding_exit_timing_enabled);
        assert_eq!(prod.funding_exit_defer_window_sec, 900);
        assert_eq!(prod.num_trials, 1);
        assert!(prod.maker_first_low_urgency_entries);
        assert!(prod.funding_entry_timing_enabled);
        assert!(prod.allocator.enable_beta_neutralization);
        assert_eq!(
            prod.allocator.beta_neutralization_mode,
            aegis_signals::BetaNeutralizationMode::SubspaceProjection
        );

        // Custom clamping checks
        let mut custom = ConfigMap::new();
        custom.insert("backtest_half_spread_bps", "999.0");
        custom.insert("backtest_impact_coeff_bps", "-5.0");
        custom.insert("backtest_simulated_latency_ms", "99999");
        custom.insert("backtest_enable_queue_partial_fills", "false");
        custom.insert("enable_funding_hold_cost_gate", "false");
        custom.insert("expected_directional_hold_hours", "0.25");
        custom.insert("funding_exit_timing_enabled", "false");
        custom.insert("funding_exit_defer_window_sec", "9999");
        custom.insert("backtest_num_trials", "25");
        let parsed = BacktestConfig::from_config_map(&custom, 30);
        assert!((parsed.half_spread_bps - 50.0).abs() < 1e-9);
        assert!((parsed.impact_coeff_bps - 0.0).abs() < 1e-9);
        assert_eq!(parsed.simulated_latency_ms, 5_000);
        assert!(!parsed.enable_queue_partial_fills);
        assert!(!parsed.enable_funding_hold_cost_gate);
        assert!((parsed.expected_directional_hold_hours - 1.0).abs() < 1e-9);
        assert!(!parsed.funding_exit_timing_enabled);
        assert_eq!(parsed.funding_exit_defer_window_sec, 3_600);
        assert_eq!(parsed.num_trials, 25);

        // Serde backward compatibility when v2.2 fields are omitted from persisted JSON
        let mut val = serde_json::to_value(&prod).unwrap();
        let obj = val.as_object_mut().unwrap();
        for k in [
            "half_spread_bps",
            "impact_coeff_bps",
            "simulated_latency_ms",
            "enable_queue_partial_fills",
            "enable_funding_hold_cost_gate",
            "expected_directional_hold_hours",
            "funding_exit_timing_enabled",
            "funding_exit_defer_window_sec",
            "num_trials",
        ] {
            obj.remove(k);
        }
        let roundtripped: BacktestConfig = serde_json::from_value(val).unwrap();
        assert!((roundtripped.half_spread_bps - 1.5).abs() < 1e-9);
        assert!((roundtripped.impact_coeff_bps - 8.0).abs() < 1e-9);
        assert_eq!(roundtripped.simulated_latency_ms, 200);
        assert!(roundtripped.enable_queue_partial_fills);
        assert!(roundtripped.enable_funding_hold_cost_gate);
        assert!((roundtripped.expected_directional_hold_hours - 4.0).abs() < 1e-9);
        assert!(roundtripped.funding_exit_timing_enabled);
        assert_eq!(roundtripped.funding_exit_defer_window_sec, 900);
        assert_eq!(roundtripped.num_trials, 1);
    }

    #[test]
    fn test_fee_tier_and_maker_rebate_hydration_and_stress_attenuation() {
        let mut cfg = ConfigMap::from_defaults();
        cfg.insert("fee_tier", "platinum");
        cfg.insert("maker_fee_bps", "0.0");
        cfg.insert("taker_fee_bps", "2.8");
        cfg.insert("backtest_maker_volume_share_pct", "3.0");
        let bt1 = BacktestConfig::from_config_map(&cfg, 365);
        assert_eq!(bt1.fee_tier, Some(HyperliquidFeeTier::Platinum));
        assert!((bt1.maker_fee_bps - 0.0).abs() < 1e-9);
        assert!((bt1.taker_fee_bps - 2.8).abs() < 1e-9);
        assert!((bt1.maker_volume_share_pct - 3.0).abs() < 1e-9);
        assert!((bt1.maker_rebate_bps - 0.3).abs() < 1e-9);
        assert!((bt1.effective_maker_rebate_bps() - 0.3).abs() < 1e-9);
        assert!((bt1.effective_maker_fee_bps() - (-0.3)).abs() < 1e-9);

        // Under 2x and 3x stress, stored maker_rebate_bps remains un-stressed base while
        // effective_maker_rebate_bps() is divided by cost_stress_mult.
        cfg.insert("backtest_cost_stress_mult", "2.0");
        let bt2 = BacktestConfig::from_config_map(&cfg, 365);
        assert!((bt2.maker_rebate_bps - 0.3).abs() < 1e-9);
        assert!((bt2.taker_fee_bps - 5.6).abs() < 1e-9);
        assert!((bt2.effective_maker_rebate_bps() - 0.15).abs() < 1e-9);
        assert!((bt2.effective_maker_fee_bps() - (-0.15)).abs() < 1e-9);

        cfg.insert("backtest_cost_stress_mult", "3.0");
        let bt3 = BacktestConfig::from_config_map(&cfg, 365);
        assert!((bt3.effective_maker_rebate_bps() - 0.10).abs() < 1e-9);
        assert!((bt3.effective_maker_fee_bps() - (-0.10)).abs() < 1e-9);

        // Volume-share fallback works directly when maker_rebate_bps is 0.0
        let bt_share = BacktestConfig {
            maker_fee_bps: 1.5,
            maker_rebate_bps: 0.0,
            maker_volume_share_pct: 1.5,
            cost_stress_mult: 2.0,
            ..BacktestConfig::default()
        };
        assert!((bt_share.effective_maker_rebate_bps() - 0.1).abs() < 1e-9);
        assert!((bt_share.effective_maker_fee_bps() - 1.4).abs() < 1e-9);
    }
}
