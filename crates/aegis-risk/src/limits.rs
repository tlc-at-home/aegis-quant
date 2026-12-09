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
}

fn default_breakeven_trigger_r() -> f64 {
    0.40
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
    0.02
}

fn default_max_portfolio_heat_pct() -> f64 {
    0.12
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
    300
}

impl Default for RiskLimitsConfig {
    fn default() -> Self {
        Self {
            risk_tier: RiskTier::Extreme,
            target_leverage_multiplier: 1.85,
            max_gross_leverage_x: 2.50,
            max_single_asset_weight: 0.25,
            min_rebalance_delta_weight: 0.025,
            min_order_notional_usdc: 12.0,
            protective_stop_atr_mult: 2.2,
            protective_stop_default_pct: 0.04,
            take_profit_atr_mult: 2.8,
            take_profit_default_pct: 0.055,
            stop_out_cooldown_sec: 1800,
            maker_fee_bps: 1.5,
            taker_fee_bps: 4.5,
            breakeven_trigger_r: 0.40,
            breakeven_lock_r: 0.05,
            stagnation_time_stop_hours: 12.0,
            stagnation_min_mfe_r: 0.35,
            risk_per_trade_equity_pct: 0.01,
            max_portfolio_heat_pct: 0.12,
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
            chop_exit_cooldown_sec: 300,
            allow_sub_1r_tp: false,
        }
    }
}

impl RiskLimitsConfig {
    pub fn from_config_map(cfg: &ConfigMap) -> Self {
        let risk_tier = cfg.risk_tier();
        let target_leverage_multiplier = cfg.target_leverage_multiplier();
        let default_max_weight =
            risk_tier.default_max_single_asset_weight(Some(target_leverage_multiplier));
        let default_risk_pct =
            risk_tier.default_risk_per_trade_equity_pct(Some(target_leverage_multiplier));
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
            take_profit_atr_mult: cfg.get_f64("take_profit_atr_mult", 2.8).clamp(1.0, 20.0),
            take_profit_default_pct: cfg
                .get_f64("take_profit_default_pct", 0.055)
                .clamp(0.01, 0.80),
            stop_out_cooldown_sec: cfg.get_i64("stop_out_cooldown_sec", 1800).max(60),
            maker_fee_bps: cfg.get_f64("maker_fee_bps", 1.5).max(0.0),
            taker_fee_bps: cfg.get_f64("taker_fee_bps", 4.5).max(0.0),
            breakeven_trigger_r: cfg.get_f64("breakeven_trigger_r", 0.40).clamp(0.15, 1.50),
            breakeven_lock_r: cfg.get_f64("breakeven_lock_r", 0.05).clamp(0.0, 0.50),
            stagnation_time_stop_hours: cfg
                .get_f64("stagnation_time_stop_hours", 12.0)
                .clamp(0.0, 168.0),
            stagnation_min_mfe_r: cfg.get_f64("stagnation_min_mfe_r", 0.35).clamp(0.05, 2.0),
            risk_per_trade_equity_pct: cfg
                .get_f64("risk_per_trade_equity_pct", default_risk_pct)
                .clamp(0.0, 0.05),
            max_portfolio_heat_pct: cfg
                .get_f64("max_portfolio_heat_pct", 0.12)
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
                .clamp(0.0, 0.15),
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
        }
    }

    /// Returns a cloned [`RiskLimitsConfig`] scoped to `CHOP_CARRY_RV_PAIR` legs:
    /// fixed fractional SL (`chop_sl_pct`), sub-1R TP (`chop_tp_pct`), and `chop_max_hold_hours`.
    pub fn for_chop_carry_rv(&self) -> Self {
        let sl_pct = if self.chop_sl_pct.is_finite() {
            self.chop_sl_pct.clamp(0.006, 0.15)
        } else {
            0.026
        };
        let tp_pct = if self.chop_tp_pct.is_finite() {
            self.chop_tp_pct.clamp(0.004, 0.10)
        } else {
            0.020
        };
        let hold_hours = if self.chop_max_hold_hours.is_finite() {
            self.chop_max_hold_hours.clamp(1.0, 72.0)
        } else {
            18.0
        };
        Self {
            allow_sub_1r_tp: true,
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
        assert!((defaults.max_single_asset_weight - 0.25).abs() < 1e-9);
        assert!((defaults.protective_stop_atr_mult - 2.2).abs() < 1e-9);
        assert!((defaults.protective_stop_default_pct - 0.04).abs() < 1e-9);
        assert!((defaults.take_profit_atr_mult - 2.8).abs() < 1e-9);
        assert!((defaults.take_profit_default_pct - 0.055).abs() < 1e-9);
        assert!((defaults.breakeven_trigger_r - 0.40).abs() < 1e-9);
        assert!((defaults.breakeven_lock_r - 0.05).abs() < 1e-9);
        assert!((defaults.stagnation_time_stop_hours - 12.0).abs() < 1e-9);
        assert!((defaults.stagnation_min_mfe_r - 0.35).abs() < 1e-9);
        assert!((defaults.risk_per_trade_equity_pct - 0.01).abs() < 1e-9);
        assert!((defaults.max_portfolio_heat_pct - 0.12).abs() < 1e-9);
        assert!((defaults.min_equity_halt_usdc - 50.0).abs() < 1e-9);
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
        assert_eq!(defaults.chop_exit_cooldown_sec, 300);
        assert!(!defaults.allow_sub_1r_tp);

        let empty_cfg = ConfigMap::new();
        let from_empty = RiskLimitsConfig::from_config_map(&empty_cfg);
        assert!((from_empty.max_single_asset_weight - 0.25).abs() < 1e-9);
        assert!((from_empty.risk_per_trade_equity_pct - 0.01).abs() < 1e-9);
        assert!((from_empty.stagnation_time_stop_hours - 12.0).abs() < 1e-9);
        assert!((from_empty.max_portfolio_heat_pct - 0.12).abs() < 1e-9);
        assert!((from_empty.take_profit_atr_mult - 2.8).abs() < 1e-9);
        assert!((from_empty.take_profit_default_pct - 0.055).abs() < 1e-9);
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
        assert!((clamped_stagnation.breakeven_trigger_max_pct - 0.15).abs() < 1e-9);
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
}
