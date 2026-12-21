//! Rich HTML Telegram Card Templates (`parse_mode = "HTML"`) for Aegis Quant v3.1.2 (`aegis-alerts::formatter`).
//!
//! Mobile-friendly Telegram HTML cards with `<= 34`-char `<pre>` tables, local timestamps
//! (`YYYY-MM-DD HH:MM:SS`), instance context badges, 5-sleeve attribution, and Discord markdown conversion.

use aegis_core::{
    compute_position_pnl_pct, is_hip3_tradfi_coin, normalize_hyperliquid_symbol, now_ms,
    parse_alert_timezone_offset, ConfigMap, HeldAssetView, OrderSide, OrderedAssetView,
    PortfolioSnapshot, RiskTier, PLATFORM_VERSION,
};
use chrono::{DateTime, FixedOffset, Utc};
use serde::{Deserialize, Serialize};

pub const TELEGRAM_MAX_MESSAGE_CHARS: usize = 4096;
pub const DISCORD_MAX_MESSAGE_CHARS: usize = 2000;
pub const DEFAULT_ALERT_TZ_OFFSET_SECS: i32 = 36_000;
pub const PRE_BLOCK_MAX_LINE_CHARS: usize = 34;

const CARD_DIVIDER: &str = "━━━━━━━━━━━━━━━━━━━━━━";
const MAX_INSTANCE_LABEL_CHARS: usize = 32;

#[inline]
fn clean_finite(val: f64) -> f64 {
    if val.is_finite() {
        val
    } else {
        0.0
    }
}

fn format_price_usd(px: f64) -> String {
    let clean = clean_finite(px);
    if clean > 0.0 && clean < 1.0 {
        format!("${clean:.6}")
    } else {
        format!("${clean:.4}")
    }
}

fn format_qty(qty: f64) -> String {
    let clean = clean_finite(qty);
    if clean.abs() > 0.0 && clean.abs() < 1.0 {
        format!("{clean:.4}")
    } else {
        format!("{clean:.2}")
    }
}

/// Escapes dynamic text for safe inclusion inside Telegram `parse_mode = "HTML"` tags.
pub fn escape_html(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 8);
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Formats a floating-point USDC value with thousands commas and `decimals` places (e.g. `2,671.63`).
pub fn format_number_commas(val: f64, decimals: usize) -> String {
    let clean = if val.is_finite() { val } else { 0.0 };
    let sign = if clean < 0.0 { "-" } else { "" };
    let abs_val = clean.abs();
    let formatted = format!("{abs_val:.decimals$}");
    let mut parts = formatted.splitn(2, '.');
    let int_part = parts.next().unwrap_or("0");
    let dec_part = parts.next();

    let mut int_with_commas = String::with_capacity(int_part.len() + 4);
    let len = int_part.len();
    for (i, ch) in int_part.chars().enumerate() {
        if i > 0 && (len - i) % 3 == 0 {
            int_with_commas.push(',');
        }
        int_with_commas.push(ch);
    }

    match dec_part {
        Some(d) if decimals > 0 => format!("{sign}{int_with_commas}.{d}"),
        _ => format!("{sign}{int_with_commas}"),
    }
}

/// Formats a USDC amount as `$2,671.63`.
pub fn format_usdc(val: f64) -> String {
    let clean = if val.is_finite() { val } else { 0.0 };
    if clean < 0.0 {
        format!("-${}", format_number_commas(clean.abs(), 2))
    } else {
        format!("${}", format_number_commas(clean, 2))
    }
}

/// Formats a signed USDC PnL amount as `+$142.80` or `-$38.50`.
pub fn format_signed_usdc(val: f64) -> String {
    let clean = if val.is_finite() { val } else { 0.0 };
    if clean > 1e-9 {
        format!("+${}", format_number_commas(clean, 2))
    } else if clean < -1e-9 {
        format!("-${}", format_number_commas(clean.abs(), 2))
    } else {
        "$0.00".to_string()
    }
}

/// Formats a sleeve weight fraction (e.g. `0.112` -> `+11.2%`, `0.0` -> `0.0%`).
pub fn format_sleeve_pct(weight: f64) -> String {
    let pct = if weight.is_finite() {
        weight * 100.0
    } else {
        0.0
    };
    if pct.abs() < 0.05 {
        "0.0%".to_string()
    } else if pct > 0.0 {
        format!("+{pct:.1}%")
    } else {
        format!("{pct:.1}%")
    }
}

/// Formats the side badge with directional arrow (`LONG 📈` or `SHORT 📉`).
pub fn format_side_badge(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Long => "LONG 📈",
        OrderSide::Short => "SHORT 📉",
    }
}

/// Formats a millisecond epoch timestamp in local time (`YYYY-MM-DD HH:MM:SS` ONLY, no timezone suffix).
pub fn format_ms_local(ts_ms: i64, tz_offset_secs: i32) -> String {
    let safe_ms = if ts_ms > 0 { ts_ms } else { 0 };
    let clamped_offset = tz_offset_secs.clamp(-43_200, 50_400);
    let offset = FixedOffset::east_opt(clamped_offset)
        .unwrap_or_else(|| FixedOffset::east_opt(0).expect("UTC offset 0 is valid"));
    DateTime::from_timestamp_millis(safe_ms)
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
        .with_timezone(&offset)
        .format("%Y-%m-%d %H:%M:%S")
        .to_string()
}

/// Resolves human-readable hold duration (e.g. `45s`, `14m 20s`, `3h 15m`, `2d 4h`).
pub fn format_hold_duration(duration_ms: i64) -> String {
    if duration_ms <= 0 {
        return "0s".to_string();
    }
    let total_secs = duration_ms / 1000;
    if total_secs < 60 {
        return format!("{total_secs}s");
    }
    let total_mins = total_secs / 60;
    let rem_secs = total_secs % 60;
    if total_mins < 60 {
        return if rem_secs == 0 {
            format!("{total_mins}m")
        } else {
            format!("{total_mins}m {rem_secs}s")
        };
    }
    let total_hours = total_mins / 60;
    let rem_mins = total_mins % 60;
    if total_hours < 24 {
        return if rem_mins == 0 {
            format!("{total_hours}h")
        } else {
            format!("{total_hours}h {rem_mins}m")
        };
    }
    let days = total_hours / 24;
    let rem_hours = total_hours % 24;
    if rem_hours == 0 {
        format!("{days}d")
    } else {
        format!("{days}d {rem_hours}h")
    }
}

/// Runtime instance and timezone context attached to formatted alerts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AlertContext {
    pub instance_badge: String,
    pub tz_offset_secs: i32,
}

impl Default for AlertContext {
    fn default() -> Self {
        Self {
            instance_badge: "PAPER".to_string(),
            tz_offset_secs: DEFAULT_ALERT_TZ_OFFSET_SECS,
        }
    }
}

impl AlertContext {
    /// Derives instance badge (`PAPER`, `TESTNET`, `LIVE`, optionally `·{label}`) and local timezone offset.
    pub fn from_config(cfg: &ConfigMap) -> Self {
        let mode = cfg.execution_mode().as_str();
        let raw_label = cfg.get_str("alert_instance_label", "");
        let clean_label: String = raw_label
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_INSTANCE_LABEL_CHARS)
            .collect();
        let trimmed_label = clean_label.trim();
        let instance_badge = if trimmed_label.is_empty() {
            mode.to_string()
        } else {
            format!("{mode}·{trimmed_label}")
        };
        let tz_offset_secs =
            parse_alert_timezone_offset(&cfg.get_str("alert_timezone_offset", "+10:00"))
                .unwrap_or(DEFAULT_ALERT_TZ_OFFSET_SECS);
        Self {
            instance_badge,
            tz_offset_secs,
        }
    }
}

fn resolve_ctx(ctx: Option<&AlertContext>) -> AlertContext {
    ctx.cloned().unwrap_or_default()
}

fn resolve_ts_local(ts_ms: i64, ctx: &AlertContext) -> String {
    let eff_ms = if ts_ms > 0 { ts_ms } else { now_ms() };
    format_ms_local(eff_ms, ctx.tz_offset_secs)
}

/// Clamps a single `<pre>` line to at most `max_chars` without splitting HTML entities (`&...;`).
fn clamp_pre_line(raw_line: &str, max_chars: usize) -> String {
    if raw_line.chars().count() <= max_chars {
        return raw_line.to_string();
    }
    if max_chars == 0 {
        return String::new();
    }
    let budget = max_chars.saturating_sub(1);
    let mut in_entity = false;
    let mut cut_byte = 0usize;
    let mut last_safe_byte = 0usize;
    for (chars_seen, (idx, ch)) in raw_line.char_indices().enumerate() {
        if chars_seen >= budget {
            break;
        }
        if ch == '&' {
            in_entity = true;
        } else if in_entity && (ch == ';' || ch.is_whitespace()) {
            in_entity = false;
        }
        let next_idx = idx + ch.len_utf8();
        if !in_entity {
            cut_byte = next_idx;
            last_safe_byte = next_idx;
        }
    }
    let final_byte = if in_entity { last_safe_byte } else { cut_byte };
    let mut out = raw_line[..final_byte].to_string();
    out.push('…');
    out
}

fn pre_kv(label: &str, value: &str) -> String {
    let line = format!("{label:<9}: {value}");
    clamp_pre_line(&line, PRE_BLOCK_MAX_LINE_CHARS)
}

fn render_pre_block(lines: &[String]) -> String {
    let clamped: Vec<String> = lines
        .iter()
        .map(|l| clamp_pre_line(l, PRE_BLOCK_MAX_LINE_CHARS))
        .collect();
    format!("<pre>\n{}\n</pre>", clamped.join("\n"))
}

/// Resolves 5-sleeve weights `(s1, s2, s3, s4, s5)`, moving legacy `s3` onto `s5` when
/// `is_hip3_tradfi_coin(coin_or_symbol)` and `s4.abs() <= 1e-8`.
pub fn resolve_five_sleeve_weights(
    coin_or_symbol: &str,
    s1: f64,
    s2: f64,
    s3: f64,
    s4: f64,
    s5_explicit: f64,
) -> (f64, f64, f64, f64, f64) {
    let w1 = clean_finite(s1);
    let w2 = clean_finite(s2);
    let mut w3 = clean_finite(s3);
    let w4 = clean_finite(s4);
    let mut w5 = clean_finite(s5_explicit);

    if is_hip3_tradfi_coin(coin_or_symbol) && w4.abs() <= 1e-8 && w3.abs() > 1e-8 {
        if w5.abs() <= 1e-8 {
            w5 = w3;
        }
        w3 = 0.0;
    }

    (w1, w2, w3, w4, w5)
}

/// Returns the dominant active sleeve tag (`S5 TradFi`, `S4 Carry Pairs`, `S1 Carry`, `S2 Trend`,
/// `S3 Event`, or `None`).
pub fn primary_sleeve_tag(
    coin_or_symbol: &str,
    s1: f64,
    s2: f64,
    s3: f64,
    s4: f64,
    s5_explicit: f64,
) -> &'static str {
    let (w1, w2, w3, w4, w5) =
        resolve_five_sleeve_weights(coin_or_symbol, s1, s2, s3, s4, s5_explicit);
    let candidates = [
        ("S5 TradFi", w5.abs()),
        ("S4 Carry Pairs", w4.abs()),
        ("S1 Carry", w1.abs()),
        ("S2 Trend", w2.abs()),
        ("S3 Event", w3.abs()),
    ];
    let mut best_tag = "None";
    let mut best_abs = 1e-8_f64;
    for (tag, mag) in candidates {
        if mag > best_abs {
            best_abs = mag;
            best_tag = tag;
        }
    }
    best_tag
}

/// Formats active non-zero sleeves as inline `<code>` tags joined by ` · `, or `<code>None</code>`.
pub fn format_active_sleeves_html(
    coin_or_symbol: &str,
    s1: f64,
    s2: f64,
    s3: f64,
    s4: f64,
    s5_explicit: f64,
) -> String {
    let (w1, w2, w3, w4, w5) =
        resolve_five_sleeve_weights(coin_or_symbol, s1, s2, s3, s4, s5_explicit);
    let sleeves = [
        ("S1 Carry", w1),
        ("S2 Trend", w2),
        ("S3 Event", w3),
        ("S4 Carry Pairs", w4),
        ("S5 TradFi", w5),
    ];
    let parts: Vec<String> = sleeves
        .into_iter()
        .filter(|(_, w)| w.abs() > 1e-8)
        .map(|(label, w)| format!("<code>{label} {}</code>", format_sleeve_pct(w)))
        .collect();
    if parts.is_empty() {
        "<code>None</code>".to_string()
    } else {
        parts.join(" · ")
    }
}

/// Extracts canonical `(symbol, coin)` for display (e.g. `("SOL-USDC", "SOL")`).
fn canonical_symbol_and_coin(raw_symbol: &str) -> (String, String) {
    normalize_hyperliquid_symbol(raw_symbol)
        .unwrap_or_else(|_| (raw_symbol.trim().to_string(), raw_symbol.trim().to_string()))
}

// ============================================================================
// 1. ORDER FILLED (OPEN) CARD TEMPLATE
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderFilledOpenAlert {
    pub symbol: String,
    pub side: OrderSide,
    pub risk_tier: RiskTier,
    pub leverage_multiplier: Option<f64>,
    pub trigger: String,
    pub fill_price: f64,
    pub filled_qty: f64,
    pub committed_notional_usdc: f64,
    pub total_equity_usdc: f64,
    pub available_cash_usdc: f64,
    pub protective_stop_px: f64,
    #[serde(default)]
    pub take_profit_px: f64,
    pub s1_weight: f64,
    pub s2_weight: f64,
    pub s3_weight: f64,
    pub timestamp_ms: i64,
    #[serde(default)]
    pub position_id: Option<i64>,
    #[serde(default)]
    pub s4_weight: f64,
    #[serde(default)]
    pub s5_weight: f64,
    #[serde(default)]
    pub ctx: Option<AlertContext>,
}

impl Default for OrderFilledOpenAlert {
    fn default() -> Self {
        Self {
            symbol: String::new(),
            side: OrderSide::Long,
            risk_tier: RiskTier::Standard,
            leverage_multiplier: None,
            trigger: String::new(),
            fill_price: 0.0,
            filled_qty: 0.0,
            committed_notional_usdc: 0.0,
            total_equity_usdc: 0.0,
            available_cash_usdc: 0.0,
            protective_stop_px: 0.0,
            take_profit_px: 0.0,
            s1_weight: 0.0,
            s2_weight: 0.0,
            s3_weight: 0.0,
            timestamp_ms: 0,
            position_id: None,
            s4_weight: 0.0,
            s5_weight: 0.0,
            ctx: None,
        }
    }
}

impl OrderFilledOpenAlert {
    /// Builds an `OrderFilledOpenAlert` directly from a `HeldAssetView` and `PortfolioSnapshot`.
    pub fn from_held_view(
        held: &HeldAssetView,
        snap: &PortfolioSnapshot,
        trigger: Option<&str>,
    ) -> Self {
        let tier = RiskTier::parse(&snap.risk_tier);
        let side = match OrderSide::parse(&held.side) {
            Ok(s) => s,
            Err(err) => {
                tracing::error!(
                    symbol = %held.symbol,
                    side = %held.side,
                    error = %err,
                    "Invalid OrderSide in OrderFilledOpenAlert::from_held_view"
                );
                OrderSide::Long
            }
        };
        let (w1, w2, w3, w4, w5) = resolve_five_sleeve_weights(
            &held.symbol,
            held.s1_weight_contrib,
            held.s2_weight_contrib,
            held.s3_weight_contrib,
            held.s4_weight_contrib,
            0.0,
        );
        Self {
            symbol: held.symbol.clone(),
            side,
            risk_tier: tier,
            leverage_multiplier: Some(snap.leverage_multiplier),
            trigger: trigger.unwrap_or("MULTI_SLEEVE_ALLOCATION").to_string(),
            fill_price: held.entry_price,
            filled_qty: held.quantity,
            committed_notional_usdc: held.committed_notional_usdc,
            total_equity_usdc: snap.total_equity_usdc,
            available_cash_usdc: snap.available_cash_usdc,
            protective_stop_px: held.protective_stop_px,
            take_profit_px: held.take_profit_px,
            s1_weight: w1,
            s2_weight: w2,
            s3_weight: w3,
            timestamp_ms: if held.updated_at_ms > 0 {
                held.updated_at_ms
            } else {
                now_ms()
            },
            position_id: (held.position_id > 0).then_some(held.position_id),
            s4_weight: w4,
            s5_weight: w5,
            ctx: None,
        }
    }
}

/// Formats the Component 5 `ORDER FILLED (OPEN)` HTML Telegram card.
pub fn format_order_filled_open_html(alert: &OrderFilledOpenAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let (symbol, coin) = canonical_symbol_and_coin(&alert.symbol);
    let safe_symbol = escape_html(&symbol);
    let safe_coin = escape_html(&coin);
    let side_badge = format_side_badge(alert.side);
    let tier_badge = escape_html(&alert.risk_tier.display_badge(alert.leverage_multiplier));
    let safe_trigger = escape_html(if alert.trigger.trim().is_empty() {
        "MULTI_SLEEVE_ALLOCATION"
    } else {
        alert.trigger.trim()
    });

    let fill_px = clean_finite(alert.fill_price);
    let stop_px = clean_finite(alert.protective_stop_px);
    let tp_px = clean_finite(alert.take_profit_px);
    let eq = if alert.total_equity_usdc.is_finite() && alert.total_equity_usdc > 0.0 {
        alert.total_equity_usdc
    } else {
        (clean_finite(alert.committed_notional_usdc) + clean_finite(alert.available_cash_usdc))
            .max(1.0)
    };
    let eq_pct = (clean_finite(alert.committed_notional_usdc) / eq) * 100.0;

    let stop_dist_pct = if fill_px > 0.0 && stop_px > 0.0 {
        match alert.side {
            OrderSide::Long => ((stop_px - fill_px) / fill_px) * 100.0,
            OrderSide::Short => ((fill_px - stop_px) / fill_px) * 100.0,
        }
    } else {
        -4.00
    };

    let mut pre_lines = vec![
        pre_kv("Fill", &format_price_usd(fill_px)),
        pre_kv(
            "Qty",
            &format!("{} {safe_coin}", format_qty(alert.filled_qty)),
        ),
        pre_kv(
            "Notional",
            &format!(
                "{} ({eq_pct:.1}%)",
                format_usdc(alert.committed_notional_usdc)
            ),
        ),
        pre_kv("Free Cash", &format_usdc(alert.available_cash_usdc)),
        pre_kv(
            "Stop",
            &format!("{} ({stop_dist_pct:+.2}%)", format_price_usd(stop_px)),
        ),
    ];
    if fill_px > 0.0 && tp_px > 0.0 {
        let tp_dist_pct = match alert.side {
            OrderSide::Long => ((tp_px - fill_px) / fill_px) * 100.0,
            OrderSide::Short => ((fill_px - tp_px) / fill_px) * 100.0,
        };
        pre_lines.push(pre_kv(
            "Target",
            &format!("{} ({tp_dist_pct:+.2}%)", format_price_usd(tp_px)),
        ));
    }

    let pos_line = match alert.position_id.filter(|&id| id > 0) {
        Some(pid) => format!("<b>Pos ID:</b> <code>#{pid}</code>  |  "),
        None => String::new(),
    };
    let sleeves_html = format_active_sleeves_html(
        &symbol,
        alert.s1_weight,
        alert.s2_weight,
        alert.s3_weight,
        alert.s4_weight,
        alert.s5_weight,
    );
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "🟢 <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>ORDER FILLED (OPEN)</b>\n\
{CARD_DIVIDER}\n\
<b>Asset:</b> <code>{safe_symbol}</code>  |  <b>Side:</b> <code>{side_badge}</code>\n\
{pos_line}<b>Tier:</b> <code>{tier_badge}</code>\n\
<b>Trigger:</b> <code>{safe_trigger}</code>\n\
{}\n\
<b>Sleeves:</b> {sleeves_html}\n\
⏱ <i>{ts_str} · 1s Priority Watch</i>",
        render_pre_block(&pre_lines)
    )
}

// ============================================================================
// 2. WORKING ORDER (RESERVED) CARD TEMPLATE
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkingOrderPlacedAlert {
    pub symbol: String,
    pub side: OrderSide,
    pub risk_tier: RiskTier,
    pub leverage_multiplier: Option<f64>,
    pub fsm_state: String,
    pub limit_price: f64,
    pub requested_qty: f64,
    pub reserved_margin_usdc: f64,
    pub available_cash_usdc: f64,
    pub distance_from_mid_bps: f64,
    pub s1_weight: f64,
    pub s2_weight: f64,
    pub s3_weight: f64,
    pub timestamp_ms: i64,
    #[serde(default)]
    pub position_id: Option<i64>,
    #[serde(default)]
    pub s4_weight: f64,
    #[serde(default)]
    pub s5_weight: f64,
    #[serde(default)]
    pub ctx: Option<AlertContext>,
}

impl Default for WorkingOrderPlacedAlert {
    fn default() -> Self {
        Self {
            symbol: String::new(),
            side: OrderSide::Long,
            risk_tier: RiskTier::Standard,
            leverage_multiplier: None,
            fsm_state: String::new(),
            limit_price: 0.0,
            requested_qty: 0.0,
            reserved_margin_usdc: 0.0,
            available_cash_usdc: 0.0,
            distance_from_mid_bps: 0.0,
            s1_weight: 0.0,
            s2_weight: 0.0,
            s3_weight: 0.0,
            timestamp_ms: 0,
            position_id: None,
            s4_weight: 0.0,
            s5_weight: 0.0,
            ctx: None,
        }
    }
}

impl WorkingOrderPlacedAlert {
    /// Builds a `WorkingOrderPlacedAlert` directly from an `OrderedAssetView` and `PortfolioSnapshot`.
    pub fn from_ordered_view(order: &OrderedAssetView, snap: &PortfolioSnapshot) -> Self {
        let tier = RiskTier::parse(&snap.risk_tier);
        let side = match OrderSide::parse(&order.side) {
            Ok(s) => s,
            Err(err) => {
                tracing::error!(
                    symbol = %order.symbol,
                    side = %order.side,
                    error = %err,
                    "Invalid OrderSide in WorkingOrderPlacedAlert::from_ordered_view"
                );
                OrderSide::Long
            }
        };
        let (w1, w2, w3, w4, w5) = resolve_five_sleeve_weights(
            &order.symbol,
            order.s1_weight_contrib,
            order.s2_weight_contrib,
            order.s3_weight_contrib,
            order.s4_weight_contrib,
            0.0,
        );
        Self {
            symbol: order.symbol.clone(),
            side,
            risk_tier: tier,
            leverage_multiplier: Some(snap.leverage_multiplier),
            fsm_state: order.fsm_state.clone(),
            limit_price: order.limit_price,
            requested_qty: order.requested_quantity,
            reserved_margin_usdc: order.reserved_margin_usdc,
            available_cash_usdc: snap.available_cash_usdc,
            distance_from_mid_bps: order.distance_from_mid_bps,
            s1_weight: w1,
            s2_weight: w2,
            s3_weight: w3,
            timestamp_ms: if order.updated_at_ms > 0 {
                order.updated_at_ms
            } else {
                now_ms()
            },
            position_id: (order.position_id > 0).then_some(order.position_id),
            s4_weight: w4,
            s5_weight: w5,
            ctx: None,
        }
    }
}

/// Formats the `WORKING ORDER (RESERVED)` HTML Telegram card.
pub fn format_working_order_placed_html(alert: &WorkingOrderPlacedAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let (symbol, coin) = canonical_symbol_and_coin(&alert.symbol);
    let safe_symbol = escape_html(&symbol);
    let safe_coin = escape_html(&coin);
    let side_badge = format_side_badge(alert.side);
    let tier_badge = escape_html(&alert.risk_tier.display_badge(alert.leverage_multiplier));
    let safe_fsm = escape_html(if alert.fsm_state.trim().is_empty() {
        "WORKING_ALO"
    } else {
        alert.fsm_state.trim()
    });
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    let pre_lines = vec![
        pre_kv("Limit", &format_price_usd(alert.limit_price)),
        pre_kv(
            "Qty",
            &format!("{} {safe_coin}", format_qty(alert.requested_qty)),
        ),
        pre_kv("Reserved", &format_usdc(alert.reserved_margin_usdc)),
        pre_kv("Free Cash", &format_usdc(alert.available_cash_usdc)),
        pre_kv(
            "Mid Dist",
            &format!("{:+.2} bps", clean_finite(alert.distance_from_mid_bps)),
        ),
    ];

    let pos_line = match alert.position_id.filter(|&id| id > 0) {
        Some(pid) => format!("<b>Pos ID:</b> <code>#{pid}</code>  |  "),
        None => String::new(),
    };
    let sleeves_html = format_active_sleeves_html(
        &symbol,
        alert.s1_weight,
        alert.s2_weight,
        alert.s3_weight,
        alert.s4_weight,
        alert.s5_weight,
    );

    format!(
        "🟡 <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>WORKING ORDER (RESERVED)</b>\n\
{CARD_DIVIDER}\n\
<b>Asset:</b> <code>{safe_symbol}</code>  |  <b>Side:</b> <code>{side_badge}</code>\n\
{pos_line}<b>Tier:</b> <code>{tier_badge}</code>\n\
<b>Order FSM:</b> <code>{safe_fsm}</code>\n\
{}\n\
<b>Sleeves:</b> {sleeves_html}\n\
⏱ <i>{ts_str} · 1s Limit Chaser</i>",
        render_pre_block(&pre_lines)
    )
}

// ============================================================================
// 3. POSITION CLOSED & COOLDOWN CARD TEMPLATE
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PositionClosedAlert {
    pub symbol: String,
    pub side: OrderSide,
    pub exit_reason: String,
    pub entry_price: f64,
    pub exit_price: f64,
    pub filled_qty: f64,
    pub realized_pnl_usdc: f64,
    pub available_cash_usdc: f64,
    pub cooldown_type: Option<String>,
    pub cooldown_seconds: i64,
    pub timestamp_ms: i64,
    #[serde(default)]
    pub position_id: Option<i64>,
    #[serde(default)]
    pub committed_notional_usdc: f64,
    #[serde(default)]
    pub fees_paid_usdc: f64,
    #[serde(default)]
    pub funding_accrued_usdc: f64,
    #[serde(default)]
    pub opened_at_ms: Option<i64>,
    #[serde(default)]
    pub s1_weight: f64,
    #[serde(default)]
    pub s2_weight: f64,
    #[serde(default)]
    pub s3_weight: f64,
    #[serde(default)]
    pub s4_weight: f64,
    #[serde(default)]
    pub s5_weight: f64,
    #[serde(default)]
    pub ctx: Option<AlertContext>,
}

impl Default for PositionClosedAlert {
    fn default() -> Self {
        Self {
            symbol: String::new(),
            side: OrderSide::Long,
            exit_reason: String::new(),
            entry_price: 0.0,
            exit_price: 0.0,
            filled_qty: 0.0,
            realized_pnl_usdc: 0.0,
            available_cash_usdc: 0.0,
            cooldown_type: None,
            cooldown_seconds: 0,
            timestamp_ms: 0,
            position_id: None,
            committed_notional_usdc: 0.0,
            fees_paid_usdc: 0.0,
            funding_accrued_usdc: 0.0,
            opened_at_ms: None,
            s1_weight: 0.0,
            s2_weight: 0.0,
            s3_weight: 0.0,
            s4_weight: 0.0,
            s5_weight: 0.0,
            ctx: None,
        }
    }
}

/// Formats the `POSITION CLOSED` HTML Telegram card (`🟢` when PnL >= 0, `🔴` when PnL < 0).
pub fn format_position_closed_html(alert: &PositionClosedAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let (symbol, coin) = canonical_symbol_and_coin(&alert.symbol);
    let safe_symbol = escape_html(&symbol);
    let safe_coin = escape_html(&coin);
    let side_badge = format_side_badge(alert.side);
    let safe_reason = escape_html(if alert.exit_reason.trim().is_empty() {
        "PROTECTIVE_STOP_EXIT"
    } else {
        alert.exit_reason.trim()
    });

    let rpnl = clean_finite(alert.realized_pnl_usdc);
    let icon = if rpnl >= 0.0 { "🟢" } else { "🔴" };
    let title_suffix = if alert.cooldown_seconds > 0 {
        "POSITION CLOSED &amp; COOLDOWN"
    } else {
        "POSITION CLOSED"
    };

    let entry_px = clean_finite(alert.entry_price);
    let exit_px = clean_finite(alert.exit_price);
    let move_pct = if entry_px > 0.0 && exit_px > 0.0 {
        match alert.side {
            OrderSide::Long => ((exit_px - entry_px) / entry_px) * 100.0,
            OrderSide::Short => ((entry_px - exit_px) / entry_px) * 100.0,
        }
    } else {
        0.0
    };
    let pnl_pct = compute_position_pnl_pct(
        rpnl,
        entry_px,
        clean_finite(alert.filled_qty),
        clean_finite(alert.committed_notional_usdc),
    );

    let eff_close_ms = if alert.timestamp_ms > 0 {
        alert.timestamp_ms
    } else {
        now_ms()
    };
    let held_str = match alert.opened_at_ms {
        Some(open_ms) if open_ms > 0 && eff_close_ms >= open_ms => {
            format_hold_duration(eff_close_ms - open_ms)
        }
        _ => "N/A".to_string(),
    };
    let fees_fnd = format!(
        "{} / {}",
        format_usdc(clean_finite(alert.fees_paid_usdc)),
        format_signed_usdc(clean_finite(alert.funding_accrued_usdc))
    );

    let pre_lines = vec![
        pre_kv("Entry", &format_price_usd(entry_px)),
        pre_kv(
            "Exit",
            &format!("{} ({move_pct:+.2}%)", format_price_usd(exit_px)),
        ),
        pre_kv(
            "Qty",
            &format!("{} {safe_coin}", format_qty(alert.filled_qty)),
        ),
        pre_kv(
            "Net PnL",
            &format!("{} ({pnl_pct:+.2}%)", format_signed_usdc(rpnl)),
        ),
        pre_kv("Fees/Fnd", &fees_fnd),
        pre_kv("Held", &held_str),
        pre_kv("Free Cash", &format_usdc(alert.available_cash_usdc)),
    ];

    let pos_line = match alert.position_id.filter(|&id| id > 0) {
        Some(pid) => format!("<b>Pos ID:</b> <code>#{pid}</code>\n"),
        None => String::new(),
    };
    let sleeves_active = format_active_sleeves_html(
        &symbol,
        alert.s1_weight,
        alert.s2_weight,
        alert.s3_weight,
        alert.s4_weight,
        alert.s5_weight,
    );
    let sleeve_line = if sleeves_active == "<code>None</code>" {
        String::new()
    } else {
        format!("<b>Sleeves:</b> {sleeves_active}\n")
    };
    let cooldown_line = if alert.cooldown_seconds > 0 {
        let cd_type = escape_html(alert.cooldown_type.as_deref().unwrap_or("STOP_OUT"));
        let cd_mins = (alert.cooldown_seconds as f64) / 60.0;
        format!(
            "<b>Cooldown:</b> <code>{cd_type} ({}s / {cd_mins:.0}m)</code>\n",
            alert.cooldown_seconds
        )
    } else {
        String::new()
    };
    let ts_str = format_ms_local(eff_close_ms, ctx.tz_offset_secs);
    let footer_suffix = if alert.cooldown_seconds > 0 {
        " · Cooldown Active"
    } else {
        ""
    };

    format!(
        "{icon} <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>{title_suffix}</b>\n\
{CARD_DIVIDER}\n\
<b>Asset:</b> <code>{safe_symbol}</code>  |  <b>Side:</b> <code>{side_badge}</code>\n\
{pos_line}{sleeve_line}<b>Reason:</b> <code>{safe_reason}</code>\n\
{cooldown_line}{}\n\
⏱ <i>{ts_str}{footer_suffix}</i>",
        render_pre_block(&pre_lines)
    )
}

// ============================================================================
// 4. LIVE TELEMETRY & CUTOVER VERIFIED / SYSTEM TEST ALERT TEMPLATES
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CutoverReconcileAlert {
    pub execution_mode: String,
    pub mariadb_version: String,
    pub risk_tier: RiskTier,
    pub leverage_multiplier: Option<f64>,
    pub discovered_perps: usize,
    pub cancelled_legacy_orders: usize,
    pub closed_legacy_positions: usize,
    pub total_equity_usdc: f64,
    pub available_cash_usdc: f64,
    pub timestamp_ms: i64,
    #[serde(default)]
    pub crypto_open: Option<usize>,
    #[serde(default)]
    pub crypto_cap: Option<usize>,
    #[serde(default)]
    pub tradfi_open: Option<usize>,
    #[serde(default)]
    pub tradfi_cap: Option<usize>,
    #[serde(default)]
    pub crypto_markets: Option<usize>,
    #[serde(default)]
    pub tradfi_markets: Option<usize>,
    #[serde(default)]
    pub drawdown_tier: Option<String>,
    #[serde(default)]
    pub ctx: Option<AlertContext>,
}

impl Default for CutoverReconcileAlert {
    fn default() -> Self {
        Self {
            execution_mode: "PAPER".to_string(),
            mariadb_version: "13.0.2-MariaDB".to_string(),
            risk_tier: RiskTier::Standard,
            leverage_multiplier: Some(1.0),
            discovered_perps: 0,
            cancelled_legacy_orders: 0,
            closed_legacy_positions: 0,
            total_equity_usdc: 0.0,
            available_cash_usdc: 0.0,
            timestamp_ms: 0,
            crypto_open: None,
            crypto_cap: None,
            tradfi_open: None,
            tradfi_cap: None,
            crypto_markets: None,
            tradfi_markets: None,
            drawdown_tier: None,
            ctx: None,
        }
    }
}

fn format_partitioned_counts_pre(
    crypto_open: Option<usize>,
    crypto_cap: Option<usize>,
    tradfi_open: Option<usize>,
    tradfi_cap: Option<usize>,
) -> Option<String> {
    if crypto_open.is_none() && tradfi_open.is_none() {
        return None;
    }
    let c_open = crypto_open.unwrap_or(0);
    let c_str = match crypto_cap {
        Some(cap) => format!("{c_open}/{cap} C"),
        None => format!("{c_open} C"),
    };
    let val = match (tradfi_open, tradfi_cap) {
        (Some(t_open), Some(t_cap)) => format!("{c_str} · {t_open}/{t_cap} T"),
        (Some(t_open), None) if t_open > 0 => format!("{c_str} · {t_open} T"),
        (None, Some(t_cap)) => format!("{c_str} · 0/{t_cap} T"),
        _ => c_str,
    };
    Some(pre_kv("Positions", &val))
}

fn format_markets_pre(
    total: usize,
    crypto_markets: Option<usize>,
    tradfi_markets: Option<usize>,
) -> String {
    match (crypto_markets, tradfi_markets) {
        (Some(c), Some(t)) if t > 0 => pre_kv("Markets", &format!("{c} C · {t} T")),
        (Some(c), Some(_)) => pre_kv("Markets", &format!("{c} Markets")),
        _ => pre_kv("Markets", &format!("{total} Markets")),
    }
}

/// Formats the `LIVE TELEMETRY & CUTOVER VERIFIED` HTML Telegram card for cutover reconciliation.
pub fn format_cutover_reconcile_html(alert: &CutoverReconcileAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let safe_mode = escape_html(alert.execution_mode.trim());
    let safe_db = escape_html(alert.mariadb_version.trim());
    let tier_badge = escape_html(&alert.risk_tier.display_badge(alert.leverage_multiplier));
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    let mut pre_lines = vec![
        format_markets_pre(
            alert.discovered_perps,
            alert.crypto_markets,
            alert.tradfi_markets,
        ),
        pre_kv(
            "Leg Ord",
            &format!("{} Cancelled", alert.cancelled_legacy_orders),
        ),
        pre_kv(
            "Leg Pos",
            &format!("{} Reconciled", alert.closed_legacy_positions),
        ),
        pre_kv("Equity", &format_usdc(alert.total_equity_usdc)),
        pre_kv("Free Cash", &format_usdc(alert.available_cash_usdc)),
    ];
    if let Some(pos_line) = format_partitioned_counts_pre(
        alert.crypto_open,
        alert.crypto_cap,
        alert.tradfi_open,
        alert.tradfi_cap,
    ) {
        pre_lines.push(pos_line);
    }

    let dd_line = alert
        .drawdown_tier
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("  |  <b>DD:</b> <code>{}</code>", escape_html(s)))
        .unwrap_or_default();

    format!(
        "🛡️ <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>LIVE TELEMETRY &amp; CUTOVER VERIFIED</b>\n\
{CARD_DIVIDER}\n\
<b>Mode:</b> <code>{safe_mode}</code>  |  <b>DB:</b> <code>MariaDB {safe_db}</code>\n\
<b>Tier:</b> <code>{tier_badge}</code>{dd_line}\n\
{}\n\
<b>Sleeves:</b> <code>S1 Carry</code> · <code>S2 Trend</code> · <code>S3 Event</code> · <code>S4 Pairs</code> · <code>S5 TradFi</code>\n\
⏱ <i>{ts_str} · 7/7 SQL Views Verified</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemTestAlert {
    pub execution_mode: String,
    pub mariadb_version: String,
    pub risk_tier: RiskTier,
    pub leverage_multiplier: Option<f64>,
    pub total_equity_usdc: f64,
    pub available_cash_usdc: f64,
    pub reserved_order_cash_usdc: f64,
    pub committed_notional_usdc: f64,
    pub working_orders: usize,
    pub open_positions: usize,
    pub eligible_perps: usize,
    pub timestamp_ms: i64,
    #[serde(default)]
    pub crypto_open: Option<usize>,
    #[serde(default)]
    pub crypto_cap: Option<usize>,
    #[serde(default)]
    pub tradfi_open: Option<usize>,
    #[serde(default)]
    pub tradfi_cap: Option<usize>,
    #[serde(default)]
    pub crypto_markets: Option<usize>,
    #[serde(default)]
    pub tradfi_markets: Option<usize>,
    #[serde(default)]
    pub drawdown_tier: Option<String>,
    #[serde(default)]
    pub ctx: Option<AlertContext>,
}

impl Default for SystemTestAlert {
    fn default() -> Self {
        Self {
            execution_mode: "PAPER".to_string(),
            mariadb_version: "13.0.2-MariaDB".to_string(),
            risk_tier: RiskTier::Standard,
            leverage_multiplier: Some(1.0),
            total_equity_usdc: 0.0,
            available_cash_usdc: 0.0,
            reserved_order_cash_usdc: 0.0,
            committed_notional_usdc: 0.0,
            working_orders: 0,
            open_positions: 0,
            eligible_perps: 0,
            timestamp_ms: 0,
            crypto_open: None,
            crypto_cap: None,
            tradfi_open: None,
            tradfi_cap: None,
            crypto_markets: None,
            tradfi_markets: None,
            drawdown_tier: None,
            ctx: None,
        }
    }
}

/// Formats the `LIVE TELEMETRY & CUTOVER VERIFIED` HTML Telegram card for `alert --test` / `POST /api/v1/alerts/test`.
pub fn format_system_test_alert_html(alert: &SystemTestAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let safe_mode = escape_html(alert.execution_mode.trim());
    let safe_db = escape_html(alert.mariadb_version.trim());
    let tier_badge = escape_html(&alert.risk_tier.display_badge(alert.leverage_multiplier));
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    let mut pre_lines = vec![
        pre_kv("Equity", &format_usdc(alert.total_equity_usdc)),
        pre_kv("Free Cash", &format_usdc(alert.available_cash_usdc)),
        pre_kv(
            "Reserved",
            &format!(
                "{} ({} WORK)",
                format_usdc(alert.reserved_order_cash_usdc),
                alert.working_orders
            ),
        ),
        pre_kv(
            "Committed",
            &format!(
                "{} ({} OPEN)",
                format_usdc(alert.committed_notional_usdc),
                alert.open_positions
            ),
        ),
    ];
    if let Some(pos_line) = format_partitioned_counts_pre(
        alert.crypto_open,
        alert.crypto_cap,
        alert.tradfi_open,
        alert.tradfi_cap,
    ) {
        pre_lines.push(pos_line);
    }
    pre_lines.push(format_markets_pre(
        alert.eligible_perps,
        alert.crypto_markets,
        alert.tradfi_markets,
    ));

    let dd_line = alert
        .drawdown_tier
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("  |  <b>DD:</b> <code>{}</code>", escape_html(s)))
        .unwrap_or_default();

    format!(
        "🛡️ <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>LIVE TELEMETRY &amp; CUTOVER VERIFIED</b>\n\
{CARD_DIVIDER}\n\
<b>Mode:</b> <code>{safe_mode}</code>  |  <b>DB:</b> <code>MariaDB {safe_db}</code>\n\
<b>Tier:</b> <code>{tier_badge}</code>{dd_line}\n\
{}\n\
<b>Sleeves:</b> <code>S1 Carry</code> · <code>S2 Trend</code> · <code>S3 Event</code> · <code>S4 Pairs</code> · <code>S5 TradFi</code>\n\
⏱ <i>{ts_str} · Alert Pipeline Verified</i>",
        render_pre_block(&pre_lines)
    )
}

// ============================================================================
// 5. PARTIAL TP, PORTFOLIO DIGEST, RISK, RUN MODE & MONITOR TEMPLATES
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PartialTpAlert {
    pub symbol: String,
    pub side: OrderSide,
    pub position_id: Option<i64>,
    pub fill_price: f64,
    pub entry_price: f64,
    pub trimmed_qty: f64,
    pub remaining_qty: f64,
    pub trim_fraction: f64,
    pub realized_pnl_usdc: f64,
    pub realized_r: f64,
    pub new_stop_px: f64,
    pub available_cash_usdc: f64,
    pub s1_weight: f64,
    pub s2_weight: f64,
    pub s3_weight: f64,
    pub s4_weight: f64,
    pub s5_weight: f64,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

impl Default for PartialTpAlert {
    fn default() -> Self {
        Self {
            symbol: String::new(),
            side: OrderSide::Long,
            position_id: None,
            fill_price: 0.0,
            entry_price: 0.0,
            trimmed_qty: 0.0,
            remaining_qty: 0.0,
            trim_fraction: 0.45,
            realized_pnl_usdc: 0.0,
            realized_r: 1.0,
            new_stop_px: 0.0,
            available_cash_usdc: 0.0,
            s1_weight: 0.0,
            s2_weight: 0.0,
            s3_weight: 0.0,
            s4_weight: 0.0,
            s5_weight: 0.0,
            timestamp_ms: 0,
            ctx: None,
        }
    }
}

/// Formats the `1R PARTIAL TAKE-PROFIT` HTML Telegram card with `🎯` header icon.
pub fn format_partial_tp_html(alert: &PartialTpAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let (symbol, coin) = canonical_symbol_and_coin(&alert.symbol);
    let safe_symbol = escape_html(&symbol);
    let safe_coin = escape_html(&coin);
    let side_badge = format_side_badge(alert.side);
    let trim_pct = (clean_finite(alert.trim_fraction) * 100.0).clamp(0.0, 100.0);

    let pre_lines = vec![
        pre_kv("Entry", &format_price_usd(alert.entry_price)),
        pre_kv("Trim Px", &format_price_usd(alert.fill_price)),
        pre_kv(
            "Trim Qty",
            &format!(
                "{} {safe_coin} ({trim_pct:.0}%)",
                format_qty(alert.trimmed_qty)
            ),
        ),
        pre_kv(
            "Rem Qty",
            &format!("{} {safe_coin}", format_qty(alert.remaining_qty)),
        ),
        pre_kv(
            "Net PnL",
            &format!(
                "{} ({:+.2}R)",
                format_signed_usdc(alert.realized_pnl_usdc),
                clean_finite(alert.realized_r)
            ),
        ),
        pre_kv("New Stop", &format_price_usd(alert.new_stop_px)),
        pre_kv("Free Cash", &format_usdc(alert.available_cash_usdc)),
    ];

    let pos_line = match alert.position_id.filter(|&id| id > 0) {
        Some(pid) => format!("<b>Pos ID:</b> <code>#{pid}</code>\n"),
        None => String::new(),
    };
    let sleeves_html = format_active_sleeves_html(
        &symbol,
        alert.s1_weight,
        alert.s2_weight,
        alert.s3_weight,
        alert.s4_weight,
        alert.s5_weight,
    );
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "🎯 <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>1R PARTIAL TAKE-PROFIT</b>\n\
{CARD_DIVIDER}\n\
<b>Asset:</b> <code>{safe_symbol}</code>  |  <b>Side:</b> <code>{side_badge}</code>\n\
{pos_line}{}\n\
<b>Sleeves:</b> {sleeves_html}\n\
⏱ <i>{ts_str} · Runner Trailing Stop Armed</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PortfolioDigestPositionItem {
    pub symbol: String,
    pub side: String,
    pub unrealized_pnl_usdc: f64,
    pub unrealized_pnl_pct: f64,
    pub sleeve_tag: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PortfolioDigestAlert {
    pub scheduled_slot: Option<String>,
    pub total_equity_usdc: f64,
    pub uncapped_equity_usdc: f64,
    pub available_cash_usdc: f64,
    pub reserved_cash_usdc: f64,
    pub committed_notional_usdc: f64,
    pub unrealized_pnl_usdc: f64,
    pub daily_pnl_usdc: f64,
    pub daily_return_pct: f64,
    pub weekly_pnl_usdc: f64,
    pub weekly_return_pct: f64,
    pub ytd_pnl_usdc: f64,
    pub ytd_return_pct: f64,
    pub gross_leverage_x: f64,
    pub net_leverage_x: f64,
    pub drawdown_pct: f64,
    pub drawdown_tier: String,
    pub run_mode: String,
    pub market_regime: String,
    pub crypto_open: usize,
    pub crypto_cap: usize,
    pub tradfi_open: usize,
    pub tradfi_cap: usize,
    pub working_orders: usize,
    pub s1_gross_weight: f64,
    pub s2_gross_weight: f64,
    pub s3_gross_weight: f64,
    pub s4_gross_weight: f64,
    pub s5_gross_weight: f64,
    pub top_positions: Vec<PortfolioDigestPositionItem>,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `PORTFOLIO DIGEST` HTML Telegram card with `📊` header icon.
pub fn format_portfolio_digest_html(alert: &PortfolioDigestAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let slot_label = alert
        .scheduled_slot
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!(" ({})", escape_html(s)))
        .unwrap_or_else(|| " (MANUAL)".to_string());
    let safe_run_mode = escape_html(if alert.run_mode.trim().is_empty() {
        "ACTIVE"
    } else {
        alert.run_mode.trim()
    });
    let safe_regime = escape_html(if alert.market_regime.trim().is_empty() {
        "NEUTRAL"
    } else {
        alert.market_regime.trim()
    });
    let dd_tier = if alert.drawdown_tier.trim().is_empty() {
        "NORMAL"
    } else {
        alert.drawdown_tier.trim()
    };

    let pos_summary = if alert.tradfi_cap > 0 || alert.tradfi_open > 0 {
        format!(
            "{}/{} C · {}/{} T · {} W",
            alert.crypto_open,
            alert.crypto_cap,
            alert.tradfi_open,
            alert.tradfi_cap,
            alert.working_orders
        )
    } else {
        format!(
            "{}/{} C · {} W",
            alert.crypto_open, alert.crypto_cap, alert.working_orders
        )
    };

    let pre_lines = vec![
        pre_kv("Equity", &format_usdc(alert.total_equity_usdc)),
        pre_kv("Free Cash", &format_usdc(alert.available_cash_usdc)),
        pre_kv("Committed", &format_usdc(alert.committed_notional_usdc)),
        pre_kv("Open uPnL", &format_signed_usdc(alert.unrealized_pnl_usdc)),
        pre_kv(
            "24h PnL",
            &format!(
                "{} ({:+.2}%)",
                format_signed_usdc(alert.daily_pnl_usdc),
                clean_finite(alert.daily_return_pct)
            ),
        ),
        pre_kv(
            "7d PnL",
            &format!(
                "{} ({:+.2}%)",
                format_signed_usdc(alert.weekly_pnl_usdc),
                clean_finite(alert.weekly_return_pct)
            ),
        ),
        pre_kv(
            "YTD PnL",
            &format!(
                "{} ({:+.2}%)",
                format_signed_usdc(alert.ytd_pnl_usdc),
                clean_finite(alert.ytd_return_pct)
            ),
        ),
        pre_kv(
            "Leverage",
            &format!(
                "{:.2}x G / {:+.2}x N",
                clean_finite(alert.gross_leverage_x),
                clean_finite(alert.net_leverage_x)
            ),
        ),
        pre_kv("Positions", &pos_summary),
        pre_kv(
            "Drawdown",
            &format!("{:.2}% ({dd_tier})", clean_finite(alert.drawdown_pct)),
        ),
    ];

    let sleeves_line = format!(
        "<b>Sleeves:</b> <code>S1 {}</code> · <code>S2 {}</code> · <code>S3 {}</code> · <code>S4 {}</code> · <code>S5 {}</code>",
        format_sleeve_pct(alert.s1_gross_weight),
        format_sleeve_pct(alert.s2_gross_weight),
        format_sleeve_pct(alert.s3_gross_weight),
        format_sleeve_pct(alert.s4_gross_weight),
        format_sleeve_pct(alert.s5_gross_weight),
    );

    let top_pos_section = if alert.top_positions.is_empty() {
        String::new()
    } else {
        let lines: Vec<String> = alert
            .top_positions
            .iter()
            .take(5)
            .map(|p| {
                let sym = escape_html(p.symbol.trim());
                let side = escape_html(p.side.trim());
                let tag = escape_html(p.sleeve_tag.trim());
                format!(
                    "• <b>{sym}</b> <code>{side} {} ({:+.2}%)</code> [{tag}]",
                    format_signed_usdc(p.unrealized_pnl_usdc),
                    clean_finite(p.unrealized_pnl_pct)
                )
            })
            .collect();
        format!("\n<b>Top Positions:</b>\n{}", lines.join("\n"))
    };

    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "📊 <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>PORTFOLIO DIGEST{slot_label}</b>\n\
{CARD_DIVIDER}\n\
<b>Mode:</b> <code>{safe_run_mode}</code>  |  <b>Regime:</b> <code>{safe_regime}</code>\n\
{}\n\
{sleeves_line}{top_pos_section}\n\
⏱ <i>{ts_str} · Scheduled Portfolio Snapshot</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct DrawdownTierAlert {
    pub previous_tier: String,
    pub new_tier: String,
    pub gross_multiplier: f64,
    pub uncapped_equity_usdc: f64,
    pub high_watermark_usdc: f64,
    pub drawdown_pct: f64,
    pub frozen_sleeve: Option<String>,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `DRAWDOWN TIER TRANSITION` HTML Telegram card (`🟢` recovery, `🔴` Tier 3 halt, `🟡` throttle).
pub fn format_drawdown_tier_alert_html(alert: &DrawdownTierAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let prev = escape_html(if alert.previous_tier.trim().is_empty() {
        "NORMAL"
    } else {
        alert.previous_tier.trim()
    });
    let next = alert.new_tier.trim();
    let safe_next = escape_html(if next.is_empty() { "NORMAL" } else { next });
    let next_upper = next.to_ascii_uppercase();
    let icon = if next_upper == "NORMAL" {
        "🟢"
    } else if next_upper.contains("TIER3") || next_upper.contains("HALT") {
        "🔴"
    } else {
        "🟡"
    };

    let pre_lines = vec![
        pre_kv(
            "Gross Mult",
            &format!("{:.2}x", clean_finite(alert.gross_multiplier)),
        ),
        pre_kv(
            "Drawdown",
            &format!("{:.2}%", clean_finite(alert.drawdown_pct)),
        ),
        pre_kv("Equity", &format_usdc(alert.uncapped_equity_usdc)),
        pre_kv("Watermark", &format_usdc(alert.high_watermark_usdc)),
    ];
    let frozen_line = alert
        .frozen_sleeve
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("<b>Frozen Sleeve:</b> <code>{}</code>\n", escape_html(s)))
        .unwrap_or_default();
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "{icon} <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>DRAWDOWN TIER TRANSITION</b>\n\
{CARD_DIVIDER}\n\
<b>Transition:</b> <code>{prev} → {safe_next}</code>\n\
{frozen_line}{}\n\
⏱ <i>{ts_str} · Graduated Drawdown Guard</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct S5DrawdownBrakeAlert {
    pub tripped: bool,
    pub s5_total_pnl_usdc: f64,
    pub high_watermark_usdc: f64,
    pub drawdown_usdc: f64,
    pub drawdown_pct_of_equity: f64,
    pub max_drawdown_pct: f64,
    pub effective_equity_usdc: f64,
    pub cooldown_until_ms: Option<i64>,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `S5 TRADFI DRAWDOWN BRAKE` HTML Telegram card (`🟠` tripped, `🟢` recovered).
pub fn format_s5_dd_brake_alert_html(alert: &S5DrawdownBrakeAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let (icon, status_label) = if alert.tripped {
        ("🟠", "S5 TRADFI BRAKE TRIPPED")
    } else {
        ("🟢", "S5 TRADFI BRAKE RECOVERED")
    };

    let pre_lines = vec![
        pre_kv("S5 PnL", &format_signed_usdc(alert.s5_total_pnl_usdc)),
        pre_kv("S5 Peak", &format_signed_usdc(alert.high_watermark_usdc)),
        pre_kv(
            "Drawdown",
            &format!(
                "{} ({:.2}%)",
                format_usdc(alert.drawdown_usdc),
                clean_finite(alert.drawdown_pct_of_equity)
            ),
        ),
        pre_kv(
            "Limit",
            &format!("{:.2}% Eq", clean_finite(alert.max_drawdown_pct)),
        ),
        pre_kv("Eff Equity", &format_usdc(alert.effective_equity_usdc)),
    ];
    let cd_line = match alert.cooldown_until_ms.filter(|&ms| ms > 0) {
        Some(until) => format!(
            "<b>Cooldown Until:</b> <code>{}</code>\n",
            format_ms_local(until, ctx.tz_offset_secs)
        ),
        None => String::new(),
    };
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "{icon} <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>{status_label}</b>\n\
{CARD_DIVIDER}\n\
<b>Scope:</b> <code>HIP-3 TradFi S5 Only (Crypto S1–S4 Active)</code>\n\
{cd_line}{}\n\
⏱ <i>{ts_str} · Per-Sleeve Circuit Breaker</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct DailyDrawdownHaltAlert {
    pub recovered: bool,
    pub drawdown_pct: f64,
    pub max_daily_drawdown_pct: f64,
    pub peak_24h_equity_usdc: f64,
    pub latest_equity_usdc: f64,
    pub basis: String,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `DAILY DRAWDOWN HALT` HTML Telegram card (`🔴` halt or `🟢` recovered).
pub fn format_daily_drawdown_halt_alert_html(alert: &DailyDrawdownHaltAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let safe_basis = escape_html(if alert.basis.trim().is_empty() {
        "UNCAPPED_WALLET_EQUITY"
    } else {
        alert.basis.trim()
    });
    let pre_lines = vec![
        pre_kv(
            "Drawdown",
            &format!("{:.2}%", clean_finite(alert.drawdown_pct)),
        ),
        pre_kv(
            "Limit",
            &format!("{:.2}%", clean_finite(alert.max_daily_drawdown_pct)),
        ),
        pre_kv("Latest Eq", &format_usdc(alert.latest_equity_usdc)),
        pre_kv("24h Peak", &format_usdc(alert.peak_24h_equity_usdc)),
    ];
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);
    let (icon, title, action) = if alert.recovered {
        ("🟢", "DAILY DRAWDOWN HALT RECOVERED", "New entries resumed")
    } else {
        (
            "🔴",
            "DAILY DRAWDOWN BREAKER HALT",
            "New entries halted; CLOSE/REDUCE active",
        )
    };

    format!(
        "{icon} <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>{title}</b>\n\
{CARD_DIVIDER}\n\
<b>Basis:</b> <code>{safe_basis}</code>\n\
<b>Action:</b> <code>{action}</code>\n\
{}\n\
⏱ <i>{ts_str} · 24h Drawdown Breaker</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RuinHaltAlert {
    pub uncapped_equity_usdc: f64,
    pub min_equity_halt_usdc: f64,
    pub open_positions: usize,
    pub working_orders: usize,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `RUIN HALT` HTML Telegram card (`🔴` critical header).
pub fn format_ruin_halt_alert_html(alert: &RuinHaltAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let pre_lines = vec![
        pre_kv("Equity", &format_usdc(alert.uncapped_equity_usdc)),
        pre_kv("Min Floor", &format_usdc(alert.min_equity_halt_usdc)),
        pre_kv("Open Pos", &alert.open_positions.to_string()),
        pre_kv("Working", &alert.working_orders.to_string()),
    ];
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "🔴 <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>RUIN HALT CRITICAL</b>\n\
{CARD_DIVIDER}\n\
<b>Action:</b> <code>All new entries blocked; CLOSE/REDUCE only</code>\n\
{}\n\
⏱ <i>{ts_str} · Minimum Equity Floor Guard</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AutoDeleverageAlert {
    pub trigger_kind: String,
    pub live_equity_usdc: f64,
    pub threshold_usdc: f64,
    pub maintenance_margin_usdc: Option<f64>,
    pub buffer_ratio_x: Option<f64>,
    pub min_buffer_mult: Option<f64>,
    pub working_cancelled: usize,
    pub open_closed: usize,
    pub affected_symbols: Vec<String>,
    pub detail: String,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `AUTO DELEVERAGE` HTML Telegram card (`🔴` critical header).
pub fn format_auto_deleverage_alert_html(alert: &AutoDeleverageAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let safe_kind = escape_html(if alert.trigger_kind.trim().is_empty() {
        "AUTO_DELEVERAGE_RISK_CAP"
    } else {
        alert.trigger_kind.trim()
    });
    let mut pre_lines = vec![
        pre_kv("Live Eq", &format_usdc(alert.live_equity_usdc)),
        pre_kv("Threshold", &format_usdc(alert.threshold_usdc)),
    ];
    if let Some(mm) = alert.maintenance_margin_usdc {
        pre_lines.push(pre_kv("Maint Mrg", &format_usdc(mm)));
    }
    if let (Some(ratio), Some(min_mult)) = (alert.buffer_ratio_x, alert.min_buffer_mult) {
        pre_lines.push(pre_kv(
            "Buffer",
            &format!(
                "{:.2}x (min {:.2}x)",
                clean_finite(ratio),
                clean_finite(min_mult)
            ),
        ));
    }
    pre_lines.push(pre_kv(
        "Cancelled",
        &format!("{} WORKING", alert.working_cancelled),
    ));
    pre_lines.push(pre_kv("Closed", &format!("{} OPEN", alert.open_closed)));

    let sym_line = if alert.affected_symbols.is_empty() {
        String::new()
    } else {
        let joined = alert
            .affected_symbols
            .iter()
            .map(|s| escape_html(s.trim()))
            .collect::<Vec<_>>()
            .join(", ");
        format!("<b>Affected:</b> <code>{joined}</code>\n")
    };
    let detail_line = if alert.detail.trim().is_empty() {
        String::new()
    } else {
        format!(
            "<b>Detail:</b> <i>{}</i>\n",
            escape_html(alert.detail.trim())
        )
    };
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "🔴 <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>{safe_kind}</b>\n\
{CARD_DIVIDER}\n\
{sym_line}{detail_line}{}\n\
⏱ <i>{ts_str} · Automated Risk Deleverage</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunModeAlert {
    pub previous_mode: String,
    pub effective_mode: String,
    pub working_orders_cancelled: usize,
    pub open_positions_closed: usize,
    pub remaining_open: usize,
    pub remaining_working: usize,
    pub realized_pnl_usdc: f64,
    pub reason: String,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `RUN MODE TRANSITION` HTML Telegram card (`🔴` on HALTED, `🛡️` on non-halt modes).
pub fn format_run_mode_alert_html(alert: &RunModeAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let prev = escape_html(if alert.previous_mode.trim().is_empty() {
        "ACTIVE"
    } else {
        alert.previous_mode.trim()
    });
    let eff = if alert.effective_mode.trim().is_empty() {
        "ACTIVE"
    } else {
        alert.effective_mode.trim()
    };
    let safe_eff = escape_html(eff);
    let icon = if eff.eq_ignore_ascii_case("HALTED") {
        "🔴"
    } else {
        "🛡️"
    };

    let pre_lines = vec![
        pre_kv(
            "Cancelled",
            &format!("{} WORKING", alert.working_orders_cancelled),
        ),
        pre_kv("Closed", &format!("{} OPEN", alert.open_positions_closed)),
        pre_kv("Rem Open", &alert.remaining_open.to_string()),
        pre_kv("Rem Work", &alert.remaining_working.to_string()),
        pre_kv("Real PnL", &format_signed_usdc(alert.realized_pnl_usdc)),
    ];
    let reason_line = if alert.reason.trim().is_empty() {
        String::new()
    } else {
        format!(
            "<b>Reason:</b> <i>{}</i>\n",
            escape_html(alert.reason.trim())
        )
    };
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "{icon} <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>RUN MODE: {safe_eff}</b>\n\
{CARD_DIVIDER}\n\
<b>Transition:</b> <code>{prev} → {safe_eff}</code>\n\
{reason_line}{}\n\
⏱ <i>{ts_str} · Operator Control State</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PriorityMonitorAlert {
    pub recovered: bool,
    pub severity: String,
    pub consecutive_error_ticks: u32,
    pub error_count: usize,
    pub failed_symbols: Vec<String>,
    pub detail: String,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `PRIORITY MONITOR` health alert HTML card (`🟢` recovered, `🔴` critical, `🟡` warning).
pub fn format_priority_monitor_alert_html(alert: &PriorityMonitorAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let icon = if alert.recovered {
        "🟢"
    } else if alert.severity.eq_ignore_ascii_case("CRITICAL")
        || alert.severity.eq_ignore_ascii_case("ERROR")
    {
        "🔴"
    } else {
        "🟡"
    };
    let status_title = if alert.recovered {
        "PRIORITY MONITOR RECOVERED"
    } else {
        "PRIORITY MONITOR UNMONITORED"
    };

    let pre_lines = vec![
        pre_kv(
            "Status",
            if alert.recovered {
                "RECOVERED"
            } else {
                "UNMONITORED"
            },
        ),
        pre_kv(
            "Streak",
            &format!("{} ticks", alert.consecutive_error_ticks),
        ),
        pre_kv("Errors", &alert.error_count.to_string()),
    ];
    let syms_text = if alert.failed_symbols.is_empty() {
        "global".to_string()
    } else {
        alert
            .failed_symbols
            .iter()
            .map(|s| escape_html(s.trim()))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let detail_line = if alert.detail.trim().is_empty() {
        String::new()
    } else {
        format!(
            "<b>Detail:</b> <i>{}</i>\n",
            escape_html(alert.detail.trim())
        )
    };
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "{icon} <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>{status_title}</b>\n\
{CARD_DIVIDER}\n\
<b>Symbols:</b> <code>{syms_text}</code>\n\
{detail_line}{}\n\
⏱ <i>{ts_str} · 1s Surveillance Monitor</i>",
        render_pre_block(&pre_lines)
    )
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CapEpochWarningAlert {
    pub cap_epoch_ms: i64,
    pub excluded_positions: Vec<String>,
    pub warnings: Vec<String>,
    pub timestamp_ms: i64,
    pub ctx: Option<AlertContext>,
}

/// Formats the `CAP EPOCH WARNING` HTML Telegram card (`🟡` warning header).
pub fn format_cap_epoch_warning_alert_html(alert: &CapEpochWarningAlert) -> String {
    let ctx = resolve_ctx(alert.ctx.as_ref());
    let safe_badge = escape_html(&ctx.instance_badge);
    let epoch_display = if alert.cap_epoch_ms > 0 {
        format_ms_local(alert.cap_epoch_ms, ctx.tz_offset_secs)
    } else {
        "DISABLED".to_string()
    };

    let pre_lines = vec![
        pre_kv("Epoch", &epoch_display),
        pre_kv(
            "Excluded",
            &format!("{} pos", alert.excluded_positions.len()),
        ),
        pre_kv("Warnings", &alert.warnings.len().to_string()),
    ];
    let excluded_line = if alert.excluded_positions.is_empty() {
        String::new()
    } else {
        let joined = alert
            .excluded_positions
            .iter()
            .map(|s| escape_html(s.trim()))
            .collect::<Vec<_>>()
            .join(", ");
        format!("<b>Excluded:</b> <code>{joined}</code>\n")
    };
    let warnings_block = if alert.warnings.is_empty() {
        String::new()
    } else {
        let lines: Vec<String> = alert
            .warnings
            .iter()
            .map(|w| format!("• <i>{}</i>", escape_html(w.trim())))
            .collect();
        format!("{}\n", lines.join("\n"))
    };
    let ts_str = resolve_ts_local(alert.timestamp_ms, &ctx);

    format!(
        "🟡 <b>AEGIS v{PLATFORM_VERSION} · {safe_badge}</b>\n\
<b>CAP EPOCH WARNING</b>\n\
{CARD_DIVIDER}\n\
{excluded_line}{warnings_block}{}\n\
⏱ <i>{ts_str} · Risk Cap Isolation Guard</i>",
        render_pre_block(&pre_lines)
    )
}

/// Converts an HTML Telegram card into clean Discord markdown for `alert_provider == "discord"` or `"both"`.
/// Unescapes `&lt;`, `&gt;`, `&quot;`, `&#39;` BEFORE `&amp;` to prevent double-unescaping.
pub fn html_to_discord_markdown(html: &str) -> String {
    html.replace("<b>", "**")
        .replace("</b>", "**")
        .replace("<code>", "`")
        .replace("</code>", "`")
        .replace("<i>", "*")
        .replace("</i>", "*")
        .replace("<pre>\n", "```text\n")
        .replace("<pre>", "```text\n")
        .replace("\n</pre>", "\n```")
        .replace("</pre>", "\n```")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&amp;", "&")
}

/// Safely truncates a Telegram `parse_mode = "HTML"` message to at most `max_chars` Unicode chars,
/// avoiding cutting inside HTML tags (`<...>`) or HTML entities (`&...;`), and closing any open formatting tags.
pub fn truncate_telegram_html(html: &str, max_chars: usize) -> String {
    if html.chars().count() <= max_chars {
        return html.to_string();
    }
    if max_chars == 0 {
        return String::new();
    }

    let suffix = "\n…[truncated]";
    let max_closing_reserve = "</pre></code></i></b>".len();
    let reserve = suffix.chars().count() + max_closing_reserve;
    let budget = max_chars.saturating_sub(reserve);

    let mut cut_byte = 0usize;
    let mut chars_seen = 0usize;
    let mut in_entity = false;
    let mut last_safe_byte = 0usize;
    let mut open_tags: Vec<&'static str> = Vec::new();
    let mut safe_open_tags: Vec<&'static str> = Vec::new();

    let mut idx = 0usize;
    while idx < html.len() && chars_seen < budget {
        let rest = &html[idx..];
        if rest.starts_with('<') {
            in_entity = false;
            if let Some(end_rel) = rest.find('>') {
                let tag = &rest[1..end_rel];
                let tag_lower = tag.trim().to_ascii_lowercase();
                if let Some(closing) = tag_lower.strip_prefix('/') {
                    let name = closing.trim();
                    if let Some(pos) = open_tags.iter().rposition(|&t| t == name) {
                        open_tags.remove(pos);
                    }
                } else {
                    let name = tag_lower.split_whitespace().next().unwrap_or("");
                    match name {
                        "b" => open_tags.push("b"),
                        "i" => open_tags.push("i"),
                        "code" => open_tags.push("code"),
                        "pre" => open_tags.push("pre"),
                        _ => {}
                    }
                }
                let tag_chars = rest[..=end_rel].chars().count();
                if chars_seen + tag_chars <= budget {
                    idx += end_rel + 1;
                    chars_seen += tag_chars;
                    cut_byte = idx;
                    last_safe_byte = idx;
                    safe_open_tags = open_tags.clone();
                    continue;
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        let Some(ch) = rest.chars().next() else {
            break;
        };
        if ch == '&' {
            in_entity = true;
        } else if in_entity && (ch == ';' || ch.is_whitespace()) {
            in_entity = false;
        }
        idx += ch.len_utf8();
        chars_seen += 1;
        if !in_entity {
            cut_byte = idx;
            last_safe_byte = idx;
            safe_open_tags = open_tags.clone();
        }
    }

    let final_byte = if in_entity { last_safe_byte } else { cut_byte };
    let mut out = html[..final_byte].to_string();
    for tag in safe_open_tags.into_iter().rev() {
        out.push_str("</");
        out.push_str(tag);
        out.push('>');
    }
    out.push_str(suffix);
    if out.chars().count() > max_chars {
        out.chars().take(max_chars).collect()
    } else {
        out
    }
}

/// Safely truncates a Discord Markdown message to at most `max_chars` characters,
/// closing any unclosed triple-backtick code fence.
pub fn truncate_discord_markdown(md: &str, max_chars: usize) -> String {
    if md.chars().count() <= max_chars {
        return md.to_string();
    }
    let suffix = "\n…[truncated]";
    let fence_close = "\n```";
    let budget = max_chars.saturating_sub(suffix.chars().count() + fence_close.chars().count());
    let mut prefix: String = md.chars().take(budget).collect();
    if prefix.matches("```").count() % 2 == 1 {
        prefix.push_str(fence_close);
    }
    prefix.push_str(suffix);
    prefix
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_card_invariants(html: &str, label: &str) {
        let lower = html.to_ascii_lowercase();
        assert!(
            !lower.contains("<br"),
            "{label}: HTML card must contain zero <br> tags:\n{html}"
        );

        for tag in ["b", "i", "code", "pre"] {
            let open = format!("<{tag}>");
            let close = format!("</{tag}>");
            assert_eq!(
                html.matches(&open).count(),
                html.matches(&close).count(),
                "{label}: unbalanced <{tag}> tags in:\n{html}"
            );
        }

        // Every line inside <pre>...</pre> must be <= 34 chars
        let mut rest = html;
        while let Some(start) = rest.find("<pre>") {
            let after_start = &rest[start + "<pre>".len()..];
            let end = after_start
                .find("</pre>")
                .unwrap_or_else(|| panic!("{label}: unclosed <pre>"));
            let block = &after_start[..end];
            for line in block.lines() {
                let len = line.chars().count();
                assert!(
                    len <= PRE_BLOCK_MAX_LINE_CHARS,
                    "{label}: <pre> line exceeds {PRE_BLOCK_MAX_LINE_CHARS} chars ({len}): '{line}'"
                );
            }
            rest = &after_start[end + "</pre>".len()..];
        }

        // Footer timestamp must never emit UTC suffix
        if let Some(footer_idx) = html.rfind("⏱") {
            let footer = &html[footer_idx..];
            assert!(
                !footer.contains("UTC"),
                "{label}: footer must not contain UTC suffix: '{footer}'"
            );
        }

        // Discord markdown conversion must leave balanced fences and zero raw HTML formatting tags
        let md = html_to_discord_markdown(html);
        assert_eq!(
            md.matches("```").count() % 2,
            0,
            "{label}: unbalanced discord code fence in:\n{md}"
        );
        for tag in [
            "<b>", "</b>", "<i>", "</i>", "<code>", "</code>", "<pre>", "</pre>",
        ] {
            assert!(
                !md.contains(tag),
                "{label}: leftover HTML tag {tag} in discord markdown:\n{md}"
            );
        }
    }

    #[test]
    fn test_escape_html_special_chars() {
        assert_eq!(
            escape_html("AEGIS <v2.0> & \"LIVE\""),
            "AEGIS &lt;v2.0&gt; &amp; &quot;LIVE&quot;"
        );
    }

    #[test]
    fn test_html_to_discord_markdown_unescape_order() {
        let html = "<b>Header</b> &amp;lt;script&amp;gt; &lt;safe&gt; &amp;";
        let md = html_to_discord_markdown(html);
        assert_eq!(md, "**Header** &lt;script&gt; <safe> &");
    }

    #[test]
    fn test_truncate_telegram_html_preserves_tag_balance_and_limit() {
        let body = "A &amp; B ".repeat(600);
        let msg = format!("<b>Title</b>\n<pre>{body}</pre>");
        let truncated = truncate_telegram_html(&msg, TELEGRAM_MAX_MESSAGE_CHARS);
        assert!(truncated.chars().count() <= TELEGRAM_MAX_MESSAGE_CHARS);
        assert!(truncated.ends_with("</pre>\n…[truncated]") || truncated.contains("</pre>"));
        assert!(!truncated.ends_with("&amp"));
    }

    #[test]
    fn test_format_ms_local_and_alert_context_and_duration() {
        // 1700000000000 ms = 2023-11-14 22:13:20 UTC -> +10:00 = 2023-11-15 08:13:20
        let s = format_ms_local(1_700_000_000_000, 36_000);
        assert_eq!(s, "2023-11-15 08:13:20");
        assert!(!s.contains("UTC"));
        assert!(!s.contains("+10"));

        let s_neg = format_ms_local(1_700_000_000_000, -18_000);
        assert_eq!(s_neg, "2023-11-14 17:13:20");

        let default_ctx = AlertContext::default();
        assert_eq!(default_ctx.instance_badge, "PAPER");
        assert_eq!(default_ctx.tz_offset_secs, 36_000);

        let mut cfg = ConfigMap::new();
        cfg.insert("execution_mode", "LIVE");
        cfg.insert("alert_timezone_offset", "-05:00");
        cfg.insert(
            "alert_instance_label",
            "MAINNET-PROD-ALPHA-EXTRA-LONG-LABEL-123456",
        );
        let ctx = AlertContext::from_config(&cfg);
        assert_eq!(ctx.tz_offset_secs, -18_000);
        assert!(ctx.instance_badge.starts_with("LIVE·MAINNET-PROD-ALPHA"));
        assert_eq!(
            ctx.instance_badge
                .strip_prefix("LIVE·")
                .unwrap()
                .chars()
                .count(),
            32
        );

        assert_eq!(format_hold_duration(0), "0s");
        assert_eq!(format_hold_duration(-100), "0s");
        assert_eq!(format_hold_duration(45_000), "45s");
        assert_eq!(format_hold_duration(125_000), "2m 5s");
        assert_eq!(format_hold_duration(5_400_000), "1h 30m");
        assert_eq!(format_hold_duration(90_000_000), "1d 1h");
    }

    #[test]
    fn test_five_sleeve_resolution_and_primary_tag_tradfi_mapping() {
        // Legacy HIP-3 TradFi position stores weight in s3 while s4 == 0 -> moved to s5
        let weights = resolve_five_sleeve_weights("xyz:NVDA-USDC", 0.0, 0.0, 0.06, 0.0, 0.0);
        assert_eq!(weights, (0.0, 0.0, 0.0, 0.0, 0.06));
        assert_eq!(
            primary_sleeve_tag("xyz:NVDA-USDC", 0.0, 0.0, 0.06, 0.0, 0.0),
            "S5 TradFi"
        );
        let sleeves_html = format_active_sleeves_html("xyz:NVDA-USDC", 0.0, 0.0, 0.06, 0.0, 0.0);
        assert!(sleeves_html.contains("S5 TradFi +6.0%"));
        assert!(!sleeves_html.contains("S3 Event"));

        // Non-TradFi keeps S3 intact
        assert_eq!(
            resolve_five_sleeve_weights("BTC-USDC", 0.10, 0.0, 0.08, 0.0, 0.0),
            (0.10, 0.0, 0.08, 0.0, 0.0)
        );
        assert_eq!(
            primary_sleeve_tag("BTC-USDC", 0.10, 0.0, 0.08, 0.0, 0.0),
            "S1 Carry"
        );
        assert_eq!(
            primary_sleeve_tag("ETH-USDC", 0.05, 0.14, 0.0, 0.0, 0.0),
            "S2 Trend"
        );
        assert_eq!(
            primary_sleeve_tag("SOL-USDC", 0.0, 0.0, 0.09, 0.0, 0.0),
            "S3 Event"
        );
        assert_eq!(
            primary_sleeve_tag("ARB-USDC", 0.0, 0.0, 0.0, 0.12, 0.0),
            "S4 Carry Pairs"
        );
        assert_eq!(
            primary_sleeve_tag("BTC-USDC", 0.0, 0.0, 0.0, 0.0, 0.0),
            "None"
        );
        assert_eq!(
            format_active_sleeves_html("BTC-USDC", 0.0, 0.0, 0.0, 0.0, 0.0),
            "<code>None</code>"
        );
    }

    #[test]
    fn test_format_order_filled_open_and_working_cards() {
        let alert = OrderFilledOpenAlert {
            symbol: "SOL-USDC".to_string(),
            side: OrderSide::Long,
            risk_tier: RiskTier::Extreme,
            leverage_multiplier: Some(1.85),
            trigger: "LIVE_BREAKOUT_SURGE".to_string(),
            fill_price: 184.25,
            filled_qty: 14.50,
            committed_notional_usdc: 2671.63,
            total_equity_usdc: 10000.0,
            available_cash_usdc: 7328.37,
            protective_stop_px: 176.80,
            take_profit_px: 199.15,
            s1_weight: 0.112,
            s2_weight: 0.155,
            s3_weight: 0.0,
            timestamp_ms: 1795053912000,
            position_id: Some(42),
            s4_weight: 0.0,
            s5_weight: 0.0,
            ctx: Some(AlertContext {
                instance_badge: "PAPER·LAB".to_string(),
                tz_offset_secs: 36_000,
            }),
        };
        let html = format_order_filled_open_html(&alert);
        assert_card_invariants(&html, "OrderFilledOpenAlert");
        assert!(html.starts_with("🟢 <b>AEGIS v"));
        assert!(html.contains("PAPER·LAB"));
        assert!(html.contains("<b>Asset:</b> <code>SOL-USDC</code>"));
        assert!(html.contains("#42"));
        assert!(html.contains("S1 Carry +11.2%"));
        assert!(html.contains("S2 Trend +15.5%"));

        let working = WorkingOrderPlacedAlert {
            symbol: "xyz:BRENTOIL-USDC".to_string(),
            side: OrderSide::Long,
            risk_tier: RiskTier::Standard,
            leverage_multiplier: Some(1.0),
            fsm_state: "WORKING_ALO".to_string(),
            limit_price: 74.50,
            requested_qty: 12.0,
            reserved_margin_usdc: 894.0,
            available_cash_usdc: 9106.0,
            distance_from_mid_bps: 1.85,
            s1_weight: 0.0,
            s2_weight: 0.0,
            s3_weight: 0.09,
            timestamp_ms: 1795053912000,
            position_id: Some(99),
            s4_weight: 0.0,
            s5_weight: 0.0,
            ctx: None,
        };
        let w_html = format_working_order_placed_html(&working);
        assert_card_invariants(&w_html, "WorkingOrderPlacedAlert");
        assert!(w_html.starts_with("🟡 <b>AEGIS v"));
        assert!(w_html.contains("S5 TradFi +9.0%"));
    }

    #[test]
    fn test_format_position_closed_win_vs_loss_and_legacy_serde() {
        let win = PositionClosedAlert {
            symbol: "ETH-USDC".to_string(),
            side: OrderSide::Short,
            exit_reason: "TAKE_PROFIT_TARGET".to_string(),
            entry_price: 3150.0,
            exit_price: 3080.0,
            filled_qty: 1.50,
            realized_pnl_usdc: 105.0,
            available_cash_usdc: 10105.0,
            cooldown_type: None,
            cooldown_seconds: 0,
            timestamp_ms: 1_700_005_400_000,
            position_id: Some(7),
            committed_notional_usdc: 4725.0,
            fees_paid_usdc: 2.10,
            funding_accrued_usdc: 0.85,
            opened_at_ms: Some(1_700_000_000_000),
            s1_weight: 0.15,
            s2_weight: 0.0,
            s3_weight: 0.0,
            s4_weight: 0.0,
            s5_weight: 0.0,
            ctx: None,
        };
        let win_html = format_position_closed_html(&win);
        assert_card_invariants(&win_html, "PositionClosedAlert(win)");
        assert!(win_html.starts_with("🟢 "));
        assert!(win_html.contains("+$105.00 (+2.22%)"));
        assert!(win_html.contains("1h 30m"));
        assert!(!win_html.contains("Cooldown:"));

        let mut loss = win.clone();
        loss.realized_pnl_usdc = -75.50;
        loss.exit_price = 3200.0;
        loss.cooldown_type = Some("STOP_OUT".to_string());
        loss.cooldown_seconds = 1800;
        let loss_html = format_position_closed_html(&loss);
        assert_card_invariants(&loss_html, "PositionClosedAlert(loss)");
        assert!(loss_html.starts_with("🔴 "));
        assert!(loss_html.contains("STOP_OUT (1800s / 30m)"));

        // Verify serde backward compatibility without v3.1.2 fields
        let legacy_json = r#"{
            "symbol": "BTC-USDC",
            "side": "LONG",
            "exit_reason": "MANUAL",
            "entry_price": 90000.0,
            "exit_price": 91000.0,
            "filled_qty": 0.1,
            "realized_pnl_usdc": 100.0,
            "available_cash_usdc": 10000.0,
            "cooldown_type": null,
            "cooldown_seconds": 0,
            "timestamp_ms": 1700000000000
        }"#;
        let decoded: PositionClosedAlert = serde_json::from_str(legacy_json).unwrap();
        assert!(decoded.position_id.is_none());
        assert_eq!(decoded.s5_weight, 0.0);
    }

    #[test]
    fn test_all_new_v312_formatters_mobile_balance_escaping_and_icons() {
        let ctx = AlertContext {
            instance_badge: "LIVE·<ALPHA>&\"1\"".to_string(),
            tz_offset_secs: 36_000,
        };

        let sys = SystemTestAlert {
            execution_mode: "PAPER".to_string(),
            mariadb_version: "13.0.2-MariaDB".to_string(),
            risk_tier: RiskTier::Standard,
            leverage_multiplier: Some(1.0),
            total_equity_usdc: 10_000.0,
            available_cash_usdc: 6_500.0,
            reserved_order_cash_usdc: 500.0,
            committed_notional_usdc: 3_000.0,
            working_orders: 1,
            open_positions: 9,
            eligible_perps: 314,
            timestamp_ms: 1_700_000_000_000,
            crypto_open: Some(6),
            crypto_cap: Some(6),
            tradfi_open: Some(3),
            tradfi_cap: Some(3),
            crypto_markets: Some(179),
            tradfi_markets: Some(135),
            drawdown_tier: Some("NORMAL".to_string()),
            ctx: Some(ctx.clone()),
        };
        let sys_html = format_system_test_alert_html(&sys);
        assert_card_invariants(&sys_html, "SystemTestAlert");
        assert!(sys_html.starts_with("🛡️ "));
        assert!(sys_html.contains("S5 TradFi"));
        assert!(sys_html.contains("6/6 C · 3/3 T"));
        assert!(sys_html.contains("179 C · 135 T"));
        assert!(sys_html.contains("&lt;ALPHA&gt;&amp;&quot;1&quot;"));

        let cutover = CutoverReconcileAlert {
            execution_mode: "LIVE".to_string(),
            mariadb_version: "13.0.2-MariaDB".to_string(),
            risk_tier: RiskTier::Standard,
            leverage_multiplier: Some(1.0),
            discovered_perps: 314,
            cancelled_legacy_orders: 1,
            closed_legacy_positions: 2,
            total_equity_usdc: 10_000.0,
            available_cash_usdc: 9_000.0,
            timestamp_ms: 1_700_000_000_000,
            crypto_open: Some(4),
            crypto_cap: Some(6),
            tradfi_open: Some(2),
            tradfi_cap: Some(3),
            crypto_markets: Some(179),
            tradfi_markets: Some(135),
            drawdown_tier: Some("NORMAL".to_string()),
            ctx: Some(ctx.clone()),
        };
        let cutover_html = format_cutover_reconcile_html(&cutover);
        assert_card_invariants(&cutover_html, "CutoverReconcileAlert");
        assert!(cutover_html.starts_with("🛡️ "));
        assert!(cutover_html.contains("S5 TradFi"));

        let ptp = PartialTpAlert {
            symbol: "xyz:NVDA-USDC".to_string(),
            side: OrderSide::Long,
            position_id: Some(55),
            fill_price: 145.0,
            entry_price: 138.0,
            trimmed_qty: 4.5,
            remaining_qty: 5.5,
            trim_fraction: 0.45,
            realized_pnl_usdc: 31.50,
            realized_r: 1.05,
            new_stop_px: 139.0,
            available_cash_usdc: 7_500.0,
            s3_weight: 0.06,
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
            ..Default::default()
        };
        let ptp_html = format_partial_tp_html(&ptp);
        assert_card_invariants(&ptp_html, "PartialTpAlert");
        assert!(ptp_html.starts_with("🎯 "));
        assert!(ptp_html.contains("S5 TradFi +6.0%"));

        let digest = PortfolioDigestAlert {
            scheduled_slot: Some("08:00".to_string()),
            total_equity_usdc: 10_450.25,
            uncapped_equity_usdc: 10_450.25,
            available_cash_usdc: 4_120.00,
            reserved_cash_usdc: 0.0,
            committed_notional_usdc: 6_330.25,
            unrealized_pnl_usdc: 215.40,
            daily_pnl_usdc: 142.30,
            daily_return_pct: 1.38,
            weekly_pnl_usdc: 410.0,
            weekly_return_pct: 4.08,
            ytd_pnl_usdc: 1_250.0,
            ytd_return_pct: 13.59,
            gross_leverage_x: 0.61,
            net_leverage_x: 0.25,
            drawdown_pct: 1.2,
            drawdown_tier: "NORMAL".to_string(),
            run_mode: "ACTIVE".to_string(),
            market_regime: "BULL_EXPANSION".to_string(),
            crypto_open: 6,
            crypto_cap: 6,
            tradfi_open: 3,
            tradfi_cap: 3,
            working_orders: 0,
            s1_gross_weight: 0.55,
            s2_gross_weight: 0.0,
            s3_gross_weight: 0.0,
            s4_gross_weight: 0.0,
            s5_gross_weight: 0.12,
            top_positions: vec![PortfolioDigestPositionItem {
                symbol: "xyz:SP500-USDC<script>".to_string(),
                side: "LONG".to_string(),
                unrealized_pnl_usdc: 88.20,
                unrealized_pnl_pct: 3.12,
                sleeve_tag: "S5 TradFi".to_string(),
            }],
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let digest_html = format_portfolio_digest_html(&digest);
        assert_card_invariants(&digest_html, "PortfolioDigestAlert");
        assert!(digest_html.starts_with("📊 "));
        assert!(!digest_html.contains("<script>"));
        assert!(digest_html.contains("&lt;script&gt;"));

        let dd_warn = DrawdownTierAlert {
            previous_tier: "NORMAL".to_string(),
            new_tier: "TIER1_HALF_GROSS".to_string(),
            gross_multiplier: 0.50,
            uncapped_equity_usdc: 9_450.0,
            high_watermark_usdc: 10_000.0,
            drawdown_pct: 5.5,
            frozen_sleeve: None,
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let dd_warn_html = format_drawdown_tier_alert_html(&dd_warn);
        assert_card_invariants(&dd_warn_html, "DrawdownTierAlert(warn)");
        assert!(dd_warn_html.starts_with("🟡 "));

        let dd_rec = DrawdownTierAlert {
            previous_tier: "TIER1_HALF_GROSS".to_string(),
            new_tier: "NORMAL".to_string(),
            gross_multiplier: 1.0,
            uncapped_equity_usdc: 10_050.0,
            high_watermark_usdc: 10_050.0,
            drawdown_pct: 0.0,
            frozen_sleeve: None,
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let dd_rec_html = format_drawdown_tier_alert_html(&dd_rec);
        assert_card_invariants(&dd_rec_html, "DrawdownTierAlert(recovery)");
        assert!(dd_rec_html.starts_with("🟢 "));

        let s5_brake = S5DrawdownBrakeAlert {
            tripped: true,
            s5_total_pnl_usdc: -520.0,
            high_watermark_usdc: 20.0,
            drawdown_usdc: 540.0,
            drawdown_pct_of_equity: 5.4,
            max_drawdown_pct: 5.0,
            effective_equity_usdc: 10_000.0,
            cooldown_until_ms: Some(1_700_604_800_000),
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let s5_html = format_s5_dd_brake_alert_html(&s5_brake);
        assert_card_invariants(&s5_html, "S5DrawdownBrakeAlert");
        assert!(s5_html.starts_with("🟠 "));

        let daily_dd = DailyDrawdownHaltAlert {
            recovered: false,
            drawdown_pct: 15.2,
            max_daily_drawdown_pct: 15.0,
            peak_24h_equity_usdc: 10_000.0,
            latest_equity_usdc: 8_480.0,
            basis: "UNCAPPED_WALLET_EQUITY".to_string(),
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let daily_dd_html = format_daily_drawdown_halt_alert_html(&daily_dd);
        assert_card_invariants(&daily_dd_html, "DailyDrawdownHaltAlert");
        assert!(daily_dd_html.starts_with("🔴 "));
        assert!(daily_dd_html.contains("DAILY DRAWDOWN BREAKER HALT"));

        let daily_dd_recovered = DailyDrawdownHaltAlert {
            recovered: true,
            drawdown_pct: 4.1,
            max_daily_drawdown_pct: 15.0,
            peak_24h_equity_usdc: 10_000.0,
            latest_equity_usdc: 9_590.0,
            basis: "UNCAPPED_WALLET_EQUITY".to_string(),
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let daily_dd_rec_html = format_daily_drawdown_halt_alert_html(&daily_dd_recovered);
        assert_card_invariants(&daily_dd_rec_html, "DailyDrawdownHaltAlert_recovered");
        assert!(daily_dd_rec_html.starts_with("🟢 "));
        assert!(daily_dd_rec_html.contains("DAILY DRAWDOWN HALT RECOVERED"));
        assert!(daily_dd_rec_html.contains("New entries resumed"));

        let ruin = RuinHaltAlert {
            uncapped_equity_usdc: 42.10,
            min_equity_halt_usdc: 50.0,
            open_positions: 2,
            working_orders: 0,
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let ruin_html = format_ruin_halt_alert_html(&ruin);
        assert_card_invariants(&ruin_html, "RuinHaltAlert");
        assert!(ruin_html.starts_with("🔴 "));

        let adl = AutoDeleverageAlert {
            trigger_kind: "AUTO_DELEVERAGE_LIQ_BUFFER".to_string(),
            live_equity_usdc: 1_100.0,
            threshold_usdc: 1_350.0,
            maintenance_margin_usdc: Some(450.0),
            buffer_ratio_x: Some(2.44),
            min_buffer_mult: Some(3.0),
            working_cancelled: 1,
            open_closed: 1,
            affected_symbols: vec!["BTC-USDC".to_string()],
            detail: "Buffer < 3.0x & unsafe".to_string(),
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let adl_html = format_auto_deleverage_alert_html(&adl);
        assert_card_invariants(&adl_html, "AutoDeleverageAlert");
        assert!(adl_html.starts_with("🔴 "));
        assert!(adl_html.contains("Buffer &lt; 3.0x &amp; unsafe"));

        let run_drain = RunModeAlert {
            previous_mode: "ACTIVE".to_string(),
            effective_mode: "DRAIN".to_string(),
            working_orders_cancelled: 1,
            open_positions_closed: 0,
            remaining_open: 3,
            remaining_working: 0,
            realized_pnl_usdc: 0.0,
            reason: "Maintenance <window>".to_string(),
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let run_drain_html = format_run_mode_alert_html(&run_drain);
        assert_card_invariants(&run_drain_html, "RunModeAlert(DRAIN)");
        assert!(run_drain_html.starts_with("🛡️ "));
        assert!(run_drain_html.contains("Maintenance &lt;window&gt;"));

        let run_halt = RunModeAlert {
            effective_mode: "HALTED".to_string(),
            ..run_drain
        };
        let run_halt_html = format_run_mode_alert_html(&run_halt);
        assert_card_invariants(&run_halt_html, "RunModeAlert(HALTED)");
        assert!(run_halt_html.starts_with("🔴 "));

        let pm_crit = PriorityMonitorAlert {
            recovered: false,
            severity: "CRITICAL".to_string(),
            consecutive_error_ticks: 10,
            error_count: 3,
            failed_symbols: vec!["BTC-USDC".to_string()],
            detail: "Quote timeout".to_string(),
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let pm_crit_html = format_priority_monitor_alert_html(&pm_crit);
        assert_card_invariants(&pm_crit_html, "PriorityMonitorAlert(crit)");
        assert!(pm_crit_html.starts_with("🔴 "));

        let pm_rec = PriorityMonitorAlert {
            recovered: true,
            severity: "INFO".to_string(),
            consecutive_error_ticks: 0,
            error_count: 0,
            failed_symbols: vec![],
            detail: "1s loop healthy".to_string(),
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx.clone()),
        };
        let pm_rec_html = format_priority_monitor_alert_html(&pm_rec);
        assert_card_invariants(&pm_rec_html, "PriorityMonitorAlert(rec)");
        assert!(pm_rec_html.starts_with("🟢 "));

        let cap = CapEpochWarningAlert {
            cap_epoch_ms: 1_700_000_000_000,
            excluded_positions: vec!["ETH-USDC#12".to_string()],
            warnings: vec!["1 legacy position excluded <check>".to_string()],
            timestamp_ms: 1_700_000_000_000,
            ctx: Some(ctx),
        };
        let cap_html = format_cap_epoch_warning_alert_html(&cap);
        assert_card_invariants(&cap_html, "CapEpochWarningAlert");
        assert!(cap_html.starts_with("🟡 "));
        assert!(cap_html.contains("&lt;check&gt;"));
    }
}
