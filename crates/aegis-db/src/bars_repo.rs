//! Historical & live OHLCV candle series repository (`aegis-db::bars_repo`).

use crate::engine::DatabaseManager;
use crate::row_decode::{
    decimal_param, row_get_f64, row_get_i64, row_get_string, DEC_20_10_MAX_ABS, DEC_20_8_MAX_ABS,
    DEC_24_8_MAX_ABS,
};
use aegis_core::{now_ms, timeframe_to_ms, AegisError, OhlcvBar, Result};
use mysql::params;
use mysql::prelude::*;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct BarUpsertInput {
    pub asset_id: i64,
    pub timeframe: String,
    pub timestamp_ms: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub funding_rate: f64,
}

struct PreparedBarRow<'a> {
    asset_id: i64,
    timeframe: &'a str,
    timestamp_ms: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    funding_rate: String,
}

fn row_to_ohlcv_bar(r: &mysql::Row) -> OhlcvBar {
    OhlcvBar {
        id: row_get_i64(r, 0, 0),
        asset_id: row_get_i64(r, 1, 0),
        timeframe: row_get_string(r, 2, ""),
        timestamp_ms: row_get_i64(r, 3, 0),
        open: row_get_f64(r, 4, 0.0),
        high: row_get_f64(r, 5, 0.0),
        low: row_get_f64(r, 6, 0.0),
        close: row_get_f64(r, 7, 0.0),
        volume: row_get_f64(r, 8, 0.0),
        funding_rate: row_get_f64(r, 9, 0.0),
        created_at_ms: row_get_i64(r, 10, 0),
        updated_at_ms: row_get_i64(r, 11, 0),
    }
}

impl DatabaseManager {
    /// Batch upserts OHLCV candles for any supported timeframe.
    pub fn upsert_ohlcv_bars(&self, bars: &[BarUpsertInput]) -> Result<usize> {
        if bars.is_empty() {
            return Ok(0);
        }
        let mut prepared = Vec::with_capacity(bars.len());
        for b in bars {
            prepared.push(PreparedBarRow {
                asset_id: b.asset_id,
                timeframe: b.timeframe.trim(),
                timestamp_ms: b.timestamp_ms,
                open: decimal_param(b.open, 8, DEC_20_8_MAX_ABS)?,
                high: decimal_param(b.high, 8, DEC_20_8_MAX_ABS)?,
                low: decimal_param(b.low, 8, DEC_20_8_MAX_ABS)?,
                close: decimal_param(b.close, 8, DEC_20_8_MAX_ABS)?,
                volume: decimal_param(b.volume, 8, DEC_24_8_MAX_ABS)?,
                funding_rate: decimal_param(b.funding_rate, 10, DEC_20_10_MAX_ABS)?,
            });
        }

        let ts = now_ms();
        let mut conn = self.get_conn()?;
        let mut tx = conn
            .start_transaction(mysql::TxOpts::default())
            .map_err(|e| AegisError::Database(format!("Failed to start bars tx: {e}")))?;

        let stmt = tx
            .prep(
                r#"INSERT INTO ohlcv_bars
                   (asset_id, timeframe, timestamp_ms, open, high, low, close, volume, funding_rate, created_at_ms, updated_at_ms)
                   VALUES (:aid, :tf, :ts_ms, :o, :h, :l, :c, :v, :fr, :now, :now)
                   ON DUPLICATE KEY UPDATE
                   open = VALUES(open),
                   high = VALUES(high),
                   low = VALUES(low),
                   close = VALUES(close),
                   volume = VALUES(volume),
                   funding_rate = IF(ABS(VALUES(funding_rate)) > 1e-12, VALUES(funding_rate), funding_rate),
                   updated_at_ms = VALUES(updated_at_ms)"#,
            )
            .map_err(|e| AegisError::Database(format!("Failed to prepare OHLCV bar upsert: {e}")))?;

        tx.exec_batch(
            &stmt,
            prepared.iter().map(|b| {
                params! {
                    "aid" => b.asset_id,
                    "tf" => b.timeframe,
                    "ts_ms" => b.timestamp_ms,
                    "o" => &b.open,
                    "h" => &b.high,
                    "l" => &b.low,
                    "c" => &b.close,
                    "v" => &b.volume,
                    "fr" => &b.funding_rate,
                    "now" => ts,
                }
            }),
        )
        .map_err(|e| AegisError::Database(format!("Failed to upsert OHLCV bars batch: {e}")))?;
        drop(stmt);

        tx.commit()
            .map_err(|e| AegisError::Database(format!("Failed to commit OHLCV bars: {e}")))?;
        Ok(bars.len())
    }

    /// Fetches the most recent `limit` OHLCV bars for `(asset_id, timeframe)` ordered chronologically (`timestamp_ms ASC`).
    pub fn get_ohlcv_bars(
        &self,
        asset_id: i64,
        timeframe: &str,
        limit: usize,
    ) -> Result<Vec<OhlcvBar>> {
        let mut conn = self.get_conn()?;
        let rows: Vec<mysql::Row> = conn
            .exec(
                r#"SELECT id, asset_id, timeframe, timestamp_ms, open, high, low, close, volume, funding_rate, created_at_ms, updated_at_ms
                   FROM ohlcv_bars
                   WHERE asset_id = :aid AND timeframe = :tf
                   ORDER BY timestamp_ms DESC
                   LIMIT :lim"#,
                params! {
                    "aid" => asset_id,
                    "tf" => timeframe,
                    "lim" => limit.max(1) as u64,
                },
            )
            .map_err(|e| AegisError::Database(format!("get_ohlcv_bars failed: {e}")))?;

        let mut bars: Vec<OhlcvBar> = rows.iter().map(row_to_ohlcv_bar).collect();
        bars.reverse();
        Ok(bars)
    }

    /// Fetches all OHLCV bars across all assets for `timeframe` in `[since_ms, until_ms]`
    /// grouped by `asset_id` and sorted chronologically (`timestamp_ms ASC`) using `idx_bars_tf_ts` (`R14-M15`).
    pub fn get_ohlcv_bars_window(
        &self,
        timeframe: &str,
        since_ms: i64,
        until_ms: i64,
    ) -> Result<HashMap<i64, Vec<OhlcvBar>>> {
        if since_ms > until_ms {
            return Ok(HashMap::new());
        }
        let mut conn = self.get_conn()?;
        let rows: Vec<mysql::Row> = conn
            .exec(
                r#"SELECT id, asset_id, timeframe, timestamp_ms, open, high, low, close, volume, funding_rate, created_at_ms, updated_at_ms
                   FROM ohlcv_bars
                   WHERE timeframe = :tf
                     AND timestamp_ms >= :since_ms
                     AND timestamp_ms <= :until_ms
                   ORDER BY asset_id ASC, timestamp_ms ASC"#,
                params! {
                    "tf" => timeframe.trim(),
                    "since_ms" => since_ms,
                    "until_ms" => until_ms,
                },
            )
            .map_err(|e| AegisError::Database(format!("get_ohlcv_bars_window failed: {e}")))?;

        let mut grouped: HashMap<i64, Vec<OhlcvBar>> = HashMap::new();
        for r in &rows {
            let bar = row_to_ohlcv_bar(r);
            grouped.entry(bar.asset_id).or_default().push(bar);
        }
        Ok(grouped)
    }

    /// Causally backfills `ohlcv_bars.funding_rate` for `(asset_id, timeframe)` by averaging
    /// finite hourly funding events falling within each bar's half-open window
    /// `[bar.timestamp_ms, bar.timestamp_ms + tf_ms)` inside a single transaction.
    pub fn backfill_ohlcv_funding_rates(
        &self,
        asset_id: i64,
        timeframe: &str,
        hourly_events: &[(i64, f64)],
    ) -> Result<usize> {
        let tf = timeframe.trim();
        let tf_ms = timeframe_to_ms(tf).ok_or_else(|| {
            AegisError::Validation(format!(
                "Unsupported timeframe '{tf}' for backfill_ohlcv_funding_rates"
            ))
        })?;
        if hourly_events.is_empty() {
            return Ok(0);
        }
        let mut sorted_events: Vec<(i64, f64)> = hourly_events
            .iter()
            .copied()
            .filter(|(_, rate)| rate.is_finite())
            .collect();
        if sorted_events.is_empty() {
            return Ok(0);
        }
        sorted_events.sort_by_key(|(ts, _)| *ts);

        let min_event_ts = sorted_events.first().map(|(ts, _)| *ts).unwrap_or(0);
        let max_event_ts = sorted_events.last().map(|(ts, _)| *ts).unwrap_or(0);
        let min_bar_ts = min_event_ts.saturating_sub(tf_ms);
        let max_bar_ts = max_event_ts;

        let mut conn = self.get_conn()?;
        let mut tx = conn
            .start_transaction(mysql::TxOpts::default())
            .map_err(|e| {
                AegisError::Database(format!("Failed to start funding backfill tx: {e}"))
            })?;

        let rows: Vec<mysql::Row> = tx
            .exec(
                r#"SELECT id, timestamp_ms
                   FROM ohlcv_bars
                   WHERE asset_id = :aid
                     AND timeframe = :tf
                     AND timestamp_ms >= :min_bar_ts
                     AND timestamp_ms <= :max_bar_ts
                   ORDER BY timestamp_ms ASC"#,
                params! {
                    "aid" => asset_id,
                    "tf" => tf,
                    "min_bar_ts" => min_bar_ts,
                    "max_bar_ts" => max_bar_ts,
                },
            )
            .map_err(|e| {
                AegisError::Database(format!("backfill_ohlcv_funding_rates bar load failed: {e}"))
            })?;

        let bars: Vec<(i64, i64)> = rows
            .iter()
            .map(|r| (row_get_i64(r, 0, 0), row_get_i64(r, 1, 0)))
            .collect();
        let computed = compute_causal_funding_averages(&bars, tf_ms, &sorted_events);
        if computed.is_empty() {
            tx.commit().map_err(|e| {
                AegisError::Database(format!("Failed to commit empty funding backfill tx: {e}"))
            })?;
            return Ok(0);
        }

        let mut prepared_updates: Vec<(i64, String)> = Vec::with_capacity(computed.len());
        for (bar_id, avg_rate) in computed {
            prepared_updates.push((bar_id, decimal_param(avg_rate, 10, DEC_20_10_MAX_ABS)?));
        }

        let ts = now_ms();
        let stmt = tx
            .prep(
                r#"UPDATE ohlcv_bars
                   SET funding_rate = :fr,
                       updated_at_ms = :now
                   WHERE id = :id"#,
            )
            .map_err(|e| {
                AegisError::Database(format!(
                    "Failed to prepare funding backfill update statement: {e}"
                ))
            })?;

        tx.exec_batch(
            &stmt,
            prepared_updates.iter().map(|(bar_id, fr)| {
                params! {
                    "id" => *bar_id,
                    "fr" => fr,
                    "now" => ts,
                }
            }),
        )
        .map_err(|e| {
            AegisError::Database(format!(
                "Failed to batch update ohlcv_bars funding_rate: {e}"
            ))
        })?;
        drop(stmt);

        tx.commit().map_err(|e| {
            AegisError::Database(format!("Failed to commit funding backfill tx: {e}"))
        })?;
        Ok(prepared_updates.len())
    }
}

/// Causally averages finite funding events falling in `[bar_ts, bar_ts + tf_ms)` for each bar.
/// Expects `sorted_events` to be finite and sorted ascending by timestamp.
pub(crate) fn compute_causal_funding_averages(
    bars: &[(i64, i64)],
    tf_ms: i64,
    sorted_events: &[(i64, f64)],
) -> Vec<(i64, f64)> {
    if bars.is_empty() || sorted_events.is_empty() || tf_ms <= 0 {
        return Vec::new();
    }
    let mut updates = Vec::with_capacity(bars.len());
    for &(bar_id, bar_ts) in bars {
        let bar_end = bar_ts.saturating_add(tf_ms);
        let start_idx = sorted_events.partition_point(|(ts, _)| *ts < bar_ts);
        let end_idx = sorted_events.partition_point(|(ts, _)| *ts < bar_end);
        if end_idx > start_idx {
            let slice = &sorted_events[start_idx..end_idx];
            let sum: f64 = slice.iter().map(|(_, rate)| *rate).sum();
            let avg = sum / (slice.len() as f64);
            if avg.is_finite() {
                updates.push((bar_id, avg));
            }
        }
    }
    updates
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compute_causal_funding_averages_half_open_windows() {
        let h = 3_600_000_i64;
        let tf_4h = timeframe_to_ms("4h").expect("4h timeframe");
        let base = 1_700_000_000_000_i64;
        let bars = vec![(1, base), (2, base + tf_4h), (3, base + 2 * tf_4h)];

        // Events: one before bar 1 (ignored), three in bar 1, boundary event at base + 4h in bar 2,
        // and no events in bar 3.
        let mut events = vec![
            (base + 4 * h, -0.0002),
            (base + 2 * h, 0.0003),
            (base - 1, 0.9999),
            (base, 0.0001),
            (base + 3 * h, 0.0005),
            (base + 5 * h, -0.0004),
            (base + 8 * h, 0.0009), // strictly outside bar 2 [base+4h, base+8h), falls in bar 3
        ];
        events.sort_by_key(|(ts, _)| *ts);

        let updates = compute_causal_funding_averages(&bars, tf_4h, &events);
        assert_eq!(updates.len(), 3);
        assert_eq!(updates[0].0, 1);
        assert!((updates[0].1 - 0.0003).abs() < 1e-12); // (0.0001 + 0.0003 + 0.0005) / 3
        assert_eq!(updates[1].0, 2);
        assert!((updates[1].1 - (-0.0003)).abs() < 1e-12); // (-0.0002 + -0.0004) / 2
        assert_eq!(updates[2].0, 3);
        assert!((updates[2].1 - 0.0009).abs() < 1e-12);
    }

    #[test]
    fn test_compute_causal_funding_averages_skips_unmatched_bars_and_empty_inputs() {
        let tf_1h = timeframe_to_ms("1h").expect("1h timeframe");
        let base = 1_700_000_000_000_i64;
        let bars = vec![(10, base), (11, base + tf_1h), (12, base + 2 * tf_1h)];
        let events = vec![(base + tf_1h + 60_000, 0.000125)];

        let updates = compute_causal_funding_averages(&bars, tf_1h, &events);
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].0, 11);
        assert!((updates[0].1 - 0.000125).abs() < 1e-12);

        assert!(compute_causal_funding_averages(&[], tf_1h, &events).is_empty());
        assert!(compute_causal_funding_averages(&bars, tf_1h, &[]).is_empty());
        assert!(compute_causal_funding_averages(&bars, 0, &events).is_empty());
    }
}
