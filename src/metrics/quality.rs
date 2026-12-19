//! Recent per-record timings. Fills in a REST page share a receipt timestamp
//! but have individual trade timestamps and queue latencies.

mod book;
use crate::model::Feed;
pub(crate) use book::BookCheck;
use serde::Serialize;
use serde_json::{Value, json};
use std::{collections::VecDeque, sync::Mutex, time::Duration};

const CAPACITY: usize = 2048;
const WINDOW_MS: u64 = 60_000;
const IDLE_MS: u64 = 30_000;
const MIN_SAMPLES: usize = 20;
const QUEUE_TARGET_MS: u64 = 2;

#[derive(Clone, Copy)]
struct Sample {
    received_ms: u64,
    source: u64,
    event: u64,
    local_us: u64,
    book: BookCheck,
    // Adjacent presence flags avoid two padded Option<u64> discriminants.
    // No timestamp is reserved as a sentinel.
    has_source: bool,
    has_event: bool,
}

impl Sample {
    fn source_ms(&self) -> Option<u64> {
        self.has_source.then_some(self.source)
    }

    fn event_ms(&self) -> Option<u64> {
        self.has_event.then_some(self.event)
    }
}

#[derive(Default)]
pub struct Quality {
    rows: Mutex<VecDeque<Sample>>,
}

/// One reusable workspace per status request. Occupied only while a caller
/// needs distribution summaries, independent of the number of streams.
#[derive(Default)]
pub(crate) struct Scratch {
    rows: Vec<Sample>,
    receipt_intervals: Vec<i64>,
    ages: Vec<i64>,
    processing: Vec<i64>,
    delivery: Vec<i64>,
    queue: Vec<u64>,
}

#[derive(Serialize)]
struct Summary<T> {
    samples: usize,
    latest: Option<T>,
    p50: Option<T>,
    p95: Option<T>,
    p99: Option<T>,
    p999: Option<T>,
}

impl<T: Copy + Ord> Summary<T> {
    fn from_values(values: &mut [T]) -> Self {
        let latest = values.last().copied();
        let samples = values.len();
        values.sort_unstable();
        // Exact nearest rank. Below 1,000 samples p99.9 is the largest value.
        let percentile = |permille: usize| {
            (samples > 0).then(|| values[(samples * permille).div_ceil(1000) - 1])
        };
        Self {
            samples,
            latest,
            p50: percentile(500),
            p95: percentile(950),
            p99: percentile(990),
            p999: percentile(999),
        }
    }

    fn map<U>(self, convert: impl Fn(T) -> U) -> Summary<U> {
        Summary {
            samples: self.samples,
            latest: self.latest.map(&convert),
            p50: self.p50.map(&convert),
            p95: self.p95.map(&convert),
            p99: self.p99.map(&convert),
            p999: self.p999.map(convert),
        }
    }
}

// Retain negative clock differences instead of presenting them as zero delay.
fn difference(end: u64, start: u64) -> i64 {
    (i128::from(end) - i128::from(start)).clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

impl Quality {
    #[inline]
    pub fn record(
        &self,
        received_ms: u64,
        source_ms: Option<u64>,
        event_ms: Option<u64>,
        local: Duration,
        book: BookCheck,
    ) {
        let row = Sample {
            received_ms,
            source: source_ms.unwrap_or_default(),
            event: event_ms.unwrap_or_default(),
            has_source: source_ms.is_some(),
            has_event: event_ms.is_some(),
            local_us: local.as_micros().min(u128::from(u64::MAX)) as u64,
            book,
        };
        let mut rows = self.rows.lock().unwrap();
        if rows.len() == CAPACITY {
            rows.pop_front();
        }
        rows.push_back(row);
    }

    pub fn latest(&self) -> Option<(u64, Option<u64>)> {
        self.rows
            .lock()
            .unwrap()
            .back()
            .map(|r| (r.received_ms, r.source_ms().or(r.event_ms())))
    }

    pub fn reset(&self) {
        self.rows.lock().unwrap().clear();
    }

    #[cfg(test)]
    fn report(&self, state: &str, clock: impl FnOnce() -> u64, polling: bool, feed: Feed) -> Value {
        self.report_into(state, clock, polling, feed, &mut Scratch::default())
    }

    pub fn report_into(
        &self,
        state: &str,
        clock: impl FnOnce() -> u64,
        polling: bool,
        feed: Feed,
        scratch: &mut Scratch,
    ) -> Value {
        let Scratch {
            rows,
            receipt_intervals,
            ages,
            processing,
            delivery,
            queue,
        } = scratch;
        rows.clear();
        ages.clear();
        processing.clear();
        delivery.clear();
        receipt_intervals.clear();
        queue.clear();
        // Only two bounded copies under the writer lock. All filtering, sorting
        // and JSON construction run after release. Keep the last receipt time
        // available even when no sample remains inside the reporting window.
        // Reserve outside the critical section. A ring may wrap anywhere.
        rows.reserve(CAPACITY);
        {
            let guard = self.rows.lock().unwrap();
            let (head, tail) = guard.as_slices();
            rows.extend_from_slice(head);
            rows.extend_from_slice(tail);
        }
        // Read the clock after the copy so a concurrent receipt cannot look
        // like a clock rollback while the report waits for the lock.
        let now_ms = clock();
        let last = rows.last().copied();
        let since_update_ms = last.map(|r| difference(now_ms, r.received_ms));
        // Keep the previous receipt even when the pause before a new sample
        // crossed the window boundary. Sparse feeds and batches legitimately
        // have large or zero intervals. They do not imply lost updates.
        receipt_intervals.reserve(rows.len().saturating_sub(1));
        let mut book = matches!(feed, Feed::OrderBook | Feed::OrderBookL2 | Feed::BookTicker)
            .then(book::Report::default);
        queue.reserve(rows.len());
        if let Some(last) = last {
            if last.has_source {
                ages.reserve(rows.len());
            }
            if last.has_event {
                delivery.reserve(rows.len());
                if last.has_source {
                    processing.reserve(rows.len());
                }
            }
        }
        let mut negative_deltas = 0_usize;
        let mut clock_skew = false;
        for (index, row) in rows.iter().enumerate() {
            if now_ms.saturating_sub(row.received_ms) >= WINDOW_MS {
                continue;
            }
            let prior = index.checked_sub(1).map(|i| &rows[i]);
            clock_skew |= row.received_ms > now_ms;
            if let Some(prev) = prior {
                clock_skew |= row.received_ms < prev.received_ms;
                receipt_intervals.push(difference(row.received_ms, prev.received_ms));
            }
            if let Some(report) = &mut book {
                report.observe(row, prior);
            }
            queue.push(row.local_us);
            if let Some(source) = row.source_ms() {
                let age = difference(row.received_ms, source);
                ages.push(age);
                negative_deltas += usize::from(age < 0);
                if let Some(event) = row.event_ms() {
                    let exchange = difference(event, source);
                    processing.push(exchange);
                    negative_deltas += usize::from(exchange < 0);
                }
            }
            if let Some(event) = row.event_ms() {
                let transit = difference(row.received_ms, event);
                delivery.push(transit);
                negative_deltas += usize::from(transit < 0);
            }
        }

        let intervals = Summary::from_values(receipt_intervals);
        // The summary sorts in place after retaining the most recent value.
        let max_receipt_interval = receipt_intervals.last().copied();
        let trade = feed.is_trade();
        let minimum = if trade { MIN_SAMPLES } else { 5 };
        let last_source = last.and_then(|row| row.source_ms());
        let ages = Summary::from_values(ages);
        let queue = Summary::from_values(queue).map(super::milliseconds);
        let limit_ms = if polling { 2000 } else { 500 };
        clock_skew |= negative_deltas > 0;
        let stale = last.is_some_and(|r| now_ms.saturating_sub(r.received_ms) >= IDLE_MS);
        let slow_age = ages.p95.is_some_and(|ms| ms > limit_ms);
        let slow_queue = queue.p999.is_some_and(|ms| ms >= QUEUE_TARGET_MS as f64);

        let (assessment, reason) = match state {
            "paused" => ("paused", "Collection is paused."),
            "suspended" => ("suspended", "Collection is suspended by a storage limit."),
            "connecting" => ("connecting", "Waiting for the exchange connection."),
            "retrying" => (
                "retrying",
                "The feed was interrupted. Reconnecting to the exchange.",
            ),
            "failed" => ("failed", "Collection failed. Check the stream error."),
            "live" if clock_skew => (
                "clock_skew",
                "Timestamps are out of order. Check clock synchronization and exchange event times.",
            ),
            "live" if feed == Feed::Liquidations && (stale || last.is_none()) => (
                "waiting",
                "Listening for liquidation reports. Long gaps between reports are normal.",
            ),
            "live" if stale => (
                "idle",
                "No update received for at least 30 seconds. The market may be quiet.",
            ),
            "live" if queue.samples < minimum => (
                "insufficient",
                if trade {
                    "Waiting for at least 20 trades in the last 60 seconds."
                } else {
                    "Waiting for at least 5 updates in the last 60 seconds."
                },
            ),
            "live" if slow_queue && slow_age => (
                "slow",
                "Data age and local queue latency both exceed their targets.",
            ),
            "live" if slow_queue => ("slow", "Local queue p99.9 reached or exceeded 2 ms."),
            "live" if ages.samples == 0 => (
                "no_timestamp",
                "The exchange omits the source time. Only local processing and time since receipt can be measured.",
            ),
            "live" if slow_age && polling => (
                "slow",
                "Data age p95 exceeded 2 seconds on the polling feed.",
            ),
            "live" if slow_age => (
                "slow",
                "Data age p95 exceeded 500 ms on the WebSocket feed.",
            ),
            "live" => (
                "healthy",
                "Recent data age and local queue latency are within target.",
            ),
            _ => ("insufficient", "The stream state is unknown."),
        };
        let mut result = json!({
            "assessment": assessment,
            "reason": reason,
            "window_ms": WINDOW_MS,
            "capacity": CAPACITY,
            "samples": queue.samples,
            "server_ms": now_ms,
            (if trade { "since_trade_ms" } else { "since_source_ms" }): last_source.map(|ms| difference(now_ms, ms)),
            "last_received_ms": last.map(|r| r.received_ms),
            (if trade { "last_trade_ms" } else { "last_source_ms" }): last_source,
            "last_event_ms": last.and_then(|r| r.event_ms()),
            "since_update_ms": since_update_ms,
            "negative_deltas": negative_deltas,
            "clock_skew": clock_skew,
            (if trade { "trade_age_ms" } else { "source_age_ms" }): ages,
            "exchange_processing_ms": Summary::from_values(processing),
            "delivery_ms": Summary::from_values(delivery),
            "local_queue_ms": queue,
            "receipt_interval_ms": intervals,
            "max_receipt_interval_ms": max_receipt_interval,
            "thresholds": {
                (if trade { "trade_age_p95_ms" } else { "source_age_p95_ms" }): limit_ms,
                "local_queue_p999_ms": QUEUE_TARGET_MS,
                "idle_ms": IDLE_MS,
                "min_samples": minimum
            }
        });
        if let Some(report) = book {
            result["order_book"] = json!(report);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::recorded_trades;
    use std::time::Instant;

    #[test]
    fn recorded_websocket_timestamps_separate_processing_and_delivery() {
        let quality = Quality::default();
        let start = Instant::now();
        let captures: Value =
            serde_json::from_str(include_str!("../../tests/data/binance.json")).unwrap();
        let frame = &captures["aggregate"];
        let received = frame["received_ms"].as_u64().unwrap();
        let trade = frame["data"]["T"].as_u64().unwrap();
        let event = frame["data"]["E"].as_u64().unwrap();
        let elapsed = start.elapsed();
        quality.record(
            received,
            Some(trade),
            Some(event),
            elapsed,
            BookCheck::default(),
        );
        let report = quality.report("live", || received, false, Feed::Trades);
        assert_eq!(report["server_ms"], received);
        assert_eq!(report["since_trade_ms"], received - trade);
        assert_eq!(report["assessment"], "insufficient");
        assert_eq!(report["trade_age_ms"]["latest"], received - trade);
        assert_eq!(report["exchange_processing_ms"]["p50"], event - trade);
        assert_eq!(report["delivery_ms"]["p95"], received - event);
        assert_eq!(report["thresholds"]["local_queue_p999_ms"], 2);
        for field in ["latest", "p50", "p95", "p99", "p999"] {
            assert_eq!(
                report["local_queue_ms"][field],
                elapsed.as_micros() as f64 / 1_000.0
            );
        }
        assert_eq!(
            quality.report("paused", || received, false, Feed::Trades)["assessment"],
            "paused"
        );
        assert_eq!(
            quality.report("retrying", || received, false, Feed::Trades)["assessment"],
            "retrying"
        );
        assert_eq!(
            quality.report("live", || event, false, Feed::Trades)["assessment"],
            "clock_skew"
        );
        quality.reset();
        let empty = quality.report("live", || received, false, Feed::Trades);
        assert!(empty["since_trade_ms"].is_null());
        assert_eq!(empty["samples"], 0);
        assert!(empty["local_queue_ms"]["p50"].is_null());
        assert!(empty["last_received_ms"].is_null());
    }

    #[test]
    fn shared_workspace_preserves_wrapped_receipts_and_clears_between_streams() {
        let rows = recorded_trades();
        let latest = rows.last().unwrap().received_ms;
        let trades = Quality::default();
        let empty = Quality::default();
        let mut scratch = Scratch::default();
        let started = Instant::now();
        // Replay the same captured page through the wrap point. No receipt
        // timestamps or trade prices are generated for this test.
        let page = rows.iter().filter(|row| row.received_ms == latest);
        for row in page.cycle().take(CAPACITY + 1) {
            trades.record(
                row.received_ms,
                Some(row.trade_ms),
                row.event_ms,
                started.elapsed(),
                BookCheck::default(),
            );
        }
        let report = trades.report_into("live", || latest, true, Feed::Trades, &mut scratch);
        assert_eq!(report["samples"], CAPACITY);
        assert_eq!(report["receipt_interval_ms"]["samples"], CAPACITY - 1);
        assert_eq!(report["max_receipt_interval_ms"], 0);
        assert_eq!(report["trade_age_ms"]["samples"], CAPACITY);
        assert_eq!(
            empty.report_into("live", || latest, false, Feed::OrderBookL2, &mut scratch),
            empty.report("live", || latest, false, Feed::OrderBookL2)
        );
        assert_eq!(
            report,
            trades.report_into("live", || latest, true, Feed::Trades, &mut scratch)
        );
    }

    #[test]
    fn captured_rest_pages_expire_and_have_no_event_latency() {
        let quality = Quality::default();
        let start = Instant::now();
        let trades = recorded_trades();
        let latest = trades.last().unwrap().received_ms;
        let pause_ms = latest - trades[0].received_ms;
        let mut ages = Vec::new();
        for row in trades {
            quality.record(
                row.received_ms,
                Some(row.trade_ms),
                row.event_ms,
                start.elapsed(),
                BookCheck::default(),
            );
            if row.received_ms == latest {
                ages.push(latest - row.trade_ms);
            }
        }
        ages.sort_unstable();
        let report = quality.report("live", || latest, true, Feed::Trades);
        assert_eq!(report["samples"], ages.len());
        assert_eq!(
            report["trade_age_ms"]["p95"],
            ages[ages.len() - 1 - ages.len() / 20]
        );
        assert_eq!(report["delivery_ms"]["samples"], 0);
        assert!(report.get("order_book").is_none());
        assert!(pause_ms > WINDOW_MS);
        assert_eq!(report["max_receipt_interval_ms"], pause_ms);
        assert_eq!(report["receipt_interval_ms"]["samples"], ages.len());
        assert_eq!(report["receipt_interval_ms"]["latest"], 0);
        assert!(report["exchange_processing_ms"]["p50"].is_null());
        let idle = quality.report("live", || latest + WINDOW_MS, true, Feed::Trades);
        assert_eq!(idle["samples"], 0);
        assert_eq!(idle["assessment"], "idle");
        assert_eq!(idle["since_update_ms"], WINDOW_MS);
        assert_eq!(idle["last_received_ms"], latest);
        assert!(idle["max_receipt_interval_ms"].is_null());
        assert_eq!(idle["receipt_interval_ms"]["samples"], 0);
    }

    #[test]
    fn captured_books_report_timestamp_replay_without_inventing_missing_ids() {
        use crate::model::{MarketData, Observation};

        #[derive(serde::Deserialize)]
        struct Capture {
            records: Vec<Observation>,
        }
        let captures: Vec<Capture> =
            serde_json::from_str(include_str!("../../tests/data/market-records.json")).unwrap();
        let mut checked = 0;
        for capture in captures {
            let first = &capture.records[0];
            if !matches!(first.data, MarketData::OrderBook { .. }) {
                continue;
            }
            let second = &capture.records[1];
            let quality = Quality::default();
            let push = |row: &Observation| {
                let start = Instant::now();
                row.validate(Feed::OrderBook).unwrap();
                let book = BookCheck::inspect(&row.data);
                quality.record(
                    row.received_ms,
                    row.source_ms,
                    row.event_ms,
                    start.elapsed(),
                    book,
                );
            };
            let report = || quality.report("live", || second.received_ms, false, Feed::OrderBook);
            push(first);
            push(second);
            let regular = report();
            assert_eq!(regular["samples"], 2);
            assert_eq!(regular["receipt_interval_ms"]["samples"], 1);
            assert_eq!(
                regular["receipt_interval_ms"]["latest"],
                second.received_ms - first.received_ms
            );
            for field in [
                "locked",
                "crossed",
                "unordered",
                "missing_side",
                "source_repeats",
                "source_regressions",
            ] {
                assert_eq!(regular["order_book"][field], 0);
            }

            // Replay two original observations in reverse order, including
            // one repeat. Spot books here have no exchange timestamp.
            push(second);
            push(first);
            let replay = report();
            assert_eq!(replay["samples"], 4);
            assert_eq!(replay["clock_skew"], true);
            assert_eq!(
                replay["receipt_interval_ms"]["latest"],
                difference(first.received_ms, second.received_ms)
            );
            let dated = u64::from(first.source_ms.is_some());
            assert_eq!(replay["order_book"]["source_repeats"], dated);
            assert_eq!(replay["order_book"]["source_regressions"], dated);
            checked += 1;
        }
        assert_eq!(checked, 2);
    }
}
