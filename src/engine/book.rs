//! One book per subscription. Only validated projections cross the writer queue.
//! A reconnect invalidates the entire local book, even if IDs appear adjacent.
use super::depth::Depth;
use crate::model::{BookKind, BookReason, MarketData, Observation, Subscription, books::Mode};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};

#[derive(Debug)]
pub(crate) enum BookFault {
    Sequence,
    Checksum,
}
impl std::fmt::Display for BookFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Sequence => "Lost order book continuity",
            Self::Checksum => "Order book checksum mismatch",
        })
    }
}
impl std::error::Error for BookFault {}

#[derive(Default)]
pub(super) struct SyncStats {
    synced: AtomicBool,
    queued: AtomicU64,
    written: AtomicU64,
    retired: AtomicU64,
    resyncs: AtomicU64,
    refills: AtomicU64,
    sequence_gaps: AtomicU64,
    checksum_errors: AtomicU64,
    pub request_checkpoint: AtomicBool,
}

pub(super) struct Publication<'a> {
    stats: &'a SyncStats,
    sequence: u64,
}

impl Publication<'_> {
    pub fn can_seed(&self) -> bool {
        self.sequence > self.stats.retired.load(Acquire)
    }
}

impl Drop for Publication<'_> {
    fn drop(&mut self) {
        self.stats.written.store(self.sequence, Release);
    }
}

impl SyncStats {
    pub fn invalidate(&self, fault: Option<&BookFault>) {
        // Retire the entire old FIFO prefix, including any row blocked on
        // disk. This remains valid if the interrupt send is cancelled or
        // several connections fail before the writer catches up.
        self.retired.store(self.queued.load(Relaxed), Release);
        self.synced.store(false, Release);
        match fault {
            Some(BookFault::Sequence) => self.sequence_gaps.fetch_add(1, Relaxed),
            Some(BookFault::Checksum) => self.checksum_errors.fetch_add(1, Relaxed),
            None => return,
        };
    }

    pub fn accepted(&self, gap: bool) {
        if gap {
            self.resyncs.fetch_add(1, Relaxed);
        }
        self.synced.store(true, Release);
    }

    // A producer may have resynchronized while the writer still holds
    // frames from the previous connection. Never seed a new written
    // reader from that older book. Admitted delivery has its own ring.
    pub fn enqueued(&self) {
        self.queued.fetch_add(1, Relaxed);
    }

    // One writer handles these rows in exactly the enqueue order.
    pub fn writing(&self) -> Publication<'_> {
        Publication {
            stats: self,
            sequence: self.written.load(Relaxed) + 1,
        }
    }

    pub fn can_replay(&self, written: bool) -> bool {
        self.synced() && (!written || self.written.load(Acquire) == self.queued.load(Relaxed))
    }

    pub fn refilled(&self) {
        self.refills.fetch_add(1, Relaxed);
    }

    pub fn synced(&self) -> bool {
        self.synced.load(Acquire)
    }

    pub fn report(&self, state: &str) -> Value {
        let sync_state = match state {
            "failed" | "paused" | "suspended" | "stale" => state,
            "live" if self.synced.load(Relaxed) => "synced",
            _ => "syncing",
        };
        json!({
            "sync_state":sync_state,
            "resync_count":self.resyncs.load(Relaxed),
            "reserve_refills":self.refills.load(Relaxed),
            "sequence_gaps":self.sequence_gaps.load(Relaxed),
            "checksum_errors":self.checksum_errors.load(Relaxed),
        })
    }
}

pub(super) struct Book {
    levels: Depth,
    depth: u16,
    interval: u64,
    sampled: bool,
    prior: bool,
    last_full: Option<u64>,
}

impl Book {
    pub fn new(config: &Subscription, prior: bool) -> Self {
        let depth = config.depth.expect("normalized L2 subscription");
        let capacity = match config.exchange.as_str() {
            "binance" | "mexc" => crate::model::books::REST_SEED_DEPTH,
            "hyperliquid" => 20,
            "bitget" if depth == 200 => 1000,
            "gate" => 400,
            "bingx" if config.market == crate::model::Market::Spot => 1024,
            "htx" if config.market == crate::model::Market::Futures && depth < 150 => 20,
            "htx" => 150,
            "kucoin" => 500,
            _ => usize::from(depth),
        };
        Self {
            levels: Depth::with_reserve(
                depth,
                capacity,
                matches!(config.exchange.as_str(), "binance" | "mexc"),
            ),
            depth,
            interval: config.interval_ms(),
            sampled: config.book_options().unwrap().mode == Mode::SnapshotDiff,
            prior,
            last_full: None,
        }
    }

    pub(crate) fn book_price(&self, bid: bool, index: usize) -> Option<&str> {
        self.last_full?;
        self.levels.book_price(bid, index)
    }

    pub(super) fn live_depth(&mut self) -> Option<&mut Depth> {
        self.last_full.map(|_| &mut self.levels)
    }

    pub fn disconnected(&mut self) {
        self.last_full = None;
    }

    pub fn project(
        &mut self,
        snapshot: bool,
        row: &mut Observation,
        checksum: Option<i32>,
        stats: &SyncStats,
    ) -> Result<bool> {
        let MarketData::OrderBook {
            bids,
            asks,
            quantity_unit,
        } = &mut row.data
        else {
            anyhow::bail!("Invalid order book source")
        };
        let now = row.received_ms;
        // The first real event in a window carries its post-update state. Never
        // synthesize quotes or timestamps for a quiet book at the boundary.
        let reason = match self.last_full {
            None => {
                ensure!(snapshot, BookFault::Sequence);
                Some(if self.prior {
                    BookReason::Resync
                } else {
                    BookReason::Sync
                })
            }
            Some(_) if snapshot && !self.sampled => Some(BookReason::Reset),
            Some(last) if now / self.interval != last / self.interval => Some(BookReason::Window),
            Some(last)
                if now.saturating_sub(last) >= 60_000
                    || (stats.request_checkpoint.load(Relaxed)
                        && now.saturating_sub(last) >= 1_000) =>
            {
                Some(BookReason::Checkpoint)
            }
            _ => None,
        };
        let change = self.levels.apply(
            snapshot,
            std::mem::take(bids),
            std::mem::take(asks),
            checksum,
            reason.is_some(),
        )?;
        let gap = matches!(reason, Some(BookReason::Resync | BookReason::Reset));
        if reason.is_some() {
            self.last_full = Some(now);
            self.prior = true;
            stats.request_checkpoint.store(false, Relaxed);
        }
        row.data = MarketData::OrderBookL2 {
            kind: if reason.is_some() {
                BookKind::Snapshot
            } else {
                BookKind::Delta
            },
            reason,
            gap,
            book_mode: reason.map(|_| {
                if self.sampled {
                    Mode::SnapshotDiff
                } else {
                    Mode::Incremental
                }
            }),
            depth: self.depth,
            bids: change.bids,
            asks: change.asks,
            best_bid: change.best_bid,
            best_ask: change.best_ask,
            best_bid_qty: change.best_bid_qty,
            best_ask_qty: change.best_ask_qty,
            quantity_unit: std::mem::take(quantity_unit),
        };
        Ok(gap)
    }
}

pub(super) fn ticker(row: &mut Observation) -> Result<()> {
    if matches!(row.data, MarketData::BookTicker { .. }) {
        return Ok(());
    }
    row.validate_source(crate::model::Feed::OrderBook)?;
    row.sort_snapshot()?;
    let MarketData::OrderBook {
        bids,
        asks,
        quantity_unit,
    } = &mut row.data
    else {
        anyhow::bail!("Invalid top-of-book source")
    };
    let [best_bid, best_bid_qty] = std::mem::take(bids)
        .into_iter()
        .next()
        .context("Missing bid")?;
    let [best_ask, best_ask_qty] = std::mem::take(asks)
        .into_iter()
        .next()
        .context("Missing ask")?;
    row.data = MarketData::BookTicker {
        best_bid,
        best_ask,
        best_bid_qty,
        best_ask_qty,
        quantity_unit: std::mem::take(quantity_unit),
    };
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Feed, Market};

    fn captured() -> (Subscription, Vec<Observation>) {
        let captures: Vec<Value> =
            serde_json::from_str(include_str!("../../tests/data/market-records.json")).unwrap();
        let sample = captures
            .into_iter()
            .find(|v| v["config"]["market"] == "spot" && v["config"]["feed"] == "order_book")
            .unwrap();
        let mut cfg: Subscription = serde_json::from_value(sample["config"].clone()).unwrap();
        assert_eq!(cfg.market, Market::Spot);
        cfg.feed = Feed::OrderBookL2;
        (
            cfg.normalized().unwrap(),
            serde_json::from_value(sample["records"].clone()).unwrap(),
        )
    }

    #[test]
    fn reversed_snapshots_retain_source_warning_and_publish_best_first() -> Result<()> {
        use crate::metrics::quality::BookCheck;
        let (_, mut rows) = captured();
        let mut row = rows.remove(0);
        let expected = serde_json::to_value(&row)?;
        let MarketData::OrderBook { bids, asks, .. } = &mut row.data else {
            unreachable!()
        };
        bids.reverse();
        asks.reverse();
        row.validate_source(Feed::OrderBook)?;
        assert!(row.validate(Feed::OrderBook).is_err());
        let quality = BookCheck::inspect(&row.data);
        let mut quote = row.clone();
        ticker(&mut quote)?;
        row.sort_snapshot()?;
        row.validate(Feed::OrderBook)?;
        assert_eq!(serde_json::to_value(&row)?, expected);
        assert!(quality.unordered());
        assert!(!BookCheck::inspect(&row.data).unordered());
        let MarketData::OrderBook { bids, asks, .. } = row.data else {
            unreachable!()
        };
        let MarketData::BookTicker {
            best_bid, best_ask, ..
        } = quote.data
        else {
            unreachable!()
        };
        assert_eq!(best_bid, bids[0][0]);
        assert_eq!(best_ask, asks[0][0]);
        Ok(())
    }

    #[test]
    fn differently_scaled_duplicate_levels_are_ambiguous() -> Result<()> {
        let (_, mut rows) = captured();
        let mut row = rows.remove(0);
        let MarketData::OrderBook { bids, .. } = &mut row.data else {
            unreachable!()
        };
        let [mut price, qty] = bids[0].clone();
        if !price.contains('.') {
            price.push('.');
        }
        price.push('0');
        bids.push([price, qty]);
        row.validate_source(Feed::OrderBook)?;
        assert!(row.validate(Feed::OrderBook).is_err());
        assert!(row.sort_snapshot().is_err());
        assert!(ticker(&mut row).is_err());
        Ok(())
    }

    #[test]
    fn a_reconnecting_writer_must_catch_up_before_book_replay() {
        let stats = SyncStats::default();
        assert!(!stats.can_replay(false));
        stats.accepted(false);
        stats.enqueued();
        stats.enqueued();
        stats.invalidate(Some(&BookFault::Sequence));
        assert!(!stats.can_replay(false));
        // Another connection can fail while the writer still has both
        // previous generations in its FIFO, even if a marker was cancelled.
        stats.enqueued();
        stats.accepted(true);
        stats.invalidate(None);
        stats.enqueued();
        stats.accepted(true);
        assert!(stats.can_replay(false));
        for _ in 0..3 {
            assert!(!stats.can_replay(true));
            assert!(!stats.writing().can_seed());
        }
        assert!(stats.writing().can_seed());
        assert!(stats.can_replay(true));
    }

    #[test]
    fn reconnect_requires_a_new_seed_and_distinguishes_it_from_a_window() -> Result<()> {
        let (cfg, mut rows) = captured();
        let mut book = Book::new(&cfg, false);
        let stats = SyncStats::default();
        assert!(!book.project(true, &mut rows[0], None, &stats)?);
        rows[0].validate(Feed::OrderBookL2)?;
        assert!(matches!(
            rows[0].data,
            MarketData::OrderBookL2 {
                reason: Some(BookReason::Sync),
                gap: false,
                ..
            }
        ));
        stats.accepted(false);
        assert_eq!(stats.report("live")["sync_state"], "synced");
        book.disconnected();
        stats.invalidate(Some(&BookFault::Sequence));
        assert_eq!(stats.report("live")["sync_state"], "syncing");
        assert!(book.project(false, &mut rows[1], None, &stats).is_err());
        let resynced = book.project(true, &mut rows[1], None, &stats)?;
        assert!(resynced);
        rows[1].validate(Feed::OrderBookL2)?;
        assert!(matches!(
            rows[1].data,
            MarketData::OrderBookL2 {
                reason: Some(BookReason::Resync),
                gap: true,
                ..
            }
        ));
        stats.accepted(resynced);
        assert_eq!(stats.report("live")["resync_count"], 1);
        assert_eq!(stats.report("live")["sequence_gaps"], 1);
        Ok(())
    }
}
