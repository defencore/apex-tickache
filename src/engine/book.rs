//! One book per subscription. Only validated projections cross the writer queue.
//! A reconnect invalidates the entire local book, even if IDs appear adjacent.
use super::depth::Depth;
use crate::model::{
    BookKind, BookReason, MarketData, Observation, Subscription, books::Mode, price,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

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
    resyncs: AtomicU64,
    sequence_gaps: AtomicU64,
    checksum_errors: AtomicU64,
    pub request_checkpoint: AtomicBool,
}

impl SyncStats {
    pub fn invalidate(&self, fault: Option<&BookFault>) {
        self.synced.store(false, Relaxed);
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
        self.synced.store(true, Relaxed);
    }

    pub fn synced(&self) -> bool {
        self.synced.load(Relaxed)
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
            "binance" | "mexc" => 1000,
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
    row.validate(crate::model::Feed::OrderBook)?;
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
        .max_by(|a, b| price(&a[0]).cmp(&price(&b[0])))
        .context("Missing bid")?;
    let [best_ask, best_ask_qty] = std::mem::take(asks)
        .into_iter()
        .min_by(|a, b| price(&a[0]).cmp(&price(&b[0])))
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
