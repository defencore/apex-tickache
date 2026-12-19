//! Project a venue book onto a fixed number of visible price levels. A change
//! in rank can move an untouched level into or out of the published book.
use super::BookFault;
use crate::model::{check_amount, price};
use anyhow::{Result, ensure};
use std::cmp::Ordering;

type Level = [String; 2];

pub(super) struct Change {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub best_bid: String,
    pub best_ask: String,
    pub best_bid_qty: String,
    pub best_ask_qty: String,
}

pub(super) struct Depth {
    depth: usize,
    capacity: usize,
    finite_seed: bool,
    bids: Side,
    asks: Side,
    synced: bool,
    checksum_input: Vec<u8>,
}

#[derive(Default)]
struct Side {
    levels: Vec<Level>,
    scratch: Vec<Level>,
    // A finite REST seed leaves prices beyond its last level unknown.
    edge: Option<String>,
}

struct Frame {
    depth: usize,
    capacity: usize,
    finite_seed: bool,
    snapshot: bool,
    emit_snapshot: bool,
}

impl Depth {
    #[cfg(test)]
    pub(super) fn new(depth: u16, capacity: usize) -> Self {
        Self::with_reserve(depth, capacity, capacity > usize::from(depth))
    }

    pub(super) fn with_reserve(depth: u16, capacity: usize, finite_seed: bool) -> Self {
        Self {
            depth: usize::from(depth),
            capacity,
            finite_seed,
            bids: Side::default(),
            asks: Side::default(),
            synced: false,
            checksum_input: Vec::new(),
        }
    }

    pub(crate) fn book_price(&self, bid: bool, index: usize) -> Option<&str> {
        let side = if bid { &self.bids } else { &self.asks };
        side.levels.get(index).map(|level| level[0].as_str())
    }

    pub(super) fn apply(
        &mut self,
        snapshot: bool,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: Option<i32>,
        emit_snapshot: bool,
    ) -> Result<Change> {
        ensure!(
            self.depth > 0 && self.depth <= self.capacity,
            "Invalid depth"
        );
        ensure!(snapshot || self.synced, BookFault::Sequence);
        // A failed update must invalidate both sides, including if the first
        // side was already merged when the second side failed validation.
        self.synced = false;
        let frame = Frame {
            depth: self.depth,
            capacity: self.capacity,
            finite_seed: self.finite_seed,
            snapshot,
            emit_snapshot,
        };
        let bids = self.bids.update(bids, &frame, true)?;
        let asks = self.asks.update(asks, &frame, false)?;
        if let Some(expected) = checksum {
            ensure!(self.checksum() == expected, BookFault::Checksum);
        }
        let [best_bid, best_bid_qty] = self.bids.levels[0].clone();
        let [best_ask, best_ask_qty] = self.asks.levels[0].clone();
        self.synced = true;
        Ok(Change {
            bids,
            asks,
            best_bid,
            best_ask,
            best_bid_qty,
            best_ask_qty,
        })
    }

    // Use the exact decimal formatting supplied by the venue, including
    // trailing zeros. A short side simply contributes no more fields.
    fn checksum(&mut self) -> i32 {
        let buf = &mut self.checksum_input;
        buf.clear();
        for i in 0..25 {
            for [p, q] in [self.bids.levels.get(i), self.asks.levels.get(i)]
                .into_iter()
                .flatten()
            {
                if !buf.is_empty() {
                    buf.push(b':');
                }
                buf.extend_from_slice(p.as_bytes());
                buf.push(b':');
                buf.extend_from_slice(q.as_bytes());
            }
        }
        crc32fast::hash(buf) as i32
    }
}

fn zero(value: &str) -> bool {
    value.bytes().all(|b| matches!(b, b'0' | b'.'))
}

impl Side {
    fn update(&mut self, mut input: Vec<Level>, frame: &Frame, bids: bool) -> Result<Vec<Level>> {
        let cmp = |a: &str, b: &str| {
            let order = price(a).cmp(&price(b));
            if bids { order.reverse() } else { order }
        };
        for [p, q] in &input {
            check_amount(p)?;
            check_amount(q)?;
            ensure!(!zero(p), "Invalid book price");
        }
        if frame.snapshot {
            // A bridged REST seed may include buffered updates appended
            // after its sorted prefix. Capture the boundary before merging.
            self.edge = input.get(..frame.capacity).and_then(|seed| {
                (frame.finite_seed
                    && seed.iter().all(|[_, q]| !zero(q))
                    && seed.windows(2).all(|w| cmp(&w[0][0], &w[1][0]).is_lt()))
                .then(|| seed[frame.capacity - 1][0].clone())
            });
            if frame.emit_snapshot {
                self.levels.clear();
            }
        }
        if let Some(edge) = &self.edge {
            // An isolated update outside the known range cannot fill holes
            // between the seed and that price.
            input.retain(|[p, _]| !cmp(p, edge).is_gt());
        }
        // Stable order makes the last update for a given price authoritative.
        input.sort_by(|a, b| cmp(&a[0], &b[0]));
        input.dedup_by(|later, earlier| {
            if cmp(&later[0], &earlier[0]).is_eq() {
                std::mem::swap(later, earlier);
                return true;
            }
            false
        });
        let mut delta = Vec::new();
        if frame.snapshot || !input.is_empty() {
            delta = self.merge(input, frame, cmp);
        }
        ensure!(
            !self.levels.is_empty() && (self.edge.is_none() || self.levels.len() >= frame.depth),
            BookFault::Sequence
        );
        if frame.emit_snapshot {
            return Ok(self.levels[..self.levels.len().min(frame.depth)].to_vec());
        }
        Ok(delta)
    }

    // Merge in price order, reusing both vectors and moving unchanged strings
    // without allocating. The old and new rank determine the projected delta.
    fn merge(
        &mut self,
        input: Vec<Level>,
        frame: &Frame,
        cmp: impl Fn(&str, &str) -> Ordering,
    ) -> Vec<Level> {
        std::mem::swap(&mut self.levels, &mut self.scratch);
        let mut old = self.scratch.drain(..).enumerate().peekable();
        let mut updates = input.into_iter().peekable();
        let next = &mut self.levels;
        let mut delta = Vec::new();
        let mut truncated = false;
        loop {
            let order = match (old.peek(), updates.peek()) {
                (Some((_, a)), Some(b)) => cmp(&a[0], &b[0]),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => break,
            };
            let prior = if order.is_gt() { None } else { old.next() };
            let was_visible = prior.as_ref().is_some_and(|(rank, _)| *rank < frame.depth);
            let prior = prior.map(|(_, level)| level);
            let update = if order.is_lt() { None } else { updates.next() };
            let removed = match &update {
                Some([_, q]) => zero(q),
                None => frame.snapshot,
            };
            let visible = !removed && next.len() < frame.depth;
            if !frame.emit_snapshot
                && was_visible
                && !visible
                && let Some([p, _]) = &prior
            {
                delta.push([p.clone(), "0".into()]);
            }
            if removed {
                continue;
            }
            if next.len() == frame.capacity {
                truncated = true;
                continue;
            }
            let changed = update.is_some() && update != prior;
            if let Some(level) = update.or(prior) {
                if visible && !frame.emit_snapshot && (!was_visible || changed) {
                    delta.push(level.clone());
                }
                next.push(level);
            }
        }
        if truncated && frame.finite_seed {
            self.edge = Some(next[frame.capacity - 1][0].clone());
        }
        delta
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Clone, Deserialize)]
    struct Capture {
        bids: Vec<Level>,
        asks: Vec<Level>,
    }

    fn spot() -> [Capture; 2] {
        let captures: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../tests/data/market-records.json")).unwrap();
        let books = captures
            .into_iter()
            .find(|g| g["config"]["feed"] == "order_book" && g["config"]["market"] == "spot")
            .unwrap();
        serde_json::from_value(books["records"].clone()).unwrap()
    }

    #[test]
    fn projected_deltas_promote_levels_and_replay_without_the_reserve() {
        let [first, second] = spot();
        let mut source = Depth::new(5, 5);
        let mut projected = Depth::new(4, 5);
        let mut replay = Depth::new(4, 4);
        source
            .apply(true, first.bids.clone(), first.asks.clone(), None, true)
            .unwrap();
        let seed = projected
            .apply(true, first.bids.clone(), first.asks.clone(), None, true)
            .unwrap();
        replay
            .apply(true, seed.bids, seed.asks, None, true)
            .unwrap();

        // The fourth bid disappeared between these two real snapshots. The
        // fifth bid retained its size so the full delta omits it.
        let updates = source
            .apply(true, second.bids.clone(), second.asks.clone(), None, false)
            .unwrap();
        assert!(!updates.bids.contains(&first.bids[4]));
        let delta = projected
            .apply(
                false,
                updates.bids.clone(),
                updates.asks.clone(),
                None,
                false,
            )
            .unwrap();
        assert!(delta.bids.contains(&first.bids[4]));
        assert_eq!(projected.bids.levels.len(), 4);
        let checkpoint = replay
            .apply(false, delta.bids, delta.asks, None, true)
            .unwrap();
        assert_eq!(checkpoint.bids, second.bids[..4]);
        assert_eq!(checkpoint.asks, second.asks[..4]);
        assert_eq!(
            [checkpoint.best_bid, checkpoint.best_bid_qty],
            second.bids[0]
        );
        assert_eq!(
            [checkpoint.best_ask, checkpoint.best_ask_qty],
            second.asks[0]
        );

        // Buffered updates appended to a REST seed must produce that same
        // first visible state without publishing an unbridged book.
        let mut bridged = Depth::new(4, 5);
        let mut seed = first;
        seed.bids.extend(updates.bids);
        seed.asks.extend(updates.asks);
        let joined = bridged
            .apply(true, seed.bids, seed.asks, None, true)
            .unwrap();
        assert_eq!(joined.bids, checkpoint.bids);
        assert_eq!(joined.asks, checkpoint.asks);
    }

    #[test]
    fn checksum_failure_requires_a_new_snapshot() {
        let [first, second] = spot();
        let mut book = Depth::new(5, 5);
        // Independent zlib CRC32 of each capture in interleaved book order.
        let before = Some(1_917_805_199);
        let after = Some(1_135_550_123);
        book.apply(true, first.bids, first.asks, before, true)
            .unwrap();
        let result = book.apply(
            true,
            second.bids.clone(),
            second.asks.clone(),
            before,
            false,
        );
        assert!(matches!(
            result.err().unwrap().downcast_ref::<BookFault>(),
            Some(BookFault::Checksum)
        ));
        assert!(book.apply(false, vec![], vec![], None, false).is_err());
        book.apply(true, second.bids, second.asks, after, true)
            .unwrap();
    }
}
