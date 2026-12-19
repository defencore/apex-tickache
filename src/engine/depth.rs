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

// The exchange often uses one fixed decimal layout for an entire book.
// In that case ASCII order is exact. Fall back to normalized decimals for
// different widths, scales, integer prices and zero padding.
fn price_order(p: &str, bids: bool) -> impl Fn(&str) -> Ordering {
    let dot = p.as_bytes().iter().position(|&c| c == b'.');
    move |other| {
        let order = if other.len() == p.len() && dot.is_some_and(|i| other.as_bytes()[i] == b'.') {
            other.cmp(p)
        } else {
            price(other).cmp(&price(p))
        };
        if bids { order.reverse() } else { order }
    }
}

impl Side {
    fn update(&mut self, mut input: Vec<Level>, frame: &Frame, bids: bool) -> Result<Vec<Level>> {
        let cmp = |a: &str, b: &str| price_order(b, bids)(a);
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
        }
        if let Some(edge) = &self.edge {
            // An isolated update outside the known range cannot fill holes
            // between the seed and that price.
            let order = price_order(edge, bids);
            input.retain(|[p, _]| !order(p).is_gt());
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
        let delta = if frame.snapshot && frame.emit_snapshot {
            input.retain(|[_, q]| !zero(q));
            self.levels = input;
            self.trim(frame);
            // A REST join may have accumulated a large buffer of updates.
            // Keep room for the next batch without pinning the whole buffer.
            if self.levels.capacity() > frame.capacity * 2 {
                self.levels.shrink_to(frame.capacity + frame.capacity / 4);
            }
            Vec::new()
        } else if !frame.snapshot && input.is_empty() {
            Vec::new()
        } else if !frame.snapshot && input.len() <= (self.levels.len() / 4).min(128) {
            // Bound the cost of insertions into the middle of a dense side.
            // Larger changes use the linear merge, even for deep books.
            self.patch(input, frame, bids)
        } else {
            self.merge(input, frame, cmp)
        };
        ensure!(
            !self.levels.is_empty() && (self.edge.is_none() || self.levels.len() >= frame.depth),
            BookFault::Sequence
        );
        if frame.emit_snapshot {
            return Ok(self.levels[..self.levels.len().min(frame.depth)].to_vec());
        }
        Ok(delta)
    }

    // Input is sorted, unique and absolute. After each change the suffix
    // from "next" is still in its original order. Track both ranks so only
    // levels crossing the visible boundary join the outgoing price changes.
    fn patch(&mut self, input: Vec<Level>, frame: &Frame, bids: bool) -> Vec<Level> {
        let mut delta = Vec::new();
        let visible = if frame.emit_snapshot { 0 } else { frame.depth };
        let mut old = 0;
        let mut next = 0;
        let unchanged = |run: &[Level], old: usize, next: usize, delta: &mut Vec<Level>| {
            let was = visible.saturating_sub(old).min(run.len());
            let now = visible.saturating_sub(next).min(run.len());
            if was > now {
                delta.extend(run[now..was].iter().map(|[p, _]| [p.clone(), "0".into()]));
            } else if now > was {
                delta.extend_from_slice(&run[was..now]);
            }
        };
        for update in input {
            let suffix = &self.levels[next..];
            let (skipped, exists) = {
                let order = price_order(&update[0], bids);
                // Adjacent changes are common in densely traded books.
                let skipped = if suffix.first().is_some_and(|l| order(&l[0]).is_lt()) {
                    1 + suffix[1..].partition_point(|l| order(&l[0]).is_lt())
                } else {
                    0
                };
                (
                    skipped,
                    suffix.get(skipped).is_some_and(|l| order(&l[0]).is_eq()),
                )
            };
            unchanged(&suffix[..skipped], old, next, &mut delta);
            old += skipped;
            next += skipped;
            let was_visible = exists && old < visible;
            old += usize::from(exists);
            if zero(&update[1]) {
                if exists {
                    let [p, _] = self.levels.remove(next);
                    if was_visible {
                        delta.push([p, "0".into()]);
                    }
                }
                continue;
            }
            if exists {
                let prior = &mut self.levels[next];
                if was_visible && next >= visible {
                    delta.push([prior[0].clone(), "0".into()]);
                }
                if *prior != update {
                    if next < visible {
                        // Reuse the two strings already allocated by the
                        // exchange decoder for the projected row.
                        prior[0].clone_from(&update[0]);
                        prior[1].clone_from(&update[1]);
                        delta.push(update);
                    } else {
                        *prior = update;
                    }
                } else if !was_visible && next < visible {
                    delta.push(update);
                }
            } else {
                if next < visible {
                    delta.push(update.clone());
                }
                self.levels.insert(next, update);
            }
            next += 1;
        }
        unchanged(&self.levels[next..], old, next, &mut delta);
        self.trim(frame);
        delta
    }

    fn trim(&mut self, frame: &Frame) {
        if self.levels.len() > frame.capacity {
            self.levels.truncate(frame.capacity);
            if frame.finite_seed {
                self.edge = Some(self.levels[frame.capacity - 1][0].clone());
            }
        }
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
    fn sparse_insertion_tightens_the_finite_seed_boundary() -> Result<()> {
        let [other, seed] = spot();
        let mut side = Side::default();
        let mut frame = Frame {
            depth: 4,
            capacity: seed.bids.len(),
            finite_seed: true,
            snapshot: true,
            emit_snapshot: true,
        };
        side.update(seed.bids.clone(), &frame, true)?;
        frame.snapshot = false;
        frame.emit_snapshot = false;
        // The fourth bid in the other capture falls between the last two
        // seed prices. It pushes the old tail beyond the known range.
        let insert = other.bids[3].clone();
        let mut reference = Side {
            levels: side.levels.clone(),
            edge: side.edge.clone(),
            ..Side::default()
        };
        let expected =
            reference.merge(vec![insert.clone()], &frame, |a, b| price(b).cmp(&price(a)));
        assert_eq!(side.update(vec![insert], &frame, true)?, expected);
        assert_eq!(side.levels, reference.levels);
        assert_eq!(side.edge.as_ref(), Some(&seed.bids[3][0]));
        assert!(
            side.update(vec![seed.bids[4].clone()], &frame, true)?
                .is_empty()
        );
        assert_eq!(side.levels, reference.levels);
        assert_eq!(side.edge, reference.edge);
        Ok(())
    }

    #[test]
    fn sparse_batches_preserve_ranks_and_decimal_text() -> Result<()> {
        let [before, after] = spot();
        let mut book = Depth::new(5, 5);
        book.apply(true, before.bids.clone(), before.asks.clone(), None, true)?;
        let changes = book.apply(true, after.bids.clone(), after.asks.clone(), None, false)?;
        for (bids, initial, updates, expected) in [
            (true, before.bids, changes.bids, after.bids),
            (false, before.asks, changes.asks, after.asks),
        ] {
            for depth in 1..=initial.len() {
                let frame = Frame {
                    depth,
                    capacity: initial.len(),
                    finite_seed: false,
                    snapshot: false,
                    emit_snapshot: false,
                };
                let mut sparse = Side {
                    levels: initial.clone(),
                    ..Side::default()
                };
                let mut dense = Side {
                    levels: initial.clone(),
                    ..Side::default()
                };
                let reference = dense.merge(updates.clone(), &frame, |a, b| {
                    let order = price(a).cmp(&price(b));
                    if bids { order.reverse() } else { order }
                });
                assert_eq!(sparse.patch(updates.clone(), &frame, bids), reference);
                assert_eq!(sparse.levels, expected);
                // Exchange decimal formatting can differ between frames.
                for [a, _] in &initial {
                    for [b, _] in &expected {
                        for value in [b.as_str(), b.trim_end_matches('0')] {
                            let order = price(a).cmp(&price(value));
                            assert_eq!(
                                price_order(value, bids)(a),
                                if bids { order.reverse() } else { order }
                            );
                        }
                    }
                }
            }
        }
        Ok(())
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
