//! Project a venue book onto a fixed number of visible price levels. A change
//! in rank can move an untouched level into or out of the published book.
use super::BookFault;
use crate::model::{check_amount, price};
use anyhow::{Result, ensure};
use std::cmp::Ordering;

type Level = [String; 2];

// Bound both the repeated insertion cost and per-side scratch space.
const MAX_PATCH: usize = 128;
const MAX_INDEXED_BATCH: usize = 512;

pub(crate) struct Change {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub best_bid: String,
    pub best_ask: String,
    pub best_bid_qty: String,
    pub best_ask_qty: String,
}

pub(crate) struct Depth {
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
    // Every price is indexed or the whole side uses exact decimal comparisons.
    ticks: Vec<u64>,
    merged_ticks: Vec<u64>,
    // Recycled only for small batches. Dense snapshots can be much larger.
    batch: Vec<u64>,
    // A finite REST seed leaves prices beyond its last level unknown.
    edge: Option<String>,
}

struct Frame {
    depth: usize,
    capacity: usize,
    finite_seed: bool,
    snapshot: bool,
    output: Output,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Output {
    Snapshot,
    Delta,
    StateOnly,
}

impl Depth {
    #[cfg(test)]
    pub(super) fn new(depth: u16, capacity: usize) -> Self {
        Self::with_reserve(depth, capacity, capacity > usize::from(depth))
    }

    pub(crate) fn with_reserve(depth: u16, capacity: usize, finite_seed: bool) -> Self {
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

    // A short but complete REST side has no unknown edge. Refresh only
    // sides that can actually run out of verified price levels.
    fn known_depth(&self) -> usize {
        [&self.bids, &self.asks]
            .into_iter()
            .filter(|side| side.edge.is_some())
            .map(|side| side.levels.len())
            .min()
            .unwrap_or(self.capacity)
    }

    pub(crate) fn needs_refill(&self) -> bool {
        self.synced && self.finite_seed && self.known_depth() <= (self.capacity + self.depth) / 2
    }

    // The caller has joined a second seed to exactly the same exchange ID.
    // Replace hidden levels only if every published price and size agrees.
    pub(crate) fn refill(&mut self, bids: Vec<Level>, asks: Vec<Level>) -> Result<bool> {
        ensure!(
            self.synced && self.finite_seed,
            "No live finite book to refresh"
        );
        let mut candidate = Self::with_reserve(self.depth as u16, self.capacity, true);
        candidate.advance(true, bids, asks, None)?;
        let same = |side: &Side, next: &Side| {
            side.levels[..side.levels.len().min(self.depth)]
                == next.levels[..next.levels.len().min(self.depth)]
        };
        ensure!(
            same(&self.bids, &candidate.bids) && same(&self.asks, &candidate.asks),
            "Refreshed depth does not match the visible book"
        );
        if candidate.known_depth() <= self.known_depth() {
            return Ok(false);
        }
        *self = candidate;
        Ok(true)
    }

    pub(crate) fn apply(
        &mut self,
        snapshot: bool,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: Option<i32>,
        emit_snapshot: bool,
    ) -> Result<Change> {
        let output = if emit_snapshot {
            Output::Snapshot
        } else {
            Output::Delta
        };
        self.project(snapshot, bids, asks, checksum, output)
            .map(|change| change.expect("visible depth projection"))
    }

    /// Advance a validated source book without materializing an output row.
    pub(crate) fn advance(
        &mut self,
        snapshot: bool,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: Option<i32>,
    ) -> Result<()> {
        self.project(snapshot, bids, asks, checksum, Output::StateOnly)
            .map(drop)
    }

    fn project(
        &mut self,
        snapshot: bool,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: Option<i32>,
        output: Output,
    ) -> Result<Option<Change>> {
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
            output,
        };
        let bids = self.bids.update(bids, &frame, true)?;
        let asks = self.asks.update(asks, &frame, false)?;
        if let Some(expected) = checksum {
            ensure!(self.checksum() == expected, BookFault::Checksum);
        }
        self.synced = true;
        if output == Output::StateOnly {
            return Ok(None);
        }
        let [best_bid, best_bid_qty] = self.bids.levels[0].clone();
        let [best_ask, best_ask_qty] = self.asks.levels[0].clone();
        Ok(Some(Change {
            bids,
            asks,
            best_bid,
            best_ask,
            best_bid_qty,
            best_ask_qty,
        }))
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

// Keep the venue's decimal text for output and checksums. Common positive
// prices fit exactly in 10 whole + 8 fractional places. The longest accepted
// input here has at most 19 digits, which fit in u64 before scaling. A zero
// key delegates validation and comparison to the general decimal path.
fn price_ticks(p: &str) -> u64 {
    if p.len() > 19 {
        return 0;
    }
    let mut dot = p.len();
    let mut n = 0u64;
    for (i, b) in p.bytes().enumerate() {
        if b.is_ascii_digit() {
            n = n * 10 + u64::from(b - b'0');
        } else if b == b'.' && dot == p.len() && i > 0 && i + 1 < p.len() {
            dot = i;
        } else {
            return 0;
        }
    }
    let places = p.len().saturating_sub(dot + 1);
    if dot > 10 || places > 8 {
        return 0;
    }
    const SCALE: [u64; 9] = [
        100_000_000,
        10_000_000,
        1_000_000,
        100_000,
        10_000,
        1_000,
        100,
        10,
        1,
    ];
    n * SCALE[places]
}

impl Side {
    fn reindex(&mut self, capacity: usize) {
        self.ticks.clear();
        // A sparse patch can temporarily move prices past the retained depth.
        self.ticks
            .reserve_exact(capacity + (capacity / 4).min(MAX_PATCH));
        self.ticks
            .extend(self.levels.iter().map(|[p, _]| price_ticks(p)));
        if self.ticks.contains(&0) {
            self.ticks.clear();
        }
    }

    // Most depth feeds deliver strictly ordered changes, sometimes with bids
    // in ascending order. Validate and filter these in one pass, preserving the
    // original input order on duplicates so the stable sort can resolve them.
    fn ordered_batch(&mut self, input: &mut Vec<Level>, bids: bool) -> Result<bool> {
        let edge = self.edge.as_deref().map(price_ticks);
        if edge == Some(0) {
            return Ok(false);
        }
        let mut ascending = true;
        let mut descending = true;
        let mut count = 0;
        for i in 0..input.len() {
            let [p, q] = &input[i];
            let k = price_ticks(p);
            if k == 0 {
                // Keep the retained prefix and any unexamined rows. Every
                // discarded row has been validated and lies beyond the edge.
                input.drain(count..i);
                return Ok(false);
            }
            check_amount(q)?;
            if edge.is_some_and(|e| if bids { k < e } else { k > e }) {
                continue;
            }
            if let Some(&last) = self.batch.last() {
                ascending &= last < k;
                descending &= last > k;
            }
            self.batch.push(k);
            input.swap(count, i);
            count += 1;
        }
        input.truncate(count);
        if !(ascending || descending) {
            return Ok(false);
        }
        if (bids && !descending) || (!bids && !ascending) {
            self.batch.reverse();
            input.reverse();
        }
        Ok(true)
    }

    fn prepare(&mut self, input: &mut Vec<Level>, frame: &Frame, bids: bool) -> Result<()> {
        self.batch.clear();
        if !frame.snapshot
            && !self.ticks.is_empty()
            && input.len() <= MAX_INDEXED_BATCH
            && self.ordered_batch(input, bids)?
        {
            return Ok(());
        }
        self.batch.clear();
        let cmp = |a: &str, b: &str| price_order(b, bids)(a);
        for [p, q] in input.iter() {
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
        Ok(())
    }

    fn update(&mut self, mut input: Vec<Level>, frame: &Frame, bids: bool) -> Result<Vec<Level>> {
        self.prepare(&mut input, frame, bids)?;
        let delta = if frame.snapshot && frame.output != Output::Delta {
            input.retain(|[_, q]| !zero(q));
            self.levels = input;
            self.trim(frame);
            self.reindex(frame.capacity);
            // A REST join may have accumulated a large buffer of updates.
            // Keep room for the next batch without pinning the whole buffer.
            if self.levels.capacity() > frame.capacity * 2 {
                self.levels.shrink_to(frame.capacity + frame.capacity / 4);
            }
            Vec::new()
        } else if !frame.snapshot && input.is_empty() {
            Vec::new()
        } else if !frame.snapshot && input.len() <= (self.levels.len() / 4).min(MAX_PATCH) {
            // Bound the cost of insertions into the middle of a dense side.
            // Larger changes use the linear merge, even for deep books.
            self.patch(input, frame, bids)
        } else {
            let delta = self.merge(input, frame, bids);
            if !frame.snapshot && self.ticks.is_empty() {
                self.reindex(frame.capacity);
            }
            delta
        };
        debug_assert!(self.ticks.is_empty() || self.ticks.len() == self.levels.len());
        if self.levels.is_empty() || (self.edge.is_some() && self.levels.len() < frame.depth) {
            return Err(anyhow::Error::new(BookFault::Sequence).context(format!(
                "{} depth exhausted (known={}, requested={}, limited={})",
                if bids { "Bid" } else { "Ask" },
                self.levels.len(),
                frame.depth,
                self.edge.is_some()
            )));
        }
        if frame.output == Output::Snapshot {
            return Ok(self.levels[..self.levels.len().min(frame.depth)].to_vec());
        }
        Ok(delta)
    }

    // Input is sorted, unique and absolute. After each change the suffix
    // from "next" is still in its original order. Track both ranks so only
    // levels crossing the visible boundary join the outgoing price changes.
    fn patch(&mut self, input: Vec<Level>, frame: &Frame, bids: bool) -> Vec<Level> {
        let mut delta = Vec::new();
        let visible = if frame.output != Output::Delta {
            0
        } else {
            frame.depth
        };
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
        for (i, update) in input.into_iter().enumerate() {
            let suffix = &self.levels[next..];
            let k = if self.ticks.is_empty() {
                0
            } else {
                self.batch
                    .get(i)
                    .copied()
                    .unwrap_or_else(|| price_ticks(&update[0]))
            };
            let (skipped, exists) = if k != 0 {
                let keys = &self.ticks[next..];
                let pos = if bids {
                    keys.partition_point(|&v| v > k)
                } else {
                    keys.partition_point(|&v| v < k)
                };
                (pos, keys.get(pos) == Some(&k))
            } else {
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
                    if !self.ticks.is_empty() {
                        self.ticks.remove(next);
                    }
                    let [p, mut q] = self.levels.remove(next);
                    if was_visible {
                        q.clear();
                        q.push('0');
                        delta.push([p, q]);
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
                if k == 0 {
                    self.ticks.clear();
                } else {
                    self.ticks.insert(next, k);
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
            self.ticks.truncate(frame.capacity);
            if frame.finite_seed {
                self.edge = Some(self.levels[frame.capacity - 1][0].clone());
            }
        }
    }

    // Merge in price order, reusing both vectors and moving unchanged strings
    // without allocating. The old and new rank determine the projected delta.
    fn merge(&mut self, input: Vec<Level>, frame: &Frame, bids: bool) -> Vec<Level> {
        // On a dense ordered patch both sides already have exact integer
        // keys. Merge the keys alongside the levels instead of parsing the
        // entire retained book again. One unrepresentable price disables
        // the fast path for the whole merge.
        let indexed = !frame.snapshot && !self.ticks.is_empty() && self.batch.len() == input.len();
        if indexed {
            self.merged_ticks.clear();
            self.merged_ticks
                .reserve_exact(frame.capacity + (frame.capacity / 4).min(MAX_PATCH));
        }
        std::mem::swap(&mut self.levels, &mut self.scratch);
        let mut old = self.scratch.drain(..).enumerate().peekable();
        let mut updates = input.into_iter().enumerate().peekable();
        let next = &mut self.levels;
        let mut delta = Vec::new();
        let mut truncated = false;
        loop {
            let order = match (old.peek(), updates.peek()) {
                (Some((i, _)), Some((j, _))) if indexed => {
                    let order = self.ticks[*i].cmp(&self.batch[*j]);
                    if bids { order.reverse() } else { order }
                }
                (Some((_, a)), Some((_, b))) => price_order(&b[0], bids)(&a[0]),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => break,
            };
            let prior = if order.is_gt() { None } else { old.next() };
            let was_visible = prior.as_ref().is_some_and(|(rank, _)| *rank < frame.depth);
            let update = if order.is_lt() { None } else { updates.next() };
            let removed = match &update {
                Some((_, [_, q])) => zero(q),
                None => frame.snapshot,
            };
            if removed {
                if frame.output == Output::Delta
                    && was_visible
                    && let Some((_, [price, mut size])) = prior
                {
                    size.clear();
                    size.push('0');
                    delta.push([price, size]);
                }
                continue;
            }
            let visible = next.len() < frame.depth;
            if frame.output == Output::Delta
                && was_visible
                && !visible
                && let Some((_, [p, _])) = &prior
            {
                delta.push([p.clone(), "0".into()]);
            }
            if next.len() == frame.capacity {
                truncated = true;
                continue;
            }
            let changed = update.as_ref().is_some_and(|(_, level)| {
                prior.as_ref().is_none_or(|(_, previous)| previous != level)
            });
            if let Some((index, level)) = update.or(prior) {
                if indexed {
                    self.merged_ticks.push(if order.is_lt() {
                        self.ticks[index]
                    } else {
                        self.batch[index]
                    });
                }
                if visible && frame.output == Output::Delta && (!was_visible || changed) {
                    delta.push(level.clone());
                }
                next.push(level);
            }
        }
        if indexed {
            std::mem::swap(&mut self.ticks, &mut self.merged_ticks);
        } else {
            self.ticks.clear();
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
    fn refill_requires_matching_visible_levels_and_a_deeper_reserve() -> Result<()> {
        let [first, second] = spot();
        let mut book = Depth::new(3, 5);
        book.apply(true, first.bids.clone(), first.asks.clone(), None, true)?;
        assert!(!book.needs_refill());
        assert!(!book.refill(first.bids.clone(), first.asks.clone())?);
        book.bids.levels.truncate(3);
        book.bids.ticks.truncate(3);
        assert!(book.needs_refill());
        assert!(book.refill(second.bids, second.asks).is_err());
        assert_eq!(book.bids.levels, first.bids[..3]);
        assert!(book.synced && book.needs_refill());
        assert!(book.refill(first.bids, first.asks)?);
        assert!(!book.needs_refill());
        assert_eq!(book.known_depth(), 5);
        Ok(())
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
    fn archive_state_only_replay_matches_materialized_book() -> Result<()> {
        let [one, two] = spot();
        let mut emitted = Depth::new(4, 5);
        let mut skipped = Depth::new(4, 5);
        for (snapshot, row) in [(true, one), (false, two)] {
            emitted.apply(snapshot, row.bids.clone(), row.asks.clone(), None, snapshot)?;
            skipped.advance(snapshot, row.bids, row.asks, Some(emitted.checksum()))?;
            assert_eq!(emitted.bids.levels, skipped.bids.levels);
            assert_eq!(emitted.asks.levels, skipped.asks.levels);
        }
        let next = skipped.apply(false, vec![], vec![], None, true)?;
        let expected = emitted.apply(false, vec![], vec![], None, true)?;
        assert_eq!(next.bids, expected.bids);
        assert_eq!(next.asks, expected.asks);
        Ok(())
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
            output: Output::Snapshot,
        };
        side.update(seed.bids.clone(), &frame, true)?;
        frame.snapshot = false;
        frame.output = Output::Delta;
        // The fourth bid in the other capture falls between the last two
        // seed prices. It pushes the old tail beyond the known range.
        let insert = other.bids[3].clone();
        let mut reference = Side {
            levels: side.levels.clone(),
            edge: side.edge.clone(),
            ..Side::default()
        };
        let expected = reference.merge(vec![insert.clone()], &frame, true);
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
    fn indexed_updates_keep_decimal_precision_and_last_write_order() -> Result<()> {
        let [seed, next] = spot();
        let mut book = Depth::new(4, 5);
        book.apply(true, seed.bids.clone(), seed.asks, None, true)?;
        let ticks = book.bids.ticks.clone();
        assert_eq!(ticks.len(), seed.bids.len());

        // The last bid in the second capture is beyond the finite seed.
        // Its first two prices changed size. A ninth fractional digit on
        // the second price forces the exact decimal fallback mid-batch.
        let mut changes = next.bids[..2].to_vec();
        changes[1][0].push('0');
        assert_eq!(price_ticks(&changes[1][0]), 0);
        let mut input = vec![next.bids[4].clone()];
        input.extend(changes.clone());
        let delta = book.apply(false, input, vec![], None, false)?;
        assert_eq!(delta.bids, changes);
        assert!(book.bids.ticks.is_empty());

        // Equivalent decimal scales must share one price. Replay successive
        // observations of the same price in one batch, preserving the last.
        let mut shorter = next.bids[0].clone();
        shorter[0] = shorter[0].trim_end_matches('0').to_owned();
        assert_eq!(price_ticks(&shorter[0]), ticks[0]);
        let delta = book.apply(
            false,
            vec![seed.bids[0].clone(), shorter.clone()],
            vec![],
            None,
            false,
        )?;
        assert_eq!(delta.bids, vec![shorter]);
        assert_eq!(book.bids.levels.len(), ticks.len());
        assert_eq!(book.bids.levels[1], changes[1]);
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
                    output: Output::Delta,
                };
                let mut sparse = Side {
                    levels: initial.clone(),
                    ..Side::default()
                };
                let mut dense = Side {
                    levels: initial.clone(),
                    ..Side::default()
                };
                let reference = dense.merge(updates.clone(), &frame, bids);
                let mut indexed = Side {
                    levels: initial.clone(),
                    ..Side::default()
                };
                indexed.reindex(frame.capacity);
                let mut ordered = updates.clone();
                indexed.prepare(&mut ordered, &frame, bids)?;
                assert_eq!(indexed.batch.len(), ordered.len());
                assert_eq!(indexed.merge(ordered, &frame, bids), reference);
                assert_eq!(indexed.levels, expected);
                assert_eq!(
                    indexed.ticks,
                    expected
                        .iter()
                        .map(|[p, _]| price_ticks(p))
                        .collect::<Vec<_>>()
                );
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
