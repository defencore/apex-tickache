//! Reconcile interrupted stream segments in one archive revision.
//! The recovery task supplies the bounded history slice in exchange order.

use super::repair::{Prepared, Space, scan_trades, write_fill};
use crate::model::{Interruption, Snapshot, Trade, TradeId, TradeKey};
use anyhow::{Context, Result, ensure};
use std::{
    collections::{HashMap, HashSet},
    io::Write,
    path::Path,
    sync::Arc,
};

pub(crate) mod stage;
pub(crate) use stage::stage_path;

// An opaque repair can remove only the checks supplied in this batch, in
// original order. Independently delayed interruptions must remain in place.
pub(super) fn removed_checks(
    old: &[Interruption],
    new: &[Interruption],
    checked: &[Interruption],
) -> bool {
    if checked.is_empty() || checked.len() > MAX_CHECKS || old.len() != new.len() + checked.len() {
        return false;
    }
    let mut removed = checked.iter().peekable();
    let mut retained = new.iter();
    for item in old {
        if removed.next_if_eq(&item).is_none() && retained.next() != Some(item) {
            return false;
        }
    }
    removed.next().is_none() && retained.next().is_none()
}

pub(crate) const MAX_CHECKS: usize = 8;

pub(crate) struct Segment {
    pub gap: Interruption,
    pub rows: Vec<Trade>,
    pub complete: bool,
}

// A FIFO cut pins everything received after a sealed interruption. Work
// on the archives and journal runs off the writer. Only an actual candidate
// arriving after the cut invalidates the watch, even on a busy instrument
// where the live deduplication sets may rotate many times before publication.
#[derive(Clone, Debug)]
pub(crate) struct Watch {
    keys: Arc<HashSet<TradeKey>>,
    from: u64,
    through: u64,
}

impl Watch {
    pub(crate) fn new(segments: &[Segment]) -> Self {
        let mut keys = HashSet::new();
        let (mut from, mut through) = (u64::MAX, 0);
        for segment in segments {
            let gap = &segment.gap;
            let span = gap.before.trade_ms..=gap.after.trade_ms;
            for fill in &segment.rows {
                if span.contains(&fill.trade_ms) {
                    let key = fill.key();
                    if key != gap.before && key != gap.after {
                        from = from.min(key.trade_ms);
                        through = through.max(key.trade_ms);
                        keys.insert(key);
                    }
                }
            }
        }
        Self {
            keys: Arc::new(keys),
            from,
            through,
        }
    }

    pub(super) fn invalidated_by(&self, row: &Trade) -> bool {
        Arc::strong_count(&self.keys) == 1
            || ((self.from..=self.through).contains(&row.trade_ms)
                && self.keys.contains(&row.key()))
    }

    pub(super) fn matches(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.keys, &other.keys)
    }
}

#[derive(Default)]
pub(crate) struct Later {
    watch: Option<Watch>,
    windows: Vec<Snapshot>,
    open: Option<super::OpenWindow>,
}

impl super::Store {
    pub(crate) fn overlaps_active(&self, watch: &Watch) -> bool {
        !watch.keys.is_empty()
            && self.active.as_ref().is_some_and(|w| {
                w.stats.source_rows != Some(w.stats.rows)
                    || (w.stats.source_min_ms.is_none_or(|t| t <= watch.through)
                        && w.stats.source_max_ms.is_none_or(|t| t >= watch.from))
            })
    }

    pub(crate) fn capture_later(&mut self, start: u64, mut watch: Watch) -> Result<Option<Later>> {
        let Ok(index) = self.snapshots.binary_search_by_key(&start, |s| s.start_ms) else {
            return Ok(None);
        };
        if let Some(recent) = &self.recent {
            Arc::make_mut(&mut watch.keys).retain(|key| !recent.contains(key));
        }
        let mut later = Later::default();
        if !watch.keys.is_empty() {
            later.windows = self.snapshots[index + 1..]
                .iter()
                .filter(|s| {
                    !s.checked_metadata()
                        || watch.through == u64::MAX
                        || s.source_overlap(watch.from, watch.through + 1)
                })
                .cloned()
                .collect();
            if self.overlaps_active(&watch) {
                later.open = self.open_window()?;
            }
        }
        self.recovery_watch = Some(watch.clone());
        later.watch = Some(watch);
        Ok(Some(later))
    }
}

#[derive(Default)]
struct Position {
    first: Option<u64>,
    observed: Option<u64>,
}

#[cfg(test)]
pub(crate) fn prepare(
    dir: &Path,
    snapshot: &Snapshot,
    previous: Option<&Snapshot>,
    gap: &Interruption,
    rows: Vec<Trade>,
    complete: bool,
) -> Result<Prepared> {
    prepare_guarded(
        dir,
        snapshot,
        previous,
        vec![Segment {
            gap: gap.clone(),
            rows,
            complete,
        }],
        &Space::testing(),
        Later::default(),
    )
}

pub(crate) fn prepare_guarded(
    dir: &Path,
    snapshot: &Snapshot,
    previous: Option<&Snapshot>,
    segments: Vec<Segment>,
    space: &Space,
    later: Later,
) -> Result<Prepared> {
    ensure!(
        snapshot.gaps == 0 && (1..=MAX_CHECKS).contains(&segments.len()),
        "Invalid trade reconciliation batch"
    );
    let mut candidate = Prepared::new(snapshot);
    candidate.watch = later.watch;
    let mut markers: HashMap<TradeKey, Position> = HashMap::new();
    let mut missing = HashSet::new();
    let mut checks = snapshot.interruptions.iter();
    for Segment { gap, rows, .. } in &segments {
        ensure!(
            checks.any(|item| item == gap)
                && gap.before.id != TradeId::Absent
                && gap.after.id != TradeId::Absent
                && gap.before != gap.after
                && rows.iter().all(|t| t.id != TradeId::Absent),
            "Invalid trade reconciliation"
        );
        markers.entry(gap.before.clone()).or_default();
        markers.entry(gap.after.clone()).or_default();
        let span = gap.before.trade_ms..=gap.after.trade_ms;
        missing.extend(
            rows.iter()
                .filter(|t| span.contains(&t.trade_ms))
                .map(Trade::key)
                .filter(|key| *key != gap.before && *key != gap.after),
        );
    }

    if let Some(watch) = &candidate.watch {
        missing.retain(|key| watch.keys.contains(key));
    }

    // A late WebSocket fill can appear after the resumed row. Check every
    // candidate against the entire member once, including other segments.
    let metadata = &mut candidate.snapshot;
    let digest = scan_trades(dir, snapshot, |index, trade, _| {
        if index.is_multiple_of(1024) {
            space.check()?;
        }
        metadata.note_source(trade.trade_ms);
        let key = TradeKey {
            id: trade.id,
            trade_ms: trade.trade_ms,
        };
        if let Some(marker) = markers.get_mut(&key) {
            marker.first.get_or_insert(index);
            if !trade.recovered {
                marker.observed.get_or_insert(index);
            }
        }
        if !missing.is_empty() {
            missing.remove(&key);
        }
        Ok(())
    })?;
    if !missing.is_empty()
        && let Some(previous) = previous
    {
        ensure!(
            previous.end_ms <= snapshot.start_ms,
            "Invalid preceding snapshot"
        );
        // A complete, checksummed index can rule out every candidate without
        // a previous-member scan. Include both ends of each span for ties.
        if !previous.checked_metadata()
            || segments.iter().any(|s| {
                s.gap
                    .after
                    .trade_ms
                    .checked_add(1)
                    .is_none_or(|end| previous.source_overlap(s.gap.before.trade_ms, end))
            })
        {
            scan_trades(dir, previous, |index, trade, _| {
                if index.is_multiple_of(1024) {
                    space.check()?;
                }
                missing.remove(&TradeKey {
                    id: trade.id,
                    trade_ms: trade.trade_ms,
                });
                Ok(())
            })?;
        }
    }

    for window in later.windows {
        if missing.is_empty() {
            break;
        }
        scan_trades(dir, &window, |index, trade, _| {
            if index.is_multiple_of(1024) {
                space.check()?;
            }
            missing.remove(&TradeKey {
                id: trade.id,
                trade_ms: trade.trade_ms,
            });
            Ok(())
        })?;
    }
    if !missing.is_empty()
        && let Some(open) = later.open
    {
        let mut index = 0_u64;
        open.replay(|line| {
            if index.is_multiple_of(1024) {
                space.check()?;
            }
            index += 1;
            if !missing.is_empty() {
                missing.remove(&serde_json::from_slice::<TradeKey>(line)?);
            }
            Ok(())
        })?;
    }

    // Only the matching history slice may claim a missing key. Preserve
    // native order for equal timestamps and compute each outcome separately.
    let mut insertions = Vec::with_capacity(segments.len());
    let mut added = 0;
    for Segment {
        gap,
        mut rows,
        complete,
    } in segments
    {
        let at = markers[&gap.after]
            .observed
            .context("Resume trade missing from snapshot")?;
        let anchor = previous
            .filter(|s| s.last_id == gap.before.id && s.last_trade_ms == Some(gap.before.trade_ms))
            .map(|s| s.start_ms);
        if anchor.is_some() {
            candidate.anchor_window = anchor;
        }
        let anchored = anchor.is_some() || markers[&gap.before].first.is_some_and(|i| i < at);
        let span = gap.before.trade_ms..=gap.after.trade_ms;
        rows.retain(|t| span.contains(&t.trade_ms) && missing.remove(&t.key()));
        let count = rows.len() as u64;
        metadata.note_recovery(count, complete && anchored && !span.is_empty());
        candidate.checked.push(gap);
        if count > 0 {
            insertions.push((at, rows));
            added += count;
        }
    }
    let mut checked = candidate.checked.iter().peekable();
    metadata
        .interruptions
        .retain(|item| checked.next_if_eq(&item).is_none());
    metadata.partial = true;
    if added == 0 {
        // Update only the interruption outcomes. Archive bytes stay untouched.
        metadata.sha256 = Some(digest);
        return Ok(candidate);
    }

    insertions.sort_by_key(|(at, _)| *at);
    if let Some((0, rows)) = insertions.first() {
        metadata.first_id = rows[0].id.clone();
    }
    let mut insertions = insertions.into_iter().peekable();
    let mut output = candidate.create(dir, space)?;
    let mut encoded = Vec::with_capacity(256);
    let metadata = &mut *candidate.snapshot;
    scan_trades(dir, snapshot, |index, _, line| {
        if index.is_multiple_of(1024) {
            space.check()?;
        }
        while let Some((_, rows)) = insertions.next_if(|(at, _)| *at == index) {
            for trade in rows {
                candidate.inserted.push(trade.key());
                metadata.note_source(trade.trade_ms);
                write_fill(&mut output, &mut encoded, trade)?;
            }
        }
        output.write_all(line)?;
        Ok(())
    })?;
    ensure!(insertions.next().is_none(), "Missing insertion boundary");
    candidate.finish(output, added)?;
    Ok(candidate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::{Feed, IdPolicy, Market, Reconciliation, Subscription},
        storage::{Store, archive_path},
    };
    use tempfile::tempdir;

    #[test]
    fn restart_history_preserves_late_fills_and_native_order() -> Result<()> {
        #[derive(serde::Deserialize)]
        struct Capture {
            stream: String,
            start_ms: u64,
            trades: Vec<Trade>,
        }
        let captures: Vec<Capture> =
            serde_json::from_str(include_str!("../../tests/data/venue-trades.json"))?;
        for (exchange, symbol) in [("bybit", "BTCUSDT"), ("hyperliquid", "BTCUSD")] {
            let cfg = Subscription {
                exchange: exchange.into(),
                market: Market::Futures,
                symbol: symbol.into(),
                feed: Feed::Trades,
                kline_interval: None,
                interval_minutes: 1,
                retention_hours: 48,
                depth: None,
                update_ms: None,
            };
            let capture = captures.iter().find(|c| c.stream == cfg.id()).unwrap();
            let rows = &capture.trades;
            let root = tempdir()?;
            let dir = root.path();
            let open = |now| Store::open(dir, &cfg, now, IdPolicy::Opaque);
            let mut store = open(capture.start_ms)?;
            assert!(store.append(&rows[0])?);
            store.shutdown()?;
            drop(store);

            let mut store = open(rows[4].received_ms)?;
            // A fill that arrives late over the socket also appears in REST.
            assert!(store.append(&rows[4])?);
            assert!(store.append(&rows[3])?);
            store.interrupt();
            assert!(store.append(&rows[5])?);
            store.shutdown()?;
            drop(store);

            let end = capture.start_ms + cfg.interval_ms();
            let mut store = open(end)?;
            let original = &store.snapshots()[0];
            assert_eq!(original.interruptions.len(), 2);
            let page = [0usize, 1, 1, 2, 3, 4].map(|i| rows[i].clone()).to_vec();
            let pending = &original.interruptions;
            assert!(!removed_checks(pending, pending, &pending[..1]));
            assert!(!removed_checks(pending, &[], &pending[..1]));
            assert!(removed_checks(pending, &[], pending));
            assert!(!removed_checks(
                pending,
                &[],
                &[pending[1].clone(), pending[0].clone()]
            ));
            let outcomes = prepare_guarded(
                dir,
                original,
                None,
                pending
                    .iter()
                    .enumerate()
                    .map(|(i, gap)| Segment {
                        gap: gap.clone(),
                        rows: Vec::new(),
                        complete: i == 0,
                    })
                    .collect(),
                &Space::testing(),
                Later::default(),
            )?;
            assert!(outcomes.path.as_os_str().is_empty());
            assert!(outcomes.snapshot.interruptions.is_empty());
            assert_eq!(
                outcomes.snapshot.reconciliation,
                Some(Reconciliation::Unrecoverable)
            );
            let revision = prepare(dir, original, None, &pending[0], page, true)?;
            let folder = dir.join(original.start_ms.to_string());
            let finished = stage_path(&folder, &pending[0]);
            let waiting = stage_path(&folder, &pending[1]);
            let diagnostic = finished.with_extension("invalid");
            let legacy = folder.join(".history-abcdef0123456789.json");
            let mut previous = stage::History::new(&pending[1]);
            previous.retry = Some(0);
            let saved = serde_json::to_vec(&previous)?;
            std::fs::write(&legacy, &saved)?;
            for file in [
                &finished,
                &waiting,
                &diagnostic,
                &waiting.with_extension("tmp"),
            ] {
                std::fs::write(file, serde_json::to_vec(&rows[..2])?)?;
            }
            assert!(store.commit_repair(revision)?);
            drop(store);
            let store = open(end)?;
            assert!(!finished.exists());
            assert!(!waiting.with_extension("tmp").exists());
            assert!(waiting.exists() && diagnostic.exists());
            // A malformed newer file must not hide the usable pre-checksum
            // stage, for either numeric or opaque string IDs.
            assert!(!legacy.exists() && waiting.with_extension("invalid").exists());
            assert_eq!(std::fs::read(&waiting)?, saved);
            previous.retry = Some(1);
            std::fs::write(&legacy, serde_json::to_vec(&previous)?)?;
            drop(store);
            let mut store = open(end)?;
            assert_eq!(std::fs::read(&waiting)?, saved);
            assert!(legacy.exists());
            let revised = &store.snapshots()[0];
            assert_eq!(revised.interruptions.len(), 1);
            let path = archive_path(dir, revised);
            let bytes = std::fs::read(&path)?;
            let digest = revised.sha256.clone();
            assert!(digest.is_some());
            // A metadata-only update can enrich a legacy snapshot using the
            // existing recovery scan without changing its published bytes.
            let mut legacy_snapshot = revised.clone();
            legacy_snapshot.sha256 = None;
            legacy_snapshot.source_rows = None;
            legacy_snapshot.source_min_ms = None;
            legacy_snapshot.source_max_ms = None;
            let gap = &revised.interruptions[0];
            let upgraded = prepare(dir, &legacy_snapshot, None, gap, Vec::new(), true)?;
            assert_eq!(upgraded.snapshot.sha256, digest);
            assert_eq!(upgraded.snapshot.source_rows, Some(6));
            assert_eq!(upgraded.snapshot.source_min_ms, revised.source_min_ms);
            assert_eq!(upgraded.snapshot.source_max_ms, revised.source_max_ms);
            let metadata = prepare(dir, revised, None, gap, Vec::new(), true)?;
            assert!(metadata.path.as_os_str().is_empty());
            assert!(store.commit_repair(metadata)?);
            drop(store);

            let store = open(end)?;
            assert!(!waiting.exists() && !legacy.exists() && diagnostic.exists());
            let snapshot = &store.snapshots()[0];
            assert_eq!(std::fs::read(path)?, bytes);
            assert_eq!(snapshot.sha256, digest);
            let source = rows[..6].iter().map(|trade| trade.trade_ms);
            assert_eq!(snapshot.source_rows, Some(6));
            assert_eq!(snapshot.source_min_ms, source.clone().min());
            assert_eq!(snapshot.source_max_ms, source.max());
            assert_eq!(
                (snapshot.rows, snapshot.recovered, snapshot.gaps),
                (6, 2, 0)
            );
            assert_eq!(snapshot.reconciliation, Some(Reconciliation::Recovered));
            assert!(snapshot.partial && snapshot.interruptions.is_empty());
            let mut actual = Vec::new();
            scan_trades(dir, snapshot, |_, trade, _| {
                actual.push((trade.key(), trade.recovered));
                Ok(())
            })?;
            assert_eq!(
                actual,
                [0usize, 1, 2, 4, 3, 5].map(|i| (rows[i].key(), i == 1 || i == 2))
            );
        }
        Ok(())
    }
}
