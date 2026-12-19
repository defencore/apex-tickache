//! Reconcile one interrupted stream segment using native trade identities.
//! The recovery task supplies the bounded history slice in exchange order.

use super::repair::{Prepared, scan_trades, write_fill};
use crate::model::{Interruption, Snapshot, Trade, TradeId, TradeKey};
use anyhow::{Context, Result, ensure};
use std::{
    collections::HashSet,
    hash::{DefaultHasher, Hash, Hasher},
    io::Write,
    path::{Path, PathBuf},
};

// Store a short-lived exchange response next to its journal. Publication
// moves both together. A second restart can reuse even an expired REST tail.
pub(crate) fn stage_path(folder: &Path, gap: &Interruption) -> PathBuf {
    let mut hash = DefaultHasher::new();
    gap.hash(&mut hash);
    folder.join(format!(".history-{:016x}.json", hash.finish()))
}

pub(crate) fn prepare(
    dir: &Path,
    snapshot: &Snapshot,
    previous: Option<&Snapshot>,
    mut rows: Vec<Trade>,
    complete: bool,
) -> Result<Prepared> {
    let gap = snapshot
        .interruptions
        .first()
        .context("Missing interruption")?;
    ensure!(
        snapshot.gaps == 0
            && gap.before.id != TradeId::Absent
            && gap.after.id != TradeId::Absent
            && gap.before != gap.after
            && rows.iter().all(|t| t.id != TradeId::Absent),
        "Invalid trade reconciliation"
    );

    // Keep only the candidate keys in memory. A late WebSocket fill can
    // appear *after* the resumed row, so deduplication must precede writing.
    let span = gap.before.trade_ms..=gap.after.trade_ms;
    let mut missing: HashSet<_> = rows
        .iter()
        .filter(|t| span.contains(&t.trade_ms))
        .map(Trade::key)
        .filter(|key| *key != gap.before && *key != gap.after)
        .collect();
    let mut at = None;
    let mut candidate = Prepared::new(snapshot);
    let digest = scan_trades(dir, snapshot, |index, trade, _| {
        candidate.snapshot.note_source(trade.trade_ms);
        let key = TradeKey {
            id: trade.id,
            trade_ms: trade.trade_ms,
        };
        if !trade.recovered && at.is_none() && key == gap.after {
            at = Some(index);
        }
        if span.contains(&key.trade_ms) {
            missing.remove(&key);
        }
        Ok(())
    })?;
    let at = at.context("Resume trade missing from snapshot")?;
    if !missing.is_empty()
        && let Some(previous) = previous
    {
        ensure!(
            previous.end_ms <= snapshot.start_ms,
            "Invalid preceding snapshot"
        );
        scan_trades(dir, previous, |_, trade, _| {
            if span.contains(&trade.trade_ms) {
                missing.remove(&TradeKey {
                    id: trade.id,
                    trade_ms: trade.trade_ms,
                });
            }
            Ok(())
        })?;
    }

    // Retain the first copy of each new key in exchange order. In particular
    // native IDs do not provide a tie-breaker for equal timestamps.
    rows.retain(|t| missing.remove(&t.key()));
    let added = rows.len() as u64;
    candidate.snapshot.interruptions.remove(0);
    candidate.snapshot.partial = true;
    candidate
        .snapshot
        .note_recovery(added, complete && !span.is_empty());
    if added == 0 {
        // Update only the interruption outcome. Archive bytes stay untouched.
        candidate.snapshot.sha256 = Some(digest);
        return Ok(candidate);
    }

    if at == 0 {
        candidate.snapshot.first_id = rows[0].id.clone();
    }
    let mut output = candidate.create(dir)?;
    let mut encoded = Vec::with_capacity(256);
    scan_trades(dir, snapshot, |index, _, line| {
        if index == at {
            for trade in rows.drain(..) {
                candidate.snapshot.note_source(trade.trade_ms);
                write_fill(&mut output, &mut encoded, trade)?;
            }
        }
        output.write_all(line)?;
        Ok(())
    })?;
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
            let revision = prepare(dir, original, None, page, true)?;
            assert!(store.commit_repair(revision)?);
            let revised = &store.snapshots()[0];
            assert_eq!(revised.interruptions.len(), 1);
            let path = archive_path(dir, revised);
            let bytes = std::fs::read(&path)?;
            let digest = revised.sha256.clone();
            assert!(digest.is_some());
            // A metadata-only update can enrich a legacy snapshot using the
            // existing recovery scan without changing its published bytes.
            let mut legacy = revised.clone();
            legacy.sha256 = None;
            legacy.source_rows = None;
            legacy.source_min_ms = None;
            legacy.source_max_ms = None;
            let upgraded = prepare(dir, &legacy, None, Vec::new(), true)?;
            assert_eq!(upgraded.snapshot.sha256, digest);
            assert_eq!(upgraded.snapshot.source_rows, Some(6));
            assert_eq!(upgraded.snapshot.source_min_ms, revised.source_min_ms);
            assert_eq!(upgraded.snapshot.source_max_ms, revised.source_max_ms);
            let metadata = prepare(dir, revised, None, Vec::new(), true)?;
            assert!(metadata.path.as_os_str().is_empty());
            assert!(store.commit_repair(metadata)?);
            drop(store);

            let store = open(end)?;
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
