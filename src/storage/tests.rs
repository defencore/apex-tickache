use super::*;
use crate::{
    exchange::recorded_trades,
    model::{Feed, Market},
};
use flate2::read::GzDecoder;
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions,
    io::{BufRead, BufReader, Read},
};
use tempfile::tempdir;

pub(super) fn config() -> Subscription {
    Subscription {
        exchange: "binance".into(),
        market: Market::Futures,
        symbol: "SOLUSDT".into(),
        feed: Feed::Trades,
        kline_interval: None,
        interval_minutes: 1,
        retention_hours: 48,
        depth: None,
        update_ms: None,
    }
}

// Original observations keep both captured timestamps. Tests replaying
// a late fill advance only the local receipt time. Exchange timestamps
// and all fill fields remain as recorded in the public Binance responses.
fn start(row: &Trade, cfg: &Subscription) -> u64 {
    row.received_ms / cfg.interval_ms() * cfg.interval_ms()
}

fn read(dir: &Path, stats: &Snapshot) -> Result<Vec<Trade>> {
    let file = File::open(snapshot_path(dir, stats.start_ms))?;
    assert_eq!(file.metadata()?.len(), stats.bytes);
    let mut data = String::new();
    GzDecoder::new(file).read_to_string(&mut data)?;
    assert!(data.ends_with('\n'));
    assert_eq!(data.lines().count() as u64, stats.rows);
    Ok(data
        .lines()
        .map(serde_json::from_str)
        .collect::<serde_json::Result<_>>()?)
}

#[test]
fn opt_in_budget_retires_the_oldest_prefix_and_preserves_the_recovery_checkpoint() -> Result<()> {
    let root = tempdir()?;
    let cfg = config();
    let rows = recorded_trades();
    let split = rows.partition_point(|r| r.received_ms == rows[0].received_ms);
    let first = &rows[split - 1];
    let last = &rows[split];
    let mut store = Store::open(root.path(), &cfg, first.received_ms, IdPolicy::Sequential)?;
    assert!(store.append(first)?);
    assert!(store.append(last)?);
    let end = start(last, &cfg) + cfg.interval_ms();
    store.tick(end)?;
    store.trim_archive(0)?;
    assert_eq!(store.snapshots().len(), 2);
    store.trim_archive(u64::MAX)?;
    assert_eq!(store.snapshots().len(), 1);
    assert!(!root.path().join(start(first, &cfg).to_string()).exists());
    assert_eq!(store.last_id(), last.id.number());
    drop(store);
    let store = Store::open(root.path(), &cfg, end, IdPolicy::Sequential)?;
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.last_id(), last.id.number());
    assert_eq!(read(root.path(), &store.snapshots()[0])?[0].id, last.id);
    Ok(())
}

#[test]
fn legacy_snapshot_reopens_without_guessing_its_digest_or_source_range() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let end = begin + cfg.interval_ms();
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    assert!(store.append(&rows[0])?);
    assert_eq!(store.current_start_ms(), Some(begin));
    let mut line = serde_json::to_vec(&rows[0])?;
    line.push(b'\n');
    assert_eq!(store.last_line(), line);
    store.tick(end)?;
    assert_eq!(store.current_start_ms(), None);
    drop(store);

    let path = dir.join(begin.to_string()).join(META);
    let mut metadata: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
    for key in [
        "metadata_crc32",
        "sha256",
        "source_rows",
        "source_min_ms",
        "source_max_ms",
    ] {
        assert!(metadata.as_object_mut().unwrap().remove(key).is_some());
    }
    fs::write(path, serde_json::to_vec(&metadata)?)?;
    let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    let restored = &store.snapshots()[0];
    assert_eq!(serde_json::to_value(restored)?, metadata);
    assert_eq!(read(dir, restored)?[0].id, rows[0].id);
    Ok(())
}

#[test]
fn corrupt_sidecar_cannot_evict_a_valid_active_journal() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let next = rows.iter().find(|t| start(t, &cfg) != begin).unwrap();
    for legacy in [false, true] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        store.settings.compact = true;
        for row in [&rows[0], &rows[2], next] {
            assert!(store.append(row)?);
        }
        store.shutdown()?;
        let snapshot = &store.snapshots()[0];
        assert!(!snapshot.packed && snapshot.checked_metadata());
        assert!(
            serde_json::to_value(snapshot)?
                .get("metadata_crc32")
                .is_none()
        );
        let file = dir.join(begin.to_string()).join(META);
        let bytes = fs::read(&file)?;
        if legacy {
            // Corrupt just the old metadata. Its ID span remains plausible,
            // but the purported final ID matches the first journal row.
            let mut damaged = snapshot.clone();
            damaged.last_id = next.id.clone();
            damaged.gaps = next.id.number().unwrap() - rows[0].id.number().unwrap() - 1;
            fs::write(&file, serde_json::to_vec(&damaged)?)?;
        } else {
            // A structurally valid timestamp edit is invisible to the gzip
            // hash. Only verification of the JSON prefix catches this.
            let text = String::from_utf8(bytes)?;
            let changed = text.replacen(
                &format!("\"source_max_ms\":{}", rows[2].trade_ms),
                &format!("\"source_max_ms\":{}", rows[3].trade_ms),
                1,
            );
            assert_ne!(changed, text);
            fs::write(&file, changed)?;
        }
        drop(store);

        let store = Store::open(dir, &cfg, next.received_ms, IdPolicy::Sequential)?;
        assert_eq!(store.integrity.quarantined_windows, 1);
        assert_eq!(store.integrity.quarantined_journals, 0);
        assert!(store.snapshots().is_empty());
        assert_eq!(store.current_rows(), 1);
        assert_eq!(store.last_id(), next.id.number());
        assert!(dir.join(CURRENT).join(JOURNAL).is_file());
    }
    Ok(())
}

#[test]
fn reconciliation_skips_only_a_checked_disjoint_predecessor() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let second = rows.partition_point(|r| start(r, &cfg) == begin);
    // Exercise native-key reconciliation on the two captured receipt
    // windows. Only the second archive contains the interruption.
    for compact in [true, false] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Opaque)?;
        store.settings.compact = compact;
        store.append(&rows[0])?;
        store.append(&rows[second])?;
        store.interrupt();
        store.append(&rows[second + 2])?;
        let end = start(&rows[second], &cfg) + cfg.interval_ms();
        store.tick(end)?;
        drop(store);
        let store = Store::open(dir, &cfg, end, IdPolicy::Opaque)?;
        let [previous, current] = store.snapshots() else {
            anyhow::bail!("Expected two windows")
        };
        let gap = &current.interruptions[0];
        let prepare = |prior: &Snapshot| {
            reconcile::prepare(
                dir,
                current,
                Some(prior),
                gap,
                vec![rows[second + 1].clone()],
                true,
            )
        };
        // An inaccessible earlier archive proves that no read was needed.
        fs::rename(archive_path(dir, previous), dir.join("held"))?;
        assert_eq!(prepare(previous)?.snapshot.recovered, 1);
        let mut legacy = previous.clone();
        legacy.metadata_crc32 = None;
        legacy.packed = false;
        assert!(prepare(&legacy).is_err());
        let mut incomplete = previous.clone();
        incomplete.source_rows = None;
        assert!(prepare(&incomplete).is_err());
        let mut tied = previous.clone();
        tied.source_max_ms = Some(gap.before.trade_ms);
        assert!(prepare(&tied).is_err());
    }
    Ok(())
}

#[test]
fn maintenance_uses_one_sync_decision_and_persists_replayed_names() -> Result<()> {
    let root = tempdir()?;
    let cfg = config();
    let row = &recorded_trades()[0];
    let at = row.received_ms;
    let open = || Store::open(root.path(), &cfg, at, IdPolicy::Sequential);
    let mut store = open()?;
    store.settings.sync_ms = 0;
    assert!(store.append(row)?);
    let inline = store.maintenance(at, false);
    assert!(inline.blocking && inline.sync.is_none());
    // SOLUSDT trades use the first slot in the five-second sync period.
    store.settings.sync_ms = 5000;
    store.maintain(inline)?;
    assert!(!store.journal_clean());
    let sync = store.maintenance(at, true);
    assert!(sync.blocking && sync.sync.is_some());
    store.maintain(sync)?;
    assert!(store.journal_clean());
    drop(store);
    let mut restored = open()?;
    // Opening the store already runs a maintenance tick. It can cover the
    // directory barrier itself if the configured startup period is due.
    if restored.settings.sync_ms == 5000 {
        assert!(restored.journal_clean());
    }
    restored.settings.sync_ms = 5000;
    let first = restored.maintenance(at, false);
    assert_eq!(first.blocking, !restored.journal_clean());
    assert_eq!(first.sync.is_some(), first.blocking);
    restored.maintain(first)?;
    assert!(restored.journal_clean());
    let boundary = start(row, &cfg) + cfg.interval_ms();
    assert!(!restored.maintenance(boundary, false).blocking);
    assert!(restored.maintenance(boundary, true).blocking);
    restored.tick(boundary)?;
    assert_eq!(read(root.path(), &restored.snapshots()[0])?[0].id, row.id);
    Ok(())
}

#[test]
fn indexed_ticks_use_the_selected_batch_before_reserving_disk_work() -> Result<()> {
    let captures: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
    let cfg: Subscription = serde_json::from_value(captures[0]["config"].clone())?;
    let row: Record = serde_json::from_value(captures[0]["records"][0].clone())?;
    let at = row.received_ms();
    for fixed in [false, true] {
        let root = tempdir()?;
        let mut store = Store::open(root.path(), &cfg, at, IdPolicy::Observation)?;
        store.settings.codec = Codec::Gzip;
        store.settings.sync_ms = 0;
        store.settings.batch_bytes = if fixed { MAX_BATCH } else { 0 };
        // Replay the same captured book to drive the adaptive writer past
        // its minimum batch, without changing any underlying book levels.
        if !fixed {
            for _ in 0..256 {
                assert!(store.append_record(&row)?);
            }
            let warm = store.maintenance(at, false);
            assert!(warm.batch_bytes > BATCH);
            store.maintain(warm)?;
        }
        for _ in 0..1024 {
            assert!(store.append_record(&row)?);
            let window = store.active.as_ref().unwrap();
            let recent = window.stats.bytes - window.last_tick_bytes;
            if window.pending.len() >= BATCH && (fixed || recent >= MAX_BATCH as u64 * 3) {
                break;
            }
        }
        let pending = store.active.as_ref().unwrap().pending.len();
        let tick = store.maintenance(at, false);
        assert!((BATCH..tick.batch_bytes).contains(&pending));
        assert!(!tick.blocking);
        store.maintain(tick)?;
        assert_eq!(store.active.as_ref().unwrap().pending.len(), pending);
        // With no further arrivals the adaptive target falls to 8 KiB.
        let idle = store.maintenance(at, false);
        assert_eq!(idle.blocking, !fixed);
        store.maintain(idle)?;
        assert_eq!(store.active.as_ref().unwrap().pending.is_empty(), !fixed);
    }
    Ok(())
}

#[test]
fn staggered_gzip_preflush_keeps_the_window_open_and_the_sync_policy_intact() -> Result<()> {
    let root = tempdir()?;
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let end = begin + cfg.interval_ms();
    let mut store = Store::open(root.path(), &cfg, begin, IdPolicy::Sequential)?;
    store.settings.codec = Codec::Gzip;
    store.settings.compact = false;
    store.settings.sync_ms = 0;
    assert!(store.append(&rows[0])?);
    assert!(!store.maintenance(end - 1001, true).blocking);
    // An in-flight producer can defer rotation but still allow preflush.
    let tick = store.maintenance(end - 500, false);
    assert!(tick.preflush && tick.blocking && tick.sync.is_none());
    store.maintain(tick)?;
    let active = store.active.as_ref().unwrap();
    assert!(active.pending.is_empty());
    assert!(active.journal.pending_index() > 0);
    assert_eq!(active.journal.synced, 0);
    assert!(!store.maintenance(end - 200, true).blocking);
    assert!(store.snapshots().is_empty());
    assert!(store.append(&rows[1])?);
    assert!(!store.maintenance(end, false).blocking);
    store.tick(end)?;
    let sealed = &store.snapshots()[0];
    assert_eq!((sealed.start_ms, sealed.end_ms), (begin, end));
    assert_eq!(
        serde_json::to_value(read(root.path(), sealed)?)?,
        serde_json::to_value(&rows[..2])?
    );
    Ok(())
}

#[test]
fn utc_rotation_on_append_and_while_idle() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let split = rows.partition_point(|r| r.received_ms == rows[0].received_ms);
    let first_start = start(&rows[0], &cfg);
    let second_start = start(&rows[split], &cfg);
    assert!(first_start < second_start);
    let mut store = Store::open(dir, &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
    for row in &rows[..split] {
        assert!(store.append(row)?);
    }
    store.tick(first_start + cfg.interval_ms() - 1)?;
    assert!(store.snapshots().is_empty());
    assert!(!snapshot_path(dir, first_start).exists());
    assert!(store.current_bytes() > 0);
    assert!(store.append(&rows[split])?);
    assert_eq!(store.current_rows(), 1);
    let first = &store.snapshots()[0];
    let source = rows[..split].iter().map(|t| t.trade_ms);
    assert_eq!(first.source_rows, Some(first.rows));
    assert_eq!(first.source_min_ms, source.clone().min());
    assert_eq!(first.source_max_ms, source.max());
    let digest = Sha256::digest(fs::read(archive_path(dir, first))?);
    assert_eq!(first.sha256, Some(format!("{digest:x}")));
    assert_eq!(
        (first.start_ms, first.end_ms),
        (first_start, first_start + cfg.interval_ms())
    );
    assert_eq!(
        first.partial,
        rows[0].received_ms > first_start || first.gaps > 0
    );
    assert_eq!(
        serde_json::to_value(read(dir, first)?)?,
        serde_json::to_value(&rows[..split])?
    );
    assert!(!dir.join(first_start.to_string()).join(JOURNAL).exists());
    for row in &rows[split + 1..] {
        assert!(store.append(row)?);
    }
    store.tick(second_start + cfg.interval_ms())?;
    store.tick(second_start + cfg.interval_ms() * 2)?;
    assert_eq!(store.current_rows(), 0);
    assert_eq!(store.snapshots().len(), 2);
    let second = &store.snapshots()[1];
    assert_eq!(second.start_ms, second_start);
    assert_eq!(second.partial, second.gaps > 0);
    assert_eq!(
        serde_json::to_value(read(dir, second)?)?,
        serde_json::to_value(&rows[split..])?
    );
    Ok(())
}

#[test]
fn quarter_hour_window_is_hidden_until_boundary() -> Result<()> {
    let root = tempdir()?;
    let cfg = Subscription {
        kline_interval: None,
        interval_minutes: 15,
        ..config()
    };
    let row = &recorded_trades()[0];
    let boundary = start(row, &cfg) + cfg.interval_ms();
    let mut store = Store::open(root.path(), &cfg, start(row, &cfg), IdPolicy::Sequential)?;
    assert!(store.append(row)?);
    store.mark_partial();
    store.tick(boundary - 1)?;
    assert!(store.snapshots().is_empty());
    store.tick(boundary)?;
    let snapshot = &store.snapshots()[0];
    assert!(snapshot.partial);
    assert_eq!(snapshot.end_ms, boundary);
    assert_eq!(snapshot.end_ms - snapshot.start_ms, 900_000);
    assert!(snapshot.start_ms.is_multiple_of(900_000));
    assert_eq!(snapshot.first_id, row.id);
    Ok(())
}

#[test]
fn duplicates_gaps_and_late_rows_do_not_change_published_rows() -> Result<()> {
    let root = tempdir()?;
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[1];
    let mut store = Store::open(root.path(), &cfg, start(first, &cfg), IdPolicy::Sequential)?;
    assert!(store.append(first)?);
    assert!(!store.append(first)?);
    assert!(!store.append(&rows[0])?);
    store.tick(start(first, &cfg) + cfg.interval_ms())?;
    assert!(!store.append(&rows[2])?);
    assert_eq!(store.last_id(), first.id.number());
    let last = rows.last().unwrap();
    assert!(store.append(&rows[rows.len() - 3])?);
    assert!(store.append(last)?);
    let skipped = last.id.number().unwrap() - first.id.number().unwrap() - 2;
    assert!(skipped > 0);
    assert_eq!(store.current_gaps(), skipped);
    store.tick(start(last, &cfg) + cfg.interval_ms())?;
    assert_eq!(store.snapshots()[0].rows, 1);
    assert!(store.snapshots()[0].partial);
    assert_eq!(store.snapshots()[1].gaps, skipped);
    assert!(store.snapshots()[1].partial);
    Ok(())
}

#[test]
fn late_receipts_mark_only_the_original_window_across_restarts() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let end = begin + cfg.interval_ms();
    let late = Record::Trade(rows[3].clone());
    for compact in [false, true] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        store.settings.compact = compact;
        for row in &rows[..3] {
            assert!(store.append(row)?);
        }
        store.tick(end)?;
        let marker = dir.join(begin.to_string()).join(LATE);
        let archive = archive_path(dir, &store.snapshots()[0]);
        let bytes = fs::read(&archive)?;
        for trade in &rows[..3] {
            let duplicate = Record::Trade(trade.clone());
            assert!(!store.append_record(&duplicate)?);
            assert!(!store.is_late(&duplicate));
            assert!(store.late_window(&duplicate).is_none());
        }
        assert!(!marker.exists());
        assert!(!store.snapshots()[0].partial);
        if compact {
            // A later ID can advance the cursor while the older receipt
            // remains absent. It must not be mistaken for a duplicate.
            assert!(store.append(rows.last().unwrap())?);
        }
        assert!(!store.append_record(&late)?);
        assert!(store.is_late(&late));
        assert!(store.late_window(&late).unwrap().partial);
        assert!(!store.pending_partial);
        assert!(marker.is_file());
        store.shutdown()?;
        drop(store);
        let reopened = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
        let affected = reopened.late_window(&late).unwrap();
        assert_eq!(affected.start_ms, begin);
        assert_eq!(affected.packed, compact);
        assert_eq!(affected.rows, 3);
        assert!(affected.partial);
        assert!(!reopened.pending_partial);
        assert_eq!(fs::read(archive)?, bytes);
    }
    Ok(())
}

#[test]
fn late_receipt_without_a_retained_window_leaves_live_capture_complete() -> Result<()> {
    let root = tempdir()?;
    let cfg = config();
    let rows = recorded_trades();
    let last = rows.last().unwrap();
    let begin = start(last, &cfg);
    let mut store = Store::open(root.path(), &cfg, begin, IdPolicy::Sequential)?;
    assert!(store.append(last)?);
    let late = Record::Trade(rows[0].clone());
    assert!(!store.append_record(&late)?);
    assert!(store.is_late(&late));
    assert!(store.late_window(&late).is_none());
    store.tick(begin + cfg.interval_ms())?;
    assert!(!store.snapshots()[0].partial);
    assert!(!store.pending_partial);
    Ok(())
}

#[test]
fn legacy_restart_repairs_torn_tail_and_upgrades_on_rotation() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[0];
    let next = &rows[1];
    let end = start(first, &cfg) + cfg.interval_ms();
    let journal = dir.join(CURRENT).join(LEGACY_JOURNAL);
    fs::create_dir(dir.join(CURRENT))?;
    let mut original = serde_json::to_vec(first)?;
    original.push(b'\n');
    fs::write(&journal, &original)?;
    let valid = fs::metadata(&journal)?.len();
    let line = serde_json::to_vec(next)?;
    OpenOptions::new()
        .append(true)
        .open(&journal)?
        .write_all(&line[..line.len() / 2])?;
    File::create(dir.join(CURRENT).join(ARCHIVE))?;
    let mut store = Store::open(dir, &cfg, next.received_ms, IdPolicy::Sequential)?;
    assert_eq!(store.activity().journal_format, Some("legacy"));
    assert_eq!(fs::metadata(&journal)?.len(), valid);
    assert_eq!(store.last_id(), first.id.number());
    assert!(!store.append(first)?);
    assert!(store.append(next)?);
    check_open_trades(
        store.open_window()?.unwrap(),
        start(first, &cfg),
        &rows[..2],
    )?;
    store.shutdown()?;
    drop(store);
    original.extend_from_slice(&line);
    original.push(b'\n');
    assert_eq!(fs::read(&journal)?, original);
    let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    assert!(store.snapshots()[0].partial);
    assert!(
        !dir.join(start(first, &cfg).to_string())
            .join(LEGACY_JOURNAL)
            .exists()
    );
    assert_eq!(
        serde_json::to_value(read(dir, &store.snapshots()[0])?)?,
        serde_json::to_value(&rows[..2])?
    );
    drop(store);
    let mut store = Store::open(dir, &cfg, end + 1, IdPolicy::Sequential)?;
    assert_eq!(store.last_id(), next.id.number());
    assert!(!store.append(next)?);
    assert!(store.append(rows.last().unwrap())?);
    store.shutdown()?;
    assert_eq!(store.activity().journal_format, Some("lz4"));
    assert!(dir.join(CURRENT).join(JOURNAL).exists());
    assert!(!journal.exists());
    Ok(())
}

#[test]
fn recovery_preserves_a_malformed_complete_legacy_journal() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    fs::create_dir(dir.join(CURRENT))?;
    let journal = dir.join(CURRENT).join(LEGACY_JOURNAL);
    let row = &recorded_trades()[0];
    let mut line = serde_json::to_vec(row)?;
    line.pop();
    line.push(b'\n');
    fs::write(&journal, &line)?;
    let cfg = config();
    let begin = start(row, &cfg);
    let store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    assert_eq!(store.integrity.quarantined_journals, 1);
    let quarantine = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
    assert_eq!(fs::read(quarantine.join(LEGACY_JOURNAL))?, line);
    assert!(!journal.exists());
    drop(store);
    // A restart before the next event must not lose the interruption.
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    let status = serde_json::to_value(store.integrity)?;
    assert_eq!(status["quarantined_windows"], 1);
    assert_eq!(status["quarantined_journals"], 1);
    assert_eq!(status["last_reason"], "journal");
    assert!(status["last_quarantined_start_ms"].is_null());
    assert!(store.append(row)?);
    store.tick(begin + cfg.interval_ms())?;
    assert!(store.snapshots()[0].partial);
    Ok(())
}

#[test]
fn restart_replays_complete_blocks_and_trims_only_a_short_tail() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[0];
    let end = start(first, &cfg) + cfg.interval_ms();
    let batch = &rows[..rows.partition_point(|t| t.received_ms < end)];
    let split = batch.len() / 2;
    let root = tempdir()?;
    let path = root.path().join(CURRENT).join(JOURNAL);
    let mut store = Store::open(root.path(), &cfg, first.received_ms, IdPolicy::Sequential)?;
    for row in &batch[..split] {
        assert!(store.append(row)?);
    }
    store.tick(first.received_ms)?;
    let boundary = fs::metadata(&path)?.len() as usize;
    for row in &batch[split..] {
        assert!(store.append(row)?);
    }
    store.shutdown()?;
    drop(store);
    let complete = fs::read(&path)?;
    assert!(boundary > 0 && complete.len() > boundary + 20);

    // Crash in the header, after the header, inside the payload, or after it.
    for cut in [
        boundary + 3,
        boundary + 20,
        complete.len() - 1,
        complete.len(),
    ] {
        let copy = tempdir()?;
        let dir = copy.path();
        fs::create_dir(dir.join(CURRENT))?;
        let journal = dir.join(CURRENT).join(JOURNAL);
        fs::write(&journal, &complete[..cut])?;
        let mut store = Store::open(dir, &cfg, first.received_ms, IdPolicy::Sequential)?;
        assert_eq!(store.integrity.quarantined_windows, 0);
        let intact = cut == complete.len();
        let valid = if intact { cut } else { boundary };
        let count = if intact { batch.len() } else { split };
        assert_eq!(fs::read(&journal)?, &complete[..valid]);
        assert_eq!(store.last_id(), batch[count - 1].id.number());
        let activity = store.activity();
        assert_eq!(activity.input_bytes, 0);
        assert_eq!(activity.journal_bytes, 0);
        assert_eq!(store.current_bytes(), valid as u64 + activity.archive_bytes);
        for (index, row) in batch.iter().enumerate() {
            assert_eq!(store.append(row)?, index >= count);
        }
        store.tick(end)?;
        assert_eq!(
            serde_json::to_value(read(dir, &store.snapshots()[0])?)?,
            serde_json::to_value(batch)?
        );
    }
    Ok(())
}

#[test]
fn complete_block_corruption_is_preserved_for_inspection() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let now = rows[0].received_ms;
    let mut store = Store::open(dir, &cfg, now, IdPolicy::Sequential)?;
    store.append(&rows[0])?;
    store.append(&rows[1])?;
    store.shutdown()?;
    drop(store);
    let path = dir.join(CURRENT).join(JOURNAL);
    let complete = fs::read(&path)?;
    // Damage the magic, stored length, header checksum and payload in turn.
    for offset in [0, 8, 16, complete.len() - 1] {
        let copy = tempdir()?;
        let dir = copy.path();
        fs::create_dir(dir.join(CURRENT))?;
        let mut damaged = complete.clone();
        damaged[offset] ^= 1;
        fs::write(dir.join(CURRENT).join(JOURNAL), &damaged)?;
        let store = Store::open(dir, &cfg, now, IdPolicy::Sequential)?;
        assert_eq!(store.integrity.quarantined_windows, 1);
        assert_eq!(store.integrity.quarantined_journals, 1);
        assert_eq!(store.current_rows(), 0);
        assert_eq!(store.last_id(), None);
        let quarantine = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
        assert_eq!(fs::read(quarantine.join(JOURNAL))?, damaged);
        assert!(!dir.join(CURRENT).exists());
    }
    Ok(())
}

#[test]
fn corrupt_late_block_rolls_back_to_the_last_published_trade() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let split = rows.partition_point(|t| t.received_ms == rows[0].received_ms);
    let begin = start(&rows[split], &cfg);
    let mut store = Store::open(dir, &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
    for row in &rows[..=split] {
        assert!(store.append(row)?);
    }
    store.tick(rows[split].received_ms)?;
    assert!(store.append(&rows[split + 1])?);
    store.shutdown()?;
    drop(store);
    let current = dir.join(CURRENT);
    let archive = fs::read(current.join(ARCHIVE))?;
    let mut damaged = fs::read(current.join(JOURNAL))?;
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(current.join(JOURNAL), &damaged)?;
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    assert_eq!(store.current_rows(), 0);
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.last_id(), rows[split - 1].id.number());
    assert_eq!(
        serde_json::to_value(store.integrity)?["last_quarantined_start_ms"],
        begin
    );
    let quarantine = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
    assert_eq!(fs::read(quarantine.join(JOURNAL))?, damaged);
    assert_eq!(fs::read(quarantine.join(ARCHIVE))?, archive);
    assert!(!quarantine.join(REPLAY_ARCHIVE).exists());
    assert!(store.append(&rows[split])?);
    store.tick(begin + cfg.interval_ms())?;
    assert_eq!(store.snapshots()[1].rows, 1);
    assert!(store.snapshots()[1].partial);
    Ok(())
}

#[test]
fn replay_io_error_leaves_the_good_journal_in_place() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let row = &recorded_trades()[0];
    let open = || Store::open(dir, &config(), row.received_ms, IdPolicy::Sequential);
    let mut store = open()?;
    assert!(store.append(row)?);
    store.shutdown()?;
    drop(store);
    let current = dir.join(CURRENT);
    let journal = fs::read(current.join(JOURNAL))?;
    let archive = fs::read(current.join(ARCHIVE))?;
    fs::create_dir(current.join(REPLAY_ARCHIVE))?;
    assert!(open().err().unwrap().is::<std::io::Error>());
    assert!(!dir.join(QUARANTINE).exists());
    assert_eq!(fs::read(current.join(JOURNAL))?, journal);
    assert_eq!(fs::read(current.join(ARCHIVE))?, archive);
    fs::remove_dir(current.join(REPLAY_ARCHIVE))?;
    assert_eq!(open()?.current_rows(), 1);
    Ok(())
}

#[tokio::test]
async fn corrupt_active_journal_does_not_block_another_stream() -> Result<()> {
    let root = tempdir()?;
    let cfg = config();
    let captures: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
    let other: Subscription = serde_json::from_value(captures[0]["config"].clone())?;
    let streams = root.path().join("streams");
    let healthy = streams.join(other.id()).join(CURRENT);
    fs::create_dir_all(&healthy)?;
    let mut intact = serde_json::to_vec(&captures[0]["records"][0])?;
    intact.push(b'\n');
    fs::write(healthy.join(LEGACY_JOURNAL), intact)?;
    let current = streams.join(cfg.id()).join(CURRENT);
    fs::create_dir_all(&current)?;
    let mut line = serde_json::to_vec(&recorded_trades()[0])?;
    line.pop();
    line.push(b'\n');
    fs::write(current.join(LEGACY_JOURNAL), line)?;
    let saved = serde_json::json!([
        {"config": cfg, "enabled": false},
        {"config": other, "enabled": false}
    ]);
    fs::write(
        root.path().join("subscriptions.json"),
        serde_json::to_vec(&saved)?,
    )?;
    let engine =
        crate::engine::Engine::load(root.path().to_owned(), crate::exchange::adapters()?).await?;
    let statuses = engine.status().await;
    engine.shutdown().await?;
    assert_eq!(statuses.len(), 2);
    for (id, count) in [(cfg.id(), 1), (other.id(), 0)] {
        let status = statuses.iter().find(|s| s["id"] == id).unwrap();
        assert_eq!(status["integrity"]["quarantined_journals"], count);
    }
    Ok(())
}

#[test]
fn storage_counters_track_journal_and_archive_bytes_across_rotation_and_clear() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let end = begin + cfg.interval_ms();
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    let mut expected = Vec::new();
    for trade in rows.iter().take_while(|t| t.received_ms < end) {
        assert!(store.append(trade)?);
        serde_json::to_writer(&mut expected, trade)?;
        expected.push(b'\n');
    }
    store.tick(end - 1)?;
    let active = store.activity();
    let journal = dir.join(CURRENT).join(JOURNAL);
    assert_eq!(active.journal_format, Some("lz4"));
    assert_eq!(active.input_bytes, expected.len() as u64);
    assert_eq!(active.journal_bytes, fs::metadata(&journal)?.len());
    assert!(active.journal_bytes < active.input_bytes);
    assert_eq!(
        store.current_bytes(),
        active.journal_bytes + active.archive_bytes
    );
    assert!(active.last_flush_ms.is_some());
    assert!(active.compression_ratio.is_none());

    store.tick(end)?;
    let sealed = store.activity();
    let archive = snapshot_path(dir, begin);
    let mut actual = Vec::new();
    GzDecoder::new(File::open(&archive)?).read_to_end(&mut actual)?;
    assert_eq!(actual, expected);
    assert_eq!(sealed.archive_bytes, fs::metadata(&archive)?.len());
    assert_eq!(sealed.journal_bytes, active.journal_bytes);
    assert_eq!(sealed.journal_format, None);
    assert_eq!(
        sealed.compression_ratio,
        Some(expected.len() as f64 / sealed.archive_bytes as f64)
    );
    assert!(sealed.last_seal_ms.is_some());
    assert_eq!(sealed.peak_seal_ms, sealed.last_seal_ms);
    assert!(sealed.last_seal_sync_ms.is_some());
    assert!(sealed.last_seal_sync_ms <= sealed.last_seal_ms);
    assert_eq!(sealed.peak_seal_sync_ms, sealed.last_seal_sync_ms);
    assert_eq!(
        sealed.peak_publication_lag_ms,
        sealed.last_publication_lag_ms
    );
    assert_eq!(store.current_bytes(), 0);

    // Clearing a second open window must not subtract earlier writes.
    let last = rows.last().unwrap();
    assert!(store.append(last)?);
    store.tick(last.received_ms)?;
    let before = store.activity();
    assert!(before.journal_bytes > sealed.journal_bytes);
    store.clear(last.received_ms)?;
    let after = store.activity();
    assert_eq!(store.current_bytes(), 0);
    assert_eq!(after.input_bytes, before.input_bytes);
    assert_eq!(after.journal_bytes, before.journal_bytes);
    assert_eq!(after.archive_bytes, before.archive_bytes);
    assert_eq!(after.compression_ratio, sealed.compression_ratio);
    assert_eq!(after.journal_format, None);
    Ok(())
}

#[test]
fn unpublished_packed_index_replays_from_the_journal_after_format_change() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let end = begin + cfg.interval_ms();
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    store.settings.compact = true;
    store.settings.codec = Codec::Zstd;
    for row in &rows[..3] {
        assert!(store.append(row)?);
    }
    let current = dir.join(CURRENT);
    assert!(current.join(packed::FILE).is_file());
    assert!(!current.join(ARCHIVE).exists());
    assert!(store.snapshots().is_empty());
    // Stop after the index is durable, before the directory rename.
    let mut window = store.active.take().unwrap();
    window.sync()?;
    window.stats.packed = true;
    window
        .encoder
        .finish()?
        .publish(&mut window.stats, &mut window.pending)?;
    assert_eq!(packed::load(&current)?.unwrap().rows, 3);
    drop(window.journal);
    drop(store);

    // The ordinary gzip setting must still recover the journal. A stale
    // packed file would mask the newly published metadata on the next open.
    let reopened = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    let first = &reopened.snapshots()[0];
    assert!(!first.packed);
    assert!(reopened.activity().last_publication_lag_ms.is_none());
    assert!(!dir.join(begin.to_string()).join(packed::FILE).exists());
    drop(reopened);
    let reloaded = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    assert_eq!(reloaded.snapshots().len(), 1);
    assert_eq!(
        serde_json::to_value(read(dir, &reloaded.snapshots()[0])?)?,
        serde_json::to_value(&rows[..3])?
    );
    Ok(())
}

#[test]
fn retention_keeps_overlapping_period() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[0];
    let last = rows.last().unwrap();
    let mut store = Store::open(dir, &cfg, first.received_ms, IdPolicy::Sequential)?;
    store.append(first)?;
    store.append(last)?;
    let expiry = cfg.retention_ms() + start(first, &cfg) + cfg.interval_ms();
    store.tick(expiry - 1)?;
    assert_eq!(store.snapshots().len(), 2);
    store.tick(expiry)?;
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.snapshots()[0].first_id, last.id);
    assert!(!snapshot_path(dir, start(first, &cfg)).exists());
    Ok(())
}

#[test]
fn clear_removes_active_and_archived_data() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let last = rows.last().unwrap();
    let mut store = Store::open(dir, &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
    store.append(&rows[0])?;
    store.append(last)?;
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.current_rows(), 1);
    store.clear(last.received_ms)?;
    assert_eq!(store.current_rows(), 0);
    assert!(store.snapshots().is_empty());
    assert_eq!(store.last_id(), None);
    assert!(fs::read_dir(dir)?.next().is_none());
    assert!(store.append(&rows[rows.len() - 2])?);
    store.tick(start(last, &cfg) + cfg.interval_ms())?;
    assert_eq!(store.snapshots()[0].rows, 1);
    Ok(())
}

#[test]
fn restart_finishes_publication_and_retirement_cleanup() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let row = &recorded_trades()[0];
    let begin = start(row, &cfg);
    let end = begin + cfg.interval_ms();
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    store.append(row)?;
    store.shutdown()?;
    let journal = fs::read(dir.join(CURRENT).join(JOURNAL))?;
    store.tick(end)?;
    drop(store);
    // A process can exit after either atomic rename, before file reclamation.
    let leftover = dir.join(begin.to_string()).join(JOURNAL);
    fs::write(&leftover, journal)?;
    fs::create_dir(dir.join(RETIRED))?;
    fs::copy(snapshot_path(dir, begin), dir.join(RETIRED).join(ARCHIVE))?;
    let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    assert!(!leftover.exists());
    assert!(!dir.join(RETIRED).exists());
    assert_eq!(read(dir, &store.snapshots()[0])?[0].id, row.id);
    drop(store);
    File::create(snapshot_path(dir, begin))?;
    let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    assert!(store.snapshots().is_empty());
    assert_eq!(store.integrity.quarantined_windows, 1);
    let preserved = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
    assert!(preserved.join(META).is_file());
    assert_eq!(fs::metadata(preserved.join(ARCHIVE))?.len(), 0);
    Ok(())
}

#[test]
fn native_ids_round_trip_and_replays_are_deduplicated_after_recovery() -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Capture {
        stream: String,
        start_ms: u64,
        trades: Vec<Trade>,
    }
    let captures: Vec<Capture> =
        serde_json::from_str(include_str!("../../tests/data/venue-trades.json"))?;
    let adapters = crate::exchange::adapters()?;
    for capture in captures {
        let root = tempdir()?;
        let dir = root.path();
        let stream = &capture.stream;
        let cfg = Subscription {
            exchange: stream.split('-').next().unwrap().into(),
            symbol: if stream.starts_with("hyperliquid-") {
                "BTCUSD"
            } else {
                "BTCUSDT"
            }
            .into(),
            feed: if stream.ends_with("-agg_trades") {
                Feed::AggTrades
            } else {
                Feed::Trades
            },
            ..config()
        };
        assert_eq!(cfg.id(), *stream);
        let policy = adapters[&cfg.exchange].id_policy();
        let rows = capture.trades;
        match cfg.exchange.as_str() {
            "hyperliquid" => assert!(rows.windows(2).any(|w| w[0].id.number() > w[1].id.number())),
            "bybit" => assert!(matches!(rows[0].id, TradeId::Text(_))),
            "okx" => {
                assert_eq!(rows[0].quantity_unit.as_deref(), Some("contracts"));
                assert!(rows.iter().any(|r| r.trade_count.is_some_and(|n| n > 1)));
            }
            _ => panic!("unexpected capture"),
        }
        let mut store = Store::open(dir, &cfg, capture.start_ms, policy)?;
        for row in &rows[..3] {
            assert!(store.append(row)?);
        }
        assert_eq!(store.current_gaps(), 0);
        store.shutdown()?;
        drop(store);

        let mut store = Store::open(dir, &cfg, rows[2].received_ms, policy)?;
        assert_eq!(store.last_id(), None);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(store.append(row)?, i >= 3);
        }
        check_open_trades(store.open_window()?.unwrap(), capture.start_ms, &rows)?;
        store.tick(capture.start_ms + cfg.interval_ms())?;
        drop(store);

        let store = Store::open(dir, &cfg, capture.start_ms + cfg.interval_ms(), policy)?;
        let snapshot = &store.snapshots()[0];
        assert_eq!(snapshot.first_id, rows[0].id);
        assert_eq!(snapshot.last_id, rows.last().unwrap().id);
        assert_eq!(snapshot.gaps, 0);
        assert_eq!(
            serde_json::to_value(read(dir, snapshot)?)?,
            serde_json::to_value(&rows)?
        );
        if cfg.feed == Feed::Trades {
            // Older windows had to read the archive tail to recover a native
            // cursor. A damaged tail must never seed the dedupe index.
            let mut legacy = snapshot.clone();
            legacy.last_trade_ms = None;
            legacy.sha256 = None;
            drop(store);
            let folder = dir.join(capture.start_ms.to_string());
            fs::write(folder.join(META), serde_json::to_vec(&legacy)?)?;
            let path = archive_path(dir, &legacy);
            let mut bytes = fs::read(&path)?;
            let crc = bytes.len() - 8;
            bytes[crc] ^= 1;
            fs::write(path, bytes)?;
            let reopened = Store::open(dir, &cfg, capture.start_ms + cfg.interval_ms(), policy)?;
            assert_eq!(reopened.integrity.quarantined_windows, 1);
            assert!(reopened.snapshots().is_empty());
            assert!(!reopened.awaiting_resume());
            assert!(!reopened.recent.as_ref().unwrap().contains(&rows[0].key()));
        }
    }
    Ok(())
}

#[test]
fn book_freshness_survives_both_sealed_layouts_without_changing_coverage() -> Result<()> {
    let captures: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
    let cfg: Subscription = serde_json::from_value(captures[0]["config"].clone())?;
    let row: Record = serde_json::from_value(captures[0]["records"][0].clone())?;
    let at = row.received_ms();
    let start = at / cfg.interval_ms() * cfg.interval_ms();
    let end = start + cfg.interval_ms();
    for packed in [false, true] {
        let root = tempdir()?;
        let open = |now| Store::open(root.path(), &cfg, now, IdPolicy::Observation);
        let mut store = open(start)?;
        store.settings.compact = packed;
        // Exercise a delayed receipt at the exact limit using the original
        // exchange and receipt timestamps from the captured book.
        let delay = at - row.source_ms().unwrap();
        store.book_limits.as_mut().unwrap().source_limit_ms = delay;
        assert!(store.append_record(&row)?);
        store.tick(end)?;
        let sealed = &store.snapshots()[0];
        assert!(!sealed.partial && sealed.packed == packed);
        let expected = serde_json::to_value(sealed)?;
        let book = &expected["book_freshness"];
        assert_eq!(book["observed_from_ms"], at);
        assert_eq!(book["stale_ms"], 30_000);
        assert_eq!(book["idle_ms"], end - at - 30_000);
        let intervals = &book["intervals"];
        assert_eq!(intervals[0]["reason"], "stale_source");
        assert_eq!(intervals[0]["from_ms"], at);
        assert_eq!(intervals[0]["to_ms"], at + 30_000);
        assert_eq!(intervals[1]["reason"], "idle");
        assert_eq!(intervals[1]["from_ms"], at + 30_000);
        assert_eq!(intervals[1]["to_ms"], end);
        drop(store);
        let restored = open(end)?;
        assert_eq!(serde_json::to_value(&restored.snapshots()[0])?, expected);
        let mut invalid = expected.clone();
        invalid["book_freshness"]["intervals"][1]["from_ms"] = at.into();
        assert!(!serde_json::from_value::<Snapshot>(invalid)?.valid_index());
        let mut legacy = expected;
        legacy.as_object_mut().unwrap().remove("book_freshness");
        let legacy: Snapshot = serde_json::from_value(legacy)?;
        assert!(legacy.valid_index() && legacy.book_freshness.is_none());
    }
    Ok(())
}

#[test]
fn adjacent_book_windows_preserve_the_receipt_deadline_only_while_connected() -> Result<()> {
    let captures: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
    let schema: serde_json::Value = serde_json::from_str(include_str!("../../web/schemas.json"))?;
    let mut cfg: Subscription = serde_json::from_value(captures[0]["config"].clone())?;
    let first: Record = serde_json::from_value(captures[0]["records"][0].clone())?;
    let second: Record = serde_json::from_str(
        schema["binance"]["futures.order_book"]["example"]["row"]
            .as_str()
            .unwrap(),
    )?;
    // Two actual BTCUSDT captures. Choose a window that places their
    // original receipt times on either side of one UTC boundary.
    cfg.retention_hours = 8;
    for mode in ["row", "timer", "pause", "restart", "empty"] {
        cfg.interval_minutes = if mode == "empty" { 15 } else { 120 };
        let window = cfg.interval_ms();
        let start = first.received_ms() / window * window;
        let boundary = second.received_ms() / window * window;
        assert_eq!(boundary == start + window, mode != "empty");
        let root = tempdir()?;
        let open = |now| Store::open(root.path(), &cfg, now, IdPolicy::Observation);
        let mut store = open(start)?;
        if mode == "row" {
            // Put the original idle deadline two seconds into window two.
            store.book_limits = Some(BookLimits {
                source_limit_ms: 1,
                idle_limit_ms: boundary - first.received_ms() + 2000,
            });
        }
        assert!(store.append_record(&first)?);
        match mode {
            "timer" => store.tick(boundary)?,
            "pause" => {
                store.tick(boundary)?;
                store.mark_partial();
            }
            "restart" => {
                store.shutdown()?;
                drop(store);
                store = open(boundary)?;
            }
            _ => (),
        }
        assert!(store.append_record(&second)?);
        store.tick(boundary + window)?;
        drop(store);
        let reopened = open(boundary + window)?;
        assert_eq!(reopened.snapshots().len(), 2);
        let second_file = &reopened.snapshots()[1];
        assert!(second_file.valid_index());
        let report = serde_json::to_value(&second_file.book_freshness)?;
        if matches!(mode, "row" | "timer") {
            assert_eq!(report["observed_from_ms"], boundary);
            let intervals = &report["intervals"];
            let idle = if mode == "row" {
                assert_eq!(intervals[0]["reason"], "stale_source");
                assert_eq!(intervals[0]["from_ms"], boundary);
                assert_eq!(intervals[0]["to_ms"], boundary + 2000);
                &intervals[1]
            } else {
                &intervals[0]
            };
            assert_eq!(idle["reason"], "idle");
            assert_eq!(
                idle["from_ms"],
                boundary + if mode == "row" { 2000 } else { 0 }
            );
            assert_eq!(idle["to_ms"], second.received_ms());
        } else {
            assert_eq!(report["observed_from_ms"], second.received_ms());
        }
    }
    Ok(())
}

#[test]
fn legacy_reversed_book_journal_reopens_and_seals_best_first() -> Result<()> {
    let captures: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
    let sample = captures
        .as_array()
        .unwrap()
        .iter()
        .find(|capture| capture["config"]["feed"] == "order_book")
        .unwrap();
    let cfg: Subscription = serde_json::from_value(sample["config"].clone())?;
    let original = &sample["records"][0];
    // Keep the captured levels and timestamps, changing only the venue order.
    let mut legacy = original.clone();
    for side in ["bids", "asks"] {
        legacy[side].as_array_mut().unwrap().reverse();
    }
    assert_ne!(&legacy, original);
    let row: Record = serde_json::from_value(legacy)?;
    let now = row.received_ms();
    let end = (now / cfg.interval_ms() + 1) * cfg.interval_ms();
    for codec in [Codec::Lz4, Codec::Zstd, Codec::Gzip] {
        let root = tempdir()?;
        let open = || Store::open(root.path(), &cfg, now, IdPolicy::Observation);
        let mut store = open()?;
        store.settings.codec = codec;
        assert!(store.append_record(&row)?);
        store.shutdown()?;
        drop(store);
        let mut restored = open()?;
        assert_eq!(restored.current_rows(), 1);
        restored.tick(end)?;
        let meta = &restored.snapshots()[0];
        let archive = GzDecoder::new(File::open(archive_path(root.path(), meta))?);
        let actual: serde_json::Value = serde_json::from_reader(archive)?;
        assert_eq!(&actual, original);
        let mut line = serde_json::to_vec(&actual)?;
        line.push(b'\n');
        assert!(matches!(
            restored.journal_row(&line, &mut Some(meta.start_ms))?.1,
            Cow::Borrowed(_)
        ));
    }
    Ok(())
}

#[test]
fn market_journals_reopen_and_seal_without_inventing_trade_ids() -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Capture {
        config: Subscription,
        records: Vec<serde_json::Value>,
    }
    let captures: Vec<Capture> =
        serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
    let adapters = crate::exchange::adapters()?;
    for Capture { config, records } in captures {
        let adapter = adapters[&config.exchange].as_ref();
        assert!(adapter.supports(config.market, config.feed));
        let policy = config.feed.policy(adapter);
        assert!(policy == IdPolicy::Observation);
        let root = tempdir()?;
        let dir = root.path();
        let now = records[0]["received_ms"].as_u64().unwrap();
        let end = (now / config.interval_ms() + 1) * config.interval_ms();
        let mut store = Store::open(dir, &config, now, policy)?;
        for original in &records {
            let row = serde_json::from_value::<Record>(original.clone())?;
            let Record::Observation(ref sample) = row else {
                panic!("Expected an observation")
            };
            sample.validate(config.feed)?;
            assert!(sample.validate(Feed::Trades).is_err());
            assert!(store.append_record(&row)?);
        }
        assert_eq!(store.current_gaps(), 0);
        store.shutdown()?;
        drop(store);
        let mut store = Store::open(dir, &config, end - 1, policy)?;
        assert_eq!(store.current_rows(), records.len() as u64);
        assert_eq!(store.last_id(), None);
        store.tick(end)?;
        drop(store);
        let store = Store::open(dir, &config, end, policy)?;
        let meta = &store.snapshots()[0];
        assert_eq!((meta.gaps, meta.recovered), (0, 0));
        assert_eq!(
            meta.book_freshness.is_some(),
            config.book_options().is_some()
        );
        if let Some(book) = &meta.book_freshness {
            let report = serde_json::to_value(book)?;
            let last = records.last().unwrap()["received_ms"].as_u64().unwrap();
            assert_eq!(report["observed_from_ms"], now);
            assert_eq!(report["idle_ms"], end.saturating_sub(last + 30_000));
            assert_eq!(report["stale_ms"], 0);
        }
        let source = records.iter().filter_map(|row| row["source_ms"].as_u64());
        assert_eq!(meta.source_rows, Some(source.clone().count() as u64));
        assert_eq!(meta.source_min_ms, source.clone().min());
        assert_eq!(meta.source_max_ms, source.max());
        let digest = Sha256::digest(fs::read(archive_path(dir, meta))?);
        assert_eq!(meta.sha256, Some(format!("{digest:x}")));
        assert_eq!(serde_json::to_value(&meta.first_id)?, records[0]["id"]);
        let archive = GzDecoder::new(File::open(archive_path(dir, meta))?);
        let mut lines = BufReader::new(archive).lines();
        for original in records {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&lines.next().unwrap()?)?,
                original
            );
        }
        assert!(lines.next().is_none());
    }
    Ok(())
}

#[test]
fn invalid_closed_window_preserves_evidence_and_does_not_block_recovery() -> Result<()> {
    let rows = recorded_trades();
    let cfg = config();
    let begin = start(&rows[0], &cfg);
    let last = rows.last().unwrap();
    let end = start(last, &cfg) + cfg.interval_ms();
    for packed in [false, true] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        store.settings.compact = packed;
        for row in &rows {
            assert!(store.append(row)?);
        }
        store.tick(end)?;
        assert_eq!(store.snapshots().len(), 2);
        let second = store.snapshots()[1].start_ms;
        drop(store);

        let name = if packed { packed::FILE } else { META };
        let path = dir.join(begin.to_string()).join(name);
        let mut bytes = fs::read(&path)?;
        bytes.pop();
        fs::write(&path, &bytes)?;
        let mut reopened = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
        assert_eq!(reopened.integrity.quarantined_windows, 1);
        assert_eq!(reopened.snapshots().len(), 1);
        assert_eq!(reopened.snapshots()[0].start_ms, second);
        assert_eq!(reopened.last_id(), last.id.number());
        reopened.clear(end)?;
        drop(reopened);

        let reopened = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
        assert!(reopened.snapshots().is_empty());
        assert_eq!(reopened.integrity.quarantined_windows, 1);
        let quarantine = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
        assert_eq!(fs::read(quarantine.join(name))?, bytes);
    }
    Ok(())
}

#[tokio::test]
async fn verifier_withdraws_tampered_sidecar_without_blaming_gzip() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    store.settings.compact = false;
    store.append(&rows[0])?;
    store.tick(begin + cfg.interval_ms())?;
    let snapshot = &store.snapshots()[0];
    let target = integrity::Target::new(snapshot, store.integrity);
    let file = dir.join(begin.to_string()).join(META);
    let mut metadata: serde_json::Value = serde_json::from_slice(&fs::read(&file)?)?;
    metadata["partial"] = (!snapshot.partial).into();
    fs::write(file, serde_json::to_vec(&metadata)?)?;
    assert_eq!(store.checked(target.check(dir).await), Some(begin));
    let status = serde_json::to_value(store.integrity)?;
    assert_eq!(status["last_reason"], "metadata");
    Ok(())
}

#[tokio::test]
async fn integrity_scan_checks_packed_prefix_and_legacy_gzip_crc() -> Result<()> {
    let rows = recorded_trades();
    let cfg = config();
    let begin = start(&rows[0], &cfg);
    let end = begin + cfg.interval_ms();
    for (compact, legacy) in [(true, false), (false, false), (false, true)] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        store.settings.compact = compact;
        store.append(&rows[0])?;
        store.tick(end)?;
        if legacy {
            let snapshot = &mut store.snapshots[0];
            snapshot.sha256 = None;
            snapshot.metadata_crc32 = None;
            fs::write(
                dir.join(begin.to_string()).join(META),
                serde_json::to_vec(snapshot)?,
            )?;
        }
        let snapshot = &store.snapshots()[0];
        let path = archive_path(dir, snapshot);
        let target = integrity::Target::new(snapshot, store.integrity);
        assert_eq!(store.checked(target.clone().check(dir).await), None);
        let status = serde_json::to_value(store.integrity)?;
        assert_eq!(status["verified_windows"], 1);
        assert_eq!(status["last_verified_start_ms"], begin);

        // A gzip mtime change preserves the gzip CRC but changes the SHA.
        // For legacy windows without a SHA, corrupt the gzip CRC itself.
        let mut bytes = fs::read(&path)?;
        let at = if legacy { bytes.len() - 8 } else { 4 };
        bytes[at] ^= 1;
        fs::write(&path, &bytes)?;
        assert_eq!(store.checked(target.check(dir).await), Some(begin));
        let status = serde_json::to_value(store.integrity)?;
        assert_eq!(status["quarantined_windows"], 1);
        assert_eq!(
            status["last_reason"],
            if legacy { "gzip" } else { "sha256" }
        );
        assert_eq!(status["last_quarantined_start_ms"], begin);
        assert_eq!(status["check_errors"], 0);
        assert!(store.snapshots().is_empty());
        assert_eq!(store.last_id(), None);
        assert!(store.pending_partial);
        let evidence = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
        assert_eq!(fs::read(evidence.join(path.file_name().unwrap()))?, bytes);
        let next = rows.last().unwrap();
        assert!(store.append(next)?);
        assert_eq!(store.current_gaps(), 0);
        assert!(store.active.as_ref().unwrap().stats.partial);
    }
    Ok(())
}

#[tokio::test]
async fn withdrawing_a_sealed_tail_reanchors_ids_without_reopening_its_time_slot() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let split = rows.partition_point(|r| r.received_ms == rows[0].received_ms);
    let previous = &rows[split - 1];
    let lost = &rows[split];
    let next = &rows[split + 1];
    let end = start(lost, &cfg) + cfg.interval_ms();
    let mut store = Store::open(dir, &cfg, previous.received_ms, IdPolicy::Sequential)?;
    assert!(store.append(previous)?);
    assert!(store.append(lost)?);
    store.tick(end)?;
    let tail = &store.snapshots()[1];
    let target = integrity::Target::new(tail, store.integrity);
    fs::remove_file(archive_path(dir, tail))?;
    assert_eq!(store.last_id(), lost.id.number());
    assert_eq!(
        store.checked(target.check(dir).await),
        Some(start(lost, &cfg))
    );
    assert_eq!(store.last_id(), previous.id.number());
    assert!(store.pending_partial);
    // The next captured ID is contiguous with the withdrawn one, but
    // its receipt belongs to the sealed minute and must still be rejected.
    assert_eq!(next.id.number(), lost.id.number().map(|id| id + 1));
    assert!(!store.append(next)?);
    assert_eq!(store.current_start_ms(), None);
    assert_eq!(store.last_id(), previous.id.number());
    store.tick(end + cfg.retention_ms())?;
    assert_eq!(store.last_id(), None);
    Ok(())
}

#[tokio::test]
async fn withdrawing_opaque_tail_reanchors_to_a_retained_trade_or_marks_unknown() -> Result<()> {
    // Exercise native-key storage with two captured minutes. Do not rely on
    // arithmetic or infer coverage from the numerical values of these IDs.
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[0];
    let last = rows.last().unwrap();
    for retained in [true, false] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, first.received_ms, IdPolicy::Opaque)?;
        if retained {
            assert!(store.append(first)?);
        }
        assert!(store.append(last)?);
        let end = start(last, &cfg) + cfg.interval_ms();
        store.tick(end)?;
        store.interrupt();
        assert_eq!(store.resume, Some(last.key()));
        let tail = store.snapshots().last().unwrap();
        let target = integrity::Target::new(tail, store.integrity);
        fs::remove_file(archive_path(dir, tail))?;
        assert_eq!(
            store.checked(target.check(dir).await),
            Some(start(last, &cfg))
        );
        assert_eq!(store.resume, retained.then(|| first.key()));
        assert!(store.pending_partial && store.floor_ms >= end);
        let recent = store.recent.as_mut().unwrap();
        assert!(!recent.contains(&last.key()));
        assert_eq!(recent.contains(&first.key()), retained);
    }
    Ok(())
}

#[tokio::test]
async fn withdrawing_predecessor_after_resume_prevents_false_verification() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[0];
    let last = rows.last().unwrap();
    let root = tempdir()?;
    let dir = root.path();
    let mut store = Store::open(dir, &cfg, first.received_ms, IdPolicy::Opaque)?;
    assert!(store.append(first)?);
    store.interrupt();
    assert!(store.append(last)?);
    store.tick(start(last, &cfg) + cfg.interval_ms())?;
    let older = &store.snapshots()[0];
    let tail = &store.snapshots()[1];
    let prepared = reconcile::prepare(
        dir,
        tail,
        Some(older),
        &tail.interruptions[0],
        Vec::new(),
        true,
    )?;
    let target = integrity::Target::new(older, store.integrity);
    fs::remove_file(archive_path(dir, older))?;
    assert_eq!(
        store.checked(target.check(dir).await),
        Some(start(first, &cfg))
    );
    assert!(!store.commit_repair(prepared)?);
    let remaining = &store.snapshots()[0];
    let gap = &remaining.interruptions[0];
    let update = reconcile::prepare(dir, remaining, None, gap, Vec::new(), true)?;
    assert!(store.commit_repair(update)?);
    assert_eq!(
        store.snapshots()[0].reconciliation,
        Some(crate::model::Reconciliation::Unrecoverable)
    );
    Ok(())
}

#[tokio::test]
async fn withdrawing_an_older_window_preserves_the_active_or_newer_sealed_cursor() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[0];
    let last = rows.last().unwrap();
    for seal in [false, true] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, first.received_ms, IdPolicy::Sequential)?;
        assert!(store.append(first)?);
        assert!(store.append(last)?);
        if seal {
            store.tick(start(last, &cfg) + cfg.interval_ms())?;
        }
        let older = &store.snapshots()[0];
        let target = integrity::Target::new(older, store.integrity);
        fs::remove_file(archive_path(dir, older))?;
        assert_eq!(
            store.checked(target.check(dir).await),
            Some(start(first, &cfg))
        );
        assert_eq!(store.last_id(), last.id.number());
        assert!(!store.pending_partial);
        assert!(!store.append(last)?);
    }
    Ok(())
}

#[test]
fn failed_repair_publication_reclaims_candidate_and_allows_retry() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    store.append(&rows[0])?;
    store.append(&rows[2])?;
    store.tick(begin + cfg.interval_ms())?;

    let old = store.snapshots()[0].clone();
    let prepared = repair::prepare(dir, &old, vec![rows[1].clone()])?;
    let candidate = archive_path(dir, &prepared.snapshot);
    let meta = dir.join(begin.to_string()).join(META);
    let original = fs::read(&meta)?;
    let blocked = meta.with_extension("tmp");
    fs::create_dir(&blocked)?;
    assert!(store.commit_repair(prepared).is_err());
    assert!(!candidate.try_exists()?);
    assert!(archive_path(dir, &old).is_file());
    assert_eq!(fs::read(&meta)?, original);
    assert_eq!(store.snapshots()[0].recovered, 0);

    fs::remove_dir(blocked)?;
    let prepared = repair::prepare(dir, &old, vec![rows[1].clone()])?;
    assert!(store.commit_repair(prepared)?);
    assert!(candidate.is_file());
    assert_eq!(store.snapshots()[0].recovered, 1);
    Ok(())
}

#[tokio::test]
async fn stale_integrity_reports_cannot_remove_a_repaired_or_recreated_window() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let end = begin + cfg.interval_ms();
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    store.append(&rows[0])?;
    store.append(&rows[2])?;
    store.tick(end)?;
    let old = &store.snapshots()[0];
    let target = integrity::Target::new(old, store.integrity);
    let prepared = repair::prepare(dir, old, vec![rows[1].clone()])?;
    assert!(store.commit_repair(prepared)?);
    assert_eq!(store.checked(target.check(dir).await), None);
    assert_eq!(store.snapshots()[0].recovered, 1);
    store.clear(begin)?;

    store.append(&rows[0])?;
    store.tick(end)?;
    let old = &store.snapshots()[0];
    let target = integrity::Target::new(old, store.integrity);
    fs::remove_file(archive_path(dir, old))?;
    let report = target.check(dir).await;
    store.clear(begin)?;
    store.append(&rows[0])?;
    store.tick(end)?;
    assert_eq!(store.checked(report), None);
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.integrity.quarantined_windows, 0);
    let target = integrity::Target::new(&store.snapshots()[0], store.integrity);
    store.tick(end + cfg.retention_ms())?;
    assert_eq!(store.checked(target.check(dir).await), None);
    assert!(store.snapshots().is_empty());
    assert_eq!(store.integrity.quarantined_windows, 0);
    Ok(())
}

#[tokio::test]
async fn packed_and_mutable_windows_preserve_exact_gzip_downloads() -> Result<()> {
    use axum::body::to_bytes;
    let rows = recorded_trades();
    let cfg = config();
    let end = start(rows.last().unwrap(), &cfg) + cfg.interval_ms();
    let mut reference = vec![];
    for compact in [false, true] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, start(&rows[0], &cfg), IdPolicy::Sequential)?;
        store.settings.compact = compact;
        store.settings.codec = if compact { Codec::Zstd } else { Codec::Lz4 };
        for row in &rows {
            assert!(store.append(row)?);
        }
        store.tick(end)?;
        drop(store);
        let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
        let [first, second] = store.snapshots() else {
            anyhow::bail!("Expected two windows")
        };
        assert_eq!(first.packed, compact);
        assert!(!second.packed && second.gaps > 0);
        assert_eq!(
            fs::read_dir(dir.join(first.start_ms.to_string()))?.count(),
            if compact { 1 } else { 2 }
        );
        let digest = repair::scan_trades(dir, first, |_, _, _| Ok(()))?;
        assert_eq!(first.sha256.as_deref(), Some(digest.as_str()));
        let response = crate::download::archive(
            dir.to_owned(),
            cfg.id(),
            store.snapshots().iter().map(Snapshot::member).collect(),
            tokio_util::sync::CancellationToken::new(),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        let bytes = to_bytes(response.into_body(), 1 << 20).await?;
        assert_eq!(bytes.len() as u64, first.bytes + second.bytes);
        if compact {
            assert_eq!(reference, bytes.as_ref());
        } else {
            reference.extend_from_slice(&bytes);
        }
    }
    Ok(())
}

#[test]
#[ignore = "Replays captured trades through 12 simultaneous durable closes on the local filesystem"]
fn simultaneous_window_seals() -> Result<()> {
    use std::{sync::Barrier, thread};

    const WRITERS: usize = 12;
    const ROUNDS: usize = 12;
    let mut cfg = config();
    let mut expected = Vec::new();
    if let Some(folder) = std::env::var_os("TICKACHE_BENCH_DIR") {
        cfg.symbol = "BTCUSDT".into();
        cfg.feed = Feed::AggTrades;
        expected = fs::read(PathBuf::from(folder).join("agg_trades.jsonl"))?;
    } else {
        let trades = recorded_trades();
        let first = start(&trades[0], &cfg);
        for row in trades.iter().take_while(|row| start(row, &cfg) == first) {
            serde_json::to_writer(&mut expected, row)?;
            expected.push(b'\n');
        }
    }
    let rows = expected
        .split_inclusive(|&b| b == b'\n')
        .map(serde_json::from_slice::<Record>)
        .collect::<Result<Vec<_>, _>>()?;
    let (last, prefix) = rows.split_last().context("No captured trades")?;
    let begin = last.received_ms() / cfg.interval_ms() * cfg.interval_ms();
    ensure!(
        rows.iter()
            .all(|r| r.received_ms() >= begin && r.received_ms() < begin + cfg.interval_ms()),
        "Use a single UTC minute of contiguous Binance fills"
    );

    for dirty in [false, true] {
        let mut durations = Vec::new();
        for _ in 0..ROUNDS {
            let root = tempdir()?;
            let mut stores = Vec::new();
            for n in 0..WRITERS {
                let dir = root.path().join(n.to_string());
                let mut store = Store::open(&dir, &cfg, begin, IdPolicy::Sequential)?;
                store.settings.compact = true;
                store.settings.codec = Codec::Zstd;
                for row in if dirty { prefix } else { &rows } {
                    assert!(store.append_record(row)?);
                }
                store.shutdown()?;
                if dirty {
                    assert!(store.append_record(last)?);
                }
                stores.push(store);
            }
            // Only time the boundary. Preparation and verification run outside it.
            let gate = &Barrier::new(WRITERS);
            let end = begin + cfg.interval_ms();
            thread::scope(|scope| -> Result<()> {
                let handles: Vec<_> = stores
                    .iter_mut()
                    .map(|store| {
                        scope.spawn(move || {
                            gate.wait();
                            let started = Instant::now();
                            store.tick(end)?;
                            Ok::<_, anyhow::Error>(started.elapsed().as_secs_f64() * 1000.0)
                        })
                    })
                    .collect();
                for handle in handles {
                    durations.push(handle.join().unwrap()?);
                }
                Ok(())
            })?;
            for store in stores {
                let snapshot = &store.snapshots()[0];
                assert!(snapshot.packed);
                let mut actual = Vec::new();
                GzDecoder::new(File::open(archive_path(&store.dir, snapshot))?)
                    .read_to_end(&mut actual)?;
                ensure!(actual == expected, "Archived rows differ from the capture");
            }
        }
        durations.sort_by(f64::total_cmp);
        let n = durations.len();
        let median = (durations[(n - 1) / 2] + durations[n / 2]) / 2.0;
        let p95 = durations[(n * 95).div_ceil(100) - 1];
        println!(
            "writers={WRITERS} rows={} dirty={dirty} seals={n} median={median:.3} ms p95={p95:.3} ms",
            rows.len()
        );
    }
    Ok(())
}

#[test]
fn shared_writer_detects_an_atj3_capacity_barrier_before_the_next_append() -> Result<()> {
    let samples: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
    let cfg: Subscription = serde_json::from_value(samples[0]["config"].clone())?;
    let row: Record = serde_json::from_value(samples[0]["records"][0].clone())?;
    let dir = tempdir()?;
    let now = row.received_ms();
    let mut store = Store::open(dir.path(), &cfg, now, IdPolicy::Observation)?;
    store.settings.codec = Codec::Gzip;
    store.settings.sync_ms = 0;
    // Replay a captured observation into successive checkpoints. A large
    // next record may flush a pending batch and need its own header too.
    for _ in 0..254 {
        assert!(!store.index_barrier_due());
        assert!(store.append_record(&row)?);
        store.active.as_mut().unwrap().flush_batch()?;
    }
    assert!(store.index_barrier_due());
    assert_eq!(store.activity().journal_synced_bytes, 0);
    store.shutdown()?;
    assert_eq!(store.activity().journal_synced_bytes, 254 * 32);
    assert!(!store.index_barrier_due());
    assert!(store.append_record(&row)?);
    drop(store);
    let restored = Store::open(dir.path(), &cfg, now, IdPolicy::Observation)?;
    assert_eq!(restored.current_rows(), 254);
    assert_eq!(restored.integrity.quarantined_journals, 0);
    Ok(())
}

#[test]
fn indexed_gzip_replays_only_complete_checkpoints() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    for compact in [true, false] {
        for trim in [0, 1, 31, 32] {
            let root = tempdir()?;
            let dir = root.path();
            let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
            store.settings.compact = compact;
            store.settings.codec = Codec::Gzip;
            for row in &rows[..3] {
                assert!(store.append(row)?);
                store.shutdown()?;
            }
            let status = store.activity();
            assert_eq!(status.journal_format, Some("gzip"));
            assert_eq!(status.journal_synced_bytes, 96);
            let path = dir.join(CURRENT).join(JOURNAL);
            let archive = dir
                .join(CURRENT)
                .join(if compact { packed::FILE } else { ARCHIVE });
            let n = fs::metadata(&archive)?.len();
            assert_eq!(n, status.archive_bytes);
            drop(store);
            // A killed process has no gzip trailer. Leave a whole or partial
            // index entry for the last batch as well as uncommitted bytes.
            OpenOptions::new().write(true).open(&archive)?.set_len(n)?;
            OpenOptions::new()
                .write(true)
                .open(&path)?
                .set_len(96 - trim)?;
            let mut restored = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
            assert_eq!(restored.integrity.quarantined_journals, 0);
            assert_eq!(restored.current_rows(), if trim == 0 { 3 } else { 2 });
            assert_eq!(restored.append(&rows[2])?, trim != 0);
            restored.shutdown()?;
            drop(restored);
            let closed = Store::open(dir, &cfg, begin + cfg.interval_ms(), IdPolicy::Sequential)?;
            assert_eq!(
                serde_json::to_value(read(dir, &closed.snapshots()[0])?)?,
                serde_json::to_value(&rows[..3])?
            );
        }
    }
    Ok(())
}

#[test]
fn replay_reserve_preserves_each_journal_and_skips_expired_scratch() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    for codec in [Codec::Lz4, Codec::Zstd, Codec::Gzip] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        store.settings.codec = codec;
        store.settings.compact = false;
        for row in &rows[..3] {
            store.append(row)?;
        }
        store.shutdown()?;
        drop(store);
        let current = dir.join(CURRENT);
        let index = fs::read(current.join(JOURNAL))?;
        let archive = fs::read(current.join(ARCHIVE))?;
        let guarded =
            |at| Store::open_with_history(dir, &cfg, at, IdPolicy::Sequential, false, u64::MAX);
        let error = guarded(begin).err().expect("reserve must block replay");
        assert!(replay::waiting_for_space(&error));
        assert_eq!(
            error.downcast_ref::<replay::PendingBytes>().unwrap().0,
            (index.len() + archive.len()) as u64
        );
        assert_eq!(fs::read(current.join(JOURNAL))?, index);
        assert_eq!(fs::read(current.join(ARCHIVE))?, archive);
        assert!(!current.join(REPLAY_ARCHIVE).exists());
        assert!(!current.join(".restoring.atj").exists());
        assert!(!dir.join(QUARANTINE).exists());
        let restored = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        assert_eq!(restored.current_rows(), 3);
        assert_eq!(restored.last_id(), rows[2].id.number());
        drop(restored);
        let expired = guarded(begin + cfg.retention_ms() + cfg.interval_ms())?;
        assert_eq!(expired.current_rows(), 0);
        assert!(!current.exists());
    }
    Ok(())
}

#[test]
fn indexed_replay_failure_keeps_the_original_checkpoint_pair() -> Result<()> {
    let root = tempdir()?;
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let mut store = Store::open(root.path(), &cfg, begin, IdPolicy::Sequential)?;
    store.settings.codec = Codec::Gzip;
    store.settings.compact = true;
    for row in &rows[..3] {
        store.append(row)?;
        store.shutdown()?;
    }
    drop(store);
    let current = root.path().join(CURRENT);
    let index = fs::read(current.join(JOURNAL))?;
    let payload = fs::read(current.join(packed::FILE))?;
    let mut count = 0;
    let result = journal::recover(&current, |_| {
        count += 1;
        ensure!(count < 3, "stop before committing the replacement");
        Ok(true)
    });
    assert!(result.is_err());
    assert_eq!(count, 3);
    assert_eq!(fs::read(current.join(JOURNAL))?, index);
    assert_eq!(fs::read(current.join(packed::FILE))?, payload);
    let restored = Store::open(root.path(), &cfg, begin, IdPolicy::Sequential)?;
    assert_eq!(restored.current_rows(), 3);
    Ok(())
}

#[test]
fn indexed_gzip_preserves_corrupt_payload_or_index_for_inspection() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    for name in [ARCHIVE, JOURNAL] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        store.settings.codec = Codec::Gzip;
        for row in &rows[..2] {
            store.append(row)?;
            store.shutdown()?;
        }
        let path = dir.join(CURRENT).join(name);
        let n = fs::metadata(&path)?.len() as usize;
        drop(store);
        let mut damaged = fs::read(&path)?;
        damaged[n - 2] ^= 1;
        fs::write(&path, &damaged)?;
        let restored = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        assert_eq!(restored.integrity.quarantined_journals, 1);
        assert_eq!(restored.current_rows(), 0);
        let evidence = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
        assert_eq!(fs::read(evidence.join(name))?, damaged);
    }
    Ok(())
}

#[test]
fn indexed_gzip_keeps_the_resume_key_out_of_public_rows() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let capture: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/data/venue-trades.json"))?;
    let captured = capture
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["stream"] == "bybit-futures-BTCUSDT-trades")
        .unwrap();
    let rows: Vec<Trade> = serde_json::from_value(captured["trades"].clone())?;
    let cfg = Subscription {
        exchange: "bybit".into(),
        symbol: "BTCUSDT".into(),
        ..config()
    };
    let begin = start(&rows[0], &cfg);
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Opaque)?;
    store.settings.codec = Codec::Gzip;
    store.append(&rows[0])?;
    store.interrupt();
    store.append(&rows[1])?;
    check_open_trades(store.open_window()?.unwrap(), begin, &rows[..2])?;
    store.shutdown()?;
    drop(store);
    let mut restored = Store::open(dir, &cfg, begin, IdPolicy::Opaque)?;
    check_open_trades(restored.open_window()?.unwrap(), begin, &rows[..2])?;
    restored.tick(begin + cfg.interval_ms())?;
    let snap = &restored.snapshots()[0];
    assert_eq!(snap.interruptions.len(), 1);
    assert_eq!(snap.interruptions[0].before, rows[0].key());
    assert_eq!(snap.interruptions[0].after, rows[1].key());
    assert_eq!(
        serde_json::to_value(read(dir, snap)?)?,
        serde_json::to_value(&rows[..2])?
    );
    Ok(())
}

fn check_open_trades(cut: OpenWindow, begin: u64, expected: &[Trade]) -> Result<()> {
    assert_eq!(cut.start_ms, begin);
    assert_eq!(cut.rows, expected.len() as u64);
    assert_eq!(cut.last_id, expected.last().unwrap().id.number());
    let mut rows = expected.iter();
    cut.replay(|line| {
        assert_eq!(line, serde_json::to_vec(rows.next().unwrap())?);
        Ok(())
    })?;
    assert!(rows.next().is_none());
    Ok(())
}

#[test]
fn incompatible_live_candle_is_rejected_before_append_and_quarantined_on_replay() -> Result<()> {
    let captures: serde_json::Value = serde_json::from_str(include_str!("../../web/schemas.json"))?;
    let example = &captures["binance"]["futures.kline"]["example"];
    let row: Record = serde_json::from_str(example["row"].as_str().unwrap())?;
    let cfg = Subscription {
        symbol: example["symbol"].as_str().unwrap().into(),
        feed: Feed::Kline,
        kline_interval: Some("1m".into()),
        interval_minutes: 1440,
        ..config()
    };
    let incompatible = Subscription {
        kline_interval: Some("5m".into()),
        ..cfg.clone()
    };
    let at = row.received_ms();
    for codec in [Codec::Lz4, Codec::Zstd, Codec::Gzip] {
        let root = tempdir()?;
        let dir = root.path();
        let mut empty = Store::open(dir, &incompatible, at, IdPolicy::Observation)?;
        assert!(empty.append_record(&row).is_err());
        assert_eq!(empty.current_rows(), 0);
        assert!(!dir.join(CURRENT).exists());
        drop(empty);
        // The captured candle stays byte-for-byte intact. Only the expected
        // subscription changes, as for a journal copied into the wrong stream.
        let mut store = Store::open(dir, &cfg, at, IdPolicy::Observation)?;
        store.settings.codec = codec;
        assert!(store.append_record(&row)?);
        store.shutdown()?;
        drop(store);
        let journal = fs::read(dir.join(CURRENT).join(JOURNAL))?;
        let restored = Store::open(dir, &incompatible, at, IdPolicy::Observation)?;
        assert_eq!(restored.integrity.quarantined_journals, 1);
        assert_eq!(restored.current_rows(), 0);
        assert!(restored.active_candles().is_none());
        assert!(restored.pending_partial);
        let evidence = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
        assert_eq!(fs::read(evidence.join(JOURNAL))?, journal);
    }
    Ok(())
}

#[test]
fn open_kline_day_pins_observations_through_restart_and_utc_rotation() -> Result<()> {
    let captures: serde_json::Value = serde_json::from_str(include_str!("../../web/schemas.json"))?;
    let example = &captures["binance"]["futures.kline"]["example"];
    let row: Record = serde_json::from_str(example["row"].as_str().unwrap())?;
    let cfg = Subscription {
        symbol: example["symbol"].as_str().unwrap().into(),
        feed: Feed::Kline,
        kline_interval: Some("1m".into()),
        interval_minutes: 1440,
        ..config()
    };
    let start = row.received_ms() / cfg.interval_ms() * cfg.interval_ms();
    let end = start + cfg.interval_ms();
    let expected = serde_json::to_vec(&row)?;
    for codec in [Codec::Lz4, Codec::Zstd, Codec::Gzip] {
        let root = tempdir()?;
        let mut store = Store::open(root.path(), &cfg, start, IdPolicy::Observation)?;
        store.settings.codec = codec;
        assert!(store.open_window()?.is_none());
        assert!(store.append_record(&row)?);
        let pending = store.open_window()?.unwrap();
        store.shutdown()?;
        let flushed = store.open_window()?.unwrap();
        drop(store);

        let mut restored = Store::open(root.path(), &cfg, end - 1, IdPolicy::Observation)?;
        assert!(restored.snapshots().is_empty());
        let resumed = restored.open_window()?.unwrap();
        restored.tick(end)?;
        assert!(restored.open_window()?.is_none());
        assert_eq!(restored.snapshots()[0].end_ms, end);
        for prefix in [pending, flushed, resumed] {
            assert_eq!((prefix.start_ms, prefix.rows), (start, 1));
            prefix.replay(|line| {
                assert_eq!(line, expected);
                Ok(())
            })?;
        }
    }
    Ok(())
}

#[test]
fn open_trades_pin_a_fixed_prefix_through_append_restart_and_rotation() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    for codec in [Codec::Lz4, Codec::Zstd, Codec::Gzip] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        store.settings.codec = codec;
        store.settings.compact = true;
        assert!(store.open_window()?.is_none());
        store.append(&rows[0])?;
        let pending_only = store.open_window()?.unwrap();
        store.shutdown()?;
        store.append(&rows[1])?;
        store.active.as_mut().unwrap().flush_batch()?;
        store.append(&rows[2])?;
        let cut = store.open_window()?.unwrap();
        let window = store.active.as_ref().unwrap();
        assert!(!window.pending.is_empty());
        assert_eq!(window.journal.pending_index() > 0, codec == Codec::Gzip);
        store.append(&rows[3])?;
        store.shutdown()?;
        drop(store);

        let mut restored = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        restored.append(&rows[4])?;
        restored.shutdown()?;
        restored.append(&rows[5])?;
        let resumed = restored.open_window()?.unwrap();
        restored.append(&rows[6])?;
        restored.tick(begin + cfg.interval_ms())?;
        assert!(restored.open_window()?.is_none());
        check_open_trades(pending_only, begin, &rows[..1])?;
        check_open_trades(cut, begin, &rows[..3])?;
        check_open_trades(resumed, begin, &rows[..6])?;
    }
    Ok(())
}

#[test]
fn open_trades_stop_on_cancellation_or_corruption_without_mutating_the_journal() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let root = tempdir()?;
    let mut store = Store::open(root.path(), &cfg, begin, IdPolicy::Sequential)?;
    store.settings.codec = Codec::Zstd;
    for trade in &rows[..4] {
        store.append(trade)?;
    }
    store.shutdown()?;
    let mut calls = 0;
    let result = store.open_window()?.unwrap().replay(|_| {
        calls += 1;
        anyhow::bail!("client disconnected")
    });
    assert!(result.is_err());
    assert_eq!(calls, 1);

    let cut = store.open_window()?.unwrap();
    let path = root.path().join(CURRENT).join(JOURNAL);
    let mut damaged = fs::read(&path)?;
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(&path, &damaged)?;
    assert!(cut.replay(|_| panic!("corrupt row")).is_err());
    assert_eq!(fs::read(path)?, damaged);
    Ok(())
}

#[test]
fn indexed_gzip_does_not_commit_a_reference_before_the_data_barrier() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let root = tempdir()?;
    let dir = root.path();
    let begin = start(&rows[0], &cfg);
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    store.settings.codec = Codec::Gzip;
    store.append(&rows[0])?;
    store.shutdown()?;
    let index = dir.join(CURRENT).join(JOURNAL);
    let archive = dir.join(CURRENT).join(ARCHIVE);
    let durable = fs::read(&index)?;
    let end = fs::metadata(&archive)?.len();
    store.append(&rows[1])?;
    store.active.as_mut().unwrap().flush_batch()?;
    assert_eq!(durable, fs::read(&index)?);
    assert!(fs::metadata(&archive)?.len() > end);
    drop(store);
    OpenOptions::new().write(true).open(archive)?.set_len(end)?;
    let recovered = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    assert_eq!(recovered.integrity.quarantined_journals, 0);
    assert_eq!(recovered.current_rows(), 1);
    assert_eq!(recovered.last_id(), rows[0].id.number());
    Ok(())
}

#[test]
#[ignore = "Replays one minute of local BTCUSDT JSONL exports using the actual writer"]
fn compare_window_writers() -> Result<()> {
    let Some(source) = std::env::var_os("TICKACHE_BENCH_DIR") else {
        println!("Set TICKACHE_BENCH_DIR to the four captured UTC minute exports");
        return Ok(());
    };
    let mut totals = [0_u64; 3];
    for name in ["agg_trades", "book_ticker", "order_book", "order_book_l2"] {
        let expected = fs::read(Path::new(&source).join(format!("{name}.jsonl")))?;
        let rows = expected
            .split_inclusive(|&b| b == b'\n')
            .map(serde_json::from_slice::<Record>)
            .collect::<Result<Vec<_>, _>>()?;
        let feed: Feed = serde_json::from_value(serde_json::json!(name))?;
        let cfg = Subscription {
            symbol: "BTCUSDT".into(),
            feed,
            ..config()
        };
        let policy = if feed.is_trade() {
            IdPolicy::Sequential
        } else {
            IdPolicy::Observation
        };
        let begin = rows[0].received_ms() / 60000 * 60000;
        let end = begin + 60000;
        ensure!(
            rows.iter().all(|r| (begin..end).contains(&r.received_ms())),
            "Expected one UTC minute"
        );
        for (i, (codec, batch_bytes)) in [(Codec::Zstd, BATCH), (Codec::Zstd, 0), (Codec::Gzip, 0)]
            .into_iter()
            .enumerate()
        {
            let mut samples = Vec::new();
            let mut bytes = 0;
            for pass in 0..8 {
                let root = tempdir()?;
                let dir = root.path();
                let mut store = Store::open(dir, &cfg, begin, policy)?;
                store.settings = Settings {
                    compact: true,
                    codec,
                    batch_bytes,
                    sync_ms: 0,
                };
                let mut tick = begin + 1000;
                let started = Instant::now();
                for row in &rows {
                    if row.received_ms() >= tick {
                        // Replay the five-second batch boundaries. The final
                        // barrier remains timed, intermediate fsyncs are omitted.
                        if (tick - begin).is_multiple_of(5000)
                            && let Some(w) = store.active.as_mut()
                        {
                            w.flush_batch()?;
                        }
                        store.maintain(store.maintenance(tick, false))?;
                        tick = (row.received_ms() / 1000 + 1) * 1000;
                    }
                    assert!(store.append_record(row)?);
                }
                store.shutdown()?;
                let elapsed = started.elapsed();
                if pass == 0 {
                    // Recover the entire unsealed capture as well as testing
                    // the normal publication path in all subsequent passes.
                    drop(store);
                    store = Store::open(dir, &cfg, end - 1, policy)?;
                    assert_eq!(store.current_rows(), rows.len() as u64);
                } else {
                    samples.push(elapsed.as_secs_f64() * 1000.0);
                }
                store.tick(end)?;
                let snapshot = &store.snapshots()[0];
                let mut decoded = Vec::new();
                GzDecoder::new(File::open(archive_path(dir, snapshot))?)
                    .read_to_end(&mut decoded)?;
                ensure!(expected == decoded, "Changed public rows for {name}");
                let a = store.activity();
                bytes = a.journal_bytes + a.archive_bytes;
            }
            samples.sort_by(f64::total_cmp);
            totals[i] += bytes;
            println!(
                "{name} codec={} batch={batch_bytes} logical_bytes={bytes} ingest_median_ms={:.3}",
                codec.name(),
                samples[3]
            );
        }
    }
    println!("Combined journal and archive bytes {totals:?}");
    Ok(())
}

#[test]
fn missing_or_uncommitted_active_journal_preserves_payload_and_interruption() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    for (compact, keep) in [false, true].into_iter().flat_map(|compact| {
        [None, Some(0), Some(3), Some(31)]
            .into_iter()
            .map(move |keep| (compact, keep))
    }) {
        let root = tempdir()?;
        let dir = root.path();
        let current = dir.join(CURRENT);
        // A crash between directory and file creation is harmless.
        fs::create_dir(&current)?;
        let open = || Store::open(dir, &cfg, begin, IdPolicy::Sequential);
        let mut store = open()?;
        assert_eq!(store.integrity.quarantined_journals, 0);
        store.settings.compact = compact;
        store.settings.codec = Codec::Gzip;
        store.append(&rows[0])?;
        store.shutdown()?;
        drop(store);
        let name = if compact { packed::FILE } else { ARCHIVE };
        let bytes = fs::read(current.join(name))?;
        assert!(!bytes.is_empty());
        let index = current.join(JOURNAL);
        if let Some(length) = keep {
            // Crash before the first complete ATJ3 checkpoint. Keep the
            // original partial header alongside the untrusted gzip bytes.
            OpenOptions::new()
                .write(true)
                .open(&index)?
                .set_len(length)?;
        } else {
            fs::remove_file(&index)?;
        }
        let saved = fs::read(&index).ok();
        let store = open()?;
        assert_eq!(store.integrity.quarantined_journals, 1);
        assert!(!current.exists());
        assert_eq!(store.current_rows(), 0);
        assert_eq!(store.current_bytes(), 0);
        drop(store);
        let mut store = open()?;
        assert!(store.append(&rows[1])?);
        store.tick(begin + cfg.interval_ms())?;
        assert!(store.snapshots()[0].partial);
        let evidence = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
        assert_eq!(fs::read(evidence.join(name))?, bytes);
        assert_eq!(fs::read(evidence.join(JOURNAL)).ok(), saved);
    }
    Ok(())
}

#[test]
fn expired_journal_skips_reencoding_but_keeps_the_overlap_and_id_boundary() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let last = rows.last().unwrap();
    let expiry = start(last, &cfg) + cfg.interval_ms() + cfg.retention_ms();
    for codec in [Codec::Gzip, Codec::Lz4, Codec::Zstd] {
        for expired in [true, false] {
            let root = tempdir()?;
            let dir = root.path();
            let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
            store.settings.codec = codec;
            for row in &rows {
                assert!(store.append(row)?);
            }
            store.shutdown()?;
            drop(store);
            let now = if expired { expiry } else { expiry - 1 };
            let store = Store::open(dir, &cfg, now, IdPolicy::Sequential)?;
            assert_eq!(store.integrity.quarantined_journals, 0);
            assert!(!dir.join(CURRENT).exists());
            if expired {
                assert!(store.snapshots().is_empty());
                assert_eq!(store.activity().archive_bytes, 0);
                assert_eq!(store.activity().last_seal_ms, None);
                assert_eq!(store.last_id(), None);
            } else {
                assert_eq!(store.snapshots().len(), 1);
                assert_eq!(store.last_id(), last.id.number());
                let i = rows.partition_point(|r| start(r, &cfg) < start(last, &cfg));
                assert_eq!(
                    store.snapshots()[0].gaps,
                    rows[i].id.number().unwrap() - rows[i - 1].id.number().unwrap() - 1
                );
            }
        }
    }
    Ok(())
}

#[test]
fn expired_journal_validates_the_last_block_before_retirement() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let begin = start(&rows[0], &cfg);
    let expiry = begin + cfg.interval_ms() + cfg.retention_ms();
    for codec in [Codec::Gzip, Codec::Lz4, Codec::Zstd] {
        let root = tempdir()?;
        let dir = root.path();
        let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
        store.settings.codec = codec;
        for row in &rows[..2] {
            store.append(row)?;
            store.shutdown()?;
        }
        drop(store);
        let path = dir.join(CURRENT).join(JOURNAL);
        let mut damaged = fs::read(&path)?;
        *damaged.last_mut().unwrap() ^= 1;
        fs::write(&path, &damaged)?;
        let store = Store::open(dir, &cfg, expiry, IdPolicy::Sequential)?;
        assert_eq!(store.integrity.quarantined_journals, 1);
        assert_eq!(store.last_id(), None);
        let evidence = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
        assert_eq!(fs::read(evidence.join(JOURNAL))?, damaged);
    }
    Ok(())
}

#[test]
fn an_overstated_leading_gap_cannot_duplicate_the_previous_window() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let split = rows.partition_point(|r| start(r, &cfg) == start(&rows[0], &cfg));
    let (before, missing, after) = (&rows[split - 1], &rows[split], &rows[split + 1]);
    let end = start(after, &cfg) + cfg.interval_ms();
    let root = tempdir()?;
    let dir = root.path();
    let mut store = Store::open(dir, &cfg, before.received_ms, IdPolicy::Sequential)?;
    assert!(store.append(before)? && store.append(after)?);
    store.tick(end)?;
    let mut damaged = store.snapshots()[1].clone();
    assert_eq!(
        integrity::lower_bound(&damaged),
        before.id.number().map(|id| id + 1)
    );
    damaged.gaps += 1;
    assert_eq!(integrity::lower_bound(&damaged), before.id.number());

    // The archive itself is intact. Legacy JSON has no protected gap count.
    let file = dir.join(damaged.start_ms.to_string()).join(META);
    fs::write(file, serde_json::to_vec(&damaged)?)?;
    store.snapshots[1] = damaged.clone();
    let update = repair::prepare(dir, &damaged, vec![before.clone(), missing.clone()])?;
    assert_eq!(update.snapshot.first_id, before.id);
    assert!(store.commit_repair(update).is_err());
    drop(store);

    let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    assert_eq!(store.integrity.quarantined_windows, 1);
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.last_id(), before.id.number());
    Ok(())
}

#[test]
fn a_bad_legacy_predecessor_cannot_quarantine_the_next_valid_window() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let split = rows.partition_point(|r| start(r, &cfg) == start(&rows[0], &cfg));
    let (before, after) = (&rows[split - 1], &rows[split]);
    let end = start(after, &cfg) + cfg.interval_ms();
    let root = tempdir()?;
    let dir = root.path();
    let mut store = Store::open(dir, &cfg, before.received_ms, IdPolicy::Sequential)?;
    store.settings.compact = false;
    assert!(store.append(before)? && store.append(after)?);
    store.tick(end)?;
    let mut wrong = store.snapshots()[0].clone();
    wrong.first_id = after.id.clone();
    wrong.last_id = after.id.clone();
    fs::write(
        dir.join(wrong.start_ms.to_string()).join(META),
        serde_json::to_vec(&wrong)?,
    )?;
    drop(store);
    let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    assert_eq!(store.integrity.quarantined_windows, 1);
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.last_id(), after.id.number());

    // Check the ID arithmetic without fabricating any exchange rows.
    let mut bounds = store.snapshots()[0].clone();
    bounds.first_id = TradeId::Numeric(0);
    bounds.last_id = TradeId::Numeric(u64::MAX);
    bounds.rows = 2;
    bounds.gaps = u64::MAX - 1;
    assert_eq!(integrity::lower_bound(&bounds), Some(0));
    bounds.gaps += 1;
    assert_eq!(integrity::lower_bound(&bounds), None);
    bounds.gaps -= 2;
    assert_eq!(integrity::lower_bound(&bounds), None);
    Ok(())
}

#[test]
fn opaque_repair_crosses_receipt_windows_without_counting_a_late_fill_twice() -> Result<()> {
    use reconcile::{Segment, Watch};
    let cfg = config();
    let rows = recorded_trades();
    let next = rows
        .iter()
        .find(|t| t.received_ms != rows[0].received_ms)
        .unwrap();
    let first = start(&rows[0], &cfg);
    let end = first + cfg.interval_ms();
    assert!(next.received_ms >= end);

    // Replay a captured fill at the next captured receipt boundary. Do
    // not change its native ID, exchange timestamp, price, size or side.
    let mut late = rows[1].clone();
    late.received_ms = next.received_ms;
    for timing in ["before", "sealed", "during", "after"] {
        let root = tempdir()?;
        let dir = root.path();
        let open = |at| Store::open(dir, &cfg, at, IdPolicy::Opaque);
        let mut store = open(first)?;
        assert!(store.append(&rows[0])?);
        store.interrupt();
        assert!(store.append(&rows[2])?);
        store.tick(end)?;
        let original = store.snapshots()[0].clone();
        let segments = || {
            vec![Segment {
                gap: original.interruptions[0].clone(),
                rows: rows[..3].to_vec(),
                complete: true,
            }]
        };
        let prepare = |store: &mut Store| {
            let segments = segments();
            let later = store.capture_later(first, Watch::new(&segments))?.unwrap();
            reconcile::prepare_guarded(
                dir,
                &original,
                None,
                segments,
                &repair::Space::testing(),
                later,
            )
        };
        let mut now = next.received_ms;
        assert!(store.append(next)?);
        if matches!(timing, "before" | "sealed") {
            assert!(store.append(&late)?);
            if timing == "sealed" {
                now = start(next, &cfg) + cfg.interval_ms();
                store.tick(now)?;
            }
            // Exercise full overlapping archive and journal scans even
            // when a key is no longer in the bounded in-memory sets.
            store
                .recent
                .as_mut()
                .unwrap()
                .retain(|start| start == first);
        }
        let mut prepared = prepare(&mut store)?;
        if timing == "during" {
            assert!(store.append(&late)?);
            assert!(!store.commit_repair(prepared)?);
            assert_eq!(store.snapshots()[0].interruptions.len(), 1);
            prepared = prepare(&mut store)?;
        }
        assert!(store.commit_repair(prepared)?);
        assert_eq!(store.snapshots()[0].recovered, u64::from(timing == "after"));
        if timing == "after" {
            let cache = recent::load(dir, &cfg.id(), &store.snapshots()[0]).unwrap();
            assert!(cache.contains(&late.key()));
            assert!(!cache.contains(&next.key()));
            assert!(!store.append(&late)?);
        }
        store.shutdown()?;
        drop(store);
        let mut store = open(now)?;
        if timing != "sealed" {
            assert!(!store.append(&late)?);
            store.tick(start(next, &cfg) + cfg.interval_ms())?;
        }
        let mut occurrences = 0;
        for window in store.snapshots() {
            repair::scan_trades(dir, window, |_, trade, _| {
                occurrences += usize::from(trade.key() == late.key());
                Ok(())
            })?;
        }
        assert_eq!(occurrences, 1, "{timing}");
    }
    Ok(())
}

#[tokio::test]
async fn quarantine_forgets_only_withdrawn_keys_without_requiring_history() -> Result<()> {
    let rows = recorded_trades();
    let cfg = config();
    let first = &rows[0];
    let after = rows.last().unwrap();
    for history in [true, false] {
        for active in [true, false] {
            let root = tempdir()?;
            let dir = root.path();
            let mut store = Store::open_with_history(
                dir,
                &cfg,
                first.received_ms,
                IdPolicy::Opaque,
                history,
                0,
            )?;
            for row in [first, &rows[1], after] {
                assert!(store.append(row)?);
            }
            let end = start(after, &cfg) + cfg.interval_ms();
            if !active {
                store.tick(end)?;
            }
            let removed = store.snapshots().last().unwrap().clone();
            let target = integrity::Target::new(&removed, store.integrity);
            fs::remove_file(archive_path(dir, &removed))?;
            assert_eq!(
                store.checked(target.check(dir).await),
                Some(removed.start_ms)
            );
            let recent = store.recent.as_ref().unwrap();
            assert_eq!(recent.contains(&first.key()), !active);
            assert_eq!(recent.contains(&rows[1].key()), !active);
            assert_eq!(recent.contains(&after.key()), active);
            let mut replay = if active { first.clone() } else { after.clone() };
            replay.received_ms = if active { after.received_ms } else { end };
            assert!(store.append(&replay)?);
            assert!(!store.append(&replay)?);
        }
    }
    Ok(())
}

#[test]
fn opaque_restart_restores_sealed_keys_before_replaying_the_open_journal() -> Result<()> {
    let cfg = config();
    let rows = recorded_trades();
    let split = rows.partition_point(|r| start(r, &cfg) == start(&rows[0], &cfg));
    let (before, last, after) = (&rows[split - 2], &rows[split - 1], &rows[split]);
    for history in [true, false] {
        for cache in ["valid", "damaged", "missing"] {
            let root = tempdir()?;
            let dir = root.path();
            let open = |now| Store::open_with_history(dir, &cfg, now, IdPolicy::Opaque, history, 0);
            let mut store = open(before.received_ms)?;
            store.settings.compact = history;
            assert!(store.append(before)? && store.append(last)?);
            // The next receipt seals the preceding window before entering
            // its own journal. It must never leak into the prior cache.
            assert!(store.append(after)?);
            store.shutdown()?;
            let snapshot = &store.snapshots()[0];
            let saved = recent::load(dir, &cfg.id(), snapshot).unwrap();
            assert!(saved.contains(&before.key()));
            assert!(!saved.contains(&after.key()));
            assert!(recent::load(dir, "different-stream", snapshot).is_none());
            let mut different = snapshot.clone();
            different.sha256 = None;
            assert!(recent::load(dir, &cfg.id(), &different).is_none());
            drop(store);
            let path = dir.join(".recent-trades.lz4");
            match cache {
                "damaged" => {
                    let mut bytes = fs::read(&path)?;
                    *bytes.last_mut().unwrap() ^= 1;
                    fs::write(&path, bytes)?;
                }
                "missing" => fs::remove_file(&path)?,
                _ => (),
            }
            let mut restored = open(after.received_ms)?;
            assert!(path.is_file());
            assert_eq!(restored.integrity.quarantined_windows, 0);
            assert_eq!(restored.current_rows(), 1);
            assert_eq!(restored.resume, history.then(|| after.key()));
            assert!(!restored.is_late(&Record::Trade(before.clone())));
            let recent = restored.recent.as_mut().unwrap();
            for row in [before, last, after] {
                assert!(recent.contains(&row.key()));
            }
            restored.clear(after.received_ms)?;
            assert!(!path.exists());
        }
    }
    Ok(())
}
