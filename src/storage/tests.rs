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

fn config() -> Subscription {
    Subscription {
        exchange: "binance".into(),
        market: Market::Futures,
        symbol: "SOLUSDT".into(),
        feed: Feed::Trades,
        interval_minutes: 1,
        retention_hours: 48,
        depth: None,
        update_ms: None,
    }
}

// Only the storage clock advances in these tests. The trade and local receipt
// timestamps stay exactly as recorded in the two public Binance responses.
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
    for key in ["sha256", "source_rows", "source_min_ms", "source_max_ms"] {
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
        store.open_trades()?.unwrap(),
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
        check_open_trades(store.open_trades()?.unwrap(), capture.start_ms, &rows)?;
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
            let mut reopened =
                Store::open(dir, &cfg, capture.start_ms + cfg.interval_ms(), policy)?;
            assert_eq!(reopened.integrity.quarantined_windows, 1);
            assert!(reopened.snapshots().is_empty());
            assert!(!reopened.awaiting_resume());
            assert!(reopened.recent.as_mut().unwrap().insert(rows[0].key()));
        }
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
            fs::write(
                dir.join(begin.to_string()).join(META),
                serde_json::to_vec(snapshot)?,
            )?;
        }
        let snapshot = &store.snapshots()[0];
        let path = archive_path(dir, snapshot);
        let target = integrity::Target::new(snapshot, store.integrity);
        store.checked(target.clone().check(dir).await);
        let status = serde_json::to_value(store.integrity)?;
        assert_eq!(status["verified_windows"], 1);
        assert_eq!(status["last_verified_start_ms"], begin);

        // A gzip mtime change preserves the gzip CRC but changes the SHA.
        // For legacy windows without a SHA, corrupt the gzip CRC itself.
        let mut bytes = fs::read(&path)?;
        let at = if legacy { bytes.len() - 8 } else { 4 };
        bytes[at] ^= 1;
        fs::write(&path, &bytes)?;
        store.checked(target.check(dir).await);
        let status = serde_json::to_value(store.integrity)?;
        assert_eq!(status["quarantined_windows"], 1);
        assert_eq!(
            status["last_reason"],
            if legacy { "gzip" } else { "sha256" }
        );
        assert_eq!(status["last_quarantined_start_ms"], begin);
        assert_eq!(status["check_errors"], 0);
        assert!(store.snapshots().is_empty());
        let evidence = fs::read_dir(dir.join(QUARANTINE))?.next().unwrap()?.path();
        assert_eq!(fs::read(evidence.join(path.file_name().unwrap()))?, bytes);
    }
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
    store.checked(target.check(dir).await);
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
    store.checked(report);
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.integrity.quarantined_windows, 0);
    let target = integrity::Target::new(&store.snapshots()[0], store.integrity);
    store.tick(end + cfg.retention_ms())?;
    store.checked(target.check(dir).await);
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
        Ok(())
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
    check_open_trades(store.open_trades()?.unwrap(), begin, &rows[..2])?;
    store.shutdown()?;
    drop(store);
    let mut restored = Store::open(dir, &cfg, begin, IdPolicy::Opaque)?;
    check_open_trades(restored.open_trades()?.unwrap(), begin, &rows[..2])?;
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

fn check_open_trades(cut: OpenTrades, begin: u64, expected: &[Trade]) -> Result<()> {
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
        assert!(store.open_trades()?.is_none());
        store.append(&rows[0])?;
        let pending_only = store.open_trades()?.unwrap();
        store.shutdown()?;
        store.append(&rows[1])?;
        store.active.as_mut().unwrap().flush_batch()?;
        store.append(&rows[2])?;
        let cut = store.open_trades()?.unwrap();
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
        let resumed = restored.open_trades()?.unwrap();
        restored.append(&rows[6])?;
        restored.tick(begin + cfg.interval_ms())?;
        assert!(restored.open_trades()?.is_none());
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
    let result = store.open_trades()?.unwrap().replay(|_| {
        calls += 1;
        anyhow::bail!("client disconnected")
    });
    assert!(result.is_err());
    assert_eq!(calls, 1);

    let cut = store.open_trades()?.unwrap();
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
                        store.flush_due(tick)?;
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
