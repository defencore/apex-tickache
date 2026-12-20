//! Streaming archive validation, candidate revisions and sequential ID repair.
//! The live writer owns publication. These functions only read a specific
//! revision and prepare a disposable candidate on a blocking thread.

use super::{Archive, MAX_ROW, archive_path};
use crate::model::{Snapshot, Trade, TradeId};
use anyhow::{Context, Result, ensure};
use flate2::{Compression, bufread::GzDecoder, write::GzEncoder};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
};

// Validate the original member while the recovery scan already reads it.
// A metadata-only update can also index a legacy archive without rewriting it.
struct MemberReader {
    file: io::Take<File>,
    hash: Sha256,
}

impl Read for MemberReader {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let count = self.file.read(bytes)?;
        self.hash.update(&bytes[..count]);
        Ok(count)
    }
}

/// Reading through the end of a single gzip member also verifies the CRC.
/// Never publish a revision built from a truncated or mismatched source file.
pub(crate) fn scan_trades(
    dir: &Path,
    snapshot: &Snapshot,
    mut visit: impl FnMut(u64, Trade, &[u8]) -> Result<()>,
) -> Result<String> {
    ensure!(
        snapshot.start_ms < snapshot.end_ms
            && snapshot.rows > 0
            && snapshot.recovered < snapshot.rows
            && (snapshot.partial || (snapshot.gaps == 0 && snapshot.recovered == 0)),
        "Invalid snapshot metadata"
    );
    let file = File::open(archive_path(dir, snapshot))?;
    ensure!(
        snapshot.valid_archive_size(file.metadata()?.len()),
        "Archive size mismatch"
    );
    let member = MemberReader {
        file: file.take(snapshot.bytes),
        hash: Sha256::new(),
    };
    let mut reader = BufReader::new(GzDecoder::new(BufReader::new(member)));
    let mut line = Vec::with_capacity(256);
    let (mut rows, mut recovered) = (0u64, 0u64);
    loop {
        line.clear();
        let n = reader
            .by_ref()
            .take(MAX_ROW as u64 + 1)
            .read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        ensure!(
            n <= MAX_ROW && line.ends_with(b"\n"),
            "Invalid snapshot line"
        );
        let trade: Trade = serde_json::from_slice(&line).context("Invalid snapshot trade")?;
        ensure!(
            rows < snapshot.rows
                && trade.id != TradeId::Absent
                && (rows > 0 || trade.id == snapshot.first_id),
            "Invalid snapshot trade"
        );
        if rows == snapshot.rows - 1 {
            ensure!(
                !trade.recovered
                    && trade.id == snapshot.last_id
                    && snapshot.last_trade_ms.is_none_or(|ms| ms == trade.trade_ms),
                "Invalid final trade"
            );
        }
        if trade.recovered {
            recovered += 1;
        } else {
            ensure!(
                (snapshot.start_ms..snapshot.end_ms).contains(&trade.received_ms),
                "Observed trade outside its receive interval"
            );
        }
        visit(rows, trade, &line)?;
        rows += 1;
    }
    let mut member = reader.into_inner().into_inner();
    ensure!(
        member.fill_buf()?.is_empty(),
        "Unexpected trailing archive data"
    );
    let digest = format!("{:x}", member.into_inner().hash.finalize());
    ensure!(
        snapshot.sha256.as_ref().is_none_or(|old| old == &digest),
        "Archive SHA-256 mismatch"
    );
    ensure!(
        rows == snapshot.rows && recovered == snapshot.recovered,
        "Archive contents disagree with snapshot metadata"
    );
    Ok(digest)
}

/// Visit each original line and the half-open gap [expected, id) preceding it.
/// The first row may have a gap against the previous window's final ID.
fn scan(
    dir: &Path,
    snapshot: &Snapshot,
    mut visit: impl FnMut(u64, u64, u64, &[u8]) -> Result<()>,
) -> Result<()> {
    let first = snapshot
        .first_id
        .number()
        .context("Expected numeric first ID")?;
    let last = snapshot
        .last_id
        .number()
        .context("Expected numeric last ID")?;
    // Subtract rows - 1 first. The full inclusive ID span may exceed u64.
    let lower = snapshot
        .rows
        .checked_sub(1)
        .and_then(|n| last.checked_sub(n))
        .and_then(|n| n.checked_sub(snapshot.gaps))
        .context("Invalid snapshot ID span")?;
    ensure!(lower <= first && first <= last, "Invalid snapshot bounds");
    let mut expected = Some(lower);
    let mut missing = 0;
    scan_trades(dir, snapshot, |_, trade, line| {
        let id = trade.id.number().context("Expected numeric trade ID")?;
        let next = expected.context("Trade ID overflow")?;
        ensure!(
            next <= id && id <= last,
            "Unexpected snapshot trade ID {id}"
        );
        missing += id - next;
        visit(next, id, trade.trade_ms, line)?;
        expected = id.checked_add(1);
        Ok(())
    })?;
    ensure!(missing == snapshot.gaps, "Archive gap count mismatch");
    Ok(())
}

/// Up to 128 inclusive missing-ID ranges, in ascending order.
pub(crate) fn ranges(dir: &Path, snapshot: &Snapshot, from: u64) -> Result<Vec<(u64, u64)>> {
    let mut gaps = Vec::new();
    scan(dir, snapshot, |next, id, _, _| {
        let start = next.max(from);
        if start < id && gaps.len() < 128 {
            gaps.push((start, id - 1));
        }
        Ok(())
    })?;
    Ok(gaps)
}

#[derive(Debug)]
pub(crate) struct Prepared {
    pub base_recovered: u64,
    pub path: PathBuf,
    pub snapshot: Snapshot,
}

type ArchiveWriter = GzEncoder<Archive>;

impl Prepared {
    pub(super) fn new(snapshot: &Snapshot) -> Self {
        // Rebuild from the original scan and inserted fills, including files
        // written before source timestamps were indexed.
        let mut snapshot = snapshot.clone();
        snapshot.source_min_ms = None;
        snapshot.source_max_ms = None;
        snapshot.source_rows = Some(0);
        Self {
            base_recovered: snapshot.recovered,
            path: PathBuf::new(),
            snapshot,
        }
    }

    pub(super) fn create(&mut self, dir: &Path) -> Result<ArchiveWriter> {
        let path = dir
            .join(self.snapshot.start_ms.to_string())
            .join(format!(".repair-{:032x}", rand::random::<u128>()));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        self.path = path;
        Ok(GzEncoder::new(Archive::new(file), Compression::fast()))
    }

    pub(super) fn finish(&mut self, output: ArchiveWriter, added: u64) -> Result<()> {
        let writer = output.finish()?;
        if added > 0 {
            let (bytes, digest) = writer.finish()?;
            self.snapshot.rows = self
                .snapshot
                .rows
                .checked_add(added)
                .context("Too many snapshot rows")?;
            self.snapshot.recovered += added;
            self.snapshot.bytes = bytes;
            self.snapshot.sha256 = Some(digest);
            // Keep partial set even after every known gap disappears. There
            // may be unobservable losses at the start or end of the interval.
        }
        Ok(())
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        // Successful publication renames this file, so the old path is gone.
        if !self.path.as_os_str().is_empty() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(super) fn write_fill(
    output: &mut ArchiveWriter,
    encoded: &mut Vec<u8>,
    mut fill: Trade,
) -> Result<()> {
    fill.recovered = true;
    encoded.clear();
    serde_json::to_writer(&mut *encoded, &fill)?;
    encoded.push(b'\n');
    ensure!(encoded.len() <= MAX_ROW, "Oversized recovered trade");
    output.write_all(encoded)?;
    Ok(())
}

pub(crate) fn prepare(dir: &Path, snapshot: &Snapshot, mut fills: Vec<Trade>) -> Result<Prepared> {
    ensure!(
        fills.iter().all(|t| t.id.number().is_some()),
        "Expected numeric repair IDs"
    );
    fills.sort_unstable_by_key(|t| (t.id.number(), t.received_ms));
    fills.dedup_by(|a, b| a.id == b.id);
    let mut fills = fills.into_iter().peekable();

    let mut candidate = Prepared::new(snapshot);
    let mut output = candidate.create(dir)?;
    let mut encoded = Vec::with_capacity(256);
    let mut inserted = 0u64;
    scan(dir, snapshot, |next, id, trade_ms, line| {
        candidate.snapshot.note_source(trade_ms);
        // Ignore page overlap, including rows already present in the archive.
        // Never extrapolate a tail beyond the last observed ID.
        while let Some(fill) = fills.next_if(|t| t.id.number() < Some(id)) {
            let key = fill.id.number().context("Expected numeric repair ID")?;
            if key < next {
                continue;
            }
            candidate.snapshot.note_source(fill.trade_ms);
            write_fill(&mut output, &mut encoded, fill)?;
            if inserted == 0 && Some(key) < snapshot.first_id.number() {
                candidate.snapshot.first_id = TradeId::Numeric(key);
            }
            inserted += 1;
        }
        // Preserve every original field, including any unknown extension fields.
        output.write_all(line)?;
        Ok(())
    })?;

    candidate.finish(output, inserted)?;
    candidate.snapshot.gaps = snapshot
        .gaps
        .checked_sub(inserted)
        .context("Invalid repair count")?;
    Ok(candidate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exchange::recorded_trades,
        model::{Feed, IdPolicy, Market, Subscription},
        storage::Store,
    };
    use tempfile::tempdir;

    fn config() -> Subscription {
        Subscription {
            exchange: "binance".into(),
            symbol: "SOLUSDT".into(),
            market: Market::Futures,
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        }
    }

    fn id(row: &Trade) -> u64 {
        row.id.number().unwrap()
    }

    fn sealed(dir: &Path, trades: &[Trade], indices: &[usize]) -> Result<Store> {
        let cfg = config();
        let first = trades[indices[0]].received_ms;
        let mut store = Store::open(dir, &cfg, first, IdPolicy::Sequential)?;
        for &index in indices {
            assert!(store.append(&trades[index])?);
        }
        let last = trades[*indices.last().unwrap()].received_ms;
        store.tick(last + cfg.interval_ms())?;
        Ok(store)
    }

    fn read(dir: &Path, snapshot: &Snapshot) -> Result<Vec<Trade>> {
        let file = File::open(archive_path(dir, snapshot))?;
        assert_eq!(file.metadata()?.len(), snapshot.bytes);
        let input = BufReader::new(GzDecoder::new(BufReader::new(file)));
        input
            .lines()
            .map(|line| Ok(serde_json::from_str(&line?)?))
            .collect()
    }

    #[test]
    fn unordered_overlapping_pages_only_fill_known_holes() -> Result<()> {
        let root = tempdir()?;
        let dir = root.path();
        let trades = recorded_trades();
        let mut store = sealed(dir, &trades, &[1, 4, 6])?;
        let original = &store.snapshots()[0];
        assert_eq!(
            ranges(dir, original, 0)?,
            [
                (id(&trades[2]), id(&trades[3])),
                (id(&trades[5]), id(&trades[5]))
            ]
        );
        assert_eq!(
            ranges(dir, original, id(&trades[3]))?,
            [
                (id(&trades[3]), id(&trades[3])),
                (id(&trades[5]), id(&trades[5]))
            ]
        );
        assert!(ranges(dir, original, id(&trades[6]))?.is_empty());

        let page = [7usize, 4, 3, 0, 2, 1, 2, 6]
            .map(|i| trades[i].clone())
            .to_vec();
        let repaired = prepare(dir, original, page)?;
        assert_eq!(repaired.base_recovered, 0);
        assert_eq!(
            (repaired.snapshot.recovered, repaired.snapshot.gaps),
            (2, 1)
        );
        assert_eq!(read(dir, original)?.len(), 3);
        assert!(store.commit_repair(repaired)?);
        let partial = &store.snapshots()[0];
        assert_eq!(ranges(dir, partial, 0)?, [(id(&trades[5]), id(&trades[5]))]);
        let duplicate = prepare(dir, partial, trades[..5].to_vec())?;
        let temporary = duplicate.path.clone();
        assert_eq!(
            serde_json::to_value(&duplicate.snapshot)?,
            serde_json::to_value(partial)?
        );
        assert!(!store.commit_repair(duplicate)?);
        assert!(!temporary.exists());

        let repaired = prepare(dir, &store.snapshots()[0], trades.clone())?;
        assert_eq!(repaired.base_recovered, 2);
        assert!(store.commit_repair(repaired)?);
        let complete = &store.snapshots()[0];
        assert_eq!(
            (complete.rows, complete.gaps, complete.recovered),
            (6, 0, 3)
        );
        assert!(complete.partial);
        assert!(ranges(dir, complete, 0)?.is_empty());
        let actual = read(dir, complete)?;
        let mut expected = trades[1..=6].to_vec();
        for row in &mut expected {
            row.recovered = [2usize, 3, 5].iter().any(|&i| trades[i].id == row.id);
        }
        assert_eq!(
            serde_json::to_value(actual)?,
            serde_json::to_value(expected)?
        );
        Ok(())
    }

    #[test]
    fn leading_gap_survives_reopen_and_preserves_actual_receipt_times() -> Result<()> {
        let root = tempdir()?;
        let dir = root.path();
        let trades = recorded_trades();
        let split = trades.partition_point(|t| t.received_ms == trades[0].received_ms);
        let store = sealed(dir, &trades, &[0, split + 1])?;
        let original = store.snapshots()[1].clone();
        assert_eq!(
            ranges(dir, &original, 0)?,
            [(id(&trades[1]), id(&trades[split]))]
        );
        drop(store);

        let open = || Store::open(dir, &config(), original.end_ms, IdPolicy::Sequential);
        let mut store = open()?;
        let repair = prepare(
            dir,
            &original,
            vec![trades[split].clone(), trades[1].clone()],
        )?;
        assert!(store.commit_repair(repair)?);
        drop(store);
        let restored = open()?;
        let snapshot = &restored.snapshots()[1];
        assert_eq!(snapshot.first_id, trades[1].id);
        assert_eq!(snapshot.last_id, original.last_id);
        assert_eq!(snapshot.recovered, 2);
        assert_ne!(snapshot.sha256, original.sha256);
        let digest = Sha256::digest(fs::read(archive_path(dir, snapshot))?);
        assert_eq!(snapshot.sha256, Some(format!("{digest:x}")));
        let source = [1, split, split + 1].map(|i| trades[i].trade_ms);
        assert_eq!(snapshot.source_rows, Some(3));
        assert_eq!(snapshot.source_min_ms, source.into_iter().min());
        assert_eq!(snapshot.source_max_ms, source.into_iter().max());
        assert_eq!(restored.last_id(), original.last_id.number());
        assert!(!archive_path(dir, &original).exists());
        assert_eq!(
            ranges(dir, snapshot, 0)?,
            [(id(&trades[2]), id(&trades[split]) - 1)]
        );
        let first = &read(dir, snapshot)?[0];
        assert!(first.recovered);
        assert!(first.received_ms < snapshot.start_ms);
        assert_eq!(first.received_ms, trades[1].received_ms);
        Ok(())
    }

    #[test]
    fn invalid_metadata_or_out_of_order_rows_cannot_produce_a_revision() -> Result<()> {
        let root = tempdir()?;
        let dir = root.path();
        let trades = recorded_trades();
        let store = sealed(dir, &trades, &[1, 4, 6])?;
        let original = &store.snapshots()[0];
        let mut bad = original.clone();
        // Changing a gzip header can preserve all rows, sizes and the gzip CRC.
        // A mismatched source digest must block publication in that case.
        let archive = archive_path(dir, original);
        let mut bytes = fs::read(&archive)?;
        bytes[4] ^= 1; // First byte of gzip MTIME.
        fs::write(&archive, &bytes)?;
        assert!(
            prepare(dir, original, trades.clone())
                .unwrap_err()
                .to_string()
                .contains("SHA-256")
        );
        bytes[4] ^= 1;
        fs::write(&archive, bytes)?;
        bad.gaps = u64::MAX;
        assert!(ranges(dir, &bad, 0).is_err());

        bad = original.clone();
        bad.recovered = 1;
        fs::copy(archive_path(dir, original), archive_path(dir, &bad))?;
        assert!(ranges(dir, &bad, 0).is_err());

        // Reorder recorded rows, keeping a valid gzip and the true byte count.
        let file = File::create(archive_path(dir, original))?;
        let mut output = GzEncoder::new(file, Compression::fast());
        for i in [1usize, 6, 4] {
            serde_json::to_writer(&mut output, &trades[i])?;
            output.write_all(b"\n")?;
        }
        bad = original.clone();
        bad.bytes = output.finish()?.metadata()?.len();
        assert!(prepare(dir, &bad, trades).is_err());
        for entry in fs::read_dir(dir.join(bad.start_ms.to_string()))? {
            assert!(!entry?.file_name().to_string_lossy().starts_with(".repair-"));
        }
        Ok(())
    }
}
