//! Streaming archive validation, candidate revisions and sequential ID repair.
//! The live writer owns publication. These functions only read a specific
//! revision and prepare a disposable candidate on a blocking thread.

mod blocks;
mod cursor;
mod space;
pub(crate) use blocks::BlockIndex;
pub(crate) use cursor::TradeCursor;
pub(crate) use space::{Budget, Space};

use super::{Archive, MAX_ROW, archive_path};
use crate::model::{Snapshot, Trade, TradeId};
use anyhow::{Context, Result, ensure};
use flate2::{Compression, bufread::GzDecoder, write::GzEncoder};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    ops::Range,
    path::{Path, PathBuf},
};

// Validate the original member while the recovery scan already reads it.
// A metadata-only update can also index a legacy archive without rewriting it.
pub(super) struct MemberReader {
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

impl MemberReader {
    pub(super) fn open(dir: &Path, snapshot: &Snapshot) -> Result<Self> {
        let file = File::open(archive_path(dir, snapshot))?;
        ensure!(
            snapshot.valid_archive_size(file.metadata()?.len()),
            "Archive size mismatch"
        );
        Ok(Self {
            file: file.take(snapshot.bytes),
            hash: Sha256::new(),
        })
    }

    // Hash the part of the compressed stream that a replay page skips.
    fn hash_until(&mut self, remaining: u64, cancelled: &impl Fn() -> bool) -> Result<()> {
        ensure!(remaining <= self.file.limit(), "Invalid archive offset");
        if remaining == self.file.limit() {
            return Ok(());
        }
        let mut buffer = [0; 64 * 1024];
        while self.file.limit() > remaining {
            ensure!(!cancelled(), "Trade replay cancelled");
            let count = (self.file.limit() - remaining).min(buffer.len() as u64) as usize;
            ensure!(
                self.read(&mut buffer[..count])? > 0,
                "Truncated archive member"
            );
        }
        Ok(())
    }

    pub(super) fn finish(self, snapshot: &Snapshot) -> Result<String> {
        ensure!(self.file.limit() == 0, "Truncated archive member");
        let digest = format!("{:x}", self.hash.finalize());
        ensure!(
            snapshot.sha256.as_ref().is_none_or(|old| old == &digest),
            "Archive SHA-256 mismatch"
        );
        Ok(digest)
    }
}

/// Recheck a previously decoded member before serving buffered rows. A fresh
/// file descriptor detects expiry and the digest covers even same-size edits.
pub(crate) fn recheck_member(
    dir: &Path,
    snapshot: &Snapshot,
    cancelled: &impl Fn() -> bool,
) -> Result<()> {
    ensure!(snapshot.sha256.is_some(), "Unhashed archive member");
    let mut member = MemberReader::open(dir, snapshot)?;
    member.hash_until(0, cancelled)?;
    member.finish(snapshot)?;
    Ok(())
}

/// Reading through the end of a single gzip member also verifies the CRC.
/// Never publish a revision built from a truncated or mismatched source file.
pub(crate) fn scan_trades(
    dir: &Path,
    snapshot: &Snapshot,
    mut visit: impl FnMut(u64, Trade, &[u8]) -> Result<()>,
) -> Result<String> {
    scan_replay(dir, snapshot, false, |n, row, bytes, _| {
        visit(n, row, bytes)
    })
    .map(|(digest, _)| digest)
}

pub(crate) fn scan_replay(
    dir: &Path,
    snapshot: &Snapshot,
    index: bool,
    mut visit: impl FnMut(u64, Trade, &[u8], Range<usize>) -> Result<()>,
) -> Result<(String, Option<BlockIndex>)> {
    let mut recovered = 0;
    let digest = scan_trade_lines(dir, snapshot, index, |rows, line, blocks| {
        let trade: Trade = serde_json::from_slice(line).context("Invalid snapshot trade")?;
        ensure!(
            trade.id != TradeId::Absent && (rows > 0 || trade.id == snapshot.first_id),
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
        visit(rows, trade, line, blocks)
    })?;
    ensure!(
        recovered == snapshot.recovered,
        "Archive contents disagree with snapshot metadata"
    );
    Ok(digest)
}

fn read_line(reader: &mut impl BufRead, line: &mut Vec<u8>) -> Result<bool> {
    line.clear();
    let n = reader.take(MAX_ROW as u64 + 1).read_until(b'\n', line)?;
    ensure!(
        n == 0 || (n <= MAX_ROW && line.ends_with(b"\n")),
        "Invalid snapshot line"
    );
    Ok(n > 0)
}

/// Check member length, gzip framing, SHA-256, line boundaries and row count.
fn scan_trade_lines(
    dir: &Path,
    snapshot: &Snapshot,
    index: bool,
    mut visit: impl FnMut(u64, &[u8], Range<usize>) -> Result<()>,
) -> Result<(String, Option<BlockIndex>)> {
    ensure!(
        snapshot.start_ms < snapshot.end_ms
            && snapshot.rows > 0
            && snapshot.recovered < snapshot.rows
            && (snapshot.partial || (snapshot.gaps == 0 && snapshot.recovered == 0)),
        "Invalid snapshot metadata"
    );
    let member = MemberReader::open(dir, snapshot)?;
    let scan = blocks::Scan::new(member, snapshot, index)?;
    let input = if scan.index.is_some() {
        BufReader::with_capacity(blocks::BLOCK, scan)
    } else {
        BufReader::new(scan)
    };
    let mut reader = BufReader::new(GzDecoder::new(input));
    let mut previous = 0;
    let mut line = Vec::with_capacity(256);
    let mut rows = 0u64;
    while read_line(&mut reader, &mut line)? {
        ensure!(rows < snapshot.rows, "Too many archive rows");
        let next = reader.get_ref().get_ref().get_ref().position();
        visit(rows, &line, blocks::guard(previous, next))?;
        previous = next;
        rows += 1;
    }
    let mut member = reader.into_inner().into_inner();
    ensure!(
        member.fill_buf()?.is_empty(),
        "Unexpected trailing archive data"
    );
    let digest = member.into_inner().finish(snapshot)?;
    ensure!(
        rows == snapshot.rows,
        "Archive contents disagree with snapshot metadata"
    );
    Ok(digest)
}

/// Visit each original line and the half-open gap [expected, id) preceding it.
/// The first row may have a gap against the previous window's final ID.
fn scan(
    dir: &Path,
    snapshot: &Snapshot,
    space: &Space,
    mut visit: impl FnMut(u64, u64, u64, &[u8]) -> Result<()>,
) -> Result<()> {
    let last = snapshot
        .last_id
        .number()
        .context("Expected numeric last ID")?;
    let lower = super::integrity::lower_bound(snapshot).context("Invalid snapshot ID span")?;
    let mut expected = Some(lower);
    let mut missing = 0;
    scan_trades(dir, snapshot, |row, trade, line| {
        if row.is_multiple_of(1024) {
            space.check()?;
        }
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

/// A bounded prefix of the inclusive missing-ID ranges, in ascending order.
/// A short HTTP response is independent of whether this scan was truncated.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Ranges {
    pub intervals: Vec<(u64, u64)>,
    pub truncated: bool,
}

pub(crate) fn ranges(dir: &Path, snapshot: &Snapshot, from: u64, space: &Space) -> Result<Ranges> {
    limited_ranges(dir, snapshot, from, space, 128)
}

fn limited_ranges(
    dir: &Path,
    snapshot: &Snapshot,
    from: u64,
    space: &Space,
    limit: usize,
) -> Result<Ranges> {
    let mut gaps = Ranges::default();
    scan(dir, snapshot, space, |next, id, _, _| {
        let start = next.max(from);
        if start < id {
            if gaps.intervals.len() < limit {
                gaps.intervals.push((start, id - 1));
            } else {
                gaps.truncated = true;
            }
        }
        Ok(())
    })?;
    Ok(gaps)
}

/// Intersect a validated ascending public page with *all* holes in one
/// streaming pass. The count excludes IDs older than a proven tail floor.
pub(crate) fn match_tail(
    dir: &Path,
    snapshot: &Snapshot,
    floor: u64,
    rows: &[Trade],
    space: &Space,
) -> Result<(u64, Vec<Trade>)> {
    let mut available = 0;
    let mut fills = Vec::new();
    let mut page = rows.iter().peekable();
    scan(dir, snapshot, space, |next, id, _, _| {
        let from = next.max(floor);
        if from < id {
            available += id - from;
            while let Some(row) = page.next_if(|t| t.id.number() < Some(id)) {
                if row.id.number() >= Some(from) {
                    fills.push(row.clone());
                }
            }
        }
        Ok(())
    })?;
    Ok((available, fills))
}

#[derive(Debug)]
pub(crate) struct Prepared {
    pub base_recovered: u64,
    pub(super) anchor_window: Option<u64>,
    pub(super) watch: Option<super::reconcile::Watch>,
    pub(super) inserted: Vec<crate::model::TradeKey>,
    pub(super) checked: Vec<crate::model::Interruption>,
    pub path: PathBuf,
    pub snapshot: Snapshot,
}

pub(super) type ArchiveWriter = GzEncoder<space::Output>;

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
            anchor_window: None,
            watch: None,
            inserted: Vec::new(),
            checked: Vec::new(),
            path: PathBuf::new(),
            snapshot,
        }
    }

    pub(super) fn create(&mut self, dir: &Path, space: &Space) -> Result<ArchiveWriter> {
        let bytes = self.snapshot.bytes;
        let claim = space.claim(bytes)?;
        let path = dir
            .join(self.snapshot.start_ms.to_string())
            .join(format!(".repair-{:032x}", rand::random::<u128>()));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        self.path = path;
        Ok(GzEncoder::new(
            space::Output::new(Archive::new(file), space, claim, bytes),
            Compression::fast(),
        ))
    }

    pub(super) fn finish(&mut self, output: ArchiveWriter, added: u64) -> Result<()> {
        let writer = output.finish()?;
        if added > 0 {
            let (bytes, digest) = writer.archive.finish()?;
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
        // Publication releases ownership once the sidecar selects this file.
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

#[cfg(test)]
pub(crate) fn prepare(dir: &Path, snapshot: &Snapshot, fills: Vec<Trade>) -> Result<Prepared> {
    prepare_guarded(dir, snapshot, fills, &Space::testing())
}

pub(crate) fn prepare_guarded(
    dir: &Path,
    snapshot: &Snapshot,
    mut fills: Vec<Trade>,
    space: &Space,
) -> Result<Prepared> {
    ensure!(
        fills.iter().all(|t| t.id.number().is_some()),
        "Expected numeric repair IDs"
    );
    fills.sort_unstable_by_key(|t| (t.id.number(), t.received_ms));
    fills.dedup_by(|a, b| a.id == b.id);
    let mut fills = fills.into_iter().peekable();

    let mut candidate = Prepared::new(snapshot);
    let mut output = candidate.create(dir, space)?;
    let mut encoded = Vec::with_capacity(256);
    let mut inserted = 0u64;
    // Borrow once so the scan never checks Arc ownership for every row.
    let index = &mut *candidate.snapshot;
    scan(dir, snapshot, space, |next, id, trade_ms, line| {
        index.note_source(trade_ms);
        // Ignore page overlap, including rows already present in the archive.
        // Never extrapolate a tail beyond the last observed ID.
        while let Some(fill) = fills.next_if(|t| t.id.number() < Some(id)) {
            let key = fill.id.number().context("Expected numeric repair ID")?;
            if key < next {
                continue;
            }
            index.note_source(fill.trade_ms);
            write_fill(&mut output, &mut encoded, fill)?;
            if inserted == 0 && Some(key) < snapshot.first_id.number() {
                index.first_id = TradeId::Numeric(key);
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
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        }
    }

    fn id(row: &Trade) -> u64 {
        row.id.number().unwrap()
    }

    pub(super) fn sealed(dir: &Path, trades: &[Trade], indices: &[usize]) -> Result<Store> {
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
    fn repair_claims_share_space_with_history_and_leave_old_bytes_on_failure() -> Result<()> {
        use crate::metrics::Host;
        let root = tempdir()?;
        let dir = root.path();
        let trades = recorded_trades();
        let store = sealed(dir, &trades, &[1, 6])?;
        let old = &store.snapshots()[0];
        let path = archive_path(dir, old);
        let before = fs::read(&path)?;
        let floor = 1024;
        // Leave one byte above the reserve after charging the source.
        let host = Host::test_disk(old.bytes + floor + 1);
        let budget = Budget::default();
        let (space, stop) = budget.clone().session();
        assert!(space.preflight(1).is_err());
        budget.bind(tokio::sync::watch::channel(host.clone()).1, floor);
        space.preflight(old.bytes)?;
        let fills = trades[2..6].to_vec();
        let expected = prepare(dir, old, fills.clone())?;
        assert!(expected.snapshot.bytes > old.bytes);
        drop(expected);
        let error = prepare_guarded(dir, old, fills, &space).unwrap_err();
        assert!(error.to_string().contains("free space"));
        assert!(host.history_write(floor, 1).is_none());
        assert_eq!(fs::read(path)?, before);
        assert!(
            fs::read_dir(dir.join(old.start_ms.to_string()))?.all(|file| !file
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".repair-"))
        );
        drop(stop);
        assert!(
            ranges(dir, old, 0, &space)
                .unwrap_err()
                .to_string()
                .contains("stopped")
        );
        Ok(())
    }

    #[test]
    fn a_full_range_buffer_distinguishes_a_truncated_scan_from_the_last_page() -> Result<()> {
        let root = tempdir()?;
        let trades = recorded_trades();
        let store = sealed(root.path(), &trades, &[1, 4, 6])?;
        let snapshot = &store.snapshots()[0];
        let space = Space::testing();
        let first = limited_ranges(root.path(), snapshot, 0, &space, 1)?;
        assert!(first.truncated);
        assert_eq!(first.intervals, [(id(&trades[2]), id(&trades[3]))]);
        let next = first.intervals[0].1 + 1;
        let last = limited_ranges(root.path(), snapshot, next, &space, 1)?;
        assert!(!last.truncated);
        assert_eq!(last.intervals, [(id(&trades[5]), id(&trades[5]))]);
        Ok(())
    }

    #[test]
    fn unordered_overlapping_pages_only_fill_known_holes() -> Result<()> {
        let root = tempdir()?;
        let dir = root.path();
        let trades = recorded_trades();
        let mut store = sealed(dir, &trades, &[1, 4, 6])?;
        let original = &store.snapshots()[0];
        assert_eq!(
            ranges(dir, original, 0, &Space::testing())?.intervals,
            [
                (id(&trades[2]), id(&trades[3])),
                (id(&trades[5]), id(&trades[5]))
            ]
        );
        assert_eq!(
            ranges(dir, original, id(&trades[3]), &Space::testing())?.intervals,
            [
                (id(&trades[3]), id(&trades[3])),
                (id(&trades[5]), id(&trades[5]))
            ]
        );
        assert!(
            ranges(dir, original, id(&trades[6]), &Space::testing())?
                .intervals
                .is_empty()
        );
        let (remaining, fills) =
            match_tail(dir, original, id(&trades[3]), &trades, &Space::testing())?;
        assert_eq!(remaining, 2);
        assert_eq!(
            fills.iter().map(id).collect::<Vec<_>>(),
            [id(&trades[3]), id(&trades[5])]
        );
        assert_eq!(
            match_tail(dir, original, id(&trades[6]), &trades, &Space::testing())?.0,
            0
        );
        let (remaining, fills) = match_tail(dir, original, 0, &trades[..2], &Space::testing())?;
        assert!(remaining == 3 && fills.is_empty());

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
        assert_eq!(
            ranges(dir, partial, 0, &Space::testing())?.intervals,
            [(id(&trades[5]), id(&trades[5]))]
        );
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
        assert!(
            ranges(dir, complete, 0, &Space::testing())?
                .intervals
                .is_empty()
        );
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
            ranges(dir, &original, 0, &Space::testing())?.intervals,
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
            ranges(dir, snapshot, 0, &Space::testing())?.intervals,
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
        assert!(ranges(dir, &bad, 0, &Space::testing()).is_err());

        bad = original.clone();
        bad.recovered = 1;
        fs::copy(archive_path(dir, original), archive_path(dir, &bad))?;
        assert!(ranges(dir, &bad, 0, &Space::testing()).is_err());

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
