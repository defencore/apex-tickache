//! Compare sealed receipts and a verified History export by exchange time.
//! Rows can be out of order. Spill sorted fingerprints to anonymous files.
//! No market data is inserted into the recorder by an archive check.
use super::super::{Artifact, CpuBudget, DigestBlock, Job, Reservation};
use crate::{
    api::{App, history::delivery::read_at},
    model::{Snapshot, Trade, TradeId},
    storage::{MAX_ROW, repair},
};
use anyhow::{Context, Result, ensure};
use flate2::read::MultiGzDecoder;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fmt,
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    ops::Range,
    path::Path,
    sync::Arc,
};
use tokio_util::sync::CancellationToken;

const RUN: usize = 65_536;
// Allocate merge pages only after the final spill. Dense days share the
// same 1 MiB read budget per side without another scan of either input.
const MERGE_BYTES: usize = 1 << 20;
const MAX_RUNS: usize = 1024;
const MAX_ROWS: u64 = (MAX_RUNS * RUN) as u64;
const PAGE: usize = 8 * 1024;
type Key = [u8; 32];

fn page_bytes(runs: usize) -> usize {
    (MERGE_BYTES / runs).min(PAGE) / size_of::<Key>() * size_of::<Key>()
}

// Only permanent size limits suppress another automatic check of this day.
// Existing reservations, transient disk pressure and I/O failures can clear.
#[derive(Debug)]
pub(super) enum Limit {
    Archive,
    Rows,
    Scratch,
}

impl fmt::Display for Limit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Archive => f.write_str("The source archive exceeds the conversion limit. Use the original exchange file."),
            Self::Rows => write!(f, "The comparison exceeds {MAX_ROWS} trades per side. Select a shorter period."),
            Self::Scratch => f.write_str("The comparison exceeds the configured History scratch limit. Select a shorter period."),
        }
    }
}
impl std::error::Error for Limit {}

pub(super) fn capacity(local: u64, source: u64, length: u64, scratch: u64) -> Result<(), Limit> {
    if local.max(source) > MAX_ROWS {
        return Err(Limit::Rows);
    }
    let spill = |rows| {
        if rows > RUN as u64 {
            rows * size_of::<Key>() as u64
        } else {
            0
        }
    };
    if length.saturating_add(spill(local) + spill(source)) > scratch {
        return Err(Limit::Scratch);
    }
    Ok(())
}

// Hash the ID separately from comparable trade facts. Keep exact decimals
// and the distinction between string and integer IDs. Ignore local clocks.
fn decimal(value: &str) -> &str {
    let value = if value.contains('.') {
        value.trim_end_matches('0').trim_end_matches('.')
    } else {
        value
    };
    let value = value.trim_start_matches('0');
    if value.is_empty() { "0" } else { value }
}

fn key(t: &Trade) -> Result<Key> {
    ensure!(t.id != TradeId::Absent, "Missing trade identity");
    let mut k = [0; 32];
    let mut sha = Sha256::new();
    serde_json::to_writer(&mut sha, &t.id)?;
    k[..16].copy_from_slice(&sha.finalize_reset()[..16]);
    serde_json::to_writer(
        &mut sha,
        &(
            t.trade_ms,
            decimal(&t.price),
            decimal(&t.quantity),
            &t.quantity_unit,
            t.buyer_maker,
            t.first_id,
            t.last_id,
        ),
    )?;
    k[16..].copy_from_slice(&sha.finalize()[..16]);
    Ok(k)
}

struct Run {
    offset: u64,
    end: u64,
    buf: Box<[u8]>,
    pos: usize,
}
impl Run {
    fn next(&mut self, file: &File) -> Result<Option<Key>> {
        if self.offset == self.end {
            return Ok(None);
        }
        if self.pos == self.buf.len() {
            let n = self.buf.len().min((self.end - self.offset) as usize);
            read_at(file, self.offset, &mut self.buf[..n])?;
            self.pos = 0;
        }
        let mut row = [0; 32];
        row.copy_from_slice(&self.buf[self.pos..self.pos + 32]);
        self.pos += 32;
        self.offset += 32;
        Ok(Some(row))
    }
}

struct Work<'a> {
    app: &'a App,
    cpu: CpuBudget,
    disk: Reservation,
    job: &'a Job,
}
impl Work<'_> {
    fn pace(&mut self) -> Result<()> {
        self.cpu.pace();
        ensure!(!self.cpu.cancelled(), "Archive check cancelled");
        Ok(())
    }

    fn sort(&mut self, keys: &mut [Key], descending: bool) -> Result<()> {
        sort_keys(keys, descending, &mut || {
            self.pace()?;
            Ok(self.job.resources.limits().level)
        })
    }
}

// Keep the spill layout, merge fan-in and memory cap independent of load.
// A linear in-place partition orders the two halves relative to each other,
// so smaller sorts can yield independently without a separate merge buffer.
fn sort_keys(
    keys: &mut [Key],
    descending: bool,
    checkpoint: &mut impl FnMut() -> Result<u8>,
) -> Result<()> {
    let limit = match checkpoint()? {
        0 => 16_384,
        1 => 8_192,
        _ => 4_096,
    };
    let order = |a: &Key, b: &Key| if descending { b.cmp(a) } else { a.cmp(b) };
    if keys.len() <= limit {
        keys.sort_unstable_by(order);
        return Ok(());
    }
    let (left, _, right) = keys.select_nth_unstable_by(keys.len() / 2, order);
    sort_keys(left, descending, checkpoint)?;
    sort_keys(right, descending, checkpoint)
}

#[derive(Default)]
struct Rows {
    memory: Vec<Key>,
    file: Option<File>,
    runs: Vec<Run>,
    heap: BinaryHeap<Reverse<(Key, usize)>>,
    count: u64,
}

impl Rows {
    fn add(&mut self, work: &mut Work<'_>, row: &Trade) -> Result<()> {
        ensure!(self.count < MAX_ROWS, Limit::Rows);
        if self.memory.len() == RUN {
            self.spill(work)?;
        }
        self.memory.push(key(row)?);
        self.count += 1;
        if self.count.is_multiple_of(256) {
            work.pace()?;
        }
        Ok(())
    }

    fn spill(&mut self, work: &mut Work<'_>) -> Result<()> {
        ensure!(self.runs.len() < MAX_RUNS, Limit::Rows);
        let n = self.memory.len() as u64 * 32;
        let mut claim = work
            .app
            .engine
            .history_write(&work.app.host.borrow(), n)
            .context("Disk reserve reached")?;
        work.disk
            .grow(n)
            .map_err(|_| anyhow::anyhow!("History scratch limit reached"))?;
        if self.file.is_none() {
            self.file = Some(tempfile::tempfile_in(&work.app.history.root)?);
        }
        let file = self.file.as_mut().unwrap();
        work.sort(&mut self.memory, false)?;
        let offset = self.runs.last().map_or(0, |r| r.end);
        for block in self.memory.as_flattened().chunks(64 * 1024) {
            work.pace()?;
            file.write_all(block)?;
            claim.complete(block.len() as u64);
        }
        self.runs.push(Run {
            offset,
            end: offset + n,
            buf: Box::default(),
            pos: 0,
        });
        self.memory.clear();
        Ok(())
    }

    fn finish(&mut self, work: &mut Work<'_>) -> Result<()> {
        if self.runs.is_empty() {
            work.sort(&mut self.memory, true)?;
        } else {
            if !self.memory.is_empty() {
                self.spill(work)?;
            }
            self.memory = Vec::new();
            let page = page_bytes(self.runs.len());
            let file = self.file.as_ref().unwrap();
            for (i, run) in self.runs.iter_mut().enumerate() {
                if i.is_multiple_of(16) {
                    work.pace()?;
                }
                run.buf = vec![0; page].into_boxed_slice();
                run.pos = page;
                if let Some(k) = run.next(file)? {
                    self.heap.push(Reverse((k, i)));
                }
            }
        }
        work.pace()
    }
    fn next(&mut self) -> Result<Option<Key>> {
        let Some(Reverse((k, i))) = self.heap.pop() else {
            return Ok(self.memory.pop());
        };
        if let Some(next) = self.runs[i].next(self.file.as_ref().unwrap())? {
            self.heap.push(Reverse((next, i)));
        }
        Ok(Some(k))
    }
}

// The job file is shared with downloads. Positional reads preserve their
// cursors and validate every committed compressed block before acceptance.
struct Source<'a> {
    file: &'a File,
    offset: u64,
    remaining: &'a [DigestBlock],
    hash: Sha256,
    damaged: bool,
    partial: bool,
}
impl Source<'_> {
    // Decoding a corrupt gzip member may fail before the reader reaches
    // its digest boundary. Finish hashing that block alone, with pacing.
    fn verify_pending(&mut self, work: &mut Work<'_>) -> Result<()> {
        if self.partial && !self.damaged {
            let end = self.remaining[0].end;
            let mut buf = [0; 64 * 1024];
            while self.offset < end {
                work.pace()?;
                let n = (end - self.offset).min(buf.len() as u64) as usize;
                self.read_exact(&mut buf[..n])?;
            }
        }
        Ok(())
    }
}

impl Read for Source<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let Some(block) = self.remaining.first() else {
            return Ok(0);
        };
        let n = (block.end - self.offset).min(buf.len() as u64) as usize;
        if let Err(error) = read_at(self.file, self.offset, &mut buf[..n]) {
            self.damaged = error.kind() == io::ErrorKind::UnexpectedEof;
            self.partial = false;
            return Err(error);
        }
        self.hash.update(&buf[..n]);
        self.offset += n as u64;
        self.partial = self.offset < block.end;
        if self.offset == block.end {
            if self.hash.finalize_reset()[..] != block.sha256 {
                self.damaged = true;
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "History export digest mismatch",
                ));
            }
            self.remaining = &self.remaining[1..];
        }
        Ok(n)
    }
}

fn reference(file: &Arc<Artifact>, range: &Range<u64>, work: &mut Work<'_>) -> Result<Rows> {
    ensure!(
        file.coverage.is_none()
            && file.length > 0
            && DigestBlock::complete(&file.integrity, file.length),
        "Missing History verification data"
    );
    let mut source = Source {
        file: &file.file,
        offset: 0,
        remaining: &file.integrity,
        hash: Sha256::new(),
        damaged: false,
        partial: false,
    };
    let result = decode(&mut source, range, work);
    if source.damaged {
        // Invalidate by Arc identity. A paused or rebuilt job with the same
        // ID, a transient read error or a parse failure must not be evicted.
        work.app.history.invalidate(file);
    }
    let mut rows = result?;
    ensure!(
        source.remaining.is_empty() && rows.count == file.summary.rows && rows.count > 0,
        "Incomplete History file"
    );
    rows.finish(work)?;
    Ok(rows)
}

fn decode(source: &mut Source<'_>, range: &Range<u64>, work: &mut Work<'_>) -> Result<Rows> {
    let mut input = BufReader::new(MultiGzDecoder::new(&mut *source));
    let mut line = Vec::new();
    let mut rows = Rows::default();
    loop {
        match read_trade(&mut input, &mut line, range) {
            Ok(Some(trade)) => rows.add(work, &trade)?,
            Ok(None) => return Ok(rows),
            Err(error) => {
                drop(input);
                source.verify_pending(work)?;
                return Err(error);
            }
        }
    }
}

fn read_trade(
    input: &mut impl BufRead,
    line: &mut Vec<u8>,
    range: &Range<u64>,
) -> Result<Option<Trade>> {
    line.clear();
    let n = input.take(MAX_ROW as u64 + 1).read_until(b'\n', line)?;
    if n == 0 {
        return Ok(None);
    }
    ensure!(
        n <= MAX_ROW && line.ends_with(b"\n"),
        "Invalid History trade"
    );
    let t: Trade = serde_json::from_slice(line)?;
    ensure!(
        range.contains(&t.trade_ms),
        "History record outside requested period"
    );
    Ok(Some(t))
}

#[derive(Serialize, Default, Debug)]
pub(super) struct Counts {
    pub local_rows: u64,
    pub archive_rows: u64,
    pub matched: u64,
    pub missing: u64,
    pub extra: u64,
    pub changed: u64,
    pub recovered: u64,
    pub duplicate_ids: u64,
}
impl Counts {
    pub(super) fn outcome(&self) -> &'static str {
        if self.duplicate_ids > 0 {
            "unverifiable"
        } else if self.missing + self.extra + self.changed > 0 {
            "incomplete"
        } else if self.recovered > 0 {
            "repaired"
        } else {
            "verified"
        }
    }
}

fn advance(rows: &mut Rows, prev: Key, dup: &mut u64) -> Result<Option<Key>> {
    let next = rows.next()?;
    if next.is_some_and(|k| k[..16] == prev[..16]) {
        *dup += 1;
    }
    Ok(next)
}
fn diff(
    mut local: Rows,
    mut source: Rows,
    recovered: u64,
    mut pace: impl FnMut() -> Result<()>,
) -> Result<Counts> {
    let mut r = Counts {
        local_rows: local.count,
        archive_rows: source.count,
        recovered,
        ..Default::default()
    };
    let (mut a, mut b) = (local.next()?, source.next()?);
    loop {
        if (r.matched + r.missing + r.extra + r.changed).is_multiple_of(256) {
            pace()?;
        }
        match (a, b) {
            (None, None) => break,
            (Some(x), Some(y)) if x[..16] == y[..16] => {
                if x == y {
                    r.matched += 1;
                } else {
                    r.changed += 1;
                }
                a = advance(&mut local, x, &mut r.duplicate_ids)?;
                b = advance(&mut source, y, &mut r.duplicate_ids)?;
            }
            (Some(x), _) if b.is_none_or(|y| x < y) => {
                r.extra += 1;
                a = advance(&mut local, x, &mut r.duplicate_ids)?;
            }
            (_, Some(y)) => {
                r.missing += 1;
                b = advance(&mut source, y, &mut r.duplicate_ids)?;
            }
            _ => unreachable!(),
        }
    }
    Ok(r)
}

pub(super) fn compare(
    app: &App,
    job: &Job,
    file: &Arc<Artifact>,
    dir: &Path,
    windows: &[Snapshot],
    range: Range<u64>,
    cancel: CancellationToken,
) -> Result<Counts> {
    let mut work = Work {
        app,
        job,
        cpu: job.cpu_budget_with_cancel(cancel),
        disk: job.reserve(),
    };
    work.pace()?;
    let scratch = app.history.resources.scratch();
    let check = |local| capacity(local, file.summary.rows, file.length, scratch);
    check(super::known_rows(windows.iter(), &range))?;
    let mut local = Rows::default();
    let mut recovered = 0;
    for window in windows {
        work.pace()?;
        ensure!(window.sha256.is_some(), "Missing local archive digest");
        repair::scan_trades(dir, window, |i, t, _| {
            if range.contains(&t.trade_ms) {
                if local.memory.len() == RUN {
                    check(local.count + 1)?;
                }
                local.add(&mut work, &t)?;
                recovered += u64::from(t.recovered);
            } else if i.is_multiple_of(256) {
                work.pace()?;
            }
            Ok(())
        })?;
    }
    // The source-time bounds of some receipt windows only partially
    // overlap the selection. Account for the exact count after filtering.
    check(local.count)?;
    local.finish(&mut work)?;
    let source = reference(file, &range, &mut work)?;
    diff(local, source, recovered, || work.pace())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::recorded_trades;

    #[tokio::test]
    async fn removing_a_history_job_releases_a_comparison_held_by_pressure() -> Result<()> {
        use crate::api::history::queue::{
            Edit, Queue,
            tests::{finish_captured_trade, history_test_app},
        };
        use std::time::{Duration, Instant};
        use tokio::time::timeout;

        let dir = tempfile::tempdir()?;
        let q = Queue::open(dir.path())?;
        let app = history_test_app(dir.path(), q.clone()).await?;
        let (permit, _) = finish_captured_trade(&q);
        let job = permit.job.clone();
        let id = job.id.clone();
        drop(permit);
        let slot = q.audit.slot.clone().try_acquire_owned()?;
        q.resources.record_pressure(Instant::now(), 3);
        // Ensure that even a failing test can release its blocking thread.
        let _fallback = app.stop.clone().drop_guard();
        let worker = app.clone();
        let (start, entered) = tokio::sync::oneshot::channel();
        let mut task = tokio::task::spawn_blocking(move || -> Result<()> {
            let _slot = slot;
            let mut work = Work {
                app: &worker,
                job: &job,
                cpu: job.cpu_budget_with_cancel(worker.stop.clone()),
                disk: job.reserve(),
            };
            work.disk.grow(1024).unwrap();
            let _ = start.send(());
            work.pace()
        });
        entered.await?;
        assert!(
            timeout(Duration::from_millis(100), &mut task)
                .await
                .is_err()
        );
        q.edit(id, Edit::Remove).await.unwrap();
        let result = timeout(Duration::from_secs(2), task).await??;
        assert_eq!(result.unwrap_err().to_string(), "Archive check cancelled");
        assert!(!app.stop.is_cancelled());
        assert_eq!(q.resources.limits().level, 3);
        assert_eq!(q.audit.slot.available_permits(), 1);
        assert_eq!(
            q.resources.used.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        app.stop.cancel();
        app.engine.shutdown().await
    }

    #[test]
    fn adaptive_sort_preserves_order_and_duplicate_keys_and_checks_cancellation() -> Result<()> {
        let captures = recorded_trades()
            .iter()
            .map(key)
            .collect::<Result<Vec<_>>>()?;
        let keys = captures
            .iter()
            .copied()
            .cycle()
            .take(RUN)
            .collect::<Vec<_>>();
        let mut expected = keys.clone();
        expected.sort_unstable();
        for descending in [false, true] {
            if descending {
                expected.reverse();
            }
            let mut previous = 0;
            for level in 0..=2 {
                let mut copy = keys.clone();
                let mut checks = 0;
                sort_keys(&mut copy, descending, &mut || {
                    checks += 1;
                    Ok(level)
                })?;
                assert_eq!(copy, expected);
                assert!(checks > previous);
                previous = checks;
            }
        }
        let mut copy = keys;
        let mut checks = 0;
        let result = sort_keys(&mut copy, false, &mut || {
            checks += 1;
            ensure!(checks < 3, "Comparison stopped");
            Ok(0)
        });
        assert!(result.is_err());
        assert_eq!(checks, 3);
        Ok(())
    }

    #[test]
    fn dense_days_use_bounded_merge_pages_and_preflight_spill_space() {
        let dense = (RUN * 128 + 1) as u64;
        let needed = dense * 32 * 2 + 100;
        assert!(capacity(dense, dense, 100, needed).is_ok());
        assert!(matches!(
            capacity(dense, dense, 100, needed - 1),
            Err(Limit::Scratch)
        ));
        assert!(capacity(RUN as u64, RUN as u64, 100, 100).is_ok());
        assert!(capacity(MAX_ROWS, MAX_ROWS, 100, u64::MAX).is_ok());
        assert!(matches!(
            capacity(0, MAX_ROWS + 1, 100, u64::MAX),
            Err(Limit::Rows)
        ));
        assert!(matches!(
            capacity(MAX_ROWS + 1, 0, 100, u64::MAX),
            Err(Limit::Rows)
        ));
        for n in 1..=MAX_RUNS {
            let page = page_bytes(n);
            assert!(page * n <= MERGE_BYTES);
            assert!((1024..=PAGE).contains(&page));
            assert!(page.is_multiple_of(size_of::<Key>()));
        }
    }

    #[test]
    fn smallest_merge_page_stops_at_the_run_boundary() -> Result<()> {
        let keys = recorded_trades()
            .iter()
            .map(key)
            .collect::<Result<Vec<_>>>()?;
        let page = page_bytes(MAX_RUNS);
        let end = keys.len() - 1;
        assert!((end - 1) * size_of::<Key>() > page);
        let mut file = tempfile::tempfile()?;
        file.write_all(keys.as_flattened())?;
        // Neither neighboring run belongs to this cursor. Its final page
        // is shorter than its reusable buffer.
        let mut cursor = Run {
            offset: size_of::<Key>() as u64,
            end: (end * size_of::<Key>()) as u64,
            buf: vec![0; page].into_boxed_slice(),
            pos: page,
        };
        for &expected in &keys[1..end] {
            assert_eq!(cursor.next(&file)?, Some(expected));
        }
        assert!(cursor.next(&file)?.is_none());
        Ok(())
    }

    fn rows(mut keys: Vec<Key>) -> Rows {
        keys.sort_unstable_by(|a, b| b.cmp(a));
        Rows {
            count: keys.len() as u64,
            memory: keys,
            ..Default::default()
        }
    }
    #[test]
    fn compares_native_ids_independent_of_order_and_flags_collisions() -> Result<()> {
        let records = recorded_trades();
        let keys = records
            .iter()
            .take(4)
            .map(key)
            .collect::<Result<Vec<_>>>()?;
        let mut other = keys.clone();
        other.reverse();
        let report = diff(rows(other.clone()), rows(keys.clone()), 0, || Ok(()))?;
        assert_eq!((report.matched, report.outcome()), (4, "verified"));
        other.pop();
        let report = diff(rows(other.clone()), rows(keys.clone()), 0, || Ok(()))?;
        assert_eq!(
            (report.missing, report.extra, report.outcome()),
            (1, 0, "incomplete")
        );
        other.push(keys[3]);
        let report = diff(rows(keys.clone()), rows(other), 0, || Ok(()))?;
        assert_eq!(report.outcome(), "unverifiable");
        // Change a fingerprint, without constructing a market record.
        let mut changed = keys.clone();
        changed[1][31] ^= 1;
        let report = diff(rows(changed), rows(keys.clone()), 0, || Ok(()))?;
        assert_eq!((report.changed, report.matched), (1, 3));
        let report = diff(rows(keys.clone()), rows(keys), 1, || Ok(()))?;
        assert_eq!(report.outcome(), "repaired");
        assert_eq!(
            decimal(&records[0].price),
            decimal(records[0].price.trim_end_matches('0'))
        );
        Ok(())
    }

    #[tokio::test]
    async fn spilled_runs_agree_with_the_in_memory_comparison() -> Result<()> {
        use crate::api::history::queue::{
            Queue,
            tests::{history_test_app, submit},
        };
        use crate::exchange::archives::Priority;
        use std::time::Duration;
        let root = tempfile::tempdir()?;
        let mut app = history_test_app(root.path(), Queue::open(root.path())?).await?;
        app.host = crate::metrics::monitor(root.path().to_path_buf());
        tokio::time::timeout(Duration::from_secs(8), async {
            while app.host.borrow().history_free().is_none() {
                app.host.changed().await.unwrap();
            }
        })
        .await?;
        let worker = app.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let permit = submit(&worker.history, Priority::Low, false).unwrap();
            let job = &permit.job;
            let mut work = Work {
                app: &worker,
                job,
                cpu: job.cpu_budget_with_cancel(worker.stop.clone()),
                disk: job.reserve(),
            };
            let captures = recorded_trades();
            let mut spilled = Rows::default();
            for chunk in captures.chunks(9) {
                for t in chunk.iter().rev() {
                    spilled.add(&mut work, t)?;
                }
                spilled.spill(&mut work)?;
            }
            spilled.finish(&mut work)?;
            assert!(spilled.runs.len() > 1);
            let memory = rows(captures.iter().map(key).collect::<Result<_>>()?);
            let counts = diff(memory, spilled, 0, || Ok(()))?;
            assert_eq!(counts.matched, captures.len() as u64);
            assert_eq!(counts.outcome(), "verified");
            Ok(())
        })
        .await??;
        app.stop.cancel();
        app.engine.shutdown().await
    }

    #[test]
    fn rejects_changes_to_committed_export_bytes() -> Result<()> {
        let rows = recorded_trades();
        let bytes = serde_json::to_vec(&rows)?;
        let (a, b) = bytes.split_at(bytes.len() / 2);
        let mut file = tempfile::tempfile()?;
        file.write_all(&bytes)?;
        let mut blocks = [
            DigestBlock {
                end: a.len() as u64,
                sha256: Sha256::digest(a).into(),
            },
            DigestBlock {
                end: bytes.len() as u64,
                sha256: Sha256::digest(b).into(),
            },
        ];
        for valid in [true, false] {
            if !valid {
                blocks[1].sha256[0] ^= 1
            }
            let mut input = Source {
                file: &file,
                remaining: &blocks,
                hash: Sha256::new(),
                offset: 0,
                damaged: false,
                partial: false,
            };
            let mut output = Vec::new();
            assert_eq!(input.read_to_end(&mut output).is_ok(), valid);
            assert_eq!(input.damaged, !valid);
            if valid {
                assert_eq!(output, bytes);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_confirmed_export_corruption_invalidates_a_ready_artifact() -> Result<()> {
        use crate::{
            api::history::queue::{Queue, tests::history_test_app},
            exchange::archives::Request,
            model::now_ms,
        };
        use flate2::{Compression, write::GzEncoder};
        let rows = recorded_trades();
        let start = rows.iter().map(|t| t.trade_ms).min().unwrap();
        let end = rows.iter().map(|t| t.trade_ms).max().unwrap() + 1;
        let request: Request = serde_json::from_value(serde_json::json!({
            "exchange":"binance","market":"futures","symbol":"SOLUSDT","feed":"trades",
            "source":"archive","from_ms":start,"to_ms":end
        }))?;
        let plan = request.plan(now_ms())?;
        let mut gzip = GzEncoder::new(Vec::new(), Compression::none());
        for row in &rows {
            serde_json::to_writer(&mut gzip, row)?;
            gzip.write_all(b"\n")?;
        }
        let bytes = gzip.finish()?;
        let length = bytes.len() as u64;
        for truncate in [false, true] {
            let dir = tempfile::tempdir()?;
            let q = Queue::open(dir.path())?;
            let app = history_test_app(dir.path(), q.clone()).await?;
            let permit = q.submit(&plan, false).unwrap();
            let job = permit.job.clone();
            let path = q.path(&job.id);
            std::fs::write(&path, &bytes)?;
            job.storage.lock().unwrap().grow(length).unwrap();
            job.add_rows(rows.len() as u64);
            job.add_output(length);
            job.hash_output(&bytes);
            permit.finish(Ok(Arc::new(Artifact {
                file: File::open(&path)?,
                length,
                integrity: job.digest_blocks(length),
                filename: job.filename.clone(),
                coverage: job.coverage(),
                summary: job.summary(),
                _storage: job.storage.clone(),
            })));
            drop(permit);
            q.save().await.unwrap();
            let file = q.artifact(&job.id).unwrap();
            let mut work = Work {
                app: &app,
                job: &job,
                cpu: job.cpu_budget_with_cancel(app.stop.clone()),
                disk: job.reserve(),
            };
            assert_eq!(
                reference(&file, &(start..end), &mut work)?.count,
                rows.len() as u64
            );
            assert!(reference(&file, &(end..end + 1), &mut work).is_err());
            assert!(q.ready_archive(&plan).is_some());
            let mut bad = bytes.clone();
            if truncate {
                bad.pop();
            } else {
                // A bad gzip header can fail decoding before the full digest
                // block has been read.
                bad[0] ^= 1;
            }
            std::fs::write(path, bad)?;
            assert!(reference(&file, &(start..end), &mut work).is_err());
            assert!(q.ready_archive(&plan).is_none());
            assert_eq!(q.detail(&job.id).unwrap()["state"], "failed");
            app.stop.cancel();
            app.engine.shutdown().await?;
        }
        Ok(())
    }
}
