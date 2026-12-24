//! Isolate damaged published windows and corrupt startup journals.
//! Only the single-owner writer or startup recovery may move a directory.
use super::{
    CURRENT, IdPolicy, META, QUARANTINE, Recent, Snapshot, Store, TradeId, archive_path, packed,
    repair,
};
use anyhow::{Context, Result, ensure};
use flate2::bufread::GzDecoder;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    fs::{self, File},
    io::{self, BufReader, Read, Take, Write},
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Default, Serialize)]
pub(crate) struct Status {
    pub quarantined_windows: u64,
    pub quarantined_journals: u64,
    last_quarantined_start_ms: Option<u64>,
    last_reason: Option<&'static str>,
    last_verified_start_ms: Option<u64>,
    last_verified_at_ms: Option<u64>,
    verified_bytes: u64,
    verified_windows: u64,
    check_errors: u64,
    #[serde(skip)]
    pub(super) generation: u64,
    #[serde(skip)]
    last_journal_ms: Option<u64>,
}

const REASONS: [&str; 6] = [
    "metadata",
    "missing",
    "size",
    "sha256",
    "gzip",
    "trade_history",
];

fn invalid_data(error: &anyhow::Error) -> bool {
    !error.is::<tokio::task::JoinError>()
        && error.downcast_ref::<io::Error>().is_none_or(|e| {
            matches!(
                e.kind(),
                io::ErrorKind::InvalidData
                    | io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::InvalidInput
            )
        })
}

// Mutable archives can contain many pending reconnect boundaries. Allow
// a much larger index than the packed layout, but never allocate according
// to an unchecked metadata file length during startup or a background scan.
const MAX_SIDECAR_BYTES: u64 = 8 << 20;

// Keep the archive digest and metadata checksum in one atomic publication.
// Hash the exact JSON prefix, before adding the final checksum field. Old
// readers can still deserialize this object and ignore the additional key.
pub(super) fn sidecar(s: &mut super::SnapshotData, buf: &mut Vec<u8>) -> Result<()> {
    buf.clear();
    serde_json::to_writer(&mut *buf, s)?;
    ensure!(buf.pop() == Some(b'}'), "Expected snapshot object");
    let crc = crc32fast::hash(buf);
    write!(buf, ",\"metadata_crc32\":{crc}}}")?;
    ensure!(
        buf.len() as u64 <= MAX_SIDECAR_BYTES,
        "Oversized snapshot metadata"
    );
    s.metadata_crc32 = Some(crc);
    Ok(())
}

fn read_snapshot(dir: &Path, start: u64) -> Result<Snapshot> {
    let folder = dir.join(start.to_string());
    ensure!(
        fs::symlink_metadata(&folder)?.is_dir(),
        "Invalid snapshot folder"
    );
    if let Some(snapshot) = packed::load(&folder)? {
        return Ok(snapshot);
    }
    let path = folder.join(META);
    ensure!(
        fs::symlink_metadata(&path)?.is_file(),
        "Invalid snapshot metadata file"
    );
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    ensure!(
        (1..=MAX_SIDECAR_BYTES).contains(&len),
        "Invalid snapshot metadata size"
    );
    let mut bytes = vec![0; len as usize];
    file.read_exact(&mut bytes)?;
    ensure!(
        file.read(&mut [0])? == 0,
        "Snapshot metadata grew while reading"
    );
    let s: Snapshot = serde_json::from_slice(&bytes)?;
    if let Some(crc) = s.metadata_crc32 {
        let offset = bytes.iter().rposition(|&b| b == b',').unwrap_or(0);
        ensure!(
            bytes[offset..].starts_with(b",\"metadata_crc32\":")
                && crc32fast::hash(&bytes[..offset]) == crc,
            "Snapshot metadata CRC mismatch"
        );
    }
    Ok(s)
}

// The first few skipped IDs may precede the first actual fill. The inclusive
// span can be one larger than u64::MAX, so work with differences throughout.
pub(super) fn lower_bound(snapshot: &super::SnapshotData) -> Option<u64> {
    let first = snapshot.first_id.number()?;
    let last = snapshot.last_id.number()?;
    let inside = last
        .checked_sub(first)?
        .checked_sub(snapshot.rows.checked_sub(1)?)?;
    first.checked_sub(snapshot.gaps.checked_sub(inside)?)
}

pub(super) fn follows(snapshot: &Snapshot, previous: Option<&Snapshot>) -> bool {
    lower_bound(snapshot).is_some_and(|lower| {
        previous.is_none_or(|s| s.last_id.number().is_some_and(|last| last < lower))
    })
}

fn valid_ids(snapshot: &Snapshot, policy: IdPolicy) -> bool {
    match policy {
        IdPolicy::Sequential => lower_bound(snapshot).is_some(),
        IdPolicy::Opaque => {
            snapshot.gaps == 0
                && snapshot.first_id != TradeId::Absent
                && snapshot.last_id != TradeId::Absent
        }
        IdPolicy::Observation => snapshot.gaps == 0 && snapshot.recovered == 0,
    }
}

impl Status {
    // A bad legacy cursor must not cause all subsequent good windows to
    // be quarantined. Recheck the predecessor on a conflict before deciding.
    pub(super) fn check_sequence(
        &mut self,
        dir: &Path,
        list: &mut Vec<Snapshot>,
        next: &Snapshot,
    ) -> Result<bool> {
        if !follows(next, list.last()) {
            self.sequential_tail(dir, list)?;
            if !follows(next, list.last()) {
                self.isolate(dir, next.start_ms, "metadata")?;
                return Ok(false);
            }
        }
        Ok(true)
    }

    // A legacy JSON tail can contain a plausible but wrong last ID even
    // when the gzip SHA-256 is correct. Validate the cursor before replay,
    // or a valid first journal row could look like a duplicate. Walk back
    // only if a candidate is corrupt. An I/O failure leaves both intact.
    pub(super) fn sequential_tail(&mut self, dir: &Path, list: &mut Vec<Snapshot>) -> Result<()> {
        while let Some(last) = list.last().filter(|s| !s.checked_metadata()) {
            let mut processed = 0;
            let result = repair::scan_trades(dir, last, |_, _, line| {
                processed += line.len();
                if processed >= 1 << 20 {
                    crate::watchdog::restore_progress();
                    processed = 0;
                }
                Ok(())
            });
            match result {
                Ok(_) => break,
                Err(e) if invalid_data(&e) => {
                    tracing::warn!(%e, start_ms = last.start_ms, "Invalid legacy trade cursor");
                    self.isolate(dir, last.start_ms, "trade_history")?;
                    list.pop();
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub(super) fn restore(dir: &Path) -> Result<Self> {
        let mut status = Self::default();
        let folder = dir.join(QUARANTINE);
        if folder.try_exists()? {
            ensure!(
                fs::symlink_metadata(&folder)?.is_dir(),
                "Invalid quarantine folder"
            );
            for entry in fs::read_dir(folder)? {
                let name = entry?.file_name();
                let parts = name.to_string_lossy();
                let Some((start, rest)) = parts.split_once('-') else {
                    continue;
                };
                let Some((reason, tail)) = rest.split_once('-') else {
                    continue;
                };
                let Ok(stamp) = start.parse() else {
                    continue;
                };
                if reason == "journal"
                    && let Some((window, _)) = tail.split_once('-')
                {
                    status.note_journal(stamp, window.parse().ok());
                } else if let Some(reason) = REASONS.iter().find(|r| **r == reason) {
                    status.note(stamp, reason);
                }
            }
        }
        Ok(status)
    }

    fn note(&mut self, start: u64, reason: &'static str) {
        self.quarantined_windows += 1;
        if self
            .last_quarantined_start_ms
            .is_none_or(|last| last <= start)
            && self.last_journal_ms.is_none_or(|detected| detected < start)
        {
            self.last_quarantined_start_ms = Some(start);
            self.last_reason = Some(reason);
        }
    }

    fn note_journal(&mut self, detected: u64, start: Option<u64>) {
        self.quarantined_windows += 1;
        self.quarantined_journals += 1;
        if self.last_journal_ms.is_none_or(|last| last <= detected) {
            self.last_journal_ms = Some(detected);
            if self
                .last_quarantined_start_ms
                .is_none_or(|last| last <= detected)
            {
                self.last_quarantined_start_ms = start;
                self.last_reason = Some("journal");
            }
        }
    }

    pub(super) fn journal_interrupted(&self, latest: Option<&Snapshot>) -> bool {
        self.last_journal_ms
            .is_some_and(|ms| latest.is_none_or(|s| ms >= s.end_ms))
    }

    fn folder(dir: &Path) -> Result<PathBuf> {
        let folder = dir.join(QUARANTINE);
        fs::create_dir_all(&folder)?;
        ensure!(
            fs::symlink_metadata(&folder)?.is_dir(),
            "Invalid quarantine folder"
        );
        Ok(folder)
    }

    pub(super) fn isolate_journal(
        &mut self,
        dir: &Path,
        detected: u64,
        start: Option<u64>,
    ) -> Result<()> {
        let folder = Self::folder(dir)?;
        // The first block may be unreadable. Persist detection time separately
        // so an unknown window start remains null after a second restart.
        let window = start.map_or_else(|| "unknown".to_owned(), |s| s.to_string());
        let dst = folder.join(format!(
            "{detected}-journal-{window}-{:032x}",
            rand::random::<u128>()
        ));
        fs::rename(dir.join(CURRENT), dst)?;
        File::open(&folder)?.sync_all()?;
        File::open(dir)?.sync_all()?;
        self.note_journal(detected, start);
        Ok(())
    }

    fn isolate(&mut self, dir: &Path, start: u64, reason: &'static str) -> Result<()> {
        let folder = Self::folder(dir)?;
        let dst = folder.join(format!("{start}-{reason}-{:032x}", rand::random::<u128>()));
        let src = dir.join(start.to_string());
        match fs::rename(&src, &dst) {
            Ok(()) => {}
            // Record a vanished window even if no evidence is left to move.
            Err(e) if e.kind() == io::ErrorKind::NotFound => fs::create_dir(&dst)?,
            Err(e) => return Err(e.into()),
        }
        tracing::error!(window = %src.display(), reason, "Quarantined published window");
        File::open(&folder)?.sync_all()?;
        File::open(dir)?.sync_all()?;
        self.note(start, reason);
        Ok(())
    }

    pub(super) fn load(
        &mut self,
        dir: &Path,
        start: u64,
        config: &crate::model::Subscription,
        policy: IdPolicy,
        now_ms: u64,
    ) -> Result<Option<Snapshot>> {
        let interval = config.interval_ms();
        let reason = match read_snapshot(dir, start) {
            Ok(s)
                if s.start_ms != start
                    || !start.is_multiple_of(interval)
                    || s.end_ms.checked_sub(start) != Some(interval)
                    || s.rows == 0
                    || s.bytes == 0
                    || !s.valid_index()
                    || (s.book_freshness.is_some()
                        && crate::model::book_freshness::Limits::for_stream(config).is_none())
                    || s.recovered >= s.rows
                    || !valid_ids(&s, policy) =>
            {
                "metadata"
            }
            Ok(mut s) => {
                // packed::load already checked the complete footer.
                if !s.packed {
                    let problem = match fs::symlink_metadata(archive_path(dir, &s)) {
                        Ok(m) if m.is_file() && m.len() == s.bytes => None,
                        Ok(_) => Some("size"),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => Some("missing"),
                        Err(e) => return Err(e.into()),
                    };
                    if let Some(reason) = problem {
                        self.isolate(dir, start, reason)?;
                        return Ok(None);
                    }
                }
                match super::candles::restore(dir, &mut s, config, now_ms) {
                    Ok(()) => return Ok(Some(s)),
                    Err(error) if invalid_data(&error) => {
                        tracing::warn!(%error, start_ms=start, "Invalid Kline archive");
                        "metadata"
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(e) if invalid_data(&e) => "metadata",
            Err(e)
                if e.downcast_ref::<io::Error>()
                    .is_some_and(|io| io.kind() == io::ErrorKind::NotFound) =>
            {
                "missing"
            }
            Err(e) => return Err(e),
        };
        self.isolate(dir, start, reason)?;
        Ok(None)
    }

    pub(super) fn clear_generation(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.last_verified_start_ms = None;
        self.last_verified_at_ms = None;
    }
}

impl Store {
    pub(super) fn restore_opaque_tail(&mut self) -> Result<()> {
        // Restore the bounded window before journal replay, including for
        // feeds without REST history. A damaged cache is never evidence of
        // a damaged archive. Validate the member before using rebuilt keys.
        while let Some(last) = self.snapshots.last_mut() {
            if last.checked_metadata()
                && (!self.history || last.last_trade_ms.is_some())
                && let Some(mut recent) = super::recent::load(&self.dir, &self.stream, last)
            {
                // The tail may still match after an earlier archive was
                // quarantined or expired. Drop keys owned by missing windows.
                recent.retain(|start| {
                    self.snapshots
                        .binary_search_by_key(&start, |s| s.start_ms)
                        .is_ok()
                });
                self.recent = Some(recent);
                break;
            }
            let mut recent = Recent::default();
            let mut end = None;
            let mut processed = 0;
            let result = repair::scan_trades(&self.dir, last, |_, trade, line| {
                end = Some(trade.trade_ms);
                recent.insert(trade.key(), last.start_ms);
                processed += line.len();
                if processed >= 1 << 20 {
                    crate::watchdog::restore_progress();
                    processed = 0;
                }
                Ok(())
            });
            match result {
                Ok(_) => {
                    if self.history {
                        last.last_trade_ms = end;
                    }
                    recent.cache(&self.dir, &self.stream, last);
                    self.recent = Some(recent);
                    break;
                }
                Err(e) if invalid_data(&e) => {
                    self.integrity
                        .isolate(&self.dir, last.start_ms, "trade_history")?;
                    self.snapshots.pop();
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    // Re-check identity on the writer after any concurrent repair, clear or
    // retention pass. A stale check must not withdraw the replacement archive.
    pub(crate) fn checked(&mut self, report: Report) -> Option<u64> {
        let target = report.target;
        if target.generation != self.integrity.generation {
            return None;
        }
        let i = self
            .snapshots
            .binary_search_by_key(&target.start, |s| s.start_ms)
            .ok()?;
        if !target.matches(&self.snapshots[i]) {
            return None;
        }
        match report.outcome {
            Ok(None) => {
                self.integrity.verified_windows += 1;
                self.integrity.verified_bytes = self
                    .integrity
                    .verified_bytes
                    .saturating_add(target.snapshot.bytes);
                self.integrity.last_verified_start_ms = Some(target.start);
                self.integrity.last_verified_at_ms = Some(crate::model::now_ms());
            }
            Ok(Some(reason)) => {
                // Even a read-only disk must not leave a known bad archive in the manifest.
                self.snapshots.remove(i);
                self.numeric_stages.remove(&target.start);
                if let Err(error) = self.integrity.isolate(&self.dir, target.start, reason) {
                    self.integrity.note(target.start, reason);
                    self.integrity.check_errors += 1;
                    tracing::error!(%error, start_ms=target.start, "Window withdrawn but quarantine failed");
                }
                self.recovery_watch = None;
                if let Some(recent) = &mut self.recent {
                    recent.retain(|start| start != target.start);
                    if let Some(last) = self.snapshots.last() {
                        recent.cache(&self.dir, &self.stream, last);
                    } else {
                        super::recent::discard(&self.dir);
                    }
                }
                if i == self.snapshots.len() && self.active.is_none() {
                    // A withdrawn tail no longer proves continuity. Anchor the
                    // next gap to the last retained ID, without rolling back
                    // the receipt-time floor or inventing a starting ID.
                    if self.policy == IdPolicy::Sequential {
                        self.last_id = self.snapshots.last().and_then(|s| s.last_id.number());
                    } else if self.history {
                        // A pending reconnect can still refer to the withdrawn
                        // tail. Discard its keys before admitting a replay.
                        // A legacy predecessor without a time stays unknown.
                        self.interrupt();
                        if let (Some(recent), Some(anchor), Some(last)) =
                            (&mut self.recent, &self.resume, self.snapshots.last())
                        {
                            recent.insert(anchor.clone(), last.start_ms);
                        }
                    }
                    self.mark_partial();
                }
                return Some(target.start);
            }
            Err(error) => {
                self.integrity.check_errors += 1;
                tracing::warn!(%error, start_ms=target.start, "Cannot verify published window");
            }
        }
        None
    }
}

// Keep only window keys here. The current revision is pinned just before
// reading and its identity is checked again by the writer on completion.
#[derive(Default)]
pub(crate) struct Sweep {
    pending: VecDeque<u64>,
    before: Option<u64>,
    next_pass: Option<Instant>,
    prefer_background: bool,
    deferred: u64,
}

impl Sweep {
    const LIMIT: usize = 64;

    pub fn changed(&mut self, start: u64) {
        if self.pending.contains(&start) {
            return;
        }
        if self.pending.len() == Self::LIMIT {
            // The regular sweep still covers this key.
            self.pending.pop_front();
            self.deferred += 1;
        }
        self.pending.push_back(start);
    }

    pub fn backlog(&self) -> (usize, u64) {
        (self.pending.len(), self.deferred)
    }

    pub fn next(&mut self, snapshots: &[Snapshot], status: Status, now: Instant) -> Option<Target> {
        if snapshots.is_empty() {
            self.pending.clear();
            self.before = None;
            self.next_pass = None;
            return None;
        }
        let end = self.before.map_or(0, |before| {
            snapshots.partition_point(|s| s.start_ms < before)
        });
        let normal = if end > 0 {
            snapshots.get(end - 1)
        } else if self.next_pass.is_none_or(|at| now >= at) {
            self.before = None;
            snapshots.last()
        } else {
            self.before = None;
            None
        };
        // Alternate urgent and regular work. A continuous series of
        // repairs must never starve verification of older retained files.
        if normal.is_none() || !self.prefer_background {
            while let Some(start) = self.pending.pop_front() {
                if normal.is_some_and(|s| s.start_ms == start) {
                    break;
                }
                if let Ok(i) = snapshots.binary_search_by_key(&start, |s| s.start_ms) {
                    self.prefer_background = true;
                    return Some(Target::new(&snapshots[i], status));
                }
            }
        }
        self.prefer_background = false;
        let snapshot = normal?;
        if self.before.is_none() {
            self.next_pass = Some(now + Duration::from_secs(60));
        }
        self.before = Some(snapshot.start_ms);
        self.pending.retain(|start| *start != snapshot.start_ms);
        Some(Target::new(snapshot, status))
    }
}

#[derive(Clone)]
pub(crate) struct Target {
    generation: u64,
    pub start: u64,
    // Snapshot is an Arc. Pin the revision without copying IDs and hashes
    // under the cache lock for each background check.
    snapshot: Snapshot,
}

pub(crate) struct Report {
    target: Target,
    outcome: Result<Option<&'static str>>,
}

impl Report {
    /// A successful verification only needs an identity check and counters
    /// on the owning writer. A failed check may require a directory rename.
    pub(crate) fn verified(&self) -> bool {
        matches!(self.outcome, Ok(None))
    }
}

enum Input {
    Hashed(Take<File>, Sha256),
    Legacy(Box<GzDecoder<BufReader<Take<File>>>>),
}

const CHUNK: u64 = 1 << 20;

// Reserve a place before taking the I/O permit. Even cancelled tasks
// reserve at most one chunk each. No semaphore or lock spans a timer.
#[derive(Default)]
struct ReadBudget(Option<Instant>);

impl ReadBudget {
    fn reserve(&mut self, now: Instant, bytes: u64) -> Instant {
        let at = self.0.unwrap_or(now).max(now);
        let cost = Duration::from_nanos(bytes * 1_000_000_000 / (16 * CHUNK));
        self.0 = Some(at + cost.max(Duration::from_micros(15_625)));
        at
    }
}

impl Input {
    fn read_chunk(mut self, mut left: u64) -> io::Result<(Self, bool)> {
        let mut buf = [0u8; 64 * 1024];
        while left > 0 {
            let len = buf.len().min(left as usize);
            let n = match &mut self {
                Self::Hashed(file, hash) => {
                    let n = file.read(&mut buf[..len])?;
                    hash.update(&buf[..n]);
                    n
                }
                Self::Legacy(gzip) => gzip.read(&mut buf[..len])?,
            };
            if n == 0 {
                return Ok((self, true));
            }
            left -= n as u64;
        }
        let complete = matches!(&self, Self::Hashed(file, _) if file.limit() == 0);
        Ok((self, complete))
    }
}

#[derive(Debug)]
struct MetadataCheck;

impl std::fmt::Display for MetadataCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Could not verify snapshot metadata")
    }
}

impl Target {
    pub fn new(s: &Snapshot, status: Status) -> Self {
        Self {
            generation: status.generation,
            start: s.start_ms,
            snapshot: s.clone(),
        }
    }

    fn matches(&self, s: &Snapshot) -> bool {
        // Legacy sidecars lack a checksum. Compare stable cursor and source
        // fields explicitly. Late markers and rebuilt candle bitmaps can
        // legitimately change the in-memory view of the same archive.
        let old = &self.snapshot;
        self.start == s.start_ms
            && old.end_ms == s.end_ms
            && old.recovered == s.recovered
            && old.sha256 == s.sha256
            && old.bytes == s.bytes
            && old.packed == s.packed
            && old.metadata_crc32 == s.metadata_crc32
            && old.first_id == s.first_id
            && old.last_id == s.last_id
            && old.rows == s.rows
            && old.gaps == s.gaps
            && old.source_rows == s.source_rows
            && old.source_min_ms == s.source_min_ms
            && old.source_max_ms == s.source_max_ms
            && old.book_freshness == s.book_freshness
    }

    fn open(&self, dir: &Path) -> Result<Input> {
        let snapshot = read_snapshot(dir, self.start)
            .and_then(|s| {
                ensure!(self.matches(&s), "Changed snapshot metadata");
                Ok(s)
            })
            .context(MetadataCheck)?;
        let path = archive_path(dir, &snapshot);
        let info = fs::symlink_metadata(&path)?;
        ensure!(
            info.is_file() && snapshot.valid_archive_size(info.len()),
            "Invalid gzip file"
        );
        let file = File::open(path)?;
        let reader = file.take(self.snapshot.bytes);
        Ok(if self.snapshot.sha256.is_some() {
            Input::Hashed(reader, Sha256::new())
        } else {
            Input::Legacy(Box::new(GzDecoder::new(BufReader::new(reader))))
        })
    }

    // Globally serialize at most 1 MiB per turn. Charge compressed bytes
    // for SHA and decoded bytes for legacy gzip. The first legacy read is
    // smaller because its expanded length is unknown.
    async fn scan(&self, dir: &Path, progress: impl Fn()) -> Result<Option<&'static str>> {
        static DISK: Semaphore = Semaphore::const_new(1);
        static BUDGET: Mutex<ReadBudget> = Mutex::new(ReadBudget(None));
        let mut input = None;
        let mut first = Some((self.clone(), dir.to_owned()));
        loop {
            let bytes = match &input {
                Some(Input::Hashed(file, _)) => file.limit().min(CHUNK),
                Some(Input::Legacy(_)) => CHUNK,
                None if self.snapshot.sha256.is_some() => self.snapshot.bytes.min(CHUNK),
                None => CHUNK / 4,
            };
            let at = BUDGET.lock().unwrap().reserve(Instant::now(), bytes);
            if at > Instant::now() {
                tokio::time::sleep_until(at.into()).await;
            }
            let slot = DISK.acquire().await?;
            let open = first.take();
            let (next, complete) = tokio::task::spawn_blocking(move || {
                let _slot = slot;
                let reader = match open {
                    Some((target, dir)) => target.open(&dir)?,
                    None => input.expect("opened verification reader"),
                };
                Ok::<_, anyhow::Error>(reader.read_chunk(bytes)?)
            })
            .await??;
            progress();
            if complete {
                return match next {
                    Input::Hashed(reader, hash) => {
                        let digest = format!("{:x}", hash.finalize());
                        Ok(
                            (reader.limit() != 0 || self.snapshot.sha256.as_ref() != Some(&digest))
                                .then_some("sha256"),
                        )
                    }
                    Input::Legacy(gzip) => {
                        let reader = gzip.into_inner();
                        Ok(
                            (!reader.buffer().is_empty() || reader.into_inner().limit() != 0)
                                .then_some("gzip"),
                        )
                    }
                };
            }
            input = Some(next);
        }
    }

    #[cfg(test)]
    pub async fn check(self, dir: &Path) -> Report {
        self.check_with_progress(dir, || {}).await
    }

    pub async fn check_with_progress(self, dir: &Path, progress: impl Fn()) -> Report {
        let outcome = match self.scan(dir, progress).await {
            Err(error) if error.is::<MetadataCheck>() && invalid_data(&error) => {
                Ok(Some("metadata"))
            }
            Err(error) if invalid_data(&error) => Ok(Some(if self.snapshot.sha256.is_some() {
                "sha256"
            } else {
                "gzip"
            })),
            Err(error)
                if error
                    .downcast_ref::<io::Error>()
                    .is_some_and(|io| io.kind() == io::ErrorKind::NotFound) =>
            {
                Ok(Some("missing"))
            }
            other => other,
        };
        Report {
            target: self,
            outcome,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_sidecar_is_rejected_before_json_parsing() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let start = crate::exchange::recorded_trades()[0].received_ms;
        let folder = dir.path().join(start.to_string());
        fs::create_dir(&folder)?;
        File::create(folder.join(META))?.set_len(MAX_SIDECAR_BYTES + 1)?;
        let error = read_snapshot(dir.path(), start).unwrap_err();
        assert_eq!(error.to_string(), "Invalid snapshot metadata size");
        assert!(invalid_data(&error));
        Ok(())
    }

    #[test]
    fn chunked_hash_stops_at_the_published_gzip_boundary() -> Result<()> {
        use flate2::{Compression, write::GzEncoder};
        let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
        gzip.write_all(include_bytes!("../../tests/data/futures-trades.json"))?;
        let archive = gzip.finish()?;
        let mut file = tempfile::NamedTempFile::new()?;
        file.write_all(&archive)?;
        // A packed file contains metadata outside the member. The digest
        // must cover only the compressed bytes listed in the manifest.
        file.write_all(&archive.len().to_le_bytes())?;
        let len = archive.len() as u64;
        let input = Input::Hashed(file.reopen()?.take(len), Sha256::new());
        let (input, complete) = input.read_chunk(len / 2)?;
        assert!(!complete);
        let (input, complete) = input.read_chunk(len - len / 2)?;
        assert!(complete);
        let Input::Hashed(reader, hash) = input else {
            unreachable!()
        };
        assert_eq!(reader.limit(), 0);
        assert_eq!(hash.finalize(), Sha256::digest(&archive));
        Ok(())
    }

    #[test]
    fn read_budget_bounds_small_files_and_full_chunks_across_streams() {
        let mut budget = ReadBudget::default();
        let now = Instant::now();
        for i in 0..64 {
            assert_eq!(
                budget.reserve(now, 1),
                now + Duration::from_micros(i * 15_625)
            );
        }
        let second = now + Duration::from_secs(1);
        for i in 0..16 {
            assert_eq!(
                budget.reserve(now, CHUNK),
                second + Duration::from_micros(i * 62_500)
            );
        }
        let idle = now + Duration::from_secs(5);
        assert_eq!(budget.reserve(idle, CHUNK / 2), idle);
        assert_eq!(
            budget.reserve(idle, 1),
            idle + Duration::from_micros(31_250)
        );
    }

    #[test]
    fn verification_queue_is_bounded_and_drops_expired_keys() {
        let mut sweep = Sweep::default();
        for key in 0..Sweep::LIMIT + 3 {
            sweep.changed(key as u64);
        }
        assert_eq!(sweep.backlog(), (Sweep::LIMIT, 3));
        assert!(sweep.next(&[], Status::default(), Instant::now()).is_none());
        assert_eq!(sweep.backlog(), (0, 3));
    }
}
