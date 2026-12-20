//! Single-owner disk store. Run on a dedicated writer thread, never a socket task.
//! After any I/O error the owner must discard the store and reopen from disk.

mod activity;
pub(crate) mod integrity;
mod journal;
mod packed;
pub(crate) mod reconcile;
pub(crate) mod repair;
pub(crate) mod staged;

use std::{
    borrow::Cow,
    collections::HashSet,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    time::Instant,
};

pub(crate) use activity::Activity;
use activity::{Archive, Totals};
use anyhow::{Context, Result, ensure};
use flate2::{Compression, write::GzEncoder};
pub(crate) use journal::OpenTrades;

use crate::model::{
    Feed, IdPolicy, Interruption, Record, Snapshot, Subscription, Trade, TradeId, TradeKey,
};

const CURRENT: &str = "current";
const RETIRED: &str = ".retired";
pub(crate) const QUARANTINE: &str = ".quarantine";
const JOURNAL: &str = "trades.atj";
const LEGACY_JOURNAL: &str = "trades.jsonl";
const BATCH: usize = 8 * 1024;
const MAX_BATCH: usize = 64 * 1024;
const ACTIVE_RANGES: usize = 64;
const ARCHIVE: &str = "trades.jsonl.gz";
const REPLAY_ARCHIVE: &str = ".replaying.gz";
const LATE: &str = ".late";
const META: &str = "snapshot.json";
// A complete 500-level replacement can evict 1000 prices and add 1000
// [price, quantity] pairs. This stays below the live ring's single-frame limit.
pub(crate) const MAX_ROW: usize = 224 * 1024;

pub fn snapshot_path(dir: &Path, start_ms: u64) -> PathBuf {
    dir.join(start_ms.to_string()).join(ARCHIVE)
}

// The metadata points at a specific file version. A download can never
// silently switch to different bytes in the middle of an archive transfer.
pub(crate) fn archive_path(dir: &Path, snapshot: &Snapshot) -> PathBuf {
    snapshot.member().path(dir)
}

impl crate::model::ArchiveMember {
    pub(crate) fn path(&self, dir: &Path) -> PathBuf {
        if self.packed {
            dir.join(self.start_ms.to_string()).join(packed::FILE)
        } else if self.recovered == 0 {
            snapshot_path(dir, self.start_ms)
        } else {
            dir.join(self.start_ms.to_string())
                .join(format!("trades.{}.jsonl.gz", self.recovered))
        }
    }
}

// Compress on the fly so sealing needs only a flush and directory rename.
// Keep the journal until publication so a crash never requires recovering
// an interrupted DEFLATE stream. A normal reader receives one gzip member.
struct Window {
    stats: Snapshot,
    missing: Vec<(u64, u64)>,
    journal: journal::Writer,
    pending: Vec<u8>,
    batch_bytes: usize,
    last_tick_bytes: u64,
    encoder: GzEncoder<Archive>,
    archive_name: &'static str,
    last_flush_ms: Option<f64>,
}

impl Window {
    fn discard_stale_files(current: &Path, keep: Option<&str>) -> Result<()> {
        // A crash before the directory rename leaves the journal authoritative.
        for old in [packed::FILE, ARCHIVE, META, REPLAY_ARCHIVE] {
            if Some(old) == keep {
                continue;
            }
            let file = current.join(old);
            if file.try_exists()? {
                fs::remove_file(file)?;
            }
        }
        Ok(())
    }

    fn begin(
        dir: &Path,
        start_ms: u64,
        interval: u64,
        partial: bool,
        id: &TradeId,
        settings: Settings,
        replay: bool,
    ) -> Result<Self> {
        let current = dir.join(CURRENT);
        let existing = match fs::create_dir(&current) {
            Ok(()) => false,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                ensure!(
                    fs::symlink_metadata(&current)?.is_dir(),
                    "Invalid active directory"
                );
                true
            }
            Err(e) => return Err(e.into()),
        };
        // Reopened windows continue with a self-contained journal. New
        // indexed windows can point at the gzip bytes as they are written.
        let indexed = settings.codec == Codec::Gzip && !replay;
        let mut journal =
            journal::Writer::open(&current, settings.codec != Codec::Lz4 && !indexed)?;
        // Create the likely final name before the first journal sync makes
        // the directory durable. Nothing under current/ is published.
        let archive_name = if settings.compact {
            packed::FILE
        } else {
            ARCHIVE
        };
        // A later block can still fail validation. Keep the original archive
        // and publication metadata intact until every block has been read.
        let archive = if replay {
            let scratch = current.join(REPLAY_ARCHIVE);
            if scratch.try_exists()? {
                fs::remove_file(&scratch)?;
            }
            File::create_new(scratch)?
        } else {
            if existing {
                Self::discard_stale_files(&current, None)?;
            }
            File::create_new(current.join(archive_name))?
        };
        let indexed = indexed && journal.name == JOURNAL;
        if indexed {
            journal.index_archive(&archive)?;
        }
        let batch_bytes = settings.batch_bytes.max(BATCH);
        Ok(Self {
            missing: Vec::new(),
            stats: Snapshot {
                packed: false,
                start_ms,
                end_ms: start_ms + interval,
                rows: 0,
                bytes: 0,
                sha256: None,
                source_min_ms: None,
                source_max_ms: None,
                source_rows: Some(0),
                first_id: id.clone(),
                last_id: id.clone(),
                partial,
                gaps: 0,
                recovered: 0,
                last_trade_ms: None,
                interruptions: Vec::new(),
                reconciliation: None,
            },
            journal,
            pending: Vec::with_capacity(BATCH),
            last_tick_bytes: 0,
            batch_bytes,
            encoder: GzEncoder::new(Archive::for_window(archive, indexed), Compression::fast()),
            archive_name,
            last_flush_ms: None,
        })
    }

    fn write(
        &mut self,
        id: &TradeId,
        missing: u64,
        line: &[u8],
        replay: bool,
        resume: Option<&TradeKey>,
    ) -> Result<()> {
        if replay {
            // The journal already contains this row. Rebuild only the gzip member.
            self.encoder.write_all(line)?;
        } else if resume.is_some() || line.len() >= self.batch_bytes {
            self.flush_batch()?;
            let started = Instant::now();
            if self.journal.indexed() {
                self.journal.checkpoint(&mut self.encoder, line, resume)?;
            } else if let Some(key) = resume {
                // Keep the marker and first live trade in one frame. Only
                // the unwrapped trade is part of the public download.
                self.pending.extend_from_slice(br#"{"resume_after":"#);
                serde_json::to_writer(&mut self.pending, key)?;
                self.pending.extend_from_slice(br#","trade":"#);
                self.pending.extend_from_slice(&line[..line.len() - 1]);
                self.pending.extend_from_slice(b"}\n");
                self.journal.append(&self.pending)?;
                self.pending.clear();
            } else {
                // A large L2 checkpoint occupies a block on its own. Avoid
                // copying it and growing a second buffer for a single row.
                self.journal.append(line)?;
            }
            if !self.journal.indexed() {
                self.encoder.write_all(line)?;
            }
            self.last_flush_ms = Some(started.elapsed().as_micros() as f64 / 1_000.0);
        } else {
            if self.pending.len() + line.len() > self.batch_bytes {
                self.flush_batch()?;
            }
            self.pending.extend_from_slice(line);
            if self.pending.len() == self.batch_bytes {
                self.flush_batch()?;
            }
        }
        let stats = &mut self.stats;
        stats.last_id.clone_from(id);
        stats.rows += 1;
        stats.bytes += line.len() as u64;
        if missing > 0 {
            let next = id.number().context("Missing sequential ID")?;
            // The complete set can be reconstructed from the sealed archive.
            // Keep the newest ranges for time-sensitive recent-trades requests.
            if self.missing.len() >= ACTIVE_RANGES {
                self.missing.remove(0);
            }
            self.missing.push((next - missing, next - 1));
        }
        stats.gaps += missing;
        stats.partial |= missing > 0;
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<()> {
        if !self.pending.is_empty() {
            let started = Instant::now();
            if self.journal.indexed() {
                self.journal
                    .checkpoint(&mut self.encoder, &self.pending, None)?;
            } else {
                self.journal.append(&self.pending)?;
                self.encoder.write_all(&self.pending)?;
            }
            self.pending.clear();
            self.last_flush_ms = Some(started.elapsed().as_micros() as f64 / 1_000.0);
        }
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        self.flush_batch()?;
        self.journal.sync()
    }

    fn publish(mut self, dir: &Path, totals: &mut Totals) -> Result<Snapshot> {
        self.sync()?;
        let archive = self.encoder.finish()?;
        let raw = self.stats.bytes;
        self.stats.packed = self.archive_name == packed::FILE && packed::eligible(&self.stats);
        archive.publish(&mut self.stats, &mut self.pending)?;
        let bytes = self.stats.bytes;
        totals.journal += self.journal.written;
        totals.archive += bytes;
        totals.sealed_raw += raw;
        totals.sealed_gzip += bytes;
        totals.last_flush_ms = self.last_flush_ms.or(totals.last_flush_ms);
        let current = dir.join(CURRENT);
        // The first journal sync persisted both names. The packed case
        // only changed file contents, already synced by Archive::publish.
        if !self.stats.packed {
            if self.archive_name != ARCHIVE {
                fs::rename(current.join(self.archive_name), current.join(ARCHIVE))?;
            }
            // serde_json writes punctuation separately. Buffer this potentially
            // long interruption list instead of making a syscall per token.
            let mut meta = std::io::BufWriter::new(File::create(current.join(META))?);
            serde_json::to_writer(&mut meta, &self.stats)?;
            meta.flush()?;
            meta.get_ref().sync_all()?;
            File::open(&current)?.sync_all()?;
        }
        let target = dir.join(self.stats.start_ms.to_string());
        fs::rename(current, &target)?;
        File::open(dir)?.sync_all()?;
        fs::remove_file(target.join(self.journal.name))?;
        Ok(self.stats)
    }
}

// Each store belongs to a single instrument. Two rotating generations bound
// memory and retain at least the last 2048 unique fills across reconnects.
// Hyperliquid IDs in particular are unique only with the trade timestamp.
#[derive(Default)]
struct Recent {
    older: HashSet<TradeKey>,
    newer: HashSet<TradeKey>,
}

impl Recent {
    fn insert(&mut self, key: TradeKey) -> bool {
        if self.newer.len() >= 2048 {
            self.older.clear();
            std::mem::swap(&mut self.older, &mut self.newer);
        }
        !self.older.contains(&key) && self.newer.insert(key)
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Codec {
    Lz4,
    Zstd,
    Gzip,
}

impl Codec {
    fn name(self) -> &'static str {
        match self {
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
            Self::Gzip => "gzip",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Settings {
    compact: bool,
    codec: Codec,
    batch_bytes: usize,
    sync_ms: u64,
}

impl Settings {
    pub(crate) fn read() -> Result<Self> {
        let setting = |key, default: &str| -> Result<String> {
            match std::env::var(key) {
                Ok(value) => Ok(value),
                Err(std::env::VarError::NotPresent) => Ok(default.to_owned()),
                Err(e) => Err(e.into()),
            }
        };
        let compact = match setting("TICKACHE_COMPACT_SNAPSHOTS", "0")?.as_str() {
            "0" => false,
            "1" => true,
            _ => anyhow::bail!("TICKACHE_COMPACT_SNAPSHOTS expects 0 or 1"),
        };
        let codec = match setting("TICKACHE_JOURNAL_CODEC", "lz4")?.as_str() {
            "lz4" => Codec::Lz4,
            "zstd" => Codec::Zstd,
            "gzip" => Codec::Gzip,
            _ => anyhow::bail!("TICKACHE_JOURNAL_CODEC expects lz4, zstd or gzip"),
        };
        let batch_bytes = setting("TICKACHE_BATCH_BYTES", "0")?
            .parse::<usize>()
            .context("Invalid TICKACHE_BATCH_BYTES")?;
        ensure!(
            batch_bytes == 0
                || ((BATCH..=MAX_BATCH).contains(&batch_bytes) && batch_bytes.is_power_of_two()),
            "TICKACHE_BATCH_BYTES expects 0, 8192, 16384, 32768 or 65536"
        );
        let sync_ms = setting("TICKACHE_JOURNAL_SYNC_MS", "5000")?
            .parse::<u64>()
            .context("Invalid TICKACHE_JOURNAL_SYNC_MS")?;
        ensure!(
            sync_ms == 0 || (1000..=3600000).contains(&sync_ms),
            "TICKACHE_JOURNAL_SYNC_MS expects 0 or 1000..=3600000"
        );
        Ok(Self {
            compact,
            codec,
            batch_bytes,
            sync_ms,
        })
    }
}

pub struct Store {
    stream: String,
    pub(crate) integrity: integrity::Status,
    feed: Feed,
    policy: IdPolicy,
    dir: PathBuf,
    interval: u64,
    retention: u64,
    snapshots: Vec<Snapshot>,
    active: Option<Window>,
    last_id: Option<u64>,
    recent: Option<Recent>,
    resume: Option<TradeKey>,
    history: bool,
    // Live capture never writes to sealed windows, even on clock rollback.
    floor_ms: u64,
    opened_ms: u64,
    pending_partial: bool,
    line: Vec<u8>,
    totals: Totals,
    settings: Settings,
}

impl Store {
    #[cfg(test)]
    pub fn open(dir: &Path, config: &Subscription, now_ms: u64, policy: IdPolicy) -> Result<Self> {
        Self::open_with_history(
            dir,
            config,
            now_ms,
            policy,
            policy == IdPolicy::Opaque && config.feed == Feed::Trades,
        )
    }

    pub fn open_with_history(
        dir: &Path,
        config: &Subscription,
        now_ms: u64,
        policy: IdPolicy,
        history: bool,
    ) -> Result<Self> {
        if !dir.try_exists()? {
            fs::create_dir_all(dir)?;
            // The journal sync covers current/ and the stream itself. Make
            // the new entry in streams/ durable before accepting records.
            crate::files::sync_parent(dir)?;
        }
        let interval = config.interval_ms();
        ensure!(interval > 0, "snapshot interval must be positive");
        let retired = dir.join(RETIRED);
        if retired.try_exists()? {
            fs::remove_dir_all(retired)?;
        }
        let mut integrity = integrity::Status::restore(dir)?;
        // Resolve names before a quarantine rename can modify the directory.
        let mut starts = Vec::new();
        for entry in fs::read_dir(dir)? {
            let name = entry?.file_name();
            let name = name.to_string_lossy();
            if let Ok(start) = name.parse::<u64>()
                && name == start.to_string()
            {
                starts.push(start);
            }
        }
        starts.sort_unstable();
        let mut snapshots = Vec::with_capacity(starts.len());
        for start_ms in starts {
            let loaded = integrity.load(dir, start_ms, interval, policy)?;
            crate::watchdog::restore_progress();
            let Some(mut snapshot) = loaded else {
                continue;
            };
            let path = dir.join(start_ms.to_string());
            if !snapshot.partial {
                snapshot.partial = path.join(LATE).try_exists()?;
            }
            // Crash after the publication rename, before journal cleanup.
            for name in [JOURNAL, LEGACY_JOURNAL] {
                if path.join(name).try_exists()? {
                    fs::remove_file(path.join(name))?;
                }
            }
            // A crash can leave either a previous version or an uncommitted
            // new file. Only the version selected by snapshot.json is live.
            if snapshot.recovered > 0 || snapshot.gaps > 0 || !snapshot.interruptions.is_empty() {
                let live = archive_path(dir, &snapshot);
                for file in fs::read_dir(&path)? {
                    let file = file?;
                    let name = file.file_name();
                    let name = name.to_string_lossy();
                    let revision = name
                        .strip_prefix("trades.")
                        .and_then(|v| v.strip_suffix(".jsonl.gz"))
                        .is_some_and(|v| v.parse::<u64>().is_ok());
                    if (name == ARCHIVE
                        || revision
                        || name.starts_with(".repair-")
                        || staged::obsolete(&name, snapshot.recovered))
                        && file.path() != live
                    {
                        fs::remove_file(file.path())?;
                    }
                }
            }
            snapshots.push(snapshot);
        }
        let pending_partial = integrity.journal_interrupted(snapshots.last());
        let mut store = Self {
            stream: config.id(),
            integrity,
            feed: config.feed,
            policy,
            dir: dir.to_owned(),
            interval,
            retention: config.retention_ms(),
            last_id: match (policy, snapshots.last()) {
                (IdPolicy::Sequential, Some(s)) => {
                    Some(s.last_id.number().context("Expected sequential trade ID")?)
                }
                _ => None,
            },
            resume: None,
            history,
            recent: (policy == IdPolicy::Opaque).then(Recent::default),
            floor_ms: snapshots.last().map_or(0, |s| s.end_ms),
            snapshots,
            active: None,
            opened_ms: now_ms,
            pending_partial,
            line: Vec::with_capacity(256),
            totals: Totals::default(),
            settings: Settings::read()?,
        };
        // Reclaim expired files before replay needs temporary disk space.
        // Keep the last published cursor through replay, including retries.
        store.expire(now_ms, true)?;
        let sealed_cursor = (store.floor_ms, store.last_id);
        match store.recover() {
            Err(error) if error.is::<journal::Corrupt>() => {
                let start = store.current_start_ms();
                // Reject the whole untrusted window, including any successfully
                // decoded prefix. Keep only the cursor from published data.
                store.active = None;
                if start.is_some() {
                    fs::remove_file(dir.join(CURRENT).join(REPLAY_ARCHIVE))?;
                }
                store.integrity.isolate_journal(dir, now_ms, start)?;
                tracing::error!(stream = %store.stream, ?start, ?error, "Quarantined active journal");
                (store.floor_ms, store.last_id) = sealed_cursor;
                store.pending_partial = true;
                store.resume = None;
                store.recent = (policy == IdPolicy::Opaque).then(Recent::default);
                store.line.clear();
            }
            Err(error) => {
                // A failed replay can leave a large scratch file on a full
                // volume. Leave the authoritative journal and archive alone.
                if store.active.take().is_some() {
                    let _ = fs::remove_file(dir.join(CURRENT).join(REPLAY_ARCHIVE));
                }
                return Err(error);
            }
            Ok(()) => (),
        }
        store.tick(now_ms)?;
        if history {
            store.restore_legacy_tail()?;
            if store.active.is_some() || !store.snapshots.is_empty() {
                store.interrupt();
                if let Some(key) = &store.resume {
                    store.recent.as_mut().unwrap().insert(key.clone());
                }
            }
        }
        crate::watchdog::restore_progress();
        Ok(store)
    }

    fn journal_row<'a>(&mut self, line: &'a [u8]) -> Result<(Record, Cow<'a, [u8]>)> {
        // Ordinary rows are already the public NDJSON bytes. Borrow them
        // from the decoder, including large L2 checkpoints. Only a private
        // resume marker requires reconstructing the public trade line.
        let (row, public) = if line.starts_with(br#"{"resume_after":"#) {
            #[derive(serde::Deserialize)]
            struct Resume {
                resume_after: TradeKey,
                trade: Trade,
            }
            ensure!(
                self.policy == IdPolicy::Opaque && self.feed == Feed::Trades,
                "Invalid recovery marker"
            );
            let resume: Resume = serde_json::from_slice(line)?;
            self.resume = Some(resume.resume_after);
            let mut public = serde_json::to_vec(&resume.trade)?;
            public.push(b'\n');
            (Record::Trade(resume.trade), Cow::Owned(public))
        } else {
            let row = serde_json::from_slice(line).context("invalid journal row")?;
            (row, Cow::Borrowed(line))
        };
        match &row {
            Record::Observation(data) => data.validate(self.feed)?,
            Record::Trade(t) => ensure!(
                self.feed.is_trade() && t.id != TradeId::Absent,
                "Invalid trade journal"
            ),
        }
        if self.policy == IdPolicy::Sequential {
            ensure!(row.id().number().is_some(), "Expected numeric trade ID");
        }
        let start = row.received_ms() / self.interval * self.interval;
        ensure!(
            start.checked_add(self.interval).is_some(),
            "Invalid journal time"
        );
        if self.active.is_some() {
            ensure!(start == self.floor_ms, "multiple intervals in one journal");
        } else {
            ensure!(!row.is_book_delta(), "L2 window must start with a snapshot");
        }
        Ok((row, public))
    }

    fn recover(&mut self) -> Result<()> {
        let current = self.dir.join(CURRENT);
        let mut processed = 0usize;
        let valid = journal::recover(&current, |line| {
            let (row, public) = self
                .journal_row(line)
                .context(journal::Corrupt("invalid journal row"))?;
            // A writer error here can be ENOSPC or another transient I/O
            // failure. Never classify it as an error in the source data.
            ensure!(
                self.record(&row, Some(&public))?,
                journal::Corrupt("out-of-order journal")
            );
            processed += line.len();
            if processed >= 1 << 20 {
                crate::watchdog::restore_progress();
                processed = 0;
            }
            Ok(())
        })?;
        if let Some(window) = &mut self.active {
            window.journal.resume(&current, valid)?;
            fs::rename(
                current.join(REPLAY_ARCHIVE),
                current.join(window.archive_name),
            )?;
            Window::discard_stale_files(&current, Some(window.archive_name))?;
            window.last_tick_bytes = window.stats.bytes;
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn append(&mut self, trade: &Trade) -> Result<bool> {
        self.append_record(&Record::Trade(trade.clone()))
    }

    /// Returns false for a duplicate trade or a late row in a sealed interval.
    pub fn append_record(&mut self, row: &Record) -> Result<bool> {
        self.record(row, None)
    }

    /// The normalized JSON line including its newline, valid after an accepted append.
    pub(crate) fn last_line(&self) -> &[u8] {
        &self.line
    }

    pub fn is_late(&self, row: &Record) -> bool {
        if row.received_ms() >= self.floor_ms {
            return false;
        }
        if let (Some(recent), Record::Trade(t)) = (&self.recent, row) {
            let key = t.key();
            return !recent.older.contains(&key) && !recent.newer.contains(&key);
        }
        if self.policy != IdPolicy::Sequential {
            return true;
        }
        let Some(id) = row.id().number() else {
            return false;
        };
        if self.last_id.is_none_or(|last| id > last) {
            return true;
        }
        // A newer trade may already have advanced the cursor past a missing
        // ID. Only reject a duplicate when its presence is known.
        let i = self
            .snapshots
            .partition_point(|s| s.last_id.number() < Some(id));
        let window = self
            .snapshots
            .get(i)
            .or_else(|| self.active.as_ref().map(|w| &w.stats));
        !window.is_some_and(|s| {
            let (Some(first), Some(last)) = (s.first_id.number(), s.last_id.number()) else {
                return false;
            };
            id == first || id == last || (first < id && id < last && last - first == s.rows - 1)
        })
    }

    fn late_index(&self, row: &Record) -> Option<usize> {
        if !self.is_late(row) {
            return None;
        }
        let start = row.received_ms() / self.interval * self.interval;
        self.snapshots
            .binary_search_by_key(&start, |s| s.start_ms)
            .ok()
    }

    pub fn late_window(&self, row: &Record) -> Option<&Snapshot> {
        self.late_index(row).map(|i| &self.snapshots[i])
    }

    fn record(&mut self, row: &Record, replay_line: Option<&[u8]>) -> Result<bool> {
        let replay = replay_line.is_some();
        let start = row.received_ms() / self.interval * self.interval;
        if start < self.floor_ms {
            // Never rewrite published bytes or mark the next window on
            // account of an event from an earlier receipt interval.
            if !replay
                && let Some(i) = self.late_index(row)
                && !self.snapshots[i].partial
            {
                crate::files::replace(&self.dir.join(start.to_string()).join(LATE), b"")?;
                self.snapshots[i].partial = true;
            }
            return Ok(false);
        }
        let next_id = if self.policy == IdPolicy::Sequential {
            let n = row.id().number().context("Expected numeric trade ID")?;
            if self.last_id.is_some_and(|id| n <= id) {
                return Ok(false);
            }
            Some(n)
        } else {
            None
        };
        if let (Some(recent), Record::Trade(trade)) = (&mut self.recent, row)
            && !recent.insert(trade.key())
            // A journal consists of accepted rows. The previous generation
            // of the bounded deduper may have rotated at a different offset.
            && !replay
        {
            return Ok(false);
        }
        if start > self.floor_ms && self.active.is_some() {
            ensure!(!replay, "multiple intervals in one journal");
            self.seal()?;
        }
        if !replay {
            self.line.clear();
            serde_json::to_writer(&mut self.line, row)?;
            self.line.push(b'\n');
            ensure!(self.line.len() <= MAX_ROW, "oversized record");
        }
        if self.active.is_none() {
            ensure!(!row.is_book_delta(), "L2 window must start with a snapshot");
            self.active = Some(Window::begin(
                &self.dir,
                start,
                self.interval,
                replay || start < self.opened_ms || self.pending_partial,
                row.id(),
                self.settings,
                replay,
            )?);
            self.floor_ms = start;
        }
        let missing = self
            .last_id
            .zip(next_id)
            .map_or(0, |(last, next)| next - last - 1);
        let active = self.active.as_mut().expect("window initialized above");
        let resume = self.resume.take();
        active.write(
            row.id(),
            missing,
            replay_line.unwrap_or(&self.line),
            replay,
            resume.as_ref(),
        )?;
        let source = match row {
            Record::Trade(t) => Some(t.trade_ms),
            Record::Observation(o) => {
                if let crate::model::MarketData::OrderBookL2 { gap: true, .. } = &o.data {
                    active.stats.partial = true;
                }
                o.source_ms
            }
        };
        if let Some(ms) = source {
            active.stats.note_source(ms);
        }
        if !replay {
            self.totals.input += self.line.len() as u64;
        }
        if self.history
            && let Record::Trade(trade) = row
        {
            active.stats.last_trade_ms = Some(trade.trade_ms);
            if let Some(before) = resume {
                active.stats.partial = true;
                active.stats.interruptions.push(Interruption {
                    before,
                    after: trade.key(),
                });
            }
        }
        self.pending_partial = false;
        self.last_id = next_id;
        Ok(true)
    }

    fn seal(&mut self) -> Result<()> {
        if let Some(window) = self.active.take() {
            let started = Instant::now();
            let snapshot = window.publish(&self.dir, &mut self.totals)?;
            let elapsed = started.elapsed().as_micros() as f64 / 1_000.0;
            let totals = &mut self.totals;
            totals.last_seal_ms = Some(elapsed);
            totals.peak_seal_ms = Some(elapsed.max(totals.peak_seal_ms.unwrap_or_default()));
            // Include queue backlog and rotation scheduling in the wall-clock
            // lag. Exclude overdue startup replays and clock rollbacks.
            if snapshot.end_ms > self.opened_ms
                && let Some(lag) = crate::model::now_ms().checked_sub(snapshot.end_ms)
            {
                totals.last_publication_lag_ms = Some(lag);
                totals.peak_publication_lag_ms =
                    Some(lag.max(totals.peak_publication_lag_ms.unwrap_or_default()));
            }
            self.floor_ms = snapshot.end_ms;
            self.snapshots.push(snapshot);
        }
        Ok(())
    }

    pub fn interrupt(&mut self) {
        self.mark_partial();
        self.resume = self
            .active
            .as_ref()
            .map(|w| &w.stats)
            .or_else(|| self.snapshots.last())
            .and_then(|s| {
                Some(TradeKey {
                    trade_ms: s.last_trade_ms?,
                    id: s.last_id.clone(),
                })
            });
    }

    pub fn awaiting_resume(&self) -> bool {
        self.resume.is_some()
    }

    // Only the writer can select the directory. A response may span a
    // rotation, cache clear or expiry while the exchange is serving it.
    pub fn stage_history(&mut self, start: u64, gap: &Interruption, bytes: &[u8]) -> Result<()> {
        let folder = if let Some(window) = self.active.as_mut()
            && window.stats.start_ms == start
            && window.stats.interruptions.contains(gap)
        {
            // The marker was appended immediately with the resumed trade.
            // Sync it before staging history without flushing unrelated rows
            // in a retryable operation that could partially append a block.
            window.journal.sync()?;
            self.dir.join(CURRENT)
        } else if self
            .snapshots
            .binary_search_by_key(&start, |s| s.start_ms)
            .is_ok_and(|i| self.snapshots[i].interruptions.contains(gap))
        {
            self.dir.join(start.to_string())
        } else {
            return Ok(());
        };
        crate::files::replace(&reconcile::stage_path(&folder, gap), bytes)
    }

    pub fn active_checks(&self) -> Option<(u64, &[Interruption])> {
        self.active
            .as_ref()
            .filter(|w| !w.stats.interruptions.is_empty())
            .map(|w| (w.stats.start_ms, w.stats.interruptions.as_slice()))
    }

    pub fn mark_partial(&mut self) {
        if let Some(window) = &mut self.active {
            window.stats.partial = true;
        }
        self.pending_partial = true;
    }

    // Retire via rename so a crash during reclamation cannot leave a half-deleted archive.
    fn retire(&self, path: &Path) -> Result<()> {
        let retired = self.dir.join(RETIRED);
        fs::rename(path, &retired)?;
        fs::remove_dir_all(retired)?;
        Ok(())
    }

    pub fn flush_due(&mut self, now_ms: u64) -> Result<()> {
        if let Some(window) = &mut self.active {
            if self.settings.batch_bytes == 0 {
                // Target about four writes per busy second.
                let recent = window.stats.bytes.saturating_sub(window.last_tick_bytes);
                window.last_tick_bytes = window.stats.bytes;
                window.batch_bytes = (recent / 4)
                    .clamp(BATCH as u64, MAX_BATCH as u64)
                    .next_power_of_two() as usize;
            }
            if window.journal.sync_due(self.settings.sync_ms, &self.stream) {
                window.sync()?;
            } else if !window.journal.indexed() || window.pending.len() >= window.batch_bytes {
                // A partial gzip batch cannot be referenced until the next
                // barrier. Coalesce small updates up to that same deadline.
                window.flush_batch()?;
            }
        }
        self.expire(now_ms, false)
    }

    fn expire(&mut self, now_ms: u64, restoring: bool) -> Result<()> {
        // Keep the interval overlapping the retention cutoff so no in-range rows are lost.
        let cutoff = now_ms.saturating_sub(self.retention);
        let mut expired = self.snapshots.partition_point(|s| s.end_ms <= cutoff);
        if restoring && expired == self.snapshots.len() {
            expired = expired.saturating_sub(1);
        }
        for snapshot in &self.snapshots[..expired] {
            self.retire(&self.dir.join(snapshot.start_ms.to_string()))?;
            if restoring {
                crate::watchdog::restore_progress();
            }
        }
        self.snapshots.drain(..expired);
        if expired > 0 && self.snapshots.is_empty() && self.active.is_none() {
            // An expired ID must not trigger a historical download covering
            // a long pause or an outage beyond the retention horizon.
            self.last_id = None;
            self.resume = None;
        }
        Ok(())
    }

    pub fn tick(&mut self, now_ms: u64) -> Result<()> {
        let start = now_ms / self.interval * self.interval;
        if start > self.floor_ms {
            self.seal()?;
            self.floor_ms = start;
        }
        self.flush_due(now_ms)
    }

    pub fn configure(&mut self, config: &Subscription, now_ms: u64) -> Result<()> {
        if self.interval != config.interval_ms() {
            ensure!(
                self.snapshots.is_empty() && self.active.is_none(),
                "Clear cache before changing interval"
            );
            self.interval = config.interval_ms();
            self.floor_ms = now_ms / self.interval * self.interval;
        }
        // Reconfiguration follows an intentional pause.
        self.resume = None;
        self.retention = config.retention_ms();
        self.opened_ms = now_ms;
        self.tick(now_ms)
    }

    pub fn clear(&mut self, now_ms: u64) -> Result<()> {
        if let Some(window) = self.active.take() {
            self.totals.journal += window.journal.written;
            self.totals.archive += window.encoder.get_ref().bytes;
            self.totals.last_flush_ms = window.last_flush_ms.or(self.totals.last_flush_ms);
        }
        let current = self.dir.join(CURRENT);
        if current.try_exists()? {
            self.retire(&current)?;
        }
        for snapshot in &self.snapshots {
            self.retire(&self.dir.join(snapshot.start_ms.to_string()))?;
        }
        // Commit the whole explicit clear before acknowledging it.
        File::open(&self.dir)?.sync_all()?;
        self.snapshots.clear();
        self.integrity.clear_generation();
        self.resume = None;
        self.last_id = None;
        if let Some(recent) = &mut self.recent {
            *recent = Recent::default();
        }
        self.floor_ms = now_ms / self.interval * self.interval;
        self.opened_ms = now_ms;
        self.pending_partial = false;
        Ok(())
    }

    pub fn shutdown(&mut self) -> Result<()> {
        if let Some(window) = &mut self.active {
            window.sync()?;
        }
        Ok(())
    }

    pub fn snapshots(&self) -> &[Snapshot] {
        &self.snapshots
    }

    pub fn current_rows(&self) -> u64 {
        self.active.as_ref().map_or(0, |w| w.stats.rows)
    }

    pub(crate) fn current_start_ms(&self) -> Option<u64> {
        self.active.as_ref().map(|w| w.stats.start_ms)
    }

    pub fn current_bytes(&self) -> u64 {
        self.active.as_ref().map_or(0, |w| {
            w.journal.recovered
                + w.journal.written
                + w.journal.pending_index() as u64
                + w.pending.len() as u64
                + w.encoder.get_ref().bytes
        })
    }

    pub fn active_gaps(&self) -> Option<(u64, &[(u64, u64)])> {
        self.active
            .as_ref()
            .filter(|w| !w.missing.is_empty())
            .map(|w| (w.stats.start_ms, w.missing.as_slice()))
    }

    // Heavy gzip work is already complete. Serialize only the publication
    // with append, expiry and clear on this stream's writer thread.
    pub fn commit_repair(&mut self, mut prepared: repair::Prepared) -> Result<bool> {
        let new = &mut prepared.snapshot;
        let Ok(index) = self
            .snapshots
            .binary_search_by_key(&new.start_ms, |s| s.start_ms)
        else {
            return Ok(false); // expired during the REST request
        };
        let old = &self.snapshots[index];
        if old.packed || prepared.base_recovered != old.recovered || new.recovered < old.recovered {
            return Ok(false);
        }
        // A late receipt may have arrived while this revision was prepared.
        new.partial |= old.partial;
        let added = new.recovered - old.recovered;
        if added == 0 && self.policy == IdPolicy::Sequential {
            return Ok(false);
        }
        let valid = match self.policy {
            IdPolicy::Sequential => added > 0 && old.gaps.checked_sub(added) == Some(new.gaps),
            IdPolicy::Opaque => {
                old.interruptions.get(1..) == Some(&new.interruptions[..])
                    && new.reconciliation.is_some()
                    && new.gaps == 0
                    && new.partial
                    && old.last_trade_ms == new.last_trade_ms
            }
            IdPolicy::Observation => false,
        };
        ensure!(
            valid
                && old.rows.checked_add(added) == Some(new.rows)
                && new.valid_index()
                && new.sha256.is_some()
                && new.source_rows == Some(new.rows)
                && old.last_id == new.last_id
                && old.end_ms == new.end_ms,
            "Stale recovery revision"
        );
        let prior = archive_path(&self.dir, old);
        let version = archive_path(&self.dir, new);
        let folder = self.dir.join(new.start_ms.to_string());
        if added > 0 {
            fs::rename(&prepared.path, &version)?;
            File::open(&folder)?.sync_all()?;
        } else {
            ensure!(
                prepared.path.as_os_str().is_empty()
                    && new.bytes == old.bytes
                    && new.first_id == old.first_id,
                "Invalid metadata-only revision"
            );
        }
        crate::files::replace(&folder.join(META), &serde_json::to_vec(new)?)?;
        self.snapshots[index] = new.clone();
        if self.policy == IdPolicy::Sequential && prepared.base_recovered == 0 {
            staged::remove(&folder);
        }
        if added > 0
            && let Err(error) = fs::remove_file(prior)
        {
            tracing::warn!(%error,"Cannot reclaim prior snapshot revision");
        }
        Ok(true)
    }

    pub fn current_gaps(&self) -> u64 {
        self.active.as_ref().map_or(0, |w| w.stats.gaps)
    }

    pub fn last_id(&self) -> Option<u64> {
        self.last_id
    }
}

#[cfg(test)]
mod tests;
