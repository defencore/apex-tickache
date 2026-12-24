//! Single-owner disk store. Run on a dedicated writer thread, never a socket task.
//! After any I/O error the owner must discard the store and reopen from disk.

mod activity;
mod candles;
mod expiry;
pub(crate) mod integrity;
mod journal;
mod packed;
mod recent;
pub(crate) mod reconcile;
pub(crate) mod repair;
pub(crate) mod replay;
pub(crate) mod staged;

use std::{
    borrow::Cow,
    collections::BTreeSet,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    time::Instant,
};

pub(crate) use activity::Activity;
use activity::{Archive, Totals, timed_sync};
use anyhow::{Context, Result, ensure};
use flate2::{Compression, write::GzEncoder};
pub(crate) use journal::OpenWindow;
use recent::Recent;

use crate::model::book_freshness::{BookFreshness, Continuation as BookTail, Limits as BookLimits};
use crate::model::{
    Feed, IdPolicy, Interruption, Record, Snapshot, SnapshotData, Subscription, Trade, TradeId,
    TradeKey,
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
    stats: SnapshotData,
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
            File::create_new(current.join(REPLAY_ARCHIVE))?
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
            stats: SnapshotData {
                packed: false,
                metadata_crc32: None,
                candle_index: None,
                start_ms,
                end_ms: start_ms + interval,
                rows: 0,
                bytes: 0,
                sha256: None,
                source_min_ms: None,
                source_max_ms: None,
                source_rows: Some(0),
                book_freshness: None,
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
            crate::metrics::barrier::encode(|| self.encoder.write_all(line))?;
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
                crate::metrics::barrier::encode(|| self.encoder.write_all(line))?;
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
                crate::metrics::barrier::encode(|| self.encoder.write_all(&self.pending))?;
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
        // Finish the indexed payload before committing its last references.
        // One archive sync covers the final DEFLATE batch and gzip trailer.
        // Standalone journals remain authoritative before touching the archive.
        let before_sync = self.journal.sync_time;
        self.flush_batch()?;
        if !self.journal.indexed() {
            self.journal.sync()?;
        }
        let archive = crate::metrics::barrier::encode(|| self.encoder.finish())?;
        let raw = self.stats.bytes;
        self.stats.packed = self.archive_name == packed::FILE && packed::eligible(&self.stats);
        let mut sync_time = archive.publish(&mut self.stats, &mut self.pending)?;
        if self.journal.indexed() {
            self.journal.sync_after_archive()?;
        }
        sync_time += self.journal.sync_time - before_sync;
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
            // The journal batch is empty after flush. Reuse it to publish
            // the metadata and checksum with one write and one file sync.
            integrity::sidecar(&mut self.stats, &mut self.pending)?;
            let mut meta = File::create(current.join(META))?;
            meta.write_all(&self.pending)?;
            sync_time += timed_sync(&meta, File::sync_all)?;
            sync_time += timed_sync(&File::open(&current)?, File::sync_all)?;
        }
        let target = dir.join(self.stats.start_ms.to_string());
        fs::rename(current, &target)?;
        sync_time += timed_sync(&File::open(dir)?, File::sync_all)?;
        let ms = sync_time.as_micros() as f64 / 1000.0;
        totals.last_seal_sync_ms = Some(ms);
        totals.peak_seal_sync_ms = Some(ms.max(totals.peak_seal_sync_ms.unwrap_or_default()));
        fs::remove_file(target.join(self.journal.name))?;
        Ok(self.stats.into())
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

// One FIFO owns this decision until execution. Rechecking a clock while
// running an inline tick could move an fsync onto a shared executor.
pub(crate) struct Maintenance {
    now_ms: u64,
    rotate: bool,
    batch_bytes: usize,
    preflush: bool,
    sync: Option<Instant>,
    pub(crate) blocking: bool,
}

pub struct Store {
    stream: String,
    pub(crate) integrity: integrity::Status,
    feed: Feed,
    book_limits: Option<BookLimits>,
    book_tail: Option<BookTail>,
    candle_interval: Option<String>,
    pub(crate) candle_start: Option<u64>,
    policy: IdPolicy,
    dir: PathBuf,
    interval: u64,
    retention: u64,
    snapshots: Vec<Snapshot>,
    expiry: expiry::Pending,
    // Durable sequential fills can be published while REST is unavailable.
    // Learn their locations during the existing startup directory scan.
    numeric_stages: BTreeSet<u64>,
    active: Option<Window>,
    last_id: Option<u64>,
    recent: Option<Recent>,
    recovery_watch: Option<reconcile::Watch>,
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

enum Input<'a> {
    Journal(&'a [u8]),
    Live,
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
            0,
        )
    }

    pub fn open_with_history(
        dir: &Path,
        config: &Subscription,
        now_ms: u64,
        policy: IdPolicy,
        history: bool,
        min_free_bytes: u64,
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
        let stream = config.id();
        expiry::restore(dir, &stream, &mut starts)?;
        let mut snapshots = Vec::with_capacity(starts.len());
        let mut numeric_stages = BTreeSet::new();
        for start_ms in starts {
            let loaded = integrity.load(dir, start_ms, config, policy, now_ms)?;
            crate::watchdog::restore_progress();
            let Some(mut snapshot) = loaded else {
                continue;
            };
            if policy == IdPolicy::Sequential
                && !integrity.check_sequence(dir, &mut snapshots, &snapshot)?
            {
                continue;
            }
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
            if snapshot.recovered > 0
                || snapshot.gaps > 0
                || !snapshot.interruptions.is_empty()
                || snapshot.reconciliation.is_some()
            {
                let live = archive_path(dir, &snapshot);
                let mut stages = reconcile::stage::Files::default();
                for file in fs::read_dir(&path)? {
                    let file = file?;
                    let name = file.file_name();
                    let name = name.to_string_lossy();
                    stages.collect(&name);
                    if name == staged::NAME && snapshot.recovered == 0 && snapshot.gaps > 0 {
                        numeric_stages.insert(start_ms);
                    }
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
                stages.restore(&path, &stream, start_ms, &snapshot.interruptions)?;
            }
            snapshots.push(snapshot);
        }
        if policy == IdPolicy::Sequential {
            integrity.sequential_tail(dir, &mut snapshots)?;
            // Conflict resolution can withdraw an earlier legacy predecessor
            // after the directory walk already identified its staged fills.
            numeric_stages.retain(|start| {
                snapshots
                    .binary_search_by_key(start, |s| s.start_ms)
                    .is_ok()
            });
        }
        let pending_partial = integrity.journal_interrupted(snapshots.last());
        let mut store = Self {
            stream,
            integrity,
            feed: config.feed,
            book_limits: BookLimits::for_stream(config),
            book_tail: None,
            candle_interval: config.kline_interval.clone(),
            candle_start: candles::read_start(dir, config)?,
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
            recovery_watch: None,
            floor_ms: snapshots.last().map_or(0, |s| s.end_ms),
            snapshots,
            expiry: expiry::Pending::default(),
            numeric_stages,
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
        store.seed_recent()?;
        let sealed_cursor = (store.floor_ms, store.last_id);
        match store.recover(min_free_bytes) {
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
                store.seed_recent()?;
                store.line.clear();
            }
            Err(error) => {
                // A failed replay can leave a large scratch file on a full
                // volume. Leave the authoritative journal and archive alone.
                if store.active.take().is_some() {
                    let _ = fs::remove_file(dir.join(CURRENT).join(REPLAY_ARCHIVE));
                }
                if replay::waiting_for_space(&error) {
                    return Err(error.context(replay::PendingBytes::capture(&store)));
                }
                return Err(error);
            }
            Ok(()) => (),
        }
        if let Some((start, pending)) = store.active_checks() {
            let folder = dir.join(CURRENT);
            let mut stages = reconcile::stage::Files::default();
            for file in fs::read_dir(&folder)? {
                stages.collect(&file?.file_name().to_string_lossy());
            }
            stages.restore(&folder, &store.stream, start, pending)?;
        }
        if policy == IdPolicy::Sequential
            && let Some((start, _)) = store.active_gaps()
            // A probe failure must not prevent journal recovery. A possible
            // stage will be checked on the regular retryable writer path.
            && dir.join(CURRENT).join(staged::NAME).try_exists().unwrap_or(true)
        {
            store.numeric_stages.insert(start);
        }
        store.tick(now_ms)?;
        if history && (store.active.is_some() || !store.snapshots.is_empty()) {
            store.interrupt();
        }
        crate::watchdog::restore_progress();
        Ok(store)
    }

    fn journal_row<'a>(
        &mut self,
        line: &'a [u8],
        window_start: &mut Option<u64>,
    ) -> Result<(Record, Cow<'a, [u8]>)> {
        // Ordinary rows are already the public NDJSON bytes. Borrow them
        // from the decoder, including large L2 checkpoints. Only a private
        // resume marker or a reordered legacy snapshot needs re-encoding.
        let (mut row, mut public) = if line.starts_with(br#"{"resume_after":"#) {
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
        match &mut row {
            Record::Observation(_) if self.feed == Feed::Kline => self.validate_candle(&row)?,
            Record::Observation(data) if self.feed == Feed::OrderBook => {
                data.validate_source(self.feed)?;
                if data.sort_snapshot()? {
                    let mut bytes = serde_json::to_vec(data)?;
                    bytes.push(b'\n');
                    public = Cow::Owned(bytes);
                }
            }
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
        if let Some(expected) = *window_start {
            ensure!(start == expected, "multiple intervals in one journal");
        } else {
            ensure!(start >= self.floor_ms, "journal overlaps a sealed window");
            ensure!(!row.is_book_delta(), "L2 window must start with a snapshot");
            *window_start = Some(start);
        }
        Ok((row, public))
    }

    fn recover(&mut self, min_free_bytes: u64) -> Result<()> {
        let current = self.dir.join(CURRENT);
        let mut budget = replay::Budget::new(min_free_bytes);
        let mut processed = 0usize;
        let mut window_start = None;
        let cutoff = self.opened_ms.saturating_sub(self.retention);
        let mut expired_id = self.last_id;
        let mut expired_candles = None;
        let valid = journal::recover(&current, |line| {
            let (row, public) = self
                .journal_row(line, &mut window_start)
                .context(journal::Corrupt("invalid journal row"))?;
            let retain = window_start.unwrap() + self.interval > cutoff;
            if retain {
                // Reclaim stale scratch before the first space probe. Never
                // discard the indexed payload or journal on a budget failure.
                if self.active.is_none() {
                    let scratch = current.join(REPLAY_ARCHIVE);
                    if scratch.try_exists()? {
                        fs::remove_file(scratch)?;
                    }
                }
                budget.admit(&current, line.len())?;
                // Writer errors such as ENOSPC are not journal corruption.
                ensure!(
                    self.record(&row, Input::Journal(&public))?,
                    journal::Corrupt("out-of-order journal")
                );
            } else {
                // Validate continuity without allocating a writer, rebuilding
                // the archive or seeding live cursors from expired records.
                if self.policy == IdPolicy::Sequential {
                    let id = row
                        .id()
                        .number()
                        .context(journal::Corrupt("missing trade ID"))?;
                    ensure!(
                        expired_id.is_none_or(|last| id > last),
                        journal::Corrupt("out-of-order journal")
                    );
                    expired_id = Some(id);
                }
                if self.feed == Feed::Kline
                    && let Record::Observation(o) = &row
                {
                    crate::model::candles::CandleIndex::observe(&mut expired_candles, o)
                        .context(journal::Corrupt("invalid candle journal"))?;
                }
                self.resume = None;
            }
            processed += line.len();
            if processed >= 1 << 20 {
                crate::watchdog::restore_progress();
                processed = 0;
            }
            Ok(retain)
        })?;
        if window_start.is_some() && self.active.is_none() {
            // The entire journal was valid and outside retention. Retire it
            // atomically only after checking all later blocks for corruption.
            expiry::retire(&self.dir, &current)?;
        }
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

    #[cfg(test)]
    pub fn append_record(&mut self, row: &Record) -> Result<bool> {
        self.prepare_append(row, None)?;
        self.append_prepared(row)
    }

    // Encode once into the reusable writer buffer. This only touches memory.
    // The owning FIFO immediately appends the same row, off-thread when a
    // batch will reach its limit or a recovery marker must be persisted.
    pub(crate) fn prepare_append(&mut self, row: &Record, encoded: Option<&[u8]>) -> Result<bool> {
        if self.feed == Feed::Kline {
            self.validate_candle(row)?;
        }
        self.line.clear();
        if let Some(encoded) = encoded {
            debug_assert_eq!(encoded, serde_json::to_vec(row)?);
            self.line.extend_from_slice(encoded);
        } else {
            serde_json::to_writer(&mut self.line, row)?;
        }
        self.line.push(b'\n');
        ensure!(self.line.len() <= MAX_ROW, "oversized record");
        Ok(self.resume.is_some()
            || self
                .active
                .as_ref()
                .is_none_or(|w| w.pending.len() + self.line.len() >= w.batch_bytes))
    }

    pub(crate) fn append_prepared(&mut self, row: &Record) -> Result<bool> {
        self.record(row, Input::Live)
    }

    fn validate_candle(&self, row: &Record) -> Result<()> {
        let Record::Observation(data) = row else {
            anyhow::bail!("Expected a candle observation");
        };
        data.validate(Feed::Kline)?;
        crate::model::candles::CandleIndex::validate_live(
            data,
            self.candle_interval.as_deref().unwrap_or("1m"),
        )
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
            return !recent.contains(&key);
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
            .map(std::ops::Deref::deref)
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

    fn record(&mut self, row: &Record, input: Input<'_>) -> Result<bool> {
        let replay = matches!(input, Input::Journal(_));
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
        let key = match (&self.recent, row) {
            (Some(_), Record::Trade(t)) => Some(t.key()),
            _ => None,
        };
        if start > self.floor_ms && self.active.is_some() {
            ensure!(!replay, "multiple intervals in one journal");
            // Keep the first incoming key out of the sealed restart index
            // until its own journal can prove that it was accepted.
            if let (Some(recent), Some(key)) = (&self.recent, &key)
                && recent.contains(key)
            {
                return Ok(false);
            }
            self.seal()?;
        }
        if let (Some(recent), Some(key)) = (&mut self.recent, key)
            && !recent.insert(key, start)
            // A journal consists of accepted rows. A rebuilt deduper may
            // have rotated at a different offset.
            && !replay
        {
            return Ok(false);
        }
        let line = match input {
            Input::Journal(line) => line,
            Input::Live => self.line.as_slice(),
        };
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
        if self.feed == Feed::Kline
            && let Record::Observation(o) = row
        {
            let observed =
                crate::model::candles::CandleIndex::observe(&mut active.stats.candle_index, o);
            if replay {
                observed.context(journal::Corrupt("invalid candle journal"))?;
            } else {
                observed?;
            }
        }
        let resume = self.resume.take();
        active.write(row.id(), missing, line, replay, resume.as_ref())?;
        let source = match row {
            Record::Trade(t) => {
                // A late fill arrived after the repair task pinned the journal.
                // Do not publish a revision that still contains its REST copy.
                if let Some(watch) = &self.recovery_watch
                    && watch.invalidated_by(t)
                {
                    self.recovery_watch = None;
                }
                Some(t.trade_ms)
            }
            Record::Observation(o) => {
                if let crate::model::MarketData::OrderBookL2 { gap: true, .. } = &o.data {
                    active.stats.partial = true;
                    self.book_tail = None;
                    if let Some(book) = &mut active.stats.book_freshness {
                        book.interrupt();
                    }
                }
                if let Some(limits) = self.book_limits {
                    active
                        .stats
                        .book_freshness
                        .get_or_insert_with(|| {
                            Box::new(BookFreshness::new(
                                limits,
                                start,
                                o.received_ms,
                                self.book_tail.take(),
                            ))
                        })
                        .observe(o.received_ms, o.source_ms.or(o.event_ms), replay);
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
        if let Some(mut window) = self.active.take() {
            let started = Instant::now();
            let end = window.stats.end_ms;
            self.book_tail = window
                .stats
                .book_freshness
                .as_mut()
                .and_then(|b| b.finish(end));
            let snapshot = window.publish(&self.dir, &mut self.totals)?;
            if let Some(recent) = &self.recent {
                recent.cache(&self.dir, &self.stream, &snapshot);
            }
            let elapsed = started.elapsed().as_micros() as f64 / 1_000.0;
            let totals = &mut self.totals;
            totals.last_seal_ms = Some(elapsed);
            totals.peak_seal_ms = Some(elapsed.max(totals.peak_seal_ms.unwrap_or_default()));
            // Include queue backlog and rotation scheduling in the wall-clock
            // lag. Exclude overdue startup replays and clock rollbacks.
            let publication_lag = (snapshot.end_ms > self.opened_ms)
                .then(|| crate::model::now_ms().checked_sub(snapshot.end_ms))
                .flatten();
            if let Some(lag) = publication_lag {
                totals.last_publication_lag_ms = Some(lag);
                totals.peak_publication_lag_ms =
                    Some(lag.max(totals.peak_publication_lag_ms.unwrap_or_default()));
            }
            crate::metrics::barrier::sealed(snapshot.end_ms, elapsed, publication_lag);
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
            .or_else(|| self.snapshots.last().map(std::ops::Deref::deref))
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
        self.book_tail = None;
        if let Some(window) = &mut self.active {
            window.stats.partial = true;
            if let Some(book) = &mut window.stats.book_freshness {
                book.interrupt();
            }
        }
        self.pending_partial = true;
    }

    pub(crate) fn maintain(&mut self, plan: Maintenance) -> Result<()> {
        let Maintenance {
            now_ms,
            rotate,
            batch_bytes,
            preflush,
            sync,
            ..
        } = plan;
        if rotate {
            let start = now_ms / self.interval * self.interval;
            if start > self.floor_ms {
                self.seal()?;
                self.floor_ms = start;
            }
        }
        if let Some(window) = &mut self.active {
            if self.settings.batch_bytes == 0 {
                window.last_tick_bytes = window.stats.bytes;
                window.batch_bytes = batch_bytes;
            }
            if let Some(anchor) = sync {
                window.sync()?;
                window.journal.anchor_periodic_sync(anchor);
            } else if preflush
                || !window.journal.indexed()
                || window.pending.len() >= window.batch_bytes
            {
                // Keep the journal's existing durability schedule. An
                // early gzip checkpoint still needs a later sync or seal.
                window.flush_batch()?;
            }
        }
        self.expire(now_ms, false)
    }

    pub fn tick(&mut self, now_ms: u64) -> Result<()> {
        self.maintain(self.maintenance(now_ms, true))
    }

    pub fn configure(
        &mut self,
        config: &Subscription,
        now_ms: u64,
        progress: impl Fn(),
    ) -> Result<()> {
        self.expiry.drain(&self.dir, &progress)?;
        if self.interval != config.interval_ms() {
            ensure!(
                self.snapshots.is_empty() && self.active.is_none(),
                "Clear cache before changing interval"
            );
            self.interval = config.interval_ms();
            self.floor_ms = now_ms / self.interval * self.interval;
        }
        // Reconfiguration follows an intentional pause.
        self.book_tail = None;
        self.resume = None;
        self.retention = config.retention_ms();
        self.opened_ms = now_ms;
        let cutoff = now_ms.saturating_sub(self.retention);
        let expired = self.snapshots.partition_point(|s| s.end_ms <= cutoff);
        // Keep one entry for expire() so it also clears an expired cursor.
        // Reconfiguration holds a per-stream read fence until this completes.
        if expired > expiry::BATCH {
            self.retire_prefix(expired - 1, progress)?;
        }
        self.tick(now_ms)
    }

    // Opt-in only. Preserve the latest sealed recovery checkpoint even
    // while the next journal is still buffered. Bound disk work per tick.
    pub(crate) fn trim_archive(&mut self, mut bytes: u64) -> Result<()> {
        if bytes == 0 || self.expiry.due() {
            return Ok(());
        }
        let mut count = 0;
        for window in self
            .snapshots
            .iter()
            .take(self.snapshots.len().saturating_sub(1).min(expiry::BATCH))
        {
            bytes = bytes.saturating_sub(window.bytes);
            count += 1;
            if bytes == 0 {
                break;
            }
        }
        self.retire_prefix(count, || {})
    }

    // Preserve chronological removal without shifting the entire manifest
    // after every batch. Keep the newest checkpoint until the final batch.
    pub(crate) fn clear_windows(&mut self, progress: impl Fn()) -> Result<()> {
        self.expiry.drain(&self.dir, &progress)?;
        self.retire_prefix(self.snapshots.len(), progress)
    }

    fn retire_prefix(&mut self, count: usize, progress: impl Fn()) -> Result<()> {
        for batch in self.snapshots[..count].chunks(expiry::BATCH) {
            for snapshot in batch {
                expiry::retire(&self.dir, &self.dir.join(snapshot.start_ms.to_string()))?;
                self.numeric_stages.remove(&snapshot.start_ms);
            }
            progress();
        }
        if count != 0 {
            self.retire_keys(self.snapshots[count - 1].start_ms);
        }
        self.snapshots.drain(..count);
        Ok(())
    }

    pub(crate) fn last_seal_duration(&self) -> Option<std::time::Duration> {
        self.totals
            .last_seal_ms
            .map(|ms| std::time::Duration::from_micros((ms * 1000.).round() as u64))
    }

    pub(crate) fn expiry_due(&self, now: u64) -> bool {
        self.expiry.due()
            || self
                .snapshots
                .first()
                .is_some_and(|s| s.end_ms <= now.saturating_sub(self.retention))
    }

    pub(crate) fn rotation_due(&self, receipt: u64) -> bool {
        self.active
            .as_ref()
            .is_some_and(|w| receipt >= w.stats.end_ms)
    }

    pub(crate) fn journal_clean(&self) -> bool {
        self.active
            .as_ref()
            .is_none_or(|w| w.pending.is_empty() && w.journal.clean())
    }

    pub(crate) fn index_barrier_due(&self) -> bool {
        self.active
            .as_ref()
            .is_some_and(|w| w.journal.index_barrier_due(self.resume.is_some()))
    }

    pub(crate) fn maintenance(&self, now_ms: u64, rotate: bool) -> Maintenance {
        // Use the staggered once-per-second tick just before this window's
        // UTC cutoff to compress its pending gzip batch. The common seal
        // tick still owns the cutoff and never publishes early. Standalone
        // journals already flush every tick.
        let preflush = self.active.as_ref().is_some_and(|w| {
            w.journal.indexed()
                && !w.pending.is_empty()
                && matches!(w.stats.end_ms.checked_sub(now_ms), Some(1..=1000))
        });
        let sync = self
            .active
            .as_ref()
            .filter(|_| !self.journal_clean())
            .and_then(|w| {
                w.journal
                    .periodic_deadline(self.settings.sync_ms, &self.stream, Instant::now())
            });
        // Decide on the batch once. A smaller adaptive target can force a
        // checkpoint. A larger one must not reserve a slot for an idle tick.
        let batch_bytes = self.active.as_ref().map_or(BATCH, |w| {
            if self.settings.batch_bytes != 0 {
                return w.batch_bytes;
            }
            // Target about four writes per busy second.
            let recent = w.stats.bytes.saturating_sub(w.last_tick_bytes);
            (recent / 4)
                .clamp(BATCH as u64, MAX_BATCH as u64)
                .next_power_of_two() as usize
        });
        let blocking = sync.is_some()
            || preflush
            || self.expiry_due(now_ms)
            || (rotate && self.rotation_due(now_ms))
            || self.active.as_ref().is_some_and(|w| {
                !w.pending.is_empty() && (!w.journal.indexed() || w.pending.len() >= batch_bytes)
            });
        Maintenance {
            now_ms,
            rotate,
            batch_bytes,
            preflush,
            sync,
            blocking,
        }
    }

    pub fn clear(&mut self, now_ms: u64) -> Result<()> {
        self.expiry.drain(&self.dir, || {})?;
        if let Some(window) = self.active.take() {
            self.totals.journal += window.journal.written;
            self.totals.archive += window.encoder.get_ref().bytes;
            self.totals.last_flush_ms = window.last_flush_ms.or(self.totals.last_flush_ms);
        }
        let current = self.dir.join(CURRENT);
        if current.try_exists()? {
            expiry::retire(&self.dir, &current)?;
        }
        for snapshot in &self.snapshots {
            expiry::retire(&self.dir, &self.dir.join(snapshot.start_ms.to_string()))?;
        }
        if self.feed == Feed::Kline {
            self.clear_candle_start()?;
        }
        if self.recent.is_some() {
            recent::clear(&self.dir)?;
        }
        // Commit the whole explicit clear before acknowledging it.
        File::open(&self.dir)?.sync_all()?;
        self.snapshots.clear();
        self.numeric_stages.clear();
        self.book_tail = None;
        self.recovery_watch = None;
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

    pub(crate) fn active_candles(&self) -> Option<&crate::model::candles::CandleIndex> {
        self.active.as_ref()?.stats.candle_index.as_deref()
    }

    pub fn current_rows(&self) -> u64 {
        self.active.as_ref().map_or(0, |w| w.stats.rows)
    }

    pub(crate) fn current_start_ms(&self) -> Option<u64> {
        self.active.as_ref().map(|w| w.stats.start_ms)
    }

    pub fn current_bytes(&self) -> u64 {
        // Expired directory bytes count towards disk admission until removal,
        // even though the public manifest no longer exposes their contents.
        self.expiry
            .bytes
            .saturating_add(self.active.as_ref().map_or(0, |w| {
                w.journal.recovered
                    + w.journal.written
                    + w.journal.pending_index() as u64
                    + w.pending.len() as u64
                    + w.encoder.get_ref().bytes
            }))
    }

    pub fn active_gaps(&self) -> Option<(u64, &[(u64, u64)])> {
        self.active
            .as_ref()
            .filter(|w| !w.missing.is_empty())
            .map(|w| (w.stats.start_ms, w.missing.as_slice()))
    }

    #[cfg(test)]
    pub fn commit_repair(&mut self, prepared: repair::Prepared) -> Result<bool> {
        let Some((_, published)) = self.publish_repair(prepared)? else {
            return Ok(false);
        };
        published.confirm()?;
        Ok(true)
    }

    // Heavy gzip work is already complete. Serialize only the publication
    // with append, expiry and clear on this stream's writer thread.
    pub(crate) fn publish_repair(
        &mut self,
        mut prepared: repair::Prepared,
    ) -> Result<Option<(usize, crate::files::Published)>> {
        let new = &mut prepared.snapshot;
        let Ok(index) = self
            .snapshots
            .binary_search_by_key(&new.start_ms, |s| s.start_ms)
        else {
            return Ok(None); // expired during the REST request
        };
        // A concurrent integrity check or retention pass may have removed
        // the lower anchor since the check. Rebuild against the new view.
        if prepared
            .anchor_window
            .is_some_and(|start| index == 0 || self.snapshots[index - 1].start_ms != start)
        {
            return Ok(None);
        }
        if let Some(watch) = &prepared.watch
            && !self
                .recovery_watch
                .as_ref()
                .is_some_and(|w| w.matches(watch))
        {
            // A new socket receipt, expiry or withdrawal changed the inputs.
            // The source check remains pending and will be retried.
            return Ok(None);
        }
        if let Some(recent) = &self.recent
            && prepared.inserted.iter().any(|key| recent.contains(key))
        {
            return Ok(None);
        }
        let old = &self.snapshots[index];
        if old.packed || prepared.base_recovered != old.recovered || new.recovered < old.recovered {
            return Ok(None);
        }
        // A late receipt may have arrived while this revision was prepared.
        new.partial |= old.partial;
        let added = new.recovered - old.recovered;
        if added == 0 && self.policy == IdPolicy::Sequential {
            return Ok(None);
        }
        let valid = match self.policy {
            IdPolicy::Sequential => {
                added > 0
                    && old.gaps.checked_sub(added) == Some(new.gaps)
                    && integrity::follows(new, self.snapshots[..index].last())
            }
            IdPolicy::Opaque => {
                reconcile::removed_checks(&old.interruptions, &new.interruptions, &prepared.checked)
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
            // The candidate remains disposable until snapshot.json selects it.
            // Reclaim it on directory sync, encoding or metadata write errors.
            prepared.path = version;
            File::open(&folder)?.sync_all()?;
        } else {
            ensure!(
                prepared.path.as_os_str().is_empty()
                    && new.bytes == old.bytes
                    && new.first_id == old.first_id,
                "Invalid metadata-only revision"
            );
        }
        let mut sidecar = Vec::new();
        integrity::sidecar(new, &mut sidecar)?;
        let published = crate::files::publish(&folder.join(META), &sidecar)?;
        prepared.path.clear();
        self.snapshots[index] = new.clone();
        self.numeric_stages.remove(&new.start_ms);
        self.recovery_watch = None;
        if let Some(recent) = &mut self.recent
            && added > 0
        {
            for key in prepared.inserted.drain(..) {
                recent.insert(key, new.start_ms);
            }
            if published.is_synced() {
                recent.cache(&self.dir, &self.stream, self.snapshots.last().unwrap());
            } else {
                recent::discard(&self.dir);
            }
        }
        // After a failed directory sync, a power loss can still restore
        // the old sidecar. Leave both revisions until startup resolves it.
        if published.is_synced() {
            if self.policy == IdPolicy::Sequential && prepared.base_recovered == 0 {
                staged::remove(&folder);
            }
            if added > 0
                && let Err(error) = fs::remove_file(prior)
            {
                tracing::warn!(%error,"Cannot reclaim prior snapshot revision");
            }
        }
        Ok(Some((index, published)))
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
