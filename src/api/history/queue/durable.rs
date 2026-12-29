//! Save requests, stable IDs and committed gzip boundaries only. No credentials,
//! remote URLs, uncommitted progress or direct HTTP sessions enter the journal.
use super::*;
use crate::files;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, fs, io, path::Path};

const ORPHAN_RETRY: Duration = Duration::from_secs(10);
// At most 29 jobs with 744 archive members each. Even with an independent
// digest per member, 640 JSON bytes per period leave room for job metadata.
// Kline checkpoints group eight REST pages and need only the digest list.
const INDEX_LIMIT: usize = 16 << 20;

struct IndexBytes(Vec<u8>);

impl io::Write for IndexBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > INDEX_LIMIT - self.0.len() {
            return Err(io::Error::from(io::ErrorKind::FileTooLarge));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Default)]
pub(crate) struct Progress {
    pub periods: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(in crate::api::history) okx_tail: Option<[u8; 32]>,
    pub bytes: u64,
    pub rows: u64,
    #[serde(default)]
    missing_bars: u64,
    #[serde(default)]
    effective_to_ms: u64,
    #[serde(default)]
    partial: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pagination: Option<Pagination>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(in crate::api::history) kline: Option<super::super::klines::Cursor>,
    pub(in crate::api::history) files: u64,
    cached: u64,
    received: u64,
    total: u64,
    parts: u64,
    #[serde(default)]
    reused_periods: u64,
    #[serde(default)]
    reused_files: u64,
    #[serde(default)]
    reused_bytes: u64,
}

impl Progress {
    fn cutoff(&self) -> u64 {
        // In-progress exports carry a page cursor, ready files only a cutoff.
        self.kline.map_or(self.effective_to_ms, |c| c.end_ms)
    }

    pub(super) fn without_output(&self, q: &Request) -> Self {
        let end = self.cutoff();
        Self {
            effective_to_ms: end,
            kline: super::super::klines::initial_cursor(q, end),
            ..Self::default()
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Saved {
    id: String,
    request: Request,
    #[serde(default)]
    schema_version: Option<u8>,
    #[serde(default)]
    refresh: bool,
    #[serde(default)]
    okx_boundary_checked: bool,
    priority: Priority,
    conversion: Conversion,
    created_ms: u64,
    progress: Progress,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    members: Vec<members::Block>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    integrity: Vec<members::DigestBlock>,
    paused: bool,
    expires_ms: Option<u64>,
    error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error_status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_at_ms: Option<u64>,
}

impl Job {
    pub(in crate::api::history) fn reset_checkpoint(&self) {
        let mut cp = *self.checkpoint.lock().unwrap();
        cp.effective_to_ms = self.effective_to_ms.load(Relaxed);
        self.restore_progress(cp.without_output(&self.request));
        self.members.lock().unwrap().clear();
        self.restore_digests(Vec::new());
    }

    pub(in crate::api::history) fn progress(&self, periods: usize) -> Progress {
        Progress {
            periods,
            okx_tail: *self.okx_tail.lock().unwrap(),
            bytes: self.output.load(Relaxed),
            rows: self.rows.load(Relaxed),
            missing_bars: self.missing_bars.load(Relaxed),
            effective_to_ms: self.effective_to_ms.load(Relaxed),
            partial: self.partial.load(Relaxed),
            pagination: *self.pagination.lock().unwrap(),
            kline: None,
            files: self.converted.load(Relaxed),
            parts: self.files.load(Relaxed),
            reused_periods: self.reused_periods.load(Relaxed),
            reused_files: self.reused_files.load(Relaxed),
            reused_bytes: self.reused_bytes.load(Relaxed),
            cached: self.cached.load(Relaxed),
            received: self.received.load(Relaxed),
            total: self.total.load(Relaxed),
        }
    }

    pub(in crate::api::history) fn restore_progress(&self, p: Progress) {
        *self.okx_tail.lock().unwrap() = p.okx_tail;
        self.reused_periods.store(p.reused_periods, Relaxed);
        self.reused_files.store(p.reused_files, Relaxed);
        self.reused_bytes.store(p.reused_bytes, Relaxed);
        self.output.store(p.bytes, Relaxed);
        self.rows.store(p.rows, Relaxed);
        self.missing_bars.store(p.missing_bars, Relaxed);
        self.effective_to_ms.store(p.cutoff(), Relaxed);
        self.partial.store(p.partial, Relaxed);
        *self.pagination.lock().unwrap() = p.pagination;
        self.downloaded.store(p.files, Relaxed);
        self.converted.store(p.files, Relaxed);
        if p.parts != 0 {
            self.files.store(p.parts, Relaxed);
        }
        self.cached.store(p.cached, Relaxed);
        self.received.store(p.received, Relaxed);
        self.total.store(p.total, Relaxed);
        *self.checkpoint.lock().unwrap() = p;
    }
}

fn valid(id: &str) -> bool {
    id.split_once('-').is_some_and(|(a, b)| {
        a.len() == 16
            && a.bytes().all(|v| v.is_ascii_hexdigit())
            && !b.is_empty()
            && b.len() <= 20
            && b.bytes().all(|v| v.is_ascii_digit())
    })
}

fn artifact_id(name: &std::ffi::OsStr) -> Option<&str> {
    name.to_str()?
        .strip_suffix(".ndjson.gz")
        .filter(|id| valid(id))
}

impl Saved {
    fn from_entry(e: &Entry) -> Option<Self> {
        let job = &e.job;
        let paused = matches!(e.state, State::Paused | State::Pausing);
        if job.direct || (!paused && job.cancel.is_cancelled()) {
            return None;
        }
        let mut progress = *job.checkpoint.lock().unwrap();
        let (expires_ms, error) = match &e.state {
            State::Finalizing(_) => {
                progress = job.progress(progress.periods);
                (Some(now_ms() + TTL.as_millis() as u64), None)
            }
            State::Finished {
                expires_ms, result, ..
            } => {
                if result.is_ok() {
                    progress = job.progress(progress.periods);
                }
                (Some(*expires_ms), result.as_ref().err())
            }
            _ => (None, None),
        };
        Some(Self {
            id: job.id.clone(),
            request: job.request.clone(),
            schema_version: Some(job.schema_version),
            refresh: job.refresh,
            okx_boundary_checked: !job.legacy_boundaries,
            priority: e.priority,
            conversion: job.conversion,
            created_ms: job.created_ms,
            progress,
            members: job.committed_members(progress),
            integrity: job.digest_blocks(progress.bytes),
            paused,
            expires_ms,
            error: error.map(|e| e.message.clone()),
            error_status: error.and_then(|e| e.status),
            retry_at_ms: error.and_then(|e| e.retry_at_ms),
        })
    }
}

#[derive(Clone, Copy)]
pub(in crate::api::history) enum Edit {
    Pause,
    Priority(Priority),
    Remove,
}

impl Edit {
    fn validate(self, entry: &Entry) -> Result<(), ApiError> {
        match self {
            Self::Pause
                if entry.job.direct
                    || entry.job.cancel.is_cancelled()
                    || !matches!(entry.state, State::Queued | State::Running) =>
            {
                Err(ApiError::new(
                    StatusCode::CONFLICT,
                    "Only active background jobs can be paused.",
                ))
            }
            Self::Priority(_) if !matches!(entry.state, State::Queued | State::Paused) => {
                Err(ApiError::new(
                    StatusCode::CONFLICT,
                    "Only waiting or paused jobs can change priority.",
                ))
            }
            _ => Ok(()),
        }
    }

    fn apply(self, queue: &Queue, entries: &mut Vec<Entry>, i: usize) -> Value {
        let entry = &mut entries[i];
        match self {
            Self::Pause => {
                // A yielded job can still own the output file. Resume must
                // wait for its lease to finish cleaning up that file.
                entry.state =
                    if matches!(entry.state, State::Running) || entry.job.yielded.load(Relaxed) {
                        State::Pausing
                    } else {
                        State::Paused
                    };
                entry.job.cancel.cancel();
            }
            Self::Priority(priority) => entry.priority = priority,
            Self::Remove => {
                entry.job.cancel.cancel();
                // An active job keeps the slot until worker teardown.
                if matches!(entry.state, State::Pausing) {
                    entry.state = State::Running;
                }
                if !matches!(entry.state, State::Running) {
                    queue.retire(&entries.remove(i));
                }
                return Value::Null;
            }
        }
        view(entries, i)
    }
}

impl Queue {
    pub(super) fn load_index(&self) -> Result<()> {
        let root = &self.root;
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        if !root.try_exists()? {
            builder.create(root)?;
        }
        ensure!(
            fs::symlink_metadata(root)?.is_dir(),
            "Invalid history directory"
        );
        let index = root.join("queue.json");
        // A missing index is expected only before the first job. When files
        // exist, preserve the directory just like a malformed queue.
        let result = if index.try_exists()? {
            Self::read_index(&index)
        } else if self.has_output()? {
            Err(anyhow::anyhow!(
                "History index missing with retained outputs"
            ))
        } else {
            Ok(Vec::new())
        };
        let saved = match result {
            Ok(saved) => saved,
            // A failed read provides no evidence about the index contents.
            Err(error) if error.is::<std::io::Error>() => return Err(error),
            Err(error) => {
                let backup = root.with_file_name(format!(
                    "history.quarantine-{}-{:016x}",
                    now_ms(),
                    self.prefix
                ));
                fs::rename(root, &backup)?;
                tracing::error!(%error,path=%backup.display(),"Invalid history queue quarantined");
                builder.create(root)?;
                return Ok(());
            }
        };
        // Build a private set until the entire directory has been checked.
        // An I/O error drops all opened files and reservations on this attempt.
        let mut entries = Vec::with_capacity(saved.len());
        let now = now_ms();
        for s in saved {
            if s.expires_ms.is_some_and(|end| end <= now) {
                continue;
            }
            match self.restore(s.clone(), now) {
                Ok(e) => entries.push(e),
                Err(err) if err.is::<std::io::Error>() => return Err(err),
                Err(err) => {
                    self.isolate(&s)?;
                    tracing::warn!(id=s.id, %err,"Could not restore history request");
                }
            }
        }
        self.sweep_orphans(entries.iter().map(|e| e.job.id.clone()).collect())?;
        self.trim(&mut entries);
        dispatch(&mut entries);
        *self.entries.lock().unwrap() = entries;
        // No jobs have been published yet. Persist changed checkpoints now
        // so repeated restarts cannot mint a fresh failure lifetime. On a
        // transient write failure the normal index retry remains armed.
        if self.dirty.load(Relaxed) {
            self.reassert_index();
        }
        Ok(())
    }

    fn has_output(&self) -> Result<bool> {
        for item in fs::read_dir(&self.root)? {
            let item = item?;
            if artifact_id(&item.file_name()).is_some() && item.file_type()?.is_file() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn read_index(index: &Path) -> Result<Vec<Saved>> {
        use io::Read;

        let meta = fs::symlink_metadata(index)?;
        ensure!(
            meta.is_file() && meta.len() <= INDEX_LIMIT as u64,
            "Invalid history queue file"
        );
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        File::open(index)?
            .take(INDEX_LIMIT as u64 + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= INDEX_LIMIT, "Oversized history queue file");
        let saved: Vec<Saved> = serde_json::from_slice(&bytes).context("Invalid history queue")?;
        ensure!(
            saved.len() <= WAITING + FINISHED + 1,
            "Oversized history queue"
        );
        let mut seen = HashSet::new();
        for s in &saved {
            ensure!(valid(&s.id) && seen.insert(&s.id), "Invalid history job ID");
        }
        Ok(saved)
    }

    pub(in crate::api::history) fn path(&self, id: &str) -> PathBuf {
        self.root.join(format!("{id}.ndjson.gz"))
    }

    // Preserve one unrecognized request and any existing bytes before the
    // orphan sweep. Never move successfully restored jobs out of the queue.
    fn isolate(&self, saved: &Saved) -> Result<()> {
        let source = self.path(&saved.id);
        match fs::symlink_metadata(&source) {
            Ok(_) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        let backup = self.root.with_file_name(format!(
            "history.quarantine-{}-{:016x}-{}",
            now_ms(),
            self.prefix,
            saved.id
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&backup)?;
        files::replace(
            &backup.join("queue.json"),
            &serde_json::to_vec(std::slice::from_ref(saved))?,
        )?;
        let target = backup.join(format!("{}.ndjson.gz", saved.id));
        fs::rename(&source, &target)?;
        files::sync_parent(&target)?;
        files::sync_parent(&backup)?;
        files::sync_parent(&source)?;
        tracing::error!(id=saved.id, path=%backup.display(), "History file isolated");
        Ok(())
    }

    // Called by the blocking reader on a failed digest or truncated file.
    // Invalidate only the exact generation it opened. A late read from an
    // expired or rebuilt export must never affect a newer one with this ID.
    pub(in crate::api::history) fn invalidate(&self, file: &Arc<Artifact>) {
        let _writer = self.persist_lock.lock().unwrap();
        let saved = {
            let mut entries = self.entries.lock().unwrap();
            let Some(entry) = entries.iter_mut().find(|e| {
                matches!(
                    &e.state,
                    State::Finished { result: Ok(found), .. } if Arc::ptr_eq(found, file)
                )
            }) else {
                return;
            };
            let Some(saved) = Saved::from_entry(entry) else {
                return;
            };
            entry.job.reset_checkpoint();
            entry.state = State::Finished {
                at: Instant::now(),
                expires_ms: now_ms() + TTL.as_millis() as u64,
                result: Err("History file failed verification. Retry to rebuild.".into()),
            };
            saved
        };
        if let Err(error) = self.isolate(&saved) {
            tracing::error!(id=saved.id, %error, "Could not isolate damaged history output");
        }
        if let Err(error) = self.commit() {
            self.dirty.store(true, Relaxed);
            tracing::error!(id=saved.id, %error, "Could not save damaged history status");
        }
    }

    fn restore(&self, mut saved: Saved, now: u64) -> Result<Entry> {
        saved.request.conversion = saved.conversion;
        saved.request.priority = saved.priority;
        // The system clock may still be behind its admission time after a
        // reboot. Validate local bytes against a valid prior wall clock. The
        // execution path always rechecks live time and exchange retention.
        let mut plan = saved
            .request
            .clone()
            .restore_plan(now.max(saved.created_ms))?;
        let future = saved
            .request
            .to_ms
            .map_or(saved.request.from_ms >= now, |end| end > now);
        let legacy_boundaries = !saved.okx_boundary_checked
            && plan.request.exchange == "okx"
            && plan.request.feed.is_trade()
            && !plan.archives.is_empty();
        // Pre-versioned queues were written with trade schema 1 and
        // observation schema 2. Never infer their version from a newer catalog.
        let stored = saved
            .schema_version
            .unwrap_or(if plan.request.feed.is_trade() { 1 } else { 2 });
        let ready = saved.expires_ms.is_some() && saved.error.is_none();
        if ready {
            // Keep the exact bytes downloadable by ID. The schema participates
            // in matching, so a new request cannot reuse incompatible output.
            plan.schema_version = stored;
        } else if stored != plan.schema_version || legacy_boundaries {
            // Do not append the current schema to a partial older export.
            tracing::warn!(
                id = saved.id,
                previous = stored,
                current = plan.schema_version,
                legacy_boundaries,
                "Restarting history conversion after a schema or archive boundary change"
            );
            saved.progress = saved.progress.without_output(&plan.request);
            saved.members.clear();
            saved.integrity.clear();
        }
        let mut job = self.make_job(
            &plan,
            false,
            saved.id.clone(),
            saved.created_ms,
            None,
            saved.refresh,
        );
        if ready && legacy_boundaries {
            // Keep the original artifact available by ID only. Neither full
            // cache hits nor period reuse may restore the old edge behavior.
            Arc::get_mut(&mut job)
                .expect("Unpublished job")
                .legacy_boundaries = true;
        }
        let cp = saved.progress;
        ensure!(cp.periods <= plan.archives.len(), "Invalid checkpoint");
        ensure!(!ready || cp.bytes > 0, "Empty ready file metadata");
        ensure!(
            cp.kline.is_none() || cp.bytes == 0 || !saved.integrity.is_empty(),
            "Missing Kline checkpoint digest"
        );
        ensure!(
            saved.integrity.is_empty()
                || members::DigestBlock::complete(&saved.integrity, cp.bytes),
            "Invalid history digest boundaries"
        );
        let path = self.path(&job.id);
        let reopen = || -> Result<File> {
            let meta = fs::symlink_metadata(&path)?;
            ensure!(
                meta.is_file() && meta.len() >= cp.bytes && (!ready || meta.len() == cp.bytes),
                "History file size mismatch"
            );
            let truncate = meta.len() > cp.bytes;
            let f = File::options().read(true).write(truncate).open(&path)?;
            if truncate {
                // Only unfinished jobs can have an uncommitted suffix.
                f.set_len(cp.bytes)?;
            }
            job.storage.lock().unwrap().restore_existing(cp.bytes)?;
            Ok(f)
        };
        let mut file = None;
        if cp.bytes > 0 {
            match reopen() {
                Ok(f) => file = Some(f),
                Err(err)
                    if err
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() != std::io::ErrorKind::NotFound) =>
                {
                    return Err(err);
                }
                Err(err) => {
                    tracing::warn!(id=job.id,%err,"Could not reopen history output");
                    self.isolate(&saved)?;
                    job.restore_progress(cp.without_output(&plan.request));
                    saved.error = Some("History file unavailable. Retry to rebuild.".into());
                    saved.error_status = Some(StatusCode::CONFLICT.as_u16());
                    // An outstanding exchange cooldown still governs retry.
                    saved.retry_at_ms = saved.retry_at_ms.filter(|t| *t > now);
                    saved
                        .expires_ms
                        .get_or_insert(now.saturating_add(TTL.as_millis() as u64));
                    self.dirty.store(true, Relaxed);
                }
            }
        } else if path.try_exists()? {
            fs::remove_file(&path)?;
        }
        if cp.bytes == 0 || file.is_some() {
            job.restore_progress(cp);
            job.restore_members(saved.members, &plan, cp);
            job.restore_digests(saved.integrity);
            if !ready && cp.bytes > 0 && job.digest_blocks(cp.bytes).is_empty() {
                // A pre-index checkpoint cannot provide a verified prefix.
                // Rebuild the incomplete export, keeping its ID and priority.
                tracing::warn!(
                    id = job.id,
                    "Restarting legacy history checkpoint without digests"
                );
                drop(file.take());
                fs::remove_file(&path)?;
                job.storage.lock().unwrap().truncate(0);
                job.reset_checkpoint();
            }
        }
        let state = if let Some(expires_ms) = saved.expires_ms {
            let remaining = Duration::from_millis(expires_ms.saturating_sub(now)).min(TTL);
            let result = match (saved.error, file) {
                (None, Some(file)) => Ok(Arc::new(Artifact {
                    file,
                    length: cp.bytes,
                    integrity: job.digest_blocks(cp.bytes),
                    filename: job.filename.clone(),
                    coverage: job.coverage(),
                    summary: job.summary(),
                    _storage: job.storage.clone(),
                })),
                (error, _) => Err(Failure {
                    message: error.unwrap_or_else(|| "Missing saved result.".into()),
                    status: saved.error_status,
                    retry_at_ms: saved.retry_at_ms,
                }),
            };
            State::Finished {
                at: Instant::now()
                    .checked_sub(TTL - remaining)
                    .unwrap_or_else(Instant::now),
                expires_ms,
                result,
            }
        } else if saved.paused || future {
            if !saved.paused {
                tracing::warn!(
                    id = saved.id,
                    "History job paused after clock rollback. Resume after UTC synchronization."
                );
            }
            State::Paused
        } else {
            State::Queued
        };
        Ok(Entry {
            job,
            priority: saved.priority,
            queued_at: Instant::now(),
            state,
        })
    }

    pub(super) fn restart(self: &Arc<Self>, app: &App) {
        let slots: Vec<_> = self
            .entries
            .lock()
            .unwrap()
            .iter()
            .filter(|e| matches!(e.state, State::Running | State::Queued))
            .map(|e| self.permit(e.job.clone()))
            .collect();
        for slot in slots {
            super::super::jobs::launch(app.clone(), app.tokens.admin_session(), slot);
        }
    }

    // Scan only at startup or while orphan cleanup is blocked. At runtime
    // persist_lock excludes new background jobs. Snapshot both sets together
    // so an expiring job cannot disappear between them. The set is bounded
    // by the queue limits even if the directory has millions of stale files.
    fn clean_orphans(&self) -> Result<()> {
        let owned: HashSet<_> = {
            let entries = self.entries.lock().unwrap();
            let pending = self.removals.lock().unwrap();
            debug_assert_eq!(pending.in_flight, 0);
            entries
                .iter()
                .map(|e| e.job.id.clone())
                .chain(pending.files.iter().map(|item| item.id.clone()))
                .collect()
        };
        self.sweep_orphans(owned)
    }

    fn sweep_orphans(&self, owned: HashSet<String>) -> Result<()> {
        let mut bytes = 0u64;
        let mut count = 0usize;
        let mut failure = None;
        for item in fs::read_dir(&self.root)? {
            let item = item?;
            let name = item.file_name();
            let Some(id) = artifact_id(&name) else {
                continue;
            };
            if owned.contains(id) {
                continue;
            }
            let metadata = match item.metadata() {
                Ok(metadata) if metadata.is_file() => metadata,
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if let Err(error) = fs::remove_file(item.path())
                && error.kind() != std::io::ErrorKind::NotFound
            {
                count += 1;
                bytes = bytes
                    .checked_add(metadata.len())
                    .context("History orphan size overflow")?;
                failure.get_or_insert(error);
            }
        }
        let mut pending = self.removals.lock().unwrap();
        if let Some(error) = failure {
            let stale = pending.orphans.get_or_insert_with(|| {
                tracing::warn!(count, bytes, %error, "Could not remove orphaned history outputs, will retry");
                Orphans {
                    count,
                    storage: Reservation::new(&self.resources, &self.raw),
                    retry_at: Instant::now() + ORPHAN_RETRY,
                }
            });
            stale.storage.reconcile_existing(bytes)?;
            stale.count = count;
            stale.retry_at = Instant::now() + ORPHAN_RETRY;
        } else {
            pending.orphans = None;
        }
        Ok(())
    }

    // Caller owns persist_lock. Never hold the entries lock during file I/O.
    pub(super) fn commit(&self) -> Result<()> {
        self.dirty.store(false, Relaxed);
        let saved: Vec<_> = self
            .entries
            .lock()
            .unwrap()
            .iter()
            .filter_map(Saved::from_entry)
            .collect();
        self.write_index(&saved)?;
        self.sweep(&saved);
        Ok(())
    }

    // A directory sync can fail after rename. Reassert the unchanged
    // queue while holding persist_lock and retry if storage is still down.
    pub(super) fn reassert_index(&self) {
        if self.commit().is_err() {
            self.dirty.store(true, Relaxed);
        }
    }

    // Never publish a checkpoint which recovery would quarantine for size.
    fn replace_index(&self, saved: &[Saved]) -> Result<()> {
        ensure!(
            saved.len() <= WAITING + FINISHED + 1,
            "Oversized history queue"
        );
        let mut bytes = IndexBytes(Vec::new());
        serde_json::to_writer(&mut bytes, saved)?;
        files::replace(&self.root.join("queue.json"), &bytes.0)
    }

    fn write_index(&self, saved: &[Saved]) -> Result<()> {
        if let Err(error) = self.replace_index(saved) {
            self.index_retry.lock().unwrap().failed();
            self.dirty.store(true, Relaxed);
            return Err(error);
        }
        *self.index_retry.lock().unwrap() = Backoff::default();
        // A worker can finish while this index is syncing. Publish only
        // results included in this exact write, never a later completion.
        // All edits, retries and generation changes hold persist_lock.
        let mut entries = self.entries.lock().unwrap();
        for entry in entries.iter_mut() {
            let State::Finalizing(file) = &entry.state else {
                continue;
            };
            let Some(expires_ms) = saved
                .iter()
                .find(|s| s.id == entry.job.id && s.error.is_none())
                .and_then(|s| s.expires_ms)
            else {
                continue;
            };
            entry.state = State::Finished {
                at: Instant::now(),
                expires_ms,
                result: Ok(file.clone()),
            };
        }
        self.trim(&mut entries);
        Ok(())
    }

    // Only called under persist_lock after the last worker lease was dropped.
    // The queue lock is free during disk I/O. A failed rollback keeps its
    // reservation and is retried by the next sweep or explicit resume.
    pub(super) fn trim_output(&self, job: &Job) -> Result<()> {
        let committed = job.checkpoint.lock().unwrap().bytes;
        let path = self.path(&job.id);
        if committed == 0 {
            if let Err(error) = fs::remove_file(&path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                return Err(error.into());
            }
        } else {
            // Only trim an uncommitted suffix. Missing or short files have
            // no suffix to trim. Let the worker reject the damaged prefix
            // on resume instead of retrying cleanup forever.
            match fs::symlink_metadata(&path) {
                Ok(meta) => {
                    ensure!(meta.is_file(), "Invalid history checkpoint");
                    if meta.len() > committed {
                        File::options().write(true).open(path)?.set_len(committed)?;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        job.storage.lock().unwrap().truncate(committed);
        *job.pending_trim.lock().unwrap() = None;
        Ok(())
    }

    fn trim_pending(&self) {
        let pending: Vec<_> = self
            .entries
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.job.pending_trim.lock().unwrap().is_some_and(Backoff::due))
            .map(|e| e.job.clone())
            .collect();
        for job in pending {
            if let Err(error) = self.trim_output(&job) {
                job.pending_trim
                    .lock()
                    .unwrap()
                    .get_or_insert_default()
                    .failed();
                tracing::warn!(id=job.id, %error, "Could not roll back history output");
            }
        }
    }

    fn sweep(&self, saved: &[Saved]) {
        self.trim_pending();
        self.unlink_outputs(Some(saved));
    }

    fn unlink_outputs(&self, committed: Option<&[Saved]>) {
        // No queue lock during unlink. A job can expire while the index is
        // syncing. If that index still names it, wait for the next commit.
        // Open readers keep an independent reference until their last read.
        let mut removals = {
            let mut pending = self.removals.lock().unwrap();
            pending.in_flight = pending.files.len();
            std::mem::take(&mut pending.files)
        };
        removals.retain_mut(|item| {
            if let Some(saved) = committed {
                if saved.iter().any(|s| s.id == item.id) {
                    item.retry = None;
                    self.dirty.store(true, Relaxed);
                    return true;
                }
            } else if item.retry.is_none() {
                // A new removal can arrive while retrying an older unlink.
                return true;
            }
            if item.retry.is_some_and(|retry| !retry.due()) {
                return true;
            }
            let path = self.path(&item.id);
            let unlink = fs::symlink_metadata(&path).and_then(|meta| {
                if !meta.is_file() {
                    return Err(std::io::Error::other("Invalid history output path"));
                }
                fs::remove_file(path)
            });
            if let Err(error) = unlink
                && error.kind() != std::io::ErrorKind::NotFound
            {
                if item.retry.is_none() {
                    tracing::warn!(id=item.id, %error, "Could not remove history output, will retry");
                }
                item.retry.get_or_insert_default().failed();
                return true;
            }
            false
        });
        let retry_orphans = {
            let mut pending = self.removals.lock().unwrap();
            pending.in_flight = 0;
            pending.files.extend(removals);
            pending.orphans.as_mut().is_some_and(|o| {
                let now = Instant::now();
                if now < o.retry_at {
                    return false;
                }
                o.retry_at = now + ORPHAN_RETRY;
                true
            })
        };
        if retry_orphans && let Err(error) = self.clean_orphans() {
            tracing::warn!(%error, "Could not retry history orphan cleanup");
        }
    }

    pub(in crate::api::history) async fn edit(
        self: &Arc<Self>,
        id: String,
        edit: Edit,
    ) -> Result<Value, ApiError> {
        let q = self.clone();
        let guard = self.mutations.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _writer = q.persist_lock.lock().unwrap();
            let mut saved: Vec<_> = {
                let mut entries = q.entries.lock().unwrap();
                let i = lookup(&entries, &id)?;
                edit.validate(&entries[i])?;
                // A direct request has no durable state or named output.
                if entries[i].job.direct {
                    return Ok(edit.apply(&q, &mut entries, i));
                }
                entries.iter().filter_map(Saved::from_entry).collect()
            };
            // Stage only the index. Cancellation cannot be rolled back.
            let target = saved.iter_mut().find(|s| s.id == id);
            match edit {
                Edit::Remove => saved.retain(|s| s.id != id),
                Edit::Priority(priority) => target.ok_or_else(unknown)?.priority = priority,
                Edit::Pause => target.ok_or_else(unknown)?.paused = true,
            }
            if let Err(error) = q.write_index(&saved) {
                q.reassert_index();
                return Err(error.into());
            }
            // A worker can finish or be dispatched during fsync. Recheck
            // eligibility before acting on a job that may now be running.
            let result = {
                let mut entries = q.entries.lock().unwrap();
                lookup(&entries, &id).and_then(|i| {
                    edit.validate(&entries[i])?;
                    Ok(edit.apply(&q, &mut entries, i))
                })
            };
            if result.is_err() {
                if let Err(error) = q.commit() {
                    q.dirty.store(true, Relaxed);
                    return Err(error.into());
                }
            } else {
                q.sweep(&saved);
            }
            result
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    pub(in crate::api::history) async fn resume(
        self: &Arc<Self>,
        id: &str,
        retry: bool,
    ) -> Result<(Value, Permit), ApiError> {
        let q = self.clone();
        let id = id.to_owned();
        let guard = self.mutations.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            // No other index writer may capture this attempt before commit.
            let _writer = q.persist_lock.lock().unwrap();
            let (view, slot, previous) = q.begin_resume(&id, retry)?;
            if let Err(error) = q.commit() {
                let mut entries = q.entries.lock().unwrap();
                // A concurrent, explicit pause or deletion takes precedence.
                if !slot.job.cancel.is_cancelled()
                    && let Some(entry) = entries.iter_mut().find(|e| Arc::ptr_eq(&e.job, &slot.job))
                {
                    *entry = previous;
                    dispatch(&mut entries);
                }
                // Lease::drop uses identity, so it cannot remove the restored
                // entry. Reassert it before admitting an identical request.
                drop(entries);
                drop(slot);
                q.reassert_index();
                return Err(error.into());
            }
            Ok((view, slot))
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    async fn persist(self: &Arc<Self>, checkpoint: bool) -> Result<(), ApiError> {
        let q = self.clone();
        let guard = self.mutations.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _writer = q.persist_lock.lock().unwrap();
            // Worker teardown and the timer can race to save the same change.
            // A failed cleanup must not cause an index rewrite. Explicit
            // checkpoints and user edits do not wait for the retry timer.
            if !checkpoint && (!q.dirty.load(Relaxed) || !q.index_retry.lock().unwrap().due()) {
                q.trim_pending();
                q.unlink_outputs(None);
                return Ok(());
            }
            let result = q.commit();
            if result.is_err() {
                q.dirty.store(true, Relaxed);
            }
            result
        })
        .await
        .map_err(anyhow::Error::from)??;
        Ok(())
    }

    pub(in crate::api::history) async fn save(self: &Arc<Self>) -> Result<(), ApiError> {
        self.persist(true).await
    }

    pub(in crate::api::history) async fn save_logged(self: &Arc<Self>) {
        if let Err(error) = self.persist(false).await {
            self.dirty.store(true, Relaxed);
            tracing::error!(?error, "Could not save history queue");
        }
    }
}

#[tokio::test]
async fn admitted_year_survives_default_limits_on_resume_and_retry() -> Result<()> {
    // No network or generated records. Admission pins the calendar even
    // when the recorder reopens with its original 31-day default.
    for (feed, source, periods) in [("trades", "archive", 366), ("kline", "samples", 0)] {
        let dir = tempfile::tempdir()?;
        let q = Queue::open(dir.path())?;
        let request: Request = serde_json::from_value(json!({
            "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
            "feed":feed, "source":source, "from_ms":1_704_067_200_000u64,
            "to_ms":1_735_689_600_000u64
        }))?;
        assert!(request.clone().plan(now_ms()).is_err());
        let plan = request.plan_with_limits(now_ms(), RangeLimits::MAX)?;
        let (_, slot) = q.submit_background(&plan).unwrap();
        let slot = slot.unwrap();
        let id = slot.job.id.clone();
        assert_eq!(slot.job.execution_plan(now_ms())?.archives.len(), periods);
        q.edit(id.clone(), Edit::Pause).await.unwrap();
        drop(slot);
        drop(q);

        let q = Queue::open(dir.path())?;
        assert_eq!(q.detail(&id).unwrap()["state"], "paused");
        let (_, resumed) = q.resume(&id, false).await.unwrap();
        assert_eq!(
            resumed.job.execution_plan(now_ms())?.archives.len(),
            periods
        );
        // A worker dropping its permit without publishing fails the job.
        drop(resumed);
        let (_, retried) = q.resume(&id, true).await.unwrap();
        assert_eq!(
            retried.job.execution_plan(now_ms())?.archives.len(),
            periods
        );
    }
    Ok(())
}

#[test]
fn index_bounds_are_checked_before_publish_and_restore() -> Result<()> {
    use io::Write;

    let dir = tempfile::tempdir()?;
    let q = Queue::open(dir.path())?;
    let index = q.root.join("queue.json");
    let _permit = tests::submit(&q, Priority::Normal, false).unwrap();
    q.commit()?;
    let mut saved = Queue::read_index(&index)?;
    // Pad a valid index past the old cutoff without fabricating data.
    File::options()
        .append(true)
        .open(&index)?
        .write_all(&vec![b' '; 1 << 20])?;
    assert_eq!(Queue::read_index(&index)?.len(), 1);
    let original = fs::metadata(&index)?.len();
    saved[0].error = Some(" ".repeat(INDEX_LIMIT));
    assert!(q.write_index(&saved).is_err());
    assert_eq!(fs::metadata(&index)?.len(), original);
    File::options()
        .write(true)
        .open(&index)?
        .set_len(INDEX_LIMIT as u64 + 1)?;
    assert!(Queue::read_index(&index).is_err());
    Ok(())
}

#[tokio::test]
async fn clock_rollback_preserves_ready_files_and_pauses_future_queries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let q = Queue::open(dir.path())?;
    let (slot, bytes) = tests::finish_captured_trade(&q);
    let id = slot.job.id.clone();
    drop(slot);
    let waiting = tests::submit(&q, Priority::Normal, false).unwrap();
    q.save().await.unwrap();
    let saved = Queue::read_index(&q.root.join("queue.json"))?;
    drop(waiting);
    drop(q);

    let restored = Queue::build(dir.path().join("history"))?;
    for request in saved {
        let before = request.request.from_ms - 1;
        let entry = restored.restore(request, before)?;
        if entry.job.id == id {
            assert!(matches!(entry.state, State::Finished { result: Ok(_), .. }));
            assert_eq!(fs::read(restored.path(&id))?, bytes);
        } else {
            assert!(matches!(entry.state, State::Paused));
            assert!(entry.job.execution_plan(before).is_err());
            assert!(entry.job.execution_plan(now_ms()).is_ok());
        }
    }
    Ok(())
}

#[tokio::test]
async fn legacy_okx_outputs_remain_downloadable_but_cannot_seed_new_exports() -> Result<()> {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    let catalog: Value =
        serde_json::from_str(include_str!("../../../../web/history-schemas.json"))?;
    let example = &catalog["okx.futures.trades.archive"]["example"];
    let row: Value = serde_json::from_str(example["row"].as_str().unwrap())?;
    let start = row["trade_ms"].as_u64().unwrap();
    let request: Request = serde_json::from_value(json!({
        "exchange":"okx", "market":"futures", "symbol":example["symbol"], "feed":"trades",
        "source":"archive", "from_ms":start, "to_ms":start + 1
    }))?;
    let plan = request.plan(now_ms())?;
    let dir = tempfile::tempdir()?;
    let q = Queue::open(dir.path())?;
    let (view, slot) = q.submit_background(&plan).unwrap();
    let id = view["id"].as_str().unwrap();
    let index = q.root.join("queue.json");
    let path = q.path(id);
    let mut saved: Value = serde_json::from_slice(&fs::read(&index)?)?;
    drop(slot);
    drop(q);
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    serde_json::to_writer(&mut encoder, &row)?;
    encoder.write_all(b"\n")?;
    let bytes = encoder.finish()?;
    fs::write(&path, &bytes)?;
    let record = &mut saved[0];
    record
        .as_object_mut()
        .unwrap()
        .remove("okx_boundary_checked");
    record["progress"]["bytes"] = json!(bytes.len());
    record["progress"]["rows"] = json!(1);
    record["expires_ms"] = json!(now_ms() + TTL.as_millis() as u64);
    fs::write(&index, serde_json::to_vec(&saved)?)?;
    for _ in 0..2 {
        let restored = Queue::open(dir.path())?;
        assert_eq!(restored.detail(id).unwrap()["coverage"], "unverified");
        assert_eq!(restored.artifact(id).unwrap().length, bytes.len() as u64);
        assert!(restored.ready_archive(&plan).is_none());
        restored.save().await.unwrap();
        assert_eq!(fs::read(&path)?, bytes);
    }
    // Preserve the request, but never append a new period to a prefix
    // produced with different boundary rules.
    saved[0]["expires_ms"] = Value::Null;
    saved[0]["paused"] = json!(true);
    saved[0]["progress"]["periods"] = json!(1);
    fs::write(index, serde_json::to_vec(&saved)?)?;
    let restored = Queue::open(dir.path())?;
    let retry = restored.detail(id).unwrap();
    assert_eq!(retry["state"], "paused");
    assert_eq!(retry["checkpoint_files"], 0);
    assert_eq!(retry["rows"], 0);
    Ok(())
}

#[tokio::test]
async fn ready_requires_the_final_durable_index_including_the_last_member() -> Result<()> {
    use crate::exchange::recorded_trades;
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    // Real SOLUSDT records captured on adjacent UTC dates. Exercise one
    // and two members, including the case with no earlier output checkpoint.
    let catalog: Value =
        serde_json::from_str(include_str!("../../../../web/history-schemas.json"))?;
    let first = &recorded_trades()[0];
    let second: Value = serde_json::from_str(
        catalog["binance.futures.trades.recent"]["example"]["row"]
            .as_str()
            .unwrap(),
    )?;
    let rows = [serde_json::to_value(first)?, second];
    for n in 1..=2 {
        let dir = tempfile::tempdir()?;
        let q = Queue::open(dir.path())?;
        let request: Request = serde_json::from_value(json!({
            "exchange":"binance", "market":"futures", "symbol":"SOLUSDT", "feed":"trades",
            "source":"archive", "from_ms":first.trade_ms, "to_ms":rows[n-1]["trade_ms"].as_u64().unwrap() + 1
        }))?;
        let plan = request.plan(now_ms())?;
        assert_eq!(plan.archives.len(), n);
        let (_, slot) = q.submit_background(&plan).unwrap();
        let slot = slot.unwrap();
        let job = &slot.job;
        let id = job.id.clone();
        let path = q.path(&id);
        let mut output = File::create(&path)?;
        let mut bytes = Vec::new();
        let mut previous = Vec::new();
        for (i, archive) in plan.archives.iter().enumerate() {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
            serde_json::to_writer(&mut encoder, &rows[i])?;
            encoder.write_all(b"\n")?;
            let block = encoder.finish()?;
            output.write_all(&block)?;
            output.sync_data()?;
            bytes.extend_from_slice(&block);
            job.storage
                .lock()
                .unwrap()
                .grow(block.len() as u64)
                .unwrap();
            job.add_rows(1);
            job.add_output(block.len() as u64);
            job.downloaded();
            job.converted();
            job.hash_output(&block);
            // A completed encoder can outrun the spooler. A simultaneous
            // index save can see only the older committed boundary.
            let prefix = previous.len() as u64;
            assert_eq!(job.digest_blocks(prefix).len(), i);
            assert!(job.commit_period(archive, i + 1, prefix, None).is_err());
            assert_eq!(job.checkpoint.lock().unwrap().bytes, prefix);
            job.commit_period(archive, i + 1, bytes.len() as u64, None)?;
            if i + 1 != n {
                q.save().await.unwrap();
                previous.clone_from(&bytes);
            }
        }
        drop(output);
        let length = bytes.len() as u64;
        slot.finish(Ok(Arc::new(Artifact {
            file: File::open(&path)?,
            length,
            integrity: job.digest_blocks(length),
            filename: job.filename.clone(),
            coverage: job.coverage(),
            summary: job.summary(),
            _storage: job.storage.clone(),
        })));
        let index = q.root.join("queue.json");
        let stale = Queue::read_index(&index)?;
        drop(slot);
        // Completing an older in-flight write must not publish the result.
        q.write_index(&stale)?;
        let tmp = q.root.join("queue.tmp");
        fs::create_dir(&tmp)?;
        assert!(q.save().await.is_err());
        q.save_logged().await;
        assert_eq!(q.index_retry.lock().unwrap().failures, 1);
        assert_eq!(q.detail(&id).unwrap()["state"], "running");
        assert_eq!(q.detail(&id).unwrap()["finalizing"], true);
        assert!(q.artifact(&id).is_err());
        assert!(q.ready_archive(&plan).is_none());
        assert!(q.member(&plan, &plan.archives[0]).is_none());

        // Recovery from a copy of the files at this point can only use
        // the previous prefix. It has never been advertised as ready.
        let crash = tempfile::tempdir()?;
        let root = crash.path().join("history");
        fs::create_dir(&root)?;
        fs::copy(&index, root.join("queue.json"))?;
        fs::copy(&path, root.join(path.file_name().unwrap()))?;
        let restored = Queue::open(crash.path())?;
        assert!(restored.artifact(&id).is_err());
        assert_eq!(restored.detail(&id).unwrap()["checkpoint_files"], n - 1);
        if previous.is_empty() {
            assert!(!restored.path(&id).exists());
        } else {
            assert_eq!(fs::read(restored.path(&id))?, previous);
        }

        fs::remove_dir(tmp)?;
        q.index_retry.lock().unwrap().next = Some(Instant::now());
        q.save_logged().await;
        assert_eq!(q.detail(&id).unwrap()["state"], "ready");
        assert_eq!(q.artifact(&id).unwrap().length, length);
        drop(q);
        let q = Queue::open(dir.path())?;
        assert_eq!(q.detail(&id).unwrap()["state"], "ready");
        assert_eq!(q.artifact(&id).unwrap().integrity.len(), n);
        assert_eq!(fs::read(q.path(&id))?, bytes);
    }
    Ok(())
}

#[tokio::test]
async fn orphan_cleanup_respects_both_the_committed_index_and_live_queue() {
    use super::tests::submit;
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    let a = submit(&q, Priority::Low, false).unwrap();
    q.save().await.unwrap();
    let committed = Queue::read_index(&q.root.join("queue.json")).unwrap();
    // A concurrent removal and admission can occur while an index is
    // written. Neither output is an orphan during this sweep.
    let b = submit(&q, Priority::Low, false).unwrap();
    let first = q.path(&a.job.id);
    let second = q.path(&b.job.id);
    for path in [&first, &second] {
        // Output files are created before the first chunk is written.
        File::create(path).unwrap();
    }
    a.job.cancel.cancel();
    drop(a);
    q.unlink_outputs(None);
    assert!(first.exists() && second.exists());
    q.sweep(&committed);
    assert!(first.exists() && second.exists());
    q.save().await.unwrap();
    assert!(!first.exists() && second.exists());
}
