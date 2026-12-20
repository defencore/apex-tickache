//! Save requests, stable IDs and committed gzip boundaries only. No credentials,
//! remote URLs, uncommitted progress or direct HTTP sessions enter the journal.
use super::*;
use crate::files;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, fs, path::Path};

#[derive(Serialize, Deserialize, Clone, Copy, Default)]
pub(crate) struct Progress {
    pub periods: usize,
    pub bytes: u64,
    pub rows: u64,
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

#[derive(Serialize, Deserialize)]
struct Saved {
    id: String,
    request: Request,
    priority: Priority,
    conversion: Conversion,
    created_ms: u64,
    progress: Progress,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    members: Vec<members::Block>,
    paused: bool,
    expires_ms: Option<u64>,
    error: Option<String>,
}

impl Job {
    pub(in crate::api::history) fn progress(&self, periods: usize) -> Progress {
        Progress {
            periods,
            bytes: self.output.load(Relaxed),
            rows: self.rows.load(Relaxed),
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
        self.reused_periods.store(p.reused_periods, Relaxed);
        self.reused_files.store(p.reused_files, Relaxed);
        self.reused_bytes.store(p.reused_bytes, Relaxed);
        self.output.store(p.bytes, Relaxed);
        self.rows.store(p.rows, Relaxed);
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

impl Saved {
    fn from_entry(e: &Entry) -> Option<Self> {
        let job = &e.job;
        let paused = matches!(e.state, State::Paused | State::Pausing);
        if job.direct || (!paused && job.cancel.is_cancelled()) {
            return None;
        }
        let mut progress = *job.checkpoint.lock().unwrap();
        let (expires_ms, error) = match &e.state {
            State::Finished {
                expires_ms, result, ..
            } => {
                if result.is_ok() {
                    progress = job.progress(progress.periods);
                }
                (Some(*expires_ms), result.as_ref().err().cloned())
            }
            _ => (None, None),
        };
        Some(Self {
            id: job.id.clone(),
            request: job.request.clone(),
            priority: e.priority,
            conversion: job.conversion,
            created_ms: job.created_ms,
            progress,
            members: job.committed_members(progress),
            paused,
            expires_ms,
            error,
        })
    }
}

impl Queue {
    pub(crate) fn open(dir: &Path) -> Result<Arc<Self>> {
        super::super::export::validate_worker()?;
        let root = dir.join("history");
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        if !root.try_exists()? {
            builder.create(&root)?;
        }
        ensure!(
            fs::symlink_metadata(&root)?.is_dir(),
            "Invalid history directory"
        );
        let queue = Self::build(root)?;
        let index = queue.root.join("queue.json");
        if index.try_exists()? {
            let saved = match Self::read_index(&index) {
                Ok(saved) => saved,
                Err(error) => {
                    let backup = dir.join(format!(
                        "history.quarantine-{}-{:016x}",
                        now_ms(),
                        queue.prefix
                    ));
                    fs::rename(&queue.root, &backup)?;
                    tracing::error!(%error,path=%backup.display(),"Invalid history queue quarantined");
                    builder.create(&queue.root)?;
                    return Ok(queue);
                }
            };
            let mut entries = queue.entries.lock().unwrap();
            for s in saved {
                if s.expires_ms.is_some_and(|end| end <= now_ms()) {
                    continue;
                }
                match queue.restore(s) {
                    Ok(e) => entries.push(e),
                    Err(err) => tracing::warn!(%err,"Could not restore history request"),
                }
            }
            prune(&mut entries);
            dispatch(&mut entries);
        }
        queue.clean_files()?;
        Ok(queue)
    }

    fn read_index(index: &Path) -> Result<Vec<Saved>> {
        let meta = fs::symlink_metadata(index)?;
        ensure!(
            meta.is_file() && meta.len() <= 1 << 20,
            "Invalid history queue file"
        );
        let saved: Vec<Saved> =
            serde_json::from_slice(&fs::read(index)?).context("Invalid history queue")?;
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

    fn restore(&self, mut saved: Saved) -> Result<Entry> {
        saved.request.conversion = saved.conversion;
        saved.request.priority = saved.priority;
        let plan = saved.request.plan(now_ms())?;
        let job = self.make_job(&plan, false, saved.id, saved.created_ms, None);
        let cp = saved.progress;
        ensure!(cp.periods <= plan.archives.len(), "Invalid checkpoint");
        let path = self.path(&job.id);
        let reopen = || -> Result<File> {
            let meta = fs::symlink_metadata(&path)?;
            ensure!(
                meta.is_file() && meta.len() >= cp.bytes,
                "Missing history file data"
            );
            let f = File::options().read(true).write(true).open(&path)?;
            f.set_len(cp.bytes)?;
            job.storage
                .lock()
                .unwrap()
                .grow(cp.bytes)
                .map_err(|e| anyhow::anyhow!(e.1))?;
            Ok(f)
        };
        let mut file = None;
        if cp.bytes > 0 {
            match reopen() {
                Ok(f) => file = Some(f),
                Err(err) => {
                    tracing::warn!(id=job.id,%err,"Discarding invalid history output");
                    saved.error = Some("History file lost or too large. Retry to rebuild.".into());
                    saved.expires_ms = Some(now_ms() + TTL.as_millis() as u64);
                    if path.is_file() {
                        fs::remove_file(path)?;
                    }
                }
            }
        } else if path.try_exists()? {
            fs::remove_file(&path)?;
        }
        if cp.bytes == 0 || file.is_some() {
            job.restore_progress(cp);
            job.restore_members(saved.members, &plan, cp);
        }
        let state = if let Some(expires_ms) = saved.expires_ms {
            let remaining = Duration::from_millis(expires_ms.saturating_sub(now_ms())).min(TTL);
            let result = match (saved.error, file) {
                (None, Some(file)) => Ok(Arc::new(Artifact {
                    file,
                    length: cp.bytes,
                    filename: job.filename.clone(),
                    _storage: job.storage.clone(),
                })),
                (error, _) => Err(error.unwrap_or_else(|| "Missing saved result.".into())),
            };
            State::Finished {
                at: Instant::now()
                    .checked_sub(TTL - remaining)
                    .unwrap_or_else(Instant::now),
                expires_ms,
                result,
            }
        } else if saved.paused {
            State::Paused
        } else {
            State::Queued
        };
        Ok(Entry {
            job,
            priority: saved.priority,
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

    // Only remove files owned by this queue. Open readers keep their descriptor
    // and reservation even after the job disappears from the index.
    fn clean_files(&self) -> Result<()> {
        for item in fs::read_dir(&self.root)? {
            let item = item?;
            let name = item.file_name();
            let Some(id) = name
                .to_str()
                .and_then(|s| s.strip_suffix(".ndjson.gz"))
                .filter(|id| valid(id))
            else {
                continue;
            };
            let orphan = self.entries.lock().unwrap().iter().all(|e| {
                e.job.id != id
                    || (e.job.cancel.is_cancelled()
                        && !matches!(e.state, State::Paused | State::Pausing))
            });
            if orphan
                && let Err(error) = fs::remove_file(item.path())
                && error.kind() != std::io::ErrorKind::NotFound
            {
                return Err(error.into());
            }
        }
        Ok(())
    }

    pub(in crate::api::history) async fn save(self: &Arc<Self>) -> Result<(), ApiError> {
        let q = self.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _writer = q.persist_lock.lock().unwrap();
            q.dirty.store(false, Relaxed);
            let saved: Vec<_> = q
                .entries
                .lock()
                .unwrap()
                .iter()
                .filter_map(Saved::from_entry)
                .collect();
            files::replace(&q.root.join("queue.json"), &serde_json::to_vec(&saved)?)?;
            q.clean_files()
        })
        .await
        .map_err(anyhow::Error::from)??;
        Ok(())
    }

    pub(in crate::api::history) async fn save_logged(self: &Arc<Self>) {
        if let Err(error) = self.save().await {
            self.dirty.store(true, Relaxed);
            tracing::error!(?error, "Could not save history queue");
        }
    }
}
