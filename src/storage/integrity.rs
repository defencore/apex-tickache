//! Isolate damaged published windows and corrupt startup journals.
//! Only the single-owner writer or startup recovery may move a directory.
use super::{
    CURRENT, IdPolicy, META, QUARANTINE, Recent, Snapshot, Store, TradeId, archive_path, packed,
    repair,
};
use anyhow::{Result, ensure};
use flate2::bufread::GzDecoder;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, BufReader, Read, Take},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Default, Serialize)]
pub(crate) struct Status {
    pub quarantined_windows: u64,
    pub quarantined_journals: u64,
    last_quarantined_start_ms: Option<u64>,
    last_reason: Option<&'static str>,
    last_verified_start_ms: Option<u64>,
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
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn valid_ids(snapshot: &Snapshot, policy: IdPolicy) -> bool {
    match policy {
        IdPolicy::Sequential => {
            let (Some(first), Some(last)) = (snapshot.first_id.number(), snapshot.last_id.number())
            else {
                return false;
            };
            // Some gaps can precede the first row. Every skipped ID *inside*
            // this window must still be accounted for by its gap counter.
            last.checked_sub(first)
                .and_then(|n| n.checked_add(1))
                .and_then(|span| span.checked_sub(snapshot.rows))
                .is_some_and(|inside| inside <= snapshot.gaps && snapshot.gaps <= last)
        }
        IdPolicy::Opaque => {
            snapshot.gaps == 0
                && snapshot.first_id != TradeId::Absent
                && snapshot.last_id != TradeId::Absent
        }
        IdPolicy::Observation => snapshot.gaps == 0 && snapshot.recovered == 0,
    }
}

impl Status {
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
        interval: u64,
        policy: IdPolicy,
    ) -> Result<Option<Snapshot>> {
        let reason = match read_snapshot(dir, start) {
            Ok(s)
                if s.start_ms != start
                    || !start.is_multiple_of(interval)
                    || s.end_ms.checked_sub(start) != Some(interval)
                    || s.rows == 0
                    || s.bytes == 0
                    || !s.valid_index()
                    || s.recovered >= s.rows
                    || !valid_ids(&s, policy) =>
            {
                "metadata"
            }
            Ok(s) if s.packed => return Ok(Some(s)), // packed::load checked the complete footer.
            Ok(s) => match fs::symlink_metadata(archive_path(dir, &s)) {
                Ok(m) if m.is_file() && m.len() == s.bytes => return Ok(Some(s)),
                Ok(_) => "size",
                Err(e) if e.kind() == io::ErrorKind::NotFound => "missing",
                Err(e) => return Err(e.into()),
            },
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
    }
}

impl Store {
    pub(super) fn restore_legacy_tail(&mut self) -> Result<()> {
        // Legacy opaque archives can lack a persisted resume cursor. Do not
        // merge keys from a failed scan into the current deduplication history.
        while self.active.is_none()
            && let Some(last) = self.snapshots.last_mut()
        {
            if last.last_trade_ms.is_some() {
                break;
            }
            let mut recent = Recent::default();
            let mut end = None;
            let result = repair::scan_trades(&self.dir, last, |_, trade, _| {
                end = Some(trade.trade_ms);
                recent.insert(trade.key());
                Ok(())
            });
            match result {
                Ok(_) => {
                    last.last_trade_ms = end;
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
    pub(crate) fn checked(&mut self, report: Report) {
        let target = report.target;
        if target.generation != self.integrity.generation {
            return;
        }
        let Ok(i) = self
            .snapshots
            .binary_search_by_key(&target.start, |s| s.start_ms)
        else {
            return;
        };
        if !target.matches(&self.snapshots[i]) {
            return;
        }
        match report.outcome {
            Ok(None) => {
                self.integrity.verified_windows += 1;
                self.integrity.last_verified_start_ms = Some(target.start);
            }
            Ok(Some(reason)) => {
                // Even a read-only disk must not leave a known bad archive in the manifest.
                self.snapshots.remove(i);
                if let Err(error) = self.integrity.isolate(&self.dir, target.start, reason) {
                    self.integrity.note(target.start, reason);
                    self.integrity.check_errors += 1;
                    tracing::error!(%error, start_ms=target.start, "Window withdrawn but quarantine failed");
                }
                if i == self.snapshots.len() && self.active.is_none() {
                    self.mark_partial();
                }
            }
            Err(error) => {
                self.integrity.check_errors += 1;
                tracing::warn!(%error, start_ms=target.start, "Cannot verify published window");
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct Target {
    generation: u64,
    pub start: u64,
    recovered: u64,
    bytes: u64,
    hash: Option<String>,
    packed: bool,
}

pub(crate) struct Report {
    target: Target,
    outcome: Result<Option<&'static str>>,
}

enum Input {
    Hashed(Take<File>, Sha256),
    Legacy(Box<GzDecoder<BufReader<Take<File>>>>),
}

impl Target {
    pub fn new(s: &Snapshot, status: Status) -> Self {
        Self {
            generation: status.generation,
            start: s.start_ms,
            recovered: s.recovered,
            bytes: s.bytes,
            hash: s.sha256.clone(),
            packed: s.packed,
        }
    }

    fn matches(&self, s: &Snapshot) -> bool {
        self.start == s.start_ms
            && self.recovered == s.recovered
            && self.hash == s.sha256
            && self.bytes == s.bytes
            && self.packed == s.packed
    }

    fn open(&self, dir: &Path) -> Result<Input> {
        let snapshot = read_snapshot(dir, self.start)?;
        ensure!(self.matches(&snapshot), "Changed snapshot metadata");
        let path = archive_path(dir, &snapshot);
        let info = fs::symlink_metadata(&path)?;
        ensure!(
            info.is_file() && snapshot.valid_archive_size(info.len()),
            "Invalid gzip file"
        );
        let file = File::open(path)?;
        let reader = file.take(self.bytes);
        Ok(if self.hash.is_some() {
            Input::Hashed(reader, Sha256::new())
        } else {
            Input::Legacy(Box::new(GzDecoder::new(BufReader::new(reader))))
        })
    }

    // Globally serialized 1 MiB chunks keep large windows cancellable. No
    // worker mutex or writer permit is held while reading or sleeping.
    async fn scan(&self, dir: &Path) -> Result<Option<&'static str>> {
        static DISK: Semaphore = Semaphore::const_new(1);
        let mut input = {
            let _slot = DISK.acquire().await?;
            let dir = dir.to_owned();
            let target = self.clone();
            tokio::task::spawn_blocking(move || target.open(&dir)).await??
        };
        loop {
            let _slot = DISK.acquire().await?;
            let (next, complete) = tokio::task::spawn_blocking(move || {
                let mut buf = [0u8; 64 * 1024];
                for _ in 0..16 {
                    let n = match &mut input {
                        Input::Hashed(file, hash) => {
                            let n = file.read(&mut buf)?;
                            hash.update(&buf[..n]);
                            n
                        }
                        Input::Legacy(gzip) => gzip.read(&mut buf)?,
                    };
                    if n == 0 {
                        return Ok::<_, io::Error>((input, true));
                    }
                }
                Ok((input, false))
            })
            .await??;
            input = next;
            tokio::time::sleep(Duration::from_millis(63)).await;
            if complete {
                return match input {
                    Input::Hashed(reader, hash) => {
                        let digest = format!("{:x}", hash.finalize());
                        Ok((reader.limit() != 0 || self.hash.as_ref() != Some(&digest))
                            .then_some("sha256"))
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
        }
    }

    pub async fn check(self, dir: &Path) -> Report {
        let outcome = match self.scan(dir).await {
            Err(error) if invalid_data(&error) => Ok(Some(if self.hash.is_some() {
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
