//! Retire a large expired prefix from the manifest immediately. A small
//! durable cutoff prevents any remaining folders from being read again
//! after a clock rollback, restart or change in retention.
use super::Store;
use anyhow::{Result, ensure};
use std::{
    collections::VecDeque,
    fs::{self, File},
    io::{ErrorKind, Read},
    path::Path,
};

const MARKER: &str = ".expiring";
pub(super) const BATCH: usize = 16;

#[derive(Default)]
pub(super) struct Pending {
    folders: VecDeque<(u64, u64)>,
    pub(super) bytes: u64,
}

pub(super) fn retire(dir: &Path, path: &Path) -> Result<()> {
    let retired = dir.join(super::RETIRED);
    fs::rename(path, &retired)?;
    fs::remove_dir_all(retired)?;
    Ok(())
}

fn finish(dir: &Path) -> Result<()> {
    // Commit all preceding directory removals before forgetting the cutoff.
    File::open(dir)?.sync_all()?;
    let path = dir.join(MARKER);
    fs::remove_file(&path)?;
    crate::files::sync_parent(&path)
}

pub(super) fn restore(dir: &Path, stream: &str, starts: &mut Vec<u64>) -> Result<()> {
    let path = dir.join(MARKER);
    match fs::symlink_metadata(&path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
        Ok(meta) => ensure!(meta.is_file() && meta.len() == 12, "Invalid expiry marker"),
    }
    let mut bytes = [0; 12];
    File::open(&path)?.read_exact(&mut bytes)?;
    let last = u64::from_le_bytes(bytes[..8].try_into().unwrap());
    ensure!(bytes == marker(stream, last), "Invalid expiry checksum");
    let count = starts.partition_point(|&start| start <= last);
    for start in starts.drain(..count) {
        retire(dir, &dir.join(start.to_string()))?;
        crate::watchdog::restore_progress();
    }
    finish(dir)
}

fn marker(stream: &str, start: u64) -> [u8; 12] {
    let mut bytes = [0; 12];
    bytes[..8].copy_from_slice(&start.to_le_bytes());
    let mut crc = crc32fast::Hasher::new();
    crc.update(stream.as_bytes());
    crc.update(&bytes[..8]);
    bytes[8..].copy_from_slice(&crc.finalize().to_le_bytes());
    bytes
}

impl Pending {
    pub(super) fn due(&self) -> bool {
        !self.folders.is_empty()
    }

    fn step(&mut self, dir: &Path) -> Result<usize> {
        let count = self.folders.len().min(BATCH);
        for (start, bytes) in self.folders.drain(..count) {
            retire(dir, &dir.join(start.to_string()))?;
            self.bytes -= bytes;
        }
        if count > 0 && !self.due() {
            finish(dir)?;
            *self = Self::default();
        }
        Ok(count)
    }

    pub(super) fn drain(&mut self, dir: &Path, progress: impl Fn()) -> Result<()> {
        while self.due() {
            self.step(dir)?;
            progress();
        }
        Ok(())
    }
}

impl Store {
    pub(super) fn expire(&mut self, now_ms: u64, restoring: bool) -> Result<()> {
        // Keep the interval overlapping the retention cutoff so no in-range rows are lost.
        let cutoff = now_ms.saturating_sub(self.retention);
        let mut expired = self.snapshots.partition_point(|s| s.end_ms <= cutoff);
        if restoring {
            // Replay may still need the newest published cursor.
            expired = expired.min(self.snapshots.len().saturating_sub(1));
            self.retire_prefix(expired, crate::watchdog::restore_progress)?;
            return Ok(());
        }
        // Reclaim space first, even when little room remains for a marker.
        let available = BATCH - self.expiry.step(&self.dir)?;
        if expired == 0 {
            return Ok(());
        }
        let immediate = expired.min(available);
        self.retire_prefix(immediate, || {})?;
        let deferred = expired - immediate;
        if deferred > 0 {
            let last = self.snapshots[deferred - 1].start_ms;
            crate::files::replace(&self.dir.join(MARKER), &marker(&self.stream, last))?;
            self.retire_keys(last);
            for s in self.snapshots.drain(..deferred) {
                self.numeric_stages.remove(&s.start_ms);
                self.expiry.folders.push_back((s.start_ms, s.bytes));
                self.expiry.bytes = self
                    .expiry
                    .bytes
                    .checked_add(s.bytes)
                    .ok_or_else(|| anyhow::anyhow!("Expired archive size overflow"))?;
            }
        }
        if self.snapshots.is_empty() {
            if self.recent.is_some() {
                super::recent::discard(&self.dir);
            }
            if self.active.is_none() {
                // An expired ID must not trigger a historical download covering
                // a long pause or an outage beyond the retention horizon.
                self.last_id = None;
                self.resume = None;
                if let Some(recent) = &mut self.recent {
                    *recent = super::Recent::default();
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{exchange::recorded_trades, model::IdPolicy};
    use std::cell::Cell;

    #[test]
    fn expired_prefix_is_hidden_immediately_and_reclaimed_in_bounded_batches() -> Result<()> {
        let mut cfg = super::super::tests::config();
        cfg.retention_hours = 1;
        let rows = recorded_trades();
        let first = &rows[0];
        let step = cfg.interval_ms();
        let end = (first.received_ms / step + 1) * step;
        let expiry = end + cfg.retention_ms();
        for mode in ["tick", "restart", "clear", "configure", "corrupt"] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let open = |now| Store::open(root, &cfg, now, IdPolicy::Sequential);
            let mut store = open(first.received_ms)?;
            assert!(store.append(first)?);
            store.tick(end)?;
            let saved = store.snapshots[0].clone();
            // Empty directories exercise the expiry state machine without
            // manufacturing archive payloads. Keep the real checkpoint last.
            for i in 1..=2 * BATCH {
                let mut slot = saved.clone();
                slot.start_ms -= i as u64 * step;
                slot.end_ms -= i as u64 * step;
                fs::create_dir(root.join(slot.start_ms.to_string()))?;
                store.snapshots.insert(0, slot);
            }
            let marker = root.join(MARKER);
            store.tick(expiry)?;
            assert!(store.snapshots.is_empty() && store.last_id().is_none());
            assert!(marker.is_file() && store.maintenance(expiry, false).blocking);
            assert_eq!(store.expiry.folders.len(), BATCH + 1);
            assert_eq!(store.current_bytes(), (BATCH + 1) as u64 * saved.bytes);
            match mode {
                "restart" => {
                    drop(store);
                    // A backward clock would otherwise revive the checkpoint.
                    store = open(end)?;
                    assert_eq!(store.integrity.quarantined_windows, 0);
                }
                "corrupt" => {
                    drop(store);
                    fs::write(&marker, [0; 12])?;
                    assert!(open(end).is_err());
                    assert!(root.join(saved.start_ms.to_string()).is_dir());
                    continue;
                }
                "clear" | "configure" => {
                    let progress = Cell::new(0);
                    let pulse = || progress.set(progress.get() + 1);
                    if mode == "clear" {
                        store.clear_windows(pulse)?;
                        store.clear(end)?;
                    } else {
                        let mut longer = cfg.clone();
                        longer.retention_hours = 48;
                        store.configure(&longer, end, pulse)?;
                    }
                    assert_eq!(progress.get(), 2);
                }
                _ => {
                    store.tick(expiry)?;
                    assert_eq!(store.current_bytes(), saved.bytes);
                    store.tick(expiry)?;
                }
            }
            assert!(store.snapshots.is_empty() && store.last_id().is_none());
            assert_eq!(store.current_bytes(), 0);
            assert!(!marker.exists() && !store.expiry.due());
            assert!(!root.join(saved.start_ms.to_string()).exists());
        }
        Ok(())
    }
}
