//! Measure file allocation independently from logical cache counters. The
//! writer and HTTP handlers never traverse a directory for status requests.
use crate::{
    model::{Snapshot, now_ms},
    storage::QUARANTINE,
};
use std::{
    fs,
    io::{self, ErrorKind},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Semaphore, watch};

#[derive(Clone, Copy, Default)]
pub(super) struct Sample {
    pub allocated_bytes: Option<u64>,
    pub quarantine_bytes: Option<u64>,
    pub allocation_sample_ms: Option<u64>,
}

#[cfg(unix)]
fn allocated(file: &fs::Metadata) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(file.blocks().saturating_mul(512))
}

#[cfg(not(unix))]
fn allocated(_: &fs::Metadata) -> io::Result<u64> {
    Err(ErrorKind::Unsupported.into())
}

// One compact entry per immutable window. Recheck mutable windows and
// irregular files every pass. This cache is advisory, never a disk guard.
struct Window {
    start: u64,
    revision: u32,
    blocks: u32,
}

fn index(snapshots: &[Snapshot], previous: &[Window]) -> Vec<Window> {
    let mut old = previous.iter().peekable();
    let mut next = Vec::with_capacity(snapshots.len());
    for s in snapshots {
        if s.gaps != 0 || !s.interruptions.is_empty() {
            continue;
        }
        let revision = match (s.packed, s.sha256.as_deref(), s.metadata_crc32) {
            (true, Some(hash), _) => crc32fast::hash(hash.as_bytes()),
            (false, _, Some(crc)) => crc,
            _ => continue,
        } ^ u32::from(s.partial);
        let start = s.start_ms;
        while old.next_if(|w| w.start < start).is_some() {}
        let blocks = old
            .next_if(|w| w.start == start && w.revision == revision)
            .map_or(0, |w| w.blocks);
        next.push(Window {
            start,
            revision,
            blocks,
        });
    }
    next
}

// Count files at known layout depths and never follow symlinks.
struct Scan {
    stack: Vec<(fs::ReadDir, bool)>,
    total: u64,
    quarantine: u64,
    windows: Vec<Window>,
    pending: Option<(usize, u64)>,
}

impl Scan {
    fn step(&mut self) -> io::Result<bool> {
        let top = self.stack.len() == 1;
        let (dir, quarantined) = self.stack.last_mut().unwrap();
        let Some(entry) = dir.next() else {
            self.stack.pop();
            if self.stack.len() == 1
                && let Some((i, before)) = self.pending.take()
            {
                self.windows[i].blocks = ((self.total - before) / 512).try_into().unwrap_or(0);
            }
            return Ok(false);
        };
        let entry = entry?;
        let quarantined = *quarantined;
        let window = if top && !self.windows.is_empty() {
            entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u64>().ok())
                .and_then(|start| self.windows.binary_search_by_key(&start, |w| w.start).ok())
        } else {
            None
        };
        if let Some(i) = window
            && self.windows[i].blocks != 0
            && entry.file_type()?.is_dir()
        {
            self.total = self
                .total
                .saturating_add(u64::from(self.windows[i].blocks) * 512);
            return Ok(true);
        }
        let info = entry.metadata()?;
        if info.is_dir() && self.stack.len() < 3 {
            let quarantine = quarantined || (top && entry.file_name() == QUARANTINE);
            self.stack.push((fs::read_dir(entry.path())?, quarantine));
            if let Some(i) = window {
                self.pending = Some((i, self.total));
            }
        } else if info.is_file() {
            let bytes = allocated(&info)?;
            self.total = self.total.saturating_add(bytes);
            if quarantined {
                self.quarantine = self.quarantine.saturating_add(bytes);
            }
        }
        Ok(false)
    }

    fn batch(mut self) -> io::Result<Self> {
        // Keep the 128-step budget for disk operations. Directory entries
        // already accounted for only need a name lookup and a type check.
        let mut slow = 0;
        for _ in 0..1024 {
            if self.stack.is_empty() || slow == 128 {
                break;
            }
            match self.step() {
                Ok(true) => continue,
                Ok(false) => (),
                // Seals and retirements rename entries during the scan.
                // Do not cache partial counts or restart the entire tree.
                Err(e) if e.kind() == ErrorKind::NotFound => self.pending = None,
                Err(e) => return Err(e),
            }
            slow += 1;
        }
        Ok(self)
    }
}

async fn measure(
    root: PathBuf,
    snapshots: Arc<Vec<Snapshot>>,
    previous: Vec<Window>,
) -> io::Result<(Sample, Vec<Window>)> {
    static DISK: Semaphore = Semaphore::const_new(1);
    // Release the pinned manifest before the first wait between batches.
    let mut scan = tokio::task::spawn_blocking(move || -> io::Result<Scan> {
        Ok(Scan {
            stack: vec![(fs::read_dir(root)?, false)],
            total: 0,
            quarantine: 0,
            pending: None,
            windows: index(&snapshots, &previous),
        })
    })
    .await??;
    while !scan.stack.is_empty() {
        let _slot = DISK
            .acquire()
            .await
            .expect("allocation semaphore is never closed");
        scan = tokio::task::spawn_blocking(move || scan.batch()).await??;
        // Bound total metadata traffic across all subscriptions.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok((
        Sample {
            allocated_bytes: Some(scan.total),
            quarantine_bytes: Some(scan.quarantine),
            allocation_sample_ms: Some(now_ms()),
        },
        scan.windows,
    ))
}

pub(super) fn monitor(
    root: PathBuf,
    snapshots: impl Fn() -> Arc<Vec<Snapshot>> + Send + 'static,
) -> watch::Receiver<Sample> {
    let (tx, rx) = watch::channel(Sample::default());
    tokio::spawn(async move {
        let mut previous = Vec::new();
        let mut passes = 0;
        loop {
            tokio::select! {
                _ = tx.closed() => break,
                sample = measure(root.clone(),snapshots(),std::mem::take(&mut previous)) => match sample {
                    Ok((sample,windows)) => {
                        tx.send_replace(sample);
                        // Periodically reconcile with external file changes.
                        passes = (passes + 1) % 30;
                        if passes != 0 { previous = windows; }
                    }
                    Err(_) => {
                        tx.send_replace(Sample::default());
                    }
                }
            }
            tokio::select! {
                _ = tx.closed() => break,
                _ = tokio::time::sleep(Duration::from_secs(60)) => {}
            }
        }
    });
    rx
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[tokio::test]
    async fn allocation_cache_reuses_unchanged_windows_and_drops_retired_ones() -> anyhow::Result<()>
    {
        use crate::{
            exchange::recorded_trades,
            model::{Feed, IdPolicy, Market, Subscription},
            storage::Store,
        };
        let dir = tempfile::tempdir()?;
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let split = rows.partition_point(|row| row.received_ms == rows[0].received_ms);
        let first = &rows[split - 1];
        let last = &rows[split];
        let mut store = Store::open(dir.path(), &cfg, first.received_ms, IdPolicy::Sequential)?;
        store.append(first)?;
        store.append(last)?;
        store.tick(last.received_ms + cfg.interval_ms())?;
        let root = dir.path().to_owned();
        let list = Arc::new(store.snapshots().to_vec());
        // The real captures straddle an ID gap. Only the first window is
        // stable. A repair may still replace the second one.
        assert_eq!(list.len(), 2);
        assert!(list[1].gaps > 0);
        let (initial, windows) = measure(root.clone(), list.clone(), Vec::new()).await?;
        assert_eq!(windows.len(), 1);
        assert_eq!(windows[0].start, list[0].start_ms);
        assert_ne!(windows[0].blocks, 0);
        let unchanged = index(&list, &windows);
        assert_eq!(unchanged[0].blocks, windows[0].blocks);
        let (cached, windows) = measure(root.clone(), list.clone(), windows).await?;
        assert_eq!(cached.allocated_bytes, initial.allocated_bytes);
        store.tick(list[0].end_ms + cfg.retention_ms())?;
        let list = Arc::new(store.snapshots().to_vec());
        let (expired, windows) = measure(root.clone(), list.clone(), windows).await?;
        assert!(windows.is_empty());
        let (full, _) = measure(root, list, Vec::new()).await?;
        assert_eq!(expired.allocated_bytes, full.allocated_bytes);
        assert!(expired.allocated_bytes < initial.allocated_bytes);
        Ok(())
    }

    #[tokio::test]
    async fn includes_quarantine_and_ignores_links() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("current");
        let evidence = dir.path().join(QUARANTINE).join("damaged");
        fs::create_dir_all(&source)?;
        fs::create_dir_all(&evidence)?;
        let capture = include_bytes!("../../tests/data/futures-trades.json");
        let file = source.join("capture.json");
        let saved = evidence.join("capture.json");
        fs::write(&file, capture)?;
        fs::write(&saved, capture)?;
        symlink(&file, source.join("link"))?;
        symlink(dir.path(), dir.path().join("cycle"))?;
        let (sample, _) = measure(dir.path().to_owned(), Arc::default(), Vec::new()).await?;
        let quarantine = allocated(&fs::metadata(saved)?)?;
        assert_eq!(sample.quarantine_bytes, Some(quarantine));
        assert_eq!(
            sample.allocated_bytes,
            Some(quarantine + allocated(&fs::metadata(file)?)?)
        );
        assert!(sample.allocation_sample_ms.is_some());
        Ok(())
    }
}
