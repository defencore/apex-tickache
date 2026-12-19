//! Measure file allocation independently from logical cache counters. The
//! writer and HTTP handlers never traverse a directory for status requests.
use crate::{model::now_ms, storage::QUARANTINE};
use std::{
    fs,
    io::{self, ErrorKind},
    path::PathBuf,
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

// Count only files at the known stream layout depths, never follow symlinks.
// A rename while sampling invalidates the sample, not the recorder.
struct Scan {
    stack: Vec<(fs::ReadDir, bool)>,
    total: u64,
    quarantine: u64,
}

impl Scan {
    fn batch(mut self) -> io::Result<Self> {
        for _ in 0..128 {
            let Some((dir, quarantined)) = self.stack.last_mut() else {
                break;
            };
            let Some(entry) = dir.next() else {
                self.stack.pop();
                continue;
            };
            let entry = entry?;
            let quarantined = *quarantined;
            let info = entry.metadata()?;
            if info.is_dir() && self.stack.len() < 3 {
                let quarantine =
                    quarantined || (self.stack.len() == 1 && entry.file_name() == QUARANTINE);
                self.stack.push((fs::read_dir(entry.path())?, quarantine));
            } else if info.is_file() {
                let bytes = allocated(&info)?;
                self.total = self.total.saturating_add(bytes);
                if quarantined {
                    self.quarantine = self.quarantine.saturating_add(bytes);
                }
            }
        }
        Ok(self)
    }
}

async fn measure(root: PathBuf) -> io::Result<Sample> {
    static DISK: Semaphore = Semaphore::const_new(1);
    let mut scan = Scan {
        stack: vec![(
            tokio::task::spawn_blocking(move || fs::read_dir(root)).await??,
            false,
        )],
        total: 0,
        quarantine: 0,
    };
    while !scan.stack.is_empty() {
        let _slot = DISK
            .acquire()
            .await
            .expect("allocation semaphore is never closed");
        scan = tokio::task::spawn_blocking(move || scan.batch()).await??;
        // Bound total metadata traffic across all subscriptions.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(Sample {
        allocated_bytes: Some(scan.total),
        quarantine_bytes: Some(scan.quarantine),
        allocation_sample_ms: Some(now_ms()),
    })
}

pub(super) fn monitor(root: PathBuf) -> watch::Receiver<Sample> {
    let (tx, rx) = watch::channel(Sample::default());
    tokio::spawn(async move {
        loop {
            let wait = tokio::select! {
                _ = tx.closed() => break,
                sample = measure(root.clone()) => match sample {
                    Ok(sample) => {
                        tx.send_replace(sample);
                        60
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => 3,
                    Err(_) => {
                        tx.send_replace(Sample::default());
                        60
                    }
                }
            };
            tokio::select! {
                _ = tx.closed() => break,
                _ = tokio::time::sleep(Duration::from_secs(wait)) => {}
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
        let sample = measure(dir.path().to_owned()).await?;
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
