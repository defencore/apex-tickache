//! Durable waits for REST quota groups. Exchange clocks are process-wide,
//! including across in-process recorder restarts. The directory lock is
//! acquired before any adapter or History worker can issue a request.
use crate::model::now_ms;
use anyhow::{Context, Result, ensure};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

pub(super) type Deadline = Arc<Mutex<Option<Instant>>>;
static LIMITS: OnceLock<Arc<Limits>> = OnceLock::new();

pub(crate) fn init(root: &Path) -> Result<()> {
    let limits = Limits::read(root).context("Cannot restore rest-cooldowns.json")?;
    ensure!(
        LIMITS.set(Arc::new(limits)).is_ok(),
        "REST limits already initialized"
    );
    Ok(())
}

// Resolve names only during adapter construction. Normal requests read a
// single monotonic deadline, without touching the registry or filesystem.
pub(super) fn deadline(name: &str) -> Deadline {
    LIMITS
        .get()
        .map(|limits| limits.slot(name))
        .unwrap_or_default()
}

pub(super) fn changed() {
    if let Some(limits) = LIMITS.get() {
        limits.schedule();
    }
}

struct Limits {
    path: PathBuf,
    clocks: Mutex<BTreeMap<String, Deadline>>,
    writer: Mutex<()>,
    queued: AtomicBool,
}

impl Limits {
    fn read(root: &Path) -> Result<Self> {
        let path = root.join("rest-cooldowns.json");
        let mut clocks = BTreeMap::new();
        match fs::symlink_metadata(&path) {
            Ok(info) => {
                ensure!(
                    info.is_file() && info.len() <= 64 * 1024,
                    "Invalid REST cooldown file"
                );
                let states: BTreeMap<String, u64> = serde_json::from_slice(&fs::read(&path)?)?;
                ensure!(states.len() <= 128, "Too many REST quotas");
                let wall = now_ms();
                let now = Instant::now();
                for (name, end) in states {
                    ensure!(!name.is_empty() && name.len() <= 64, "Invalid REST quota");
                    if end > wall {
                        let until = now
                            .checked_add(Duration::from_millis(end - wall))
                            .context("Invalid REST deadline")?;
                        clocks.insert(name, Arc::new(Mutex::new(Some(until))));
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
        Ok(Self {
            path,
            clocks: Mutex::new(clocks),
            writer: Mutex::new(()),
            queued: AtomicBool::new(false),
        })
    }

    fn slot(&self, name: &str) -> Deadline {
        self.clocks
            .lock()
            .unwrap()
            .entry(name.to_owned())
            .or_default()
            .clone()
    }

    // A burst of simultaneous throttles needs at most one queued successor
    // while the active writer syncs. A normal runtime drain joins blocking work.
    fn schedule(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            let limits = self.clone();
            tokio::task::spawn_blocking(move || {
                if let Err(error) = limits.save() {
                    tracing::error!(%error, "Cannot persist REST cooldowns, retaining in-memory waits");
                }
            });
        }
    }

    fn save(&self) -> Result<()> {
        let _guard = self.writer.lock().unwrap();
        self.queued.store(false, Ordering::Release);
        let now = Instant::now();
        let wall = now_ms();
        let saved = self
            .clocks
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(name, clock)| {
                let remaining = clock
                    .lock()
                    .unwrap()
                    .as_ref()?
                    .checked_duration_since(now)?;
                let ms =
                    u64::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
                Some((name.clone(), wall.saturating_add(ms)))
            })
            .collect::<BTreeMap<_, _>>();
        crate::files::replace(&self.path, &serde_json::to_vec(&saved)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_waits_survive_runtime_drain_and_restore_in_any_order() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let limits = Arc::new(Limits::read(dir.path())?);
        let runtime = tokio::runtime::Builder::new_current_thread().build()?;
        runtime.block_on(async {
            for name in ["binance-usdm", "kucoin", "bybit"] {
                *limits.slot(name).lock().unwrap() =
                    Some(Instant::now() + Duration::from_secs(120));
                limits.schedule();
            }
        });
        drop(runtime);
        let next = Limits::read(dir.path())?;
        assert!(next.slot("binance-spot").lock().unwrap().is_none());
        for name in ["bybit", "kucoin", "binance-usdm"] {
            assert!(
                next.slot(name)
                    .lock()
                    .unwrap()
                    .is_some_and(|until| until > Instant::now())
            );
            assert!(Arc::ptr_eq(&next.slot(name), &next.slot(name)));
        }
        Ok(())
    }

    #[test]
    fn invalid_deadlines_fail_closed_and_expired_ones_drop_out() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("rest-cooldowns.json");
        fs::write(&path, b"{")?;
        assert!(Limits::read(dir.path()).is_err());
        fs::write(&path, br#"{"kucoin":1}"#)?;
        let limits = Limits::read(dir.path())?;
        assert!(limits.slot("kucoin").lock().unwrap().is_none());
        limits.save()?;
        assert_eq!(fs::read(&path)?, b"{}");
        Ok(())
    }
}
