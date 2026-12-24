pub(crate) mod barrier;
#[cfg(any(target_os = "linux", test))]
mod cgroup;
mod disk;
pub(crate) use disk::HistoryWrite;
pub mod quality;
pub(crate) mod rolling;

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use serde::Serialize;
use sysinfo::{MemoryRefreshKind, Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::sync::watch;

#[derive(Default, Clone, Serialize)]
pub struct Host {
    /// Process CPU usage. Each fully occupied logical core contributes 100%.
    pub cpu_percent: Option<f32>,
    pub memory_bytes: Option<u64>,
    pub host_cpu_percent: Option<f32>,
    pub host_memory_bytes: Option<u64>,
    pub host_memory_total_bytes: Option<u64>,
    pub disk_free_bytes: Option<u64>,
    #[serde(skip)]
    history_disk: disk::Sample,
    // Feed the History governor separately. API host figures still describe
    // the entire host, even when the process runs in a smaller cgroup.
    #[serde(skip)]
    pub(crate) quota_cpu_percent: Option<f32>,
    #[serde(skip)]
    pub(crate) quota_memory_percent: Option<f32>,
}

// Resolve the live path on every sample. Mount changes or an initial
// lookup failure must not permanently bind protection to the wrong volume.
#[cfg(unix)]
pub(crate) fn available_space(path: &Path) -> Option<u64> {
    let fs = rustix::fs::statvfs(path).ok()?;
    let block = if fs.f_frsize > 0 {
        fs.f_frsize
    } else {
        fs.f_bsize
    };
    if block == 0 || fs.f_bavail > fs.f_blocks {
        return None;
    }
    fs.f_bavail.checked_mul(block)
}

#[cfg(not(unix))]
pub(crate) fn available_space(path: &Path) -> Option<u64> {
    use sysinfo::{DiskRefreshKind, Disks};
    let path = path.canonicalize().ok()?;
    let mut disks = Disks::new_with_refreshed_list_specifics(DiskRefreshKind::nothing());
    let disk = disks
        .iter_mut()
        .filter(|disk| path.starts_with(disk.mount_point()))
        .max_by_key(|disk| disk.mount_point().components().count())?;
    disk.refresh_specifics(DiskRefreshKind::nothing().with_storage())
        .then(|| disk.available_space())
}

/// Sample independently of API traffic. Only inspect this process and the data volume.
pub fn monitor(data_dir: PathBuf) -> watch::Receiver<Host> {
    let (tx, rx) = watch::channel(Host::default());
    let worker = std::thread::Builder::new().name("host-monitor".into());
    if let Err(error) = worker.spawn(move || {
        let mut system = System::new();
        let pid = Pid::from_u32(std::process::id());
        let process = ProcessRefreshKind::nothing()
            .with_cpu()
            .with_memory()
            .without_tasks();
        // CPU usage is a delta. The first pass establishes the baseline.
        let mut warm = false;
        let history_disk = disk::Sample::default();
        #[cfg(target_os = "linux")]
        let mut cgroup = cgroup::Monitor::new();
        while !tx.is_closed() {
            system.refresh_cpu_usage();
            system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
            system.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, process);
            let this = system.process(pid);
            let memory_known = system.total_memory() > 0;
            #[cfg(target_os = "linux")]
            let (quota_cpu_percent, quota_memory_percent) =
                cgroup.sample(std::time::Instant::now());
            #[cfg(not(target_os = "linux"))]
            let (quota_cpu_percent, quota_memory_percent) = (None, None);
            let sample = Host {
                quota_cpu_percent,
                quota_memory_percent,
                // CPU needs two readings. A missing probe differs from a
                // successful measurement of an idle machine or full volume.
                cpu_percent: this.filter(|_| warm).map(|p| p.cpu_usage()),
                memory_bytes: this.map(|p| p.memory()).filter(|&n| n > 0),
                host_cpu_percent: (warm && !system.cpus().is_empty())
                    .then(|| system.global_cpu_usage()),
                host_memory_bytes: memory_known.then(|| system.used_memory()),
                host_memory_total_bytes: memory_known.then(|| system.total_memory()),
                // Snapshot completed writes before the filesystem call. Writes
                // overlapping the probe must still count against its result.
                history_disk: history_disk.begin(),
                disk_free_bytes: available_space(&data_dir),
            };
            if tx.send(sample).is_err() {
                break;
            }
            warm = true;
            std::thread::sleep(Duration::from_secs(2));
        }
    }) {
        tracing::error!(%error, "could not start host monitoring");
    }
    rx
}

// One bin per whole microsecond through 2047 us, then 16 bins per doubling.
// This preserves the strict 2 ms boundary and bounds memory even for long stalls.
const LINEAR_BITS: u32 = 11;
const LINEAR: usize = 1 << LINEAR_BITS;
const SUBDIVISIONS: usize = 16;
const BINS: usize = LINEAR + (u64::BITS - LINEAR_BITS) as usize * SUBDIVISIONS;

// Most streams use a handful of adjacent bins. Allocate the others
// only when hit, retaining the exact bucket boundaries for rare stalls.
const PAGE: usize = 64;
const PAGES: usize = BINS.div_ceil(PAGE);

pub struct Latency {
    pages: [OnceLock<Box<[AtomicU64; PAGE]>>; PAGES],
}

impl Default for Latency {
    fn default() -> Self {
        Self {
            pages: [const { OnceLock::new() }; PAGES],
        }
    }
}

fn bucket(us: u64) -> usize {
    if us < LINEAR as u64 {
        return us as usize;
    }
    let power = us.ilog2();
    let width = (1_u64 << power) / SUBDIVISIONS as u64;
    let offset = (us / width) as usize % SUBDIVISIONS;
    LINEAR + (power - LINEAR_BITS) as usize * SUBDIVISIONS + offset
}

fn ceiling(index: usize) -> u64 {
    if index < LINEAR {
        return index as u64;
    }
    let tail = index - LINEAR;
    let base = (LINEAR as u64) << (tail / SUBDIVISIONS);
    let width = base / SUBDIVISIONS as u64;
    base + width * (tail % SUBDIVISIONS) as u64 + (width - 1)
}

// Preserve three decimals on the wire, including the strict 2 ms boundary.
fn milliseconds(us: u64) -> f64 {
    us as f64 / 1_000.0
}

impl Latency {
    #[inline]
    pub fn record(&self, elapsed: Duration) {
        let us = elapsed.as_micros().min(u128::from(u64::MAX)) as u64;
        let bin = bucket(us);
        let page =
            self.pages[bin / PAGE].get_or_init(|| Box::new([const { AtomicU64::new(0) }; PAGE]));
        page[bin % PAGE].fetch_add(1, Relaxed);
    }

    /// Read each occupied bin once. The returned count is also the denominator
    /// used to select the nearest-rank p99.9 under concurrent recording.
    pub fn snapshot(&self) -> (u64, Option<f64>) {
        self.snapshot_into(None)
    }

    fn snapshot_into(&self, bins: Option<&mut Vec<(f64, u64)>>) -> (u64, Option<f64>) {
        let mut total = 0;
        let snapshot: [Option<[u64; PAGE]>; PAGES] = std::array::from_fn(|i| {
            self.pages[i].get().map(|page| {
                std::array::from_fn(|j| {
                    let n = page[j].load(Relaxed);
                    total += n;
                    n
                })
            })
        });
        if total == 0 {
            return (0, None);
        }
        // An interval monitor needs the exact counts used for this rank.
        // Visit the local copy, never re-read atomics after obtaining total.
        if let Some(bins) = bins {
            for (i, page) in snapshot.iter().enumerate() {
                let Some(page) = page else { continue };
                for (j, &n) in page.iter().enumerate() {
                    if n > 0 {
                        bins.push((milliseconds(ceiling(i * PAGE + j)), n));
                    }
                }
            }
        }
        // Discard floor(total / 1000) highest observations, usually just
        // a small tail in the highest allocated page.
        let mut skip = total / 1000;
        for (i, page) in snapshot.iter().enumerate().rev() {
            let Some(page) = page else { continue };
            for (j, &n) in page.iter().enumerate().rev() {
                if n > skip {
                    return (total, Some(milliseconds(ceiling(i * PAGE + j))));
                }
                skip -= n;
            }
        }
        unreachable!("a nonempty histogram must contain its nearest rank")
    }

    // Only explicit status requests export bins. A sample belongs to a
    // single bucket. Its counter only increases within the same epoch.
    pub(crate) fn write_receive_report(
        &self,
        report: &mut serde_json::Value,
        count_key: &str,
        epoch: Option<u128>,
    ) {
        let mut bins = Vec::new();
        let (samples, p999) = self.snapshot_into(epoch.is_some().then_some(&mut bins));
        report[count_key] = samples.into();
        report["receive_p999_ms"] = p999.into();
        if let Some(epoch) = epoch {
            report["receive_histogram"] = serde_json::json!({
                "epoch": format!("{epoch:032x}"),
                "bins": bins
            });
        }
    }

    pub fn p999_ms(&self) -> Option<f64> {
        self.snapshot().1
    }

    /// Reuse the existing lock-free counters for History pressure. The three
    /// boundaries lie in the exact (linear) part of the histogram. No second
    /// histogram, extra counters or timing calls on the live ingest path.
    pub(crate) fn admission_bands(&self) -> [u64; 4] {
        let mut counts = [0; 4];
        for (page, data) in self.pages.iter().enumerate() {
            if let Some(bins) = data.get() {
                for (index, bin) in bins.iter().enumerate() {
                    counts[((page * PAGE + index) / 500).min(3)] += bin.load(Relaxed);
                }
            }
        }
        counts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn volume_probe_recovers_after_a_missing_data_directory() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("streams");
        assert_eq!(available_space(&path), None);
        std::fs::create_dir(&path)?;
        assert!(available_space(&path).is_some());
        Ok(())
    }

    #[test]
    fn buckets_are_contiguous_and_span_the_full_range() {
        for i in 0..BINS {
            let lower = if i == 0 { 0 } else { ceiling(i - 1) + 1 };
            assert_eq!(bucket(lower), i);
            assert_eq!(bucket(ceiling(i)), i);
        }
        assert_eq!(ceiling(BINS - 1), u64::MAX);
    }

    #[test]
    fn nearest_rank_preserves_the_strict_two_millisecond_boundary() {
        let metrics = Latency::default();
        assert_eq!(metrics.p999_ms(), None);
        for _ in 0..999 {
            metrics.record(Duration::from_nanos(1_999_999));
        }
        metrics.record(Duration::MAX);
        assert_eq!(metrics.p999_ms(), Some(1.999));
        metrics.record(Duration::from_millis(2));
        assert_eq!(metrics.p999_ms(), Some(2.0));
    }

    #[test]
    fn captured_source_ages_use_the_same_rank_across_sparse_pages() {
        let histogram = Latency::default();
        assert_eq!(histogram.snapshot(), (0, None));
        let mut expected = Vec::new();
        for row in crate::exchange::recorded_trades() {
            let Some(ms) = row.received_ms.checked_sub(row.trade_ms) else {
                continue;
            };
            histogram.record(Duration::from_millis(ms));
            expected.push(ceiling(bucket(ms * 1000)));
        }
        expected.sort_unstable();
        let count = expected.len();
        assert!(count > 0);
        assert_eq!(
            histogram.snapshot(),
            (
                count as u64,
                Some(milliseconds(expected[count - 1 - count / 1000]))
            )
        );
        assert!(histogram.pages.iter().any(|page| page.get().is_none()));
        let mut bins = Vec::new();
        assert_eq!(
            histogram.snapshot_into(Some(&mut bins)),
            histogram.snapshot()
        );
        assert!(bins.windows(2).all(|pair| pair[0].0 < pair[1].0));
        let expanded: Vec<_> = bins
            .into_iter()
            .flat_map(|(bound, n)| std::iter::repeat_n(bound, n as usize))
            .collect();
        assert_eq!(
            expanded,
            expected.into_iter().map(milliseconds).collect::<Vec<_>>()
        );
    }

    #[test]
    fn concurrent_writers_share_the_histogram() {
        let metrics = Latency::default();
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..250 {
                        metrics.record(Duration::from_micros(13));
                    }
                });
            }
        });
        assert_eq!(metrics.snapshot(), (1000, Some(0.013)));
    }
}
