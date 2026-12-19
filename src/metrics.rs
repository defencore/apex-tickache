pub mod quality;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use serde::Serialize;
use sysinfo::{
    DiskRefreshKind, Disks, MemoryRefreshKind, Pid, ProcessRefreshKind, ProcessesToUpdate, System,
};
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
        let path = data_dir.canonicalize().unwrap_or(data_dir);
        let mut disks = Disks::new_with_refreshed_list_specifics(DiskRefreshKind::nothing());
        let mut volume = disks
            .iter_mut()
            .filter(|disk| path.starts_with(disk.mount_point()))
            .max_by_key(|disk| disk.mount_point().components().count());

        // CPU usage is a delta. The first pass establishes the baseline.
        let mut warm = false;
        while !tx.is_closed() {
            system.refresh_cpu_usage();
            system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
            system.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, process);
            let this = system.process(pid);
            let memory_known = system.total_memory() > 0;
            let sample = Host {
                // CPU needs two readings. A missing probe differs from a
                // successful measurement of an idle machine or full volume.
                cpu_percent: this.filter(|_| warm).map(|p| p.cpu_usage()),
                memory_bytes: this.map(|p| p.memory()).filter(|&n| n > 0),
                host_cpu_percent: (warm && !system.cpus().is_empty())
                    .then(|| system.global_cpu_usage()),
                host_memory_bytes: memory_known.then(|| system.used_memory()),
                host_memory_total_bytes: memory_known.then(|| system.total_memory()),
                disk_free_bytes: volume.as_mut().and_then(|disk| {
                    disk.refresh_specifics(DiskRefreshKind::nothing().with_storage())
                        .then(|| disk.available_space())
                }),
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

pub struct Latency {
    counts: Box<[AtomicU64]>,
}

impl Default for Latency {
    fn default() -> Self {
        Self {
            counts: (0..BINS).map(|_| AtomicU64::new(0)).collect(),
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
        self.counts[bucket(us)].fetch_add(1, Relaxed);
    }

    pub fn samples(&self) -> u64 {
        self.counts.iter().map(|n| n.load(Relaxed)).sum()
    }

    /// Nearest-rank p99.9 since creation. Read each counter once so concurrent
    /// writers cannot change the denominator between ranking and selection.
    pub fn p999_ms(&self) -> Option<f64> {
        let snapshot: [u64; BINS] = std::array::from_fn(|i| self.counts[i].load(Relaxed));
        let total: u64 = snapshot.iter().sum();
        if total == 0 {
            return None;
        }
        // ceil(total * 999 / 1000) without overflow.
        let rank = total - total / 1000;
        let mut cumulative = 0;
        snapshot
            .iter()
            .position(|&n| {
                cumulative += n;
                cumulative >= rank
            })
            .map(|index| milliseconds(ceiling(index)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(metrics.samples(), 1000);
        assert_eq!(metrics.p999_ms(), Some(0.013));
    }
}
