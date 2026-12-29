//! Charge History and trade recovery to the same free-space reading. A new
//! reading retires only writes completed before the filesystem probe began.
use super::Host;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
struct Counters {
    claimed: AtomicU64,
    completed: AtomicU64,
}

#[derive(Clone, Default)]
pub(super) struct Sample {
    totals: Arc<Counters>,
    baseline: u64,
    at: Option<Instant>,
}

impl Sample {
    pub(super) fn begin(&self) -> Self {
        Self {
            totals: self.totals.clone(),
            baseline: self.totals.completed.load(Ordering::Acquire),
            at: Some(Instant::now()),
        }
    }
}

#[must_use]
pub(crate) struct HistoryWrite {
    totals: Arc<Counters>,
    bytes: u64,
}

impl HistoryWrite {
    pub(crate) fn complete(&mut self, bytes: u64) {
        debug_assert!(bytes <= self.bytes);
        if bytes > 0 {
            self.totals.completed.fetch_add(bytes, Ordering::Release);
            self.bytes -= bytes;
        }
    }

    pub(crate) fn extend(&mut self, mut extra: Self) {
        debug_assert!(Arc::ptr_eq(&self.totals, &extra.totals));
        self.bytes += std::mem::take(&mut extra.bytes);
    }

    // Buffered writes may have accepted several smaller chunks without
    // passing them to the OS. Retain one charge for all buffered bytes.
    pub(crate) fn buffered(mut self, pending: &mut Option<Self>, remaining: u64) {
        if let Some(previous) = pending.take() {
            self.extend(previous);
        }
        self.complete(self.bytes - remaining);
        *pending = Some(self);
    }
}

impl Drop for HistoryWrite {
    fn drop(&mut self) {
        // Even on cancellation or a short write, wait for a fresh sample
        // before making any of these bytes available again.
        self.complete(self.bytes);
    }
}

impl Host {
    fn measured_free(&self) -> Option<u64> {
        // Fail closed if the recorder's two-second probe stops updating.
        self.disk_free_bytes.filter(|_| {
            self.history_disk
                .at
                .is_some_and(|at| at.elapsed() < Duration::from_secs(6))
        })
    }

    pub(crate) fn history_free(&self) -> Option<u64> {
        let sample = &self.history_disk;
        let claims = sample.totals.claimed.load(Ordering::Relaxed);
        Some(
            self.measured_free()?
                .saturating_sub(claims.wrapping_sub(sample.baseline)),
        )
    }

    pub(crate) fn history_write(&self, floor: u64, bytes: u64) -> Option<HistoryWrite> {
        let sample = &self.history_disk;
        let limit = self
            .measured_free()?
            .checked_sub(floor)?
            .checked_sub(bytes)?;
        // Monotonic byte counters can wrap over a recorder's lifetime.
        // Only their difference since this sample counts toward its limit.
        let counter = &sample.totals.claimed;
        let mut claimed = counter.load(Ordering::Relaxed);
        loop {
            if claimed.wrapping_sub(sample.baseline) >= limit {
                return None;
            }
            match counter.compare_exchange_weak(
                claimed,
                claimed.wrapping_add(bytes),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(current) => claimed = current,
            }
        }
        Some(HistoryWrite {
            totals: sample.totals.clone(),
            bytes,
        })
    }
}

#[cfg(test)]
impl Host {
    pub(crate) fn test_disk(free: u64) -> Host {
        Host {
            disk_free_bytes: Some(free),
            history_disk: Sample::default().begin(),
            ..Host::default()
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn sample(free: u64) -> Host {
        Host::test_disk(free)
    }

    #[test]
    fn concurrent_input_and_output_cannot_reuse_the_same_free_space() {
        let host = sample(120);
        let won = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| host.history_write(100, 5).is_some()))
                .collect();
            writers
                .into_iter()
                .map(|writer| writer.join().unwrap())
                .filter(|won| *won)
                .count()
        });
        assert_eq!(won, 3);
        assert_eq!(host.history_free(), Some(105));
        assert!(host.history_write(100, 5).is_none());
        assert!(host.history_write(100, 4).is_some());
    }

    #[test]
    fn overlapping_writes_survive_refresh_until_a_later_probe() {
        let mut host = sample(120);
        drop(host.history_write(100, 5).unwrap());
        let pending = host.history_write(100, 8).unwrap();
        let next = host.history_disk.begin();
        drop(pending);
        drop(host.history_write(100, 3).unwrap());
        host.history_disk = next;
        host.disk_free_bytes = Some(115);
        assert_eq!(host.history_free(), Some(104));
        assert!(host.history_write(100, 4).is_none());
        host.history_disk = host.history_disk.begin();
        assert_eq!(host.history_free(), Some(115));
    }

    #[test]
    fn buffered_bytes_stay_charged_across_probes() {
        let mut host = sample(120);
        let mut pending = None;
        for bytes in [3, 6, 9] {
            host.history_write(100, 3)
                .unwrap()
                .buffered(&mut pending, bytes);
        }
        host.history_disk = host.history_disk.begin();
        assert_eq!(host.history_free(), Some(111));
        host.history_write(100, 3)
            .unwrap()
            .buffered(&mut pending, 3);
        host.history_disk = host.history_disk.begin();
        assert_eq!(host.history_free(), Some(117));
        drop(pending);
        host.history_disk = host.history_disk.begin();
        assert_eq!(host.history_free(), Some(120));
    }

    #[test]
    fn stale_missing_and_overflowing_measurements_fail_closed() {
        let mut host = sample(u64::MAX);
        assert!(host.history_write(u64::MAX - 1, 10).is_none());
        host.history_disk.at = Instant::now().checked_sub(Duration::from_secs(6));
        assert!(host.history_write(0, 1).is_none());
        assert_eq!(host.history_free(), None);
        assert!(Host::default().history_write(0, 1).is_none());
    }
}
