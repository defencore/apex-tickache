//! Raw files and temporary results share one byte limit per recorder. An open
//! download keeps its reservation even after the job expires. Persistent
//! series results use physical disk claims without consuming this budget.
#[cfg(test)]
mod tests;

use super::{ApiError, Job, Policy, StatusCode, settings::Budget};
use crate::engine::Engine;
use anyhow::{Result, ensure};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

pub(super) struct Limits {
    pub config: Budget,
    pub level: u8,
    pub age_ms: u64,
    pub input_rate: u64,
    pub cpu_percent: u64,
}

// A preflight can wait across many pressure transitions. Account for
// active time on the same samples that admit new requests. A stale sample
// freezes the clock even if the next pressure probe is late.
struct PreflightClock {
    accrued: Duration,
    since: Instant,
    until: Option<Instant>,
}

impl PreflightClock {
    fn elapsed(&self, at: Instant) -> Duration {
        let end = self.until.map_or(at, |limit| at.min(limit));
        self.accrued + end.saturating_duration_since(self.since)
    }

    fn sample(&mut self, at: Instant, level: u8) {
        self.accrued = self.elapsed(at);
        self.since = at;
        self.until = Some(if level == 3 {
            at
        } else {
            at + Engine::HISTORY_PRESSURE_TIMEOUT
        });
    }
}

pub(super) struct Resources {
    pub policy: Arc<Policy>,
    pub used: AtomicU64,
    started: Instant,
    pressure: AtomicU64,
    preflight: Mutex<PreflightClock>,
    resumed: tokio::sync::Notify,
    next_cpu: Mutex<Instant>,
}

impl Resources {
    pub(super) fn new(policy: Arc<Policy>) -> Self {
        let started = Instant::now();
        Self {
            policy,
            used: AtomicU64::default(),
            started,
            preflight: Mutex::new(PreflightClock {
                accrued: Duration::ZERO,
                since: started,
                until: None,
            }),
            resumed: tokio::sync::Notify::new(),
            pressure: AtomicU64::default(),
            next_cpu: Mutex::new(Instant::now()),
        }
    }

    pub(super) fn scratch(&self) -> u64 {
        self.policy.get().scratch_bytes
    }

    // Keep the level and its monotonic timestamp in one atomic sample.
    // The low two bits store the level. Zero means monitoring has not
    // started yet, before the first synchronous probe at router startup.
    pub(super) fn record_pressure(&self, at: Instant, level: u8) {
        debug_assert!(level <= 3);
        let ms = at.duration_since(self.started).as_millis() as u64;
        let mut clock = self.preflight.lock().unwrap();
        clock.sample(at, level);
        self.pressure
            .store(((ms + 1) << 2) | u64::from(level), Relaxed);
        drop(clock);
        if level < 3 {
            self.resumed.notify_waiters();
        }
    }

    pub(super) fn limits(&self) -> Limits {
        let sample = self.pressure.load(Relaxed);
        let age_ms = match sample >> 2 {
            0 => 0,
            stamp => (self.started.elapsed().as_millis() as u64).saturating_sub(stamp - 1),
        };
        let level = if Duration::from_millis(age_ms) >= Engine::HISTORY_PRESSURE_TIMEOUT {
            3
        } else {
            (sample & 3) as u8
        };
        let config = self.policy.get();
        let bps = config.download_bytes_per_second;
        let percent = config.cpu_percent;
        let (input_rate, cpu_percent) = match level {
            0 => (bps, percent),
            1 => ((bps / 2).max(1), percent.min(20)),
            2 => ((bps / 4).clamp(1, 512 << 10), percent.min(10)),
            _ => (0, 0),
        };
        Limits {
            config,
            level,
            age_ms,
            input_rate,
            cpu_percent,
        }
    }

    // Bitget part discovery can decompress a second file while the first
    // is being converted. Both workers must charge the same CPU budget.
    fn cpu_deadline(&self, now: Instant, work: Duration) -> Instant {
        let percent = self.limits().cpu_percent.max(1);
        let work = work.min(Duration::from_millis(20));
        let mut next = self.next_cpu.lock().unwrap();
        *next = (*next).max(now - work) + work.mul_f64(100.0 / percent as f64);
        *next
    }
}

pub(crate) struct Reservation {
    budget: Arc<Resources>,
    bytes: u64,
    raw: std::sync::Weak<super::RawCache>,
}

fn full() -> ApiError {
    ApiError::new(
        StatusCode::INSUFFICIENT_STORAGE,
        "History storage limit reached. Increase temporary disk in Resource limits, remove completed jobs or select a shorter period.",
    )
}

impl Reservation {
    pub(super) fn new(budget: &Arc<Resources>, raw: &Arc<super::RawCache>) -> Self {
        Self {
            budget: budget.clone(),
            raw: Arc::downgrade(raw),
            bytes: 0,
        }
    }
    pub(super) fn exceeds(&self, bytes: u64) -> bool {
        self.bytes > bytes
    }

    pub(crate) fn truncate(&mut self, bytes: u64) {
        if self.bytes > bytes {
            self.budget.used.fetch_sub(self.bytes - bytes, Relaxed);
            self.bytes = bytes;
        }
    }

    /// Recovery accounts for bytes already on disk. A smaller configured
    /// quota limits new writes without evicting an unexpired result.
    pub(super) fn restore_existing(&mut self, bytes: u64) -> Result<()> {
        ensure!(self.bytes == 0, "Duplicate history reservation");
        self.reconcile_existing(bytes)
    }

    pub(super) fn reconcile_existing(&mut self, bytes: u64) -> Result<()> {
        if bytes <= self.bytes {
            self.truncate(bytes);
            return Ok(());
        }
        let delta = bytes - self.bytes;
        self.reserve(delta, self.budget.used.load(Relaxed), u64::MAX)
            .ok_or_else(|| anyhow::anyhow!("History reservation overflow"))?;
        self.bytes = bytes;
        Ok(())
    }

    // The downloader runs on a blocking thread. Async spool writers use
    // Job::grow_output so that synchronous eviction never runs on Tokio.
    pub(crate) fn grow(&mut self, bytes: u64) -> Result<(), ApiError> {
        if bytes == 0 {
            return Ok(());
        }
        let budget = &self.budget;
        let mut used = budget.used.load(Relaxed);
        let free = budget.scratch().saturating_sub(used);
        if bytes > free {
            if let Some(raw) = self.raw.upgrade() {
                raw.evict(bytes - free);
            }
            used = budget.used.load(Relaxed);
        }
        self.claim(bytes, used)
    }

    fn claim(&mut self, bytes: u64, used: u64) -> Result<(), ApiError> {
        // Serialize only the actual claim with a live policy change.
        let policy = self.budget.policy.guard();
        self.reserve(bytes, used, policy.scratch_bytes)
            .ok_or_else(full)?;
        self.bytes += bytes;
        Ok(())
    }

    fn reserve(&self, bytes: u64, mut used: u64, limit: u64) -> Option<()> {
        // Reuse the first sample in the common case. Another downloader or
        // converter can change the shared budget between the check and claim.
        loop {
            let next = used.checked_add(bytes).filter(|&n| n <= limit)?;
            match self
                .budget
                .used
                .compare_exchange_weak(used, next, Relaxed, Relaxed)
            {
                Ok(_) => return Some(()),
                Err(current) => used = current,
            }
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Relaxed);
    }
}

#[tokio::test]
async fn persistent_output_leaves_the_entire_scratch_budget_for_inputs() -> Result<()> {
    use super::{Priority, Queue, tests::submit};
    let queue = Queue::configured()?;
    let slot = submit(&queue, Priority::Normal, true).unwrap();
    let quota = queue.resources.scratch();
    let mut input = slot.job.reserve();
    input.grow(quota).unwrap();
    assert!(slot.job.grow_output(1).await.is_err());
    slot.job.series_id.set(slot.job.id.clone()).unwrap();
    slot.job.grow_output(quota).await.unwrap();
    assert_eq!(queue.resources.used.load(Relaxed), quota);
    assert!(slot.job.check_capacity(1).is_err());
    assert!(input.grow(1).is_err());
    queue.resources.record_pressure(Instant::now(), 3);
    assert_eq!(slot.job.input_rate(), 0);
    drop(input);
    assert_eq!(queue.resources.used.load(Relaxed), 0);
    Ok(())
}

impl Job {
    pub(in crate::api::history) fn persistent_export(&self) -> bool {
        self.direct && self.series_id.get().is_some()
    }

    pub(in crate::api::history) fn claim_write(
        &self,
        app: &super::App,
        bytes: u64,
    ) -> Option<crate::metrics::HistoryWrite> {
        let host = app.host.borrow();
        if self.persistent_export() {
            app.engine.series_write(&host, bytes)
        } else {
            app.engine.history_write(&host, bytes)
        }
    }

    pub(in crate::api::history) async fn grow_output(&self, bytes: u64) -> Result<(), ApiError> {
        // Only the saved output is exempt. The downloader must still grow
        // its own reservation for every input, even when this job is direct.
        if bytes == 0 || self.persistent_export() {
            return Ok(());
        }
        let mut used = self.resources.used.load(Relaxed);
        let free = self.resources.scratch().saturating_sub(used);
        if bytes > free {
            self.raw.evict_async(bytes - free).await;
            used = self.resources.used.load(Relaxed);
        }
        // Do not hold the output reservation lock while waiting for close().
        self.storage.lock().unwrap().claim(bytes, used)
    }

    pub(crate) fn reserve(&self) -> Reservation {
        Reservation {
            budget: self.resources.clone(),
            raw: Arc::downgrade(&self.raw),
            bytes: 0,
        }
    }

    pub(crate) fn check_capacity(&self, bytes: u64) -> Result<(), ApiError> {
        let free = || {
            self.resources
                .scratch()
                .saturating_sub(self.resources.used.load(Relaxed))
        };
        let deficit = bytes.saturating_sub(free());
        if deficit > 0 {
            self.raw.evict(deficit);
            if bytes > free() {
                return Err(full());
            }
        }
        Ok(())
    }

    pub(in crate::api::history) fn preflight_elapsed(&self) -> Duration {
        self.resources
            .preflight
            .lock()
            .unwrap()
            .elapsed(Instant::now())
    }

    pub(in crate::api::history) fn input_rate(&self) -> u64 {
        if self.cancel.is_cancelled() || self.reader_blocked.load(Relaxed) {
            0
        } else {
            self.resources.limits().input_rate
        }
    }

    /// Return the rate that admitted this input, or zero on cancellation.
    pub(crate) async fn wait_input(&self) -> u64 {
        while !self.cancel.is_cancelled() {
            // Register before checking the rate so a concurrent transition
            // cannot leave an admitted attempt asleep for a polling interval.
            let resumed = self.resources.resumed.notified();
            let rate = self.input_rate();
            if rate > 0 {
                return rate;
            }
            tokio::select! {
                _ = self.cancel.cancelled() => break,
                _ = resumed => {},
                // A direct download may also be waiting for its reader.
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
        }
        0
    }

    /// There is only one archive downloader. Permit a short burst to avoid
    /// paying the async timer granularity on every packet. No idle credit.
    pub(crate) async fn throttle(&self, bytes: u64) {
        let bps = self.wait_input().await;
        if bps == 0 {
            return;
        }
        let now = Instant::now();
        let until = {
            let mut next = self.next_byte.lock().unwrap();
            let earliest = now.checked_sub(Duration::from_millis(12)).unwrap_or(now);
            *next = (*next).max(earliest) + Duration::from_secs_f64(bytes as f64 / bps as f64);
            *next
        };
        if until > now {
            tokio::time::sleep_until(until.into()).await;
        }
    }

    pub(crate) fn cpu_budget_with_cancel(
        &self,
        cancel: tokio_util::sync::CancellationToken,
    ) -> CpuBudget {
        CpuBudget {
            last: Instant::now(),
            budget: self.resources.clone(),
            job_cancel: self.cancel.clone(),
            cancel,
        }
    }
}

impl super::Queue {
    pub(in crate::api::history) fn inspection_budget(
        &self,
        cancel: tokio_util::sync::CancellationToken,
        revoked: tokio_util::sync::CancellationToken,
    ) -> CpuBudget {
        CpuBudget {
            last: Instant::now(),
            budget: self.resources.clone(),
            job_cancel: revoked,
            cancel,
        }
    }
}

pub(crate) struct CpuBudget {
    last: Instant,
    budget: Arc<Resources>,
    job_cancel: tokio_util::sync::CancellationToken,
    cancel: tokio_util::sync::CancellationToken,
}

impl CpuBudget {
    // A comparison can outlive the export. Its service/access token and
    // the export's removal token have independent lifetimes.
    pub(super) fn cancelled(&self) -> bool {
        self.cancel.is_cancelled() || self.job_cancel.is_cancelled()
    }

    /// Run only on the conversion thread. Leave time for the recorder after
    /// short bursts of work. A blocked writer must not accrue long sleep debt.
    pub(crate) fn pace(&mut self) {
        while !self.cancelled() && self.budget.limits().level >= 3 {
            std::thread::sleep(Duration::from_millis(50));
            self.last = Instant::now();
        }
        let now = Instant::now();
        let work = now.duration_since(self.last);
        if work < Duration::from_millis(2) || self.cancelled() {
            return;
        }
        let until = self.budget.cpu_deadline(now, work);
        while !self.cancelled() {
            let remaining = until.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            std::thread::sleep(remaining.min(Duration::from_millis(25)));
        }
        self.last = Instant::now();
    }
}
