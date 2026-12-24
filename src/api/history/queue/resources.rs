//! One budget per recorder. Raw files and downloadable results share a byte
//! limit. An open download keeps its reservation even after the job expires.
#[cfg(test)]
mod tests;

use super::{ApiError, Job, StatusCode};
use crate::engine::Engine;
use anyhow::{Context, Result, ensure};
use std::{
    env,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

pub(super) struct Limits {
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
    pub scratch: u64,
    pub used: AtomicU64,
    pub bps: u64,
    pub percent: u64,
    started: Instant,
    pressure: AtomicU64,
    preflight: Mutex<PreflightClock>,
    resumed: tokio::sync::Notify,
    next_cpu: Mutex<Instant>,
}

impl Resources {
    pub(super) fn configured() -> Result<Self> {
        fn positive(key: &str, default: u64) -> Result<u64> {
            let n = match env::var(key) {
                Ok(value) => value.parse().with_context(|| format!("Invalid {key}"))?,
                Err(env::VarError::NotPresent) => default,
                Err(err) => return Err(err.into()),
            };
            ensure!(n > 0, "{key} must be positive");
            Ok(n)
        }
        let percent = positive("TICKACHE_HISTORY_CPU_PERCENT", 40)?;
        ensure!(percent <= 100, "TICKACHE_HISTORY_CPU_PERCENT must be 1–100");
        let started = Instant::now();
        Ok(Self {
            scratch: positive("TICKACHE_HISTORY_SCRATCH_BYTES", 1 << 30)?,
            bps: positive("TICKACHE_HISTORY_DOWNLOAD_BPS", 4 << 20)?,
            used: AtomicU64::default(),
            percent,
            started,
            preflight: Mutex::new(PreflightClock {
                accrued: Duration::ZERO,
                since: started,
                until: None,
            }),
            resumed: tokio::sync::Notify::new(),
            pressure: AtomicU64::default(),
            next_cpu: Mutex::new(Instant::now()),
        })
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
        let (input_rate, cpu_percent) = match level {
            0 => (self.bps, self.percent),
            1 => ((self.bps / 2).max(1), self.percent.min(20)),
            2 => ((self.bps / 4).clamp(1, 512 << 10), self.percent.min(10)),
            _ => (0, 0),
        };
        Limits {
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
        "History storage limit reached. Remove completed jobs or select a shorter period.",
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
        self.budget
            .used
            .fetch_update(Relaxed, Relaxed, |used| used.checked_add(delta))
            .map_err(|_| anyhow::anyhow!("History reservation overflow"))?;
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
        let free = budget.scratch.saturating_sub(used);
        if bytes > free {
            if let Some(raw) = self.raw.upgrade() {
                raw.evict(bytes - free);
            }
            used = budget.used.load(Relaxed);
        }
        self.claim(bytes, used)
    }

    fn claim(&mut self, bytes: u64, mut used: u64) -> Result<(), ApiError> {
        // Reuse the first sample in the common case. Another downloader or
        // converter can change the shared budget between the check and claim.
        loop {
            let next = used
                .checked_add(bytes)
                .filter(|&n| n <= self.budget.scratch)
                .ok_or_else(full)?;
            match self
                .budget
                .used
                .compare_exchange_weak(used, next, Relaxed, Relaxed)
            {
                Ok(_) => break,
                Err(current) => used = current,
            }
        }
        self.bytes += bytes;
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Relaxed);
    }
}

impl Job {
    pub(in crate::api::history) async fn grow_output(&self, bytes: u64) -> Result<(), ApiError> {
        if bytes == 0 {
            return Ok(());
        }
        let mut used = self.resources.used.load(Relaxed);
        let free = self.resources.scratch.saturating_sub(used);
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
                .scratch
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
