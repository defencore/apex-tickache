//! One budget per recorder. Raw files and downloadable results share a byte
//! limit. An open download keeps its reservation even after the job expires.
use super::{ApiError, Job, StatusCode};
use anyhow::{Context, Result, ensure};
use std::{
    env,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

pub(super) struct Resources {
    pub scratch: u64,
    pub used: AtomicU64,
    pub bps: u64,
    pub percent: u64,
    pub pressure: AtomicU8,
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
        Ok(Self {
            scratch: positive("TICKACHE_HISTORY_SCRATCH_BYTES", 1 << 30)?,
            bps: positive("TICKACHE_HISTORY_DOWNLOAD_BPS", 4 << 20)?,
            used: AtomicU64::default(),
            percent,
            pressure: AtomicU8::default(),
            next_cpu: Mutex::new(Instant::now()),
        })
    }

    // Bitget part discovery can decompress a second file while the first
    // is being converted. Both workers must charge the same CPU budget.
    fn cpu_deadline(&self, now: Instant, work: Duration) -> Instant {
        let percent = self.cpu_percent().max(1);
        let work = work.min(Duration::from_millis(20));
        let mut next = self.next_cpu.lock().unwrap();
        *next = (*next).max(now - work) + work.mul_f64(100.0 / percent as f64);
        *next
    }

    pub(super) fn cpu_percent(&self) -> u64 {
        match self.pressure.load(Relaxed) {
            0 => self.percent,
            1 => self.percent.min(20),
            2 => self.percent.min(10),
            _ => 0,
        }
    }

    pub(super) fn input_rate(&self) -> u64 {
        match self.pressure.load(Relaxed) {
            0 => self.bps,
            1 => (self.bps / 2).max(1),
            2 => (self.bps / 4).clamp(1, 512 << 10),
            _ => 0,
        }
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
        "History storage limit reached. Remove completed jobs, select fewer dates or use a direct sequential download.",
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
    pub(crate) fn truncate(&mut self, bytes: u64) {
        if self.bytes > bytes {
            self.budget.used.fetch_sub(self.bytes - bytes, Relaxed);
            self.bytes = bytes;
        }
    }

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
        // Reuse the first sample in the common case. Another downloader or
        // converter can change the shared budget between the check and claim.
        loop {
            let next = used
                .checked_add(bytes)
                .filter(|&n| n <= budget.scratch)
                .ok_or_else(full)?;
            match budget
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

    pub(crate) async fn wait_input(&self) {
        while self.resources.pressure.load(Relaxed) >= 3 && !self.cancel.is_cancelled() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// There is only one archive downloader. Permit a short burst to avoid
    /// paying the async timer granularity on every packet. No idle credit.
    pub(crate) async fn throttle(&self, bytes: u64) {
        let bps = loop {
            self.wait_input().await;
            if self.cancel.is_cancelled() {
                return;
            }
            let rate = self.resources.input_rate();
            if rate > 0 {
                break rate;
            }
        };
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
            cancel,
        }
    }
}

pub(crate) struct CpuBudget {
    last: Instant,
    budget: Arc<Resources>,
    cancel: tokio_util::sync::CancellationToken,
}

impl CpuBudget {
    /// Run only on the conversion thread. Leave time for the recorder after
    /// short bursts of work. A blocked writer must not accrue long sleep debt.
    pub(crate) fn pace(&mut self) {
        while self.budget.pressure.load(Relaxed) >= 3 && !self.cancel.is_cancelled() {
            std::thread::sleep(Duration::from_millis(50));
            self.last = Instant::now();
        }
        let now = Instant::now();
        let work = now.duration_since(self.last);
        if work < Duration::from_millis(2) {
            return;
        }
        let until = self.budget.cpu_deadline(now, work);
        while !self.cancel.is_cancelled() {
            let remaining = until.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            std::thread::sleep(remaining.min(Duration::from_millis(25)));
        }
        self.last = Instant::now();
    }
}

#[test]
fn concurrent_conversion_shares_one_budget_and_yields_under_load() {
    let mut limits = Resources::configured().unwrap();
    limits.bps = 4096;
    limits.percent = 40;
    let start = Instant::now() + Duration::from_secs(1);
    let burst = Duration::from_millis(2);
    assert_eq!(limits.input_rate(), 4096);
    assert_eq!(
        limits.cpu_deadline(start, burst) - start,
        Duration::from_millis(3)
    );
    assert_eq!(
        limits.cpu_deadline(start, burst) - start,
        Duration::from_millis(8)
    );
    limits.pressure.store(2, Relaxed);
    let resumed = start + Duration::from_secs(1);
    assert_eq!(limits.input_rate(), 1024);
    assert_eq!(
        limits.cpu_deadline(resumed, burst) - resumed,
        Duration::from_millis(18)
    );
    limits.pressure.store(3, Relaxed);
    assert_eq!((limits.input_rate(), limits.cpu_percent()), (0, 0));
}
