//! Back off historical work before it can stall live admission or writers.
use super::Engine;
use crate::metrics::{Host, Latency};
use std::time::{Duration, Instant};

const RELIEF: Duration = Duration::from_secs(2);

fn level(value: f32, thresholds: [f32; 3]) -> u8 {
    thresholds.iter().filter(|&&n| value >= n).count() as u8
}

fn host_level(host: &Host) -> u8 {
    let cpu = host
        .host_cpu_percent
        .unwrap_or_default()
        .max(host.quota_cpu_percent.unwrap_or_default());
    let ram = match (host.host_memory_bytes, host.host_memory_total_bytes) {
        (Some(used), Some(total)) if total > 0 => 100.0 * used as f32 / total as f32,
        _ => 0.0,
    };
    level(cpu, [75., 90., 98.]).max(level(
        ram.max(host.quota_memory_percent.unwrap_or_default()),
        [85., 93., 98.],
    ))
}

#[derive(Default)]
pub(super) struct Admission(Option<(Instant, [u64; 4])>);

impl Admission {
    /// Delta between consecutive observations of the same live stream.
    /// Ignore old activity after idle periods and never reset the API totals.
    pub(super) fn sample(&mut self, now: Instant, latency: &Latency) -> u8 {
        let counts = latency.admission_bands();
        let Some((last, previous)) = self.0.replace((now, counts)) else {
            return 0;
        };
        if now.duration_since(last) >= Engine::HISTORY_PRESSURE_TIMEOUT {
            return 0;
        }
        let delta = std::array::from_fn::<_, 4, _>(|i| counts[i].saturating_sub(previous[i]));
        let mut skip = delta.iter().sum::<u64>() / 1000;
        for i in (1..4).rev() {
            if delta[i] > skip {
                return i as u8;
            }
            skip -= delta[i];
        }
        0
    }
}

pub(super) fn writer_level(
    used: usize,
    capacity: usize,
    tick: Duration,
    heartbeat: Duration,
) -> u8 {
    let millis = |d: Duration| d.as_secs_f32() * 1000.;
    ((used * 4 / capacity).min(3) as u8)
        .max(level(millis(tick), [25., 100., 500.]))
        .max(level(millis(heartbeat), [1250., 1500., 2000.]))
}

#[derive(Default)]
pub(super) struct Governor {
    level: u8,
    last: Option<Instant>,
    relief: Option<Instant>,
}

impl Governor {
    fn update(&mut self, now: Instant, measured: u8) -> u8 {
        let missed = self
            .last
            .replace(now)
            .is_some_and(|last| now.duration_since(last) >= Engine::HISTORY_PRESSURE_TIMEOUT);
        // A stalled runtime can outlive the backlog buckets and invalidate
        // the admission delta. Resume from the same hold used by readers of
        // a stale sample until fresh probes show sustained relief.
        if missed {
            self.level = 3;
            self.relief = None;
        } else if measured >= self.level {
            self.level = measured;
            self.relief = None;
        } else if now.duration_since(*self.relief.get_or_insert(now)) >= RELIEF {
            self.level -= 1;
            self.relief = Some(now);
        }
        self.level
    }
}

impl Engine {
    pub(crate) const HISTORY_PRESSURE_TIMEOUT: Duration = Duration::from_secs(3);

    /// No waiting on the live path. If the control plane is busy, slow down
    /// until the next probe rather than contending with subscription changes.
    pub(crate) fn history_pressure(&self, host: &Host) -> u8 {
        let now = Instant::now();
        let streams = self.workers.try_lock().map_or(2, |mut workers| {
            workers
                .values_mut()
                .filter(|w| w.enabled)
                .map(|w| w.history_pressure(now))
                .max()
                .unwrap_or(0)
        });
        self.history_governor.try_lock().map_or(3, |mut governor| {
            governor.update(
                now,
                streams
                    .max(host_level(host))
                    .max(self.writers.budget.pressure()),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sampling_never_waits_for_subscription_changes() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let engine = Engine::load(dir.path().to_owned(), Default::default()).await?;
        let host = Host::default();
        assert_eq!(engine.history_pressure(&host), 0);
        let control = engine.workers.lock().await;
        assert_eq!(engine.history_pressure(&host), 2);
        drop(control);
        // The control lock has been released but the relief period has not elapsed.
        assert_eq!(engine.history_pressure(&host), 2);
        engine.shutdown().await
    }

    #[test]
    fn local_p999_uses_only_new_arrivals_and_preserves_api_histogram() {
        let mut admission = Admission::default();
        let start = Instant::now();
        let latency = Latency::default();
        latency.record(Duration::from_secs(2));
        assert_eq!(admission.sample(start, &latency), 0);
        for us in [499, 500, 999, 1000, 1499, 1500, 2500] {
            latency.record(Duration::from_micros(us));
            assert_eq!(admission.sample(start, &latency), (us / 500).min(3) as u8);
        }
        latency.record(Duration::from_millis(2));
        for _ in 0..999 {
            latency.record(Duration::from_micros(30));
        }
        assert_eq!(admission.sample(start, &latency), 0);
        latency.record(Duration::from_secs(1));
        assert_eq!(
            admission.sample(start + Engine::HISTORY_PRESSURE_TIMEOUT, &latency),
            0
        );
        assert_eq!(latency.snapshot().0, 1009);
    }

    #[test]
    fn overload_is_immediate_while_recovery_is_staged() {
        let mut governor = Governor::default();
        let start = Instant::now();
        let mut observe =
            |ms, pressure| governor.update(start + Duration::from_millis(ms), pressure);
        assert_eq!(observe(0, 0), 0);
        assert_eq!(observe(500, 3), 3);
        assert_eq!(observe(1000, 0), 3);
        assert_eq!(observe(2000, 3), 3);
        assert_eq!(observe(2500, 0), 3);
        assert_eq!(observe(4000, 0), 3);
        assert_eq!(observe(4500, 0), 2);
        assert_eq!(observe(6500, 0), 1);
        assert_eq!(observe(8500, 0), 0);
        assert_eq!(observe(11500, 0), 3);
        assert_eq!(observe(12000, 0), 3);
        assert_eq!(observe(14000, 0), 2);
        assert_eq!(observe(16000, 0), 1);
        assert_eq!(observe(18000, 0), 0);
    }

    #[test]
    fn any_writer_or_host_signal_can_trigger_backoff() {
        let ms = Duration::from_millis;
        assert_eq!(writer_level(8, 32, ms(0), ms(1100)), 1);
        assert_eq!(writer_level(1024, 2048, ms(0), ms(1100)), 2);
        assert_eq!(writer_level(24, 32, ms(0), ms(1100)), 3);
        assert_eq!(writer_level(0, 128, ms(100), ms(1100)), 2);
        assert_eq!(writer_level(0, 128, ms(0), ms(2000)), 3);
        let mut host = Host::default();
        assert_eq!(host_level(&host), 0);
        host.host_cpu_percent = Some(75.);
        assert_eq!(host_level(&host), 1);
        host.quota_cpu_percent = Some(90.);
        assert_eq!(host_level(&host), 2);
        host.quota_memory_percent = Some(98.);
        assert_eq!(host_level(&host), 3);
    }
}
