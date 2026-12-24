//! Time a pooled writer handoff once per blocking operation, never per row.
//! The storage closure is synchronous and stays on a single blocking thread.
use super::Latency;
use serde::Serialize;
use std::{
    cell::Cell,
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Trigger {
    Timer,
    Row,
}

#[derive(Clone, Copy, Serialize)]
struct Seal {
    end_ms: u64,
    seal_ms: f64,
    publication_lag_ms: Option<u64>,
}

#[derive(Clone, Copy, Serialize)]
struct Rotation {
    #[serde(flatten)]
    seal: Seal,
    trigger: Trigger,
    borrowed: bool,
    total_ms: f64,
    permit_ms: f64,
    dispatch_ms: f64,
    work_ms: f64,
    sync_ms: Option<f64>,
    write_ms: Option<f64>,
    encode_ms: Option<f64>,
}

#[derive(Default, Clone, Copy, Serialize)]
pub(crate) struct Rotations {
    samples: u64,
    borrowed: u64,
    latest: Option<Rotation>,
    worst: Option<Rotation>,
}

#[derive(Default)]
pub(crate) struct Timing {
    pub wait: Latency,
    pub permit: Latency,
    pub dispatch: Latency,
    pub work: Latency,
    pub encode: Latency,
    pub write: Latency,
    pub sync: Latency,
    rotations: Mutex<Rotations>,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Parts {
    // A measured zero still counts as a sample.
    encode: Option<Duration>,
    write: Option<Duration>,
    sync: Option<Duration>,
    seal: Option<Seal>,
}

thread_local! {
    static ACTIVE: Cell<Option<Parts>> = const { Cell::new(None) };
}

pub(crate) fn measure<T>(work: impl FnOnce() -> T) -> (T, Parts) {
    struct Restore(Option<Parts>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ACTIVE.set(self.0);
        }
    }
    let _guard = Restore(ACTIVE.replace(Some(Parts::default())));
    (work(), ACTIVE.get().expect("active writer measurement"))
}

pub(crate) fn sync(elapsed: Duration) {
    if let Some(mut p) = ACTIVE.get() {
        *p.sync.get_or_insert_default() += elapsed;
        ACTIVE.set(Some(p));
    }
}

pub(crate) fn sealed(end_ms: u64, seal_ms: f64, publication_lag_ms: Option<u64>) {
    if let Some(mut p) = ACTIVE.get() {
        p.seal = Some(Seal {
            end_ms,
            seal_ms,
            publication_lag_ms,
        });
        ACTIVE.set(Some(p));
    }
}

pub(crate) fn write<T>(op: impl FnOnce() -> T) -> T {
    let Some(mut p) = ACTIVE.get() else {
        return op();
    };
    let start = Instant::now();
    let value = op();
    *p.write.get_or_insert_default() += start.elapsed();
    ACTIVE.set(Some(p));
    value
}

// Gzip calls Archive::write synchronously. Exclude nested buffered writes
// from codec time. Digest updates inside the encoder remain included.
pub(crate) fn encode<T>(op: impl FnOnce() -> T) -> T {
    let Some(before) = ACTIVE.get() else {
        return op();
    };
    let start = Instant::now();
    let value = op();
    let elapsed = start.elapsed();
    let mut p = ACTIVE.get().unwrap();
    let io = p.write.unwrap_or_default() - before.write.unwrap_or_default();
    *p.encode.get_or_insert_default() += elapsed.saturating_sub(io);
    ACTIVE.set(Some(p));
    value
}

impl Timing {
    pub fn rotations(&self) -> Rotations {
        *self.rotations.lock().unwrap()
    }

    pub fn record(
        &self,
        permit: Duration,
        dispatch: Duration,
        work: Duration,
        parts: Parts,
        trigger: Option<Trigger>,
        borrowed: bool,
    ) {
        self.wait.record(permit + dispatch);
        self.permit.record(permit);
        self.dispatch.record(dispatch);
        self.work.record(work);
        for (metric, sample) in [
            (&self.write, parts.write),
            (&self.encode, parts.encode),
            (&self.sync, parts.sync),
        ] {
            if let Some(sample) = sample {
                metric.record(sample);
            }
        }
        // Keep the slowest *whole* barrier. Adding component percentiles
        // would mix unrelated windows and ordinary flushes.
        if let (Some(trigger), Some(seal)) = (trigger, parts.seal) {
            let ms = |elapsed: Duration| elapsed.as_micros() as f64 / 1000.0;
            let sample = Rotation {
                seal,
                trigger,
                borrowed,
                total_ms: ms(permit + dispatch + work),
                permit_ms: ms(permit),
                dispatch_ms: ms(dispatch),
                work_ms: ms(work),
                sync_ms: parts.sync.map(ms),
                write_ms: parts.write.map(ms),
                encode_ms: parts.encode.map(ms),
            };
            let mut rotations = self.rotations.lock().unwrap();
            rotations.samples = rotations.samples.saturating_add(1);
            rotations.borrowed = rotations.borrowed.saturating_add(u64::from(borrowed));
            rotations.latest = Some(sample);
            if rotations
                .worst
                .is_none_or(|prev| sample.total_ms > prev.total_ms)
            {
                rotations.worst = Some(sample);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn blocking_thread_reuse_keeps_measurements_separate() {
        let (_, first) = measure(|| {
            encode(|| write(|| ()));
            sync(Duration::from_millis(2));
            sync(Duration::from_millis(3));
        });
        assert!(first.encode.is_some() && first.write.is_some());
        assert_eq!(first.sync, Some(Duration::from_millis(5)));
        assert!(ACTIVE.get().is_none());
        let (_, second) = measure(|| ());
        assert!(second.write.is_none() && second.encode.is_none() && second.sync.is_none());
        let timing = Timing::default();
        timing.record(
            Duration::ZERO,
            Duration::ZERO,
            Duration::ZERO,
            first,
            None,
            false,
        );
        timing.record(
            Duration::ZERO,
            Duration::ZERO,
            Duration::ZERO,
            second,
            None,
            false,
        );
        assert_eq!(timing.sync.snapshot().0, 1);
        assert_eq!(timing.wait.snapshot().0, 2);
        assert_eq!(timing.rotations().samples, 0);
    }

    #[test]
    fn rotation_timings_preserve_the_entire_slowest_operation() {
        let timing = Timing::default();
        let ms = Duration::from_millis;
        let (_, first) = measure(|| {
            sync(ms(1));
            sealed(60_000, 3.0, Some(24));
        });
        let (_, second) = measure(|| {
            sync(ms(8));
            sealed(120_000, 9.0, None);
        });
        timing.record(ms(19), ms(2), ms(4), first, Some(Trigger::Row), true);
        timing.record(ms(1), ms(1), ms(10), second, Some(Trigger::Timer), false);
        let rotations = serde_json::to_value(timing.rotations()).unwrap();
        assert_eq!(rotations["samples"], 2);
        assert_eq!(rotations["borrowed"], 1);
        assert_eq!(rotations["worst"]["trigger"], "row");
        assert_eq!(rotations["worst"]["end_ms"], 60_000);
        assert_eq!(rotations["worst"]["sync_ms"], 1.0);
        assert_eq!(rotations["worst"]["total_ms"], 25.0);
        assert_eq!(rotations["latest"]["trigger"], "timer");
        assert_eq!(rotations["latest"]["sync_ms"], 8.0);
        assert!(rotations["latest"]["publication_lag_ms"].is_null());
    }
}
