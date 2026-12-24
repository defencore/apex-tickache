//! Bounded latency windows. Only the open five-second slice is dense.
//! Readers copy shared slices under the lock and compute ranks after release.
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const STEP: u64 = 5;
const LINEAR: usize = 256;
const BINS: usize = LINEAR + 8 * (u64::BITS as usize - 11);
const SPANS: [(&str, u64); 3] = [("1m", 60), ("5m", 300), ("15m", 900)];
const MAX_AGE: u64 = 900 / STEP;

// Eight microseconds per bin below 2.048 ms. An observation at 2 ms
// always falls in a different bin from an observation below the target.
fn bin(us: u64) -> usize {
    if us < 2048 {
        return (us / 8) as usize;
    }
    let power = us.ilog2();
    LINEAR + (power - 11) as usize * 8 + ((us >> (power - 3)) & 7) as usize
}

fn upper(i: usize) -> f64 {
    let us = if i < LINEAR {
        (i * 8 + 7) as u64
    } else {
        let offset = i - LINEAR;
        let width = 256_u64 << (offset / 8);
        width * (8 + offset as u64 % 8) + (width - 1)
    };
    us as f64 / 1000.0
}

#[derive(Clone)]
struct Slice {
    index: u64,
    data: Arc<[(u16, u32)]>,
}

struct History {
    index: u64,
    counts: [u32; BINS],
    completed: VecDeque<Slice>,
}

impl History {
    fn advance(&mut self, index: u64) {
        if index <= self.index {
            return;
        }
        while self
            .completed
            .front()
            .is_some_and(|s| index - s.index >= MAX_AGE)
        {
            self.completed.pop_front();
        }
        if index - self.index < MAX_AGE {
            let data = self
                .counts
                .iter()
                .enumerate()
                .filter(|(_, n)| **n > 0)
                .map(|(i, n)| (i as u16, *n))
                .collect();
            self.completed.push_back(Slice {
                index: self.index,
                data,
            });
        }
        self.counts.fill(0);
        self.index = index;
    }
}

pub(crate) struct Rolling {
    epoch: Instant,
    history: Mutex<Option<Box<History>>>,
}

impl Default for Rolling {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            history: Mutex::default(),
        }
    }
}

impl Rolling {
    pub(crate) fn record(&self, now: Instant, elapsed: Duration) {
        let index = now.saturating_duration_since(self.epoch).as_secs() / STEP;
        let i = bin(elapsed.as_micros().min(u64::MAX as u128) as u64);
        let mut guard = self.history.lock().unwrap();
        let h = guard.get_or_insert_with(|| {
            Box::new(History {
                index,
                counts: [0; BINS],
                completed: VecDeque::new(),
            })
        });
        h.advance(index);
        h.counts[i] = h.counts[i].saturating_add(1);
    }

    pub(crate) fn report(&self, now: Instant) -> Value {
        let index = now.saturating_duration_since(self.epoch).as_secs() / STEP;
        let mut slices = Vec::with_capacity(MAX_AGE as usize);
        let mut counts = [0_u32; BINS];
        let mut last = index;
        {
            let guard = self.history.lock().unwrap();
            if let Some(h) = guard.as_ref()
                && index.saturating_sub(h.index) < MAX_AGE
            {
                last = h.index;
                counts.copy_from_slice(&h.counts);
                slices.extend(h.completed.iter().rev().cloned());
            }
        }
        let mut result = json!({});
        let mut sums = counts.map(u64::from);
        let mut slices = slices.iter().peekable();
        for (label, seconds) in SPANS {
            if index.saturating_sub(last) >= seconds / STEP {
                result[label] = summary(&[0; BINS]);
                continue;
            }
            while let Some(slice) =
                slices.next_if(|s| index.saturating_sub(s.index) < seconds / STEP)
            {
                for &(i, n) in slice.data.iter() {
                    sums[i as usize] += u64::from(n);
                }
            }
            result[label] = summary(&sums);
        }
        result
    }
}

fn summary(counts: &[u64; BINS]) -> Value {
    let samples = counts.iter().sum::<u64>();
    let percentile = |divisor: u64| {
        let mut skip = samples / divisor;
        for (i, &n) in counts.iter().enumerate().rev() {
            if n > skip {
                return Some(upper(i));
            }
            skip -= n;
        }
        None
    };
    json!({"samples":samples,"p99_ms":percentile(100),"p999_ms":percentile(1000)})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rolling_ranks_age_out_even_when_quiet() {
        let windows = Rolling::default();
        let time = |s| windows.epoch + Duration::from_secs(s);
        for _ in 0..998 {
            windows.record(time(0), Duration::from_micros(1999));
        }
        for _ in 0..2 {
            windows.record(time(0), Duration::from_micros(2000));
        }
        let first = windows.report(time(59));
        assert_eq!(first["1m"]["samples"], 1000);
        assert_eq!(first["1m"]["p99_ms"], 1.999);
        assert_eq!(first["1m"]["p999_ms"], 2.007);
        assert_eq!(windows.report(time(60))["1m"]["samples"], 0);
        windows.record(time(60), Duration::from_millis(5));
        let later = windows.report(time(300));
        assert_eq!(later["1m"]["samples"], 0);
        assert_eq!(later["5m"]["samples"], 1);
        assert_eq!(later["15m"]["samples"], 1001);
        assert!(windows.report(time(960))["15m"]["p999_ms"].is_null());
        windows.record(time(1000), Duration::from_millis(1));
        assert_eq!(windows.report(time(1000))["15m"]["samples"], 1);
        assert_eq!(upper(bin(u64::MAX)), u64::MAX as f64 / 1000.0);
    }
}
