//! Book timestamps describe the last observation, not guaranteed coverage.
//! Use the same receipt clock for live readiness and sealed windows. A quiet
//! market can remain unchanged long after its expected update cadence.
use super::{Feed, Subscription};
use serde::{Deserialize, Serialize};

const MAX_INTERVALS: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Limits {
    pub source_limit_ms: u64,
    pub idle_limit_ms: u64,
}

impl Limits {
    pub(crate) fn for_stream(config: &Subscription) -> Option<Self> {
        if !matches!(
            config.feed,
            Feed::OrderBook | Feed::OrderBookL2 | Feed::BookTicker
        ) {
            return None;
        }
        let cadence = config.update_ms.or_else(|| {
            config
                .book_options()
                .and_then(|o| o.update_ms.first().copied())
        });
        Some(Self {
            source_limit_ms: cadence.map_or(5_000, |ms| (u64::from(ms) * 8).max(3_000)),
            idle_limit_ms: 30_000,
        })
    }

    pub(crate) fn delayed(self, received_ms: u64, source_ms: Option<u64>) -> bool {
        source_ms.is_some_and(|ms| received_ms.saturating_sub(ms) >= self.source_limit_ms)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Reason {
    StaleSource,
    Idle,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Interval {
    from_ms: u64,
    to_ms: u64,
    reason: Reason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Reading {
    received_ms: u64,
    delayed: bool,
    replay: bool,
    interrupted: bool,
}

// Kept only by the running writer. A sealed file cannot prove that the
// subscription continued through a pause, process restart or empty window.
pub(crate) struct Continuation {
    end_ms: u64,
    last: Reading,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BookFreshness {
    #[serde(flatten)]
    limits: Limits,
    observed_from_ms: u64,
    stale_ms: u64,
    idle_ms: u64,
    intervals: Vec<Interval>,
    truncated: bool,
    #[serde(skip)]
    last: Option<Reading>,
}

impl BookFreshness {
    pub(crate) fn has_delay(&self) -> bool {
        self.idle_ms != 0 || self.stale_ms != 0
    }

    pub(crate) fn new(
        limits: Limits,
        start_ms: u64,
        received_ms: u64,
        previous: Option<Continuation>,
    ) -> Self {
        let last = previous.filter(|p| p.end_ms == start_ms).map(|p| p.last);
        Self {
            limits,
            observed_from_ms: if last.is_some() {
                start_ms
            } else {
                received_ms
            },
            stale_ms: 0,
            idle_ms: 0,
            intervals: Vec::new(),
            truncated: false,
            last,
        }
    }

    fn add(&mut self, from_ms: u64, to_ms: u64, reason: Reason) {
        if from_ms >= to_ms {
            return;
        }
        let elapsed = to_ms - from_ms;
        match reason {
            Reason::StaleSource => self.stale_ms += elapsed,
            Reason::Idle => self.idle_ms += elapsed,
        }
        if let Some(last) = self.intervals.last_mut()
            && last.reason == reason
            && last.to_ms == from_ms
        {
            last.to_ms = to_ms;
        } else if self.intervals.len() < MAX_INTERVALS {
            self.intervals.push(Interval {
                from_ms,
                to_ms,
                reason,
            });
        } else {
            self.truncated = true;
        }
    }

    fn advance(&mut self, to_ms: u64) {
        if let Some(last) = self.last.filter(|last| !last.interrupted) {
            // Clip durations, never the original deadline. A book that was
            // already idle at rotation stays idle until a new receipt.
            let from_ms = last.received_ms.max(self.observed_from_ms);
            let idle_at = last.received_ms.saturating_add(self.limits.idle_limit_ms);
            if last.delayed {
                self.add(from_ms, to_ms.min(idle_at), Reason::StaleSource);
            }
            if idle_at < to_ms {
                self.add(idle_at.max(from_ms), to_ms, Reason::Idle);
            }
        }
    }

    pub(crate) fn interrupt(&mut self) {
        if let Some(last) = &mut self.last {
            last.interrupted = true;
        }
    }

    pub(crate) fn observe(&mut self, received_ms: u64, source_ms: Option<u64>, replay: bool) {
        // A clock rollback must never count a covered span twice. Keep the
        // most recent wall-clock observation until receipts catch up.
        if self.last.is_some_and(|last| received_ms < last.received_ms) {
            return;
        }
        if self.last.is_some_and(|last| last.replay == replay) {
            self.advance(received_ms);
        }
        self.last = Some(Reading {
            received_ms,
            delayed: self.limits.delayed(received_ms, source_ms),
            replay,
            interrupted: false,
        });
    }

    pub(crate) fn finish(&mut self, end_ms: u64) -> Option<Continuation> {
        self.advance(end_ms);
        let last = self.last.take()?;
        (!last.interrupted && !last.replay).then_some(Continuation { end_ms, last })
    }

    pub(crate) fn valid(&self, start_ms: u64, end_ms: u64) -> bool {
        if !(start_ms..end_ms).contains(&self.observed_from_ms)
            || self.limits.source_limit_ms == 0
            || self.limits.idle_limit_ms == 0
            || self.intervals.len() > MAX_INTERVALS
            || self.stale_ms.saturating_add(self.idle_ms) > end_ms - self.observed_from_ms
        {
            return false;
        }
        let mut previous = self.observed_from_ms;
        let (mut stale, mut idle) = (0, 0);
        for i in &self.intervals {
            if i.from_ms < previous || i.from_ms >= i.to_ms || i.to_ms > end_ms {
                return false;
            }
            match i.reason {
                Reason::StaleSource => stale += i.to_ms - i.from_ms,
                Reason::Idle => idle += i.to_ms - i.from_ms,
            }
            previous = i.to_ms;
        }
        if self.truncated {
            self.intervals.len() == MAX_INTERVALS
                && stale <= self.stale_ms
                && idle <= self.idle_ms
                && (self.stale_ms - stale).saturating_add(self.idle_ms - idle) <= end_ms - previous
                && (stale < self.stale_ms || idle < self.idle_ms)
        } else {
            stale == self.stale_ms && idle == self.idle_ms
        }
    }
}
