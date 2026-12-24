//! Track data rows separately from control messages and reserved FIFO slots.
//! One producer stamps each row immediately before send. The writer removes
//! that stamp before any disk work. Neither side waits for I/O under this lock.
use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::Notify;

#[derive(Default)]
pub(in crate::engine) struct Backlog {
    rows: Mutex<Rows>,
    timer: Notify,
}

#[derive(Default)]
struct Rows {
    queued: VecDeque<Instant>,
    waiting_timer: bool,
    timer_promotions: u64,
    high_since: Option<Instant>,
    high_time: Duration,
    epoch: Option<Instant>,
    recent: [Peak; 3],
}

#[derive(Default, Clone, Copy)]
struct Peak {
    second: u64,
    rows: usize,
    wait: Duration,
}

#[derive(serde::Serialize)]
pub(super) struct Report {
    pub(super) pending_rows: usize,
    timer_promotions: u64,
    pub recent_peak_rows: usize,
    oldest_ms: Option<u64>,
    pub recent_max_wait_ms: u64,
    high_total_ms: u64,
}

impl Rows {
    fn second(&self, now: Instant) -> u64 {
        self.epoch
            .map_or(0, |epoch| now.saturating_duration_since(epoch).as_secs())
    }

    fn peak(&mut self, now: Instant) -> &mut Peak {
        let second = self.second(now);
        let p = &mut self.recent[second as usize % 3];
        if p.second != second {
            *p = Peak {
                second,
                ..Peak::default()
            };
        }
        p
    }

    fn report(&self, now: Instant) -> Report {
        let second = self.second(now);
        let millis = |d: Duration| d.as_millis() as u64;
        let age = |t: Instant| now.saturating_duration_since(t);
        let oldest_ms = self.queued.front().copied().map(age).map(millis);
        let mut report = Report {
            pending_rows: self.queued.len(),
            timer_promotions: self.timer_promotions,
            recent_peak_rows: self.queued.len(),
            oldest_ms,
            recent_max_wait_ms: oldest_ms.unwrap_or(0),
            high_total_ms: millis(self.high_time + self.high_since.map(age).unwrap_or_default()),
        };
        for p in self.recent {
            if second.saturating_sub(p.second) < 3 {
                report.recent_peak_rows = report.recent_peak_rows.max(p.rows);
                report.recent_max_wait_ms = report.recent_max_wait_ms.max(millis(p.wait));
            }
        }
        report
    }
}

impl Backlog {
    pub(super) fn push(&self, queued: Instant, capacity: usize) {
        let mut rows = self.rows.lock().unwrap();
        rows.epoch.get_or_insert(queued);
        rows.queued.push_back(queued);
        // recv may already have released a permit just before pop().
        let count = rows.queued.len().min(capacity);
        let peak = rows.peak(queued);
        peak.rows = peak.rows.max(count);
        if count * 4 >= capacity * 3 {
            rows.high_since.get_or_insert(queued);
        }
        if std::mem::take(&mut rows.waiting_timer) {
            drop(rows);
            self.timer.notify_waiters();
        }
    }

    // Only the owning writer waits here, and only if ordinary disk slots
    // are saturated. Register before inspecting the queue to avoid a lost
    // wake. A cancelled wait leaves at most one harmless extra wake.
    pub(in crate::engine) async fn wait_for_row(&self) {
        let ready = self.timer.notified();
        {
            let mut rows = self.rows.lock().unwrap();
            if !rows.queued.is_empty() {
                return;
            }
            rows.waiting_timer = true;
        }
        ready.await;
    }

    pub(in crate::engine) fn timer_promoted(&self) {
        self.rows.lock().unwrap().timer_promotions += 1;
    }

    pub(super) fn pop(&self, now: Instant, capacity: usize) {
        let mut rows = self.rows.lock().unwrap();
        let Some(queued) = rows.queued.pop_front() else {
            return;
        };
        let peak = rows.peak(now);
        peak.wait = peak.wait.max(now.saturating_duration_since(queued));
        if rows.queued.len() * 4 < capacity * 3
            && let Some(start) = rows.high_since.take()
        {
            rows.high_time += now.saturating_duration_since(start);
        }
    }

    pub(super) fn try_report(&self, now: Instant) -> Option<Report> {
        self.rows.try_lock().ok().map(|rows| rows.report(now))
    }

    pub(super) fn report(&self, now: Instant) -> Report {
        self.rows.lock().unwrap().report(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_timer_wake_cannot_promote_a_later_idle_tick() {
        let backlog = Backlog::default();
        {
            let mut timer = std::pin::pin!(backlog.wait_for_row());
            assert!(futures_util::poll!(&mut timer).is_pending());
        }
        backlog.push(Instant::now(), 32);
        // A timer finding the row already queued must wake immediately.
        let mut queued = std::pin::pin!(backlog.wait_for_row());
        assert!(futures_util::poll!(&mut queued).is_ready());
        backlog.pop(Instant::now(), 32);
        let mut timer = std::pin::pin!(backlog.wait_for_row());
        assert!(futures_util::poll!(&mut timer).is_pending());
        backlog.push(Instant::now(), 32);
        assert!(futures_util::poll!(&mut timer).is_ready());
    }

    #[test]
    fn bursts_survive_empty_polls_then_age_out_without_new_rows() {
        let b = Backlog::default();
        let start = Instant::now();
        let time = |ms| start + Duration::from_millis(ms);
        for ms in 0..3 {
            b.push(time(ms), 4);
        }
        let busy = b.report(time(24));
        assert_eq!(busy.oldest_ms, Some(24));
        assert_eq!(busy.high_total_ms, 22);
        b.pop(time(30), 4);
        assert_eq!(b.report(time(31)).oldest_ms, Some(30));
        b.pop(time(50), 4);
        b.pop(time(55), 4);
        let idle = b.report(time(2100));
        assert_eq!(idle.pending_rows, 0);
        assert_eq!(idle.oldest_ms, None);
        assert_eq!(idle.high_total_ms, 28);
        assert_eq!(idle.recent_peak_rows, 3);
        assert_eq!(idle.recent_max_wait_ms, 53);
        let stale = b.report(time(3000));
        assert_eq!(stale.recent_peak_rows, 0);
        assert_eq!(stale.recent_max_wait_ms, 0);
        assert_eq!(stale.high_total_ms, 28);
    }

    #[test]
    fn stalled_fifo_stays_visible_after_peak_expires() {
        let b = Backlog::default();
        let start = Instant::now();
        b.push(start, 32);
        let stalled = b.report(start + Duration::from_secs(9));
        assert_eq!(stalled.recent_peak_rows, 1);
        assert_eq!(stalled.recent_max_wait_ms, 9000);
    }
}
