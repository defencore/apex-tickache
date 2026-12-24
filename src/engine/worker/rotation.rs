//! A timer may flush while a frame is being decoded, but must not seal
//! the frame's interval ahead of the producer in the writer FIFO.
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
};

// Spread ordinary one-second flushes over the second. Always schedule
// a check 50 ms after each UTC minute. All configured windows are multiples
// of a minute, including after a paused stream is reconfigured in place.
pub(super) struct Timer {
    phase: u64,
}

impl Timer {
    pub(super) fn new(id: &str) -> Self {
        Self {
            phase: 150 + u64::from(crc32fast::hash(id.as_bytes())) % 700,
        }
    }

    pub(super) fn delay(&self, now: u64) -> std::time::Duration {
        let next = |period, phase| {
            let at = now % period;
            if at < phase {
                phase - at
            } else {
                period + phase - at
            }
        };
        std::time::Duration::from_millis(next(1000, self.phase).min(next(60_000, 50)))
    }
}

#[derive(Default)]
pub(crate) struct Fence(AtomicUsize);

pub(crate) struct Guard<'a>(&'a AtomicUsize);

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

impl Fence {
    pub fn busy(&self) -> bool {
        self.0.load(SeqCst) != 0
    }

    pub fn enter(&self) -> Guard<'_> {
        self.0.fetch_add(1, SeqCst);
        Guard(&self.0)
    }

    pub async fn protect<F: Future>(&self, future: F) -> F::Output {
        // No guard while waiting for another socket read. A producer blocked
        // on a full writer queue holds an additional guard across that wait.
        let mut future = pin!(future);
        poll_fn(|cx| {
            let _poll = self.enter();
            future.as_mut().poll(cx)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::poll;
    use std::task::Poll;

    #[test]
    fn flushes_are_staggered_but_seals_keep_their_utc_deadline() {
        let a = Timer::new("binance-futures-BTCUSDT-trades");
        let b = Timer::new("binance-futures-SOLUSDT-agg_trades");
        assert_ne!(a.phase, b.phase);
        for timer in [a, b] {
            for boundary in (60_000..=900_000).step_by(60_000) {
                for at in [boundary - 1, boundary, boundary + 49] {
                    assert_eq!(at + timer.delay(at).as_millis() as u64, boundary + 50);
                }
            }
            assert_eq!(timer.delay(50).as_millis() as u64, timer.phase - 50);
            for at in 0..=2000 {
                assert!((1..=1000).contains(&timer.delay(at).as_millis()));
            }
        }
    }

    #[tokio::test]
    async fn idle_socket_allows_rotation_and_cancellation_releases_backpressure() {
        let fence = Fence::default();
        let (tx, rx) = tokio::sync::oneshot::channel();
        {
            let mut stream = pin!(fence.protect(async {
                assert!(fence.busy());
                rx.await.unwrap();
                assert!(fence.busy());
                let _queue = fence.enter();
                std::future::pending::<()>().await
            }));
            assert_eq!(poll!(&mut stream), Poll::Pending);
            assert!(!fence.busy());
            tx.send(()).unwrap();
            assert_eq!(poll!(&mut stream), Poll::Pending);
            assert!(fence.busy());
        }
        assert!(!fence.busy());
    }
}
