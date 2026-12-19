//! A timer may flush while a frame is being decoded, but must not seal
//! the frame's interval ahead of the producer in the writer FIFO.
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
};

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
