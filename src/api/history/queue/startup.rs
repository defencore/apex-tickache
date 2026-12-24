//! Storage failures in the export queue must not delay exchange capture.
use super::{ApiError, App, Queue, StatusCode};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::Ordering::{Acquire, Release},
    },
    time::Duration,
};

impl Queue {
    pub(crate) fn deferred(dir: &Path) -> anyhow::Result<Arc<Self>> {
        super::super::export::validate_worker()?;
        let queue = Self::build(dir.join("history"))?;
        queue.retry_seconds.store(1, Release);
        Ok(queue)
    }

    #[cfg(test)]
    pub(crate) fn open(dir: &Path) -> anyhow::Result<Arc<Self>> {
        let queue = Self::deferred(dir)?;
        queue.load_index()?;
        queue.retry_seconds.store(0, Release);
        Ok(queue)
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.retry_seconds.load(Acquire) == 0
    }

    pub(crate) fn ensure_ready(&self) -> Result<(), ApiError> {
        let wait = self.retry_seconds.load(Acquire);
        if wait > 0 {
            return Err(ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "History storage is recovering. Retry later.".into(),
                Some(wait),
            ));
        }
        Ok(())
    }

    pub(super) async fn restore_when_available(self: &Arc<Self>, app: &App) {
        let mut delay = 1;
        while !app.stop.is_cancelled() {
            let queue = self.clone();
            // Join the blocking operation even on stop. No old worker may
            // touch this directory once a new runtime begins its recovery.
            let result = tokio::task::spawn_blocking(move || queue.load_index()).await;
            if app.stop.is_cancelled() {
                return;
            }
            match result {
                Ok(Ok(())) => {
                    self.start_workers(app);
                    self.retry_seconds.store(0, Release);
                    tracing::info!("History queue ready");
                    return;
                }
                Ok(Err(error)) => {
                    tracing::warn!(%error, retry_seconds=delay, "History storage unavailable");
                }
                Err(error) => {
                    tracing::error!(%error, retry_seconds=delay, "History recovery task failed");
                }
            }
            self.retry_seconds.store(delay, Release);
            tokio::select! {
                _ = app.stop.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(delay)) => {}
            }
            delay = (delay * 2).min(60);
        }
    }
}
