//! Separate normal task liveness from progress while ownership is drained.
use std::{
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};
use tokio::task::AbortHandle;

const DRAIN_STALL: Duration = Duration::from_secs(15);

#[derive(Default)]
pub(super) struct Supervision {
    pub pressure: crate::watchdog::Progress,
    pub reopen: crate::watchdog::Progress,
    tasks: OnceLock<[AbortHandle; 2]>,
    drain: Mutex<Option<Instant>>,
}

impl Supervision {
    pub fn watch(&self, tasks: [AbortHandle; 2]) {
        self.pressure.mark();
        self.reopen.mark();
        self.tasks.set(tasks).expect("monitors installed twice");
    }

    pub fn running(&self) -> bool {
        self.tasks.get().is_none_or(|tasks| {
            tasks.iter().all(|t| !t.is_finished())
                && self.pressure.recent(Duration::from_secs(30))
                && self.reopen.recent(Duration::from_secs(120))
        })
    }

    pub fn progress(&self) {
        *self.drain.lock().unwrap() = Some(Instant::now());
    }

    // A service-manager watchdog must notice a stalled final sync even if
    // the active worker registry has already been emptied for shutdown.
    pub fn draining(&self) -> Option<bool> {
        self.drain
            .lock()
            .unwrap()
            .map(|last| last.elapsed() < DRAIN_STALL)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_monitor_and_stalled_drain_are_unhealthy() {
        for failed in 0..2 {
            let state = Supervision::default();
            let mut tasks = [
                tokio::spawn(std::future::pending::<()>()),
                tokio::spawn(std::future::pending::<()>()),
            ];
            state.watch([tasks[0].abort_handle(), tasks[1].abort_handle()]);
            assert!(state.running());
            state.pressure.stall();
            assert!(!state.running());
            state.pressure.mark();
            state.reopen.stall();
            assert!(!state.running());
            state.reopen.mark();
            assert!(state.running());
            assert_eq!(state.draining(), None);
            tasks[failed].abort();
            let _ = (&mut tasks[failed]).await;
            assert!(!state.running());
            state.progress();
            tasks[1 - failed].abort();
            assert_eq!(state.draining(), Some(true));
            *state.drain.lock().unwrap() = Some(Instant::now() - DRAIN_STALL);
            assert_eq!(state.draining(), Some(false));
            state.progress();
            assert_eq!(state.draining(), Some(true));
        }
    }
}
