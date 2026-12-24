//! Writer tasks do blocking filesystem work. They must never share the
//! runtime that receives exchange data, serves HTTP or drives the watchdog.
use super::MAX_STREAMS;
use crate::metrics::barrier::Trigger;
use anyhow::{Context, Result, ensure};
use std::time::Instant;
use std::{
    env,
    sync::{
        Arc,
        atomic::{
            AtomicU64, AtomicUsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
    thread,
};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const STACK_SIZE: usize = 512 * 1024;
const BACKGROUND_IO: usize = 4;
const RECORDING_IO: usize = 2;
const LIVE_IO: usize = 2;

// Written readers have priority over queued rotations. Tasks already
// handed off keep their slot until completion, including after cancellation.
#[derive(Debug)]
pub(super) struct WrittenLease(Arc<AtomicUsize>);

impl Drop for WrittenLease {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

#[derive(Clone, Copy)]
pub(super) enum Priority<'a> {
    Background,
    Timer(&'a super::worker::backlog::Backlog),
    Recording,
    Written,
}

pub(super) struct Writers {
    pool: Option<Runtime>,
    pub(super) disk: Disk,
    pub(super) budget: Budget,
    pub(super) replay: super::live::Settings,
}

// An incoming row can rotate a window while timer jobs from quiet streams
// are waiting. Let it use two more slots without queuing an entire minute
// of ordinary jobs in front of written readers. The runtime caps all three
// classes together even when every stream has a reader.
#[derive(Clone)]
pub(super) enum Disk {
    Dedicated,
    Shared {
        ordinary: Arc<Semaphore>,
        recording: Arc<Semaphore>,
        spare: Arc<Semaphore>,
        written: Arc<AtomicUsize>,
    },
}

impl Disk {
    pub(super) fn shared() -> Self {
        Self::Shared {
            ordinary: Arc::new(Semaphore::new(BACKGROUND_IO)),
            recording: Arc::new(Semaphore::new(RECORDING_IO)),
            spare: Arc::new(Semaphore::new(LIVE_IO)),
            written: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub(super) fn written_lease(&self) -> Option<WrittenLease> {
        let Self::Shared { written, .. } = self else {
            return None;
        };
        written.fetch_add(1, SeqCst);
        Some(WrittenLease(written.clone()))
    }

    pub(super) async fn run<T: Send + 'static>(
        &self,
        priority: Priority<'_>,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T> {
        self.dispatch(priority, false, move |_, _| work()).await
    }

    async fn dispatch<T: Send + 'static>(
        &self,
        priority: Priority<'_>,
        rotating: bool,
        work: impl FnOnce(Instant, bool) -> T + Send + 'static,
    ) -> Result<T> {
        let Self::Shared {
            ordinary,
            recording,
            spare,
            written,
        } = self
        else {
            return Ok(work(Instant::now(), false));
        };
        // A row-triggered seal can use idle written-reader capacity. After
        // waiting, recheck for new subscribers before accepting the loan.
        // Keep the ordinary and recording queues in place throughout.
        let overflow = async {
            if written.load(SeqCst) == 0 {
                let slot = spare.clone().acquire_owned().await;
                // Order the grant against written_lease(), even on another
                // runtime. Readers joining after this point see an active loan.
                if written.load(SeqCst) == 0 {
                    return slot;
                }
            }
            // A reader appeared while this rotation was queued. Continue
            // waiting on the two normal branches without rejoining them.
            std::future::pending().await
        };
        let (permit, borrowed) = match priority {
            Priority::Background => (Some(ordinary.clone().acquire_owned().await?), false),
            // Keep the timer's original place in line. If a data row gets
            // stuck behind it, also compete for the recording reserve.
            Priority::Timer(backlog) => tokio::select! {
                biased;
                slot = ordinary.clone().acquire_owned() => (Some(slot?), false),
                slot = async {
                    backlog.wait_for_row().await;
                    tokio::select! {
                        biased;
                        slot = recording.clone().acquire_owned() => slot.map(|p| (Some(p), false)),
                        slot = overflow, if rotating => slot.map(|p| (Some(p), true)),
                    }
                } => {
                    let slot = slot?;
                    backlog.timer_promoted();
                    slot
                }
            },
            // Prefer the slots that only row barriers can use. Otherwise
            // simultaneous seals may queue behind rows with idle capacity.
            Priority::Recording => tokio::select! {
                biased;
                slot = recording.clone().acquire_owned() => (Some(slot?), false),
                slot = ordinary.clone().acquire_owned() => (Some(slot?), false),
                slot = overflow, if rotating => (Some(slot?), true),
            },
            Priority::Written => (None, false),
        };
        let admitted = Instant::now();
        Ok(tokio::task::spawn_blocking(move || {
            let _permit = permit;
            work(admitted, borrowed)
        })
        .await?)
    }

    // Stop timing when the blocking worker takes ownership of the store.
    // Include both semaphore contention and runtime dispatch.
    pub(super) async fn barrier<T: Send + 'static>(
        &self,
        priority: Priority<'_>,
        rotation: Option<Trigger>,
        timing: &crate::metrics::barrier::Timing,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let submitted = Instant::now();
        let (permit, dispatch, work, parts, borrowed, result) = self
            .dispatch(priority, rotation.is_some(), move |admitted, borrowed| {
                let started = Instant::now();
                let (result, parts) = crate::metrics::barrier::measure(work);
                (
                    admitted - submitted,
                    started - admitted,
                    started.elapsed(),
                    parts,
                    borrowed,
                    result,
                )
            })
            .await?;
        timing.record(permit, dispatch, work, parts, rotation, borrowed);
        result
    }
}

// One admission budget per recorder. The per-stream FIFO still bounds the
// number of small messages. Only data waits for bytes, never control messages.
#[derive(Clone)]
pub(super) struct Budget {
    bytes: Arc<Semaphore>,
    limit: usize,
    waits: Arc<AtomicU64>,
}

impl Budget {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Arc::new(Semaphore::new(limit)),
            limit,
            waits: Arc::default(),
        }
    }

    pub(super) async fn reserve(&self, bytes: usize) -> OwnedSemaphorePermit {
        // A single very large exchange frame must still make progress.
        let count = bytes.min(self.limit) as u32;
        if let Ok(permit) = self.bytes.clone().try_acquire_many_owned(count) {
            return permit;
        }
        self.waits.fetch_add(1, Relaxed);
        self.bytes
            .clone()
            .acquire_many_owned(count)
            .await
            .expect("writer budget stays open")
    }

    // The row already owns permits. Waiting for more while holding them
    // could deadlock admission, so sharing encoded bytes is opportunistic.
    pub(super) fn try_extend(&self, permit: &mut OwnedSemaphorePermit, bytes: usize) -> bool {
        let Ok(extra) = self.bytes.clone().try_acquire_many_owned(bytes as u32) else {
            return false;
        };
        permit.merge(extra);
        true
    }

    pub(super) fn pressure(&self) -> u8 {
        ((self.limit - self.bytes.available_permits()) * 4 / self.limit).min(3) as u8
    }

    pub(super) fn report(&self) -> serde_json::Value {
        serde_json::json!({
            "used_bytes": self.limit - self.bytes.available_permits(),
            "limit_bytes": self.limit,
            "waits": self.waits.load(Relaxed),
        })
    }
}

impl Writers {
    pub fn configured() -> Result<Self> {
        let count = match env::var("TICKACHE_WRITER_THREADS") {
            Ok(value) => value.parse().context("Invalid TICKACHE_WRITER_THREADS")?,
            Err(env::VarError::NotPresent) => 0,
            Err(error) => return Err(error).context("Invalid TICKACHE_WRITER_THREADS"),
        };
        let bytes = match env::var("TICKACHE_WRITER_QUEUE_BYTES") {
            Ok(value) => value
                .parse()
                .context("Invalid TICKACHE_WRITER_QUEUE_BYTES")?,
            Err(env::VarError::NotPresent) => 32 << 20,
            Err(error) => return Err(error).context("Invalid TICKACHE_WRITER_QUEUE_BYTES"),
        };
        ensure!(
            (1 << 20..=1 << 30).contains(&bytes),
            "TICKACHE_WRITER_QUEUE_BYTES must be from 1 MiB to 1 GiB"
        );
        ensure!(
            bytes <= Semaphore::MAX_PERMITS,
            "Writer queue budget exceeds the platform semaphore limit"
        );
        Self::with_budget(
            count,
            Budget::new(bytes),
            super::live::Settings::configured()?,
        )
    }

    #[cfg(test)]
    pub fn new(count: usize) -> Result<Self> {
        Self::with_budget(
            count,
            Budget::new(32 << 20),
            super::live::Settings::default(),
        )
    }

    fn with_budget(count: usize, budget: Budget, replay: super::live::Settings) -> Result<Self> {
        ensure!(
            count <= MAX_STREAMS,
            "TICKACHE_WRITER_THREADS must be in 0..={MAX_STREAMS}"
        );
        if count == 0 {
            return Ok(Self {
                pool: None,
                disk: Disk::Dedicated,
                budget,
                replay,
            });
        }
        let pool = Builder::new_multi_thread()
            .worker_threads(count)
            .max_blocking_threads(BACKGROUND_IO + RECORDING_IO + LIVE_IO)
            .thread_stack_size(STACK_SIZE)
            .thread_name("tickache-writer")
            .build()
            .context("Failed to create writer pool")?;
        Ok(Self {
            pool: Some(pool),
            disk: Disk::shared(),
            budget,
            replay,
        })
    }

    pub fn spawn(
        &self,
        name: String,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> Result<()> {
        if let Some(pool) = &self.pool {
            pool.spawn(task);
        } else {
            // block_on polls the root future on this dedicated OS thread.
            let handle = Handle::current();
            thread::Builder::new()
                .name(name)
                .stack_size(STACK_SIZE)
                .spawn(move || handle.block_on(task))?;
        }
        Ok(())
    }
}

impl Drop for Writers {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            // Engine::shutdown has drained the FIFOs and synced every store.
            // Dropping a Runtime directly from an asynchronous caller panics.
            pool.shutdown_background();
        }
    }
}

#[cfg(test)]
mod rotation_benchmark;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_busy_rotations_can_borrow_unused_written_capacity() -> Result<()> {
        let disk = Disk::shared();
        let Disk::Shared {
            ordinary,
            recording,
            spare,
            ..
        } = &disk
        else {
            unreachable!()
        };
        let _ordinary = ordinary.acquire_many(BACKGROUND_IO as u32).await?;
        let _recording = recording.acquire_many(RECORDING_IO as u32).await?;
        let seal = || disk.dispatch(Priority::Recording, true, |_, loan| loan);
        let deadline = std::time::Duration::from_secs(3);

        // Normal batches do not take written capacity.
        let mut batch = std::pin::pin!(disk.dispatch(Priority::Recording, false, |_, _| ()));
        assert!(futures_util::poll!(&mut batch).is_pending());
        assert!(tokio::time::timeout(deadline, seal()).await??);

        // A written reader can join *after* a rotation started waiting.
        // Releasing idle slots must not lend one to the pending rotation.
        let full = spare.acquire_many(LIVE_IO as u32).await?;
        let mut pending = std::pin::pin!(seal());
        assert!(futures_util::poll!(&mut pending).is_pending());
        let first = disk.written_lease();
        let second = disk.written_lease();
        drop(full);
        assert!(futures_util::poll!(&mut pending).is_pending());
        drop(first);
        assert!(futures_util::poll!(std::pin::pin!(seal())).is_pending());
        tokio::time::timeout(deadline, disk.run(Priority::Written, || ())).await??;
        drop(second);
        assert!(tokio::time::timeout(deadline, seal()).await??);
        Ok(())
    }

    #[tokio::test]
    async fn live_io_can_progress_before_an_ordinary_slot_is_free() -> Result<()> {
        let writers = Writers::new(1)?;
        let Disk::Shared {
            ordinary: slots,
            recording,
            ..
        } = &writers.disk
        else {
            unreachable!()
        };
        let shared = slots.clone();
        let reserved = recording.clone();
        writers
            .disk
            .run(Priority::Recording, move || {
                assert_eq!(shared.available_permits(), BACKGROUND_IO);
                assert_eq!(reserved.available_permits(), RECORDING_IO - 1);
            })
            .await?;
        let busy = slots.acquire_many(BACKGROUND_IO as u32).await?;
        let disk = writers.disk.clone();
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            disk.run(Priority::Recording, || ()),
        )
        .await??;
        let overflow = recording.acquire_many(RECORDING_IO as u32).await?;
        let (done, result) = tokio::sync::oneshot::channel();
        writers.spawn("barriers".into(), async move {
            let mut ordinary = std::pin::pin!(disk.run(Priority::Background, || ()));
            assert!(futures_util::poll!(&mut ordinary).is_pending());
            let mut active = std::pin::pin!(disk.run(Priority::Recording, || ()));
            assert!(futures_util::poll!(&mut active).is_pending());
            disk.run(Priority::Written, || ()).await.unwrap();
            assert!(futures_util::poll!(&mut ordinary).is_pending());
            let _ = done.send(());
            ordinary.await.unwrap();
            active.await.unwrap();
        })?;
        tokio::time::timeout(std::time::Duration::from_secs(3), result).await??;
        drop(overflow);
        drop(busy);
        let _all = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            slots.acquire_many(BACKGROUND_IO as u32),
        )
        .await??;
        Ok(())
    }

    #[tokio::test]
    async fn cached_frames_never_wait_for_extra_queue_budget() {
        let budget = Budget::new(1024);
        let mut held = budget.reserve(768).await;
        assert!(!budget.try_extend(&mut held, 257));
        assert_eq!(budget.report()["used_bytes"], 768);
        assert!(budget.try_extend(&mut held, 256));
        assert_eq!(budget.report()["used_bytes"], 1024);
        assert_eq!(budget.report()["waits"], 0);
        drop(held);
        assert_eq!(budget.report()["used_bytes"], 0);
    }

    #[tokio::test]
    async fn queue_bytes_are_shared_and_returned_on_cancellation() {
        let budget = Budget::new(1024);
        let another = budget.clone();
        let held = budget.reserve(768).await;
        assert_eq!(another.pressure(), 3);
        {
            let mut blocked = std::pin::pin!(another.reserve(512));
            assert!(futures_util::poll!(&mut blocked).is_pending());
        }
        assert_eq!(budget.report()["used_bytes"], 768);
        assert_eq!(budget.report()["waits"], 1);
        drop(held);
        let oversized = another.reserve(2048).await;
        assert_eq!(budget.report()["used_bytes"], 1024);
        drop(oversized);
        assert_eq!(budget.pressure(), 0);
    }

    #[tokio::test]
    async fn bounded_writer_threads_are_independent_of_the_network_runtime() -> Result<()> {
        assert!(Writers::new(MAX_STREAMS + 1).is_err());
        let network_thread = thread::current().id();
        for count in [0, 1] {
            let writers = Writers::new(count)?;
            let mut tasks = Vec::new();
            for _ in 0..3 {
                let (started, thread_id) = tokio::sync::oneshot::channel();
                let (finish, wait) = tokio::sync::oneshot::channel();
                writers.spawn("writer-test".into(), async move {
                    let _ = started.send(thread::current().id());
                    let _ = wait.await;
                })?;
                tasks.push((finish, thread_id));
            }
            let mut threads = std::collections::HashSet::new();
            for (_, thread_id) in &mut tasks {
                threads.insert(
                    tokio::time::timeout(std::time::Duration::from_secs(3), thread_id).await??,
                );
            }
            assert!(!threads.contains(&network_thread));
            assert_eq!(threads.len(), if count == 0 { 3 } else { count });
            for (finish, _) in tasks {
                finish.send(()).unwrap();
            }
        }
        Ok(())
    }
}
