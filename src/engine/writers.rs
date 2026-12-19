//! Writer tasks do blocking filesystem work. They must never share the
//! runtime that receives exchange data, serves HTTP or drives the watchdog.
use super::MAX_STREAMS;
use anyhow::{Context, Result, ensure};
use std::{env, thread};
use tokio::runtime::{Builder, Handle, Runtime};

const STACK_SIZE: usize = 512 * 1024;

pub(super) struct Writers(Option<Runtime>);

impl Writers {
    pub fn configured() -> Result<Self> {
        let count = match env::var("TICKACHE_WRITER_THREADS") {
            Ok(value) => value.parse().context("Invalid TICKACHE_WRITER_THREADS")?,
            Err(env::VarError::NotPresent) => 0,
            Err(error) => return Err(error).context("Invalid TICKACHE_WRITER_THREADS"),
        };
        Self::new(count)
    }

    pub fn new(count: usize) -> Result<Self> {
        ensure!(
            count <= MAX_STREAMS,
            "TICKACHE_WRITER_THREADS must be in 0..={MAX_STREAMS}"
        );
        if count == 0 {
            return Ok(Self(None));
        }
        let pool = Builder::new_multi_thread()
            .worker_threads(count)
            .thread_stack_size(STACK_SIZE)
            .thread_name("tickache-writer")
            .build()
            .context("Failed to create writer pool")?;
        Ok(Self(Some(pool)))
    }

    pub fn spawn(
        &self,
        name: String,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> Result<()> {
        if let Some(pool) = &self.0 {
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
        if let Some(pool) = self.0.take() {
            // Engine::shutdown has drained the FIFOs and synced every store.
            // Dropping a Runtime directly from an asynchronous caller panics.
            pool.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
