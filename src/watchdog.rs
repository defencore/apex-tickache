//! systemd readiness and optional watchdog. No service manager is needed for local runs.

use anyhow::Result;
use std::{
    cell::RefCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

// An independent monotonic clock per background task. Unrelated streams
// must never hide a hung pressure probe, restore or archive read.
#[derive(Clone)]
pub(crate) struct Progress(Arc<Mutex<Instant>>);

impl Default for Progress {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }
}

impl Progress {
    pub fn mark(&self) {
        *self.0.lock().unwrap() = Instant::now();
    }
    pub fn recent(&self, limit: Duration) -> bool {
        self.0.lock().unwrap().elapsed() < limit
    }

    // Store::open runs entirely on one blocking thread. Drop also clears
    // the observer during unwinding before the thread is reused.
    pub fn observe(&self) -> impl Drop + use<> {
        struct Guard(Option<Progress>);
        impl Drop for Guard {
            fn drop(&mut self) {
                REOPEN.replace(self.0.take());
            }
        }
        self.mark();
        Guard(REOPEN.replace(Some(self.clone())))
    }

    #[cfg(test)]
    pub fn stall(&self) {
        *self.0.lock().unwrap() = Instant::now() - Duration::from_secs(180);
    }
}

thread_local! {
    static REOPEN: RefCell<Option<Progress>> = const { RefCell::new(None) };
}

static RESTORE_PROGRESS: AtomicBool = AtomicBool::new(false);

// Workers call this only after making progress through retained data. Coalesce
// all updates between notifications without a timer or socket per writer.
pub fn restore_progress() {
    REOPEN.with_borrow(|active| {
        if let Some(pulse) = active {
            pulse.mark();
        }
    });
    RESTORE_PROGRESS.store(true, Relaxed);
}

#[must_use = "hold the watchdog until the server shuts down"]
pub struct Watchdog(Option<JoinHandle<()>>);

impl Drop for Watchdog {
    fn drop(&mut self) {
        // A detached task could keep feeding the watchdog after an in-process restart.
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

#[cfg(not(unix))]
pub struct Notifier;

#[cfg(not(unix))]
impl Notifier {
    pub fn connect() -> Result<Self> {
        Ok(Self)
    }

    pub async fn restore<T>(&self, load: impl Future<Output = Result<T>>, _: bool) -> Result<T> {
        load.await
    }

    pub fn start(self, _: impl Fn() -> bool + Send + 'static) -> Result<Watchdog> {
        Ok(Watchdog(None))
    }
}

#[cfg(unix)]
pub use systemd::Notifier;

#[cfg(unix)]
mod systemd {
    use super::*;
    use anyhow::Context;
    use std::env;
    use std::ffi::OsStr;
    use std::os::unix::net::{SocketAddr, UnixDatagram};
    use std::time::Duration;

    fn address(name: &OsStr) -> Result<SocketAddr> {
        #[cfg(target_os = "linux")]
        {
            use std::os::linux::net::SocketAddrExt;
            use std::os::unix::ffi::OsStrExt;
            if let Some(raw) = name.as_bytes().strip_prefix(b"@") {
                return Ok(SocketAddr::from_abstract_name(raw)?);
            }
        }
        anyhow::ensure!(
            std::path::Path::new(name).is_absolute(),
            "invalid NOTIFY_SOCKET"
        );
        Ok(SocketAddr::from_pathname(name)?)
    }

    fn period(pid: Option<&str>, usec: Option<&str>) -> Result<Option<Duration>> {
        let Some(usec) = usec else { return Ok(None) };
        if let Some(pid) = pid
            && pid.parse::<u32>().context("invalid WATCHDOG_PID")? != std::process::id()
        {
            return Ok(None);
        }
        let timeout = usec.parse::<u64>().context("invalid WATCHDOG_USEC")?;
        Ok((timeout > 0).then(|| Duration::from_micros((timeout / 3).max(1))))
    }

    pub struct Notifier(Option<(UnixDatagram, Option<Duration>)>);

    impl Notifier {
        pub fn connect() -> Result<Self> {
            let Some(name) = env::var_os("NOTIFY_SOCKET") else {
                return Ok(Self(None));
            };
            let interval = period(
                env::var("WATCHDOG_PID").ok().as_deref(),
                env::var("WATCHDOG_USEC").ok().as_deref(),
            )?;
            let socket = UnixDatagram::unbound()?;
            socket.set_nonblocking(true)?;
            socket
                .connect_addr(&address(&name)?)
                .context("connect to systemd")?;
            Ok(Self(Some((socket, interval))))
        }

        pub async fn restore<T>(
            &self,
            load: impl Future<Output = Result<T>>,
            restarting: bool,
        ) -> Result<T> {
            let Some((socket, watchdog)) = &self.0 else {
                return load.await;
            };
            // The first boot is subject to TimeoutStartSec. During an API
            // restart the unit is already running and WatchdogSec applies.
            let (interval, message): (_, &[u8]) = if restarting {
                let Some(period) = *watchdog else {
                    return load.await;
                };
                (period, b"WATCHDOG=1")
            } else {
                (Duration::from_secs(10), b"EXTEND_TIMEOUT_USEC=120000000")
            };
            RESTORE_PROGRESS.store(false, Relaxed);
            tokio::pin!(load);
            loop {
                tokio::select! {
                    biased;
                    result = &mut load => return result,
                    _ = tokio::time::sleep(interval) => {
                        if RESTORE_PROGRESS.swap(false, Relaxed)
                            && let Err(error) = socket.send(message)
                        {
                            tracing::warn!(%error, "Could not report restore progress to systemd");
                        }
                    }
                }
            }
        }

        pub fn start(self, healthy: impl Fn() -> bool + Send + 'static) -> Result<Watchdog> {
            match self.0 {
                Some((socket, interval)) => monitor(socket, interval, healthy),
                None => Ok(Watchdog(None)),
            }
        }
    }

    fn monitor(
        socket: UnixDatagram,
        interval: Option<Duration>,
        healthy: impl Fn() -> bool + Send + 'static,
    ) -> Result<Watchdog> {
        socket
            .send(b"READY=1")
            .context("notify systemd of readiness")?;
        let Some(interval) = interval else {
            return Ok(Watchdog(None));
        };
        // Run on the service runtime itself. A stalled runtime must miss heartbeats.
        let task = tokio::spawn(async move {
            loop {
                if !healthy() {
                    tracing::warn!("local health check failed, withholding watchdog heartbeat");
                } else if let Err(error) = socket.send(b"WATCHDOG=1") {
                    tracing::warn!(%error, "could not notify systemd");
                }
                tokio::time::sleep(interval).await;
            }
        });
        Ok(Watchdog(Some(task)))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn honors_pid_and_timeout() -> Result<()> {
            let current = std::process::id().to_string();
            let timeout = Some("30000000");
            assert_eq!(period(None, None)?, None);
            assert_eq!(period(None, Some("0"))?, None);
            assert_eq!(period(Some("0"), timeout)?, None);
            assert_eq!(
                period(Some(&current), timeout)?,
                Some(Duration::from_secs(10))
            );
            assert_eq!(period(None, timeout)?, Some(Duration::from_secs(10)));
            assert!(period(None, Some("broken")).is_err());
            Ok(())
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn supports_abstract_socket_names() -> Result<()> {
            use std::os::linux::net::SocketAddrExt;
            let addr = address(OsStr::new("@tickache"))?;
            assert_eq!(addr.as_abstract_name(), Some(b"tickache".as_slice()));
            Ok(())
        }

        #[tokio::test]
        async fn announces_readiness_but_only_feeds_when_healthy() -> Result<()> {
            for healthy in [true, false] {
                let (socket, manager) = UnixDatagram::pair()?;
                manager.set_nonblocking(true)?;
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                let _guard = monitor(socket, Some(Duration::from_secs(10)), move || {
                    tx.send(()).unwrap();
                    healthy
                })?;
                let mut buf = [0; 32];
                let n = manager.recv(&mut buf)?;
                assert_eq!(&buf[..n], b"READY=1");
                rx.recv().await.unwrap();
                if healthy {
                    let n = manager.recv(&mut buf)?;
                    assert_eq!(&buf[..n], b"WATCHDOG=1");
                } else {
                    assert_eq!(
                        manager.recv(&mut buf).unwrap_err().kind(),
                        std::io::ErrorKind::WouldBlock
                    );
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
#[test]
fn reopen_workers_observe_only_their_own_restore() {
    let pulse = Progress::default();
    let idle = Duration::from_secs(120);
    {
        let _guard = pulse.observe();
        pulse.stall();
        restore_progress();
        assert!(pulse.recent(idle));
    }
    pulse.stall();
    restore_progress();
    assert!(!pulse.recent(idle));
}
