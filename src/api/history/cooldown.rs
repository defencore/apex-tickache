//! Cooldowns belong to the recorder data directory. Queue pruning, removal
//! and restarts must not let another pair bypass a host's Retry-After.
use super::{ApiError, Duration, StatusCode, header, now_ms};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};

// A list and an export may be checking different dates at the same
// time. A connection pool only caps idle connections, not active work.
pub(super) const PER_HOST: usize = 3;

#[derive(Default)]
struct Hosts {
    deadlines: HashMap<String, Instant>,
    slots: HashMap<String, Arc<Semaphore>>,
}

// Keep the state outside history/ so a queue quarantine cannot discard
// deadlines. Only the first archive request needs to read it.
pub(super) struct Registry {
    path: Option<PathBuf>,
    hosts: OnceCell<Mutex<Hosts>>,
    writer: Mutex<()>,
}

impl Registry {
    pub(super) fn for_queue(root: &Path) -> Arc<Self> {
        Arc::new(Self {
            path: root.parent().map(|dir| dir.join("history-cooldowns.json")),
            hosts: OnceCell::new(),
            writer: Mutex::new(()),
        })
    }

    fn read(path: &Path) -> anyhow::Result<Hosts> {
        let metadata = match std::fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Hosts::default()),
            Err(e) => return Err(e.into()),
        };
        anyhow::ensure!(
            metadata.is_file() && metadata.len() <= 64 * 1024,
            "Invalid archive cooldown file"
        );
        let saved: HashMap<String, u64> = serde_json::from_slice(&std::fs::read(path)?)?;
        let mut hosts = Hosts::default();
        let wall = now_ms();
        let now = Instant::now();
        for (host, until) in saved {
            if until > wall {
                hosts.block(&host, now, Duration::from_millis(until - wall));
            }
        }
        Ok(hosts)
    }

    async fn load(&self) -> Result<&Mutex<Hosts>, ApiError> {
        self.hosts
            .get_or_try_init(|| async {
                let Some(path) = self.path.clone() else {
                    return Ok(Mutex::default());
                };
                let hosts = tokio::task::spawn_blocking(move || Self::read(&path))
                    .await
                    .map_err(anyhow::Error::from)?
                    .map_err(|error| {
                        tracing::error!(%error, "Cannot restore archive cooldowns");
                        ApiError::new(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "Archive cooldown state is unavailable.",
                        )
                    })?;
                Ok(Mutex::new(hosts))
            })
            .await
    }

    pub(super) async fn acquire(&self, url: &str) -> Result<OwnedSemaphorePermit, ApiError> {
        let url = reqwest::Url::parse(url).map_err(anyhow::Error::from)?;
        acquire_host(self.load().await?, url.host_str().unwrap_or_default()).await
    }

    fn save(&self, path: &Path) -> anyhow::Result<()> {
        // Concurrent 429s may arrive out of order. Take a fresh snapshot
        // after acquiring the writer lock. Never hold the host lock across I/O.
        let _guard = self.writer.lock().unwrap();
        let saved = {
            let hosts = self
                .hosts
                .get()
                .expect("Registry loaded before save")
                .lock()
                .unwrap();
            let now = Instant::now();
            let wall = now_ms();
            hosts
                .deadlines
                .iter()
                .filter_map(|(host, deadline)| {
                    let wait = deadline.checked_duration_since(now)?;
                    let ms = u64::try_from(wait.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
                    Some((host.clone(), wall.saturating_add(ms)))
                })
                .collect::<HashMap<_, _>>()
        };
        crate::files::replace(path, &serde_json::to_vec(&saved)?)
    }

    async fn block(self: &Arc<Self>, host: &str, delay: Duration) -> Result<(), ApiError> {
        let wait = self
            .load()
            .await?
            .lock()
            .unwrap()
            .block(host, Instant::now(), delay);
        if let Some(path) = self.path.clone() {
            let registry = self.clone();
            // Schedule before yielding. A cancelled probe cannot cancel an
            // in-flight write and shorten the cooldown for other clients.
            if let Err(error) = tokio::task::spawn_blocking(move || registry.save(&path))
                .await
                .map_err(anyhow::Error::from)
                .and_then(|result| result)
            {
                tracing::error!(%error,"Cannot persist archive cooldown, keeping in-memory deadline");
            }
        }
        Err(limited(wait))
    }

    pub(super) async fn observe(
        self: &Arc<Self>,
        response: &reqwest::Response,
    ) -> Result<(), ApiError> {
        let after = response
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|h| h.to_str().ok());
        if let Some(wait) = delay(response.status(), after, now_ms()) {
            return self
                .block(response.url().host_str().unwrap_or_default(), wait)
                .await;
        }
        Ok(())
    }
}

fn delay(status: StatusCode, after: Option<&str>, now: u64) -> Option<Duration> {
    if !(matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::IM_A_TEAPOT
    ) || ((status.is_server_error() || status.is_client_error()) && after.is_some()))
    {
        return None;
    }
    let wait = after.and_then(|s| {
        let s = s.trim();
        s.parse::<u64>().ok().map(Duration::from_secs).or_else(|| {
            let time = chrono::DateTime::parse_from_rfc2822(s)
                .ok()?
                .timestamp_millis();
            Some(Duration::from_millis(
                u64::try_from(time).ok()?.saturating_sub(now),
            ))
        })
    });
    Some(
        wait.unwrap_or(Duration::from_secs(60))
            .max(Duration::from_secs(1)),
    )
}

impl Hosts {
    fn block(&mut self, host: &str, now: Instant, wait: Duration) -> Duration {
        let end = now
            .checked_add(wait)
            .unwrap_or(now + Duration::from_secs(3600));
        let until = self.deadlines.entry(host.to_owned()).or_insert(end);
        *until = end.max(*until);
        *until - now
    }

    fn remaining(&self, host: &str, now: Instant) -> Option<Duration> {
        self.deadlines
            .get(host)?
            .checked_duration_since(now)
            .filter(|d| !d.is_zero())
    }

    fn check(&self, host: &str) -> Result<(), ApiError> {
        if let Some(wait) = self.remaining(host, Instant::now()) {
            return Err(limited(wait));
        }
        Ok(())
    }
}

fn limited(wait: Duration) -> ApiError {
    let seconds = wait
        .as_secs()
        .saturating_add(u64::from(wait.subsec_nanos() != 0));
    ApiError::rate_limited(seconds, "Exchange archive requests are limited.")
}

async fn acquire_host(
    registry: &Mutex<Hosts>,
    host: &str,
) -> Result<OwnedSemaphorePermit, ApiError> {
    let slots = {
        let mut hosts = registry.lock().unwrap();
        hosts.check(host)?;
        hosts
            .slots
            .entry(host.to_owned())
            .or_insert_with(|| Arc::new(Semaphore::new(PER_HOST)))
            .clone()
    };
    let permit = slots
        .acquire_owned()
        .await
        .expect("Archive slots stay open");
    // Another request may have received Retry-After while we waited.
    registry.lock().unwrap().check(host)?;
    Ok(permit)
}

#[test]
fn archive_cooldowns_are_host_scoped_and_cannot_be_shortened() {
    let mut hosts = Hosts::default();
    let now = Instant::now();
    let host = "data.binance.vision";
    assert_eq!(limited(Duration::from_millis(1001)).2, Some(2));
    let wait = delay(StatusCode::TOO_MANY_REQUESTS, None, 0).unwrap();
    assert_eq!(wait, Duration::from_secs(60));
    hosts.block(host, now, wait);
    let short = delay(StatusCode::SERVICE_UNAVAILABLE, Some("4"), 0).unwrap();
    assert_eq!(short, Duration::from_secs(4));
    assert_eq!(hosts.block(host, now, short), wait);
    assert_eq!(hosts.remaining(host, now + short), Some(wait - short));
    assert_eq!(hosts.remaining("www.okx.com", now), None);
    assert_eq!(hosts.remaining(host, now + wait), None);
    assert_eq!(delay(StatusCode::SERVICE_UNAVAILABLE, None, 0), None);
    assert_eq!(delay(StatusCode::FORBIDDEN, Some("4"), 0), Some(short));
    assert_eq!(delay(StatusCode::OK, Some("9"), 0), None);
    assert_eq!(
        delay(
            StatusCode::TOO_MANY_REQUESTS,
            Some("Mon, 05 May 2025 00:00:07 GMT"),
            1_746_403_200_000
        ),
        Some(Duration::from_secs(7))
    );
}

#[tokio::test]
async fn queued_archive_requests_recheck_their_host_cooldown() {
    let registry = Mutex::new(Hosts::default());
    let host = "data.binance.vision";
    let mut held = Vec::new();
    for _ in 0..PER_HOST {
        held.push(acquire_host(&registry, host).await.unwrap());
    }
    let mut next = std::pin::pin!(acquire_host(&registry, host));
    assert!(futures_util::poll!(&mut next).is_pending());
    let _independent = acquire_host(&registry, "www.okx.com").await.unwrap();
    registry
        .lock()
        .unwrap()
        .block(host, Instant::now(), Duration::from_secs(60));
    held.pop();
    assert!(matches!(
        next.await,
        Err(ApiError(StatusCode::TOO_MANY_REQUESTS, _, Some(_)))
    ));
}

#[tokio::test]
async fn host_deadlines_survive_a_new_queue_and_skip_expired_hosts() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("history");
    let binance = "data.binance.vision";
    let okx = "www.okx.com";
    let registry = Registry::for_queue(&root);
    let (a, b) = tokio::join!(
        registry.block(binance, Duration::from_secs(600)),
        registry.block(okx, Duration::from_secs(120))
    );
    assert!(a.is_err() && b.is_err());
    assert!(
        registry
            .block(binance, Duration::from_secs(2))
            .await
            .is_err()
    );
    drop(registry);

    let restored = Registry::for_queue(&root);
    for (host, min_wait) in [(binance, 500), (okx, 60)] {
        let blocked = restored.acquire(&format!("https://{host}/")).await;
        assert!(
            matches!(blocked, Err(ApiError(StatusCode::TOO_MANY_REQUESTS,_,Some(n))) if n >= min_wait)
        );
    }
    assert!(restored.acquire("https://public.bybit.com/").await.is_ok());
    let path = dir.path().join("history-cooldowns.json");
    crate::files::replace(
        &path,
        &serde_json::to_vec(&HashMap::from([(binance, now_ms() - 1)]))?,
    )?;
    let next = Registry::for_queue(&root);
    assert!(next.acquire("https://data.binance.vision/").await.is_ok());
    Ok(())
}

#[tokio::test]
async fn unreadable_deadlines_fail_closed_and_retry_after_repair() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("history-cooldowns.json");
    std::fs::write(&file, b"{")?;
    let registry = Registry::for_queue(&dir.path().join("history"));
    let url = "https://data.binance.vision/";
    assert!(matches!(
        registry.acquire(url).await,
        Err(ApiError(StatusCode::SERVICE_UNAVAILABLE, _, _))
    ));
    std::fs::write(file, b"{}")?;
    assert!(registry.acquire(url).await.is_ok());
    Ok(())
}
