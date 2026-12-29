//! Unlinked input files are shared across requests for the same archive URL,
//! including different time slices or projections of the same book. Take the
//! file out of the LRU while in use so its cursor and reservation stay unique.
use super::{Archive, Reservation, Staged};
use crate::api::history::queue::Policy;
use crate::exchange::archives::Availability;
use std::{
    collections::VecDeque,
    fs::File,
    io::Seek,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

const MAX_FILES: usize = 16;
const TTL: Duration = Duration::from_secs(900);

struct Verified {
    url: String,
    checksum_url: Option<String>,
    raw: File,
    bytes: u64,
    rows: u64,
    received_ms: u64,
    received_at: Instant,
    space: Reservation,
}

impl Verified {
    fn matches(&self, file: &Archive) -> bool {
        !file.refresh
            && self.received_at.elapsed() < TTL
            && self.checksum_url == file.checksum_url
            && file.bytes.is_none_or(|n| n == self.bytes)
            && (self.url == file.url
                || (file.status == Availability::Unknown && file.alternatives.contains(&self.url)))
    }
}

pub(crate) struct Cache {
    files: Mutex<VecDeque<Verified>>,
    policy: Arc<Policy>,
    hits: AtomicU64,
}

impl Cache {
    pub(in crate::api::history) fn new(policy: Arc<Policy>) -> Self {
        Self {
            files: Mutex::default(),
            policy,
            hits: AtomicU64::default(),
        }
    }

    // Configuration changes run on a blocking thread. A converter that
    // returns an input later checks the live limit under the same lock.
    pub(in crate::api::history) fn trim_to_limit(&self) {
        let mut files = self.files.lock().unwrap();
        let used = files.iter().map(|f| f.bytes).sum::<u64>();
        let retired = Self::detach(&mut files, used.saturating_sub(self.limit()), None);
        drop(files);
        drop(retired);
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.files.lock().unwrap().iter().map(|f| f.bytes).sum()
    }

    fn limit(&self) -> u64 {
        self.policy.get().raw_cache_limit
    }

    pub(crate) fn hits(&self) -> u64 {
        self.hits.load(Relaxed)
    }

    // Detach under the LRU lock, then close files elsewhere. Each unlinked
    // file keeps its byte reservation until its descriptor has been closed.
    // Lookups reject stale entries without ever closing them on the caller.
    fn detach(
        files: &mut VecDeque<Verified>,
        mut needed: u64,
        replace: Option<&str>,
    ) -> Vec<Verified> {
        let mut retired = Vec::new();
        for i in (0..files.len()).rev() {
            if files[i].received_at.elapsed() >= TTL || replace == Some(files[i].url.as_str()) {
                let old = files.remove(i).unwrap();
                needed = needed.saturating_sub(old.bytes);
                retired.push(old);
            }
        }
        while needed > 0
            && let Some(f) = files.pop_front()
        {
            needed = needed.saturating_sub(f.bytes);
            retired.push(f);
        }
        retired
    }

    // Synchronous callers already run on the archive converter's thread.
    pub(crate) fn evict(&self, needed: u64) {
        let retired = Self::detach(&mut self.files.lock().unwrap(), needed, None);
        drop(retired);
    }

    pub(crate) async fn evict_async(&self, needed: u64) {
        let retired = Self::detach(&mut self.files.lock().unwrap(), needed, None);
        if !retired.is_empty()
            && let Err(error) = tokio::task::spawn_blocking(move || drop(retired)).await
        {
            tracing::warn!(%error, "Could not join History cache cleanup");
        }
    }

    /// An export can reuse a verified archive without another metadata request.
    /// Explicit availability queries should still probe the venue.
    pub(crate) fn resolve(&self, file: &mut Archive) -> bool {
        if file.status == Availability::Missing {
            return false;
        }
        let files = self.files.lock().unwrap();
        let Some(hit) = files.iter().find(|f| f.matches(file)) else {
            return false;
        };
        // An alternate cache hit can expire before the downloader starts.
        // Keep the original URL in the candidate set in that case.
        if file.url != hit.url
            && let Some(candidate) = file.alternatives.iter_mut().find(|url| **url == hit.url)
        {
            std::mem::swap(&mut file.url, candidate);
        }
        file.bytes = Some(hit.bytes);
        file.status = Availability::Available;
        true
    }

    pub(super) fn missing_bytes(&self, archives: &[Archive]) -> u64 {
        let files = self.files.lock().unwrap();
        archives
            .iter()
            .filter(|file| !files.iter().any(|f| f.matches(file)))
            .filter_map(|file| file.bytes)
            .sum()
    }

    pub(super) fn take(self: &Arc<Self>, file: &Archive) -> Option<Staged> {
        let mut files = self.files.lock().unwrap();
        let pos = files.iter().position(|f| f.matches(file))?;
        let mut hit = files.remove(pos)?;
        drop(files);
        hit.raw.rewind().ok()?;
        self.hits.fetch_add(1, Relaxed);
        let mut file = file.clone();
        file.url = hit.url;
        file.bytes = Some(hit.bytes);
        Some(Staged {
            file,
            raw: hit.raw,
            received_ms: hit.received_ms,
            received_at: hit.received_at,
            bytes: hit.bytes,
            verified_rows: Some(hit.rows),
            cache: self.clone(),
            space: hit.space,
        })
    }
}

impl Staged {
    /// Called only after a complete conversion, including ZIP or gzip CRC.
    pub(in crate::api::history::export) fn verified(self, rows: u64) {
        let mut files = self.cache.files.lock().unwrap();
        let limit = self.cache.limit();
        if limit == 0 || self.bytes > limit || self.received_at.elapsed() >= TTL {
            return;
        }
        let mut retired = Cache::detach(&mut files, 0, Some(&self.file.url));
        let mut needed = self.bytes + files.iter().map(|f| f.bytes).sum::<u64>();
        while files.len() >= MAX_FILES || needed > limit {
            let Some(old) = files.pop_front() else { break };
            needed -= old.bytes;
            retired.push(old);
        }
        files.push_back(Verified {
            url: self.file.url,
            checksum_url: self.file.checksum_url,
            raw: self.raw,
            bytes: self.bytes,
            rows,
            received_ms: self.received_ms,
            received_at: self.received_at,
            space: self.space,
        });
        drop(files);
        drop(retired);
    }
}

#[cfg(test)]
mod tests {
    use super::super::{checksum, resume, zip_rows};
    use super::*;
    use crate::{
        api::history::{client, queue::Queue},
        exchange::archives::Request,
        model::now_ms,
    };
    use anyhow::Result;
    use reqwest::header;
    use sha2::{Digest, Sha256};
    use std::io::Write;

    #[tokio::test]
    async fn expired_inputs_stay_charged_until_close_and_writers_can_reclaim_space() -> Result<()> {
        let capture = include_bytes!("../../../../../tests/data/futures-trades.json");
        let stamp = crate::exchange::recorded_trades()[0].trade_ms;
        let request: Request = serde_json::from_value(serde_json::json!({
            "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
            "feed":"trades", "source":"archive", "from_ms":stamp, "to_ms":stamp+1
        }))?;
        let plan = request.plan(stamp + 1)?;
        let queue = Queue::configured()?;
        let permit = queue.submit(&plan, true).unwrap();
        let cache = &permit.job.raw;
        let n = capture.len() as u64;
        let mut file = plan.archives[0].clone();
        file.status = Availability::Unknown;
        let add = |age: Duration| -> Result<()> {
            let mut space = permit.job.reserve();
            space.grow(n).unwrap();
            let mut raw = tempfile::tempfile()?;
            raw.write_all(capture)?;
            cache.files.lock().unwrap().push_back(Verified {
                url: file.url.clone(),
                checksum_url: file.checksum_url.clone(),
                raw,
                bytes: n,
                rows: crate::exchange::recorded_trades().len() as u64,
                received_ms: stamp,
                received_at: Instant::now() - age,
                space,
            });
            Ok(())
        };
        let used = || queue.list()["limits"]["used_bytes"].as_u64().unwrap();
        add(TTL)?;
        assert!(!cache.resolve(&mut file.clone()));
        assert!(cache.take(&file).is_none());
        assert_eq!(cache.bytes(), n);
        let detached = Cache::detach(&mut cache.files.lock().unwrap(), 0, None);
        assert_eq!(cache.bytes(), 0);
        assert_eq!(used(), n);
        drop(detached);
        assert_eq!(used(), 0);

        add(TTL)?;
        cache.evict_async(0).await;
        assert_eq!(used(), 0);
        add(Duration::ZERO)?;
        let limit = cache.limit();
        cache.policy.adjust(|budget| budget.raw_cache_limit = 0);
        cache.trim_to_limit();
        assert_eq!(cache.bytes(), 0);
        assert_eq!(used(), 0);
        cache.policy.adjust(|budget| budget.raw_cache_limit = limit);
        add(Duration::ZERO)?;
        assert!(cache.resolve(&mut file.clone()));
        let quota = queue.list()["limits"]["scratch_bytes"].as_u64().unwrap();
        permit.job.grow_output(quota - n).await.unwrap();
        assert_eq!(cache.bytes(), n);
        permit.job.grow_output(n).await.unwrap();
        assert_eq!(cache.bytes(), 0);
        assert_eq!(used(), quota);
        assert!(permit.job.grow_output(1).await.is_err());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Downloads a multipart Bitget Spot archive and reuses the verified parts"]
    async fn live_bitget_layout_fallback_keeps_the_selected_url_for_every_part() {
        use crate::{
            api::{App, history::export},
            engine::Engine,
            files::Tokens,
            metrics,
        };
        use tokio_util::sync::CancellationToken;
        let dir = tempfile::tempdir().unwrap();
        let app = App {
            history: Queue::open(dir.path()).unwrap(),
            engine: Arc::new(
                Engine::load(dir.path().to_owned(), Default::default())
                    .await
                    .unwrap(),
            ),
            tokens: Arc::new(Tokens::load(dir.path()).unwrap()),
            host: metrics::monitor(dir.path().to_owned()),
            started: Instant::now(),
            control: tokio::sync::mpsc::channel(1).0,
            jobs: tokio_util::task::TaskTracker::new(),
            stop: CancellationToken::new(),
        };
        app.history.start_cleanup(&app);
        let req: Request = serde_json::from_value(serde_json::json!({
            "exchange":"bitget", "market":"spot", "symbol":"BTCUSDT",
            "feed":"trades", "source":"archive",
            "from_ms":1_746_403_200_013u64, "to_ms":1_746_403_260_013u64
        }))
        .unwrap();
        let mut plan = req.clone().plan(now_ms()).unwrap();
        let first = &mut plan.archives[0];
        let published = first.url.clone();
        // Start directly with GET on another catalog layout. This tests
        // an unresolved HEAD without replacing any network responses.
        std::mem::swap(&mut first.url, &mut first.alternatives[0]);
        let token = CancellationToken::new();
        let slot = app.history.submit(&plan, true).unwrap();
        slot.wait(&app, &token).await.unwrap();
        let body = export::start(
            app.clone(),
            token,
            client(&app.history).unwrap(),
            plan,
            slot.clone(),
            Default::default(),
        )
        .await
        .unwrap();
        let bytes = axum::body::to_bytes(body, 1 << 20).await.unwrap();
        assert!(!bytes.is_empty());
        let files = slot.view().unwrap();
        let count = files["downloaded"].as_u64().unwrap();
        assert!(count > 1);
        let cache = &slot.job.raw;
        let mut file = req.plan(now_ms()).unwrap().archives.remove(0);
        std::mem::swap(&mut file.url, &mut file.alternatives[0]);
        let guessed = file.url.clone();
        assert!(cache.resolve(&mut file));
        assert_eq!(file.url, published);
        assert!(file.alternatives.contains(&guessed));
        file.alternatives.clear();
        file.bytes = None;
        for i in 1..=u16::try_from(count).unwrap() {
            file.url = crate::exchange::more_files::bitget_part(&published, i).unwrap();
            assert!(cache.take(&file).is_some());
        }
        app.stop.cancel();
        app.engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "Downloads and resumes real Binance Vision archive files"]
    async fn live_history_ranges_validate_before_cache_and_evict_idle_files() {
        let request: Request = serde_json::from_value(serde_json::json!({
            "exchange":"binance","market":"futures","symbol":"SOLUSDT","feed":"open_interest",
            "source":"archive","from_ms":1746403200000u64,"to_ms":1746576000000u64
        }))
        .unwrap();
        let plan = request.plan(now_ms()).unwrap();
        let queue = Queue::configured().unwrap();
        let permit = queue.submit(&plan, true).unwrap();
        let cache = &permit.job.raw;
        let client = client(&queue).unwrap();
        for file in &plan.archives {
            // Request a real prefix, then fetch the rest using If-Range.
            let first = client
                .http
                .get(&file.url)
                .header(header::RANGE, "bytes=0-2047")
                .header(header::ACCEPT_ENCODING, "identity")
                .send()
                .await
                .unwrap();
            assert_eq!(first.status(), reqwest::StatusCode::PARTIAL_CONTENT);
            let tag = resume::validator(&first).unwrap();
            let length = first.headers()[header::CONTENT_RANGE]
                .to_str()
                .unwrap()
                .split_once('/')
                .unwrap()
                .1
                .parse::<u64>()
                .unwrap();
            let prefix = first.bytes().await.unwrap();
            assert_eq!(prefix.len(), 2048);
            let (suffix, host_slot) =
                resume::request(&client, &permit.job, file, &tag, 2048, length)
                    .await
                    .unwrap();
            let suffix = suffix.bytes().await.unwrap();
            drop(host_slot);
            let mut space = permit.job.reserve();
            space.grow(length).unwrap();
            let mut raw = tempfile::tempfile().unwrap();
            raw.write_all(&prefix).unwrap();
            raw.write_all(&suffix).unwrap();
            let digest = Sha256::new()
                .chain_update(&prefix)
                .chain_update(&suffix)
                .finalize();
            let expected = checksum(
                &client,
                &permit.job,
                file,
                file.checksum_url.as_deref().unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(format!("{digest:x}"), expected);
            let count = zip_rows(&mut raw, |input| {
                let mut csv = String::new();
                let bytes = input.read_to_string(&mut csv)?;
                Ok((bytes as u64, csv.lines().skip(1).count() as u64))
            })
            .unwrap();
            let staged = Staged {
                file: file.clone(),
                raw,
                bytes: length,
                space,
                received_ms: now_ms(),
                received_at: Instant::now(),
                verified_rows: None,
                cache: cache.clone(),
            };
            assert!(cache.take(file).is_none());
            staged.verified(count);
        }
        let mut first = plan.archives[0].clone();
        let second = &plan.archives[1];
        first.refresh = true;
        assert!(!cache.resolve(&mut first));
        assert!(cache.take(&first).is_none());
        first.refresh = false;
        assert!(cache.resolve(&mut first));
        assert_eq!(cache.missing_bytes(std::slice::from_ref(&first)), 0);
        let mut hit = cache.take(&first).unwrap();
        assert!(cache.take(&first).is_none());
        assert_eq!(hit.raw.stream_position().unwrap(), 0);
        assert_eq!(hit.verified_rows, Some(288));
        hit.verified(288);
        cache.evict(1);
        assert!(cache.take(second).is_none());
        assert_eq!(cache.bytes(), first.bytes.unwrap());
        cache.files.lock().unwrap()[0].received_at -= TTL;
        cache.evict_async(0).await;
        assert_eq!(cache.bytes(), 0);
        assert_eq!(queue.list()["limits"]["used_bytes"], 0);
    }
}
