//! Unlinked input files are shared across requests for the same archive URL,
//! including different time slices or projections of the same book. Take the
//! file out of the LRU while in use so its cursor and reservation stay unique.
use super::{Archive, Reservation, Staged};
use crate::exchange::archives::Availability;
use anyhow::{Context, Result};
use std::{
    collections::VecDeque,
    env,
    fs::File,
    io::Seek,
    sync::{
        Arc, Mutex, MutexGuard,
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
        self.checksum_url == file.checksum_url
            && file.bytes.is_none_or(|n| n == self.bytes)
            && (self.url == file.url
                || (file.status == Availability::Unknown && file.alternatives.contains(&self.url)))
    }
}

pub(crate) struct Cache {
    files: Mutex<VecDeque<Verified>>,
    limit: u64,
    hits: AtomicU64,
}

impl Cache {
    pub(crate) fn new(scratch: u64) -> Result<Self> {
        let limit: u64 = match env::var("TICKACHE_HISTORY_RAW_CACHE_BYTES") {
            Ok(value) => value
                .parse()
                .context("Invalid TICKACHE_HISTORY_RAW_CACHE_BYTES")?,
            Err(env::VarError::NotPresent) => 256 << 20,
            Err(e) => return Err(e.into()),
        };
        Ok(Self {
            files: Mutex::default(),
            limit: limit.min(scratch / 4),
            hits: AtomicU64::default(),
        })
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.files.lock().unwrap().iter().map(|f| f.bytes).sum()
    }

    pub(crate) fn limit(&self) -> u64 {
        self.limit
    }

    pub(crate) fn hits(&self) -> u64 {
        self.hits.load(Relaxed)
    }

    fn fresh(&self) -> MutexGuard<'_, VecDeque<Verified>> {
        let mut files = self.files.lock().unwrap();
        // TTL is measured from the original download, never extended on hits.
        files.retain(|f| f.received_at.elapsed() < TTL);
        files
    }

    pub(crate) fn prune(&self) {
        drop(self.fresh());
    }

    pub(crate) fn evict(&self, mut needed: u64) {
        let mut files = self.files.lock().unwrap();
        while needed > 0
            && let Some(f) = files.pop_front()
        {
            needed = needed.saturating_sub(f.bytes);
        }
    }

    /// An export can reuse a verified archive without another metadata request.
    /// Explicit availability queries should still probe the venue.
    pub(crate) fn resolve(&self, file: &mut Archive) -> bool {
        if file.status == Availability::Missing {
            return false;
        }
        let files = self.fresh();
        let Some(hit) = files.iter().find(|f| f.matches(file)) else {
            return false;
        };
        file.url.clone_from(&hit.url);
        file.bytes = Some(hit.bytes);
        file.status = Availability::Available;
        true
    }

    pub(super) fn missing_bytes(&self, archives: &[Archive]) -> u64 {
        let files = self.fresh();
        archives
            .iter()
            .filter(|file| !files.iter().any(|f| f.matches(file)))
            .filter_map(|file| file.bytes)
            .sum()
    }

    pub(super) fn take(self: &Arc<Self>, file: &Archive) -> Option<Staged> {
        let mut files = self.fresh();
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
        if self.bytes > self.cache.limit || self.received_at.elapsed() >= TTL {
            return;
        }
        let mut files = self.cache.fresh();
        files.retain(|f| f.url != self.file.url);
        let mut needed = self.bytes + files.iter().map(|f| f.bytes).sum::<u64>();
        while files.len() >= MAX_FILES || needed > self.cache.limit {
            let Some(old) = files.pop_front() else { break };
            needed -= old.bytes;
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
    use reqwest::header;
    use sha2::{Digest, Sha256};
    use std::io::Write;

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
        let client = client().unwrap();
        for file in &plan.archives {
            // Request a real prefix, then fetch the rest using If-Range.
            let first = client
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
            let suffix = resume::request(&client, file, &tag, 2048, length)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let mut space = permit.job.reserve();
            space.grow(length).unwrap();
            let mut raw = tempfile::tempfile().unwrap();
            raw.write_all(&prefix).unwrap();
            raw.write_all(&suffix).unwrap();
            let digest = Sha256::new()
                .chain_update(&prefix)
                .chain_update(&suffix)
                .finalize();
            let expected = checksum(&client, file, file.checksum_url.as_deref().unwrap())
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
        cache.prune();
        assert_eq!(cache.bytes(), 0);
        assert_eq!(queue.list()["limits"]["used_bytes"], 0);
    }
}
