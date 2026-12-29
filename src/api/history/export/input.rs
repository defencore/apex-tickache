//! One downloader, one converter. Parallel mode uses a zero-capacity handoff:
//! while one archive is being decoded, only its successor may be in flight.
mod cache;
mod resume;

use super::{
    ApiError, App, Archive, CHUNK, Client, Control, Conversion, Job, MAX_FILE, Output, Plan,
    Reservation, Stage, cancelled, missing, too_large, upstream, zip_rows,
};
use crate::{
    exchange::{archives::Availability, more_files},
    model::now_ms,
};
use anyhow::{Result, ensure};
use axum::http::StatusCode;
pub(crate) use cache::Cache;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{BufRead, BufReader, BufWriter, Read, Seek, Write},
    sync::{Arc, mpsc::sync_channel},
    thread,
    time::{Duration, Instant},
};
use tokio::runtime::Handle;

pub(in crate::api::history) const MAX_STAGED_FILES: usize = 64;
const BITGET_ROWS: u64 = 100_000;

pub(super) struct Staged {
    pub file: Archive,
    pub raw: File,
    pub received_ms: u64,
    received_at: Instant,
    bytes: u64,
    verified_rows: Option<u64>,
    cache: Arc<Cache>,
    // Drops after the unlinked descriptor, including on cancellation.
    space: Reservation,
}

struct Downloader<'a> {
    app: &'a App,
    client: &'a Client,
    control: Control,
}

fn space() -> ApiError {
    ApiError::new(
        StatusCode::INSUFFICIENT_STORAGE,
        "Insufficient disk headroom for history conversion. Download the original file instead.",
    )
}

// Hold the host slot until the body has been read or abandoned. A resume
// always starts a new request and has to observe the current host cooldown.
type Transfer = (reqwest::Response, tokio::sync::OwnedSemaphorePermit);

// Charge only time spent awaiting the body, never the CPU, disk, host
// cooldown or local throttle. Carry unused credit across range retries
// without letting a fast prefix buy an unbounded stall on a slow tail.
struct BodyBudget(Duration);

impl BodyBudget {
    const CREDIT: Duration = Duration::from_secs(60);
    const BYTES_PER_SEC: usize = 64 << 10;

    fn new() -> Self {
        Self(Self::CREDIT)
    }

    fn account(&mut self, waited: Duration, bytes: usize) -> bool {
        if waited >= self.0 {
            return false;
        }
        let earned = Duration::from_secs_f64(bytes as f64 / Self::BYTES_PER_SEC as f64);
        self.0 = (self.0 - waited + earned).min(Self::CREDIT);
        true
    }

    async fn chunk(
        &mut self,
        response: &mut reqwest::Response,
        file: &Archive,
    ) -> Result<reqwest::Result<Option<axum::body::Bytes>>, ApiError> {
        let stalled = || {
            upstream(
                file,
                "Exchange archive body transfer made insufficient progress.",
            )
        };
        let start = Instant::now();
        let chunk = tokio::time::timeout(self.0, response.chunk())
            .await
            .map_err(|_| stalled())?;
        let n = match &chunk {
            Ok(Some(bytes)) => bytes.len(),
            _ => 0,
        };
        if !self.account(start.elapsed(), n) {
            return Err(stalled());
        }
        Ok(chunk)
    }
}

#[test]
fn body_progress_counts_waits_across_resumes_but_never_local_pacing() {
    let mut budget = BodyBudget::new();
    let second = Duration::from_secs(1);
    // The byte counts and waits exercise the budget alone, without an HTTP service.
    for _ in 0..300 {
        assert!(budget.account(second, BodyBudget::BYTES_PER_SEC));
    }
    assert_eq!(budget.0, BodyBudget::CREDIT);
    assert!(budget.account(second * 15, 1));
    assert!(budget.account(second * 15, 1));
    // Failed read. Resuming does not replenish credit.
    assert!(budget.account(second * 20, 0));
    assert!(!budget.account(second * 11, 1));
    // Even a very large burst cannot purchase more than one minute.
    assert!(budget.account(Duration::ZERO, 8 << 20));
    assert_eq!(budget.0, BodyBudget::CREDIT);
}

async fn get(client: &Client, job: &Job, file: &Archive, url: &str) -> Result<Transfer, ApiError> {
    // Retry transient header failures. Partial bodies follow the stricter
    // If-Range path below. Never bypass a venue's explicit retry schedule.
    // A single overall deadline would penalize deliberately paced downloads.
    // Bound header waits separately from the client's per-read timeout.
    let send = || {
        tokio::time::timeout(
            Duration::from_secs(30),
            client
                .http
                .get(url)
                .header(reqwest::header::ACCEPT_ENCODING, "identity")
                .send(),
        )
    };
    let mut permit = client.acquire(url, job).await?;
    let mut reply = send().await;
    let transient = match &reply {
        Ok(Ok(r)) => {
            matches!(
                r.status(),
                StatusCode::BAD_GATEWAY
                    | StatusCode::SERVICE_UNAVAILABLE
                    | StatusCode::GATEWAY_TIMEOUT
            ) && !r.headers().contains_key(reqwest::header::RETRY_AFTER)
        }
        Ok(Err(e)) => e.is_timeout() || e.is_connect(),
        Err(_) => true,
    };
    if transient {
        drop((reply, permit));
        tokio::time::sleep(Duration::from_millis(750)).await;
        permit = client.acquire(url, job).await?;
        reply = send().await;
    }
    let response = reply
        .map_err(|_| upstream(file, "Exchange archive headers timed out."))?
        .map_err(|_| upstream(file, "Cannot reach the exchange archive."))?;
    client.limits.observe(&response).await?;
    Ok((response, permit))
}

async fn checksum(
    client: &Client,
    job: &Job,
    file: &Archive,
    url: &str,
) -> Result<String, ApiError> {
    let invalid = || upstream(file, "Invalid or unavailable exchange checksum.");
    let (mut response, _permit) = get(client, job, file, url).await?;
    if response.status() != StatusCode::OK {
        return Err(upstream(
            file,
            &format!(
                "The exchange checksum returned HTTP {}.",
                response.status().as_u16()
            ),
        ));
    }
    let mut bytes = Vec::new();
    let mut budget = BodyBudget::new();
    while let Some(piece) = budget
        .chunk(&mut response, file)
        .await?
        .map_err(|_| invalid())?
    {
        if bytes.len() + piece.len() > 1024 {
            return Err(invalid());
        }
        bytes.extend_from_slice(&piece);
    }
    let mut fields = std::str::from_utf8(&bytes)
        .map_err(|_| invalid())?
        .split_ascii_whitespace();
    let digest = fields.next().ok_or_else(invalid)?;
    let name = fields.next().ok_or_else(invalid)?.trim_start_matches('*');
    if fields.next().is_some()
        || file.url.rsplit('/').next() != Some(name)
        || digest.len() != 64
        || !digest.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(invalid());
    }
    Ok(digest.to_ascii_lowercase())
}

fn try_alternative(file: &mut Archive, status: StatusCode) -> bool {
    // Bitget's CDN can return 403 for an unused public naming layout. Never
    // retry that URL, switch mid-transfer, or detach a checksum from its file.
    // Retry-After and throttling responses were handled before this point.
    if !matches!(
        status,
        StatusCode::NOT_FOUND | StatusCode::GONE | StatusCode::FORBIDDEN
    ) || file.checksum_url.is_some()
        || file.alternatives.is_empty()
    {
        return false;
    }
    file.url = file.alternatives.remove(0);
    file.status = Availability::Unknown;
    file.bytes = None;
    true
}

#[test]
fn only_missing_layouts_can_advance_to_a_different_archive() {
    use crate::exchange::archives::Request;
    let request: Request = serde_json::from_value(serde_json::json!({
        "exchange":"okx", "market":"futures", "symbol":"BTCUSDT",
        "feed":"order_book_l2", "source":"archive",
        "from_ms":1_746_403_200_000u64, "to_ms":1_746_403_260_000u64
    }))
    .unwrap();
    let mut file = request.plan(now_ms()).unwrap().archives.remove(0);
    let alternate = file.alternatives[0].clone();
    for status in [
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::SERVICE_UNAVAILABLE,
    ] {
        assert!(!try_alternative(&mut file, status));
    }
    assert!(try_alternative(&mut file, StatusCode::NOT_FOUND));
    assert_eq!(file.url, alternate);
    assert_eq!(file.status, Availability::Unknown);
    assert!(file.bytes.is_none());
    assert!(!try_alternative(&mut file, StatusCode::GONE));
}

// Only download-first mode holds the entire input set. Streaming modes
// must hand the converter each period in replay order as it arrives.
fn fetch_order(archives: &[Archive], conversion: Conversion) -> impl Iterator<Item = &Archive> {
    let mut pending = archives.iter();
    std::iter::from_fn(move || match conversion {
        Conversion::AfterDownload => pending.next_back(),
        Conversion::Sequential | Conversion::Parallel => pending.next(),
    })
}

#[test]
fn only_staged_transfers_fetch_newest_first_including_okx_neighbors() -> Result<()> {
    use crate::exchange::archives::{DAY, Request};
    let start = 1_746_403_200_000u64 - 8 * 3_600_000;
    let request: Request = serde_json::from_value(serde_json::json!({
        "exchange":"okx", "market":"spot", "symbol":"YFIUSDT",
        "feed":"trades", "source":"archive", "from_ms":start, "to_ms":start + 2 * DAY
    }))?;
    let now = start + 4 * DAY;
    let mut plan = request.plan(now)?;
    plan.guard_okx(now, false)?;
    let order = |mode| {
        fetch_order(&plan.archives, mode)
            .map(|a| a.start_ms)
            .collect::<Vec<_>>()
    };
    let mut starts = [start - DAY, start, start + DAY, start + 2 * DAY];
    assert_eq!(order(Conversion::Sequential), starts);
    assert_eq!(order(Conversion::Parallel), starts);
    starts.reverse();
    assert_eq!(order(Conversion::AfterDownload), starts);
    Ok(())
}

impl Downloader<'_> {
    fn headroom(&self, remaining: u64) -> Result<&std::path::Path, ApiError> {
        let free = self.app.host.borrow().history_free();
        if self.control.job.persistent_export() {
            self.app.engine.series_scratch(free, remaining)
        } else {
            self.app.engine.history_scratch(free, remaining)
        }
        .ok_or_else(space)
    }

    async fn fetch(&self, file: &mut Archive) -> Result<Staged, ApiError> {
        let job = &self.control.job;
        let mut download = None;
        let mut denied = false;
        let (mut response, mut permit) = loop {
            if job.wait_input().await == 0 {
                return Err(cancelled());
            }
            if let Some(hit) = job.raw.take(file) {
                file.url.clone_from(&hit.file.url);
                job.input_length(hit.bytes);
                job.cached(hit.bytes);
                job.downloaded();
                return Ok(hit);
            }
            if let Some(bytes) = file.bytes {
                job.check_capacity(bytes)?;
                self.headroom(bytes)?;
            }
            download.get_or_insert_with(|| job.stage(Stage::Downloading, file));
            let transfer = get(self.client, job, file, &file.url).await?;
            let status = transfer.0.status();
            if status == StatusCode::OK {
                break transfer;
            }
            denied |= status == StatusCode::FORBIDDEN;
            if try_alternative(file, status) {
                continue;
            }
            if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
                if !denied {
                    return Err(missing(file));
                }
                return Err(upstream(
                    file,
                    "The exchange denied access to an archive layout.",
                ));
            }
            return Err(upstream(
                file,
                &format!("The exchange archive returned HTTP {}.", status.as_u16()),
            ));
        };
        let length = response.content_length();
        if let Some(bytes) = length {
            job.input_length(bytes);
            if bytes > MAX_FILE {
                return Err(too_large(file));
            }
            job.check_capacity(bytes)?;
        }
        let tag = resume::validator(&response);
        let mut resumes = 0;
        let dir = self.headroom(length.unwrap_or(CHUNK as u64))?;
        let mut reservation = job.reserve();
        // On cancellation drop the writer before its pending byte charge.
        let mut buffered = None;
        let mut out =
            BufWriter::with_capacity(CHUNK, tempfile::tempfile_in(dir).map_err(|_| space())?);
        let mut hash = Sha256::new();
        let mut total = 0u64;
        let mut next_check = 8 << 20;
        let incomplete = || upstream(file, "Archive transfer was incomplete.");
        let mut budget = BodyBudget::new();
        loop {
            let piece = match budget.chunk(&mut response, file).await? {
                Ok(Some(bytes)) => bytes,
                Ok(None) if length.is_none_or(|n| total == n) => break,
                _ => {
                    let (Some(tag), Some(length)) = (&tag, length) else {
                        return Err(incomplete());
                    };
                    if total == 0 || total >= length || resumes >= resume::MAX_RESUMES {
                        return Err(incomplete());
                    }
                    drop((response, permit));
                    resumes += 1;
                    tokio::time::sleep(Duration::from_millis(750)).await;
                    (response, permit) =
                        resume::request(self.client, job, file, tag, total, length).await?;
                    continue;
                }
            };
            for chunk in piece.chunks(CHUNK) {
                let n = chunk.len() as u64;
                total += n;
                if total > length.unwrap_or(MAX_FILE) {
                    return Err(too_large(file));
                }
                job.throttle(n).await;
                let claim = job.claim_write(self.app, n).ok_or_else(space)?;
                if total >= next_check
                    && let Some(length) = length
                {
                    self.headroom(length - total)?;
                    next_check = total + (8 << 20);
                }
                reservation.grow(n)?;
                if file.checksum_url.is_some() {
                    hash.update(chunk);
                }
                out.write_all(chunk).map_err(|_| space())?;
                claim.buffered(&mut buffered, out.buffer().len() as u64);
                job.add_bytes(n);
            }
        }
        let received_ms = now_ms();
        let received_at = Instant::now();
        drop((response, permit));
        if total == 0 || length.is_some_and(|n| n != total) {
            return Err(incomplete());
        }
        let mut raw = out.into_inner().map_err(|_| space())?;
        drop(buffered);
        if let Some(url) = &file.checksum_url {
            let expected = checksum(self.client, job, file, url).await?;
            if format!("{:x}", hash.finalize()) != expected {
                return Err(upstream(file, "Archive SHA-256 mismatch."));
            }
        }
        raw.rewind().map_err(|_| space())?;
        job.downloaded();
        Ok(Staged {
            file: file.clone(),
            raw,
            received_ms,
            received_at,
            bytes: total,
            verified_rows: None,
            cache: job.raw.clone(),
            space: reservation,
        })
    }

    fn produce(
        &self,
        plan: &Plan,
        mut deliver: impl FnMut(Staged) -> Result<u64, ApiError>,
    ) -> Result<(), ApiError> {
        let job = &self.control.job;
        let mut files = 0;
        for first in fetch_order(&plan.archives, job.conversion) {
            if first.guard {
                job.add_part();
            }
            let mut part = 1;
            let mut file = first.clone();
            let mut first_url = None;
            loop {
                if job.conversion == Conversion::AfterDownload && files >= MAX_STAGED_FILES {
                    return Err(ApiError::new(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "Download first supports up to 64 files including parts. Select sequential or parallel conversion.",
                    ));
                }
                let mut staged = Handle::current().block_on(async {
                    tokio::select! {
                        biased;
                        _ = self.control.cancelled() => Err(cancelled()),
                        result = self.fetch(&mut file) => result,
                    }
                })?;
                files += 1;
                // With deferred or parallel conversion the downloader must
                // discover parts independently, before the converter sees them.
                let scanned = if plan.request.exchange == "bitget"
                    && job.conversion != Conversion::Sequential
                {
                    Some(match staged.verified_rows {
                        Some(rows) => rows,
                        None => {
                            let _scan = job.stage(Stage::Scanning, &file);
                            self.part_size(&mut staged)
                                .map_err(|err| self.control.invalid(&file, err))?
                        }
                    })
                } else {
                    None
                };
                let converted = deliver(staged)?;
                let count = scanned.unwrap_or(converted);
                if plan.request.exchange != "bitget" || count < BITGET_ROWS {
                    break;
                }
                if count != BITGET_ROWS || part >= 100 {
                    return Err(upstream(
                        &file,
                        "Unrecognized or excessive multipart archive.",
                    ));
                }
                part += 1;
                // The first GET or raw cache lookup may have selected a
                // different layout than the original calendar guess.
                let base = first_url.get_or_insert_with(|| file.url.clone());
                file.url = more_files::bitget_part(base, part).ok_or_else(|| {
                    upstream(first, "Cannot locate the next part of the archive.")
                })?;
                file.bytes = None;
                file.status = Availability::Unknown;
                file.alternatives.clear();
                job.add_part();
            }
        }
        Ok(())
    }

    // Bitget has one header followed by at most 100,000 unquoted records.
    // Count physical lines without converting data. Only full parts require
    // a successor, whose absence remains a hard failure.
    fn part_size(&self, staged: &mut Staged) -> Result<u64> {
        #[cfg(unix)]
        if super::worker::enabled() {
            let count = super::worker::part_size(&self.control, &staged.raw)?;
            staged.raw.rewind()?;
            return Ok(count);
        }
        let mut cpu = self
            .control
            .job
            .cpu_budget_with_cancel(self.control.cancel.clone());
        let count = count_part(&mut staged.raw, || {
            self.control.check()?;
            cpu.pace();
            Ok(())
        })?;
        staged.raw.rewind()?;
        Ok(count)
    }

    fn parallel(self, plan: &Plan, output: &mut Output) -> Result<(), ApiError> {
        let runtime = Handle::current();
        thread::scope(|scope| {
            let (tx, rx) = sync_channel(0);
            // A converter error drops rx and cancels pending HTTP work.
            // This token is a child, so closing it never cancels a spooler
            // that is still draining the final compressed bytes.
            let _stop = self.control.cancel.clone().drop_guard();
            let converter = output.control.cancel.clone();
            let producer = thread::Builder::new()
                .name("history-fetch".into())
                .spawn_scoped(scope, move || {
                    let _enter = runtime.enter();
                    let fetched = self.produce(plan, |staged| {
                        tx.send(staged).map_err(|_| cancelled())?;
                        Ok(0)
                    });
                    if fetched.is_err() {
                        converter.cancel();
                    }
                    fetched
                })
                .map_err(anyhow::Error::from)?;
            let converted = rx
                .iter()
                .try_for_each(|file| output.convert(file, plan).map(drop));
            // Keep the receiver alive until we know which side failed first.
            // Otherwise a blocked send could mask a decoder error.
            if converted.is_err() && !output.control.cancel.is_cancelled() {
                return converted;
            }
            drop(rx);
            producer.join().map_err(|_| {
                ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "History downloader failed",
                )
            })??;
            converted
        })
    }
}

pub(super) fn count_part(
    raw: &mut File,
    mut checkpoint: impl FnMut() -> Result<()>,
) -> Result<u64> {
    zip_rows(raw, |input| {
        let mut input = BufReader::with_capacity(CHUNK, input);
        let mut line = Vec::with_capacity(128);
        let (mut bytes, mut lines) = (0, 0);
        loop {
            line.clear();
            let n = input.by_ref().take(1025).read_until(b'\n', &mut line)? as u64;
            if n == 0 {
                break;
            }
            ensure!(
                n <= 1024 && lines <= BITGET_ROWS,
                "Unexpected Bitget part size"
            );
            bytes += n;
            lines += 1;
            if lines == 1 || bytes % (CHUNK as u64) < n {
                checkpoint()?;
            }
        }
        ensure!(lines > 1, "Missing Bitget trades");
        Ok((bytes, lines - 1))
    })
}

pub(super) fn run(
    app: &App,
    client: &Client,
    plan: &Plan,
    output: &mut Output,
) -> Result<(), ApiError> {
    let mut control = output.control.clone();
    control.cancel = control.cancel.child_token();
    let input = Downloader {
        app,
        client,
        control,
    };
    match input.control.job.conversion {
        Conversion::Sequential => input.produce(plan, |file| output.convert(file, plan)),
        Conversion::Parallel => input.parallel(plan, output),
        Conversion::AfterDownload => {
            // Files already on the LRU retain their original reservation.
            let known_bytes = input.control.job.raw.missing_bytes(&plan.archives);
            input.control.job.check_capacity(known_bytes)?;
            input.headroom(known_bytes)?;
            let mut staged = Vec::with_capacity(plan.archives.len());
            input.produce(plan, |file| {
                staged.push(file);
                Ok(0)
            })?;
            // A stable sort keeps Bitget parts in discovery order within
            // each period and restores chronological OKX boundary joins.
            staged.sort_by_key(|input| input.file.start_ms);
            for file in staged {
                output.convert(file, plan)?;
            }
            Ok(())
        }
    }
}
