//! One downloader, one converter. Parallel mode uses a zero-capacity handoff:
//! while one archive is being decoded, only its successor may be in flight.
mod cache;
mod resume;

use super::{
    ApiError, App, Archive, CHUNK, Client, Control, Conversion, MAX_FILE, Output, Plan,
    Reservation, cancelled, missing, too_large, upstream, zip_rows,
};
use crate::{exchange::more_files, model::now_ms};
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

const MAX_STAGED_FILES: usize = 64;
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

async fn get(client: &Client, file: &Archive, url: &str) -> Result<reqwest::Response, ApiError> {
    // Retry transient header failures. Partial bodies follow the stricter
    // If-Range path below. Never bypass a venue's explicit retry schedule.
    // A single overall deadline would penalize deliberately paced downloads.
    // Bound header waits separately from the client's per-read timeout.
    let send = || {
        tokio::time::timeout(
            Duration::from_secs(30),
            client
                .get(url)
                .header(reqwest::header::ACCEPT_ENCODING, "identity")
                .send(),
        )
    };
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
        drop(reply);
        tokio::time::sleep(Duration::from_millis(750)).await;
        reply = send().await;
    }
    let response = reply
        .map_err(|_| upstream(file, "Exchange archive headers timed out."))?
        .map_err(|_| upstream(file, "Cannot reach the exchange archive."))?;
    match response.status() {
        StatusCode::OK => Ok(response),
        StatusCode::NOT_FOUND | StatusCode::GONE if url == file.url => Err(missing(file)),
        status => Err(upstream(
            file,
            &format!(
                "The exchange {} returned HTTP {}.",
                if url == file.url {
                    "archive"
                } else {
                    "checksum"
                },
                status.as_u16()
            ),
        )),
    }
}

async fn checksum(client: &Client, file: &Archive, url: &str) -> Result<String, ApiError> {
    let invalid = || upstream(file, "Invalid or unavailable exchange checksum.");
    let mut response = get(client, file, url).await?;
    let mut bytes = Vec::new();
    while let Some(piece) = response.chunk().await.map_err(|_| invalid())? {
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

impl Downloader<'_> {
    fn headroom(&self, remaining: u64) -> Result<&std::path::Path, ApiError> {
        self.app
            .engine
            .history_scratch(self.app.host.borrow().disk_free_bytes, remaining)
            .ok_or_else(space)
    }

    async fn fetch(&self, file: &Archive) -> Result<Staged, ApiError> {
        let job = &self.control.job;
        job.wait_input().await;
        if let Some(hit) = job.raw.take(file) {
            job.input_length(hit.bytes);
            job.cached(hit.bytes);
            job.downloaded();
            return Ok(hit);
        }
        if let Some(bytes) = file.bytes {
            job.check_capacity(bytes)?;
            self.headroom(bytes)?;
        }
        let mut response = get(self.client, file, &file.url).await?;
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
        let mut out =
            BufWriter::with_capacity(CHUNK, tempfile::tempfile_in(dir).map_err(|_| space())?);
        let mut hash = Sha256::new();
        let mut total = 0u64;
        let mut next_check = 8 << 20;
        let incomplete = || upstream(file, "Archive transfer was incomplete.");
        loop {
            let piece = match response.chunk().await {
                Ok(Some(bytes)) => bytes,
                Ok(None) if length.is_none_or(|n| total == n) => break,
                _ => {
                    let (Some(tag), Some(length)) = (&tag, length) else {
                        return Err(incomplete());
                    };
                    if total == 0 || total >= length || resumes >= resume::MAX_RESUMES {
                        return Err(incomplete());
                    }
                    drop(response);
                    resumes += 1;
                    tokio::time::sleep(Duration::from_millis(750)).await;
                    job.wait_input().await;
                    response = resume::request(self.client, file, tag, total, length).await?;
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
                if total >= next_check {
                    self.headroom(length.map(|bytes| bytes - total).unwrap_or(CHUNK as u64))?;
                    next_check = total + (8 << 20);
                }
                reservation.grow(n)?;
                if file.checksum_url.is_some() {
                    hash.update(chunk);
                }
                out.write_all(chunk).map_err(|_| space())?;
                job.add_bytes(n);
            }
        }
        let received_ms = now_ms();
        let received_at = Instant::now();
        if total == 0 || length.is_some_and(|n| n != total) {
            return Err(incomplete());
        }
        let mut raw = out.into_inner().map_err(|_| space())?;
        if let Some(url) = &file.checksum_url {
            job.wait_input().await;
            let expected = checksum(self.client, file, url).await?;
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
        for first in &plan.archives {
            let mut part = 1;
            let mut file = first.clone();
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
                        result = self.fetch(&file) => result,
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
                        None => self
                            .part_size(&mut staged)
                            .map_err(|err| self.control.invalid(&file, err))?,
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
                file.url = more_files::bitget_part(&first.url, part).ok_or_else(|| {
                    upstream(first, "Cannot locate the next part of the archive.")
                })?;
                file.bytes = None;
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
            for file in staged {
                output.convert(file, plan)?;
            }
            Ok(())
        }
    }
}
