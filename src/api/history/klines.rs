//! Keep one REST page in RAM. Queued exports periodically commit complete
//! gzip members. Direct downloads use a single member and an anonymous spool
//! so later rate limits can produce a clean HTTP error before any output.
use super::{
    ApiError, App, Request, attachment,
    jobs::space,
    queue::{self, Permit, Progress},
};
use crate::{
    exchange::kline::{History, RateLimited, validate_range},
    model::{Feed, MarketData, Observation, Record, candle_ms, now_ms},
};
use anyhow::{Context, Result, ensure};
use axum::{
    body::Body,
    http::{StatusCode, header},
    response::Response,
};
use flate2::{Compression, write::GzEncoder};
use serde::{Deserialize, Serialize};
use std::{io::Write, ops::Range, sync::atomic::Ordering::Relaxed};
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt},
};
use tokio_util::{io::ReaderStream, sync::CancellationToken};

const BUFFER: usize = 64 << 10;
const PAGES_PER_MEMBER: usize = 8;
pub(super) const NO_CANDLES: &str =
    "No completed candles in this period. Check the pair and exchange retention.";

// A sparse page can contain no candles. Persist the venue's requested span
// separately from its last returned bar and freeze the original closing cut.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) struct Cursor {
    pub(super) next_ms: u64,
    pub(super) end_ms: u64,
    first: Option<u64>,
    last: Option<u64>,
}

impl Cursor {
    fn initial(range: &Range<u64>) -> Self {
        Self {
            next_ms: range.start,
            end_ms: range.end,
            first: None,
            last: None,
        }
    }
}

pub(super) fn remaining(q: &Request, cp: Progress) -> Result<Range<u64>> {
    let window = q.window();
    let Some(c) = cp.kline else {
        ensure!(cp.rows == 0 && cp.bytes == 0, "Missing Kline checkpoint");
        return Ok(window);
    };
    let step = candle_ms(
        q.kline_interval
            .as_deref()
            .context("Missing Kline interval")?,
    )?;
    let start = window.start.div_ceil(step) * step;
    ensure!(
        c.next_ms.is_multiple_of(step)
            && start <= c.next_ms
            && c.next_ms < c.end_ms
            && (c.end_ms == window.end.div_ceil(step) * step
                || c.end_ms == window.end / step * step)
            && (cp.rows == 0) == (cp.bytes == 0),
        "Invalid Kline checkpoint range"
    );
    match (c.first, c.last) {
        (None, None) if cp.rows == 0 => {}
        (Some(first), Some(last))
            if first >= start
                && first <= last
                && last < c.next_ms
                && first.is_multiple_of(step)
                && last.is_multiple_of(step)
                && (1..=(last - first) / step + 1).contains(&cp.rows) => {}
        _ => anyhow::bail!("Invalid Kline checkpoint rows"),
    }
    Ok(c.next_ms..c.end_ms)
}

// An unaligned upper bound may admit one more candle after rollover. Persist
// the cut before discovery or network waits, even for a single-page export.
// Aligned requests inherently pin the cut and need no extra index write.
async fn begin(
    queue: &std::sync::Arc<queue::Queue>,
    slot: &Permit,
    interval: &str,
    now: u64,
) -> Result<(Progress, Range<u64>), ApiError> {
    let job = &slot.job;
    let q = &job.request;
    let mut cp = *job.checkpoint.lock().unwrap();
    let mut range = remaining(q, cp)?;
    if !job.direct && cp.kline.is_none() && !range.end.is_multiple_of(candle_ms(interval)?) {
        range = validate_range(&q.exchange, q.market, interval, range, now)
            .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, err.to_string()))?;
        cp.kline = Some(Cursor::initial(&range));
        job.effective_to_ms.store(range.end, Relaxed);
        *job.checkpoint.lock().unwrap() = cp;
        queue.save().await?;
    }
    Ok((cp, range))
}

// The cutoff belongs to the request, even when every byte of output has
// to be discarded. Only a fresh request may gain a candle after rollover.
pub(super) fn initial_cursor(q: &Request, end: u64) -> Option<Cursor> {
    let step = candle_ms(q.kline_interval.as_deref()?).ok()?;
    (end != 0 && !q.window().end.is_multiple_of(step))
        .then(|| Cursor::initial(&(q.from_ms.div_ceil(step) * step..end)))
}

pub(super) struct Summary {
    pub(super) bytes: u64,
    first: Option<u64>,
    last: Option<u64>,
    rows: u64,
    missing: u64,
}

struct Export {
    gzip: GzEncoder<Vec<u8>>,
    digest: queue::OutputHash,
    buffer: Vec<u8>,
    summary: Summary,
}

impl Export {
    fn new(cp: Progress) -> Self {
        Self {
            gzip: GzEncoder::new(Vec::new(), Compression::fast()),
            digest: queue::OutputHash::default(),
            buffer: Vec::with_capacity(BUFFER),
            summary: Summary {
                rows: cp.rows,
                bytes: cp.bytes,
                first: cp.kline.and_then(|c| c.first),
                last: cp.kline.and_then(|c| c.last),
                missing: 0,
            },
        }
    }

    // Run validation, serialization, compression and CPU pacing off the async
    // executor. A fresh budget excludes time spent waiting for the exchange.
    fn encode(
        mut self,
        rows: Vec<Observation>,
        finish: bool,
        slot: Permit,
        cancelled: CancellationToken,
    ) -> Result<Self> {
        let mut budget = slot.job.cpu_budget_with_cancel(cancelled.clone());
        let q = &slot.job.request;
        let count = rows.len();
        for row in rows {
            let MarketData::Kline {
                closed: true,
                open_ms,
                interval,
                ..
            } = &row.data
            else {
                anyhow::bail!("Expected a closed Kline");
            };
            ensure!(
                Some(interval.as_str()) == q.kline_interval.as_deref()
                    && q.window().contains(open_ms)
                    && self.summary.last.is_none_or(|previous| previous < *open_ms),
                "Unexpected Kline interval or ordering"
            );
            self.summary.first.get_or_insert(*open_ms);
            self.summary.last = Some(*open_ms);
            let row = Record::Observation(row);
            row.validate_history(Feed::Kline)?;
            serde_json::to_writer(&mut self.buffer, &row)?;
            self.buffer.push(b'\n');
            if self.buffer.len() >= BUFFER {
                self.gzip.write_all(&self.buffer)?;
                self.buffer.clear();
                budget.pace();
                ensure!(!cancelled.is_cancelled(), "Kline export cancelled");
            }
        }
        self.gzip.write_all(&self.buffer)?;
        self.buffer.clear();
        if finish {
            self.gzip.try_finish()?;
        }
        self.digest
            .encode(&slot.job, self.gzip.get_ref(), finish, &mut budget)?;
        self.summary.rows += count as u64;
        slot.job.add_rows(count as u64);
        budget.pace();
        Ok(self)
    }

    async fn checkpoint(
        &mut self,
        queue: &std::sync::Arc<queue::Queue>,
        slot: &Permit,
        file: &mut File,
        remaining: Range<u64>,
    ) -> Result<(), ApiError> {
        let job = &slot.job;
        file.flush().await.map_err(|_| space())?;
        file.sync_data().await.map_err(|_| space())?;
        job.commit_digest(self.summary.bytes)?;
        let mut cp = job.progress(0);
        cp.kline = Some(Cursor {
            next_ms: remaining.start,
            end_ms: remaining.end,
            first: self.summary.first,
            last: self.summary.last,
        });
        *job.checkpoint.lock().unwrap() = cp;
        queue.save().await?;
        // Reuse the page buffers while starting a new independent member.
        self.gzip = GzEncoder::new(std::mem::take(self.gzip.get_mut()), Compression::fast());
        Ok(())
    }
}

fn upstream(error: anyhow::Error) -> ApiError {
    tracing::warn!(%error, "Kline history request failed");
    if error.is::<crate::exchange::kline::HistoryRange>() {
        return ApiError::new(StatusCode::BAD_REQUEST, error.to_string());
    }
    if error.is::<crate::exchange::kline::Unsettled>() {
        return ApiError::new(StatusCode::SERVICE_UNAVAILABLE, error.to_string());
    }
    if let Some(delay) = error.downcast_ref::<crate::exchange::RestThrottle>() {
        return ApiError::rate_limited(
            delay.retry_after_secs(),
            "The exchange limited Kline requests. Wait before retrying.",
        );
    }
    if error.is::<RateLimited>() {
        return ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "The exchange limited Kline requests. Wait before retrying.",
        );
    }
    if error.is::<tokio::time::error::Elapsed>()
        || error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|err| err.is_timeout())
    {
        return ApiError::new(
            StatusCode::GATEWAY_TIMEOUT,
            "Kline page timed out. Try a shorter interval.",
        );
    }
    ApiError::new(
        StatusCode::BAD_GATEWAY,
        "Cannot retrieve confirmed candles. Check the symbol, interval and exchange retention.",
    )
}

pub(super) async fn write(
    app: &App,
    revoked: &CancellationToken,
    slot: &Permit,
    file: &mut File,
) -> Result<Summary, ApiError> {
    let job = &slot.job;
    let q = &job.request;
    let adapter = app
        .engine
        .history_adapter(&q.exchange)
        .context("Unknown exchange")?;
    let interval = q
        .kline_interval
        .as_deref()
        .context("Missing Kline interval")?;
    let cancel = job.cancel.child_token();
    let _guard = cancel.clone().drop_guard();
    let run = async {
        let (cp, range) = begin(&app.history, slot, interval, now_ms()).await?;
        let mut history = History::new(
            adapter,
            slot,
            &q.exchange,
            q.market,
            &q.symbol,
            interval,
            range.clone(),
        )
        .await
        .map_err(upstream)?;
        let step = candle_ms(interval)?;
        job.effective_to_ms.store(history.remaining().end, Relaxed);
        let expected = history.expected() + range.start.div_ceil(step) - q.from_ms.div_ceil(step);
        let mut output = Export::new(cp);
        let mut committed_rows = cp.rows;
        let mut pages = 0;
        let mut pending = None;
        while let Some(page) = history.next().await.map_err(upstream)? {
            pages += 1;
            let remaining = history.remaining();
            let finished = remaining.is_empty();
            let checkpoint = !job.direct && !finished && pages == PAGES_PER_MEMBER;
            let finish_member = (checkpoint || finished)
                && (output.summary.rows > committed_rows || !page.is_empty());
            let worker = slot.clone();
            let stop = cancel.clone();
            output = tokio::task::spawn_blocking(move || {
                output.encode(page, finish_member, worker, stop)
            })
            .await
            .map_err(anyhow::Error::from)?
            .map_err(upstream)?;
            let bytes = output.gzip.get_mut();
            if !bytes.is_empty() {
                let n = bytes.len() as u64;
                let claim = app
                    .engine
                    .history_write(&app.host.borrow(), n)
                    .ok_or_else(space)?;
                job.grow_output(n).await?;
                file.write_all(bytes).await.map_err(|_| space())?;
                drop(pending.replace(claim));
                bytes.clear();
                output.summary.bytes += n;
                job.add_output(n);
            }
            if finished {
                break;
            }
            if checkpoint {
                output
                    .checkpoint(&app.history, slot, file, remaining)
                    .await?;
                drop(pending.take());
                committed_rows = output.summary.rows;
                pages = 0;
            }
        }
        file.flush().await.map_err(|_| space())?;
        if output.summary.rows == 0 {
            return Err(ApiError::new(StatusCode::NOT_FOUND, NO_CANDLES));
        }
        output.summary.missing = expected
            .checked_sub(output.summary.rows)
            .context("Kline row count exceeds requested slots")
            .map_err(upstream)?;
        job.missing_bars.store(output.summary.missing, Relaxed);
        Ok(output.summary)
    };
    tokio::select! {
        biased;
        _ = app.stop.cancelled() => Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        _ = job.cancel.cancelled() => Err(queue::cancelled()),
        result = run => result,
    }
}

pub(super) async fn download(
    app: &App,
    revoked: &CancellationToken,
    slot: &Permit,
) -> Result<Response, ApiError> {
    app.engine
        .history_scratch(app.host.borrow().history_free(), BUFFER as u64)
        .ok_or_else(space)?;
    let root = app.history.root.clone();
    let spool = tokio::task::spawn_blocking(move || tempfile::tempfile_in(root))
        .await
        .map_err(anyhow::Error::from)?
        .map_err(|_| space())?;
    let mut file = File::from_std(spool);
    let summary = write(app, revoked, slot, &mut file).await?;
    file.rewind().await.map_err(|_| space())?;
    // The outer stream retains the storage reservation but releases the
    // conversion slot before handing the completed spool to the client.
    Ok(attachment(&slot.job.filename)
        .header(header::CONTENT_LENGTH, summary.bytes)
        .header("x-history-rows", summary.rows)
        .header(
            "x-history-first-ms",
            summary.first.context("Missing Kline start")?,
        )
        .header(
            "x-history-last-ms",
            summary.last.context("Missing Kline end")?,
        )
        .header("x-history-missing", summary.missing)
        .body(Body::from_stream(ReaderStream::with_capacity(file, BUFFER)))
        .map_err(anyhow::Error::from)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::history::{Request, queue::Queue};
    use serde_json::{Value, json};
    use std::{io::Read, time::Duration};

    #[test]
    fn kline_cooldown_keeps_the_retry_deadline() {
        let delay =
            crate::exchange::RestThrottle(std::time::Instant::now() + Duration::from_secs(30));
        let response = upstream(delay.into());
        assert_eq!(response.0, StatusCode::TOO_MANY_REQUESTS);
        assert!(matches!(response.2, Some(1..=30)));
    }

    #[tokio::test]
    async fn encoder_preserves_captured_decimals_and_rejects_duplicate_pages() -> Result<()> {
        let examples: Value =
            serde_json::from_str(include_str!("../../../web/history-schemas.json"))?;
        let example = &examples["binance.futures.kline.samples"]["example"];
        let source = example["row"].as_str().unwrap();
        let candle: Observation = serde_json::from_str(source)?;
        let start = candle.source_ms.unwrap();
        let request: Request = serde_json::from_value(json!({
            "exchange":"binance", "market":"futures", "symbol":example["symbol"],
            "feed":"kline", "source":"samples", "from_ms":start, "to_ms":start+60_000,
        }))?;
        let plan = request.plan(candle.received_ms)?;
        let queue = Queue::configured()?;
        let slot = queue.submit(&plan, true).unwrap();
        let cancel = CancellationToken::new();
        let first = || {
            let page = vec![serde_json::from_str(source)?];
            Export::new(Progress::default()).encode(page, false, slot.clone(), cancel.clone())
        };
        let mut output = first()?;
        let mut bytes = std::mem::take(output.gzip.get_mut());
        output = output.encode(vec![], true, slot.clone(), cancel.clone())?;
        bytes.extend_from_slice(output.gzip.get_ref());
        assert!(slot.job.digest_blocks(bytes.len() as u64).is_empty());
        let mut decoded = String::new();
        flate2::read::GzDecoder::new(&bytes[..]).read_to_string(&mut decoded)?;
        assert_eq!(decoded.lines().count(), 1);
        assert_eq!(
            serde_json::from_str::<Value>(&decoded)?,
            serde_json::from_str::<Value>(source)?
        );
        assert!(
            first()?
                .encode(vec![candle], false, slot.clone(), cancel.clone())
                .is_err()
        );
        // A finished direct export hands off its lease immediately. Its disk
        // budget remains reserved even while the HTTP body is still unpolled.
        let next = queue.submit(&plan, false).unwrap();
        assert_eq!(next.view().unwrap()["state"], "queued");
        slot.job
            .storage
            .lock()
            .unwrap()
            .grow(bytes.len() as u64)
            .unwrap();
        let storage = std::sync::Arc::downgrade(&slot.job.storage);
        let transfer = queue.delivery.direct_slot().unwrap();
        let body = super::super::delivery::direct(
            queue,
            CancellationToken::new(),
            CancellationToken::new(),
            Body::from(bytes.clone()),
            slot,
            transfer,
        );
        assert_eq!(next.view().unwrap()["state"], "running");
        assert!(storage.upgrade().is_some());
        assert_eq!(axum::body::to_bytes(body, bytes.len()).await?, bytes);
        assert!(storage.upgrade().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn first_kline_cut_survives_pause_and_restart_without_a_gzip_member() -> Result<()> {
        let captures: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        let example = &captures["binance"]["futures.kline"]["example"];
        let first_poll = example["received_ms"].as_u64().unwrap();
        let step = candle_ms("1m")?;
        let cut = first_poll / step * step;
        let start = cut - 2 * step;
        let q: Request = serde_json::from_value(json!({
            "exchange":"binance", "market":"futures", "symbol":example["symbol"],
            "feed":"kline", "source":"samples", "from_ms":start-1, "to_ms":first_poll,
        }))?;
        let plan = q.plan(first_poll)?;
        let dir = tempfile::tempdir()?;
        let id;
        {
            let queue = Queue::open(dir.path())?;
            let slot = queue.submit(&plan, false).unwrap();
            id = slot.job.id.clone();
            let (cp, range) = begin(&queue, &slot, "1m", first_poll).await.unwrap();
            assert_eq!(range, start..cut);
            assert_eq!(remaining(&plan.request, cp)?, range);
            assert_eq!((cp.bytes, cp.rows), (0, 0));
            assert!(!queue.path(&id).exists());
            queue.edit(id.clone(), queue::Edit::Pause).await.unwrap();
            drop(slot);
            queue.save().await.unwrap();
        }
        let queue = Queue::open(dir.path())?;
        let (view, slot) = queue.resume(&id, false).await.unwrap();
        assert_eq!(view["effective_to_ms"], cut);
        assert_eq!(view["checkpoint_next_ms"], start);
        let later = first_poll + step;
        let (_, range) = begin(&queue, &slot, "1m", later).await.unwrap();
        assert_eq!(range, start..cut);
        slot.finish(Err(NO_CANDLES.into()));
        drop(slot);
        let (_, retry) = queue.resume(&id, true).await.unwrap();
        let (_, range) = begin(&queue, &retry, "1m", later).await.unwrap();
        assert_eq!(range, start..cut);
        // A separate request may now include the newly closed candle.
        let (fresh, other) = queue.submit_background(&plan).unwrap();
        assert_ne!(fresh["id"], id);
        assert!(other.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn paused_kline_recovers_only_synced_pages_and_preserves_the_cut() -> Result<()> {
        use sha2::{Digest, Sha256};
        let examples: Value =
            serde_json::from_str(include_str!("../../../web/history-schemas.json"))?;
        let example = &examples["binance.futures.kline.samples"]["example"];
        let source = example["row"].as_str().unwrap();
        let candle: Observation = serde_json::from_str(source)?;
        let open = candle.source_ms.unwrap();
        let step = 60_000;
        let next = open + 2 * step;
        let end = next + step;
        let request: Request = serde_json::from_value(json!({
            "exchange":"binance", "market":"futures", "symbol":example["symbol"],
            "feed":"kline", "source":"samples", "from_ms":open, "to_ms":end+1,
        }))?;
        let plan = request.plan(candle.received_ms)?;
        let dir = tempfile::tempdir()?;
        let id;
        let bytes;
        {
            let queue = Queue::open(dir.path())?;
            let slot = queue.submit(&plan, false).unwrap();
            id = slot.job.id.clone();
            let mut output = Export::new(Progress::default()).encode(
                vec![candle],
                true,
                slot.clone(),
                CancellationToken::new(),
            )?;
            bytes = std::mem::take(output.gzip.get_mut());
            let mut file = File::create(queue.path(&id)).await?;
            let size = bytes.len() as u64;
            slot.job.storage.lock().unwrap().grow(size).unwrap();
            file.write_all(&bytes).await?;
            slot.job.add_output(size);
            output.summary.bytes = size;
            output
                .checkpoint(&queue, &slot, &mut file, next..end)
                .await
                .unwrap();
            // A crash can leave an incomplete subsequent gzip header on disk.
            file.write_all(&bytes[..3]).await?;
            file.flush().await?;
            queue.edit(id.clone(), queue::Edit::Pause).await.unwrap();
            drop(slot);
            queue.save().await.unwrap();
        }
        let queue = Queue::open(dir.path())?;
        assert_eq!(std::fs::read(queue.path(&id))?, bytes);
        let (view, slot) = queue.resume(&id, false).await.unwrap();
        assert_eq!(view["checkpoint_next_ms"], next);
        assert_eq!(view["effective_to_ms"], end);
        assert_eq!(view["rows"], 1);
        // An identical request after the next close now includes a bar
        // outside the restored checkpoint. The job IDs must differ.
        let (new, queued) = queue.submit_background(&plan).unwrap();
        assert_ne!(new["id"], id);
        assert!(queued.is_some());
        let mut cp = *slot.job.checkpoint.lock().unwrap();
        let digests = slot.job.digest_blocks(cp.bytes);
        assert_eq!(digests.len(), 1);
        assert_eq!(digests[0].sha256, <[u8; 32]>::from(Sha256::digest(&bytes)));
        assert_eq!(remaining(&plan.request, cp)?, next..end);
        let output = Export::new(cp);
        assert_eq!(output.summary.last, Some(open));
        assert_eq!(output.summary.bytes, bytes.len() as u64);
        assert!(
            output
                .encode(
                    vec![serde_json::from_str(source)?],
                    true,
                    slot.clone(),
                    CancellationToken::new()
                )
                .is_err()
        );
        cp.kline.as_mut().unwrap().next_ms = open;
        assert!(remaining(&plan.request, cp).is_err());
        // A failed checksum rewinds all pages, not the original closing cut.
        let path = queue.path(&id);
        let file = File::open(&path).await?;
        let mut damaged = bytes;
        damaged[0] ^= 1;
        std::fs::write(path, damaged)?;
        let error = super::super::delivery::verify_checkpoint(&queue, &slot, &file, cp.bytes)
            .await
            .unwrap_err();
        assert_eq!(error.0, StatusCode::CONFLICT);
        let reset = *slot.job.checkpoint.lock().unwrap();
        assert_eq!((reset.bytes, reset.rows), (0, 0));
        assert_eq!(remaining(&plan.request, reset)?, open..end);
        Ok(())
    }

    #[tokio::test]
    async fn missing_or_invalid_ready_kline_keeps_the_cut_across_restarts() -> Result<()> {
        let examples: Value =
            serde_json::from_str(include_str!("../../../web/history-schemas.json"))?;
        let example = &examples["binance.futures.kline.samples"]["example"];
        let row = example["row"].as_str().unwrap();
        let candle: Observation = serde_json::from_str(row)?;
        let start = candle.source_ms.unwrap();
        let cut = start + candle_ms("1m")?;
        let request: Request = serde_json::from_value(json!({
            "exchange":"binance", "market":"futures", "symbol":example["symbol"],
            "feed":"kline", "source":"samples", "from_ms":start-1, "to_ms":cut+1,
        }))?;
        let plan = request.plan(cut + 1)?;
        for missing in [true, false] {
            let dir = tempfile::tempdir()?;
            let queue = Queue::open(dir.path())?;
            let slot = queue.submit(&plan, false).unwrap();
            let job = &slot.job;
            let id = job.id.clone();
            let (cp, _) = begin(&queue, &slot, "1m", cut + 1).await.unwrap();
            let output = Export::new(cp).encode(
                vec![serde_json::from_str(row)?],
                true,
                slot.clone(),
                CancellationToken::new(),
            )?;
            let bytes = output.gzip.get_ref();
            let length = bytes.len() as u64;
            let path = queue.path(&id);
            std::fs::write(&path, bytes)?;
            job.storage.lock().unwrap().grow(length).unwrap();
            job.add_output(length);
            slot.finish(Ok(std::sync::Arc::new(queue::Artifact {
                file: std::fs::File::open(&path)?,
                length,
                integrity: job.digest_blocks(length),
                filename: job.filename.clone(),
                coverage: job.coverage(),
                summary: job.summary(),
                _storage: job.storage.clone(),
            })));
            drop(slot);
            queue.save().await.unwrap();
            drop(queue);

            if missing {
                std::fs::remove_file(&path)?;
            }
            let queue = Queue::open(dir.path())?;
            if !missing {
                queue.invalidate(&queue.artifact(&id).unwrap());
            }
            let failure = queue.detail(&id).unwrap();
            assert_eq!(failure["state"], "failed");
            if missing {
                assert_eq!(failure["error_status"], 409);
                let index: Value =
                    serde_json::from_slice(&std::fs::read(dir.path().join("history/queue.json"))?)?;
                assert_eq!(index[0]["error_status"], 409);
            } else {
                queue.save().await.unwrap();
            }
            drop(queue);
            let queue = Queue::open(dir.path())?;
            let reopened = queue.detail(&id).unwrap();
            assert_eq!(reopened["expires_ms"], failure["expires_ms"]);
            let (view, retry) = queue.resume(&id, true).await.unwrap();
            assert_eq!(view["effective_to_ms"], cut);
            assert_eq!(view["bytes"], 0);
            assert_eq!(view["rows"], 0);
            let (_, range) = begin(&queue, &retry, "1m", now_ms()).await.unwrap();
            assert_eq!(range, start..cut);
        }
        Ok(())
    }

    #[tokio::test]
    async fn empty_pages_resume_at_their_boundary_but_empty_retries_start_over() -> Result<()> {
        let start = 1_746_403_200_000u64;
        let next = start + 8 * 499 * 60_000;
        let end = next + 60_000;
        let request: Request = serde_json::from_value(json!({
            "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
            "feed":"kline", "source":"samples", "from_ms":start, "to_ms":end,
        }))?;
        let plan = request.plan(end)?;
        let dir = tempfile::tempdir()?;
        let queue = Queue::open(dir.path())?;
        let slot = queue.submit(&plan, false).unwrap();
        let id = slot.job.id.clone();
        let mut file = File::create(queue.path(&id)).await?;
        let mut output = Export::new(Progress::default()).encode(
            Vec::new(),
            false,
            slot.clone(),
            CancellationToken::new(),
        )?;
        assert!(output.gzip.get_ref().is_empty());
        output
            .checkpoint(&queue, &slot, &mut file, next..end)
            .await
            .unwrap();
        queue.edit(id.clone(), queue::Edit::Pause).await.unwrap();
        drop(slot);
        let (view, slot) = queue.resume(&id, false).await.unwrap();
        assert_eq!(view["checkpoint_next_ms"], next);
        assert_eq!(view["bytes"], 0);
        slot.finish(Err(NO_CANDLES.into()));
        drop(slot);
        let (view, slot) = queue.resume(&id, true).await.unwrap();
        assert!(view.get("checkpoint_next_ms").is_none());
        assert_eq!(
            remaining(&plan.request, *slot.job.checkpoint.lock().unwrap())?,
            start..end
        );
        Ok(())
    }
}
