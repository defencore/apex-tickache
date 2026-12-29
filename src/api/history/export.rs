//! Source files stay on disk. Compress only the requested records and
//! backpressure the converter when the caller cannot consume data quickly.
mod boundary;
mod input;
mod limits;
#[cfg(unix)]
mod worker;

pub(crate) use input::Cache as RawCache;
pub(super) use input::MAX_STAGED_FILES;
#[cfg(unix)]
pub(crate) use worker::worker_main;

#[cfg(not(unix))]
pub(crate) fn worker_main() -> anyhow::Result<()> {
    anyhow::bail!("Process isolation for history requires Unix")
}

pub(crate) fn validate_worker() -> anyhow::Result<()> {
    limits::validate()?;
    match std::env::var("TICKACHE_HISTORY_WORKER") {
        Err(std::env::VarError::NotPresent) => Ok(()),
        Ok(v) if v == "thread" => Ok(()),
        Ok(v) if v == "process" && cfg!(unix) => Ok(()),
        _ => anyhow::bail!("TICKACHE_HISTORY_WORKER expects thread or, on Unix, process"),
    }
}

use super::{
    ApiError, App, Archive, Client, MAX_FILE, Plan, missing,
    queue::{Conversion, CpuBudget, Job, Permit, Queue, Reservation, Stage},
    too_large,
};
use crate::{
    exchange::archives::Decoder,
    model::{Feed, Record},
};
use anyhow::{Context, Result, ensure};
use axum::{
    body::{Body, Bytes},
    http::StatusCode,
};
use flate2::{Compression, read::MultiGzDecoder, write::GzEncoder};
use futures_util::stream;
use input::Staged;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    sync::Arc,
    time::Duration,
};
use tokio::{runtime::Handle, sync::mpsc};
use tokio_util::sync::CancellationToken;
use zip::ZipArchive;

pub(super) type Join = Arc<std::sync::Mutex<boundary::Ids>>;

const CHUNK: usize = 64 << 10;
const EXPANDED_LIMIT: u64 = 4 << 30;
const MAX_LINE: u64 = 256 << 10;
const STALL: Duration = Duration::from_secs(60);
const HANDOFF: Duration = Duration::from_millis(100);
pub(super) const NO_ROWS: &str = "No records in the requested interval.";

fn upstream(file: &Archive, reason: &str) -> ApiError {
    ApiError::new(
        StatusCode::BAD_GATEWAY,
        format!("Archive {}. {reason}", file.date),
    )
}

fn cancelled() -> ApiError {
    ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "History export cancelled")
}

// The ZIP reader verifies the member CRC at EOF. The same bounds apply to
// Bitget part discovery and the later full conversion.
fn zip_rows(raw: &mut File, read: impl FnOnce(&mut dyn Read) -> Result<(u64, u64)>) -> Result<u64> {
    let mut zip = ZipArchive::new(BufReader::with_capacity(CHUNK, raw))?;
    ensure!(zip.len() == 1, "Expected a single ZIP member");
    let mut member = zip.by_index(0)?;
    ensure!(
        member.is_file() && (member.name().ends_with(".csv") || member.name().ends_with(".data")),
        "Expected CSV or order book file"
    );
    let expected = member.size();
    if expected > EXPANDED_LIMIT {
        return Err(io::Error::from(io::ErrorKind::FileTooLarge).into());
    }
    let (actual, count) = read(&mut member)?;
    ensure!(actual == expected, "ZIP member length mismatch");
    Ok(count)
}

#[derive(Clone)]
struct Control {
    job: Arc<Job>,
    queue: Arc<Queue>,
    stop: CancellationToken,
    revoked: CancellationToken,
    cancel: CancellationToken,
    tx: mpsc::Sender<Bytes>,
}

impl Control {
    // The HTTP body already has a bounded channel. Stop the converter at
    // this frame if the reader falls behind, without spilling a second copy
    // to disk. A blocked decoder cannot run again until the scheduler admits it.
    async fn send(&self, chunk: Bytes, finish: bool) -> Result<()> {
        let send = async {
            let reserve = self.tx.reserve();
            tokio::pin!(reserve);
            if !self.job.direct {
                tokio::time::timeout(STALL, reserve).await??.send(chunk);
            } else if let Ok(ready) = tokio::time::timeout(HANDOFF, &mut reserve).await {
                ready?.send(chunk);
            } else {
                self.queue.wait_for_reader(&self.job)?;
                tokio::time::timeout(STALL - HANDOFF, reserve)
                    .await??
                    .send(chunk);
                if !finish {
                    self.queue.reader_ready(&self.job).await?;
                }
            }
            Ok(())
        };
        tokio::select! {
            biased;
            _ = self.cancelled() => anyhow::bail!("History export cancelled"),
            result = send => result,
        }
    }

    async fn cancelled(&self) {
        tokio::select! {
            _ = self.stop.cancelled() => (),
            _ = self.revoked.cancelled() => (),
            _ = self.cancel.cancelled() => (),
            _ = self.tx.closed() => (),
        }
    }

    fn check(&self) -> Result<()> {
        ensure!(
            !self.tx.is_closed()
                && !self.stop.is_cancelled()
                && !self.revoked.is_cancelled()
                && !self.cancel.is_cancelled(),
            "History export cancelled"
        );
        Ok(())
    }

    fn invalid(&self, file: &Archive, err: anyhow::Error) -> ApiError {
        if self.check().is_err() {
            return cancelled();
        }
        if err
            .downcast_ref::<io::Error>()
            .is_some_and(|e| e.kind() == io::ErrorKind::FileTooLarge)
        {
            return too_large(file);
        }
        tracing::warn!(date=file.date, %err, "History conversion failed");
        upstream(
            file,
            "Validation or conversion failed. Check the original file.",
        )
    }
}

enum Encoder {
    Inline(GzEncoder<Vec<u8>>),
    #[cfg(unix)]
    Isolated(crc32fast::Hasher),
}

impl Encoder {
    fn start() -> (Self, Vec<u8>) {
        #[cfg(unix)]
        if worker::enabled() {
            return worker::begin_member();
        }
        (
            Self::Inline(GzEncoder::new(
                Vec::with_capacity(CHUNK),
                Compression::fast(),
            )),
            Vec::with_capacity(CHUNK),
        )
    }
}

struct Output {
    control: Control,
    cpu: CpuBudget,
    digest: super::queue::OutputHash,
    encoder: Encoder,
    buffer: Vec<u8>,
    rows: u64,
    reported: u64,
    boundary: boundary::Ids,
}

impl Output {
    fn new(control: Control) -> Self {
        let (encoder, buffer) = Encoder::start();
        Self {
            cpu: control.job.cpu_budget_with_cancel(control.cancel.clone()),
            digest: super::queue::OutputHash::default(),
            control,
            encoder,
            buffer,
            rows: 0,
            reported: 0,
            boundary: Default::default(),
        }
    }

    fn flush(&mut self, finish: bool) -> Result<()> {
        self.control.check()?;
        let encoded = match &mut self.encoder {
            Encoder::Inline(gzip) => {
                gzip.write_all(&self.buffer)?;
                self.buffer.clear();
                if finish {
                    gzip.try_finish()?;
                }
                gzip.get_mut()
            }
            #[cfg(unix)]
            Encoder::Isolated(crc) => {
                if finish {
                    worker::end_member(&mut self.buffer, crc);
                }
                &mut self.buffer
            }
        };
        self.control.job.add_rows(self.rows - self.reported);
        self.reported = self.rows;
        self.cpu.pace();
        if finish || encoded.len() >= CHUNK {
            let chunk = Bytes::from(std::mem::take(encoded));
            self.digest
                .encode(&self.control.job, &chunk, finish, &mut self.cpu)?;
            self.control.job.add_output(chunk.len() as u64);
            Handle::current().block_on(self.control.send(chunk, finish))?;
        }
        Ok(())
    }

    fn convert(&mut self, mut staged: Staged, plan: &Plan) -> Result<u64, ApiError> {
        let job = self.control.job.clone();
        let _conversion = job.stage(Stage::Converting, &staged.file);
        // Do not charge download time to the conversion budget.
        self.cpu = self
            .control
            .job
            .cpu_budget_with_cancel(self.control.cancel.clone());
        let count = self
            .convert_file(&mut staged, plan)
            .map_err(|err| self.control.invalid(&staged.file, err))?;
        if staged.file.replay {
            self.verify_predecessor()?;
        }
        staged.verified(count);
        self.control.job.converted();
        Ok(count)
    }

    fn verify_predecessor(&self) -> Result<(), ApiError> {
        let committed = self.control.job.checkpoint.lock().unwrap().okx_tail;
        if committed != Some(self.boundary.digest()) {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "OKX boundary IDs changed after the checkpoint. Start a new export.",
            ));
        }
        Ok(())
    }

    fn convert_file(&mut self, staged: &mut Staged, plan: &Plan) -> Result<u64> {
        #[cfg(unix)]
        if matches!(self.encoder, Encoder::Isolated(_)) {
            return worker::convert(self, staged, plan);
        }
        self.decode(&mut staged.raw, plan, &staged.file, staged.received_ms)
    }

    fn run(mut self, app: App, client: Client, plan: Plan, join: Join) -> Result<(), ApiError> {
        self.boundary = std::mem::take(&mut *join.lock().unwrap());
        input::run(&app, &client, &plan, &mut self)?;
        if plan.request.exchange == "okx"
            && plan.request.feed == Feed::Trades
            && !self.control.job.direct
        {
            *self.control.job.okx_tail.lock().unwrap() = Some(self.boundary.digest());
        }
        *join.lock().unwrap() = std::mem::take(&mut self.boundary);
        if self.rows == 0 {
            return Err(ApiError::new(StatusCode::NOT_FOUND, NO_ROWS));
        }
        self.flush(true).map_err(ApiError::from)
    }
}

impl Sink for Output {
    fn boundary(&mut self) -> &mut boundary::Ids {
        &mut self.boundary
    }

    fn spill(&mut self) {
        self.control.job.mark_spill();
    }

    fn checkpoint(&mut self) -> Result<()> {
        self.cpu.pace();
        self.control.check()
    }

    fn write(&mut self, row: &Record) -> Result<()> {
        serde_json::to_writer(&mut self.buffer, row)?;
        self.buffer.push(b'\n');
        self.rows += 1;
        if self.buffer.len() >= CHUNK {
            self.flush(false)?;
        }
        Ok(())
    }
}

// Both workers use exactly the same decompressor, exchange decoder, row
// validation, ordering and CRC checks.
trait Sink {
    fn boundary(&mut self) -> &mut boundary::Ids;
    fn spill(&mut self);
    fn checkpoint(&mut self) -> Result<()>;
    fn write(&mut self, row: &Record) -> Result<()>;

    fn rows(
        &mut self,
        reader: impl Read,
        plan: &Plan,
        file: &Archive,
        received_ms: u64,
    ) -> Result<(u64, u64)> {
        let mut input = BufReader::with_capacity(CHUNK, reader);
        let mut decoder = Decoder::new(plan, received_ms);
        let mut line = String::with_capacity(256);
        let (mut total, mut rows) = (0, 0);
        let q = &plan.request;
        let okx = q.exchange == "okx" && q.feed == Feed::Trades;
        let previous = std::mem::take(self.boundary());
        let mut outgoing = boundary::Ids::default();
        // Only these two small daily series arrive out of order.
        let sort = matches!(
            (q.exchange.as_str(), q.feed),
            ("binance", Feed::OpenInterest) | ("htx", Feed::MarkPrice)
        );
        let mut pending = Vec::new();
        loop {
            line.clear();
            let n = input.by_ref().take(MAX_LINE + 1).read_line(&mut line)? as u64;
            if n == 0 {
                break;
            }
            ensure!(n <= MAX_LINE, "Oversized archive row");
            let first = total == 0;
            total += n;
            if total > EXPANDED_LIMIT {
                return Err(io::Error::from(io::ErrorKind::FileTooLarge).into());
            }
            if first || total % (CHUNK as u64) < n {
                self.checkpoint()?;
            }
            let Some(row) = decoder.parse(&line, first)? else {
                continue;
            };
            rows += 1;
            let stamp = row.source_ms().context("Unstamped historical record")?;
            // A small number of older archive files cross a nominal boundary.
            ensure!(
                stamp >= file.start_ms - boundary::HOUR && stamp < file.end_ms + boundary::HOUR,
                "Unexpected archive date"
            );
            if !(file.start_ms..file.end_ms).contains(&stamp) {
                self.spill();
            }
            if q.window().contains(&stamp) {
                row.validate_history(q.feed)?;
                if okx {
                    if stamp >= file.end_ms - boundary::HOUR {
                        outgoing.observe(row.id())?;
                    }
                    if file.replay
                        || (stamp < file.start_ms + boundary::HOUR && previous.contains(row.id()))
                    {
                        continue;
                    }
                }
                if sort {
                    ensure!(pending.len() < 1440, "Unexpected metrics frequency");
                    pending.push(row);
                } else {
                    self.write(&row)?;
                }
            }
        }
        ensure!(
            total > 0
                && (rows > 0
                    || matches!(
                        q.feed,
                        Feed::OrderBook | Feed::OrderBookL2 | Feed::BookTicker
                    )),
            "No data in archive"
        );
        pending.sort_by_key(Record::source_ms);
        for row in pending {
            self.write(&row)?;
        }
        *self.boundary() = outgoing;
        Ok((total, rows))
    }

    fn decode(
        &mut self,
        raw: &mut File,
        plan: &Plan,
        file: &Archive,
        received_ms: u64,
    ) -> Result<u64> {
        self.checkpoint()?;
        if file.url.ends_with(".zip") {
            return zip_rows(raw, |reader| self.rows(reader, plan, file, received_ms));
        }
        let input = BufReader::with_capacity(CHUNK, raw);
        if file.url.ends_with(".tar.gz") {
            // Inspect one regular member in place. No paths are extracted.
            let gz = MultiGzDecoder::new(input).take(EXPANDED_LIMIT + 1);
            let mut archive = tar::Archive::new(gz);
            let count = {
                let mut entries = archive.entries()?;
                let entry = entries.next().context("Missing book file")??;
                ensure!(
                    entry.header().entry_type().is_file(),
                    "Expected regular book file"
                );
                let length = entry.size();
                if length > EXPANDED_LIMIT {
                    return Err(io::Error::from(io::ErrorKind::FileTooLarge).into());
                }
                let (actual, count) = self.rows(entry, plan, file, received_ms)?;
                ensure!(
                    actual == length && entries.next().is_none(),
                    "Unexpected TAR contents"
                );
                count
            };
            // TAR ends at a zero block. Read through gzip's CRC and trailer.
            let mut trailing = archive.into_inner();
            let mut buffer = [0u8; CHUNK];
            while trailing.read(&mut buffer)? > 0 {
                self.checkpoint()?;
            }
            ensure!(trailing.limit() > 0, "Expanded archive exceeds limit");
            Ok(count)
        } else {
            ensure!(file.url.ends_with(".gz"), "Unsupported archive format");
            let (_, count) = self.rows(MultiGzDecoder::new(input), plan, file, received_ms)?;
            Ok(count)
        }
    }
}

pub(super) async fn start(
    app: App,
    revoked: CancellationToken,
    client: Client,
    plan: Plan,
    slot: Permit,
    join: Join,
) -> Result<Body, ApiError> {
    let (tx, mut rx) = mpsc::channel(2);
    let control = Control {
        queue: app.history.clone(),
        stop: app.stop.clone(),
        revoked,
        // A failed prefetch can stop the converter without masking the
        // actual error as an explicit cancellation of the job.
        cancel: slot.job.cancel.child_token(),
        job: slot.job.clone(),
        tx,
    };
    // Unblock a worker waiting on critical recorder pressure even if the
    // reader disconnects before the first output frame.
    let observer = control.clone();
    tokio::spawn(async move {
        observer.cancelled().await;
        observer.cancel.cancel();
    });
    let worker = tokio::task::spawn_blocking(move || {
        let _done = control.cancel.clone().drop_guard();
        let output = Output::new(control);
        let result = output.run(app, client, plan, join);
        drop(slot);
        result
    });
    // Wait for the first verified data or an actionable HTTP error. After
    // headers, propagate failures as a broken body, never a short success.
    let Some(first) = rx.recv().await else {
        worker.await.map_err(anyhow::Error::from)??;
        return Err(ApiError::new(StatusCode::BAD_GATEWAY, "No archive data"));
    };
    let chunks = stream::try_unfold(
        (Some(first), rx, worker),
        |(first, mut rx, worker)| async move {
            let next = match first {
                Some(bytes) => Some(bytes),
                None => rx.recv().await,
            };
            if let Some(bytes) = next {
                return Ok::<_, io::Error>(Some((bytes, (None, rx, worker))));
            }
            worker.await?.map_err(super::jobs::stream_error)?;
            Ok(None)
        },
    );
    Ok(Body::from_stream(chunks))
}

#[tokio::test]
async fn stalled_direct_output_yields_and_reenters_the_scheduler_in_order() -> Result<()> {
    use crate::exchange::archives::{Priority, Request};
    use crate::model::now_ms;
    use tokio::time::timeout;

    let source = Bytes::from_static(include_bytes!("../../../tests/data/futures-trades.json"));
    let request: Request = serde_json::from_value(serde_json::json!({
        "exchange":"binance", "market":"futures", "feed":"trades", "symbol":"SOLUSDT",
        "source":"archive", "from_ms":1746403200000u64, "to_ms":1746489600000u64,
        "priority":"low"
    }))?;
    let mut plan = request.plan(now_ms())?;
    let queue = Queue::configured()?;
    let stream = queue.submit(&plan, true).unwrap();
    stream.job.wait_turn().await;
    plan.request.priority = Priority::High;
    let urgent = queue.submit(&plan, false).unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    tx.send(source.slice(..64)).await?;
    let control = Control {
        queue,
        job: stream.job.clone(),
        stop: CancellationToken::new(),
        revoked: CancellationToken::new(),
        cancel: stream.job.cancel.child_token(),
        tx,
    };
    let rest = source.slice(64..);
    let worker = tokio::spawn(async move { control.send(rest, false).await });
    let limit = Duration::from_secs(3);
    timeout(limit, urgent.job.wait_turn()).await?;
    assert_eq!(stream.view().unwrap()["waiting_for_reader"], true);
    assert_eq!(urgent.view().unwrap()["state"], "running");
    assert_eq!(rx.recv().await.unwrap(), source.slice(..64));
    assert_eq!(
        timeout(limit, rx.recv()).await?.unwrap(),
        source.slice(64..)
    );
    assert_eq!(stream.view().unwrap()["state"], "queued");
    assert!(!worker.is_finished());
    drop(urgent);
    timeout(limit, worker).await???;
    assert_eq!(stream.view().unwrap()["state"], "running");
    assert!(stream.view().unwrap().get("waiting_for_reader").is_none());
    Ok(())
}
