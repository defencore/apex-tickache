//! Source files stay on disk. Compress only the requested records and
//! backpressure the converter when the caller cannot consume data quickly.
mod input;
mod limits;
#[cfg(unix)]
mod worker;

pub(crate) use input::Cache as RawCache;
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
    queue::{Conversion, CpuBudget, Job, Permit, Reservation},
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

const CHUNK: usize = 64 << 10;
const EXPANDED_LIMIT: u64 = 4 << 30;
const MAX_LINE: u64 = 256 << 10;
const STALL: Duration = Duration::from_secs(60);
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
    stop: CancellationToken,
    revoked: CancellationToken,
    cancel: CancellationToken,
    tx: mpsc::Sender<Bytes>,
}

impl Control {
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
    encoder: Encoder,
    buffer: Vec<u8>,
    rows: u64,
    reported: u64,
}

impl Output {
    fn new(control: Control) -> Self {
        let (encoder, buffer) = Encoder::start();
        Self {
            cpu: control.job.cpu_budget_with_cancel(control.cancel.clone()),
            control,
            encoder,
            buffer,
            rows: 0,
            reported: 0,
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
            self.control.job.add_output(chunk.len() as u64);
            Handle::current().block_on(async {
                tokio::select! {
                    biased;
                    _ = self.control.cancelled() => anyhow::bail!("History export cancelled"),
                    result = tokio::time::timeout(STALL, self.control.tx.send(chunk)) => result??,
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    fn convert(&mut self, mut staged: Staged, plan: &Plan) -> Result<u64, ApiError> {
        // Do not charge download time to the conversion budget.
        self.cpu = self
            .control
            .job
            .cpu_budget_with_cancel(self.control.cancel.clone());
        let count = self
            .convert_file(&mut staged, plan)
            .map_err(|err| self.control.invalid(&staged.file, err))?;
        staged.verified(count);
        self.control.job.converted();
        Ok(count)
    }

    fn convert_file(&mut self, staged: &mut Staged, plan: &Plan) -> Result<u64> {
        #[cfg(unix)]
        if matches!(self.encoder, Encoder::Isolated(_)) {
            return worker::convert(self, staged, plan);
        }
        self.decode(&mut staged.raw, plan, &staged.file, staged.received_ms)
    }

    fn run(mut self, app: App, client: Client, plan: Plan) -> Result<(), ApiError> {
        input::run(&app, &client, &plan, &mut self)?;
        if self.rows == 0 {
            return Err(ApiError::new(StatusCode::NOT_FOUND, NO_ROWS));
        }
        self.flush(true).map_err(ApiError::from)
    }
}

impl Sink for Output {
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
                stamp >= file.start_ms - 3_600_000 && stamp < file.end_ms + 3_600_000,
                "Unexpected archive date"
            );
            if !(file.start_ms..file.end_ms).contains(&stamp) {
                self.spill();
            }
            if q.window().contains(&stamp) {
                row.validate_history(q.feed)?;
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
) -> Result<Body, ApiError> {
    let (tx, mut rx) = mpsc::channel(2);
    let control = Control {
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
        let result = output.run(app, client, plan);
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
            worker.await?.map_err(|e| io::Error::other(e.1))?;
            Ok(None)
        },
    );
    Ok(Body::from_stream(chunks))
}
