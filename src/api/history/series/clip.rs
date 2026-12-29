//! Select an interval inside a verified, normalized part. Keep original JSON
//! bytes, including decimal strings, integer IDs and source retrieval times.
use super::{ApiError, App, Request, jobs, queue, storage::Receipt};
use crate::{
    model::{Feed, candle_ms},
    storage::MAX_ROW,
};
use axum::http::StatusCode;
use flate2::{Compression, bufread::MultiGzDecoder, write::GzEncoder};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{BufRead, BufReader, Read, Seek, Write},
    sync::atomic::Ordering::Relaxed,
};

const CHUNK: usize = 64 << 10;

// The original encoder validated the rows and the caller checked SHA-256.
// Read only the selection fields to avoid allocating every price and ID.
#[derive(Deserialize)]
struct Trade {
    trade_ms: u64,
}

#[derive(Deserialize)]
struct Candle<'a> {
    source_ms: u64,
    open_ms: u64,
    interval: &'a str,
    closed: bool,
}

fn invalid() -> ApiError {
    ApiError::new(StatusCode::CONFLICT, "Invalid saved History records.")
}

pub(super) fn write(
    app: &App,
    job: &queue::Job,
    mut input: File,
    mut output: File,
    request: &Request,
    version: u8,
) -> Result<Receipt, ApiError> {
    let range = request.window();
    let candle = match (request.feed, version) {
        (Feed::Kline, 2) => {
            let interval = request.kline_interval.as_deref().ok_or_else(invalid)?;
            Some((interval, candle_ms(interval)?))
        }
        (Feed::Trades | Feed::AggTrades, 1) => None,
        _ => return Err(invalid()),
    };
    input.rewind().map_err(|_| invalid())?;
    let decoder = MultiGzDecoder::new(BufReader::with_capacity(CHUNK, input));
    let mut reader = BufReader::with_capacity(CHUNK, decoder);
    let mut line = Vec::with_capacity(512);
    let mut selected = Vec::with_capacity(CHUNK);
    let mut gzip = GzEncoder::new(Vec::with_capacity(CHUNK), Compression::fast());
    let mut digest = Sha256::new();
    let mut cpu = job.cpu_budget_with_cancel(job.cancel.clone());
    let mut previous = None;
    let (mut bytes, mut rows) = (0u64, 0u64);
    loop {
        cpu.pace();
        if job.cancel.is_cancelled() {
            return Err(queue::cancelled());
        }
        let mut scanned = 0;
        let mut count = 0;
        while scanned < CHUNK {
            line.clear();
            let n = reader
                .by_ref()
                .take(MAX_ROW as u64 + 1)
                .read_until(b'\n', &mut line)
                .map_err(|_| invalid())?;
            if n == 0 {
                break;
            }
            if n > MAX_ROW || !line.ends_with(b"\n") {
                return Err(invalid());
            }
            scanned += n;
            let stamp = if let Some((interval, step)) = candle {
                let bar: Candle<'_> = serde_json::from_slice(&line).map_err(|_| invalid())?;
                if !bar.closed
                    || bar.interval != interval
                    || bar.source_ms != bar.open_ms
                    || !bar.open_ms.is_multiple_of(step)
                    || previous.is_some_and(|ms| ms >= bar.open_ms)
                {
                    return Err(invalid());
                }
                previous = Some(bar.open_ms);
                bar.open_ms
            } else {
                serde_json::from_slice::<Trade>(&line)
                    .map_err(|_| invalid())?
                    .trade_ms
            };
            if range.contains(&stamp) {
                selected.extend_from_slice(&line);
                count += 1;
            }
        }
        let done = scanned < CHUNK;
        if count > 0 {
            gzip.write_all(&selected).map_err(|_| jobs::space())?;
            selected.clear();
            job.add_rows(count);
            rows += count;
        }
        if done {
            if rows == 0 {
                return Err(ApiError::new(
                    StatusCode::NOT_FOUND,
                    "No saved records in the requested interval.",
                ));
            }
            gzip.try_finish().map_err(|_| jobs::space())?;
        }
        let compressed = gzip.get_mut();
        if !compressed.is_empty() && (done || compressed.len() >= CHUNK) {
            let n = compressed.len() as u64;
            let _claim = job.claim_write(app, n).ok_or_else(jobs::space)?;
            output.write_all(compressed).map_err(|_| jobs::space())?;
            digest.update(&*compressed);
            compressed.clear();
            bytes += n;
            job.add_output(n);
        }
        if done {
            break;
        }
    }
    if let Some((_, step)) = candle {
        let slots = range.end.div_ceil(step) - range.start.div_ceil(step);
        job.missing_bars
            .store(slots.checked_sub(rows).ok_or_else(invalid)?, Relaxed);
    }
    output.sync_all().map_err(|_| jobs::space())?;
    Ok(Receipt::new(
        range,
        bytes,
        job.summary(),
        digest.finalize().into(),
        version,
    ))
}
