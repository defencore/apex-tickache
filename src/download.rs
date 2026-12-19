//! Serve only published archives. Concatenating gzip members keeps bulk downloads
//! byte-for-byte identical to their individual files, without re-compressing.
use crate::{
    api::ApiError,
    model::{Observation, Record, Snapshot, Trade},
    storage::{MAX_ROW, archive_path},
};
use axum::{
    Json,
    body::Body,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use flate2::read::GzDecoder;
use futures_util::{StreamExt, stream};
use serde::Serialize;
use std::{
    io::{self, BufRead, BufReader, Read},
    path::{Path, PathBuf},
};
use tokio::{
    fs::File,
    sync::{Semaphore, SemaphorePermit},
};
use tokio_util::io::ReaderStream;

static TRANSFERS: Semaphore = Semaphore::const_new(8);
const CHUNK: usize = 64 * 1024;

fn permit() -> Result<SemaphorePermit<'static>, ApiError> {
    TRANSFERS.try_acquire().map_err(|_| {
        ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many simultaneous downloads",
        )
    })
}

fn read_error(err: io::Error) -> ApiError {
    if err.kind() == io::ErrorKind::NotFound {
        ApiError::new(
            StatusCode::GONE,
            "Snapshot expired, changed or was cleared. Refresh the snapshot list.",
        )
    } else {
        anyhow::Error::from(err).into()
    }
}

async fn open_member(
    dir: &Path,
    snapshot: &Snapshot,
) -> io::Result<ReaderStream<tokio::io::Take<File>>> {
    let file = File::open(archive_path(dir, snapshot)).await?;
    let length = file.metadata().await?.len();
    if !snapshot.valid_archive_size(length) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Snapshot size mismatch",
        ));
    }
    // Limit the stream to the authenticated gzip prefix even on a packed file.
    Ok(ReaderStream::with_capacity(
        tokio::io::AsyncReadExt::take(file, snapshot.bytes),
        CHUNK,
    ))
}

struct Download {
    dir: PathBuf,
    next: std::vec::IntoIter<Snapshot>,
    reader: ReaderStream<tokio::io::Take<File>>,
    remaining: u64,
    // A slow or disconnected client must occupy a slot until EOF or body drop.
    _permit: SemaphorePermit<'static>,
}

pub async fn archive(
    dir: PathBuf,
    id: String,
    snapshots: Vec<Snapshot>,
) -> Result<Response, ApiError> {
    let permit = permit()?;
    let length = snapshots
        .iter()
        .try_fold(0_u64, |sum, s| sum.checked_add(s.bytes))
        .ok_or_else(|| anyhow::anyhow!("Snapshot size overflow"))?;
    let mut next = snapshots.into_iter();
    let first = next
        .next()
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "No snapshots in range"))?;
    let id = id.replace(
        |c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_',
        "_",
    );
    let mut filename = format!("{id}-{}", first.start_ms);
    if let Some(last) = next.as_slice().last() {
        filename.push_str(&format!("-{}", last.end_ms));
    }

    // Open the first member before committing successful response headers.
    let reader = open_member(&dir, &first).await.map_err(read_error)?;
    let download = Download {
        dir,
        next,
        reader,
        remaining: first.bytes,
        _permit: permit,
    };
    let chunks = stream::try_unfold(download, |mut state| async move {
        loop {
            if let Some(chunk) = state.reader.next().await {
                let chunk = chunk?;
                state.remaining =
                    state
                        .remaining
                        .checked_sub(chunk.len() as u64)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "Snapshot grew during download",
                            )
                        })?;
                return Ok::<_, io::Error>(Some((chunk, state)));
            }
            if state.remaining != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Incomplete snapshot",
                ));
            }
            let Some(next) = state.next.next() else {
                return Ok(None);
            };
            // Never skip members if retention or a cache clear races a bulk
            // download. A body error and Content-Length make truncation visible.
            state.reader = open_member(&state.dir, &next).await?;
            state.remaining = next.bytes;
        }
    });
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/gzip")
        .header(header::CONTENT_LENGTH, length)
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{filename}.jsonl.gz\""),
        )
        .body(Body::from_stream(chunks))
        .map_err(anyhow::Error::from)?)
}

#[derive(Serialize)]
struct Preview {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    trades: Vec<Trade>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    records: Vec<Observation>,
}

fn read_preview(path: PathBuf) -> io::Result<Preview> {
    // Cap both sides of the decoder, including malformed or unterminated lines.
    let compressed = std::fs::File::open(path)?.take(2 << 20);
    let mut reader = BufReader::new(GzDecoder::new(compressed));
    let mut trades = Vec::new();
    let mut records = Vec::new();
    let mut line = Vec::with_capacity(256);
    for _ in 0..10 {
        line.clear();
        let n = reader
            .by_ref()
            .take(MAX_ROW as u64 + 1)
            .read_until(b'\n', &mut line)?;
        if n == 0 && (!trades.is_empty() || !records.is_empty()) {
            break;
        }
        if n > MAX_ROW || !line.ends_with(b"\n") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid snapshot row",
            ));
        }
        match serde_json::from_slice(&line)? {
            Record::Trade(t) if records.is_empty() => trades.push(t),
            Record::Observation(o) if trades.is_empty() => records.push(o),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Mixed snapshot schemas",
                ));
            }
        }
    }
    Ok(Preview { trades, records })
}

pub async fn preview(dir: PathBuf, snapshot: Snapshot) -> Result<Response, ApiError> {
    let permit = permit()?;
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        read_preview(archive_path(&dir, &snapshot))
    })
    .await
    .map_err(anyhow::Error::from)?
    .map_err(read_error)?;
    Ok(Json(result).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::snapshot_path;
    use crate::{
        exchange::recorded_trades,
        model::{Feed, Market, Subscription},
        storage::Store,
    };
    use axum::body::to_bytes;
    use flate2::read::MultiGzDecoder;

    // Publish two real windows through the same writer used by the service.
    fn publish(dir: &Path) -> anyhow::Result<(String, Vec<Snapshot>, Vec<Trade>)> {
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let mut rows = recorded_trades();
        let next = rows.partition_point(|row| row.received_ms == rows[0].received_ms);
        rows.truncate(next + 1);
        let mut store = Store::open(
            dir,
            &config,
            rows[0].received_ms,
            crate::model::IdPolicy::Sequential,
        )?;
        for row in &rows {
            assert!(store.append(row)?);
        }
        store.tick(rows[next].received_ms + config.interval_ms())?;
        assert_eq!(store.snapshots().len(), 2);
        Ok((config.id(), store.snapshots().to_vec(), rows))
    }

    #[tokio::test]
    async fn multi_member_stream_is_ordered_and_preview_is_bounded() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let (id, snapshots, rows) = publish(dir).unwrap();
        let first = snapshot_path(dir, snapshots[0].start_ms);
        let second = snapshot_path(dir, snapshots[1].start_ms);
        let length = snapshots.iter().map(|s| s.bytes).sum::<u64>();
        let response = archive(dir.into(), id, snapshots).await.unwrap();
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            length.to_string()
        );
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/gzip");
        assert!(!response.headers().contains_key(header::CONTENT_ENCODING));
        let bytes = to_bytes(response.into_body(), CHUNK).await.unwrap();
        assert_eq!(bytes.len() as u64, length);
        let mut text = String::new();
        MultiGzDecoder::new(&bytes[..])
            .read_to_string(&mut text)
            .unwrap();
        let extracted: Vec<Trade> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            serde_json::to_value(extracted).unwrap(),
            serde_json::to_value(&rows).unwrap()
        );
        let short = read_preview(first).unwrap();
        assert_eq!(short.trades.len(), 10);
        assert_eq!(short.trades[9].id, rows[9].id);
        let tail = read_preview(second).unwrap();
        assert_eq!(tail.trades.len(), 1);
        assert_eq!(tail.trades[0].id, rows.last().unwrap().id);
    }

    #[tokio::test]
    async fn concurrent_pruning_cannot_produce_silent_success() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let (id, snapshots, _) = publish(dir).unwrap();
        let last = snapshot_path(dir, snapshots[1].start_ms);
        let response = archive(dir.into(), id, snapshots).await.unwrap();
        std::fs::remove_file(last).unwrap();
        assert!(to_bytes(response.into_body(), CHUNK).await.is_err());
    }
}
