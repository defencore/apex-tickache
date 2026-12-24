//! Serve only published archives. Concatenating gzip members keeps bulk downloads
//! byte-for-byte identical to their individual files, without re-compressing.
use crate::{
    api::{ApiError, leased_stream},
    model::{ArchiveMember, MemberDigest, Observation, Record, Snapshot, Trade},
    storage::MAX_ROW,
};
use axum::{
    Json,
    body::{Body, Bytes},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use flate2::read::GzDecoder;
use futures_util::stream;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_util::sync::CancellationToken;

static TRANSFERS: Semaphore = Semaphore::const_new(8);
const CHUNK: usize = 64 * 1024;
const MEMBERS_PER_CHUNK: usize = 16;
const STALL: Duration = Duration::from_secs(60);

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

fn open_member(dir: &Path, member: ArchiveMember) -> io::Result<File> {
    if matches!(member.digest, MemberDigest::Invalid) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid snapshot SHA-256",
        ));
    }
    let file = File::open(member.path(dir))?;
    let info = file.metadata()?;
    if !info.is_file() || !member.valid_archive_size(info.len()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Snapshot size mismatch",
        ));
    }
    Ok(file)
}

struct Download {
    dir: PathBuf,
    next: std::vec::IntoIter<ArchiveMember>,
    file: File,
    remaining: u64,
    digest: MemberDigest,
    hash: Sha256,
    // Keep the slot even if the client disconnects during a blocking read.
    _permit: SemaphorePermit<'static>,
}

impl Download {
    fn advance(&mut self) -> io::Result<()> {
        let next = self.next.next().ok_or(io::ErrorKind::UnexpectedEof)?;
        self.file = open_member(&self.dir, next)?;
        self.remaining = next.bytes;
        self.digest = next.digest;
        Ok(())
    }

    // One blocking job per requested HTTP chunk. Bound both bytes and opens
    // so cold, fragmented ranges cannot monopolize the blocking pool.
    fn read_chunk(&mut self) -> io::Result<Bytes> {
        if self.remaining == 0 {
            self.advance()?;
        }
        let mut size = self.remaining;
        if size < CHUNK as u64 {
            for member in self.next.as_slice().iter().take(MEMBERS_PER_CHUNK - 1) {
                size = size.saturating_add(member.bytes);
                if size >= CHUNK as u64 {
                    break;
                }
            }
        }
        // Read directly into the outgoing allocation. A packed snapshot can
        // have a private index immediately after its public gzip prefix.
        let mut bytes = vec![0; size.min(CHUNK as u64) as usize];
        let mut dst = bytes.as_mut_slice();
        while !dst.is_empty() {
            if self.remaining == 0 {
                self.advance()?;
            }
            let n = self.remaining.min(dst.len() as u64) as usize;
            self.file.read_exact(&mut dst[..n])?;
            self.remaining -= n as u64;
            // A chunk can span several windows. Verify every complete
            // member before handing any of its final bytes to the client.
            if let MemberDigest::Expected(expected) = self.digest {
                self.hash.update(&dst[..n]);
                if self.remaining == 0 && self.hash.finalize_reset()[..] != expected {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Snapshot SHA-256 mismatch",
                    ));
                }
            }
            dst = &mut dst[n..];
        }
        Ok(Bytes::from(bytes))
    }
}

/// One UTC calendar date, only for a range from midnight to midnight.
pub(crate) fn utc_day(start: u64, end: u64) -> Option<chrono::NaiveDate> {
    const DAY_MS: u64 = 86_400_000;
    if !start.is_multiple_of(DAY_MS) || end.checked_sub(start)? != DAY_MS {
        return None;
    }
    chrono::DateTime::from_timestamp_millis(i64::try_from(start).ok()?).map(|t| t.date_naive())
}

pub async fn archive(
    dir: PathBuf,
    id: String,
    snapshots: Vec<ArchiveMember>,
    stop: CancellationToken,
    revoked: CancellationToken,
) -> Result<Response, ApiError> {
    ArchivePlan::prepare(snapshots.into_iter())?
        .serve(dir, id, stop, revoked)
        .await
}

/// Retain a transfer slot from the first member projection to the final
/// read. A saturated recorder rejects the request before allocating a list.
pub(crate) struct ArchivePlan {
    permit: SemaphorePermit<'static>,
    length: u64,
    members: Vec<ArchiveMember>,
}

impl ArchivePlan {
    pub(crate) fn prepare(members: impl Iterator<Item = ArchiveMember>) -> Result<Self, ApiError> {
        let permit = permit()?;
        let mut length = 0_u64;
        let members = members
            .map(|member| {
                length = length
                    .checked_add(member.bytes)
                    .ok_or_else(|| anyhow::anyhow!("Snapshot size overflow"))?;
                Ok::<_, anyhow::Error>(member)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            permit,
            length,
            members,
        })
    }

    pub(crate) async fn serve(
        self,
        dir: PathBuf,
        id: String,
        stop: CancellationToken,
        revoked: CancellationToken,
    ) -> Result<Response, ApiError> {
        let Self {
            permit,
            length,
            members,
        } = self;
        let mut next = members.into_iter();
        let first = next
            .next()
            .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "No snapshots in range"))?;
        let id = id.replace(
            |c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_',
            "_",
        );
        // Match the member itself. A range of shorter windows can also add up
        // to a UTC day without being a single daily Kline archive.
        let filename = if let Some(last) = next.as_slice().last() {
            format!("{id}-{}-{}.jsonl.gz", first.start_ms, last.end_ms)
        } else if id.contains("-kline-")
            && let Some(date) = utc_day(first.start_ms, first.end_ms)
        {
            format!("{date}-{id}.ndjson.gz")
        } else {
            format!("{id}-{}.jsonl.gz", first.start_ms)
        };

        // Open and stat the first member together before committing successful
        // headers. The body drives every read, including the first one.
        let download = tokio::task::spawn_blocking(move || {
            let file = open_member(&dir, first)?;
            Ok::<_, io::Error>(Download {
                dir,
                next,
                file,
                remaining: first.bytes,
                digest: first.digest,
                hash: Sha256::new(),
                _permit: permit,
            })
        })
        .await
        .map_err(anyhow::Error::from)?
        .map_err(read_error)?;
        let chunks = stream::try_unfold(download, |mut state| async move {
            if state.remaining == 0 && state.next.len() == 0 {
                return Ok::<_, io::Error>(None);
            }
            // Fail the body if retention or a cache clear removes a member.
            // Content-Length makes a truncated transfer observable to the client.
            tokio::task::spawn_blocking(move || {
                let chunk = state.read_chunk()?;
                Ok(Some((chunk, state)))
            })
            .await?
        });
        let body = leased_stream(
            chunks,
            stop,
            revoked,
            STALL,
            Some(Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "Snapshot transfer interrupted",
            ))),
        );
        Ok(Response::builder()
            .header(header::CONTENT_TYPE, "application/gzip")
            .header(header::CONTENT_LENGTH, length)
            .header(
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            )
            .body(Body::from_stream(body))
            .map_err(anyhow::Error::from)?)
    }
}

#[derive(Serialize)]
struct Preview {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    trades: Vec<Trade>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    records: Vec<Observation>,
}

fn read_preview(dir: &Path, member: ArchiveMember) -> io::Result<Preview> {
    // Cap both sides of the decoder, including malformed or unterminated lines.
    let compressed = open_member(dir, member)?.take(member.bytes.min(2 << 20));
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

pub async fn preview(
    dir: PathBuf,
    snapshot: Snapshot,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let permit = permit()?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        // Metadata-only repairs must invalidate the details shown beside the rows.
        // This bounded preview cannot verify the digest of the entire archive.
        let tag = format!(r#""{}""#, snapshot.revision());
        if !crate::api::matches_revision(&headers, Some(&tag)) {
            return Err(ApiError::new(
                StatusCode::PRECONDITION_FAILED,
                "Snapshot revision does not match. Refresh the snapshot list.",
            ));
        }
        let rows = read_preview(&dir, snapshot.member()).map_err(read_error)?;
        Ok(([(header::ETAG, tag)], Json(rows)).into_response())
    })
    .await
    .map_err(anyhow::Error::from)?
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
            kline_interval: None,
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
    async fn daily_kline_filename_uses_utc_receipt_date() -> anyhow::Result<()> {
        let schemas: serde_json::Value = serde_json::from_str(include_str!("../web/schemas.json"))?;
        let sample = &schemas["binance"]["futures.kline"]["example"];
        let row: Record = serde_json::from_str(sample["row"].as_str().unwrap())?;
        let receipt = row.received_ms();
        let date = chrono::DateTime::from_timestamp_millis(receipt as i64)
            .unwrap()
            .date_naive();
        for interval_minutes in [1, 1440] {
            let config = Subscription {
                exchange: "binance".into(),
                market: Market::Futures,
                symbol: sample["symbol"].as_str().unwrap().into(),
                feed: Feed::Kline,
                kline_interval: Some("1m".into()),
                interval_minutes,
                retention_hours: 48,
                depth: None,
                update_ms: None,
            };
            let root = tempfile::tempdir()?;
            let mut store = Store::open(
                root.path(),
                &config,
                receipt,
                crate::model::IdPolicy::Observation,
            )?;
            assert!(store.append_record(&row)?);
            store.tick(receipt + config.interval_ms())?;
            let member = store.snapshots()[0].member();
            let id = config.id();
            let expected = if interval_minutes == 1440 {
                format!("{date}-{id}.ndjson.gz")
            } else {
                format!("{id}-{}.jsonl.gz", member.start_ms)
            };
            let response = archive(
                root.path().into(),
                id,
                vec![member],
                CancellationToken::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
            assert_eq!(
                response.headers()[header::CONTENT_DISPOSITION],
                format!("attachment; filename=\"{expected}\"")
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn multi_member_stream_is_ordered_and_preview_is_bounded() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let (id, snapshots, rows) = publish(dir).unwrap();
        let length = snapshots.iter().map(|s| s.bytes).sum::<u64>();
        let response = archive(
            dir.into(),
            id,
            snapshots.iter().map(Snapshot::member).collect(),
            CancellationToken::new(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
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
        let short = read_preview(dir, snapshots[0].member()).unwrap();
        assert_eq!(short.trades.len(), 10);
        assert_eq!(short.trades[9].id, rows[9].id);
        let tail = read_preview(dir, snapshots[1].member()).unwrap();
        assert_eq!(tail.trades.len(), 1);
        assert_eq!(tail.trades[0].id, rows.last().unwrap().id);
    }

    #[tokio::test]
    async fn preview_pins_metadata_even_when_gzip_bytes_are_unchanged() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let (_, mut snapshots, _) = publish(dir).unwrap();
        let mut snapshot = snapshots.remove(0);
        let mut headers = HeaderMap::new();
        let tag = format!(r#""{}""#, snapshot.revision());
        headers.insert(header::IF_MATCH, tag.parse().unwrap());
        let response = preview(dir.into(), snapshot.clone(), headers.clone())
            .await
            .unwrap();
        assert_eq!(response.headers()[header::ETAG], tag);
        snapshot.partial = !snapshot.partial;
        let err = preview(dir.into(), snapshot, headers).await.unwrap_err();
        assert_eq!(
            err.into_response().status(),
            StatusCode::PRECONDITION_FAILED
        );
    }

    #[tokio::test]
    async fn same_size_corruption_fails_single_or_later_members() -> anyhow::Result<()> {
        for index in [0, 1] {
            let root = tempfile::tempdir()?;
            let (id, snapshots, _) = publish(root.path())?;
            let response = archive(
                root.path().into(),
                id,
                snapshots[..=index].iter().map(Snapshot::member).collect(),
                CancellationToken::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let path = snapshots[index].member().path(root.path());
            let mut bytes = std::fs::read(&path)?;
            bytes[12] ^= 1;
            std::fs::write(path, bytes)?;
            // The short members share one HTTP chunk. A digest mismatch on
            // either member must prevent that whole chunk from being sent.
            use futures_util::StreamExt;
            let mut body = response.into_body().into_data_stream();
            assert!(body.next().await.unwrap().is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn downloads_discard_unpolled_files_on_revocation_and_shutdown() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let (id, snapshots, _) = publish(root.path())?;
        for rotate in [false, true] {
            let revoked = CancellationToken::new();
            let stop = CancellationToken::new();
            let response = archive(
                root.path().into(),
                id.clone(),
                snapshots.iter().map(Snapshot::member).collect(),
                stop.clone(),
                revoked.clone(),
            )
            .await
            .unwrap();
            if rotate {
                revoked.cancel()
            } else {
                stop.cancel()
            }
            assert!(to_bytes(response.into_body(), CHUNK).await.is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn truncation_after_open_still_fails_the_body() {
        let root = tempfile::tempdir().unwrap();
        let (id, snapshots, _) = publish(root.path()).unwrap();
        let first = snapshots[0].member();
        let response = archive(
            root.path().into(),
            id,
            vec![first],
            CancellationToken::new(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(first.path(root.path()))
            .unwrap();
        file.set_len(first.bytes - 1).unwrap();
        assert!(to_bytes(response.into_body(), CHUNK).await.is_err());
    }

    #[tokio::test]
    async fn concurrent_pruning_cannot_produce_silent_success() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let (id, snapshots, _) = publish(dir).unwrap();
        let last = snapshot_path(dir, snapshots[1].start_ms);
        let response = archive(
            dir.into(),
            id,
            snapshots.iter().map(Snapshot::member).collect(),
            CancellationToken::new(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        std::fs::remove_file(last).unwrap();
        assert!(to_bytes(response.into_body(), CHUNK).await.is_err());
    }
}
