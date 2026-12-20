//! Direct exports and prepared files share a single paced output stream.
//! Apply backpressure before reading from disk or requesting more gzip bytes.
use super::queue::{Artifact, Member};
use super::{ApiError, App, attachment, queue::Permit};
use anyhow::{Context, ensure};
use axum::{
    Extension,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{StatusCode, header},
    response::Response,
};
use futures_util::{StreamExt, stream};
use sha2::{Digest, Sha256};
use std::{env, fs::File, io, sync::Arc};
use tokio::{
    sync::{Mutex, Semaphore, mpsc},
    time::{Duration, Instant, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;

const CHUNK: usize = 64 << 10;
const MIN_RATE: u64 = 16 << 10;
const STALL: Duration = Duration::from_secs(60);

pub(crate) struct Delivery {
    bps: u64,
    next: Mutex<Instant>,
    readers: Arc<Semaphore>,
}

impl Delivery {
    pub(crate) fn configured() -> anyhow::Result<Arc<Self>> {
        let bps = match env::var("TICKACHE_HISTORY_OUTPUT_BPS") {
            Ok(value) => value
                .parse()
                .context("Invalid TICKACHE_HISTORY_OUTPUT_BPS")?,
            Err(env::VarError::NotPresent) => 8 << 20,
            Err(err) => return Err(err.into()),
        };
        ensure!(
            bps >= MIN_RATE,
            "TICKACHE_HISTORY_OUTPUT_BPS must be at least {MIN_RATE}"
        );
        Ok(Arc::new(Self::new(bps)))
    }

    fn new(bps: u64) -> Self {
        Self {
            bps,
            next: Mutex::new(Instant::now()),
            readers: Arc::new(Semaphore::new(2)),
        }
    }

    pub fn rate(&self, level: u8) -> u64 {
        match level {
            0 => self.bps,
            1 => self.bps / 2,
            2 => self.bps / 4,
            _ => (self.bps / 4).min(256 << 10),
        }
        .max(MIN_RATE)
    }

    async fn grant(&self, level: u8, remaining: usize) -> usize {
        // Tokio's FIFO mutex keeps concurrent readers fair. Charge at most
        // 50 ms per turn and only after waiting, so cancellation leaves no debt.
        let mut next = self.next.lock().await;
        if *next > Instant::now() {
            sleep_until(*next).await;
        }
        let rate = self.rate(level);
        let n = remaining.min((rate / 20).min(CHUNK as u64) as usize);
        // Allow timer jitter without accumulating credit during idle time.
        *next = (*next).max(Instant::now() - Duration::from_millis(2))
            + Duration::from_secs_f64(n as f64 / rate as f64);
        n
    }
}

fn cancelled() -> io::Error {
    io::Error::other("History download cancelled")
}

// The producer owns the execution lease until it hands off the final chunk.
// A stalled HTTP client can block neither the active worker nor the next job
// indefinitely. A producer failure must still surface as a broken HTTP body.
pub(super) fn direct(app: &App, revoked: CancellationToken, body: Body, slot: Permit) -> Body {
    let queue = app.history.clone();
    let stop = app.stop.clone();
    let (tx, rx) = mpsc::channel::<Bytes>(1);
    let worker = tokio::spawn(async move {
        let send = async {
            let mut stream = body.into_data_stream();
            while let Some(piece) = stream.next().await {
                let mut bytes = piece.map_err(io::Error::other)?;
                while !bytes.is_empty() {
                    let permit = timeout(STALL, tx.reserve())
                        .await
                        .map_err(|_| {
                            io::Error::new(io::ErrorKind::TimedOut, "History download stalled")
                        })?
                        .map_err(|_| cancelled())?;
                    let n = queue.delivery.grant(queue.pressure(), bytes.len()).await;
                    permit.send(bytes.split_to(n));
                }
            }
            Ok(())
        };
        let result = tokio::select! {
            biased;
            _ = stop.cancelled() => Err(cancelled()),
            _ = revoked.cancelled() => Err(cancelled()),
            _ = slot.job.cancel.cancelled() => Err(cancelled()),
            _ = tx.closed() => Err(cancelled()),
            result = send => result,
        };
        // Keep the entire permit alive, including the queue lease.
        drop(slot);
        result
    });
    Body::from_stream(stream::try_unfold(
        (rx, worker),
        |(mut rx, worker)| async move {
            if let Some(chunk) = rx.recv().await {
                return Ok::<_, io::Error>(Some((chunk, (rx, worker))));
            }
            worker.await??;
            Ok(None)
        },
    ))
}

#[cfg(unix)]
fn read_at(input: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    input.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
fn read_at(mut input: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    // File clones can share a seek cursor. Serialize only on the fallback
    // path, on blocking threads, for the duration of one bounded read.
    static CURSOR: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = CURSOR.lock().unwrap();
    input.seek(SeekFrom::Start(offset))?;
    input.read_exact(buf)
}

pub(crate) async fn download(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let file = app.history.artifact(&id)?;
    prepared(app, revoked, file)
}

pub(super) fn prepared(
    app: App,
    revoked: CancellationToken,
    file: Arc<Artifact>,
) -> Result<Response, ApiError> {
    let response = attachment(&file.filename).header(header::CONTENT_LENGTH, file.length);
    let end = file.length;
    serve(
        app,
        revoked,
        response,
        Slice {
            file,
            offset: 0,
            end,
            verify: None,
        },
    )
}

struct Slice {
    file: Arc<Artifact>,
    offset: u64,
    end: u64,
    verify: Option<(Sha256, [u8; 32])>,
}

impl Slice {
    fn member(hit: &Member) -> Self {
        let range = hit.range();
        Self {
            file: hit.artifact.clone(),
            offset: range.start,
            end: range.end,
            verify: Some((Sha256::new(), hit.digest())),
        }
    }

    async fn next(mut self, queue: &super::queue::Queue) -> io::Result<(Bytes, Self)> {
        let remaining = (self.end - self.offset).min(CHUNK as u64) as usize;
        let n = queue.delivery.grant(queue.pressure(), remaining).await;
        tokio::task::spawn_blocking(move || {
            let mut bytes = vec![0; n];
            read_at(&self.file.file, self.offset, &mut bytes)?;
            self.offset += n as u64;
            if let Some((hash, expected)) = self.verify.as_mut() {
                hash.update(&bytes);
                if self.offset == self.end && hash.finalize_reset()[..] != expected[..] {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Cached history member failed verification",
                    ));
                }
            }
            Ok((Bytes::from(bytes), self))
        })
        .await?
    }
}

pub(super) fn member_download(
    app: App,
    revoked: CancellationToken,
    hit: Member,
    filename: &str,
) -> Result<Response, ApiError> {
    let slice = Slice::member(&hit);
    let response = attachment(filename).header(header::CONTENT_LENGTH, slice.end - slice.offset);
    serve(app, revoked, response, slice)
}

// Copy from the exact same bounded, paced reader as direct downloads. Job
// cancellation is handled by prepare(). Critical pressure also pauses copies.
pub(super) fn member_body(
    queue: Arc<super::queue::Queue>,
    hit: &Member,
    job: Arc<super::queue::Job>,
) -> Body {
    Body::from_stream(stream::try_unfold(Slice::member(hit), move |slice| {
        let queue = queue.clone();
        let job = job.clone();
        async move {
            if slice.offset == slice.end {
                return Ok::<_, io::Error>(None);
            }
            job.wait_input().await;
            slice.next(&queue).await.map(Some)
        }
    }))
}

fn serve(
    app: App,
    revoked: CancellationToken,
    response: axum::http::response::Builder,
    slice: Slice,
) -> Result<Response, ApiError> {
    let queue = app.history;
    let permit = queue
        .delivery
        .readers
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "Prepared downloads are busy. Retry shortly.",
            )
        })?;
    let stream = stream::try_unfold((slice, permit), move |(slice, permit)| {
        let queue = queue.clone();
        let stop = app.stop.clone();
        let revoked = revoked.clone();
        async move {
            if slice.offset == slice.end {
                return Ok::<_, io::Error>(None);
            }
            let read = async move {
                let (bytes, next) = slice.next(&queue).await?;
                Ok(Some((bytes, (next, permit))))
            };
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(cancelled()),
                _ = revoked.cancelled() => Err(cancelled()),
                result = read => result,
            }
        }
    });
    Ok(response
        .body(Body::from_stream(stream))
        .map_err(anyhow::Error::from)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn output_bound_is_shared_and_cancellation_does_not_accumulate_debt() {
        let delivery = Delivery::new(8 << 20);
        assert_eq!(delivery.rate(0), 8 << 20);
        assert_eq!(delivery.rate(1), 4 << 20);
        assert_eq!(delivery.rate(2), 2 << 20);
        assert_eq!(delivery.rate(3), 256 << 10);
        let small = Delivery::new(MIN_RATE);
        assert_eq!(small.rate(3), MIN_RATE);
        assert_eq!(small.grant(0, CHUNK).await, (MIN_RATE / 20) as usize);
        let deadline = Instant::now() + STALL;
        *small.next.lock().await = deadline;
        assert!(
            timeout(Duration::from_millis(5), small.grant(3, 1))
                .await
                .is_err()
        );
        assert_eq!(*small.next.lock().await, deadline);
    }

    #[test]
    fn readers_can_interleave_without_corrupting_output() -> io::Result<()> {
        let input = File::open("tests/data/futures-trades.json")?;
        let expected = std::fs::read("tests/data/futures-trades.json")?;
        let mut bytes = [0; 64];
        for offset in [128, 0, 192, 64] {
            read_at(&input, offset, &mut bytes)?;
            assert_eq!(bytes, expected[offset as usize..][..bytes.len()]);
        }
        assert_eq!(
            read_at(&input, expected.len() as u64, &mut bytes)
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        Ok(())
    }
}
