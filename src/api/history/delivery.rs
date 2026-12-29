//! Direct exports and prepared files share a single paced output stream.
//! Apply backpressure before reading from disk or requesting more gzip bytes.
use super::queue::{Artifact, DigestBlock, Member, Policy};
use super::{ApiError, App, attachment, queue::Permit};
use axum::{
    Extension,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{StatusCode, header},
    response::Response,
};
use futures_util::{StreamExt, stream};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, fs::File, io, sync::Arc};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc},
    time::{Duration, Instant, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;

const CHUNK: usize = 64 << 10;
const MIN_RATE: u64 = 16 << 10;
const STALL: Duration = Duration::from_secs(60);

pub(crate) struct Delivery {
    policy: Arc<Policy>,
    next: Mutex<Instant>,
    readers: Arc<Semaphore>,
    direct: Arc<Semaphore>,
}

impl Delivery {
    pub(in crate::api::history) fn new(policy: Arc<Policy>) -> Self {
        Self {
            policy,
            next: Mutex::new(Instant::now()),
            readers: Arc::new(Semaphore::new(2)),
            // Limit parked converters and in-flight payloads independently
            // of prepared file downloads and the shared scratch budget.
            direct: Arc::new(Semaphore::new(2)),
        }
    }

    pub(super) fn direct_slot(&self) -> Result<OwnedSemaphorePermit, ApiError> {
        self.direct.clone().try_acquire_owned().map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "Direct downloads are busy. Retry shortly or queue an export.",
            )
        })
    }

    pub fn rate(&self, level: u8) -> u64 {
        Self::effective_rate(self.policy.get().output_bps, level)
    }

    pub(super) fn effective_rate(bps: u64, level: u8) -> u64 {
        match level {
            0 => bps,
            1 => bps / 2,
            2 => bps / 4,
            _ => (bps / 4).min(256 << 10),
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

async fn reserve(tx: &mpsc::Sender<Bytes>, stall: Duration) -> io::Result<mpsc::Permit<'_, Bytes>> {
    timeout(stall, tx.reserve())
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "History download stalled"))?
        .map_err(|_| cancelled())
}

// Enforce backpressure outside Body::poll_frame. A client that stops polling
// must still release its file, storage budget and reader permit on timeout.
fn pipe<F>(
    stop: CancellationToken,
    revoked: CancellationToken,
    send: impl FnOnce(mpsc::Sender<Bytes>) -> F,
) -> Body
where
    F: Future<Output = io::Result<()>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel::<Bytes>(1);
    let send = send(tx.clone());
    let auth = (stop.clone(), revoked.clone());
    let worker = tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = stop.cancelled() => Err(cancelled()),
            _ = revoked.cancelled() => Err(cancelled()),
            _ = tx.closed() => Err(cancelled()),
            result = send => result,
        }
    });
    Body::from_stream(stream::try_unfold(
        (rx, worker, auth),
        |(mut rx, worker, auth)| async move {
            if let Some(chunk) = rx.recv().await {
                // Revocation can race a chunk already buffered by the producer.
                if auth.0.is_cancelled() || auth.1.is_cancelled() {
                    return Err(cancelled());
                }
                return Ok(Some((chunk, (rx, worker, auth))));
            }
            worker.await??;
            Ok(None)
        },
    ))
}

pub(super) fn direct(
    queue: Arc<super::queue::Queue>,
    stop: CancellationToken,
    revoked: CancellationToken,
    body: Body,
    slot: Permit,
    transfer: OwnedSemaphorePermit,
) -> Body {
    let job = slot.job.clone();
    // An active converter holds its own execution permit until worker
    // teardown. Delivery only needs the transfer slot and storage budget.
    drop(slot);
    pipe(stop, revoked, move |tx| async move {
        let send = async {
            let mut stream = body.into_data_stream();
            while let Some(piece) = stream.next().await {
                let mut bytes = piece.map_err(io::Error::other)?;
                while !bytes.is_empty() {
                    let permit = reserve(&tx, STALL).await?;
                    let n = queue.delivery.grant(queue.pressure(), bytes.len()).await;
                    permit.send(bytes.split_to(n));
                }
            }
            Ok(())
        };
        let result = tokio::select! {
            biased;
            _ = job.cancel.cancelled() => Err(cancelled()),
            result = send => result,
        };
        drop((transfer, job));
        result
    })
}

#[cfg(unix)]
pub(super) fn read_at(input: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    input.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
pub(super) fn read_at(mut input: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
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
    let mut response = attachment(&file.filename).header(header::CONTENT_LENGTH, file.length);
    if let Some(coverage) = file.coverage {
        response = response.header("x-history-coverage", coverage);
    }
    response = response.header("x-history-rows", file.summary.rows);
    if let Some(missing) = file.summary.missing_bars {
        response = response.header("x-history-missing", missing);
    }
    response = super::public::pagination_headers(response, file.summary.pagination);
    serve(app, revoked, response, Slice::full(file))
}

enum Input {
    Ready(Arc<Artifact>),
    File(File),
}

pub(super) fn saved(
    app: App,
    revoked: CancellationToken,
    response: axum::http::response::Builder,
    file: File,
    block: DigestBlock,
) -> Result<Response, ApiError> {
    let slice = Slice {
        file: Input::File(file),
        offset: 0,
        end: block.end,
        hash: Sha256::new(),
        verify: VecDeque::from([block]),
    };
    serve(app, revoked, response, slice)
}

struct Slice {
    file: Input,
    offset: u64,
    end: u64,
    hash: Sha256,
    verify: VecDeque<DigestBlock>,
}

impl Slice {
    fn full(file: Arc<Artifact>) -> Self {
        Self {
            offset: 0,
            end: file.length,
            hash: Sha256::new(),
            verify: file.integrity.iter().copied().collect(),
            file: Input::Ready(file),
        }
    }

    fn member(hit: &Member) -> Self {
        let range = hit.range();
        Self {
            file: Input::Ready(hit.artifact.clone()),
            offset: range.start,
            end: range.end,
            hash: Sha256::new(),
            verify: VecDeque::from([DigestBlock {
                end: range.end,
                sha256: hit.digest(),
            }]),
        }
    }

    async fn next(mut self, queue: &Arc<super::queue::Queue>) -> io::Result<(Bytes, Self)> {
        // Never emit the last chunk of a block before checking its digest.
        // Legacy files can have no saved integrity information.
        let bound = self.verify.front().map_or(self.end, |block| block.end);
        let remaining = (bound - self.offset).min(CHUNK as u64) as usize;
        let n = queue.delivery.grant(queue.pressure(), remaining).await;
        let queue = queue.clone();
        tokio::task::spawn_blocking(move || {
            let mut bytes = vec![0; n];
            let input = match &self.file {
                Input::Ready(file) => &file.file,
                Input::File(file) => file,
            };
            if let Err(error) = read_at(input, self.offset, &mut bytes) {
                if error.kind() == io::ErrorKind::UnexpectedEof
                    && let Input::Ready(file) = &self.file
                {
                    queue.invalidate(file);
                }
                return Err(error);
            }
            self.offset += n as u64;
            if let Some(block) = self.verify.front() {
                self.hash.update(&bytes);
                if self.offset == block.end {
                    if self.hash.finalize_reset()[..] != block.sha256[..] {
                        if let Input::Ready(file) = &self.file {
                            queue.invalidate(file);
                        }
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "Cached history block failed verification",
                        ));
                    }
                    self.verify.pop_front();
                }
            }
            Ok((Bytes::from(bytes), self))
        })
        .await?
    }
}

// Reuse the paced disk reader and its blocking hash worker. The active
// queue lease pins the partial file. Only the lease owner may reset its
// checkpoint, so cancellation of an in-flight read never discards progress.
pub(super) async fn verify_checkpoint(
    queue: &Arc<super::queue::Queue>,
    slot: &Permit,
    file: &tokio::fs::File,
    length: u64,
) -> Result<(), ApiError> {
    let blocks = slot.job.digest_blocks(length);
    if blocks.is_empty() {
        return Err(super::jobs::corrupt_checkpoint(slot));
    }
    let input = file.try_clone().await.map_err(|_| super::jobs::space())?;
    let mut slice = Slice {
        file: Input::File(input.into_std().await),
        offset: 0,
        end: length,
        hash: Sha256::new(),
        verify: blocks.into(),
    };
    let mut yield_at = 1 << 20;
    while slice.offset < length {
        if slice.offset >= yield_at {
            if slot.yield_to_waiter() {
                slot.job.wait_turn().await;
            }
            yield_at = slice.offset + (1 << 20);
        }
        if slot.job.wait_input().await == 0 {
            return Err(super::queue::cancelled());
        }
        (_, slice) = slice
            .next(queue)
            .await
            .map_err(|error| match error.kind() {
                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => {
                    super::jobs::corrupt_checkpoint(slot)
                }
                _ => super::jobs::space(),
            })?;
    }
    Ok(())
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
    let body = pipe(app.stop, revoked, move |tx| async move {
        let _permit = permit;
        let mut slice = slice;
        while slice.offset < slice.end {
            let ready = reserve(&tx, STALL).await?;
            let (bytes, next) = slice.next(&queue).await?;
            ready.send(bytes);
            slice = next;
        }
        // Keep the artifact and its space until the last buffered piece has
        // actually been polled, even when the entire file fits in one frame.
        drop(reserve(&tx, STALL).await?);
        Ok(())
    });
    Ok(response.body(body).map_err(anyhow::Error::from)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    use super::super::{
        Plan,
        queue::{Edit, Queue},
    };
    use std::fs;

    fn recorded_archive() -> (Plan, Vec<u8>) {
        use crate::{
            exchange::{archives::Request, recorded_trades},
            model::now_ms,
        };
        use flate2::{Compression, write::GzEncoder};
        use std::io::Write;
        let row = &recorded_trades()[0];
        let request: Request = serde_json::from_value(serde_json::json!({
            "exchange": "binance", "market": "futures", "symbol":"SOLUSDT", "feed":"trades",
            "source":"archive","from_ms":row.trade_ms,"to_ms":row.trade_ms + 1
        }))
        .unwrap();
        let plan = request.plan(now_ms()).unwrap();
        let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
        serde_json::to_writer(&mut gzip, row).unwrap();
        gzip.write_all(b"\n").unwrap();
        (plan, gzip.finish().unwrap())
    }

    fn write_checkpoint(q: &Queue, permit: &Permit, plan: &Plan, bytes: &[u8]) {
        let job = &permit.job;
        let length = bytes.len() as u64;
        fs::write(q.path(&job.id), bytes).unwrap();
        job.storage.lock().unwrap().grow(length).unwrap();
        job.add_rows(1);
        job.add_output(length);
        job.downloaded();
        job.converted();
        job.hash_output(bytes);
        job.commit_period(&plan.archives[0], 1, length, None)
            .unwrap();
    }

    #[tokio::test]
    async fn rollback_does_not_block_verification_of_a_missing_or_short_prefix() {
        let (plan, bytes) = recorded_archive();
        for missing in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let q = Queue::open(dir.path()).unwrap();
            let slot = q.submit(&plan, false).unwrap();
            write_checkpoint(&q, &slot, &plan, &bytes);
            // The next write already reserved space when paused.
            slot.job.storage.lock().unwrap().grow(1).unwrap();
            let id = slot.job.id.clone();
            let path = q.path(&id);
            q.edit(id.clone(), Edit::Pause).await.unwrap();
            drop(slot);
            let short = &bytes[..bytes.len() - 1];
            if missing {
                fs::remove_file(&path).unwrap();
            } else {
                fs::write(&path, short).unwrap();
            }
            let (_, slot) = q.resume(&id, false).await.unwrap();
            assert_eq!(
                slot.job.checkpoint.lock().unwrap().bytes,
                bytes.len() as u64
            );
            if missing {
                assert!(!path.exists());
            } else {
                assert_eq!(fs::read(&path).unwrap(), short);
            }
        }
    }

    #[tokio::test]
    async fn resumed_checkpoint_detects_same_length_damage_before_appending() {
        let (plan, mut bytes) = recorded_archive();
        let length = bytes.len() as u64;
        let dir = tempfile::tempdir().unwrap();
        let q = Queue::open(dir.path()).unwrap();
        let slot = q.submit(&plan, false).unwrap();
        write_checkpoint(&q, &slot, &plan, &bytes);
        let id = slot.job.id.clone();
        q.edit(id.clone(), Edit::Pause).await.unwrap();
        drop(slot);
        let (_, slot) = q.resume(&id, false).await.unwrap();
        let path = q.path(&id);
        let file = tokio::fs::File::options()
            .read(true)
            .append(true)
            .open(&path)
            .await
            .unwrap();
        verify_checkpoint(&q, &slot, &file, length).await.unwrap();
        assert_eq!(slot.job.checkpoint.lock().unwrap().bytes, length);
        bytes[0] ^= 1;
        fs::write(&path, &bytes).unwrap();
        let error = verify_checkpoint(&q, &slot, &file, length)
            .await
            .unwrap_err();
        assert_eq!(error.0, StatusCode::CONFLICT);
        assert_eq!(slot.job.checkpoint.lock().unwrap().bytes, 0);
        assert!(slot.job.digest_blocks(length).is_empty());
        drop(file);
        slot.finish(Err(error.into()));
        drop(slot);
        let (_, retry) = q.resume(&id, true).await.unwrap();
        assert!(!path.exists());
        assert_eq!(retry.job.checkpoint.lock().unwrap().periods, 0);
    }

    #[tokio::test]
    async fn pause_after_final_write_keeps_disk_charged_until_cleanup_succeeds() {
        let (mut plan, bytes) = recorded_archive();
        plan.request.conversion = super::super::queue::Conversion::Parallel;
        let length = bytes.len() as u64;
        let dir = tempfile::tempdir().unwrap();
        let q = Queue::open(dir.path()).unwrap();
        let permit = q.submit(&plan, false).unwrap();
        let job = &permit.job;
        let id = job.id.clone();
        let path = q.path(&id);
        fs::write(&path, &bytes).unwrap();
        job.storage.lock().unwrap().grow(length).unwrap();
        job.add_output(length);
        job.hash_output(&bytes);
        permit.finish(Ok(Arc::new(Artifact {
            file: File::open(&path).unwrap(),
            length,
            integrity: job.digest_blocks(length),
            filename: job.filename.clone(),
            coverage: job.coverage(),
            summary: job.summary(),
            _storage: job.storage.clone(),
        })));
        // Pause wins between finalization and the last worker releasing its lease.
        q.edit(id.clone(), Edit::Pause).await.unwrap();
        drop(permit);
        assert_eq!(q.detail(&id).unwrap()["bytes"], 0);
        assert_eq!(q.list()["limits"]["used_bytes"], length);
        let held = dir.path().join("held");
        fs::rename(&path, &held).unwrap();
        fs::create_dir(&path).unwrap();
        q.save().await.unwrap();
        assert!(q.resume(&id, false).await.is_err());
        assert_eq!(q.list()["limits"]["used_bytes"], length);
        fs::remove_dir(&path).unwrap();
        fs::rename(&held, &path).unwrap();
        // A fast resume performs the same cleanup even before another sweep.
        let (_, _worker) = q.resume(&id, false).await.unwrap();
        assert!(!path.exists());
        assert_eq!(q.list()["limits"]["used_bytes"], 0);
    }

    #[tokio::test]
    async fn paused_export_rolls_back_only_uncommitted_bytes() {
        use std::io::Write;
        let (plan, bytes) = recorded_archive();
        let length = bytes.len() as u64;
        let dir = tempfile::tempdir().unwrap();
        let q = Queue::open(dir.path()).unwrap();
        let permit = q.submit(&plan, false).unwrap();
        let id = permit.job.id.clone();
        write_checkpoint(&q, &permit, &plan, &bytes);
        let path = q.path(&id);
        let suffix = &bytes[..bytes.len() / 2];
        File::options()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(suffix)
            .unwrap();
        permit
            .job
            .storage
            .lock()
            .unwrap()
            .grow(suffix.len() as u64)
            .unwrap();
        q.edit(id, Edit::Pause).await.unwrap();
        drop(permit);
        assert_eq!(
            q.list()["limits"]["used_bytes"],
            fs::metadata(&path).unwrap().len()
        );
        q.save().await.unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(q.list()["limits"]["used_bytes"], length);
    }

    #[tokio::test]
    async fn failed_resume_or_retry_commit_keeps_the_original_checkpoint() {
        let (plan, bytes) = recorded_archive();
        for retry in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let q = Queue::open(dir.path()).unwrap();
            let initial = q.submit(&plan, false).unwrap();
            let id = initial.job.id.clone();
            write_checkpoint(&q, &initial, &plan, &bytes);
            if retry {
                initial.finish(Err("Interrupted after checkpoint".into()));
            } else {
                q.edit(id.clone(), Edit::Pause).await.unwrap();
            }
            drop(initial);
            q.save().await.unwrap();
            let before = q.detail(&id).unwrap();
            let tmp = q.root.join("queue.tmp");
            // Fail the real atomic replace without filling the host volume.
            fs::create_dir(&tmp).unwrap();
            assert!(q.resume(&id, retry).await.is_err());
            assert_eq!(q.detail(&id).unwrap(), before);
            fs::remove_dir(tmp).unwrap();
            q.save().await.unwrap();
            drop(q);
            let q = Queue::open(dir.path()).unwrap();
            assert_eq!(q.detail(&id).unwrap(), before);
            let (_, slot) = q.resume(&id, retry).await.unwrap();
            assert_eq!(slot.view().unwrap()["state"], "running");
            assert_eq!(slot.view().unwrap()["checkpoint_files"], 1);
            assert_eq!(fs::read(q.path(&id)).unwrap(), bytes);
            assert_eq!(slot.job.digest_blocks(bytes.len() as u64).len(), 1);
        }
    }

    #[tokio::test]
    async fn failed_verification_removes_all_reuse_paths_and_persists_a_clean_retry() {
        let (plan, bytes) = recorded_archive();
        let length = bytes.len() as u64;
        for (member, truncate) in [(false, false), (true, false), (false, true)] {
            let dir = tempfile::tempdir().unwrap();
            let id = {
                let q = Queue::open(dir.path()).unwrap();
                let permit = q.submit(&plan, false).unwrap();
                let job = &permit.job;
                let id = job.id.clone();
                write_checkpoint(&q, &permit, &plan, &bytes);
                permit.finish(Ok(Arc::new(Artifact {
                    file: File::open(q.path(&id)).unwrap(),
                    length,
                    integrity: job.digest_blocks(length),
                    filename: job.filename.clone(),
                    coverage: job.coverage(),
                    summary: job.summary(),
                    _storage: job.storage.clone(),
                })));
                drop(permit);
                q.save().await.unwrap();
                id
            };
            let q = Queue::open(dir.path()).unwrap();
            let file = q.artifact(&id).unwrap();
            let mut refresh = plan.archives[0].clone();
            refresh.refresh = true;
            assert!(q.member(&plan, &refresh).is_none());
            assert_eq!(file.integrity.len(), 1);
            let tmp = q.root.join("queue.tmp");
            fs::create_dir(&tmp).unwrap();
            assert!(q.edit(id.clone(), Edit::Remove).await.is_err());
            fs::remove_dir(tmp).unwrap();
            q.save().await.unwrap();
            assert_eq!(fs::read(q.path(&id)).unwrap(), bytes);
            assert!(q.artifact(&id).is_ok());
            let (chunk, _) = Slice::full(file.clone()).next(&q).await.unwrap();
            assert_eq!(&chunk[..], &bytes);
            let mut damaged = bytes.clone();
            let issue = if truncate {
                damaged.pop();
                io::ErrorKind::UnexpectedEof
            } else {
                damaged[12] ^= 1;
                io::ErrorKind::InvalidData
            };
            fs::write(q.path(&id), &damaged).unwrap();
            let slice = if member {
                Slice::member(&q.member(&plan, &plan.archives[0]).unwrap())
            } else {
                Slice::full(q.ready_archive(&plan).unwrap())
            };
            let error = slice.next(&q).await.err().unwrap();
            assert_eq!(error.kind(), issue);
            assert!(q.artifact(&id).is_err());
            assert!(q.ready_archive(&plan).is_none());
            assert!(q.member(&plan, &plan.archives[0]).is_none());
            assert_eq!(q.detail(&id).unwrap()["state"], "failed");
            let (fresh, next) = q.submit_background(&plan).unwrap();
            assert_ne!(fresh["id"], id);
            let next = next.unwrap();
            q.edit(next.job.id.clone(), Edit::Remove).await.unwrap();
            drop(next);
            let backup = fs::read_dir(dir.path())
                .unwrap()
                .flatten()
                .find(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .starts_with("history.quarantine-")
                })
                .unwrap();
            assert_eq!(
                fs::read(backup.path().join(format!("{id}.ndjson.gz"))).unwrap(),
                damaged
            );
            drop(q);
            let q = Queue::open(dir.path()).unwrap();
            assert_eq!(q.detail(&id).unwrap()["state"], "failed");
            let (view, slot) = q.resume(&id, true).await.unwrap();
            assert_eq!(view["bytes"], 0);
            assert_eq!(view["checkpoint_files"], 0);
            write_checkpoint(&q, &slot, &plan, &bytes);
            slot.finish(Ok(Arc::new(Artifact {
                file: File::open(q.path(&id)).unwrap(),
                length,
                integrity: slot.job.digest_blocks(length),
                filename: slot.job.filename.clone(),
                coverage: slot.job.coverage(),
                summary: slot.job.summary(),
                _storage: slot.job.storage.clone(),
            })));
            drop(slot);
            q.save().await.unwrap();
            // An old reader must not invalidate the rebuilt version.
            assert!(Slice::full(file).next(&q).await.is_err());
            let (view, slot) = q.submit_background(&plan).unwrap();
            assert!(slot.is_none());
            assert_eq!(view["state"], "ready");
            assert_eq!(view["id"], id);
            assert_eq!(fs::read(q.path(&id)).unwrap(), bytes);
        }
    }

    #[tokio::test]
    async fn revocation_also_discards_a_buffered_frame() {
        let revoked = CancellationToken::new();
        let (sent, ready) = tokio::sync::oneshot::channel();
        let body = pipe(
            CancellationToken::new(),
            revoked.clone(),
            move |tx| async move {
                let bytes =
                    Bytes::from_static(include_bytes!("../../../tests/data/futures-trades.json"));
                reserve(&tx, STALL).await?.send(bytes.slice(..64));
                sent.send(()).unwrap();
                Ok(())
            },
        );
        ready.await.unwrap();
        revoked.cancel();
        assert!(body.into_data_stream().next().await.unwrap().is_err());
    }

    #[tokio::test]
    async fn an_unpolled_body_releases_the_reader_and_reports_a_stall() {
        let readers = Arc::new(Semaphore::new(1));
        let reader = readers.clone().try_acquire_owned().unwrap();
        let body = pipe(
            CancellationToken::new(),
            CancellationToken::new(),
            move |tx| async move {
                let _reader = reader;
                let bytes =
                    Bytes::from_static(include_bytes!("../../../tests/data/futures-trades.json"));
                reserve(&tx, STALL).await?.send(bytes.slice(..64));
                reserve(&tx, Duration::from_millis(5))
                    .await?
                    .send(bytes.slice(64..));
                Ok(())
            },
        );
        let _released = timeout(Duration::from_secs(2), readers.acquire())
            .await
            .unwrap()
            .unwrap();
        let mut stream = body.into_data_stream();
        assert_eq!(stream.next().await.unwrap().unwrap().len(), 64);
        assert!(
            stream
                .next()
                .await
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("stalled")
        );
    }

    #[tokio::test]
    async fn output_bound_is_shared_and_cancellation_does_not_accumulate_debt() {
        let queue = super::super::queue::Queue::configured().unwrap();
        let delivery = &queue.delivery;
        delivery.policy.adjust(|budget| budget.output_bps = 8 << 20);
        let first = delivery.direct_slot().unwrap();
        let _second = delivery.direct_slot().unwrap();
        assert!(matches!(
            delivery.direct_slot(),
            Err(ApiError(StatusCode::TOO_MANY_REQUESTS, ..))
        ));
        assert_eq!(delivery.readers.available_permits(), 2);
        drop(first);
        assert!(delivery.direct_slot().is_ok());
        assert_eq!(delivery.rate(0), 8 << 20);
        assert_eq!(delivery.rate(1), 4 << 20);
        assert_eq!(delivery.rate(2), 2 << 20);
        assert_eq!(delivery.rate(3), 256 << 10);
        let small = Delivery::new(delivery.policy.clone());
        small.policy.adjust(|budget| budget.output_bps = MIN_RATE);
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
