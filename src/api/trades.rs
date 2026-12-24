//! Read a fixed prefix of an open trade or Kline file. Replay uses sealed
//! snapshots alone when they cover both the page and its lookahead.
mod bulk;
pub(super) use bulk::replay_stream;

use super::{ApiError, App};
use crate::{
    model::{Snapshot, Trade},
    storage::{
        OpenWindow,
        repair::{BlockIndex, TradeCursor, recheck_member, scan_replay, scan_trades},
    },
};
use axum::{
    Extension, Json,
    body::{Body, Bytes},
    extract::{Path, Query, State, rejection::QueryRejection},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::stream;
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    io,
    ops::Range,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Semaphore, SemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;

// A bounded page completes independently of client transfer speed. Keep
// one such catch-up request possible during two long streaming downloads.
static SHORT_PAGE: Semaphore = Semaphore::const_new(1);
static READERS: Semaphore = Semaphore::const_new(2);
const CHUNK: usize = 64 * 1024;

fn slot() -> Result<SemaphorePermit<'static>, ApiError> {
    READERS.try_acquire().map_err(|_| {
        ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "Window readers busy. Retry later.",
        )
    })
}

pub(super) async fn no_head() -> impl IntoResponse {
    (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "GET")])
}

pub(super) async fn open(
    State(app): State<App>,
    Path(id): Path<String>,
    Extension(revoked): Extension<CancellationToken>,
) -> Result<Response, ApiError> {
    let permit = slot()?;
    let Some(window) = app.engine.open_window(&id).await? else {
        return Ok(StatusCode::NO_CONTENT.into_response());
    };
    let (start, rows) = (window.start_ms, window.rows);
    let body = stream_body(&app, revoked, permit, move |out| {
        window.replay(|line| {
            out.chunk.extend_from_slice(line);
            out.finish_line()
        })
    });
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-ndjson".to_owned()),
            (
                header::HeaderName::from_static("x-window-start-ms"),
                start.to_string(),
            ),
            (
                header::HeaderName::from_static("x-window-rows"),
                rows.to_string(),
            ),
        ],
        body,
    )
        .into_response())
}

struct Output {
    chunk: Vec<u8>,
    tx: mpsc::Sender<Bytes>,
    stop: CancellationToken,
    revoked: CancellationToken,
}

impl Output {
    fn finish_line(&mut self) -> anyhow::Result<()> {
        self.chunk.push(b'\n');
        if self.chunk.len() >= CHUNK {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> anyhow::Result<()> {
        if self.chunk.is_empty() {
            return Ok(());
        }
        let bytes = std::mem::replace(&mut self.chunk, Vec::with_capacity(CHUNK));
        tokio::runtime::Handle::current().block_on(async {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => anyhow::bail!("Shutting down"),
                _ = self.revoked.cancelled() => anyhow::bail!("Token revoked"),
                result = tokio::time::timeout(Duration::from_secs(30), self.tx.send(bytes.into())) => result??,
            }
            Ok(())
        })
    }
}

fn stream_body(
    app: &App,
    revoked: CancellationToken,
    permit: SemaphorePermit<'static>,
    produce: impl FnOnce(&mut Output) -> anyhow::Result<()> + Send + 'static,
) -> Body {
    let (tx, rx) = mpsc::channel::<Bytes>(2);
    let mut out = Output {
        chunk: Vec::with_capacity(CHUNK),
        tx,
        stop: app.stop.clone(),
        revoked: revoked.clone(),
    };
    let task = app.jobs.spawn_blocking(move || {
        let _permit = permit;
        produce(&mut out)?;
        out.flush()
    });
    // A failed decoder, cancelled reader or stalled socket must never look
    // like a clean EOF, even if a prefix has already been sent.
    let body = stream::try_unfold(
        (rx, task, app.stop.clone(), revoked),
        |(mut rx, task, stop, revoked)| async move {
            let bytes = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(io::Error::other("Shutting down")),
                _ = revoked.cancelled() => return Err(io::Error::other("Token revoked")),
                next = rx.recv() => next,
            };
            if let Some(bytes) = bytes {
                return Ok(Some((bytes, (rx, task, stop, revoked))));
            }
            task.await
                .map_err(io::Error::other)?
                .map_err(io::Error::other)?;
            Ok(None)
        },
    );
    Body::from_stream(body)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Options {
    after_id: u64,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    verify: Verification,
}

fn default_limit() -> usize {
    1000
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Verification {
    #[default]
    Full,
    Blocks,
}

#[derive(Serialize)]
struct Item {
    window_start_ms: u64,
    provisional: bool,
    data: Trade,
}

#[derive(Serialize)]
struct Page {
    records: Vec<Item>,
    next_after_id: u64,
    has_more: bool,
}

fn conflict() -> ApiError {
    ApiError::new(
        StatusCode::CONFLICT,
        "Cannot verify contiguous IDs at this checkpoint. Refresh coverage and reconcile snapshots.",
    )
}

struct Reader {
    page: Page,
    latest: Option<u64>,
    after: u64,
    limit: usize,
    discontinuity: bool,
    verify: Verification,
}

// One active stream can use both blocks. Two interleaved streams keep
// one each, with the same total limit of 4,096 trades and 1 MiB of lines.
const BLOCK_ROWS: usize = 2048;
const BLOCK_BYTES: usize = 512 * 1024;

#[derive(Default)]
struct Block {
    rows: VecDeque<Trade>,
    bytes: usize,
}

impl Block {
    fn fits(&self, size: usize) -> bool {
        self.rows.len() < BLOCK_ROWS && self.bytes + size <= BLOCK_BYTES
    }
}

#[derive(Default)]
struct Ahead {
    dir: PathBuf,
    after: u64,
    revision: String,
    blocks: [Block; 2],
    truncated: bool,
    // Only set after a complete, authenticated scan of a consecutive ID run.
    first_id: Option<u64>,
    // Replaces the read-ahead blocks once they no longer cover a page.
    cursor: Option<Box<TradeCursor>>,
    index: Option<Arc<BlockIndex>>,
    buffered: Range<usize>,
}

impl Ahead {
    fn len(&self) -> usize {
        self.blocks[0].rows.len() + self.blocks[1].rows.len()
    }

    fn push(&mut self, trade: Trade, size: usize) {
        let [first, extra] = &mut self.blocks;
        let block = if extra.rows.is_empty() && first.fits(size) {
            first
        } else if extra.fits(size) {
            extra
        } else {
            self.truncated = true;
            return;
        };
        block.bytes += size;
        block.rows.push_back(trade);
    }

    fn pop(&mut self) -> Option<Trade> {
        if self.blocks[0].rows.is_empty() {
            self.blocks.swap(0, 1);
        }
        self.blocks[0].rows.pop_front()
    }

    fn trim(&mut self) -> Block {
        if self.blocks[0].rows.is_empty() {
            self.blocks.swap(0, 1);
        }
        let extra = std::mem::take(&mut self.blocks[1]);
        self.truncated |= !extra.rows.is_empty();
        extra
    }
}

#[derive(Default)]
struct ReadAhead(Mutex<VecDeque<Ahead>>);

static AHEAD: ReadAhead = ReadAhead(Mutex::new(VecDeque::new()));

impl ReadAhead {
    fn take(&self, dir: &std::path::Path) -> Option<Ahead> {
        let mut entries = self.0.lock().unwrap();
        let index = entries.iter().position(|a| a.dir == dir)?;
        entries.remove(index)
    }

    fn put(&self, mut ahead: Ahead) {
        let mut entries = self.0.lock().unwrap();
        // Two concurrent readers may publish the same stream. Keep one
        // checkpoint per directory and evict the least recent other stream.
        let old = if let Some(i) = entries.iter().position(|a| a.dir == ahead.dir) {
            entries.remove(i)
        } else if entries.len() == 2 {
            entries.pop_front()
        } else {
            None
        };
        let extra = entries
            .front_mut()
            .map(|other| (other.trim(), ahead.trim()));
        entries.push_back(ahead);
        drop(entries);
        drop((old, extra));
    }
}

impl Reader {
    fn visit(
        &mut self,
        start: u64,
        provisional: bool,
        data: Trade,
        cancelled: &impl Fn() -> bool,
    ) -> anyhow::Result<Option<Trade>> {
        anyhow::ensure!(!cancelled(), "Trade replay cancelled");
        let Some(id) = data.id.number() else {
            self.discontinuity = true;
            anyhow::bail!("Expected a numeric trade ID");
        };
        self.latest = Some(id);
        if id <= self.after && self.page.records.is_empty() {
            return Ok(None);
        }
        if self.page.records.len() == self.limit {
            self.page.has_more = true;
            return Ok(Some(data));
        }
        if self.page.next_after_id.checked_add(1) != Some(id) {
            self.discontinuity = true;
            anyhow::bail!("Missing trade ID");
        }
        self.page.next_after_id = id;
        self.page.records.push(Item {
            window_start_ms: start,
            provisional,
            data,
        });
        Ok(None)
    }

    fn sealed(
        &mut self,
        dir: &std::path::Path,
        snapshot: &Snapshot,
        cache: &ReadAhead,
        cancelled: &impl Fn() -> bool,
    ) -> anyhow::Result<()> {
        let remaining = self.limit - self.page.records.len();
        let indexed = self.verify == Verification::Blocks && BlockIndex::eligible(snapshot);
        let mut ahead = cache
            .take(dir)
            .filter(|entry| {
                snapshot.sha256.is_some()
                    && entry.revision == snapshot.revision()
                    && (entry.first_id.is_none() || entry.index.is_some() == indexed)
            })
            .unwrap_or_default();
        if self.page.records.is_empty()
            && ahead.after == self.after
            && ahead.len() > 0
            && (!ahead.truncated || ahead.len() >= remaining)
        {
            if let Some(index) = &ahead.index {
                index.check_buffer(dir, snapshot, ahead.buffered.clone(), cancelled)?;
            } else {
                recheck_member(dir, snapshot, cancelled)?;
            }
            while self.page.records.len() < self.limit
                && let Some(row) = ahead.pop()
            {
                self.visit(snapshot.start_ms, false, row, cancelled)?;
            }
            anyhow::ensure!(
                !ahead.truncated || self.page.records.len() == self.limit,
                "Unexpected ID order in replay buffer"
            );
            self.page.has_more = ahead.len() > 0 || ahead.truncated;
        } else if let Some(base) = ahead.first_id {
            // Only a fully validated consecutive run allows ID-to-row seeks.
            // At a window boundary, visit the very first row so an overlap
            // cannot hide a duplicate ID from the previous archive.
            let skip = if self.page.records.is_empty() {
                self.after
                    .checked_sub(base)
                    .map_or(0, |n| n.saturating_add(1))
            } else {
                0
            };
            let end = skip.saturating_add(remaining as u64).min(snapshot.rows);
            ahead.blocks = Default::default();
            ahead.cursor = TradeCursor::page(
                ahead.cursor.take(),
                dir,
                snapshot,
                skip..end,
                ahead.index.as_ref(),
                cancelled,
                |trade| {
                    self.visit(snapshot.start_ms, false, trade, cancelled)?;
                    Ok(())
                },
            )?;
            ahead.truncated = ahead.cursor.is_some();
            self.page.has_more = ahead.truncated;
        } else {
            ahead = Ahead::default();
            let first = snapshot.first_id.number();
            let mut contiguous = first.is_some();
            let (_, index) = scan_replay(dir, snapshot, indexed, |n, trade, line, span| {
                contiguous &= first.and_then(|id| id.checked_add(n)) == trade.id.number();
                if let Some(extra) = self.visit(snapshot.start_ms, false, trade, cancelled)?
                    && snapshot.sha256.is_some()
                    && !ahead.truncated
                {
                    if ahead.len() == 0 {
                        ahead.buffered.start = span.start;
                    }
                    ahead.buffered.end = span.end;
                    ahead.push(extra, line.len());
                }
                Ok(())
            })?;
            if ahead.len() > 0 {
                ahead.dir = dir.to_owned();
                ahead.revision = snapshot.revision();
                ahead.first_id = first.filter(|_| contiguous);
                if contiguous {
                    ahead.index = index.map(Arc::new);
                }
            }
        }
        if (ahead.len() > 0 || (ahead.truncated && ahead.first_id.is_some())) && !cancelled() {
            ahead.after = self.page.next_after_id;
            cache.put(ahead);
        }
        Ok(())
    }
}

fn read_page(
    dir: PathBuf,
    sealed: Vec<Snapshot>,
    open: Option<OpenWindow>,
    options: Options,
    cache: &ReadAhead,
    cancelled: impl Fn() -> bool,
) -> Result<Page, ApiError> {
    let after = options.after_id;
    let limit = options.limit;
    let mut reader = Reader {
        page: Page {
            records: Vec::new(),
            next_after_id: after,
            has_more: false,
        },
        latest: None,
        after,
        limit,
        discontinuity: false,
        verify: options.verify,
    };
    for snapshot in sealed {
        if snapshot.last_id.number().is_some_and(|last| last <= after) {
            reader.latest = snapshot.last_id.number();
            continue;
        }
        if reader.page.records.len() == limit {
            reader.page.has_more = true;
            break;
        }
        if let Err(err) = reader.sealed(&dir, &snapshot, cache, &cancelled) {
            if reader.discontinuity || cancelled() {
                return Err(conflict());
            }
            if err
                .downcast_ref::<io::Error>()
                .is_some_and(|e| e.kind() == io::ErrorKind::NotFound)
            {
                return Err(ApiError::new(
                    StatusCode::GONE,
                    "Snapshot expired or revised. Refresh the manifest.",
                ));
            }
            return Err(err.into());
        }
    }
    if let Some(window) = open {
        let start = window.start_ms;
        if window.last_id.is_some_and(|last| last <= after) {
            reader.latest = window.last_id;
        } else if reader.page.records.len() == limit {
            reader.page.has_more |= window.rows > 0;
        } else {
            // A prior sealed record must still be checked against the first
            // open row, even if another reader cached an identical cursor.
            let cursor = reader.page.records.is_empty().then_some(after);
            reader.page.has_more = window
                .replay_page(
                    cursor,
                    options.verify == Verification::Blocks,
                    &cancelled,
                    |line| {
                        reader.visit(start, true, serde_json::from_slice(line)?, &cancelled)?;
                        Ok((reader.page.records.len() == limit)
                            .then_some(reader.page.next_after_id))
                    },
                )
                .map_err(|err| {
                    if reader.discontinuity || cancelled() {
                        conflict()
                    } else {
                        err.into()
                    }
                })?;
        }
    }
    if cancelled() || (reader.page.records.is_empty() && reader.latest != Some(after)) {
        return Err(conflict());
    }
    Ok(reader.page)
}

// A page ending exactly at the sealed tip still needs the writer to decide
// has_more. If a higher sealed ID exists, either the page and its lookahead
// are present or read_page detects a gap. Never infer continuity here.
fn sealed_page(sealed: &[Snapshot], after: u64, limit: usize) -> bool {
    sealed
        .last()
        .and_then(|s| s.last_id.number())
        .is_some_and(|last| last.saturating_sub(after) > limit as u64)
}

pub(super) async fn replay(
    State(app): State<App>,
    Path(id): Path<String>,
    Extension(revoked): Extension<CancellationToken>,
    query: Result<Query<Options>, QueryRejection>,
) -> Result<Response, ApiError> {
    let invalid = || {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Use a numeric after_id, limit between 1 and 4000 and verify=full or blocks",
        )
    };
    let Query(options) = query.map_err(|_| invalid())?;
    let limit = options.limit;
    if !(1..=4000).contains(&limit) {
        return Err(invalid());
    }
    let permit = slot().or_else(|busy| {
        if limit <= 100 {
            SHORT_PAGE.try_acquire().map_err(|_| busy)
        } else {
            Err(busy)
        }
    })?;
    let (dir, sealed) = app
        .engine
        .replay_snapshots(&id, u64::MAX, options.after_id, limit)
        .await?;
    let (sealed, open) = if sealed_page(&sealed, options.after_id, limit) {
        (sealed, None)
    } else {
        // Release the tentative selection, pin the active prefix in FIFO
        // order, then refresh the manifest strictly before that window.
        // A rotation between the two reads can neither skip nor repeat it.
        drop(sealed);
        let open = app.engine.open_window(&id).await?;
        let to = open.as_ref().map_or(u64::MAX, |w| w.start_ms);
        let (_, sealed) = app
            .engine
            .replay_snapshots(&id, to, options.after_id, limit)
            .await?;
        (sealed, open)
    };
    let cancel = app.stop.child_token();
    let _guard = cancel.clone().drop_guard();
    let task = app.jobs.spawn_blocking(move || {
        let _permit = permit;
        read_page(dir, sealed, open, options, &AHEAD, || {
            cancel.is_cancelled() || revoked.is_cancelled()
        })
        .map(|page| Json(page).into_response())
    });
    task.await.map_err(anyhow::Error::from)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exchange::recorded_trades,
        model::{Feed, IdPolicy, Market, Subscription},
        storage::{Store, archive_path, repair},
    };

    fn full(after_id: u64, limit: usize) -> Options {
        Options {
            after_id,
            limit,
            verify: Verification::Full,
        }
    }

    pub(super) fn config() -> Subscription {
        Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        }
    }

    // Two public Binance captures with a known gap between the pages.
    #[test]
    fn sealed_replay_requires_lookahead_and_still_checks_gaps_and_expiry() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let rows = recorded_trades();
        let cfg = config();
        let mut store = Store::open(dir.path(), &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
        let cache = ReadAhead::default();
        let after = rows[0].id.number().unwrap() - 1;
        assert!(!sealed_page(&[], after, 1));
        for row in &rows {
            assert!(store.append(row)?);
        }
        let first = store.snapshots()[0].clone();
        let count = first.rows as usize;
        let tip = first.last_id.number().unwrap();
        assert!(sealed_page(store.snapshots(), after, count - 1));
        assert!(!sealed_page(store.snapshots(), after, count));
        assert!(!sealed_page(store.snapshots(), tip, 1));
        assert!(!sealed_page(store.snapshots(), u64::MAX, 1));
        let read = |sealed, open, limit| {
            read_page(
                dir.path().to_owned(),
                sealed,
                open,
                full(after, limit),
                &cache,
                || false,
            )
        };
        let fast = read(vec![first.clone()], None, count - 1).unwrap();
        assert_eq!(fast.next_after_id, tip - 1);
        assert!(fast.has_more && fast.records.iter().all(|r| !r.provisional));
        let open = store.open_window()?.unwrap();
        store.tick(open.start_ms + cfg.interval_ms())?;
        // A pin taken before a rotation must still contribute the lookahead.
        let edge = read(vec![first.clone()], Some(open), count).unwrap();
        assert_eq!(edge.next_after_id, tip);
        assert!(edge.has_more);
        // The second captured Binance page has a known gap against the first.
        // The high sealed tip can avoid opening the FIFO but cannot hide it.
        assert!(sealed_page(store.snapshots(), after, count + 1));
        assert_eq!(
            read(store.snapshots().to_vec(), None, count + 1)
                .err()
                .unwrap()
                .0,
            StatusCode::CONFLICT
        );
        std::fs::remove_file(archive_path(dir.path(), &first))?;
        assert_eq!(
            read(vec![first], None, 1).err().unwrap().0,
            StatusCode::GONE
        );
        Ok(())
    }

    #[test]
    fn replay_never_skips_missing_ids_or_duplicates_a_boundary() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let sub = config();
        let rows = recorded_trades();
        let mut store = Store::open(dir.path(), &sub, rows[0].received_ms, IdPolicy::Sequential)?;
        for row in &rows {
            assert!(store.append(row)?);
        }
        let id = |n: usize| rows[n].id.number().unwrap();
        let cache = ReadAhead::default();
        let run = |after, limit| {
            read_page(
                dir.path().to_path_buf(),
                store.snapshots().to_vec(),
                store.open_window().unwrap(),
                full(after, limit),
                &cache,
                || false,
            )
        };
        let page = run(id(0) - 1, 3).unwrap();
        assert_eq!(page.records.len(), 3);
        assert!(!page.records[0].provisional);
        assert_eq!(page.next_after_id, id(2));
        assert!(page.has_more);
        assert_eq!(cache.0.lock().unwrap().back().unwrap().after, id(2));
        let next = run(page.next_after_id, 1).unwrap();
        assert_eq!(next.records[0].data.id.number(), Some(id(3)));
        assert_eq!(cache.0.lock().unwrap().back().unwrap().after, id(3));
        assert_eq!(run(id(0) - 2, 3).err().unwrap().0, StatusCode::CONFLICT);
        let boundary = store.snapshots()[0].rows as usize;
        assert!(id(boundary) > id(boundary - 1) + 1);
        assert_eq!(
            run(id(boundary - 2), 3).err().unwrap().0,
            StatusCode::CONFLICT
        );
        let tail = run(id(boundary) - 1, 4000).unwrap();
        assert!(tail.records.iter().all(|row| row.provisional));
        assert_eq!(tail.records.len(), rows.len() - boundary);
        assert!(!tail.has_more);
        assert!(run(tail.next_after_id, 1).unwrap().records.is_empty());
        assert_eq!(
            run(tail.next_after_id + 1, 1).err().unwrap().0,
            StatusCode::CONFLICT
        );
        Ok(())
    }

    #[test]
    fn active_pages_resume_after_growth_without_hiding_a_missing_id() -> anyhow::Result<()> {
        let rows = recorded_trades();
        let id = |n: usize| rows[n].id.number().unwrap();
        let root = tempfile::tempdir()?;
        let dir = root.path();
        let cfg = Subscription {
            interval_minutes: 15,
            ..config()
        };
        let mut store = Store::open(dir, &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
        let cache = ReadAhead::default();
        let read = |store: &Store, after, limit| {
            read_page(
                dir.to_owned(),
                Vec::new(),
                store.open_window().unwrap(),
                full(after, limit),
                &cache,
                || false,
            )
        };
        let boundary = rows
            .iter()
            .position(|r| r.received_ms != rows[0].received_ms)
            .unwrap();
        for row in &rows[..boundary] {
            assert!(store.append(row)?);
        }
        let first = read(&store, id(0) - 1, 3).unwrap();
        assert_eq!(first.next_after_id, id(2));
        assert!(first.has_more);
        store.shutdown()?;
        let page = read(&store, first.next_after_id, 5).unwrap();
        assert_eq!(page.next_after_id, id(7));
        assert!(page.records.iter().all(|row| row.provisional));
        let last = read(&store, page.next_after_id, boundary - 8).unwrap();
        assert!(!last.has_more);
        assert_eq!(last.next_after_id, id(boundary - 1));
        for row in &rows[boundary..] {
            assert!(store.append(row)?);
        }
        // A page landing immediately before a real gap must report a
        // lookahead. The next page must reject that gap before emitting data.
        let tail = read(&store, page.next_after_id, boundary - 8).unwrap();
        assert!(tail.has_more);
        assert_eq!(
            read(&store, tail.next_after_id, 1).err().unwrap().0,
            StatusCode::CONFLICT
        );
        let seek = read(&store, id(boundary) - 1, 1).unwrap();
        assert_eq!(seek.next_after_id, id(boundary));
        Ok(())
    }

    #[test]
    fn buffered_replay_follows_repairs_and_checks_expiry_and_digest() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        let rows = recorded_trades();
        let id = |n: usize| rows[n].id.number().unwrap();
        let mut store = Store::open(dir, &config(), rows[0].received_ms, IdPolicy::Sequential)?;
        for i in [0, 1, 3, 4, 5, 6] {
            assert!(store.append(&rows[i])?);
        }
        store.tick(rows[6].received_ms + config().interval_ms())?;
        let cache = ReadAhead::default();
        let run = |snapshot: &Snapshot, after, cancel| {
            read_page(
                dir.to_owned(),
                vec![snapshot.clone()],
                None,
                full(after, 2),
                &cache,
                || cancel,
            )
        };

        let original = &store.snapshots()[0];
        let first = run(original, id(0) - 1, false).unwrap();
        assert_eq!(first.next_after_id, id(1));
        assert_eq!(cache.0.lock().unwrap().back().unwrap().len(), 4);
        let revised = repair::prepare(dir, original, vec![rows[2].clone()])?;
        assert!(store.commit_repair(revised)?);
        let current = &store.snapshots()[0];
        let page = run(current, first.next_after_id, false).unwrap();
        assert!(page.records[0].data.recovered);
        assert_eq!(page.next_after_id, id(3));
        assert!(page.has_more);
        assert_eq!(
            run(current, id(3), true).err().unwrap().0,
            StatusCode::CONFLICT
        );

        // Legacy windows can be decoded but cannot back a verified read-ahead.
        let mut legacy = current.clone();
        legacy.sha256 = None;
        run(&legacy, id(1), false).unwrap();
        assert!(cache.0.lock().unwrap().is_empty());
        run(current, id(1), false).unwrap();
        let path = archive_path(dir, current);
        let mut bytes = std::fs::read(&path)?;
        bytes[4] ^= 1; // Gzip MTIME leaves the decoded JSON and CRC intact.
        std::fs::write(&path, &bytes)?;
        assert_eq!(
            run(current, id(3), false).err().unwrap().0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(cache.0.lock().unwrap().is_empty());
        bytes[4] ^= 1;
        std::fs::write(&path, bytes)?;
        run(current, id(1), false).unwrap();
        std::fs::remove_file(path)?;
        assert_eq!(
            run(current, id(3), false).err().unwrap().0,
            StatusCode::GONE
        );
        Ok(())
    }

    #[test]
    fn interleaved_replays_keep_two_checkpoints_and_revalidate_seeks() -> anyhow::Result<()> {
        let rows = recorded_trades();
        let id = |n: usize| rows[n].id.number().unwrap();
        let cache = ReadAhead::default();
        let roots = [
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
        ];
        let mut snapshots = Vec::new();
        for dir in &roots {
            let mut store = Store::open(
                dir.path(),
                &config(),
                rows[0].received_ms,
                IdPolicy::Sequential,
            )?;
            for row in &rows[..7] {
                assert!(store.append(row)?);
            }
            store.tick(rows[6].received_ms + config().interval_ms())?;
            snapshots.push(store.snapshots()[0].clone());
        }
        let run = |i: usize, after| {
            read_page(
                roots[i].path().to_owned(),
                vec![snapshots[i].clone()],
                None,
                full(after, 1),
                &cache,
                || false,
            )
        };
        // The same trade IDs and checkpoint on different roots must never
        // evict or consume the other reader's buffered rows.
        for i in 0..2 {
            assert_eq!(run(i, id(0) - 1).unwrap().next_after_id, id(0));
        }
        assert_eq!(cache.0.lock().unwrap().len(), 2);
        assert_eq!(run(0, id(0)).unwrap().next_after_id, id(1));
        assert_eq!(run(1, id(3)).unwrap().next_after_id, id(4));
        assert_eq!(run(0, id(1)).unwrap().next_after_id, id(2));
        assert_eq!(run(2, id(0) - 1).unwrap().next_after_id, id(0));
        assert!(cache.take(roots[1].path()).is_none());
        assert_eq!(cache.take(roots[0].path()).unwrap().after, id(2));

        // A non-sequential page request skips previously validated JSON
        // rows. It still has to catch changes outside the requested rows.
        let path = archive_path(roots[2].path(), &snapshots[2]);
        let mut bytes = std::fs::read(&path)?;
        bytes[4] ^= 1;
        std::fs::write(path, bytes)?;
        assert_eq!(
            run(2, id(3)).err().unwrap().0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(cache.0.lock().unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn sealed_cursor_handles_seeks_and_checks_unread_bytes() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        let rows = recorded_trades();
        let id = |n: usize| rows[n].id.number().unwrap();
        let mut store = Store::open(dir, &config(), rows[0].received_ms, IdPolicy::Sequential)?;
        for row in &rows[..32] {
            assert!(store.append(row)?);
        }
        store.tick(rows[0].received_ms + config().interval_ms())?;
        let snapshot = &store.snapshots()[0];
        let cache = ReadAhead::default();
        let run = |after, limit| {
            read_page(
                dir.to_owned(),
                vec![snapshot.clone()],
                None,
                full(after, limit),
                &cache,
                || false,
            )
        };
        let check = |from: usize, count: usize| {
            let page = run(id(from) - 1, count).unwrap();
            assert_eq!(page.records.len(), count);
            assert_eq!(page.has_more, from + count < 32);
            for (i, row) in page.records.iter().enumerate() {
                assert_eq!(row.data.id, rows[from + i].id);
            }
        };
        check(0, 1);
        // Seeking past the saved checkpoint switches to the resumable
        // decoder. Continue, seek forward, rewind and reach the last ID.
        check(4, 7);
        {
            let cache = cache.0.lock().unwrap();
            let entry = cache.back().unwrap();
            assert!(entry.cursor.is_some());
            assert_eq!(entry.len(), 0);
        }
        check(11, 3);
        check(18, 6);
        check(1, 2);
        check(3, 29);
        assert!(cache.0.lock().unwrap().is_empty());

        let path = archive_path(dir, snapshot);
        let original = std::fs::read(&path)?;
        for position in [4, snapshot.bytes as usize - 1] {
            check(0, 1);
            check(4, 1);
            let mut damaged = original.clone();
            damaged[position] ^= 1;
            std::fs::write(&path, damaged)?;
            assert_eq!(
                run(id(4), 1).err().unwrap().0,
                StatusCode::INTERNAL_SERVER_ERROR
            );
            assert!(cache.0.lock().unwrap().is_empty());
            std::fs::write(&path, &original)?;
        }
        check(0, 1);
        check(4, 1);
        std::fs::remove_file(path)?;
        assert_eq!(run(id(4), 1).err().unwrap().0, StatusCode::GONE);
        Ok(())
    }

    #[test]
    fn block_verification_requires_explicit_opt_in() {
        let parse = |uri: &str| Query::<Options>::try_from_uri(&uri.parse().unwrap());
        let defaults = parse("/replay?after_id=1").unwrap();
        assert!(defaults.verify == Verification::Full);
        assert_eq!(defaults.limit, 1000);
        let indexed = parse("/replay?after_id=1&verify=blocks").unwrap();
        assert!(indexed.verify == Verification::Blocks);
        assert!(parse("/replay?after_id=1&verify=none").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn indexed_pages_match_recorded_trades_and_keep_strict_verification() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        let rows = recorded_trades();
        let mut store = Store::open(dir, &config(), rows[0].received_ms, IdPolicy::Sequential)?;
        for row in &rows[..32] {
            assert!(store.append(row)?);
        }
        store.tick(rows[0].received_ms + config().interval_ms())?;
        let snapshot = &store.snapshots()[0];
        assert!(BlockIndex::eligible(snapshot));
        let cache = ReadAhead::default();
        let read = |start: usize, count, verify| {
            let after = rows[start].id.number().unwrap() - 1;
            read_page(
                dir.to_owned(),
                vec![snapshot.clone()],
                None,
                Options {
                    verify,
                    ..full(after, count)
                },
                &cache,
                || false,
            )
        };
        let check = |start: usize, count, verify| -> anyhow::Result<()> {
            let page = read(start, count, verify).unwrap();
            assert_eq!(page.has_more, start + count < 32);
            assert_eq!(page.records.len(), count);
            for (item, row) in page.records.iter().zip(&rows[start..]) {
                assert_eq!(serde_json::to_vec(&item.data)?, serde_json::to_vec(row)?);
            }
            Ok(())
        };
        use Verification::{Blocks, Full};
        let cached_index = || cache.0.lock().unwrap().back().unwrap().index.is_some();
        check(0, 1, Blocks)?;
        assert!(cached_index());
        check(1, 2, Blocks)?;
        check(6, 2, Blocks)?;
        assert!(cache.0.lock().unwrap().back().unwrap().cursor.is_some());
        check(8, 4, Blocks)?;
        check(4, 1, Blocks)?;
        check(5, 1, Full)?;
        assert!(!cached_index());
        check(6, 1, Blocks)?;
        assert!(cached_index());
        check(7, 25, Blocks)?;
        assert!(cache.0.lock().unwrap().is_empty());

        let path = archive_path(dir, snapshot);
        let original = std::fs::read(&path)?;
        for mode in [Blocks, Full] {
            check(0, 1, Blocks)?;
            let mut changed = original.clone();
            changed[4] ^= 1;
            std::fs::write(&path, changed)?;
            assert_eq!(
                read(1, 1, mode).err().unwrap().0,
                StatusCode::INTERNAL_SERVER_ERROR
            );
            assert!(cache.0.lock().unwrap().is_empty());
            std::fs::write(&path, &original)?;
        }
        check(1, 1, Blocks)?;
        std::fs::remove_file(path)?;
        assert_eq!(read(2, 1, Blocks).err().unwrap().0, StatusCode::GONE);
        Ok(())
    }

    #[test]
    fn shared_blocks_preserve_an_unread_suffix_and_flag_eviction() {
        let rows = recorded_trades();
        let cache = ReadAhead::default();
        let buffered = |dir: &str| {
            let mut entry = Ahead {
                dir: dir.into(),
                ..Default::default()
            };
            // Place consecutive captured rows on either side of a block boundary.
            for (slot, row) in entry.blocks.iter_mut().zip(&rows) {
                slot.bytes = serde_json::to_vec(row).unwrap().len() + 1;
                slot.rows.push_back(row.clone());
            }
            entry
        };
        cache.put(buffered("first"));
        let mut other = buffered("second");
        assert_eq!(other.pop().unwrap().id, rows[0].id);
        cache.put(other);
        let mut first = cache.take(std::path::Path::new("first")).unwrap();
        assert!(first.truncated);
        assert_eq!(first.len(), 1);
        assert_eq!(first.pop().unwrap().id, rows[0].id);
        let mut second = cache.take(std::path::Path::new("second")).unwrap();
        assert!(!second.truncated);
        assert_eq!(second.len(), 1);
        assert_eq!(second.pop().unwrap().id, rows[1].id);
    }
}
