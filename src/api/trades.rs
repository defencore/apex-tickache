//! Bounded trade catch-up. Pin the active prefix before listing older windows
//! so a concurrent rotation cannot count the same window twice.
use super::{ApiError, App};
use crate::{
    model::{Snapshot, Trade},
    storage::{OpenTrades, repair::scan_trades},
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
use std::{io, path::PathBuf, time::Duration};
use tokio::sync::{Semaphore, SemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;

static READERS: Semaphore = Semaphore::const_new(2);
const CHUNK: usize = 64 * 1024;

fn slot() -> Result<SemaphorePermit<'static>, ApiError> {
    READERS.try_acquire().map_err(|_| {
        ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "Trade readers busy. Retry later.",
        )
    })
}

pub(super) async fn no_head() -> StatusCode {
    StatusCode::METHOD_NOT_ALLOWED
}

pub(super) async fn open(
    State(app): State<App>,
    Path(id): Path<String>,
    Extension(revoked): Extension<CancellationToken>,
) -> Result<Response, ApiError> {
    let permit = slot()?;
    let Some(window) = app.engine.open_trades(&id).await? else {
        return Ok(StatusCode::NO_CONTENT.into_response());
    };
    let (start, rows) = (window.start_ms, window.rows);
    let (tx, rx) = mpsc::channel::<Bytes>(2);
    let stop = app.stop.clone();
    let cancel = revoked.clone();
    let task = app.jobs.spawn_blocking(move || -> anyhow::Result<()> {
        let _permit = permit;
        let runtime = tokio::runtime::Handle::current();
        let send = |bytes: Vec<u8>| -> anyhow::Result<()> {
            runtime.block_on(async {
                tokio::select! {
                    _ = stop.cancelled() => anyhow::bail!("Shutting down"),
                    _ = cancel.cancelled() => anyhow::bail!("Token revoked"),
                    result = tokio::time::timeout(Duration::from_secs(30), tx.send(bytes.into())) => result??,
                }
                Ok(())
            })
        };
        let mut chunk = Vec::with_capacity(CHUNK);
        window.replay(|line| {
            chunk.extend_from_slice(line);
            chunk.push(b'\n');
            if chunk.len() >= CHUNK {
                send(std::mem::replace(&mut chunk, Vec::with_capacity(CHUNK)))?;
            }
            Ok(())
        })?;
        if !chunk.is_empty() {
            send(chunk)?;
        }
        Ok(())
    });
    // A failed decoder, cancelled reader or stalled socket must never look
    // like a clean EOF, even if a prefix has already been sent.
    let body = stream::try_unfold(
        (rx, task, app.stop, revoked),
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
        Body::from_stream(body),
    )
        .into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Options {
    after_id: u64,
    limit: Option<usize>,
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
}

impl Reader {
    fn visit(
        &mut self,
        start: u64,
        provisional: bool,
        data: Trade,
        cancelled: &impl Fn() -> bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!cancelled(), "Trade replay cancelled");
        let Some(id) = data.id.number() else {
            self.discontinuity = true;
            anyhow::bail!("Expected a numeric trade ID");
        };
        self.latest = Some(id);
        if id <= self.after && self.page.records.is_empty() {
            return Ok(());
        }
        if self.page.records.len() == self.limit {
            self.page.has_more = true;
            return Ok(());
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
        Ok(())
    }
}

fn read_page(
    dir: PathBuf,
    sealed: Vec<Snapshot>,
    open: Option<OpenTrades>,
    after: u64,
    limit: usize,
    cancelled: impl Fn() -> bool,
) -> Result<Page, ApiError> {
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
        if let Err(err) = scan_trades(&dir, &snapshot, |_, trade, _| {
            reader.visit(snapshot.start_ms, false, trade, &cancelled)
        }) {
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
        } else if let Err(err) = window.replay(|line| {
            if reader.page.records.len() == limit {
                reader.page.has_more = true;
                anyhow::ensure!(!cancelled(), "Trade replay cancelled");
                return Ok(());
            }
            reader.visit(start, true, serde_json::from_slice(line)?, &cancelled)
        }) {
            return Err(if reader.discontinuity || cancelled() {
                conflict()
            } else {
                err.into()
            });
        }
    }
    if reader.page.records.is_empty() && reader.latest != Some(after) {
        return Err(conflict());
    }
    Ok(reader.page)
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
            "Use a numeric after_id and limit between 1 and 4000",
        )
    };
    let Query(options) = query.map_err(|_| invalid())?;
    let limit = options.limit.unwrap_or(1000);
    if !(1..=4000).contains(&limit) {
        return Err(invalid());
    }
    let sub = app.engine.stream_config(&id).await?;
    if sub.exchange != "binance" || !sub.feed.is_trade() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "ID replay requires Binance trades or agg_trades",
        ));
    }
    let permit = slot()?;
    let open = app.engine.open_trades(&id).await?;
    let to = open.as_ref().map_or(u64::MAX, |w| w.start_ms);
    let (dir, sealed) = app
        .engine
        .replay_snapshots(&id, to, options.after_id, limit)
        .await?;
    let cancel = app.stop.child_token();
    let _guard = cancel.clone().drop_guard();
    let task = app.jobs.spawn_blocking(move || {
        let _permit = permit;
        read_page(dir, sealed, open, options.after_id, limit, || {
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
        storage::Store,
    };

    // Two public Binance captures with a known gap between the pages.
    #[test]
    fn replay_never_skips_missing_ids_or_duplicates_a_boundary() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let sub = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let mut store = Store::open(dir.path(), &sub, rows[0].received_ms, IdPolicy::Sequential)?;
        for row in &rows {
            assert!(store.append(row)?);
        }
        let id = |n: usize| rows[n].id.number().unwrap();
        let run = |after, limit| {
            read_page(
                dir.path().to_path_buf(),
                store.snapshots().to_vec(),
                store.open_trades().unwrap(),
                after,
                limit,
                || false,
            )
        };
        let page = run(id(0) - 1, 3).unwrap();
        assert_eq!(page.records.len(), 3);
        assert!(!page.records[0].provisional);
        assert_eq!(page.next_after_id, id(2));
        assert!(page.has_more);
        let next = run(page.next_after_id, 1).unwrap();
        assert_eq!(next.records[0].data.id.number(), Some(id(3)));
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
}
