//! Authenticated, demand-driven NDJSON. A socket only holds its cursor and
//! the current frame. Replay storage belongs to the writer, shared by readers.
use super::{ApiError, App};
use crate::engine::live::{Cursor, Reader};
use axum::{
    Extension,
    body::{Body, Bytes},
    extract::{Path, Query, State},
    http::{StatusCode, header},
    response::Response,
};
use futures_util::{StreamExt, stream};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{convert::Infallible, time::Duration};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_util::sync::CancellationToken;

static CONNECTIONS: Semaphore = Semaphore::const_new(32);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Options {
    after: Option<String>,
    limit: Option<u16>,
}

fn line(value: Value) -> Bytes {
    let mut data = value.to_string();
    data.push('\n');
    data.into()
}

struct Connection {
    reader: Reader,
    ready: Option<Bytes>,
    remaining: Option<u16>,
    revoked: CancellationToken,
    stop: CancellationToken,
    _slot: SemaphorePermit<'static>,
}

impl Connection {
    async fn next(&mut self) -> Option<Bytes> {
        if self.remaining == Some(0) || self.stop.is_cancelled() || self.revoked.is_cancelled() {
            return None;
        }
        if let Some(ready) = self.ready.take() {
            return Some(ready);
        }
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => None,
            _ = self.revoked.cancelled() => None,
            result = self.reader.next() => match result {
                Ok(Some(frame)) => {
                    if frame.is_record() && let Some(left) = &mut self.remaining {
                        *left -= 1;
                    }
                    Some(frame.bytes)
                }
                Ok(None) => None,
                Err(reason) => {
                    self.remaining = Some(0);
                    Some(line(json!({"type":"reset","reason":reason})))
                }
            },
            _ = tokio::time::sleep(Duration::from_secs(15)) => {
                Some(Bytes::from_static(b"{\"type\":\"heartbeat\"}\n"))
            },
        }
    }
}

pub(super) async fn connect(
    State(app): State<App>,
    Path(id): Path<String>,
    Query(options): Query<Options>,
    Extension(revoked): Extension<CancellationToken>,
) -> Result<Response, ApiError> {
    if options.limit.is_some_and(|n| !(1..=1000).contains(&n)) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "limit must be between 1 and 1000",
        ));
    }
    let after = options.after.as_deref().map(Cursor::parse).transpose()?;
    let slot = CONNECTIONS
        .try_acquire()
        .map_err(|_| ApiError::new(StatusCode::TOO_MANY_REQUESTS, "Too many live readers"))?;
    let (feed, reader) = app.engine.live(&id, after).await?;
    let ready = line(json!({
        "type":"ready", "id":id, "cursor":reader.cursor.to_string(),
        "schema_version":if feed.is_trade() {1} else {2},
    }));
    let connection = Connection {
        reader,
        ready: Some(ready),
        remaining: options.limit,
        revoked,
        stop: app.stop,
        _slot: slot,
    };
    let body = stream::unfold(connection, |mut state| async move {
        let frame = state.next().await?;
        Some((frame, state))
    })
    .map(Ok::<_, Infallible>);
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(body))
        .map_err(anyhow::Error::from)?)
}
