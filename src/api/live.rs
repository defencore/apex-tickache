//! Authenticated, demand-driven NDJSON. A socket only holds its cursor and
//! the current frame. Replay storage belongs to the writer, shared by readers.
use super::{ApiError, App};
use crate::engine::live::{ConnectError, Cursor, Delivery, Reader, Source};
use crate::model::Feed;
use axum::{
    Extension, Json,
    body::{Body, Bytes},
    extract::{Path, Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::{Stream, StreamExt, stream};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{convert::Infallible, time::Duration};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_util::sync::CancellationToken;

static CONNECTIONS: Semaphore = Semaphore::const_new(32);
const STALL: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Options {
    after: Option<String>,
    #[serde(default)]
    delivery: Delivery,
    limit: Option<u16>,
}

fn line(value: Value) -> Bytes {
    let mut data = value.to_string();
    data.push('\n');
    data.into()
}

// A live cursor is opaque. The caller alone knows the last processed trade
// or candle. Offer compatible recovery paths, never a guessed checkpoint.
struct Recovery {
    id: String,
    source: Source,
    delivery: Delivery,
}

impl Recovery {
    fn paths(&self) -> Value {
        let prefix = format!("/subscriptions/{}", self.id);
        let mode = if self.delivery == Delivery::Admitted {
            "?delivery=admitted"
        } else {
            ""
        };
        let mut paths = json!({
            "live_path":format!("{prefix}/live{mode}"),
            "snapshots_path":format!("{prefix}/snapshots"),
        });
        if crate::storage::OpenWindow::supports(self.source.feed) {
            paths["open_path"] = format!("{prefix}/open").into();
        }
        if self.source.feed.is_trade() {
            paths["bootstrap_path"] = format!("{prefix}/bootstrap").into();
            if self.source.id_replay {
                paths["replay_path"] = format!("{prefix}/replay").into();
            }
        }
        if self.source.feed == Feed::OrderBookL2 {
            paths["awaiting_snapshot"] = true.into();
        }
        paths
    }
}

struct Connection {
    reader: Reader,
    recovery: Recovery,
    ready: Option<Bytes>,
    remaining: Option<u16>,
    _slot: SemaphorePermit<'static>,
}

impl Connection {
    async fn next(&mut self) -> Option<Bytes> {
        if self.remaining == Some(0) {
            return None;
        }
        if let Some(ready) = self.ready.take() {
            return Some(ready);
        }
        tokio::select! {
            biased;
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
                    Some(line(json!({"type":"reset","reason":reason,"recovery":self.recovery.paths()})))
                }
            },
            _ = tokio::time::sleep(Duration::from_secs(15)) => {
                Some(Bytes::from_static(b"{\"type\":\"heartbeat\"}\n"))
            },
        }
    }
}

fn live_body(
    frames: impl Stream<Item = Bytes> + Send + 'static,
    stop: CancellationToken,
    revoked: CancellationToken,
    stall: Duration,
) -> Body {
    let body = super::leased_stream(frames, stop, revoked, stall, None);
    Body::from_stream(body.map(Ok::<_, Infallible>))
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
    let (source, reader) = match app.engine.live(&id, after, options.delivery).await {
        Ok(joined) => joined,
        Err(ConnectError::Service(error)) => return Err(error.into()),
        Err(ConnectError::Cursor(source)) => {
            let recovery = Recovery {
                id,
                source,
                delivery: options.delivery,
            };
            return Ok((StatusCode::CONFLICT, Json(json!({
                "error":"Cursor unavailable. Reconnect without after and reconcile retained snapshots.",
                "recovery": recovery.paths()
            }))).into_response());
        }
    };
    let mut ready = json!({
        "type":"ready", "id":id, "cursor":reader.resume_cursor().to_string(),
        "schema_version":if source.feed.is_trade() {1} else {2},
    });
    if reader.awaiting_snapshot() {
        ready["awaiting_snapshot"] = json!(true);
    }
    if let Some(through) = reader.replay_through {
        ready["replay_through"] = json!(through.to_string());
    }
    if options.delivery == Delivery::Admitted {
        ready["delivery"] = json!("admitted");
    }
    let connection = Connection {
        reader,
        recovery: Recovery {
            id,
            source,
            delivery: options.delivery,
        },
        ready: Some(line(ready)),
        remaining: options.limit,
        _slot: slot,
    };
    let body = stream::unfold(connection, |mut state| async move {
        let frame = state.next().await?;
        Some((frame, state))
    });
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header("x-accel-buffering", "no")
        .body(live_body(body, app.stop, revoked, STALL))
        .map_err(anyhow::Error::from)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn recovery_only_offers_paths_available_for_the_feed() {
        for (feed, id) in [
            (Feed::Trades, "bybit-futures-BTCUSDT-trades"),
            (Feed::Kline, "bybit-futures-BTCUSDT-kline-1m"),
            (
                Feed::OrderBookL2,
                "bybit-futures-BTCUSDT-order_book_l2-d200",
            ),
            (Feed::BookTicker, "binance-futures-BTCUSDT-book_ticker"),
        ] {
            let paths = Recovery {
                id: id.into(),
                source: Source {
                    feed,
                    id_replay: false,
                },
                delivery: Delivery::Admitted,
            }
            .paths();
            assert_eq!(
                paths["live_path"],
                format!("/subscriptions/{id}/live?delivery=admitted")
            );
            assert_eq!(
                paths["snapshots_path"],
                format!("/subscriptions/{id}/snapshots")
            );
            assert!(paths.get("replay_path").is_none());
            assert_eq!(paths.get("bootstrap_path").is_some(), feed == Feed::Trades);
            assert_eq!(
                paths.get("open_path").is_some(),
                matches!(feed, Feed::Trades | Feed::Kline)
            );
            assert_eq!(
                paths.get("awaiting_snapshot").is_some(),
                feed == Feed::OrderBookL2
            );
        }
    }

    #[tokio::test]
    async fn an_unpolled_response_releases_its_reader_without_sending_stale_frames() {
        for rotate in [false, true] {
            let slots = Arc::new(Semaphore::new(1));
            let slot = slots.clone().try_acquire_owned().unwrap();
            let frames = stream::unfold(slot, |slot| async move {
                Some((line(json!({"type":"heartbeat"})), slot))
            });
            let revoked = CancellationToken::new();
            let stall = if rotate {
                STALL
            } else {
                Duration::from_millis(5)
            };
            let body = live_body(frames, CancellationToken::new(), revoked.clone(), stall);
            if rotate {
                revoked.cancel();
            }
            let _permit = tokio::time::timeout(Duration::from_secs(1), slots.acquire())
                .await
                .expect("reader stayed attached to an unpolled body")
                .unwrap();
            assert!(body.into_data_stream().next().await.is_none());
        }
    }
}
