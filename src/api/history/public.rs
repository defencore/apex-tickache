//! Public endpoints have venue-specific row limits. Never imply that a
//! short page covers a full interval or use these downloads for recovery.
use super::queue::{Job, Permit};
use super::{ApiError, App, Request};
use crate::{
    exchange::{
        PageControl, PageInput, PublicPages, RestThrottle, history_metrics, history_trades,
    },
    model::Record,
};
use anyhow::{Result, ensure};
use axum::http::StatusCode;
use flate2::{Compression, write::GzEncoder};
use reqwest::Client;
use std::{io::Write, sync::atomic::Ordering::Relaxed};
use tokio_util::sync::CancellationToken;

pub(super) struct Payload {
    pub gzip: Vec<u8>,
    pub first: u64,
    pub last: u64,
    pub count: usize,
}

// Keep the venue's original page allocation. Wrap each record lazily on the
// compression thread so the HTTP executor never builds a second full page.
type Records = Box<dyn ExactSizeIterator<Item = Record> + Send>;

#[async_trait::async_trait]
impl PageControl for Permit {
    async fn before_page(&self) {
        // The surrounding export selects cancellation, revocation and stop.
        self.job.wait_input().await;
        if self.yield_to_waiter() {
            self.job.wait_turn().await;
            self.job.wait_input().await;
        }
    }

    fn input(&self) -> std::sync::Arc<dyn PageInput> {
        self.job.clone()
    }
}

#[async_trait::async_trait]
impl PageInput for Job {
    async fn charge(&self, bytes: u64) {
        self.add_bytes(bytes);
        self.throttle(bytes).await;
    }
}

async fn records(app: &App, client: &Client, q: &Request, slot: &Permit) -> Result<Records> {
    let mut pages = PublicPages::new(Some(slot));
    let rows: Records = if q.feed.is_trade() {
        let adapter = app
            .engine
            .history_adapter(&q.exchange)
            .ok_or_else(|| anyhow::anyhow!("Unknown exchange"))?;
        let trades = history_trades::load(adapter, client, q, &mut pages).await?;
        Box::new(trades.into_iter().map(Record::Trade))
    } else {
        let samples = history_metrics::load(
            client,
            &q.exchange,
            &q.symbol,
            q.feed,
            q.from_ms,
            q.window().end,
            &mut pages,
        )
        .await?;
        Box::new(samples.into_iter().map(Record::Observation))
    };
    ensure!(rows.len() <= 10_000, "Unexpected public history page size");
    slot.job.partial.store(pages.partial, Relaxed);
    *slot.job.pagination.lock().unwrap() = pages.pagination;
    Ok(rows)
}

pub(super) fn pagination_headers(
    mut response: axum::http::response::Builder,
    pagination: Option<history_trades::Pagination>,
) -> axum::http::response::Builder {
    if let Some(page) = pagination {
        response = response.header("x-history-stop-reason", page.stop_reason.as_str());
        if let Some(id) = page.next_after_id {
            response = response.header("x-history-next-after-id", id);
        }
        if page.id_gap {
            response = response.header("x-history-id-gap", "true");
        }
    }
    response
}

fn upstream(err: anyhow::Error) -> ApiError {
    if let Some(limit) = err.downcast_ref::<RestThrottle>() {
        return ApiError::rate_limited(limit.retry_after_secs(), limit.to_string());
    }
    if err.is::<tokio::time::error::Elapsed>()
        || err
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_timeout)
    {
        return ApiError::new(
            StatusCode::GATEWAY_TIMEOUT,
            "Historical API timed out. Retry a shorter interval.",
        );
    }
    ApiError::new(
        StatusCode::BAD_GATEWAY,
        "The exchange could not supply this history. Check the symbol, interval and venue limits.",
    )
}

fn encode(rows: Records, q: &Request, job: &Job, cancel: CancellationToken) -> Result<Payload> {
    let mut budget = job.cpu_budget_with_cancel(cancel.clone());
    let mut out = GzEncoder::new(Vec::new(), Compression::fast());
    let mut bytes = Vec::with_capacity(64 * 1024);
    let mut first = u64::MAX;
    let mut last = 0;
    let count = rows.len();
    for row in rows {
        row.validate_history(q.feed)?;
        let stamp = row.source_ms().unwrap_or_default();
        ensure!(
            q.window().contains(&stamp) && stamp >= last,
            "Invalid history timestamp or ordering"
        );
        first = first.min(stamp);
        last = stamp;
        serde_json::to_writer(&mut bytes, &row)?;
        bytes.push(b'\n');
        if bytes.len() >= 64 * 1024 {
            out.write_all(&bytes)?;
            bytes.clear();
            budget.pace();
            ensure!(!cancel.is_cancelled(), "History export cancelled");
        }
    }
    out.write_all(&bytes)?;
    let gzip = out.finish()?;
    super::queue::OutputHash::default().encode(job, &gzip, true, &mut budget)?;
    budget.pace();
    job.add_output(gzip.len() as u64);
    job.add_rows(count as u64);
    Ok(Payload {
        gzip,
        count,
        first,
        last,
    })
}

// Open-ended individual trades use a moving upper bound with a hard 24h
// limit. A request can cross the limit while queued or while paging. Never
// serve a silently clipped tail, including an apparently empty latest page.
fn check_latest(q: &Request, now: u64) -> Result<(), ApiError> {
    if q.to_ms.is_none() && (now <= q.from_ms || now > q.window().end) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Recent trades require a start within the last 24 hours. Update from_ms or set an explicit to_ms.",
        ));
    }
    Ok(())
}

pub(super) async fn load(
    app: &App,
    revoked: &CancellationToken,
    client: &Client,
    q: &Request,
    slot: Permit,
) -> Result<Payload, ApiError> {
    check_latest(q, crate::model::now_ms())?;
    let rows = tokio::select! {
        biased;
        _ = app.stop.cancelled() => return Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => return Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        _ = slot.job.cancel.cancelled() => return Err(super::queue::cancelled()),
        result = records(app, client, q, &slot) => result,
    }
    .map_err(|err| {
        tracing::warn!(exchange = q.exchange, feed = ?q.feed, %err, "Public history request failed");
        upstream(err)
    })?;
    check_latest(q, crate::model::now_ms())?;
    // An exhausted cursor is a valid continuation. Preserve the stop
    // reason on an empty gzip member rather than reporting a missing source.
    if rows.len() == 0 && q.after_id.is_none() {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "No public records in this interval. Check the exchange's retention or try a recent range.",
        ));
    }
    let q = q.clone();
    let cancelled = slot.job.cancel.clone();
    let cancel = cancelled.child_token();
    let _guard = cancel.clone().drop_guard();
    let worker = tokio::task::spawn_blocking(move || {
        let result = encode(rows, &q, &slot.job, cancel);
        drop(slot);
        result
    });
    let payload = tokio::select! {
        _=app.stop.cancelled()=>return Err(super::queue::cancelled()),
        _=revoked.cancelled()=>return Err(ApiError::new(StatusCode::UNAUTHORIZED,"Token revoked")),
        result=worker=>result.map_err(anyhow::Error::from)?,
    };
    if cancelled.is_cancelled() {
        return Err(super::queue::cancelled());
    }
    if revoked.is_cancelled() {
        return Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked"));
    }
    payload.map_err(|err| {
        tracing::warn!(%err, "Public history validation failed");
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "Unexpected exchange data. Export failed validation.",
        )
    })
}

#[test]
fn latest_trade_range_must_still_be_valid_at_retrieval() -> Result<()> {
    use crate::exchange::archives::DAY;
    let from = crate::exchange::recorded_trades()[0].trade_ms;
    let mut request: Request = serde_json::from_value(serde_json::json!({
        "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
        "feed":"trades", "source":"recent", "from_ms":from
    }))?;
    check_latest(&request, from + DAY - 1).unwrap();
    check_latest(&request, from + DAY).unwrap();
    for now in [from - 1, from, from + DAY + 1] {
        assert_eq!(
            check_latest(&request, now).unwrap_err().0,
            StatusCode::BAD_REQUEST
        );
    }
    request.to_ms = Some(from + DAY);
    check_latest(&request, from + DAY + 1).unwrap();
    Ok(())
}

#[test]
fn rate_limit_reports_the_remaining_deadline() {
    let limit = RestThrottle(std::time::Instant::now() + std::time::Duration::from_secs(30));
    let error = upstream(anyhow::Error::new(limit).context("Public trades"));
    assert_eq!(error.0, StatusCode::TOO_MANY_REQUESTS);
    assert!(matches!(error.2, Some(1..=30)));
}

#[tokio::test]
async fn public_pages_charge_input_and_yield_to_higher_priority() -> Result<()> {
    use crate::{api::history::queue::Queue, exchange::archives::Priority};
    use tokio::time::{Duration, timeout};

    let data = include_bytes!("../../../tests/data/futures-trades.json");
    let stamp = crate::exchange::recorded_trades()[0].trade_ms;
    let request: Request = serde_json::from_value(serde_json::json!({
        "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
        "feed":"trades", "source":"recent", "from_ms":stamp, "to_ms":stamp+1,
        "priority":"low"
    }))?;
    let mut plan = request.plan(stamp + 1)?;
    let queue = Queue::configured()?;
    let slot = queue.submit(&plan, true).unwrap();
    slot.job.wait_turn().await;
    slot.input().charge(data.len() as u64).await;
    assert_eq!(slot.view().unwrap()["downloaded_bytes"], data.len());
    plan.request.priority = Priority::High;
    let urgent = queue.submit(&plan, true).unwrap();
    let mut page = slot.before_page();
    assert!(futures_util::poll!(&mut page).is_pending());
    let limit = Duration::from_secs(3);
    timeout(limit, urgent.job.wait_turn()).await?;
    assert_eq!(slot.view().unwrap()["state"], "queued");
    drop(urgent);
    timeout(limit, page).await?;
    assert_eq!(slot.view().unwrap()["state"], "running");
    Ok(())
}

#[test]
fn lazy_page_keeps_every_trade_and_its_original_order() -> Result<()> {
    use crate::{api::history::queue::Queue, model::Trade};
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::io::Read;

    let venues: Vec<Value> =
        serde_json::from_str(include_str!("../../../tests/data/venue-trades.json"))?;
    let page = venues
        .iter()
        .find(|v| v["stream"] == "bybit-futures-BTCUSDT-trades")
        .unwrap();
    let trades: Vec<Trade> = serde_json::from_value(page["trades"].clone())?;
    let first = trades.first().unwrap().trade_ms;
    let last = trades.last().unwrap().trade_ms;
    let request: Request = serde_json::from_value(json!({
        "exchange":"bybit", "market":"futures", "symbol":"BTCUSDT",
        "feed":"trades", "source":"recent", "from_ms":first, "to_ms":last+1
    }))?;
    let plan = request.plan(last + 1)?;
    let slot = Queue::configured()?.submit(&plan, false).unwrap();
    let rows: Records = Box::new(trades.into_iter().map(Record::Trade));
    let count = rows.len();
    let result = encode(rows, &plan.request, &slot.job, CancellationToken::new())?;
    let end = result.gzip.len() as u64;
    assert!(slot.job.digest_blocks(end - 1).is_empty());
    let digest = slot.job.digest_blocks(end);
    assert_eq!(digest.len(), 1);
    assert_eq!(
        digest[0].sha256,
        <[u8; 32]>::from(Sha256::digest(&result.gzip))
    );
    assert_eq!(
        (result.first, result.last, result.count),
        (first, last, count)
    );
    let mut text = String::new();
    flate2::read::GzDecoder::new(result.gzip.as_slice()).read_to_string(&mut text)?;
    let decoded: Vec<Value> = text
        .lines()
        .map(serde_json::from_str)
        .collect::<serde_json::Result<_>>()?;
    assert_eq!(Value::Array(decoded), page["trades"]);
    Ok(())
}
