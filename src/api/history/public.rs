//! Public endpoints have venue-specific row limits. Never imply that a
//! short page covers a full interval or use these downloads for recovery.
use super::queue::{Job, Permit};
use super::{ApiError, App, Client, Request};
use crate::{
    exchange::{history_metrics, history_trades},
    model::Record,
};
use anyhow::{Result, ensure};
use axum::http::StatusCode;
use flate2::{Compression, write::GzEncoder};
use std::{io::Write, time::Duration};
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

async fn records(app: &App, client: &Client, q: &Request) -> Result<Records> {
    let rows: Records = if q.feed.is_trade() {
        let adapter = app
            .engine
            .history_adapter(&q.exchange)
            .ok_or_else(|| anyhow::anyhow!("Unknown exchange"))?;
        let trades = history_trades::load(
            adapter,
            client,
            &q.exchange,
            q.market,
            &q.symbol,
            q.feed,
            q.window(),
        )
        .await?;
        Box::new(trades.into_iter().map(Record::Trade))
    } else {
        let samples = history_metrics::load(
            client,
            &q.exchange,
            &q.symbol,
            q.feed,
            q.from_ms,
            q.window().end,
        )
        .await?;
        Box::new(samples.into_iter().map(Record::Observation))
    };
    ensure!(rows.len() <= 10_000, "Unexpected public history page size");
    Ok(rows)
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
    job.add_output(gzip.len() as u64);
    job.add_rows(count as u64);
    Ok(Payload {
        gzip,
        count,
        first,
        last,
    })
}

pub(super) async fn load(
    app: &App,
    revoked: &CancellationToken,
    client: &Client,
    q: &Request,
    slot: Permit,
) -> Result<Payload, ApiError> {
    let rows = tokio::select! {
        _ = app.stop.cancelled() => return Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => return Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        _ = slot.job.cancel.cancelled() => return Err(super::queue::cancelled()),
        result = tokio::time::timeout(Duration::from_secs(120), records(app, client, q)) => result,
    }
    .map_err(|_| ApiError::new(StatusCode::GATEWAY_TIMEOUT, "Historical API timed out. Retry a shorter interval."))?
    .map_err(|err| {
        tracing::warn!(exchange = q.exchange, feed = ?q.feed, %err, "Public history request failed");
        ApiError::new(StatusCode::BAD_GATEWAY, "The exchange could not supply this history. Check the symbol, interval and venue limits.")
    })?;
    if rows.len() == 0 {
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
fn lazy_page_keeps_every_trade_and_its_original_order() -> Result<()> {
    use crate::{api::history::queue::Queue, model::Trade};
    use serde_json::{Value, json};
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
    let slot = Queue::configured()?.submit(&plan, true).unwrap();
    let rows: Records = Box::new(trades.into_iter().map(Record::Trade));
    let count = rows.len();
    let result = encode(rows, &plan.request, &slot.job, CancellationToken::new())?;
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
