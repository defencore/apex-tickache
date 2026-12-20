//! Opt-in, end-to-end checks of every public source advertised by the router.
//! Keep requests sequential and use small exchange files. A short interval
//! still requires downloading and decoding the entire underlying archive.
use super::{Body, Client, Feed, HttpRequest, ServiceExt, header, now_ms, tempdir, to_bytes};
use crate::model::{BookKind, MarketData, Record, TradeId, price};
use anyhow::{Context, Result, bail, ensure};
use flate2::read::MultiGzDecoder;
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    io::{BufRead, BufReader},
    time::Duration,
};

struct Case<'a> {
    exchange: &'a str,
    market: &'a str,
    source: &'a str,
    feed: Feed,
}

impl Case<'_> {
    fn sample(&self) -> Result<(&'static str, u64, Option<u64>)> {
        use Feed::*;
        let now = now_ms();
        if self.source == "recent" {
            let symbol = match (self.exchange, self.market) {
                ("hyperliquid", "spot") => "HYPEUSDC",
                ("hyperliquid", _) => "BTCUSD",
                _ => "SOLUSDT",
            };
            // A fixed end can exclude an entire latest-only page during a burst.
            return Ok((
                symbol,
                now - 300_000,
                (self.feed == AggTrades).then_some(now),
            ));
        }
        if self.source == "samples" {
            let end = now / 300_000 * 300_000 - 300_000;
            // Liquidations are sparse. Bound the hourly Gate and HTX queries.
            let minutes = match (self.feed, self.exchange) {
                (Liquidations, "bitget") => 16 * 60,
                (Liquidations, _) => 4 * 60,
                _ => 30,
            };
            return Ok(("BTCUSDT", end - minutes * 60_000, Some(end)));
        }
        ensure!(self.source == "archive", "No test for this source");
        let day = "2025-05-05T00:00:00Z";
        let (pair, time, seconds) = match (self.exchange, self.market, self.feed) {
            ("binance", _, BookTicker) => ("RENUSDT", "2023-07-12T00:00:00Z", 60),
            ("binance", _, Trades | AggTrades) | ("bybit" | "okx", _, Trades) => {
                ("YFIUSDT", day, 3600)
            }
            ("binance", _, _) => ("SOLUSDT", day, 3600),
            ("bitget" | "kucoin", _, _) => ("SOLUSDT", day, 180),
            ("gate", _, Trades | MarkPrice) => ("YFIUSDT", "2025-05-01T00:00:00Z", 3600),
            ("gate", _, _) => ("BTCUSDT", "2026-11-01T00:00:00Z", 45),
            ("bybit" | "okx", _, _) => ("YFIUSDT", "2026-10-19T00:00:10Z", 75),
            ("htx", _, Trades | MarkPrice) => ("SOLUSDT", "2026-10-19T00:00:00Z", 3600),
            ("htx", "spot", _) => ("YFIUSDT", "2026-10-18T16:00:02Z", 120),
            ("htx", "futures", _) => ("ZKUSDT", "2026-05-28T16:01:00Z", 120),
            _ => bail!("Choose a small, verified archive for this venue"),
        };
        let start = chrono::DateTime::parse_from_rfc3339(time)?.timestamp_millis() as u64;
        Ok((pair, start, Some(start + seconds * 1000)))
    }

    fn check(&self, row: &Record, replay: &mut Replay) -> Result<()> {
        row.validate_history(self.feed)?;
        let contracts = self.market == "futures"
            && matches!(self.exchange, "gate" | "htx" | "kucoin" | "mexc" | "okx");
        let unit = if contracts { "contracts" } else { "base" };
        match row {
            Record::Trade(t) => {
                ensure!(
                    t.quantity_unit.as_deref() == contracts.then_some("contracts"),
                    "Wrong fill unit"
                );
                let valid = match (self.exchange, self.market, self.source) {
                    ("binance" | "hyperliquid", _, _) => matches!(t.id, TradeId::Numeric(_)),
                    ("bybit", "spot", "archive") => matches!(t.id, TradeId::Absent),
                    ("mexc", "spot", "recent") => {
                        matches!(t.id, TradeId::Absent | TradeId::Text(_))
                    }
                    _ => matches!(t.id, TradeId::Text(_)),
                };
                ensure!(valid, "Wrong native ID type");
                if self.exchange == "binance" && self.feed == Feed::AggTrades {
                    ensure!(
                        matches!((t.first_id, t.last_id), (Some(a), Some(b)) if a <= b),
                        "Bad aggregate range"
                    );
                }
            }
            Record::Observation(o) => {
                let valid = match (self.exchange, self.feed) {
                    (
                        "binance" | "bybit",
                        Feed::OrderBook | Feed::OrderBookL2 | Feed::BookTicker,
                    ) => matches!(o.id, TradeId::Numeric(_)),
                    ("gate", Feed::OrderBook | Feed::BookTicker) => {
                        matches!(o.id, TradeId::Absent | TradeId::Text(_))
                    }
                    _ => matches!(o.id, TradeId::Absent),
                };
                ensure!(valid, "Wrong observation ID type");
                match &o.data {
                    MarketData::OrderBook { quantity_unit, .. }
                    | MarketData::OrderBookL2 { quantity_unit, .. }
                    | MarketData::BookTicker { quantity_unit, .. }
                    | MarketData::Liquidations { quantity_unit, .. }
                    | MarketData::OpenInterest { quantity_unit, .. } => {
                        ensure!(quantity_unit == unit, "Wrong observation unit")
                    }
                    MarketData::MarkPrice { .. }
                        if self.exchange != "gate" || self.source != "archive" =>
                    {
                        ensure!(
                            o.source_ms.is_some_and(|ms| ms % 60_000 == 59_999),
                            "Expected a completed mark candle"
                        );
                    }
                    _ => (),
                }
                replay.apply(&o.data)?;
            }
        }
        Ok(())
    }
}

// Replay exported changes independently of the producer's Depth implementation.
// Decimal prices can have different scales in successive updates.
#[derive(Default)]
struct Replay([BTreeMap<(usize, String), String>; 2]);

impl Replay {
    fn apply(&mut self, data: &MarketData) -> Result<()> {
        let MarketData::OrderBookL2 {
            kind,
            depth,
            bids,
            asks,
            best_bid,
            best_ask,
            best_bid_qty,
            best_ask_qty,
            ..
        } = data
        else {
            return Ok(());
        };
        let snapshot = *kind == BookKind::Snapshot;
        for (index, levels, best, size) in [
            (0, bids, best_bid, best_bid_qty),
            (1, asks, best_ask, best_ask_qty),
        ] {
            let side = &mut self.0[index];
            if snapshot {
                side.clear();
            } else {
                ensure!(!side.is_empty(), "L2 starts without a checkpoint");
            }
            for [p, q] in levels {
                let (width, whole, fraction) = price(p);
                let key = (width, format!("{whole}.{fraction}"));
                if price(q) == price("0") {
                    ensure!(
                        !snapshot && side.remove(&key).is_some(),
                        "Unexpected deletion"
                    );
                } else {
                    let previous = side.insert(key, q.clone());
                    ensure!(!snapshot || previous.is_none(), "Duplicate snapshot price");
                }
            }
            ensure!(side.len() <= usize::from(*depth), "L2 depth exceeded");
            let ((_, p), q) = if index == 0 {
                side.last_key_value()
            } else {
                side.first_key_value()
            }
            .context("Empty L2 side")?;
            ensure!(
                price(p) == price(best) && price(q) == price(size),
                "Replayed quote mismatch"
            );
        }
        Ok(())
    }
}

async fn verify(client: &Client, case: &Case<'_>, feed: &str) -> Result<usize> {
    let (symbol, from, to) = case.sample()?;
    let mut uri = format!(
        "/api/v1/history/download?exchange={}&market={}&source={}&feed={feed}&symbol={symbol}&from_ms={from}",
        case.exchange, case.market, case.source
    );
    if let Some(to) = to {
        uri.push_str(&format!("&to_ms={to}"));
    }
    println!("GET {uri}");
    let request = HttpRequest::get(uri)
        .header(header::AUTHORIZATION, format!("Bearer {}", client.token))
        .body(Body::empty())?;
    let started = now_ms();
    let before = client.get("/history/jobs").await["limits"]["raw_cache_hits"].clone();
    let response = client.router.clone().oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 16 << 20).await?;
    if !parts.status.is_success() {
        bail!("HTTP {}: {}", parts.status, String::from_utf8_lossy(&bytes));
    }
    ensure!(
        parts
            .headers
            .get(header::CONTENT_TYPE)
            .is_some_and(|v| v == "application/gzip"),
        "Expected gzip"
    );
    let finished = now_ms();
    let cached = case.source == "archive"
        && client.get("/history/jobs").await["limits"]["raw_cache_hits"] != before;
    let earliest = if cached {
        started.saturating_sub(900_000)
    } else {
        started
    };
    let mut replay = Replay::default();
    let mut count = 0;
    let mut first = None;
    let mut last = 0;
    for line in BufReader::new(MultiGzDecoder::new(bytes.as_ref())).lines() {
        let raw: Value = serde_json::from_str(&line?)?;
        let row: Record = serde_json::from_value(raw.clone())?;
        ensure!(
            serde_json::to_value(&row)? == raw,
            "Row did not round-trip through the universal schema"
        );
        case.check(&row, &mut replay)
            .with_context(|| format!("Row {}", count + 1))?;
        let stamp = row.source_ms().context("Missing source time")?;
        ensure!(
            stamp >= from && to.map_or(stamp <= finished, |end| stamp < end),
            "Source time outside interval"
        );
        ensure!(
            (earliest..=finished).contains(&row.received_ms()),
            "Incorrect retrieval time"
        );
        ensure!(
            case.source == "archive" || stamp >= last,
            "Unordered REST records"
        );
        first.get_or_insert(stamp);
        last = stamp;
        count += 1;
    }
    let first = first.context("No rows returned")?;
    if case.source != "archive" {
        for (name, expected) in [
            ("x-history-rows", count as u64),
            ("x-history-first-ms", first),
            ("x-history-last-ms", last),
        ] {
            let value = parts
                .headers
                .get(name)
                .context(name)?
                .to_str()?
                .parse::<u64>()?;
            ensure!(value == expected, "Incorrect {name} header");
        }
    }
    Ok(count)
}

#[tokio::test]
#[ignore = "Downloads real historical data for every public source across all exchanges"]
async fn live_history_matrix() -> Result<()> {
    let dir = tempdir()?;
    let client = Client::open(dir.path()).await;
    let catalog = client.get("/history/sources").await;
    let mut seen = HashSet::new();
    let mut failures = Vec::new();
    let mut rows = 0;
    for venue in catalog["sources"].as_array().context("Missing sources")? {
        let exchange = venue["exchange"].as_str().context("Missing exchange")?;
        let market = venue["market"].as_str().context("Missing market")?;
        for option in venue["options"].as_array().context("Missing options")? {
            let source = option["source"].as_str().context("Missing source")?;
            let feed = option["feed"].as_str().context("Missing feed")?;
            let case = Case {
                exchange,
                market,
                source,
                feed: serde_json::from_value(option["feed"].clone())?,
            };
            ensure!(
                seen.insert((exchange, market, source, feed)),
                "Duplicate history option"
            );
            ensure!(
                option["schema_version"] == if case.feed.is_trade() { 1 } else { 2 },
                "Wrong schema version"
            );
            let result =
                tokio::time::timeout(Duration::from_secs(180), verify(&client, &case, feed)).await;
            match result {
                Ok(Ok(n)) => rows += n,
                Ok(Err(error)) => {
                    failures.push(format!("{exchange} {market} {source} {feed}: {error:#}"))
                }
                Err(_) => failures.push(format!("{exchange} {market} {source} {feed}: timeout")),
            }
        }
    }
    let subs = client.get("/subscriptions").await;
    client.close().await;
    println!(
        "{} / {} options, {rows} records",
        seen.len() - failures.len(),
        seen.len()
    );
    ensure!(
        subs["subscriptions"] == serde_json::json!([]),
        "Unexpected subscription"
    );
    for (source, minimum) in [("archive", 43), ("recent", 23), ("samples", 19)] {
        let count = seen.iter().filter(|s| s.2 == source).count();
        ensure!(
            count >= minimum,
            "Only {count} {source} options, expected at least {minimum}"
        );
    }
    ensure!(
        failures.is_empty(),
        "History failures:\n{}",
        failures.join("\n")
    );
    Ok(())
}
