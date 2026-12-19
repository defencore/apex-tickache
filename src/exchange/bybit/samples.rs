//! Independent V5 REST snapshots. No previous book or ticker state is needed
//! to interpret an observation, including the first sample after a reconnect.
use super::{Bybit, category, decode, deserialize_ms, epoch_ms};
use crate::{
    engine::Sink,
    model::{Feed, MarketData, Observation, Subscription, TradeId, now_ms},
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use std::time::{Duration, Instant};
use tokio::time::sleep_until;

const ORDER_BOOK: &str = "https://api.bybit.com/v5/market/orderbook";
const TICKERS: &str = "https://api.bybit.com/v5/market/tickers";
const DEPTH: usize = 5;

#[derive(Deserialize)]
struct Book {
    s: String,
    b: Vec<[String; 2]>,
    a: Vec<[String; 2]>,
    u: u64,
    #[serde(deserialize_with = "deserialize_ms")]
    ts: u64,
    cts: Option<u64>,
}

#[derive(Deserialize)]
struct Tickers {
    category: String,
    list: Vec<Ticker>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ticker {
    symbol: String,
    mark_price: String,
    open_interest: String,
    index_price: Option<String>,
    funding_rate: Option<String>,
    next_funding_time: Option<String>,
}

fn order_book(bytes: &[u8], wire: &str, received_ms: u64) -> Result<Observation> {
    let (book, _) = decode::<Book>(bytes)?;
    ensure!(book.s == wire, "Unexpected Bybit order book symbol");
    ensure!(
        book.b.len() <= DEPTH && book.a.len() <= DEPTH,
        "Oversized Bybit order book"
    );
    let matching = book.cts.filter(|&ms| ms != 0).map(epoch_ms).transpose()?;
    Ok(Observation {
        id: TradeId::Numeric(book.u),
        source_ms: Some(matching.unwrap_or(book.ts)),
        event_ms: matching.map(|_| book.ts),
        received_ms,
        data: MarketData::OrderBook {
            bids: book.b,
            asks: book.a,
            quantity_unit: "base".into(),
        },
    })
}

fn ticker(bytes: &[u8], wire: &str, feed: Feed, received_ms: u64) -> Result<Observation> {
    let (response, server_time) = decode::<Tickers>(bytes)?;
    ensure!(
        response.category == "linear" && response.list.len() == 1,
        "Expected a single Bybit linear ticker"
    );
    let row = response
        .list
        .into_iter()
        .next()
        .context("Missing Bybit ticker")?;
    ensure!(row.symbol == wire, "Unexpected Bybit ticker symbol");
    let data = match feed {
        Feed::OpenInterest => MarketData::OpenInterest {
            // Bybit openInterest represents both sides, in the base coin for linear contracts.
            open_interest: row.open_interest,
            quantity_unit: "base".into(),
        },
        Feed::MarkPrice => MarketData::MarkPrice {
            mark_price: row.mark_price,
            index_price: row.index_price.filter(|v| !v.is_empty()),
            funding_rate: row.funding_rate.filter(|v| !v.is_empty()),
            next_funding_ms: row
                .next_funding_time
                .filter(|v| !v.is_empty())
                .map(|v| epoch_ms(v.parse()?))
                .transpose()
                .context("Invalid Bybit next funding time")?,
        },
        _ => bail!("Unsupported Bybit ticker projection"),
    };
    Ok(Observation {
        id: TradeId::Absent,
        // REST tickers have a server response timestamp, no per-field update time.
        source_ms: server_time,
        event_ms: None,
        received_ms,
        data,
    })
}

impl Bybit {
    pub(super) async fn sample(
        &self,
        config: &Subscription,
        wire: &str,
        sink: &mut Sink,
    ) -> Result<()> {
        let is_book = config.feed == Feed::OrderBook;
        let mut url = reqwest::Url::parse(if is_book { ORDER_BOOK } else { TICKERS })?;
        url.query_pairs_mut()
            .append_pair("category", category(config.market))
            .append_pair("symbol", wire);
        if is_book {
            url.query_pairs_mut()
                .append_pair("limit", &DEPTH.to_string());
        }
        let mut first = true;
        loop {
            let next = Instant::now() + Duration::from_secs(1);
            let body = self.request(&url).await?;
            let received = Instant::now();
            let received_ms = now_ms();
            ensure!(body.len() <= 64 * 1024, "Oversized Bybit snapshot");
            let row = if is_book {
                order_book(&body, wire, received_ms)?
            } else {
                ticker(&body, wire, config.feed, received_ms)?
            };
            if first {
                sink.connected();
                first = false;
            }
            sink.observe(row, received).await?;
            sleep_until(next.into()).await;
        }
    }
}
