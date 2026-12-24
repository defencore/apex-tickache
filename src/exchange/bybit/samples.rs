//! Independent V5 REST snapshots. No previous book or ticker state is needed
//! to interpret an observation, including the first sample after a reconnect.
use super::super::ticker::{Output, Tick};
use super::{Bybit, Rest, category, decode, deserialize_ms, epoch_ms};
use crate::{
    engine::Sink,
    model::{Feed, MarketData, Observation, Subscription, TradeId},
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::time::{Duration, Instant};
use tokio::time::sleep_until;

const ORDER_BOOK: &str = "https://api.bybit.com/v5/market/orderbook";
const TICKERS: &str = "https://api.bybit.com/v5/market/tickers";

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

fn order_book(bytes: &[u8], wire: &str, depth: usize, received_ms: u64) -> Result<Observation> {
    let (book, _) = decode::<Book>(bytes)?;
    ensure!(book.s == wire, "Unexpected Bybit order book symbol");
    ensure!(
        book.b.len() <= depth && book.a.len() <= depth,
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

pub(in crate::exchange) fn ticker(
    bytes: &[u8],
    wire: &str,
    received: Instant,
    received_ms: u64,
) -> Result<Tick> {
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
    Ok(Tick {
        received,
        received_ms,
        // REST tickers have a server response timestamp, no per-field update time.
        source_ms: server_time,
        event_ms: None,
        open_interest: MarketData::OpenInterest {
            // Bybit openInterest represents both sides, in the base coin for linear contracts.
            open_interest: row.open_interest,
            quantity_unit: "base".into(),
        },
        mark_price: MarketData::MarkPrice {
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
        let depth = usize::from(config.depth.unwrap_or(5));
        let mut url = reqwest::Url::parse(if is_book { ORDER_BOOK } else { TICKERS })?;
        url.query_pairs_mut()
            .append_pair("category", category(config.market))
            .append_pair("symbol", wire);
        if is_book {
            url.query_pairs_mut()
                .append_pair("limit", &depth.to_string());
            return poll(&self.rest, &url, wire, depth, Output::Direct(sink)).await;
        }
        self.tickers
            .follow(config, wire, sink, |publisher| {
                let rest = self.rest.clone();
                let wire = wire.to_owned();
                async move { poll(&rest, &url, &wire, depth, Output::Ticker(publisher)).await }
            })
            .await
    }
}

async fn poll(
    rest: &Rest,
    url: &reqwest::Url,
    wire: &str,
    depth: usize,
    mut output: Output<'_>,
) -> Result<()> {
    let mut first = true;
    loop {
        let next = Instant::now() + Duration::from_secs(1);
        let sink = match &output {
            Output::Direct(sink) => Some(&**sink),
            Output::Ticker(_) => None,
        };
        let (body, received, received_ms) = rest.request(url, 64 << 10, sink).await?;
        match &mut output {
            Output::Direct(sink) => {
                let row = order_book(&body, wire, depth, received_ms)?;
                if first {
                    sink.connected();
                    first = false;
                }
                sink.observe(row, received).await?;
            }
            Output::Ticker(publisher) => {
                publisher.publish(ticker(&body, wire, received, received_ms)?)
            }
        }
        sleep_until(next.into()).await;
    }
}
