//! Field numbers from mexcdevelop/websocket-proto. The aggre.deals
//! channel batches prints by time. Each item retains its own match ID.
use super::{
    Feed, Instant, Instruments, Market, MarketData, Observation, Pairs, Print, Result, Sink,
    TradeId, epoch_ms,
};
use anyhow::{Context, ensure};
use prost::Message;
use serde::Deserialize;

pub(super) fn pairs(body: &[u8]) -> Result<Instruments> {
    #[derive(Deserialize)]
    struct Info {
        symbols: Vec<Instrument>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Instrument {
        symbol: String,
        base_asset: String,
        quote_asset: String,
        status: String,
        is_spot_trading_allowed: bool,
    }
    let info: Info = serde_json::from_slice(body)?;
    let mut pairs = Pairs::default();
    for item in info.symbols {
        if item.status == "1" && item.is_spot_trading_allowed {
            pairs.add(&item.base_asset, &item.quote_asset, &item.symbol);
        }
    }
    Ok(pairs.finish())
}

#[derive(Message)]
struct Envelope {
    #[prost(string, tag = "1")]
    channel: String,
    #[prost(string, tag = "3")]
    symbol: String,
    #[prost(uint64, tag = "6")]
    sent: u64,
    #[prost(message, optional, tag = "313")]
    increments: Option<Increments>,
    #[prost(message, optional, tag = "315")]
    quote: Option<Quote>,
    #[prost(message, optional, tag = "314")]
    prints: Option<Prints>,
    #[prost(message, optional, tag = "303")]
    book: Option<Book>,
}
#[derive(Message)]
struct Increments {
    #[prost(message, repeated, tag = "1")]
    asks: Vec<Level>,
    #[prost(message, repeated, tag = "2")]
    bids: Vec<Level>,
    #[prost(string, tag = "4")]
    first: String,
    #[prost(string, tag = "5")]
    last: String,
    #[prost(uint64, tag = "6")]
    last_order: u64,
}

#[derive(Message)]
struct Quote {
    #[prost(string, tag = "1")]
    bid: String,
    #[prost(string, tag = "2")]
    bid_size: String,
    #[prost(string, tag = "3")]
    ask: String,
    #[prost(string, tag = "4")]
    ask_size: String,
    #[prost(string, tag = "5")]
    version: String,
    #[prost(uint64, tag = "6")]
    last_order: u64,
}

#[derive(Message)]
struct Prints {
    #[prost(message, repeated, tag = "1")]
    trades: Vec<Deal>,
}
#[derive(Message)]
struct Deal {
    #[prost(string, tag = "1")]
    price: String,
    #[prost(string, tag = "2")]
    quantity: String,
    #[prost(int32, tag = "3")]
    side: i32,
    #[prost(uint64, tag = "4")]
    time: u64,
    #[prost(string, tag = "5")]
    id: String,
}
#[derive(Message)]
struct Book {
    #[prost(message, repeated, tag = "1")]
    asks: Vec<Level>,
    #[prost(message, repeated, tag = "2")]
    bids: Vec<Level>,
    #[prost(string, tag = "4")]
    version: String,
    #[prost(uint64, optional, tag = "5")]
    last_order: Option<u64>,
}
#[derive(Message)]
struct Level {
    #[prost(string, tag = "1")]
    price: String,
    #[prost(string, tag = "2")]
    quantity: String,
}

fn levels(rows: Vec<Level>) -> Vec<[String; 2]> {
    rows.into_iter().map(|l| [l.price, l.quantity]).collect()
}

fn packet(body: &[u8], wire: &str, channel: &str) -> Result<Envelope> {
    let frame = Envelope::decode(body).context("Invalid MEXC Spot protobuf")?;
    ensure!(
        frame.symbol == wire && frame.channel == channel,
        "Unexpected MEXC Spot symbol or channel"
    );
    Ok(frame)
}

pub(super) fn diff(body: &[u8], wire: &str, channel: &str) -> Result<super::depth::Diff> {
    let frame = packet(body, wire, channel)?;
    let book = frame.increments.context("Missing MEXC Spot increment")?;
    Ok(super::depth::Diff {
        first: book.first.parse()?,
        last: book.last.parse()?,
        source: (book.last_order > 0)
            .then(|| epoch_ms(book.last_order))
            .transpose()?,
        sent: epoch_ms(frame.sent)?,
        bids: levels(book.bids),
        asks: levels(book.asks),
    })
}

pub(super) fn quote(
    body: &[u8],
    wire: &str,
    channel: &str,
    received_ms: u64,
) -> Result<Observation> {
    let frame = packet(body, wire, channel)?;
    let sent = epoch_ms(frame.sent)?;
    let quote = frame.quote.context("Missing MEXC Spot book ticker")?;
    let source = (quote.last_order > 0)
        .then(|| epoch_ms(quote.last_order))
        .transpose()?;
    Ok(Observation {
        id: if quote.version.is_empty() {
            TradeId::Absent
        } else {
            TradeId::Text(quote.version)
        },
        source_ms: Some(source.unwrap_or(sent)),
        event_ms: source.map(|_| sent),
        received_ms,
        data: MarketData::BookTicker {
            best_bid: quote.bid,
            best_bid_qty: quote.bid_size,
            best_ask: quote.ask,
            best_ask_qty: quote.ask_size,
            quantity_unit: "base".into(),
        },
    })
}

pub(super) async fn publish(
    body: &[u8],
    wire: &str,
    channel: &str,
    feed: Feed,
    received: Instant,
    received_ms: u64,
    sink: &mut Sink,
) -> Result<()> {
    if feed == Feed::BookTicker {
        return sink
            .observe(quote(body, wire, channel, received_ms)?, received)
            .await;
    }
    let frame = packet(body, wire, channel)?;
    let sent = epoch_ms(frame.sent)?;
    if feed == Feed::Trades {
        for row in frame.prints.context("Missing MEXC Spot trades")?.trades {
            let deal = Print {
                id: row.id,
                price: row.price,
                quantity: row.quantity,
                side: row.side,
                time: row.time,
            };
            sink.push(
                deal.trade(Market::Spot, received_ms, Some(sent), false)?,
                received,
            )
            .await?;
        }
    } else {
        let book = frame.book.context("Missing MEXC Spot book")?;
        let source = book
            .last_order
            .filter(|t| *t != 0)
            .map(epoch_ms)
            .transpose()?;
        let id = if book.version.is_empty() {
            TradeId::Absent
        } else {
            TradeId::Text(book.version)
        };
        sink.observe(
            Observation {
                id,
                source_ms: Some(source.unwrap_or(sent)),
                event_ms: source.map(|_| sent),
                received_ms,
                data: MarketData::OrderBook {
                    bids: levels(book.bids),
                    asks: levels(book.asks),
                    quantity_unit: "base".into(),
                },
            },
            received,
        )
        .await?;
    }
    Ok(())
}
