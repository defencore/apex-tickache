use super::super::ticker::{Publisher, Tick};
use super::{Instant, decimal, epoch_ms, signed_size};
use crate::engine::BookFault;
use crate::model::{Feed, Market, MarketData, Observation, Subscription, TradeId};
use anyhow::{Result, bail, ensure};
use serde::Deserialize;
use serde_json::value::RawValue;

// Serde accepts the spot [price, size] sequence and the futures {p, s} map.
#[derive(Deserialize)]
struct Level {
    p: String,
    s: String,
}

#[derive(Deserialize)]
struct Book<'a> {
    t: u64,
    #[serde(alias = "lastUpdateId")]
    id: u64,
    #[serde(alias = "s")]
    contract: &'a str,
    bids: Vec<Level>,
    asks: Vec<Level>,
}

fn levels(side: Vec<Level>) -> Vec<[String; 2]> {
    side.into_iter().map(|l| [l.p, l.s]).collect()
}

fn quantity_unit(market: Market) -> String {
    match market {
        Market::Spot => "base",
        Market::Futures => "contracts",
    }
    .into()
}

/// Gate V2 seeds its 100 ms channel in-band. The initial snapshot may
/// precede the subscription acknowledgement, and later snapshots replace it.
pub(super) struct Depth {
    pub stream: String,
    market: Market,
    last: Option<u64>,
}

impl Depth {
    pub fn new(pair: &str, market: Market) -> Self {
        Self {
            stream: format!("ob.{pair}.400"),
            market,
            last: None,
        }
    }

    pub fn apply(
        &mut self,
        result: &str,
        event_ms: u64,
        received_ms: u64,
    ) -> Result<(bool, Observation)> {
        #[derive(Deserialize)]
        struct Update<'a> {
            t: u64,
            s: &'a str,
            #[serde(default)]
            full: bool,
            #[serde(rename = "U")]
            first: Option<u64>,
            u: u64,
            // A delta containing changes on just one side omits the other.
            #[serde(default)]
            b: Vec<[String; 2]>,
            #[serde(default)]
            a: Vec<[String; 2]>,
        }
        let msg: Update<'_> = serde_json::from_str(result)?;
        ensure!(msg.s == self.stream, "Unexpected Gate depth stream");
        let limit = if msg.full { 400 } else { 800 };
        ensure!(
            msg.a.len().max(msg.b.len()) <= limit,
            "Oversized Gate order book"
        );
        if !msg.full {
            let next = self
                .last
                .and_then(|id| id.checked_add(1))
                .ok_or(BookFault::Sequence)?;
            ensure!(
                msg.first == Some(next) && msg.u >= next,
                BookFault::Sequence
            );
        }
        let row = Observation {
            id: TradeId::Text(msg.u.to_string()),
            source_ms: Some(epoch_ms(msg.t)?),
            event_ms: Some(event_ms),
            received_ms,
            data: MarketData::OrderBook {
                bids: msg.b,
                asks: msg.a,
                quantity_unit: quantity_unit(self.market),
            },
        };
        self.last = Some(msg.u);
        Ok((msg.full, row))
    }
}

pub(super) fn quote(
    result: &str,
    market: Market,
    pair: &str,
    event_ms: u64,
    received_ms: u64,
) -> Result<Option<Observation>> {
    #[derive(Deserialize)]
    struct Quote<'a> {
        t: u64,
        u: u64,
        s: &'a str,
        b: String,
        a: String,
        #[serde(borrow, rename = "B")]
        bid_size: &'a RawValue,
        #[serde(borrow, rename = "A")]
        ask_size: &'a RawValue,
    }
    let row: Quote<'_> = serde_json::from_str(result)?;
    ensure!(row.s == pair, "Unexpected Gate book ticker");
    // Gate reports an empty string when a side has no quote.
    if row.b.is_empty() || row.a.is_empty() {
        return Ok(None);
    }
    Ok(Some(Observation {
        id: TradeId::Text(row.u.to_string()),
        source_ms: Some(epoch_ms(row.t)?),
        event_ms: Some(event_ms),
        received_ms,
        data: MarketData::BookTicker {
            best_bid: row.b,
            best_ask: row.a,
            best_bid_qty: decimal(row.bid_size.get())?,
            best_ask_qty: decimal(row.ask_size.get())?,
            quantity_unit: quantity_unit(market),
        },
    }))
}

#[derive(Deserialize)]
struct Ticker<'a> {
    contract: &'a str,
    total_size: String,
    mark_price: String,
    index_price: Option<String>,
    funding_rate: Option<&'a str>,
    funding_next_apply: Option<u64>,
    t: u64,
}

#[derive(Deserialize)]
struct Liquidation<'a> {
    contract: &'a str,
    time: u64,
    #[serde(borrow)]
    price: &'a RawValue,
    #[serde(borrow)]
    size: &'a RawValue,
}

pub(super) fn decode(
    result: &str,
    config: &Subscription,
    pair: &str,
    event_ms: u64,
    received_ms: u64,
) -> Result<Vec<Observation>> {
    let sample = |id, source_ms, data| Observation {
        id,
        source_ms: Some(source_ms),
        event_ms: Some(event_ms),
        received_ms,
        data,
    };
    match config.feed {
        Feed::OrderBook => {
            let book: Book<'_> = serde_json::from_str(result)?;
            ensure!(book.contract == pair, "Unexpected Gate book");
            Ok(vec![sample(
                TradeId::Text(book.id.to_string()),
                epoch_ms(book.t)?,
                MarketData::OrderBook {
                    bids: levels(book.bids),
                    asks: levels(book.asks),
                    quantity_unit: quantity_unit(config.market),
                },
            )])
        }
        Feed::Liquidations => serde_json::from_str::<Vec<Liquidation<'_>>>(result)?
            .into_iter()
            .map(|row| {
                ensure!(row.contract == pair, "Unexpected Gate liquidation");
                // WS size corresponds to REST liq_orders.order_size (the closing order).
                let (quantity, sell) = signed_size(decimal(row.size.get())?);
                Ok(sample(
                    TradeId::Absent,
                    epoch_ms(row.time)?,
                    MarketData::Liquidations {
                        side: if sell { "sell" } else { "buy" }.into(),
                        price: decimal(row.price.get())?,
                        price_type: "order".into(),
                        quantity,
                        quantity_unit: "contracts".into(),
                        average_price: None,
                        filled_quantity: None,
                    },
                ))
            })
            .collect(),
        _ => bail!("Unsupported Gate observation"),
    }
}

pub(super) fn tickers(
    publisher: &Publisher,
    result: &str,
    pair: &str,
    event_ms: u64,
    received: Instant,
    received_ms: u64,
) -> Result<()> {
    for ticker in serde_json::from_str::<Vec<Ticker<'_>>>(result)? {
        ensure!(ticker.contract == pair, "Unexpected Gate ticker");
        publisher.publish(Tick {
            received,
            received_ms,
            source_ms: Some(epoch_ms(ticker.t)?),
            event_ms: Some(event_ms),
            open_interest: MarketData::OpenInterest {
                // Match Gate's contract_stats.open_interest (both sides).
                open_interest: ticker.total_size,
                quantity_unit: "contracts".into(),
            },
            mark_price: MarketData::MarkPrice {
                mark_price: ticker.mark_price,
                index_price: ticker.index_price.filter(|s| !s.is_empty()),
                funding_rate: ticker
                    .funding_rate
                    .filter(|s| !s.is_empty())
                    .map(decimal)
                    .transpose()?,
                next_funding_ms: ticker
                    .funding_next_apply
                    .filter(|&t| t != 0)
                    .map(epoch_ms)
                    .transpose()?,
            },
        });
    }
    Ok(())
}
