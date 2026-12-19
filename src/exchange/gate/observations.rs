use super::{decimal, epoch_ms, signed_size};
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
                    quantity_unit: if config.market == Market::Spot {
                        "base"
                    } else {
                        "contracts"
                    }
                    .into(),
                },
            )])
        }
        Feed::OpenInterest | Feed::MarkPrice => serde_json::from_str::<Vec<Ticker<'_>>>(result)?
            .into_iter()
            .map(|ticker| {
                ensure!(ticker.contract == pair, "Unexpected Gate ticker");
                let data = if config.feed == Feed::OpenInterest {
                    // Match Gate's contract_stats.open_interest (both sides).
                    MarketData::OpenInterest {
                        open_interest: ticker.total_size,
                        quantity_unit: "contracts".into(),
                    }
                } else {
                    MarketData::MarkPrice {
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
                    }
                };
                Ok(sample(TradeId::Absent, epoch_ms(ticker.t)?, data))
            })
            .collect(),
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
