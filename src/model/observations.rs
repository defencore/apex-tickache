//! Trade archives keep their original schema. Other feeds carry an explicit
//! discriminator so consumers can identify a row without its stream filename.
use super::{Feed, Trade, TradeId, check_amount};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Record {
    Trade(Trade),
    Observation(Observation),
}

impl Record {
    pub fn id(&self) -> &TradeId {
        match self {
            Self::Trade(t) => &t.id,
            Self::Observation(o) => &o.id,
        }
    }

    pub fn received_ms(&self) -> u64 {
        match self {
            Self::Trade(t) => t.received_ms,
            Self::Observation(o) => o.received_ms,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Observation {
    pub id: TradeId,
    pub source_ms: Option<u64>,
    pub event_ms: Option<u64>,
    pub received_ms: u64,
    #[serde(flatten)]
    pub data: MarketData,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "feed", rename_all = "snake_case")]
pub enum MarketData {
    OrderBook {
        bids: Vec<[String; 2]>,
        asks: Vec<[String; 2]>,
        quantity_unit: String,
    },
    Liquidations {
        side: String,
        price: String,
        price_type: String,
        quantity: String,
        quantity_unit: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        average_price: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        filled_quantity: Option<String>,
    },
    OpenInterest {
        open_interest: String,
        quantity_unit: String,
    },
    MarkPrice {
        mark_price: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        index_price: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        funding_rate: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        next_funding_ms: Option<u64>,
    },
}

fn unit(feed: Feed, value: &str) -> Result<()> {
    ensure!(
        matches!(value, "base" | "contracts")
            || matches!(
                (feed, value),
                (Feed::Liquidations, "quote") | (Feed::OpenInterest, "unspecified")
            ),
        "Invalid quantity unit"
    );
    Ok(())
}

impl Observation {
    pub fn validate(&self, feed: Feed) -> Result<()> {
        ensure!(
            self.received_ms != 0 && self.source_ms != Some(0) && self.event_ms != Some(0),
            "Invalid market timestamp"
        );
        if let TradeId::Text(id) = &self.id {
            ensure!(!id.is_empty() && id.len() <= 128, "Invalid market ID");
        }
        match (&self.data, feed) {
            (
                MarketData::OrderBook {
                    bids,
                    asks,
                    quantity_unit,
                },
                Feed::OrderBook,
            ) => {
                ensure!(bids.len() <= 5 && asks.len() <= 5, "Unexpected book depth");
                for [price, quantity] in bids.iter().chain(asks) {
                    check_amount(price)?;
                    check_amount(quantity)?;
                }
                unit(feed, quantity_unit)
            }
            (
                MarketData::Liquidations {
                    side,
                    price,
                    price_type,
                    quantity,
                    quantity_unit,
                    average_price,
                    filled_quantity,
                },
                Feed::Liquidations,
            ) => {
                ensure!(
                    matches!(side.as_str(), "buy" | "sell"),
                    "Invalid liquidation side"
                );
                ensure!(
                    matches!(
                        price_type.as_str(),
                        "order" | "bankruptcy" | "liquidation_mark" | "liquidation"
                    ),
                    "Unknown liquidation price type"
                );
                check_amount(price)?;
                check_amount(quantity)?;
                for value in average_price.iter().chain(filled_quantity) {
                    check_amount(value)?;
                }
                unit(feed, quantity_unit)
            }
            (
                MarketData::OpenInterest {
                    open_interest,
                    quantity_unit,
                },
                Feed::OpenInterest,
            ) => {
                check_amount(open_interest)?;
                unit(feed, quantity_unit)
            }
            (
                MarketData::MarkPrice {
                    mark_price,
                    index_price,
                    funding_rate,
                    ..
                },
                Feed::MarkPrice,
            ) => {
                check_amount(mark_price)?;
                if let Some(value) = index_price {
                    check_amount(value)?;
                }
                if let Some(value) = funding_rate {
                    check_amount(value.strip_prefix('-').unwrap_or(value))?;
                }
                Ok(())
            }
            _ => anyhow::bail!("Observation does not match the subscribed feed"),
        }
    }
}
