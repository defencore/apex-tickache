//! Trade archives keep their original schema. Other feeds carry an explicit
//! discriminator so consumers can identify a row without its stream filename.
use super::{Feed, Trade, TradeId, check_amount, check_trade_amount};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Record {
    Trade(Trade),
    Observation(Observation),
}

impl Record {
    pub(crate) fn is_book_delta(&self) -> bool {
        matches!(
            self,
            Self::Observation(Observation {
                data: MarketData::OrderBookL2 {
                    kind: BookKind::Delta,
                    ..
                },
                ..
            })
        )
    }

    pub fn id(&self) -> &TradeId {
        match self {
            Self::Trade(t) => &t.id,
            Self::Observation(o) => &o.id,
        }
    }

    pub(crate) fn source_ms(&self) -> Option<u64> {
        match self {
            Self::Trade(t) => Some(t.trade_ms),
            Self::Observation(o) => o.source_ms,
        }
    }

    /// Reject incompatible history rows before they enter a public export.
    /// Some exchanges have no usable execution ID in their historical files.
    pub(crate) fn validate_history(&self, feed: Feed) -> Result<()> {
        let millis = |ms: u64| (1_230_768_000_000..4_102_444_800_000).contains(&ms);
        ensure!(
            self.source_ms().is_some_and(millis) && millis(self.received_ms()),
            "Invalid historical timestamp"
        );
        match self {
            Self::Observation(o) => {
                ensure!(
                    o.event_ms.is_none_or(millis),
                    "Invalid publication timestamp"
                );
                ensure!(
                    !matches!(o.data, MarketData::Kline { closed: false, .. }),
                    "Historical candle is still open"
                );
                o.validate(feed)
            }
            Self::Trade(t) => {
                ensure!(
                    feed.is_trade() && !t.recovered && t.event_ms.is_none_or(millis),
                    "Invalid historical trade"
                );
                if let TradeId::Text(id) = &t.id {
                    ensure!(!id.is_empty() && id.len() <= 128, "Invalid execution ID");
                }
                ensure!(
                    matches!(t.quantity_unit.as_deref(), None | Some("contracts")),
                    "Invalid trade quantity unit"
                );
                ensure!(
                    t.trade_count
                        .is_none_or(|n| feed == Feed::AggTrades && n > 0),
                    "Invalid trade count"
                );
                match (t.first_id, t.last_id) {
                    (None, None) => (),
                    (Some(first), Some(last)) if feed == Feed::AggTrades && first <= last => (),
                    _ => anyhow::bail!("Invalid aggregate ID range"),
                }
                check_trade_amount(&t.price)?;
                check_trade_amount(&t.quantity)?;
                if let Some(quote) = &t.quote_quantity {
                    check_amount(quote)?;
                }
                Ok(())
            }
        }
    }

    pub fn received_ms(&self) -> u64 {
        match self {
            Self::Trade(t) => t.received_ms,
            Self::Observation(o) => o.received_ms,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub id: TradeId,
    pub source_ms: Option<u64>,
    pub event_ms: Option<u64>,
    pub received_ms: u64,
    #[serde(flatten)]
    pub data: MarketData,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BookKind {
    Snapshot,
    Delta,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BookReason {
    Sync,
    Resync,
    Window,
    Checkpoint,
    Reset,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "feed", rename_all = "snake_case")]
pub enum MarketData {
    OrderBook {
        bids: Vec<[String; 2]>,
        asks: Vec<[String; 2]>,
        quantity_unit: String,
    },
    OrderBookL2 {
        kind: BookKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        book_mode: Option<super::books::Mode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<BookReason>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        gap: bool,
        depth: u16,
        bids: Vec<[String; 2]>,
        asks: Vec<[String; 2]>,
        best_bid: String,
        best_ask: String,
        best_bid_qty: String,
        best_ask_qty: String,
        quantity_unit: String,
    },
    BookTicker {
        best_bid: String,
        best_ask: String,
        best_bid_qty: String,
        best_ask_qty: String,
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
    Kline {
        interval: String,
        open_ms: u64,
        close_ms: u64,
        open: String,
        high: String,
        low: String,
        close: String,
        volume: String,
        volume_unit: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        quote_volume: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        trade_count: Option<u64>,
        closed: bool,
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

fn quotes(bid: &str, ask: &str, bid_qty: &str, ask_qty: &str) -> Result<()> {
    for value in [bid, ask, bid_qty, ask_qty] {
        check_amount(value)?;
        ensure!(
            value.bytes().any(|b| matches!(b, b'1'..=b'9')),
            "Empty top of book"
        );
    }
    Ok(())
}

// All prices have passed check_amount. Equal prices with different decimal
// scales are the same level and cannot be merged without guessing quantity.
fn ordered(levels: &[[String; 2]], direction: Ordering) -> bool {
    let mut prices = levels.iter().map(|[price, _]| super::price(price));
    let Some(mut prior) = prices.next() else {
        return true;
    };
    for next in prices {
        if prior.cmp(&next) != direction {
            return false;
        }
        prior = next;
    }
    true
}

impl Observation {
    pub fn validate(&self, feed: Feed) -> Result<()> {
        self.validate_source(feed)?;
        if let MarketData::OrderBook { bids, asks, .. } = &self.data {
            ensure!(
                ordered(bids, Ordering::Greater) && ordered(asks, Ordering::Less),
                "Unordered or duplicate snapshot levels"
            );
        }
        Ok(())
    }

    /// Source snapshots may still need sorting. Live checks their original
    /// ordering for quality metrics before canonicalizing the published row.
    pub(crate) fn validate_source(&self, feed: Feed) -> Result<()> {
        self.validate_inner::<false>(feed)
    }

    /// Call after validating incoming amounts. L2 changes have independent
    /// ordering and deletion rules and must never be sorted here. Report a
    /// change so journal replay can keep borrowing already ordered rows.
    pub(crate) fn sort_snapshot(&mut self) -> Result<bool> {
        let MarketData::OrderBook { bids, asks, .. } = &mut self.data else {
            anyhow::bail!("Expected an order book snapshot");
        };
        let mut changed = false;
        for (levels, direction) in [(bids, Ordering::Greater), (asks, Ordering::Less)] {
            if ordered(levels, direction) {
                continue;
            }
            changed = true;
            levels.sort_unstable_by(|[left, _], [right, _]| {
                let order = super::price(left).cmp(&super::price(right));
                if direction == Ordering::Greater {
                    order.reverse()
                } else {
                    order
                }
            });
            ensure!(ordered(levels, direction), "Duplicate snapshot price");
        }
        Ok(changed)
    }

    /// Depth::apply already validated the incoming levels and prices retained
    /// from earlier updates. Journal replay still validates every field.
    pub(crate) fn validate_projected_book(&self) -> Result<()> {
        self.validate_inner::<true>(Feed::OrderBookL2)
    }

    fn validate_inner<const PROJECTED: bool>(&self, feed: Feed) -> Result<()> {
        ensure!(
            self.received_ms != 0 && self.source_ms != Some(0) && self.event_ms != Some(0),
            "Invalid market timestamp"
        );
        if let TradeId::Text(id) = &self.id {
            ensure!(!id.is_empty() && id.len() <= 128, "Invalid market ID");
        }
        match (&self.data, feed) {
            (
                MarketData::Kline {
                    interval,
                    open_ms,
                    close_ms,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    volume_unit,
                    quote_volume,
                    closed,
                    ..
                },
                Feed::Kline,
            ) => {
                let step = super::candle_ms(interval)?;
                ensure!(
                    self.id.number() == Some(*open_ms)
                        && self.source_ms == Some(*open_ms)
                        && open_ms.is_multiple_of(step)
                        && open_ms.checked_add(step - 1) == Some(*close_ms)
                        && (!*closed || *close_ms < self.received_ms),
                    "Invalid candle time or identity"
                );
                for value in [open, high, low, close] {
                    check_amount(value)?;
                    ensure!(
                        value.bytes().any(|b| b.is_ascii_digit() && b != b'0'),
                        "Zero candle price"
                    );
                }
                let bounds = super::price(low)..=super::price(high);
                ensure!(
                    bounds.contains(&super::price(open)) && bounds.contains(&super::price(close)),
                    "Invalid OHLC bounds"
                );
                check_amount(volume)?;
                if let Some(quote) = quote_volume {
                    check_amount(quote)?;
                }
                ensure!(
                    matches!(volume_unit.as_str(), "base" | "contracts" | "quote"),
                    "Invalid candle volume unit"
                );
                Ok(())
            }
            (
                MarketData::OrderBook {
                    bids,
                    asks,
                    quantity_unit,
                },
                Feed::OrderBook,
            ) => {
                ensure!(
                    bids.len() <= 200 && asks.len() <= 200,
                    "Unexpected book depth"
                );
                for [price, quantity] in bids.iter().chain(asks) {
                    for value in [price, quantity] {
                        check_amount(value)?;
                        ensure!(
                            value.bytes().any(|b| matches!(b, b'1'..=b'9')),
                            "Empty snapshot level"
                        );
                    }
                }
                unit(feed, quantity_unit)
            }
            (
                MarketData::OrderBookL2 {
                    kind,
                    book_mode,
                    reason,
                    gap,
                    depth,
                    bids,
                    asks,
                    best_bid,
                    best_ask,
                    best_bid_qty,
                    best_ask_qty,
                    quantity_unit,
                },
                Feed::OrderBookL2,
            ) => {
                let snapshot = *kind == BookKind::Snapshot;
                if let Some(mode) = book_mode {
                    use super::books::Mode;
                    ensure!(
                        snapshot && matches!(mode, Mode::SnapshotDiff | Mode::Incremental),
                        "Invalid L2 source mode"
                    );
                }
                ensure!(
                    snapshot == reason.is_some()
                        && *gap == matches!(reason, Some(BookReason::Resync | BookReason::Reset)),
                    "Invalid L2 checkpoint"
                );
                ensure!((1..=500).contains(depth), "Invalid L2 depth");
                // A delta can evict every old level and insert an entirely new side.
                let limit = usize::from(*depth) * if snapshot { 1 } else { 2 };
                ensure!(
                    bids.len() <= limit && asks.len() <= limit,
                    "Unexpected L2 levels"
                );
                if snapshot {
                    ensure!(
                        bids.first()
                            .is_some_and(|[p, q]| p == best_bid && q == best_bid_qty)
                            && asks
                                .first()
                                .is_some_and(|[p, q]| p == best_ask && q == best_ask_qty),
                        "L2 checkpoint does not match its best quotes"
                    );
                }
                if !PROJECTED {
                    for [price, quantity] in bids.iter().chain(asks) {
                        check_amount(price)?;
                        check_amount(quantity)?;
                    }
                }
                quotes(best_bid, best_ask, best_bid_qty, best_ask_qty)?;
                unit(feed, quantity_unit)
            }
            (
                MarketData::BookTicker {
                    best_bid,
                    best_ask,
                    best_bid_qty,
                    best_ask_qty,
                    quantity_unit,
                },
                Feed::BookTicker,
            ) => {
                quotes(best_bid, best_ask, best_bid_qty, best_ask_qty)?;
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
