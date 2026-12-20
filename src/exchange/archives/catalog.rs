//! The same table drives discovery, validation and file planning. Live-only
//! streams are listed separately by the recorder's market catalog.
use super::{Feed, MAX_DAYS, Market};
use crate::exchange::{history_metrics, history_trades, more_files};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Copy, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Archive,
    Recent,
    Samples,
}

#[derive(Serialize, Copy, Clone, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Period {
    Hour,
    Day,
    Month,
    Range,
}

#[derive(Serialize)]
pub(crate) struct Source<'a> {
    exchange: &'a str,
    market: Market,
    feeds: Vec<Feed>,
    options: Vec<Offer>,
}

#[derive(Serialize)]
pub(super) struct Offer {
    pub source: Kind,
    pub feed: Feed,
    pub period: Period,
    pub max_files: u64,
    pub utc_offset_minutes: u16,
    pub quotes: &'static [&'static str],
    pub schema_version: u8,
    note: &'static str,
}

const USDT: &[&str] = &["USDT"];
const LINEAR: &[&str] = &["USDT", "USDC"];
const GATE_SPOT: &[&str] = &["USDT", "USDC", "BTC", "ETH", "USD", "TRY"];

pub(super) fn options(exchange: &str, market: Market) -> Vec<Offer> {
    use Feed::*;
    use Period::*;
    if history_trades::note(exchange, market, Feed::Trades).is_empty() {
        return Vec::new();
    }
    let mut offers = Vec::with_capacity(8);
    let futures = market == Market::Futures;
    let mut add = |feed: Feed, period, offset, quotes: &'static [&'static str], note| {
        let source = match (period, feed.is_trade()) {
            (Range, true) => Kind::Recent,
            (Range, false) => Kind::Samples,
            _ => Kind::Archive,
        };
        offers.push(Offer {
            source,
            feed,
            period,
            max_files: match period {
                Hour => 24,
                Day => MAX_DAYS,
                Month => 3,
                Range => 0,
            },
            utc_offset_minutes: offset,
            quotes,
            schema_version: if feed.is_trade() { 1 } else { 2 },
            note,
        });
    };
    match exchange {
        "binance" => {
            for feed in [Trades, AggTrades] {
                add(
                    feed,
                    Day,
                    0,
                    &[],
                    "Binance Vision daily trades. SHA-256 is verified before conversion.",
                );
            }
            if futures {
                add(
                    BookTicker,
                    Day,
                    0,
                    &[],
                    "Best bid and ask updates. Only selected older dates have public quote files.",
                );
                add(
                    OpenInterest,
                    Day,
                    0,
                    &[],
                    "Open interest sampled at five-minute intervals, in base units.",
                );
                add(
                    MarkPrice,
                    Day,
                    0,
                    &[],
                    "One mark price per completed one-minute bar, timestamped at the close.",
                );
            }
        }
        "bybit" => {
            let quotes = if futures { LINEAR } else { &[] };
            add(
                Trades,
                Day,
                0,
                quotes,
                if futures {
                    "Use USDT or USDC pairs. USDC perpetual files use the PERP suffix."
                } else {
                    "Daily row numbers restart at one. Spot trade IDs are null."
                },
            );
            for feed in [OrderBook, OrderBookL2, BookTicker] {
                add(feed, Day, 0, quotes, book_note(feed));
            }
        }
        "okx" => {
            add(
                Trades,
                Day,
                480,
                USDT,
                "USDT pairs. File dates follow UTC+8. Older files may drift near the day boundary.",
            );
            for feed in [OrderBook, OrderBookL2, BookTicker] {
                add(feed, Day, 0, USDT, book_note(feed));
            }
        }
        "gate" => {
            let quotes = if futures { USDT } else { GATE_SPOT };
            add(
                Trades,
                Month,
                0,
                quotes,
                "Monthly trade files. Availability depends on the listing and publication date.",
            );
            if futures {
                add(
                    MarkPrice,
                    Month,
                    0,
                    quotes,
                    "Monthly mark price observations.",
                )
            }
            for feed in [OrderBook, BookTicker] {
                add(
                    feed,
                    Hour,
                    0,
                    quotes,
                    "Hourly sampled order books for selected pairs. Quotes use the best prices in each snapshot.",
                );
            }
        }
        "htx" => {
            let quotes = if futures {
                USDT
            } else {
                more_files::HTX_SPOT_QUOTES
            };
            add(
                Trades,
                Day,
                480,
                quotes,
                "HTX trading days use UTC+8. Available dates depend on the archive series.",
            );
            if futures {
                add(
                    MarkPrice,
                    Day,
                    480,
                    quotes,
                    "One mark price per completed one-minute bar, timestamped at the close.",
                );
            }
            for feed in [OrderBook, OrderBookL2, BookTicker] {
                add(feed, Day, 480, quotes, book_note(feed));
            }
        }
        "kucoin" => add(
            Trades,
            Day,
            0,
            if futures { LINEAR } else { &[] },
            "Daily trades with native identifiers and millisecond execution times.",
        ),
        "bitget" => add(
            Trades,
            Day,
            480,
            if futures { LINEAR } else { &[] },
            "UTC+8 trading days. The original link and size cover the first part. Conversion follows all required parts.",
        ),
        _ => (),
    }
    let quotes: &[&str] = match (exchange, market) {
        ("bybit", Market::Futures) => LINEAR,
        ("bingx", Market::Spot) => &["USDT", "USDC", "BTC"],
        ("gate" | "htx" | "kucoin" | "bitget" | "mexc" | "bingx", Market::Futures) => USDT,
        _ => &[],
    };
    add(
        Trades,
        Range,
        0,
        quotes,
        history_trades::note(exchange, market, Trades),
    );
    if exchange == "binance" || (exchange == "mexc" && !futures) {
        add(
            AggTrades,
            Range,
            0,
            quotes,
            history_trades::note(exchange, market, AggTrades),
        );
    }
    if futures {
        for &feed in history_metrics::feeds(exchange) {
            add(
                feed,
                Range,
                0,
                if matches!(exchange, "bybit" | "binance") {
                    LINEAR
                } else {
                    USDT
                },
                history_metrics::note(exchange, feed),
            );
        }
    }
    offers
}

fn book_note(feed: Feed) -> &'static str {
    match feed {
        Feed::OrderBook => {
            "Replayed book snapshots with up to 200 levels per side. Full books can produce large exports."
        }
        Feed::OrderBookL2 => {
            "The first selected update of each file includes a replayable checkpoint, followed by changes."
        }
        _ => "Best bid and ask from the synchronized exchange book.",
    }
}

pub(crate) fn sources(exchanges: Vec<&str>) -> Vec<Source<'_>> {
    let mut result = Vec::new();
    for exchange in exchanges {
        for market in [Market::Spot, Market::Futures] {
            let options = options(exchange, market);
            let mut feeds = Vec::new();
            for o in &options {
                if !feeds.contains(&o.feed) {
                    feeds.push(o.feed);
                }
            }
            result.push(Source {
                exchange,
                market,
                feeds,
                options,
            });
        }
    }
    result
}
