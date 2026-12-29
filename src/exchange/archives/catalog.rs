//! The same table drives discovery, validation and file planning. Live-only
//! streams are listed separately by the recorder's market catalog.
use super::{Feed, Market, RangeLimits};
use crate::exchange::{history_metrics, history_trades, kline, more_files};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Copy, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Archive,
    Recent,
    Samples,
}

/// How a consumer may join an overlapping export to Live for the same
/// exchange, market, symbol, feed and (for candles) interval. This is
/// independent of how much of the requested range the source covers.
#[derive(Serialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MergeStrategy {
    NativeId,
    TradeMsAndId,
    CandleOpenMs,
    SingleSource,
}

pub(crate) fn merge_strategy(
    exchange: &str,
    market: Market,
    feed: Feed,
    source: Kind,
) -> MergeStrategy {
    use MergeStrategy::*;
    if feed == Feed::Kline {
        return CandleOpenMs;
    }
    if !feed.is_trade() {
        return SingleSource;
    }
    match (exchange, market, source) {
        ("binance" | "okx", _, _) => NativeId,
        // These REST routes use the same identity as the recovery
        // adapter. Keep the timestamp for opaque and non-monotonic IDs.
        ("bybit" | "kucoin" | "bitget" | "gate" | "hyperliquid", _, Kind::Recent)
        | ("mexc", Market::Futures, Kind::Recent)
        | ("htx", Market::Spot, Kind::Recent) => TradeMsAndId,
        // A numeric-looking archive ID need not match its socket ID.
        // Select exactly one source for each overlapping interval when
        // timestamps or IDs are absent, incompatible or unverified.
        _ => SingleSource,
    }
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
    merge_strategy: MergeStrategy,
    pub feed: Feed,
    pub period: Period,
    pub max_files: u64,
    pub utc_offset_minutes: u16,
    pub quotes: &'static [&'static str],
    pub schema_version: u8,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    pub kline_intervals: &'static [&'static str],
    #[serde(skip_serializing_if = "Option::is_none")]
    max_days: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) recent_limits: Option<history_trades::RecentLimits>,
    note: &'static str,
}

const USDT: &[&str] = &["USDT"];
const LINEAR: &[&str] = &["USDT", "USDC"];
const GATE_SPOT: &[&str] = &["USDT", "USDC", "BTC", "ETH", "USD", "TRY"];

pub(super) fn options(exchange: &str, market: Market, limits: RangeLimits) -> Vec<Offer> {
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
            merge_strategy: merge_strategy(exchange, market, feed, source),
            feed,
            period,
            max_files: match period {
                Hour => limits.hourly_files,
                Day => limits.daily_files,
                Month => limits.monthly_files,
                Range => 0,
            },
            utc_offset_minutes: offset,
            quotes,
            schema_version: if feed.is_trade() { 1 } else { 2 },
            kline_intervals: if feed == Kline {
                kline::intervals(exchange, market)
            } else {
                &[]
            },
            max_days: (feed == Kline).then_some(limits.kline_days),
            recent_limits: (source == Kind::Recent)
                .then(|| history_trades::recent_limits(exchange, market, feed)),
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
                "USDT pairs. File dates follow UTC+8. Trade exports check adjacent files within one hour of day boundaries. If unavailable, retry later or exclude the affected hour.",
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
        // BingX Spot resolves the canonical pair against the instrument catalog.
        // Only Futures restricts its active instruments to USDT.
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
    if !kline::intervals(exchange, market).is_empty() {
        add(Kline, Range, 0, &[], kline::note(exchange, market));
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

#[cfg(test)]
fn sources(exchanges: Vec<&str>) -> Vec<Source<'_>> {
    sources_with_limits(exchanges, RangeLimits::default())
}

pub(crate) fn sources_with_limits(exchanges: Vec<&str>, limits: RangeLimits) -> Vec<Source<'_>> {
    let mut result = Vec::new();
    for exchange in exchanges {
        for market in [Market::Spot, Market::Futures] {
            let options = options(exchange, market, limits);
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

#[test]
fn source_options_report_the_active_limit_for_each_calendar() {
    let limits = RangeLimits {
        daily_files: 365,
        monthly_files: 12,
        hourly_files: 48,
        kline_days: 90,
    };
    for source in sources_with_limits(vec!["binance", "gate"], limits) {
        for o in source.options {
            let expected = match o.period {
                Period::Hour => 48,
                Period::Day => 365,
                Period::Month => 12,
                Period::Range => 0,
            };
            assert_eq!(o.max_files, expected);
            assert_eq!(o.max_days, (o.feed == Feed::Kline).then_some(90));
        }
    }
}

#[test]
fn bingx_recent_trades_defer_spot_quotes_to_the_instrument_catalog() {
    for market in [Market::Spot, Market::Futures] {
        let trades = options("bingx", market, RangeLimits::default())
            .into_iter()
            .find(|o| o.feed == Feed::Trades && o.source == Kind::Recent)
            .unwrap();
        match market {
            Market::Spot => assert!(trades.quotes.is_empty()),
            Market::Futures => assert_eq!(trades.quotes, ["USDT"]),
        }
    }
}

#[test]
fn catalog_identifies_overlap_rules_for_each_history_source() {
    let venues = vec![
        "binance",
        "bybit",
        "okx",
        "hyperliquid",
        "bitget",
        "bingx",
        "gate",
        "htx",
        "kucoin",
        "mexc",
    ];
    for source in sources(venues) {
        assert!(!source.options.is_empty());
        for offer in source.options {
            let expected = match (source.exchange, source.market, offer.feed, offer.source) {
                (_, _, Feed::Kline, _) => "candle_open_ms",
                ("binance" | "okx", _, Feed::Trades | Feed::AggTrades, _) => "native_id",
                ("bingx", _, _, _)
                | ("htx", Market::Futures, _, _)
                | ("mexc", Market::Spot, _, _) => "single_source",
                (_, _, Feed::Trades, Kind::Recent) => "trade_ms_and_id",
                _ => "single_source",
            };
            assert_eq!(serde_json::json!(offer)["merge_strategy"], expected);
        }
    }
}
