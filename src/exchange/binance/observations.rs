//! Independent partial books, best quotes and USD-M observations. Preserve actual
//! venue update IDs and timestamps without turning them into trade sequences.
use super::{Binance, deserialize_ms, epoch_ms};
use crate::{
    engine::Sink,
    model::{Feed, Market, MarketData, Observation, Subscription, TradeId, now_ms},
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use std::time::{Duration, Instant};
use tokio::time::sleep_until;

type Levels = Vec<[String; 2]>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpotBook {
    last_update_id: u64,
    bids: Levels,
    asks: Levels,
}

#[derive(Deserialize)]
struct FuturesBook<'a> {
    e: &'a str,
    s: &'a str,
    st: Option<u8>,
    #[serde(rename = "E", deserialize_with = "deserialize_ms")]
    event_ms: u64,
    #[serde(rename = "T", deserialize_with = "deserialize_ms")]
    transaction_ms: u64,
    u: u64,
    b: Levels,
    a: Levels,
}

fn book(bids: Levels, asks: Levels, depth: usize) -> Result<MarketData> {
    ensure!(
        bids.len() <= depth && asks.len() <= depth,
        "Unexpected Binance book depth"
    );
    Ok(MarketData::OrderBook {
        bids,
        asks,
        quantity_unit: "base".into(),
    })
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Debug, PartialEq))]
struct Ticker<'a> {
    e: Option<&'a str>,
    s: &'a str,
    st: Option<u8>,
    #[serde(rename = "E")]
    event_ms: Option<u64>,
    #[serde(rename = "T")]
    transaction_ms: Option<u64>,
    u: u64,
    b: String,
    #[serde(rename = "B")]
    bid_quantity: String,
    a: String,
    #[serde(rename = "A")]
    ask_quantity: String,
}

// Recognize only the two compact bookTicker layouts observed on the wire.
// New fields, different ordering, whitespace or escapes fall through to Serde.
// Only the four strings that cross the writer queue need owned storage.
fn compact_ticker(text: &str) -> Option<Ticker<'_>> {
    // Never accept a leading plus or redundant zero in a JSON integer.
    fn number(text: &str) -> Option<u64> {
        if !text.as_bytes().first()?.is_ascii_digit() || (text.len() > 1 && text.starts_with('0')) {
            return None;
        }
        text.parse().ok()
    }

    // Match unescaped decimal text. Observation::validate checks the full
    // amount grammar and rejects empty or zero quotes on both parser paths.
    fn amount(text: &str) -> Option<(&str, &str)> {
        let end = text
            .bytes()
            .position(|b| !b.is_ascii_digit() && b != b'.')?;
        let (v, tail) = text.split_at(end);
        Some((v, tail.strip_prefix('"')?))
    }

    let (e, rest) = if let Some(rest) = text.strip_prefix(r#"{"e":"bookTicker","u":"#) {
        (Some("bookTicker"), rest)
    } else {
        (None, text.strip_prefix(r#"{"u":"#)?)
    };
    let (id, rest) = rest.split_once(',')?;
    let u = number(id)?;
    let (s, mut rest) = rest.strip_prefix(r#""s":""#)?.split_once('"')?;
    if !s.as_bytes().iter().all(u8::is_ascii_alphanumeric) {
        return None;
    }
    if e.is_some() {
        rest = rest
            .strip_prefix(r#","ps":""#)?
            .strip_prefix(s)?
            .strip_prefix('"')?;
    }
    let (b, rest) = amount(rest.strip_prefix(r#","b":""#)?)?;
    let (bid_quantity, rest) = amount(rest.strip_prefix(r#","B":""#)?)?;
    let (a, rest) = amount(rest.strip_prefix(r#","a":""#)?)?;
    let (ask_quantity, rest) = amount(rest.strip_prefix(r#","A":""#)?)?;
    let (event_ms, transaction_ms, st) = if e.is_some() {
        let (t, rest) = rest.strip_prefix(r#","T":"#)?.split_once(',')?;
        let event = rest.strip_prefix(r#""E":"#)?.strip_suffix(r#","st":1}"#)?;
        (Some(number(event)?), Some(number(t)?), Some(1))
    } else {
        if rest != "}" {
            return None;
        }
        (None, None, None)
    };
    Some(Ticker {
        e,
        s,
        st,
        event_ms,
        transaction_ms,
        u,
        b: b.into(),
        a: a.into(),
        bid_quantity: bid_quantity.into(),
        ask_quantity: ask_quantity.into(),
    })
}

#[derive(Deserialize)]
struct Liquidation<'a> {
    e: &'a str,
    st: Option<u8>,
    #[serde(rename = "E", deserialize_with = "deserialize_ms")]
    event_ms: u64,
    #[serde(borrow)]
    o: Order<'a>,
}

#[derive(Deserialize)]
struct Order<'a> {
    s: &'a str,
    #[serde(rename = "S")]
    side: &'a str,
    #[serde(rename = "T", deserialize_with = "deserialize_ms")]
    trade_ms: u64,
    p: String,
    q: String,
    ap: Option<String>,
    z: Option<String>,
}

#[derive(Deserialize)]
struct Mark<'a> {
    e: &'a str,
    s: &'a str,
    st: Option<u8>,
    #[serde(rename = "E", deserialize_with = "deserialize_ms")]
    event_ms: u64,
    p: String,
    i: Option<String>,
    r: Option<String>,
    #[serde(rename = "T")]
    next_funding_ms: Option<u64>,
}

pub(super) fn parse(text: &str, config: &Subscription, received_ms: u64) -> Result<Observation> {
    let symbol = config.symbol.as_str();
    let depth = usize::from(config.depth.unwrap_or(5));
    let (id, source_ms, event_ms, data) = match (config.market, config.feed) {
        (market, Feed::BookTicker) => {
            let ticker = match compact_ticker(text) {
                Some(ticker) => ticker,
                None => serde_json::from_str(text).context("Invalid Binance book ticker")?,
            };
            ensure!(
                ticker.s == symbol
                    && ticker.st.is_none_or(|st| st == 1)
                    && (ticker.e == Some("bookTicker")
                        || (market == Market::Spot && ticker.e.is_none())),
                "Unexpected Binance book ticker"
            );
            // Spot sends no source or event timestamp. Do not substitute the
            // local receipt time when measuring exchange delivery latency.
            (
                TradeId::Numeric(ticker.u),
                ticker.transaction_ms.map(epoch_ms).transpose()?,
                ticker.event_ms.map(epoch_ms).transpose()?,
                MarketData::BookTicker {
                    best_bid: ticker.b,
                    best_bid_qty: ticker.bid_quantity,
                    best_ask: ticker.a,
                    best_ask_qty: ticker.ask_quantity,
                    quantity_unit: "base".into(),
                },
            )
        }
        (Market::Spot, Feed::OrderBook) => {
            // Spot partial books omit both symbol and time. The combined
            // stream name provides the instrument identity.
            let b: SpotBook = serde_json::from_str(text).context("Invalid Binance Spot book")?;
            (
                TradeId::Numeric(b.last_update_id),
                None,
                None,
                book(b.bids, b.asks, depth)?,
            )
        }
        (Market::Futures, Feed::OrderBook) => {
            let b: FuturesBook<'_> =
                serde_json::from_str(text).context("Invalid Binance USD-M book")?;
            ensure!(
                b.e == "depthUpdate" && b.s == symbol && b.st.is_none_or(|st| st == 1),
                "Unexpected Binance USD-M book"
            );
            (
                TradeId::Numeric(b.u),
                Some(b.transaction_ms),
                Some(b.event_ms),
                book(b.b, b.a, depth)?,
            )
        }
        (Market::Futures, Feed::Liquidations) => {
            // Binance reports at most one order per symbol per second.
            // q is the original quantity and z is the cumulative fill.
            let msg: Liquidation<'_> =
                serde_json::from_str(text).context("Invalid Binance liquidation")?;
            let order = msg.o;
            ensure!(
                msg.e == "forceOrder" && order.s == symbol && msg.st.is_none_or(|st| st == 1),
                "Unexpected Binance liquidation"
            );
            ensure!(
                matches!(order.side, "BUY" | "SELL"),
                "Invalid Binance liquidation side"
            );
            let data = MarketData::Liquidations {
                side: order.side.to_ascii_lowercase(),
                price: order.p,
                price_type: "order".into(),
                quantity: order.q,
                quantity_unit: "base".into(),
                average_price: order.ap,
                filled_quantity: order.z,
            };
            (
                TradeId::Absent,
                Some(order.trade_ms),
                Some(msg.event_ms),
                data,
            )
        }
        (Market::Futures, Feed::MarkPrice) => {
            let mark: Mark<'_> =
                serde_json::from_str(text).context("Invalid Binance mark price")?;
            ensure!(
                mark.e == "markPriceUpdate" && mark.s == symbol && mark.st.is_none_or(|st| st == 1),
                "Unexpected Binance mark price"
            );
            let data = MarketData::MarkPrice {
                mark_price: mark.p,
                index_price: mark.i.filter(|price| !price.is_empty()),
                funding_rate: mark.r.filter(|rate| !rate.is_empty()),
                next_funding_ms: mark.next_funding_ms.map(epoch_ms).transpose()?,
            };
            // E is the only event timestamp. T is a future funding time.
            (TradeId::Absent, Some(mark.event_ms), None, data)
        }
        _ => bail!("Unsupported Binance market observation"),
    };
    Ok(Observation {
        id,
        source_ms,
        event_ms,
        received_ms,
        data,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Interest<'a> {
    symbol: &'a str,
    open_interest: String,
    #[serde(deserialize_with = "deserialize_ms")]
    time: u64,
}

impl Binance {
    pub(super) async fn poll_interest(&self, symbol: &str, sink: &mut Sink) -> Result<()> {
        let url = format!("https://fapi.binance.com/fapi/v1/openInterest?symbol={symbol}");
        let mut connected = false;
        loop {
            // Weight 1. A shared ceiling of 150/minute leaves headroom for
            // the live trades (1500/minute) and recovery (600/minute) budgets.
            self.state(Market::Futures)
                .cooldown
                .pace(&self.next_interest, Duration::from_millis(400))
                .await?;
            let next = Instant::now() + Duration::from_secs(5);
            let bytes = self.get(Market::Futures, &url, 16 << 10).await?;
            let received = Instant::now();
            let received_ms = now_ms();
            let interest: Interest<'_> =
                serde_json::from_slice(&bytes).context("Invalid Binance open interest")?;
            ensure!(
                interest.symbol == symbol,
                "Unexpected Binance open interest symbol"
            );
            if !connected {
                sink.connected();
                connected = true;
            }
            let observation = Observation {
                id: TradeId::Absent,
                source_ms: Some(interest.time),
                event_ms: None,
                received_ms,
                data: MarketData::OpenInterest {
                    open_interest: interest.open_interest,
                    quantity_unit: "base".into(),
                },
            };
            sink.observe(observation, received).await?;
            sleep_until(next.into()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_quotes_match_the_full_decoder() -> Result<()> {
        let schemas: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        for stream in ["spot.book_ticker", "futures.book_ticker"] {
            let saved = schemas["binance"][stream]["example"]["original"]
                .as_str()
                .unwrap();
            let expected: Ticker<'_> = serde_json::from_str(saved)?;
            let text = saved.split_ascii_whitespace().collect::<String>();
            assert_eq!(compact_ticker(&text).unwrap(), expected);
            assert!(compact_ticker(saved).is_none());
            for (end, _) in text.char_indices() {
                assert!(compact_ticker(&text[..end]).is_none());
            }
            // No trailing bytes can be hidden from the full decoder.
            assert!(compact_ticker(&text.repeat(2)).is_none());
        }
        Ok(())
    }
}
