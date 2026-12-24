//! Gate publishes monthly fills and marks as CSV, and hourly sampled book
//! snapshots as JSON Lines. All three use gzip and UTC file boundaries.
//! https://www.gate.com/developer/historical_quotes
use super::common::{decimal, epoch_ms};
use crate::model::{Feed, Market, MarketData, Observation, Record, Trade, TradeId, check_amount};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::value::RawValue;

pub(crate) fn url(market: Market, feed: Feed, instrument: &str, period: &str) -> Result<String> {
    let (base, quote) = instrument
        .split_once('_')
        .context("Invalid Gate instrument")?;
    ensure!(
        [base, quote].iter().all(|s| !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()))
            && (market == Market::Spot || quote == "USDT"),
        "Invalid Gate archive market"
    );
    let product = if market == Market::Spot {
        "spot"
    } else {
        "futures_usdt"
    };
    let (kind, digits, suffix) = match (market, feed) {
        (Market::Spot, Feed::Trades) => ("deals", 6, "csv.gz"),
        (Market::Futures, Feed::Trades) => ("trades", 6, "csv.gz"),
        (Market::Futures, Feed::MarkPrice) => ("mark_prices", 6, "csv.gz"),
        (_, Feed::OrderBook | Feed::BookTicker) => ("orderbooks_slice", 10, "gz"),
        _ => bail!("Unsupported Gate archive feed"),
    };
    ensure!(
        period.len() == digits && period.bytes().all(|b| b.is_ascii_digit()),
        "Invalid Gate archive period"
    );
    let month = &period[..6];
    Ok(format!(
        "https://download.gatedata.org/{product}/{kind}/{month}/{instrument}-{period}.{suffix}"
    ))
}

// CSV and Futures snapshots have decimal Unix seconds. Spot snapshot
// timestamps are milliseconds. Preserve the original digits until truncation.
fn time(raw: &str) -> Result<u64> {
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    ensure!(
        whole.bytes().all(|b| b.is_ascii_digit())
            && fraction.bytes().all(|b| b.is_ascii_digit())
            && !raw.ends_with('.'),
        "Invalid Gate archive timestamp"
    );
    let integer = whole.parse::<u64>()?;
    let base = epoch_ms(integer)?;
    if integer >= 10_000_000_000 {
        return Ok(base);
    }
    Ok(base
        + fraction
            .bytes()
            .zip([100, 10, 1])
            .map(|(digit, scale)| u64::from(digit - b'0') * scale)
            .sum::<u64>())
}

fn amount(raw: &str) -> Result<String> {
    let value = decimal(raw)?;
    // decimal already validates the digits and precision of the magnitude.
    ensure!(!value.starts_with('-'), "Unexpected negative Gate amount");
    Ok(value)
}

// Gate uses [price, quantity] on Spot and {"p":price,"s":quantity} on
// Futures. A Serde struct accepts both. Raw values avoid decimal rounding.
#[derive(Deserialize)]
struct Level<'a> {
    #[serde(borrow)]
    p: &'a RawValue,
    #[serde(borrow)]
    s: &'a RawValue,
}

impl Level<'_> {
    fn pair(&self) -> Result<[String; 2]> {
        Ok([amount(self.p.get())?, amount(self.s.get())?])
    }
}

#[derive(Deserialize)]
struct Slice<'a> {
    id: Option<u64>,
    #[serde(borrow)]
    current: &'a RawValue,
    #[serde(borrow)]
    update: &'a RawValue,
    #[serde(borrow)]
    asks: Vec<Level<'a>>,
    #[serde(borrow)]
    bids: Vec<Level<'a>>,
}

// Choose the actual extreme without sorting or losing decimal precision.
fn best_level(levels: &[Level<'_>], bids: bool) -> Result<Option<[String; 2]>> {
    let mut best: Option<[String; 2]> = None;
    for level in levels {
        let [p, q] = level.pair()?;
        ensure!(
            [&p, &q]
                .iter()
                .all(|v| v.bytes().any(|b| matches!(b, b'1'..=b'9'))),
            "Empty Gate snapshot level"
        );
        if best.as_ref().is_none_or(|[prev, _]| {
            let order = crate::model::price(&p).cmp(&crate::model::price(prev));
            if bids { order.is_gt() } else { order.is_lt() }
        }) {
            best = Some([p, q]);
        }
    }
    Ok(best)
}

fn book(line: &str, market: Market, feed: Feed, received_ms: u64) -> Result<Option<Record>> {
    let row: Slice<'_> = serde_json::from_str(line)?;
    ensure!(
        row.bids.len().max(row.asks.len()) <= 200,
        "Oversized Gate depth snapshot"
    );
    let quantity_unit = if market == Market::Spot {
        "base"
    } else {
        "contracts"
    }
    .to_owned();
    let data = if feed == Feed::OrderBook {
        MarketData::OrderBook {
            bids: row.bids.iter().map(Level::pair).collect::<Result<_>>()?,
            asks: row.asks.iter().map(Level::pair).collect::<Result<_>>()?,
            quantity_unit,
        }
    } else {
        // A one-sided book is still a snapshot but supplies no two-sided quote.
        let (Some([best_bid, best_bid_qty]), Some([best_ask, best_ask_qty])) =
            (best_level(&row.bids, true)?, best_level(&row.asks, false)?)
        else {
            return Ok(None);
        };
        MarketData::BookTicker {
            best_bid,
            best_ask,
            best_bid_qty,
            best_ask_qty,
            quantity_unit,
        }
    };
    let mut observation = Observation {
        // Earlier hourly snapshots do not carry a sequence ID.
        id: row
            .id
            .map_or(TradeId::Absent, |id| TradeId::Text(id.to_string())),
        source_ms: Some(time(row.update.get())?),
        event_ms: Some(time(row.current.get())?),
        received_ms,
        data,
    };
    observation.validate_source(feed)?;
    if feed == Feed::OrderBook {
        observation.sort_snapshot()?;
    }
    Ok(Some(Record::Observation(observation)))
}

pub(crate) fn parse(
    line: &str,
    _first: bool,
    market: Market,
    feed: Feed,
    _instrument: &str,
    received_ms: u64,
) -> Result<Option<Record>> {
    if matches!(feed, Feed::OrderBook | Feed::BookTicker) {
        return book(line, market, feed, received_ms);
    }
    let mut fields = line.trim_end().split(',').map(str::trim);
    let mut field = || fields.next().context("Truncated Gate archive row");
    let timestamp = time(field()?)?;
    let second = field()?;
    let third = field()?;
    let fourth = field()?;
    let record = match (market, feed) {
        (Market::Futures, Feed::MarkPrice) => {
            // The final column is the last execution price, not the mark.
            if fourth.contains(['e', 'E']) {
                amount(fourth)?;
            } else {
                check_amount(fourth)?;
            }
            Record::Observation(Observation {
                id: TradeId::Absent,
                source_ms: Some(timestamp),
                event_ms: None,
                received_ms,
                data: MarketData::MarkPrice {
                    mark_price: amount(third)?,
                    index_price: Some(amount(second)?),
                    funding_rate: None,
                    next_funding_ms: None,
                },
            })
        }
        (_, Feed::Trades) => {
            ensure!(
                !second.is_empty()
                    && second.len() <= 20
                    && second.bytes().all(|b| b.is_ascii_digit()),
                "Invalid Gate archive trade ID"
            );
            let (quantity, buyer_maker) = match market {
                Market::Spot => {
                    let sell = match fields.next() {
                        Some("1") => true,
                        Some("2") => false,
                        _ => bail!("Invalid Gate archive taker side"),
                    };
                    (fourth, sell)
                }
                Market::Futures => match fourth.strip_prefix('-') {
                    Some(size) => (size, true),
                    None => (fourth, false),
                },
            };
            Record::Trade(Trade {
                id: TradeId::Text(second.to_owned()),
                price: amount(third)?,
                quantity: amount(quantity)?,
                buyer_maker,
                trade_ms: timestamp,
                event_ms: None,
                received_ms,
                recovered: false,
                quantity_unit: (market == Market::Futures).then(|| "contracts".to_string()),
                trade_count: None,
                quote_quantity: None,
                is_rpi_trade: None,
                first_id: None,
                last_id: None,
            })
        }
        _ => bail!("Unsupported Gate archive feed"),
    };
    ensure!(fields.next().is_none(), "Unexpected Gate archive columns");
    Ok(Some(record))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::now_ms;

    #[test]
    fn monthly_fills_and_marks_keep_units_and_source_times() -> Result<()> {
        // SOL_USDT-202505.csv.gz from spot/deals, futures_usdt/trades and
        // futures_usdt/mark_prices respectively.
        let received = now_ms();
        let spot = "1746057601.232252,14235857481,147.55,0.006,1";
        let sell = "1746057607.778748,87687634,147.52,-1";
        let mark = "1746057610.540897,147.5845,147.54,147.54";
        for (line, market, expected_ms, quantity, unit) in [
            (spot, Market::Spot, 1746057601232, "0.006", None),
            (sell, Market::Futures, 1746057607778, "1", Some("contracts")),
        ] {
            let Some(Record::Trade(trade)) =
                parse(line, true, market, Feed::Trades, "SOL_USDT", received)?
            else {
                bail!("Expected Gate fill")
            };
            assert!(trade.buyer_maker && !trade.recovered);
            assert_eq!(trade.trade_ms, expected_ms);
            assert_eq!(trade.quantity, quantity);
            assert_eq!(trade.quantity_unit.as_deref(), unit);
        }
        assert!(parse(sell, true, Market::Spot, Feed::Trades, "SOL_USDT", received).is_err());
        let Some(Record::Observation(observation)) = parse(
            mark,
            true,
            Market::Futures,
            Feed::MarkPrice,
            "SOL_USDT",
            received,
        )?
        else {
            bail!("Expected Gate mark")
        };
        assert_eq!(observation.source_ms, Some(1746057610540));
        let MarketData::MarkPrice {
            mark_price,
            index_price,
            ..
        } = observation.data
        else {
            bail!("Expected mark price")
        };
        assert_eq!(mark_price, "147.54");
        assert_eq!(index_price.as_deref(), Some("147.5845"));
        Ok(())
    }

    #[test]
    fn hourly_quotes_use_exact_extremes_and_fractional_seconds() -> Result<()> {
        // First row from https://download.gatedata.org/futures_usdt/orderbooks_slice/202611/BTC_USDT-2026110100.gz
        let line = r#"{"id":129647376205,"current":1793491201.306,"update":1793491201.286,"asks":[{"s":33155,"p":"77508.1"},{"s":229,"p":"77509.5"},{"s":700,"p":"77509.6"},{"s":700,"p":"77510.9"},{"s":1,"p":"77511"},{"s":129,"p":"77511.1"},{"s":1,"p":"77511.3"},{"s":1,"p":"77512.1"},{"s":48,"p":"77512.9"},{"s":20915,"p":"77514.2"}],"bids":[{"s":16092,"p":"77508"},{"s":4422,"p":"77500.5"},{"s":2076,"p":"77500.4"},{"s":2,"p":"77500.1"},{"s":12588,"p":"77500"},{"s":645,"p":"77498.3"},{"s":1,"p":"77498"},{"s":1,"p":"77497.1"},{"s":1,"p":"77497"},{"s":2,"p":"77496.9"}]}"#;
        let mut raw: Slice<'_> = serde_json::from_str(line)?;
        raw.bids.reverse();
        raw.asks.reverse();
        assert_eq!(best_level(&raw.bids, true)?.unwrap()[0], "77508");
        assert_eq!(best_level(&raw.asks, false)?.unwrap()[0], "77508.1");
        let mut reversed: serde_json::Value = serde_json::from_str(line)?;
        for side in ["bids", "asks"] {
            reversed[side].as_array_mut().unwrap().reverse();
        }
        let Some(Record::Observation(snapshot)) = book(
            &reversed.to_string(),
            Market::Futures,
            Feed::OrderBook,
            now_ms(),
        )?
        else {
            bail!("Expected snapshot")
        };
        snapshot.validate(Feed::OrderBook)?;
        let MarketData::OrderBook { bids, asks, .. } = snapshot.data else {
            bail!("Expected a complete snapshot")
        };
        assert_eq!(bids[0][0], "77508");
        assert_eq!(asks[0][0], "77508.1");
        reversed["asks"][0]["p"] = format!("{}0", asks[0][0]).into();
        assert!(
            book(
                &reversed.to_string(),
                Market::Futures,
                Feed::OrderBook,
                now_ms()
            )
            .is_err()
        );
        let link = url(Market::Futures, Feed::BookTicker, "BTC_USDT", "2026110100")?;
        assert!(link.ends_with("futures_usdt/orderbooks_slice/202611/BTC_USDT-2026110100.gz"));
        let Some(Record::Observation(quote)) =
            book(line, Market::Futures, Feed::BookTicker, now_ms())?
        else {
            bail!("Expected quote")
        };
        assert_eq!(quote.id, TradeId::Text("129647376205".into()));
        assert_eq!(quote.source_ms, Some(1793491201286));
        assert_eq!(quote.event_ms, Some(1793491201306));
        let MarketData::BookTicker {
            best_bid,
            best_ask,
            best_bid_qty,
            best_ask_qty,
            ..
        } = quote.data
        else {
            bail!("Expected best prices")
        };
        assert_eq!((best_bid.as_str(), best_ask.as_str()), ("77508", "77508.1"));
        assert_eq!(
            (best_bid_qty.as_str(), best_ask_qty.as_str()),
            ("16092", "33155")
        );
        Ok(())
    }
}
