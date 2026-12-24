//! Binance Vision USD-M observations. The metrics archive contains sampled
//! open interest, and mark price bars supply just one close per minute.
//! Percentage buckets in bookDepth are not individual order book levels.
use super::common::{decimal, epoch_ms};
use crate::model::{Feed, MarketData, Observation, TradeId};
use anyhow::{Context, Result, bail, ensure};
use chrono::NaiveDateTime;

const ROOT: &str = "https://data.binance.vision/data/futures/um/daily";
const QUOTES: &str =
    "update_id,best_bid_price,best_bid_qty,best_ask_price,best_ask_qty,transaction_time,event_time";
const METRICS: &str = "create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio";
const MARK: &str = "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore";

pub(crate) fn url(feed: Feed, instrument: &str, date: &str) -> Result<String> {
    let kind = match feed {
        Feed::BookTicker => "bookTicker",
        Feed::OpenInterest => "metrics",
        Feed::MarkPrice => {
            return Ok(format!(
                "{ROOT}/markPriceKlines/{instrument}/1m/{instrument}-1m-{date}.zip"
            ));
        }
        _ => bail!("Unsupported Binance observation archive"),
    };
    Ok(format!(
        "{ROOT}/{kind}/{instrument}/{instrument}-{kind}-{date}.zip"
    ))
}

fn columns<const N: usize>(line: &str) -> Result<[&str; N]> {
    let mut fields = line.split(',');
    let mut row = [""; N];
    for field in &mut row {
        *field = fields.next().context("Missing Binance CSV column")?;
    }
    ensure!(fields.next().is_none(), "Unexpected Binance CSV columns");
    Ok(row)
}

pub(crate) fn parse(
    line: &str,
    first: bool,
    feed: Feed,
    instrument: &str,
    received_ms: u64,
) -> Result<Option<Observation>> {
    let line = line.trim_end_matches(['\r', '\n']);
    let line = if first {
        line.trim_start_matches('\u{feff}')
    } else {
        line
    };
    if first
        && matches!(
            (feed, line),
            (Feed::BookTicker, QUOTES) | (Feed::OpenInterest, METRICS) | (Feed::MarkPrice, MARK)
        )
    {
        return Ok(None);
    }
    let (id, source_ms, event_ms, data) = match feed {
        Feed::BookTicker => {
            let [id, bid, bid_qty, ask, ask_qty, transaction, event] = columns(line)?;
            (
                TradeId::Numeric(id.parse()?),
                epoch_ms(transaction.parse()?)?,
                Some(epoch_ms(event.parse()?)?),
                MarketData::BookTicker {
                    best_bid: decimal(bid)?,
                    best_bid_qty: decimal(bid_qty)?,
                    best_ask: decimal(ask)?,
                    best_ask_qty: decimal(ask_qty)?,
                    quantity_unit: "base".into(),
                },
            )
        }
        Feed::OpenInterest => {
            let [time, symbol, interest, _, _, _, _, _] = columns(line)?;
            ensure!(symbol == instrument, "Unexpected Binance metrics symbol");
            let utc = NaiveDateTime::parse_from_str(time, "%Y-%m-%d %H:%M:%S")?.and_utc();
            (
                TradeId::Absent,
                epoch_ms(utc.timestamp_millis().try_into()?)?,
                None,
                MarketData::OpenInterest {
                    open_interest: decimal(interest)?,
                    quantity_unit: "base".into(),
                },
            )
        }
        Feed::MarkPrice => {
            // Older files omit the header. Use the exchange close timestamp
            // even when filtering a range that cuts through the minute.
            let [open_time, _, _, _, close, _, close_time, _, _, _, _, _] = columns(line)?;
            let start = epoch_ms(open_time.parse()?)?;
            let end = epoch_ms(close_time.parse()?)?;
            ensure!(
                end == super::history_metrics::minute_close(start)?,
                "Unexpected mark price interval"
            );
            (
                TradeId::Absent,
                end,
                None,
                MarketData::MarkPrice {
                    mark_price: decimal(close)?,
                    index_price: None,
                    funding_rate: None,
                    next_funding_ms: None,
                },
            )
        }
        _ => bail!("Unsupported Binance observation archive"),
    };
    let row = Observation {
        id,
        source_ms: Some(source_ms),
        event_ms,
        received_ms,
        data,
    };
    row.validate(feed)?;
    Ok(Some(row))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::now_ms;

    #[test]
    fn quotes_keep_both_exchange_timestamps() -> Result<()> {
        // SOLUSDT-bookTicker-2023-07-12.zip
        let raw = "3049607070314,22.04900000,17.00000000,22.05000000,233.00000000,1689120000030,1689120000034";
        let row = parse(raw, false, Feed::BookTicker, "SOLUSDT", now_ms())?.unwrap();
        assert_eq!(row.id.number(), Some(3049607070314));
        assert_eq!(row.source_ms, Some(1689120000030));
        assert_eq!(row.event_ms, Some(1689120000034));
        assert!(
            matches!(row.data, MarketData::BookTicker { best_ask_qty, .. } if best_ask_qty == "233.00000000")
        );
        Ok(())
    }

    #[test]
    fn metrics_read_base_interest_at_utc_sample_time() -> Result<()> {
        // SOLUSDT-metrics-2025-05-05.zip
        let raw = "2025-05-05 02:30:00,SOLUSDT,7468816.5900000000000000,1079990878.9140000000000000,2.17241947,1.64862600,2.13631435,0.79357800";
        let read = |line, symbol| parse(line, true, Feed::OpenInterest, symbol, now_ms());
        assert!(read(METRICS, "SOLUSDT")?.is_none());
        assert!(read(raw, "BTCUSDT").is_err());
        let row = read(raw, "SOLUSDT")?.unwrap();
        assert_eq!(row.source_ms, Some(1746412200000));
        assert!(
            matches!(row.data, MarketData::OpenInterest { open_interest, .. } if open_interest == "7468816.5900000000000000")
        );
        Ok(())
    }

    #[test]
    fn headerless_mark_prices_use_the_close() -> Result<()> {
        // markPriceKlines/SOLUSDT/1m/SOLUSDT-1m-2020-10-07.zip
        let raw =
            "1602028800000,2.17344167,2.17366539,2.17068236,2.17083691,0,1602028859999,0,60,0,0,0";
        let shifted = raw
            .replace("1602028800000", "1602028800001")
            .replace("1602028859999", "1602028860000");
        assert!(parse(&shifted, true, Feed::MarkPrice, "SOLUSDT", now_ms()).is_err());
        let row = parse(raw, true, Feed::MarkPrice, "SOLUSDT", now_ms())?.unwrap();
        assert_eq!(row.source_ms, Some(1602028859999));
        assert_eq!(row.event_ms, None);
        assert!(
            matches!(row.data, MarketData::MarkPrice { mark_price, .. } if mark_price == "2.17083691")
        );
        Ok(())
    }
}
