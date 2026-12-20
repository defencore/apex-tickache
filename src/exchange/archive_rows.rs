//! Daily trade CSVs use fixed, unquoted columns. Keep native trade identity
//! and units, and use the archive retrieval time as the local receipt time.
use super::common::{decimal, epoch_ms};
use crate::model::{Feed, Market, Trade, TradeId, check_amount};
use anyhow::{Result, bail, ensure};

fn header(line: &str, exchange: &str, market: Market, feed: Feed) -> bool {
    match (exchange, market, feed) {
        ("binance", Market::Futures, Feed::Trades) => {
            line == "id,price,qty,quote_qty,time,is_buyer_maker"
        }
        ("binance", Market::Futures, Feed::AggTrades) => {
            line == "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker"
        }
        ("bybit", Market::Spot, Feed::Trades) => {
            line.strip_suffix(",rpi").unwrap_or(line) == "id,timestamp,price,volume,side"
        }
        ("bybit", Market::Futures, Feed::Trades) => {
            line.strip_suffix(",RPI").unwrap_or(line)
                == "timestamp,symbol,side,size,price,tickDirection,trdMatchID,grossValue,homeNotional,foreignNotional"
        }
        ("okx", _, Feed::Trades) => {
            line.strip_suffix(",source").unwrap_or(line)
                == "instrument_name,trade_id,side,price,size,created_time"
        }
        _ => false,
    }
}

fn number(raw: &str) -> Result<u64> {
    ensure!(
        raw.bytes().all(|b| b.is_ascii_digit()),
        "Invalid archive integer"
    );
    Ok(raw.parse()?)
}

fn amount(raw: &str) -> Result<String> {
    // Some older OKX archives use scientific notation for small sizes.
    if raw.contains(['e', 'E']) {
        let expanded = decimal(raw)?;
        check_amount(&expanded)?;
        Ok(expanded)
    } else {
        check_amount(raw)?;
        Ok(raw.to_owned())
    }
}

fn boolean(raw: &str) -> Result<bool> {
    match raw {
        "True" | "true" => Ok(true),
        "False" | "false" => Ok(false),
        _ => bail!("Invalid archive boolean"),
    }
}

fn seller(raw: &str) -> Result<bool> {
    match raw {
        "Sell" | "sell" | "SELL" => Ok(true),
        "Buy" | "buy" | "BUY" => Ok(false),
        _ => bail!("Invalid taker side"),
    }
}

fn rpi(extra: &[&str]) -> Result<Option<bool>> {
    match extra {
        [] => Ok(None),
        ["0"] => Ok(Some(false)),
        ["1"] => Ok(Some(true)),
        _ => bail!("Invalid Bybit RPI indicator"),
    }
}

fn bybit_seconds(raw: &str) -> Result<u64> {
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, "0"));
    ensure!(
        whole.len() == 10 && !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit()),
        "Invalid Bybit archive timestamp"
    );
    let digits = fraction.bytes().chain(std::iter::repeat(b'0'));
    let ms = digits.take(3).fold(0, |n, b| n * 10 + u64::from(b - b'0'));
    Ok(epoch_ms(number(whole)?)? + ms)
}

pub(crate) fn parse(
    line: &str,
    first: bool,
    exchange: &str,
    market: Market,
    feed: Feed,
    instrument: &str,
    received_ms: u64,
) -> Result<Option<Trade>> {
    ensure!(line.len() <= 1024, "Oversized archive row");
    let line = line.strip_suffix('\n').unwrap_or(line);
    let line = line.strip_suffix('\r').unwrap_or(line);
    let line = if first {
        line.strip_prefix('\u{feff}').unwrap_or(line)
    } else {
        line
    };
    if first && header(line, exchange, market, feed) {
        return Ok(None);
    }
    let mut columns = [""; 11];
    let mut len = 0;
    for field in line.split(',') {
        ensure!(
            len < columns.len() && !field.is_empty() && !field.contains(['"', '\r', '\n']),
            "Invalid archive column"
        );
        columns[len] = field;
        len += 1;
    }
    let mut first_id = None;
    let mut last_id = None;
    let mut quote_quantity = None;
    let mut is_rpi_trade = None;
    let mut quantity_unit = None;
    let (id, price, quantity, buyer_maker, trade_ms) = match (exchange, feed, &columns[..len]) {
        ("binance", Feed::Trades, [id, price, qty, quote, time, maker, tail @ ..]) => {
            best_match(market, tail)?;
            quote_quantity = Some(amount(quote)?);
            (
                TradeId::Numeric(number(id)?),
                price,
                qty,
                boolean(maker)?,
                epoch_ms(number(time)?)?,
            )
        }
        ("binance", Feed::AggTrades, [id, price, qty, first, last, time, maker, tail @ ..]) => {
            best_match(market, tail)?;
            first_id = Some(number(first)?);
            last_id = Some(number(last)?);
            ensure!(first_id <= last_id, "Invalid aggregate ID range");
            (
                TradeId::Numeric(number(id)?),
                price,
                qty,
                boolean(maker)?,
                epoch_ms(number(time)?)?,
            )
        }
        ("bybit", Feed::Trades, [index, time, price, qty, side, tail @ ..])
            if market == Market::Spot =>
        {
            // Spot numbers restart each day and cannot be matched to live IDs.
            number(index)?;
            is_rpi_trade = rpi(tail)?;
            (
                TradeId::Absent,
                price,
                qty,
                seller(side)?,
                epoch_ms(number(time)?)?,
            )
        }
        ("bybit", Feed::Trades, [time, symbol, side, qty, price, _, id, _, _, _, tail @ ..])
            if market == Market::Futures =>
        {
            ensure!(*symbol == instrument, "Unexpected Bybit archive instrument");
            ensure!(
                id.len() <= 128 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
                "Invalid Bybit trade ID"
            );
            is_rpi_trade = rpi(tail)?;
            (
                TradeId::Text((*id).to_owned()),
                price,
                qty,
                seller(side)?,
                bybit_seconds(time)?,
            )
        }
        ("okx", Feed::Trades, [symbol, id, side, price, qty, time, tail @ ..]) => {
            ensure!(*symbol == instrument, "Unexpected OKX archive instrument");
            ensure!(
                id.len() <= 64 && id.bytes().all(|b| b.is_ascii_digit()),
                "Invalid OKX trade ID"
            );
            if let [source] = tail {
                number(source)?;
            } else {
                ensure!(tail.is_empty(), "Unexpected OKX columns");
            }
            quantity_unit = (market == Market::Futures).then(|| "contracts".into());
            (
                TradeId::Text((*id).to_owned()),
                price,
                qty,
                seller(side)?,
                epoch_ms(number(time)?)?,
            )
        }
        _ => bail!("Unexpected historical trade format"),
    };
    Ok(Some(Trade {
        id,
        recovered: false,
        quantity_unit,
        trade_count: None,
        price: amount(price)?,
        quantity: amount(quantity)?,
        quote_quantity,
        is_rpi_trade,
        buyer_maker,
        trade_ms,
        event_ms: None,
        received_ms,
        first_id,
        last_id,
    }))
}

fn best_match(market: Market, tail: &[&str]) -> Result<()> {
    match (market, tail) {
        (Market::Spot, [flag]) => {
            boolean(flag)?;
        }
        (Market::Futures, []) => (),
        _ => bail!("Unexpected Binance archive columns"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::now_ms;
    use Feed::{AggTrades, Trades};
    use Market::{Futures, Spot};

    #[test]
    fn binance_preserves_aggregate_identity_and_spot_precision() -> Result<()> {
        let received = now_ms();
        let read = |line, first, market, feed| {
            parse(line, first, "binance", market, feed, "SOLUSDT", received)
        };
        // https://data.binance.vision/data/spot/daily/trades/SOLUSDT/SOLUSDT-trades-2025-05-05.zip
        let spot = "1246193906,143.94000000,0.45000000,64.77300000,1746403200057278,True,True";
        let row = read(spot, true, Spot, Trades)?.unwrap();
        assert_eq!(row.trade_ms, 1746403200057);
        assert_eq!(row.price, "143.94000000");
        assert_eq!(row.quote_quantity.as_deref(), Some("64.77300000"));
        assert!(row.buyer_maker);
        assert_eq!(row.event_ms, None);
        assert_eq!(row.received_ms, received);
        assert!(!row.recovered);

        // https://data.binance.vision/data/futures/um/daily/aggTrades/SOLUSDT/SOLUSDT-aggTrades-2025-05-05.zip
        let header =
            "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker";
        let agg = "895939736,143.86,0.05,2284735577,2284735579,1746403200045,true";
        assert!(read(header, true, Futures, AggTrades)?.is_none());
        assert!(read(header, false, Futures, AggTrades).is_err());
        assert!(read(spot, true, Futures, AggTrades).is_err());
        let row = read(agg, false, Futures, AggTrades)?.unwrap();
        assert_eq!(row.id, TradeId::Numeric(895939736));
        assert_eq!(
            (row.first_id, row.last_id),
            (Some(2284735577), Some(2284735579))
        );
        assert_eq!(row.trade_ms, 1746403200045);
        Ok(())
    }

    #[test]
    fn bybit_does_not_assign_daily_row_numbers_as_trade_ids() -> Result<()> {
        let read = |line, market| parse(line, false, "bybit", market, Trades, "SOLUSDT", now_ms());
        // https://public.bybit.com/spot/SOLUSDT/SOLUSDT_2025-05-11.csv.gz
        let spot = "1,1746921600082,177.89,0.225,sell,0";
        let row = read(spot, Spot)?.unwrap();
        assert_eq!(row.id, TradeId::Absent);
        assert_eq!(row.trade_ms, 1746921600082);
        assert_eq!(row.is_rpi_trade, Some(false));

        // https://public.bybit.com/trading/SOLUSDT/SOLUSDT2025-05-11.csv.gz
        let linear = "1746921600.0688,SOLUSDT,Sell,0.1,177.910,MinusTick,05c5ca64-444f-506e-be2f-6b98c8990381,1.7791e+09,0.1,17.791,0";
        let row = read(linear, Futures)?.unwrap();
        assert_eq!(
            row.id,
            TradeId::Text("05c5ca64-444f-506e-be2f-6b98c8990381".into())
        );
        assert_eq!(row.trade_ms, 1746921600068);
        assert_eq!(row.quantity, "0.1");
        assert_eq!(row.price, "177.910");
        assert!(row.buyer_maker);
        Ok(())
    }

    #[test]
    fn okx_keeps_contract_units_and_expands_exponents() -> Result<()> {
        let read = |line, market, instrument| {
            parse(line, false, "okx", market, Trades, instrument, now_ms())
        };
        // https://static.okx.com/cdn/okex/traderecords/trades/daily/20260922/SOL-USDT-SWAP-trades-2026-09-22.zip
        let swap = "SOL-USDT-SWAP,1626205073,buy,117.87,1.6,1790006400113,0";
        let row = read(swap, Futures, "SOL-USDT-SWAP")?.unwrap();
        assert_eq!(row.quantity_unit.as_deref(), Some("contracts"));
        assert_eq!(row.id, TradeId::Text("1626205073".into()));
        assert!(!row.buyer_maker);
        assert!(read(swap, Spot, "SOL-USDT").is_err());

        // https://static.okx.com/cdn/okex/traderecords/trades/daily/20220423/SOL-USDT-trades-2022-04-23.zip
        let spot = "SOL-USDT,46210514,SELL,99.692,8e-06,1650643208175";
        let row = read(spot, Spot, "SOL-USDT")?.unwrap();
        assert_eq!(row.quantity, "0.000008");
        assert_eq!(row.quantity_unit, None);
        assert!(row.buyer_maker);
        let truncated = spot.rsplit_once(',').unwrap().0;
        assert!(read(truncated, Spot, "SOL-USDT").is_err());
        Ok(())
    }
}
