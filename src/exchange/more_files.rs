//! Public trade archives from KuCoin, Bitget and HTX. All use text identifiers
//! in the live schemas, even when an archive writes only digits.
use super::common::{decimal, epoch_ms};
use crate::model::{Feed, Market, MarketData, Observation, Trade, TradeId, check_amount};
use anyhow::{Context, Result, bail, ensure};

const HTX: &str = "https://futures.htx.com/data/historical_data";

pub(crate) const HTX_SPOT_QUOTES: &[&str] = &["USDT", "USDC", "USDD", "USD1", "KGST", "BTC", "ETH"];

fn htx_pair(market: Market, instrument: &str) -> Result<String> {
    match market {
        Market::Spot => {
            for &quote in HTX_SPOT_QUOTES {
                if let Some(base) = instrument.strip_suffix(quote)
                    && !base.is_empty()
                {
                    return Ok(format!("{base}-{quote}"));
                }
            }
            bail!("Unknown HTX archive quote currency")
        }
        Market::Futures => {
            let base = instrument
                .strip_suffix("USDT")
                .filter(|s| !s.is_empty())
                .context("HTX linear archives require a USDT pair")?;
            Ok(format!("{base}-USDT-PERP"))
        }
    }
}

pub(crate) fn verify_htx_symbol(market: Market, instrument: &str, wire: &str) -> Result<()> {
    let pair = match market {
        Market::Spot => wire,
        Market::Futures => wire
            .strip_suffix("-PERP")
            .context("Expected an HTX perpetual")?,
    };
    let (base, quote) = pair.split_once('-').context("Missing HTX quote")?;
    ensure!(
        !base.is_empty()
            && !quote.is_empty()
            && instrument.strip_prefix(base) == Some(quote)
            && (market == Market::Spot || quote == "USDT"),
        "Unexpected HTX archive instrument"
    );
    Ok(())
}

pub(crate) fn htx_book_url(market: Market, instrument: &str, date: &str) -> Result<String> {
    let pair = htx_pair(market, instrument)?;
    let (folder, depth) = match market {
        Market::Spot => ("spot", 400),
        Market::Futures => ("futures", 150),
    };
    Ok(format!(
        "{HTX}/{folder}/daily/orderbook/lv{depth}/{pair}/{pair}-l2orderbook-{depth}lv-{date}.tar.gz"
    ))
}

pub(crate) fn htx_mark_url(instrument: &str, date: &str) -> Result<String> {
    let pair = htx_pair(Market::Futures, instrument)?;
    Ok(format!(
        "{HTX}/futures/daily/mark-klines/{pair}/1m/{pair}-mark-price-klines-1m-{date}.zip"
    ))
}

/// Bitget changed naming twice. A date is only a hint for the first probe.
/// Find the published layout once per day, then use it for every part.
pub(crate) fn bitget_candidates(market: Market, instrument: &str, date: &str) -> [String; 3] {
    let (code, pair) = match market {
        Market::Spot => ("SPBL", instrument.to_owned()),
        Market::Futures => match instrument.strip_suffix("USDC") {
            Some(base) => ("CMCBL", format!("{base}PERP")),
            None => ("UMCBL", instrument.to_owned()),
        },
    };
    let root = format!("https://img.bitgetimg.com/online/trades/{code}/{pair}");
    let day = date.replace('-', "");
    let oldest = format!("{root}/{pair}_{code}_{day}_001.zip");
    let middle = format!("{root}/{day}_001.zip");
    let newest = format!("{root}/{pair}_{day}_001.zip");
    if date < "2024-12-01" {
        [oldest, middle, newest]
    } else if date < "2026-10-01" {
        [middle, newest, oldest]
    } else {
        [newest, middle, oldest]
    }
}

pub(crate) fn bitget_part(first_url: &str, part: u16) -> Option<String> {
    if !(1..=999).contains(&part) {
        return None;
    }
    let base = first_url.strip_suffix("_001.zip")?;
    Some(format!("{base}_{part:03}.zip"))
}

pub(crate) fn url(exchange: &str, market: Market, instrument: &str, date: &str) -> Result<String> {
    match exchange {
        "kucoin" => {
            // The archive names Bitcoin BTCUSDTM, unlike the live XBTUSDTM.
            let (market, suffix) = match market {
                Market::Spot => ("spot", ""),
                Market::Futures => {
                    ensure!(
                        instrument.len() > 4
                            && (instrument.ends_with("USDT") || instrument.ends_with("USDC")),
                        "KuCoin linear archives require a USDT or USDC pair"
                    );
                    ("futures", "M")
                }
            };
            let pair = format!("{instrument}{suffix}");
            Ok(format!(
                "https://historical-data.kucoin.com/data/{market}/daily/trades/{pair}/{pair}-trades-{date}.zip"
            ))
        }
        "bitget" => {
            ensure!(
                market == Market::Spot
                    || (instrument.len() > 4
                        && (instrument.ends_with("USDT") || instrument.ends_with("USDC"))),
                "Bitget linear archives require a USDT or USDC pair"
            );
            let [first, ..] = bitget_candidates(market, instrument, date);
            Ok(first)
        }
        "htx" if date < "2026-02-01" => {
            // The older trade archive uses a different path, pair code and CSV format.
            let (folder, pair) = match market {
                Market::Spot => ("spot", instrument.to_owned()),
                Market::Futures => {
                    let pair = htx_pair(market, instrument)?;
                    ("linear-swap", pair.trim_end_matches("-PERP").to_owned())
                }
            };
            Ok(format!(
                "https://futures.htx.com/data/data/trades/{folder}/daily/{pair}/{pair}-trades-{date}.zip"
            ))
        }
        "htx" => {
            let pair = htx_pair(market, instrument)?;
            let folder = if market == Market::Spot {
                "spot"
            } else {
                "futures"
            };
            Ok(format!(
                "{HTX}/{folder}/daily/trades/{pair}/{pair}-trades-{date}.zip"
            ))
        }
        _ => bail!("Unsupported trade archive"),
    }
}

fn amount(value: &str) -> Result<String> {
    let result = decimal(value)?;
    check_amount(&result)?;
    Ok(result)
}

fn columns<const N: usize>(line: &str) -> Result<[&str; N]> {
    let mut row = [""; N];
    let mut fields = line.split(',');
    for field in &mut row {
        *field = fields
            .next()
            .filter(|s| !s.is_empty())
            .context("Missing archive column")?;
    }
    ensure!(fields.next().is_none(), "Unexpected archive columns");
    Ok(row)
}

pub(crate) fn htx_mark(
    line: &str,
    first: bool,
    instrument: &str,
    received_ms: u64,
) -> Result<Option<Observation>> {
    let line = line.trim_end_matches(['\r', '\n']);
    ensure!(
        line.len() <= 1024 && !line.contains('"'),
        "Unexpected HTX mark row"
    );
    if first {
        ensure!(
            line.trim_start_matches('\u{feff}') == "instId,open,high,low,close,ts",
            "Unexpected HTX mark header"
        );
        return Ok(None);
    }
    let [wire, open, high, low, close, ts] = columns(line)?;
    verify_htx_symbol(Market::Futures, instrument, wire)?;
    for value in [open, high, low] {
        check_amount(value)?;
    }
    // The source timestamp is the bar opening in seconds. The close only
    // becomes available at the end of that minute.
    let start = epoch_ms(ts.parse()?)?;
    ensure!(start.is_multiple_of(60_000), "Unexpected HTX mark time");
    let row = Observation {
        id: TradeId::Absent,
        source_ms: Some(start + 59_999),
        event_ms: None,
        received_ms,
        data: MarketData::MarkPrice {
            mark_price: amount(close)?,
            index_price: None,
            funding_rate: None,
            next_funding_ms: None,
        },
    };
    row.validate(Feed::MarkPrice)?;
    Ok(Some(row))
}

pub(crate) fn parse(
    line: &str,
    first: bool,
    exchange: &str,
    market: Market,
    instrument: &str,
    received_ms: u64,
) -> Result<Option<Trade>> {
    let line = line.trim_end_matches(['\r', '\n']);
    ensure!(
        line.len() <= 1024 && !line.contains('"'),
        "Unexpected trade row"
    );
    let line = if first {
        line.trim_start_matches('\u{feff}')
    } else {
        line
    };
    // Older HTX files omit the header. Keep the first execution when the
    // first field starts with a digit.
    if first && !(exchange == "htx" && line.starts_with(|c: char| c.is_ascii_digit())) {
        // Validate the header explicitly. Swapping the size and side columns
        // or treating quote turnover as base size would corrupt the export.
        let header = match exchange {
            "kucoin" => "trade_id,trade_time,price,size,side",
            "bitget" => "trade_id,timestamp,price,side,volume(quote),size(base)",
            "htx" if line.starts_with("instId,") => "instId,tradeId,px,side,size,ts",
            "htx" if market == Market::Spot => {
                "Trade ID,Trade Time,Trade Price,Volume (Base Currency),Side (buy/sell)"
            }
            "htx" => {
                "Trade ID,Trade Time,Trade Price,Volume (in Contracts),Volume (in Base Currency),Turnover,Side (buy/sell)"
            }
            _ => bail!("Unsupported trade archive"),
        };
        ensure!(line == header, "Unexpected trade archive header");
        return Ok(None);
    }
    let (id, ts, px, size, side, quote_quantity) = match exchange {
        "htx"
            if line
                .split_once(',')
                .is_some_and(|(name, _)| name.contains('-')) =>
        {
            let [wire, id, px, side, size, ts] = columns(line)?;
            verify_htx_symbol(market, instrument, wire)?;
            (id, ts, px, size, side, None)
        }
        "htx" if market == Market::Futures => {
            let [id, ts, px, contracts, base, quote, side] = columns(line)?;
            check_amount(base)?;
            (id, ts, px, contracts, side, Some(amount(quote)?))
        }
        "kucoin" | "htx" => {
            let [id, ts, px, size, side] = columns(line)?;
            (id, ts, px, size, side, None)
        }
        "bitget" => {
            let [id, ts, px, side, quote, size] = columns(line)?;
            (id, ts, px, size, side, Some(amount(quote)?))
        }
        _ => bail!("Unsupported trade archive"),
    };
    ensure!(
        id.len() <= 128
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || exchange == "kucoin" && b.is_ascii_hexdigit()),
        "Invalid trade ID"
    );
    let trade_ms = epoch_ms(ts.parse()?)?;
    let price = amount(px)?;
    let quantity = amount(size)?;
    let buyer_maker = match side {
        "sell" | "SELL" => true,
        "buy" | "BUY" => false,
        _ => bail!("Unexpected trade side"),
    };
    Ok(Some(Trade {
        id: TradeId::Text(id.to_owned()),
        recovered: false,
        quantity_unit: (matches!(exchange, "kucoin" | "htx") && market == Market::Futures)
            .then(|| "contracts".into()),
        trade_count: None,
        price,
        quantity,
        quote_quantity,
        is_rpi_trade: None,
        buyer_maker,
        trade_ms,
        event_ms: None,
        received_ms,
        first_id: None,
        last_id: None,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::now_ms;

    #[test]
    fn htx_keeps_headerless_fills_and_contract_volume() -> Result<()> {
        // HTX SOLUSDT daily archives, 2025-05-05.
        let row = "151425839,1746374403752,146.812200000000000000,4.050000000000000000,buy";
        let trade = parse(row, true, "htx", Market::Spot, "SOLUSDT", now_ms())?.unwrap();
        assert_eq!(trade.trade_ms, 1746374403752);
        assert!(!trade.buyer_maker);
        assert!(trade.quantity_unit.is_none());
        let row = "100013460966894,1746374438245,146.806900000000000000,41.000000000000000000,41.000000000000000000,6019.082900000000000000,buy";
        let trade = parse(row, true, "htx", Market::Futures, "SOLUSDT", now_ms())?.unwrap();
        assert_eq!(trade.quantity_unit.as_deref(), Some("contracts"));
        assert_eq!(
            trade.quote_quantity.as_deref(),
            Some("6019.082900000000000000")
        );
        Ok(())
    }

    #[test]
    fn htx_verifies_instrument_and_uses_the_minute_close() -> Result<()> {
        // HTX daily trade and one-minute mark archives, 2026-10-19.
        let market = Market::Futures;
        let row = "SOL-USDT-PERP,100024363957100,102.149200000000000000,sell,25.000000000000000000,1792339200450";
        let trade = parse(row, false, "htx", market, "SOLUSDT", now_ms())?.unwrap();
        assert_eq!(trade.quantity, "25.000000000000000000");
        assert!(trade.buyer_maker);
        assert!(parse(row, false, "htx", market, "BTCUSDT", now_ms()).is_err());
        assert!(parse(row, false, "htx", Market::Spot, "SOLUSDT", now_ms()).is_err());
        let row = "SOL-USDT-PERP,100.5114,100.644,100.3902,100.644,1792352760";
        let mark = htx_mark(row, false, "SOLUSDT", now_ms())?.unwrap();
        assert_eq!(mark.source_ms, Some(1792352819999));
        assert!(
            matches!(mark.data, MarketData::MarkPrice{mark_price,..} if mark_price == "100.644")
        );
        Ok(())
    }

    #[test]
    fn kucoin_archive_uses_distinct_wire_names_and_text_ids() -> Result<()> {
        // https://historical-data.kucoin.com/data/futures/daily/trades/BTCUSDTM/BTCUSDTM-trades-2023-08-21.zip
        let market = Market::Futures;
        assert!(
            url("kucoin", market, "BTCUSDT", "2023-08-21")?
                .ends_with("/BTCUSDTM/BTCUSDTM-trades-2023-08-21.zip")
        );
        let row = "64e2a9010000650065bfd934,1692576001276,26173.80000000000000000000,4,sell";
        let trade = parse(row, false, "kucoin", market, "BTCUSDT", now_ms())?.unwrap();
        assert_eq!(trade.id, TradeId::Text("64e2a9010000650065bfd934".into()));
        assert_eq!(trade.quantity, "4");
        assert_eq!(trade.quantity_unit.as_deref(), Some("contracts"));
        assert!(trade.buyer_maker);

        // https://historical-data.kucoin.com/data/spot/daily/trades/SOLUSDT/SOLUSDT-trades-2025-05-05.zip
        let row =
            "14433686041417729,1746403205081,143.90300000000000000000,0.01380000000000000000,BUY";
        let trade = parse(row, false, "kucoin", Market::Spot, "SOLUSDT", now_ms())?.unwrap();
        assert_eq!(trade.id, TradeId::Text("14433686041417729".into()));
        assert_eq!(trade.quantity, "0.01380000000000000000");
        assert!(trade.quantity_unit.is_none());
        assert!(!trade.buyer_maker);
        Ok(())
    }

    #[test]
    fn bitget_usdc_perpetuals_use_the_archive_instrument() -> Result<()> {
        let market = Market::Futures;
        let old = url("bitget", market, "BTCUSDC", "2023-09-01")?;
        assert!(old.ends_with("/CMCBL/BTCPERP/BTCPERP_CMCBL_20230901_001.zip"));
        let recent = url("bitget", market, "BTCUSDC", "2026-11-11")?;
        assert!(recent.ends_with("/CMCBL/BTCPERP/BTCPERP_20261111_001.zip"));
        let row = "1504079496077893632,1794326416000,73223,sell,21.9669,0.0003";
        let trade = parse(row, false, "bitget", market, "BTCUSDC", now_ms())?.unwrap();
        assert_eq!(trade.quantity, "0.0003");
        assert!(trade.quantity_unit.is_none());
        assert_eq!(trade.quote_quantity.as_deref(), Some("21.9669"));
        Ok(())
    }

    #[test]
    fn bitget_keeps_base_size_and_quote_turnover_separate() -> Result<()> {
        // https://img.bitgetimg.com/online/trades/UMCBL/SOLUSDT/20250505_002.zip
        let market = Market::Futures;
        let first = url("bitget", market, "SOLUSDT", "2025-05-05")?;
        assert!(
            bitget_part(&first, 2)
                .unwrap()
                .ends_with("/20250505_002.zip")
        );
        assert!(bitget_part(&first, 0).is_none());
        let row = "1303132952842096651,1746417027000,144.852,sell,3288.1404,22.7";
        let trade = parse(row, false, "bitget", market, "SOLUSDT", now_ms())?.unwrap();
        assert_eq!(trade.quantity, "22.7");
        assert_eq!(trade.quote_quantity.as_deref(), Some("3288.1404"));
        assert_eq!(trade.trade_ms, 1746417027000);
        assert!(trade.buyer_maker);
        assert!(parse(row, true, "bitget", market, "SOLUSDT", now_ms()).is_err());
        assert!(parse(row, false, "kucoin", market, "SOLUSDT", now_ms()).is_err());
        Ok(())
    }
}
