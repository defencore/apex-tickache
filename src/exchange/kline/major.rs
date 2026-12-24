//! Native market candles. The REST adapters keep the same volume units and
//! field mapping for current updates and closed history.
use super::{Candle, DAY, Series, limited};
use crate::{
    exchange::common::{decimal, epoch_ms},
    model::{Market, now_ms},
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, RequestBuilder, Url};
use serde::Deserialize;
use serde_json::value::RawValue;

pub(super) fn limit(s: &Series) -> u64 {
    match (s.exchange.as_str(), s.market) {
        // On USD-M the next weight tier starts at 500 bars.
        ("binance", Market::Futures) => 499,
        ("okx", _) => 300,
        ("bitget", _) => (90 * DAY / s.step).min(100),
        _ => 1000,
    }
}

fn bybit_category(market: Market) -> &'static str {
    match market {
        Market::Spot => "spot",
        Market::Futures => "linear",
    }
}

// The recent endpoint has a moving, interval-dependent cut-off. Older
// intraday data uses BingX's historical endpoint. It runs in UTC+8, so
// only intervals with coincident UTC boundaries may use it.
fn bingx_archive(s: &Series, start: u64) -> bool {
    let days = match s.interval.as_str() {
        "1m" => 7,
        "5m" => 45,
        "15m" => 180,
        "30m" | "1h" | "4h" => 360,
        _ => return false,
    };
    now_ms().saturating_sub(start) >= days * DAY - s.step
}

pub(super) fn request(
    client: &Client,
    s: &Series,
    start: u64,
    end: u64,
    live: bool,
) -> Result<RequestBuilder> {
    let venue = s.exchange.as_str();
    let historical_spot =
        venue == "bingx" && s.market == Market::Spot && !live && bingx_archive(s, start);
    let mut url = Url::parse(match (venue, s.market) {
        ("binance", Market::Spot) => "https://data-api.binance.vision/api/v3/klines",
        ("binance", Market::Futures) => "https://fapi.binance.com/fapi/v1/klines",
        ("bybit", _) => "https://api.bybit.com/v5/market/kline",
        ("okx", _) if live => "https://openapi.okx.com/api/v5/market/candles",
        ("okx", _) => "https://openapi.okx.com/api/v5/market/history-candles",
        ("bitget", _) if live => "https://api.bitget.com/api/v3/market/candles",
        ("bitget", _) => "https://api.bitget.com/api/v3/market/history-candles",
        ("bingx", Market::Spot) if historical_spot => {
            "https://open-api.bingx.com/openApi/market/his/v1/kline"
        }
        ("bingx", Market::Spot) => "https://open-api.bingx.com/openApi/spot/v2/market/kline",
        ("bingx", Market::Futures) => "https://open-api.bingx.com/openApi/swap/v3/quote/klines",
        _ => bail!("Unsupported Kline venue"),
    })?;
    let interval = match (venue, s.interval.as_str()) {
        ("bybit", "1d") => "D",
        ("bybit", "4h") => "240",
        ("bybit", "1h") => "60",
        ("bybit", bar) => bar.strip_suffix('m').context("Invalid Bybit interval")?,
        ("okx" | "bitget", "1d") => "1Dutc",
        ("okx" | "bitget", "4h") => "4H",
        ("okx" | "bitget", "1h") => "1H",
        (_, bar) => bar,
    };
    let count = (end - start) / s.step;
    ensure!((1..=limit(s)).contains(&count), "Invalid Kline page size");
    let mut query = url.query_pairs_mut();
    let (symbol_key, interval_key) = if venue == "okx" {
        ("instId", "bar")
    } else {
        ("symbol", "interval")
    };
    query
        .append_pair(symbol_key, &s.wire)
        .append_pair(interval_key, interval)
        .append_pair("limit", &count.to_string());
    match venue {
        "bitget" => {
            let category = if s.market == Market::Spot {
                "SPOT"
            } else {
                "USDT-FUTURES"
            };
            query.append_pair("category", category);
        }
        "bybit" => {
            query.append_pair("category", bybit_category(s.market));
        }
        "bingx" if !historical_spot => {
            query.append_pair("timeZone", "0");
        }
        _ => (),
    }
    if !live {
        // OKX uses exclusive bounds in reverse order. Bitget truncates the
        // end to a candle boundary, so subtracting 1 ms drops the last row.
        let (lower, a, upper, b) = match venue {
            "okx" => ("before", start - 1, "after", end),
            "bybit" => ("start", start, "end", end - 1),
            "bitget" => ("startTime", start, "endTime", end),
            _ => ("startTime", start, "endTime", end - 1),
        };
        query
            .append_pair(lower, &a.to_string())
            .append_pair(upper, &b.to_string());
    }
    drop(query);
    Ok(client.get(url))
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow, alias = "retCode")]
    code: &'a RawValue,
    #[serde(borrow, alias = "result")]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Bybit<'a> {
    symbol: &'a str,
    category: &'a str,
    #[serde(borrow)]
    list: &'a RawValue,
}

#[derive(Deserialize)]
struct Swap<'a> {
    time: u64,
    #[serde(borrow)]
    open: &'a RawValue,
    high: &'a RawValue,
    low: &'a RawValue,
    close: &'a RawValue,
    volume: &'a RawValue,
}

fn number(raw: &RawValue) -> Result<u64> {
    Ok(raw.get().trim_matches('"').parse()?)
}

// Deserialize fixed-width arrays into one allocation per page. Serde
// rejects extra and missing fields before the column indexes are used.
fn array_page<'a, const WIDTH: usize>(
    s: &Series,
    bytes: &'a [u8],
    volume: usize,
    quote: usize,
) -> Result<Vec<Candle>>
where
    [&'a RawValue; WIDTH]: Deserialize<'a>,
{
    let rows: Vec<[&'a RawValue; WIDTH]> = serde_json::from_slice(bytes)?;
    rows.iter()
        .map(|row| array(s, row, volume, quote))
        .collect()
}

fn array(s: &Series, row: &[&RawValue], volume: usize, quote: usize) -> Result<Candle> {
    let open_ms = epoch_ms(number(row[0])?)?;
    if matches!(s.exchange.as_str(), "binance" | "bingx") {
        ensure!(
            epoch_ms(number(row[6])?)? == open_ms + s.step - 1,
            "Inconsistent Kline close time"
        );
    }
    let confirmed = if s.exchange == "okx" {
        Some(match number(row[8])? {
            0 => false,
            1 => true,
            _ => bail!("Invalid OKX candle finality"),
        })
    } else {
        None
    };
    Ok(Candle {
        open_ms,
        open: decimal(row[1].get())?,
        high: decimal(row[2].get())?,
        low: decimal(row[3].get())?,
        close: decimal(row[4].get())?,
        volume: decimal(row[volume].get())?,
        volume_unit: "base",
        quote_volume: Some(decimal(row[quote].get())?),
        trade_count: (s.exchange == "binance")
            .then(|| number(row[8]))
            .transpose()?,
        confirmed,
    })
}

pub(super) fn decode(s: &Series, bytes: &[u8], _live: bool) -> Result<Vec<Candle>> {
    // Preserve numeric lexemes throughout, including unquoted BingX spot
    // prices. JSON floating-point conversion would silently lose precision.
    let payload = if s.exchange == "binance"
        && bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'[')
    {
        bytes
    } else {
        let envelope: Envelope<'_> = serde_json::from_slice(bytes)?;
        let code = envelope.code.get().trim_matches('"');
        match (s.exchange.as_str(), code) {
            ("binance", "-1003" | "-1015")
            | ("bybit", "10006" | "10429" | "429")
            | ("okx", "50011" | "50040")
            | ("bitget", "429")
            | ("bingx", "100410" | "100429") => return Err(limited()),
            ("bitget", "00000") | ("bybit" | "okx" | "bingx", "0") => (),
            ("bingx", "100204") => bail!("BingX candle period outside available history"),
            _ => bail!("{} Kline request failed (code {code})", s.exchange),
        }
        let data = envelope
            .data
            .context("Missing Kline data")?
            .get()
            .as_bytes();
        if s.exchange == "bybit" {
            let result: Bybit<'_> = serde_json::from_slice(data)?;
            ensure!(
                result.symbol == s.wire && result.category == bybit_category(s.market),
                "Mismatched Bybit Kline series"
            );
            result.list.get().as_bytes()
        } else {
            data
        }
    };
    if s.exchange == "bingx" && s.market == Market::Futures {
        let rows: Vec<Swap<'_>> = serde_json::from_slice(payload)?;
        return rows
            .into_iter()
            .map(|row| {
                Ok(Candle {
                    open_ms: epoch_ms(row.time)?,
                    open: decimal(row.open.get())?,
                    high: decimal(row.high.get())?,
                    low: decimal(row.low.get())?,
                    close: decimal(row.close.get())?,
                    volume: decimal(row.volume.get())?,
                    volume_unit: "base",
                    quote_volume: None,
                    trade_count: None,
                    confirmed: None,
                })
            })
            .collect();
    }
    match s.exchange.as_str() {
        "binance" => array_page::<12>(s, payload, 5, 7),
        "bybit" | "bitget" => array_page::<7>(s, payload, 5, 6),
        // OKX swaps use [5] for contracts and [6] for the base currency.
        "okx" if s.market == Market::Futures => array_page::<9>(s, payload, 6, 7),
        "okx" => array_page::<9>(s, payload, 5, 7),
        "bingx" => array_page::<8>(s, payload, 5, 7),
        _ => bail!("Unknown Kline layout"),
    }
}
