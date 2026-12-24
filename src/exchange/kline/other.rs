//! Gate, KuCoin and MEXC publish native spot and USDT perpetual candles.
//! Keep the numeric lexemes intact, including fractional contract counts.
use super::{Candle, Series};
use crate::{
    exchange::common::{decimal, epoch_ms},
    model::Market,
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, RequestBuilder};
use serde::Deserialize;
use serde_json::value::RawValue;

pub(super) fn limit(s: &Series) -> u64 {
    // KuCoin Classic futures can truncate a longer time range to 200
    // even when its first and last candles both exist.
    match (s.exchange.as_str(), s.market) {
        ("kucoin", Market::Futures) => 200,
        _ => 500,
    }
}

pub(super) fn request(
    client: &Client,
    s: &Series,
    start: u64,
    end: u64,
    live: bool,
) -> Result<RequestBuilder> {
    let step = s.step;
    ensure!(start < end && step > 0, "Invalid candle bounds");
    let count = (end - start).div_ceil(step);
    ensure!(count <= limit(s), "Candle page exceeds the venue limit");
    let symbol = &s.wire;
    let bar = s.interval.as_str();
    let last = end - 1;
    let from = start / 1_000;
    let to = last / 1_000;
    let url = match (s.exchange.as_str(), s.market) {
        ("gate", market) => {
            let path = match market {
                Market::Spot => "spot/candlesticks?currency_pair",
                Market::Futures => "futures/usdt/candlesticks?contract",
            };
            // Gate rejects limit together with from/to.
            let range = if live {
                format!("limit={count}")
            } else {
                format!("from={from}&to={to}")
            };
            return Ok(client
                .get(format!(
                    "https://api.gateio.ws/api/v4/{path}={symbol}&interval={bar}&{range}"
                ))
                .header("X-Gate-Size-Decimal", "1"));
        }
        ("kucoin", Market::Spot) => {
            let kind = match bar {
                "1m" => "1min",
                "5m" => "5min",
                "15m" => "15min",
                "30m" => "30min",
                "1h" => "1hour",
                "4h" => "4hour",
                "1d" => "1day",
                _ => bail!("Unsupported KuCoin spot candle interval"),
            };
            let until = if live {
                String::new()
            } else {
                format!("&endAt={to}")
            };
            format!(
                "https://api.kucoin.com/api/v1/market/candles?symbol={symbol}&type={kind}&startAt={from}{until}"
            )
        }
        ("kucoin", Market::Futures) => {
            let minutes = step / 60_000;
            let until = if live {
                String::new()
            } else {
                format!("&to={last}")
            };
            format!(
                "https://api-futures.kucoin.com/api/v1/kline/query?symbol={symbol}&granularity={minutes}&from={start}{until}"
            )
        }
        ("mexc", Market::Spot) => {
            let kind = if bar == "1h" { "60m" } else { bar };
            let range = if live {
                String::new()
            } else {
                format!("&startTime={start}&endTime={last}")
            };
            format!(
                "https://api.mexc.com/api/v3/klines?symbol={symbol}&interval={kind}&limit={count}{range}"
            )
        }
        ("mexc", Market::Futures) => {
            let kind = match bar {
                "1m" => "Min1",
                "5m" => "Min5",
                "15m" => "Min15",
                "30m" => "Min30",
                "1h" => "Min60",
                "4h" => "Hour4",
                "1d" => "Day1",
                _ => bail!("Unsupported MEXC futures candle interval"),
            };
            let until = if live {
                String::new()
            } else {
                format!("&end={to}")
            };
            format!(
                "https://api.mexc.com/api/v1/contract/kline/{symbol}?interval={kind}&start={from}{until}"
            )
        }
        _ => bail!("Unsupported candle provider"),
    };
    Ok(client.get(url))
}

type Raw<'a> = &'a RawValue;

fn number(raw: Raw<'_>) -> Result<u64> {
    Ok(raw.get().trim_matches('"').parse()?)
}

fn candle(
    market: Market,
    time: Raw<'_>,
    [open, high, low, close]: [Raw<'_>; 4],
    volume: Raw<'_>,
    turnover: Option<Raw<'_>>,
    confirmed: Option<bool>,
) -> Result<Candle> {
    Ok(Candle {
        open_ms: epoch_ms(number(time)?)?,
        open: decimal(open.get())?,
        high: decimal(high.get())?,
        low: decimal(low.get())?,
        close: decimal(close.get())?,
        volume: decimal(volume.get())?,
        volume_unit: match market {
            Market::Spot => "base",
            Market::Futures => "contracts",
        },
        quote_volume: turnover.map(|value| decimal(value.get())).transpose()?,
        trade_count: None,
        confirmed,
    })
}

#[derive(Deserialize)]
struct GateBar<'a> {
    #[serde(borrow)]
    t: Raw<'a>,
    o: Raw<'a>,
    h: Raw<'a>,
    l: Raw<'a>,
    c: Raw<'a>,
    v: Raw<'a>,
    sum: Option<Raw<'a>>,
}

#[derive(Deserialize)]
struct Columns<'a> {
    #[serde(borrow)]
    time: Vec<Raw<'a>>,
    open: Vec<Raw<'a>>,
    high: Vec<Raw<'a>>,
    low: Vec<Raw<'a>>,
    close: Vec<Raw<'a>>,
    vol: Vec<Raw<'a>>,
    amount: Vec<Raw<'a>>,
}

fn mexc_contracts(body: &[u8]) -> Result<Vec<Candle>> {
    let rows: Columns<'_> = serde_json::from_slice(body)?;
    let count = rows.time.len();
    ensure!(
        [
            &rows.open,
            &rows.high,
            &rows.low,
            &rows.close,
            &rows.vol,
            &rows.amount
        ]
        .iter()
        .all(|values| values.len() == count),
        "Inconsistent MEXC candle columns"
    );
    (0..count)
        .map(|i| {
            candle(
                Market::Futures,
                rows.time[i],
                [rows.open[i], rows.high[i], rows.low[i], rows.close[i]],
                rows.vol[i],
                Some(rows.amount[i]),
                None,
            )
        })
        .collect()
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    code: Option<Raw<'a>>,
    label: Option<&'a str>,
    success: Option<bool>,
    data: Option<Raw<'a>>,
}

fn payload<'a>(s: &Series, bytes: &'a [u8]) -> Result<&'a [u8]> {
    let name = s.exchange.as_str();
    if (name == "gate" || (name == "mexc" && s.market == Market::Spot))
        && bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'[')
    {
        return Ok(bytes);
    }
    let env: Envelope<'_> = serde_json::from_slice(bytes)?;
    let code = env.code.map(|v| v.get().trim_matches('"'));
    if matches!(code, Some("429000" | "429" | "510" | "-1003"))
        || matches!(
            env.label,
            Some("TOO_MANY_REQUESTS" | "CONCURRENCY_LIMIT_EXCEEDED")
        )
    {
        return Err(super::limited());
    }
    match (name, s.market, code) {
        ("kucoin", _, Some("200000")) => (),
        ("mexc", Market::Futures, Some("0")) if env.success == Some(true) => (),
        _ => bail!("Exchange rejected candle request"),
    }
    Ok(env.data.context("Missing candle payload")?.get().as_bytes())
}

pub(super) fn decode(s: &Series, bytes: &[u8], _live: bool) -> Result<Vec<Candle>> {
    let body = payload(s, bytes)?;
    let market = s.market;
    match (s.exchange.as_str(), market) {
        ("gate", Market::Futures) => serde_json::from_slice::<Vec<GateBar<'_>>>(body)?
            .into_iter()
            .map(|row| {
                candle(
                    market,
                    row.t,
                    [row.o, row.h, row.l, row.c],
                    row.v,
                    row.sum,
                    None,
                )
            })
            .collect(),
        ("mexc", Market::Futures) => mexc_contracts(body),
        ("gate", Market::Spot) => serde_json::from_slice::<Vec<[Raw<'_>; 8]>>(body)?
            .into_iter()
            .map(|[t, q, c, h, l, o, v, closed]| {
                let closed = closed.get().trim_matches('"').parse::<bool>()?;
                candle(market, t, [o, h, l, c], v, Some(q), Some(closed))
            })
            .collect(),
        ("mexc", Market::Spot) => serde_json::from_slice::<Vec<[Raw<'_>; 8]>>(body)?
            .into_iter()
            .map(|[t, o, h, l, c, v, end, q]| {
                let bar = candle(market, t, [o, h, l, c], v, Some(q), None)?;
                // The wire end is the exclusive boundary, unlike Binance.
                ensure!(
                    epoch_ms(number(end)?)? == bar.open_ms + s.step,
                    "Invalid MEXC candle interval"
                );
                Ok(bar)
            })
            .collect(),
        ("kucoin", Market::Spot) => serde_json::from_slice::<Vec<[Raw<'_>; 7]>>(body)?
            .into_iter()
            .map(|[t, o, c, h, l, v, q]| candle(market, t, [o, h, l, c], v, Some(q), None))
            .collect(),
        ("kucoin", Market::Futures) => serde_json::from_slice::<Vec<[Raw<'_>; 7]>>(body)?
            .into_iter()
            .map(|[t, o, h, l, c, v, q]| candle(market, t, [o, h, l, c], v, Some(q), None))
            .collect(),
        _ => bail!("Unsupported candle provider"),
    }
}
