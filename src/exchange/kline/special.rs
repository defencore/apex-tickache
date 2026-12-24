//! Native candle feeds with venue-specific lookback rules. HTX spot only
//! accepts a latest-page size. Hyperliquid identifies spot pairs by index.
use super::{Candle, Series, limited};
use crate::{
    exchange::common::{decimal, epoch_ms},
    model::{Market, now_ms},
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, RequestBuilder};
use serde::Deserialize;
use serde_json::{json, value::RawValue};

pub(super) fn limit(s: &Series) -> u64 {
    match (s.exchange.as_str(), s.market) {
        ("htx", Market::Spot) => 2_000,
        ("htx", Market::Futures) => 1_000,
        // Each candleSnapshot costs 20 weight plus one per 60 returned rows.
        _ => 500,
    }
}

fn period(interval: &str) -> Result<&'static str> {
    Ok(match interval {
        "1m" => "1min",
        "5m" => "5min",
        "15m" => "15min",
        "30m" => "30min",
        "1h" => "60min",
        "4h" => "4hour",
        // HTX days start at 16:00 UTC.
        _ => bail!("Unsupported UTC candle interval for HTX"),
    })
}

pub(super) fn request(
    client: &Client,
    s: &Series,
    start: u64,
    end: u64,
    live: bool,
) -> Result<RequestBuilder> {
    ensure!(start < end && s.step > 0, "Invalid candle bounds");
    let count = (end - start).div_ceil(s.step);
    ensure!(count <= limit(s), "Candle page exceeds the venue limit");
    let wire = &s.wire;
    if s.exchange == "hyperliquid" {
        return Ok(client
            .post("https://api.hyperliquid.xyz/info")
            .json(&json!({
                "type":"candleSnapshot",
                "req":{"coin":wire,"interval":s.interval,"startTime":start,"endTime":end - 1}
            })));
    }
    ensure!(s.exchange == "htx", "Unsupported candle provider");
    let period = period(&s.interval)?;
    let url = match s.market {
        Market::Spot => {
            // The spot endpoint silently ignores from/to. Count back to the
            // requested opening and allow for rotation while in flight.
            let size = if live {
                count
            } else {
                (now_ms().saturating_sub(start) / s.step + 2).min(limit(s))
            };
            format!(
                "https://api.huobi.pro/market/history/kline?symbol={wire}&period={period}&size={size}"
            )
        }
        Market::Futures => {
            // Supplying size with an explicit range disables that range.
            let range = if live {
                format!("size={count}")
            } else {
                format!("from={}&to={}", start / 1000, (end - 1) / 1000)
            };
            format!(
                "https://api.hbdm.com/linear-swap-ex/market/history/kline?contract_code={wire}&period={period}&{range}"
            )
        }
    };
    Ok(client.get(url))
}

#[derive(Deserialize)]
struct Htx<'a> {
    id: u64,
    #[serde(borrow)]
    open: &'a RawValue,
    high: &'a RawValue,
    low: &'a RawValue,
    close: &'a RawValue,
    amount: &'a RawValue,
    vol: &'a RawValue,
    trade_turnover: Option<&'a RawValue>,
    count: u64,
}

#[derive(Deserialize)]
struct Reply<'a> {
    status: &'a str,
    ch: Option<&'a str>,
    ts: Option<u64>,
    #[serde(alias = "err-code", alias = "code")]
    err_code: Option<&'a RawValue>,
    data: Option<Vec<Htx<'a>>>,
}

fn htx(s: &Series, bytes: &[u8]) -> Result<Vec<Candle>> {
    let reply: Reply<'_> = serde_json::from_slice(bytes)?;
    if reply.err_code.is_some_and(|code| {
        matches!(
            code.get().trim_matches('"'),
            "1032" | "429" | "too-many-requests" | "rate-limit-exceeded"
        )
    }) {
        return Err(limited());
    }
    let expected = format!("market.{}.kline.{}", s.wire, period(&s.interval)?);
    ensure!(
        reply.status == "ok" && reply.ch == Some(&expected),
        "HTX rejected the candle request or returned a different channel"
    );
    let rows = reply.data.context("Missing HTX candles")?;
    let generated = epoch_ms(reply.ts.context("Missing HTX candle response time")?)?;
    ensure!(rows.len() <= limit(s) as usize, "Oversized HTX candle page");
    rows.into_iter()
        .map(|r| {
            // Both markets expose base volume in amount. Swap vol counts
            // contracts, while spot vol is the quote turnover.
            let quote = match s.market {
                Market::Spot => Some(r.vol),
                Market::Futures => r.trade_turnover,
            };
            let open_ms = epoch_ms(r.id)?;
            Ok(Candle {
                open_ms,
                open: decimal(r.open.get())?,
                high: decimal(r.high.get())?,
                low: decimal(r.low.get())?,
                close: decimal(r.close.get())?,
                volume: decimal(r.amount.get())?,
                volume_unit: "base",
                quote_volume: quote.map(|v| decimal(v.get())).transpose()?,
                trade_count: Some(r.count),
                // A response generated before rollover can reach the reader
                // after it. Such a candle is necessarily still provisional.
                confirmed: (generated < open_ms + s.step).then_some(false),
            })
        })
        .collect()
}

#[derive(Deserialize)]
struct Hyperliquid<'a> {
    s: &'a str,
    i: &'a str,
    t: u64,
    #[serde(rename = "T")]
    close_ms: u64,
    o: &'a str,
    h: &'a str,
    l: &'a str,
    c: &'a str,
    v: &'a str,
    n: u64,
}

pub(super) fn decode(s: &Series, bytes: &[u8], _live: bool) -> Result<Vec<Candle>> {
    if s.exchange == "htx" {
        return htx(s, bytes);
    }
    let rows: Vec<Hyperliquid<'_>> = serde_json::from_slice(bytes)?;
    ensure!(
        rows.len() <= limit(s) as usize,
        "Oversized Hyperliquid candle page"
    );
    rows.into_iter()
        .map(|r| {
            let open_ms = epoch_ms(r.t)?;
            ensure!(
                r.s == s.wire && r.i == s.interval && epoch_ms(r.close_ms)? + 1 == open_ms + s.step,
                "Unexpected Hyperliquid candle instrument or interval"
            );
            Ok(Candle {
                open_ms,
                open: decimal(r.o)?,
                high: decimal(r.h)?,
                low: decimal(r.l)?,
                close: decimal(r.c)?,
                volume: decimal(r.v)?,
                volume_unit: "base",
                quote_volume: None,
                trade_count: Some(r.n),
                confirmed: None,
            })
        })
        .collect()
}
