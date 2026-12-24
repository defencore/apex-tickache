//! Time-bounded derivatives history. A mark candle contributes only its
//! completed close. No ticks are interpolated and missing samples stay absent.
mod liquidations;

use super::common::{Cooldown, PublicPages, decimal, epoch_ms, fetch, interrupted, pace};
use crate::model::{
    Feed::{self, Liquidations, MarkPrice, OpenInterest},
    Market, MarketData, Observation, TradeId, normalize_symbol, now_ms,
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::Client;
use serde_json::value::RawValue;
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::LazyLock,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

const MINUTE: u64 = 60_000;
const DAY: u64 = 1_440 * MINUTE;
const MAX_BODY: usize = 1 << 20;

pub(super) fn minute_close(open_ms: u64) -> Result<u64> {
    ensure!(
        open_ms.is_multiple_of(MINUTE),
        "Invalid candle opening time"
    );
    open_ms
        .checked_add(MINUTE - 1)
        .context("Invalid minute close")
}

struct Provider {
    feeds: &'static [Feed],
    retry_at: Cooldown,
}

// Binance USD-M, KuCoin and Bybit share deadlines with their live REST clients.
// Gate futures candles and BingX also use these clocks across public routes.
static PROVIDERS: LazyLock<BTreeMap<&str, Provider>> = LazyLock::new(|| {
    let mark: &[Feed] = &[MarkPrice];
    let samples: &[Feed] = &[MarkPrice, OpenInterest];
    let all: &[Feed] = &[MarkPrice, OpenInterest, Liquidations];
    [
        ("binance", samples),
        ("bybit", samples),
        ("okx", samples),
        ("bitget", all),
        ("bingx", mark),
        ("mexc", mark),
        ("kucoin", samples),
        ("gate", all),
        ("htx", all),
    ]
    .into_iter()
    .map(|(name, feeds)| {
        (
            name,
            Provider {
                feeds,
                retry_at: Cooldown::named(name),
            },
        )
    })
    .collect()
});

pub(crate) fn feeds(exchange: &str) -> &'static [Feed] {
    PROVIDERS
        .get(exchange)
        .map_or(&[], |provider| provider.feeds)
}

pub(crate) fn note(exchange: &str, feed: Feed) -> &'static str {
    match (exchange, feed) {
        ("htx", MarkPrice) => {
            "Latest 2,000 one-minute mark candles. Only completed closes are exported."
        }
        ("htx", OpenInterest) => "Latest 200 five-minute open interest samples in contracts.",
        ("htx", Liquidations) => {
            "Public liquidation reports with bankruptcy prices and contract counts. Up to 90 days of history."
        }
        ("gate", Liquidations) => {
            "Public liquidation orders with second-resolution timestamps. Size is in contracts."
        }
        ("binance", OpenInterest) => {
            "Five-minute open interest samples in base units from the last month."
        }
        ("bitget", OpenInterest) => {
            "Latest 30 five-minute open interest samples in base units, counting both sides."
        }
        ("bitget", Liquidations) => {
            "Last three days of liquidation orders in base units. The exchange can delay reports."
        }
        ("bybit", OpenInterest) => {
            "Five-minute open interest samples in base units, counting both sides."
        }
        ("kucoin", OpenInterest) => {
            "Five-minute open interest samples in contracts from the last seven days."
        }
        ("okx", OpenInterest) => {
            "Five-minute open interest samples in contracts. OKX limits access to recent history."
        }
        (_, OpenInterest) => "Five-minute open interest samples in contracts.",
        (_, MarkPrice) => {
            "Completed one-minute mark price closes, timestamped at the last millisecond of each minute."
        }
        _ => "",
    }
}

fn instrument(exchange: &str, symbol: &str) -> Result<String> {
    ensure!(
        normalize_symbol(symbol)? == symbol,
        "Expected a canonical symbol"
    );
    if matches!(exchange, "binance" | "bybit")
        && let Some(base) = symbol.strip_suffix("USDC").filter(|s| !s.is_empty())
    {
        return Ok(if exchange == "bybit" {
            format!("{base}PERP")
        } else {
            symbol.to_owned()
        });
    }
    let base = symbol
        .strip_suffix("USDT")
        .filter(|s| !s.is_empty())
        .context("Select a USDT perpetual")?;
    Ok(match exchange {
        "binance" | "bybit" | "bitget" => symbol.to_string(),
        "okx" => format!("{base}-USDT-SWAP"),
        "bingx" | "htx" => format!("{base}-USDT"),
        "gate" | "mexc" => format!("{base}_USDT"),
        "kucoin" if base == "BTC" => "XBTUSDTM".to_owned(),
        "kucoin" => format!("{base}USDTM"),
        _ => bail!("Unsupported historical instrument"),
    })
}

pub(super) fn cooldown(exchange: &str) -> &'static Cooldown {
    match exchange {
        "binance" => super::binance::cooldown(Market::Futures),
        "bybit" => super::bybit::cooldown(),
        "kucoin" => super::kucoin::cooldown(),
        _ => &PROVIDERS[exchange].retry_at,
    }
}

async fn request(
    client: &Client,
    exchange: &str,
    url: String,
    pages: &mut PublicPages<'_>,
) -> Result<(Vec<u8>, u64)> {
    // A single shared budget bounds this workload independently of live feeds.
    static NEXT: LazyLock<Mutex<Instant>> = LazyLock::new(|| Mutex::new(Instant::now()));
    let clock = cooldown(exchange);
    let get = async || {
        pace(&NEXT, Duration::from_millis(220)).await;
        match exchange {
            "bybit" => super::bybit::pace_rest().await,
            "kucoin" => super::kucoin::pace_rest().await,
            _ => (),
        }
        fetch(
            client
                .get(&url)
                .header(reqwest::header::ACCEPT_ENCODING, "gzip")
                .timeout(Duration::from_secs(12)),
            clock,
            MAX_BODY,
        )
        .await
    };
    let result = pages.run(get()).await;
    // Retry a transient connection failure once. Status codes, oversized
    // bodies and invalid payloads are never retried.
    if let Err(error) = &result
        && interrupted(error)
    {
        return pages.run(get()).await;
    }
    result
}

// Work with the raw numeric tokens. Some endpoints publish decimal strings,
// others return high precision JSON numbers that cannot round-trip via f64.
type Object<'a> = BTreeMap<&'a str, &'a RawValue>;

fn field<'a>(obj: &Object<'a>, key: &str) -> Result<&'a str> {
    Ok(obj
        .get(key)
        .with_context(|| format!("Missing history field {key}"))?
        .get())
}

fn timestamp(raw: &str) -> Result<u64> {
    epoch_ms(raw.trim_matches('"').parse()?)
}

fn observation(ms: u64, received_ms: u64, data: MarketData) -> Observation {
    Observation {
        id: TradeId::Absent,
        source_ms: Some(ms),
        event_ms: None,
        received_ms,
        data,
    }
}

#[derive(Clone)]
struct Series {
    exchange: &'static str,
    wire: String,
    feed: Feed,
}

impl Series {
    fn page_span(&self) -> u64 {
        let samples = match (self.exchange, self.feed) {
            ("htx", _) | ("gate", _) | ("mexc", _) => return DAY,
            ("binance", MarkPrice) => 480,
            ("binance" | "bitget", OpenInterest) => return DAY,
            ("bybit", MarkPrice) => 900,
            ("bingx", MarkPrice) => 400,
            ("okx", _) | ("kucoin", OpenInterest) => 90,
            _ => 180,
        };
        samples
            * if self.feed == MarkPrice {
                MINUTE
            } else {
                5 * MINUTE
            }
    }

    // Mark queries use the opening time of each candle. Requests address
    // disjoint ranges of aligned opens even on venues with exclusive cursors.
    fn url(&self, page: &Range<u64>) -> Result<String> {
        let s = &self.wire;
        let (a, b) = (page.start, page.end);
        let (start, end) = (a / 1000, (b - 1) / 1000);
        let prev = a - 1;
        Ok(match (self.exchange, self.feed) {
            ("binance", MarkPrice) => format!(
                "https://fapi.binance.com/fapi/v1/markPriceKlines?symbol={s}&interval=1m&startTime={a}&endTime={b}&limit=499"
            ),
            ("binance", OpenInterest) => format!(
                "https://fapi.binance.com/futures/data/openInterestHist?symbol={s}&period=5m&startTime={a}&endTime={b}&limit=500"
            ),
            ("bybit", MarkPrice) => format!(
                "https://api.bybit.com/v5/market/mark-price-kline?category=linear&symbol={s}&interval=1&start={a}&end={b}&limit=1000"
            ),
            ("bybit", OpenInterest) => format!(
                "https://api.bybit.com/v5/market/open-interest?category=linear&symbol={s}&intervalTime=5min&startTime={a}&endTime={b}&limit=200"
            ),
            ("okx", MarkPrice) => format!(
                "https://openapi.okx.com/api/v5/market/history-mark-price-candles?instId={s}&bar=1m&before={prev}&after={b}&limit=100"
            ),
            ("okx", OpenInterest) => format!(
                "https://openapi.okx.com/api/v5/rubik/stat/contracts/open-interest-history?instId={s}&period=5m&begin={prev}&end={b}&limit=100"
            ),
            ("bitget", OpenInterest) => format!(
                "https://api.bitget.com/api/v3/market/open-interest-history?symbol={s}&period=5m"
            ),
            ("bitget", MarkPrice) => format!(
                "https://api.bitget.com/api/v2/mix/market/history-mark-candles?symbol={s}&productType=USDT-FUTURES&granularity=1m&startTime={a}&endTime={b}&limit=200"
            ),
            ("bingx", MarkPrice) => format!(
                "https://open-api.bingx.com/openApi/swap/v1/market/markPriceKlines?symbol={s}&interval=1m&startTime={a}&endTime={b}&limit=500"
            ),
            ("gate", MarkPrice) => format!(
                "https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract=mark_{s}&interval=1m&from={start}&to={end}"
            ),
            ("gate", OpenInterest) => format!(
                "https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract={s}&interval=5m&to={end}&limit=300"
            ),
            ("htx", MarkPrice) => format!(
                "https://api.hbdm.com/index/market/history/linear_swap_mark_price_kline?contract_code={s}&period=1min&size=2000"
            ),
            ("htx", OpenInterest) => format!(
                "https://api.hbdm.com/linear-swap-api/v1/swap_his_open_interest?contract_code={s}&period=5min&amount_type=1&size=200"
            ),
            ("kucoin", MarkPrice) => format!(
                "https://api.kucoin.com/api/ua/v2/market/kline?symbol={s}&tradeType=FUTURES&klineType=MARK_PRICE&interval=1min&startAt={start}&endAt={end}"
            ),
            ("kucoin", OpenInterest) => format!(
                "https://api.kucoin.com/api/ua/v1/market/open-interest?symbol={s}&interval=5min&pageSize=100&startAt={a}&endAt={b}"
            ),
            ("mexc", MarkPrice) => format!(
                "https://contract.mexc.com/api/v1/contract/kline/fair_price/{s}?interval=Min1&start={start}&end={end}"
            ),
            _ => bail!("Unsupported observation history"),
        })
    }

    fn payload<'a>(&self, raw: &'a str) -> Result<(&'a str, Option<u64>)> {
        if matches!(self.exchange, "binance" | "gate") {
            return Ok((raw, None));
        }
        let root: Object = serde_json::from_str(raw)?;
        if self.exchange == "kucoin" {
            super::kucoin::check_quota(field(&root, "code")?.trim_matches('"'))?;
        }
        let check = |key: &str, expected: &str| -> Result<()> {
            ensure!(
                field(&root, key)?.trim_matches('"') == expected,
                "Exchange rejected historical query"
            );
            Ok(())
        };
        let data = match self.exchange {
            "bitget" if self.feed == OpenInterest => {
                check("code", "00000")?;
                let data: Object = serde_json::from_str(field(&root, "data")?)?;
                field(&data, "list")
            }
            "bybit" => {
                super::bybit::check_quota(field(&root, "retCode")?.trim_matches('"').parse()?)?;
                check("retCode", "0")?;
                let data: Object = serde_json::from_str(field(&root, "result")?)?;
                ensure!(
                    field(&data, "category")? == "\"linear\""
                        && field(&data, "symbol")?.trim_matches('"') == self.wire,
                    "Unexpected Bybit instrument"
                );
                field(&data, "list")
            }
            "kucoin" if self.feed == MarkPrice => {
                check("code", "200000")?;
                let data: Object = serde_json::from_str(field(&root, "data")?)?;
                ensure!(
                    field(&data, "symbol")?.trim_matches('"') == self.wire
                        && field(&data, "klineType")? == "\"MARK_PRICE\""
                        && field(&data, "tradeType")? == "\"FUTURES\"",
                    "Unexpected KuCoin mark series"
                );
                field(&data, "list")
            }
            "htx" => {
                check("status", "ok")?;
                if self.feed == MarkPrice {
                    check("ch", &format!("market.{}.mark_price.1min", self.wire))?;
                    field(&root, "data")
                } else {
                    let data: Object = serde_json::from_str(field(&root, "data")?)?;
                    ensure!(
                        field(&data, "contract_code")?.trim_matches('"') == self.wire,
                        "Unexpected HTX instrument"
                    );
                    field(&data, "tick")
                }
            }
            _ => {
                check(
                    "code",
                    match self.exchange {
                        "bitget" => "00000",
                        "kucoin" => "200000",
                        _ => "0",
                    },
                )?;
                if self.exchange == "mexc" {
                    check("success", "true")?;
                }
                field(&root, "data")
            }
        }?;
        let generated = (self.exchange == "htx" && self.feed == MarkPrice)
            .then(|| timestamp(field(&root, "ts")?))
            .transpose()?;
        Ok((data, generated))
    }

    fn samples(&self, raw: &str) -> Result<Vec<(u64, String)>> {
        let (payload, generated) = self.payload(raw)?;
        self.decode_samples(payload, generated)
    }

    fn decode_samples(&self, payload: &str, generated: Option<u64>) -> Result<Vec<(u64, String)>> {
        let mut values = Vec::new();
        if self.exchange == "mexc" {
            let columns: Object = serde_json::from_str(payload)?;
            let time: Vec<&RawValue> = serde_json::from_str(field(&columns, "time")?)?;
            let close: Vec<&RawValue> = serde_json::from_str(field(&columns, "close")?)?;
            ensure!(time.len() == close.len(), "Inconsistent MEXC mark series");
            for (t, c) in time.into_iter().zip(close) {
                values.push((timestamp(t.get())?, decimal(c.get())?));
            }
        } else if self.exchange == "okx"
            || (self.feed == MarkPrice
                && matches!(self.exchange, "binance" | "bybit" | "bitget" | "kucoin"))
        {
            let rows: Vec<Vec<&RawValue>> = serde_json::from_str(payload)?;
            for row in rows {
                let idx = if self.feed == MarkPrice { 4 } else { 1 };
                ensure!(row.len() > idx, "Truncated observation history");
                if self.exchange == "okx" && self.feed == MarkPrice {
                    let confirmed = row.get(5).context("Missing OKX close status")?.get();
                    if confirmed == "\"0\"" {
                        continue;
                    }
                    ensure!(confirmed == "\"1\"", "Invalid OKX close status");
                }
                let t = timestamp(row[0].get())?;
                if self.exchange == "binance" {
                    let close = row.get(6).context("Missing Binance close time")?.get();
                    ensure!(
                        timestamp(close)? == t + MINUTE - 1,
                        "Invalid Binance candle time"
                    );
                }
                values.push((t, decimal(row[idx].get())?));
            }
        } else {
            let (time, value) = match (self.exchange, self.feed) {
                ("binance", OpenInterest) => ("timestamp", "sumOpenInterest"),
                ("gate", MarkPrice) => ("t", "c"),
                ("gate", OpenInterest) => ("time", "open_interest"),
                ("htx", MarkPrice) => ("id", "close"),
                ("htx", OpenInterest) => ("ts", "volume"),
                ("bybit" | "bitget", OpenInterest) => ("timestamp", "openInterest"),
                ("bingx", MarkPrice) => ("openTime", "close"),
                ("kucoin", OpenInterest) => ("ts", "openInterest"),
                _ => bail!("Unsupported historical sample"),
            };
            let rows: Vec<&RawValue> = serde_json::from_str(payload)?;
            for row in rows {
                let row: Object = serde_json::from_str(row.get())?;
                let t = timestamp(field(&row, time)?)?;
                // A cached HTX response can arrive after UTC rollover even
                // though the minute was open at exchange generation time.
                if generated.is_some_and(|at| at < t + MINUTE) {
                    continue;
                }
                if matches!(self.exchange, "binance" | "bitget") {
                    ensure!(
                        field(&row, "symbol")?.trim_matches('"') == self.wire,
                        "Unexpected open interest instrument"
                    );
                }
                if self.exchange == "htx" && self.feed == OpenInterest {
                    ensure!(
                        field(&row, "amount_type")? == "1",
                        "Expected HTX contract counts"
                    );
                }
                if self.exchange == "bingx" {
                    ensure!(
                        timestamp(field(&row, "closeTime")?)? == t + MINUTE - 1,
                        "Invalid BingX candle time"
                    );
                }
                values.push((t, decimal(field(&row, value)?)?));
            }
        }
        Ok(values)
    }
}

pub(crate) async fn load(
    client: &Client,
    exchange: &str,
    symbol: &str,
    feed: Feed,
    from_ms: u64,
    to_ms: u64,
    pages: &mut PublicPages<'_>,
) -> Result<Vec<Observation>> {
    let (&exchange, _) = PROVIDERS
        .get_key_value(exchange)
        .filter(|(_, provider)| provider.feeds.contains(&feed))
        .context("Unsupported historical observation")?;
    ensure!(
        from_ms > 0 && from_ms < to_ms && to_ms - from_ms <= DAY && to_ms <= now_ms(),
        "Expected a past range of up to 24 hours"
    );
    let series = Series {
        exchange,
        wire: instrument(exchange, symbol)?,
        feed,
    };
    if feed == Liquidations {
        return liquidations::load(client, &series, from_ms..to_ms, pages).await;
    }
    let (mut start, end) = if feed == MarkPrice {
        (from_ms / MINUTE * MINUTE, to_ms / MINUTE * MINUTE)
    } else {
        (from_ms, to_ms)
    };
    ensure!(start > 0, "Invalid time range");
    let interval = if feed == MarkPrice {
        MINUTE
    } else {
        5 * MINUTE
    };
    let expected = (end - start) / interval;
    let mut records = Vec::new();
    while start < end {
        let page = start..end.min(start + series.page_span());
        let (body, received) = request(client, exchange, series.url(&page)?, pages).await?;
        let parser = series.clone();
        // Disjoint UTC page spans keep the concatenation ordered. Decode,
        // normalize and order each page in a single blocking dispatch.
        start = page.end;
        records = tokio::task::spawn_blocking(move || -> Result<_> {
            let samples = parser.samples(std::str::from_utf8(&body)?)?;
            let first = records.len();
            for (t, value) in samples {
                if !page.contains(&t) {
                    continue;
                }
                let (source, data) = if feed == MarkPrice {
                    (
                        minute_close(t)?,
                        MarketData::MarkPrice {
                            mark_price: value,
                            index_price: None,
                            funding_rate: None,
                            next_funding_ms: None,
                        },
                    )
                } else {
                    (
                        t,
                        MarketData::OpenInterest {
                            open_interest: value,
                            quantity_unit: if matches!(exchange, "binance" | "bybit" | "bitget") {
                                "base"
                            } else {
                                "contracts"
                            }
                            .into(),
                        },
                    )
                };
                let record = observation(source, received, data);
                record.validate(feed)?;
                records.push(record);
            }
            let added = &mut records[first..];
            if !added.is_sorted_by_key(|r| r.source_ms) {
                added.sort_unstable_by_key(|r| r.source_ms);
            }
            ensure!(
                added
                    .windows(2)
                    .all(|pair| pair[0].source_ms != pair[1].source_ms),
                "Duplicate historical sample"
            );
            Ok(records)
        })
        .await??;
    }
    // Irregular exchanges may omit samples. Count only full expected slots
    // and preserve the original values without creating placeholder rows.
    pages.partial = (records.len() as u64) < expected;
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn htx_mark_close_requires_rollover_at_the_exchange() -> Result<()> {
        let capture: serde_json::Value =
            serde_json::from_str(include_str!("../../web/history-schemas.json"))?;
        let sample = &capture["htx.futures.mark_price.samples"]["example"];
        let payload = format!("[{}]", sample["original"].as_str().unwrap());
        let row: serde_json::Value = serde_json::from_str(sample["row"].as_str().unwrap())?;
        let close = row["source_ms"].as_u64().unwrap();
        let series = Series {
            exchange: "htx",
            feed: MarkPrice,
            wire: instrument("htx", sample["symbol"].as_str().unwrap())?,
        };
        assert!(series.decode_samples(&payload, Some(close))?.is_empty());
        let rows = series.decode_samples(&payload, Some(close + 1))?;
        assert_eq!(rows.len(), 1);
        assert_eq!(minute_close(rows[0].0)?, close);
        assert_eq!(rows[0].1, row["mark_price"]);
        Ok(())
    }

    #[test]
    fn public_samples_preserve_decimal_precision_and_identity() -> Result<()> {
        let okx = Series {
            exchange: "okx",
            wire: instrument("okx", "BTCUSDT")?,
            feed: OpenInterest,
        };
        // Public OKX BTC-USDT-SWAP open-interest-history, 5m. Use the
        // contract count, not the adjacent coin or USD amount.
        let raw = r#"{"code":"0","data":[["1797742500000","3161355.42000001148","31613.5542000001148","1466214514.30806532434364"],["1797742200000","3160420.72000001212","31604.2072000001212","1467079939.90688562615248"],["1797741900000","3160645.99000001241","31606.4599000001241","1468189596.56678576471802"]],"msg":""}"#;
        let rows = okx.samples(raw)?;
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], (1_797_742_500_000, "3161355.42000001148".into()));
        let binance = Series {
            exchange: "binance",
            wire: instrument("binance", "BTCUSDC")?,
            feed: OpenInterest,
        };
        // Public Binance BTCUSDC openInterestHist. Reject a different
        // settlement currency even when the underlying asset is identical.
        let raw = r#"[{"symbol":"BTCUSDC","sumOpenInterest":"32812.73100000","sumOpenInterestValue":"1523524839.34647060","CMCCirculatingSupply":"20119925.00000000","timestamp":1797742200000}]"#;
        assert_eq!(
            binance.samples(raw)?[0],
            (1_797_742_200_000, "32812.73100000".into())
        );
        let usdt = Series {
            wire: instrument("binance", "BTCUSDT")?,
            ..binance
        };
        assert!(usdt.samples(raw).is_err());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Queries real public futures history on all supported venues"]
    async fn live_observation_history() -> Result<()> {
        let client = Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(8))
            .user_agent("apex-tickache")
            .build()?;
        let end = now_ms() / (5 * MINUTE) * (5 * MINUTE) - 5 * MINUTE;
        let start = end - 30 * MINUTE;
        for &exchange in PROVIDERS.keys() {
            for &feed in feeds(exchange) {
                let rows = load(
                    &client,
                    exchange,
                    "BTCUSDT",
                    feed,
                    start,
                    end,
                    &mut PublicPages::new(None),
                )
                .await
                .with_context(|| format!("{exchange} {feed:?}"))?;
                ensure!(
                    feed == Liquidations || !rows.is_empty(),
                    "{exchange} returned no {feed:?} samples"
                );
                ensure!(
                    rows.is_sorted_by_key(|row| row.source_ms),
                    "Unordered {exchange} {feed:?} history"
                );
                for row in &rows {
                    row.validate(feed)?;
                    let ms = row.source_ms.context("Missing history timestamp")?;
                    ensure!((start..end).contains(&ms));
                    if feed == MarkPrice {
                        ensure!(ms % MINUTE == MINUTE - 1);
                    }
                }
                println!("{exchange} {feed:?} {} rows", rows.len());
            }
        }
        Ok(())
    }
}
