//! Read-only, bounded trade exports. Recent REST pages have no coverage
//! guarantee. In particular, BingX REST and MEXC Spot must never be used
//! to repair the live socket stream.
use super::common::{decimal, deserialize_ms, fetch, pace};
use crate::model::{
    Exchange, Feed, HistoryMode, Market, Subscription, Trade, TradeId, check_amount,
    normalize_symbol, now_ms,
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::Client;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::{
    ops::Range,
    sync::LazyLock,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

const MAX_PAGES: usize = 40;
const MAX_ROWS: usize = 4_000;

fn interrupted(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<reqwest::Error>()
        .is_some_and(|cause| cause.is_timeout() || cause.is_connect())
}

pub(crate) fn note(exchange: &str, market: Market, feed: Feed) -> &'static str {
    match (exchange, market, feed) {
        ("binance", _, Feed::AggTrades) => {
            "Up to 1,000 aggregates before the end time. Coverage can be partial."
        }
        ("binance", _, Feed::Trades) | ("bybit", Market::Futures, Feed::Trades) => {
            "Latest 1,000 trades at most. Earlier trades can be missing."
        }
        ("bybit", Market::Spot, Feed::Trades) => {
            "Latest 60 trades at most. Earlier trades can be missing."
        }
        ("okx" | "bitget" | "gate", _, Feed::Trades) => {
            "Up to 40 recent pages of 100 trades. Earlier pages may be unavailable."
        }
        ("hyperliquid", _, Feed::Trades) => {
            "The latest page typically contains just 10 trades. Older records may already be unavailable."
        }
        ("kucoin", _, Feed::Trades) | ("mexc", Market::Futures, Feed::Trades) => {
            "Latest 100 trades at most. Earlier trades can be missing."
        }
        ("htx", _, Feed::Trades) => {
            "Up to 100 recent trade batches, limited to 4,000 rows. Earlier trades can be missing."
        }
        ("mexc", Market::Spot, Feed::Trades) => {
            "Up to 1,000 recent trades with partial coverage. REST trade IDs can be null."
        }
        ("mexc", Market::Spot, Feed::AggTrades) => {
            "Up to 1,000 aggregates in the final requested hour. IDs can be null. Coverage can be partial."
        }
        ("bingx", Market::Spot, Feed::Trades) => {
            "Up to 500 recent trades. REST quantities can differ from live trades."
        }
        ("bingx", Market::Futures, Feed::Trades) => {
            "Up to 1,000 recent trades. REST times can differ from live trades."
        }
        _ => "",
    }
}

pub(crate) async fn load(
    adapter: &dyn Exchange,
    client: &Client,
    exchange: &str,
    market: Market,
    symbol: &str,
    feed: Feed,
    period: Range<u64>,
) -> Result<Vec<Trade>> {
    ensure!(
        !period.is_empty() && normalize_symbol(symbol)? == symbol,
        "Invalid history query"
    );
    ensure!(
        !note(exchange, market, feed).is_empty(),
        "Unsupported trade history"
    );
    let cfg = Subscription {
        exchange: exchange.into(),
        market,
        symbol: symbol.into(),
        feed,
        // The recovery adapters need the instrument identity only. No
        // subscription is added and no storage or producer is opened.
        interval_minutes: 1,
        retention_hours: 1,
        depth: None,
        update_ms: None,
    };
    let mode = adapter.history_mode(market, feed);
    let mut rows = if mode == HistoryMode::None {
        direct(client, &cfg, &period).await?
    } else {
        let mut rows = Vec::new();
        let mut cursor = None;
        let mut retried = false;
        for _ in 0..MAX_PAGES {
            // One transport retry for the entire export. The adapter
            // reserves its normal rate limit slot for each attempt.
            let page = match adapter.history(&cfg, cursor.as_ref()).await {
                Err(error) if !retried && interrupted(&error) => {
                    retried = true;
                    adapter.history(&cfg, cursor.as_ref()).await?
                }
                result => result?,
            };
            let Some(last) = page.last() else { break };
            ensure!(
                last.id != TradeId::Absent && Some(&last.id) != cursor.as_ref(),
                "History cursor did not advance"
            );
            cursor = Some(last.id.clone());
            let done = mode == HistoryMode::Recent || last.trade_ms < period.start;
            ensure!(
                rows.len() + page.len() <= MAX_ROWS,
                "Oversized trade history"
            );
            rows.extend(page);
            if done || rows.len() == MAX_ROWS {
                break;
            }
        }
        // Native history is newest first. Restore the chronological order
        // of fills sharing the same millisecond before the stable sort.
        rows.reverse();
        rows
    };
    // Short, latest-only pages can rotate during catalog discovery or
    // request pacing. An open range ends at receipt, never in the future.
    let latest = now_ms();
    rows.retain(|t| t.trade_ms <= latest && period.contains(&t.trade_ms));
    rows.sort_by_key(|t| t.trade_ms);
    for row in &mut rows {
        row.recovered = false;
    }
    Ok(rows)
}

// Endpoints without a compatible recovery method have a separate, low
// request budget and respect Retry-After across all history requests.
struct Budget {
    next: Mutex<Instant>,
    blocked: Mutex<Option<Instant>>,
}

impl Budget {
    fn new() -> Self {
        Self {
            next: Mutex::new(Instant::now()),
            blocked: Mutex::new(None),
        }
    }
}

static BINANCE_SPOT: LazyLock<Budget> = LazyLock::new(Budget::new);
static BINANCE_UM: LazyLock<Budget> = LazyLock::new(Budget::new);
static MEXC: LazyLock<Budget> = LazyLock::new(Budget::new);
static BINGX: LazyLock<Budget> = LazyLock::new(Budget::new);

async fn direct(client: &Client, cfg: &Subscription, period: &Range<u64>) -> Result<Vec<Trade>> {
    let exchange = cfg.exchange.as_str();
    let (base, budget, delay_ms) = match (exchange, cfg.market) {
        ("binance", Market::Spot) => (
            "https://data-api.binance.vision/api/v3",
            &BINANCE_SPOT,
            1000,
        ),
        ("binance", Market::Futures) => ("https://fapi.binance.com/fapi/v1", &BINANCE_UM, 5000),
        ("mexc", Market::Spot) => ("https://api.mexc.com/api/v3", &MEXC, 500),
        ("bingx", Market::Spot) => (
            "https://open-api.bingx.com/openApi/spot/v1/market",
            &BINGX,
            500,
        ),
        ("bingx", Market::Futures) => (
            "https://open-api.bingx.com/openApi/swap/v2/quote",
            &BINGX,
            500,
        ),
        _ => bail!("No recent trade feed for this market"),
    };
    let limit = if exchange == "bingx" && cfg.market == Market::Spot {
        500
    } else {
        1000
    };
    let symbol = if exchange == "bingx" {
        let quotes: &[&str] = match cfg.market {
            Market::Spot => &["USDT", "USDC", "BTC"],
            Market::Futures => &["USDT"],
        };
        let quote = quotes
            .iter()
            .find(|&&q| cfg.symbol.ends_with(q) && cfg.symbol.len() > q.len())
            .context("Unsupported BingX quote")?;
        format!("{}-{quote}", &cfg.symbol[..cfg.symbol.len() - quote.len()])
    } else {
        cfg.symbol.clone()
    };
    let endpoint = if cfg.feed == Feed::AggTrades {
        "aggTrades"
    } else {
        "trades"
    };
    let mut request = client
        .get(format!("{base}/{endpoint}"))
        .query(&[("symbol", symbol), ("limit", limit.to_string())])
        .timeout(Duration::from_secs(15));
    if cfg.feed == Feed::AggTrades {
        // Both endpoints use an inclusive end. MEXC requires both bounds.
        request = request.query(&[("endTime", period.end - 1)]);
        if exchange == "mexc" {
            let start = period.start.max(period.end.saturating_sub(3_600_000));
            request = request.query(&[("startTime", start)]);
        }
    }
    let spacing = Duration::from_millis(delay_ms);
    let retry = request.try_clone();
    pace(&budget.next, spacing).await;
    let mut result = fetch(request, &budget.blocked, 512 << 10).await;
    // Retry one transport failure. HTTP errors, rate limits and failed
    // validation never cause a second request.
    if let Err(error) = &result
        && interrupted(error)
        && let Some(retry) = retry
    {
        pace(&budget.next, spacing).await;
        result = fetch(retry, &budget.blocked, 512 << 10).await;
    }
    let bytes = result?;
    let received_ms = now_ms();
    let cfg = cfg.clone();
    tokio::task::spawn_blocking(move || decode(&bytes, &cfg, limit, received_ms)).await?
}

#[derive(Deserialize)]
struct Fill<'a> {
    #[serde(alias = "fillId", alias = "a")]
    id: Option<TradeId>,
    #[serde(borrow, alias = "p")]
    price: &'a RawValue,
    #[serde(alias = "q")]
    qty: &'a RawValue,
    #[serde(rename = "quoteQty")]
    quote: Option<&'a RawValue>,
    #[serde(rename = "isBuyerMaker", alias = "buyerMaker", alias = "m")]
    maker: bool,
    #[serde(alias = "T", deserialize_with = "deserialize_ms")]
    time: u64,
    #[serde(rename = "isRPITrade", alias = "isRpi")]
    rpi: Option<bool>,
    f: Option<u64>,
    l: Option<u64>,
}

fn amount(raw: &RawValue) -> Result<String> {
    // BingX Spot sends JSON numbers. Read their exact lexemes, including
    // trailing zeroes and scientific notation, without a float conversion.
    let value = decimal(raw.get())?;
    check_amount(&value)?;
    Ok(value)
}

fn decode(bytes: &[u8], cfg: &Subscription, limit: usize, received_ms: u64) -> Result<Vec<Trade>> {
    #[derive(Deserialize)]
    struct Page<'a> {
        code: i64,
        #[serde(borrow)]
        data: Vec<Fill<'a>>,
    }
    let exchange = cfg.exchange.as_str();
    let mut fills: Vec<Fill<'_>> = if exchange == "bingx" {
        let response: Page<'_> = serde_json::from_slice(bytes)?;
        ensure!(response.code == 0, "BingX recent trades unavailable");
        response.data
    } else {
        serde_json::from_slice(bytes)?
    };
    ensure!(fills.len() <= limit, "Oversized recent trade page");
    if exchange == "mexc" || (exchange == "bingx" && cfg.market == Market::Spot) {
        fills.reverse();
    }
    fills
        .into_iter()
        .map(|fill| {
            let id = match (exchange, fill.id) {
                ("binance", Some(TradeId::Numeric(id))) => TradeId::Numeric(id),
                ("binance", _) => bail!("Invalid Binance execution ID"),
                ("mexc", None) => TradeId::Absent,
                (_, Some(TradeId::Numeric(id))) => TradeId::Text(id.to_string()),
                (_, Some(TradeId::Text(id))) if !id.is_empty() && id.len() <= 128 => {
                    TradeId::Text(id)
                }
                _ => bail!("Invalid recent trade ID"),
            };
            match (cfg.feed, fill.f, fill.l) {
                (Feed::AggTrades, Some(first), Some(last)) if first <= last => (),
                (Feed::AggTrades, None, None) if exchange == "mexc" => (),
                (Feed::Trades, None, None) => (),
                _ => bail!("Invalid aggregate trade range"),
            }
            Ok(Trade {
                id,
                recovered: false,
                quantity_unit: None,
                trade_count: None,
                price: amount(fill.price)?,
                quantity: amount(fill.qty)?,
                quote_quantity: fill.quote.map(amount).transpose()?,
                is_rpi_trade: fill.rpi,
                buyer_maker: fill.maker,
                trade_ms: fill.time,
                event_ms: None,
                received_ms,
                first_id: fill.f,
                last_id: fill.l,
            })
        })
        .collect()
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Fetches public recent trades for all available markets"]
async fn live_recent_exports() -> Result<()> {
    let venues = crate::exchange::adapters()?;
    let client = super::common::http_client()?;
    let mut failures = Vec::new();
    for (name, venue) in venues {
        for market in [Market::Spot, Market::Futures] {
            for feed in [Feed::Trades, Feed::AggTrades] {
                if note(&name, market, feed).is_empty() {
                    continue;
                }
                let symbol = match (name.as_str(), market) {
                    ("hyperliquid", Market::Spot) => "HYPEUSDC",
                    ("hyperliquid", Market::Futures) => "BTCUSD",
                    _ => "SOLUSDT",
                };
                let end = now_ms();
                let span = if venue.history_mode(market, feed) == HistoryMode::Paged {
                    60_000
                } else {
                    3_600_000
                };
                let start = end - span;
                let period = if feed == Feed::Trades {
                    start..start + super::archives::DAY
                } else {
                    start..end
                };
                let result = load(
                    venue.as_ref(),
                    &client,
                    &name,
                    market,
                    symbol,
                    feed,
                    period.clone(),
                )
                .await;
                match result {
                    Ok(rows) if !rows.is_empty() => {
                        ensure!(
                            rows.is_sorted_by_key(|r| r.trade_ms)
                                && rows.iter().all(|r| !r.recovered
                                    && r.received_ms >= end
                                    && r.trade_ms <= now_ms()
                                    && period.contains(&r.trade_ms)),
                            "Invalid recent trade export"
                        );
                        println!("{name} {market:?} {symbol} {feed:?} {} rows", rows.len());
                    }
                    Ok(_) => failures.push(format!(
                        "{name} {market:?} {feed:?} returned no recent trades"
                    )),
                    Err(err) => failures.push(format!("{name} {market:?} {feed:?} {err:#}")),
                }
            }
        }
    }
    ensure!(failures.is_empty(), "{failures:?}");
    Ok(())
}

#[cfg(test)]
#[test]
fn real_spot_pages_keep_precision_and_null_ids() -> Result<()> {
    let mut cfg = Subscription {
        exchange: "bingx".into(),
        market: Market::Spot,
        symbol: "SOLUSDT".into(),
        feed: Feed::Trades,
        interval_minutes: 1,
        retention_hours: 1,
        depth: None,
        update_ms: None,
    };
    // https://open-api.bingx.com/openApi/spot/v1/market/trades?symbol=SOL-USDT&limit=2
    let page = br#"{"code":0,"timestamp":1797746609494,"data":[{"id":246343371,"price":59.37,"qty":0.220,"time":1797746608870,"buyerMaker":false},{"id":246343370,"price":59.40,"qty":0.118,"time":1797746607370,"buyerMaker":true}]}"#;
    let rows = decode(page, &cfg, 2, now_ms())?;
    assert_eq!(rows[0].price, "59.40");
    assert_eq!(rows[1].quantity, "0.220");
    assert_eq!(rows[0].id, TradeId::Text("246343370".into()));
    assert!(rows[0].buyer_maker);
    assert!(decode(page, &cfg, 1, now_ms()).is_err());
    // https://api.mexc.com/api/v3/trades?symbol=SOLUSDT&limit=2
    cfg.exchange = "mexc".into();
    let page = br#"[{"id":null,"price":"59.42","qty":"0.455","quoteQty":"27.03610","time":1797746598131,"isBuyerMaker":false,"isBestMatch":true,"tradeType":"BID","isRpi":false},{"id":null,"price":"59.42","qty":"1.181","quoteQty":"70.17502","time":1797746598131,"isBuyerMaker":true,"isBestMatch":true,"tradeType":"ASK","isRpi":false}]"#;
    let rows = decode(page, &cfg, 2, now_ms())?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].trade_ms, rows[1].trade_ms);
    assert_eq!(rows[1].quote_quantity.as_deref(), Some("27.03610"));
    assert!(rows.iter().all(|row| row.id == TradeId::Absent));
    Ok(())
}
