//! Read-only, bounded trade exports. Recent REST pages have no coverage
//! guarantee. In particular, BingX REST and MEXC Spot must never be used
//! to repair the live socket stream.
use super::{
    archives::{DAY, Request},
    common::{PublicPages, decimal, deserialize_ms, fetch, interrupted, pace},
};
use crate::model::{
    Exchange, Feed, HistoryMode, Market, Subscription, Trade, TradeId, check_amount,
    normalize_symbol, now_ms,
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, RequestBuilder};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    ops::Range,
    sync::LazyLock,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

const MAX_PAGES: usize = 40;
const MAX_ROWS: usize = 4_000;
const HOUR: u64 = 3_600_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StopReason {
    RangeEnd,
    RowLimit,
    PageLimit,
    SourceExhausted,
}

impl StopReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::RangeEnd => "range_end",
            Self::RowLimit => "row_limit",
            Self::PageLimit => "page_limit",
            Self::SourceExhausted => "source_exhausted",
        }
    }
}

// A cap is a reason to try another page, not proof of a missing native ID.
// Preserve both facts independently through the durable job checkpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct Pagination {
    pub stop_reason: StopReason,
    pub next_after_id: Option<u64>,
    pub id_gap: bool,
}

pub(crate) fn supports_after_id(exchange: &str, feed: Feed) -> bool {
    exchange == "binance" && feed == Feed::AggTrades
}

/// Recommendations for bootstrap. A venue serving only a rolling page
/// can return much less than the planning horizon, even on a quiet day.
#[derive(Serialize)]
pub(crate) struct RecentLimits {
    pub planning_horizon_ms: u64,
    pub max_request_ms: u64,
    pub supports_after_id: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,
}

pub(crate) fn recent_limits(exchange: &str, market: Market, feed: Feed) -> RecentLimits {
    let paged = supports_after_id(exchange, feed);
    let hourly = exchange == "mexc" && market == Market::Spot && feed == Feed::AggTrades;
    RecentLimits {
        planning_horizon_ms: if paged && market == Market::Futures {
            2 * DAY
        } else {
            DAY
        },
        max_request_ms: if hourly { HOUR } else { DAY },
        supports_after_id: paged,
        max_rows: paged.then_some(MAX_ROWS),
    }
}

pub(crate) fn note(exchange: &str, market: Market, feed: Feed) -> &'static str {
    match (exchange, market, feed) {
        ("binance", Market::Spot, Feed::AggTrades) => {
            "Up to 4,000 aggregates. Continue with the same time range and the last processed aggregate ID as after_id. Verify IDs across joins."
        }
        ("binance", Market::Futures, Feed::AggTrades) => {
            "Up to 4,000 aggregates. Continue with the same time range and the last processed aggregate ID as after_id. USD-M recent aggregate history has a rolling 48-hour lookback. Use archives for older trades."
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
            "Up to 1,000 aggregates per request of at most one hour. IDs can be null. Coverage can be partial."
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
    q: &Request,
    pages: &mut PublicPages<'_>,
) -> Result<Vec<Trade>> {
    let (exchange, market, symbol, feed) =
        (q.exchange.as_str(), q.market, q.symbol.as_str(), q.feed);
    let period = q.window();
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
        kline_interval: None,
        interval_minutes: 1,
        retention_hours: 1,
        depth: None,
        update_ms: None,
    };
    let mode = adapter.history_mode(market, feed);
    let rows = if mode == HistoryMode::None {
        direct(adapter, client, &cfg, &period, q.after_id, pages).await?
    } else {
        let mut rows = Vec::new();
        let mut cursor = None;
        let mut retried = false;
        for _ in 0..MAX_PAGES {
            // One transport retry for the entire export. The adapter
            // reserves its normal rate limit slot for each attempt.
            let fetch = || adapter.history(&cfg, cursor.as_ref());
            let (page, _) = match pages.run(fetch()).await {
                Err(error) if !retried && interrupted(&error) => {
                    retried = true;
                    pages.run(fetch()).await?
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
        rows
    };
    // Pin the latest eligible trade before dispatching CPU work. Stable
    // ordering and validation can span 40 pages on a single export.
    let latest = now_ms();
    let native_limit = (mode != HistoryMode::None).then(|| tail_limit(exchange, market));
    let sequential = exchange == "binance" && feed == Feed::Trades;
    let (rows, partial) = tokio::task::spawn_blocking(move || {
        normalize(rows, period, latest, native_limit, sequential)
    })
    .await?;
    pages.partial |= partial;
    Ok(rows)
}

fn normalize(
    mut rows: Vec<Trade>,
    period: Range<u64>,
    latest: u64,
    native_limit: Option<usize>,
    sequential: bool,
) -> (Vec<Trade>, bool) {
    let mut partial = false;
    if let Some(limit) = native_limit {
        // Native history is newest first. Restore the chronological order
        // of fills sharing the same millisecond before the stable sort.
        rows.reverse();
        partial = truncated_tail(&rows, limit, period.start);
    }
    rows.retain(|t| t.trade_ms <= latest && period.contains(&t.trade_ms));
    if !rows.is_sorted_by_key(|t| t.trade_ms) {
        rows.sort_by_key(|t| t.trade_ms);
    }
    if sequential {
        partial |= rows.windows(2).any(|pair| {
            pair[0].id.number().and_then(|id| id.checked_add(1)) != pair[1].id.number()
        });
    }
    for row in &mut rows {
        row.recovered = false;
    }
    (rows, partial)
}

fn tail_limit(exchange: &str, market: Market) -> usize {
    match (exchange, market) {
        ("bybit", Market::Spot) => 60,
        ("bybit", Market::Futures) => 1_000,
        ("kucoin" | "mexc", _) => 100,
        // The number of fills per HTX batch varies. Hyperliquid supplies
        // an opaque rolling tail. A same-ms boundary cannot be certified.
        ("htx" | "hyperliquid", _) => 1,
        _ => MAX_ROWS,
    }
}

// A full page may still include the entire requested tail. If its oldest
// row falls exactly on the lower bound, same-ms fills may have been cut.
fn truncated_tail(rows: &[Trade], limit: usize, start: u64) -> bool {
    rows.iter()
        .map(|row| row.trade_ms)
        .min()
        .is_some_and(|oldest| oldest > start || (oldest == start && rows.len() >= limit))
}

// Endpoints without a compatible recovery method have a separate, low
// request budget and respect Retry-After across all history requests.
struct Budget {
    next: Mutex<Instant>,
}

impl Budget {
    fn new() -> Self {
        Self {
            next: Mutex::new(Instant::now()),
        }
    }
}

static BINANCE_SPOT: LazyLock<Budget> = LazyLock::new(Budget::new);
static BINANCE_UM: LazyLock<Budget> = LazyLock::new(Budget::new);
static MEXC: LazyLock<Budget> = LazyLock::new(Budget::new);
static BINGX: LazyLock<Budget> = LazyLock::new(Budget::new);

// Time queries use inclusive exchange bounds, limited to one hour. Once
// the first fill is found, prefer the inclusive ID cursor alone. Advancing
// by timestamp would lose trades sharing a millisecond at a page boundary.
struct Aggregates<'a> {
    period: &'a Range<u64>,
    start: u64,
    next_id: Option<u64>,
    rows: Vec<Trade>,
    id_gap: bool,
    stop_reason: StopReason,
}

impl<'a> Aggregates<'a> {
    fn new(period: &'a Range<u64>, after_id: Option<u64>) -> Result<Self> {
        let next_id = after_id
            .map(|id| id.checked_add(1).context("Binance aggregate ID overflow"))
            .transpose()?;
        Ok(Self {
            period,
            start: period.start,
            next_id,
            rows: Vec::new(),
            id_gap: false,
            stop_reason: StopReason::PageLimit,
        })
    }

    fn end(&self) -> u64 {
        self.period.end.min(self.start + HOUR)
    }

    fn query(&self, request: RequestBuilder) -> RequestBuilder {
        match self.next_id {
            Some(next) => request.query(&[("fromId", next)]),
            None => request.query(&[("startTime", self.start), ("endTime", self.end() - 1)]),
        }
    }

    fn pagination(&self) -> Pagination {
        let next_after_id = match self.stop_reason {
            StopReason::PageLimit | StopReason::RowLimit => {
                self.rows.last().and_then(|t| t.id.number())
            }
            _ => None,
        };
        Pagination {
            stop_reason: self.stop_reason,
            next_after_id,
            id_gap: self.id_gap,
        }
    }

    fn accept(&mut self, page: Vec<Trade>, limit: usize, row_cap: usize) -> Result<bool> {
        let full = page.len() == limit;
        let timed = self.next_id.is_none();
        let end = self.end();
        for row in page {
            let id = row.id.number().context("Missing Binance aggregate ID")?;
            ensure!(
                row.trade_ms >= self.start
                    && (!timed || row.trade_ms < end)
                    && self
                        .rows
                        .last()
                        .is_none_or(|last| row.trade_ms >= last.trade_ms),
                "Binance returned an unordered or out-of-range aggregate page"
            );
            if let Some(next) = self.next_id {
                ensure!(id >= next, "Binance aggregate cursor did not advance");
                self.id_gap |= id > next;
            }
            if row.trade_ms >= self.period.end {
                self.stop_reason = StopReason::RangeEnd;
                return Ok(true);
            }
            self.next_id = Some(id.checked_add(1).context("Binance aggregate ID overflow")?);
            self.rows.push(row);
            if self.rows.len() == row_cap {
                self.stop_reason = StopReason::RowLimit;
                return Ok(true);
            }
        }
        if self.next_id.is_none() {
            // An empty time slice does not mean later hours are empty.
            self.start = end;
            if self.start == self.period.end {
                self.stop_reason = StopReason::RangeEnd;
            }
            return Ok(self.start == self.period.end);
        }
        let finished = !full && (!timed || end == self.period.end);
        if finished {
            self.stop_reason = if timed {
                StopReason::RangeEnd
            } else {
                StopReason::SourceExhausted
            };
        }
        Ok(finished)
    }
}

// Use exactly the same native instrument as the socket and candles. A
// canonical symbol cannot be split reliably when a base contains a hyphen.
// Catalog work must share the export's bandwidth, time and pause controls.
pub(super) async fn direct_symbol(
    adapter: &dyn Exchange,
    cfg: &Subscription,
    pages: &mut PublicPages<'_>,
) -> Result<String> {
    if cfg.exchange == "binance" {
        return Ok(cfg.symbol.clone());
    }
    let (wire, _) = pages.run(adapter.kline_symbol(cfg)).await?;
    Ok(wire)
}

async fn direct(
    adapter: &dyn Exchange,
    client: &Client,
    cfg: &Subscription,
    period: &Range<u64>,
    after_id: Option<u64>,
    pages: &mut PublicPages<'_>,
) -> Result<Vec<Trade>> {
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
    let symbol = direct_symbol(adapter, cfg, pages).await?;
    let endpoint = if cfg.feed == Feed::AggTrades {
        "aggTrades"
    } else {
        "trades"
    };
    let request = || {
        client
            .get(format!("{base}/{endpoint}"))
            .query(&[("symbol", symbol.as_str()), ("limit", &limit.to_string())])
            .timeout(Duration::from_secs(15))
    };
    let spacing = Duration::from_millis(delay_ms);
    let blocked = match exchange {
        "binance" => super::binance::cooldown(cfg.market),
        _ => super::history_metrics::cooldown(exchange),
    };
    let get = async |r| {
        pace(&budget.next, spacing).await;
        fetch(r, blocked, 512 << 10).await
    };
    let mut retried = false;
    let mut aggregates = Aggregates::new(period, after_id)?;
    for _ in 0..MAX_PAGES {
        let query = match (exchange, cfg.feed) {
            ("binance", Feed::AggTrades) => aggregates.query(request()),
            ("mexc", Feed::AggTrades) => {
                ensure!(
                    period.end - period.start <= HOUR,
                    "MEXC aggregate queries cannot exceed one hour"
                );
                request().query(&[("startTime", period.start), ("endTime", period.end - 1)])
            }
            _ => request(),
        };
        let retry = query.try_clone();
        let (bytes, received_ms) = match pages.run(get(query)).await {
            Err(error) if !retried && interrupted(&error) => {
                retried = true;
                pages
                    .run(get(retry.context("Cannot retry trade page")?))
                    .await?
            }
            result => result?,
        };
        let config = cfg.clone();
        let latest_only = exchange != "binance" || cfg.feed != Feed::AggTrades;
        let start = period.start;
        let (page, partial) = tokio::task::spawn_blocking(move || -> Result<_> {
            let page = decode(&bytes, &config, limit, received_ms)?;
            let partial = latest_only && truncated_tail(&page, limit, start);
            Ok((page, partial))
        })
        .await??;
        if latest_only {
            // The trade endpoints return a bounded latest page, even if
            // the caller requested an older interval.
            pages.partial |= partial;
            return Ok(page);
        }
        if aggregates.accept(page, limit, MAX_ROWS)? {
            break;
        }
    }
    let pagination = aggregates.pagination();
    pages.partial = pagination.id_gap
        || matches!(
            pagination.stop_reason,
            StopReason::RowLimit | StopReason::PageLimit
        );
    pages.pagination = Some(pagination);
    Ok(aggregates.rows)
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
#[test]
fn binance_aggregate_time_slice_switches_to_an_exclusive_resume_point() -> Result<()> {
    let examples: serde_json::Value =
        serde_json::from_str(include_str!("../../web/history-schemas.json"))?;
    let client = Client::new();
    for (market, key) in [(Market::Spot, "spot"), (Market::Futures, "futures")] {
        let example = &examples[format!("binance.{key}.agg_trades.recent")]["example"];
        let cfg = Subscription {
            exchange: "binance".into(),
            market,
            symbol: example["symbol"].as_str().unwrap().into(),
            feed: Feed::AggTrades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: None,
            update_ms: None,
        };
        let body = format!("[{}]", example["original"].as_str().unwrap());
        let rows = decode(
            body.as_bytes(),
            &cfg,
            1,
            example["received_ms"].as_u64().unwrap(),
        )?;
        let stamp = rows[0].trade_ms;
        let id = rows[0].id.number().unwrap();
        let query = |cursor: &Aggregates<'_>| -> Result<String> {
            let req = cursor
                .query(client.get("https://fapi.binance.com/fapi/v1/aggTrades"))
                .build()?;
            Ok(req.url().query().unwrap().to_owned())
        };
        let period = stamp - HOUR..stamp + 1;
        let mut continuation = Aggregates::new(&period, Some(id - 1))?;
        assert_eq!(query(&continuation)?, format!("fromId={id}"));
        assert!(continuation.accept(rows.clone(), 2, MAX_ROWS)?);
        assert_eq!(continuation.rows[0].id, rows[0].id);
        assert!(!continuation.id_gap);
        assert!(Aggregates::new(&period, Some(u64::MAX)).is_err());
        let mut cursor = Aggregates::new(&period, None)?;
        assert_eq!(
            query(&cursor)?,
            format!("startTime={}&endTime={}", period.start, stamp - 1)
        );
        assert!(!cursor.accept(Vec::new(), 1, MAX_ROWS)?);
        assert_eq!(
            query(&cursor)?,
            format!("startTime={stamp}&endTime={stamp}")
        );
        assert!(!cursor.accept(rows.clone(), 1, MAX_ROWS)?);
        assert_eq!(query(&cursor)?, format!("fromId={}", id + 1));
        assert!(cursor.accept(rows, 1, MAX_ROWS).is_err());
        assert!(cursor.accept(Vec::new(), 1, MAX_ROWS)?);
        assert_eq!(cursor.rows.len(), 1);
        assert!(!cursor.id_gap);
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn normalization_preserves_tied_fills_and_detects_native_gaps() {
    let rows = crate::exchange::recorded_trades();
    let period = rows[0].trade_ms..rows[2].trade_ms + 1;
    let ids = |v: &[Trade]| v.iter().map(|t| t.id.number()).collect::<Vec<_>>();
    let expected = ids(&rows[..3]);
    assert_eq!(rows[0].trade_ms, rows[1].trade_ms);
    let newest = rows[..3].iter().rev().cloned().collect();
    let (native, partial) = normalize(newest, period.clone(), period.end, Some(4), false);
    assert!(!partial);
    assert_eq!(ids(&native), expected);
    let mut unsorted = rows[..3].to_vec();
    unsorted.rotate_right(1);
    let (direct, partial) = normalize(unsorted, period.clone(), period.end, None, true);
    assert!(!partial);
    assert_eq!(ids(&direct), expected);
    let mut missed = direct;
    missed.remove(1);
    assert!(normalize(missed, period.clone(), period.end, None, true).1);
    let (clipped, _) = normalize(native, period.clone(), period.start, None, false);
    assert_eq!(ids(&clipped), expected[..2]);
}

#[cfg(test)]
#[test]
fn cursor_keeps_same_ms_rows_and_excludes_right_bound() -> Result<()> {
    let rows = crate::exchange::recorded_trades();
    let period = rows[0].trade_ms..rows[2].trade_ms;
    assert_eq!(rows[0].trade_ms, rows[1].trade_ms);
    let mut cursor = Aggregates::new(&period, None)?;
    assert!(!cursor.accept(rows[..1].to_vec(), 1, MAX_ROWS)?);
    let mut continuation = Aggregates::new(&period, rows[0].id.number())?;
    assert!(continuation.accept(rows[1..3].to_vec(), 2, MAX_ROWS)?);
    assert_eq!(continuation.rows.len(), 1);
    assert_eq!(continuation.rows[0].id, rows[1].id);
    assert!(!continuation.id_gap);
    assert!(cursor.accept(rows[1..3].to_vec(), 2, MAX_ROWS)?);
    assert_eq!(cursor.rows.len(), 2);
    assert!(!cursor.id_gap);
    let longer = period.start..period.end + 1;
    let mut skipped = Aggregates::new(&longer, None)?;
    assert!(skipped.accept(vec![rows[0].clone(), rows[2].clone()], 3, MAX_ROWS)?);
    assert!(skipped.id_gap);
    assert!(truncated_tail(&rows[..3], 3, period.start));
    assert!(!truncated_tail(&rows[..3], 3, period.end));
    Ok(())
}

#[cfg(test)]
#[test]
fn capped_aggregates_resume_without_reporting_a_gap() -> Result<()> {
    let rows = crate::exchange::recorded_trades();
    // Exercise the exact cap and both neighbors on a short real capture.
    let cap = 3;
    let range = rows[0].trade_ms..rows[5].trade_ms + 1;
    for count in [cap - 1, cap, cap + 1] {
        let mut cursor = Aggregates::new(&range, None)?;
        assert!(cursor.accept(rows[..count].to_vec(), 5, cap)?);
        let page = cursor.pagination();
        assert!(!page.id_gap);
        if count < cap {
            assert_eq!(page.stop_reason, StopReason::RangeEnd);
            assert!(page.next_after_id.is_none());
        } else {
            assert_eq!(page.stop_reason, StopReason::RowLimit);
            assert_eq!(page.next_after_id, rows[cap - 1].id.number());
            let mut resumed = Aggregates::new(&range, page.next_after_id)?;
            assert!(resumed.accept(rows[cap..count].to_vec(), 5, cap)?);
            assert_eq!(resumed.rows.len(), count - cap);
            assert_eq!(
                resumed.pagination().stop_reason,
                StopReason::SourceExhausted
            );
            assert!(resumed.pagination().next_after_id.is_none());
        }
    }
    let mut stepped = Aggregates::new(&range, None)?;
    assert!(!stepped.accept(rows[..2].to_vec(), 2, cap)?);
    assert_eq!(stepped.pagination().stop_reason, StopReason::PageLimit);
    assert_eq!(stepped.pagination().next_after_id, rows[1].id.number());
    Ok(())
}

#[cfg(test)]
#[test]
fn recent_tail_uses_market_limits_at_a_shared_millisecond() {
    let rows = crate::exchange::recorded_trades();
    let oldest = rows[0].trade_ms;
    assert_eq!(tail_limit("bybit", Market::Futures), 1_000);
    let spot = tail_limit("bybit", Market::Spot);
    assert_eq!(spot, 60);
    assert!(truncated_tail(&rows[..60], spot, oldest));
    assert!(!truncated_tail(&rows[..59], spot, oldest));
    assert!(!truncated_tail(&rows[..60], spot, oldest + 1));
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
                let query = Request {
                    exchange: name.clone(),
                    market,
                    symbol: symbol.into(),
                    feed,
                    kline_interval: None,
                    from_ms: period.start,
                    to_ms: Some(period.end),
                    after_id: None,
                    source: Some(super::archives::Kind::Recent),
                    priority: Default::default(),
                    conversion: Default::default(),
                };
                let result =
                    load(venue.as_ref(), &client, &query, &mut PublicPages::new(None)).await;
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
        kline_interval: None,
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
