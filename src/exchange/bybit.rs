//! Bybit V5 public market data. Individual fill IDs are opaque strings.
//! The cross sequence is shared by many fills, even across message boundaries.
mod samples;
#[cfg(test)]
pub(super) use samples::ticker as captured_ticker;

use super::common::{Catalog, Client, Socket, check_amount, deserialize_ms, epoch_ms, pace};
use super::ticker::Tickers;
use crate::{
    engine::Sink,
    model::{
        Exchange, Feed, HistoryMode, Market, MarketData, Observation, Subscription, Trade, TradeId,
        normalize_symbol, now_ms,
    },
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::Mutex,
    time::{Instant, MissedTickBehavior, interval_at, sleep},
};

const INSTRUMENTS: &str = "https://api.bybit.com/v5/market/instruments-info";
const RECENT_TRADES: &str = "https://api.bybit.com/v5/market/recent-trade";
const MAX_PAGES: usize = 32;

fn category(market: Market) -> &'static str {
    match market {
        Market::Spot => "spot",
        Market::Futures => "linear",
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Response<T> {
    ret_code: i64,
    ret_msg: String,
    result: Option<T>,
    time: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    #[serde(default)]
    category: String,
    #[serde(default)]
    list: Vec<Instrument>,
    next_page_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Instrument {
    symbol: String,
    base_coin: String,
    quote_coin: String,
    status: String,
    contract_type: Option<String>,
}

fn decode<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<(T, Option<u64>)> {
    let response: Response<T> =
        serde_json::from_slice(bytes).context("Invalid Bybit market response")?;
    ensure!(
        response.ret_code == 0,
        "Bybit market request failed ({}): {}",
        response.ret_code,
        response.ret_msg
    );
    Ok((
        response.result.context("Missing Bybit market data")?,
        response.time.map(epoch_ms).transpose()?,
    ))
}

fn decode_page(bytes: &[u8], market: Market) -> Result<Page> {
    let (page, _) = decode::<Page>(bytes)?;
    ensure!(page.category == category(market), "Unexpected Bybit market");
    Ok(page)
}

#[derive(Deserialize)]
enum Side {
    Buy,
    Sell,
}

#[derive(Deserialize)]
struct Fill<'a> {
    #[serde(rename = "i")]
    id: Option<String>,
    #[serde(rename = "s")]
    symbol: &'a str,
    #[serde(rename = "S")]
    side: Side,
    #[serde(rename = "T", deserialize_with = "deserialize_ms")]
    source_ms: u64,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "v")]
    quantity: String,
    #[serde(rename = "RPI")]
    is_rpi_trade: Option<bool>,
}

impl Fill<'_> {
    fn into_trade(self, wire: &str, event_ms: Option<u64>, received_ms: u64) -> Result<Trade> {
        ensure!(self.symbol == wire, "Unexpected Bybit trade symbol");
        let id = self.id.context("Missing Bybit trade ID")?;
        ensure!(!id.is_empty() && id.len() <= 128, "Invalid Bybit trade ID");
        check_amount(&self.price)?;
        check_amount(&self.quantity)?;
        Ok(Trade {
            // Only the WebSocket has a publication timestamp. REST's top
            // level time is the server response time, not an event time.
            recovered: event_ms.is_none(),
            id: TradeId::Text(id),
            price: self.price,
            quantity: self.quantity,
            quantity_unit: None,
            trade_count: None,
            quote_quantity: None,
            is_rpi_trade: self.is_rpi_trade,
            buyer_maker: matches!(self.side, Side::Sell),
            trade_ms: self.source_ms,
            event_ms,
            received_ms,
            first_id: None,
            last_id: None,
        })
    }

    fn into_liquidation(self, wire: &str, event_ms: u64, received_ms: u64) -> Result<Observation> {
        ensure!(self.symbol == wire, "Unexpected Bybit liquidation symbol");
        // S names the position being closed. A long position is liquidated
        // by a sell order and a short position by a buy order.
        let side = match self.side {
            Side::Buy => "sell",
            Side::Sell => "buy",
        };
        Ok(Observation {
            id: TradeId::Absent,
            source_ms: Some(self.source_ms),
            event_ms: Some(event_ms),
            received_ms,
            data: MarketData::Liquidations {
                side: side.into(),
                price: self.price,
                price_type: "bankruptcy".into(),
                // v is the executed size. No separate original size or
                // average execution price is published on allLiquidation.
                quantity: self.quantity,
                quantity_unit: "base".into(),
                average_price: None,
                filled_quantity: None,
            },
        })
    }
}

#[derive(Deserialize)]
struct RecentTrades<'a> {
    category: &'a str,
    #[serde(borrow)]
    list: Vec<RecentFill<'a>>,
}

#[derive(Deserialize)]
struct RecentFill<'a> {
    #[serde(rename = "execId")]
    id: String,
    symbol: &'a str,
    side: Side,
    time: &'a str,
    price: String,
    size: String,
    #[serde(rename = "isRPITrade")]
    is_rpi_trade: Option<bool>,
}

fn recent_trades(
    body: &[u8],
    market: Market,
    wire: &str,
    limit: usize,
    received_ms: u64,
) -> Result<Vec<Trade>> {
    let (page, _) = decode::<RecentTrades<'_>>(body)?;
    ensure!(page.category == category(market), "Unexpected Bybit market");
    ensure!(page.list.len() <= limit, "Oversized Bybit trade history");
    let mut trades = Vec::with_capacity(page.list.len());
    for row in page.list {
        let fill = Fill {
            id: Some(row.id),
            symbol: row.symbol,
            side: row.side,
            source_ms: epoch_ms(row.time.parse().context("Invalid Bybit trade timestamp")?)?,
            price: row.price,
            quantity: row.size,
            is_rpi_trade: row.is_rpi_trade,
        };
        trades.push(fill.into_trade(wire, None, received_ms)?);
    }
    // Execution IDs are opaque. Preserve the exchange order for ties.
    trades.sort_by_key(|t| std::cmp::Reverse(t.trade_ms));
    Ok(trades)
}

#[derive(Deserialize)]
struct Frame<'a> {
    op: Option<&'a str>,
    success: Option<bool>,
    ret_msg: Option<String>,
    topic: Option<&'a str>,
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    ts: Option<u64>,
    #[serde(borrow)]
    data: Option<Vec<Fill<'a>>>,
}

fn page_url(market: Market, cursor: Option<&str>) -> Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(INSTRUMENTS)?;
    url.query_pairs_mut()
        .append_pair("category", category(market));
    // Bybit rejects limit and cursor on the Spot endpoint.
    if market == Market::Futures {
        url.query_pairs_mut().append_pair("limit", "1000");
        if let Some(token) = cursor {
            url.query_pairs_mut().append_pair("cursor", token);
        }
    }
    Ok(url)
}

impl Instrument {
    fn pair(self, market: Market) -> Option<(String, String)> {
        if self.status != "Trading"
            || (market == Market::Futures
                && self.contract_type.as_deref() != Some("LinearPerpetual"))
        {
            return None;
        }
        // A wire symbol may denote a perpetual without spelling out the quote.
        // Preserve the exchange's exact spelling for WebSocket subscriptions.
        if self.base_coin.is_empty() || self.quote_coin.is_empty() || self.symbol.is_empty() {
            return None;
        }
        let canonical = normalize_symbol(&(self.base_coin + &self.quote_coin)).ok()?;
        Some((canonical, self.symbol))
    }
}

struct Rest {
    client: Client,
    next_request: Mutex<std::time::Instant>,
}

impl Rest {
    async fn request(&self, url: &reqwest::Url) -> Result<Vec<u8>> {
        // Share the 200 requests per five seconds budget across discovery,
        // sampling and recovery, below Bybit's 600/5s IP limit.
        pace(&self.next_request, Duration::from_millis(25)).await;
        self.client.get(url.as_str()).await
    }
}

pub struct Bybit {
    rest: Arc<Rest>,
    tickers: Tickers,
    spot: Catalog,
    linear: Catalog,
    next_connection: Mutex<std::time::Instant>,
}

impl Bybit {
    pub fn new() -> Result<Self> {
        Ok(Self {
            rest: Arc::new(Rest {
                client: Client::new()?,
                next_request: Mutex::new(std::time::Instant::now()),
            }),
            tickers: Tickers::default(),
            spot: Catalog::default(),
            linear: Catalog::default(),
            next_connection: Mutex::new(std::time::Instant::now()),
        })
    }

    async fn catalog(&self, market: Market) -> Result<Arc<BTreeMap<String, String>>> {
        let catalog = match market {
            Market::Spot => &self.spot,
            Market::Futures => &self.linear,
        };
        catalog.load(self.fetch(market)).await
    }

    async fn wire_symbol(&self, config: &Subscription) -> Result<String> {
        self.catalog(config.market)
            .await?
            .get(&config.symbol)
            .cloned()
            .context("Bybit instrument unavailable")
    }

    async fn fetch(&self, market: Market) -> Result<BTreeMap<String, String>> {
        let mut cursor = None;
        let mut seen = BTreeSet::new();
        let mut pairs = BTreeMap::new();
        for _ in 0..MAX_PAGES {
            let url = page_url(market, cursor.as_deref())?;
            let body = self.rest.request(&url).await?;
            let page = tokio::task::spawn_blocking(move || decode_page(&body, market)).await??;
            for (name, wire) in page.list.into_iter().filter_map(|row| row.pair(market)) {
                // Overlapping pages may contain the same instrument. Exclude
                // ambiguous names if distinct instruments fold to one key.
                pairs
                    .entry(name)
                    .and_modify(|slot: &mut Option<String>| {
                        if slot.as_ref() != Some(&wire) {
                            *slot = None;
                        }
                    })
                    .or_insert(Some(wire));
            }
            let token = page.next_page_cursor.unwrap_or_default();
            if market == Market::Spot || token.is_empty() {
                let pairs: BTreeMap<_, _> = pairs
                    .into_iter()
                    .filter_map(|(name, wire)| Some((name, wire?)))
                    .collect();
                ensure!(!pairs.is_empty(), "No supported Bybit pairs found");
                return Ok(pairs);
            }
            ensure!(
                token.len() <= 4096 && seen.insert(token.clone()),
                "Invalid or repeated Bybit cursor"
            );
            cursor = Some(token);
        }
        bail!("Bybit instrument pagination exceeded {MAX_PAGES} pages")
    }

    async fn connect(&self, market: Market) -> Result<Socket> {
        // The 500 connection attempts per five minutes limit spans both markets.
        pace(&self.next_connection, Duration::from_millis(650)).await;
        let url = format!("wss://stream.bybit.com/v5/public/{}", category(market));
        Socket::connect(&url).await
    }
}

#[async_trait::async_trait]
impl Exchange for Bybit {
    fn polls(&self, _market: Market, feed: Feed) -> bool {
        matches!(feed, Feed::OrderBook | Feed::OpenInterest | Feed::MarkPrice)
    }

    fn feeds(&self) -> &'static [Feed] {
        &[
            Feed::Trades,
            Feed::OrderBook,
            Feed::Liquidations,
            Feed::OpenInterest,
            Feed::MarkPrice,
        ]
    }

    async fn pairs(&self, market: Market) -> Result<Vec<String>> {
        Ok(self.catalog(market).await?.keys().cloned().collect())
    }

    fn history_mode(&self, _market: Market, feed: Feed) -> HistoryMode {
        match feed {
            Feed::Trades => HistoryMode::Recent,
            _ => HistoryMode::None,
        }
    }

    async fn history(&self, config: &Subscription, before: Option<&TradeId>) -> Result<Vec<Trade>> {
        ensure!(
            config.feed == Feed::Trades && before.is_none(),
            "Bybit supports recent trades only"
        );
        let market = config.market;
        let wire = self.wire_symbol(config).await?;
        let limit = match market {
            Market::Spot => 60,
            Market::Futures => 1000,
        };
        let mut url = reqwest::Url::parse(RECENT_TRADES)?;
        url.query_pairs_mut()
            .append_pair("category", category(market))
            .append_pair("symbol", &wire)
            .append_pair("limit", &limit.to_string());
        let body = self.rest.request(&url).await?;
        let received_ms = now_ms();
        ensure!(body.len() <= limit * 1024, "Oversized Bybit trade history");
        tokio::task::spawn_blocking(move || recent_trades(&body, market, &wire, limit, received_ms))
            .await?
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        ensure!(
            self.feeds().contains(&config.feed) && config.feed.available_on(config.market),
            "Unsupported Bybit market or feed"
        );
        let wire = self.wire_symbol(config).await?;
        let topic = match config.feed {
            Feed::Trades => format!("publicTrade.{wire}"),
            Feed::Liquidations => format!("allLiquidation.{wire}"),
            Feed::OrderBook | Feed::OpenInterest | Feed::MarkPrice => {
                return self.sample(config, &wire, sink).await;
            }
            _ => bail!("Unsupported Bybit feed"),
        };
        let mut socket = self.connect(config.market).await?;
        socket
            .send(json!({"op":"subscribe","args":[topic]}).to_string())
            .await?;

        const HEARTBEAT: Duration = Duration::from_secs(20);
        const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
        let mut heartbeat = interval_at(Instant::now() + HEARTBEAT, HEARTBEAT);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut subscribed = false;
        let mut pending_ping = false;
        let deadline = sleep(RESPONSE_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            let (text, received, received_ms) = tokio::select! {
                biased;
                _ = &mut deadline, if !subscribed || pending_ping => {
                    bail!("Bybit {} timed out", if subscribed {"heartbeat"} else {"subscription"});
                }
                _ = heartbeat.tick() => {
                    socket.send(r#"{"op":"ping"}"#).await?;
                    pending_ping = true;
                    deadline.as_mut().reset(Instant::now() + RESPONSE_TIMEOUT);
                    continue;
                }
                frame = socket.receive() => frame?,
            };
            let frame: Frame<'_> =
                serde_json::from_str(&text).context("Invalid Bybit public stream message")?;
            if frame.success == Some(false) {
                bail!(
                    "Bybit rejected {}: {}",
                    frame.op.unwrap_or("request"),
                    frame.ret_msg.as_deref().unwrap_or("no reason provided")
                );
            }
            match frame.op {
                Some("subscribe") => {
                    ensure!(
                        frame.success == Some(true),
                        "Invalid Bybit subscription acknowledgement"
                    );
                    subscribed = true;
                    sink.connected();
                    continue;
                }
                Some("ping") if frame.ret_msg.as_deref() == Some("pong") => {
                    pending_ping = false;
                    continue;
                }
                Some("pong") => {
                    pending_ping = false;
                    continue;
                }
                Some(other) => bail!("Unexpected Bybit operation: {other}"),
                None => (),
            }
            ensure!(
                frame.topic == Some(topic.as_str()) && frame.kind == Some("snapshot"),
                "Unexpected Bybit topic or message type"
            );
            let event_ms = epoch_ms(frame.ts.context("Missing Bybit event timestamp")?)?;
            let fills = frame.data.context("Missing Bybit fill batch")?;
            ensure!(fills.len() <= 1024, "Oversized Bybit fill batch");
            for fill in fills {
                if config.feed == Feed::Liquidations {
                    let row = fill.into_liquidation(&wire, event_ms, received_ms)?;
                    sink.observe(row, received).await?;
                } else {
                    let trade = fill.into_trade(&wire, Some(event_ms), received_ms)?;
                    sink.push(trade, received).await?;
                }
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Uses the live Bybit spot and linear public trade history"]
async fn live_bybit_history() -> Result<()> {
    let venue = Bybit::new()?;
    for (market, limit) in [(Market::Spot, 60), (Market::Futures, 1000)] {
        let config = Subscription {
            exchange: "bybit".into(),
            market,
            symbol: "BTCUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 15,
            retention_hours: 48,
        };
        let start = now_ms();
        let rows = venue.history(&config, None).await?;
        let end = now_ms();
        assert!((1..=limit).contains(&rows.len()));
        assert!(rows.is_sorted_by_key(|row| std::cmp::Reverse(row.trade_ms)));
        let mut ids = std::collections::HashSet::new();
        for row in &rows {
            assert!(matches!(&row.id, TradeId::Text(id) if !id.is_empty()));
            assert!(ids.insert(&row.id));
            assert!(row.recovered && row.event_ms.is_none() && row.trade_ms > 0);
            assert!((start..=end).contains(&row.received_ms));
        }
        assert!(venue.history(&config, Some(&rows[0].id)).await.is_err());
    }
    Ok(())
}
