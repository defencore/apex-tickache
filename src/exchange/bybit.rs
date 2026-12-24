//! Bybit V5 public market data. Individual fill IDs are opaque strings.
//! The cross sequence is shared by many fills, even across message boundaries.
mod samples;
#[cfg(test)]
pub(super) use samples::ticker as captured_ticker;

use super::common::{
    Catalog, Cooldown, RestThrottle, Socket, catalog_page, check_trade_amount, deserialize_ms,
    epoch_ms, fetch_guarded, http_client, pace,
};
use super::shared;
use super::ticker::Tickers;
use crate::{
    engine::{BookFault, Sink},
    model::{
        Exchange, Feed, HistoryMode, Market, MarketData, Observation, Subscription, Trade, TradeId,
        normalize_symbol,
    },
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::{
    sync::Mutex,
    time::{Instant, MissedTickBehavior, interval_at, sleep},
};

const INSTRUMENTS: &str = "https://api.bybit.com/v5/market/instruments-info";
const RECENT_TRADES: &str = "https://api.bybit.com/v5/market/recent-trade";
const MAX_PAGES: usize = 32;

// Spot and linear requests, including public History and live Kline, use
// the same REST host. Archive files and websocket connections are separate.
pub(super) fn cooldown() -> &'static Cooldown {
    static HOST: LazyLock<Cooldown> =
        LazyLock::new(|| Cooldown::named("bybit").with_forbidden_wait(Duration::from_secs(600)));
    &HOST
}

pub(super) async fn pace_rest() {
    static NEXT: LazyLock<Mutex<std::time::Instant>> =
        LazyLock::new(|| Mutex::new(std::time::Instant::now()));
    // Keep the combined REST pace at 200 starts per five seconds.
    pace(&NEXT, Duration::from_millis(25)).await;
}

pub(super) fn check_quota(code: i64) -> Result<()> {
    if matches!(code, 10006 | 10429 | 429) {
        let until = cooldown().extend(Duration::from_secs(60));
        return Err(RestThrottle(until).into());
    }
    Ok(())
}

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
    let response: Response<T> = match serde_json::from_slice(bytes) {
        Ok(response) => response,
        Err(error) => {
            // Error envelopes can contain a result with no market fields.
            if let Ok(failure) = serde_json::from_slice::<Response<serde::de::IgnoredAny>>(bytes) {
                check_quota(failure.ret_code)?;
            }
            return Err(error).context("Invalid Bybit market response");
        }
    };
    check_quota(response.ret_code)?;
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
        check_trade_amount(&self.price)?;
        check_trade_amount(&self.quantity)?;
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
struct Frame<'a, T = Payload<'a>> {
    op: Option<&'a str>,
    req_id: Option<&'a str>,
    success: Option<bool>,
    ret_msg: Option<String>,
    topic: Option<&'a str>,
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    ts: Option<u64>,
    cts: Option<u64>,
    data: Option<T>,
}

impl<'a, T> Frame<'a, T> {
    fn classify(&self) -> Result<shared::Frame<'a>> {
        if self.success == Some(false) {
            let reason = self.ret_msg.as_deref().unwrap_or_default();
            let lower = reason.to_ascii_lowercase();
            ensure!(
                self.op == Some("subscribe")
                    && [
                        "handler not found",
                        "invalid topic",
                        "invalid symbol",
                        "symbol is invalid",
                        "symbol does not exist",
                        "topic does not exist"
                    ]
                    .iter()
                    .any(|s| lower.contains(s)),
                "Bybit rejected request: {reason}"
            );
            return Ok(shared::Frame::Reply(shared::Reply {
                subscribe: true,
                id: self.req_id,
                topic: self.topic,
                rejection: Some(reason.to_owned()),
            }));
        }
        Ok(match self.op {
            Some("ping") if self.ret_msg.as_deref() == Some("pong") => shared::Frame::Pong,
            Some("pong") => shared::Frame::Pong,
            Some(op @ ("subscribe" | "unsubscribe")) if self.success == Some(true) => {
                shared::Frame::Reply(shared::Reply {
                    subscribe: op == "subscribe",
                    id: self.req_id,
                    topic: self.topic,
                    rejection: None,
                })
            }
            None => shared::Frame::Data(self.topic.context("Missing Bybit topic")?, None),
            Some(op) => bail!("Unexpected Bybit operation {op}"),
        })
    }

    fn payload(self, topic: &str) -> Result<(u64, T)> {
        ensure!(self.topic == Some(topic), "Unexpected Bybit topic");
        let at = epoch_ms(self.ts.context("Missing Bybit event timestamp")?)?;
        Ok((at, self.data.context("Missing Bybit stream payload")?))
    }
}

// Decode the data field once. The wire format distinguishes books (object)
// from trades and liquidations (array) regardless of JSON field order.
enum Payload<'a> {
    Book(Depth<'a>),
    Fills(Vec<Fill<'a>>),
}

impl<'de: 'a, 'a> Deserialize<'de> for Payload<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        use serde::de::{Error, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer};
        struct Data;
        impl<'de> Visitor<'de> for Data {
            type Value = Payload<'de>;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a Bybit depth object or fill array")
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                Depth::deserialize(MapAccessDeserializer::new(map)).map(Payload::Book)
            }

            fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
                let mut fills = Vec::new();
                while let Some(fill) = seq.next_element()? {
                    if fills.len() == 1024 {
                        return Err(S::Error::custom("Oversized Bybit fill batch"));
                    }
                    fills.push(fill);
                }
                Ok(Payload::Fills(fills))
            }
        }
        decoder.deserialize_any(Data)
    }
}

impl<'a> Payload<'a> {
    fn fills(self, kind: Option<&str>) -> Result<Vec<Fill<'a>>> {
        ensure!(
            kind == Some("snapshot"),
            "Unexpected Bybit fill message type"
        );
        let Self::Fills(rows) = self else {
            bail!("Expected a Bybit fill array")
        };
        Ok(rows)
    }

    fn depth(self) -> Result<Depth<'a>> {
        let Self::Book(book) = self else {
            bail!("Expected a Bybit depth object")
        };
        Ok(book)
    }
}

#[derive(Deserialize)]
struct Depth<'a> {
    s: &'a str,
    u: u64,
    b: Vec<[String; 2]>,
    a: Vec<[String; 2]>,
}

impl Depth<'_> {
    fn check(&self, kind: Option<&str>, previous: Option<u64>, depth: u16) -> Result<bool> {
        // Only u counts updates on this exact channel. The cross sequence
        // (seq) spans other depths. Any new snapshot replaces the whole book.
        match kind {
            Some("snapshot") => {
                ensure!(
                    self.b.len().max(self.a.len()) <= usize::from(depth),
                    "Oversized Bybit order book snapshot"
                );
                Ok(true)
            }
            Some("delta") if depth > 1 => {
                ensure!(
                    self.u != 1 && previous.and_then(|u| u.checked_add(1)) == Some(self.u),
                    BookFault::Sequence
                );
                Ok(false)
            }
            _ => bail!("Unexpected Bybit depth message type"),
        }
    }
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
    client: reqwest::Client,
}

impl Rest {
    async fn request(
        &self,
        url: &reqwest::Url,
        max_bytes: usize,
        sink: Option<&Sink>,
    ) -> Result<super::common::TimedBody> {
        pace_rest().await;
        fetch_guarded(self.client.get(url.clone()), cooldown(), max_bytes, sink).await
    }
}

pub struct Bybit {
    rest: Arc<Rest>,
    tickers: Tickers,
    spot: Catalog,
    linear: Catalog,
    next_connection: Arc<Mutex<std::time::Instant>>,
    liquidations: shared::Pool,
}

impl shared::Protocol for Bybit {
    const URL: &'static str = "wss://stream.bybit.com/v5/public/linear";
    const SPACING: Duration = Duration::from_millis(650);
    const PING: &'static str = r#"{"op":"ping"}"#;

    fn command(topic: &str, subscribe: bool, id: Option<&str>) -> String {
        let op = if subscribe {
            "subscribe"
        } else {
            "unsubscribe"
        };
        let mut command = json!({"op":op,"args":[topic]});
        if let Some(id) = id {
            command["req_id"] = json!(id);
        }
        command.to_string()
    }

    fn frame<'a>(text: &'a str, _: &'a mut String) -> Result<shared::Frame<'a>> {
        serde_json::from_str::<Frame<serde::de::IgnoredAny>>(text)?.classify()
    }
}

impl Bybit {
    pub fn new() -> Result<Self> {
        Ok(Self {
            rest: Arc::new(Rest {
                client: http_client()?,
            }),
            tickers: Tickers::default(),
            spot: Catalog::default(),
            linear: Catalog::default(),
            next_connection: Arc::new(Mutex::new(std::time::Instant::now())),
            liquidations: shared::Pool::default(),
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
            let body = catalog_page(&self.rest.client, cooldown(), url.as_str(), pace_rest).await?;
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
            Feed::Kline,
        ]
    }

    async fn kline_symbol(&self, config: &Subscription) -> Result<String> {
        self.wire_symbol(config).await
    }

    async fn reserve_kline(&self, _bars: u64) {
        pace_rest().await;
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
        let (body, _, received_ms) = self.rest.request(&url, limit * 1024, None).await?;
        tokio::task::spawn_blocking(move || recent_trades(&body, market, &wire, limit, received_ms))
            .await?
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        ensure!(
            self.supports(config.market, config.feed),
            "Unsupported Bybit market or feed"
        );
        let wire = self.wire_symbol(config).await?;
        let depth = match config.feed {
            Feed::OrderBookL2 => config.depth.unwrap_or(50),
            Feed::BookTicker => 1,
            _ => 0,
        };
        let topic = match config.feed {
            Feed::Trades => format!("publicTrade.{wire}"),
            Feed::Liquidations => {
                let topic = format!("allLiquidation.{wire}");
                let mut reader = self
                    .liquidations
                    .listen::<Self>(topic.clone(), self.next_connection.clone())?;
                reader.track(sink);
                loop {
                    let (payload, received, received_ms) = reader.receive(sink).await?;
                    let frame: Frame = serde_json::from_slice(&payload)?;
                    let kind = frame.kind;
                    let (event_ms, data) = frame.payload(&topic)?;
                    for fill in data.fills(kind)? {
                        let row = fill.into_liquidation(&wire, event_ms, received_ms)?;
                        sink.observe(row, received).await?;
                    }
                }
            }
            Feed::OrderBookL2 | Feed::BookTicker => format!("orderbook.{depth}.{wire}"),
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
        let mut last_update = None;
        let deadline = sleep(RESPONSE_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            let (text, received, received_ms) = tokio::select! {
                biased;
                _ = &mut deadline, if !subscribed || pending_ping || (depth > 0 && last_update.is_none()) => {
                    bail!("Bybit {} timed out", if pending_ping {"heartbeat"} else {"subscription or initial snapshot"});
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
            match frame.classify()? {
                shared::Frame::Reply(reply) => {
                    if let Some(reason) = reply.rejection {
                        bail!("Bybit rejected subscription: {reason}");
                    }
                    ensure!(reply.subscribe, "Unexpected Bybit unsubscribe reply");
                    subscribed = true;
                    sink.connected();
                    continue;
                }
                shared::Frame::Pong => {
                    pending_ping = false;
                    continue;
                }
                shared::Frame::InvalidData(_, reason) => bail!(reason),
                shared::Frame::Data(..) => (),
            }
            let (kind, cts) = (frame.kind, frame.cts);
            let (event_ms, data) = frame.payload(&topic)?;
            if depth > 0 {
                let book = data.depth()?;
                ensure!(book.s == wire, "Unexpected Bybit order book symbol");
                let snapshot = book.check(kind, last_update, depth)?;
                last_update = Some(book.u);
                let matching = cts.filter(|&ms| ms != 0).map(epoch_ms).transpose()?;
                let row = Observation {
                    id: TradeId::Numeric(book.u),
                    source_ms: Some(matching.unwrap_or(event_ms)),
                    event_ms: matching.map(|_| event_ms),
                    received_ms,
                    data: MarketData::OrderBook {
                        bids: book.b,
                        asks: book.a,
                        quantity_unit: "base".into(),
                    },
                };
                if config.feed == Feed::BookTicker {
                    sink.observe(row, received).await?;
                } else {
                    sink.l2(snapshot, row, None, received).await?;
                }
                continue;
            }
            let fills = data.fills(kind)?;
            let count = fills.len();
            for (index, fill) in fills.into_iter().enumerate() {
                let trade = fill.into_trade(&wire, Some(event_ms), received_ms)?;
                sink.push_fill(trade, received, Some((index + 1, count)))
                    .await?;
            }
            sink.trade_batch(received, count);
        }
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Withholds a real Bybit order book delta from a second cursor"]
async fn live_bybit_l2_continuity() -> Result<()> {
    let mut socket = Bybit::new()?.connect(Market::Futures).await?;
    socket
        .send(json!({"op":"subscribe","args":["orderbook.50.BTCUSDT"]}).to_string())
        .await?;
    let deadline = Instant::now() + Duration::from_secs(12);
    let (mut current, mut behind) = (None, None);
    loop {
        let (text, _, _) = tokio::time::timeout_at(deadline, socket.receive()).await??;
        let frame: Frame = serde_json::from_str(&text)?;
        if frame.op.is_some() {
            continue;
        }
        let book = frame.data.context("Missing depth")?.depth()?;
        let snapshot = book.check(frame.kind, current, 50)?;
        if snapshot {
            behind = Some(book.u);
        } else if behind != current {
            let error = book.check(frame.kind, behind, 50).unwrap_err();
            assert!(matches!(error.downcast_ref(), Some(BookFault::Sequence)));
            return Ok(());
        }
        current = Some(book.u);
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
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let start = crate::model::now_ms();
        let rows = venue.history(&config, None).await?;
        let end = crate::model::now_ms();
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
