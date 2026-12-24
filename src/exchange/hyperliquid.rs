//! Hyperliquid mainnet. Keep wire names (including case and spot indices)
//! separate from normalized pairs. The exchange uses token and market indices
//! in different namespaces, so spotMeta.universe must be joined to tokens.
mod depth;

use super::common::{
    Catalog, Cooldown, MAX_CATALOG, Socket, check_trade_amount, deserialize_ms, fetch_guarded,
    http_client, pace,
};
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
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    sync::Mutex,
    time::{Instant, timeout, timeout_at},
};

const INFO: &str = "https://api.hyperliquid.xyz/info";
const SOCKET: &str = "wss://api.hyperliquid.xyz/ws";

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_IDLE: Duration = Duration::from_secs(30);
// Reserve a full response's weight before sending. recentTrades normally
// contains ten rows and offers neither a cursor nor a configurable limit.
const HISTORY_LIMIT: usize = 100;

pub(super) fn cooldown() -> &'static Cooldown {
    static INFO_COOLDOWN: std::sync::LazyLock<Cooldown> =
        std::sync::LazyLock::new(|| Cooldown::named("hyperliquid"));
    &INFO_COOLDOWN
}

pub struct Hyperliquid {
    client: reqwest::Client,
    spot: Catalog,
    futures: Catalog,
    next_connect: Mutex<std::time::Instant>,
    next_request: Mutex<std::time::Instant>,
}

impl Hyperliquid {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: http_client()?,
            spot: Catalog::default(),
            futures: Catalog::default(),
            next_connect: Mutex::new(std::time::Instant::now()),
            next_request: Mutex::new(std::time::Instant::now()),
        })
    }

    async fn reserve(&self, weight: u64) {
        // All info queries share a 1,200 weight/minute IP limit. Pace at
        // 1,000/minute so concurrent reconnects cannot exhaust it.
        pace(&self.next_request, Duration::from_millis(weight * 60)).await;
    }

    async fn fetch(&self, market: Market) -> Result<BTreeMap<String, String>> {
        let kind = match market {
            Market::Spot => "spotMeta",
            Market::Futures => "meta",
        };
        self.reserve(20).await;
        let (body, _, _) = fetch_guarded(
            self.client.post(INFO).json(&json!({"type":kind})),
            cooldown(),
            MAX_CATALOG,
            None,
        )
        .await?;
        tokio::task::spawn_blocking(move || instruments(&body, market)).await?
    }

    async fn catalog(&self, market: Market) -> Result<Arc<BTreeMap<String, String>>> {
        let catalog = match market {
            Market::Spot => &self.spot,
            Market::Futures => &self.futures,
        };
        catalog.load(self.fetch(market)).await
    }

    async fn coin(&self, config: &Subscription) -> Result<String> {
        self.catalog(config.market)
            .await?
            .get(&config.symbol)
            .cloned()
            .context("Hyperliquid market no longer available")
    }

    async fn sample_book(&self, coin: &str, depth: u16, sink: &mut Sink) -> Result<()> {
        let mut connected = false;
        loop {
            self.reserve(2).await;
            let next = Instant::now() + Duration::from_secs(1);
            let (body, received, received_ms) = fetch_guarded(
                self.client
                    .post(INFO)
                    .json(&json!({"type":"l2Book","coin":coin})),
                cooldown(),
                64 << 10,
                Some(&*sink),
            )
            .await?;
            let book: Book<'_> =
                serde_json::from_slice(&body).context("Invalid Hyperliquid order book")?;
            ensure!(
                book.coin == coin,
                "Unexpected Hyperliquid order book instrument"
            );
            if !connected {
                sink.connected();
                connected = true;
            }
            sink.observe(
                Observation {
                    id: TradeId::Absent,
                    source_ms: Some(book.time),
                    event_ms: None,
                    received_ms,
                    data: book.data(depth),
                },
                received,
            )
            .await?;
            tokio::time::sleep_until(next).await;
        }
    }

    async fn connect(&self, coin: &str, channel: &str) -> Result<(Socket, u64)> {
        // Rate limit: 30 new WS connections per minute per IP.
        pace(&self.next_connect, Duration::from_millis(2100)).await;
        let mut socket = Socket::connect(SOCKET).await?;
        let key = if channel == "l2" { "c" } else { "coin" };
        let subscribe = json!({"method":"subscribe","subscription":{"type":channel,(key):coin}});
        let subscribed_ms = now_ms();
        socket.send(subscribe.to_string()).await?;
        Ok((socket, subscribed_ms))
    }
}

#[derive(Deserialize)]
struct Token {
    index: u32,
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Instrument {
    name: String,
    #[serde(default)]
    is_delisted: bool,
    index: Option<u32>,
    tokens: Option<[u32; 2]>,
}

#[derive(Deserialize)]
struct Meta {
    #[serde(default)]
    tokens: Vec<Token>,
    universe: Vec<Instrument>,
}

fn instruments(body: &[u8], market: Market) -> Result<BTreeMap<String, String>> {
    let meta: Meta = serde_json::from_slice(body).context("Invalid Hyperliquid metadata")?;
    let mut tokens = BTreeMap::new();
    for token in meta.tokens {
        ensure!(
            tokens.insert(token.index, token.name).is_none(),
            "Ambiguous Hyperliquid token index"
        );
    }
    let mut pairs = BTreeMap::new();
    for item in meta.universe {
        if item.is_delisted {
            continue;
        }
        let (pair, coin) = match market {
            Market::Futures => {
                // The default perp DEX names assets BTC, kPEPE, etc. USD is the
                // public contract label, not a claim about margin collateral.
                (format!("{}USD", item.name), item.name)
            }
            Market::Spot => {
                let [base, quote] = item.tokens.context("Missing spot token indices")?;
                let (Some(base), Some(quote)) = (tokens.get(&base), tokens.get(&quote)) else {
                    continue;
                };
                let coin = if item.name == "PURR/USDC" {
                    item.name
                } else {
                    format!(
                        "@{}",
                        item.index.context("Missing Hyperliquid market index")?
                    )
                };
                (format!("{base}{quote}"), coin)
            }
        };
        let Ok(symbol) = normalize_symbol(&pair) else {
            continue;
        };
        // Never pick an arbitrary market if removing separators or folding
        // case collapses more than one native instrument onto a single pair.
        pairs
            .entry(symbol)
            .and_modify(|slot| *slot = None)
            .or_insert(Some(coin));
    }
    let pairs: BTreeMap<_, _> = pairs
        .into_iter()
        .filter_map(|(symbol, coin)| Some((symbol, coin?)))
        .collect();
    ensure!(!pairs.is_empty(), "No supported Hyperliquid pairs found");
    Ok(pairs)
}

#[derive(Deserialize)]
struct Ack {
    method: String,
    subscription: Channel,
}

#[derive(Deserialize)]
struct Channel {
    #[serde(rename = "type")]
    kind: String,
    #[serde(alias = "c")]
    coin: String,
}

#[derive(Deserialize)]
struct Fill<'a> {
    coin: &'a str,
    side: &'a str,
    px: String,
    sz: String,
    #[serde(deserialize_with = "deserialize_ms")]
    time: u64,
    tid: u64,
}

#[derive(Deserialize)]
struct Level<'a> {
    px: &'a str,
    sz: &'a str,
}

#[derive(Deserialize)]
struct Bbo<'a> {
    coin: &'a str,
    #[serde(deserialize_with = "deserialize_ms")]
    time: u64,
    #[serde(borrow)]
    bbo: [Option<Level<'a>>; 2],
}

impl Bbo<'_> {
    fn quote(self, coin: &str) -> Result<Option<MarketData>> {
        ensure!(self.coin == coin, "Unexpected Hyperliquid BBO instrument");
        let [Some(bid), Some(ask)] = self.bbo else {
            // An empty side has no best price. Never reuse an older quote.
            return Ok(None);
        };
        Ok(Some(MarketData::BookTicker {
            best_bid: bid.px.into(),
            best_bid_qty: bid.sz.into(),
            best_ask: ask.px.into(),
            best_ask_qty: ask.sz.into(),
            quantity_unit: "base".into(),
        }))
    }
}

#[derive(Deserialize)]
struct Book<'a> {
    coin: &'a str,
    #[serde(deserialize_with = "deserialize_ms")]
    time: u64,
    #[serde(borrow)]
    levels: [Vec<Level<'a>>; 2],
}

impl Book<'_> {
    fn data(self, depth: u16) -> MarketData {
        // l2Book is a full snapshot. Do not carry levels over from earlier
        // updates or pad a thin side with synthetic quotes.
        let [bids, asks] = self.levels.map(|side| {
            side.into_iter()
                .take(usize::from(depth))
                .map(|level| [level.px.to_owned(), level.sz.to_owned()])
                .collect()
        });
        MarketData::OrderBook {
            bids,
            asks,
            quantity_unit: "base".into(),
        }
    }
}

#[derive(Deserialize)]
struct Asset<'a> {
    coin: &'a str,
    #[serde(borrow)]
    ctx: PerpContext<'a>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PerpContext<'a> {
    open_interest: &'a str,
    mark_px: &'a str,
    oracle_px: &'a str,
    funding: &'a str,
}

impl PerpContext<'_> {
    fn data(self, feed: Feed) -> Result<MarketData> {
        Ok(match feed {
            Feed::OpenInterest => MarketData::OpenInterest {
                open_interest: self.open_interest.into(),
                quantity_unit: "base".into(),
            },
            Feed::MarkPrice => MarketData::MarkPrice {
                mark_price: self.mark_px.into(),
                index_price: Some(self.oracle_px.into()),
                funding_rate: Some(self.funding.into()),
                next_funding_ms: None,
            },
            _ => bail!("Unexpected Hyperliquid asset context"),
        })
    }
}

#[derive(Deserialize)]
#[serde(tag = "channel", content = "data", rename_all = "camelCase")]
enum Frame<'a> {
    SubscriptionResponse(Ack),
    Trades(#[serde(borrow)] Vec<Fill<'a>>),
    Bbo(#[serde(borrow)] Bbo<'a>),
    L2(#[serde(borrow)] depth::Update<'a>),
    ActiveAssetCtx(#[serde(borrow)] Asset<'a>),
    Pong,
    Error(serde::de::IgnoredAny),
}

impl Fill<'_> {
    fn trade(self, coin: &str, received_ms: u64, recovered: bool) -> Result<Trade> {
        ensure!(self.coin == coin, "Unexpected Hyperliquid instrument");
        let buyer_maker = match self.side {
            "A" => true,
            "B" => false,
            _ => bail!("Unexpected Hyperliquid trade side"),
        };
        check_trade_amount(&self.px)?;
        check_trade_amount(&self.sz)?;
        // The exchange defines tid as a hash, unique only in combination
        // with the coin and block timestamp. Never infer a sequence from it.
        Ok(Trade {
            recovered,
            id: TradeId::Numeric(self.tid),
            price: self.px,
            quantity: self.sz,
            buyer_maker,
            trade_ms: self.time,
            event_ms: None,
            received_ms,
            trade_count: None,
            quantity_unit: None,
            quote_quantity: None,
            is_rpi_trade: None,
            first_id: None,
            last_id: None,
        })
    }
}

impl Ack {
    fn validate(&self, coin: &str, channel: &str) -> Result<()> {
        ensure!(
            self.method == "subscribe"
                && self.subscription.kind == channel
                && self.subscription.coin == coin,
            "Unexpected Hyperliquid subscription acknowledgement"
        );
        Ok(())
    }
}

#[async_trait::async_trait]
impl Exchange for Hyperliquid {
    fn polls(&self, _market: Market, feed: Feed) -> bool {
        feed == Feed::OrderBook
    }

    fn feeds(&self) -> &'static [Feed] {
        &[
            Feed::Trades,
            Feed::OrderBook,
            Feed::OpenInterest,
            Feed::MarkPrice,
            Feed::Kline,
        ]
    }

    fn exchange_limit(&self) -> Option<usize> {
        Some(10)
    }

    async fn reserve_kline(&self, bars: u64) {
        self.reserve(20 + bars.div_ceil(60)).await;
    }

    async fn kline_symbol(&self, config: &Subscription) -> Result<String> {
        self.coin(config).await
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
            "Hyperliquid supports recent trades only"
        );
        let coin = self.coin(config).await?;
        self.reserve(20 + HISTORY_LIMIT.div_ceil(20) as u64).await;
        let (body, _, received_ms) = fetch_guarded(
            self.client
                .post(INFO)
                .json(&json!({"type":"recentTrades","coin":coin})),
            cooldown(),
            64 << 10,
            None,
        )
        .await?;
        let mut fills: Vec<Fill<'_>> =
            serde_json::from_slice(&body).context("Invalid Hyperliquid trade history")?;
        ensure!(
            fills.len() <= HISTORY_LIMIT,
            "Oversized Hyperliquid trade history"
        );
        // Preserve native order in each block. The hash is not a sequence.
        fills.sort_by_key(|fill| std::cmp::Reverse(fill.time));
        fills
            .into_iter()
            .map(|fill| fill.trade(&coin, received_ms, true))
            .collect()
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        let coin = self.coin(config).await?;
        let channel = match (config.market, config.feed) {
            (_, Feed::Trades) => "trades",
            (_, Feed::BookTicker) => "bbo",
            (_, Feed::OrderBookL2) => "l2",
            (_, Feed::OrderBook) => {
                return self
                    .sample_book(&coin, config.depth.unwrap_or(5), sink)
                    .await;
            }
            (Market::Futures, Feed::OpenInterest | Feed::MarkPrice) => "activeAssetCtx",
            _ => bail!("Unsupported Hyperliquid market and feed"),
        };
        let (mut socket, subscribed_ms) = self.connect(&coin, channel).await?;
        let ack_deadline = Instant::now() + RESPONSE_TIMEOUT;
        let mut acknowledged = false;
        let mut initial_trades = true;
        let mut book = depth::Depth::default();
        loop {
            let (text, received, received_ms) =
                if !acknowledged || (config.feed == Feed::OrderBookL2 && !book.seeded()) {
                    timeout_at(ack_deadline, socket.receive())
                        .await
                        .context("Hyperliquid subscription or initial snapshot timed out")??
                } else {
                    match timeout(MAX_IDLE, socket.receive()).await {
                        Ok(update) => update?,
                        Err(_) => {
                            // A quiet market can go minutes without a trade.
                            // The venue closes sessions after 60 s of silence.
                            socket.send(r#"{"method":"ping"}"#).await?;
                            timeout(RESPONSE_TIMEOUT, socket.receive())
                                .await
                                .context("Hyperliquid heartbeat timed out")??
                        }
                    }
                };
            let frame: Frame<'_> =
                serde_json::from_slice(text.as_bytes()).context("Invalid Hyperliquid frame")?;
            let (source_ms, data) = match frame {
                Frame::SubscriptionResponse(ack) => {
                    ack.validate(&coin, channel)?;
                    acknowledged = true;
                    if config.feed != Feed::OrderBookL2 {
                        sink.connected();
                    }
                    continue;
                }
                Frame::Pong => continue,
                Frame::Error(_) => bail!("Hyperliquid rejected the subscription"),
                Frame::Bbo(bbo) => {
                    ensure!(
                        acknowledged && config.feed == Feed::BookTicker,
                        "Unexpected Hyperliquid BBO update"
                    );
                    let time = bbo.time;
                    let Some(quote) = bbo.quote(&coin)? else {
                        continue;
                    };
                    (Some(time), quote)
                }
                Frame::L2(update) => {
                    ensure!(
                        acknowledged && config.feed == Feed::OrderBookL2,
                        "Unexpected Hyperliquid L2 update"
                    );
                    let Some((snapshot, row)) =
                        book.apply(update, &coin, received_ms, |bid, index| {
                            sink.book_price(bid, index)
                        })?
                    else {
                        continue;
                    };
                    sink.l2(snapshot, row, None, received).await?;
                    if snapshot {
                        sink.connected();
                    }
                    continue;
                }
                Frame::Trades(mut fills) => {
                    ensure!(
                        acknowledged && config.feed == Feed::Trades,
                        "Unexpected Hyperliquid trade update"
                    );
                    // Keep exchange order for fills in the same block.
                    if !fills.is_sorted_by_key(|f| f.time) {
                        fills.sort_by_key(|f| f.time);
                    }
                    if initial_trades {
                        initial_trades = false;
                        // The initial batch can cover a longer interval than
                        // REST. Hand pre-subscription fills to recovery, newest
                        // first, without counting them in live latency.
                        let replay = fills.partition_point(|fill| fill.time < subscribed_ms);
                        if replay > 0 {
                            let rows = fills
                                .drain(..replay)
                                .rev()
                                .map(|fill| fill.trade(&coin, received_ms, true))
                                .collect::<Result<Vec<_>>>()?;
                            sink.replay(rows).await?;
                        }
                    }
                    for fill in fills {
                        sink.push(fill.trade(&coin, received_ms, false)?, received)
                            .await?;
                    }
                    continue;
                }
                Frame::ActiveAssetCtx(asset) => {
                    ensure!(
                        acknowledged && asset.coin == coin,
                        "Unexpected Hyperliquid asset"
                    );
                    // activeAssetCtx has no exchange timestamp or update ID.
                    (None, asset.ctx.data(config.feed)?)
                }
            };
            sink.observe(
                Observation {
                    id: TradeId::Absent,
                    source_ms,
                    event_ms: None,
                    received_ms,
                    data,
                },
                received,
            )
            .await?;
        }
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Checks live Hyperliquid quotes and rejects replayed L2 diffs on both markets"]
async fn live_hyperliquid_books() -> Result<()> {
    use crate::engine::BookFault;
    let venue = Hyperliquid::new()?;
    for coin in ["BTC", "@107"] {
        let (mut socket, _) = venue.connect(coin, "l2").await?;
        socket
            .send(
                json!({
                    "method": "subscribe", "subscription": {"type":"bbo", "coin":coin}
                })
                .to_string(),
            )
            .await?;
        let mut book = depth::Depth::default();
        let mut seed = None;
        let (mut quote, mut diff) = (false, false);
        let deadline = Instant::now() + Duration::from_secs(40);
        while !quote || !diff {
            let (text, _, received_ms) = timeout_at(deadline, socket.receive()).await??;
            match serde_json::from_str::<Frame>(&text)? {
                Frame::SubscriptionResponse(ack) => ack.validate(coin, &ack.subscription.kind)?,
                Frame::Bbo(bbo) => {
                    if let Some(data) = bbo.quote(coin)? {
                        assert!(matches!(data, MarketData::BookTicker { .. }));
                        quote = true;
                    }
                }
                Frame::L2(update) if !diff => {
                    let prior = |bid: bool, index: usize| {
                        let MarketData::OrderBook { bids, asks, .. } = seed.as_ref()? else {
                            return None;
                        };
                        (if bid { bids } else { asks })
                            .get(index)
                            .map(|row| row[0].as_str())
                    };
                    let Some((snapshot, row)) = book.apply(update, coin, received_ms, prior)?
                    else {
                        continue;
                    };
                    row.validate(Feed::OrderBook)?;
                    if snapshot {
                        seed = Some(row.data);
                        continue;
                    }
                    let Frame::L2(replay) = serde_json::from_str(&text)? else {
                        unreachable!()
                    };
                    let error = book
                        .apply(replay, coin, received_ms, prior)
                        .err()
                        .context("Replayed diff accepted")?;
                    assert!(matches!(error.downcast_ref(), Some(BookFault::Sequence)));
                    diff = true;
                }
                Frame::L2(_) | Frame::Pong => {}
                _ => bail!("Unexpected Hyperliquid book frame"),
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Uses the live Hyperliquid spot and perpetual public trade history"]
async fn live_hyperliquid_history() -> Result<()> {
    let venue = Hyperliquid::new()?;
    for (market, symbol) in [(Market::Spot, "HYPEUSDC"), (Market::Futures, "BTCUSD")] {
        let config = Subscription {
            exchange: "hyperliquid".into(),
            market,
            symbol: symbol.into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let start = now_ms();
        let rows = venue.history(&config, None).await?;
        let end = now_ms();
        assert!((1..=HISTORY_LIMIT).contains(&rows.len()));
        assert!(rows.is_sorted_by_key(|row| std::cmp::Reverse(row.trade_ms)));
        let mut ids = std::collections::HashSet::new();
        for row in &rows {
            assert!(row.id.number().is_some() && ids.insert(row.key()));
            assert!(row.recovered && row.event_ms.is_none() && row.trade_ms > 0);
            assert!((start..=end).contains(&row.received_ms));
        }
        assert!(venue.history(&config, Some(&rows[0].id)).await.is_err());
    }
    Ok(())
}
