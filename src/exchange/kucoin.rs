//! KuCoin uses public UTA books and Classic feeds. Only Classic connections
//! require server discovery via a public bullet token.
mod depth;
use super::common::{
    Catalog, Client, Cooldown, Instruments, Pairs, RestThrottle, Socket, check_trade_amount,
    decimal, deserialize_ms, epoch_ms, pace,
};
use crate::{
    engine::Sink,
    model::{
        Exchange, Feed, HistoryMode, Market, MarketData, Observation, Subscription, Trade, TradeId,
    },
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use std::{
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};
use tokio::{
    sync::Mutex,
    time::{Instant as Clock, sleep, timeout},
};

const SPOT: &str = "https://api.kucoin.com/api";
const FUTURES: &str = "https://api-futures.kucoin.com/api";
const HANDSHAKE: Duration = Duration::from_secs(10);

// Share the existing conservative REST budget across both markets, including
// adapter discovery, public WebSocket tokens, Live polls and History pages.
const REST_SPACING: Duration = Duration::from_millis(200);
static NEXT_REQUEST: LazyLock<Mutex<Instant>> = LazyLock::new(|| Mutex::new(Instant::now()));
static COOLDOWN: LazyLock<Arc<Cooldown>> = LazyLock::new(|| Arc::new(Cooldown::named("kucoin")));

pub(super) fn cooldown() -> &'static Cooldown {
    &COOLDOWN
}

pub(super) async fn pace_rest() {
    pace(&NEXT_REQUEST, REST_SPACING).await;
}

pub(super) fn check_quota(code: &str) -> Result<()> {
    if matches!(code, "429000" | "429") {
        return Err(RestThrottle(cooldown().extend(Duration::from_secs(60))).into());
    }
    Ok(())
}

fn base(market: Market) -> &'static str {
    match market {
        Market::Spot => SPOT,
        Market::Futures => FUTURES,
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    code: String,
    data: Option<T>,
}

fn decode<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T> {
    let response: Envelope<T> = serde_json::from_slice(body).context("Invalid KuCoin response")?;
    check_quota(&response.code)?;
    ensure!(
        response.code == "200000",
        "KuCoin request failed ({})",
        response.code
    );
    response.data.context("Missing KuCoin market data")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Instrument {
    symbol: String,
    base_currency: String,
    quote_currency: String,
    enable_trading: Option<bool>,
    status: Option<String>,
    settle_currency: Option<String>,
    is_inverse: Option<bool>,
    expire_date: Option<u64>,
    #[serde(rename = "type")]
    kind: Option<String>,
}

fn instruments(body: &[u8], market: Market) -> Result<Instruments> {
    let mut pairs = Pairs::default();
    for item in decode::<Vec<Instrument>>(body)? {
        let active = match market {
            Market::Spot => item.enable_trading == Some(true),
            Market::Futures => {
                item.status.as_deref() == Some("Open")
                    && item.kind.as_deref() == Some("FFWCSX")
                    && item.expire_date.is_none()
                    && item.is_inverse == Some(false)
                    && item.quote_currency == "USDT"
                    && item.settle_currency.as_deref() == Some("USDT")
            }
        };
        if active {
            let base = match (market, item.base_currency.as_str()) {
                (Market::Futures, "XBT") => "BTC",
                (_, base) => base,
            };
            pairs.add(base, &item.quote_currency, &item.symbol);
        }
    }
    Ok(pairs.finish())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Bullet {
    token: String,
    instance_servers: Vec<Server>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Server {
    endpoint: String,
    ping_interval: u64,
    ping_timeout: u64,
}

#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    topic: Option<&'a str>,
    subject: Option<&'a str>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fill<'a> {
    symbol: Option<&'a str>,
    trade_id: String,
    price: String,
    side: &'a str,
    #[serde(borrow)]
    size: &'a RawValue,
    #[serde(alias = "ts", borrow)]
    time: &'a RawValue,
}

impl Fill<'_> {
    fn trade(self, market: Market, received_ms: u64, recovered: bool) -> Result<Trade> {
        ensure!(
            !self.trade_id.is_empty() && self.trade_id.len() <= 128,
            "Invalid KuCoin trade ID"
        );
        let buyer_maker = match self.side {
            "sell" => true,
            "buy" => false,
            _ => bail!("Invalid KuCoin trade side"),
        };
        // Spot sends quoted nanoseconds. Futures and REST use JSON integers.
        let trade_ms = epoch_ms(self.time.get().trim_matches('"').parse()?)?;
        check_trade_amount(&self.price)?;
        let quantity = decimal(self.size.get())?;
        check_trade_amount(&quantity)?;
        Ok(Trade {
            id: TradeId::Text(self.trade_id),
            price: self.price,
            quantity,
            quantity_unit: (market == Market::Futures).then(|| "contracts".into()),
            buyer_maker,
            trade_ms,
            received_ms,
            event_ms: None,
            recovered,
            trade_count: None,
            quote_quantity: None,
            is_rpi_trade: None,
            first_id: None,
            last_id: None,
        })
    }
}

#[derive(Deserialize)]
struct Book<'a> {
    #[serde(borrow)]
    bids: Vec<(String, &'a RawValue)>,
    #[serde(borrow)]
    asks: Vec<(String, &'a RawValue)>,
    sequence: Option<u64>,
    #[serde(deserialize_with = "deserialize_ms")]
    timestamp: u64,
}

impl Book<'_> {
    fn snapshot(self, cfg: &Subscription, received_ms: u64) -> Result<Observation> {
        let levels = |rows: Vec<(String, &RawValue)>| -> Result<Vec<[String; 2]>> {
            ensure!(
                rows.len() <= usize::from(cfg.depth.unwrap_or(5)),
                "Unexpected KuCoin book depth"
            );
            rows.into_iter()
                .map(|(p, q)| Ok([p, decimal(q.get())?]))
                .collect()
        };
        Ok(Observation {
            id: self
                .sequence
                .map_or(TradeId::Absent, |id| TradeId::Text(id.to_string())),
            source_ms: Some(self.timestamp),
            received_ms,
            event_ms: None,
            data: MarketData::OrderBook {
                bids: levels(self.bids)?,
                asks: levels(self.asks)?,
                quantity_unit: match cfg.market {
                    Market::Spot => "base",
                    Market::Futures => "contracts",
                }
                .into(),
            },
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Mark<'a> {
    #[serde(borrow)]
    mark_price: &'a RawValue,
    #[serde(borrow)]
    index_price: &'a RawValue,
    #[serde(deserialize_with = "deserialize_ms")]
    timestamp: u64,
}

impl Mark<'_> {
    fn snapshot(self, received_ms: u64) -> Result<Observation> {
        Ok(Observation {
            id: TradeId::Absent,
            source_ms: Some(self.timestamp),
            received_ms,
            event_ms: None,
            data: MarketData::MarkPrice {
                mark_price: decimal(self.mark_price.get())?,
                index_price: Some(decimal(self.index_price.get())?),
                funding_rate: None,
                next_funding_ms: None,
            },
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Interest {
    symbol: String,
    open_interest: String,
    #[serde(deserialize_with = "deserialize_ms")]
    ts: u64,
}

pub struct Kucoin {
    client: Client,
    spot: Catalog,
    futures: Catalog,
    next_connection: Mutex<Instant>,
}

impl Kucoin {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: Client::with_cooldown(Arc::clone(&COOLDOWN))?,
            spot: Catalog::default(),
            futures: Catalog::default(),
            next_connection: Mutex::new(Instant::now()),
        })
    }

    async fn fetch(&self, market: Market) -> Result<Instruments> {
        let path = match market {
            Market::Spot => "v2/symbols",
            Market::Futures => "v1/contracts/active",
        };
        let url = format!("{}/{path}", base(market));
        let body = self
            .client
            .get_catalog(&url, &NEXT_REQUEST, REST_SPACING)
            .await?;
        tokio::task::spawn_blocking(move || instruments(&body, market)).await?
    }

    async fn catalog(&self, market: Market) -> Result<Arc<Instruments>> {
        let catalog = match market {
            Market::Spot => &self.spot,
            Market::Futures => &self.futures,
        };
        catalog.load(self.fetch(market)).await
    }

    async fn wire(&self, cfg: &Subscription) -> Result<String> {
        self.catalog(cfg.market)
            .await?
            .get(&cfg.symbol)
            .cloned()
            .context("KuCoin instrument unavailable")
    }

    async fn socket(&self, market: Market) -> Result<(Socket, Duration, Duration)> {
        pace(&self.next_connection, Duration::from_millis(500)).await;
        pace_rest().await;
        let body = self
            .client
            .post(
                &format!("{}/v1/bullet-public", base(market)),
                json!({}),
                64 << 10,
            )
            .await?;
        let bullet: Bullet = decode(&body)?;
        let endpoint = match market {
            Market::Spot => "wss://ws-api-spot.kucoin.com/",
            Market::Futures => "wss://ws-api-futures.kucoin.com/",
        };
        let server = bullet
            .instance_servers
            .into_iter()
            .find(|s| s.endpoint.trim_end_matches('/') == endpoint.trim_end_matches('/'))
            .context("KuCoin did not offer a trusted WebSocket endpoint")?;
        ensure!(
            !bullet.token.is_empty()
                && (2000..=120000).contains(&server.ping_interval)
                && (1000..=60000).contains(&server.ping_timeout),
            "Invalid KuCoin session"
        );
        let mut url = reqwest::Url::parse(endpoint)?;
        url.query_pairs_mut()
            .append_pair("token", &bullet.token)
            .append_pair("connectId", &rand::random::<u64>().to_string());
        // A connection error may contain its URL and the ephemeral token.
        let mut socket = Socket::connect(url.as_str())
            .await
            .map_err(|_| anyhow::anyhow!("Cannot connect to KuCoin WebSocket"))?;
        let (hello, _, _) = timeout(HANDSHAKE, socket.receive())
            .await
            .context("KuCoin welcome timed out")??;
        ensure!(
            serde_json::from_str::<Frame>(&hello)?.kind == "welcome",
            "KuCoin session rejected"
        );
        Ok((
            socket,
            Duration::from_millis(server.ping_interval * 3 / 4),
            Duration::from_millis(server.ping_timeout),
        ))
    }

    async fn interest(&self, wire: &str, sink: &mut Sink) -> Result<()> {
        let url = format!("{SPOT}/ua/v1/market/open-interest?symbol={wire}");
        loop {
            pace_rest().await;
            let (body, received, received_ms) = self.client.sample(&url, sink).await?;
            let [row] = decode::<[Interest; 1]>(&body)?;
            ensure!(row.symbol == wire, "Wrong KuCoin open interest symbol");
            sink.connected();
            sink.observe(
                Observation {
                    id: TradeId::Absent,
                    source_ms: Some(row.ts),
                    received_ms,
                    event_ms: None,
                    data: MarketData::OpenInterest {
                        open_interest: row.open_interest,
                        quantity_unit: "contracts".into(),
                    },
                },
                received,
            )
            .await?;
            sleep(Duration::from_secs(5)).await;
        }
    }
}

#[async_trait::async_trait]
impl Exchange for Kucoin {
    fn feeds(&self) -> &'static [Feed] {
        &[
            Feed::Trades,
            Feed::OrderBook,
            Feed::OpenInterest,
            Feed::MarkPrice,
            Feed::Kline,
        ]
    }

    fn polls(&self, _market: Market, feed: Feed) -> bool {
        feed == Feed::OpenInterest
    }

    fn stream_limit(&self, _market: Market, feed: Feed) -> Option<usize> {
        (feed == Feed::OpenInterest).then_some(16)
    }

    async fn kline_symbol(&self, config: &Subscription) -> Result<String> {
        self.wire(config).await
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

    async fn history(&self, cfg: &Subscription, before: Option<&TradeId>) -> Result<Vec<Trade>> {
        ensure!(
            cfg.feed == Feed::Trades && before.is_none(),
            "KuCoin supports recent trades only"
        );
        let wire = self.wire(cfg).await?;
        let path = match cfg.market {
            Market::Spot => "market/histories",
            Market::Futures => "trade/history",
        };
        pace_rest().await;
        let (body, _, received_ms) = self
            .client
            .get_timed(
                &format!("{}/v1/{path}?symbol={wire}", base(cfg.market)),
                256 << 10,
            )
            .await?;
        let mut fills = decode::<Vec<Fill>>(&body)?;
        ensure!(fills.len() <= 100, "Unexpected KuCoin history length");
        // Spot sends oldest first, futures newest first. Keep tie order
        // consistent with the corresponding WebSocket stream.
        if cfg.market == Market::Spot {
            fills.reverse();
        }
        let trades = fills
            .into_iter()
            .map(|f| f.trade(cfg.market, received_ms, true))
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            trades.is_sorted_by_key(|t| std::cmp::Reverse(t.trade_ms)),
            "Unexpected KuCoin history order"
        );
        Ok(trades)
    }

    async fn stream(&self, cfg: &Subscription, sink: &mut Sink) -> Result<()> {
        let wire = self.wire(cfg).await?;
        if matches!(cfg.feed, Feed::OrderBookL2 | Feed::BookTicker) {
            return self.stream_book(cfg, &wire, sink).await;
        }
        let prefix = match (cfg.market, cfg.feed) {
            (Market::Spot, Feed::Trades) => "/market/match",
            (Market::Spot, Feed::OrderBook) => "/spotMarket/level2Depth",
            (Market::Futures, Feed::Trades) => "/contractMarket/execution",
            (Market::Futures, Feed::OrderBook) => "/contractMarket/level2Depth",
            (Market::Futures, Feed::MarkPrice) => "/contract/instrument",
            (Market::Futures, Feed::OpenInterest) => return self.interest(&wire, sink).await,
            _ => bail!("Unsupported KuCoin market or feed"),
        };
        let topic = if cfg.feed == Feed::OrderBook {
            format!("{prefix}{}:{wire}", cfg.depth.unwrap_or(5))
        } else {
            format!("{prefix}:{wire}")
        };
        let (mut socket, interval, pong_timeout) = self.socket(cfg.market).await?;
        socket
            .send(json!({"id":"1", "type":"subscribe", "topic":topic, "response":true}).to_string())
            .await?;
        let mut subscribed = false;
        let mut waiting = false;
        let mut deadline = Clock::now() + HANDSHAKE;
        let mut ping_at = Clock::now() + interval;
        loop {
            let (text, received, received_ms) = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline), if !subscribed || waiting => {
                    bail!("KuCoin acknowledgement or heartbeat timed out");
                }
                _ = tokio::time::sleep_until(ping_at), if subscribed && !waiting => {
                    socket.send(r#"{"id":"2","type":"ping"}"#).await?;
                    deadline = Clock::now()+pong_timeout;
                    ping_at = Clock::now()+interval;
                    waiting = true;
                    continue;
                }
                message = socket.receive() => message?,
            };
            let frame: Frame = serde_json::from_str(&text)?;
            match frame.kind {
                "ack" => {
                    subscribed = true;
                    sink.connected();
                    continue;
                }
                "pong" => {
                    waiting = false;
                    continue;
                }
                "message" => ensure!(
                    frame.topic == Some(topic.as_str()),
                    "Unexpected KuCoin topic"
                ),
                _ => bail!("KuCoin subscription rejected or ended"),
            }
            let data = frame.data.context("Missing KuCoin data")?.get();
            match (cfg.feed, frame.subject) {
                (Feed::Trades, Some("trade.l3match" | "match")) => {
                    let fill: Fill = serde_json::from_str(data)?;
                    ensure!(
                        fill.symbol == Some(wire.as_str()),
                        "Unexpected KuCoin trade symbol"
                    );
                    sink.push(fill.trade(cfg.market, received_ms, false)?, received)
                        .await?;
                }
                (Feed::OrderBook, Some("level2")) => {
                    let book: Book = serde_json::from_str(data)?;
                    sink.observe(book.snapshot(cfg, received_ms)?, received)
                        .await?;
                }
                (Feed::MarkPrice, Some("mark.index.price")) => {
                    let mark: Mark = serde_json::from_str(data)?;
                    sink.observe(mark.snapshot(received_ms)?, received).await?;
                }
                (Feed::MarkPrice, Some("funding.rate")) => (),
                _ => bail!("Unexpected KuCoin message subject"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn candles_and_live_requests_wait_for_the_catalog_budget() -> Result<()> {
        let venue = Kucoin::new()?;
        let _held = NEXT_REQUEST.lock().await;
        let mut candle = std::pin::pin!(venue.reserve_kline(1));
        let mut live = std::pin::pin!(pace_rest());
        assert!(futures_util::poll!(&mut candle).is_pending());
        assert!(futures_util::poll!(&mut live).is_pending());
        Ok(())
    }
}
