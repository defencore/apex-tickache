//! MEXC Spot V3 uses binary protobuf messages. USDT perpetuals use JSON.
//! Both markets send JSON subscription acknowledgements and heartbeats.
mod depth;
mod futures;
mod spot;

use super::common::{
    Catalog, Client, Instruments, Pairs, Socket, check_trade_amount, decimal, epoch_ms, pace,
};
use super::ticker::{Channels, Output, SocketStream};
use crate::{
    engine::Sink,
    model::{
        Exchange, Feed, HistoryMode, Market, MarketData, Observation, Subscription, Trade, TradeId,
    },
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, Semaphore},
    time::{MissedTickBehavior, interval_at, sleep},
};
use tokio_tungstenite::tungstenite::Message;

const SPOT: &str = "https://api.mexc.com/api/v3/exchangeInfo";
const PERPS: &str = "https://api.mexc.com/api/v1/contract/detail";
const DEALS: &str = "https://api.mexc.com/api/v1/contract/deals";
const REST_SPACING: Duration = Duration::from_millis(150);

pub struct Mexc {
    client: Client,
    spot: Catalog,
    futures: Catalog,
    channels: Channels,
    next_rest: Mutex<Instant>,
    refill: Semaphore,
}

impl Mexc {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: Client::new("mexc")?,
            spot: Catalog::default(),
            futures: Catalog::default(),
            channels: Channels::default(),
            next_rest: Mutex::new(Instant::now()),
            refill: Semaphore::new(1),
        })
    }

    async fn get(&self, url: &str, max_bytes: usize) -> Result<(Vec<u8>, Instant, u64)> {
        pace(&self.next_rest, REST_SPACING).await;
        self.client.get_timed(url, max_bytes).await
    }

    async fn catalog(&self, market: Market) -> Result<Arc<Instruments>> {
        let (cache, url) = match market {
            Market::Spot => (&self.spot, SPOT),
            Market::Futures => (&self.futures, PERPS),
        };
        cache
            .load(async {
                // The contract catalog can exceed the short trade-history
                // timeout. Request gzip and allow one paced transport retry.
                let body = self
                    .client
                    .get_catalog(url, &self.next_rest, REST_SPACING)
                    .await?;
                tokio::task::spawn_blocking(move || match market {
                    Market::Spot => spot::pairs(&body),
                    Market::Futures => futures::pairs(&body),
                })
                .await?
            })
            .await
    }

    async fn instrument(&self, config: &Subscription) -> Result<String> {
        self.catalog(config.market)
            .await?
            .get(&config.symbol)
            .cloned()
            .context("MEXC instrument is no longer available")
    }
}

struct Print {
    id: String,
    price: String,
    quantity: String,
    side: i32,
    time: u64,
}

impl Print {
    fn trade(
        self,
        market: Market,
        received_ms: u64,
        event_ms: Option<u64>,
        recovered: bool,
    ) -> Result<Trade> {
        ensure!((1..=128).contains(&self.id.len()), "Invalid MEXC trade ID");
        ensure!(matches!(self.side, 1 | 2), "Unknown MEXC taker side");
        check_trade_amount(&self.price)?;
        check_trade_amount(&self.quantity)?;
        Ok(Trade {
            id: TradeId::Text(self.id),
            recovered,
            quantity_unit: (market == Market::Futures).then(|| "contracts".to_owned()),
            trade_count: None,
            price: self.price,
            quantity: self.quantity,
            quote_quantity: None,
            is_rpi_trade: None,
            buyer_maker: self.side == 2,
            trade_ms: epoch_ms(self.time)?,
            event_ms,
            received_ms,
            first_id: None,
            last_id: None,
        })
    }
}

#[async_trait::async_trait]
impl Exchange for Mexc {
    fn feeds(&self) -> &'static [Feed] {
        &[
            Feed::Trades,
            Feed::OrderBook,
            Feed::OpenInterest,
            Feed::MarkPrice,
            Feed::Kline,
        ]
    }

    async fn kline_symbol(&self, config: &Subscription) -> Result<String> {
        self.instrument(config).await
    }

    async fn pairs(&self, market: Market) -> Result<Vec<String>> {
        Ok(self.catalog(market).await?.keys().cloned().collect())
    }

    fn history_mode(&self, market: Market, feed: Feed) -> HistoryMode {
        // The REST spot trade page lacks the tradeId provided on the socket.
        if (market, feed) == (Market::Futures, Feed::Trades) {
            HistoryMode::Recent
        } else {
            HistoryMode::None
        }
    }

    async fn history(&self, config: &Subscription, before: Option<&TradeId>) -> Result<Vec<Trade>> {
        ensure!(
            before.is_none()
                && self.history_mode(config.market, config.feed) == HistoryMode::Recent,
            "MEXC recovery requires recent perpetual trades"
        );
        let instrument = self.instrument(config).await?;
        let (body, _, at) = self
            .get(&format!("{DEALS}/{instrument}?limit=100"), 128 << 10)
            .await?;
        futures::history(&body, at)
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        let wire = self.instrument(config).await?;
        if config.feed == Feed::OrderBookL2 {
            let bridge = depth::Bridge::new(self, config.market, &wire);
            return Self::run(
                config,
                &wire,
                &self.channels.next,
                Output::Direct(sink),
                Some(bridge),
            )
            .await;
        }
        self.channels.stream::<Self>(config, wire, sink).await
    }
}

impl SocketStream for Mexc {
    async fn pump(
        config: &Subscription,
        wire: String,
        next: &Mutex<Instant>,
        output: Output<'_>,
    ) -> Result<()> {
        Self::run(config, &wire, next, output, None).await
    }
}

impl Mexc {
    async fn connect(
        config: &Subscription,
        wire: &str,
        next: &Mutex<Instant>,
    ) -> Result<(Socket, String, &'static str)> {
        let feed = config.feed;
        let depth = config.depth.unwrap_or(5);
        let (url, channel, request, ping) = match config.market {
            Market::Spot => {
                let topic = match feed {
                    Feed::Trades => format!("spot@public.aggre.deals.v3.api.pb@50ms@{wire}"),
                    Feed::OrderBook => format!("spot@public.limit.depth.v3.api.pb@{wire}@{depth}"),
                    Feed::OrderBookL2 => format!("spot@public.aggre.depth.v3.api.pb@100ms@{wire}"),
                    Feed::BookTicker => {
                        format!("spot@public.aggre.bookTicker.v3.api.pb@100ms@{wire}")
                    }
                    _ => bail!("Unsupported MEXC Spot feed"),
                };
                let request = json!({"method":"SUBSCRIPTION","params":[topic]});
                (
                    "wss://wbs-api.mexc.com/ws",
                    topic,
                    request,
                    r#"{"method":"PING"}"#,
                )
            }
            Market::Futures => {
                let (topic, param) = match feed {
                    Feed::Trades => ("deal", json!({"symbol":wire})),
                    Feed::OrderBookL2 => ("depth", json!({"symbol":wire})),
                    Feed::OrderBook => ("depth.full", json!({"symbol":wire,"limit":depth})),
                    Feed::MarkPrice | Feed::OpenInterest => ("ticker", json!({"symbol":wire})),
                    _ => bail!("Unsupported MEXC perpetual feed"),
                };
                let request = json!({"method":format!("sub.{topic}"),"param":param});
                (
                    "wss://contract.mexc.com/edge",
                    topic.to_owned(),
                    request,
                    r#"{"method":"ping"}"#,
                )
            }
        };
        pace(next, Duration::from_millis(500)).await;
        let mut socket = Socket::connect(url).await?;
        socket.send(request.to_string()).await?;
        Ok((socket, channel, ping))
    }

    async fn run(
        config: &Subscription,
        wire: &str,
        next: &Mutex<Instant>,
        mut output: Output<'_>,
        mut bridge: Option<depth::Bridge<'_>>,
    ) -> Result<()> {
        let (mut socket, channel, ping) = Self::connect(config, wire, next).await?;
        const PING: Duration = Duration::from_secs(15);
        const DEADLINE: Duration = Duration::from_secs(10);
        let mut heartbeat = interval_at((Instant::now() + PING).into(), PING);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let deadline = sleep(DEADLINE);
        tokio::pin!(deadline);
        let mut connected = false;
        let mut waiting = false;
        loop {
            let (msg, received, received_ms) = tokio::select! {
                biased;
                _ = &mut deadline, if !connected || waiting => bail!("MEXC subscription or heartbeat timed out"),
                _ = heartbeat.tick() => {
                    socket.send(ping).await?;
                    waiting = true;
                    deadline.as_mut().reset((Instant::now()+DEADLINE).into());
                    continue;
                }
                frame = depth::receive(&mut bridge, &mut socket) => frame?,
            };
            match (config.market, msg) {
                (Market::Spot, Message::Text(text)) => {
                    #[derive(Deserialize)]
                    struct Reply<'a> {
                        code: u32,
                        msg: &'a str,
                    }
                    let reply: Reply<'_> = serde_json::from_str(&text)?;
                    ensure!(reply.code == 0, "MEXC Spot request failed");
                    if reply.msg == "PONG" {
                        waiting = false;
                        continue;
                    }
                    // A rejection can also have code zero.
                    ensure!(
                        reply.msg == channel,
                        "MEXC did not confirm the Spot subscription"
                    );
                }
                (Market::Spot, Message::Binary(bytes)) if connected => {
                    let Output::Direct(sink) = &mut output else {
                        bail!("Unexpected MEXC Spot ticker")
                    };
                    if let Some(join) = &mut bridge {
                        join.publish(
                            spot::diff(&bytes, wire, &channel)?,
                            bytes,
                            &channel,
                            received,
                            received_ms,
                            sink,
                        )
                        .await?;
                    } else {
                        spot::publish(
                            &bytes,
                            wire,
                            &channel,
                            config.feed,
                            received,
                            received_ms,
                            sink,
                        )
                        .await?;
                    }
                    continue;
                }
                (Market::Futures, Message::Text(text)) => {
                    let frame: futures::Frame<'_> = serde_json::from_str(&text)?;
                    if frame.channel == "pong" {
                        waiting = false;
                        continue;
                    }
                    if frame.channel.strip_prefix("push.") == Some(&channel) && connected {
                        if let (Some(join), Output::Direct(sink)) = (&mut bridge, &mut output) {
                            join.publish(
                                frame.diff(wire)?,
                                text.into(),
                                &channel,
                                received,
                                received_ms,
                                sink,
                            )
                            .await?;
                        } else {
                            frame
                                .publish(wire, config, received, received_ms, &mut output)
                                .await?;
                        }
                        continue;
                    }
                    ensure!(
                        frame.channel.strip_prefix("rs.sub.") == Some(&channel)
                            && frame.confirmed(),
                        "MEXC did not confirm the perpetual subscription"
                    );
                }
                _ => bail!("Unexpected MEXC WebSocket frame"),
            }
            connected = true;
            // The socket is subscribed. L2 readiness still requires the
            // REST bridge and the first accepted projection.
            output.connected();
        }
    }
}
