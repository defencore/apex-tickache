//! BingX spot and USDT perpetuals. Native REST fills can disagree with
//! WebSocket fills on quantity (spot) or time (swap), so recovery stays disabled.
use super::common::{
    Catalog, Client, Instruments, Pairs, Socket, check_amount, deserialize_ms, epoch_ms, pace,
};
use crate::{
    engine::Sink,
    model::{
        Exchange, Feed, Market, MarketData, Observation, Subscription, Trade, TradeId, now_ms,
    },
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::Mutex,
    time::{sleep_until, timeout_at},
};

const SPOT: &str = "https://open-api.bingx.com/openApi/spot/v1/common/symbols";
const SWAPS: &str = "https://open-api.bingx.com/openApi/swap/v2/quote/contracts";
const INTEREST: &str = "https://open-api.bingx.com/openApi/swap/v2/quote/openInterest";

#[derive(Deserialize)]
struct Packet<'a> {
    code: Option<i64>,
    ping: Option<&'a str>,
    msg: Option<String>,
    id: Option<&'a str>,
    #[serde(rename = "dataType")]
    topic: Option<&'a str>,
    ts: Option<u64>,
    timestamp: Option<u64>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

impl<'a> Packet<'a> {
    fn decode(bytes: &'a [u8]) -> Result<Self> {
        let packet: Self = serde_json::from_slice(bytes).context("Invalid BingX response")?;
        if packet.ping.is_some() && packet.data.is_none() && packet.code.is_none() {
            return Ok(packet);
        }
        let code = packet.code.context("Missing BingX response code")?;
        ensure!(
            code == 0,
            "BingX error ({}): {}",
            code,
            packet.msg.as_deref().unwrap_or_default()
        );
        Ok(packet)
    }

    fn payload<T: Deserialize<'a>>(&self) -> Result<T> {
        Ok(serde_json::from_str(
            self.data.context("Missing BingX data")?.get(),
        )?)
    }
}

#[derive(Deserialize)]
struct Instrument {
    symbol: String,
    status: i64,
}

#[derive(Deserialize)]
struct Spot {
    symbols: Vec<Instrument>,
}

fn instruments(bytes: &[u8], market: Market) -> Result<Instruments> {
    let packet = Packet::decode(bytes)?;
    let rows = match market {
        Market::Spot => packet.payload::<Spot>()?.symbols,
        Market::Futures => packet.payload::<Vec<Instrument>>()?,
    };
    let mut pairs = Pairs::default();
    for row in rows {
        if row.status == 1
            && let Some((base, quote)) = row.symbol.rsplit_once('-')
            && (market == Market::Spot || quote == "USDT")
        {
            pairs.add(base, quote, &row.symbol);
        }
    }
    Ok(pairs.finish())
}

#[derive(Deserialize)]
struct Fill<'a> {
    s: &'a str,
    t: String,
    p: String,
    q: String,
    m: bool,
    #[serde(rename = "T", deserialize_with = "deserialize_ms")]
    time: u64,
    #[serde(rename = "E")]
    event: Option<u64>,
}

impl Fill<'_> {
    fn trade(self, symbol: &str, received_ms: u64) -> Result<Trade> {
        ensure!(self.s == symbol, "Mismatched BingX trade symbol");
        ensure!(
            !self.t.is_empty() && self.t.len() <= 128,
            "Invalid BingX trade ID"
        );
        check_amount(&self.p)?;
        check_amount(&self.q)?;
        Ok(Trade {
            id: TradeId::Text(self.t),
            recovered: false,
            quantity_unit: None,
            trade_count: None,
            price: self.p,
            quantity: self.q,
            quote_quantity: None,
            is_rpi_trade: None,
            buyer_maker: self.m,
            trade_ms: self.time,
            event_ms: self.event.map(epoch_ms).transpose()?,
            received_ms,
            first_id: None,
            last_id: None,
        })
    }
}

#[derive(Deserialize)]
struct Book {
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
    #[serde(rename = "lastUpdateId")]
    id: Option<u64>,
}

#[derive(Deserialize)]
struct Mark<'a> {
    s: &'a str,
    p: String,
    #[serde(rename = "E", deserialize_with = "deserialize_ms")]
    time: u64,
}

#[derive(Deserialize)]
struct Interest<'a> {
    symbol: &'a str,
    #[serde(rename = "openInterest")]
    value: String,
    #[serde(deserialize_with = "deserialize_ms")]
    time: u64,
}

fn observation(
    packet: &Packet<'_>,
    config: &Subscription,
    symbol: &str,
    received_ms: u64,
) -> Result<Observation> {
    let (id, source_ms, data) = match config.feed {
        Feed::OrderBook => {
            let mut book: Book = packet.payload()?;
            // Spot sends asks highest first. Swaps already send best first.
            if config.market == Market::Spot {
                book.asks.reverse();
            }
            (
                book.id
                    .map_or(TradeId::Absent, |id| TradeId::Text(id.to_string())),
                packet.ts.or(packet.timestamp).map(epoch_ms).transpose()?,
                MarketData::OrderBook {
                    bids: book.bids,
                    asks: book.asks,
                    quantity_unit: "base".into(),
                },
            )
        }
        Feed::MarkPrice => {
            let mark: Mark<'_> = packet.payload()?;
            ensure!(mark.s == symbol, "Mismatched BingX mark symbol");
            (
                TradeId::Absent,
                Some(mark.time),
                MarketData::MarkPrice {
                    mark_price: mark.p,
                    index_price: None,
                    funding_rate: None,
                    next_funding_ms: None,
                },
            )
        }
        Feed::OpenInterest => {
            let interest: Interest<'_> = packet.payload()?;
            ensure!(
                interest.symbol == symbol,
                "Mismatched BingX interest symbol"
            );
            (
                TradeId::Absent,
                Some(interest.time),
                MarketData::OpenInterest {
                    open_interest: interest.value,
                    // This endpoint returns a single amount with no currency.
                    quantity_unit: "unspecified".into(),
                },
            )
        }
        _ => bail!("Unexpected BingX observation feed"),
    };
    Ok(Observation {
        id,
        source_ms,
        event_ms: None,
        received_ms,
        data,
    })
}

pub struct Bingx {
    client: Client,
    spot: Catalog,
    swaps: Catalog,
    next_connection: Mutex<Instant>,
    next_interest: Mutex<Instant>,
}

impl Bingx {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: Client::new()?,
            spot: Catalog::default(),
            swaps: Catalog::default(),
            next_connection: Mutex::new(Instant::now()),
            next_interest: Mutex::new(Instant::now()),
        })
    }

    async fn catalog(&self, market: Market) -> Result<Arc<Instruments>> {
        let (catalog, url) = match market {
            Market::Spot => (&self.spot, SPOT),
            Market::Futures => (&self.swaps, SWAPS),
        };
        catalog
            .load(async {
                let bytes = self.client.get(url).await?;
                tokio::task::spawn_blocking(move || instruments(&bytes, market)).await?
            })
            .await
    }

    async fn interest(&self, config: &Subscription, symbol: &str, sink: &mut Sink) -> Result<()> {
        let url = format!("{INTEREST}?symbol={symbol}");
        let mut first = true;
        loop {
            pace(&self.next_interest, Duration::from_secs(1)).await;
            let next = Instant::now() + Duration::from_secs(5);
            let bytes = self.client.get(&url).await?;
            let received = Instant::now();
            let received_ms = now_ms();
            ensure!(
                bytes.len() <= 64 << 10,
                "Oversized BingX open interest response"
            );
            let row = observation(&Packet::decode(&bytes)?, config, symbol, received_ms)?;
            if first {
                sink.connected();
                first = false;
            }
            sink.observe(row, received).await?;
            sleep_until(next.into()).await;
        }
    }
}

#[async_trait::async_trait]
impl Exchange for Bingx {
    fn feeds(&self) -> &'static [Feed] {
        &[
            Feed::Trades,
            Feed::OrderBook,
            Feed::OpenInterest,
            Feed::MarkPrice,
        ]
    }

    fn polls(&self, _market: Market, feed: Feed) -> bool {
        feed == Feed::OpenInterest
    }

    fn stream_limit(&self, _market: Market, feed: Feed) -> Option<usize> {
        // Share a single request per second across five-second samplers.
        (feed == Feed::OpenInterest).then_some(5)
    }

    async fn pairs(&self, market: Market) -> Result<Vec<String>> {
        Ok(self.catalog(market).await?.keys().cloned().collect())
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        ensure!(
            self.supports(config.market, config.feed),
            "Unsupported BingX feed"
        );
        let symbol = self
            .catalog(config.market)
            .await?
            .get(&config.symbol)
            .cloned()
            .context("Inactive BingX symbol")?;
        let symbol = symbol.as_str();
        let topic = match config.feed {
            Feed::Trades => format!("{symbol}@trade"),
            Feed::OrderBook => format!("{symbol}@depth{}", config.depth.unwrap_or(5)),
            Feed::MarkPrice => format!("{symbol}@markPrice"),
            Feed::OpenInterest => return self.interest(config, symbol, sink).await,
            _ => bail!("Unsupported BingX subscription"),
        };
        let url = match config.market {
            Market::Spot => "wss://open-api-ws.bingx.com/market",
            Market::Futures => "wss://open-api-swap.bingx.com/swap-market",
        };
        pace(&self.next_connection, Duration::from_millis(350)).await;
        let mut socket = Socket::connect(url).await?;
        socket
            .send(json!({"id":"1", "reqType":"sub", "dataType":topic}).to_string())
            .await?;
        let ack_deadline = Instant::now() + Duration::from_secs(10);
        let mut live = false;
        loop {
            let deadline = if live {
                Instant::now() + Duration::from_secs(40)
            } else {
                ack_deadline
            };
            let (text, received, received_ms) = timeout_at(deadline.into(), socket.receive_gzip())
                .await
                .context("BingX subscription or heartbeat timed out")??;
            match text.as_str() {
                "Ping" => {
                    socket.send("Pong").await?;
                    continue;
                }
                "Pong" => continue,
                _ => (),
            }
            let packet = Packet::decode(text.as_bytes())?;
            // Spot heartbeats require the original nonce, swaps send plain Ping.
            if let Some(ping) = packet.ping {
                socket.send(json!({"pong":ping}).to_string()).await?;
                continue;
            }
            if packet.data.is_some() {
                ensure!(
                    packet.topic == Some(topic.as_str()),
                    "Mismatched BingX topic"
                );
            } else {
                ensure!(packet.id == Some("1"), "Unexpected BingX acknowledgement");
            }
            if !live {
                sink.connected();
                live = true;
            }
            if let Some(data) = packet.data {
                match config.feed {
                    Feed::Trades if data.get().starts_with('[') => {
                        for fill in packet.payload::<Vec<Fill<'_>>>()? {
                            sink.push(fill.trade(symbol, received_ms)?, received)
                                .await?;
                        }
                    }
                    Feed::Trades => {
                        let fill: Fill<'_> = packet.payload()?;
                        sink.push(fill.trade(symbol, received_ms)?, received)
                            .await?;
                    }
                    _ => {
                        sink.observe(observation(&packet, config, symbol, received_ms)?, received)
                            .await?
                    }
                }
            }
        }
    }
}
