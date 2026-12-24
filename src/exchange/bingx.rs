//! BingX spot and USDT perpetuals. Native REST fills can disagree with
//! WebSocket fills on quantity (spot) or time (swap), so recovery stays disabled.
use super::common::{
    Catalog, Client, Instruments, Pairs, Socket, check_trade_amount, deserialize_ms, epoch_ms, pace,
};
use crate::{
    engine::{BookFault, Sink},
    model::{Exchange, Feed, Market, MarketData, Observation, Subscription, Trade, TradeId},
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

const SPOT_WS: &str = "wss://open-api-ws.bingx.com/market";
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
        check_trade_amount(&self.p)?;
        check_trade_amount(&self.q)?;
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

// BingX spot uses price keys, not [price, size] pairs. Read directly into
// the projection input without creating a second full order book.
fn levels<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<[String; 2]>, D::Error> {
    struct Levels;
    impl<'de> serde::de::Visitor<'de> for Levels {
        type Value = Vec<[String; 2]>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a BingX price-to-size map")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut input: A,
        ) -> Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while let Some((price, size)) = input.next_entry()? {
                out.push([price, size]);
            }
            Ok(out)
        }
    }
    de.deserialize_map(Levels)
}

fn spot_depth(
    packet: &Packet<'_>,
    sequence: &mut Option<u64>,
    received_ms: u64,
) -> Result<(bool, Observation)> {
    #[derive(Deserialize)]
    struct Depth<'a> {
        action: &'a str,
        #[serde(rename = "lastUpdateId")]
        id: u64,
        #[serde(deserialize_with = "levels")]
        bids: Vec<[String; 2]>,
        #[serde(deserialize_with = "levels")]
        asks: Vec<[String; 2]>,
    }
    let depth: Depth<'_> = packet.payload()?;
    let snapshot = match depth.action {
        "all" => true,
        "update" => {
            // The independent sourceUpdateId may skip between publications.
            ensure!(
                sequence.is_some_and(|prev| prev.checked_add(1) == Some(depth.id)),
                BookFault::Sequence
            );
            false
        }
        _ => bail!("Unexpected BingX spot depth action"),
    };
    let source = epoch_ms(packet.timestamp.context("Missing BingX depth time")?)?;
    *sequence = Some(depth.id);
    Ok((
        snapshot,
        Observation {
            id: TradeId::Text(depth.id.to_string()),
            source_ms: Some(source),
            event_ms: None,
            received_ms,
            data: MarketData::OrderBook {
                bids: depth.bids,
                asks: depth.asks,
                quantity_unit: "base".into(),
            },
        },
    ))
}

fn quote(packet: &Packet<'_>, symbol: &str, received_ms: u64) -> Result<Observation> {
    #[derive(Deserialize)]
    struct Quote<'a> {
        e: &'a str,
        s: &'a str,
        u: Option<u64>,
        #[serde(rename = "T")]
        matched: Option<u64>,
        #[serde(rename = "E", deserialize_with = "deserialize_ms")]
        published: u64,
        b: String,
        a: String,
        #[serde(rename = "B")]
        bid_size: String,
        #[serde(rename = "A")]
        ask_size: String,
    }
    let q: Quote<'_> = packet.payload()?;
    ensure!(
        q.s == symbol && q.e == "bookTicker",
        "Unexpected BingX quote"
    );
    // Spot only publishes E. Swaps include a matching time and update ID.
    let matched = q.matched.map(epoch_ms).transpose()?;
    Ok(Observation {
        id: q
            .u
            .map_or(TradeId::Absent, |id| TradeId::Text(id.to_string())),
        source_ms: Some(matched.unwrap_or(q.published)),
        event_ms: matched.map(|_| q.published),
        received_ms,
        data: MarketData::BookTicker {
            best_bid: q.b,
            best_ask: q.a,
            best_bid_qty: q.bid_size,
            best_ask_qty: q.ask_size,
            quantity_unit: "base".into(),
        },
    })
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
        Feed::BookTicker => return quote(packet, symbol, received_ms),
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
            client: Client::new("bingx")?,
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
            let (bytes, received, received_ms) = self.client.sample(&url, sink).await?;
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
            Feed::Kline,
        ]
    }

    fn polls(&self, _market: Market, feed: Feed) -> bool {
        feed == Feed::OpenInterest
    }

    fn stream_limit(&self, _market: Market, feed: Feed) -> Option<usize> {
        // Share a single request per second across five-second samplers.
        (feed == Feed::OpenInterest).then_some(5)
    }

    async fn kline_symbol(&self, config: &Subscription) -> Result<String> {
        self.catalog(config.market)
            .await?
            .get(&config.symbol)
            .cloned()
            .context("Inactive BingX symbol")
    }

    async fn pairs(&self, market: Market) -> Result<Vec<String>> {
        Ok(self.catalog(market).await?.keys().cloned().collect())
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        ensure!(
            self.supports(config.market, config.feed),
            "Unsupported BingX feed"
        );
        let symbol = self.kline_symbol(config).await?;
        let symbol = symbol.as_str();
        let topic = match config.feed {
            Feed::Trades => format!("{symbol}@trade"),
            Feed::OrderBook => format!("{symbol}@depth{}", config.depth.unwrap_or(5)),
            Feed::OrderBookL2 if config.market == Market::Spot => format!("{symbol}@incrDepth"),
            Feed::BookTicker => format!("{symbol}@bookTicker"),
            Feed::MarkPrice => format!("{symbol}@markPrice"),
            Feed::OpenInterest => return self.interest(config, symbol, sink).await,
            _ => bail!("Unsupported BingX subscription"),
        };
        let url = match config.market {
            Market::Spot => SPOT_WS,
            Market::Futures => "wss://open-api-swap.bingx.com/swap-market",
        };
        pace(&self.next_connection, Duration::from_millis(350)).await;
        let mut socket = Socket::connect(url).await?;
        socket
            .send(json!({"id":"1", "reqType":"sub", "dataType":topic}).to_string())
            .await?;
        let ack_deadline = Instant::now() + Duration::from_secs(10);
        let mut live = false;
        let mut sequence = None;
        loop {
            let deadline = if live {
                Instant::now() + Duration::from_secs(40)
            } else {
                ack_deadline
            };
            let (text, received, received_ms, inflated) =
                timeout_at(deadline.into(), socket.receive_gzip())
                    .await
                    .context("BingX subscription or heartbeat timed out")??;
            sink.compressed_frame(received, inflated);
            match text {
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
                let reply = json!({"pong":ping}).to_string();
                socket.send(reply).await?;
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
            if !live && config.feed != Feed::OrderBookL2 {
                sink.connected();
                live = true;
            }
            if let Some(data) = packet.data {
                match config.feed {
                    Feed::OrderBookL2 => {
                        let (snapshot, row) = spot_depth(&packet, &mut sequence, received_ms)?;
                        sink.l2(snapshot, row, None, received).await?;
                        if !live {
                            sink.connected();
                            live = true;
                        }
                    }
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

#[tokio::test]
#[ignore = "uses live BingX spot depth"]
async fn live_bingx_spot_depth_continuity() -> Result<()> {
    let topic = "BTC-USDT@incrDepth";
    let mut socket = Socket::connect(SPOT_WS).await?;
    socket
        .send(json!({"id":"1","reqType":"sub","dataType":topic}).to_string())
        .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(25);
    let mut sequence = None;
    let mut updates = 0;
    loop {
        let (text, _, received_ms, _) = timeout_at(deadline, socket.receive_gzip()).await??;
        let packet = Packet::decode(text.as_bytes())?;
        if let Some(ping) = packet.ping {
            let reply = json!({"pong":ping}).to_string();
            socket.send(reply).await?;
            continue;
        }
        if packet.data.is_none() {
            continue;
        }
        assert_eq!(packet.topic, Some(topic));
        let (snapshot, _) = spot_depth(&packet, &mut sequence, received_ms)?;
        assert_eq!(snapshot, updates == 0);
        updates += 1;
        if updates == 6 {
            // Replaying a real update must fail before it reaches the writer.
            let error = spot_depth(&packet, &mut sequence, received_ms).unwrap_err();
            assert!(matches!(
                error.downcast_ref::<BookFault>(),
                Some(BookFault::Sequence)
            ));
            return Ok(());
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn recent_trades_use_the_same_cached_instrument_as_live() -> Result<()> {
    use super::{common::PublicPages, history_trades::direct_symbol};
    let adapter = Bingx::new()?;
    let schemas: serde_json::Value = serde_json::from_str(include_str!("../../web/schemas.json"))?;
    for (market, key, catalog) in [
        (Market::Spot, "spot.trades", &adapter.spot),
        (Market::Futures, "futures.trades", &adapter.swaps),
    ] {
        let example = &schemas["bingx"][key]["example"];
        let frame: serde_json::Value = serde_json::from_str(example["original"].as_str().unwrap())?;
        let native = frame["dataType"]
            .as_str()
            .unwrap()
            .strip_suffix("@trade")
            .unwrap();
        let (base, quote) = native.rsplit_once('-').unwrap();
        let mut pairs = Pairs::default();
        pairs.add(base, quote, native);
        catalog.load(async { Ok(pairs.finish()) }).await?;
        let received = example["received_ms"].as_u64().unwrap();
        let q: crate::exchange::archives::Request = serde_json::from_value(serde_json::json!({
            "exchange": "bingx", "market": market, "symbol": example["symbol"],
            "feed": "trades", "source": "recent", "from_ms": received - 60_000,
            "to_ms": received
        }))?;
        let plan = q.plan(received)?;
        let mut cfg = Subscription {
            exchange: plan.request.exchange,
            market: plan.request.market,
            symbol: plan.request.symbol,
            feed: Feed::Trades,
            depth: None,
            update_ms: None,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
        };
        let mut pages = PublicPages::new(None);
        assert_eq!(direct_symbol(&adapter, &cfg, &mut pages).await?, native);
        // An inactive symbol cannot be guessed from a recognizable quote.
        cfg.symbol = schemas["bingx"]["spot.kline"]["example"]["symbol"]
            .as_str()
            .unwrap()
            .into();
        assert_ne!(cfg.symbol, example["symbol"].as_str().unwrap());
        assert!(direct_symbol(&adapter, &cfg, &mut pages).await.is_err());
    }
    Ok(())
}
