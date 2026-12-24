use super::{Binance, check_trade_amount, deserialize_ms, observations, pace};
use crate::engine::Sink;
use crate::model::{Feed, Market, Subscription, Trade, now_ms};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::time::{Duration, Instant};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, Utf8Bytes, protocol::WebSocketConfig},
};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
pub(super) const FRAMES_PER_TURN: usize = 16;

pub(super) fn route(market: Market, feed: Feed) -> &'static str {
    match (market, feed) {
        (Market::Spot, _) => "wss://stream.binance.com:443",
        (Market::Futures, Feed::OrderBook | Feed::OrderBookL2 | Feed::BookTicker) => {
            "wss://fstream.binance.com/public"
        }
        (Market::Futures, _) => "wss://fstream.binance.com/market",
    }
}

pub(super) fn topic(
    market: Market,
    feed: Feed,
    symbol: &str,
    depth: Option<u16>,
    update_ms: Option<u32>,
) -> Result<String> {
    let book;
    let stream = match (market, feed) {
        (Market::Spot, Feed::Trades) => "trade",
        (_, Feed::AggTrades) => "aggTrade",
        (_, Feed::BookTicker) => "bookTicker",
        (_, Feed::OrderBook | Feed::OrderBookL2) => {
            let partial = feed == Feed::OrderBook;
            let mut name = if partial {
                let n = depth.unwrap_or(5);
                ensure!(
                    matches!(n, 5 | 10 | 20),
                    "Unsupported Binance partial depth"
                );
                format!("depth{n}")
            } else {
                String::from("depth")
            };
            let default_ms = match (market, partial) {
                (_, false) => 100,
                (Market::Spot, true) => 1000,
                (Market::Futures, true) => 500,
            };
            name.push_str(match (market, update_ms.unwrap_or(default_ms)) {
                (Market::Spot, 1000) | (Market::Futures, 250) => "",
                (_, 100) => "@100ms",
                (Market::Futures, 500) => "@500ms",
                _ => bail!("Unsupported Binance depth update interval"),
            });
            book = name;
            &book
        }
        (Market::Futures, Feed::Liquidations) => "forceOrder",
        (Market::Futures, Feed::MarkPrice) => "markPrice@1s",
        _ => bail!("Unsupported Binance WebSocket feed for this market"),
    };
    Ok(format!("{}@{stream}", symbol.to_ascii_lowercase()))
}

fn endpoint(
    market: Market,
    feed: Feed,
    symbol: &str,
    depth: Option<u16>,
    update_ms: Option<u32>,
) -> Result<String> {
    let root = route(market, feed);
    let stream = topic(market, feed, symbol, depth, update_ms)?;
    Ok(format!("{root}/ws/{stream}"))
}

#[derive(Deserialize)]
struct Frame<'a> {
    e: &'a str,
    s: &'a str,
    #[serde(rename = "E", deserialize_with = "deserialize_ms")]
    event_ms: u64,
    #[serde(rename = "T", deserialize_with = "deserialize_ms")]
    trade_ms: u64,
    t: Option<u64>,
    a: Option<u64>,
    p: String,
    q: String,
    m: bool,
    f: Option<u64>,
    l: Option<u64>,
    st: Option<u8>,
}

fn parse(text: &str, symbol: &str, feed: Feed, received_ms: u64) -> Result<Trade> {
    let frame: Frame<'_> = serde_json::from_str(text).context("Invalid Binance trade frame")?;
    ensure!(
        frame.s == symbol && frame.st.is_none_or(|st| st == 1),
        "Unexpected Binance instrument"
    );
    check_trade_amount(&frame.p)?;
    check_trade_amount(&frame.q)?;
    let (id, first_id, last_id) = match (feed, frame.e) {
        (Feed::Trades, "trade") => (frame.t.context("Missing trade ID")?, None, None),
        (Feed::AggTrades, "aggTrade") => {
            let first = frame.f.context("Missing first trade ID")?;
            let last = frame.l.context("Missing last trade ID")?;
            ensure!(first <= last, "Invalid aggregate trade range");
            (
                frame.a.context("Missing aggregate ID")?,
                Some(first),
                Some(last),
            )
        }
        _ => bail!("Unexpected Binance trade event"),
    };
    Ok(Trade {
        id: crate::model::TradeId::Numeric(id),
        recovered: false,
        quantity_unit: None,
        trade_count: None,
        price: frame.p,
        quantity: frame.q,
        quote_quantity: None,
        is_rpi_trade: None,
        buyer_maker: frame.m,
        trade_ms: frame.trade_ms,
        event_ms: Some(frame.event_ms),
        received_ms,
        first_id,
        last_id,
    })
}

pub(super) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(super) async fn receive(socket: &mut Socket) -> Result<(Utf8Bytes, Instant, u64)> {
    loop {
        let message = match timeout(IDLE_TIMEOUT, socket.next()).await {
            Ok(frame) => frame,
            Err(_) => {
                // A quiet instrument is healthy if the peer still responds.
                timeout(IO_TIMEOUT, socket.send(Message::Ping(Default::default())))
                    .await
                    .context("Binance ping write timed out")??;
                timeout(IO_TIMEOUT, socket.next())
                    .await
                    .context("Binance heartbeat timed out")?
            }
        };
        match message.context("Binance WebSocket ended")?? {
            Message::Text(text) => return Ok((text, Instant::now(), now_ms())),
            // Tungstenite queues the matching pong automatically.
            Message::Ping(_) => timeout(IO_TIMEOUT, socket.flush())
                .await
                .context("Binance pong write timed out")??,
            Message::Pong(_) => (),
            Message::Close(_) => bail!("Binance closed the WebSocket"),
            _ => bail!("Expected a text frame from Binance"),
        }
    }
}

impl Binance {
    pub(super) async fn connect(&self, config: &Subscription) -> Result<Socket> {
        let url = endpoint(
            config.market,
            config.feed,
            &config.symbol,
            config.depth,
            config.update_ms,
        )?;
        let limit = if config.feed == Feed::OrderBookL2 {
            1 << 20
        } else {
            16 << 10
        };
        open(&self.next_socket, &url, limit).await
    }
}

pub(super) async fn open(
    next_socket: &tokio::sync::Mutex<Instant>,
    url: &str,
    limit: usize,
) -> Result<Socket> {
    // Keep reconnect attempts below Spot's 300 per IP per five minutes.
    pace(next_socket, Duration::from_millis(1100)).await;
    let options = WebSocketConfig::default()
        .read_buffer_size(8192)
        .write_buffer_size(1024)
        .max_frame_size(Some(limit))
        .max_message_size(Some(limit));
    let (socket, _) = timeout(
        IO_TIMEOUT,
        connect_async_with_config(url, Some(options), true),
    )
    .await
    .context("Binance WebSocket connection timed out")??;
    Ok(socket)
}

impl Binance {
    pub(super) async fn socket(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        if config.feed == Feed::OrderBookL2 {
            return self.depth(config, sink).await;
        }
        // Avoid an extra queue and task handoff for bursty aggregate
        // trades. Never wait for a dedicated lane. Additional subscriptions
        // share the ordinary route and all sockets use the same dial pacer.
        let dedicated = if config.feed == Feed::AggTrades {
            self.direct_aggregates.try_acquire().ok()
        } else {
            None
        };
        if dedicated.is_some() || matches!(config.feed, Feed::BookTicker | Feed::Trades) {
            let mut socket = self.connect(config).await?;
            sink.connected();
            loop {
                for _ in 0..FRAMES_PER_TURN {
                    let (text, received, at) = receive(&mut socket).await?;
                    deliver(&text, received, at, config, sink).await?;
                }
                // Buffered TLS frames and writer permits can both stay ready.
                // Let other streams run between complete, admitted messages.
                tokio::task::yield_now().await;
            }
        }
        let topic = topic(
            config.market,
            config.feed,
            &config.symbol,
            config.depth,
            config.update_ms,
        )?;
        let mut reader = self.combined.join(
            route(config.market, config.feed),
            topic,
            // Tokio allocates queue blocks on demand. Snapshots can be
            // several KiB while aggregate trades can arrive in bursts.
            if config.feed == Feed::OrderBook {
                32
            } else {
                512
            },
            self.next_socket.clone(),
        )?;
        reader.track(sink);
        loop {
            let (payload, received, at) = reader.receive(sink).await?;
            let text = std::str::from_utf8(&payload)?;
            deliver(text, received, at, config, sink).await?;
        }
    }
}

async fn deliver(
    payload: &str,
    received: Instant,
    received_ms: u64,
    config: &Subscription,
    sink: &mut Sink,
) -> Result<()> {
    if config.feed.is_trade() {
        let trade = parse(payload, &config.symbol, config.feed, received_ms)?;
        sink.push(trade, received).await
    } else {
        let row = observations::parse(payload, config, received_ms)?;
        sink.observe(row, received).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spot_and_futures_use_the_right_routes() {
        let endpoint = |market, feed, symbol| super::endpoint(market, feed, symbol, None, None);
        assert_eq!(
            endpoint(Market::Spot, Feed::Trades, "BTCUSDT").unwrap(),
            "wss://stream.binance.com:443/ws/btcusdt@trade"
        );
        assert_eq!(
            endpoint(Market::Futures, Feed::AggTrades, "SOLUSDT").unwrap(),
            "wss://fstream.binance.com/market/ws/solusdt@aggTrade"
        );
        assert!(endpoint(Market::Futures, Feed::Trades, "SOLUSDT").is_err());
        assert_eq!(
            endpoint(Market::Spot, Feed::OrderBook, "SOLUSDT").unwrap(),
            "wss://stream.binance.com:443/ws/solusdt@depth5"
        );
        assert_eq!(
            endpoint(Market::Futures, Feed::OrderBook, "SOLUSDT").unwrap(),
            "wss://fstream.binance.com/public/ws/solusdt@depth5@500ms"
        );
        for (feed, stream) in [
            (Feed::MarkPrice, "markPrice@1s"),
            (Feed::Liquidations, "forceOrder"),
        ] {
            assert_eq!(
                endpoint(Market::Futures, feed, "SOLUSDT").unwrap(),
                format!("wss://fstream.binance.com/market/ws/solusdt@{stream}")
            );
            assert!(endpoint(Market::Spot, feed, "SOLUSDT").is_err());
        }
        assert!(endpoint(Market::Futures, Feed::OpenInterest, "SOLUSDT").is_err());
    }

    #[test]
    fn selectable_depth_and_native_best_quotes() {
        for (market, feed, depth, speed, route) in [
            (
                Market::Spot,
                Feed::OrderBook,
                Some(20),
                Some(100),
                "stream.binance.com:443/ws/btcusdt@depth20@100ms",
            ),
            (
                Market::Futures,
                Feed::OrderBook,
                Some(10),
                Some(250),
                "fstream.binance.com/public/ws/btcusdt@depth10",
            ),
            (
                Market::Spot,
                Feed::OrderBookL2,
                Some(50),
                Some(1000),
                "stream.binance.com:443/ws/btcusdt@depth",
            ),
            (
                Market::Futures,
                Feed::OrderBookL2,
                Some(500),
                None,
                "fstream.binance.com/public/ws/btcusdt@depth@100ms",
            ),
            (
                Market::Spot,
                Feed::BookTicker,
                None,
                None,
                "stream.binance.com:443/ws/btcusdt@bookTicker",
            ),
            (
                Market::Futures,
                Feed::BookTicker,
                None,
                None,
                "fstream.binance.com/public/ws/btcusdt@bookTicker",
            ),
        ] {
            assert_eq!(
                endpoint(market, feed, "BTCUSDT", depth, speed).unwrap(),
                format!("wss://{route}")
            );
        }
        assert!(endpoint(Market::Spot, Feed::OrderBook, "BTCUSDT", Some(50), None).is_err());
        assert!(endpoint(Market::Spot, Feed::OrderBookL2, "BTCUSDT", None, Some(500)).is_err());
    }

    #[test]
    fn raw_and_aggregate_frames_cannot_be_confused() {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/data/binance.json")).unwrap();
        for (name, feed, other) in [
            ("spot", Feed::Trades, Feed::AggTrades),
            ("aggregate", Feed::AggTrades, Feed::Trades),
        ] {
            let frame = &data[name]["data"];
            let text = serde_json::to_string(frame).unwrap();
            let ms = data[name]["received_ms"].as_u64().unwrap();
            let trade = parse(&text, "SOLUSDT", feed, ms).unwrap();
            assert_eq!(
                trade.id.number().unwrap(),
                frame[if feed == Feed::Trades { "t" } else { "a" }]
            );
            assert_eq!(trade.price, frame["p"]);
            assert_eq!(trade.quantity, frame["q"]);
            assert_eq!(trade.event_ms, frame["E"].as_u64());
            assert_eq!(trade.trade_ms, frame["T"]);
            assert_eq!(trade.first_id, frame["f"].as_u64());
            assert_eq!(trade.last_id, frame["l"].as_u64());
            assert_eq!(trade.received_ms, ms);
            assert!(parse(&text, "BTCUSDT", feed, ms).is_err());
            assert!(parse(&text, "SOLUSDT", other, ms).is_err());
        }
    }
}
