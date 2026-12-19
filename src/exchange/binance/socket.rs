use super::{Binance, check_amount, deserialize_ms, observations, pace};
use crate::engine::Sink;
use crate::model::{Feed, Market, Subscription, Trade, now_ms};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

fn endpoint(market: Market, feed: Feed, symbol: &str) -> Result<String> {
    let root = match (market, feed) {
        (Market::Spot, _) => "wss://stream.binance.com:443/ws",
        (Market::Futures, Feed::OrderBook) => "wss://fstream.binance.com/public/ws",
        (Market::Futures, _) => "wss://fstream.binance.com/market/ws",
    };
    let stream = match (market, feed) {
        (Market::Spot, Feed::Trades) => "trade",
        (_, Feed::AggTrades) => "aggTrade",
        (Market::Spot, Feed::OrderBook) => "depth5",
        (Market::Futures, Feed::OrderBook) => "depth5@500ms",
        (Market::Futures, Feed::Liquidations) => "forceOrder",
        (Market::Futures, Feed::MarkPrice) => "markPrice@1s",
        _ => bail!("Unsupported Binance WebSocket feed for this market"),
    };
    Ok(format!("{root}/{}@{stream}", symbol.to_ascii_lowercase()))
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

fn parse(bytes: &[u8], symbol: &str, feed: Feed, received_ms: u64) -> Result<Trade> {
    let frame: Frame<'_> = serde_json::from_slice(bytes).context("Invalid Binance trade frame")?;
    ensure!(
        frame.s == symbol && frame.st.is_none_or(|st| st == 1),
        "Unexpected Binance instrument"
    );
    check_amount(&frame.p)?;
    check_amount(&frame.q)?;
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

impl Binance {
    pub(super) async fn socket(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        let url = endpoint(config.market, config.feed, &config.symbol)?;
        // Keep reconnect attempts below Spot's 300 per IP per five minutes.
        pace(&self.next_socket, Duration::from_millis(1100)).await;
        let options = WebSocketConfig::default()
            .read_buffer_size(8192)
            .write_buffer_size(1024)
            .max_frame_size(Some(16384))
            .max_message_size(Some(16384));
        let (mut socket, _) = timeout(
            IO_TIMEOUT,
            connect_async_with_config(url, Some(options), true),
        )
        .await
        .context("Binance WebSocket connection timed out")??;
        sink.connected();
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
            let received = Instant::now();
            match message.context("Binance WebSocket ended")?? {
                Message::Text(text) => {
                    let received_ms = now_ms();
                    if matches!(config.feed, Feed::Trades | Feed::AggTrades) {
                        let trade =
                            parse(text.as_bytes(), &config.symbol, config.feed, received_ms)?;
                        sink.push(trade, received).await?;
                    } else {
                        let row = observations::parse(text.as_bytes(), config, received_ms)?;
                        sink.observe(row, received).await?;
                    }
                }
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spot_and_futures_use_the_right_routes() {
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
    fn raw_and_aggregate_frames_cannot_be_confused() {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/data/binance.json")).unwrap();
        for (name, feed, other) in [
            ("spot", Feed::Trades, Feed::AggTrades),
            ("aggregate", Feed::AggTrades, Feed::Trades),
        ] {
            let frame = &data[name]["data"];
            let bytes = serde_json::to_vec(frame).unwrap();
            let ms = data[name]["received_ms"].as_u64().unwrap();
            let trade = parse(&bytes, "SOLUSDT", feed, ms).unwrap();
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
            assert!(parse(&bytes, "BTCUSDT", feed, ms).is_err());
            assert!(parse(&bytes, "SOLUSDT", other, ms).is_err());
        }
    }
}
