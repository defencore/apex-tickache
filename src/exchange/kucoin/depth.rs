//! UTA public obu sends its own 500-level seed, including the update range
//! required to verify the first delta. Sizes are absolute, including zero
//! when a price leaves the visible book.
use super::{
    Clock, Context, Duration, Feed, HANDSHAKE, Kucoin, Market, MarketData, Observation, Result,
    Sink, Socket, Subscription, TradeId, bail, ensure, epoch_ms, json, pace, timeout,
};
use crate::engine::BookFault;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Welcome<'a> {
    #[serde(alias = "data")]
    message: &'a str,
    ping_interval: u64,
    ping_timeout: Option<u64>,
}

#[derive(Deserialize)]
struct Frame<'a> {
    id: Option<&'a str>,
    result: Option<bool>,
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    #[serde(rename = "T")]
    channel: Option<&'a str>,
    t: Option<&'a str>,
    dp: Option<&'a str>,
    #[serde(rename = "P")]
    published: Option<u64>,
    #[serde(borrow)]
    d: Option<Update<'a>>,
}

#[derive(Deserialize)]
struct Update<'a> {
    s: &'a str,
    #[serde(rename = "O")]
    first: u64,
    #[serde(rename = "C")]
    last: u64,
    #[serde(rename = "M")]
    matching: u64,
    b: Vec<[String; 2]>,
    a: Vec<[String; 2]>,
}

impl Frame<'_> {
    fn book(
        self,
        market: Market,
        wire: &str,
        ticker: bool,
        previous: Option<u64>,
        at: u64,
    ) -> Result<(bool, Observation)> {
        let (channel, unit) = match market {
            Market::Spot => ("obu.SPOT", "base"),
            Market::Futures => ("obu.FUTURES", "contracts"),
        };
        let data = self.d.context("Missing KuCoin obu data")?;
        ensure!(
            self.channel == Some(channel) && data.s == wire && self.dp == Some(depth(ticker)),
            "Unexpected KuCoin obu subscription"
        );
        let snapshot = match self.t {
            Some("snapshot") => {
                let limit = if ticker { 1 } else { 500 };
                ensure!(
                    data.b.len().max(data.a.len()) <= limit,
                    "Oversized KuCoin snapshot"
                );
                true
            }
            Some("delta") if !ticker => {
                let previous = previous.context(BookFault::Sequence)?;
                ensure!(
                    data.first <= previous.saturating_add(1) && data.last > previous,
                    BookFault::Sequence
                );
                false
            }
            _ => bail!("Unexpected KuCoin obu message"),
        };
        ensure!(data.first <= data.last, BookFault::Sequence);
        Ok((
            snapshot,
            Observation {
                id: TradeId::Numeric(data.last),
                source_ms: Some(epoch_ms(data.matching)?),
                event_ms: Some(epoch_ms(
                    self.published.context("Missing KuCoin publication time")?,
                )?),
                received_ms: at,
                data: MarketData::OrderBook {
                    bids: data.b,
                    asks: data.a,
                    quantity_unit: unit.into(),
                },
            },
        ))
    }
}

fn depth(ticker: bool) -> &'static str {
    if ticker { "1" } else { "increment@10ms" }
}

impl Kucoin {
    async fn book_socket(
        &self,
        market: Market,
        wire: &str,
        ticker: bool,
    ) -> Result<(Socket, Duration, Duration)> {
        let (url, product) = match market {
            Market::Spot => ("wss://x-push-spot.kucoin.com", "SPOT"),
            Market::Futures => ("wss://x-push-futures.kucoin.com", "FUTURES"),
        };
        pace(&self.next_connection, Duration::from_millis(500)).await;
        let mut socket = Socket::connect(url).await?;
        // UTA public JSON arrives in uncompressed binary frames.
        let (hello, _, _) = timeout(HANDSHAKE, socket.receive_raw())
            .await
            .context("KuCoin UTA welcome timed out")??;
        let hello = hello.into_data();
        let greeting: Welcome = serde_json::from_slice(&hello)?;
        let pong = greeting.ping_timeout.unwrap_or(5000);
        ensure!(
            greeting.message == "welcome"
                && (2000..=120000).contains(&greeting.ping_interval)
                && (1000..=60000).contains(&pong),
            "Invalid KuCoin UTA welcome"
        );
        let request = json!({
            "id": "1",
            "action": "SUBSCRIBE",
            "channel": "obu",
            "tradeType": product,
            "symbol": wire,
            "depth": depth(ticker),
            "rpiFilter": 0,
        });
        socket.send(request.to_string()).await?;
        Ok((
            socket,
            Duration::from_millis(greeting.ping_interval * 3 / 4),
            Duration::from_millis(pong),
        ))
    }

    pub(super) async fn stream_book(
        &self,
        cfg: &Subscription,
        wire: &str,
        sink: &mut Sink,
    ) -> Result<()> {
        let ticker = cfg.feed == Feed::BookTicker;
        let (mut socket, interval, pong_timeout) =
            self.book_socket(cfg.market, wire, ticker).await?;
        let mut ping_at = Clock::now() + interval;
        let mut deadline = Clock::now() + HANDSHAKE;
        let mut waiting = false;
        let mut subscribed = false;
        let mut previous = None;
        loop {
            let awaiting_reply = !subscribed || (!ticker && previous.is_none()) || waiting;
            let (message, received, at) = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline), if awaiting_reply => {
                    bail!("KuCoin UTA subscription, snapshot or heartbeat timed out");
                }
                _ = tokio::time::sleep_until(ping_at), if !awaiting_reply => {
                    socket.send(r#"{"id":"2","type":"ping"}"#).await?;
                    ping_at = Clock::now() + interval;
                    deadline = Clock::now() + pong_timeout;
                    waiting = true;
                    continue;
                }
                data = socket.receive_raw() => data?,
            };
            let message = message.into_data();
            let frame: Frame = serde_json::from_slice(&message)?;
            if frame.kind == Some("pong") && frame.id == Some("2") {
                waiting = false;
                continue;
            }
            if frame.id == Some("1") {
                ensure!(
                    frame.result == Some(true),
                    "KuCoin UTA rejected subscription"
                );
                subscribed = true;
                if ticker {
                    sink.connected();
                }
                continue;
            }
            let (snapshot, row) = frame.book(cfg.market, wire, ticker, previous, at)?;
            previous = row.id.number();
            if ticker {
                sink.observe(row, received).await?;
            } else {
                sink.l2(snapshot, row, None, received).await?;
                if snapshot {
                    sink.connected();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "opens public KuCoin spot and futures WebSockets"]
    async fn live_kucoin_books() -> Result<()> {
        let api = Kucoin::new()?;
        for (market, wire) in [(Market::Spot, "BTC-USDT"), (Market::Futures, "XBTUSDTM")] {
            for ticker in [false, true] {
                timeout(Duration::from_secs(25), live(&api, market, wire, ticker)).await??;
            }
        }
        Ok(())
    }

    async fn live(api: &Kucoin, market: Market, wire: &str, ticker: bool) -> Result<()> {
        let (mut socket, _, _) = api.book_socket(market, wire, ticker).await?;
        let mut previous = None;
        let mut stale = None;
        let mut checked_gap = false;
        let mut updates = 0;
        let mut subscribed = false;
        loop {
            let (message, _, at) = socket.receive_raw().await?;
            let bytes = message.into_data();
            let frame: Frame = serde_json::from_slice(&bytes)?;
            if frame.id == Some("1") {
                ensure!(frame.result == Some(true), "Subscription rejected");
                subscribed = true;
                continue;
            }
            let (snapshot, row) = frame.book(market, wire, ticker, previous, at)?;
            if ticker {
                assert!(snapshot);
                row.validate(Feed::OrderBook)?;
            } else if !snapshot {
                assert!(previous.is_some());
                if !checked_gap && let Some(id) = stale {
                    let replay: Frame = serde_json::from_slice(&bytes)?;
                    if replay.d.as_ref().unwrap().first > id + 1 {
                        let error = replay.book(market, wire, false, stale, at).err().unwrap();
                        assert!(matches!(
                            error.downcast_ref::<BookFault>(),
                            Some(BookFault::Sequence)
                        ));
                        checked_gap = true;
                    }
                }
            }
            stale = previous;
            previous = row.id.number();
            updates += 1;
            if subscribed && ((ticker && updates >= 2) || (checked_gap && updates >= 30)) {
                return Ok(());
            }
        }
    }
}
