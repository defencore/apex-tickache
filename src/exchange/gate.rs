//! Gate API v4. The decimal-size opt-in is essential on both transports:
//! otherwise the venue truncates some futures quantities to whole contracts.
mod observations;

use super::common::{
    Catalog, Client, Instruments, Pairs, Socket, check_trade_amount, decimal, epoch_ms, pace,
};
use super::ticker::{Channels, Output, SocketStream};
use crate::{
    engine::Sink,
    model::{Exchange, Feed, HistoryMode, Market, Subscription, Trade, TradeId, now_ms},
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{StreamExt, stream};
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Mutex, time::timeout};

const API: &str = "https://api.gateio.ws/api/v4";
const DECIMAL: &str = "x-gate-size-decimal";

#[derive(Deserialize)]
struct SpotPair {
    id: String,
    base: String,
    quote: String,
    trade_status: String,
}
#[derive(Deserialize)]
struct Contract {
    name: String,
    status: String,
    in_delisting: bool,
    #[serde(rename = "type")]
    kind: String,
}

fn spot_instruments(body: &[u8]) -> Result<Instruments> {
    let mut pairs = Pairs::default();
    for pair in serde_json::from_slice::<Vec<SpotPair>>(body)? {
        if pair.trade_status == "tradable" {
            pairs.add(&pair.base, &pair.quote, &pair.id);
        }
    }
    Ok(pairs.finish())
}

// Gate Spot appends sub-ms digits to a millisecond string. Futures WS
// uses integer milliseconds, while REST also sends fractional Unix seconds
// in create_time_ms. Parse the original JSON digits to avoid rounding ties.
fn trade_time(raw: &RawValue) -> Result<u64> {
    let value = raw.get().trim_matches('"');
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    ensure!(
        fraction.bytes().all(|c| c.is_ascii_digit()),
        "Invalid Gate trade timestamp"
    );
    let integer = whole.parse::<u64>()?;
    let ms = epoch_ms(integer)?;
    if integer < 10_000_000_000 {
        Ok(ms
            + fraction
                .bytes()
                .take(3)
                .zip([100, 10, 1])
                .map(|(c, scale)| u64::from(c - b'0') * scale)
                .sum::<u64>())
    } else {
        Ok(ms)
    }
}

#[derive(Deserialize)]
struct Fill<'a> {
    #[serde(borrow)]
    id: &'a RawValue,
    #[serde(borrow)]
    create_time_ms: &'a RawValue,
    price: String,
    currency_pair: Option<&'a str>,
    side: Option<&'a str>,
    amount: Option<String>,
    contract: Option<&'a str>,
    size: Option<String>,
}

impl Fill<'_> {
    fn trade(
        self,
        market: Market,
        pair: &str,
        event_ms: Option<u64>,
        received_ms: u64,
    ) -> Result<Trade> {
        let id = self.id.get().trim_matches('"');
        ensure!(
            !id.is_empty() && id.len() <= 20 && id.bytes().all(|c| c.is_ascii_digit()),
            "Invalid Gate trade ID"
        );
        let (quantity, buyer_maker) = match market {
            Market::Spot => {
                ensure!(
                    self.currency_pair == Some(pair),
                    "Unexpected Gate currency pair"
                );
                let sell = match self.side {
                    Some("buy") => false,
                    Some("sell") => true,
                    _ => bail!("Invalid Gate taker side"),
                };
                (self.amount.context("Missing Gate amount")?, sell)
            }
            Market::Futures => {
                ensure!(self.contract == Some(pair), "Unexpected Gate contract");
                signed_size(self.size.context("Missing Gate contract size")?)
            }
        };
        check_trade_amount(&quantity)?;
        check_trade_amount(&self.price)?;
        Ok(Trade {
            id: TradeId::Text(id.into()),
            recovered: event_ms.is_none(),
            quantity_unit: (market == Market::Futures).then(|| "contracts".into()),
            trade_count: None,
            price: self.price,
            quantity,
            quote_quantity: None,
            is_rpi_trade: None,
            buyer_maker,
            trade_ms: trade_time(self.create_time_ms)?,
            event_ms,
            received_ms,
            first_id: None,
            last_id: None,
        })
    }
}

fn signed_size(mut size: String) -> (String, bool) {
    let sell = size.starts_with('-');
    if sell {
        size.remove(0);
    }
    (size, sell)
}

#[derive(Deserialize)]
struct Packet<'a> {
    channel: &'a str,
    event: &'a str,
    time_ms: u64,
    #[serde(borrow)]
    result: Option<&'a RawValue>,
    error: Option<&'a RawValue>,
}

pub struct Gate {
    client: Client,
    spot: Catalog,
    futures: Catalog,
    next_request: Mutex<Instant>,
    channels: Channels,
}

impl Gate {
    fn endpoint(market: Market) -> (&'static str, &'static str) {
        match market {
            Market::Spot => ("wss://api.gateio.ws/ws/v4/", "spot"),
            Market::Futures => ("wss://fx-ws.gateio.ws/v4/ws/usdt", "futures"),
        }
    }

    pub fn new() -> Result<Self> {
        Ok(Self {
            client: Client::new("gate")?,
            spot: Catalog::default(),
            futures: Catalog::default(),
            next_request: Mutex::new(Instant::now()),
            channels: Channels::default(),
        })
    }

    async fn get(&self, path: &str) -> Result<super::common::TimedBody> {
        pace(&self.next_request, Duration::from_millis(125)).await;
        self.client
            .get_header_timed(&format!("{API}/{path}"), DECIMAL, "1", 256 << 10, None)
            .await
    }

    async fn catalog_page(&self, path: &str) -> Result<Vec<u8>> {
        self.client
            .get_catalog(
                &format!("{API}/{path}"),
                &self.next_request,
                Duration::from_millis(125),
            )
            .await
            .with_context(|| format!("Gate catalog request failed for {path}"))
    }

    // The full USDT contract catalog can exceed a megabyte uncompressed.
    // Bound transfer time per page and pace these requests alongside history.
    async fn contracts(&self) -> Result<Instruments> {
        const PAGE: usize = 100;
        let mut pages = stream::iter(0..64)
            .map(|page| async move {
                let path = format!("futures/usdt/contracts?limit={PAGE}&offset={}", page * PAGE);
                let body = self.catalog_page(&path).await?;
                tokio::task::spawn_blocking(move || serde_json::from_slice::<Vec<Contract>>(&body))
                    .await?
                    .context("Invalid Gate contract page")
            })
            .buffered(4);
        let mut pairs = Pairs::default();
        let mut names = HashSet::new();
        while let Some(result) = pages.next().await {
            let contracts = result?;
            ensure!(contracts.len() <= PAGE, "Oversized Gate contract page");
            let last = contracts.len() < PAGE;
            for item in contracts {
                if item.status == "trading"
                    && !item.in_delisting
                    && item.kind == "direct"
                    && let Some(base) = item.name.strip_suffix("_USDT")
                {
                    pairs.add(base, "USDT", &item.name);
                }
                ensure!(names.insert(item.name), "Overlapping Gate contract pages");
            }
            if last {
                return Ok(pairs.finish());
            }
        }
        bail!("Gate contract catalog exceeded the page limit")
    }

    async fn catalog(&self, market: Market) -> Result<Arc<Instruments>> {
        match market {
            Market::Spot => {
                self.spot
                    .load(async {
                        let body = self.catalog_page("spot/currency_pairs").await?;
                        tokio::task::spawn_blocking(move || spot_instruments(&body)).await?
                    })
                    .await
            }
            Market::Futures => {
                self.futures
                    .load(async {
                        timeout(Duration::from_secs(60), self.contracts())
                            .await
                            .context("Gate contract catalog timed out")?
                    })
                    .await
            }
        }
    }

    async fn pair(&self, config: &Subscription) -> Result<String> {
        self.catalog(config.market)
            .await?
            .get(&config.symbol)
            .cloned()
            .context("Unknown Gate instrument")
    }
}

#[async_trait::async_trait]
impl Exchange for Gate {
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
        self.pair(config).await
    }

    async fn pairs(&self, market: Market) -> Result<Vec<String>> {
        Ok(self.catalog(market).await?.keys().cloned().collect())
    }

    fn history_mode(&self, _market: Market, feed: Feed) -> HistoryMode {
        if feed == Feed::Trades {
            HistoryMode::Paged
        } else {
            HistoryMode::None
        }
    }

    async fn history_with_anchor(
        &self,
        config: &Subscription,
        cursor: &TradeId,
    ) -> Result<Vec<Trade>> {
        self.history_page(config, Some(cursor)).await
    }

    async fn history(&self, config: &Subscription, before: Option<&TradeId>) -> Result<Vec<Trade>> {
        let mut rows = self.history_page(config, before).await?;
        if let Some(cursor) = before {
            ensure!(
                rows.first().is_some_and(|r| &r.id == cursor),
                "Gate history does not cover the requested cursor"
            );
            rows.remove(0);
        }
        Ok(rows)
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        let pair = self.pair(config).await?;
        self.channels.stream::<Self>(config, pair, sink).await
    }
}

impl Gate {
    async fn history_page(
        &self,
        config: &Subscription,
        before: Option<&TradeId>,
    ) -> Result<Vec<Trade>> {
        ensure!(
            config.feed == Feed::Trades,
            "Gate history requires a trade stream"
        );
        let pair = self.pair(config).await?;
        let route = match config.market {
            Market::Spot => "spot/trades?currency_pair",
            Market::Futures => "futures/usdt/trades?contract",
        };
        // Request the cursor too. A lagging history replica or an ignored
        // cursor must never turn incomplete history into verified coverage.
        let path = match before {
            Some(TradeId::Text(id)) => {
                let upper = id
                    .parse::<u64>()?
                    .checked_add(1)
                    .context("Invalid Gate cursor")?;
                format!("{route}={pair}&limit=101&reverse=true&last_id={upper}")
            }
            Some(_) => bail!("Invalid Gate trade ID"),
            None => format!("{route}={pair}&limit=100"),
        };
        let (body, _, received) = self
            .get(&path)
            .await
            .context("Fetching Gate trade history")?;
        let fills: Vec<Fill<'_>> = serde_json::from_slice(&body)?;
        ensure!(fills.len() <= 101, "Oversized Gate history page");
        let mut previous = None;
        let mut rows = Vec::with_capacity(fills.len());
        for fill in fills {
            let id = fill.id.get().trim_matches('"').parse::<u64>()?;
            let row = fill.trade(config.market, &pair, None, received)?;
            if let Some((last_id, last_ms)) = previous.replace((id, row.trade_ms)) {
                ensure!(
                    id < last_id && row.trade_ms <= last_ms,
                    "Unordered Gate trade history"
                );
            }
            rows.push(row);
        }
        Ok(rows)
    }
}

impl SocketStream for Gate {
    async fn pump(
        config: &Subscription,
        pair: String,
        next: &Mutex<Instant>,
        mut output: Output<'_>,
    ) -> Result<()> {
        let (url, market) = Self::endpoint(config.market);
        let channel = match config.feed {
            Feed::Trades => "trades",
            Feed::OrderBook => "order_book",
            Feed::OrderBookL2 => "obu",
            Feed::BookTicker => "book_ticker",
            Feed::MarkPrice | Feed::OpenInterest => "tickers",
            Feed::Liquidations => "public_liquidates",
            _ => bail!("Unsupported Gate feed"),
        };
        let channel = format!("{market}.{channel}");
        let pong = format!("{market}.pong");
        let mut depth = (config.feed == Feed::OrderBookL2)
            .then(|| observations::Depth::new(&pair, config.market));
        let payload = if let Some(book) = &depth {
            ensure!(
                config.update_ms.unwrap_or(100) == 100,
                "Unsupported Gate L2 interval"
            );
            json!([book.stream])
        } else if config.feed == Feed::OrderBook {
            let interval = match config.market {
                Market::Spot => format!("{}ms", config.update_ms.unwrap_or(100)),
                Market::Futures => "0".into(),
            };
            json!([pair, config.depth.unwrap_or(5).to_string(), interval])
        } else {
            json!([pair])
        };
        pace(next, Duration::from_millis(250)).await;
        let mut socket = Socket::connect_with_header(url, DECIMAL, "1").await?;
        let subscribe = json!({
            "time": now_ms()/1000,
            "channel": channel,
            "event": "subscribe",
            "payload": payload
        });
        socket.send(subscribe.to_string()).await?;
        let mut connected = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let (text, received, received_ms) = if !connected {
                tokio::time::timeout_at(deadline, socket.receive())
                    .await
                    .context("Gate subscription or initial snapshot timed out")??
            } else {
                match timeout(Duration::from_secs(20), socket.receive()).await {
                    Ok(frame) => frame?,
                    Err(_) => {
                        socket
                            .send(
                                json!({"time":now_ms()/1000,"channel":format!("{market}.ping")})
                                    .to_string(),
                            )
                            .await?;
                        timeout(Duration::from_secs(10), socket.receive())
                            .await
                            .context("Gate heartbeat timed out")??
                    }
                }
            };
            let packet: Packet<'_> = serde_json::from_str(&text)?;
            ensure!(packet.error.is_none(), "Gate rejected the request");
            if connected && packet.channel == pong {
                continue;
            }
            ensure!(packet.channel == channel, "Unexpected Gate channel");
            let result = packet.result.context("Missing Gate result")?.get();
            if packet.event == "subscribe" {
                #[derive(Deserialize)]
                struct Ack<'a> {
                    status: &'a str,
                }
                ensure!(
                    serde_json::from_str::<Ack<'_>>(result)?.status == "success",
                    "Gate subscription rejected"
                );
                if depth.is_none() {
                    output.connected();
                    connected = true;
                }
                continue;
            }
            if let Some(book) = &mut depth {
                ensure!(packet.event == "update", "Unexpected Gate depth event");
                let Output::Direct(sink) = &mut output else {
                    bail!("Unexpected shared Gate depth stream");
                };
                let (snapshot, row) = book.apply(result, epoch_ms(packet.time_ms)?, received_ms)?;
                sink.l2(snapshot, row, None, received).await?;
                if !connected {
                    sink.connected();
                    connected = true;
                }
                continue;
            }
            ensure!(connected, "Gate update before subscription acknowledgement");
            let futures_book = config.feed == Feed::OrderBook && config.market == Market::Futures;
            // Only "all" carries a complete futures book. Discard any deltas.
            if futures_book && packet.event == "update" {
                continue;
            }
            ensure!(
                packet.event == if futures_book { "all" } else { "update" },
                "Unexpected Gate update"
            );
            let event_ms = epoch_ms(packet.time_ms)?;
            let sink = match &mut output {
                Output::Direct(sink) => sink,
                Output::Ticker(publisher) => {
                    observations::tickers(
                        publisher,
                        result,
                        &pair,
                        event_ms,
                        received,
                        received_ms,
                    )?;
                    continue;
                }
            };
            if config.feed == Feed::BookTicker {
                if let Some(quote) =
                    observations::quote(result, config.market, &pair, event_ms, received_ms)?
                {
                    sink.observe(quote, received).await?;
                }
            } else if config.feed == Feed::Trades {
                let decode =
                    |fill: Fill<'_>| fill.trade(config.market, &pair, Some(event_ms), received_ms);
                match config.market {
                    Market::Spot => {
                        sink.push(decode(serde_json::from_str(result)?)?, received)
                            .await?
                    }
                    Market::Futures => {
                        for fill in serde_json::from_str::<Vec<Fill<'_>>>(result)? {
                            sink.push(decode(fill)?, received).await?;
                        }
                    }
                }
            } else {
                for observation in
                    observations::decode(result, config, &pair, event_ms, received_ms)?
                {
                    sink.observe(observation, received).await?;
                }
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Withholds one real Gate Spot and Futures order book delta from a second cursor"]
async fn live_gate_l2_continuity() -> Result<()> {
    use crate::engine::BookFault;
    for market in [Market::Spot, Market::Futures] {
        let (url, name) = Gate::endpoint(market);
        let mut socket = Socket::connect_with_header(url, DECIMAL, "1").await?;
        let mut current = observations::Depth::new("BTC_USDT", market);
        let mut behind = observations::Depth::new("BTC_USDT", market);
        let channel = format!("{name}.obu");
        let subscribe = json!({
            "time": now_ms()/1000, "channel": channel,
            "event": "subscribe", "payload": [current.stream]
        });
        socket.send(subscribe.to_string()).await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let mut skipped = false;
        loop {
            let (text, _, received_ms) =
                tokio::time::timeout_at(deadline, socket.receive()).await??;
            let packet: Packet<'_> = serde_json::from_str(&text)?;
            ensure!(
                packet.error.is_none() && packet.channel == channel,
                "Gate subscription failed"
            );
            if packet.event == "subscribe" {
                continue;
            }
            ensure!(packet.event == "update", "Unexpected Gate depth event");
            let result = packet.result.context("Missing Gate result")?.get();
            let event_ms = epoch_ms(packet.time_ms)?;
            let (snapshot, _) = current.apply(result, event_ms, received_ms)?;
            if snapshot {
                behind.apply(result, event_ms, received_ms)?;
                skipped = false;
            } else if skipped {
                let error = behind
                    .apply(result, event_ms, received_ms)
                    .err()
                    .context("Gate accepted a gap")?;
                assert!(matches!(error.downcast_ref(), Some(BookFault::Sequence)));
                break;
            } else {
                skipped = true;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Queries live Gate.io spot and perpetual public history"]
async fn live_gate_history_cursor() -> Result<()> {
    let gate = Gate::new()?;
    for market in [Market::Spot, Market::Futures] {
        let cfg = Subscription {
            exchange: "gate".into(),
            market,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let recent = gate.history(&cfg, None).await?;
        ensure!(recent.len() >= 2, "Insufficient live Gate history");
        let older = gate.history(&cfg, Some(&recent[0].id)).await?;
        let anchored = gate.history_with_anchor(&cfg, &recent[0].id).await?;
        assert_eq!(anchored[0].key(), recent[0].key());
        assert!((recent.len() - 1..=100).contains(&older.len()));
        for (expected, trade) in recent[1..].iter().zip(older) {
            assert_eq!(expected.key(), trade.key());
            assert_eq!(expected.price, trade.price);
            assert_eq!(expected.quantity, trade.quantity);
            assert_eq!(expected.buyer_maker, trade.buyer_maker);
            assert_eq!(
                trade.quantity_unit.as_deref(),
                (market == Market::Futures).then_some("contracts")
            );
            assert!(trade.recovered && trade.event_ms.is_none());
        }
    }
    Ok(())
}
