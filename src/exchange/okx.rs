//! OKX V5 uses the business endpoint for individual fills and the public
//! endpoint for aggregates, order books and swap market data.
mod observations;

use super::common::{Catalog, Client, Socket, check_trade_amount, epoch_ms, pace};
use super::shared;
use crate::{
    engine::Sink,
    model::{Exchange, Feed, HistoryMode, Market, Subscription, Trade, TradeId, normalize_symbol},
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::Mutex,
    time::{timeout, timeout_at},
};

const SPOT: &str = "https://openapi.okx.com/api/v5/public/instruments?instType=SPOT";
const SWAPS: &str = "https://openapi.okx.com/api/v5/public/instruments?instType=SWAP";
const HISTORY: &str = "https://openapi.okx.com/api/v5/market/history-trades";
const PAGE_SIZE: usize = 100;
const PUBLIC: &str = "wss://ws.okx.com/ws/v5/public";

fn endpoint(feed: Feed) -> (&'static str, &'static str) {
    match feed {
        Feed::Trades => ("wss://ws.okx.com/ws/v5/business", "trades-all"),
        Feed::AggTrades => (PUBLIC, "trades"),
        Feed::OrderBook => (PUBLIC, "books5"),
        Feed::OrderBookL2 => (PUBLIC, "books"),
        Feed::BookTicker => (PUBLIC, "bbo-tbt"),
        Feed::Liquidations => (PUBLIC, "liquidation-orders"),
        Feed::OpenInterest => (PUBLIC, "open-interest"),
        Feed::MarkPrice => (PUBLIC, "mark-price"),
        Feed::Kline => unreachable!("Candles use the shared REST collector"),
    }
}

fn topic(feed: Feed, instrument: &str) -> String {
    // All swap instruments use a single native liquidation topic.
    let target = if feed == Feed::Liquidations {
        "SWAP"
    } else {
        instrument
    };
    format!("{}:{target}", endpoint(feed).1)
}

fn subscription(feed: Feed, instrument: &str) -> String {
    <Okx as shared::Protocol>::command(&topic(feed, instrument), true, None)
}

impl shared::Protocol for Okx {
    const URL: &'static str = PUBLIC;
    const SPACING: Duration = Duration::from_millis(350);
    const PING: &'static str = "ping";

    fn command(topic: &str, subscribe: bool, id: Option<&str>) -> String {
        let (channel, instrument) = topic.split_once(':').expect("OKX topic");
        let key = if channel == "liquidation-orders" {
            "instType"
        } else {
            "instId"
        };
        let op = if subscribe {
            "subscribe"
        } else {
            "unsubscribe"
        };
        let mut command = json!({"op":op,"args":[{"channel":channel,(key):instrument}]});
        if let Some(id) = id {
            command["id"] = json!(id);
        }
        command.to_string()
    }

    fn frame<'a>(text: &'a str, key: &'a mut String) -> Result<shared::Frame<'a>> {
        if text == "pong" {
            return Ok(shared::Frame::Pong);
        }
        #[derive(Deserialize)]
        struct Header<'a> {
            id: Option<&'a str>,
            event: Option<&'a str>,
            action: Option<&'a str>,
            code: Option<&'a str>,
            msg: Option<String>,
            #[serde(borrow)]
            arg: Option<Argument<'a>>,
            #[serde(borrow)]
            data: Option<&'a serde_json::value::RawValue>,
        }
        let header: Header = serde_json::from_str(text)?;
        let topic = if let Some(arg) = header.arg {
            let instrument = if arg.channel == "liquidation-orders" {
                ensure!(
                    arg.inst_type == Some("SWAP"),
                    "Unexpected OKX liquidation market"
                );
                "SWAP"
            } else {
                arg.inst_id.context("Missing OKX instrument")?
            };
            key.clear();
            key.push_str(arg.channel);
            key.push(':');
            key.push_str(instrument);
            Some(key.as_str())
        } else {
            None
        };
        if let Some(code) = header.code.filter(|code| *code != "0") {
            // An invalid channel / instrument can be scoped to one command.
            // Never absorb a rate limit or an unrecognized connection error.
            let msg = header.msg.unwrap_or_default();
            ensure!(
                matches!(header.event, Some("error" | "subscribe"))
                    && matches!(code, "60018" | "51001"),
                "OKX rejected subscription ({code}): {msg}"
            );
            return Ok(shared::Frame::Reply(shared::Reply {
                subscribe: true,
                topic,
                id: header.id,
                rejection: Some(msg),
            }));
        }
        let key = topic.context("Missing OKX channel")?;
        Ok(match header.event {
            None => {
                // Borrow the original array so dispatch slices the socket
                // buffer without copying. Each reader decodes its row type.
                if key.starts_with("books5:") && !matches!(header.action, None | Some("snapshot")) {
                    shared::Frame::InvalidData(key, "Unexpected OKX order book delta")
                } else if let Some(data) = header.data {
                    shared::Frame::Data(key, Some(data.get().as_bytes()))
                } else {
                    shared::Frame::InvalidData(key, "Missing OKX data")
                }
            }
            Some(op @ ("subscribe" | "unsubscribe")) => shared::Frame::Reply(shared::Reply {
                subscribe: op == "subscribe",
                topic: Some(key),
                id: header.id,
                rejection: None,
            }),
            Some(event) => bail!("Unexpected OKX event {event}"),
        })
    }
}

#[derive(Deserialize)]
struct Response<T> {
    code: String,
    msg: String,
    data: Vec<T>,
}

fn response<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<Vec<T>> {
    let response: Response<T> =
        serde_json::from_slice(bytes).context("Invalid OKX REST response")?;
    ensure!(
        response.code == "0",
        "OKX REST request failed ({}): {}",
        response.code,
        response.msg
    );
    Ok(response.data)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Instrument {
    inst_type: String,
    inst_id: String,
    state: String,
}

impl Instrument {
    fn canonical(&self, market: Market) -> Option<String> {
        if self.state != "live" {
            return None;
        }
        let pair = match (market, self.inst_type.as_str()) {
            (Market::Spot, "SPOT") => self.inst_id.as_str(),
            (Market::Futures, "SWAP") => self.inst_id.strip_suffix("-SWAP")?,
            _ => return None,
        };
        let (base, quote) = pair.split_once('-')?;
        let valid =
            |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if !valid(base) || !valid(quote) {
            return None;
        }
        normalize_symbol(pair).ok()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Argument<'a> {
    channel: &'a str,
    inst_id: Option<&'a str>,
    inst_type: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Side {
    Buy,
    Sell,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fill<'a> {
    inst_id: &'a str,
    trade_id: String,
    px: String,
    sz: String,
    side: Side,
    ts: &'a str,
    count: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct Packet<'a, T> {
    event: Option<&'a str>,
    action: Option<&'a str>,
    code: Option<&'a str>,
    msg: Option<String>,
    #[serde(borrow)]
    arg: Option<Argument<'a>>,
    #[serde(default)]
    data: Vec<T>,
}

fn packet<'a, T: Deserialize<'a>>(
    bytes: &'a [u8],
    feed: Feed,
    instrument: &str,
) -> Result<Packet<'a, T>> {
    let packet: Packet<'_, T> =
        serde_json::from_slice(bytes).context("Invalid OKX WebSocket message")?;
    match packet.event {
        None | Some("subscribe") => (),
        Some(event) => bail!(
            "OKX {event} ({}): {}",
            packet.code.unwrap_or_default(),
            packet.msg.as_deref().unwrap_or_default()
        ),
    }
    ensure!(
        packet.code.is_none_or(|code| code == "0"),
        "Rejected OKX subscription"
    );
    let arg = packet.arg.as_ref().context("Missing OKX channel")?;
    ensure!(arg.channel == endpoint(feed).1, "Mismatched OKX channel");
    if feed == Feed::Liquidations {
        ensure!(
            arg.inst_type == Some("SWAP"),
            "Mismatched OKX instrument type"
        );
    } else {
        ensure!(arg.inst_id == Some(instrument), "Mismatched OKX instrument");
    }
    if matches!(feed, Feed::OrderBook | Feed::BookTicker) {
        // books5 and bbo-tbt are snapshot-only. Some frames omit the action.
        ensure!(
            matches!(packet.action, None | Some("snapshot")),
            "Unexpected OKX order book delta"
        );
    }
    ensure!(
        packet.event.is_some() == packet.data.is_empty(),
        "Malformed OKX data packet"
    );
    Ok(packet)
}

fn check_trade_id(id: &str) -> Result<()> {
    ensure!(
        (1..=64).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_digit()),
        "Invalid OKX trade ID"
    );
    Ok(())
}

// Compare decimal cursors without narrowing or rewriting native trade IDs.
fn cursor_key(id: &str) -> (usize, &str) {
    let digits = id.trim_start_matches('0');
    (digits.len(), digits)
}

impl Fill<'_> {
    fn trade(self, instrument: &str, config: &Subscription, received_ms: u64) -> Result<Trade> {
        ensure!(self.inst_id == instrument, "Unexpected OKX instrument");
        check_trade_amount(&self.px)?;
        check_trade_amount(&self.sz)?;
        check_trade_id(&self.trade_id)?;
        let trade_ms = epoch_ms(self.ts.parse().context("Invalid OKX trade timestamp")?)?;
        let (first_id, last_id, trade_count) = match config.feed {
            Feed::Trades => {
                ensure!(
                    self.count.is_none(),
                    "Unexpected OKX aggregate in individual trades"
                );
                (None, None, None)
            }
            Feed::AggTrades => {
                // OKX reports the last underlying fill ID and the number of
                // consecutive matches in this aggregate, not a new sequence.
                let id = self
                    .trade_id
                    .parse::<u64>()
                    .context("Invalid OKX aggregate trade ID")?;
                let count = self
                    .count
                    .context("Missing OKX trade count")?
                    .parse::<u64>()?;
                let first = count
                    .checked_sub(1)
                    .and_then(|n| id.checked_sub(n))
                    .context("Invalid OKX aggregate trade range")?;
                (Some(first), Some(id), Some(count))
            }
            _ => bail!("Expected an OKX trade subscription"),
        };
        Ok(Trade {
            recovered: false,
            id: TradeId::Text(self.trade_id),
            price: self.px,
            // Spot sizes are base units. SWAP sizes are contract counts and
            // must not be reinterpreted as units of the underlying asset.
            quantity: self.sz,
            quantity_unit: (config.market == Market::Futures).then(|| "contracts".into()),
            trade_count,
            quote_quantity: None,
            is_rpi_trade: None,
            buyer_maker: matches!(self.side, Side::Sell),
            trade_ms,
            event_ms: None,
            received_ms,
            first_id,
            last_id,
        })
    }
}

fn instruments(bytes: &[u8], market: Market) -> Result<BTreeMap<String, String>> {
    let mut candidates = BTreeMap::new();
    for item in response::<Instrument>(bytes)? {
        let Some(symbol) = item.canonical(market) else {
            continue;
        };
        // Discard ambiguous symbols instead of choosing a market by API order.
        candidates
            .entry(symbol)
            .and_modify(|slot| *slot = None)
            .or_insert(Some(item.inst_id));
    }
    let pairs: BTreeMap<_, _> = candidates
        .into_iter()
        .filter_map(|(symbol, wire)| Some((symbol, wire?)))
        .collect();
    ensure!(!pairs.is_empty(), "No supported OKX instruments found");
    Ok(pairs)
}

pub struct Okx {
    http: Client,
    spot: Catalog,
    swaps: Catalog,
    next_connection: Arc<Mutex<Instant>>,
    public: shared::Pool,
    liquidations: shared::liquidations::Liquidations,
    next_history: Mutex<Instant>,
}

impl Okx {
    pub fn new() -> Result<Self> {
        Ok(Self {
            http: Client::new("okx")?,
            spot: Catalog::default(),
            swaps: Catalog::default(),
            next_connection: Arc::new(Mutex::new(Instant::now())),
            public: shared::Pool::default(),
            liquidations: Default::default(),
            next_history: Mutex::new(Instant::now()),
        })
    }

    async fn fetch(&self, market: Market) -> Result<BTreeMap<String, String>> {
        let url = match market {
            Market::Spot => SPOT,
            Market::Futures => SWAPS,
        };
        let body = self
            .http
            .get_catalog(url, &self.next_history, Duration::from_millis(125))
            .await?;
        tokio::task::spawn_blocking(move || instruments(&body, market)).await?
    }

    async fn catalog(&self, market: Market) -> Result<Arc<BTreeMap<String, String>>> {
        let cache = match market {
            Market::Spot => &self.spot,
            Market::Futures => &self.swaps,
        };
        cache.load(self.fetch(market)).await
    }

    async fn instrument(&self, config: &Subscription) -> Result<String> {
        self.catalog(config.market)
            .await?
            .get(&config.symbol)
            .cloned()
            .context("Unknown OKX instrument")
    }

    async fn history_page(
        &self,
        instrument: &str,
        cursor: Option<&str>,
    ) -> Result<super::common::TimedBody> {
        let mut url = format!("{HISTORY}?instId={instrument}&type=1&limit={PAGE_SIZE}");
        if let Some(id) = cursor {
            // OKX calls the exclusive upper bound for older trades "after".
            url.push_str("&after=");
            url.push_str(id);
        }
        // Share the 20 requests per 2 seconds IP budget across spot and swaps.
        pace(&self.next_history, Duration::from_millis(125)).await;
        self.http.get_timed(&url, 256 << 10).await
    }
}

#[async_trait::async_trait]
impl Exchange for Okx {
    fn feeds(&self) -> &'static [Feed] {
        &[
            Feed::Trades,
            Feed::AggTrades,
            Feed::OrderBook,
            Feed::Liquidations,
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

    fn history_mode(&self, _market: Market, feed: Feed) -> HistoryMode {
        // History omits the taker order that determines aggregate boundaries.
        match feed {
            Feed::Trades => HistoryMode::Paged,
            _ => HistoryMode::None,
        }
    }

    async fn history_with_anchor(
        &self,
        config: &Subscription,
        cursor: &TradeId,
    ) -> Result<Vec<Trade>> {
        self.history(config, Some(&super::inclusive_cursor(cursor)?))
            .await
    }

    async fn history(&self, config: &Subscription, before: Option<&TradeId>) -> Result<Vec<Trade>> {
        ensure!(
            config.feed == Feed::Trades,
            "OKX history only supports individual trades"
        );
        let cursor = match before {
            Some(TradeId::Text(id)) => {
                check_trade_id(id)?;
                Some(id.as_str())
            }
            Some(_) => bail!("Expected an OKX trade ID string"),
            None => None,
        };
        let instrument = self.instrument(config).await?;
        let (body, _, received_ms) = self.history_page(&instrument, cursor).await?;
        let fills = response::<Fill<'_>>(&body)?;
        ensure!(fills.len() <= PAGE_SIZE, "Oversized OKX history page");
        let mut upper = cursor.map(cursor_key);
        for fill in &fills {
            let key = cursor_key(&fill.trade_id);
            ensure!(
                upper.is_none_or(|bound| key < bound),
                "OKX history did not advance"
            );
            upper = Some(key);
        }
        fills
            .into_iter()
            .map(|fill| {
                let mut trade = fill.trade(&instrument, config, received_ms)?;
                trade.recovered = true;
                Ok(trade)
            })
            .collect()
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        let instrument = self.instrument(config).await?;
        if config.feed == Feed::Liquidations {
            return self
                .liquidations
                .follow::<Self>(instrument, self.next_connection.clone(), sink)
                .await;
        }
        if matches!(
            config.feed,
            Feed::OrderBook | Feed::OpenInterest | Feed::MarkPrice
        ) {
            let mut reader = self.public.listen::<Self>(
                topic(config.feed, &instrument),
                self.next_connection.clone(),
            )?;
            reader.track(sink);
            loop {
                let (payload, received, at) = reader.receive(sink).await?;
                if config.feed == Feed::OrderBook {
                    let row = observations::shared_book(&payload, config, at)?;
                    sink.observe(row, received).await?;
                } else {
                    for row in observations::decode(&payload, config, &instrument, at)? {
                        sink.observe(row, received).await?;
                    }
                }
            }
        }
        let (url, _) = endpoint(config.feed);
        // Both endpoints share OKX's three handshakes per IP per second.
        pace(&self.next_connection, Duration::from_millis(350)).await;
        let mut socket = Socket::connect(url).await?;
        socket.send(subscription(config.feed, &instrument)).await?;

        // OKX's 30-second idle deadline uses text ping/pong, separate from
        // WebSocket control frames. Quiet instruments can stay idle indefinitely.
        let mut first = true;
        let mut pong_due = None;
        let mut last_update = None;
        let needs_snapshot = matches!(config.feed, Feed::OrderBookL2 | Feed::BookTicker);
        let initial_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let (text, received, received_ms) =
                if first || (needs_snapshot && last_update.is_none()) {
                    timeout_at(initial_deadline, socket.receive())
                        .await
                        .context("OKX subscription or initial snapshot timed out")??
                } else if let Some(deadline) = pong_due {
                    timeout_at(deadline, socket.receive())
                        .await
                        .context("OKX heartbeat timed out")??
                } else {
                    match timeout(Duration::from_secs(15), socket.receive()).await {
                        Ok(result) => result?,
                        Err(_) => {
                            socket.send("ping").await?;
                            pong_due = Some(tokio::time::Instant::now() + Duration::from_secs(10));
                            continue;
                        }
                    }
                };
            if !first && text == "pong" {
                pong_due = None;
                continue;
            }
            // A valid first data frame can precede the subscription acknowledgement.
            if config.feed.is_trade() {
                let fills = packet::<Fill<'_>>(text.as_bytes(), config.feed, &instrument)?;
                if first {
                    sink.connected();
                }
                for fill in fills.data {
                    sink.push(fill.trade(&instrument, config, received_ms)?, received)
                        .await?;
                }
            } else {
                let book = observations::book(
                    text.as_bytes(),
                    config,
                    &instrument,
                    received_ms,
                    &mut last_update,
                )?;
                if first {
                    sink.connected();
                }
                if let Some((snapshot, row)) = book {
                    if config.feed == Feed::OrderBookL2 {
                        sink.l2(snapshot, row, None, received).await?;
                    } else {
                        sink.observe(row, received).await?;
                    }
                }
            }
            first = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn captured_books_preserve_levels_and_route_identity() -> Result<()> {
        use serde_json::Value;
        let capture: Value = serde_json::from_str(include_str!("../../web/schemas.json"))?;
        for (name, market, wire) in [
            ("spot", Market::Spot, "BTC-USDT"),
            ("futures", Market::Futures, "BTC-USDT-SWAP"),
        ] {
            let config = Subscription {
                exchange: "okx".into(),
                market,
                symbol: "BTCUSDT".into(),
                feed: Feed::OrderBook,
                depth: Some(5),
                update_ms: None,
                kline_interval: None,
                interval_minutes: 1,
                retention_hours: 1,
            };
            let example = &capture["okx"][format!("{name}.order_book")]["example"];
            let raw = tokio_tungstenite::tungstenite::Bytes::copy_from_slice(
                example["original"].as_str().unwrap().as_bytes(),
            );
            let original = std::str::from_utf8(&raw)?;
            let expected: Value = serde_json::from_str(example["row"].as_str().unwrap())?;
            let at = example["received_ms"].as_u64().unwrap();
            let mut key = String::new();
            let shared::Frame::Data(route, Some(data)) =
                <Okx as shared::Protocol>::frame(original, &mut key)?
            else {
                bail!("Expected an OKX books5 array");
            };
            assert_eq!(route, topic(config.feed, wire));
            let routed = observations::shared_book(&raw.slice_ref(data), &config, at)?;
            routed.validate(config.feed)?;
            assert_eq!(serde_json::to_value(routed)?, expected);
            let (snapshot, row) =
                observations::book(original.as_bytes(), &config, wire, at, &mut None)?.unwrap();
            assert!(snapshot);
            row.validate(config.feed)?;
            assert_eq!(serde_json::to_value(row)?, expected);

            let mut incomplete: Value = serde_json::from_str(original)?;
            incomplete["action"] = json!("update");
            let unexpected = serde_json::to_string(&incomplete)?;
            assert!(matches!(
                <Okx as shared::Protocol>::frame(&unexpected, &mut key)?,
                shared::Frame::InvalidData(k, _) if k == topic(config.feed, wire)
            ));
            incomplete.as_object_mut().unwrap().remove("action");
            incomplete["data"][0]["asks"][0]
                .as_array_mut()
                .unwrap()
                .pop();
            assert!(
                observations::shared_book(&serde_json::to_vec(&incomplete["data"])?, &config, at)
                    .is_err()
            );
            assert!(
                observations::book(
                    &serde_json::to_vec(&incomplete)?,
                    &config,
                    wire,
                    at,
                    &mut None
                )
                .is_err()
            );

            let config = Subscription {
                feed: Feed::OrderBookL2,
                depth: Some(400),
                ..config
            };
            let update = &capture["okx"][format!("{name}.order_book_l2")]["example"];
            let payload = update["original"].as_str().unwrap().as_bytes();
            let source: Value = serde_json::from_slice(payload)?;
            let original = &source["data"][0];
            let mut cursor = original["prevSeqId"].as_u64();
            let (snapshot, row) = observations::book(
                payload,
                &config,
                wire,
                update["received_ms"].as_u64().unwrap(),
                &mut cursor,
            )?
            .unwrap();
            assert!(!snapshot);
            assert_eq!(cursor, original["seqId"].as_u64());
            let decoded = serde_json::to_value(row)?;
            for side in ["bids", "asks"] {
                let levels = original[side].as_array().unwrap();
                let output = decoded[side].as_array().unwrap();
                assert_eq!(levels.len(), output.len());
                for (before, after) in levels.iter().zip(output) {
                    assert_eq!(&before.as_array().unwrap()[..2], after.as_array().unwrap());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn shared_swap_arrays_keep_captured_identity_and_timestamps() -> Result<()> {
        use serde_json::Value;
        let capture: Value = serde_json::from_str(include_str!("../../web/schemas.json"))?;
        for (feed, label) in [
            (Feed::OpenInterest, "futures.open_interest"),
            (Feed::MarkPrice, "futures.mark_price"),
        ] {
            let config = Subscription {
                exchange: "okx".into(),
                market: Market::Futures,
                symbol: "BTCUSDT".into(),
                feed,
                depth: None,
                update_ms: None,
                kline_interval: None,
                interval_minutes: 1,
                retention_hours: 1,
            };
            let example = &capture["okx"][label]["example"];
            let original = example["original"].as_str().unwrap();
            let expected: Value = serde_json::from_str(example["row"].as_str().unwrap())?;
            let at = example["received_ms"].as_u64().unwrap();
            let mut key = String::new();
            let shared::Frame::Data(route, Some(data)) =
                <Okx as shared::Protocol>::frame(original, &mut key)?
            else {
                bail!("Expected a routed OKX swap update");
            };
            assert_eq!(route, topic(feed, "BTC-USDT-SWAP"));
            let rows = observations::decode(data, &config, "BTC-USDT-SWAP", at)?;
            assert_eq!(rows.len(), 1);
            rows[0].validate(feed)?;
            assert_eq!(serde_json::to_value(&rows[0])?, expected);
            assert!(observations::decode(data, &config, "ETH-USDT-SWAP", at).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Withholds a real OKX order book delta from a second cursor"]
    async fn live_okx_l2_continuity() -> Result<()> {
        let config = Subscription {
            exchange: "okx".into(),
            market: Market::Spot,
            symbol: "BTCUSDT".into(),
            feed: Feed::OrderBookL2,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: Some(400),
            update_ms: None,
        };
        let mut socket = Socket::connect(PUBLIC).await?;
        socket.send(subscription(config.feed, "BTC-USDT")).await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        let (mut current, mut behind) = (None, None);
        loop {
            let (text, _, ms) = timeout_at(deadline, socket.receive()).await??;
            let read = |cursor: &mut Option<u64>| {
                observations::book(text.as_bytes(), &config, "BTC-USDT", ms, cursor)
            };
            let before = current;
            if let Some((snapshot, _)) = read(&mut current)? {
                if snapshot {
                    behind = current;
                } else if behind != before {
                    let error = read(&mut behind).unwrap_err();
                    assert!(matches!(
                        error.downcast_ref(),
                        Some(crate::engine::BookFault::Sequence)
                    ));
                    return Ok(());
                }
            }
        }
    }

    #[tokio::test]
    #[ignore = "Queries live OKX spot and swap trade history"]
    async fn live_history_cursor_and_fill_identity() -> Result<()> {
        let client = Okx::new()?;
        for market in [Market::Spot, Market::Futures] {
            let config = Subscription {
                exchange: "okx".into(),
                market,
                symbol: "BTCUSDT".into(),
                feed: Feed::Trades,
                kline_interval: None,
                interval_minutes: 15,
                retention_hours: 48,
                depth: None,
                update_ms: None,
            };
            let instrument = client.instrument(&config).await?;
            let (body, _, _) = client.history_page(&instrument, None).await?;
            let latest = response::<Fill<'_>>(&body)?;
            ensure!(latest.len() >= 4, "Too few recent OKX fills");

            // An interior cursor gives a stable overlap even as new trades arrive.
            let index = latest.len() / 2;
            let cursor = TradeId::Text(latest[index].trade_id.clone());
            let anchored = client.history_with_anchor(&config, &cursor).await?;
            assert_eq!(anchored[0].id, cursor);
            assert_eq!(anchored[0].trade_ms, latest[index].ts.parse::<u64>()?);
            let expected = &latest[index + 1..];
            let start = crate::model::now_ms();
            let older = client.history(&config, Some(&cursor)).await?;
            let end = crate::model::now_ms();
            assert!((expected.len()..=PAGE_SIZE).contains(&older.len()));
            for (raw, row) in expected.iter().zip(&older) {
                assert_eq!(row.id, TradeId::Text(raw.trade_id.clone()));
                assert_eq!(row.trade_ms, raw.ts.parse::<u64>()?);
                assert_eq!(row.price, raw.px);
                assert_eq!(row.quantity, raw.sz);
                assert_eq!(
                    row.quantity_unit.as_deref(),
                    (market == Market::Futures).then_some("contracts")
                );
                assert_eq!(row.buyer_maker, matches!(raw.side, Side::Sell));
                assert!(row.recovered && row.trade_count.is_none() && row.event_ms.is_none());
                assert!((start..=end).contains(&row.received_ms));
            }
        }
        Ok(())
    }

    #[test]
    fn individual_and_aggregated_fills_use_distinct_okx_channels() {
        assert_eq!(
            endpoint(Feed::Trades),
            ("wss://ws.okx.com/ws/v5/business", "trades-all")
        );
        assert_eq!(
            endpoint(Feed::AggTrades),
            ("wss://ws.okx.com/ws/v5/public", "trades")
        );
    }

    #[test]
    fn only_liquidations_subscribe_to_the_entire_swap_market() -> Result<()> {
        for (feed, channel) in [
            (Feed::OrderBook, "books5"),
            (Feed::OrderBookL2, "books"),
            (Feed::BookTicker, "bbo-tbt"),
            (Feed::OpenInterest, "open-interest"),
            (Feed::MarkPrice, "mark-price"),
            (Feed::Liquidations, "liquidation-orders"),
        ] {
            assert_eq!(endpoint(feed), (PUBLIC, channel));
            let request: serde_json::Value =
                serde_json::from_str(&subscription(feed, "BTC-USDT-SWAP"))?;
            let expected = if feed == Feed::Liquidations {
                json!({"channel": channel, "instType":"SWAP"})
            } else {
                json!({"channel": channel, "instId":"BTC-USDT-SWAP"})
            };
            assert_eq!(request, json!({"op":"subscribe", "args":[expected]}));
        }
        Ok(())
    }
}
