//! Bitget V3 public channels and V2 native execution history.
use super::common::{
    Catalog, Client, Instruments, Pairs, Socket, check_trade_amount, epoch_ms, pace,
};
use super::shared::liquidations;
use super::ticker::{Channels, Output, SocketStream, Tick};
use crate::{
    engine::{BookFault, Sink},
    model::{
        Exchange, Feed, HistoryMode, Market, MarketData, Observation, Subscription, Trade, TradeId,
    },
};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::Mutex,
    time::{MissedTickBehavior, interval, sleep},
};

const REST: &str = "https://api.bitget.com/api/v2";
const PUBLIC: &str = "wss://ws.bitget.com/v3/ws/public";
const PAGE_SIZE: usize = 100;

#[derive(Deserialize)]
struct Response<T> {
    code: String,
    msg: String,
    data: Option<Vec<T>>,
}

fn decode<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<Vec<T>> {
    let response: Response<T> = serde_json::from_slice(body).context("Invalid Bitget response")?;
    ensure!(
        response.code == "00000",
        "Bitget error {}: {}",
        response.code,
        response.msg
    );
    response.data.context("Missing Bitget response data")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Instrument<'a> {
    symbol: &'a str,
    base_coin: &'a str,
    quote_coin: &'a str,
    status: Option<&'a str>,
    symbol_type: Option<&'a str>,
    symbol_status: Option<&'a str>,
}

fn instruments(body: &[u8], market: Market) -> Result<Instruments> {
    let mut pairs = Pairs::default();
    for item in decode::<Instrument>(body)? {
        let active = match market {
            Market::Spot => item.status == Some("online"),
            Market::Futures => {
                item.symbol_type == Some("perpetual")
                    && item.symbol_status == Some("normal")
                    && item.quote_coin == "USDT"
            }
        };
        if active {
            pairs.add(item.base_coin, item.quote_coin, item.symbol);
        }
    }
    Ok(pairs.finish())
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Side {
    #[serde(alias = "Buy")]
    Buy,
    #[serde(alias = "Sell")]
    Sell,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Rpi {
    Yes,
    No,
}

// Both transports carry the same execution ID. "L" on the socket is a
// correlation ID, so it must not be used for deduplication or pagination.
#[derive(Deserialize)]
struct Fill<'a> {
    #[serde(alias = "tradeId")]
    i: String,
    #[serde(alias = "price")]
    p: String,
    #[serde(alias = "size")]
    v: String,
    #[serde(rename = "S", alias = "side")]
    side: Side,
    #[serde(rename = "T", alias = "ts")]
    time: &'a str,
    #[serde(rename = "isRPI")]
    rpi: Option<Rpi>,
    symbol: Option<&'a str>,
}

impl Fill<'_> {
    fn trade(self, event_ms: Option<u64>, received_ms: u64) -> Result<Trade> {
        ensure!(
            !self.i.is_empty() && self.i.len() <= 32 && self.i.bytes().all(|b| b.is_ascii_digit()),
            "Invalid Bitget execution ID"
        );
        check_trade_amount(&self.p)?;
        check_trade_amount(&self.v)?;
        Ok(Trade {
            id: TradeId::Text(self.i),
            recovered: event_ms.is_none(),
            quantity_unit: None,
            trade_count: None,
            price: self.p,
            quantity: self.v,
            quote_quantity: None,
            is_rpi_trade: self.rpi.map(|v| matches!(v, Rpi::Yes)),
            buyer_maker: matches!(self.side, Side::Sell),
            trade_ms: epoch_ms(self.time.parse()?)?,
            event_ms,
            received_ms,
            first_id: None,
            last_id: None,
        })
    }
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Channel<'a> {
    inst_type: &'a str,
    topic: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    symbol: Option<&'a str>,
}

#[derive(Deserialize)]
struct Frame<'a> {
    event: Option<&'a str>,
    msg: Option<&'a str>,
    action: Option<&'a str>,
    #[serde(borrow)]
    arg: Option<Channel<'a>>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    ts: Option<u64>,
}

#[derive(Deserialize)]
struct Book<'a> {
    a: Vec<[String; 2]>,
    b: Vec<[String; 2]>,
    ts: &'a str,
    // The V3 reference lists strings while live channels also send integers.
    // Keep the original text for the archive without a floating point conversion.
    #[serde(borrow)]
    seq: &'a RawValue,
    #[serde(borrow)]
    pseq: Option<&'a RawValue>,
}

#[derive(Default)]
struct BookSequence {
    last: Option<u64>,
    after_snapshot: bool,
}

impl BookSequence {
    fn accept(&mut self, snapshot: bool, book: &Book<'_>) -> Result<bool> {
        let seq = book.seq.get().trim_matches('"').parse::<u64>()?;
        if !snapshot {
            let last = self.last.context(BookFault::Sequence)?;
            let previous = book
                .pseq
                .context(BookFault::Sequence)?
                .get()
                .trim_matches('"')
                .parse::<u64>()?;
            // The first delta can overlap the initial snapshot. Subsequent
            // updates must link exactly. A service reset requires a fresh seed.
            if self.after_snapshot {
                ensure!(previous <= last && last <= seq, BookFault::Sequence);
            } else {
                ensure!(previous == last && seq > last, BookFault::Sequence);
            }
            if seq == last {
                self.after_snapshot = false;
                return Ok(false);
            }
        }
        self.last = Some(seq);
        self.after_snapshot = snapshot;
        Ok(true)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ticker {
    open_interest: String,
    mark_price: String,
    index_price: Option<String>,
    funding_rate: Option<String>,
    next_funding_time: Option<String>,
}

#[derive(Deserialize)]
struct Liquidation<'a> {
    symbol: &'a str,
    side: Side,
    price: &'a str,
    amount: &'a str,
    ts: &'a str,
}

async fn deliver(
    output: &mut Output<'_>,
    config: &Subscription,
    frame: Frame<'_>,
    received: Instant,
    received_ms: u64,
    sequence: &mut BookSequence,
) -> Result<()> {
    let data = frame.data.context("Missing Bitget stream payload")?.get();
    let event = epoch_ms(frame.ts.context("Missing Bitget publication time")?)?;
    let sink = match output {
        Output::Direct(sink) => sink,
        Output::Ticker(publisher) => {
            let [ticker]: [Ticker; 1] = serde_json::from_str(data)?;
            // Bitget supplies a publication time only.
            publisher.publish(Tick {
                received,
                received_ms,
                source_ms: Some(event),
                event_ms: None,
                open_interest: MarketData::OpenInterest {
                    open_interest: ticker.open_interest,
                    quantity_unit: "base".into(),
                },
                mark_price: MarketData::MarkPrice {
                    mark_price: ticker.mark_price,
                    index_price: ticker.index_price.filter(|v| !v.is_empty()),
                    funding_rate: ticker.funding_rate.filter(|v| !v.is_empty()),
                    next_funding_ms: ticker
                        .next_funding_time
                        .filter(|v| !v.is_empty())
                        .map(|v| epoch_ms(v.parse()?))
                        .transpose()?,
                },
            });
            return Ok(());
        }
    };
    match config.feed {
        Feed::Trades => {
            // Ignore any initial historical snapshot. Recovery uses the paged
            // API, and only incremental fills belong in live timing samples.
            if frame.action == Some("snapshot") {
                return Ok(());
            }
            ensure!(
                frame.action == Some("update"),
                "Expected Bitget trade update"
            );
            let fills: Vec<Fill> = serde_json::from_str(data)?;
            // Each publicTrade message is newest first, including ties.
            for fill in fills.into_iter().rev() {
                sink.push(fill.trade(Some(event), received_ms)?, received)
                    .await?;
            }
        }
        Feed::OrderBook | Feed::OrderBookL2 | Feed::BookTicker => {
            let snapshot = match frame.action {
                Some("snapshot") => true,
                Some("update") if config.feed == Feed::OrderBookL2 => false,
                _ => bail!("Unexpected Bitget depth action"),
            };
            let [book]: [Book; 1] = serde_json::from_str(data)?;
            if snapshot {
                let depth = match config.feed {
                    Feed::BookTicker => 1,
                    Feed::OrderBook => 5,
                    Feed::OrderBookL2 if config.depth == Some(200) => 1000,
                    _ => 50,
                };
                ensure!(
                    book.b.len().max(book.a.len()) <= depth,
                    "Oversized Bitget book snapshot"
                );
            }
            if !sequence.accept(snapshot, &book)? {
                return Ok(());
            }
            let row = Observation {
                id: TradeId::Text(book.seq.get().trim_matches('"').into()),
                source_ms: Some(epoch_ms(book.ts.parse()?)?),
                event_ms: Some(event),
                received_ms,
                data: MarketData::OrderBook {
                    bids: book.b,
                    asks: book.a,
                    quantity_unit: "base".into(),
                },
            };
            if config.feed == Feed::OrderBookL2 {
                sink.l2(snapshot, row, None, received).await?;
            } else {
                sink.observe(row, received).await?;
            }
        }
        _ => bail!("Unsupported Bitget feed"),
    }
    Ok(())
}

pub struct Bitget {
    client: Client,
    spot: Catalog,
    futures: Catalog,
    next_request: Mutex<Instant>,
    channels: Channels,
    liquidations: liquidations::Liquidations,
}

impl Bitget {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: Client::new("bitget")?,
            spot: Catalog::default(),
            futures: Catalog::default(),
            next_request: Mutex::new(Instant::now()),
            channels: Channels::default(),
            liquidations: Default::default(),
        })
    }

    async fn get(&self, path: &str, max_bytes: usize) -> Result<super::common::TimedBody> {
        pace(&self.next_request, Duration::from_millis(125)).await;
        self.client
            .get_timed(&format!("{REST}/{path}"), max_bytes)
            .await
    }

    async fn catalog(&self, market: Market) -> Result<Arc<Instruments>> {
        let (catalog, path) = match market {
            Market::Spot => (&self.spot, "spot/public/symbols"),
            Market::Futures => (
                &self.futures,
                "mix/market/contracts?productType=USDT-FUTURES",
            ),
        };
        catalog
            .load(async {
                let url = format!("{REST}/{path}");
                let body = self
                    .client
                    .get_catalog(&url, &self.next_request, Duration::from_millis(125))
                    .await?;
                tokio::task::spawn_blocking(move || instruments(&body, market)).await?
            })
            .await
    }

    async fn symbol(&self, config: &Subscription) -> Result<String> {
        self.catalog(config.market)
            .await?
            .get(&config.symbol)
            .cloned()
            .context("Unknown Bitget instrument")
    }
}

#[async_trait::async_trait]
impl Exchange for Bitget {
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
        self.symbol(config).await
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
        self.history(config, Some(&super::inclusive_cursor(cursor)?))
            .await
    }

    async fn history(&self, config: &Subscription, before: Option<&TradeId>) -> Result<Vec<Trade>> {
        ensure!(
            config.feed == Feed::Trades,
            "Bitget history requires individual trades"
        );
        let symbol = self.symbol(config).await?;
        let mut path = match config.market {
            Market::Spot => format!("spot/market/fills-history?symbol={symbol}&limit={PAGE_SIZE}"),
            Market::Futures => format!(
                "mix/market/fills-history?symbol={symbol}&productType=USDT-FUTURES&limit={PAGE_SIZE}"
            ),
        };
        let mut upper = match before {
            Some(TradeId::Text(cursor)) => {
                let id = cursor.parse::<u128>()?;
                path.push_str("&idLessThan=");
                path.push_str(cursor);
                Some(id)
            }
            Some(_) => bail!("Expected a Bitget trade ID string"),
            None => None,
        };
        let (body, _, received_ms) = self.get(&path, 128 << 10).await?;
        let fills = decode::<Fill>(&body)?;
        ensure!(fills.len() <= PAGE_SIZE, "Oversized Bitget history page");
        let mut rows = Vec::with_capacity(fills.len());
        for fill in fills {
            ensure!(
                fill.symbol == Some(symbol.as_str()),
                "Wrong symbol in Bitget history"
            );
            let id = fill.i.parse::<u128>()?;
            ensure!(
                upper.is_none_or(|limit| id < limit),
                "Bitget history cursor did not advance"
            );
            upper = Some(id);
            rows.push(fill.trade(None, received_ms)?);
        }
        Ok(rows)
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        ensure!(
            self.supports(config.market, config.feed),
            "Unsupported Bitget subscription"
        );
        let wire = self.symbol(config).await?;
        if config.feed == Feed::Liquidations {
            return self
                .liquidations
                .follow::<Self>(wire, self.channels.next.clone(), sink)
                .await;
        }
        self.channels.stream::<Self>(config, wire, sink).await
    }
}

const LIQUIDATIONS: Channel<'static> = Channel {
    inst_type: "usdt-futures",
    topic: "liquidation",
    symbol: None,
};

impl liquidations::Source for Bitget {
    const URL: &'static str = PUBLIC;
    const SPACING: Duration = Duration::from_millis(1100);
    const HEARTBEAT: Duration = Duration::from_secs(30);

    fn subscribe() -> String {
        json!({"op":"subscribe","args":[LIQUIDATIONS]}).to_string()
    }

    fn decode(text: &str, received_ms: u64, targets: &mut liquidations::Targets) -> Result<bool> {
        let frame: Frame = serde_json::from_str(text)?;
        if frame.event == Some("error") {
            bail!(
                "Bitget rejected request: {}",
                frame.msg.unwrap_or("Unknown error")
            );
        }
        ensure!(
            frame.arg.as_ref() == Some(&LIQUIDATIONS),
            "Unexpected Bitget channel"
        );
        if frame.event == Some("subscribe") {
            return Ok(true);
        }
        ensure!(frame.event.is_none(), "Unexpected Bitget message");
        let event = epoch_ms(frame.ts.context("Missing Bitget publication time")?)?;
        let data = frame.data.context("Missing Bitget stream payload")?.get();
        // This product-wide feed reports amounts in USDT and the position
        // side, the opposite of the liquidation order.
        for entry in serde_json::from_str::<Vec<Liquidation>>(data)? {
            let Some(rows) = targets.rows(entry.symbol) else {
                continue;
            };
            let side = match entry.side {
                Side::Buy => "sell",
                Side::Sell => "buy",
            };
            rows.push(Observation {
                id: TradeId::Absent,
                source_ms: Some(epoch_ms(entry.ts.parse()?)?),
                event_ms: Some(event),
                received_ms,
                data: MarketData::Liquidations {
                    side: side.into(),
                    price: entry.price.into(),
                    price_type: "liquidation".into(),
                    quantity: entry.amount.into(),
                    quantity_unit: "quote".into(),
                    average_price: None,
                    filled_quantity: None,
                },
            });
        }
        Ok(false)
    }
}

impl SocketStream for Bitget {
    async fn pump(
        config: &Subscription,
        wire: String,
        next: &Mutex<Instant>,
        mut output: Output<'_>,
    ) -> Result<()> {
        let topic = match config.feed {
            Feed::Trades => "publicTrade",
            Feed::OrderBook => "books5",
            Feed::OrderBookL2 if config.depth == Some(200) => "books",
            Feed::OrderBookL2 => "books50",
            Feed::BookTicker => "books1",
            Feed::OpenInterest | Feed::MarkPrice => "ticker",
            _ => bail!("Unsupported Bitget feed"),
        };
        let channel = Channel {
            inst_type: if config.market == Market::Spot {
                "spot"
            } else {
                "usdt-futures"
            },
            topic,
            symbol: Some(wire.as_str()),
        };
        // The public connection budget is shared across all markets.
        pace(next, Duration::from_millis(1100)).await;
        let mut socket = Socket::connect(PUBLIC).await?;
        socket
            .send(json!({"op":"subscribe","args":[channel]}).to_string())
            .await?;
        let mut heartbeat = interval(Duration::from_secs(30));
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        heartbeat.tick().await;
        let response = Duration::from_secs(10);
        let deadline = sleep(response);
        tokio::pin!(deadline);
        let (mut subscribed, mut waiting) = (false, false);
        let mut sequence = BookSequence::default();
        let needs_snapshot = matches!(config.feed, Feed::OrderBookL2 | Feed::BookTicker);
        loop {
            let (text, received, received_ms) = tokio::select! {
                biased;
                _ = &mut deadline, if !subscribed || waiting || (needs_snapshot && sequence.last.is_none()) => bail!("Bitget subscription, initial snapshot or heartbeat timed out"),
                _ = heartbeat.tick() => {
                    socket.send("ping").await?;
                    waiting = true;
                    deadline.as_mut().reset(tokio::time::Instant::now()+response);
                    continue;
                }
                frame = socket.receive() => frame?,
            };
            if text.as_str() == "pong" {
                waiting = false;
                continue;
            }
            let frame: Frame = serde_json::from_str(text.as_str())?;
            if frame.event == Some("error") {
                bail!(
                    "Bitget rejected request: {}",
                    frame.msg.unwrap_or("Unknown error")
                );
            }
            ensure!(
                frame.arg.as_ref() == Some(&channel),
                "Unexpected Bitget channel"
            );
            if frame.event == Some("subscribe") {
                subscribed = true;
                output.connected();
            } else {
                ensure!(
                    subscribed && frame.event.is_none(),
                    "Unexpected Bitget message"
                );
                deliver(
                    &mut output,
                    config,
                    frame,
                    received,
                    received_ms,
                    &mut sequence,
                )
                .await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "Withholds a real Bitget order book delta from a second cursor"]
    async fn live_bitget_l2_continuity() -> Result<()> {
        let mut socket = Socket::connect(PUBLIC).await?;
        let channel = Channel {
            inst_type: "spot",
            topic: "books50",
            symbol: Some("BTCUSDT"),
        };
        socket
            .send(json!({"op":"subscribe","args":[channel]}).to_string())
            .await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        let (mut current, mut behind) = (BookSequence::default(), BookSequence::default());
        loop {
            let (text, _, _) = tokio::time::timeout_at(deadline, socket.receive()).await??;
            let frame: Frame = serde_json::from_str(&text)?;
            if frame.event == Some("subscribe") {
                continue;
            }
            let [book]: [Book; 1] =
                serde_json::from_str(frame.data.context("Missing depth")?.get())?;
            let snapshot = frame.action == Some("snapshot");
            let before = current.last;
            current.accept(snapshot, &book)?;
            if snapshot || behind.after_snapshot {
                behind.accept(snapshot, &book)?;
            } else if behind.last != before {
                let error = behind.accept(false, &book).unwrap_err();
                assert!(matches!(error.downcast_ref(), Some(BookFault::Sequence)));
                return Ok(());
            }
        }
    }

    #[tokio::test]
    #[ignore = "Uses public Bitget spot and perpetual execution history"]
    async fn live_bitget_history_cursor() -> Result<()> {
        let client = Bitget::new()?;
        for market in [Market::Spot, Market::Futures] {
            let config = Subscription {
                exchange: "bitget".into(),
                market,
                symbol: "BTCUSDT".into(),
                feed: Feed::Trades,
                kline_interval: None,
                interval_minutes: 1,
                retention_hours: 1,
                depth: None,
                update_ms: None,
            };
            let page = client.history(&config, None).await?;
            ensure!(
                page.len() >= 2,
                "Not enough live Bitget trades to check pagination"
            );
            let older = client.history(&config, Some(&page[0].id)).await?;
            let anchored = client.history_with_anchor(&config, &page[0].id).await?;
            assert_eq!(anchored[0].key(), page[0].key());
            ensure!(
                older.len() >= page.len() - 1,
                "Missing Bitget history overlap"
            );
            for (expected, actual) in page[1..].iter().zip(&older) {
                assert_eq!(expected.key(), actual.key());
                assert_eq!(expected.price, actual.price);
                assert_eq!(expected.quantity, actual.quantity);
                assert_eq!(expected.buyer_maker, actual.buyer_maker);
                assert!(actual.recovered && actual.event_ms.is_none());
            }
        }
        Ok(())
    }
}
