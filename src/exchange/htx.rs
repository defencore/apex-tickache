//! HTX spot and USDT swaps use different wire symbols, trade identifiers,
//! heartbeat envelopes and native ordering for the same market channels.
mod depth;

use super::common::{
    Catalog, Client, Instruments, Pairs, Socket, decimal, deserialize_ms, epoch_ms, pace,
};
use crate::{
    engine::Sink,
    model::{
        Exchange, Feed, HistoryMode, Market, MarketData, Observation, Subscription, Trade, TradeId,
        now_ms,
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
    sync::{Mutex, Semaphore},
    time::{Instant as Deadline, sleep, timeout_at},
};

const SPOT_WS: &str = "wss://api.huobi.pro/ws";
const SWAP_WS: &str = "wss://api.hbdm.com/linear-swap-ws";
const INDEX_WS: &str = "wss://api.hbdm.com/ws_index";
const NOTIFICATIONS_WS: &str = "wss://api.hbdm.com/linear-swap-notification";

pub struct Htx {
    client: Client,
    spot: Catalog,
    swaps: Catalog,
    next_request: Mutex<Instant>,
    next_connect: Mutex<Instant>,
}

impl Htx {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: Client::new("htx")?,
            spot: Catalog::default(),
            swaps: Catalog::default(),
            next_request: Mutex::new(Instant::now()),
            next_connect: Mutex::new(Instant::now()),
        })
    }

    async fn get(
        &self,
        url: &str,
        max_bytes: usize,
        sink: Option<&Sink>,
    ) -> Result<super::common::TimedBody> {
        pace(&self.next_request, Duration::from_millis(140)).await;
        self.client
            .get_header_timed(url, "accept-encoding", "gzip", max_bytes, sink)
            .await
    }

    async fn catalog(&self, market: Market) -> Result<Arc<Instruments>> {
        let (catalog, url) = match market {
            Market::Spot => (&self.spot, "https://api.huobi.pro/v1/common/symbols"),
            Market::Futures => (
                &self.swaps,
                "https://api.hbdm.com/linear-swap-api/v1/swap_contract_info",
            ),
        };
        catalog
            .load(async {
                let body = self
                    .client
                    .get_catalog(url, &self.next_request, Duration::from_millis(140))
                    .await?;
                tokio::task::spawn_blocking(move || instruments(&body, market)).await?
            })
            .await
    }

    async fn native(&self, cfg: &Subscription) -> Result<String> {
        self.catalog(cfg.market)
            .await?
            .get(&cfg.symbol)
            .cloned()
            .context("HTX instrument unavailable")
    }

    async fn open_interest(&self, wire: &str, sink: &mut Sink) -> Result<()> {
        #[derive(Deserialize)]
        struct Interest<'a> {
            contract_code: &'a str,
            volume: &'a RawValue,
        }
        let url = format!(
            "https://api.hbdm.com/linear-swap-api/v1/swap_open_interest?contract_code={wire}"
        );
        loop {
            let (body, received, received_ms) = self.get(&url, 64 << 10, Some(&*sink)).await?;
            let reply = response::<Interest<'_>>(&body)?;
            let item = reply
                .data
                .into_iter()
                .find(|r| r.contract_code == wire)
                .context("Missing HTX open interest")?;
            let row = Observation {
                id: TradeId::Absent,
                source_ms: Some(epoch_ms(reply.ts.context("Missing HTX response time")?)?),
                event_ms: None,
                received_ms,
                data: MarketData::OpenInterest {
                    open_interest: decimal(item.volume.get())?,
                    quantity_unit: "contracts".into(),
                },
            };
            sink.connected();
            sink.observe(row, received).await?;
            sleep(Duration::from_secs(5)).await;
        }
    }
}

#[derive(Deserialize)]
struct Reply<T> {
    status: String,
    ts: Option<u64>,
    data: Vec<T>,
}

fn response<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<Reply<T>> {
    let reply: Reply<T> = serde_json::from_slice(body).context("Invalid HTX response")?;
    ensure!(reply.status == "ok", "HTX market request failed");
    Ok(reply)
}

fn instruments(body: &[u8], market: Market) -> Result<Instruments> {
    #[derive(Deserialize)]
    #[serde(rename_all = "kebab-case")]
    struct Spot<'a> {
        base_currency: &'a str,
        quote_currency: &'a str,
        symbol: &'a str,
        state: &'a str,
    }
    #[derive(Deserialize)]
    struct Swap<'a> {
        symbol: &'a str,
        contract_code: &'a str,
        contract_type: &'a str,
        contract_status: u8,
    }
    let mut pairs = Pairs::default();
    match market {
        Market::Spot => {
            for p in response::<Spot<'_>>(body)?.data {
                if p.state == "online" {
                    pairs.add(p.base_currency, p.quote_currency, p.symbol);
                }
            }
        }
        Market::Futures => {
            for p in response::<Swap<'_>>(body)?.data {
                if p.contract_status == 1
                    && p.contract_type == "swap"
                    && p.contract_code.strip_suffix("-USDT") == Some(p.symbol)
                {
                    pairs.add(p.symbol, "USDT", p.contract_code);
                }
            }
        }
    }
    Ok(pairs.finish())
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Direction {
    Buy,
    Sell,
}

#[derive(Deserialize)]
struct Fill<'a> {
    #[serde(borrow)]
    id: &'a RawValue,
    #[serde(rename = "tradeId", alias = "trade-id")]
    trade_id: Option<u64>,
    #[serde(deserialize_with = "deserialize_ms")]
    ts: u64,
    amount: &'a RawValue,
    trade_turnover: Option<&'a RawValue>,
    price: &'a RawValue,
    direction: Direction,
    #[serde(rename = "isRpiTrade", alias = "is-rpi-trade", alias = "is_rpi_trade")]
    rpi: Option<bool>,
}

#[derive(Deserialize)]
struct Batch<'a> {
    #[serde(borrow)]
    data: Vec<Fill<'a>>,
}

// Read one batch at a time. Even a response full of tiny objects must
// remain within both the endpoint's batch cap and the export row budget.
fn history_fills<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Vec<Fill<'de>>, D::Error> {
    use serde::de::{Error, SeqAccess, Visitor};

    struct Batches;
    impl<'de> Visitor<'de> for Batches {
        type Value = Vec<Fill<'de>>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("HTX trade batches")
        }

        fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
            let mut rows = Vec::new();
            let mut batches = 0;
            while let Some(batch) = seq.next_element::<Batch<'de>>()? {
                batches += 1;
                if batches > 100 || rows.len() + batch.data.len() > 4_000 {
                    return Err(S::Error::custom("Oversized HTX trade history"));
                }
                rows.extend(batch.data);
            }
            Ok(rows)
        }
    }

    input.deserialize_seq(Batches)
}

fn history_page(body: &[u8], wire: &str, market: Market, received_ms: u64) -> Result<Vec<Trade>> {
    #[derive(Deserialize)]
    struct History<'a> {
        status: &'a str,
        ch: &'a str,
        #[serde(borrow, deserialize_with = "history_fills")]
        data: Vec<Fill<'a>>,
    }
    let page: History<'_> = serde_json::from_slice(body).context("Invalid HTX trade history")?;
    ensure!(
        page.status == "ok" && page.ch == format!("market.{wire}.trade.detail"),
        "Unexpected HTX history page"
    );
    let mut rows = page
        .data
        .into_iter()
        .map(|fill| fill.trade(market, received_ms, None))
        .collect::<Result<Vec<_>>>()?;
    // The swap endpoint returns ascending batches and ascending fills
    // within each batch. Spot uses descending order at both levels.
    if market == Market::Futures {
        rows.reverse();
    }
    rows.sort_by_key(|r| std::cmp::Reverse(r.trade_ms));
    Ok(rows)
}

impl Fill<'_> {
    fn trade(self, market: Market, received_ms: u64, event_ms: Option<u64>) -> Result<Trade> {
        // Spot's unrelated composite id can exceed 64 bits. Its tradeId is
        // the public fill key shared by the socket and REST history.
        let id = match market {
            Market::Spot => self
                .trade_id
                .context("Missing HTX spot trade ID")?
                .to_string(),
            Market::Futures => self.id.get().to_owned(),
        };
        ensure!(
            (1..=128).contains(&id.len()) && id.bytes().all(|c| c.is_ascii_digit()),
            "Invalid HTX trade ID"
        );
        let price = decimal(self.price.get())?;
        let quantity = decimal(self.amount.get())?;
        crate::model::check_trade_amount(&price)?;
        crate::model::check_trade_amount(&quantity)?;
        Ok(Trade {
            id: TradeId::Text(id),
            recovered: event_ms.is_none(),
            quantity_unit: (market == Market::Futures).then(|| "contracts".into()),
            trade_count: None,
            price,
            quantity,
            quote_quantity: self.trade_turnover.map(|q| decimal(q.get())).transpose()?,
            is_rpi_trade: self.rpi,
            buyer_maker: matches!(self.direction, Direction::Sell),
            trade_ms: self.ts,
            event_ms,
            received_ms,
            first_id: None,
            last_id: None,
        })
    }
}

#[derive(Deserialize)]
struct Frame<'a, T = &'a RawValue> {
    ping: Option<u64>,
    op: Option<&'a str>,
    #[serde(borrow)]
    ts: Option<&'a RawValue>,
    status: Option<&'a str>,
    subbed: Option<&'a str>,
    rep: Option<&'a str>,
    topic: Option<&'a str>,
    ch: Option<&'a str>,
    #[serde(rename = "err-code")]
    error: Option<&'a RawValue>,
    tick: Option<T>,
    data: Option<T>,
}

#[derive(Deserialize)]
struct Book<'a> {
    #[serde(rename = "seqNum", alias = "mrid")]
    sequence: u64,
    ts: Option<u64>,
    #[serde(borrow)]
    bids: Vec<[&'a RawValue; 2]>,
    #[serde(borrow)]
    asks: Vec<[&'a RawValue; 2]>,
}

impl Book<'_> {
    fn observation(self, cfg: &Subscription, event: u64, received_ms: u64) -> Result<Observation> {
        let levels = |rows: Vec<[&RawValue; 2]>| -> Result<Vec<[String; 2]>> {
            rows.into_iter()
                .take(usize::from(cfg.depth.unwrap_or(5)))
                .map(|[p, q]| Ok([decimal(p.get())?, decimal(q.get())?]))
                .collect()
        };
        let source = self.ts.map(epoch_ms).transpose()?;
        Ok(Observation {
            id: TradeId::Text(self.sequence.to_string()),
            source_ms: Some(source.unwrap_or(event)),
            event_ms: source.map(|_| event),
            received_ms,
            data: MarketData::OrderBook {
                bids: levels(self.bids)?,
                asks: levels(self.asks)?,
                quantity_unit: if cfg.market == Market::Spot {
                    "base"
                } else {
                    "contracts"
                }
                .into(),
            },
        })
    }
}

fn quote(
    market: Market,
    wire: &str,
    tick: &str,
    event_ms: u64,
    received_ms: u64,
) -> Result<Observation> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Spot<'a> {
        symbol: &'a str,
        seq_id: u64,
        quote_time: u64,
        #[serde(borrow)]
        bid: &'a RawValue,
        ask: &'a RawValue,
        bid_size: &'a RawValue,
        ask_size: &'a RawValue,
    }
    #[derive(Deserialize)]
    struct Swap<'a> {
        mrid: u64,
        ts: u64,
        #[serde(borrow)]
        bid: [&'a RawValue; 2],
        ask: [&'a RawValue; 2],
    }
    let (id, time, bid, ask, unit) = match market {
        Market::Spot => {
            let row: Spot<'_> = serde_json::from_str(tick)?;
            ensure!(row.symbol == wire, "Unexpected HTX book ticker symbol");
            (
                row.seq_id,
                row.quote_time,
                [row.bid, row.bid_size],
                [row.ask, row.ask_size],
                "base",
            )
        }
        Market::Futures => {
            let row: Swap<'_> = serde_json::from_str(tick)?;
            (row.mrid, row.ts, row.bid, row.ask, "contracts")
        }
    };
    Ok(Observation {
        id: TradeId::Text(id.to_string()),
        source_ms: Some(epoch_ms(time)?),
        event_ms: Some(event_ms),
        received_ms,
        data: MarketData::BookTicker {
            best_bid: decimal(bid[0].get())?,
            best_ask: decimal(ask[0].get())?,
            best_bid_qty: decimal(bid[1].get())?,
            best_ask_qty: decimal(ask[1].get())?,
            quantity_unit: unit.into(),
        },
    })
}

#[derive(Deserialize)]
struct Liquidation<'a> {
    contract_code: &'a str,
    direction: Direction,
    price: &'a RawValue,
    volume: &'a RawValue,
    #[serde(deserialize_with = "deserialize_ms")]
    created_at: u64,
}

#[async_trait::async_trait]
impl Exchange for Htx {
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

    fn polls(&self, _: Market, feed: Feed) -> bool {
        feed == Feed::OpenInterest
    }

    async fn kline_symbol(&self, config: &Subscription) -> Result<String> {
        self.native(config).await
    }

    async fn pairs(&self, market: Market) -> Result<Vec<String>> {
        Ok(self.catalog(market).await?.keys().cloned().collect())
    }

    fn history_mode(&self, _market: Market, feed: Feed) -> HistoryMode {
        if feed == Feed::Trades {
            HistoryMode::Recent
        } else {
            HistoryMode::None
        }
    }

    async fn history(&self, cfg: &Subscription, before: Option<&TradeId>) -> Result<Vec<Trade>> {
        ensure!(
            cfg.feed == Feed::Trades && before.is_none(),
            "HTX provides recent trades only"
        );
        let wire = self.native(cfg).await?;
        let url = match cfg.market {
            Market::Spot => {
                format!("https://api.huobi.pro/market/history/trade?symbol={wire}&size=100")
            }
            Market::Futures => format!(
                "https://api.hbdm.com/linear-swap-ex/market/history/trade?contract_code={wire}&size=100"
            ),
        };
        let (body, _, received_ms) = self.get(&url, 4 << 20, None).await?;
        // Never hold a decode slot while a History download is paused or
        // rate-limited. Keep it in the blocking task through cancellation.
        static DECODE: Semaphore = Semaphore::const_new(1);
        let slot = DECODE.acquire().await?;
        let market = cfg.market;
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            history_page(&body, &wire, market, received_ms)
        })
        .await?
    }

    async fn stream(&self, cfg: &Subscription, sink: &mut Sink) -> Result<()> {
        let wire = self.native(cfg).await?;
        if cfg.feed == Feed::OrderBookL2 {
            pace(&self.next_connect, Duration::from_millis(350)).await;
            return depth::stream(cfg, &wire, sink).await;
        }
        let (url, topic) = match (cfg.market, cfg.feed) {
            (Market::Spot, Feed::Trades) => (SPOT_WS, format!("market.{wire}.trade.detail")),
            (Market::Futures, Feed::Trades) => (SWAP_WS, format!("market.{wire}.trade.detail")),
            (Market::Spot, Feed::BookTicker) => (SPOT_WS, format!("market.{wire}.bbo")),
            (Market::Futures, Feed::BookTicker) => (SWAP_WS, format!("market.{wire}.bbo")),
            (Market::Spot, Feed::OrderBook) => (
                SPOT_WS,
                format!("market.{wire}.mbp.refresh.{}", cfg.depth.unwrap_or(5)),
            ),
            (Market::Futures, Feed::OrderBook) => {
                // Only step6 (short book) and step0 (150) preserve raw prices.
                let step = if cfg.depth == Some(150) { 0 } else { 6 };
                (SWAP_WS, format!("market.{wire}.depth.step{step}"))
            }
            (Market::Futures, Feed::MarkPrice) => {
                (INDEX_WS, format!("market.{wire}.mark_price.1min"))
            }
            (Market::Futures, Feed::OpenInterest) => return self.open_interest(&wire, sink).await,
            (Market::Futures, Feed::Liquidations) => (
                NOTIFICATIONS_WS,
                format!("public.{wire}.liquidation_orders"),
            ),
            _ => bail!("Unsupported HTX market and feed"),
        };
        pace(&self.next_connect, Duration::from_millis(350)).await;
        let mut socket = Socket::connect(url).await?;
        let notify = cfg.feed == Feed::Liquidations;
        let request = if notify {
            json!({"op":"sub","topic":topic,"cid":"1"})
        } else {
            json!({"sub":topic,"id":"1"})
        };
        let subscribed_ms = now_ms();
        socket.send(request.to_string()).await?;
        let ack_deadline = Deadline::now() + Duration::from_secs(12);
        let mut ready = false;
        let mut initial = true;
        loop {
            let deadline = if ready {
                Deadline::now() + Duration::from_secs(25)
            } else {
                ack_deadline
            };
            let (text, received, received_ms, inflated) =
                timeout_at(deadline, socket.receive_gzip())
                    .await
                    .context("HTX heartbeat or subscription timed out")??;
            sink.compressed_frame(received, inflated);
            let frame: Frame<'_> = serde_json::from_str(text)?;
            if let Some(ping) = frame.ping {
                socket.send(json!({"pong":ping}).to_string()).await?;
                continue;
            }
            if frame.op == Some("ping") {
                let ts = frame.ts.context("Missing HTX heartbeat time")?;
                let reply = json!({"op":"pong","ts":ts}).to_string();
                socket.send(reply).await?;
                continue;
            }
            ensure!(
                frame.status != Some("error") && frame.error.is_none_or(|v| v.get() == "0"),
                "HTX rejected subscription to {topic}"
            );
            if !ready {
                ensure!(
                    if notify {
                        frame.op == Some("sub") && frame.topic == Some(topic.as_str())
                    } else {
                        frame.status == Some("ok") && frame.subbed == Some(topic.as_str())
                    },
                    "Unexpected HTX acknowledgement"
                );
                ready = true;
                sink.connected();
                continue;
            }
            let ts = frame.ts.context("Missing HTX publication time")?;
            let event = epoch_ms(ts.get().trim_matches('"').parse()?)?;
            if notify {
                ensure!(
                    frame.op == Some("notify") && frame.topic == Some(topic.as_str()),
                    "Unexpected HTX notification"
                );
                let orders: Vec<Liquidation<'_>> = serde_json::from_str(
                    frame.data.context("Missing HTX liquidation orders")?.get(),
                )?;
                for order in orders {
                    ensure!(
                        order.contract_code == wire,
                        "Unexpected HTX liquidation symbol"
                    );
                    sink.observe(
                        Observation {
                            id: TradeId::Absent,
                            source_ms: Some(order.created_at),
                            event_ms: Some(event),
                            received_ms,
                            data: MarketData::Liquidations {
                                side: match order.direction {
                                    Direction::Buy => "buy",
                                    Direction::Sell => "sell",
                                }
                                .into(),
                                price: decimal(order.price.get())?,
                                price_type: "bankruptcy".into(),
                                quantity: decimal(order.volume.get())?,
                                quantity_unit: "contracts".into(),
                                average_price: None,
                                filled_quantity: None,
                            },
                        },
                        received,
                    )
                    .await?;
                }
                continue;
            }
            ensure!(
                frame.ch == Some(topic.as_str()),
                "Unexpected HTX market channel"
            );
            let tick = frame.tick.context("Missing HTX tick")?.get();
            match cfg.feed {
                Feed::Trades => {
                    let mut batch: Batch<'_> = serde_json::from_str(tick)?;
                    if cfg.market == Market::Spot {
                        batch.data.reverse();
                    }
                    // Upon subscribing HTX replays the latest match. Keep
                    // pre-subscription fills out of live latency metrics.
                    if initial {
                        initial = false;
                        let n = batch.data.partition_point(|fill| fill.ts < subscribed_ms);
                        if n > 0 {
                            let rows = batch
                                .data
                                .drain(..n)
                                .rev()
                                .map(|f| f.trade(cfg.market, received_ms, None))
                                .collect::<Result<Vec<_>>>()?;
                            sink.replay(rows).await?;
                        }
                    }
                    for row in batch.data {
                        sink.push(row.trade(cfg.market, received_ms, Some(event))?, received)
                            .await?;
                    }
                }
                Feed::OrderBook => {
                    let book: Book<'_> = serde_json::from_str(tick)?;
                    sink.observe(book.observation(cfg, event, received_ms)?, received)
                        .await?;
                }
                Feed::BookTicker => {
                    sink.observe(
                        quote(cfg.market, &wire, tick, event, received_ms)?,
                        received,
                    )
                    .await?;
                }
                Feed::MarkPrice => {
                    #[derive(Deserialize)]
                    struct Mark<'a> {
                        #[serde(borrow)]
                        close: &'a RawValue,
                    }
                    let mark: Mark<'_> = serde_json::from_str(tick)?;
                    // The candle ID is its opening second. The most recent
                    // close is sampled at the publication timestamp.
                    sink.observe(
                        Observation {
                            id: TradeId::Absent,
                            source_ms: Some(event),
                            event_ms: None,
                            received_ms,
                            data: MarketData::MarkPrice {
                                mark_price: decimal(mark.close.get())?,
                                index_price: None,
                                funding_rate: None,
                                next_funding_ms: None,
                            },
                        },
                        received,
                    )
                    .await?;
                }
                _ => bail!("Unsupported HTX market channel"),
            }
        }
    }
}

#[cfg(test)]
#[test]
fn history_keeps_captured_trade_keys_and_enforces_page_bounds() -> Result<()> {
    let catalog: serde_json::Value =
        serde_json::from_str(include_str!("../../web/history-schemas.json"))?;
    for (market, key, wire) in [
        (Market::Spot, "htx.spot.trades.recent", "solusdt"),
        (Market::Futures, "htx.futures.trades.recent", "SOL-USDT"),
    ] {
        let sample = &catalog[key]["example"];
        let fill = sample["original"].as_str().unwrap();
        let at = sample["received_ms"].as_u64().unwrap();
        // Preserve the raw composite Spot identifier, which exceeds u64.
        let batch = format!(r#"{{"data":[{fill}]}}"#);
        let decode = |batches: &str| {
            let body = format!(
                r#"{{"status":"ok","ch":"market.{wire}.trade.detail","data":[{batches}]}}"#
            );
            history_page(body.as_bytes(), wire, market, at)
        };
        let rows = decode(&batch)?;
        assert_eq!(rows.len(), 1);
        let mut expected: Trade = serde_json::from_str(sample["row"].as_str().unwrap())?;
        expected.recovered = true;
        assert_eq!(
            serde_json::to_value(&rows[0])?,
            serde_json::to_value(expected)?
        );
        assert!(decode(&vec![batch.as_str(); 101].join(",")).is_err());
        let large = format!(r#"{{"data":[{}]}}"#, vec![fill; 4_000].join(","));
        assert!(decode(&format!("{large},{batch}")).is_err());
    }
    Ok(())
}
