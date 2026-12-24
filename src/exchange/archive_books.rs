//! Bybit Spot and linear daily ZIPs contain orderbook.200 (older linear
//! files use 500). OKX Spot and swap daily 400-level TARs, unlike OKX trade
//! archives, follow UTC. HTX uses UTC+8 and publishes 400 Spot / 150 swap
//! levels with microsecond timestamps. Each member contains JSON Lines with
//! snapshots and patches. Independent full-book rows use up to 200 levels.
//! L2 keeps the source depth, and quotes use the best levels of the same book.
use super::{
    common::{decimal, epoch_ms},
    more_files::verify_htx_symbol,
};
use crate::{
    engine::depth::Depth,
    model::{BookKind, BookReason, Feed, Market, MarketData, Observation, TradeId, books::Mode},
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use std::ops::Range;

pub(crate) fn url(exchange: &str, market: Market, instrument: &str, date: &str) -> Result<String> {
    Ok(match exchange {
        "bybit" => {
            let category = if market == Market::Spot {
                "spot"
            } else {
                "linear"
            };
            let depth = if market == Market::Futures && date < "2025-08-21" {
                500
            } else {
                200
            };
            format!(
                "https://quote-saver.bycsi.com/orderbook/{category}/{instrument}/{date}_{instrument}_ob{depth}.data.zip"
            )
        }
        "okx" => {
            let prefix = if date < "2026-07-09" { "" } else { "pro/" };
            let folder = date.replace('-', "");
            format!(
                "https://static.okx.com/cdn/okx/match/orderbook/{prefix}L2/400lv/daily/{folder}/{instrument}-L2orderbook-400lv-{date}.tar.gz"
            )
        }
        _ => bail!("No incremental archive for this exchange"),
    })
}

type Level = [String; 2];

#[derive(Deserialize)]
struct Bybit<'a> {
    topic: &'a str,
    #[serde(rename = "type")]
    kind: &'a str,
    ts: u64,
    cts: Option<u64>,
    #[serde(borrow)]
    data: BybitData<'a>,
}

#[derive(Deserialize)]
struct BybitData<'a> {
    s: &'a str,
    u: u64,
    b: Vec<Level>,
    a: Vec<Level>,
}

#[derive(Deserialize)]
struct WireBook<'a, T> {
    #[serde(rename = "instId")]
    symbol: &'a str,
    action: &'a str,
    ts: &'a str,
    bids: Vec<T>,
    asks: Vec<T>,
}

struct Frame {
    depth: u16,
    snapshot: bool,
    source_ms: u64,
    event_ms: Option<u64>,
    update: Option<u64>,
    bids: Vec<Level>,
    asks: Vec<Level>,
}

impl<T> WireBook<'_, T> {
    // OKX and HTX publish no sequence or checksum per frame.
    fn frame(self, depth: u16, level: impl Fn(T) -> Result<Level>) -> Result<Frame> {
        Ok(Frame {
            depth,
            snapshot: match self.action {
                "snapshot" => true,
                "update" => false,
                _ => bail!("Unknown archive book event"),
            },
            source_ms: epoch_ms(self.ts.parse()?)?,
            event_ms: None,
            update: None,
            bids: self.bids.into_iter().map(&level).collect::<Result<_>>()?,
            asks: self.asks.into_iter().map(level).collect::<Result<_>>()?,
        })
    }
}

impl Frame {
    fn bybit(line: &str, instrument: &str, last: Option<u64>) -> Result<Self> {
        let msg: Bybit = serde_json::from_str(line)?;
        let (depth, symbol) = msg
            .topic
            .strip_prefix("orderbook.")
            .and_then(|topic| topic.split_once('.'))
            .context("Unexpected Bybit topic")?;
        ensure!(
            symbol == instrument && msg.data.s == instrument,
            "Unexpected Bybit instrument"
        );
        let depth = match depth {
            "200" => 200,
            "500" => 500,
            _ => bail!("Unsupported Bybit archive depth"),
        };
        let snapshot = match msg.kind {
            "snapshot" => true,
            "delta" => {
                // The cross-sequence spans multiple channels. Only u is
                // contiguous within one Bybit depth and symbol.
                ensure!(
                    msg.data.u != 1 && last.and_then(|u| u.checked_add(1)) == Some(msg.data.u),
                    "Bybit archive sequence gap"
                );
                false
            }
            _ => bail!("Unknown Bybit book event"),
        };
        let ts = epoch_ms(msg.ts)?;
        let cts = msg.cts.filter(|t| *t != 0).map(epoch_ms).transpose()?;
        Ok(Self {
            depth,
            snapshot,
            source_ms: cts.unwrap_or(ts),
            event_ms: cts.map(|_| ts),
            update: Some(msg.data.u),
            bids: msg.data.b,
            asks: msg.data.a,
        })
    }

    fn okx(line: &str, instrument: &str) -> Result<Self> {
        let msg: WireBook<[&str; 3]> = serde_json::from_str(line)?;
        ensure!(msg.symbol == instrument, "Unexpected OKX instrument");
        // The third field is the order count.
        msg.frame(400, |[p, q, _]| Ok([p.into(), q.into()]))
    }

    fn htx(line: &str, market: Market, instrument: &str) -> Result<Self> {
        let msg: WireBook<[&str; 2]> = serde_json::from_str(line)?;
        verify_htx_symbol(market, instrument, msg.symbol)?;
        let depth = if market == Market::Spot { 400 } else { 150 };
        // HTX uses scientific notation even for quoted amounts.
        msg.frame(depth, |[p, q]| Ok([decimal(p)?, decimal(q)?]))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Venue {
    Bybit,
    Okx,
    Htx,
    Unsupported,
}

pub(crate) struct Book {
    venue: Venue,
    levels: Option<Depth>,
    source_depth: u16,
    update: Option<u64>,
    checkpoint: Option<u64>,
}

impl Book {
    pub(crate) fn for_exchange(exchange: &str) -> Self {
        Self {
            venue: match exchange {
                "bybit" => Venue::Bybit,
                "okx" => Venue::Okx,
                "htx" => Venue::Htx,
                _ => Venue::Unsupported,
            },
            levels: None,
            source_depth: 0,
            update: None,
            checkpoint: None,
        }
    }

    pub(crate) fn parse(
        &mut self,
        line: &str,
        market: Market,
        feed: Feed,
        instrument: &str,
        received_ms: u64,
        range: &Range<u64>,
    ) -> Result<Option<Observation>> {
        let frame = match self.venue {
            Venue::Bybit => Frame::bybit(line, instrument, self.update)?,
            Venue::Okx => Frame::okx(line, instrument)?,
            Venue::Htx => Frame::htx(line, market, instrument)?,
            Venue::Unsupported => bail!("No incremental archive for this exchange"),
        };
        let capacity = usize::from(frame.depth);
        let bound = if frame.snapshot {
            capacity
        } else {
            2 * capacity
        };
        ensure!(
            frame.bids.len().max(frame.asks.len()) <= bound,
            "Oversized archive book update"
        );
        let depth = match feed {
            Feed::OrderBook => frame.depth.min(200),
            Feed::OrderBookL2 => frame.depth,
            Feed::BookTicker => 1,
            _ => bail!("Expected an order book feed"),
        };
        if self.levels.is_none() {
            ensure!(frame.snapshot, "Order book file starts without a snapshot");
            self.source_depth = frame.depth;
        }
        ensure!(frame.depth == self.source_depth, "Changed archive depth");
        let selected = range.contains(&frame.source_ms);
        // Apply pre-range patches too. Consumers must see the complete
        // post-update state at the first real event selected from each file.
        let reason = match self.checkpoint {
            None => Some(BookReason::Sync),
            Some(_) if frame.snapshot && self.venue == Venue::Bybit => Some(BookReason::Reset),
            Some(last) if frame.snapshot || frame.source_ms.saturating_sub(last) >= 60_000 => {
                Some(BookReason::Checkpoint)
            }
            _ => None,
        };
        let full = selected
            && (feed == Feed::OrderBook || (feed == Feed::OrderBookL2 && reason.is_some()));
        let levels = self
            .levels
            .get_or_insert_with(|| Depth::with_reserve(depth, capacity, false));
        if !selected {
            levels.advance(frame.snapshot, frame.bids, frame.asks, None)?;
            self.update = frame.update;
            self.checkpoint = None;
            return Ok(None);
        }
        let change = levels.apply(frame.snapshot, frame.bids, frame.asks, None, full)?;
        self.update = frame.update;
        if full {
            self.checkpoint = Some(frame.source_ms);
        }
        let quantity_unit = if self.venue != Venue::Bybit && market == Market::Futures {
            "contracts"
        } else {
            "base"
        }
        .to_owned();
        let data = match feed {
            Feed::OrderBook => MarketData::OrderBook {
                bids: change.bids,
                asks: change.asks,
                quantity_unit,
            },
            Feed::BookTicker => MarketData::BookTicker {
                best_bid: change.best_bid,
                best_ask: change.best_ask,
                best_bid_qty: change.best_bid_qty,
                best_ask_qty: change.best_ask_qty,
                quantity_unit,
            },
            Feed::OrderBookL2 => MarketData::OrderBookL2 {
                kind: if full {
                    BookKind::Snapshot
                } else {
                    BookKind::Delta
                },
                reason,
                gap: reason == Some(BookReason::Reset),
                book_mode: reason.map(|_| Mode::Incremental),
                depth,
                bids: change.bids,
                asks: change.asks,
                best_bid: change.best_bid,
                best_ask: change.best_ask,
                best_bid_qty: change.best_bid_qty,
                best_ask_qty: change.best_ask_qty,
                quantity_unit,
            },
            _ => unreachable!(),
        };
        Ok(Some(Observation {
            id: frame.update.map_or(TradeId::Absent, TradeId::Numeric),
            source_ms: Some(frame.source_ms),
            event_ms: frame.event_ms,
            received_ms,
            data,
        }))
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Downloads a real HTX Spot daily order book"]
async fn live_htx_l2_replays_changes_before_the_requested_range() -> Result<()> {
    use super::{common::Client, more_files::htx_book_url};
    use std::io::{BufRead, BufReader};

    let symbol = "YFIUSDT";
    let url = htx_book_url(Market::Spot, symbol, "2026-10-19")?;
    let bytes = Client::new("htx-book-test")?.get(&url).await?;
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(bytes.as_slice()));
    let file = tar.entries()?.next().context("Empty archive")??;
    // Two consecutive updates remove the second and first bids. Starting at
    // the latter must expose the original third bid in a new checkpoint.
    let range = 1_792_339_271_381..1_792_339_296_648;
    let mut book = Book::for_exchange("htx");
    let received = crate::model::now_ms();
    let mut rows = Vec::new();
    for line in BufReader::new(file).lines().take(7) {
        if let Some(obs) = book.parse(
            &line?,
            Market::Spot,
            Feed::OrderBookL2,
            symbol,
            received,
            &range,
        )? {
            obs.validate(Feed::OrderBookL2)?;
            rows.push(obs);
        }
    }
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].source_ms, Some(range.start));
    assert!(matches!(&rows[0].data, MarketData::OrderBookL2 {
        kind: BookKind::Snapshot, reason: Some(BookReason::Sync), best_bid, asks, ..
    } if best_bid == "2179.03" && asks[2] == ["2204.65", "0.000061"]));
    assert!(matches!(&rows[1].data, MarketData::OrderBookL2 {
        kind: BookKind::Delta, best_bid, ..
    } if best_bid == "2179.04"));
    Ok(())
}
