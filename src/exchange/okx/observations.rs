//! OKX public channels. Only books uses incremental updates.
use super::{Feed, Market, Side, Subscription, TradeId, epoch_ms, packet};
use crate::{
    engine::BookFault,
    model::{MarketData, Observation},
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Book<'a> {
    ts: &'a str,
    seq_id: Option<u64>,
    prev_seq_id: Option<i64>,
    #[serde(borrow)]
    bids: Vec<[&'a str; 4]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 4]>,
}

fn levels(side: Vec<[&str; 4]>) -> Vec<[String; 2]> {
    // Drop the deprecated third field and the order count.
    side.into_iter()
        .map(|[px, sz, _, _]| [px.into(), sz.into()])
        .collect()
}

pub(super) fn book(
    bytes: &[u8],
    config: &Subscription,
    instrument: &str,
    received_ms: u64,
    last_update: &mut Option<u64>,
) -> Result<Option<(bool, Observation)>> {
    let packet = packet::<Book<'_>>(bytes, config.feed, instrument)?;
    if packet.event.is_some() {
        return Ok(None);
    }
    let mut rows = packet.data.into_iter();
    let book = rows.next().context("Missing OKX order book")?;
    ensure!(rows.next().is_none(), "Unexpected OKX order book batch");
    let snapshot = match config.feed {
        Feed::OrderBookL2 => {
            // OKX retired the checksum field. prevSeqId links each update
            // to its predecessor, even across a maintenance sequence reset.
            let id = book.seq_id.context(BookFault::Sequence)?;
            let previous = book.prev_seq_id.context(BookFault::Sequence)?;
            match packet.action {
                Some("snapshot") => {
                    ensure!(previous == -1, BookFault::Sequence);
                    true
                }
                Some("update") => {
                    let linked = u64::try_from(previous).ok();
                    ensure!(
                        linked.is_some() && linked == *last_update,
                        BookFault::Sequence
                    );
                    if linked == Some(id) {
                        // An empty update with unchanged seqId is a keepalive.
                        ensure!(
                            book.asks.is_empty() && book.bids.is_empty(),
                            BookFault::Sequence
                        );
                        return Ok(None);
                    }
                    false
                }
                _ => bail!("Invalid OKX books action"),
            }
        }
        Feed::BookTicker | Feed::OrderBook => true,
        _ => bail!("Expected an OKX book subscription"),
    };
    if snapshot {
        let depth = match config.feed {
            Feed::BookTicker => 1,
            Feed::OrderBook => 5,
            _ => 400,
        };
        ensure!(
            book.bids.len().max(book.asks.len()) <= depth,
            "Oversized OKX book snapshot"
        );
    }
    *last_update = book.seq_id;
    let unit = match config.market {
        Market::Spot => "base",
        Market::Futures => "contracts",
    };
    Ok(Some((
        snapshot,
        Observation {
            id: book.seq_id.map_or(TradeId::Absent, TradeId::Numeric),
            source_ms: Some(epoch_ms(
                book.ts.parse().context("Invalid OKX book timestamp")?,
            )?),
            event_ms: None,
            received_ms,
            data: MarketData::OrderBook {
                bids: levels(book.bids),
                asks: levels(book.asks),
                quantity_unit: unit.into(),
            },
        },
    )))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SwapUpdate<'a> {
    inst_id: &'a str,
    inst_type: &'a str,
    ts: &'a str,
    oi: Option<String>,
    mark_px: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Liquidations<'a> {
    inst_id: &'a str,
    inst_type: &'a str,
    #[serde(borrow)]
    details: Vec<Detail<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Detail<'a> {
    side: Side,
    bk_px: &'a str,
    sz: &'a str,
    ts: &'a str,
}

pub(super) fn decode(
    bytes: &[u8],
    config: &Subscription,
    instrument: &str,
    received_ms: u64,
) -> Result<Vec<Observation>> {
    let mut rows = Vec::new();
    let mut record = |id, ts: &str, data| -> Result<()> {
        rows.push(Observation {
            id,
            source_ms: Some(epoch_ms(ts.parse().context("Invalid OKX timestamp")?)?),
            event_ms: None,
            received_ms,
            data,
        });
        Ok(())
    };
    match config.feed {
        Feed::OpenInterest | Feed::MarkPrice => {
            for item in packet::<SwapUpdate<'_>>(bytes, config.feed, instrument)?.data {
                ensure!(
                    item.inst_type == "SWAP" && item.inst_id == instrument,
                    "Unexpected OKX swap instrument"
                );
                let data = if config.feed == Feed::OpenInterest {
                    MarketData::OpenInterest {
                        open_interest: item.oi.context("Missing OKX open interest")?,
                        quantity_unit: "contracts".into(),
                    }
                } else {
                    MarketData::MarkPrice {
                        mark_price: item.mark_px.context("Missing OKX mark price")?,
                        index_price: None,
                        funding_rate: None,
                        next_funding_ms: None,
                    }
                };
                record(TradeId::Absent, item.ts, data)?;
            }
        }
        Feed::Liquidations => {
            for item in packet::<Liquidations<'_>>(bytes, config.feed, instrument)?.data {
                // This feed covers every swap. Compare the full native ID,
                // including settlement currency, before copying any values.
                if item.inst_type != "SWAP" || item.inst_id != instrument {
                    continue;
                }
                for detail in item.details {
                    let side = match detail.side {
                        Side::Buy => "buy",
                        Side::Sell => "sell",
                    };
                    record(
                        TradeId::Absent,
                        detail.ts,
                        MarketData::Liquidations {
                            side: side.into(),
                            price: detail.bk_px.into(),
                            price_type: "liquidation_mark".into(),
                            quantity: detail.sz.into(),
                            quantity_unit: "contracts".into(),
                            average_price: None,
                            filled_quantity: None,
                        },
                    )?;
                }
            }
        }
        _ => bail!("Expected an OKX public market data subscription"),
    }
    Ok(rows)
}
