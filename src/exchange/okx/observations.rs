//! OKX public channels. Only books uses incremental updates.
use super::{Feed, Market, Side, Subscription, TradeId, epoch_ms, packet};
use crate::{
    engine::BookFault,
    model::{MarketData, Observation},
};
use anyhow::{Context, Result, bail, ensure};
use serde::{
    Deserialize, Deserializer,
    de::{SeqAccess, Visitor},
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Book<'a> {
    ts: &'a str,
    seq_id: Option<u64>,
    prev_seq_id: Option<i64>,
    #[serde(deserialize_with = "levels")]
    bids: Vec<[String; 2]>,
    #[serde(deserialize_with = "levels")]
    asks: Vec<[String; 2]>,
}

fn levels<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<[String; 2]>, D::Error> {
    // Decode directly into the writer's representation. The two unused
    // columns are still required to be strings in a four-column level.
    struct Levels;
    impl<'de> Visitor<'de> for Levels {
        type Value = Vec<[String; 2]>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an OKX order book side")
        }
        fn visit_seq<S: SeqAccess<'de>>(self, mut rows: S) -> Result<Self::Value, S::Error> {
            let Some([px, sz, _, _]) = rows.next_element::<[&'de str; 4]>()? else {
                return Ok(Vec::new());
            };
            // One allocation for books5, none for empty incremental sides.
            let mut out = Vec::with_capacity(5);
            out.push([px.into(), sz.into()]);
            while let Some([px, sz, _, _]) = rows.next_element::<[&'de str; 4]>()? {
                out.push([px.into(), sz.into()]);
            }
            Ok(out)
        }
    }
    input.deserialize_seq(Levels)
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
    let seq = book.seq_id;
    let row = book.into_observation(config, received_ms, snapshot)?;
    *last_update = seq;
    Ok(Some((snapshot, row)))
}

// Routing already checked the books5 envelope, including its channel,
// instrument and action. A fixed array enforces exactly one book.
pub(super) fn shared_book(
    data: &[u8],
    config: &Subscription,
    received_ms: u64,
) -> Result<Observation> {
    ensure!(
        config.feed == Feed::OrderBook,
        "Expected a books5 subscription"
    );
    let [book]: [Book<'_>; 1] = serde_json::from_slice(data)?;
    book.into_observation(config, received_ms, true)
}

impl Book<'_> {
    fn into_observation(
        self,
        config: &Subscription,
        received_ms: u64,
        snapshot: bool,
    ) -> Result<Observation> {
        if snapshot {
            let depth = match config.feed {
                Feed::BookTicker => 1,
                Feed::OrderBook => 5,
                _ => 400,
            };
            ensure!(
                self.bids.len().max(self.asks.len()) <= depth,
                "Oversized OKX book snapshot"
            );
        }
        let source_ms = epoch_ms(self.ts.parse().context("Invalid OKX book timestamp")?)?;
        let unit = match config.market {
            Market::Spot => "base",
            Market::Futures => "contracts",
        };
        Ok(Observation {
            id: self.seq_id.map_or(TradeId::Absent, TradeId::Numeric),
            source_ms: Some(source_ms),
            event_ms: None,
            received_ms,
            data: MarketData::OrderBook {
                bids: self.bids,
                asks: self.asks,
                quantity_unit: unit.into(),
            },
        })
    }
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
            let updates: Vec<SwapUpdate<'_>> = serde_json::from_slice(bytes)?;
            ensure!(!updates.is_empty(), "Empty OKX update");
            for item in updates {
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
        _ => bail!("Expected an OKX public market data subscription"),
    }
    Ok(rows)
}

impl super::shared::liquidations::Source for super::Okx {
    const URL: &'static str = super::PUBLIC;
    const SPACING: std::time::Duration = <Self as super::shared::Protocol>::SPACING;
    const HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(15);

    fn subscribe() -> String {
        super::subscription(Feed::Liquidations, "SWAP")
    }

    fn decode(
        text: &str,
        received_ms: u64,
        targets: &mut super::shared::liquidations::Targets,
    ) -> Result<bool> {
        let packet = packet::<Liquidations<'_>>(text.as_bytes(), Feed::Liquidations, "SWAP")?;
        if packet.event.is_some() {
            return Ok(true);
        }
        for item in packet.data {
            if item.inst_type != "SWAP" {
                continue;
            }
            // Key by complete instrument name including settlement currency.
            let Some(rows) = targets.rows(item.inst_id) else {
                continue;
            };
            for detail in item.details {
                let side = match detail.side {
                    Side::Buy => "buy",
                    Side::Sell => "sell",
                };
                rows.push(Observation {
                    id: TradeId::Absent,
                    source_ms: Some(epoch_ms(
                        detail.ts.parse().context("Invalid OKX timestamp")?,
                    )?),
                    event_ms: None,
                    received_ms,
                    data: MarketData::Liquidations {
                        side: side.into(),
                        price: detail.bk_px.into(),
                        price_type: "liquidation_mark".into(),
                        quantity: detail.sz.into(),
                        quantity_unit: "contracts".into(),
                        average_price: None,
                        filled_quantity: None,
                    },
                });
            }
        }
        Ok(false)
    }
}
