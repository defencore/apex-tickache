//! OKX public channels. Every books5 message is a complete snapshot, even
//! across sequence resets. No local book or inferred liquidation fills.
use super::{Feed, Market, Side, Subscription, TradeId, epoch_ms, packet};
use crate::model::{MarketData, Observation};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Book<'a> {
    ts: &'a str,
    seq_id: Option<u64>,
    #[serde(borrow)]
    bids: Vec<[&'a str; 4]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 4]>,
}

fn levels(side: Vec<[&str; 4]>) -> Result<Vec<[String; 2]>> {
    ensure!(side.len() <= 5, "Too many levels on OKX books5");
    // Drop the deprecated third field and the order count.
    Ok(side
        .into_iter()
        .map(|[px, sz, _, _]| [px.into(), sz.into()])
        .collect())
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
        Feed::OrderBook => {
            let unit = match config.market {
                Market::Spot => "base",
                Market::Futures => "contracts",
            };
            for book in packet::<Book<'_>>(bytes, config.feed, instrument)? {
                record(
                    book.seq_id.map_or(TradeId::Absent, TradeId::Numeric),
                    book.ts,
                    MarketData::OrderBook {
                        bids: levels(book.bids)?,
                        asks: levels(book.asks)?,
                        quantity_unit: unit.into(),
                    },
                )?;
            }
        }
        Feed::OpenInterest | Feed::MarkPrice => {
            for item in packet::<SwapUpdate<'_>>(bytes, config.feed, instrument)? {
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
            for item in packet::<Liquidations<'_>>(bytes, config.feed, instrument)? {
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
