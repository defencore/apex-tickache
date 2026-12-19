//! The l2 stream indexes removals in the previous 20-level book. Resolve
//! both sides before changing the book, even for a five-level subscription.
use super::{Book, MarketData, Observation, TradeId, deserialize_ms};
use crate::{engine::BookFault, model::price};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Decompress, FlushDecompress, Status};
use serde::Deserialize;

const LEVELS: usize = 20;
const MAX_DIFF: usize = 16 * 1024;

#[derive(Deserialize)]
pub(super) enum Update<'a> {
    #[serde(rename = "s", borrow)]
    Snapshot(Book<'a>),
    #[serde(rename = "u", borrow)]
    Plain(Diff<'a>),
    #[serde(rename = "c")]
    Compressed(&'a str),
}

#[derive(Deserialize)]
pub(super) struct Diff<'a> {
    c: &'a str,
    #[serde(deserialize_with = "deserialize_ms")]
    t: u64,
    r: [Vec<usize>; 2],
    l: [Vec<Change>; 2],
}

#[derive(Deserialize)]
struct Change {
    p: String,
    s: String,
}

#[derive(Default)]
pub(super) struct Depth {
    last: Option<u64>,
    after_snapshot: bool,
    compressed: Vec<u8>,
    decoded: Vec<u8>,
    inflater: Option<Decompress>,
}

impl Depth {
    pub fn seeded(&self) -> bool {
        self.last.is_some()
    }

    fn inflate(&mut self, payload: &str) -> Result<Diff<'_>> {
        ensure!(payload.len() <= MAX_DIFF, "Oversized Hyperliquid L2 frame");
        self.compressed.clear();
        STANDARD.decode_vec(payload, &mut self.compressed)?;
        self.decoded.clear();
        self.decoded.reserve_exact(MAX_DIFF);
        // The wire format is a raw DEFLATE stream without a zlib header.
        let inflater = self.inflater.get_or_insert_with(|| Decompress::new(false));
        inflater.reset(false);
        let status = inflater.decompress_vec(
            &self.compressed,
            &mut self.decoded,
            FlushDecompress::Finish,
        )?;
        ensure!(
            status == Status::StreamEnd && inflater.total_in() == self.compressed.len() as u64,
            "Invalid or oversized Hyperliquid L2 diff"
        );
        Ok(serde_json::from_slice(&self.decoded)?)
    }

    pub fn apply<'a>(
        &mut self,
        update: Update<'_>,
        coin: &str,
        received_ms: u64,
        previous: impl Fn(bool, usize) -> Option<&'a str>,
    ) -> Result<Option<(bool, Observation)>> {
        let last = self.last;
        let after_snapshot = self.after_snapshot;
        let row = |time, data| Observation {
            id: TradeId::Absent,
            source_ms: Some(time),
            event_ms: None,
            received_ms,
            data,
        };
        let diff = match update {
            Update::Snapshot(book) => {
                ensure!(book.coin == coin, "Unexpected Hyperliquid book instrument");
                for (index, side) in book.levels.iter().enumerate() {
                    ensure!(
                        (1..=LEVELS).contains(&side.len())
                            && side.windows(2).all(|pair| {
                                let order = price(pair[0].px).cmp(&price(pair[1].px));
                                if index == 0 {
                                    order.is_gt()
                                } else {
                                    order.is_lt()
                                }
                            }),
                        BookFault::Sequence
                    );
                }
                self.last = Some(book.time);
                self.after_snapshot = true;
                return Ok(Some((true, row(book.time, book.data(LEVELS as u16)))));
            }
            Update::Plain(diff) => diff,
            Update::Compressed(payload) => self.inflate(payload)?,
        };
        ensure!(diff.c == coin, "Unexpected Hyperliquid diff instrument");
        // The first diff can be for the very block used as the seed.
        // Its removal indexes then refer to a book we never received.
        if after_snapshot && last == Some(diff.t) {
            self.after_snapshot = false;
            return Ok(None);
        }
        // Block times cannot prove continuity, but a stale diff
        // would remove the wrong levels from the current book.
        let time = diff.t;
        ensure!(last.is_some_and(|t| time > t), BookFault::Sequence);
        let data = diff.apply(previous)?;
        self.last = Some(time);
        self.after_snapshot = false;
        Ok(Some((false, row(time, data))))
    }
}

impl Diff<'_> {
    fn apply<'a>(self, previous: impl Fn(bool, usize) -> Option<&'a str>) -> Result<MarketData> {
        let side = |bid, removals: Vec<usize>, changes: Vec<Change>| -> Result<Vec<[String; 2]>> {
            ensure!(
                removals.len().max(changes.len()) <= LEVELS,
                BookFault::Sequence
            );
            let mut rows = Vec::with_capacity(removals.len() + changes.len());
            let mut removed = [false; LEVELS];
            for index in removals {
                ensure!(index < LEVELS && !removed[index], BookFault::Sequence);
                removed[index] = true;
                let price = previous(bid, index).ok_or(BookFault::Sequence)?;
                rows.push([price.into(), "0".into()]);
            }
            rows.extend(changes.into_iter().map(|change| [change.p, change.s]));
            Ok(rows)
        };
        let [bid_removals, ask_removals] = self.r;
        let [bids, asks] = self.l;
        Ok(MarketData::OrderBook {
            bids: side(true, bid_removals, bids)?,
            asks: side(false, ask_removals, asks)?,
            quantity_unit: "base".into(),
        })
    }
}
