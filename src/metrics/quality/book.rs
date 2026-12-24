//! Per-snapshot checks for top-of-book observations. Venues do not share
//! update-ID semantics. Preserve every observation and report what we saw.
use super::Sample;
use crate::model::{MarketData, price};
use serde::Serialize;
use std::cmp::Ordering;

#[derive(Clone, Copy, Default)]
pub(crate) struct BookCheck {
    unordered: bool,
    best_bid_vs_ask: Option<Ordering>,
}

pub(super) const PERSISTENT: usize = 3;

// Input has passed check_amount. Compare positive decimals exactly without
// parsing a float or scaling into an integer of limited precision.
type Price<'a> = (usize, &'a str, &'a str);

// Bids descend and asks ascend. Even if levels arrive in the wrong order,
// use the actual extremes to detect a crossed or locked book.
fn side(levels: &[[String; 2]], direction: Ordering) -> (Option<Price<'_>>, bool) {
    let mut prices = levels.iter().map(|[p, _]| price(p));
    let Some(mut previous) = prices.next() else {
        return (None, false);
    };
    let mut best = previous;
    let mut unordered = false;
    for current in prices {
        unordered |= previous.cmp(&current) != direction;
        if unordered && current.cmp(&best) == direction {
            best = current;
        }
        previous = current;
    }
    (Some(best), unordered)
}

impl BookCheck {
    pub(crate) fn unordered(self) -> bool {
        self.unordered
    }

    pub(super) fn anomalous(self) -> bool {
        // A locked book can be valid. Repeated timestamps are common too.
        self.unordered || matches!(self.best_bid_vs_ask, None | Some(Ordering::Greater))
    }

    pub(crate) fn inspect(data: &MarketData) -> Self {
        if let MarketData::OrderBookL2 {
            best_bid, best_ask, ..
        }
        | MarketData::BookTicker {
            best_bid, best_ask, ..
        } = data
        {
            return Self {
                unordered: false,
                best_bid_vs_ask: Some(price(best_bid).cmp(&price(best_ask))),
            };
        }
        let MarketData::OrderBook { bids, asks, .. } = data else {
            return Self::default();
        };
        let (bid, bad_bids) = side(bids, Ordering::Greater);
        let (ask, bad_asks) = side(asks, Ordering::Less);
        Self {
            unordered: bad_bids || bad_asks,
            best_bid_vs_ask: bid.zip(ask).map(|(b, a)| b.cmp(&a)),
        }
    }
}

#[derive(Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Status {
    #[default]
    Insufficient,
    Normal,
    Anomalous,
    Persistent,
}

#[derive(Default, Serialize)]
pub(super) struct Report {
    status: Status,
    consecutive_anomalies: usize,
    unordered: usize,
    locked: usize,
    crossed: usize,
    missing_side: usize,
    source_repeats: usize,
    source_regressions: usize,
}

impl Report {
    pub fn anomalous(&self) -> bool {
        self.consecutive_anomalies != 0
    }

    pub fn observe(&mut self, row: &Sample, prior: Option<&Sample>) {
        if row.book.anomalous() {
            self.consecutive_anomalies += 1;
            self.status = if self.consecutive_anomalies >= PERSISTENT {
                Status::Persistent
            } else {
                Status::Anomalous
            };
        } else {
            self.consecutive_anomalies = 0;
            self.status = Status::Normal;
        }
        self.unordered += usize::from(row.book.unordered);
        match row.book.best_bid_vs_ask {
            None => self.missing_side += 1,
            Some(Ordering::Equal) => self.locked += 1,
            Some(Ordering::Greater) => self.crossed += 1,
            Some(Ordering::Less) => {}
        }
        // A repeated timestamp can still describe a different snapshot.
        if let Some((current, previous)) = row.source_ms().zip(prior.and_then(Sample::source_ms)) {
            self.source_repeats += usize::from(current == previous);
            self.source_regressions += usize::from(current < previous);
        }
    }
}
