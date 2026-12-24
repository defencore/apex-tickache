//! Finite REST seeds for Binance and MEXC incremental books.
use crate::model::{books::REST_SEED_DEPTH, check_amount, price};
use anyhow::{Result, ensure};
use futures_util::future::BoxFuture;
use serde::Deserialize;

pub(super) type Levels = Vec<[String; 2]>;

#[derive(Deserialize)]
pub(super) struct Seed {
    #[serde(rename = "lastUpdateId")]
    pub version: u64,
    pub bids: Levels,
    pub asks: Levels,
}

impl Seed {
    pub fn validate(&self, venue: &str) -> Result<()> {
        // The projector uses the final seed price as its finite boundary.
        // Sorting a malformed REST prefix together with deltas would lose
        // that boundary and could expose levels beyond the known book.
        for (side, bids) in [(&self.bids, true), (&self.asks, false)] {
            ensure!(
                (1..=REST_SEED_DEPTH).contains(&side.len()),
                "Invalid {venue} REST seed depth"
            );
            let mut previous = None;
            for [p, qty] in side {
                check_amount(p)?;
                check_amount(qty)?;
                let key = price(p);
                ensure!(
                    key > (0, "", "") && price(qty) > (0, "", ""),
                    "Zero price or quantity in {venue} REST seed"
                );
                ensure!(
                    previous.is_none_or(|last| if bids { last > key } else { last < key }),
                    "Unordered or repeated price in {venue} REST seed"
                );
                previous = Some(key);
            }
        }
        Ok(())
    }
}

// The request and its wire backlog belong to one socket generation. Dropping
// the socket or exceeding either bound cancels the optional request as well.
const MAX_BYTES: usize = 512 << 10;
const MAX_FRAMES: usize = 64;

pub(super) struct PendingRefill<'a, F> {
    source: Source<'a>,
    frames: Vec<F>,
    bytes: usize,
}

enum Source<'a> {
    Request(BoxFuture<'a, Result<Seed>>),
    Ready(Seed),
}

impl<'a, F: AsRef<[u8]>> PendingRefill<'a, F> {
    pub fn new(request: impl Future<Output = Result<Seed>> + Send + 'a) -> Self {
        Self {
            source: Source::Request(Box::pin(request)),
            frames: Vec::new(),
            bytes: 0,
        }
    }

    pub async fn receive<T>(
        slot: &mut Option<Self>,
        frame: impl Future<Output = Result<T>>,
        symbol: &str,
    ) -> Result<T> {
        if let Some(pending) = slot
            && let Source::Request(request) = &mut pending.source
        {
            // Keep the in-flight socket read and pong handling alive when
            // the REST response wins. Busy sockets must still poll REST.
            tokio::pin!(frame);
            let result = tokio::select! {
                biased;
                result = request => result,
                message = &mut frame => return message,
            };
            match result {
                Ok(seed) => pending.source = Source::Ready(seed),
                Err(error) => {
                    tracing::debug!(%error, symbol, "Optional depth refill unavailable");
                    *slot = None;
                }
            }
            return frame.await;
        }
        frame.await
    }

    pub fn push(
        slot: &mut Option<Self>,
        frame: F,
        can_advance: impl FnOnce(u64) -> bool,
    ) -> Option<(Seed, Vec<F>)> {
        let pending = slot.as_mut()?;
        if let Source::Ready(seed) = &pending.source
            && !can_advance(seed.version)
        {
            // The seed already covers every accepted update so far. Wait for
            // the venue's first usable bridge, without growing the backlog.
            pending.frames.clear();
            pending.bytes = 0;
            return None;
        }
        let bytes = frame.as_ref().len();
        if bytes > MAX_BYTES - pending.bytes || pending.frames.len() >= MAX_FRAMES {
            *slot = None;
            return None;
        }
        pending.bytes += bytes;
        pending.frames.push(frame);
        if matches!(pending.source, Source::Request(_)) {
            return None;
        }
        let pending = slot.take()?;
        let Source::Ready(seed) = pending.source else {
            unreachable!()
        };
        Some((seed, pending.frames))
    }
}

#[cfg(test)]
#[test]
fn refill_backlog_cancels_at_either_limit() {
    // The admission budget accounts for wire bytes before any parsing.
    let bytes = include_bytes!("../../web/schemas.json");
    for size in [1, MAX_BYTES / 2] {
        let mut slot = Some(PendingRefill::new(std::future::pending()));
        let max = MAX_FRAMES.min(MAX_BYTES / size);
        for _ in 0..max {
            PendingRefill::push(&mut slot, &bytes[..size], |_| true);
            assert!(slot.is_some());
        }
        PendingRefill::push(&mut slot, &bytes[..size], |_| true);
        assert!(slot.is_none());
    }
}
