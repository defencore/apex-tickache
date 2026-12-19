//! Both MEXC streams batch consecutive versions. Subscribe first, request
//! a bounded REST seed after the first data packet and publish only once a
//! socket range covers the next version. Never reuse a seed after a reconnect.
use super::{
    Context, Duration, Instant, Market, MarketData, Mexc, Observation, Result, Sink, TradeId,
    ensure, futures, now_ms,
};
use crate::engine::BookFault;
use serde::Deserialize;
use tokio::time::timeout;

type Levels = Vec<[String; 2]>;

#[derive(Deserialize)]
pub(super) struct Seed {
    #[serde(rename = "lastUpdateId")]
    pub version: u64,
    pub bids: Levels,
    pub asks: Levels,
}

pub(super) struct Diff {
    pub first: u64,
    pub last: u64,
    pub source: Option<u64>,
    pub sent: u64,
    pub bids: Levels,
    pub asks: Levels,
}

pub(super) struct Bridge<'a> {
    api: &'a Mexc,
    market: Market,
    wire: &'a str,
    last: Option<u64>,
    pending: Option<Seed>,
}

impl<'a> Bridge<'a> {
    pub fn new(api: &'a Mexc, market: Market, wire: &'a str) -> Self {
        Self {
            api,
            market,
            wire,
            last: None,
            pending: None,
        }
    }

    async fn seed(&self, first: u64) -> Result<Seed> {
        let wire = self.wire;
        let url = match self.market {
            Market::Spot => format!("https://api.mexc.com/api/v3/depth?symbol={wire}&limit=1000"),
            Market::Futures => {
                format!("https://api.mexc.com/api/v1/contract/depth/{wire}?limit=1000")
            }
        };
        // A cached REST response can lag behind the first live range.
        for _ in 0..3 {
            let body = self.api.get(&url).await?;
            ensure!(body.len() <= 512 << 10, "Oversized MEXC REST seed");
            let seed: Seed = match self.market {
                Market::Spot => serde_json::from_slice(&body)?,
                Market::Futures => futures::seed(&body)?,
            };
            ensure!(
                (1..=1000).contains(&seed.bids.len()) && (1..=1000).contains(&seed.asks.len()),
                "Invalid MEXC REST seed depth"
            );
            if first <= seed.version.saturating_add(1) {
                return Ok(seed);
            }
        }
        Err(BookFault::Sequence.into())
    }

    async fn apply(
        &mut self,
        mut diff: Diff,
        mut received: Instant,
        mut at: u64,
    ) -> Result<Option<(bool, Observation, Instant)>> {
        ensure!(diff.first <= diff.last, BookFault::Sequence);
        if self.last.is_none() {
            // TCP backpressure bounds data queued during the REST request.
            // Keep this deadline shorter than the heartbeat timeout.
            let seed = timeout(Duration::from_secs(8), self.seed(diff.first))
                .await
                .context("MEXC book seed timed out")??;
            self.last = Some(seed.version);
            self.pending = Some(seed);
            received = Instant::now();
            at = now_ms();
        }
        let previous = self.last.context(BookFault::Sequence)?;
        if diff.last <= previous {
            return Ok(None);
        }
        ensure!(
            diff.first <= previous.saturating_add(1),
            BookFault::Sequence
        );
        self.last = Some(diff.last);
        let snapshot = self.pending.is_some();
        if let Some(mut seed) = self.pending.take() {
            // The common engine applies absolute quantities in wire order.
            seed.bids.append(&mut diff.bids);
            seed.asks.append(&mut diff.asks);
            diff.bids = seed.bids;
            diff.asks = seed.asks;
        }
        let unit = match self.market {
            Market::Spot => "base",
            Market::Futures => "contracts",
        };
        let row = Observation {
            id: TradeId::Text(diff.last.to_string()),
            source_ms: Some(diff.source.unwrap_or(diff.sent)),
            event_ms: diff.source.map(|_| diff.sent),
            received_ms: at,
            data: MarketData::OrderBook {
                bids: diff.bids,
                asks: diff.asks,
                quantity_unit: unit.into(),
            },
        };
        Ok(Some((snapshot, row, received)))
    }

    pub async fn publish(
        &mut self,
        diff: Diff,
        received: Instant,
        at: u64,
        sink: &mut Sink,
    ) -> Result<()> {
        if let Some((snapshot, row, received)) = self.apply(diff, received, at).await? {
            sink.l2(snapshot, row, None, received).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Feed, Subscription, spot};
    use super::*;

    #[tokio::test]
    #[ignore = "opens public MEXC spot and futures WebSockets and requests REST seeds"]
    async fn live_mexc_depth_gap() -> Result<()> {
        let api = Mexc::new()?;
        for (market, wire) in [(Market::Spot, "BTCUSDT"), (Market::Futures, "BTC_USDT")] {
            timeout(Duration::from_secs(25), check(&api, market, wire)).await??;
        }
        Ok(())
    }

    async fn check(api: &Mexc, market: Market, wire: &str) -> Result<()> {
        let cfg = Subscription {
            exchange: "mexc".into(),
            symbol: "BTCUSDT".into(),
            market,
            feed: Feed::OrderBookL2,
            depth: Some(50),
            update_ms: None,
            interval_minutes: 1,
            retention_hours: 1,
        };
        let (mut socket, channel, _) = Mexc::connect(&cfg, wire, &api.channels.next).await?;
        let mut bridge = Bridge::new(api, market, wire);
        let _ack = socket.receive_raw().await?;
        let mut rows = 0;
        loop {
            let (message, received, at) = socket.receive_raw().await?;
            let bytes = message.into_data();
            let diff = match market {
                Market::Spot => spot::diff(&bytes, wire, &channel)?,
                Market::Futures => serde_json::from_slice::<futures::Frame>(&bytes)?.diff(wire)?,
            };
            // Drop one real advancing range after the initial join and verify
            // the next range cannot silently cross the missing versions.
            if rows == 4 && bridge.last.is_some_and(|last| diff.last > last) {
                rows += 1;
                continue;
            }
            if rows == 5 && bridge.last.is_some_and(|last| diff.first > last + 1) {
                let error = bridge.apply(diff, received, at).await.unwrap_err();
                assert!(matches!(
                    error.downcast_ref::<BookFault>(),
                    Some(BookFault::Sequence)
                ));
                return Ok(());
            }
            if let Some((snapshot, _, _)) = bridge.apply(diff, received, at).await? {
                assert_eq!(snapshot, rows == 0);
                rows += 1;
            }
        }
    }
}
