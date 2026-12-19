//! Join a REST book to its live update range before publishing anything.
//! A new socket always requires a new join. The shared L2 engine projects
//! the resulting price map to the requested number of levels.
use super::{
    Binance, deserialize_ms, epoch_ms, pace,
    socket::{Socket, receive},
};
use crate::{
    engine::{BookFault, Sink},
    model::{Market, MarketData, Observation, Subscription, TradeId, now_ms},
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::time::{Duration, Instant};

type Levels = Vec<[String; 2]>;
const SEED_DEPTH: usize = 1_000;
const MAX_BUFFER: usize = 2 << 20;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seed {
    last_update_id: u64,
    bids: Levels,
    asks: Levels,
}

#[derive(Deserialize)]
struct Diff {
    e: String,
    s: String,
    st: Option<u8>,
    #[serde(rename = "E", deserialize_with = "deserialize_ms")]
    event_ms: u64,
    #[serde(rename = "T")]
    transaction_ms: Option<u64>,
    #[serde(rename = "U")]
    first: u64,
    #[serde(rename = "u")]
    last: u64,
    pu: Option<u64>,
    b: Levels,
    a: Levels,
}

impl Diff {
    fn parse(bytes: &[u8], config: &Subscription) -> Result<Self> {
        let mut diff: Self =
            serde_json::from_slice(bytes).context("Invalid Binance depth update")?;
        ensure!(
            diff.e == "depthUpdate"
                && diff.s == config.symbol
                && diff.st.is_none_or(|st| st == 1)
                && diff.first <= diff.last,
            "Unexpected Binance depth update"
        );
        diff.transaction_ms = diff.transaction_ms.map(epoch_ms).transpose()?;
        ensure!(
            config.market == Market::Spot || (diff.pu.is_some() && diff.transaction_ms.is_some()),
            "Incomplete Binance USD-M depth update"
        );
        Ok(diff)
    }

    fn row(self, received_ms: u64) -> Observation {
        Observation {
            id: TradeId::Numeric(self.last),
            source_ms: Some(self.transaction_ms.unwrap_or(self.event_ms)),
            event_ms: self.transaction_ms.map(|_| self.event_ms),
            received_ms,
            data: MarketData::OrderBook {
                bids: self.b,
                asks: self.a,
                quantity_unit: "base".into(),
            },
        }
    }
}

struct Sequence {
    market: Market,
    last: u64,
    joined: bool,
}

impl Sequence {
    fn accept(&mut self, update: &Diff) -> Result<bool> {
        // Spot needs the next ID. USD-M requires the snapshot ID itself in
        // the initial range, then links updates by pu across non-dense IDs.
        let initial_futures = self.market == Market::Futures && !self.joined;
        if update.last < self.last || (update.last == self.last && !initial_futures) {
            return Ok(false);
        }
        let contiguous = match self.market {
            Market::Spot => update.first <= self.last.saturating_add(1),
            Market::Futures if initial_futures => update.first <= self.last,
            Market::Futures => update.pu == Some(self.last),
        };
        ensure!(contiguous, BookFault::Sequence);
        self.last = update.last;
        self.joined = true;
        Ok(true)
    }
}

impl Binance {
    async fn seed(&self, config: &Subscription) -> Result<Seed> {
        // Share the recovery budget. The 1000-level snapshot costs 50
        // Spot or 20 USD-M weight, including when re-synchronizing.
        let (endpoint, spacing) = match config.market {
            Market::Spot => ("https://data-api.binance.vision/api/v3/depth", 800),
            Market::Futures => ("https://fapi.binance.com/fapi/v1/depth", 2000),
        };
        let url = format!("{endpoint}?symbol={}&limit={SEED_DEPTH}", config.symbol);
        pace(
            &self.state(config.market).next_recovery,
            Duration::from_millis(spacing),
        )
        .await;
        let body = self.get(config.market, &url, 512 << 10).await?;
        let seed: Seed = serde_json::from_slice(&body).context("Invalid Binance REST depth")?;
        ensure!(
            seed.bids.len() <= SEED_DEPTH && seed.asks.len() <= SEED_DEPTH,
            "Excessive Binance REST depth"
        );
        Ok(seed)
    }

    async fn join_depth(
        &self,
        config: &Subscription,
        socket: &mut Socket,
    ) -> Result<(Sequence, Observation, Instant)> {
        let (text, _, _) = receive(socket).await?;
        let mut size = text.len();
        let mut buffer = vec![Diff::parse(text.as_bytes(), config)?];
        let mut retries = 0;
        let mut seed = loop {
            let fetch = self.seed(config);
            tokio::pin!(fetch);
            let seed = loop {
                tokio::select! {
                    result = &mut fetch => break result?,
                    frame = receive(socket) => {
                        let (text, _, _) = frame?;
                        size += text.len();
                        ensure!(size <= MAX_BUFFER && buffer.len() < 256, BookFault::Sequence);
                        buffer.push(Diff::parse(text.as_bytes(), config)?);
                    }
                }
            };
            if seed.last_update_id >= buffer[0].first {
                break seed;
            }
            retries += 1;
            ensure!(retries <= 2, BookFault::Sequence);
        };
        let mut received = Instant::now();
        let mut at = now_ms();
        let mut sequence = Sequence {
            market: config.market,
            last: seed.last_update_id,
            joined: false,
        };
        let mut pending = buffer.into_iter();
        let mut latest = None;
        let mut update = loop {
            let mut diff = if let Some(diff) = pending.next() {
                diff
            } else if let Some(diff) = latest {
                break diff;
            } else {
                // The REST response is newer than every buffered update.
                // Wait for the first range covering the join.
                let (text, instant, ms) = receive(socket).await?;
                received = instant;
                at = ms;
                Diff::parse(text.as_bytes(), config)?
            };
            if sequence.accept(&diff)? {
                seed.bids.append(&mut diff.b);
                seed.asks.append(&mut diff.a);
                latest = Some(diff);
            }
        };
        // The map applies the seed and each absolute change in order, including
        // deletes. Publish one snapshot at the time both inputs were available,
        // never buffered rows whose receipt predates their own base snapshot.
        update.b = seed.bids;
        update.a = seed.asks;
        Ok((sequence, update.row(at), received))
    }

    pub(super) async fn depth(
        &self,
        config: &Subscription,
        sink: &mut Sink,
        socket: &mut Socket,
    ) -> Result<()> {
        let (mut sequence, row, received) = self.join_depth(config, socket).await?;
        sink.l2(true, row, None, received).await?;
        sink.connected();
        loop {
            let (text, received, ms) = receive(socket).await?;
            let diff = Diff::parse(text.as_bytes(), config)?;
            if sequence.accept(&diff)? {
                sink.l2(false, diff.row(ms), None, received).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Feed;
    use tokio::time::timeout;

    #[tokio::test]
    #[ignore = "Joins live Binance Spot and USD-M SOLUSDT books, drops an update and reconnects"]
    async fn live_depth_gap_and_rejoin() -> Result<()> {
        let client = Binance::new()?;
        for market in [Market::Spot, Market::Futures] {
            timeout(Duration::from_secs(60), async {
                let config = Subscription {
                    exchange: "binance".into(),
                    symbol: "SOLUSDT".into(),
                    market,
                    feed: Feed::OrderBookL2,
                    interval_minutes: 1,
                    retention_hours: 1,
                    depth: Some(500),
                    update_ms: Some(100),
                };
                let mut socket = client.connect(&config).await?;
                let (mut sequence, seed, _) = client.join_depth(&config, &mut socket).await?;
                assert_eq!(seed.id.number(), Some(sequence.last));
                assert!(seed.source_ms.is_some());
                assert_eq!(seed.event_ms.is_some(), market == Market::Futures);
                // Only the interrupted cursor misses the first live change.
                let mut interrupted = Sequence { ..sequence };
                let mut accepted = 0;
                loop {
                    let (text, _, _) = receive(&mut socket).await?;
                    let diff = Diff::parse(text.as_bytes(), &config)?;
                    if !sequence.accept(&diff)? {
                        continue;
                    }
                    assert!(!sequence.accept(&diff)?);
                    accepted += 1;
                    if accepted == 2 {
                        let err = interrupted.accept(&diff).unwrap_err();
                        assert!(matches!(err.downcast_ref(), Some(BookFault::Sequence)));
                        break;
                    }
                }
                drop(socket);
                let mut socket = client.connect(&config).await?;
                let (fresh, _, _) = client.join_depth(&config, &mut socket).await?;
                ensure!(fresh.joined && fresh.last >= sequence.last, "Stale rejoin");
                Ok::<_, anyhow::Error>(())
            })
            .await??;
        }
        Ok(())
    }
}
