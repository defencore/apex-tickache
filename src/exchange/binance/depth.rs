//! Join a REST book to its live update range before publishing anything.
//! A new socket always requires a new join. The shared L2 engine projects
//! the resulting price map to the requested number of levels.
use super::{
    Binance, MarketState, deserialize_ms, epoch_ms, pace,
    socket::{Socket, receive},
};
use crate::{
    engine::{BookFault, Sink},
    model::{Market, MarketData, Observation, Subscription, TradeId, now_ms},
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    borrow::Cow,
    time::{Duration, Instant},
};
use tokio::{
    sync::SemaphorePermit,
    time::{sleep_until, timeout},
};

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

// The socket has already validated UTF-8. Borrow the two header strings
// for routing and keep only owned book changes in the REST join buffer.
#[derive(Deserialize)]
struct WireDiff<'a> {
    #[serde(borrow)]
    e: Cow<'a, str>,
    #[serde(borrow)]
    s: Cow<'a, str>,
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

struct Diff {
    event_ms: u64,
    transaction_ms: Option<u64>,
    first: u64,
    last: u64,
    pu: Option<u64>,
    b: Levels,
    a: Levels,
}

impl Diff {
    fn parse(text: &str, config: &Subscription) -> Result<Self> {
        let diff: WireDiff<'_> =
            serde_json::from_str(text).context("Invalid Binance depth update")?;
        ensure!(
            diff.e == "depthUpdate"
                && diff.s == config.symbol
                && diff.st.is_none_or(|st| st == 1)
                && diff.first <= diff.last,
            "Unexpected Binance depth update"
        );
        ensure!(
            config.market == Market::Spot || (diff.pu.is_some() && diff.transaction_ms.is_some()),
            "Incomplete Binance USD-M depth update"
        );
        Ok(Self {
            event_ms: diff.event_ms,
            transaction_ms: diff.transaction_ms.map(epoch_ms).transpose()?,
            first: diff.first,
            last: diff.last,
            pu: diff.pu,
            b: diff.b,
            a: diff.a,
        })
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

impl MarketState {
    // Wait for the shared recovery queue before opening a socket. This is
    // only admission control: the REST request still has to take its own
    // paced turn. No recovery or cooldown lock spans the network handshake.
    async fn depth_slot(&self) -> Result<SemaphorePermit<'_>> {
        let permit = self.depth_joins.acquire().await?;
        // Sample the queue once. Rechecking it here could starve books
        // indefinitely under a steady flow of trade recovery requests.
        let next = *self.next_recovery.lock().await;
        let cooldown = *self.blocked_until.lock().await;
        let ready = cooldown.map_or(next, |until| next.max(until));
        if ready > Instant::now() {
            sleep_until(ready.into()).await;
        }
        Ok(permit)
    }

    // Charge each 1,000-level seed, including retries, against the same
    // weight budget as trade history (50 Spot or 20 USD-M).
    async fn pace_seed(&self, market: Market) {
        let spacing = match market {
            Market::Spot => Duration::from_millis(800),
            Market::Futures => Duration::from_secs(2),
        };
        pace(&self.next_recovery, spacing).await;
    }
}

impl Binance {
    async fn seed(&self, config: &Subscription) -> Result<Seed> {
        let endpoint = match config.market {
            Market::Spot => "https://data-api.binance.vision/api/v3/depth",
            Market::Futures => "https://fapi.binance.com/fapi/v1/depth",
        };
        let url = format!("{endpoint}?symbol={}&limit={SEED_DEPTH}", config.symbol);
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
        sink: Option<&Sink>,
    ) -> Result<(Socket, Sequence, Observation, Instant)> {
        let state = self.state(config.market);
        let mut slot = Some(state.depth_slot().await?);
        let mut socket = self.connect(config).await?;
        // Enable the book watchdog for a socket that only answers pings.
        // The stream remains unready until the first L2 snapshot is accepted.
        if let Some(sink) = sink {
            sink.connected();
        }
        // A quiet pair must not monopolize a slot while waiting for the
        // first update. Keep reading heartbeats and rejoin the FIFO on demand.
        let mut first = {
            let first = receive(&mut socket);
            tokio::pin!(first);
            match timeout(Duration::from_secs(3), &mut first).await {
                Ok(frame) => frame?.0,
                Err(_) => {
                    slot.take();
                    first.await?.0
                }
            }
        };
        // The shared recovery queue can legitimately outlast the watchdog
        // grace period. REST has its own timeout, including on retries.
        if let Some(sink) = sink {
            sink.connecting();
        }
        let gate = async {
            let slot = match slot {
                Some(permit) => permit,
                None => state.depth_slot().await?,
            };
            state.pace_seed(config.market).await;
            Ok::<_, anyhow::Error>(slot)
        };
        tokio::pin!(gate);
        // Keep only the newest pre-request message. The seed must cover
        // its first ID. Buffer all subsequent changes from request dispatch.
        let permit = loop {
            tokio::select! {
                biased;
                slot = &mut gate => break slot?,
                frame = receive(&mut socket) => first = frame?.0,
            }
        };
        let mut size = first.len();
        let mut buffer = vec![Diff::parse(&first, config)?];
        drop(first);
        let mut retries = 0;
        let mut seed = loop {
            let fetch = async move {
                if retries != 0 {
                    state.pace_seed(config.market).await;
                }
                self.seed(config).await
            };
            tokio::pin!(fetch);
            let seed = loop {
                tokio::select! {
                    result = &mut fetch => break result?,
                    frame = receive(&mut socket) => {
                        let (text, _, _) = frame?;
                        size += text.len();
                        ensure!(size <= MAX_BUFFER && buffer.len() < 256, BookFault::Sequence);
                        buffer.push(Diff::parse(&text, config)?);
                    }
                }
            };
            if seed.last_update_id >= buffer[0].first {
                break seed;
            }
            retries += 1;
            ensure!(retries <= 2, BookFault::Sequence);
        };
        // A seed newer than the buffer may need another exchange update.
        // Do not hold admission across that unbounded wait or steady state.
        drop(permit);
        if let Some(sink) = sink {
            sink.connected();
        }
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
                let (text, instant, ms) = receive(&mut socket).await?;
                received = instant;
                at = ms;
                Diff::parse(&text, config)?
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
        Ok((socket, sequence, update.row(at), received))
    }

    pub(super) async fn depth(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        let (mut socket, mut sequence, row, received) = self.join_depth(config, Some(sink)).await?;
        sink.l2(true, row, None, received).await?;
        loop {
            let (text, received, ms) = receive(&mut socket).await?;
            let diff = Diff::parse(&text, config)?;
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

    fn book(market: Market, symbol: &str) -> Subscription {
        Subscription {
            exchange: "binance".into(),
            symbol: symbol.into(),
            market,
            feed: Feed::OrderBookL2,
            interval_minutes: 1,
            retention_hours: 1,
            depth: Some(500),
            update_ms: Some(100),
        }
    }

    #[tokio::test]
    async fn depth_admission_is_bounded_per_market_and_fifo() -> Result<()> {
        let client = Binance::new()?;
        let market = &client.futures;
        let first = market.depth_slot().await?;
        let second = market.depth_slot().await?;
        // Exercise the service's 32-stream maximum without opening sockets.
        let mut queue = std::collections::VecDeque::new();
        for _ in 2..32 {
            let mut join = Box::pin(market.depth_slot());
            assert!(futures_util::poll!(&mut join).is_pending());
            queue.push_back(join);
        }
        // Neither trade history nor the other market needs a Futures slot.
        assert!(market.next_recovery.try_lock().is_ok());
        assert!(futures_util::poll!(Box::pin(client.spot.depth_slot())).is_ready());
        drop(first);
        for mut join in queue {
            let permit = futures_util::poll!(&mut join);
            assert!(permit.is_ready());
            drop(permit);
        }
        drop(second);
        assert_eq!(market.depth_joins.available_permits(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_a_join_preserves_the_shared_recovery_budget() -> Result<()> {
        let state = MarketState::default();
        state.pace_seed(Market::Futures).await;
        let deadline = *state.next_recovery.lock().await;
        for cooldown in [false, true] {
            if cooldown {
                *state.next_recovery.lock().await = Instant::now();
                *state.blocked_until.lock().await = Some(deadline);
            }
            let mut join = Box::pin(state.depth_slot());
            assert!(futures_util::poll!(&mut join).is_pending());
            assert_eq!(state.depth_joins.available_permits(), 1);
            // The cooldown and pacing mutexes must remain available.
            assert!(state.blocked_until.try_lock().is_ok());
            assert!(state.next_recovery.try_lock().is_ok());
            drop(join);
            assert_eq!(state.depth_joins.available_permits(), 2);
            if !cooldown {
                assert_eq!(*state.next_recovery.lock().await, deadline);
            }
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Starts three live Binance USD-M books concurrently and checks the next update"]
    async fn live_concurrent_depth_startup() -> Result<()> {
        let client = Binance::new()?;
        let books = ["BTCUSDT", "ETHUSDT", "SOLUSDT"].map(|symbol| book(Market::Futures, symbol));
        let joins = books.iter().map(|config| async {
            let (mut socket, mut sequence, seed, _) = client.join_depth(config, None).await?;
            assert_eq!(seed.id.number(), Some(sequence.last));
            loop {
                let (text, _, _) = receive(&mut socket).await?;
                if sequence.accept(&Diff::parse(&text, config)?)? {
                    // Keep every connection open until all three have joined.
                    return Ok::<_, anyhow::Error>(socket);
                }
            }
        });
        let sockets = timeout(
            Duration::from_secs(60),
            futures_util::future::try_join_all(joins),
        )
        .await??;
        assert_eq!(sockets.len(), books.len());
        assert_eq!(client.futures.depth_joins.available_permits(), 2);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Joins live Binance Spot and USD-M SOLUSDT books, drops an update and reconnects"]
    async fn live_depth_gap_and_rejoin() -> Result<()> {
        let client = Binance::new()?;
        for market in [Market::Spot, Market::Futures] {
            timeout(Duration::from_secs(60), async {
                let config = book(market, "SOLUSDT");
                let (mut socket, mut sequence, seed, _) = client.join_depth(&config, None).await?;
                assert_eq!(seed.id.number(), Some(sequence.last));
                assert!(seed.source_ms.is_some());
                assert_eq!(seed.event_ms.is_some(), market == Market::Futures);
                // Only the interrupted cursor misses the first live change.
                let mut interrupted = Sequence { ..sequence };
                let mut accepted = 0;
                loop {
                    let (text, _, _) = receive(&mut socket).await?;
                    let diff = Diff::parse(&text, &config)?;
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
                let (_socket, fresh, _, _) = client.join_depth(&config, None).await?;
                ensure!(fresh.joined && fresh.last >= sequence.last, "Stale rejoin");
                Ok::<_, anyhow::Error>(())
            })
            .await??;
        }
        Ok(())
    }
}
