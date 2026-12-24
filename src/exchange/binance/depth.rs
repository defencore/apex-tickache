//! Join a REST book to its live update range before publishing anything.
//! A new socket always requires a new join. The shared L2 engine projects
//! the resulting price map to the requested number of levels.
use super::{
    Binance, MarketState, deserialize_ms, epoch_ms,
    socket::{Socket, receive},
};
use crate::{
    engine::{BookFault, Sink},
    exchange::{
        common::fetch_timed,
        depth::{Levels, Seed},
    },
    model::{Market, MarketData, Observation, Subscription, TradeId, books::REST_SEED_DEPTH},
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

const MAX_BUFFER: usize = 2 << 20;
mod refill;

// The socket has already validated UTF-8. Borrow the two header strings
// for routing and take ownership only of decoded price levels.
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
    fn at_seed(market: Market, last: u64) -> Self {
        Self {
            market,
            last,
            joined: false,
        }
    }

    // Spot needs the next ID. USD-M permits equality on the first range
    // only. Initial joins and reserve refills must make the same decision.
    fn can_advance(&self, end: u64) -> bool {
        end > self.last || (end == self.last && self.market == Market::Futures && !self.joined)
    }

    fn accept(&mut self, update: &Diff) -> Result<bool> {
        if !self.can_advance(update.last) {
            return Ok(false);
        }
        let initial_futures = self.market == Market::Futures && !self.joined;
        let contiguous = match self.market {
            Market::Spot => update.first <= self.last.saturating_add(1),
            Market::Futures if initial_futures => update.first <= self.last,
            Market::Futures => update.pu == Some(self.last),
        };
        if !contiguous {
            return Err(anyhow::Error::new(BookFault::Sequence).context(format!(
                "Binance {:?} depth {} mismatch: previous={}, U={}, u={}, pu={:?}",
                self.market,
                if self.joined { "link" } else { "seed" },
                self.last,
                update.first,
                update.last,
                update.pu,
            )));
        }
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
        let mut ready = next;
        loop {
            if let Some(until) = self.cooldown.until() {
                ready = ready.max(until);
            }
            if ready <= Instant::now() {
                break;
            }
            sleep_until(ready.into()).await;
        }
        Ok(permit)
    }

    // Charge each 1,000-level seed, including retries, against the same
    // weight budget as trade history (50 Spot or 20 USD-M).
    fn seed_spacing(market: Market) -> Duration {
        match market {
            Market::Spot => Duration::from_millis(800),
            Market::Futures => Duration::from_secs(2),
        }
    }

    async fn pace_seed(&self, market: Market) -> Result<()> {
        self.cooldown
            .pace(&self.next_recovery, Self::seed_spacing(market))
            .await
    }
}

impl Binance {
    async fn seed(&self, config: &Subscription) -> Result<(Seed, Instant, u64)> {
        let endpoint = match config.market {
            Market::Spot => "https://data-api.binance.vision/api/v3/depth",
            Market::Futures => "https://fapi.binance.com/fapi/v1/depth",
        };
        let url = format!(
            "{endpoint}?symbol={}&limit={REST_SEED_DEPTH}",
            config.symbol
        );
        let (body, received, at) = fetch_timed(
            self.http.get(url),
            self.state(config.market).cooldown,
            512 << 10,
        )
        .await?;
        let seed: Seed = serde_json::from_slice(&body).context("Invalid Binance REST depth")?;
        seed.validate("Binance")?;
        Ok((seed, received, at))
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
            state.pace_seed(config.market).await?;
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
        let anchor = Diff::parse(&first, config)?;
        drop(first);
        // Keep the bounded backlog in wire format while REST is in flight.
        // Materialize one frame at a time after obtaining a usable seed.
        let mut buffer = Vec::new();
        let mut retries = 0;
        let (mut seed, mut received, mut at) = loop {
            let fetch = async move {
                if retries != 0 {
                    state.pace_seed(config.market).await?;
                }
                self.seed(config).await
            };
            tokio::pin!(fetch);
            let (seed, instant, ms) = loop {
                tokio::select! {
                    result = &mut fetch => break result?,
                    frame = receive(&mut socket) => {
                        let (text, instant, ms) = frame?;
                        size += text.len();
                        if size > MAX_BUFFER || buffer.len() >= 255 {
                            return Err(anyhow::Error::new(BookFault::Sequence)
                                .context("Binance depth REST join buffer exhausted"));
                        }
                        buffer.push((text, instant, ms));
                    }
                }
            };
            if seed.version >= anchor.first {
                break (seed, instant, ms);
            }
            retries += 1;
            if retries > 2 {
                return Err(anyhow::Error::new(BookFault::Sequence).context(format!(
                    "Binance depth REST seed {} behind first update {} after retries",
                    seed.version, anchor.first
                )));
            }
        };
        // A seed newer than the buffer may need another exchange update.
        // Do not hold admission across that unbounded wait or steady state.
        drop(permit);
        if let Some(sink) = sink {
            sink.connected();
        }
        let mut sequence = Sequence::at_seed(config.market, seed.version);
        let mut pending =
            std::iter::once(Ok((anchor, received, at))).chain(buffer.into_iter().map(
                |(text, instant, ms)| Diff::parse(&text, config).map(|diff| (diff, instant, ms)),
            ));
        let mut latest = None;
        let mut update = loop {
            let (mut diff, instant, ms) = if let Some(diff) = pending.next() {
                diff?
            } else if let Some(diff) = latest {
                break diff;
            } else {
                // The REST response is newer than every buffered update.
                // Wait for the first range covering the join.
                let (text, instant, ms) = receive(&mut socket).await?;
                (Diff::parse(&text, config)?, instant, ms)
            };
            if sequence.accept(&diff)? {
                // Buffered frames can arrive while a compressed REST seed
                // is being decoded. Use the last input needed by this join.
                if instant > received {
                    received = instant;
                    at = ms;
                }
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
        sink.l2(true, row, None, received)
            .await
            .with_context(|| format!("Binance depth projection after join at {}", sequence.last))?;
        let mut refill = refill::Refill::new(self, config);
        loop {
            let (text, received, ms) = refill.receive(&mut socket).await?;
            let diff = Diff::parse(&text, config)?;
            if sequence.accept(&diff)? {
                sink.l2(false, diff.row(ms), None, received)
                    .await
                    .with_context(|| format!("Binance depth projection at {}", sequence.last))?;
                if let Err(error) =
                    sink.refill_depth(|book| refill.after_update(book, sequence.last, text))
                {
                    // A rejected refill leaves the original book and its
                    // finite boundary intact. Never publish a substitute row.
                    tracing::debug!(%error, symbol=%config.symbol, last=sequence.last, "Rejected depth refill");
                }
            }
            sink.depth_frame_done(received);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Feed;

    pub(super) fn book(market: Market, symbol: &str) -> Subscription {
        Subscription {
            exchange: "binance".into(),
            symbol: symbol.into(),
            market,
            feed: Feed::OrderBookL2,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: Some(500),
            update_ms: Some(100),
        }
    }

    #[test]
    fn captured_seed_rejects_disordered_or_repeated_prices() -> Result<()> {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        let capture = &data["binance"]["spot.order_book"]["example"]["original"];
        let mut seed: Seed = serde_json::from_str(capture.as_str().unwrap())?;
        seed.validate("Binance")?;
        seed.bids.swap(0, 1);
        assert!(seed.validate("Binance").is_err());
        seed.bids.swap(0, 1);
        seed.asks.insert(1, seed.asks[0].clone());
        assert!(seed.validate("Binance").is_err());
        Ok(())
    }

    #[test]
    fn captured_futures_diff_requires_the_previous_link_after_the_seed() -> Result<()> {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        let capture = &data["binance"]["futures.order_book_l2"]["example"];
        let cfg = book(Market::Futures, capture["symbol"].as_str().unwrap());
        let diff = Diff::parse(capture["original"].as_str().unwrap(), &cfg)?;
        let mut sequence = Sequence {
            market: cfg.market,
            last: diff.first,
            joined: false,
        };
        assert!(sequence.accept(&diff)?);
        assert!(!sequence.accept(&diff)?);
        // A range containing the cursor is sufficient only on the initial join.
        sequence.last = diff.first;
        let error = sequence.accept(&diff).unwrap_err();
        assert!(matches!(error.downcast_ref(), Some(BookFault::Sequence)));
        assert!(error.to_string().contains("link mismatch"));
        assert_eq!(sequence.last, diff.first);
        sequence.last = diff.pu.unwrap();
        assert!(sequence.accept(&diff)?);
        assert_eq!(sequence.last, diff.last);
        Ok(())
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
        use crate::exchange::common::Cooldown;
        static TEST_CLOCK: std::sync::LazyLock<Cooldown> =
            std::sync::LazyLock::new(Cooldown::default);
        let state = MarketState::new(&TEST_CLOCK);
        state.pace_seed(Market::Futures).await?;
        let deadline = *state.next_recovery.lock().await;
        for cooldown in [false, true] {
            if cooldown {
                *state.next_recovery.lock().await = Instant::now();
                state.cooldown.extend(Duration::from_secs(2));
            }
            let mut join = Box::pin(state.depth_slot());
            assert!(futures_util::poll!(&mut join).is_pending());
            assert_eq!(state.depth_joins.available_permits(), 1);
            // The cooldown and pacing mutexes must remain available.
            assert_eq!(state.cooldown.until().is_some(), cooldown);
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
