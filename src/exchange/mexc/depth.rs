//! Both MEXC streams batch consecutive versions. Subscribe first, request
//! a bounded REST seed after the first data packet and publish only once a
//! socket range covers the next version. Never reuse a seed after a reconnect.
use super::{
    Context, Duration, Instant, Market, MarketData, Message, Mexc, Observation, REST_SPACING,
    Result, Sink, Socket, TradeId, ensure, futures, spot,
};
use crate::engine::{BookFault, depth::Depth};
use crate::exchange::depth::{Levels, PendingRefill, Seed};
use crate::model::books::REST_SEED_DEPTH;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Bytes;

const SEED_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_SEED_BYTES: usize = 512 << 10;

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
    refill: Option<PendingRefill<'a, Bytes>>,
    retry: Instant,
}

pub(super) async fn receive(
    bridge: &mut Option<Bridge<'_>>,
    socket: &mut Socket,
) -> Result<(Message, Instant, u64)> {
    let frame = socket.receive_raw();
    if let Some(bridge) = bridge {
        PendingRefill::receive(&mut bridge.refill, frame, bridge.wire).await
    } else {
        frame.await
    }
}

fn decode_seed(body: &[u8], market: Market) -> Result<Seed> {
    let seed: Seed = match market {
        Market::Spot => serde_json::from_slice(body)?,
        Market::Futures => futures::seed(body)?,
    };
    seed.validate("MEXC")?;
    Ok(seed)
}

// Both markets use absolute quantities. A batch may overlap the seed
// but it must include the next version on every advancing update.
fn advances(previous: u64, first: u64, last: u64) -> Result<bool> {
    ensure!(first <= last, BookFault::Sequence);
    if last <= previous {
        return Ok(false);
    }
    ensure!(first <= previous + 1, BookFault::Sequence);
    Ok(true)
}

impl<'a> Bridge<'a> {
    pub fn new(api: &'a Mexc, market: Market, wire: &'a str) -> Self {
        Self {
            api,
            market,
            wire,
            last: None,
            pending: None,
            refill: None,
            retry: Instant::now(),
        }
    }

    fn url(&self) -> String {
        let wire = self.wire;
        match self.market {
            Market::Spot => {
                format!("https://api.mexc.com/api/v3/depth?symbol={wire}&limit={REST_SEED_DEPTH}")
            }
            Market::Futures => {
                format!("https://api.mexc.com/api/v1/contract/depth/{wire}?limit={REST_SEED_DEPTH}")
            }
        }
    }

    async fn seed(&mut self, first: u64) -> Result<(Seed, Instant, u64)> {
        let url = self.url();
        // A cached REST response can lag behind the first live range.
        for _ in 0..3 {
            let (body, received, at) = self.api.get(&url, MAX_SEED_BYTES).await?;
            let seed = decode_seed(&body, self.market)?;
            if first <= seed.version.saturating_add(1) {
                return Ok((seed, received, at));
            }
        }
        Err(BookFault::Sequence.into())
    }

    fn start_refill(&mut self) {
        let now = Instant::now();
        if now < self.retry {
            return;
        }
        self.retry = now + Duration::from_secs(3);
        // One optional request across both markets. Never queue ahead of a
        // required seed, catalog lookup or trade recovery. The shared client
        // checks the venue cooldown again immediately before sending.
        let api = self.api;
        let Ok(permit) = api.refill.try_acquire() else {
            return;
        };
        let Ok(mut next) = api.next_rest.try_lock() else {
            return;
        };
        if *next > now {
            return;
        }
        *next = now + REST_SPACING;
        self.retry = now + Duration::from_secs(30);
        let market = self.market;
        let url = self.url();
        self.refill = Some(PendingRefill::new(async move {
            let _permit = permit;
            timeout(SEED_TIMEOUT, async {
                let (body, _, _) = api.client.get_timed(&url, MAX_SEED_BYTES).await?;
                tokio::task::spawn_blocking(move || decode_seed(&body, market)).await?
            })
            .await
            .context("MEXC reserve refill timed out")?
        }));
    }

    fn after_update(
        &mut self,
        book: &mut Depth,
        last: u64,
        bytes: Bytes,
        channel: &str,
    ) -> Result<Option<bool>> {
        if self.refill.is_none() && book.needs_refill() {
            self.start_refill();
        }
        let Some((mut seed, frames)) =
            PendingRefill::push(&mut self.refill, bytes, |version| last > version)
        else {
            return Ok(None);
        };
        for frame in frames {
            let mut diff = match self.market {
                Market::Spot => spot::diff(&frame, self.wire, channel)?,
                Market::Futures => {
                    serde_json::from_slice::<futures::Frame>(&frame)?.diff(self.wire)?
                }
            };
            if advances(seed.version, diff.first, diff.last)? {
                seed.version = diff.last;
                seed.bids.append(&mut diff.bids);
                seed.asks.append(&mut diff.asks);
            }
        }
        ensure!(seed.version == last, BookFault::Sequence);
        book.refill(seed.bids, seed.asks).map(Some)
    }

    async fn apply(
        &mut self,
        mut diff: Diff,
        mut received: Instant,
        mut at: u64,
    ) -> Result<Option<(bool, Observation, Instant)>> {
        if self.last.is_none() {
            ensure!(diff.first <= diff.last, BookFault::Sequence);
            // TCP backpressure bounds data queued during the REST request.
            // Keep this deadline shorter than the heartbeat timeout.
            let (seed, instant, ms) = timeout(SEED_TIMEOUT, self.seed(diff.first))
                .await
                .context("MEXC book seed timed out")??;
            self.last = Some(seed.version);
            self.pending = Some(seed);
            received = instant;
            at = ms;
        }
        let previous = self.last.context(BookFault::Sequence)?;
        if !advances(previous, diff.first, diff.last)? {
            return Ok(None);
        }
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
        bytes: Bytes,
        channel: &str,
        received: Instant,
        at: u64,
        sink: &mut Sink,
    ) -> Result<()> {
        let last = diff.last;
        if let Some((snapshot, row, received)) = self.apply(diff, received, at).await? {
            sink.l2(snapshot, row, None, received).await?;
            // Never let an optional candidate disturb an accepted live row.
            if let Err(error) =
                sink.refill_depth(|book| self.after_update(book, last, bytes, channel))
            {
                tracing::debug!(%error, symbol=self.wire, last, "Rejected MEXC depth refill");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Feed, Subscription, spot};
    use super::*;

    fn capture(example: &serde_json::Value) -> Result<Seed> {
        #[derive(serde::Deserialize)]
        struct Capture {
            id: String,
            bids: Levels,
            asks: Levels,
        }
        let capture: Capture = serde_json::from_str(example["row"].as_str().unwrap())?;
        Ok(Seed {
            version: capture.id.parse()?,
            bids: capture.bids,
            asks: capture.asks,
        })
    }

    #[test]
    fn both_markets_require_an_advancing_range_covering_the_next_version() -> Result<()> {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        let original = |feed: &str| -> Result<serde_json::Value> {
            Ok(serde_json::from_str(
                data["mexc"][feed]["example"]["original"].as_str().unwrap(),
            )?)
        };
        let spot = original("spot.order_book_l2")?;
        let spot = &spot["publicAggreDepths"];
        let future = original("futures.order_book_l2")?;
        let future = &future["data"];
        for (first, last) in [
            (
                spot["fromVersion"].as_str().unwrap().parse()?,
                spot["toVersion"].as_str().unwrap().parse()?,
            ),
            (
                future["begin"].as_u64().unwrap(),
                future["end"].as_u64().unwrap(),
            ),
        ] {
            assert!(!advances(last, first, last)?);
            assert!(advances(first - 1, first, last)?);
            assert!(advances(last - 1, first, last)?);
            assert!(advances(first - 2, first, last).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_stale_refill_cannot_replace_the_live_mexc_book() -> Result<()> {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        let seed = capture(&data["mexc"]["futures.order_book"]["example"])?;
        let original = data["mexc"]["futures.order_book_l2"]["example"]["original"]
            .as_str()
            .unwrap();
        let frame: futures::Frame = serde_json::from_str(original)?;
        let wire = "BTC_USDT";
        let diff = frame.diff(wire)?;
        assert!(seed.version + 1 < diff.first);
        let mut book = Depth::with_reserve(3, 5, true);
        let best = seed.bids[0][0].clone();
        book.advance(true, seed.bids.clone(), seed.asks.clone(), None)?;
        let api = Mexc::new()?;
        let mut bridge = Bridge::new(&api, Market::Futures, wire);
        bridge.refill = Some(PendingRefill::new(async move { Ok(seed) }));
        let bytes = PendingRefill::receive(
            &mut bridge.refill,
            async { Ok(Bytes::copy_from_slice(original.as_bytes())) },
            wire,
        )
        .await?;
        let result = bridge.after_update(&mut book, diff.last, bytes, "depth");
        assert!(matches!(
            result.unwrap_err().downcast_ref::<BookFault>(),
            Some(BookFault::Sequence)
        ));
        assert!(bridge.refill.is_none());
        assert_eq!(book.book_price(true, 0), Some(best.as_str()));
        let old = capture(&data["mexc"]["futures.order_book"]["example"])?;
        assert!(!book.refill(old.bids, old.asks)?);
        Ok(())
    }

    #[test]
    fn refill_uses_only_spare_rest_capacity_and_releases_it_on_disconnect() -> Result<()> {
        let api = Mexc::new()?;
        let mut a = Bridge::new(&api, Market::Spot, "BTCUSDT");
        let mut b = Bridge::new(&api, Market::Futures, "BTC_USDT");
        // Requests are lazy. Exercise admission without polling any HTTP future.
        let guard = api.next_rest.try_lock().unwrap();
        a.start_refill();
        assert!(a.refill.is_none());
        drop(guard);
        a.retry = Instant::now();
        let before = Instant::now();
        a.start_refill();
        assert!(a.refill.is_some());
        assert!(a.retry >= before + Duration::from_secs(30));
        assert!(*api.next_rest.try_lock().unwrap() >= before + REST_SPACING);
        *api.next_rest.try_lock().unwrap() = Instant::now();
        b.start_refill();
        assert!(b.refill.is_none());
        drop(a);
        assert_eq!(api.refill.available_permits(), 1);
        Ok(())
    }

    #[test]
    fn captured_mexc_levels_require_positive_ordered_rest_sides() -> Result<()> {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        for feed in ["spot.order_book", "futures.order_book"] {
            let mut seed = capture(&data["mexc"][feed]["example"])?;
            seed.validate("MEXC")?;
            seed.asks.swap(0, 1);
            assert!(seed.validate("MEXC").is_err());
            seed.asks.swap(0, 1);
            // A differently padded decimal is still the same price.
            seed.bids[1][0] = format!("0{}", seed.bids[0][0]);
            assert!(seed.validate("MEXC").is_err());
            seed.bids.truncate(1);
            seed.asks.truncate(1);
            seed.validate("MEXC")?;
            seed.bids[0][1] = "0.0".into();
            assert!(seed.validate("MEXC").is_err());
            seed.bids[0][1].clear();
            assert!(seed.validate("MEXC").is_err());
            seed.bids.clear();
            assert!(seed.validate("MEXC").is_err());
        }
        Ok(())
    }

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
            kline_interval: None,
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
