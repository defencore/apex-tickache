//! Refresh the finite REST reserve without replacing the live stream.
//! Continue publishing every validated WebSocket update during the request.
#[cfg(test)]
use super::Market;
use super::{Binance, Diff, MarketState, Seed, Sequence, Socket, Subscription, receive};
use crate::engine::depth::Depth;
use crate::exchange::depth::PendingRefill;
use anyhow::{Result, ensure};
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Utf8Bytes;

pub(super) struct Refill<'a> {
    client: &'a Binance,
    config: &'a Subscription,
    pending: Option<PendingRefill<'a, Utf8Bytes>>,
    retry: Instant,
}

impl<'a> Refill<'a> {
    pub(super) fn new(client: &'a Binance, config: &'a Subscription) -> Self {
        Self {
            client,
            config,
            pending: None,
            retry: Instant::now(),
        }
    }

    fn start(&mut self) {
        let now = Instant::now();
        if now < self.retry {
            return;
        }
        // Use only spare capacity. Never queue ahead of a required seed
        // or a trade backfill, and leave a slot for a mandatory reconnect.
        self.retry = now + Duration::from_secs(3);
        let (client, config) = (self.client, self.config);
        let state = client.state(config.market);
        if state.depth_joins.available_permits() < 2 || state.cooldown.until().is_some() {
            return;
        }
        let Ok(permit) = state.depth_joins.try_acquire() else {
            return;
        };
        let Ok(mut next) = state.next_recovery.try_lock() else {
            return;
        };
        if *next > now {
            return;
        }
        *next = now + MarketState::seed_spacing(config.market);
        self.retry = now + Duration::from_secs(30);
        self.pending = Some(PendingRefill::new(async move {
            let _slot = permit;
            client.seed(config).await.map(|(seed, _, _)| seed)
        }));
    }

    pub(super) async fn receive(
        &mut self,
        socket: &mut Socket,
    ) -> Result<(Utf8Bytes, Instant, u64)> {
        PendingRefill::receive(&mut self.pending, receive(socket), &self.config.symbol).await
    }

    pub(super) fn after_update(
        &mut self,
        book: &mut Depth,
        last: u64,
        text: Utf8Bytes,
    ) -> Result<Option<bool>> {
        if self.pending.is_none() && book.needs_refill() {
            self.start();
        }
        let Some((seed, frames)) = PendingRefill::push(&mut self.pending, text, |version| {
            Sequence::at_seed(self.config.market, version).can_advance(last)
        }) else {
            return Ok(None);
        };
        join(self.config, seed, frames, last, book).map(Some)
    }
}

fn join(
    config: &Subscription,
    mut seed: Seed,
    frames: Vec<Utf8Bytes>,
    last: u64,
    book: &mut Depth,
) -> Result<bool> {
    let mut sequence = Sequence::at_seed(config.market, seed.version);
    for text in frames {
        let mut diff = Diff::parse(&text, config)?;
        if sequence.accept(&diff)? {
            seed.bids.append(&mut diff.b);
            seed.asks.append(&mut diff.a);
        }
    }
    ensure!(
        sequence.joined && sequence.last == last,
        "Depth refill is not at the live ID"
    );
    book.refill(seed.bids, seed.asks)
}

#[cfg(test)]
#[tokio::test]
async fn spot_refill_keeps_equal_seed_until_the_next_update() -> Result<()> {
    let schemas: serde_json::Value =
        serde_json::from_str(include_str!("../../../../web/schemas.json"))?;
    let spot = &schemas["binance"]["spot.order_book"]["example"]["original"];
    let seed: Seed = serde_json::from_str(spot.as_str().unwrap())?;
    let version = seed.version;
    let mut pending = Some(PendingRefill::new(async move { Ok(seed) }));
    let frame = spot.as_str().unwrap();
    let next = PendingRefill::receive(&mut pending, async { Ok(frame) }, "binance").await?;
    assert!(
        PendingRefill::push(&mut pending, next, |id| {
            Sequence::at_seed(Market::Spot, id).can_advance(version)
        })
        .is_none()
    );
    let (seed, frames) = PendingRefill::push(&mut pending, frame, |id| {
        Sequence::at_seed(Market::Spot, id).can_advance(version + 1)
    })
    .unwrap();
    assert_eq!(seed.version, version);
    assert_eq!(frames.len(), 1);

    let futures = &schemas["binance"]["futures.order_book_l2"]["example"];
    let cfg = super::tests::book(Market::Futures, futures["symbol"].as_str().unwrap());
    let diff = Diff::parse(futures["original"].as_str().unwrap(), &cfg)?;
    let mut seq = Sequence::at_seed(cfg.market, diff.last);
    assert!(seq.can_advance(diff.last));
    assert!(seq.accept(&diff)?);
    assert!(!seq.can_advance(diff.last));
    Ok(())
}

#[cfg(test)]
#[tokio::test]
#[ignore = "Checks a second REST seed against the live Spot and USD-M books"]
async fn live_binance_refill_preserves_visible_depth() -> Result<()> {
    use super::tests::book;
    use crate::model::{MarketData, books::REST_SEED_DEPTH};
    let client = Binance::new()?;
    for market in [Market::Spot, Market::Futures] {
        tokio::time::timeout(Duration::from_secs(45), async {
            let cfg = book(market, "BTCUSDT");
            let (mut socket, mut seq, first, _) = client.join_depth(&cfg, None).await?;
            let MarketData::OrderBook { bids, asks, .. } = first.data else {
                unreachable!()
            };
            let mut projected = Depth::with_reserve(cfg.depth.unwrap(), REST_SEED_DEPTH, true);
            projected.apply(true, bids, asks, None, true)?;
            let mut refill = Refill::new(&client, &cfg);
            loop {
                let (text, _, _) = refill.receive(&mut socket).await?;
                let diff = Diff::parse(&text, &cfg)?;
                if !seq.accept(&diff)? {
                    continue;
                }
                projected.apply(false, diff.b, diff.a, None, false)?;
                // Exercise the same budget and join even on a quiet market.
                if refill.pending.is_none() {
                    refill.start();
                }
                if let Some(replaced) = refill.after_update(&mut projected, seq.last, text)? {
                    eprintln!(
                        "{market:?} depth verified at {}, extended={replaced}",
                        seq.last
                    );
                    return Ok::<_, anyhow::Error>(());
                }
            }
        })
        .await??;
    }
    Ok(())
}
