//! Venue-wide liquidation channels use one native subscription. Decode a
//! packet once, then deliver only each listener's own rows in wire order.
use super::{
    Event, Join, Pool, Reader, Schedule, Socket,
    budget::{Claim, QUEUE},
    pace,
};
use crate::{engine::Sink, model::Observation};
use anyhow::{Result, ensure};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, mpsc},
    time::{Instant as Clock, sleep_until},
};

type Batch = (Vec<Observation>, Claim);
pub(in crate::exchange) type Liquidations = Pool<Batch, 128>;
const TIMEOUT: Duration = Duration::from_secs(10);

pub(in crate::exchange) trait Source {
    const URL: &'static str;
    const SPACING: Duration;
    const HEARTBEAT: Duration;
    fn subscribe() -> String;
    /// Return true for an acknowledgement, false for a data packet.
    fn decode(text: &str, at: u64, targets: &mut Targets) -> Result<bool>;
}

#[derive(Default)]
struct Target {
    queues: Vec<mpsc::Sender<Event<Batch>>>,
    rows: Vec<Observation>,
}

#[derive(Default)]
pub(in crate::exchange) struct Targets(HashMap<String, Target>);

impl Targets {
    pub(in crate::exchange) fn rows(&mut self, symbol: &str) -> Option<&mut Vec<Observation>> {
        self.0.get_mut(symbol).map(|target| &mut target.rows)
    }

    fn flush(&mut self, received: Instant, at: u64, ack: bool) {
        self.0.retain(|symbol, target| {
            if ack || !target.rows.is_empty() {
                // Multiple owners are unusual. Move the batch to the last.
                let mut batch = std::mem::take(&mut target.rows);
                let bytes = batch.capacity() * size_of::<Observation>()
                    + batch.iter().map(Observation::heap_bytes).sum::<usize>();
                let mut remaining = target.queues.len();
                target.queues.retain(|tx| {
                    remaining -= 1;
                    let data = if ack {
                        None
                    } else {
                        // Each independent reader owns its decoded batch. Charge
                        // before cloning so a full budget cannot amplify memory.
                        let Some(claim) = QUEUE.claim(bytes) else {
                            tracing::warn!(%symbol, "Liquidation payload budget exhausted");
                            return false;
                        };
                        let rows = if remaining == 0 {
                            std::mem::take(&mut batch)
                        } else {
                            batch.clone()
                        };
                        Some(((rows, claim), received, at))
                    };
                    let sent = QUEUE.send(tx, data);
                    if !sent && !tx.is_closed() {
                        tracing::warn!(%symbol, "Liquidation reader fell behind");
                    }
                    sent
                });
            }
            !target.queues.is_empty()
        });
    }
}

impl Liquidations {
    fn listen_all<P: Source>(
        &self,
        wire: String,
        next: Arc<Schedule<Instant>>,
    ) -> Result<Reader<Batch>> {
        self.join(P::URL, wire, 32, move |incoming, changed| async move {
            pace(&next, P::SPACING).await;
            let socket = Socket::connect(P::URL).await?;
            route::<P>(socket, incoming, changed).await
        })
    }

    pub(in crate::exchange) async fn follow<P: Source>(
        &self,
        wire: String,
        next: Arc<Schedule<Instant>>,
        sink: &mut Sink,
    ) -> Result<()> {
        let mut reader = self.listen_all::<P>(wire, next)?;
        reader.track(sink);
        loop {
            let ((rows, _claim), received, _) = reader.receive(sink).await?;
            for row in rows {
                sink.observe(row, received).await?;
            }
        }
    }
}

async fn route<P: Source>(
    mut socket: Socket,
    mut incoming: mpsc::Receiver<Join<Batch>>,
    changed: Arc<Notify>,
) -> Result<()> {
    socket.send(P::subscribe()).await?;
    let mut targets = Targets::default();
    let mut subscribed = false;
    let mut waiting = false;
    let mut ping = Clock::now() + P::HEARTBEAT;
    let wake = sleep_until(Clock::now() + TIMEOUT);
    tokio::pin!(wake);
    loop {
        tokio::select! {
            biased;
            _ = &mut wake => {
                ensure!(subscribed && !waiting, "Liquidation subscription or heartbeat timed out");
                socket.send("ping").await?;
                waiting = true;
                ping = Clock::now() + P::HEARTBEAT;
                wake.as_mut().reset(Clock::now() + TIMEOUT);
            }
            join = incoming.recv() => {
                let Some((wire, tx)) = join else { return Ok(()) };
                if subscribed {
                    let _ = tx.try_send(None);
                }
                targets.0.entry(wire).or_default().queues.push(tx);
            }
            _ = changed.notified() => {
                targets.0.retain(|_, target| {
                    target.queues.retain(|tx| !tx.is_closed());
                    !target.queues.is_empty()
                });
            }
            frame = socket.receive() => {
                let (text, received, at) = frame?;
                if text.as_str() == "pong" {
                    if waiting {
                        waiting = false;
                        wake.as_mut().reset(ping);
                    }
                    continue;
                }
                let ack = P::decode(&text, at, &mut targets)?;
                if ack {
                    ensure!(!subscribed, "Duplicate liquidation subscription reply");
                    subscribed = true;
                    wake.as_mut().reset(ping);
                }
                targets.flush(received, at, ack);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::{bitget::Bitget, okx::Okx};
    use serde_json::Value;

    fn check<P: Source>(capture: &Value, wire: &str, other: &str) -> Result<()> {
        let received_ms = capture["received_ms"].as_u64().unwrap();
        let original = capture["original"].as_str().unwrap();
        let expected: Value = serde_json::from_str(capture["row"].as_str().unwrap())?;
        let received = Instant::now();
        let mut targets = Targets::default();
        let (fast, mut fast_rows) = mpsc::channel(1);
        let (slow, mut slow_rows) = mpsc::channel(1);
        let (quiet, mut quiet_rows) = mpsc::channel(1);
        targets
            .0
            .entry(wire.to_owned())
            .or_default()
            .queues
            .extend([fast, slow]);
        targets
            .0
            .entry(other.to_owned())
            .or_default()
            .queues
            .push(quiet);

        // Re-read one recorded message to fill the idle listener. The active
        // listener keeps the original wire clock and receives only its rows.
        for _ in 0..3 {
            assert!(!P::decode(original, received_ms, &mut targets)?);
            targets.flush(received, received_ms, false);
            let ((rows, _claim), time, ms) = fast_rows.try_recv()?.unwrap();
            assert_eq!(time, received);
            assert_eq!(ms, received_ms);
            assert_eq!(rows.len(), 1);
            assert_eq!(serde_json::to_value(&rows[0])?, expected);
            assert!(quiet_rows.try_recv().is_err());
        }
        assert!(slow_rows.try_recv()?.is_some());
        assert!(slow_rows.is_closed());
        assert!(!quiet_rows.is_closed());
        Ok(())
    }

    #[test]
    fn routes_captured_packets_by_native_symbol_and_isolates_backpressure() -> Result<()> {
        let schema: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        check::<Bitget>(
            &schema["bitget"]["futures.liquidations"]["example"],
            "WLDUSDT",
            "BTCUSDT",
        )?;
        check::<Okx>(
            &schema["okx"]["futures.liquidations"]["example"],
            "SUI-USDT-SWAP",
            "SUI-USD-SWAP",
        )
    }

    #[tokio::test]
    #[ignore = "Verifies native market-wide liquidation acknowledgements on two real exchanges"]
    async fn live_market_liquidations() -> Result<()> {
        async fn verify<P: Source>(btc: &str, eth: &str) -> Result<()> {
            let sources = Liquidations::default();
            let next = Arc::new(Schedule::new(Instant::now()));
            let first = sources.listen_all::<P>(btc.into(), next.clone())?;
            let second = sources.listen_all::<P>(eth.into(), next.clone())?;
            assert!(Arc::ptr_eq(&first.group, &second.group));
            let wait = |mut reader: Reader<Batch>| async move {
                while reader.next().await?.is_some() {}
                Ok::<_, anyhow::Error>(reader)
            };
            let (first, second) = tokio::try_join!(wait(first), wait(second))?;
            drop(first);
            let again = sources.listen_all::<P>(btc.into(), next)?;
            assert!(Arc::ptr_eq(&second.group, &again.group));
            wait(again).await?;
            Ok(())
        }
        tokio::time::timeout(Duration::from_secs(20), async {
            tokio::try_join!(
                verify::<Bitget>("BTCUSDT", "ETHUSDT"),
                verify::<Okx>("BTC-USDT-SWAP", "ETH-USDT-SWAP")
            )
        })
        .await??;
        Ok(())
    }
}
