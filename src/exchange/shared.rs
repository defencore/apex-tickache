//! Bounded WebSocket fan-out. Readers own the connection lifetime and
//! independent queues. The venue owns its wire protocol and reconnect policy.
use super::common::{Socket, pace};
use crate::engine::{RotationFence, Sink};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex as Schedule, Notify, mpsc},
    task::AbortHandle,
    time::{Instant as Clock, sleep_until},
};
use tokio_tungstenite::tungstenite::Bytes;

const MEMBERS: usize = 8;

// None is a successful subscription acknowledgement, including on very
// sparse feeds. Data always carries the time of the original socket read.
pub(super) type Event = Option<(Bytes, Instant, u64)>;
pub(super) type Join = (String, mpsc::Sender<Event>);

#[derive(Default)]
pub(super) struct Pool(Mutex<Vec<Weak<Group>>>);

pub(super) struct Group {
    route: &'static str,
    joins: mpsc::Sender<Join>,
    changed: Arc<Notify>,
    fence: Arc<RotationFence>,
    task: AbortHandle,
}

impl Drop for Group {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) struct Reader {
    pub(super) group: Arc<Group>,
    pub(super) rx: mpsc::Receiver<Event>,
    queue: mpsc::WeakSender<Event>,
    connected: bool,
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.rx.close();
        self.group.changed.notify_one();
    }
}

impl Reader {
    pub fn track(&self, sink: &Sink) {
        let fence = self.group.fence.clone();
        let queue = self.queue.clone();
        sink.track_upstream(move || {
            fence.busy()
                || queue
                    .upgrade()
                    .is_none_or(|tx| tx.capacity() < tx.max_capacity())
        });
    }

    pub async fn receive(&mut self, sink: &mut Sink) -> Result<(Bytes, Instant, u64)> {
        loop {
            let event = self.next().await?;
            if !self.connected {
                self.connected = true;
                sink.connected();
            }
            if let Some(data) = event {
                return Ok(data);
            }
        }
    }

    pub async fn next(&mut self) -> Result<Event> {
        self.rx.recv().await.context("Shared WebSocket interrupted")
    }
}

impl Pool {
    pub fn join<F>(
        &self,
        route: &'static str,
        topic: String,
        capacity: usize,
        run: impl FnOnce(mpsc::Receiver<Join>, Arc<Notify>) -> F + Send + 'static,
    ) -> Result<Reader>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let mut groups = self.0.lock().unwrap();
        groups.retain(|weak| weak.strong_count() != 0);
        // The registry and socket task own no strong Group references.
        // Each reader owns one, plus the temporary upgrade during lookup.
        let group = groups
            .iter()
            .filter_map(Weak::upgrade)
            .find(|g| {
                g.route == route
                    && Arc::strong_count(g) <= MEMBERS
                    && !g.joins.is_closed()
                    && g.joins.capacity() > 0
            })
            .unwrap_or_else(|| {
                let (joins, incoming) = mpsc::channel(MEMBERS);
                let changed = Arc::new(Notify::new());
                let fence = Arc::new(RotationFence::default());
                let notify = changed.clone();
                let decoding = fence.clone();
                let task = tokio::spawn(async move {
                    if let Err(error) = decoding.protect(run(incoming, notify)).await {
                        tracing::warn!(%route, %error, "Shared WebSocket ended");
                    }
                });
                let group = Arc::new(Group {
                    route,
                    joins,
                    changed,
                    fence,
                    task: task.abort_handle(),
                });
                groups.push(Arc::downgrade(&group));
                group
            });
        let (tx, rx) = mpsc::channel(capacity);
        let queue = tx.downgrade();
        group
            .joins
            .try_send((topic, tx))
            .context("Shared WebSocket unavailable")?;
        Ok(Reader {
            group,
            rx,
            queue,
            connected: false,
        })
    }
}

// Single-command protocols use one in-flight subscription so even a venue
// that omits the topic from acknowledgements can be matched unambiguously.
pub(super) enum Frame<'a> {
    Pong,
    Ack(bool, Option<&'a str>),
    Data(&'a str),
}

pub(super) trait Protocol {
    const URL: &'static str;
    const SPACING: Duration;
    const PING: &'static str;
    fn command(topic: &str, subscribe: bool) -> String;
    fn frame<'a>(text: &'a str, scratch: &'a mut String) -> Result<Frame<'a>>;
}

impl Pool {
    pub fn listen<P: Protocol>(
        &self,
        topic: String,
        next: Arc<Schedule<Instant>>,
    ) -> Result<Reader> {
        self.join(P::URL, topic, 32, move |incoming, changed| async move {
            pace(&next, P::SPACING).await;
            let socket = Socket::connect(P::URL).await?;
            route::<P>(socket, incoming, changed).await
        })
    }
}

async fn route<P: Protocol>(
    mut socket: Socket,
    mut incoming: mpsc::Receiver<Join>,
    changed: Arc<Notify>,
) -> Result<()> {
    const TIMEOUT: Duration = Duration::from_secs(10);
    const HEARTBEAT: Duration = Duration::from_secs(15);
    let mut active = HashSet::<String>::new();
    let mut listeners = HashMap::<String, Vec<mpsc::Sender<Event>>>::new();
    let mut pending: Option<(String, bool, Clock)> = None;
    let mut next = Clock::now();
    let mut ping = next + HEARTBEAT;
    let mut pong = None;
    let mut controls = VecDeque::<Clock>::new();
    // Reuse compound route keys across packets. Native topics can borrow
    // directly from the socket payload.
    let mut scratch = String::new();
    loop {
        // Only a handful of topics share the connection. Reconcile current
        // ownership after every change, including pause followed by rejoin.
        listeners.retain(|_, targets| {
            targets.retain(|tx| !tx.is_closed());
            !targets.is_empty()
        });
        let change = active
            .iter()
            .find(|topic| !listeners.contains_key(*topic))
            .map(|k| (k, false))
            .or_else(|| {
                listeners
                    .keys()
                    .find(|topic| !active.contains(*topic))
                    .map(|k| (k, true))
            });
        let deadline = pending.as_ref().map(|p| p.2);
        tokio::select! {
            biased;
            _ = sleep_until(deadline.unwrap_or(next)), if deadline.is_some() => bail!("Subscription timed out"),
            _ = sleep_until(pong.unwrap_or(next)), if pong.is_some() => bail!("Heartbeat timed out"),
            _ = sleep_until(ping) => {
                socket.send(P::PING).await?;
                ping = Clock::now() + HEARTBEAT;
                pong = Some(Clock::now() + TIMEOUT);
            }
            join = incoming.recv() => {
                let Some((topic, tx)) = join else {return Ok(())};
                if active.contains(&topic) && !pending.as_ref().is_some_and(|(k, add, _)| k == &topic && !add) {
                    let _ = tx.try_send(None);
                }
                listeners.entry(topic).or_default().push(tx);
            }
            _ = changed.notified() => (),
            _ = sleep_until(next), if pending.is_none() && change.is_some() => {
                let (topic, add) = change.unwrap();
                // Leave headroom below OKX's per-connection operation limit.
                while controls.front().is_some_and(|t| t.elapsed() >= Duration::from_secs(3600)) {
                    controls.pop_front();
                }
                ensure!(controls.len() < 460, "Shared subscription budget reached");
                controls.push_back(Clock::now());
                socket.send(P::command(topic,add)).await?;
                pending = Some((topic.clone(), add, Clock::now() + TIMEOUT));
                next = Clock::now() + Duration::from_millis(200);
            }
            frame = socket.receive() => {
                let (text, received, at) = frame?;
                match P::frame(&text, &mut scratch)? {
                    Frame::Pong => pong = None,
                    Frame::Ack(add, key) => {
                        let (topic, expected, _) = pending.take().context("Unexpected subscription reply")?;
                        ensure!(expected == add && key.is_none_or(|k| k == topic), "Mismatched subscription reply");
                        if add {
                            if let Some(targets) = listeners.get(&topic) {
                                for tx in targets {
                                    let _ = tx.try_send(None);
                                }
                            }
                            active.insert(topic);
                        } else {
                            active.remove(&topic);
                        }
                    }
                    Frame::Data(topic) => {
                        // A valid frame can precede SUBSCRIBE's reply. Ignore
                        // late frames during UNSUBSCRIBE, including on rejoin.
                        let receiving = pending.as_ref().filter(|(t, _, _)| t == topic)
                            .map_or_else(|| active.contains(topic), |(_, add, _)| *add);
                        if receiving && let Some(targets) = listeners.get_mut(topic) {
                            let raw: &Bytes = text.as_ref();
                            targets.retain(|tx| {
                                let sent = tx.try_send(Some((raw.clone(),received,at))).is_ok();
                                if !sent && !tx.is_closed() {
                                    tracing::warn!(topic,"Shared WebSocket reader fell behind");
                                }
                                sent
                            });
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::{bybit::Bybit, okx::Okx};
    use tokio::time::{sleep, timeout};

    async fn ack(reader: &mut Reader) -> Result<()> {
        while reader.next().await?.is_some() {}
        Ok(())
    }

    async fn book(reader: &mut Reader, instrument: &str) -> Result<(Instant, u64)> {
        loop {
            if let Some((payload, received, at)) = reader.next().await? {
                let packet: serde_json::Value = serde_json::from_slice(&payload)?;
                assert_eq!(packet["arg"]["channel"], "books5");
                assert_eq!(packet["arg"]["instId"], instrument);
                assert!(packet["data"][0]["bids"].is_array());
                assert!(received <= Instant::now() && at > 0);
                return Ok((received, at));
            }
        }
    }

    #[tokio::test]
    #[ignore = "Shares live OKX books, isolates a lagging reader and verifies a new owner"]
    async fn live_shared_okx() -> Result<()> {
        timeout(Duration::from_secs(25), async {
            let pool = Pool::default();
            let next = Arc::new(Schedule::new(Instant::now()));
            let add = |name: &str| pool.listen::<Okx>(name.into(), next.clone());
            let mut btc = add("books5:BTC-USDT")?;
            let mut duplicate = add("books5:BTC-USDT")?;
            let mut eth = add("books5:ETH-USDT-SWAP")?;
            assert!(Arc::ptr_eq(&btc.group, &eth.group));
            assert!(Arc::ptr_eq(&btc.group, &duplicate.group));
            let (one, two, _) = tokio::try_join!(
                book(&mut btc, "BTC-USDT"),
                book(&mut duplicate, "BTC-USDT"),
                book(&mut eth, "ETH-USDT-SWAP")
            )?;
            assert_eq!(one, two);
            drop(eth);
            // Keep the first owner current until the other reader overflows.
            while !duplicate.rx.is_closed() {
                book(&mut btc, "BTC-USDT").await?;
            }
            assert_eq!(duplicate.rx.len(), 32);
            let mut again = add("books5:ETH-USDT-SWAP")?;
            assert!(Arc::ptr_eq(&btc.group, &again.group));
            book(&mut again, "ETH-USDT-SWAP").await?;
            book(&mut btc, "BTC-USDT").await?;
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    #[ignore = "Checks real Bybit and OKX liquidation subscriptions during quiet periods"]
    async fn live_shared_liquidations() -> Result<()> {
        timeout(Duration::from_secs(42), async {
            let pool = Pool::default();
            let next = Arc::new(Schedule::new(Instant::now()));
            let add =
                |name: &str| pool.listen::<Bybit>(format!("allLiquidation.{name}"), next.clone());
            let swaps = || pool.listen::<Okx>("liquidation-orders:SWAP".into(), next.clone());
            let mut btc = add("BTCUSDT")?;
            let mut eth = add("ETHUSDT")?;
            let mut first = swaps()?;
            let mut second = swaps()?;
            assert!(Arc::ptr_eq(&btc.group, &eth.group));
            assert!(Arc::ptr_eq(&first.group, &second.group));
            assert!(!Arc::ptr_eq(&btc.group, &first.group));
            // Acknowledgements do not depend on a liquidation taking place.
            tokio::try_join!(
                ack(&mut btc),
                ack(&mut eth),
                ack(&mut first),
                ack(&mut second)
            )?;
            drop(eth);
            drop(first);
            // Give both venues a full heartbeat and its response timeout.
            let heartbeat = sleep(Duration::from_secs(26));
            tokio::pin!(heartbeat);
            loop {
                tokio::select! {
                    _ = &mut heartbeat => break,
                    row = btc.next() => { row?; }
                    row = second.next() => { row?; }
                }
            }
            let mut again = add("ETHUSDT")?;
            assert!(Arc::ptr_eq(&btc.group, &again.group));
            ack(&mut again).await?;
            assert!(!second.rx.is_closed());
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
