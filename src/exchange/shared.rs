//! Bounded WebSocket fan-out. Readers own the connection lifetime and
//! independent queues. The venue owns its wire protocol and reconnect policy.
mod budget;
pub(super) mod liquidations;
pub(super) use budget::Payload;
pub(crate) use budget::shared_queue;

use super::common::{Socket, pace};
use crate::engine::{RotationFence, Sink};
use anyhow::{Context, Result, ensure};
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
pub(super) type Event<T = Payload> = Option<(T, Instant, u64)>;
pub(super) type Join<T = Payload> = (String, mpsc::Sender<Event<T>>);

pub(super) struct Pool<T = Payload, const LIMIT: usize = MEMBERS>(Mutex<Vec<Weak<Group<T>>>>);

impl<T, const LIMIT: usize> Default for Pool<T, LIMIT> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

pub(super) struct Group<T> {
    route: &'static str,
    joins: mpsc::Sender<Join<T>>,
    changed: Arc<Notify>,
    fence: Arc<RotationFence>,
    task: AbortHandle,
}

impl<T> Drop for Group<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) struct Reader<T = Payload> {
    pub(super) group: Arc<Group<T>>,
    pub(super) rx: mpsc::Receiver<Event<T>>,
    queue: mpsc::WeakSender<Event<T>>,
    connected: bool,
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        self.rx.close();
        self.group.changed.notify_one();
    }
}

impl<T: Send + 'static> Reader<T> {
    pub fn track(&self, sink: &Sink) {
        let fence = self.group.fence.clone();
        let queue = self.queue.clone();
        sink.track_upstream(
            move || {
                fence.busy()
                    || queue
                        .upgrade()
                        .is_none_or(|tx| tx.capacity() < tx.max_capacity())
            },
            None,
        );
    }

    pub async fn receive(&mut self, sink: &mut Sink) -> Result<(T, Instant, u64)> {
        loop {
            let event = self.next().await?;
            if !self.connected {
                self.connected = true;
                sink.connected();
            }
            if let Some(data) = event {
                sink.shared_frame(data.1);
                return Ok(data);
            }
        }
    }

    pub async fn next(&mut self) -> Result<Event<T>> {
        self.rx.recv().await.context("Shared WebSocket interrupted")
    }
}

impl<T: Send + 'static, const LIMIT: usize> Pool<T, LIMIT> {
    pub fn join<F>(
        &self,
        route: &'static str,
        topic: String,
        capacity: usize,
        run: impl FnOnce(mpsc::Receiver<Join<T>>, Arc<Notify>) -> F + Send + 'static,
    ) -> Result<Reader<T>>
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
                    && Arc::strong_count(g) <= LIMIT
                    && !g.joins.is_closed()
                    && g.joins.capacity() > 0
            })
            .unwrap_or_else(|| {
                let (joins, incoming) = mpsc::channel(LIMIT);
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
    Reply(Reply<'a>),
    // Some protocols can forward just the borrowed data array. Other
    // protocols need the entire envelope, including event timestamps.
    Data(&'a str, Option<&'a [u8]>),
    InvalidData(&'a str, &'static str),
}

pub(super) struct Reply<'a> {
    pub subscribe: bool,
    pub topic: Option<&'a str>,
    pub id: Option<&'a str>,
    // Only a venue-specific rejection of the requested instrument may
    // be isolated. Transport and connection errors still terminate route.
    pub rejection: Option<String>,
}

struct Pending {
    topic: String,
    subscribe: bool,
    id: String,
    deadline: Clock,
}

impl Pending {
    fn resolve(
        self,
        reply: Reply<'_>,
        active: &mut HashSet<String>,
        listeners: &mut HashMap<String, Vec<mpsc::Sender<Event>>>,
    ) -> Result<()> {
        ensure!(
            self.subscribe == reply.subscribe
                && reply.topic.is_none_or(|k| k == self.topic)
                && reply.id.is_none_or(|id| id == self.id),
            "Mismatched subscription reply"
        );
        if let Some(reason) = reply.rejection {
            ensure!(
                self.subscribe && (reply.topic.is_some() || reply.id.is_some()),
                "Uncorrelated subscription rejection: {reason}"
            );
            // Dropping these senders causes just the rejected owners to
            // reconnect with their normal per-stream retry policy.
            tracing::warn!(topic = %self.topic, %reason, "Shared subscription rejected");
            listeners.remove(&self.topic);
        } else if self.subscribe {
            if let Some(targets) = listeners.get(&self.topic) {
                for tx in targets {
                    let _ = tx.try_send(None);
                }
            }
            active.insert(self.topic);
        } else {
            active.remove(&self.topic);
        }
        Ok(())
    }
}

pub(super) trait Protocol {
    const URL: &'static str;
    const SPACING: Duration;
    const PING: &'static str;
    fn command(topic: &str, subscribe: bool, id: Option<&str>) -> String;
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
    let mut pending: Option<Pending> = None;
    let mut sequence = 0_u64;
    let now = Clock::now();
    let mut ping = now + HEARTBEAT;
    let mut pong = None;
    let mut controls = VecDeque::<Clock>::new();
    // Reuse compound route keys across packets. Native topics can borrow
    // directly from the socket payload.
    let mut scratch = String::new();
    // In steady state every data frame has the same owners and deadlines.
    // Reconcile on control changes and reuse the heartbeat timer.
    let mut dirty = false;
    let mut change: Option<(String, bool)> = None;
    let wake = sleep_until(ping);
    let control = sleep_until(now);
    tokio::pin!(wake, control);
    let mut dispatched = 0;
    loop {
        if dirty {
            listeners.retain(|_, targets| {
                targets.retain(|tx| !tx.is_closed());
                !targets.is_empty()
            });
            change = if pending.is_some() {
                None
            } else {
                active
                    .iter()
                    .find(|topic| !listeners.contains_key(*topic))
                    .map(|k| (k.clone(), false))
                    .or_else(|| {
                        listeners
                            .keys()
                            .find(|topic| !active.contains(*topic))
                            .map(|k| (k.clone(), true))
                    })
            };
            dirty = false;
        }
        let deadline = pending.as_ref().map(|p| p.deadline);
        let due = ping.min(deadline.unwrap_or(ping)).min(pong.unwrap_or(ping));
        if wake.deadline() != due || wake.is_elapsed() {
            wake.as_mut().reset(due);
        }
        tokio::select! {
            biased;
            _ = &mut wake => {
                let now = Clock::now();
                ensure!(deadline.is_none_or(|at| at > now), "Subscription timed out");
                ensure!(pong.is_none_or(|at| at > now), "Heartbeat timed out");
                socket.send(P::PING).await?;
                ping = Clock::now() + HEARTBEAT;
                pong = Some(Clock::now() + TIMEOUT);
            }
            join = incoming.recv() => {
                let Some((topic, tx)) = join else {return Ok(())};
                if active.contains(&topic) && !pending.as_ref().is_some_and(|p| p.topic == topic && !p.subscribe) {
                    let _ = tx.try_send(None);
                }
                listeners.entry(topic).or_default().push(tx);
                dirty = true;
            }
            _ = changed.notified() => dirty = true,
            _ = &mut control, if change.is_some() => {
                let (topic, add) = change.take().unwrap();
                // Leave headroom below OKX's per-connection operation limit.
                while controls.front().is_some_and(|t| t.elapsed() >= Duration::from_secs(3600)) {
                    controls.pop_front();
                }
                ensure!(controls.len() < 460, "Shared subscription budget reached");
                controls.push_back(Clock::now());
                sequence += 1;
                let id = sequence.to_string();
                socket.send(P::command(&topic, add, Some(&id))).await?;
                pending = Some(Pending { topic, subscribe: add, id, deadline: Clock::now() + TIMEOUT });
                control.as_mut().reset(Clock::now() + Duration::from_millis(200));
            }
            frame = socket.receive() => {
                let (text, received, at) = frame?;
                // A valid frame can precede SUBSCRIBE's reply. Ignore late
                // frames during UNSUBSCRIBE, including on rejoin.
                let receiving = |topic: &str| pending.as_ref().filter(|p| p.topic == topic)
                    .map_or_else(|| active.contains(topic), |p| p.subscribe);
                match P::frame(&text, &mut scratch)? {
                    Frame::Pong => pong = None,
                    Frame::Reply(reply) => {
                        pending.take().context("Unexpected subscription reply")?
                            .resolve(reply, &mut active, &mut listeners)?;
                        dirty = true;
                    }
                    Frame::InvalidData(topic, reason) => {
                        // Envelope checks moved out of the consumer must
                        // retain the same per-reader failure boundary.
                        if receiving(topic) && listeners.remove(topic).is_some() {
                            tracing::warn!(%topic, %reason, "Invalid shared data");
                            dirty = true;
                        }
                    }
                    Frame::Data(topic, data) => {
                        if receiving(topic) && let Some(targets) = listeners.get_mut(topic) {
                            budget::QUEUE.dispatch(topic, targets, text.as_ref(), data, received, at);
                            dirty = targets.is_empty();
                            dispatched += 1;
                        }
                    }
                }
            }
        }
        // try_send never yields. A single TLS read can contain many ready
        // frames, so give decoders a turn well before a 32-frame queue fills.
        // Keep the original socket receipt instant on every delivery.
        if dispatched == MEMBERS {
            dispatched = 0;
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::{bybit::Bybit, okx::Okx};
    use anyhow::bail;
    use tokio::time::{sleep, timeout};

    #[test]
    fn rejected_subscription_closes_only_its_own_queues() -> Result<()> {
        fn check<P: Protocol>(
            topic: &str,
            existing: &str,
            field: &str,
            rejection: &str,
            subscribed: &str,
        ) -> Result<()> {
            let pending = |id: &str| Pending {
                topic: topic.into(),
                subscribe: true,
                id: id.into(),
                deadline: Clock::now(),
            };
            let command: serde_json::Value =
                serde_json::from_str(&P::command(topic, true, Some("7")))?;
            assert_eq!(command[field], "7");
            let (good, healthy) = mpsc::channel(1);
            let (bad, rejected) = mpsc::channel(1);
            let (duplicate, other) = mpsc::channel(1);
            let mut active = HashSet::from([existing.to_owned()]);
            let mut listeners = HashMap::from([
                (existing.to_owned(), vec![good]),
                (topic.to_owned(), vec![bad, duplicate]),
            ]);
            let mut key = String::new();
            let Frame::Reply(reply) = P::frame(rejection, &mut key)? else {
                bail!("Expected a rejection")
            };
            pending("7").resolve(reply, &mut active, &mut listeners)?;
            assert!(rejected.is_closed() && other.is_closed());
            assert!(!healthy.is_closed());
            assert_eq!(active, HashSet::from([existing.to_owned()]));
            assert_eq!(listeners.len(), 1);
            // A new attempt on the same group can succeed after a rejection.
            let (tx, mut retry) = mpsc::channel(1);
            listeners.insert(topic.to_owned(), vec![tx]);
            let Frame::Reply(reply) = P::frame(subscribed, &mut key)? else {
                bail!("Expected a subscription acknowledgement")
            };
            pending("8").resolve(reply, &mut active, &mut listeners)?;
            assert!(retry.try_recv()?.is_none());
            assert!(active.contains(topic) && active.contains(existing));
            Ok(())
        }
        check::<Okx>(
            "books5:BTC-USDT",
            "books5:ETH-USDT",
            "id",
            r#"{"id":"7","event":"error","code":"60018","msg":"Wrong URL or channel"}"#,
            r#"{"id":"8","event":"subscribe","arg":{"channel":"books5","instId":"BTC-USDT"}}"#,
        )?;
        check::<Bybit>(
            "allLiquidation.BTCUSDT",
            "allLiquidation.ETHUSDT",
            "req_id",
            r#"{"op":"subscribe","req_id":"7","success":false,"ret_msg":"invalid topic"}"#,
            r#"{"op":"subscribe","req_id":"8","success":true}"#,
        )
    }

    #[test]
    fn ambiguous_and_global_errors_still_end_the_route() -> Result<()> {
        let mut key = String::new();
        assert!(Okx::frame(r#"{"event":"error","code":"60014","id":"1"}"#, &mut key).is_err());
        assert!(
            Bybit::frame(
                r#"{"op":"subscribe","success":false,"req_id":"1","ret_msg":"too many requests"}"#,
                &mut key
            )
            .is_err()
        );
        for msg in [
            r#"{"event":"error","code":"60018"}"#,
            r#"{"event":"error","code":"60018","id":"2"}"#,
            r#"{"event":"error","code":"60018","id":"1","arg":{"channel":"books5","instId":"ETH-USDT"}}"#,
        ] {
            let Frame::Reply(reply) = Okx::frame(msg, &mut key)? else {
                bail!("Expected a subscription error")
            };
            let pending = Pending {
                topic: "books5:BTC-USDT".into(),
                subscribe: true,
                id: "1".into(),
                deadline: Clock::now(),
            };
            assert!(
                pending
                    .resolve(reply, &mut HashSet::new(), &mut HashMap::new())
                    .is_err()
            );
        }
        Ok(())
    }

    async fn ack(reader: &mut Reader) -> Result<()> {
        while reader.next().await?.is_some() {}
        Ok(())
    }

    async fn book(reader: &mut Reader) -> Result<(Instant, u64)> {
        loop {
            if let Some((payload, received, at)) = reader.next().await? {
                let packet: serde_json::Value = serde_json::from_slice(&payload)?;
                assert!(packet[0]["bids"].is_array());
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
            let (one, two, _) =
                tokio::try_join!(book(&mut btc), book(&mut duplicate), book(&mut eth))?;
            assert_eq!(one, two);
            drop(eth);
            // Keep the first owner current until the other reader overflows.
            while !duplicate.rx.is_closed() {
                book(&mut btc).await?;
            }
            assert_eq!(duplicate.rx.len(), 32);
            let mut again = add("books5:ETH-USDT-SWAP")?;
            assert!(Arc::ptr_eq(&btc.group, &again.group));
            book(&mut again).await?;
            book(&mut btc).await?;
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
