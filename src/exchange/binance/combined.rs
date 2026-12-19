//! Each combined connection serves a bounded set of compatible streams.
//! L2, individual fills and native best quotes have dedicated sockets.
use super::socket::{Socket, open, receive};
use crate::engine::{RotationFence, Sink};
use anyhow::{Context, Result, ensure};
use futures_util::SinkExt;
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex as Schedule, Notify, mpsc},
    task::AbortHandle,
    time::{Instant as Clock, sleep_until, timeout},
};
use tokio_tungstenite::tungstenite::{Bytes, Message, Utf8Bytes};

const MEMBERS: usize = 8;
const CONTROL_INTERVAL: Duration = Duration::from_millis(350);
const TIMEOUT: Duration = Duration::from_secs(10);

// None is a successful subscription acknowledgement, including on very
// sparse feeds. Data always carries the time of the original socket read.
type Event = Option<(Bytes, Instant, u64)>;
type Join = (String, mpsc::Sender<Event>);

#[derive(Default)]
pub(super) struct Pool(Mutex<Vec<Weak<Group>>>);

struct Group {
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
    group: Arc<Group>,
    rx: mpsc::Receiver<Event>,
    queue: mpsc::WeakSender<Event>,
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

    pub async fn next(&mut self) -> Result<Event> {
        self.rx
            .recv()
            .await
            .context("Binance combined stream interrupted")
    }
}

impl Pool {
    pub fn join(
        &self,
        route: &'static str,
        topic: String,
        capacity: usize,
        next: Arc<Schedule<Instant>>,
    ) -> Result<Reader> {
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
                let (joins, mut incoming) = mpsc::channel(MEMBERS);
                let changed = Arc::new(Notify::new());
                let fence = Arc::new(RotationFence::default());
                let notify = changed.clone();
                let decoding = fence.clone();
                let task = tokio::spawn(async move {
                    let run = async {
                        let mut socket = open(&next, &format!("{route}/stream"), 16 << 10).await?;
                        Session::default()
                            .run(&mut socket, &mut incoming, &notify)
                            .await
                    };
                    if let Err(error) = decoding.protect(run).await {
                        tracing::warn!(%route, %error, "Binance combined connection ended");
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
            .context("Binance combined socket unavailable")?;
        Ok(Reader { group, rx, queue })
    }
}

struct Target {
    tx: mpsc::Sender<Event>,
    ready: bool,
}

#[derive(Default)]
struct Session {
    active: HashMap<String, Target>,
    pending: Vec<Join>,
    retire: Vec<String>,
    command: u64,
    awaiting: Option<Clock>,
}

impl Session {
    fn prune(&mut self) {
        self.pending.retain(|(_, tx)| !tx.is_closed());
        self.active.retain(|name, target| {
            if target.tx.is_closed() {
                self.retire.push(name.clone());
                false
            } else {
                true
            }
        });
    }

    async fn update(&mut self, socket: &mut Socket) -> Result<()> {
        self.prune();
        self.command += 1;
        let id = self.command;
        // Always acknowledge the unsubscribe before attaching a new owner
        // to the same name, e.g. when a stream is paused and resumed quickly.
        let request = if !self.retire.is_empty() {
            json!({"method":"UNSUBSCRIBE","params":std::mem::take(&mut self.retire),"id":id})
        } else if !self.pending.is_empty() {
            let mut names = Vec::with_capacity(self.pending.len());
            for (topic, tx) in self.pending.drain(..) {
                names.push(topic.clone());
                ensure!(
                    self.active
                        .insert(topic, Target { tx, ready: false })
                        .is_none(),
                    "Duplicate Binance stream"
                );
            }
            json!({"method":"SUBSCRIBE","params":names,"id":id})
        } else {
            return Ok(());
        };
        timeout(
            TIMEOUT,
            socket.send(Message::Text(request.to_string().into())),
        )
        .await
        .context("Binance subscription write timed out")??;
        self.awaiting = Some(Clock::now() + TIMEOUT);
        Ok(())
    }

    fn dispatch(&mut self, (text, received, at): (Utf8Bytes, Instant, u64)) -> Result<()> {
        #[derive(Deserialize)]
        struct Envelope<'a> {
            stream: Option<&'a str>,
            #[serde(borrow)]
            data: Option<&'a RawValue>,
        }
        let frame: Envelope = serde_json::from_str(&text)?;
        if let Some(topic) = frame.stream {
            // A retiring channel may still send until UNSUBSCRIBE is acknowledged.
            let Some(target) = self.active.get_mut(topic) else {
                return Ok(());
            };
            let data = frame.data.context("Missing Binance combined payload")?;
            let bytes: &Bytes = text.as_ref();
            let payload = bytes.slice_ref(data.get().as_bytes());
            target.ready = true;
            if target.tx.try_send(Some((payload, received, at))).is_err() {
                // Close just this reader. Its supervisor records the interruption
                // and recovers by ID where supported. Never wait on its writer.
                if !target.tx.is_closed() {
                    tracing::warn!(%topic, "Binance combined reader fell behind");
                }
                self.active.remove(topic);
                self.retire.push(topic.to_owned());
            }
        } else {
            #[derive(Deserialize)]
            struct Ack {
                id: u64,
                result: (),
            }
            let Ack { id, result: () } =
                serde_json::from_str(&text).context("Binance subscription rejected")?;
            ensure!(
                self.awaiting.take().is_some() && id == self.command,
                "Unexpected Binance subscription reply"
            );
            for target in self.active.values_mut().filter(|t| !t.ready) {
                target.ready = true;
                let _ = target.tx.try_send(None);
            }
        }
        Ok(())
    }

    async fn run(
        &mut self,
        socket: &mut Socket,
        joins: &mut mpsc::Receiver<Join>,
        changed: &Notify,
    ) -> Result<()> {
        let mut next = Clock::now();
        let mut frames = 0;
        loop {
            let dirty = !self.pending.is_empty() || !self.retire.is_empty();
            tokio::select! {
                biased;
                _ = sleep_until(self.awaiting.unwrap_or(next)), if self.awaiting.is_some() => anyhow::bail!("Binance subscription acknowledgement timed out"),
                join = joins.recv() => {
                    let Some(join) = join else {return Ok(())};
                    self.pending.push(join);
                }
                _ = changed.notified() => self.prune(),
                _ = sleep_until(next), if dirty && self.awaiting.is_none() => {
                    self.update(socket).await?;
                    next = Clock::now() + CONTROL_INTERVAL;
                }
                frame = receive(socket) => {
                    self.dispatch(frame?)?;
                    // A buffered socket can remain readable for an entire burst.
                    // Give readers a turn before the smallest queue can fill.
                    frames += 1;
                    if frames == 16 {
                        frames = 0;
                        tokio::task::yield_now().await;
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        Binance,
        socket::{route, topic},
    };
    use super::*;
    use crate::model::{Feed, Market};
    use serde_json::Value;

    async fn row(reader: &mut Reader) -> Result<Value> {
        loop {
            if let Some((payload, received, at)) = reader.next().await? {
                ensure!(
                    received <= Instant::now() && at > 0,
                    "Missing original arrival time"
                );
                return Ok(serde_json::from_slice(&payload)?);
            }
        }
    }

    #[tokio::test]
    #[ignore = "Opens three combined Binance routes and checks add, remove and rejoin on live data"]
    async fn live_combined_streams() -> Result<()> {
        let venue = Binance::new()?;
        for (market, feed) in [
            (Market::Spot, Feed::AggTrades),
            (Market::Futures, Feed::AggTrades),
            (Market::Futures, Feed::OrderBook),
        ] {
            timeout(Duration::from_secs(25), async {
                let join = |symbol| {
                    venue.combined.join(
                        route(market, feed),
                        topic(market, feed, symbol, None, None)?,
                        512,
                        venue.next_socket.clone(),
                    )
                };
                let mut first = join("BTCUSDT")?;
                let mut second = join("ETHUSDT")?;
                assert!(Arc::ptr_eq(&first.group, &second.group));
                let owner = Arc::downgrade(&first.group);
                let (a, b) = tokio::try_join!(row(&mut first), row(&mut second))?;
                assert_eq!(a["s"], "BTCUSDT");
                assert_eq!(b["s"], "ETHUSDT");
                drop(second);
                let mut again = join("ETHUSDT")?;
                assert!(Arc::ptr_eq(&first.group, &again.group));
                // Keep the other market reader active throughout the switch.
                {
                    let rejoined = row(&mut again);
                    tokio::pin!(rejoined);
                    loop {
                        tokio::select! {
                            value = &mut rejoined => {
                                assert_eq!(value?["s"], "ETHUSDT");
                                break;
                            }
                            value = row(&mut first) => assert_eq!(value?["s"], "BTCUSDT"),
                        }
                    }
                }
                assert!(!first.rx.is_closed());
                drop(first);
                drop(again);
                assert!(owner.upgrade().is_none());
                Ok::<_, anyhow::Error>(())
            })
            .await??;
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Checks Binance partial depth routing and disconnects just one slow reader"]
    async fn live_combined_depth_and_lag() -> Result<()> {
        let venue = Binance::new()?;
        for market in [Market::Spot, Market::Futures] {
            timeout(Duration::from_secs(20), async {
                let join = |depth, speed, capacity| {
                    venue.combined.join(
                        route(market, Feed::OrderBook),
                        topic(market, Feed::OrderBook, "BTCUSDT", Some(depth), Some(speed))?,
                        capacity,
                        venue.next_socket.clone(),
                    )
                };
                let mut live = join(20, 100, 32)?;
                let stalled = join(5, 100, 1)?;
                let mut slow = join(10, if market == Market::Spot { 1000 } else { 500 }, 32)?;
                assert!(Arc::ptr_eq(&live.group, &stalled.group));
                assert!(Arc::ptr_eq(&live.group, &slow.group));
                let key = if market == Market::Spot { "bids" } else { "b" };
                // Spot partial depth has no instrument or cadence inside data.
                // A mismatched wrapper would deliver the wrong depth here.
                assert_eq!(row(&mut slow).await?[key].as_array().unwrap().len(), 10);
                while !stalled.rx.is_closed() {
                    row(&mut live).await?;
                }
                assert_eq!(stalled.rx.len(), 1);
                assert_eq!(row(&mut live).await?[key].as_array().unwrap().len(), 20);
                assert!(!live.rx.is_closed());
                Ok::<_, anyhow::Error>(())
            })
            .await??;
        }
        Ok(())
    }
}
