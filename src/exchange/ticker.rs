//! Share one venue ticker between mark price and open interest. Each
//! subscription still has its own writer, measurements and retention policy.
use crate::{
    engine::{RotationFence, Sink},
    model::{Feed, Market, MarketData, Observation, Subscription, TradeId},
};
use anyhow::{Result, bail};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use tokio::{sync::broadcast, task::AbortHandle};
use tokio_util::sync::CancellationToken;

// Only decoded, bounded ticker updates cross this channel. Each reader has
// its own cursor, so a stalled writer cannot delay the other subscription.
const CAPACITY: usize = 32;

pub(super) struct Tick {
    pub received: Instant,
    pub received_ms: u64,
    pub source_ms: Option<u64>,
    pub event_ms: Option<u64>,
    pub open_interest: MarketData,
    pub mark_price: MarketData,
}

impl Tick {
    fn project(self: Arc<Self>, feed: Feed) -> Result<Observation> {
        let (received_ms, source_ms, event_ms) = (self.received_ms, self.source_ms, self.event_ms);
        // A single subscriber (or the final subscriber) can take ownership.
        let data = match (feed, Arc::try_unwrap(self)) {
            (Feed::OpenInterest, Ok(row)) => row.open_interest,
            (Feed::MarkPrice, Ok(row)) => row.mark_price,
            (Feed::OpenInterest, Err(row)) => row.open_interest.clone(),
            (Feed::MarkPrice, Err(row)) => row.mark_price.clone(),
            _ => bail!("Unexpected ticker projection"),
        };
        Ok(Observation {
            id: TradeId::Absent,
            source_ms,
            event_ms,
            received_ms,
            data,
        })
    }
}

type Event = Result<Arc<Tick>, Arc<str>>;

pub(super) struct Publisher {
    sender: broadcast::Sender<Event>,
    published: Arc<RwLock<u64>>,
}

impl Publisher {
    pub fn publish(&self, tick: Tick) {
        let tick = Arc::new(tick);
        // A subscriber must join at exactly the cursor it observes.
        let mut published = self.published.write().unwrap();
        if self.sender.send(Ok(tick)).is_ok() {
            *published = published.wrapping_add(1);
        }
    }
}

// The socket's subscription, heartbeat and error handling are identical
// for direct channels and shared tickers.
pub(super) enum Output<'a> {
    Direct(&'a mut Sink),
    Ticker(Publisher),
}

impl Output<'_> {
    pub fn connected(&self) {
        if let Self::Direct(sink) = self {
            sink.connected();
        }
    }
}

struct Source {
    sender: broadcast::WeakSender<Event>,
    published: Arc<RwLock<u64>>,
    producer: AbortHandle,
    fence: Arc<RotationFence>,
    retired: CancellationToken,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.producer.abort();
    }
}

struct Reader {
    source: Arc<Source>,
    incoming: broadcast::Receiver<Event>,
    consumed: Arc<AtomicU64>,
    joined: Instant,
}

impl Reader {
    fn pending(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        // The broadcast sender's queue includes every reader. Only this
        // reader's unread ticks should delay its writer's rotation.
        let fence = self.source.fence.clone();
        let published = self.source.published.clone();
        let consumed = self.consumed.clone();
        move || {
            fence.busy()
                || match published.try_read() {
                    Ok(tail) => *tail != consumed.load(Ordering::Acquire),
                    Err(_) => true,
                }
        }
    }

    async fn next(&mut self) -> Result<Arc<Tick>> {
        loop {
            match self.incoming.recv().await {
                Ok(Ok(tick)) => {
                    // The reader's own rotation fence protects projection
                    // and admission after this handoff, including queue waits.
                    self.consumed.fetch_add(1, Ordering::Release);
                    if tick.received >= self.joined {
                        return Ok(tick);
                    }
                }
                Ok(Err(error)) => bail!("{error}"),
                Err(broadcast::error::RecvError::Closed) => bail!("Ticker connection ended"),
                Err(broadcast::error::RecvError::Lagged(count)) => {
                    bail!("Ticker reader fell behind by {count} updates")
                }
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Tickers(Mutex<HashMap<(Market, String), Weak<Source>>>);

impl Tickers {
    fn join<F>(&self, market: Market, wire: &str, start: impl FnOnce(Publisher) -> F) -> Reader
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let mut sources = self.0.lock().unwrap();
        sources.retain(|_, source| source.strong_count() > 0);
        let key = (market, wire.to_owned());
        let joined = Instant::now();
        if let Some(source) = sources.get(&key).and_then(Weak::upgrade)
            && !source.retired.is_cancelled()
            && let Some(sender) = source.sender.upgrade()
        {
            let (incoming, consumed) = {
                let tail = source.published.read().unwrap();
                (sender.subscribe(), Arc::new(AtomicU64::new(*tail)))
            };
            return Reader {
                source,
                incoming,
                consumed,
                joined,
            };
        }
        let (sender, incoming) = broadcast::channel(CAPACITY);
        let weak = sender.downgrade();
        let published = Arc::new(RwLock::new(0));
        let run = start(Publisher {
            sender: sender.clone(),
            published: published.clone(),
        });
        // The task owns the only strong senders. Exiting for any reason
        // wakes all readers, whose supervisors handle retries and backoff.
        let fence = Arc::new(RotationFence::default());
        let decoding = fence.clone();
        let retired = CancellationToken::new();
        let invalidated = retired.clone();
        let producer = tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = invalidated.cancelled() => Err(anyhow::anyhow!("Ticker freshness watchdog retired the connection")),
                result = decoding.protect(run) => result,
            };
            if let Err(error) = result {
                let _ = sender.send(Err(format!("{error:#}").into()));
            }
        });
        let source = Arc::new(Source {
            sender: weak,
            published,
            producer: producer.abort_handle(),
            fence,
            retired,
        });
        sources.insert(key, Arc::downgrade(&source));
        Reader {
            source,
            incoming,
            consumed: Arc::default(),
            joined,
        }
    }

    pub async fn follow<F>(
        &self,
        config: &Subscription,
        wire: &str,
        sink: &mut Sink,
        start: impl FnOnce(Publisher) -> F,
    ) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let mut reader = self.join(config.market, wire, start);
        // A tick carries the publisher's receipt time. Keep that interval
        // open while a shared frame is being decoded or awaits a reader.
        sink.track_upstream(reader.pending(), Some(reader.source.retired.clone()));
        let mut first = true;
        loop {
            let tick = reader.next().await?;
            let received = tick.received;
            sink.shared_frame(received);
            let observation = tick.project(config.feed)?;
            if first {
                sink.connected();
                first = false;
            }
            sink.observe(observation, received).await?;
        }
    }
}

type Schedule = tokio::sync::Mutex<Instant>;

/// A venue supplies its own wire protocol. Apply the same connection
/// pacing to direct subscriptions, first ticker listeners and reconnects.
pub(super) trait SocketStream {
    fn pump(
        config: &Subscription,
        wire: String,
        next: &Schedule,
        output: Output<'_>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub(super) struct Channels {
    pub(super) next: Arc<Schedule>,
    tickers: Tickers,
}

impl Default for Channels {
    fn default() -> Self {
        Self {
            next: Arc::new(Schedule::new(Instant::now())),
            tickers: Tickers::default(),
        }
    }
}

impl Channels {
    pub async fn stream<A: SocketStream>(
        &self,
        config: &Subscription,
        wire: String,
        sink: &mut Sink,
    ) -> Result<()> {
        if !matches!(config.feed, Feed::OpenInterest | Feed::MarkPrice) {
            return A::pump(config, wire, &self.next, Output::Direct(sink)).await;
        }
        self.tickers
            .follow(config, &wire, sink, |publisher| {
                let next = self.next.clone();
                let config = config.clone();
                let wire = wire.clone();
                async move { A::pump(&config, wire, &next, Output::Ticker(publisher)).await }
            })
            .await
    }
}

#[cfg(test)]
mod tests;
