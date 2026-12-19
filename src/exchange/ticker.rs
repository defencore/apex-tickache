//! Share one venue ticker between mark price and open interest. Each
//! subscription still has its own writer, measurements and retention policy.
use crate::{
    engine::{RotationFence, Sink},
    model::{Feed, Market, MarketData, Observation, Subscription, TradeId},
};
use anyhow::{Result, bail};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Instant,
};
use tokio::{sync::broadcast, task::AbortHandle};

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

pub(super) struct Publisher(broadcast::Sender<Event>);

impl Publisher {
    pub fn publish(&self, tick: Tick) {
        let _ = self.0.send(Ok(Arc::new(tick)));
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
    producer: AbortHandle,
    fence: Arc<RotationFence>,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.producer.abort();
    }
}

struct Reader {
    source: Arc<Source>,
    incoming: broadcast::Receiver<Event>,
    joined: Instant,
}

impl Reader {
    async fn next(&mut self) -> Result<Arc<Tick>> {
        loop {
            match self.incoming.recv().await {
                Ok(Ok(tick)) if tick.received < self.joined => continue,
                Ok(Ok(tick)) => return Ok(tick),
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
            && let Some(sender) = source.sender.upgrade()
        {
            return Reader {
                source,
                incoming: sender.subscribe(),
                joined,
            };
        }
        let (sender, incoming) = broadcast::channel(CAPACITY);
        let weak = sender.downgrade();
        let run = start(Publisher(sender.clone()));
        // The task owns the only strong senders. Exiting for any reason
        // wakes all readers, whose supervisors handle retries and backoff.
        let fence = Arc::new(RotationFence::default());
        let decoding = fence.clone();
        let producer = tokio::spawn(async move {
            if let Err(error) = decoding.protect(run).await {
                let _ = sender.send(Err(format!("{error:#}").into()));
            }
        });
        let source = Arc::new(Source {
            sender: weak,
            producer: producer.abort_handle(),
            fence,
        });
        sources.insert(key, Arc::downgrade(&source));
        Reader {
            source,
            incoming,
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
        let upstream = Arc::downgrade(&reader.source);
        sink.track_upstream(move || {
            upstream.upgrade().is_some_and(|source| {
                source.fence.busy() || source.sender.upgrade().is_some_and(|tx| !tx.is_empty())
            })
        });
        let mut first = true;
        loop {
            let tick = reader.next().await?;
            let received = tick.received;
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
