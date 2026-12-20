use super::{book, live};
mod freshness;
mod reconcile;
mod recovery;
pub(crate) mod rotation;

use crate::{
    metrics::{Latency, quality::Quality},
    model::{
        Exchange, Feed, HistoryMode, IdPolicy, Interruption, Observation, Reconciliation, Record,
        Snapshot, Subscription, TimeBasis, Trade, now_ms,
    },
    storage::{Activity, OpenTrades, Store, integrity},
};
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, mpsc, oneshot},
    task::JoinHandle,
    time::sleep,
};

const CAPACITY: usize = 2048;

#[derive(Default)]
struct Cache {
    integrity: integrity::Status,
    storage: Activity,
    write_sample: Option<(Instant, u64)>,
    current_rows: u64,
    current_bytes: u64,
    current_gaps: u64,
    bytes: u64,
    gaps: u64,
    snapshots: Vec<Snapshot>,
    recovered: u64,
    active_gaps: Option<(u64, Vec<(u64, u64)>)>,
    active_checks: Option<(u64, Vec<Interruption>)>,
    pending_checks: usize,
    reconciliation: Option<Reconciliation>,
}

impl Cache {
    // Binance trade and aggregate trade IDs increase across receive windows.
    // Keep the preceding checkpoint even if the caller is already at the tip.
    fn replay_slice(&self, to: u64, after_id: u64, limit: usize) -> &[Snapshot] {
        let end = self.snapshots.partition_point(|s| s.start_ms < to);
        let sealed = &self.snapshots[..end];
        let first = sealed.partition_point(|s| s.last_id.number().is_some_and(|n| n <= after_id));
        // The first matching window may have only one row after the cursor.
        // Count only subsequent whole windows, plus a lookahead for has_more.
        let mut stop = (first + 1).min(end);
        let mut remaining = (limit as u64).saturating_add(1);
        while stop < end && remaining != 0 {
            remaining = remaining.saturating_sub(sealed[stop].rows);
            stop += 1;
        }
        &sealed[first.saturating_sub(1)..stop]
    }

    fn update(&mut self, store: &Store, peak: usize) {
        let mut activity = store.activity();
        activity.peak_queue_depth = peak;
        let bytes = activity.journal_bytes + activity.archive_bytes;
        let now = Instant::now();
        let (previous, count) = *self.write_sample.get_or_insert((now, bytes));
        let elapsed = now.duration_since(previous);
        // A rotation or control command may refresh the cache between ticks.
        activity.write_bytes_per_second = if elapsed >= Duration::from_millis(900) {
            self.write_sample = Some((now, bytes));
            (bytes.saturating_sub(count) as f64 / elapsed.as_secs_f64()).round() as u64
        } else {
            self.storage.write_bytes_per_second
        };
        self.storage = activity;
        self.current_rows = store.current_rows();
        self.current_bytes = store.current_bytes();
        self.current_gaps = store.current_gaps();
        self.active_gaps = store
            .active_gaps()
            .map(|(start, ranges)| (start, ranges.to_vec()));
        let checks = store.active_checks();
        if self.active_checks.as_ref().map(|(t, v)| (*t, v.len()))
            != checks.map(|(t, v)| (t, v.len()))
        {
            self.active_checks = checks.map(|(start, gaps)| (start, gaps.to_vec()));
        }
        let list = store.snapshots();
        if self.integrity.quarantined_windows != store.integrity.quarantined_windows {
            // Quarantine can remove an arbitrary window, including the newest.
            self.snapshots = list.to_vec();
            self.totals();
        } else if self.snapshots.len() != list.len()
            || self.snapshots.last().map(|s| s.start_ms) != list.last().map(|s| s.start_ms)
        {
            // Normal rotation only expires a prefix and appends at the end.
            // Avoid cloning every retained native ID on every rotation.
            if let Some(first) = list.first() {
                let expired = self
                    .snapshots
                    .partition_point(|s| s.start_ms < first.start_ms);
                self.snapshots.drain(..expired);
                self.snapshots
                    .extend_from_slice(&list[self.snapshots.len()..]);
            } else {
                self.snapshots.clear();
            }
            self.totals();
        }
        self.integrity = store.integrity;
    }
    fn totals(&mut self) {
        self.bytes = 0;
        self.gaps = 0;
        self.recovered = 0;
        self.pending_checks = 0;
        self.reconciliation = None;
        for s in &self.snapshots {
            self.bytes = self.bytes.saturating_add(s.bytes);
            self.gaps = self.gaps.saturating_add(s.gaps);
            self.recovered = self.recovered.saturating_add(s.recovered);
            self.pending_checks += s.interruptions.len();
            self.reconciliation = self.reconciliation.max(s.reconciliation);
        }
    }
}

struct Health {
    state: &'static str,
    error: Option<String>,
    heartbeat: Instant,
    tick_delay: Duration,
}

struct Stats {
    fence: rotation::Fence,
    upstream_pending: Mutex<Option<Box<dyn Fn() -> bool + Send + Sync>>>,
    live: live::Hub,
    sync: book::SyncStats,
    latency: Latency,
    age: Latency,
    quality: Quality,
    recovery: Mutex<recovery::Status>,
    wake: Notify,
    replay: Mutex<Option<(Interruption, Vec<Trade>)>>,
    last_received: AtomicU64,
    retries: AtomicU64,
    watchdog_reconnects: AtomicU64,
    late: AtomicU64,
    health: Mutex<Health>,
    cache: Mutex<Cache>,
}
impl Stats {
    fn new(store: &Store) -> Self {
        let mut cache = Cache::default();
        cache.update(store, 0);
        Self {
            fence: rotation::Fence::default(),
            upstream_pending: Mutex::default(),
            live: live::Hub::default(),
            sync: book::SyncStats::default(),
            latency: Latency::default(),
            age: Latency::default(),
            quality: Quality::default(),
            recovery: Mutex::default(),
            wake: Notify::new(),
            replay: Mutex::default(),
            last_received: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            watchdog_reconnects: AtomicU64::new(0),
            late: AtomicU64::new(0),
            health: Mutex::new(Health {
                state: "paused",
                error: None,
                heartbeat: Instant::now(),
                tick_delay: Duration::ZERO,
            }),
            cache: Mutex::new(cache),
        }
    }
    fn state(&self, state: &'static str, error: Option<String>) {
        let mut h = self.health.lock().unwrap();
        if h.state != "failed" {
            h.state = state;
            h.error = error;
        }
    }
}

enum Command {
    Integrity(integrity::Report),
    Row(Record),
    Tick(u64, Instant),
    Flush(u64, Instant),
    Interrupted,
    Replay(Vec<Trade>),
    OpenTrades(oneshot::Sender<Result<Option<OpenTrades>>>),
    LoadNumeric(u64, oneshot::Sender<Result<crate::storage::staged::Load>>),
    StageNumeric(crate::storage::staged::Encoded, oneshot::Sender<Result<()>>),
    Stage {
        start: u64,
        gap: Interruption,
        bytes: Vec<u8>,
        reply: oneshot::Sender<Result<()>>,
    },
    Repair(
        Box<crate::storage::repair::Prepared>,
        oneshot::Sender<Result<bool>>,
    ),
    Control(Control, oneshot::Sender<()>),
}

pub(super) enum Control {
    Pause,
    Suspend(oneshot::Sender<Option<u64>>),
    Clear,
    Configure(Subscription),
}

/// The socket path touches only the bounded queue and a few atomic counters.
/// Full queues apply backpressure, including that wait in receive latency.
pub struct Sink {
    tx: mpsc::Sender<Command>,
    stats: Arc<Stats>,
    total: Arc<Latency>,
    cursor: Option<u64>,
    policy: IdPolicy,
    feed: Feed,
    depth: Option<u16>,
    book: Option<book::Book>,
    started: u64,
}

impl Sink {
    pub fn started_ms(&self) -> u64 {
        self.started
    }
    pub(crate) fn book_price(&self, bid: bool, index: usize) -> Option<&str> {
        self.book.as_ref()?.book_price(bid, index)
    }

    pub fn last_id(&self) -> Option<u64> {
        self.cursor
    }
    /// The initial replay from a venue is history. It must never enter
    /// live timing samples or populate a newly created subscription.
    pub async fn replay(&self, rows: Vec<Trade>) -> Result<()> {
        let _queue = self.stats.fence.enter();
        self.tx
            .send(Command::Replay(rows))
            .await
            .context("Writer unavailable")
    }

    pub(crate) fn track_upstream(&self, pending: impl Fn() -> bool + Send + Sync + 'static) {
        *self.stats.upstream_pending.lock().unwrap() = Some(Box::new(pending));
    }

    pub(crate) fn connecting(&self) {
        self.stats.state("connecting", None);
    }

    pub fn connected(&self) {
        self.stats.state("live", None);
    }

    pub async fn push(&mut self, trade: Trade, received: Instant) -> Result<()> {
        let id = if self.policy == IdPolicy::Sequential {
            let n = trade.id.number().context("Expected numeric trade ID")?;
            if self.cursor.is_some_and(|cursor| n <= cursor) {
                return Ok(());
            }
            Some(n)
        } else {
            None
        };
        anyhow::ensure!(self.feed.is_trade(), "Unexpected trade for this feed");
        self.enqueue(Record::Trade(trade), received, id).await
    }

    pub async fn l2(
        &mut self,
        snapshot: bool,
        mut row: Observation,
        checksum: Option<i32>,
        received: Instant,
    ) -> Result<()> {
        let gap = self.book.as_mut().context("Unexpected L2 data")?.project(
            snapshot,
            &mut row,
            checksum,
            &self.stats.sync,
        )?;
        row.validate_projected_book()?;
        self.enqueue(Record::Observation(row), received, None)
            .await?;
        self.stats.sync.accepted(gap);
        Ok(())
    }

    pub async fn observe(&mut self, mut row: Observation, received: Instant) -> Result<()> {
        if let Some(depth) = self.depth
            && let crate::model::MarketData::OrderBook { bids, asks, .. } = &row.data
        {
            let limit = usize::from(depth);
            anyhow::ensure!(
                bids.len() <= limit && asks.len() <= limit,
                "Snapshot exceeds requested depth"
            );
        }
        match self.feed {
            Feed::BookTicker => book::ticker(&mut row)?,
            Feed::OrderBookL2 => return self.l2(true, row, None, received).await,
            _ => {}
        }
        row.validate(self.feed)?;
        self.enqueue(Record::Observation(row), received, None).await
    }

    async fn enqueue(&mut self, row: Record, received: Instant, id: Option<u64>) -> Result<()> {
        use crate::metrics::quality::BookCheck;

        let arrival = row.received_ms();
        let (source_ms, event_ms, book) = match &row {
            Record::Trade(trade) => (Some(trade.trade_ms), trade.event_ms, BookCheck::default()),
            Record::Observation(o) => (o.source_ms, o.event_ms, BookCheck::inspect(&o.data)),
        };
        let age = source_ms.and_then(|ms| arrival.checked_sub(ms));
        let _queue = self.stats.fence.enter();
        self.tx
            .send(Command::Row(row))
            .await
            .context("Writer unavailable")?;
        let elapsed = received.elapsed();
        self.cursor = id;
        self.stats.latency.record(elapsed);
        self.total.record(elapsed);
        self.stats
            .quality
            .record(arrival, source_ms, event_ms, elapsed, book);
        if let Some(age) = age {
            self.stats.age.record(Duration::from_millis(age));
        }
        self.stats.last_received.store(arrival, Relaxed);
        Ok(())
    }

    async fn supervise(mut self, adapter: Arc<dyn Exchange>, mut config: Subscription) {
        let stream_id = config.id();
        config.feed = config.wire_feed();
        let mut backoff = 1;
        let mut cooldown = tokio::time::Instant::now();
        loop {
            let since = Instant::now();
            let stats = self.stats.clone();
            let feed = self.feed;
            stats.quality.reset();
            let result = tokio::select! {
                result = stats.fence.protect(adapter.stream(&config, &mut self)) => result,
                result = stats.watch_book(feed, &mut cooldown) => result,
            };
            *stats.upstream_pending.lock().unwrap() = None;
            if let Some(book) = &mut self.book {
                book.disconnected();
                self.stats
                    .sync
                    .invalidate(result.as_ref().err().and_then(|e| e.downcast_ref()));
            }
            let error = result
                .err()
                .map_or_else(|| "Stream ended".into(), |e| format!("{e:#}"));
            if self.tx.send(Command::Interrupted).await.is_err() {
                return;
            }
            tracing::warn!(stream=%stream_id,%error,"Reconnecting");
            self.stats.state("retrying", Some(error));
            self.stats.retries.fetch_add(1, Relaxed);
            if since.elapsed() > Duration::from_secs(60) {
                backoff = 1;
            }
            sleep(Duration::from_secs(backoff) + Duration::from_millis(rand::random_range(0..500)))
                .await;
            backoff = (backoff * 2).min(60);
        }
    }
}

async fn write_loop(
    mut store: Store,
    mut rx: mpsc::Receiver<Command>,
    stats: &Stats,
) -> Result<()> {
    let mut replay = Vec::new();
    let mut peak = 0;
    // recv participates in Tokio's cooperative scheduling budget. Only
    // this task owns the Store, so an executor handoff cannot reorder rows.
    while let Some(message) = rx.recv().await {
        let mut ack = None;
        let mut tick = None;
        let old_len = store.snapshots().len();
        let old_last = store.snapshots().last().map(|s| s.start_ms);
        let mut accepted = false;
        let mut delta = false;
        let mut new_gap = false;
        let mut cleared = false;
        let old_count = store.active_checks().map_or(0, |(_, gaps)| gaps.len());
        match message {
            Command::Row(row) => {
                peak = peak.max((rx.len() + 1).min(CAPACITY));
                let previous_gaps = store.current_gaps();
                delta = row.is_book_delta();
                accepted = store.append_record(&row)?;
                new_gap = store.current_gaps() > previous_gaps;
                if !accepted && store.is_late(&row) {
                    stats.late.fetch_add(1, Relaxed);
                    if let Some(window) = store.late_window(&row) {
                        let start = window.start_ms;
                        let mut cache = stats.cache.lock().unwrap();
                        if let Ok(i) = cache.snapshots.binary_search_by_key(&start, |s| s.start_ms)
                            && !cache.snapshots[i].partial
                        {
                            cache.snapshots[i].partial = true;
                            drop(cache);
                            stats.live.snapshot(start, true);
                        }
                    }
                }
                if !replay.is_empty()
                    && let Some((_, checks)) = store.active_checks()
                    && (old_len != store.snapshots().len() || old_count != checks.len())
                {
                    *stats.replay.lock().unwrap() =
                        Some((checks.last().unwrap().clone(), std::mem::take(&mut replay)));
                }
                if !new_gap
                    && old_len == store.snapshots().len()
                    && old_count == store.active_checks().map_or(0, |(_, gaps)| gaps.len())
                {
                    if accepted {
                        stats.live.record(&store, delta);
                    }
                    continue;
                }
            }
            Command::Tick(now, sent) => {
                tick = Some(sent);
                store.tick(now)?;
            }
            Command::Flush(now, sent) => {
                tick = Some(sent);
                store.flush_due(now)?;
            }
            Command::Integrity(report) => {
                store.checked(report);
                stats.cache.lock().unwrap().update(&store, peak);
                continue;
            }
            Command::Repair(prepared, reply) => {
                let start = prepared.snapshot.start_ms;
                let result = store.commit_repair(*prepared);
                if matches!(result, Ok(true)) {
                    let mut cache = stats.cache.lock().unwrap();
                    let i = store
                        .snapshots()
                        .binary_search_by_key(&start, |s| s.start_ms)
                        .expect("published revision");
                    cache.snapshots[i].clone_from(&store.snapshots()[i]);
                    cache.totals();
                    drop(cache);
                    stats.live.snapshot(start, true);
                }
                let _ = reply.send(result);
                continue;
            }
            Command::OpenTrades(reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(store.open_trades());
                }
                continue;
            }
            Command::LoadNumeric(start, reply) => {
                let _ = reply.send(store.load_numeric_stage(start));
                continue;
            }
            Command::StageNumeric(batch, reply) => {
                // The observed trade proving the gap may still be buffered.
                // Make it durable before committing its recovery sidecar.
                if store.current_start_ms() == Some(batch.start_ms) {
                    store.shutdown()?;
                }
                let _ = reply.send(store.stage_numeric(batch));
                continue;
            }
            Command::Stage {
                start,
                gap,
                bytes,
                reply,
            } => {
                let _ = reply.send(store.stage_history(start, &gap, &bytes));
                continue;
            }
            Command::Replay(rows) => {
                if store.awaiting_resume() {
                    replay = rows;
                }
                continue;
            }
            Command::Interrupted => {
                replay = Vec::new();
                store.interrupt();
                stats.live.interrupted();
                continue;
            }
            Command::Control(action, done) => {
                replay = Vec::new();
                *stats.replay.lock().unwrap() = None;
                match action {
                    Control::Clear => {
                        store.clear(now_ms())?;
                        cleared = true;
                    }
                    Control::Pause => {
                        stats.live.interrupted();
                        store.mark_partial();
                        store.shutdown()?;
                    }
                    Control::Suspend(cursor) => {
                        stats.live.interrupted();
                        store.interrupt();
                        store.shutdown()?;
                        let _ = cursor.send(store.last_id());
                    }
                    Control::Configure(config) => store.configure(&config, now_ms())?,
                }
                ack = Some(done);
            }
        }
        stats.cache.lock().unwrap().update(&store, peak);
        if cleared {
            stats.live.clear();
        }
        // Notify after the manifest is visible. A boundary-crossing row
        // follows the seal notification for the preceding window.
        if let Some(last) = store.snapshots().last()
            && Some(last.start_ms) != old_last
        {
            stats.live.snapshot(last.start_ms, false);
        }
        if accepted {
            stats.live.record(&store, delta);
        }
        if new_gap
            || old_last != store.snapshots().last().map(|s| s.start_ms)
            || old_len != store.snapshots().len()
            || old_count != store.active_checks().map_or(0, |(_, gaps)| gaps.len())
        {
            stats.wake.notify_one();
        }
        {
            let mut health = stats.health.lock().unwrap();
            health.heartbeat = Instant::now();
            if let Some(sent) = tick {
                // Includes waiting for admission and queued writes before
                // flush/rotation. Keep the clock off the per-row path.
                health.tick_delay = health.heartbeat.duration_since(sent);
            }
        }
        if let Some(done) = ack {
            let _ = done.send(());
        }
        // A seal or periodic sync may have queued work on other streams.
        // Give those writers a turn before draining our own backlog.
        if !rx.is_empty() {
            tokio::task::yield_now().await;
        }
    }
    store.shutdown()
}

// Start with the most recent archive, then sweep backwards. Empty caches
// cost one short lookup every five seconds, including on paused streams.
async fn verify_windows(dir: PathBuf, stats: Arc<Stats>, tx: mpsc::Sender<Command>) {
    let mut before = u64::MAX;
    let mut pass = Instant::now();
    while !tx.is_closed() {
        sleep(Duration::from_secs(5)).await;
        let next = {
            let cache = stats.cache.lock().unwrap();
            let index = cache.snapshots.partition_point(|s| s.start_ms < before);
            cache.snapshots[..index]
                .last()
                .map(|s| integrity::Target::new(s, cache.integrity))
        };
        if let Some(target) = next {
            if before == u64::MAX {
                pass = Instant::now();
            }
            before = target.start;
            if tx
                .send(Command::Integrity(target.check(&dir).await))
                .await
                .is_err()
            {
                break;
            }
        } else if before != u64::MAX {
            sleep(Duration::from_secs(60).saturating_sub(pass.elapsed())).await;
            before = u64::MAX;
        }
    }
}

pub(super) struct Worker {
    admission: super::history::Admission,
    allocation: tokio::sync::watch::Receiver<super::allocation::Sample>,
    pub config: Subscription,
    pub enabled: bool,
    polling: bool,
    recovery_mode: &'static str,
    tx: mpsc::Sender<Command>,
    clock: JoinHandle<()>,
    verifier: JoinHandle<()>,
    source: Option<JoinHandle<()>>,
    recovery: Option<JoinHandle<()>>,
    dir: PathBuf,
    result: oneshot::Receiver<Result<()>>,
    stats: Arc<Stats>,
    restored_id: Option<u64>,
}

impl Worker {
    pub(super) fn open_trades(
        &self,
    ) -> Result<oneshot::Receiver<Result<Option<OpenTrades>>>, super::Error> {
        if !self.config.feed.is_trade() {
            return Err(super::Error::Invalid(
                "Only trade feeds support open-window replay".into(),
            ));
        }
        let (tx, rx) = oneshot::channel();
        self.tx
            .try_send(Command::OpenTrades(tx))
            .map_err(|_| super::Error::Conflict("Writer busy or unavailable"))?;
        Ok(rx)
    }

    pub(super) fn history_pressure(&mut self, now: Instant) -> u8 {
        // A failed writer cannot drain a queue or send heartbeats. Pausing
        // unrelated exports indefinitely would not restore its health.
        if self.tx.is_closed() || self.clock.is_finished() {
            return 2;
        }
        let local = self.admission.sample(now, &self.stats.latency);
        let capacity = self.tx.max_capacity();
        let writer = self.stats.health.try_lock().map_or(2, |health| {
            super::history::writer_level(
                capacity - self.tx.capacity(),
                capacity,
                health.tick_delay,
                now.saturating_duration_since(health.heartbeat),
            )
        });
        local.max(writer)
    }

    pub async fn open(
        dir: PathBuf,
        config: Subscription,
        adapter: &dyn Exchange,
        writers: &super::Writers,
    ) -> Result<Self> {
        let policy = config.feed.policy(adapter);
        let polling = adapter.polls(config.market, config.wire_feed());
        let history_mode = adapter.history_mode(config.market, config.feed);
        let recovery_mode = match history_mode {
            HistoryMode::None if policy == IdPolicy::Sequential => "sequential",
            HistoryMode::None => "none",
            HistoryMode::Paged => "paged",
            HistoryMode::Recent => "recent",
        };
        let cfg = config.clone();
        let store_dir = dir.clone();
        let store = tokio::task::spawn_blocking(move || {
            Store::open_with_history(
                &store_dir,
                &cfg,
                now_ms(),
                policy,
                history_mode != HistoryMode::None,
            )
        })
        .await??;
        let restored_id = store.last_id();
        let stats = Arc::new(Stats::new(&store));
        // Bound backpressure memory for streams carrying hundreds of levels.
        let capacity = match config.depth.unwrap_or(1) {
            100.. => 32,
            20.. => 128,
            _ => CAPACITY,
        };
        let (tx, rx) = mpsc::channel(capacity);
        let (done, result) = oneshot::channel();
        let info = stats.clone();
        let stream_id = config.id();
        writers.spawn(format!("writer-{stream_id}"), async move {
            let result = write_loop(store, rx, &info).await;
            info.live.close();
            if let Err(error) = &result {
                tracing::error!(stream=%stream_id,%error,"Writer failed");
                info.state("failed", Some(format!("Storage error: {error:#}")));
            }
            let _ = done.send(result);
        })?;
        let timer = tx.clone();
        let producer = stats.clone();
        let clock = tokio::spawn(async move {
            loop {
                // Allow in-flight decoding to finish. Insert ticks into the
                // same FIFO as trades so backlogs drain before rotation.
                sleep(Duration::from_millis(1050 - now_ms() % 1000)).await;
                // Sample the cutoff before observing the producer. Frames
                // starting after this check belong beyond that cutoff.
                let cutoff = now_ms().saturating_sub(50);
                // Check in delivery order, from shared producer to queue.
                let upstream = producer
                    .upstream_pending
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|busy| busy());
                let command = if upstream || producer.fence.busy() {
                    Command::Flush(cutoff, Instant::now())
                } else {
                    Command::Tick(cutoff, Instant::now())
                };
                if timer.send(command).await.is_err() {
                    break;
                }
            }
        });
        let verifier = tokio::spawn(verify_windows(dir.clone(), stats.clone(), tx.clone()));
        Ok(Self {
            admission: super::history::Admission::default(),
            allocation: super::allocation::monitor(dir.clone()),
            config,
            enabled: false,
            polling,
            recovery_mode,
            tx,
            clock,
            verifier,
            source: None,
            recovery: None,
            dir,
            result,
            stats,
            restored_id,
        })
    }
    pub fn start(&mut self, adapter: Arc<dyn Exchange>, total: Arc<Latency>) {
        self.enabled = true;
        self.stats.state("connecting", None);
        self.stats.sync.invalidate(None);
        let policy = self.config.feed.policy(&*adapter);
        if policy == IdPolicy::Sequential {
            self.recovery = Some(tokio::spawn(recovery::run(
                self.dir.clone(),
                self.config.clone(),
                adapter.clone(),
                self.tx.clone(),
                self.stats.clone(),
            )));
        } else if adapter.history_mode(self.config.market, self.config.feed) != HistoryMode::None {
            self.recovery = Some(tokio::spawn(reconcile::run(
                self.dir.clone(),
                self.config.clone(),
                adapter.clone(),
                self.tx.clone(),
                self.stats.clone(),
            )));
        }
        let sink = Sink {
            tx: self.tx.clone(),
            stats: self.stats.clone(),
            total,
            // A long suspension can outlive the last retained snapshot.
            cursor: self.restored_id.take().filter(|_| !self.empty()),
            policy,
            feed: self.config.feed,
            depth: self.config.depth,
            book: (self.config.feed == Feed::OrderBookL2)
                .then(|| book::Book::new(&self.config, !self.empty())),
            started: now_ms(),
        };
        let closed = self.tx.clone();
        let config = self.config.clone();
        self.source = Some(tokio::spawn(async move {
            tokio::select! {
                _=sink.supervise(adapter,config)=>(),
                _=closed.closed()=>(),
            }
        }));
    }
    pub async fn stop_source(&mut self) {
        if let Some(handle) = self.source.take() {
            handle.abort();
            let _ = handle.await;
        }
        if let Some(handle) = self.recovery.take() {
            handle.abort();
            let _ = handle.await;
        }
        *self.stats.recovery.lock().unwrap() = recovery::Status::default();
        self.restored_id = None;
        *self.stats.replay.lock().unwrap() = None;
        *self.stats.upstream_pending.lock().unwrap() = None;
        self.stats.state("paused", None);
    }
    pub async fn control(&self, command: Control) -> Result<()> {
        let (done, ack) = oneshot::channel();
        self.tx
            .send(Command::Control(command, done))
            .await
            .context("Storage unavailable")?;
        ack.await.context("Storage command failed")?;
        Ok(())
    }
    pub(super) async fn suspend(&mut self) -> Result<()> {
        self.stop_source().await;
        // Read the cursor after draining queued rows. Keep the clock running
        // so closed windows can expire and release space during suspension.
        let (send, cursor) = oneshot::channel();
        self.control(Control::Suspend(send)).await?;
        self.restored_id = cursor.await.context("Storage cursor unavailable")?;
        self.stats.state("suspended", None);
        Ok(())
    }
    pub(super) fn cache_bytes(&self) -> u64 {
        let cache = self.stats.cache.lock().unwrap();
        cache.bytes.saturating_add(cache.current_bytes)
    }
    pub fn healthy(&self) -> bool {
        !self.tx.is_closed()
            && !self.clock.is_finished()
            && self.recovery.as_ref().is_none_or(|h| !h.is_finished())
            && self.source.as_ref().is_none_or(|h| !h.is_finished())
            && self.stats.health.lock().unwrap().heartbeat.elapsed() < Duration::from_secs(15)
    }
    pub fn empty(&self) -> bool {
        let cache = self.stats.cache.lock().unwrap();
        cache.current_rows == 0 && cache.snapshots.is_empty()
    }
    pub(super) fn replay_snapshots(&self, to: u64, after_id: u64, limit: usize) -> Vec<Snapshot> {
        self.stats
            .cache
            .lock()
            .unwrap()
            .replay_slice(to, after_id, limit)
            .to_vec()
    }

    pub fn snapshots<T>(
        &self,
        from: u64,
        to: u64,
        basis: TimeBasis,
        project: fn(&Snapshot) -> T,
    ) -> Vec<T> {
        let cache = self.stats.cache.lock().unwrap();
        let list = &cache.snapshots;
        if matches!(basis, TimeBasis::SourceMs) {
            // Revisions can introduce older trades in any later window.
            // Project matching metadata directly into the requested representation.
            return list
                .iter()
                .filter(|s| s.source_overlap(from, to))
                .map(project)
                .collect();
        }
        let start = list.partition_point(|s| s.end_ms <= from);
        let end = list.partition_point(|s| s.start_ms < to);
        list[start..end].iter().map(project).collect()
    }

    pub fn snapshot(&self, start: u64) -> Option<Snapshot> {
        let cache = self.stats.cache.lock().unwrap();
        let list = &cache.snapshots;
        list.binary_search_by_key(&start, |s| s.start_ms)
            .ok()
            .map(|i| list[i].clone())
    }

    pub(super) fn reader(&self, after: Option<live::Cursor>) -> Result<live::Reader, super::Error> {
        let reader = self.stats.live.subscribe(after)?;
        if self.config.feed == Feed::OrderBookL2 && after.is_none() {
            // Coalesce joins into one real checkpoint, capped at one per second.
            self.stats.sync.request_checkpoint.store(true, Relaxed);
        }
        if self.tx.is_closed() {
            return Err(super::Error::Conflict("Writer unavailable"));
        }
        Ok(reader)
    }

    pub fn status(
        &self,
        scratch: &mut crate::metrics::quality::Scratch,
        forecast: &mut super::pressure::Forecast,
    ) -> Value {
        let (state, last_error) = {
            let h = self.stats.health.lock().unwrap();
            (h.state, h.error.clone())
        };
        let (samples, receive_p999_ms) = self.stats.latency.snapshot();
        let freshness = self.freshness(state);
        let quality =
            self.stats
                .quality
                .report_into(state, now_ms, self.polling, self.config.feed, scratch);
        let recovery = self.stats.recovery.lock().unwrap().clone();
        let cache = self.stats.cache.lock().unwrap();
        let interval = self.config.interval_ms();
        let received = self.stats.last_received.load(Relaxed);
        let used = cache.bytes.saturating_add(cache.current_bytes);
        let (windows, projected) =
            forecast.include(&self.config, self.enabled, used, &cache.snapshots);
        let pending = cache.pending_checks
            + cache
                .active_checks
                .as_ref()
                .map_or(0, |(_, checks)| checks.len());
        let snapshot_count = cache.snapshots.len();
        let gaps = cache.gaps.saturating_add(cache.current_gaps);
        let Cache {
            storage,
            integrity,
            recovered,
            current_rows,
            reconciliation,
            ..
        } = *cache;
        // Avoid holding the writer's manifest lock during JSON construction,
        // histogram scans or book status reads.
        drop(cache);
        let mut value = json!({
            "id":self.config.id(),"state":state,"last_error":last_error,
            "storage":storage,
            "integrity":integrity,
            "freshness":freshness,"quality":quality,"recovery":recovery,"recovery_mode":self.recovery_mode,"recovered":recovered,
            "last_received_ms":(received>0).then_some(received),
            "received":samples,"receive_p999_ms":receive_p999_ms,
            (if self.config.feed.is_trade() { "trade_age_p999_ms" } else { "source_age_p999_ms" }):self.stats.age.p999_ms().map(|n| n as u64),
            "queue_depth":self.tx.max_capacity()-self.tx.capacity(),"queue_capacity":self.tx.max_capacity(),"current_rows":current_rows,
            "next_close_ms":(now_ms()/interval+1)*interval,"snapshot_count":snapshot_count,
            "cache_bytes":used,"gaps":gaps,
            "late_rows":self.stats.late.load(Relaxed),"reconnects":self.stats.retries.load(Relaxed),
        });
        if let Some(options) = self.config.book_options() {
            value["book_mode"] = json!(options.mode);
        }
        if self.config.feed == Feed::OrderBookL2 {
            let sync_state = if state == "live" && !freshness.ready && self.stats.sync.synced() {
                "stale"
            } else {
                state
            };
            value["book_sync"] = self.stats.sync.report(sync_state);
        }
        let allocation = *self.allocation.borrow();
        value["storage"]["forecast_windows"] = json!(windows);
        value["storage"]["projected_archive_bytes"] = json!(projected);
        value["storage"]["allocated_bytes"] = json!(allocation.allocated_bytes);
        value["storage"]["quarantine_bytes"] = json!(allocation.quarantine_bytes);
        value["storage"]["allocation_sample_ms"] = json!(allocation.allocation_sample_ms);
        if pending > 0 {
            value["pending_checks"] = json!(pending);
        }
        if let Some(outcome) = reconciliation {
            value["reconciliation"] = json!(outcome);
        }
        if let Value::Object(config) = json!(self.config) {
            value.as_object_mut().unwrap().extend(config);
        }
        value
    }

    pub async fn shutdown(mut self) -> Result<()> {
        self.stop_source().await;
        self.clock.abort();
        self.verifier.abort();
        let _ = self.clock.await;
        let _ = self.verifier.await;
        drop(self.tx);
        self.result.await.context("Writer thread panicked")??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exchange::recorded_trades,
        model::Market,
        storage::{archive_path, repair},
    };
    use flate2::read::GzDecoder;
    use std::{fs::File, io::Read};

    #[test]
    fn replay_keeps_the_last_checkpoint_and_excludes_a_rotated_open_window() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let mut store = Store::open(dir.path(), &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
        let mut cache = Cache::default();
        assert!(cache.replay_slice(u64::MAX, 0, 1).is_empty());
        for trade in &rows {
            store.append(trade)?;
        }
        let open = store.open_trades()?.unwrap();
        store.tick(open.start_ms + cfg.interval_ms())?;
        cache.update(&store, 0);
        assert_eq!(cache.snapshots.len(), 2);
        let first = &cache.snapshots[0];
        assert!(cache.replay_slice(first.start_ms, 0, 1).is_empty());
        let before = cache.replay_slice(open.start_ms, 0, 1);
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].last_id, first.last_id);
        let at_boundary = first.last_id.number().unwrap();
        assert_eq!(cache.replay_slice(u64::MAX, at_boundary - 1, 1).len(), 2);
        assert_eq!(cache.replay_slice(u64::MAX, at_boundary, 1).len(), 2);
        let latest = cache.replay_slice(u64::MAX, open.last_id.unwrap(), 1);
        assert_eq!(latest.len(), 1);
        assert_eq!(latest[0].start_ms, open.start_ms);
        Ok(())
    }

    #[tokio::test]
    async fn pooled_writers_drain_independent_fifos_before_recovery() -> Result<()> {
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let expected: Vec<_> = rows.iter().map(|row| row.id.clone()).collect();
        let end = rows.last().unwrap().received_ms + cfg.interval_ms();
        let writers = super::super::Writers::new(1)?;
        let mut queues = Vec::new();
        let mut tasks = Vec::new();
        for _ in 0..3 {
            let dir = tempfile::tempdir()?;
            let store = Store::open(dir.path(), &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
            let stats = Stats::new(&store);
            let (tx, rx) = mpsc::channel(2);
            let (done, result) = oneshot::channel();
            writers.spawn(cfg.id(), async move {
                let _ = done.send(write_loop(store, rx, &stats).await);
            })?;
            queues.push(tx);
            tasks.push((dir, result));
        }

        // Interleave captures through tiny queues. All three writers must
        // make progress before any receiver observes a closed queue.
        tokio::time::timeout(Duration::from_secs(10), async {
            for row in rows {
                for tx in &queues {
                    tx.send(Command::Row(Record::Trade(row.clone())))
                        .await
                        .unwrap();
                }
            }
            drop(queues);
            for (dir, result) in tasks {
                result.await??;
                let restored = Store::open(dir.path(), &cfg, end, IdPolicy::Sequential)?;
                let mut actual = Vec::new();
                for snapshot in restored.snapshots() {
                    let archive = File::open(archive_path(dir.path(), snapshot))?;
                    let decoder = GzDecoder::new(archive);
                    for row in serde_json::Deserializer::from_reader(decoder).into_iter::<Trade>() {
                        actual.push(row?.id);
                    }
                }
                assert_eq!(actual, expected);
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test]
    async fn withdrawing_the_latest_window_updates_cache_without_a_false_seal() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let mut store = Store::open(
            dir.path(),
            &config,
            rows[0].received_ms,
            IdPolicy::Sequential,
        )?;
        for row in &rows {
            store.append(row)?;
        }
        store.tick(rows.last().unwrap().received_ms + config.interval_ms())?;
        let stats = Arc::new(Stats::new(&store));
        let mut reader = stats.live.subscribe(None).unwrap();
        let first = store.snapshots()[0].clone();
        let second = &store.snapshots()[1];
        let target = integrity::Target::new(second, store.integrity);
        std::fs::remove_file(archive_path(dir.path(), second))?;
        let (tx, rx) = mpsc::channel(1);
        tx.send(Command::Integrity(target.check(dir.path()).await))
            .await
            .unwrap();
        drop(tx);
        let writer = stats.clone();
        tokio::spawn(async move { write_loop(store, rx, &writer).await }).await??;
        stats.live.close();
        assert!(reader.next().await.unwrap().is_none());
        let cache = stats.cache.lock().unwrap();
        assert_eq!(cache.integrity.quarantined_windows, 1);
        assert_eq!(cache.snapshots.len(), 1);
        assert_eq!(cache.snapshots[0].start_ms, first.start_ms);
        assert_eq!(cache.bytes, first.bytes);
        assert_eq!(cache.gaps, first.gaps);
        Ok(())
    }

    #[tokio::test]
    async fn late_receipt_revises_the_published_coverage_once() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let start = rows[0].received_ms / config.interval_ms() * config.interval_ms();
        let mut store = Store::open(dir.path(), &config, start, IdPolicy::Sequential)?;
        assert!(store.append(&rows[0])?);
        store.tick(start + config.interval_ms())?;
        let original = &store.snapshots()[0];
        assert!(!original.partial);
        let digest = original.sha256.clone();
        let stats = Arc::new(Stats::new(&store));
        let mut reader = stats.live.subscribe(None).unwrap();
        let (tx, rx) = mpsc::channel(3);
        for row in &rows[..3] {
            tx.send(Command::Row(Record::Trade(row.clone())))
                .await
                .unwrap();
        }
        drop(tx);
        let writer = stats.clone();
        tokio::spawn(async move { write_loop(store, rx, &writer).await }).await??;
        stats.live.close();
        let event: Value = serde_json::from_slice(&reader.next().await.unwrap().unwrap().bytes)?;
        assert_eq!(event["change"], "revised");
        assert_eq!(event["start_ms"], start);
        assert!(reader.next().await.unwrap().is_none());
        assert_eq!(stats.late.load(Relaxed), 2);
        let cache = stats.cache.lock().unwrap();
        assert!(cache.snapshots[0].partial);
        assert_eq!(cache.snapshots[0].sha256, digest);
        Ok(())
    }

    #[tokio::test]
    async fn live_rows_match_published_windows_and_repairs_only_emit_revisions() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let store = Store::open(
            dir.path(),
            &config,
            rows[0].received_ms,
            IdPolicy::Sequential,
        )?;
        let stats = Arc::new(Stats::new(&store));
        let mut reader = stats.live.subscribe(None).unwrap();
        let (tx, rx) = mpsc::channel(CAPACITY);
        let writer = stats.clone();
        let handle = tokio::spawn(async move {
            let result = write_loop(store, rx, &writer).await;
            writer.live.close();
            result
        });
        // Replay a captured page overlap and omit one genuine fill for repair.
        for row in std::iter::once(&rows[0])
            .chain(&rows[..1])
            .chain(&rows[2..])
        {
            tx.send(Command::Row(Record::Trade(row.clone())))
                .await
                .unwrap();
        }
        tx.send(Command::Tick(
            rows.last().unwrap().received_ms + config.interval_ms(),
            Instant::now(),
        ))
        .await
        .unwrap();
        let mut sealed = Vec::new();
        let mut pending = Vec::new();
        let mut count = 0;
        while sealed.len() < 2 {
            let frame = tokio::time::timeout(Duration::from_secs(3), reader.next())
                .await?
                .unwrap()
                .unwrap();
            let event: Value = serde_json::from_slice(&frame.bytes)?;
            if frame.is_record() {
                assert_eq!(event["type"], "record");
                let received = event["data"]["received_ms"].as_u64().unwrap();
                let start = received / config.interval_ms() * config.interval_ms();
                assert_eq!(event["window_start_ms"], start);
                pending.push(event["data"].clone());
                count += 1;
            } else {
                assert_eq!(event["type"], "snapshot");
                assert_eq!(event["change"], "sealed");
                let snapshot = stats.cache.lock().unwrap().snapshots[sealed.len()].clone();
                assert_eq!(event["start_ms"], snapshot.start_ms);
                let mut archive = String::new();
                GzDecoder::new(File::open(archive_path(dir.path(), &snapshot))?)
                    .read_to_string(&mut archive)?;
                let normalized: Vec<Value> = archive
                    .lines()
                    .map(serde_json::from_str)
                    .collect::<Result<_, _>>()?;
                assert_eq!(pending, normalized);
                pending.clear();
                sealed.push(snapshot);
            }
        }
        assert_eq!(count, rows.len() - 1);
        let original = &sealed[0];
        let repair = repair::prepare(dir.path(), original, vec![rows[1].clone()])?;
        let (reply, ack) = oneshot::channel();
        tx.send(Command::Repair(Box::new(repair), reply))
            .await
            .unwrap();
        assert!(ack.await??);
        drop(tx);
        handle.await??;
        let revision: Value = serde_json::from_slice(&reader.next().await.unwrap().unwrap().bytes)?;
        assert_eq!(revision["type"], "snapshot");
        assert_eq!(revision["change"], "revised");
        assert_eq!(revision["start_ms"], original.start_ms);
        assert!(reader.next().await.unwrap().is_none());
        let cache = stats.cache.lock().unwrap();
        assert_eq!(cache.snapshots[0].gaps, 0);
        // The missing IDs between the original pages remain unresolved.
        assert!(sealed[1].gaps > 0);
        assert_eq!(cache.gaps, sealed[1].gaps);
        assert_ne!(cache.snapshots[0].sha256, original.sha256);
        Ok(())
    }
}
