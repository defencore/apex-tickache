use super::{
    book, live,
    writers::{Disk, Priority},
};
use crate::model::candles::CandleIndex;
mod admission;
pub(super) mod backlog;
mod freshness;
mod reconcile;
mod recovery;
pub(crate) mod rotation;

use crate::{
    metrics::{Latency, quality::Quality},
    model::{
        Exchange, Feed, HistoryMode, IdPolicy, Interruption, Observation, Reconciliation, Record,
        Snapshot, Subscription, Trade, now_ms,
    },
    storage::{
        Activity, OpenWindow, Store, integrity,
        replay::{Accounting, PendingBytes},
    },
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
use tokio_util::sync::CancellationToken;

const CAPACITY: usize = 2048;

// A locally suppressed REST request and the original rate-limit response
// share one monotonic deadline. Neither is a new transport failure.
fn throttle_deadline(error: &anyhow::Error) -> Option<Instant> {
    error
        .downcast_ref::<crate::exchange::RestThrottle>()
        .map(|limit| limit.0)
}

fn reconnect_at(error: Option<&anyhow::Error>, backoff: &mut u64) -> Instant {
    if let Some(until) = error.and_then(throttle_deadline) {
        return until;
    }
    let delay = Duration::from_secs(*backoff) + Duration::from_millis(rand::random_range(0..500));
    *backoff = (*backoff * 2).min(60);
    Instant::now() + delay
}

#[derive(Default)]
struct Cache {
    trim: super::policy::Trim,
    pending_usage: Option<PendingBytes>,
    manifest_version: Option<u128>,
    candles: Option<Box<CandleIndex>>,
    candle_start: Option<u64>,
    integrity: integrity::Status,
    sweep: integrity::Sweep,
    storage: Activity,
    write_sample: Option<(Instant, u64)>,
    current_rows: u64,
    current_bytes: u64,
    current_gaps: u64,
    bytes: u64,
    gaps: u64,
    // Pin a complete revision for readers in constant time. A concurrent
    // rotation copies only the handles, never the snapshot payloads.
    snapshots: Arc<Vec<Snapshot>>,
    recovered: u64,
    active_gaps: Option<(u64, Vec<(u64, u64)>)>,
    active_checks: Option<(u64, Arc<Vec<Interruption>>)>,
    replays: reconcile::Replays,
    pending_checks: usize,
    reconciliation: Option<Reconciliation>,
}

impl Cache {
    fn usage(&self) -> (u64, Accounting) {
        self.pending_usage.map_or_else(
            || {
                (
                    self.bytes.saturating_add(self.current_bytes),
                    Accounting::Manifest,
                )
            },
            |usage| (usage.0, usage.1),
        )
    }

    fn defer(&mut self, error: &anyhow::Error) {
        let mut usage = error
            .downcast_ref::<PendingBytes>()
            .copied()
            .unwrap_or(PendingBytes(0, Accounting::Incomplete));
        if usage.1 == Accounting::Incomplete {
            // An unreadable directory does not prove bytes were reclaimed.
            usage.0 = usage.0.max(self.usage().0);
        }
        self.pending_usage = Some(usage);
    }

    // During suspension the writer can seal, expire or quarantine the
    // saved tail. Only an open journal still owns the saved ID.
    fn resume_cursor(&self, saved: u64) -> Option<u64> {
        if self.current_rows != 0 {
            Some(saved)
        } else {
            self.snapshots.last().and_then(|s| s.last_id.number())
        }
    }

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
        match (self.active_checks.as_mut(), checks) {
            (Some((old, saved)), Some((start, gaps)))
                if *old == start && saved.len() <= gaps.len() =>
            {
                // The open journal only appends interruptions. A close,
                // clear or new writer replaces its complete check list.
                let extra = &gaps[saved.len()..];
                if !extra.is_empty() {
                    Arc::make_mut(saved).extend_from_slice(extra);
                }
            }
            _ => self.active_checks = checks.map(|(start, gaps)| (start, Arc::new(gaps.to_vec()))),
        }
        let list = store.snapshots();
        if self.integrity.quarantined_windows != store.integrity.quarantined_windows {
            // Quarantine can remove an arbitrary window, including the newest.
            self.snapshots = Arc::new(list.to_vec());
            self.totals();
        } else if self.snapshots.len() != list.len()
            || self.snapshots.last().map(|s| s.start_ms) != list.last().map(|s| s.start_ms)
        {
            self.rotate(list);
        }
        self.trim.settled(self.usage().0);
        self.replays.retire(list, store.current_start_ms());
        if store.active_candles().is_none() && list.is_empty() {
            self.candles = None;
        }
        self.candle_start = store.candle_start;
        if let Some(index) = store.active_candles() {
            CandleIndex::merge(&mut self.candles, index);
        }
        self.integrity = store.integrity;
    }

    // Normal rotations change only the oldest and newest entries. Do not
    // rescan thousands of retained windows while holding the manifest lock.
    fn rotate(&mut self, list: &[Snapshot]) {
        let expired = list.first().map_or(self.snapshots.len(), |first| {
            self.snapshots
                .partition_point(|s| s.start_ms < first.start_ms)
        });
        // A merged candle bitmap, a removed maximum or a saturated sum
        // cannot be updated by subtraction. Rebuild those uncommon cases.
        let mut rebuild = expired != 0
            && (self.candles.is_some()
                || [self.bytes, self.gaps, self.recovered].contains(&u64::MAX));
        let snapshots = Arc::make_mut(&mut self.snapshots);
        for s in snapshots.drain(..expired) {
            rebuild |= s.reconciliation.is_some() && s.reconciliation == self.reconciliation;
            if rebuild {
                continue;
            }
            self.bytes -= s.bytes;
            self.gaps -= s.gaps;
            self.recovered -= s.recovered;
            self.pending_checks -= s.interruptions.len();
        }
        let retained = snapshots.len();
        snapshots.extend_from_slice(&list[retained..]);
        if rebuild {
            self.totals();
        } else {
            self.add_totals(retained);
        }
    }

    fn totals(&mut self) {
        self.candles = None;
        self.bytes = 0;
        self.gaps = 0;
        self.recovered = 0;
        self.pending_checks = 0;
        self.reconciliation = None;
        self.add_totals(0);
    }

    // One repaired trade window leaves the rest of the manifest unchanged.
    // A saturated sum or a removed maximum is the only reason to rescan.
    fn revise(&mut self, index: usize, new: &Snapshot) {
        let old = std::mem::replace(&mut Arc::make_mut(&mut self.snapshots)[index], new.clone());
        debug_assert_eq!(old.start_ms, new.start_ms);
        debug_assert!(old.candle_index.is_none() && new.candle_index.is_none());
        self.sweep.changed(new.start_ms);
        self.manifest_version = None;
        if [self.bytes, self.gaps, self.recovered].contains(&u64::MAX)
            || (old.reconciliation == self.reconciliation
                && new.reconciliation < old.reconciliation)
        {
            self.totals();
            return;
        }
        self.bytes = (self.bytes - old.bytes).saturating_add(new.bytes);
        self.gaps = (self.gaps - old.gaps).saturating_add(new.gaps);
        self.recovered = (self.recovered - old.recovered).saturating_add(new.recovered);
        self.pending_checks =
            self.pending_checks - old.interruptions.len() + new.interruptions.len();
        self.reconciliation = self.reconciliation.max(new.reconciliation);
    }

    fn add_totals(&mut self, start: usize) {
        self.manifest_version = None;
        for s in &self.snapshots[start..] {
            if let Some(index) = &s.candle_index {
                CandleIndex::merge(&mut self.candles, index);
            }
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

struct Upstream {
    pending: Box<dyn Fn() -> bool + Send + Sync>,
    // Only paired ticker subscriptions share a single data source.
    // Other multiplexed sockets can carry unrelated active pairs.
    ticker: Option<CancellationToken>,
}

struct Stats {
    verification: crate::watchdog::Progress,
    fence: rotation::Fence,
    upstream: Mutex<Option<Upstream>>,
    live: live::Hub,
    admitted: live::Hub,
    sync: book::SyncStats,
    latency: Latency,
    latency_epoch: u128,
    timing: admission::Timing,
    backlog: backlog::Backlog,
    age: Latency,
    quality: Quality,
    recovery: Mutex<recovery::Status>,
    wake: Notify,
    last_received: AtomicU64,
    last_trade_id: AtomicU64,
    retries: AtomicU64,
    watchdog_reconnects: AtomicU64,
    late: AtomicU64,
    health: Mutex<Health>,
    cache: Mutex<Cache>,
}
impl Stats {
    fn disk_priority(&self, incoming_row: bool) -> Priority<'_> {
        if self.live.has_readers() {
            Priority::Written
        } else if incoming_row || self.admitted.has_readers() {
            Priority::Recording
        } else {
            Priority::Timer(&self.backlog)
        }
    }

    fn new(store: &Store) -> Self {
        let mut cache = Cache::default();
        cache.update(store, 0);
        Self::with_cache(cache)
    }
    fn with_cache(cache: Cache) -> Self {
        Self {
            verification: Default::default(),
            fence: rotation::Fence::default(),
            upstream: Mutex::default(),
            live: live::Hub::default(),
            admitted: live::Hub::default(),
            sync: book::SyncStats::default(),
            latency: Latency::default(),
            latency_epoch: rand::random(),
            timing: admission::Timing::default(),
            backlog: backlog::Backlog::default(),
            age: Latency::default(),
            quality: Quality::default(),
            recovery: Mutex::default(),
            wake: Notify::new(),
            last_received: AtomicU64::new(0),
            last_trade_id: AtomicU64::new(0),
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

// Almost every message is a market row. Boxing the largest variant adds
// an allocation to every tick and saves memory only for rare control calls.
#[allow(clippy::large_enum_variant)]
enum Command {
    Integrity(integrity::Report),
    Row(
        Record,
        Option<admission::Arrival>,
        tokio::sync::OwnedSemaphorePermit,
        Option<axum::body::Bytes>,
    ),
    Tick(u64, Instant),
    Flush(u64, Instant),
    Interrupted,
    Replay(Vec<Trade>, usize, tokio::sync::OwnedSemaphorePermit),
    CandleBarrier {
        started: u64,
        now: u64,
        done: oneshot::Sender<Result<()>>,
    },
    OpenWindow(oneshot::Sender<Result<Option<OpenWindow>>>),
    NumericStages(oneshot::Sender<crate::storage::staged::Index>),
    LoadNumeric(u64, oneshot::Sender<Result<crate::storage::staged::Load>>),
    StageNumeric(
        crate::storage::staged::Encoded,
        crate::metrics::HistoryWrite,
        oneshot::Sender<Result<()>>,
    ),
    Stage {
        start: u64,
        gap: Interruption,
        claim: crate::metrics::HistoryWrite,
        bytes: Vec<u8>,
        reply: oneshot::Sender<Result<()>>,
    },
    CaptureLater {
        start: u64,
        watch: crate::storage::reconcile::Watch,
        reply: oneshot::Sender<Result<Option<crate::storage::reconcile::Later>>>,
    },
    Repair(
        Box<crate::storage::repair::Prepared>,
        oneshot::Sender<Result<bool>>,
    ),
    MutationFence(oneshot::Sender<()>),
    Control(Control, oneshot::Sender<()>),
}

#[cfg(test)]
impl Command {
    fn recorded(row: Record) -> Self {
        let permit = Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap();
        let received = Instant::now();
        Self::Row(
            row,
            Some(admission::Arrival {
                received,
                queued: received,
            }),
            permit,
            None,
        )
    }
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
    input_stage: Option<admission::InputStage>,
    budget: super::writers::Budget,
    tx: mpsc::Sender<Command>,
    stats: Arc<Stats>,
    total: Arc<Latency>,
    cursor: Option<u64>,
    policy: IdPolicy,
    feed: Feed,
    interval_ms: u64,
    candle_interval: Option<String>,
    depth: Option<u16>,
    book: Option<book::Book>,
    started: u64,
}

impl Sink {
    pub(crate) fn protect_decode(&self) -> impl Drop + Send + '_ {
        self.stats.fence.enter()
    }
    pub(crate) fn candle_revision(&self) -> u64 {
        // A close can be queued but rejected by the writer after clock
        // rollback. Rebuild the producer's deduper after either event.
        self.stats
            .cache
            .lock()
            .unwrap()
            .integrity
            .quarantined_windows
            .wrapping_add(self.stats.late.load(Relaxed))
    }

    pub(crate) async fn candle_tail(
        &self,
        now: u64,
    ) -> Result<(u64, std::collections::BTreeSet<u64>)> {
        // A withdrawal can race with a page already sent to the writer.
        // Wait for earlier closes to enter the index before replacing the
        // producer's deduplication set or correcting an empty cache's clock.
        let (done, applied) = oneshot::channel();
        self.tx
            .send(Command::CandleBarrier {
                started: self.started,
                now,
                done,
            })
            .await
            .context("Writer unavailable")?;
        applied.await.context("Candle index unavailable")??;
        let cache = self.stats.cache.lock().unwrap();
        let start = cache.candle_start.context("Candle start unavailable")?;
        Ok(match &cache.candles {
            Some(idx) => {
                let (first, closed) = idx.tail(now);
                (first.min(start), closed)
            }
            None => (start, Default::default()),
        })
    }

    pub fn started_ms(&self) -> u64 {
        self.started
    }
    pub(crate) fn book_price(&self, bid: bool, index: usize) -> Option<&str> {
        self.book.as_ref()?.book_price(bid, index)
    }

    pub(crate) fn refill_depth(
        &mut self,
        refill: impl FnOnce(&mut super::depth::Depth) -> Result<Option<bool>>,
    ) -> Result<()> {
        if let Some(book) = self.book.as_mut().and_then(book::Book::live_depth) {
            let started = Instant::now();
            let outcome = refill(book);
            if !matches!(outcome, Ok(None)) {
                self.stats.timing.refill.record(started.elapsed());
            }
            if outcome? == Some(true) {
                self.stats.sync.refilled();
            }
        }
        Ok(())
    }

    pub(crate) fn trade_batch(&self, received: Instant, fills: usize) {
        let timing = &self.stats.timing;
        timing.max_batch.fetch_max(fills as u64, Relaxed);
        if fills > 1 {
            timing.multifill.record(received.elapsed());
        }
    }

    pub(crate) fn depth_frame_done(&self, received: Instant) {
        self.stats.timing.depth_busy.record(received.elapsed());
    }

    pub(crate) fn shared_frame(&mut self, received: Instant) {
        let dispatched = Instant::now();
        self.stats
            .timing
            .shared_dispatch
            .record(dispatched.duration_since(received));
        self.input_stage = Some(admission::InputStage::Shared {
            received,
            dispatched,
        });
    }

    pub(crate) fn compressed_frame(&mut self, received: Instant, inflated: Option<Instant>) {
        self.input_stage =
            inflated.map(|inflated| admission::InputStage::Gzip { received, inflated });
    }

    pub fn last_id(&self) -> Option<u64> {
        self.cursor
    }
    /// The initial replay from a venue is history. It must never enter
    /// live timing samples or populate a newly created subscription.
    pub async fn replay(&self, rows: Vec<Trade>) -> Result<()> {
        let _queue = self.stats.fence.enter();
        let slot = self.tx.reserve().await.context("Writer unavailable")?;
        let size = admission::replay_bytes(&rows);
        let permit = self.budget.reserve(size).await;
        slot.send(Command::Replay(rows, size, permit));
        Ok(())
    }

    pub(crate) fn track_upstream(
        &self,
        pending: impl Fn() -> bool + Send + Sync + 'static,
        ticker: Option<CancellationToken>,
    ) {
        *self.stats.upstream.lock().unwrap() = Some(Upstream {
            pending: Box::new(pending),
            ticker,
        });
    }

    pub(crate) fn connecting(&self) {
        self.stats.state("connecting", None);
    }

    pub(crate) fn candle_poll(&self, received_ms: u64) {
        self.stats.quality.candle_poll(received_ms);
    }

    pub fn connected(&self) {
        self.stats.state("live", None);
    }

    pub fn push(
        &mut self,
        trade: Trade,
        received: Instant,
    ) -> impl Future<Output = Result<()>> + '_ {
        self.push_fill(trade, received, None)
    }

    pub(crate) async fn push_fill(
        &mut self,
        trade: Trade,
        received: Instant,
        fill: Option<(usize, usize)>,
    ) -> Result<()> {
        let input = Instant::now();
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
        self.enqueue(Record::Trade(trade), received, input, id, fill)
            .await
    }

    pub async fn l2(
        &mut self,
        snapshot: bool,
        mut row: Observation,
        checksum: Option<i32>,
        received: Instant,
    ) -> Result<()> {
        let input = Instant::now();
        let gap = self.book.as_mut().context("Unexpected L2 data")?.project(
            snapshot,
            &mut row,
            checksum,
            &self.stats.sync,
        )?;
        row.validate_projected_book()?;
        self.enqueue(Record::Observation(row), received, input, None, None)
            .await?;
        self.stats.sync.accepted(gap);
        Ok(())
    }

    pub async fn observe(&mut self, mut row: Observation, received: Instant) -> Result<()> {
        let input = Instant::now();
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
        row.validate_source(self.feed)?;
        if self.feed == Feed::Kline {
            CandleIndex::validate_live(&row, self.candle_interval.as_deref().unwrap_or("1m"))?;
        }
        self.enqueue(Record::Observation(row), received, input, None, None)
            .await
    }

    async fn enqueue(
        &mut self,
        mut row: Record,
        received: Instant,
        input: Instant,
        id: Option<u64>,
        fill: Option<(usize, usize)>,
    ) -> Result<()> {
        use crate::metrics::quality::BookCheck;

        let arrival = row.received_ms();
        let sample = match &mut row {
            Record::Trade(t) => Some((Some(t.trade_ms), t.event_ms, BookCheck::default())),
            // One poll can recover many closed candles. Only a changed current
            // candle measures live admission. Its open time is an index.
            Record::Observation(Observation {
                data: crate::model::MarketData::Kline { closed, .. },
                ..
            }) => (!*closed).then(|| (None, None, BookCheck::default())),
            Record::Observation(o) => {
                // Preserve the original ordering warning. Normal snapshots
                // take only the existing quality scan before publication.
                let book = BookCheck::inspect(&o.data);
                if book.unordered() {
                    o.sort_snapshot()?;
                }
                Some((o.source_ms, o.event_ms, book))
            }
        };
        let _queue = self.stats.fence.enter();
        let prepared = Instant::now();
        let slot = self.tx.reserve().await.context("Writer unavailable")?;
        let mut bytes = self.budget.reserve(admission::row_bytes(&row)).await;
        // No yield between admission and enqueue. The writer can be inside
        // a disk barrier without delaying an opted-in reader.
        let reserved = Instant::now();
        if self.book.is_some() {
            self.stats.sync.enqueued();
        }
        let published = self.stats.admitted.provisional(&row, self.interval_ms);
        if published.is_some() && sample.is_some() {
            self.stats
                .timing
                .receive_to_admitted
                .record(received.elapsed());
        }
        // A slice pins the entire envelope even after replay eviction. Charge
        // it to the FIFO or let the writer encode the original row as usual.
        let encoded = published.and_then(|(data, allocation)| {
            self.budget
                .try_extend(&mut bytes, allocation)
                .then_some(data)
        });
        let queued = Instant::now();
        self.stats.backlog.push(queued, self.tx.max_capacity());
        slot.send(Command::Row(
            row,
            sample
                .is_some()
                .then_some(admission::Arrival { received, queued }),
            bytes,
            encoded,
        ));
        let Some((source_ms, event_ms, book)) = sample else {
            return Ok(());
        };
        let elapsed = received.elapsed();
        self.stats.timing.observe_receive(
            arrival,
            elapsed,
            [received, input, prepared, reserved, queued],
            fill,
            self.input_stage,
        );
        self.stats
            .timing
            .input
            .record(input.saturating_duration_since(received));
        self.stats
            .timing
            .normalize
            .record(prepared.duration_since(input));
        self.stats
            .timing
            .prepare
            .record(prepared.saturating_duration_since(received));
        self.stats
            .timing
            .admission
            .record(reserved.duration_since(prepared));
        self.cursor = id;
        if let Some(id) = id {
            self.stats.last_trade_id.store(id, Relaxed);
        }
        self.stats.latency.record(elapsed);
        self.stats.timing.receive_windows.record(queued, elapsed);
        self.total.record(elapsed);
        self.stats
            .quality
            .record(arrival, source_ms, event_ms, elapsed, book);
        if let Some(age) = source_ms.and_then(|ms| arrival.checked_sub(ms)) {
            self.stats.age.record(Duration::from_millis(age));
        }
        self.stats.last_received.store(arrival, Relaxed);
        Ok(())
    }

    async fn supervise(mut self, adapter: Arc<dyn Exchange>, mut config: Subscription) {
        let stream_id = config.id();
        config.feed = config.wire_feed();
        let mut candles = crate::exchange::kline::Live::default();
        let mut backoff = 1;
        let mut cooldown = tokio::time::Instant::now();
        loop {
            let since = Instant::now();
            let stats = self.stats.clone();
            let feed = self.feed;
            stats.quality.reset();
            self.input_stage = None;
            let upstream = async {
                if feed == Feed::Kline {
                    candles.run(adapter.as_ref(), &config, &mut self).await
                } else {
                    adapter.stream(&config, &mut self).await
                }
            };
            let result = tokio::select! {
                // Drain ready socket data before acting on a watchdog deadline.
                biased;
                result = stats.fence.protect(upstream) => result,
                result = stats.watch_stream(feed, &config, adapter.as_ref(), &mut cooldown) => result,
            };
            *stats.upstream.lock().unwrap() = None;
            if let Some(book) = &mut self.book {
                book.disconnected();
                self.stats
                    .sync
                    .invalidate(result.as_ref().err().and_then(|e| e.downcast_ref()));
            }
            let error = result
                .as_ref()
                .err()
                .map_or_else(|| "Stream ended".into(), |e| format!("{e:#}"));
            self.stats.admitted.interrupted();
            if self.tx.send(Command::Interrupted).await.is_err() {
                return;
            }
            tracing::warn!(stream=%stream_id,%error,"Reconnecting");
            self.stats.state("retrying", Some(error));
            self.stats.retries.fetch_add(1, Relaxed);
            if since.elapsed() > Duration::from_secs(60) {
                backoff = 1;
            }
            let retry_at = reconnect_at(result.as_ref().err(), &mut backoff);
            tokio::time::sleep_until(retry_at.into()).await;
        }
    }
}

#[cfg(test)]
async fn write_loop(store: Store, rx: mpsc::Receiver<Command>, stats: &Arc<Stats>) -> Result<()> {
    write_fifo(store, rx, stats, Disk::shared()).await
}

// Preserve exclusive ownership and ordering for a single stream. The writer
// runtime bounds blocking concurrency across all shared streams. Dedicated
// writers already run on independent OS threads.
async fn disk_work<T: Send + 'static>(
    mut store: Box<Store>,
    disk: &Disk,
    operation: impl FnOnce(&mut Store) -> T + Send + 'static,
) -> Result<(Box<Store>, T)> {
    let run = move || {
        let result = operation(&mut store);
        (store, result)
    };
    disk.run(Priority::Background, run).await
}

async fn sync_writer(store: Box<Store>, disk: &Disk) -> Result<Box<Store>> {
    let (store, result) = disk_work(store, disk, Store::shutdown).await?;
    result?;
    Ok(store)
}

// A shared writer yields its executor during slow disk barriers. Its own
// FIFO stays ordered, including the seal event before the next window.
// The dedicated setting already isolates each stream on an OS thread.
async fn write_fifo(
    store: Store,
    mut rx: mpsc::Receiver<Command>,
    stats: &Arc<Stats>,
    disk: Disk,
) -> Result<()> {
    let pooled = matches!(disk, Disk::Shared { .. });
    let mut store = Box::new(store);
    let mut oldest: Option<Instant> = None;
    let committed = |pending: &mut Option<Instant>| {
        if let Some(first) = pending.take() {
            stats.timing.oldest_to_sync.record(first.elapsed());
        }
    };
    let publish =
        |store: &Store, delta, receipt: Option<Instant>, book: Option<&book::Publication<'_>>| {
            if stats.live.written(store, delta, book)
                && let Some(received) = receipt
            {
                stats.timing.receive_to_live.record(received.elapsed());
            }
        };
    let mut peak = 0;
    // recv participates in Tokio's cooperative scheduling budget. Only
    // this task owns the Store, so an executor handoff cannot reorder rows.
    while let Some(message) = rx.recv().await {
        // Keep the L2 replay fence through publication, including disk
        // barriers and both the ordinary and rotation paths below.
        let book_write = matches!(
            &message,
            Command::Row(
                Record::Observation(Observation {
                    data: crate::model::MarketData::OrderBookL2 { .. },
                    ..
                }),
                ..
            )
        )
        .then(|| stats.sync.writing());
        let mut ack = None;
        let mut tick = None;
        let old_len = store.snapshots().len();
        let old_last = store.snapshots().last().map(|s| s.start_ms);
        let mut accepted = false;
        let mut receipt = None;
        let mut delta = false;
        let mut new_gap = false;
        let mut cleared = false;
        let mut resumed = false;
        let old_count = store.active_checks().map_or(0, |(_, gaps)| gaps.len());
        match message {
            Command::Row(mut row, sample, _bytes, encoded) => {
                let awaiting_resume = store.awaiting_resume();
                let started = Instant::now();
                stats.backlog.pop(started, rx.max_capacity());
                peak = peak.max((rx.len() + 1).min(rx.max_capacity()));
                let previous_gaps = store.current_gaps();
                delta = row.is_book_delta();
                let rotate = store.rotation_due(row.received_ms());
                let checkpoint = !rotate && store.index_barrier_due();
                // A timer can seal before the next record. Creating current/
                // and its journal is filesystem work even without rotation.
                // A late record can also require a durable marker.
                let writes_batch = store.prepare_append(&row, encoded.as_deref())?;
                let barrier = rotate
                    || writes_batch
                    || checkpoint
                    || store.current_start_ms().is_none()
                    || store.is_late(&row);
                if pooled && barrier {
                    (store, accepted, row) = disk
                        .barrier(
                            stats.disk_priority(true),
                            rotate.then_some(crate::metrics::barrier::Trigger::Row),
                            &stats.timing.disk,
                            move || -> Result<_> {
                                // Reserve room before appending so a nearly full ATJ3
                                // index costs one handoff, not one per small row.
                                // Rotation already syncs the outgoing window.
                                if checkpoint {
                                    store.shutdown()?;
                                }
                                let accepted = store.append_prepared(&row)?;
                                Ok((store, accepted, row))
                            },
                        )
                        .await?;
                } else {
                    // Dedicated writers need the same sync boundary. Otherwise
                    // a full index can commit the previous batch inside append
                    // while the first row of the new batch is still pending.
                    if checkpoint {
                        store.shutdown()?;
                    }
                    accepted = store.append_prepared(&row)?;
                }
                if let Some(sample) = sample {
                    let finished = Instant::now();
                    stats
                        .timing
                        .queue
                        .record(started.saturating_duration_since(sample.queued));
                    // Include scheduling and filesystem waits in the barrier
                    // measurement without distorting ordinary append latency.
                    let stage = if barrier {
                        &stats.timing.barrier_append
                    } else {
                        &stats.timing.append
                    };
                    stage.record(finished.duration_since(started));
                    if accepted {
                        stats
                            .timing
                            .receive_to_append
                            .record(finished.saturating_duration_since(sample.received));
                        receipt = Some(sample.received);
                    }
                }
                if checkpoint || old_len != store.snapshots().len() {
                    committed(&mut oldest);
                }
                if oldest.is_none() {
                    oldest = receipt;
                }
                if oldest.is_some() && store.journal_clean() {
                    committed(&mut oldest);
                }
                new_gap = store.current_gaps() > previous_gaps;
                if !accepted && book_write.is_some() {
                    // A missing written delta invalidates its replay chain.
                    stats.live.interrupted();
                    stats.sync.request_checkpoint.store(true, Relaxed);
                }
                if !accepted && store.is_late(&row) {
                    stats.late.fetch_add(1, Relaxed);
                    if let Some(window) = store.late_window(&row) {
                        let start = window.start_ms;
                        let mut cache = stats.cache.lock().unwrap();
                        if let Ok(i) = cache.snapshots.binary_search_by_key(&start, |s| s.start_ms)
                            && !cache.snapshots[i].partial
                        {
                            Arc::make_mut(&mut cache.snapshots)[i].clone_from(window);
                            cache.sweep.changed(start);
                            cache.manifest_version = None;
                            drop(cache);
                            stats.live.snapshot(start, true);
                            stats.admitted.snapshot(start, true);
                        }
                    }
                }
                resumed = awaiting_resume && accepted;
                if !new_gap
                    && !resumed
                    // The first accepted row changes the deletion guard.
                    // Publish it to the control plane before written readers.
                    && (!accepted || store.current_rows() != 1)
                    // A final must be visible to coverage as soon as it is
                    // visible to written readers, even within the same file.
                    && !matches!(&row, Record::Observation(Observation {
                        data: crate::model::MarketData::Kline { closed: true, .. }, ..
                    }))
                    && old_len == store.snapshots().len()
                    && old_count == store.active_checks().map_or(0, |(_, gaps)| gaps.len())
                {
                    if accepted {
                        publish(&store, delta, receipt, book_write.as_ref());
                    }
                    continue;
                }
            }
            Command::Tick(now, sent) | Command::Flush(now, sent) => {
                tick = Some(sent);
                let rotate = matches!(message, Command::Tick(..));
                let plan = store.maintenance(now, rotate);
                // Evaluate once per maintenance tick, never on the row path.
                // Read the same revision as status, before maintenance can
                // seal or expire windows and change the archived byte count.
                let trim = if store.snapshots().len() > 1 {
                    let mut cache = stats.cache.lock().unwrap();
                    let used = cache.usage().0;
                    cache.trim.due(used)
                } else {
                    0
                };
                if pooled && (plan.blocking || trim > 0) {
                    store = disk
                        .barrier(
                            stats.disk_priority(false),
                            (rotate && store.rotation_due(now))
                                .then_some(crate::metrics::barrier::Trigger::Timer),
                            &stats.timing.disk,
                            move || -> Result<_> {
                                store.trim_archive(trim)?;
                                store.maintain(plan)?;
                                Ok(store)
                            },
                        )
                        .await?;
                } else {
                    store.trim_archive(trim)?;
                    store.maintain(plan)?;
                }
            }
            Command::Integrity(report) => {
                if report.verified() {
                    // Recheck the revision in FIFO order. A clean result
                    // touches only counters, even when its target is stale.
                    let withdrawn = store.checked(report);
                    debug_assert!(withdrawn.is_none());
                    stats.cache.lock().unwrap().integrity = store.integrity;
                    continue;
                }
                let withdrawn;
                (store, withdrawn) =
                    disk_work(store, &disk, move |store| store.checked(report)).await?;
                stats.cache.lock().unwrap().update(&store, peak);
                if let Some(start) = withdrawn {
                    stats.live.withdrawn(start);
                    stats.admitted.withdrawn(start);
                    // A retired recovery job can be asleep without a timer.
                    // Let it release staged rows and clear obsolete status.
                    stats.wake.notify_one();
                }
                continue;
            }
            Command::CaptureLater {
                start,
                watch,
                reply,
            } => {
                if !reply.is_closed() {
                    // A journal copy that suppresses a REST insertion must
                    // survive a crash immediately after publishing the repair.
                    let sync = store.overlaps_active(&watch) && !store.journal_clean();
                    let result;
                    (store, result) = disk_work(store, &disk, move |store| -> Result<_> {
                        if sync {
                            store.shutdown()?;
                        }
                        Ok(store.capture_later(start, watch))
                    })
                    .await?;
                    let result = result?;
                    if sync {
                        committed(&mut oldest);
                    }
                    let _ = reply.send(result);
                }
                continue;
            }
            Command::Repair(prepared, reply) => {
                let start = prepared.snapshot.start_ms;
                let result;
                (store, result) =
                    disk_work(store, &disk, move |store| store.publish_repair(*prepared)).await?;
                let result = result.and_then(|revision| {
                    let Some((i, published)) = revision else {
                        return Ok(false);
                    };
                    // The integrity sweep and readers must use the visible
                    // sidecar even if its final directory sync failed.
                    stats.cache.lock().unwrap().revise(i, &store.snapshots()[i]);
                    stats.live.snapshot(start, true);
                    stats.admitted.snapshot(start, true);
                    published.confirm()?;
                    Ok(true)
                });
                let _ = reply.send(result);
                continue;
            }
            Command::CandleBarrier { started, now, done } => {
                let update = match store.prepare_candle_clock(started, now) {
                    Ok(update) => update,
                    Err(error) => {
                        // Let the producer retry after clock synchronization.
                        // Keep the writer and all retained records available.
                        let _ = done.send(Err(error));
                        continue;
                    }
                };
                if let Some(started) = update {
                    let result;
                    (store, result) =
                        disk_work(store, &disk, move |store| store.track_candles(started)).await?;
                    result?;
                }
                stats.cache.lock().unwrap().update(&store, peak);
                let _ = done.send(Ok(()));
                continue;
            }
            Command::OpenWindow(reply) => {
                if !reply.is_closed() {
                    let result;
                    (store, result) = disk_work(store, &disk, |store| store.open_window()).await?;
                    let _ = reply.send(result);
                }
                continue;
            }
            Command::NumericStages(reply) => {
                let _ = reply.send(store.numeric_stage_index());
                continue;
            }
            Command::LoadNumeric(start, reply) => {
                if !reply.is_closed() {
                    let result;
                    (store, result) =
                        disk_work(store, &disk, move |store| store.load_numeric_stage(start))
                            .await?;
                    let _ = reply.send(result);
                }
                continue;
            }
            Command::StageNumeric(batch, claim, reply) => {
                // The observed trade proving the gap may still be buffered.
                // Make it durable before committing its recovery sidecar.
                let sync = store.current_start_ms() == Some(batch.start_ms);
                let result;
                (store, result) = disk_work(store, &disk, move |store| -> Result<_> {
                    if sync {
                        store.shutdown()?;
                    }
                    let _claim = claim;
                    Ok(store.stage_numeric(batch))
                })
                .await?;
                let staged = result?;
                if sync {
                    committed(&mut oldest);
                }
                let _ = reply.send(staged);
                continue;
            }
            Command::Stage {
                start,
                gap,
                claim,
                bytes,
                reply,
            } => {
                let result;
                (store, result) = disk_work(store, &disk, move |store| {
                    let _claim = claim;
                    store.stage_history(start, &gap, &bytes)
                })
                .await?;
                let _ = reply.send(result);
                continue;
            }
            Command::Replay(rows, size, _bytes) => {
                if store.awaiting_resume() {
                    stats.cache.lock().unwrap().replays.offer(rows, size);
                }
                continue;
            }
            Command::Interrupted => {
                stats.cache.lock().unwrap().replays.interrupt();
                store.interrupt();
                stats.live.interrupted();
                continue;
            }
            Command::MutationFence(ready) => {
                // Every preceding mutation of the manifest or open flag
                // is now visible. No disk flush or producer stop is needed.
                let _ = ready.send(());
                continue;
            }
            Command::Control(action, done) => {
                match &action {
                    // A disk suspension cancels the recovery task. Keep packets
                    // already paired with gaps until staging succeeds on resume.
                    Control::Suspend(_) => stats.cache.lock().unwrap().replays.interrupt(),
                    Control::Clear | Control::Pause => stats.cache.lock().unwrap().replays.clear(),
                    Control::Configure(_) => (),
                }
                match action {
                    Control::Clear => {
                        // Keep all retirements on one blocking worker. Publish
                        // progress between batches for the storage watchdog.
                        let info = stats.clone();
                        let result;
                        (store, result) = disk_work(store, &disk, move |store| {
                            store.clear_windows(|| {
                                info.health.lock().unwrap().heartbeat = Instant::now();
                            })?;
                            store.clear(now_ms())
                        })
                        .await?;
                        result?;
                        oldest = None;
                        cleared = true;
                    }
                    Control::Pause => {
                        stats.live.interrupted();
                        stats.admitted.interrupted();
                        store.mark_partial();
                        store = sync_writer(store, &disk).await?;
                    }
                    Control::Suspend(cursor) => {
                        stats.live.interrupted();
                        stats.admitted.interrupted();
                        store.interrupt();
                        store = sync_writer(store, &disk).await?;
                        let _ = cursor.send(store.last_id());
                    }
                    Control::Configure(config) => {
                        let info = stats.clone();
                        let result;
                        (store, result) = disk_work(store, &disk, move |store| {
                            store.configure(&config, now_ms(), || {
                                info.health.lock().unwrap().heartbeat = Instant::now();
                            })
                        })
                        .await?;
                        result?;
                    }
                }
                ack = Some(done);
            }
        }
        if oldest.is_some() && store.journal_clean() {
            committed(&mut oldest);
        }
        {
            // Make the gap and its replay visible in the same revision.
            let mut cache = stats.cache.lock().unwrap();
            cache.update(&store, peak);
            if cleared {
                cache.sweep = integrity::Sweep::default();
            } else if let Some(last) = store.snapshots().last()
                && Some(last.start_ms) != old_last
            {
                cache.sweep.changed(last.start_ms);
            }
            if resumed && let Some((start, checks)) = store.active_checks() {
                cache.replays.attach(start, checks.last().unwrap());
            }
        }
        if cleared {
            *stats.recovery.lock().unwrap() = recovery::Status::default();
            // A clear invalidates even an empty manifest and its cursor.
            stats.cache.lock().unwrap().manifest_version = None;
            stats.live.clear();
            stats.admitted.clear();
        }
        // Notify after the manifest is visible. A boundary-crossing row
        // follows the seal notification for the preceding window.
        if let Some(last) = store.snapshots().last()
            && Some(last.start_ms) != old_last
        {
            if let Some(duration) = store.last_seal_duration() {
                stats.timing.seal.record(duration);
            }
            stats.live.snapshot(last.start_ms, false);
            stats.admitted.snapshot(last.start_ms, false);
        }
        if accepted {
            publish(&store, delta, receipt, book_write.as_ref());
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
    sync_writer(store, &disk).await?;
    committed(&mut oldest);
    Ok(())
}

// Sweep retained archives while giving new revisions a turn between checks.
// Idle streams poll infrequently. The shared read budget limits active work.
async fn verify_windows(dir: PathBuf, stats: Arc<Stats>, tx: mpsc::Sender<Command>) {
    const IDLE: Duration = Duration::from_secs(5);
    const ACTIVE: Duration = Duration::from_millis(250);
    let mut delay = IDLE;
    let mut deferred = 0;
    while !tx.is_closed() {
        sleep(delay).await;
        delay = IDLE;
        stats.verification.mark();
        // Postpone a new disk scan when the writer is falling behind. Keep
        // checking at least once per minute even under sustained activity.
        if deferred < 11 {
            let capacity = tx.max_capacity();
            let busy = stats.health.try_lock().map_or(true, |h| {
                super::history::writer_level(
                    capacity - tx.capacity(),
                    capacity,
                    h.tick_delay,
                    h.heartbeat.elapsed(),
                ) > 0
            });
            if busy {
                deferred += 1;
                continue;
            }
        }
        deferred = 0;
        let next = {
            let mut cache = stats.cache.lock().unwrap();
            let Cache {
                sweep,
                snapshots,
                integrity,
                ..
            } = &mut *cache;
            sweep.next(snapshots, *integrity, Instant::now())
        };
        if let Some(target) = next {
            delay = ACTIVE;
            if tx
                .send(Command::Integrity(
                    target
                        .check_with_progress(&dir, || stats.verification.mark())
                        .await,
                ))
                .await
                .is_err()
            {
                break;
            }
        }
    }
}

struct WriterTasks {
    clock: JoinHandle<()>,
    verifier: JoinHandle<()>,
    result: oneshot::Receiver<Result<()>>,
}

pub(super) enum OpenMode {
    // A saved stream stays visible and fenced while its storage is unavailable.
    Startup,
    // Keep the existing worker's last accounting on incomplete retry scans.
    Retry(crate::watchdog::Progress),
    // Reject new subscriptions when the files cannot be opened.
    Strict,
}

pub(super) struct Worker {
    budget: super::writers::Budget,
    pub(super) clearing: bool,
    pub(super) reconfiguring: bool,
    admission: super::history::Admission,
    allocation: tokio::sync::watch::Receiver<super::allocation::Sample>,
    pub config: Subscription,
    pub enabled: bool,
    pub(super) cache_policy: super::CachePolicy,
    pub(super) budget_pressure: Option<&'static str>,
    polling: bool,
    recovery_mode: &'static str,
    tx: mpsc::Sender<Command>,
    tasks: Option<WriterTasks>,
    source: Option<JoinHandle<()>>,
    recovery: Option<JoinHandle<()>>,
    dir: PathBuf,
    stats: Arc<Stats>,
    restored_id: Option<u64>,
}

impl Worker {
    pub(super) fn set_policy(&mut self, policy: super::CachePolicy, enabled: bool) {
        self.cache_policy = policy;
        let mut cache = self.stats.cache.lock().unwrap();
        self.budget_pressure =
            (enabled && policy.capped(cache.usage().0, false)).then_some("stream_limit");
        cache.trim = super::policy::Trim::new(policy, enabled);
        if self.budget_pressure.is_some() {
            cache.trim.request();
        }
    }

    pub(super) fn writer_closed(&self) -> bool {
        self.tx.is_closed()
    }

    pub(super) fn restore_pending(&self) -> bool {
        self.tasks.is_none()
    }

    pub(super) fn restore_failed(&self, error: &anyhow::Error) {
        debug_assert!(self.restore_pending());
        self.stats.cache.lock().unwrap().defer(error);
        let mut health = self.stats.health.lock().unwrap();
        let suspended = crate::storage::replay::waiting_for_space(error);
        health.state = if !self.enabled {
            "paused"
        } else if suspended {
            "suspended"
        } else {
            "failed"
        };
        health.error = Some(if suspended {
            format!("Waiting for journal recovery: {error:#}")
        } else {
            format!("Stream storage unavailable. Retrying: {error:#}")
        });
    }

    pub(super) fn waiting_to_start(&self) -> bool {
        self.enabled
            && !self.clearing
            && !self.reconfiguring
            && !self.restore_pending()
            && !self.tx.is_closed()
            && self.source.is_none()
    }

    // An unopened source has no producers to drain. Apply the latest saved
    // intent atomically when installing a worker after startup or replay.
    pub(super) fn restore_intent(&mut self, enabled: bool) {
        debug_assert!(self.source.is_none() && self.recovery.is_none());
        self.enabled = enabled;
        if !enabled {
            // A manual pause discards the REST cursor but keeps storage errors.
            self.restored_id = None;
            self.stats.health.lock().unwrap().state = "paused";
        } else if !self.restore_pending() {
            self.await_pressure_check();
        }
    }

    pub(super) fn await_pressure_check(&mut self) {
        self.enabled = true;
        self.stats.state("suspended", None);
    }

    pub(super) fn open_window(
        &self,
    ) -> Result<oneshot::Receiver<Result<Option<OpenWindow>>>, super::Error> {
        if !OpenWindow::supports(self.config.feed) {
            return Err(super::Error::Invalid(
                "Open windows are available for trades and Kline only".into(),
            ));
        }
        let (tx, rx) = oneshot::channel();
        self.tx
            .try_send(Command::OpenWindow(tx))
            .map_err(|_| super::Error::Conflict("Writer busy or unavailable"))?;
        Ok(rx)
    }

    pub(super) fn history_pressure(&mut self, now: Instant) -> u8 {
        // A failed writer cannot drain a queue or send heartbeats. Pausing
        // unrelated exports indefinitely would not restore its health.
        if self.tx.is_closed()
            || self
                .tasks
                .as_ref()
                .is_none_or(|tasks| tasks.clock.is_finished())
        {
            return 2;
        }
        let local = self.admission.sample(now, &self.stats.latency);
        let capacity = self.tx.max_capacity();
        let Some(recent) = self.stats.backlog.try_report(now) else {
            return local.max(2);
        };
        let writer = self.stats.health.try_lock().map_or(2, |health| {
            super::history::writer_level(
                (capacity - self.tx.capacity()).max(recent.recent_peak_rows),
                capacity,
                health
                    .tick_delay
                    .max(Duration::from_millis(recent.recent_max_wait_ms)),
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
        min_free_bytes: u64,
        restore_ms: u64,
        mode: OpenMode,
    ) -> Result<Self> {
        let policy = config.feed.policy(adapter);
        let polling =
            config.feed == Feed::Kline || adapter.polls(config.market, config.wire_feed());
        let history_mode = adapter.history_mode(config.market, config.feed);
        let recovery_mode = match history_mode {
            HistoryMode::None if policy == IdPolicy::Sequential => "sequential",
            HistoryMode::None => "none",
            HistoryMode::Paged => "paged",
            HistoryMode::Recent => "recent",
        };
        let cfg = config.clone();
        let store_dir = dir.clone();
        let progress = match &mode {
            OpenMode::Retry(progress) => Some(progress.clone()),
            _ => None,
        };
        let store = tokio::task::spawn_blocking(move || {
            let _observer = progress.map(|pulse| pulse.observe());
            Store::open_with_history(
                &store_dir,
                &cfg,
                restore_ms,
                policy,
                history_mode != HistoryMode::None,
                min_free_bytes,
            )
            .map_err(|error| {
                if error.is::<PendingBytes>() {
                    error
                } else {
                    error.context(PendingBytes::estimate(&store_dir))
                }
            })
        })
        .await?;
        let (store, stats) = match store {
            Ok(store) => {
                let stats = Stats::new(&store);
                (Some(store), stats)
            }
            Err(error) if matches!(mode, OpenMode::Retry(_)) => return Err(error),
            Err(error) if crate::storage::replay::waiting_for_space(&error) => {
                let mut cache = Cache::default();
                cache.defer(&error);
                let stats = Stats::with_cache(cache);
                stats.state(
                    "suspended",
                    Some(format!("Waiting for journal recovery: {error:#}")),
                );
                tracing::warn!(stream=%config.id(), error=%format_args!("{error:#}"), "Deferring journal recovery");
                (None, stats)
            }
            Err(error) if matches!(mode, OpenMode::Startup) => {
                // Configuration and adapter limits were checked by the engine.
                // Never install an empty store over unreadable persisted data.
                // With no receiver the channel closes and the retry task owns
                // recovery, just as it does after an individual writer exits.
                let mut cache = Cache::default();
                cache.defer(&error);
                let stats = Stats::with_cache(cache);
                stats.state(
                    "failed",
                    Some(format!("Stream storage unavailable. Retrying: {error:#}")),
                );
                tracing::error!(stream=%config.id(), error=%format_args!("{error:#}"), "Deferring stream storage recovery");
                (None, stats)
            }
            Err(error) => return Err(error),
        };
        let restored_id = store.as_ref().and_then(Store::last_id);
        let replay = writers.replay.for_stream(&config.id());
        let stats = Arc::new(Stats {
            live: live::Hub::with_profile(replay.clone()),
            admitted: live::Hub::with_profile(replay),
            ..stats
        });
        // Bound backpressure memory for streams carrying hundreds of levels.
        let capacity = match config.depth.unwrap_or(1) {
            100.. => 32,
            20.. => 128,
            _ => CAPACITY,
        };
        let (tx, rx) = mpsc::channel(capacity);
        let tasks = if let Some(store) = store {
            Some(Self::spawn_writer(
                writers,
                config.id(),
                dir.clone(),
                store,
                &stats,
                &tx,
                rx,
            )?)
        } else {
            None
        };
        Ok(Self {
            clearing: false,
            reconfiguring: false,
            budget: writers.budget.clone(),
            admission: super::history::Admission::default(),
            allocation: super::allocation::monitor(dir.clone(), {
                let weak = Arc::downgrade(&stats);
                move || {
                    weak.upgrade()
                        .map(|stats| stats.cache.lock().unwrap().snapshots.clone())
                        .unwrap_or_default()
                }
            }),
            config,
            enabled: false,
            cache_policy: Default::default(),
            budget_pressure: None,
            polling,
            recovery_mode,
            tx,
            tasks,
            source: None,
            recovery: None,
            dir,
            stats,
            restored_id,
        })
    }

    fn spawn_writer(
        writers: &super::Writers,
        stream_id: String,
        dir: PathBuf,
        store: Store,
        stats: &Arc<Stats>,
        tx: &mpsc::Sender<Command>,
        rx: mpsc::Receiver<Command>,
    ) -> Result<WriterTasks> {
        let (done, result) = oneshot::channel();
        let info = stats.clone();
        let disk = writers.disk.clone();
        let schedule = rotation::Timer::new(&stream_id);
        writers.spawn(format!("writer-{stream_id}"), async move {
            let result = write_fifo(store, rx, &info, disk).await;
            info.live.close();
            info.admitted.close();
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
                sleep(schedule.delay(now_ms())).await;
                producer.live.expire_idle();
                producer.admitted.expire_idle();
                // Sample the cutoff before observing the producer. Frames
                // starting after this check belong beyond that cutoff.
                let cutoff = now_ms().saturating_sub(50);
                // Check in delivery order, from shared producer to queue.
                let upstream = producer
                    .upstream
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|source| (source.pending)());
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
        let verifier = tokio::spawn(verify_windows(dir, stats.clone(), tx.clone()));
        Ok(WriterTasks {
            clock,
            verifier,
            result,
        })
    }

    pub fn start(
        &mut self,
        adapter: Arc<dyn Exchange>,
        total: Arc<Latency>,
        budget: crate::storage::repair::Budget,
    ) {
        self.enabled = true;
        self.stats.state("connecting", None);
        self.stats.sync.invalidate(None);
        let policy = self.config.feed.policy(&*adapter);
        if policy == IdPolicy::Sequential {
            *self.stats.recovery.lock().unwrap() = recovery::Status::default();
            self.recovery = Some(tokio::spawn(recovery::run(
                self.dir.clone(),
                self.config.clone(),
                adapter.clone(),
                self.tx.clone(),
                self.stats.clone(),
                budget,
            )));
        } else if adapter.history_mode(self.config.market, self.config.feed) != HistoryMode::None {
            self.recovery = Some(tokio::spawn(reconcile::run(
                self.dir.clone(),
                self.config.clone(),
                adapter.clone(),
                self.tx.clone(),
                self.stats.clone(),
                budget,
            )));
        }
        let sink = Sink {
            input_stage: None,
            budget: self.budget.clone(),
            tx: self.tx.clone(),
            stats: self.stats.clone(),
            total,
            cursor: self
                .restored_id
                .take()
                .and_then(|id| self.stats.cache.lock().unwrap().resume_cursor(id)),
            policy,
            feed: self.config.feed,
            candle_interval: self.config.kline_interval.clone(),
            interval_ms: self.config.interval_ms(),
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
    pub fn stop_source(&mut self) -> impl Future<Output = ()> + use<> {
        self.detach_source("paused")
    }

    pub(super) fn mutation_fence(&self) -> Result<oneshot::Receiver<()>, super::Error> {
        let (ready, wait) = oneshot::channel();
        self.tx
            .try_send(Command::MutationFence(ready))
            .map_err(|_| super::Error::Conflict("Writer busy or unavailable"))?;
        Ok(wait)
    }

    // Abort both producers while the registry still protects their ownership.
    // Waiting for their last polls must not block status or readiness requests.
    fn detach_source(&mut self, state: &'static str) -> impl Future<Output = ()> + use<> {
        let producers = [self.source.take(), self.recovery.take()];
        for handle in producers.iter().flatten() {
            handle.abort();
        }
        self.restored_id = None;
        let pending = self.restore_pending();
        let stats = self.stats.clone();
        if pending {
            // Keep the recovery error visible while intentionally paused.
            stats.health.lock().unwrap().state = state;
        } else {
            stats.state(state, None);
        }
        async move {
            for handle in producers.into_iter().flatten() {
                let _ = handle.await;
            }
            // A pause may cancel the supervisor before its interrupt
            // command is sent. Retire the final enqueued prefix as well.
            stats.sync.invalidate(None);
            stats.recovery.lock().unwrap().pause();
            // The FIFO control command owns replay cleanup after queued rows
            // have had the opportunity to establish their recovery boundaries.
            *stats.upstream.lock().unwrap() = None;
            if !pending {
                // A producer could have reported its last state before exiting.
                stats.state(state, None);
            }
        }
    }
    pub(super) fn control_request(
        &self,
        command: Control,
    ) -> impl Future<Output = Result<()>> + use<> {
        let tx = self.tx.clone();
        async move {
            let (done, ack) = oneshot::channel();
            tx.send(Command::Control(command, done))
                .await
                .context("Storage unavailable")?;
            ack.await.context("Storage command failed")
        }
    }
    pub(super) fn suspend(&mut self) -> impl Future<Output = Result<Option<u64>>> + use<> {
        if self.budget_pressure == Some("stream_limit") {
            self.stats.cache.lock().unwrap().trim.request();
        }
        let stopped = self.detach_source("suspended");
        // Read the cursor after draining queued rows. Keep the clock running
        // so closed windows can expire and release space during suspension.
        let (send, cursor) = oneshot::channel();
        let command = self.control_request(Control::Suspend(send));
        async move {
            stopped.await;
            command.await?;
            cursor.await.context("Storage cursor unavailable")
        }
    }
    pub(super) fn suspended_at(&mut self, cursor: Option<u64>) {
        debug_assert!(self.source.is_none());
        self.restored_id = cursor;
    }
    #[cfg(test)]
    pub(super) async fn hold_fifo(&self) -> impl Drop + use<> {
        // Reserve the real writer slots so a control command must wait.
        let mut slots = Vec::with_capacity(self.tx.max_capacity());
        for _ in 0..self.tx.max_capacity() {
            slots.push(self.tx.clone().reserve_owned().await.unwrap());
        }
        slots
    }
    pub(super) fn cache_bytes(&self) -> u64 {
        self.stats.cache.lock().unwrap().usage().0
    }
    pub fn healthy(&self) -> bool {
        let Some(tasks) = &self.tasks else {
            // Per-stream recovery is a readiness failure. Restarting the whole
            // service would interrupt healthy streams on every retry.
            return true;
        };
        !self.tx.is_closed()
            && !tasks.clock.is_finished()
            && !tasks.verifier.is_finished()
            // Long scans mark progress after each chunk, including on
            // a paused stream.
            && self.stats.verification.recent(Duration::from_secs(120))
            && self.recovery.as_ref().is_none_or(|h| !h.is_finished())
            && self.source.as_ref().is_none_or(|h| !h.is_finished())
            && self.stats.health.lock().unwrap().heartbeat.elapsed() < Duration::from_secs(15)
    }
    pub fn empty(&self) -> bool {
        let cache = self.stats.cache.lock().unwrap();
        cache.current_rows == 0 && cache.current_bytes == 0 && cache.snapshots.is_empty()
    }
    pub(super) fn replay_snapshots(&self, to: u64, after_id: u64, limit: usize) -> Vec<Snapshot> {
        self.stats
            .cache
            .lock()
            .unwrap()
            .replay_slice(to, after_id, limit)
            .to_vec()
    }

    pub(super) fn mutation_version(&self) -> String {
        let version = super::policy::version(&self.config, self.cache_policy, self.enabled);
        let mut cache = self.stats.cache.lock().unwrap();
        let manifest = *cache.manifest_version.get_or_insert_with(rand::random);
        super::policy::mutation(&version, manifest, cache.current_rows > 0)
    }

    pub(super) fn manifest(&self) -> super::ManifestView {
        self.manifest_locked(&mut self.stats.cache.lock().unwrap())
    }

    pub(super) fn coverage_view(&self) -> super::CoverageView {
        let state = self.stats.health.lock().unwrap().state;
        let live_ready = self.enabled && self.freshness(state).ready;
        let mut cache = self.stats.cache.lock().unwrap();
        super::CoverageView {
            manifest: self.manifest_locked(&mut cache),
            candles: cache.candles.clone(),
            candle_start: cache.candle_start,
            live_ready,
            enabled: self.enabled,
        }
    }

    fn manifest_locked(&self, cache: &mut Cache) -> super::ManifestView {
        super::ManifestView {
            version: *cache.manifest_version.get_or_insert_with(rand::random),
            config: self.config.clone(),
            windows: cache.snapshots.clone(),
            expired: self.stats.recovery.lock().unwrap().expired.clone(),
        }
    }

    #[cfg(test)]
    pub fn snapshots<T>(
        &self,
        from: u64,
        to: u64,
        basis: crate::model::TimeBasis,
        project: fn(&Snapshot) -> T,
    ) -> Vec<T> {
        let cache = self.stats.cache.lock().unwrap();
        let list = &cache.snapshots;
        if matches!(basis, crate::model::TimeBasis::SourceMs) {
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

    pub(super) fn reader(
        &self,
        after: Option<live::Cursor>,
        delivery: live::Delivery,
    ) -> Result<live::Reader, live::JoinError> {
        let hub = match delivery {
            live::Delivery::Written => &self.stats.live,
            live::Delivery::Admitted => &self.stats.admitted,
        };
        let reader = if self.config.feed == Feed::OrderBookL2 {
            let fresh = after.is_none() && {
                let state = self.stats.health.lock().unwrap().state;
                self.freshness(state).ready
            };
            hub.subscribe_book(after, || {
                fresh
                    && self
                        .stats
                        .sync
                        .can_replay(delivery == live::Delivery::Written)
            })?
        } else {
            hub.subscribe(after)?
        };
        if reader.awaiting_snapshot() && reader.replay_through.is_none() {
            // Coalesce joins into one real checkpoint, capped at one per second.
            self.stats.sync.request_checkpoint.store(true, Relaxed);
        }
        if self.tx.is_closed() {
            return Err(live::JoinError::WriterUnavailable);
        }
        Ok(reader)
    }

    pub(super) fn view(&self) -> StatusView {
        let (state, last_error) = {
            let h = self.stats.health.lock().unwrap();
            (
                if self.clearing {
                    "clearing"
                } else if self.reconfiguring {
                    "reconfiguring"
                } else {
                    h.state
                },
                h.error.clone(),
            )
        };
        StatusView {
            state,
            last_error,
            freshness: self.freshness(state),
            config: self.config.clone(),
            enabled: self.enabled,
            cache_policy: self.cache_policy,
            budget_pressure: self.budget_pressure,
            polling: self.polling,
            recovery_mode: self.recovery_mode,
            queue_depth: self.tx.max_capacity() - self.tx.capacity(),
            queue_capacity: self.tx.max_capacity(),
            allocation: *self.allocation.borrow(),
            stats: self.stats.clone(),
        }
    }

    // Leave a fenced, pending entry in the map while the old tasks drain.
    // Reopening the stream must wait for its previous file owner to exit.
    pub(super) fn retire_failed(&mut self) -> impl Future<Output = Result<()>> + use<> {
        debug_assert!(self.writer_closed());
        let tasks = self.tasks.take().expect("failed writer has tasks");
        let producers = [self.source.take(), self.recovery.take()];
        let stats = self.stats.clone();
        async move {
            for producer in producers.into_iter().flatten() {
                producer.abort();
                let _ = producer.await;
            }
            let result = tasks.join().await;
            let mut health = stats.health.lock().unwrap();
            health.state = "failed";
            if let Err(error) = &result {
                health.error = Some(format!("Storage error: {error:#}"));
            }
            result
        }
    }

    pub async fn shutdown(mut self) -> Result<()> {
        self.stop_source().await;
        if let Some(tasks) = self.tasks {
            drop(self.tx);
            tasks.join().await?;
        }
        Ok(())
    }
}

impl WriterTasks {
    async fn join(self) -> Result<()> {
        self.clock.abort();
        self.verifier.abort();
        let _ = self.clock.await;
        let _ = self.verifier.await;
        self.result.await.context("Writer thread panicked")??;
        Ok(())
    }
}

// Hold neither a writer sender nor the control lock while scanning timing
// histograms. A slow status request must not block a shutdown or a purge.
pub(crate) struct StatusView {
    state: &'static str,
    last_error: Option<String>,
    freshness: freshness::Report,
    config: Subscription,
    enabled: bool,
    cache_policy: super::CachePolicy,
    budget_pressure: Option<&'static str>,
    polling: bool,
    recovery_mode: &'static str,
    queue_depth: usize,
    queue_capacity: usize,
    allocation: super::allocation::Sample,
    stats: Arc<Stats>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum StatusDetail {
    Scrape,
    Standard,
    Histograms,
}

impl StatusView {
    pub(crate) fn subscription(&self) -> Value {
        self.status(
            &mut crate::metrics::quality::Scratch::default(),
            &mut super::pressure::Forecast::default(),
            StatusDetail::Standard,
        )
    }

    pub(super) fn status(
        &self,
        scratch: &mut crate::metrics::quality::Scratch,
        forecast: &mut super::pressure::Forecast,
        detail: StatusDetail,
    ) -> Value {
        let state = self.state;
        let detailed = detail != StatusDetail::Scrape;
        let freshness = &self.freshness;
        let mut cache = self.stats.cache.lock().unwrap();
        let manifest = detailed.then(|| *cache.manifest_version.get_or_insert_with(rand::random));
        let (used, accounting) = cache.usage();
        forecast.note_accounting(accounting);
        let (windows, projected) = forecast.include(
            &self.config,
            self.enabled,
            self.cache_policy,
            state == "suspended",
            used,
            &cache.snapshots,
        );
        let pending = cache.pending_checks
            + cache
                .active_checks
                .as_ref()
                .map_or(0, |(_, checks)| checks.len());
        let candle_coverage = if self.config.feed == Feed::Kline {
            CandleIndex::tracked_coverage(
                cache.candles.as_deref(),
                cache.candle_start,
                self.config.kline_interval.as_deref(),
                self.config.retention_ms(),
                now_ms(),
            )
        } else {
            None
        };
        let snapshot_count = cache.snapshots.len();
        let (pending_revisions, deferred_revisions) = cache.sweep.backlog();
        let gaps = cache.gaps.saturating_add(cache.current_gaps);
        let Cache {
            storage,
            integrity,
            recovered,
            current_rows,
            reconciliation,
            ..
        } = *cache;
        drop(cache);
        let mut value = json!({
            "id":self.config.id(),
            "timing":self.stats.timing.report(),
            "live_delivery":self.stats.live.report(),
            "admitted_delivery":self.stats.admitted.report(),
            "freshness":freshness,
            "queue_depth":self.queue_depth,
            "queue_capacity":self.queue_capacity,
            "queue_activity":self.stats.backlog.report(Instant::now()),
            "cache_bytes":used,"cache_accounting":accounting,"gaps":gaps,
            "late_rows":self.stats.late.load(Relaxed),"reconnects":self.stats.retries.load(Relaxed),
        });
        self.stats.latency.write_receive_report(
            &mut value,
            "received",
            (detail == StatusDetail::Histograms).then_some(self.stats.latency_epoch),
        );
        if let Some(coverage) = candle_coverage {
            value["kline_coverage"] = json!(coverage);
        }
        value["integrity"] = json!(integrity);
        value["integrity"]["pending_revisions"] = json!(pending_revisions);
        value["integrity"]["deferred_revisions"] = json!(deferred_revisions);
        if self.config.feed == Feed::OrderBookL2 {
            let sync_state = if state == "live" && !freshness.ready && self.stats.sync.synced() {
                "stale"
            } else {
                state
            };
            value["book_sync"] = self.stats.sync.report(sync_state);
        }
        // A scrape needs no sorted rolling distributions, detailed storage
        // counters, recovery diagnostics or instrument metadata.
        if !detailed {
            value["suspended"] = json!(state == "suspended");
            value["pending_checks"] = json!(pending);
            value["storage"] = json!({
                "last_publication_lag_ms":storage.last_publication_lag_ms,
                "last_seal_sync_ms":storage.last_seal_sync_ms
            });
            value["quality"] = self.stats.quality.scrape(now_ms, self.config.feed, scratch);
            return value;
        }
        value["timing"]["receive_windows"] =
            self.stats.timing.receive_windows.report(Instant::now());
        let interval = self.config.interval_ms();
        let received = self.stats.last_received.load(Relaxed);
        let quality =
            self.stats
                .quality
                .report_into(state, now_ms, self.polling, self.config.feed, scratch);
        let recovery = self.stats.recovery.lock().unwrap().clone();
        value["state"] = json!(state);
        value["last_error"] = json!(self.last_error);
        value["storage"] = json!(storage);
        value["quality"] = quality;
        value["recovery"] = json!(recovery);
        value["recovery_mode"] = json!(self.recovery_mode);
        value["recovered"] = json!(recovered);
        value["last_received_ms"] = json!((received > 0).then_some(received));
        let age = if self.config.feed.is_trade() {
            "trade_age_p999_ms"
        } else {
            "source_age_p999_ms"
        };
        value[age] = json!(self.stats.age.p999_ms().map(|n| n as u64));
        value["current_rows"] = json!(current_rows);
        value["next_close_ms"] = json!((now_ms() / interval + 1) * interval);
        value["snapshot_count"] = json!(snapshot_count);
        if let Some(options) = self.config.book_options() {
            value["book_mode"] = json!(options.mode);
        }
        let allocation = self.allocation;
        let version = super::policy::version(&self.config, self.cache_policy, self.enabled);
        if let Some(manifest) = manifest {
            value["mutation_version"] = json!(super::policy::mutation(
                &version,
                manifest,
                current_rows > 0
            ));
        }
        value["config_version"] = json!(version);
        value["cache_policy"] = json!(self.cache_policy);
        value["storage"]["budget_pressure"] = json!(self.budget_pressure);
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
    fn live_rest_throttles_use_the_exchange_deadline_without_growing_backoff() {
        let until = Instant::now() + Duration::from_secs(60);
        let error =
            anyhow::Error::new(crate::exchange::RestThrottle(until)).context("Polling trades");
        let mut backoff = 2;
        assert_eq!(reconnect_at(Some(&error), &mut backoff), until);
        assert_eq!(backoff, 2);
        let now = Instant::now();
        assert!(reconnect_at(None, &mut backoff) >= now + Duration::from_secs(2));
        assert_eq!(backoff, 4);
    }

    fn trade_subscription() -> Subscription {
        Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: None,
            update_ms: None,
        }
    }

    #[tokio::test]
    async fn written_candle_final_is_in_coverage_before_the_next_tick() -> Result<()> {
        let (symbol, settled) = crate::exchange::kline::captured_final()?;
        let catalog: Value = serde_json::from_str(include_str!("../../web/schemas.json"))?;
        let current: Observation = serde_json::from_str(
            catalog["binance"]["futures.kline"]["example"]["row"]
                .as_str()
                .unwrap(),
        )?;
        let opening = settled.source_ms.unwrap();
        assert_eq!(current.received_ms, settled.received_ms);
        assert_ne!(current.source_ms, Some(opening));
        let cfg = Subscription {
            symbol,
            feed: Feed::Kline,
            kline_interval: Some("1m".into()),
            interval_minutes: 1440,
            retention_hours: 48,
            ..trade_subscription()
        };
        let dir = tempfile::tempdir()?;
        let store = Store::open(dir.path(), &cfg, current.received_ms, IdPolicy::Observation)?;
        let stats = Arc::new(Stats::new(&store));
        let mut reader = stats.live.subscribe(None).unwrap();
        let (tx, rx) = mpsc::channel(2);
        let writer = stats.clone();
        let handle = tokio::spawn(async move { write_loop(store, rx, &writer).await });
        // Keep the writer open and send no maintenance command. A flush or
        // shutdown would mask a missing cache update on the fast path.
        for (row, expected) in [(current, false), (settled, true)] {
            tx.send(Command::recorded(Record::Observation(row)))
                .await
                .unwrap();
            let frame = tokio::time::timeout(Duration::from_secs(2), reader.next())
                .await?
                .unwrap()
                .unwrap();
            let event: Value = serde_json::from_slice(&frame.bytes)?;
            assert_eq!(event["type"], "record");
            let cache = stats.cache.lock().unwrap();
            assert!(cache.snapshots.is_empty());
            assert_eq!(cache.candles.as_ref().unwrap().has_final(opening), expected);
        }
        drop(tx);
        handle.await?
    }

    #[tokio::test]
    async fn admitted_delivery_does_not_wait_for_storage() -> Result<()> {
        let cfg = trade_subscription();
        let rows = recorded_trades();
        let dir = tempfile::tempdir()?;
        let at = rows[0].received_ms;
        let store = Store::open(dir.path(), &cfg, at, IdPolicy::Sequential)?;
        let stats = Arc::new(Stats::new(&store));
        let mut fast = stats.admitted.subscribe(None).unwrap();
        let mut ordinary = stats.live.subscribe(None).unwrap();
        // Reserve a real queue without a consumer until the admitted event arrives.
        let (tx, mut rx) = mpsc::channel(2);
        let mut sink = Sink {
            input_stage: None,
            budget: crate::engine::Writers::new(0)?.budget.clone(),
            tx,
            stats: stats.clone(),
            total: Arc::default(),
            cursor: None,
            policy: IdPolicy::Sequential,
            feed: Feed::Trades,
            interval_ms: cfg.interval_ms(),
            candle_interval: None,
            depth: None,
            book: None,
            started: at,
        };
        for _ in 0..2 {
            sink.push(rows[0].clone(), Instant::now()).await?;
        }
        let frame = tokio::time::timeout(Duration::from_secs(1), fast.next())
            .await?
            .unwrap()
            .unwrap();
        let event: Value = serde_json::from_slice(&frame.bytes)?;
        assert_eq!(event["provisional"], true);
        assert_eq!(event["data"], json!(rows[0]));
        assert_eq!(
            event["window_start_ms"],
            at / cfg.interval_ms() * cfg.interval_ms()
        );
        assert_eq!(stats.timing.receive_to_admitted.snapshot().0, 1);
        assert_eq!(stats.timing.input.snapshot().0, 1);
        assert_eq!(stats.timing.normalize.snapshot().0, 1);
        let pending = json!(stats.backlog.report(Instant::now()));
        assert_eq!(pending["pending_rows"], 1);
        assert_eq!(pending["recent_peak_rows"], 1);
        assert_eq!(stats.timing.receive_to_live.snapshot().0, 0);
        let queued = rx.try_recv()?;
        let Command::Row(row, _, permit, Some(data)) = &queued else {
            panic!("admitted payload was not shared");
        };
        assert_eq!(data.as_ref(), serde_json::to_vec(row)?);
        assert!(frame.bytes.as_ptr_range().contains(&data.as_ptr()));
        assert_eq!(
            permit.num_permits(),
            admission::row_bytes(row) + frame.bytes.len()
        );
        assert!(sink.tx.try_send(queued).is_ok());
        let budget = sink.budget.clone();
        drop(sink);
        write_loop(store, rx, &stats).await?;
        assert_eq!(budget.report()["used_bytes"], 0);
        assert_eq!(stats.timing.barrier_append.snapshot().0, 1);
        assert_eq!(stats.timing.append.snapshot().0, 0);
        assert_eq!(
            json!(stats.backlog.report(Instant::now()))["pending_rows"],
            0
        );
        let frame = ordinary.next().await.unwrap().unwrap();
        let written: Value = serde_json::from_slice(&frame.bytes)?;
        assert!(written.get("provisional").is_none());
        assert_eq!(written["data"], event["data"]);
        assert_eq!(stats.timing.receive_to_live.snapshot().0, 1);
        // No timer has run. A written reader and the deletion guard must
        // already agree that this journal is nonempty.
        assert_eq!(stats.cache.lock().unwrap().current_rows, 1);
        stats.admitted.clear();
        assert!(matches!(fast.next().await, Err("cleared")));
        Ok(())
    }

    #[tokio::test]
    async fn published_subscription_survives_late_directory_sync_errors() -> Result<()> {
        use crate::engine::{Change, Engine, Error, Saved};
        use crate::files::fail_next_parent_sync;

        let root = tempfile::tempdir()?;
        let path = root.path().join("subscriptions.json");
        let config = trade_subscription();
        let id = config.id();
        let saved = Saved {
            config,
            cache_policy: Default::default(),
            enabled: false,
        };
        std::fs::write(&path, serde_json::to_vec(&[saved])?)?;
        let engine = Engine::load(root.path().into(), crate::exchange::adapters()?).await?;
        // Enable only the stored intent. No network producer runs in this test.
        engine.workers.lock().await.get_mut(&id).unwrap().enabled = true;
        fail_next_parent_sync(path.clone());
        let result = engine.change(Change::Pause(id.clone())).await;
        assert!(matches!(result, Err(Error::Internal(_))));
        let on_disk: Vec<Saved> = serde_json::from_slice(&std::fs::read(&path)?)?;
        assert!(!on_disk[0].enabled && !engine.workers.lock().await[&id].enabled);
        fail_next_parent_sync(path.clone());
        let result = engine.change(Change::Forget(id)).await;
        assert!(matches!(result, Err(Error::Internal(_))));
        let on_disk: Vec<Saved> = serde_json::from_slice(&std::fs::read(&path)?)?;
        assert!(on_disk.is_empty() && engine.workers.lock().await.is_empty());
        engine.shutdown().await
    }

    #[tokio::test]
    async fn published_repair_remains_verifiable_after_late_directory_sync_error() -> Result<()> {
        let root = tempfile::tempdir()?;
        let config = trade_subscription();
        let rows = recorded_trades();
        let dir = root.path();
        let mut store = Store::open(dir, &config, rows[0].received_ms, IdPolicy::Sequential)?;
        store.append(&rows[0])?;
        store.append(&rows[2])?;
        store.tick(rows[2].received_ms + config.interval_ms())?;
        let original = store.snapshots()[0].clone();
        let prepared = repair::prepare(dir, &original, vec![rows[1].clone()])?;
        let stats = Arc::new(Stats::new(&store));
        let (tx, rx) = mpsc::channel(1);
        let (reply, ack) = oneshot::channel();
        tx.send(Command::Repair(Box::new(prepared), reply))
            .await
            .unwrap();
        drop(tx);
        crate::files::fail_next_parent_sync(
            dir.join(original.start_ms.to_string())
                .join("snapshot.json"),
        );
        write_loop(store, rx, &stats).await?;
        assert!(ack.await?.is_err());
        let target = {
            let cache = stats.cache.lock().unwrap();
            let revised = &cache.snapshots[0];
            assert_eq!(cache.gaps, 0);
            assert_eq!(cache.recovered, 1);
            assert_eq!(cache.bytes, revised.bytes);
            assert_ne!(original.sha256, revised.sha256);
            assert!(archive_path(dir, &original).exists());
            integrity::Target::new(revised, cache.integrity)
        };
        assert!(target.check(dir).await.verified());
        let restored = Store::open(dir, &config, original.end_ms, IdPolicy::Sequential)?;
        assert_eq!(restored.snapshots()[0].recovered, 1);
        assert!(!archive_path(dir, &original).exists());
        Ok(())
    }

    #[tokio::test]
    async fn conditional_bulk_clear_fences_queued_first_rows_before_any_deletion() -> Result<()> {
        use crate::engine::{Change, Engine, Error, Writers, aggregate};

        let root = tempfile::tempdir()?;
        let engine = Engine::load(root.path().into(), crate::exchange::adapters()?).await?;
        let writers = Writers::new(1)?;
        let rows = recorded_trades();
        let mut ids = Vec::new();
        for symbol in ["BTCUSDT", "SOLUSDT"] {
            let config = Subscription {
                exchange: "binance".into(),
                market: Market::Futures,
                symbol: symbol.into(),
                feed: Feed::Trades,
                kline_interval: None,
                interval_minutes: 1,
                retention_hours: 1,
                depth: None,
                update_ms: None,
            };
            let id = config.id();
            let worker = Worker::open(
                engine.stream_dir(&id),
                config,
                engine.adapters["binance"].as_ref(),
                &writers,
                0,
                rows[0].received_ms,
                OpenMode::Strict,
            )
            .await?;
            // Keep the writer on the time of the captured trade.
            worker.tasks.as_ref().unwrap().clock.abort();
            engine.workers.lock().await.insert(id.clone(), worker);
            ids.push(id);
        }

        // Delay the first real append until the conditional operation has
        // entered the queue. No source, timer or network traffic is needed.
        let Disk::Shared {
            ordinary,
            recording,
            ..
        } = &writers.disk
        else {
            unreachable!()
        };
        let hold = (
            ordinary.try_acquire_many(ordinary.available_permits() as u32)?,
            recording.try_acquire_many(recording.available_permits() as u32)?,
        );
        let before = {
            let workers = engine.workers.lock().await;
            let tags = workers
                .values()
                .map(Worker::mutation_version)
                .collect::<Vec<_>>();
            workers[&ids[1]]
                .tx
                .try_send(Command::recorded(Record::Trade(rows[0].clone())))
                .unwrap();
            tags
        };
        let mut clear =
            std::pin::pin!(engine.change_checked(Change::Clear(None), Some(aggregate(&before))));
        assert!(futures_util::poll!(&mut clear).is_pending());
        assert!(engine.workers.lock().await.values().all(|w| !w.clearing));
        drop(hold);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(3), clear).await?,
            Err(Error::Precondition)
        ));
        {
            let workers = engine.workers.lock().await;
            assert_eq!(workers[&ids[0]].mutation_version(), before[0]);
            let stream = &workers[&ids[1]];
            assert_ne!(stream.mutation_version(), before[1]);
            assert!(!stream.empty());
        }
        engine.shutdown().await
    }

    #[test]
    fn metadata_only_repair_updates_totals_and_preserves_pinned_manifest() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        let cfg = trade_subscription();
        let rows = recorded_trades();
        let mut store = Store::open(dir, &cfg, rows[0].received_ms, IdPolicy::Opaque)?;
        store.append(&rows[0])?;
        store.interrupt();
        store.append(&rows[1])?;
        store.tick(rows[1].received_ms + cfg.interval_ms())?;
        let mut cache = Cache::default();
        cache.update(&store, 0);
        cache.manifest_version = Some(1);
        assert_eq!(cache.pending_checks, 1);
        let pinned = cache.snapshots.clone();
        let old = &pinned[0];
        let prepared = crate::storage::reconcile::prepare(
            dir,
            old,
            None,
            &old.interruptions[0],
            rows[..2].to_vec(),
            true,
        )?;
        assert!(store.commit_repair(prepared)?);
        cache.revise(0, &store.snapshots()[0]);
        assert_eq!(cache.pending_checks, 0);
        assert_eq!(
            cache.reconciliation,
            Some(crate::model::Reconciliation::Verified)
        );
        assert_eq!(cache.bytes, old.bytes);
        assert_eq!(cache.recovered, 0);
        assert!(cache.manifest_version.is_none());
        assert!(cache.snapshots[0].interruptions.is_empty());
        assert_eq!(old.interruptions.len(), 1);
        Ok(())
    }

    #[test]
    fn sealed_revisions_share_storage_and_expire_incrementally() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = trade_subscription();
        let rows = recorded_trades();
        let start = rows[0].received_ms / cfg.interval_ms() * cfg.interval_ms();
        let mut store = Store::open(dir.path(), &cfg, start, IdPolicy::Sequential)?;
        let mut cache = Cache::default();
        for row in &rows {
            store.append(row)?;
        }
        cache.update(&store, 0);
        let pinned = cache.snapshots.clone();
        let retained = pinned[0].clone();
        assert_eq!(size_of::<Snapshot>(), size_of::<usize>());
        assert!(std::ptr::eq(&*retained, &*store.snapshots()[0]));
        let original = serde_json::to_vec(&retained)?;
        assert_eq!(original, serde_json::to_vec(&*retained)?);
        let mut changed = retained.clone();
        changed.partial = true;
        assert!(!std::ptr::eq(&*changed, &*retained));
        assert_eq!(original, serde_json::to_vec(&cache.snapshots[0])?);
        assert_ne!(changed.revision(), retained.revision());

        let end = retained.end_ms;
        for (time, expected) in [
            (end + cfg.interval_ms(), 2),
            (end + cfg.retention_ms(), 1),
            (end + cfg.retention_ms() + cfg.interval_ms(), 0),
        ] {
            cache.manifest_version = Some(1);
            store.tick(time)?;
            cache.update(&store, 0);
            assert_eq!(cache.snapshots.len(), expected);
            assert!(cache.manifest_version.is_none());
            let snapshots = store.snapshots();
            assert_eq!(cache.bytes, snapshots.iter().map(|s| s.bytes).sum::<u64>());
            assert_eq!(cache.gaps, snapshots.iter().map(|s| s.gaps).sum::<u64>());
        }
        assert_eq!(original, serde_json::to_vec(&retained)?);
        assert_eq!(pinned.len(), 1);
        assert_eq!(original, serde_json::to_vec(&pinned[0])?);
        Ok(())
    }

    #[test]
    fn replay_keeps_the_last_checkpoint_and_excludes_a_rotated_open_window() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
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
        let open = store.open_window()?.unwrap();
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
            kline_interval: None,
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
            let stats = Arc::new(Stats::new(&store));
            let (tx, rx) = mpsc::channel(2);
            let (done, result) = oneshot::channel();
            let disk = writers.disk.clone();
            writers.spawn(cfg.id(), async move {
                let _ = done.send(write_fifo(store, rx, &stats, disk).await);
            })?;
            queues.push(tx);
            tasks.push((dir, result));
        }

        // Interleave captures through tiny queues. All three writers must
        // make progress before any receiver observes a closed queue.
        tokio::time::timeout(Duration::from_secs(10), async {
            for row in rows {
                for tx in &queues {
                    tx.send(Command::recorded(Record::Trade(row.clone())))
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
    async fn pending_row_promotes_a_timer_while_ordinary_disk_slots_are_busy() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let mut store = Store::open(dir.path(), &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
        store.append(&rows[0])?;
        let stats = Stats::new(&store);
        let disk = Disk::shared();
        let Disk::Shared { ordinary, .. } = &disk else {
            unreachable!()
        };
        let _busy = ordinary.try_acquire_many(ordinary.available_permits() as u32)?;
        let next = rows.last().unwrap().clone();
        let at = next.received_ms;
        let mut timer = std::pin::pin!(disk.run(stats.disk_priority(false), move || {
            store.tick(at)?;
            Ok::<_, anyhow::Error>(store)
        }));
        assert!(futures_util::poll!(&mut timer).is_pending());
        stats.backlog.push(Instant::now(), CAPACITY);
        let mut store = tokio::time::timeout(Duration::from_secs(3), timer).await???;
        stats.backlog.pop(Instant::now(), CAPACITY);
        assert_eq!(
            json!(stats.backlog.report(Instant::now()))["timer_promotions"],
            1
        );
        assert_eq!(store.snapshots().len(), 1);
        assert!(store.append(&next)?);
        store.tick(at + cfg.interval_ms())?;
        assert_eq!(store.snapshots().len(), 2);

        // New revisions get a turn before the remaining sweep. Repeated
        // revisions cannot starve an older archive or pin stale handles.
        let mut sweep = integrity::Sweep::default();
        let now = Instant::now();
        let snapshots = store.snapshots();
        let latest = snapshots[1].start_ms;
        let select = |sweep: &mut integrity::Sweep, at| sweep.next(snapshots, store.integrity, at);
        assert_eq!(select(&mut sweep, now).unwrap().start, latest);
        sweep.changed(latest);
        sweep.changed(latest);
        assert_eq!(sweep.backlog(), (1, 0));
        assert_eq!(select(&mut sweep, now).unwrap().start, latest);
        sweep.changed(latest);
        assert_eq!(
            select(&mut sweep, now).unwrap().start,
            snapshots[0].start_ms
        );
        let target = select(&mut sweep, now).unwrap();
        assert_eq!(target.start, latest);
        assert!(target.check(dir.path()).await.verified());
        assert!(select(&mut sweep, now).is_none());
        assert_eq!(
            select(&mut sweep, now + Duration::from_secs(60))
                .unwrap()
                .start,
            latest
        );
        Ok(())
    }

    #[tokio::test]
    async fn clean_verification_updates_the_cache_while_disk_slots_are_busy() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let at = rows[0].received_ms;
        let mut store = Store::open(dir.path(), &cfg, at, IdPolicy::Sequential)?;
        store.append(&rows[0])?;
        store.tick(at + cfg.interval_ms())?;
        let bytes = store.snapshots()[0].bytes;
        let target = integrity::Target::new(&store.snapshots()[0], store.integrity);
        let report = target.check(dir.path()).await;
        assert!(report.verified());
        let stats = Arc::new(Stats::new(&store));
        let (tx, rx) = mpsc::channel(1);
        let disk = Disk::shared();
        let Disk::Shared { ordinary, .. } = &disk else {
            unreachable!();
        };
        let busy = ordinary
            .clone()
            .try_acquire_many_owned(ordinary.available_permits() as u32)?;
        tx.send(Command::Integrity(report)).await.unwrap();
        let mut writer = std::pin::pin!(write_fifo(store, rx, &stats, disk));
        assert!(futures_util::poll!(&mut writer).is_pending());
        let integrity = json!(stats.cache.lock().unwrap().integrity);
        assert_eq!(integrity["verified_windows"], 1);
        assert_eq!(integrity["verified_bytes"], bytes);
        assert!(integrity["last_verified_at_ms"].is_u64());
        drop(busy);
        drop(tx);
        writer.await
    }

    #[tokio::test]
    async fn withdrawing_the_latest_window_updates_cache_without_a_false_seal() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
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
        let saved = second.last_id.number().unwrap();
        let start = second.start_ms;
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
        let event: Value = serde_json::from_slice(&reader.next().await.unwrap().unwrap().bytes)?;
        assert_eq!(event["type"], "snapshot");
        assert_eq!(event["change"], "withdrawn");
        assert_eq!(event["start_ms"], start);
        assert_eq!(event["cursor"], reader.cursor.to_string());
        assert!(reader.next().await.unwrap().is_none());
        let cache = stats.cache.lock().unwrap();
        assert_eq!(cache.integrity.quarantined_windows, 1);
        assert_eq!(cache.snapshots.len(), 1);
        assert_eq!(cache.snapshots[0].start_ms, first.start_ms);
        assert_eq!(cache.resume_cursor(saved), first.last_id.number());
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
            kline_interval: None,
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
            tx.send(Command::recorded(Record::Trade(row.clone())))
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
        assert_eq!(cache.sweep.backlog(), (1, 0));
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
            kline_interval: None,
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
        // Hold every ordinary disk slot through both a row-triggered seal
        // and a timer-triggered seal. The written reader must still get
        // the complete ordered stream before a repair can take a slot.
        let disk = Disk::shared();
        let Disk::Shared {
            ordinary: slots,
            recording,
            ..
        } = &disk
        else {
            unreachable!()
        };
        let overflow = recording
            .clone()
            .acquire_many_owned(recording.available_permits() as u32)
            .await?;
        let busy = slots
            .clone()
            .acquire_many_owned(slots.available_permits() as u32)
            .await?;
        let handle = tokio::spawn(async move {
            let result = write_fifo(store, rx, &writer, disk).await;
            writer.live.close();
            result
        });
        // Replay a captured page overlap and omit one genuine fill for repair.
        for row in std::iter::once(&rows[0])
            .chain(&rows[..1])
            .chain(&rows[2..])
        {
            tx.send(Command::recorded(Record::Trade(row.clone())))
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
        let timings = stats.timing.report();
        assert_eq!(timings["live_samples"], count);
        assert_eq!(timings["sync_samples"], 2);
        assert_eq!(timings["seal_samples"], 2);
        let rotations = &timings["disk_rotations"];
        assert_eq!(rotations["samples"], 2);
        assert_eq!(rotations["borrowed"], 0);
        assert_eq!(rotations["latest"]["trigger"], "timer");
        assert_eq!(rotations["latest"]["end_ms"], sealed[1].end_ms);
        assert!(rotations["latest"]["sync_ms"].is_number());
        assert!(rotations["worst"]["permit_ms"].is_number());
        assert!(timings["seal_p999_ms"].is_number());
        assert_eq!(stats.timing.receive_to_append.snapshot().0, count as u64);
        assert!(timings["receive_to_live_p999_ms"].is_number());
        assert!(timings["oldest_to_sync_p999_ms"].is_number());
        assert!(timings["disk_wait_samples"].as_u64().unwrap() >= 3);
        assert!(timings["disk_wait_p999_ms"].is_number());
        for part in ["permit", "dispatch", "work", "encode", "write", "sync"] {
            assert!(
                timings[format!("disk_{part}_p999_ms")].is_number(),
                "{part}"
            );
        }
        drop(overflow);
        drop(busy);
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
        assert_eq!(cache.sweep.backlog(), (2, 0));
        Ok(())
    }
}
