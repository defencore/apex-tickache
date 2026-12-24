//! Bounded fan-out for a single writer. Readers clone shared bytes and
//! release the lock before doing network I/O.
mod settings;
use super::Error;
use crate::model::{Feed, MarketData, Record};
use crate::storage::Store;
use anyhow::{Context, ensure};
use axum::body::Bytes;
use settings::Profile;
pub(super) use settings::Settings;
use std::{
    collections::VecDeque,
    fmt,
    io::Write,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Clone, Copy, Default, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Delivery {
    #[default]
    Written,
    Admitted,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Source {
    pub feed: Feed,
    pub id_replay: bool,
}

#[derive(Debug)]
pub(super) enum JoinError {
    WriterUnavailable,
    Cursor,
}

#[derive(Debug)]
pub(crate) enum ConnectError {
    Service(Error),
    Cursor(Source),
}

const DEFAULT_EVENTS: usize = 512;
const DEFAULT_BYTES: usize = 256 * 1024;
const RECONNECT_GRACE: Duration = Duration::from_secs(60);

// Limits apply independently to written and admitted delivery. Keep a hard
// ceiling for the case where both modes are in use on every stream.
#[derive(Clone, Copy)]
pub(super) struct Limits {
    events: usize,
    bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            events: DEFAULT_EVENTS,
            bytes: DEFAULT_BYTES,
        }
    }
}

impl Limits {
    pub(super) fn configured() -> anyhow::Result<Self> {
        fn read(key: &'static str, default: usize) -> anyhow::Result<usize> {
            match std::env::var(key) {
                Ok(value) => value.parse().context(key),
                Err(std::env::VarError::NotPresent) => Ok(default),
                Err(error) => Err(error).context(key),
            }
        }
        Self {
            events: read("TICKACHE_LIVE_BUFFER_EVENTS", DEFAULT_EVENTS)?,
            bytes: read("TICKACHE_LIVE_BUFFER_BYTES", DEFAULT_BYTES)?,
        }
        .validated()
    }

    fn validated(self) -> anyhow::Result<Self> {
        ensure!(
            (16..=4096).contains(&self.events),
            "TICKACHE_LIVE_BUFFER_EVENTS must be in 16..=4096"
        );
        // The minimum fits a full MAX_ROW plus the live envelope.
        ensure!(
            (DEFAULT_BYTES..=1 << 20).contains(&self.bytes),
            "TICKACHE_LIVE_BUFFER_BYTES must be from 256 KiB to 1 MiB"
        );
        Ok(self)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Cursor {
    generation: u128,
    position: u64,
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}:{}", self.generation, self.position)
    }
}

impl Cursor {
    pub(crate) fn parse(value: &str) -> Result<Self, Error> {
        let invalid = || Error::Invalid("Expected an unmodified live cursor".into());
        let (generation, position) = value.split_once(':').ok_or_else(invalid)?;
        if generation.len() != 32 || position.len() > 20 {
            return Err(invalid());
        }
        let cursor = Self {
            generation: u128::from_str_radix(generation, 16).map_err(|_| invalid())?,
            position: position.parse().map_err(|_| invalid())?,
        };
        if cursor.to_string() != value {
            return Err(invalid());
        }
        Ok(cursor)
    }
}

#[derive(Clone)]
pub(crate) struct Frame {
    pub bytes: Bytes,
    kind: Kind,
    published: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Control,
    Interrupted,
    Record,
    // Keep the original bytes for applied readers. A delta or a full
    // record from a retired connection cannot seed a waiting reader.
    Continuation,
}

impl Frame {
    pub(crate) fn is_record(&self) -> bool {
        matches!(self.kind, Kind::Record | Kind::Continuation)
    }
}

#[derive(Default, Clone, Copy, serde::Serialize)]
struct Counters {
    lag_resets: u64,
    evicted_events: u64,
    evicted_by_bytes: u64,
    expired_cursors: u64,
    burst_denials: u64,
    trimmed_events: u64,
}

#[derive(Default, serde::Serialize)]
struct Report {
    readers: usize,
    max_pending_events: u64,
    retained_events: usize,
    retained_bytes: usize,
    retained_ms: u64,
    #[serde(flatten)]
    counters: Counters,
}

struct Ring {
    head: Cursor,
    // A second opaque namespace lets two L2 readers at the same position
    // distinguish a fresh join from an already applied book.
    waiting_generation: u128,
    // Position immediately before the newest full record. Only L2
    // readers use this offset. A ring belongs to exactly one feed.
    baseline: Option<u64>,
    // A waiting reconnect has no state to apply pre-interruption books to.
    interrupted_through: u64,
    entries: VecDeque<Frame>,
    bytes: usize,
    closed: bool,
    readers: usize,
    positions: Vec<Option<Cursor>>,
    counters: Counters,
    idle_until: Option<Instant>,
    burst: Option<tokio::sync::OwnedSemaphorePermit>,
    retry_at: Option<Instant>,
    capacity_hit: bool,
}

impl Ring {
    fn new() -> Self {
        Self {
            head: Cursor {
                generation: rand::random(),
                position: 0,
            },
            waiting_generation: rand::random(),
            baseline: None,
            interrupted_through: 0,
            entries: VecDeque::new(),
            bytes: 0,
            closed: false,
            readers: 0,
            positions: Vec::new(),
            counters: Counters::default(),
            idle_until: None,
            burst: None,
            retry_at: None,
            capacity_hit: false,
        }
    }

    fn on_idle(&mut self) {
        if self.readers == 0 {
            if self.closed {
                // The writer can remain visible as failed. Once its last
                // reader drains, no consumer can resume this generation.
                self.entries = VecDeque::new();
                self.burst = None;
                self.bytes = 0;
            } else {
                self.idle_until = Some(Instant::now() + RECONNECT_GRACE);
            }
        }
    }

    // The cursor acknowledges a position. The first retained event can
    // therefore be read with the position immediately before it.
    fn offset(&self, cursor: Cursor) -> Result<usize, &'static str> {
        if cursor.generation != self.head.generation {
            return Err("cleared");
        }
        let first = self.head.position - self.entries.len() as u64;
        if !(first..=self.head.position).contains(&cursor.position) {
            return Err("lagged");
        }
        Ok((cursor.position - first) as usize)
    }
}

struct Bus {
    ring: Arc<Mutex<Ring>>,
    changed: watch::Sender<()>,
    active: AtomicBool,
    profile: Profile,
}

impl Bus {
    fn new(profile: Profile) -> Self {
        Self {
            ring: Arc::new(Mutex::new(Ring::new())),
            changed: watch::channel(()).0,
            active: AtomicBool::new(false),
            profile,
        }
    }

    fn expire(&self, ring: &mut Ring) {
        if ring.idle_until.is_some_and(|end| Instant::now() >= end) {
            debug_assert_eq!(ring.readers, 0);
            self.active.store(false, Ordering::Release);
            *ring = Ring {
                counters: ring.counters,
                ..Ring::new()
            };
        }
    }

    fn send(
        &self,
        size: usize,
        kind: impl FnOnce() -> Kind,
        encode: impl FnOnce(&mut Vec<u8>, Cursor),
    ) -> bool {
        self.publish(Vec::with_capacity(size + 144), kind, encode, |_| ())
            .is_some()
    }

    fn publish<U>(
        &self,
        mut bytes: Vec<u8>,
        kind: impl FnOnce() -> Kind,
        finish: impl FnOnce(&mut Vec<u8>, Cursor),
        share: impl FnOnce(&Bytes) -> U,
    ) -> Option<U> {
        let mut ring = self.ring.lock().unwrap();
        // A timer tick may have retired the ring since the fast-path check.
        if !self.active.load(Ordering::Relaxed) {
            return None;
        }
        // A busy stream can outpace timer-only reclamation. Retire at most
        // two old frames per publish, while positions still match the head.
        if ring.burst.is_some()
            && ring
                .entries
                .get(1)
                .is_some_and(|next| next.published.elapsed() >= self.profile.target * 2)
        {
            self.profile.trim(&mut ring, Instant::now(), 2);
        }
        ring.head.position += 1;
        finish(&mut bytes, ring.head);
        bytes.push(b'\n');
        let now = Instant::now();
        let mut limits = self.profile.effective(&ring);
        // Evict before publishing. A missed position is always detectable.
        while !ring.entries.is_empty()
            && (ring.bytes + bytes.len() > limits.bytes || ring.entries.len() >= limits.events)
        {
            if ring.bytes + bytes.len() <= 1 << 20
                && ring.entries.len() < 4096
                && self.profile.expand(&mut ring, now)
            {
                limits = self.profile.effective(&ring);
                continue;
            }
            ring.capacity_hit = true;
            if ring.bytes + bytes.len() > limits.bytes {
                ring.counters.evicted_by_bytes = ring.counters.evicted_by_bytes.saturating_add(1);
            }
            let removed = ring.entries.pop_front().unwrap();
            ring.bytes -= removed.bytes.len();
            ring.counters.evicted_events = ring.counters.evicted_events.saturating_add(1);
        }
        let retained = if bytes.len() <= limits.bytes {
            // Do not pin unaccounted Vec capacity in a full replay ring.
            let bytes = Bytes::from(bytes.into_boxed_slice());
            let shared = share(&bytes);
            ring.bytes += bytes.len();
            // Decide eligibility under the same lock as subscription. A
            // disconnect can retire an in-flight row during serialization.
            let kind = kind();
            match kind {
                Kind::Record => ring.baseline = Some(ring.head.position - 1),
                Kind::Interrupted => {
                    ring.baseline = None;
                    ring.interrupted_through = ring.head.position;
                }
                Kind::Continuation | Kind::Control => {}
            }
            ring.entries.push_back(Frame {
                bytes,
                kind,
                published: now,
            });
            Some(shared)
        } else {
            ring.counters.evicted_events = ring.counters.evicted_events.saturating_add(1);
            ring.counters.evicted_by_bytes = ring.counters.evicted_by_bytes.saturating_add(1);
            None
        };
        // During reconnect grace there is no receiver to wake. New readers
        // inspect the ring first, under this same lock, before waiting.
        let notify = ring.readers != 0;
        drop(ring);
        if notify {
            self.changed.send_replace(());
        }
        retained
    }
}

// Before the first reader or after the grace period the writer skips the
// ring lock, clock, serialization and allocation entirely.
#[derive(Default)]
pub(super) struct Hub(OnceLock<Bus>, Profile);

impl Hub {
    #[cfg(test)]
    fn new(limits: Limits) -> Self {
        Self::with_profile(limits.into())
    }

    pub(super) fn with_profile(profile: Profile) -> Self {
        Self(OnceLock::new(), profile)
    }

    // Reader cursors advance when HTTP asks for the next frame. They do not
    // acknowledge that a remote application has processed it.
    pub(super) fn report(&self) -> serde_json::Value {
        let mut limits = self.1.limits;
        let mut constrained = false;
        let report = self.0.get().map_or_else(Report::default, |bus| {
            let ring = bus.ring.lock().unwrap();
            limits = self.1.effective(&ring);
            constrained = ring.capacity_hit;
            let pending = ring
                .positions
                .iter()
                .flatten()
                .filter(|c| c.generation == ring.head.generation)
                .map(|c| ring.head.position.saturating_sub(c.position))
                .max()
                .unwrap_or_default();
            let retained_ms =
                ring.entries
                    .front()
                    .zip(ring.entries.back())
                    .map_or(0, |(oldest, newest)| {
                        newest
                            .published
                            .saturating_duration_since(oldest.published)
                            .as_millis() as u64
                    });
            Report {
                readers: ring.readers,
                max_pending_events: pending,
                retained_events: ring.entries.len(),
                retained_bytes: ring.bytes,
                retained_ms,
                counters: ring.counters,
            }
        });
        let mut out = serde_json::to_value(&report).expect("numeric replay stats");
        out["limit_events"] = limits.events.into();
        out["limit_bytes"] = limits.bytes.into();
        out["base_events"] = self.1.limits.events.into();
        out["base_bytes"] = self.1.limits.bytes.into();
        let target = self.1.target.as_millis() as u64;
        out["target_ms"] = target.into();
        out["short_span"] =
            (constrained && report.retained_events > 0 && report.retained_ms < target).into();
        out
    }

    fn active(&self) -> Option<&Bus> {
        self.0
            .get()
            .filter(|bus| bus.active.load(Ordering::Acquire))
    }

    pub(super) fn has_readers(&self) -> bool {
        self.active()
            .is_some_and(|bus| bus.ring.lock().unwrap().readers != 0)
    }

    // Called by the existing writer timer even when the market is quiet.
    pub fn expire_idle(&self) {
        if let Some(bus) = self.active() {
            let mut ring = bus.ring.lock().unwrap();
            bus.expire(&mut ring);
            if ring.burst.is_some() {
                self.1.trim(&mut ring, Instant::now(), 128);
            }
        }
    }

    pub fn subscribe(&self, after: Option<Cursor>) -> Result<Reader, JoinError> {
        self.subscribe_for(after, false, || false)
    }

    pub(super) fn subscribe_book(
        &self,
        after: Option<Cursor>,
        can_replay: impl FnOnce() -> bool,
    ) -> Result<Reader, JoinError> {
        self.subscribe_for(after, true, can_replay)
    }

    fn subscribe_for(
        &self,
        after: Option<Cursor>,
        book: bool,
        can_replay: impl FnOnce() -> bool,
    ) -> Result<Reader, JoinError> {
        let bus = self.0.get_or_init(|| Bus::new(self.1.clone()));
        let mut ring = bus.ring.lock().unwrap();
        if ring.closed {
            return Err(JoinError::WriterUnavailable);
        }
        // Enforce the deadline even if the next timer tick is delayed.
        bus.expire(&mut ring);
        let mut cursor = after.unwrap_or(ring.head);
        // Capture both ends under the publisher lock. Eviction and burst
        // trimming remove only a prefix. A retained baseline therefore
        // proves that its entire suffix is present, without a scan or copy.
        // A supplied cursor always wins, including a pre-snapshot cursor.
        let mut replay_through = None;
        if book
            && after.is_none()
            && let Some(position) = ring.baseline
            && position >= ring.head.position - ring.entries.len() as u64
            && can_replay()
        {
            cursor.position = position;
            replay_through = Some(ring.head);
        }
        let waiting = book && after.is_none_or(|c| c.generation == ring.waiting_generation);
        if waiting {
            cursor.generation = ring.head.generation;
        }
        ring.offset(cursor).map_err(|_| {
            if cursor.generation == ring.head.generation && cursor.position < ring.head.position {
                ring.counters.expired_cursors = ring.counters.expired_cursors.saturating_add(1);
            }
            JoinError::Cursor
        })?;
        // A resume must preserve its exact starting position, including
        // control events. Its end cursor is the current head, not the edge
        // from the previous connection. A waiting reader needs a retained
        // seed for the target to be reachable in the applied namespace.
        if book
            && after.is_some()
            && cursor.position < ring.head.position
            && (!waiting || ring.baseline.is_some_and(|start| start >= cursor.position))
        {
            replay_through = Some(ring.head);
        }
        ring.readers += 1;
        let slot = ring
            .positions
            .iter()
            .position(Option::is_none)
            .unwrap_or(ring.positions.len());
        if slot == ring.positions.len() {
            ring.positions.push(Some(cursor));
        } else {
            ring.positions[slot] = Some(cursor);
        }
        ring.idle_until = None;
        bus.active.store(true, Ordering::Release);
        Ok(Reader {
            written_lease: None,
            replay_through,
            slot,
            waiting_generation: waiting.then_some(ring.waiting_generation),
            interrupted_through: ring.interrupted_through,
            cursor,
            ring: bus.ring.clone(),
            changed: bus.changed.subscribe(),
        })
    }

    // The producer has validated the row and reserved both a writer slot
    // and its byte budget. These frames can precede storage deduplication
    // and notifications about an older window. Cursors are mode-specific.
    pub fn provisional(&self, row: &Record, interval: u64) -> Option<(Bytes, usize)> {
        let bus = self.active()?;
        let start = row.received_ms() / interval * interval;
        let kind = if row.is_book_delta() {
            Kind::Continuation
        } else {
            Kind::Record
        };
        // Price levels dominate large snapshots. Estimate their encoded size
        // in constant time and serialize directly into the shared envelope.
        // Assign the cursor last, under the same lock as replay publication.
        let levels = match row {
            Record::Observation(o) => match &o.data {
                MarketData::OrderBook { bids, asks, .. }
                | MarketData::OrderBookL2 { bids, asks, .. } => bids.len() + asks.len(),
                _ => 0,
            },
            Record::Trade(_) => 0,
        };
        let mut bytes = Vec::with_capacity(400 + 32 * levels);
        write!(
            bytes,
            r#"{{"type":"record","window_start_ms":{start},"provisional":true,"data":"#
        )
        .unwrap();
        let offset = bytes.len();
        serde_json::to_writer(&mut bytes, row).expect("validated record serializes to memory");
        let range = offset..bytes.len();
        // Reserve the maximum cursor suffix and newline before taking the lock.
        const SUFFIX: usize = b",\"cursor\":\"\"}\n".len() + 32 + 1 + 20;
        bytes.reserve_exact(SUFFIX);
        bus.publish(
            bytes,
            || kind,
            |out, cursor| {
                write!(out, r#","cursor":"{cursor}"}}"#).unwrap();
            },
            |frame| (frame.slice(range), frame.len()),
        )
    }

    #[cfg(test)]
    pub fn record(&self, store: &Store, delta: bool) -> bool {
        self.written(store, delta, None)
    }

    pub fn written(
        &self,
        store: &Store,
        delta: bool,
        book: Option<&super::book::Publication<'_>>,
    ) -> bool {
        let Some(bus) = self.active() else {
            return false;
        };
        // Reuse the accepted row's exact JSON bytes, preserving numeric IDs.
        let start = store
            .current_start_ms()
            .expect("accepted row has an open window");
        let line = store.last_line();
        bus.send(
            line.len(),
            || {
                if delta || book.is_some_and(|row| !row.can_seed()) {
                    Kind::Continuation
                } else {
                    Kind::Record
                }
            },
            |out, cursor| {
                write!(
                    out,
                    r#"{{"type":"record","cursor":"{cursor}","window_start_ms":{start},"data":"#
                )
                .unwrap();
                out.extend_from_slice(&line[..line.len() - 1]);
                out.push(b'}');
            },
        )
    }

    pub fn snapshot(&self, start: u64, revised: bool) {
        self.snapshot_change(start, if revised { "revised" } else { "sealed" });
    }

    pub fn withdrawn(&self, start: u64) {
        self.snapshot_change(start, "withdrawn");
    }

    fn snapshot_change(&self, start: u64, change: &str) {
        let Some(bus) = self.active() else { return };
        bus.send(0, || Kind::Control, |out, cursor| {
            write!(out, r#"{{"type":"snapshot","cursor":"{cursor}","start_ms":{start},"change":"{change}"}}"#).unwrap();
        });
    }

    pub fn interrupted(&self) {
        let Some(bus) = self.active() else { return };
        bus.send(
            0,
            || Kind::Interrupted,
            |out, cursor| {
                write!(out, r#"{{"type":"interrupted","cursor":"{cursor}"}}"#).unwrap();
            },
        );
    }

    pub fn clear(&self) {
        if let Some(bus) = self.0.get() {
            let mut ring = bus.ring.lock().unwrap();
            *ring = Ring {
                readers: ring.readers,
                positions: std::mem::take(&mut ring.positions),
                counters: ring.counters,
                closed: ring.closed,
                ..Ring::new()
            };
            if ring.readers == 0 {
                bus.active.store(false, Ordering::Release);
            }
            drop(ring);
            bus.changed.send_replace(());
        }
    }

    pub fn close(&self) {
        let bus = self.0.get_or_init(|| Bus::new(self.1.clone()));
        let mut ring = bus.ring.lock().unwrap();
        ring.closed = true;
        ring.idle_until = None;
        ring.on_idle();
        bus.active.store(false, Ordering::Release);
        drop(ring);
        bus.changed.send_replace(());
    }
}

pub(crate) struct Reader {
    pub(super) written_lease: Option<super::writers::WrittenLease>,
    slot: usize,
    waiting_generation: Option<u128>,
    interrupted_through: u64,
    pub cursor: Cursor,
    pub(crate) replay_through: Option<Cursor>,
    ring: Arc<Mutex<Ring>>,
    changed: watch::Receiver<()>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        let mut ring = self.ring.lock().unwrap();
        ring.readers -= 1;
        ring.positions[self.slot] = None;
        ring.on_idle();
        // A reconnect may still need the burst. The writer timer returns
        // excess capacity after the short, bounded resume interval.
    }
}

impl Reader {
    pub(crate) fn awaiting_snapshot(&self) -> bool {
        self.waiting_generation.is_some()
    }

    pub(crate) fn resume_cursor(&self) -> Cursor {
        Cursor {
            generation: self.waiting_generation.unwrap_or(self.cursor.generation),
            position: self.cursor.position,
        }
    }

    pub async fn next(&mut self) -> Result<Option<Frame>, &'static str> {
        loop {
            {
                let mut ring = self.ring.lock().unwrap();
                let offset = ring.offset(self.cursor).inspect_err(|reason| {
                    if *reason == "lagged"
                        && ring.positions[self.slot]
                            .is_some_and(|c| c.position == self.cursor.position)
                    {
                        ring.counters.lag_resets = ring.counters.lag_resets.saturating_add(1);
                        // Keep the slot reserved until this reader drops.
                        ring.positions[self.slot] = Some(ring.head);
                    }
                })?;
                // A reader waiting for its first snapshot cannot apply
                // deltas or bootstrap from a disconnected writer backlog.
                // Skip a bounded run without cloning each frame or holding the
                // publisher lock across a whole replay buffer. Keep controls.
                if self.awaiting_snapshot() {
                    let skipped = ring
                        .entries
                        .range(offset..)
                        .take(64)
                        .take_while(|frame| {
                            frame.kind == Kind::Continuation
                                || (frame.kind == Kind::Record
                                    && self.cursor.position < self.interrupted_through)
                        })
                        .count();
                    if skipped != 0 {
                        self.cursor.position += skipped as u64;
                        ring.positions[self.slot] = Some(self.cursor);
                        continue;
                    }
                }
                if let Some(mut frame) = ring.entries.get(offset).cloned() {
                    self.cursor.position += 1;
                    ring.positions[self.slot] = Some(self.cursor);
                    if self.awaiting_snapshot() {
                        match frame.kind {
                            Kind::Continuation => unreachable!("non-seeding rows were skipped"),
                            Kind::Record => self.waiting_generation = None,
                            Kind::Control | Kind::Interrupted => {
                                // Only a pre-snapshot reader needs a different
                                // control cursor. Leave shared frames untouched.
                                drop(ring);
                                let mut value: serde_json::Value =
                                    serde_json::from_slice(&frame.bytes)
                                        .expect("internal live control envelope");
                                value["cursor"] = self.resume_cursor().to_string().into();
                                let mut bytes = value.to_string();
                                bytes.push('\n');
                                frame.bytes = bytes.into();
                            }
                        }
                    }
                    return Ok(Some(frame));
                }
                if ring.closed {
                    return Ok(None);
                }
            }
            // watch remembers notifications between checking the ring and
            // registering the waiter. No per-client event queue is needed.
            if self.changed.changed().await.is_err() {
                return Ok(None);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reach_deadline(hub: &Hub) {
        let mut ring = hub.active().unwrap().ring.lock().unwrap();
        assert_eq!(ring.readers, 0);
        assert!(ring.idle_until.is_some());
        ring.idle_until = Some(Instant::now());
    }

    #[test]
    fn configured_limits_bound_each_mode_and_report_the_publication_span() {
        for (events, bytes) in [
            (15, DEFAULT_BYTES),
            (4097, DEFAULT_BYTES),
            (16, DEFAULT_BYTES - 1),
            (4096, (1 << 20) + 1),
        ] {
            assert!(Limits { events, bytes }.validated().is_err());
        }
        let limits = Limits {
            events: 16,
            bytes: 1 << 20,
        }
        .validated()
        .unwrap();
        let hub = Hub::new(limits);
        let idle = hub.report();
        assert_eq!(idle["limit_events"], 16);
        assert_eq!(idle["limit_bytes"], 1 << 20);
        assert_eq!(idle["retained_events"], 0);
        assert_eq!(idle["retained_ms"], 0);
        let reader = hub.subscribe(None).unwrap();
        for _ in 0..19 {
            hub.interrupted();
        }
        let bytes = {
            let mut ring = reader.ring.lock().unwrap();
            let newest = ring.entries.back().unwrap().published;
            ring.entries.front_mut().unwrap().published = newest - Duration::from_millis(50);
            ring.entries.iter().map(|e| e.bytes.len()).sum::<usize>()
        };
        let full = hub.report();
        assert_eq!(full["retained_bytes"], bytes);
        assert_eq!(full["retained_events"], 16);
        assert_eq!(full["retained_ms"], 50);
        assert_eq!(full["evicted_events"], 3);
        assert_eq!(full["evicted_by_bytes"], 0);
        assert_eq!(full["expired_cursors"], 0);
        assert!(matches!(
            hub.subscribe(Some(reader.cursor)),
            Err(JoinError::Cursor)
        ));
        drop(reader);
        reach_deadline(&hub);
        hub.expire_idle();
        let expired = hub.report();
        assert_eq!(expired["expired_cursors"], 1);
        assert_eq!(expired["evicted_events"], 3);
        assert_eq!(expired["retained_ms"], 0);
        assert_eq!(expired["retained_bytes"], 0);
    }

    #[test]
    fn live_buffer_distinguishes_byte_evictions_from_event_limits() {
        let hub = Hub::new(Limits {
            events: 4096,
            bytes: DEFAULT_BYTES,
        });
        let _reader = hub.subscribe(None).unwrap();
        let trade = crate::model::Record::Trade(crate::exchange::recorded_trades()[0].clone());
        for _ in 0..2048 {
            assert!(hub.provisional(&trade, 60000).is_some());
        }
        let report = hub.report();
        assert!(report["evicted_by_bytes"].as_u64().unwrap() > 0);
        assert_eq!(report["evicted_events"], report["evicted_by_bytes"]);
        assert!(report["retained_bytes"].as_u64().unwrap() <= DEFAULT_BYTES as u64);
    }

    #[tokio::test]
    async fn admitted_books_share_exact_bytes_and_cursors_with_concurrent_controls()
    -> anyhow::Result<()> {
        let schemas: serde_json::Value =
            serde_json::from_str(include_str!("../../web/schemas.json"))?;
        let capture = &schemas["kucoin"]["spot.order_book_l2"]["alternate"]["row"];
        let row: Record = serde_json::from_str(capture.as_str().unwrap())?;
        let expected = serde_json::to_vec(&row)?;
        assert!(expected.len() > 8 * 1024);

        let hub = Hub::default();
        let mut reader = hub.subscribe_book(None, || true).unwrap();
        let mut shared = std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..4 {
                    hub.interrupted();
                }
            });
            (0..4)
                .map(|_| hub.provisional(&row, 60_000).unwrap())
                .collect::<Vec<_>>()
                .into_iter()
        });
        let mut total = 0;
        for position in 1..=8 {
            let frame = reader.next().await.unwrap().unwrap();
            total += frame.bytes.len();
            let event: serde_json::Value = serde_json::from_slice(&frame.bytes)?;
            let cursor = Cursor::parse(event["cursor"].as_str().unwrap()).unwrap();
            assert_eq!(cursor.position, position);
            assert_eq!(event["cursor"], reader.resume_cursor().to_string());
            if frame.is_record() {
                let (data, bytes) = shared.next().unwrap();
                assert_eq!(bytes, frame.bytes.len());
                assert_eq!(data.as_ref(), expected);
                assert!(frame.bytes.as_ptr_range().contains(&data.as_ptr()));
                assert_eq!(event["provisional"], true);
                assert_eq!(event["data"], serde_json::to_value(&row)?);
            }
        }
        assert!(shared.next().is_none());
        assert_eq!(hub.report()["retained_bytes"], total);
        Ok(())
    }

    #[tokio::test]
    async fn l2_handshake_and_control_cursors_still_require_a_snapshot() -> anyhow::Result<()> {
        let schemas: serde_json::Value =
            serde_json::from_str(include_str!("../../web/schemas.json"))?;
        let sample = &schemas["binance"]["spot.order_book_l2"];
        let row = |key: &str| {
            serde_json::from_str::<crate::model::Record>(sample[key]["row"].as_str().unwrap())
        };
        let delta = row("example")?;
        let base = row("alternate")?;
        assert!(delta.is_book_delta() && !base.is_book_delta());

        let hub = Hub::default();
        let ready = hub.subscribe_book(None, || true).unwrap().resume_cursor();
        // Disconnect before the first complete record. The client only
        // has the cursor sent in the ready handshake.
        let mut pending = hub.subscribe_book(Some(ready), || true).unwrap();
        assert!(pending.awaiting_snapshot());
        for _ in 0..65 {
            hub.provisional(&delta, 60_000).unwrap();
        }
        hub.interrupted();
        let control = pending.next().await.unwrap().unwrap();
        let event: serde_json::Value = serde_json::from_slice(&control.bytes)?;
        assert_eq!(event["type"], "interrupted");
        let cursor = Cursor::parse(event["cursor"].as_str().unwrap()).unwrap();
        assert_eq!(cursor.position, ready.position + 66);
        drop(pending);
        hub.provisional(&delta, 60_000).unwrap();
        hub.provisional(&base, 60_000).unwrap();
        let mut resumed = hub.subscribe_book(Some(cursor), || true).unwrap();
        assert!(resumed.awaiting_snapshot());
        let next = resumed.next().await.unwrap().unwrap();
        let event: serde_json::Value = serde_json::from_slice(&next.bytes)?;
        assert_eq!(event["data"]["kind"], "snapshot");
        assert!(!resumed.awaiting_snapshot());
        let applied = Cursor::parse(event["cursor"].as_str().unwrap()).unwrap();
        let active = hub.subscribe_book(Some(applied), || true).unwrap();
        assert!(!active.awaiting_snapshot());
        let fresh = hub.subscribe_book(None, || true).unwrap();
        assert_eq!(active.cursor.position, fresh.cursor.position + 1);
        assert_eq!(
            fresh.replay_through.unwrap().to_string(),
            applied.to_string()
        );
        assert_ne!(
            active.resume_cursor().generation,
            fresh.resume_cursor().generation
        );
        hub.clear();
        assert!(matches!(
            hub.subscribe_book(Some(ready), || true),
            Err(JoinError::Cursor)
        ));
        Ok(())
    }

    fn captured_books()
    -> anyhow::Result<(crate::model::Subscription, Vec<crate::model::Observation>)> {
        let captures: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
        let sample = captures
            .into_iter()
            .find(|v| v["config"]["market"] == "futures" && v["config"]["feed"] == "order_book")
            .unwrap();
        let mut cfg: crate::model::Subscription = serde_json::from_value(sample["config"].clone())?;
        cfg.feed = Feed::OrderBookL2;
        Ok((
            cfg.normalized()?,
            serde_json::from_value(sample["records"].clone())?,
        ))
    }

    #[tokio::test]
    async fn waiting_reconnect_preserves_controls_and_skips_a_retired_snapshot()
    -> anyhow::Result<()> {
        let hub = Hub::default();
        let (cfg, mut rows) = captured_books()?;
        let mut book = super::super::book::Book::new(&cfg, false);
        let sync = super::super::book::SyncStats::default();
        book.project(true, &mut rows[0], None, &sync)?;
        book.disconnected();
        book.project(true, &mut rows[1], None, &sync)?;
        let initial = hub.subscribe_book(None, || false).unwrap().resume_cursor();
        let first = Record::Observation(rows[0].clone());
        assert!(!first.is_book_delta());
        hub.provisional(&first, 60_000).unwrap();
        hub.snapshot(0, false);
        hub.interrupted();
        let mut waiting = hub.subscribe_book(Some(initial), || false).unwrap();
        assert!(waiting.replay_through.is_none());
        assert!(waiting.next().await.unwrap().unwrap().kind == Kind::Control);
        let checkpoint = waiting.resume_cursor();
        assert!(waiting.next().await.unwrap().unwrap().kind == Kind::Interrupted);
        hub.provisional(&Record::Observation(rows[1].clone()), 60_000)
            .unwrap();
        let mut resumed = hub.subscribe_book(Some(checkpoint), || false).unwrap();
        assert!(resumed.next().await.unwrap().unwrap().kind == Kind::Interrupted);
        assert!(resumed.next().await.unwrap().unwrap().kind == Kind::Record);
        assert_eq!(
            resumed.resume_cursor().to_string(),
            resumed.replay_through.unwrap().to_string()
        );
        Ok(())
    }

    #[tokio::test]
    async fn disconnected_writer_backlog_never_seeds_a_new_book_reader() -> anyhow::Result<()> {
        use crate::{
            engine::book::{Book, SyncStats},
            model::IdPolicy,
        };
        let (cfg, mut rows) = captured_books()?;
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path(), &cfg, rows[0].received_ms, IdPolicy::Observation)?;
        let hub = Hub::default();
        let sync = SyncStats::default();
        let mut book = Book::new(&cfg, false);
        let mut existing = hub.subscribe(None).unwrap();
        let cursor = existing.resume_cursor();
        book.project(true, &mut rows[0], None, &sync)?;
        sync.enqueued();
        sync.accepted(false);
        let blocked = sync.writing();
        // The writer is blocked in append while the producer disconnects.
        sync.invalidate(None);
        book.disconnected();
        let mut fresh = hub.subscribe_book(None, || sync.can_replay(true)).unwrap();
        let waiting = fresh.resume_cursor();
        assert!(book.project(true, &mut rows[1], None, &sync)?);
        sync.enqueued();
        sync.accepted(true);
        let old = Record::Observation(rows.remove(0));
        let current = Record::Observation(rows.remove(0));
        assert!(store.append_record(&old)?);
        assert!(hub.written(&store, false, Some(&blocked)));
        drop(blocked);
        assert!(!sync.can_replay(true));
        hub.interrupted();
        let mut resumed = hub.subscribe_book(Some(cursor), || false).unwrap();
        let mut pending = hub.subscribe_book(Some(waiting), || false).unwrap();
        assert!(store.append_record(&current)?);
        assert!(hub.written(&store, false, Some(&sync.writing())));
        assert!(sync.can_replay(true));
        for reader in [&mut existing, &mut resumed] {
            let row = reader.next().await.unwrap().unwrap();
            let event: serde_json::Value = serde_json::from_slice(&row.bytes)?;
            assert_eq!(event["data"], serde_json::to_value(&old)?);
        }
        for reader in [&mut existing, &mut resumed, &mut fresh, &mut pending] {
            let marker = reader.next().await.unwrap().unwrap();
            assert!(marker.kind == Kind::Interrupted);
            assert_eq!(reader.resume_cursor().position, 2);
            let row = reader.next().await.unwrap().unwrap();
            let event: serde_json::Value = serde_json::from_slice(&row.bytes)?;
            assert_eq!(event["data"], serde_json::to_value(&current)?);
            assert_eq!(reader.resume_cursor().position, 3);
            assert!(!reader.awaiting_snapshot());
        }
        Ok(())
    }

    #[tokio::test]
    async fn new_book_readers_replay_the_original_chain_or_wait_for_a_new_seed()
    -> anyhow::Result<()> {
        use crate::{
            engine::book::{Book, SyncStats},
            model::IdPolicy,
        };
        let (cfg, mut rows) = captured_books()?;
        // These consecutive captures quote the same five prices per side.
        // Applying the second set of absolute quantities gives their delta.
        let sync = SyncStats::default();
        let mut book = Book::new(&cfg, false);
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path(), &cfg, rows[0].received_ms, IdPolicy::Observation)?;
        let written = Hub::default();
        let admitted = Hub::default();
        for hub in [&written, &admitted] {
            let cold = hub.subscribe_book(None, || true).unwrap();
            assert!(cold.awaiting_snapshot() && cold.replay_through.is_none());
        }
        let mut expected = Vec::new();
        for (i, row) in rows.iter_mut().enumerate() {
            book.project(i == 0, row, None, &sync)?;
            let record = Record::Observation(row.clone());
            assert_eq!(record.is_book_delta(), i != 0);
            expected.push(serde_json::to_value(&record)?);
            admitted.provisional(&record, cfg.interval_ms()).unwrap();
            assert!(store.append_record(&record)?);
            assert!(written.record(&store, record.is_book_delta()));
        }
        for (hub, provisional) in [(&written, false), (&admitted, true)] {
            let blocked = hub.subscribe_book(None, || false).unwrap();
            assert!(blocked.replay_through.is_none());
            assert_eq!(blocked.cursor.position, 2);
            let mut joined = hub.subscribe_book(None, || true).unwrap();
            let through = joined.replay_through.unwrap();
            assert_eq!(through.position, 2);
            let mut resumed = hub
                .subscribe_book(Some(joined.resume_cursor()), || false)
                .unwrap();
            assert!(resumed.awaiting_snapshot());
            assert_eq!(
                resumed.replay_through.unwrap().to_string(),
                through.to_string()
            );
            hub.snapshot(0, false);
            for row in &expected {
                let frame = joined.next().await.unwrap().unwrap();
                let same = resumed.next().await.unwrap().unwrap();
                assert_eq!(frame.bytes.as_ptr(), same.bytes.as_ptr());
                let event: serde_json::Value = serde_json::from_slice(&frame.bytes)?;
                assert_eq!(&event["data"], row);
                assert_eq!(event["provisional"] == true, provisional);
                assert_eq!(event["cursor"], joined.resume_cursor().to_string());
            }
            assert_eq!(joined.resume_cursor().to_string(), through.to_string());
            // The next join has its own edge and the supplied applied cursor.
            let mut catchup = hub.subscribe_book(Some(through), || false).unwrap();
            assert!(!catchup.awaiting_snapshot());
            assert_eq!(catchup.resume_cursor().to_string(), through.to_string());
            let boundary = catchup.replay_through.unwrap();
            assert_eq!(boundary.position, through.position + 1);
            assert!(!catchup.next().await.unwrap().unwrap().is_record());
            assert_eq!(catchup.resume_cursor().to_string(), boundary.to_string());
            assert!(
                hub.subscribe_book(Some(boundary), || false)
                    .unwrap()
                    .replay_through
                    .is_none()
            );
            let control = joined.next().await.unwrap().unwrap();
            assert!(!control.is_record());
            assert!(
                hub.subscribe_book(None, || true)
                    .unwrap()
                    .replay_through
                    .is_some()
            );
            hub.interrupted();
            assert!(
                hub.subscribe_book(None, || true)
                    .unwrap()
                    .replay_through
                    .is_none()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn evicted_baseline_never_bootstraps_from_a_partial_book() -> anyhow::Result<()> {
        let schemas: serde_json::Value =
            serde_json::from_str(include_str!("../../web/schemas.json"))?;
        let sample = &schemas["binance"]["spot.order_book_l2"];
        let seed: Record = serde_json::from_str(sample["alternate"]["row"].as_str().unwrap())?;
        let hub = Hub::new(Limits {
            events: 16,
            bytes: DEFAULT_BYTES,
        });
        let _first = hub.subscribe_book(None, || true).unwrap();
        hub.provisional(&seed, 60_000).unwrap();
        for _ in 1..16 {
            hub.snapshot(0, false);
        }
        let mut slow = hub.subscribe_book(None, || true).unwrap();
        assert!(slow.replay_through.is_some());
        hub.snapshot(0, false);
        assert!(matches!(slow.next().await, Err("lagged")));
        let fresh = hub.subscribe_book(None, || true).unwrap();
        assert!(fresh.replay_through.is_none() && fresh.awaiting_snapshot());
        hub.provisional(&seed, 60_000).unwrap();
        let latest = hub.subscribe_book(None, || true).unwrap();
        assert_eq!(latest.cursor.position, fresh.cursor.position);
        assert_eq!(
            latest.replay_through.unwrap().position,
            fresh.cursor.position + 1
        );
        hub.clear();
        let reset = hub.subscribe_book(None, || true).unwrap();
        assert!(reset.replay_through.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn only_the_last_disconnect_starts_the_reconnect_grace() {
        let hub = Hub::default();
        let first = hub.subscribe(None).unwrap();
        let mut other = hub.subscribe(None).unwrap();
        drop(first);
        hub.expire_idle();
        assert!(other.ring.lock().unwrap().idle_until.is_none());
        hub.interrupted();
        assert!(other.next().await.unwrap().is_some());
        let checkpoint = other.cursor;
        drop(other);
        hub.interrupted();
        hub.expire_idle();
        let mut resumed = hub.subscribe(Some(checkpoint)).unwrap();
        assert!(resumed.ring.lock().unwrap().idle_until.is_none());
        assert!(resumed.next().await.unwrap().is_some());
        assert_eq!(resumed.cursor.position, checkpoint.position + 1);
        drop(resumed);

        // The timer reclaims the allocation even with no further market data.
        reach_deadline(&hub);
        let bus = hub.active().unwrap();
        hub.expire_idle();
        assert!(hub.active().is_none());
        hub.interrupted();
        bus.send(0, || Kind::Control, |_, _| panic!("retired publisher"));
        {
            let ring = bus.ring.lock().unwrap();
            assert_eq!(ring.entries.capacity(), 0);
            assert_eq!(ring.bytes, 0);
            assert_eq!(ring.head.position, 0);
        }
        assert!(matches!(
            hub.subscribe(Some(checkpoint)),
            Err(JoinError::Cursor)
        ));
        assert!(hub.active().is_none());
        let mut fresh = hub.subscribe(None).unwrap();
        assert_ne!(checkpoint.generation, fresh.cursor.generation);
        hub.interrupted();
        hub.close();
        assert!(fresh.next().await.unwrap().is_some());
        drop(fresh);
        assert_eq!(bus.ring.lock().unwrap().entries.capacity(), 0);
    }

    #[test]
    fn delayed_timer_cannot_extend_a_cursor_or_clear_a_new_reader() {
        let hub = Hub::default();
        let old = hub.subscribe(None).unwrap().cursor;
        reach_deadline(&hub);
        assert!(matches!(hub.subscribe(Some(old)), Err(JoinError::Cursor)));
        assert!(hub.active().is_none());
        drop(hub.subscribe(None).unwrap());
        reach_deadline(&hub);
        let fresh = std::thread::scope(|scope| {
            scope.spawn(|| hub.expire_idle());
            hub.subscribe(None).unwrap()
        });
        hub.interrupted();
        let ring = fresh.ring.lock().unwrap();
        assert_eq!(ring.readers, 1);
        assert_eq!(ring.offset(fresh.cursor), Ok(0));
        assert_eq!(ring.entries.len(), 1);
    }

    #[tokio::test]
    async fn replay_is_exclusive_bounded_and_generation_scoped() {
        let hub = Hub::default();
        hub.interrupted();
        assert!(hub.0.get().is_none());
        let mut slow = hub.subscribe(None).unwrap();
        let original = slow.cursor;
        let mut future = original;
        future.position += 1;
        assert!(matches!(
            hub.subscribe(Some(future)),
            Err(JoinError::Cursor)
        ));
        assert_eq!(hub.report()["expired_cursors"], 0);
        assert!(Cursor::parse(&format!("{original}0")).is_err());
        for _ in 0..=DEFAULT_EVENTS {
            hub.interrupted();
        }
        assert_eq!(hub.report()["max_pending_events"], DEFAULT_EVENTS + 1);
        assert!(matches!(slow.next().await, Err("lagged")));
        assert_eq!(hub.report()["lag_resets"], 1);
        assert!(matches!(
            hub.subscribe(Some(original)),
            Err(JoinError::Cursor)
        ));
        // Position one is gone, but the next event is still available.
        let oldest = Cursor::parse(&future.to_string()).unwrap();
        let mut resumed = hub.subscribe(Some(oldest)).unwrap();
        assert!(resumed.next().await.unwrap().is_some());
        assert_eq!(resumed.cursor.position, 2);
        hub.clear();
        assert!(matches!(resumed.next().await, Err("cleared")));
        assert!(matches!(
            hub.subscribe(Some(oldest)),
            Err(JoinError::Cursor)
        ));
        assert_eq!(hub.report()["expired_cursors"], 1);
        assert_eq!(hub.report()["lag_resets"], 1);
        assert_eq!(hub.report()["evicted_events"], 1);
        let mut fresh = hub.subscribe(None).unwrap();
        hub.interrupted();
        hub.close();
        assert!(fresh.next().await.unwrap().is_some());
        assert!(fresh.next().await.unwrap().is_none());
        assert!(matches!(
            hub.subscribe(None),
            Err(JoinError::WriterUnavailable)
        ));
    }

    #[tokio::test]
    async fn byte_budget_can_expire_a_cursor_before_the_event_limit() {
        let hub = Hub::default();
        let mut reader = hub.subscribe(None).unwrap();
        let bytes = include_bytes!("../../tests/data/market-records.json");
        for _ in 0..=DEFAULT_BYTES / bytes.len() {
            hub.active().unwrap().send(
                bytes.len(),
                || Kind::Record,
                |out, _| out.extend_from_slice(bytes),
            );
        }
        assert!(matches!(reader.next().await, Err("lagged")));
        let ring = reader.ring.lock().unwrap();
        assert!(ring.bytes <= DEFAULT_BYTES);
        assert_eq!(ring.entries.len(), DEFAULT_BYTES / (bytes.len() + 1));
    }
}
