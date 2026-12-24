//! Opaque IDs identify fills, never a numerical distance. The writer records
//! both ends of an interruption. Only a continuous history between those
//! exact keys can verify the interval.
use super::{
    Command, Stats,
    recovery::{DISK, set_status},
};
use crate::{
    model::{Exchange, HistoryMode, Interruption, Snapshot, Subscription, Trade, TradeKey},
    storage::{reconcile, repair},
};
use anyhow::{Context, Result};
use reconcile::stage::{History, LAG_RETRIES_MS, MAX_FILLS, load_stage};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    task::spawn_blocking,
    time::sleep,
};

// A reconnect packet may outlive the writer FIFO by several REST retries.
// Never retain writer permits while waiting for the first live fill. It
// needs the same admission budget to reach the writer and identify the gap.
const STREAM_REPLAY_BYTES: usize = 1 << 20;
const MAX_REPLAYS: usize = 16;
static REPLAY_BYTES: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(8 << 20)));

struct Packet {
    rows: Vec<Trade>,
    _stream: OwnedSemaphorePermit,
    _process: OwnedSemaphorePermit,
}

#[derive(Default)]
pub(super) struct Replays {
    budget: Option<Arc<Semaphore>>,
    pending: Option<Packet>,
    entries: Vec<(u64, Interruption, Arc<Packet>)>,
}

impl Replays {
    pub(super) fn interrupt(&mut self) {
        // Only a packet that never saw its first live fill is obsolete.
        self.pending = None;
    }

    pub(super) fn clear(&mut self) {
        self.interrupt();
        self.entries.clear();
    }

    pub(super) fn offer(&mut self, rows: Vec<Trade>, bytes: usize) {
        self.interrupt();
        if rows.is_empty() {
            return;
        }
        let budget = self
            .budget
            .get_or_insert_with(|| Arc::new(Semaphore::new(STREAM_REPLAY_BYTES)));
        if self.entries.len() < MAX_REPLAYS
            && let Ok(size) = u32::try_from(bytes)
            && let Ok(stream) = budget.clone().try_acquire_many_owned(size)
            && let Ok(process) = REPLAY_BYTES.clone().try_acquire_many_owned(size)
        {
            self.pending = Some(Packet {
                rows,
                _stream: stream,
                _process: process,
            });
        } else {
            tracing::warn!(
                bytes,
                "Reconnect replay budget full, checking this gap with REST only"
            );
        }
    }

    // A suspended source can stay offline until ordinary expiry. Release
    // any packet whose archive disappeared even with no recovery task.
    pub(super) fn retire(&mut self, sealed: &[Snapshot], active: Option<u64>) {
        self.entries.retain(|(start, _, _)| {
            active == Some(*start) || sealed.binary_search_by_key(start, |s| s.start_ms).is_ok()
        });
    }

    pub(super) fn attach(&mut self, start: u64, gap: &Interruption) {
        if let Some(packet) = self.pending.take() {
            self.entries.push((start, gap.clone(), Arc::new(packet)));
        }
    }

    // Borrow without removing. A delayed response, failed stage or failed
    // publication must leave the original packet available on the next try.
    fn packet(&self, start: u64, gap: &Interruption) -> Option<Arc<Packet>> {
        self.entries
            .iter()
            .find(|(s, g, _)| *s == start && g == gap)
            .map(|(_, _, p)| p.clone())
    }

    fn finish(&mut self, start: u64, gap: &Interruption) {
        self.entries.retain(|(s, g, _)| *s != start || g != gap);
    }
}

fn matches(t: &Trade, key: &TradeKey) -> bool {
    t.trade_ms == key.trade_ms && t.id == key.id
}

enum Next {
    Page,
    Finish,
    Retry,
}

// The first row must match the last row of the preceding page, or the
// live boundary on the first request. A smaller cursor alone proves neither.
fn append_page(history: &mut History, page: Vec<Trade>) -> Next {
    let cursor = history.rows.last().map(Trade::key);
    let anchor = cursor.as_ref().unwrap_or(&history.gap.after);
    if !page.first().is_some_and(|t| matches(t, anchor)) {
        // Retain useful observations while waiting for the replica to catch
        // up. Without the overlap neither edge's tied fills are safe.
        let lower = history.gap.before.trade_ms;
        let upper = anchor.trade_ms;
        history.rows.extend(
            page.into_iter()
                .filter(|t| t.trade_ms > lower && t.trade_ms < upper)
                .take(MAX_FILLS - history.rows.len()),
        );
        return Next::Retry;
    }
    if page.len() == 1 {
        return Next::Retry;
    }
    history.anchored = true;
    for t in page.into_iter().skip(1) {
        if matches(&t, &history.gap.before) {
            history.complete = true;
            return Next::Finish;
        }
        if t.trade_ms < history.gap.before.trade_ms || history.rows.len() == MAX_FILLS {
            return Next::Finish;
        }
        history.rows.push(t);
    }
    Next::Page
}

async fn paged(
    adapter: &dyn Exchange,
    cfg: &Subscription,
    gap: &Interruption,
    stored: Option<History>,
) -> Result<History> {
    let mut history = History::new(gap);
    // A 100-row response now includes one overlap. Leave room for both
    // boundaries without exceeding the existing 4,000-fill storage budget.
    for _ in 0..41 {
        let cursor = history.rows.last().map_or(&gap.after.id, |t| &t.id);
        let page = adapter
            .history_with_anchor(cfg, cursor)
            .await
            .context(HistoryRequest)?;
        match append_page(&mut history, page) {
            Next::Page => (),
            Next::Finish => break,
            Next::Retry => {
                let index = retry_index(&stored);
                history.retry = (index < LAG_RETRIES_MS.len()).then_some(index);
                break;
            }
        }
    }
    Ok(retain_earlier(history.finish()?, stored))
}

// A reconnect replay can extend the public REST tail. Join pages only on
// an exact native key. Never sort hash IDs or assume a timestamp is unique.
fn recent(gap: &Interruption, page: Vec<Trade>, replay: &[Trade]) -> Result<History> {
    bounded_recent(gap, page, replay, MAX_FILLS)
}

fn bounded_recent(
    gap: &Interruption,
    mut page: Vec<Trade>,
    replay: &[Trade],
    limit: usize,
) -> Result<History> {
    let mut history = History::new(gap);
    let upper = page.iter().position(|t| matches(t, &gap.after));
    if let Some(index) = upper {
        page.drain(..=index);
    } else {
        page.retain(|t| t.trade_ms < gap.after.trade_ms);
    }
    let mut connected = upper.is_some();
    if !replay.is_empty() && !page.iter().any(|t| matches(t, &gap.before)) {
        if let Some(index) = page.last().and_then(|last| {
            replay
                .iter()
                .position(|t| t.trade_ms == last.trade_ms && t.id == last.id)
        }) {
            page.extend_from_slice(&replay[index + 1..]);
        } else {
            connected = false;
            page.extend_from_slice(replay);
            page.sort_by_key(|t| std::cmp::Reverse(t.trade_ms));
        }
    }
    let mut seen = HashSet::new();
    for t in page {
        if matches(&t, &gap.before) {
            history.complete = connected;
            break;
        }
        if t.trade_ms < gap.before.trade_ms {
            break;
        }
        if t.trade_ms > gap.after.trade_ms || (upper.is_none() && t.trade_ms == gap.after.trade_ms)
        {
            continue;
        }
        if seen.insert(t.key()) {
            // A merged page can exceed the cap even when both sources
            // respect it. Only seeing the lower anchor can certify the join.
            if history.rows.len() >= limit {
                break;
            }
            history.rows.push(t);
        }
    }
    history.finish()
}

fn retry_index(stored: &Option<History>) -> usize {
    stored.as_ref().and_then(|h| h.retry).map_or(0, |i| i + 1)
}

fn recent_attempt(
    gap: &Interruption,
    page: Vec<Trade>,
    replay: &[Trade],
    stored: Option<History>,
) -> Result<History> {
    let index = retry_index(&stored);
    // A page spanning the expected timestamp may still gain the exact key
    // during the first few checks. Extend the wait only for a lagging tail.
    let lagging = page
        .first()
        .is_none_or(|t| t.trade_ms <= gap.after.trade_ms);
    let rolled = page.last().is_some_and(|t| t.trade_ms > gap.after.trade_ms);
    let retry = (lagging || (index < 3 && !rolled))
        && index < LAG_RETRIES_MS.len()
        && !page.iter().any(|t| matches(t, &gap.after));
    let mut history = recent(gap, page, replay)?;
    history.retry = (retry && history.rows.len() < MAX_FILLS).then_some(index);
    Ok(retain_earlier(history, stored))
}

fn retain_earlier(mut history: History, stored: Option<History>) -> History {
    if let Some(previous) = stored
        && !previous.rows.is_empty()
    {
        // The latest page may already have dropped the first recovered
        // trades. Preserve distinct native keys, but never certify a join
        // solely from time overlap or a union of disconnected responses.
        let mut new_keys: HashSet<_> = history.rows.iter().map(Trade::key).collect();
        let mut older = previous.rows;
        let mut missing = false;
        for row in &older {
            missing |= !new_keys.remove(&row.key());
        }
        if missing {
            history.complete = false;
            // Keep the original order of previously observed simultaneous
            // trades, including keys repeated in the later response.
            older.extend(
                history
                    .rows
                    .into_iter()
                    .filter(|t| new_keys.contains(&t.key())),
            );
            older.sort_by_key(|t| t.trade_ms);
            older.retain(|t| t.trade_ms > history.gap.before.trade_ms);
            older.truncate(MAX_FILLS);
            history.rows = older;
        }
    }
    history
}

struct Job {
    start: u64,
    gap: Interruption,
    closed: Option<(Snapshot, Option<Snapshot>)>,
}

// Preserve whether an error came from a venue, even when wrapped. Disk
// backoff alone should not suppress the independent freshness probe.
#[derive(Debug)]
struct HistoryRequest;

impl std::fmt::Display for HistoryRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Trade history request failed")
    }
}

#[derive(Default)]
struct Progress {
    local_retry: bool,
    staged: bool,
    retry_at: Option<Instant>,
    failures: u32,
    error: Option<String>,
    start: u64,
}

fn waiting(stats: &Stats, work: &HashMap<Interruption, Progress>) -> Option<Instant> {
    // The most severe error can be local even while another gap is still
    // waiting for the exchange. Inspect all deadlines before taking the lock.
    let mut retry: Option<Instant> = None;
    let mut blocked: Option<&Progress> = None;
    let mut local_only = true;
    for progress in work.values() {
        let Some(at) = progress.retry_at else {
            continue;
        };
        retry = Some(retry.map_or(at, |previous| previous.min(at)));
        local_only &= progress.local_retry;
        if blocked
            .is_none_or(|p| (progress.failures, progress.retry_at) >= (p.failures, p.retry_at))
        {
            blocked = Some(progress);
        }
    }
    match blocked {
        Some(p) => stats.recovery.lock().unwrap().update(
            if p.failures >= 3 {
                "unavailable"
            } else {
                "retrying"
            },
            p.error.clone(),
            local_only,
        ),
        None => set_status(
            stats,
            if work.is_empty() { "idle" } else { "pending" },
            None,
        ),
    }
    retry
}

fn choose(stats: &Stats, work: &mut HashMap<Interruption, Progress>) -> Option<Job> {
    // Pin immutable handles briefly. Repeated Vec::contains for each
    // staged gap used to hold the writer lock for quadratic work.
    let (active, sealed, pending_count, has_packets) = {
        let cache = stats.cache.lock().unwrap();
        (
            cache.active_checks.clone(),
            cache.snapshots.clone(),
            cache.pending_checks,
            !cache.replays.entries.is_empty(),
        )
    };
    if has_packets || !work.is_empty() {
        let mut pending = HashSet::with_capacity(
            pending_count + active.as_ref().map_or(0, |(_, checks)| checks.len()),
        );
        if let Some((start, checks)) = &active {
            pending.extend(checks.iter().map(|gap| (*start, gap)));
        }
        if pending_count > 0 {
            for window in sealed.iter() {
                pending.extend(
                    window
                        .interruptions
                        .iter()
                        .map(|gap| (window.start_ms, gap)),
                );
            }
        }
        work.retain(|gap, p| pending.contains(&(p.start, gap)));
        if has_packets {
            let mut cache = stats.cache.lock().unwrap();
            // A newer cache may contain a new gap and its replay packet.
            // Never prune that packet against the preceding generation.
            let unchanged = match (&active, &cache.active_checks) {
                (None, None) => true,
                (Some((a, old)), Some((b, current))) => a == b && Arc::ptr_eq(old, current),
                _ => false,
            };
            if unchanged && Arc::ptr_eq(&sealed, &cache.snapshots) {
                cache
                    .replays
                    .entries
                    .retain(|(start, gap, _)| pending.contains(&(*start, gap)));
            }
        }
    }
    let ready = |gap: &Interruption, closed: bool| {
        work.get(gap).is_none_or(|p| {
            (closed || !p.staged) && p.retry_at.is_none_or(|at| at <= Instant::now())
        })
    };
    if let Some((start, checks)) = &active
        && let Some(gap) = checks.iter().rev().find(|g| ready(g, false))
    {
        return Some(Job {
            start: *start,
            gap: gap.clone(),
            closed: None,
        });
    }
    if pending_count != 0 {
        for (i, s) in sealed.iter().enumerate().rev() {
            if let Some(gap) = s.interruptions.iter().find(|g| ready(g, true)) {
                let previous = i.checked_sub(1).map(|i| sealed[i].clone());
                return Some(Job {
                    start: s.start_ms,
                    gap: gap.clone(),
                    closed: Some((s.clone(), previous)),
                });
            }
        }
    }
    None
}

struct Service {
    space: repair::Space,
    dir: PathBuf,
    cfg: Subscription,
    adapter: Arc<dyn Exchange>,
    tx: mpsc::Sender<Command>,
}

enum Check {
    Staged(Option<Duration>),
    Ready(reconcile::Segment),
}

impl Job {
    fn keys(&self, work: &HashMap<Interruption, Progress>) -> Vec<Interruption> {
        let mut keys = vec![self.gap.clone()];
        let Some((snapshot, _)) = &self.closed else {
            return keys;
        };
        // Retry failed checks in isolation. A bad anchor or stage must not
        // keep other interruptions in the same archive from completing.
        if work.get(&self.gap).is_some_and(|p| p.failures != 0) {
            return keys;
        }
        let now = Instant::now();
        for gap in snapshot
            .interruptions
            .iter()
            .skip_while(|g| **g != self.gap)
            .skip(1)
        {
            if work
                .get(gap)
                .is_some_and(|p| p.failures != 0 || p.retry_at.is_some_and(|at| at > now))
                || keys.contains(gap)
            {
                continue;
            }
            keys.push(gap.clone());
            if keys.len() == reconcile::MAX_CHECKS {
                break;
            }
        }
        keys
    }
}

impl Progress {
    fn failed(&mut self, cfg: &Subscription, error: &anyhow::Error) {
        if let Some(until) = super::throttle_deadline(error) {
            self.local_retry = false;
            self.retry_at = Some(until);
            self.error = Some(format!("{error:#}"));
            return;
        }
        self.local_retry = !error.is::<HistoryRequest>();
        self.failures = self.failures.saturating_add(1);
        let delay = match self.failures {
            1 => 1,
            2 => 5,
            3 => 30,
            _ => 300,
        };
        self.retry_at = Some(Instant::now() + Duration::from_secs(delay));
        let message = format!("{error:#}");
        tracing::warn!(stream=%cfg.id(),%message,"Trade history check failed");
        self.error = Some(message);
    }
}

impl Service {
    async fn check(
        &self,
        start: u64,
        key: &Interruption,
        closed: bool,
        replay: &[Trade],
        recent_page: Option<&mut Option<Vec<Trade>>>,
    ) -> Result<Check> {
        let stage = reconcile::stage_path(&self.dir.join(start.to_string()), key);
        let active = (!closed).then(|| reconcile::stage_path(&self.dir.join("current"), key));
        let gap = key.clone();
        let stream = self.cfg.id();
        let stored = spawn_blocking(move || {
            // The writer may rotate the directory between selection and read.
            if let Some(path) = active
                && let Some(saved) = load_stage(&path, &stream, start, &gap)?
            {
                return Ok(Some(saved));
            }
            load_stage(&stage, &stream, start, &gap)
        })
        .await??;
        let is_paged =
            self.adapter.history_mode(self.cfg.market, self.cfg.feed) == HistoryMode::Paged;
        let history = match stored {
            Some(history)
                if history.retry.is_none()
                    && (!is_paged || history.anchored || !history.complete) =>
            {
                history
            }
            _ if key.before.trade_ms > key.after.trade_ms => History::new(key),
            pending if is_paged => paged(&*self.adapter, &self.cfg, key, pending).await?,
            pending => {
                // A latest-only REST page can answer several independent
                // checks. Never share pages across streams or retry rounds.
                let page = match recent_page {
                    Some(Some(page)) => page.clone(),
                    cache => {
                        let page = self
                            .adapter
                            .history(&self.cfg, None)
                            .await
                            .context(HistoryRequest)?;
                        if let Some(cache) = cache {
                            *cache = Some(page.clone());
                        }
                        page
                    }
                };
                recent_attempt(key, page, replay, pending)?
            }
        };
        let retry = history
            .retry
            .map(|n| Duration::from_millis(LAG_RETRIES_MS[n]));
        if closed && retry.is_none() {
            return Ok(Check::Ready(reconcile::Segment {
                gap: history.gap,
                rows: history.rows,
                complete: history.complete,
            }));
        }
        let stream = self.cfg.id();
        let bytes = spawn_blocking(move || history.encode(&stream, start)).await??;
        let (reply, done) = oneshot::channel();
        self.tx
            .send(Command::Stage {
                start,
                gap: key.clone(),
                claim: self.space.claim(bytes.len() as u64)?,
                bytes,
                reply,
            })
            .await
            .context("Writer closed")?;
        done.await??;
        Ok(Check::Staged(retry))
    }

    async fn publish(
        &self,
        snapshot: Snapshot,
        previous: Option<Snapshot>,
        segments: Vec<reconcile::Segment>,
    ) -> Result<bool> {
        let dir = self.dir.clone();
        let permit = DISK.acquire().await?;
        let space = self.space.clone();
        let start = snapshot.start_ms;
        let checks = segments.len();
        let (segments, watch) = spawn_blocking(move || {
            let watch = reconcile::Watch::new(&segments);
            (segments, watch)
        })
        .await?;
        let (reply, done) = oneshot::channel();
        self.tx
            .send(Command::CaptureLater {
                start,
                watch,
                reply,
            })
            .await
            .context("Writer closed")?;
        let Some(later) = done.await?? else {
            return Ok(false);
        };
        let revision = spawn_blocking(move || {
            let _permit = permit;
            reconcile::prepare_guarded(&dir, &snapshot, previous.as_ref(), segments, &space, later)
        })
        .await??;
        let added = revision.snapshot.recovered - revision.base_recovered;
        let (reply, done) = oneshot::channel();
        self.tx
            .send(Command::Repair(Box::new(revision), reply))
            .await
            .context("Writer closed")?;
        let committed = done.await??;
        if committed {
            tracing::info!(stream=%self.cfg.id(), start, checks, added, "Checked interrupted trade history");
        }
        Ok(committed)
    }

    async fn process(&self, job: Job, stats: &Stats, work: &mut HashMap<Interruption, Progress>) {
        let keys = job.keys(work);
        let share = keys.len() > 1;
        let mut recent_page = None;
        let mut segments = Vec::new();
        let mut pending = Vec::new();
        let mut retained = 0;
        let started = Instant::now();
        for (index, key) in keys.into_iter().enumerate() {
            // Bound additional retained capacity before starting the next
            // check. Return to active-window work after a slow REST request.
            if retained >= MAX_FILLS / 4
                || (index != 0 && started.elapsed() >= Duration::from_secs(1))
            {
                break;
            }
            let progress = work.entry(key.clone()).or_insert_with(|| Progress {
                start: job.start,
                ..Default::default()
            });
            let replay = stats.cache.lock().unwrap().replays.packet(job.start, &key);
            match self
                .check(
                    job.start,
                    &key,
                    job.closed.is_some(),
                    replay.as_ref().map_or(&[], |packet| packet.rows.as_slice()),
                    share.then_some(&mut recent_page),
                )
                .await
            {
                Ok(Check::Ready(segment)) => {
                    retained += segment.rows.capacity();
                    pending.push(key);
                    segments.push(segment);
                }
                Ok(Check::Staged(None)) => {
                    stats.cache.lock().unwrap().replays.finish(job.start, &key);
                    progress.error = None;
                    progress.staged = true;
                    progress.retry_at = None;
                }
                Ok(Check::Staged(Some(delay))) => {
                    progress.local_retry = false;
                    progress.failures = 0;
                    progress.retry_at = Some(Instant::now() + delay);
                    progress.error =
                        Some("Trade history does not cover the requested boundary yet.".into());
                }
                Err(error) => {
                    progress.failed(&self.cfg, &error);
                    break;
                }
            }
        }
        drop(recent_page);
        if !segments.is_empty()
            && let Some((snapshot, previous)) = job.closed
        {
            let result = self.publish(snapshot, previous, segments).await;
            let folder = self.dir.join(job.start.to_string());
            for key in pending {
                if matches!(result, Ok(true)) {
                    work.remove(&key);
                    stats.cache.lock().unwrap().replays.finish(job.start, &key);
                    let _ = tokio::fs::remove_file(reconcile::stage_path(&folder, &key)).await;
                } else if let Err(error) = &result {
                    work.get_mut(&key).unwrap().failed(&self.cfg, error);
                }
            }
        }
    }
}

pub(super) async fn run(
    dir: PathBuf,
    cfg: Subscription,
    adapter: Arc<dyn Exchange>,
    tx: mpsc::Sender<Command>,
    stats: Arc<Stats>,
    budget: repair::Budget,
) {
    let (space, _cancel) = budget.session();
    let service = Service {
        space,
        dir,
        cfg,
        adapter,
        tx,
    };
    let mut work = HashMap::new();
    while !service.tx.is_closed() {
        let Some(job) = choose(&stats, &mut work) else {
            let retry = waiting(&stats, &work);
            tokio::select! {
                _ = stats.wake.notified() => (),
                _ = sleep(retry.map_or(Duration::ZERO, |t| t.saturating_duration_since(Instant::now()))), if retry.is_some() => (),
                _ = service.tx.closed() => return,
            }
            continue;
        };
        set_status(&stats, "fetching", None);
        service.process(job, &stats, &mut work).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reconcile::stage::MAX_BYTES;
    use serde::Deserialize;
    use std::fs;

    #[derive(Deserialize)]
    struct Capture {
        stream: String,
        start_ms: u64,
        trades: Vec<Trade>,
    }

    fn capture() -> Result<Capture> {
        let captures: Vec<Capture> =
            serde_json::from_str(include_str!("../../../tests/data/venue-trades.json"))?;
        captures
            .into_iter()
            .find(|s| s.stream.starts_with("hyperliquid-"))
            .context("Missing Hyperliquid capture")
    }

    #[tokio::test]
    async fn reconnect_packets_survive_independent_retries_and_charge_until_last_use() -> Result<()>
    {
        use super::super::{admission::replay_bytes, write_loop};
        use crate::{
            model::{Feed, IdPolicy, Market, Record},
            storage::Store,
        };

        let data = capture()?;
        let cfg = Subscription {
            exchange: "hyperliquid".into(),
            market: Market::Futures,
            symbol: "BTCUSD".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: None,
            update_ms: None,
        };
        let dir = tempfile::tempdir()?;
        let store = Store::open(dir.path(), &cfg, data.start_ms, IdPolicy::Opaque)?;
        let stats = Arc::new(Stats::new(&store));
        let page = |from: usize, to: usize| {
            data.trades[from..to]
                .iter()
                .rev()
                .cloned()
                .map(|mut t| {
                    t.recovered = true;
                    t
                })
                .collect::<Vec<_>>()
        };
        let row = |i: usize| Command::recorded(Record::Trade(data.trades[i].clone()));
        let (tx, rx) = mpsc::channel(8);
        tx.try_send(row(0)).unwrap();
        let writer = Arc::new(Semaphore::new(STREAM_REPLAY_BYTES));
        let mut sizes = Vec::new();
        for (from, to) in [(0, 2), (2, 5)] {
            let rows = page(from, to);
            let size = replay_bytes(&rows);
            sizes.push(size);
            let permit = writer.clone().try_acquire_many_owned(size as u32)?;
            tx.try_send(Command::Interrupted).unwrap();
            tx.try_send(Command::Replay(rows, size, permit)).unwrap();
            tx.try_send(row(to)).unwrap();
        }
        let (cursor, _cursor_rx) = oneshot::channel();
        let (ack, done) = oneshot::channel();
        tx.try_send(Command::Control(
            super::super::Control::Suspend(cursor),
            ack,
        ))
        .unwrap();
        drop(tx);
        write_loop(store, rx, &stats).await?;
        done.await?;
        assert_eq!(writer.available_permits(), STREAM_REPLAY_BYTES);

        let mut work = HashMap::new();
        let second = choose(&stats, &mut work).unwrap();
        assert_eq!(second.gap.after, data.trades[5].key());
        work.insert(
            second.gap.clone(),
            Progress {
                start: second.start,
                retry_at: Some(Instant::now() + Duration::from_secs(60)),
                ..Default::default()
            },
        );
        let first = choose(&stats, &mut work).unwrap();
        assert_eq!(first.gap.after, data.trades[2].key());
        let mut cache = stats.cache.lock().unwrap();
        let replays = &mut cache.replays;
        let budget = replays.budget.clone().unwrap();
        assert_eq!(
            budget.available_permits(),
            STREAM_REPLAY_BYTES - sizes[0] - sizes[1]
        );
        let a = replays.packet(first.start, &first.gap).unwrap();
        let b = replays.packet(second.start, &second.gap).unwrap();
        assert!(recent(&first.gap, page(1, 3), &a.rows)?.complete);
        let lagging = recent_attempt(&second.gap, vec![], &b.rows, None)?;
        assert_eq!(lagging.retry, Some(0));
        drop(b);
        replays.finish(first.start, &first.gap);
        assert_eq!(
            budget.available_permits(),
            STREAM_REPLAY_BYTES - sizes[0] - sizes[1]
        );
        drop(a);
        assert_eq!(budget.available_permits(), STREAM_REPLAY_BYTES - sizes[1]);
        let b = replays.packet(second.start, &second.gap).unwrap();
        assert!(recent_attempt(&second.gap, page(4, 6), &b.rows, Some(lagging))?.complete);
        drop(b);
        replays.clear();
        assert_eq!(budget.available_permits(), STREAM_REPLAY_BYTES);
        Ok(())
    }

    #[test]
    fn replay_budget_counts_spare_capacity_and_never_evicts_pending_checks() -> Result<()> {
        use super::super::admission::replay_bytes;
        let data = capture()?;
        let gap = Interruption {
            before: data.trades[0].key(),
            after: data.trades[2].key(),
        };
        let mut replays = Replays::default();
        let rows = data.trades[..2].to_vec();
        let size = replay_bytes(&rows);
        replays.offer(rows, size);
        replays.attach(data.start_ms, &gap);
        let mut oversized = Vec::with_capacity(STREAM_REPLAY_BYTES / size_of::<Trade>() + 1);
        oversized.push(data.trades[1].clone());
        let required = replay_bytes(&oversized);
        assert!(required > STREAM_REPLAY_BYTES);
        replays.offer(oversized, required);
        assert!(replays.pending.is_none());
        assert!(replays.packet(data.start_ms, &gap).is_some());
        assert_eq!(
            replays.budget.unwrap().available_permits(),
            STREAM_REPLAY_BYTES - size
        );
        Ok(())
    }

    #[test]
    fn paged_recovery_requires_both_boundaries_and_every_page_overlap() -> Result<()> {
        let mut fills = capture()?.trades;
        for t in &mut fills {
            t.recovered = true;
        }
        let gap = Interruption {
            before: fills[0].key(),
            after: fills[5].key(),
        };
        let page =
            |from: usize, to: usize| fills[from..to].iter().rev().cloned().collect::<Vec<_>>();
        let mut history = History::new(&gap);
        assert!(matches!(append_page(&mut history, vec![]), Next::Retry));
        // A lagging page can already contain the lower key.
        assert!(matches!(append_page(&mut history, page(0, 5)), Next::Retry));
        assert!(!history.complete && !history.anchored);
        let lagging = history.finish()?;
        assert!(!lagging.rows.is_empty());
        let mut history = History::new(&gap);
        assert!(matches!(append_page(&mut history, page(4, 6)), Next::Page));
        assert!(history.anchored);
        assert_eq!(fills[3].trade_ms, fills[4].trade_ms);
        assert!(matches!(append_page(&mut history, page(0, 4)), Next::Retry));
        assert!(!history.complete);
        let mut history = History::new(&gap);
        assert!(matches!(append_page(&mut history, page(4, 6)), Next::Page));
        assert!(matches!(
            append_page(&mut history, page(0, 5)),
            Next::Finish
        ));
        let history = retain_earlier(history.finish()?, Some(lagging));
        assert!(history.complete && history.anchored);
        assert_eq!(
            history.rows.iter().map(Trade::key).collect::<Vec<_>>(),
            fills[1..5].iter().map(Trade::key).collect::<Vec<_>>()
        );
        Ok(())
    }

    #[test]
    fn merged_replay_caps_distinct_rows_before_validation() -> Result<()> {
        let mut fills = capture()?.trades;
        for t in &mut fills {
            t.recovered = true;
        }
        let gap = Interruption {
            before: fills[0].key(),
            after: fills[5].key(),
        };
        let page =
            |from: usize, to: usize| fills[from..to].iter().rev().cloned().collect::<Vec<_>>();
        let replay = page(0, 4);
        let exact = bounded_recent(&gap, page(3, 6), &replay, 4)?;
        assert!(exact.complete && exact.rows.len() == 4);
        let clipped = bounded_recent(&gap, page(3, 6), &replay, 3)?;
        assert!(!clipped.complete && clipped.retry.is_none());
        assert_eq!(clipped.rows.len(), 3);
        assert_eq!(clipped.rows[0].key(), fills[2].key());
        Ok(())
    }

    #[test]
    fn native_overlap_requires_both_boundaries_and_preserves_ties() -> Result<()> {
        let mut fills = capture()?.trades;
        let gap = Interruption {
            before: fills[0].key(),
            after: fills[5].key(),
        };
        assert_eq!(fills[3].trade_ms, fills[4].trade_ms);
        for fill in &mut fills {
            fill.recovered = true;
        }
        let page =
            |start: usize, end: usize| fills[start..end].iter().rev().cloned().collect::<Vec<_>>();
        let joined = recent(&gap, page(3, 6), &page(0, 4))?;
        assert!(joined.complete);
        assert_eq!(
            joined.rows.iter().map(Trade::key).collect::<Vec<_>>(),
            fills[1..5].iter().map(Trade::key).collect::<Vec<_>>()
        );
        let truncated = recent(&gap, page(3, 6), &[])?;
        assert!(!truncated.complete);
        assert_eq!(truncated.rows.len(), 2);
        let disconnected = recent(&gap, page(4, 6), &page(0, 3))?;
        assert!(!disconnected.complete);
        let out_of_range = recent(&gap, Vec::new(), &[])?;
        assert!(!out_of_range.complete && out_of_range.rows.is_empty());
        Ok(())
    }

    #[test]
    fn lagging_recent_tail_survives_rotation_and_does_not_lose_partial_rows() -> Result<()> {
        use crate::{
            model::{Feed, IdPolicy, Market},
            storage::Store,
        };
        let mut data = capture()?;
        let cfg = Subscription {
            exchange: "hyperliquid".into(),
            market: Market::Futures,
            symbol: "BTCUSD".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: None,
            update_ms: None,
        };
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path(), &cfg, data.start_ms, IdPolicy::Opaque)?;
        store.append(&data.trades[0])?;
        store.interrupt();
        store.append(&data.trades[5])?;
        let gap = store.active_checks().unwrap().1[0].clone();
        for t in &mut data.trades {
            t.recovered = true;
        }
        let page = |from: usize, to: usize| {
            data.trades[from..to]
                .iter()
                .rev()
                .cloned()
                .collect::<Vec<_>>()
        };
        let early = recent_attempt(&gap, page(0, 3), &[], None)?;
        assert_eq!(early.retry, Some(0));
        assert_eq!(early.rows.len(), 2);
        store.stage_history(
            data.start_ms,
            &gap,
            &early.encode(&data.stream, data.start_ms)?,
        )?;
        store.shutdown()?;
        drop(store);
        let current = dir.path().join("current");
        let active = reconcile::stage_path(&current, &gap);
        assert_eq!(
            active.file_name().unwrap(),
            ".history-v1-cda247628605a30aa726fcfb56912b45d094d790e0cb17f7d70a237a35993133.json"
        );
        // The legacy filename may have been produced by another toolchain.
        let legacy = current.join(".history-cafe1234deadbeef.json");
        fs::rename(&active, &legacy)?;
        let mut store = Store::open(dir.path(), &cfg, data.start_ms, IdPolicy::Opaque)?;
        assert!(active.exists() && !legacy.exists());
        let end = data.start_ms + cfg.interval_ms();
        store.tick(end)?;
        drop(store);
        let folder = dir.path().join(data.start_ms.to_string());
        let path = reconcile::stage_path(&folder, &gap);
        let legacy = folder.join(".history-0000000000000001.json");
        fs::rename(&path, &legacy)?;
        let stale = folder.join(".history-0000000000000002.json");
        fs::write(&stale, early.encode(&data.stream, end)?)?;
        let store = Store::open(dir.path(), &cfg, end, IdPolicy::Opaque)?;
        assert!(path.exists() && !legacy.exists());
        assert!(stale.with_extension("invalid").exists());
        assert_eq!(
            store.snapshots()[0].interruptions,
            std::slice::from_ref(&gap)
        );
        let read = || load_stage(&path, &data.stream, data.start_ms, &gap);
        let partial = recent_attempt(&gap, page(3, 6), &[], read()?)?;
        assert!(!partial.complete && partial.retry.is_none());
        let keys = |h: &History| h.rows.iter().map(Trade::key).collect::<Vec<_>>();
        assert_eq!(
            keys(&partial),
            data.trades[1..5].iter().map(Trade::key).collect::<Vec<_>>()
        );
        let complete = recent_attempt(&gap, page(0, 6), &[], read()?)?;
        assert!(complete.complete && complete.retry.is_none());
        assert_eq!(keys(&complete), keys(&partial));
        let tied = recent_attempt(&gap, page(0, 5), &[], None)?;
        let repeated = recent_attempt(&gap, page(0, 4), &[], Some(tied))?;
        assert_eq!(keys(&repeated), keys(&partial));

        // Empty replies cannot erase the original observations or keep
        // retrying a successful but stale response indefinitely.
        let mut saved = read()?.unwrap();
        for i in 1..LAG_RETRIES_MS.len() {
            saved = recent_attempt(&gap, vec![], &[], Some(saved))?;
            assert_eq!(saved.retry, Some(i));
        }
        let final_page = recent_attempt(&gap, vec![], &[], Some(saved))?;
        assert!(!final_page.complete && final_page.retry.is_none());
        assert_eq!(final_page.rows.len(), 2);
        let expired = Interruption {
            before: gap.before,
            after: data.trades[2].key(),
        };
        assert!(
            recent_attempt(&expired, page(3, 6), &[], None)?
                .retry
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn native_stage_checks_bounds_checksum_identity_and_legacy_amounts() -> Result<()> {
        let mut data = capture()?;
        let gap = Interruption {
            before: data.trades[0].key(),
            after: data.trades[5].key(),
        };
        for row in &mut data.trades {
            row.recovered = true;
        }
        data.trades.reverse();
        let joined = recent(&gap, data.trades, &[])?;
        let dir = tempfile::tempdir()?;
        let path = reconcile::stage_path(dir.path(), &gap);
        let stream = &data.stream;
        let start = data.start_ms;
        let read = || load_stage(&path, stream, start, &gap);
        // Both legacy and new envelopes must preserve a previously fetched
        // page if the REST tail has since moved on.
        fs::write(&path, serde_json::to_vec(&joined)?)?;
        assert!(read()?.unwrap().complete);
        let mut encoded = joined.encode(stream, start)?;
        fs::write(&path, &encoded)?;
        assert_eq!(read()?.unwrap().rows.len(), 4);
        assert!(History::decode(&encoded, stream, start + 60_000, Some(&gap)).is_err());
        let field = b"\"price\":\"";
        let pos = encoded
            .windows(field.len())
            .position(|s| s == field)
            .unwrap()
            + field.len();
        encoded[pos] ^= 1;
        fs::write(&path, &encoded)?;
        assert!(read()?.is_none());
        assert!(path.with_extension("invalid").exists());
        fs::write(&path, &encoded[..encoded.len() / 2])?;
        assert!(read()?.is_none());
        fs::File::create(&path)?.set_len(MAX_BYTES as u64 + 1)?;
        assert!(read()?.is_none());
        let mut damaged = joined;
        damaged.rows[0].quantity.clear();
        fs::write(&path, serde_json::to_vec(&damaged)?)?;
        assert!(read()?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn ready_stages_share_one_revision_and_preserve_a_delayed_check() -> Result<()> {
        use crate::{
            model::{Feed, IdPolicy, Market},
            storage::Store,
        };

        let data = capture()?;
        let cfg = Subscription {
            exchange: "hyperliquid".into(),
            market: Market::Futures,
            symbol: "BTCUSD".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: None,
            update_ms: None,
        };
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path(), &cfg, data.start_ms, IdPolicy::Opaque)?;
        for i in [0, 2, 3, 5] {
            if i != 0 {
                store.interrupt();
            }
            assert!(store.append(&data.trades[i])?);
        }
        store.tick(data.start_ms + cfg.interval_ms())?;
        let checks = store.snapshots()[0].interruptions.clone();
        assert_eq!(checks.len(), 3);
        let folder = dir.path().join(data.start_ms.to_string());
        let stage = |i: usize| reconcile::stage_path(&folder, &checks[i]);
        for (i, row) in [(0, 1), (2, 4)] {
            let mut history = History::new(&checks[i]);
            let mut fill = data.trades[row].clone();
            fill.recovered = true;
            history.rows.push(fill);
            history.complete = true;
            history.anchored = true;
            history.validate()?;
            fs::write(stage(i), history.encode(&data.stream, data.start_ms)?)?;
        }
        let mut delayed = History::new(&checks[1]);
        delayed.retry = Some(0);
        fs::write(stage(1), delayed.encode(&data.stream, data.start_ms)?)?;
        let stats = Stats::new(&store);
        let mut work = HashMap::from([(
            checks[1].clone(),
            Progress {
                start: data.start_ms,
                retry_at: Some(Instant::now() + Duration::from_secs(60)),
                ..Default::default()
            },
        )]);
        let job = choose(&stats, &mut work).unwrap();
        assert_eq!(job.keys(&work), [checks[0].clone(), checks[2].clone()]);
        let (tx, mut rx) = mpsc::channel(1);
        let service = Service {
            space: repair::Space::testing(),
            dir: dir.path().to_path_buf(),
            cfg,
            adapter: crate::exchange::adapters()?.remove("hyperliquid").unwrap(),
            tx,
        };
        let publish = async {
            let Some(Command::CaptureLater {
                start,
                watch,
                reply,
            }) = rx.recv().await
            else {
                panic!("Expected a cut of later receipts before archive preparation");
            };
            assert!(reply.send(store.capture_later(start, watch)).is_ok());
            let Some(Command::Repair(prepared, reply)) = rx.recv().await else {
                panic!("Expected a single trade repair");
            };
            assert_eq!(prepared.snapshot.recovered, 2);
            assert_eq!(prepared.snapshot.interruptions, [checks[1].clone()]);
            assert!(store.commit_repair(*prepared).unwrap());
            reply.send(Ok(true)).unwrap();
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(service.process(job, &stats, &mut work), publish);
        })
        .await?;
        assert!(rx.try_recv().is_err());
        assert!(stage(1).exists() && !stage(0).exists() && !stage(2).exists());
        assert_eq!(work.len(), 1);
        assert!(work[&checks[1]].retry_at.is_some());
        let mut actual = Vec::new();
        repair::scan_trades(dir.path(), &store.snapshots()[0], |_, t, _| {
            actual.push(t.key());
            Ok(())
        })?;
        assert_eq!(
            actual,
            data.trades.iter().map(Trade::key).collect::<Vec<_>>()
        );
        Ok(())
    }

    #[test]
    fn first_check_in_backoff_does_not_block_other_gaps_in_the_same_archive() -> Result<()> {
        use crate::{
            model::{Feed, IdPolicy, Market},
            storage::Store,
        };

        let data = capture()?;
        let cfg = Subscription {
            exchange: "hyperliquid".into(),
            market: Market::Futures,
            symbol: "BTCUSD".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: None,
            update_ms: None,
        };
        assert_eq!(cfg.id(), data.stream);
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path(), &cfg, data.start_ms, IdPolicy::Opaque)?;
        for index in [0, 2, 5] {
            if index != 0 {
                store.interrupt();
            }
            store.append(&data.trades[index])?;
        }
        store.tick(data.start_ms + cfg.interval_ms())?;

        let stats = Stats::new(&store);
        let mut work = HashMap::new();
        let blocked = choose(&stats, &mut work).unwrap();
        work.insert(
            blocked.gap.clone(),
            Progress {
                start: blocked.start,
                retry_at: Some(Instant::now() + Duration::from_secs(60)),
                failures: 3,
                error: Some("Trade history unavailable".into()),
                ..Default::default()
            },
        );
        let ready = choose(&stats, &mut work).unwrap();
        assert_eq!(ready.gap.after, data.trades[5].key());
        let (snapshot, previous) = ready.closed.unwrap();
        let revision = reconcile::prepare(
            dir.path(),
            &snapshot,
            previous.as_ref(),
            &ready.gap,
            data.trades[3..5].to_vec(),
            true,
        )?;
        assert!(store.commit_repair(revision)?);
        assert_eq!(store.snapshots()[0].interruptions, [blocked.gap]);
        assert_eq!(store.snapshots()[0].recovered, 2);
        set_status(&stats, "fetching", None);
        assert!(waiting(&stats, &work).is_some());
        let status = serde_json::to_value(&*stats.recovery.lock().unwrap())?;
        assert_eq!(status["state"], "unavailable");
        assert_eq!(status["last_error"], "Trade history unavailable");
        let can_probe = || stats.recovery.lock().unwrap().can_probe();
        assert!(!can_probe());
        // The same visible retry state may reflect disk work only.
        let disk_error = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::WouldBlock));
        work.values_mut().next().unwrap().failed(&cfg, &disk_error);
        waiting(&stats, &work);
        assert!(can_probe());
        let mut remote = Progress::default();
        let until = Instant::now() + Duration::from_secs(60);
        let throttled =
            anyhow::Error::new(crate::exchange::RestThrottle(until)).context(HistoryRequest);
        remote.failed(&cfg, &throttled);
        assert_eq!(remote.retry_at, Some(until));
        assert_eq!(remote.failures, 0);
        assert!(!remote.local_retry);
        remote.failed(&cfg, &disk_error.context(HistoryRequest));
        assert_eq!(remote.failures, 1);
        work.insert(ready.gap, remote);
        waiting(&stats, &work);
        assert!(!can_probe());
        Ok(())
    }
}
