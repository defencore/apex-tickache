//! Recovery runs separately from both the network reader and the disk writer.
//! The writer alone publishes a checked revision, in FIFO order with clear,
//! expiry and shutdown. No recovered trade enters the live latency sample.
use super::{Command, Stats};
use crate::{
    model::{Exchange, Feed, Market, Snapshot, Subscription, Trade},
    storage::{repair, staged},
};
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{Semaphore, mpsc, oneshot},
    time::sleep,
};

const PAGE: u64 = 1000;
const TAIL_TTL: Duration = Duration::from_secs(2);
const BATCH: usize = staged::MAX_FILLS;
// At most one closed window in the recorder may grow beyond the ordinary
// four-page limit. Never block another stream or issue parallel REST calls.
const NORMAL_PAGES: usize = 4;
const MAX_PAGES: usize = 16;
static EXTENDED: Semaphore = Semaphore::const_new(1);
// Bound parallel CPU and disk work even when many sockets reconnect together.
pub(super) static DISK: Semaphore = Semaphore::const_new(1);

#[derive(Clone, Serialize)]
pub(super) struct Status {
    state: &'static str,
    last_error: Option<String>,
    #[serde(skip)]
    local_retry: bool,
    // Only sealed windows that recovery has explicitly retired from the
    // public recent-trades tail. Recheck on the next worker generation.
    #[serde(skip)]
    pub(super) expired: Arc<BTreeSet<u64>>,
}
impl Status {
    pub(super) fn can_probe(&self) -> bool {
        // Pending opaque repairs have already staged their pages and are
        // waiting for a seal. A long window must not disable the watchdog.
        // A delayed local commit does not consume REST quota either.
        self.local_retry || matches!(self.state, "idle" | "pending")
    }

    pub(super) fn update(&mut self, state: &'static str, error: Option<String>, local_retry: bool) {
        self.state = state;
        self.last_error = error;
        self.local_retry = local_retry;
    }

    pub(super) fn pause(&mut self) {
        // The reader can still inspect the same sealed windows. Preserve
        // their known tail cutoffs until clear or a new recovery generation.
        self.update("idle", None, false);
    }
}

impl Default for Status {
    fn default() -> Self {
        Self {
            state: "idle",
            last_error: None,
            local_retry: false,
            expired: Arc::default(),
        }
    }
}

pub(super) fn set_status(stats: &Stats, state: &'static str, error: Option<String>) {
    let mut status = stats.recovery.lock().unwrap();
    status.update(state, error, false);
    if state == "idle" && !status.expired.is_empty() {
        status.expired = Arc::default();
    }
}

// The writer records disjoint, ascending ranges of skipped IDs.
fn next_gap(gaps: &[(u64, u64)], id: u64) -> Option<(u64, u64)> {
    gaps.get(gaps.partition_point(|&(_, end)| end < id))
        .copied()
}

#[derive(Default)]
struct Progress {
    // Pageable feeds resume at a cursor. For a rolling tail this is only
    // the lower bound proven expired by a complete recent-trades page.
    next: u64,
    // A valid empty response delays retries for that gap only.
    // Transport errors and rate limits still block the entire window.
    empty_through: Option<u64>,
    failures: u32,
    retry_at: Option<Instant>,
    error: Option<String>,
    closed_expired: bool,
    // Fetch short-lived history immediately, even if the window stays open
    // for hours. Any holes beyond this limit are revisited after publication.
    staged: Vec<Trade>,
    generation: Option<u64>,
}

impl Progress {
    fn ready(&self) -> bool {
        self.retry_at.is_none_or(|at| Instant::now() >= at)
    }

    // A returned page can contain holes of its own. Walk only staged IDs,
    // never an entire missing range. The sidecar stays strictly ordered.
    fn latest_missing(&self, gaps: &[(u64, u64)]) -> Option<u64> {
        'ranges: for &(start, end) in gaps.iter().rev() {
            if end < self.next {
                break;
            }
            let first = start.max(self.next);
            let mut id = end;
            let through = self.staged.partition_point(|t| t.id.number() <= Some(end));
            for row in self.staged[..through].iter().rev() {
                if row.id.number() != Some(id) {
                    break;
                }
                if first == id {
                    continue 'ranges;
                }
                id -= 1;
            }
            return Some(id);
        }
        None
    }

    fn stage_page(&self, gaps: &[(u64, u64)], tail_only: bool) -> Option<(u64, u64)> {
        let count = PAGE.min(BATCH.saturating_sub(self.staged.len()) as u64);
        if count == 0 {
            return None;
        }
        if tail_only {
            let last = self.latest_missing(gaps)?;
            // A new gap bypasses an empty-page delay, but the resulting
            // request can fill *all* earlier gaps in the same response.
            if !self.ready() && self.empty_through.is_none_or(|end| last <= end) {
                return None;
            }
            return Some((next_gap(gaps, self.next)?.0.max(self.next), last));
        }
        let latest = gaps.last()?.1;
        let from = match self.empty_through {
            Some(end) if end < latest => end + 1,
            _ if self.ready() => self.next,
            _ => return None,
        };
        let (first, last) = next_gap(gaps, from)?;
        let first = first.max(from);
        let last = last.min(first.saturating_add(count - 1));
        Some((first, last))
    }

    fn advance(&mut self, added: bool) {
        // Advancing the scan cursor alone must not reset exponential backoff.
        if added && !self.closed_expired {
            self.failures = 0;
            self.error = None;
            self.retry_at = None;
        }
    }

    fn past_tail(&mut self, active_end: Option<u64>) {
        // Keep the coverage gap visible. Newer gaps in the same open
        // window must still wake the worker immediately.
        self.closed_expired = active_end.is_none();
        self.next = active_end.map_or(0, |end| end.saturating_add(1));
        self.retry_at = None;
        self.error = Some("Missing IDs have left the public recent-trades window".into());
    }

    fn defer(&mut self, error: &anyhow::Error) {
        self.error = Some(format!("{error:#}"));
        if let Some(until) = super::throttle_deadline(error) {
            // The whole route is blocked. Keep the cursor and do not let
            // new holes bypass this wait as they can with an empty page.
            self.empty_through = None;
            self.retry_at = Some(until);
            return;
        }
        self.failures = self.failures.saturating_add(1);
        let seconds = match self.failures {
            1 => 5,
            2 => 30,
            3 => 120,
            _ => 900,
        };
        self.retry_at = Some(Instant::now() + Duration::from_secs(seconds));
        // Do not repeatedly fetch and stage the same successful pages
        // when a later range is unavailable in the open window.
        if self.staged.is_empty() {
            self.next = 0;
        }
    }
}

// Shared only by recovery work for one instrument. Never infer a cutoff
// from an ID distance: the exchange may skip numbers or return a short page.
#[derive(Default)]
struct Tail {
    floor: u64,
    rows: Arc<[Trade]>,
    fetched: Option<Instant>,
}

impl Tail {
    // A second gap can appear while we're staging the previous page. A
    // cached page that predates it cannot prove a fresh lookup would fail.
    fn recheck_at(&self, last: u64) -> Option<Instant> {
        let latest = self.rows.last().and_then(|row| row.id.number());
        if latest.is_some_and(|id| id >= last) {
            return None;
        }
        self.fetched.map(|at| at + TAIL_TTL)
    }

    fn update(&mut self, rows: Vec<Trade>) -> Result<()> {
        ensure!(
            rows.len() as u64 <= PAGE
                && rows.iter().all(|t| t.recovered && t.id.number().is_some())
                && rows.windows(2).all(|w| w[0].id.number() < w[1].id.number()),
            "Unexpected recent trade response"
        );
        if rows.len() as u64 == PAGE {
            self.floor = self.floor.max(rows[0].id.number().unwrap());
        }
        self.rows = rows.into();
        self.fetched = Some(Instant::now());
        Ok(())
    }

    fn matches(&self, gaps: &[(u64, u64)], first: u64, last: u64, staged: &[Trade]) -> Vec<Trade> {
        // Keep the newest matches if the stage is almost full. Cloning is
        // bounded by the remaining capacity, independent of the ID distance.
        let mut rows: Vec<_> = self
            .rows
            .iter()
            .rev()
            .filter(|t| {
                t.id.number().is_some_and(|id| {
                    (first..=last).contains(&id)
                        && next_gap(gaps, id).is_some_and(|(start, _)| start <= id)
                        && staged
                            .binary_search_by_key(&Some(id), |row| row.id.number())
                            .is_err()
                })
            })
            .take(BATCH.saturating_sub(staged.len()))
            .cloned()
            .collect();
        rows.reverse();
        rows
    }
}

enum Job {
    Stage {
        start: u64,
        first: u64,
        last: u64,
        gaps: Vec<(u64, u64)>,
    },
    Closed(Snapshot),
}

// Keep only the still-unrequested part of one verified scan. Publication
// checks the whole compressed member again before committing any new fills.
struct Continuation {
    start: u64,
    digest: String,
    from: u64,
    ranges: repair::Ranges,
}

impl Continuation {
    fn after(snapshot: &Snapshot, from: u64, mut ranges: repair::Ranges) -> Option<Self> {
        ranges.intervals.retain(|&(_, last)| last >= from);
        let first = &mut ranges.intervals.first_mut()?.0;
        *first = (*first).max(from);
        Some(Self {
            start: snapshot.start_ms,
            digest: snapshot.sha256.clone()?,
            from,
            ranges,
        })
    }

    fn resume(self, snapshot: &Snapshot, from: u64) -> Option<repair::Ranges> {
        (self.start == snapshot.start_ms
            && self.from == from
            && snapshot.sha256.as_ref() == Some(&self.digest))
        .then_some(self.ranges)
    }
}

struct Service {
    continuation: Option<Continuation>,
    dir: PathBuf,
    config: Subscription,
    adapter: Arc<dyn Exchange>,
    tx: mpsc::Sender<Command>,
    stats: Arc<Stats>,
    tail: Tail,
    space: repair::Space,
}

// Keep the manifest lock off the scheduler. Only a seal, retirement,
// quarantine or change of active window requires a new pass over the list.
// A repair affects one known window and is checked at selection time.
#[derive(PartialEq, Eq)]
struct Layout {
    windows: usize,
    last: Option<u64>,
    active: Option<u64>,
    withdrawn: u64,
}

#[derive(Default)]
struct Schedule {
    layout: Option<Layout>,
    generation: u64,
    stored: BTreeSet<u64>,
    work: BTreeMap<u64, Progress>,
    // Ready sealed windows in newest-first priority. Local work has no
    // dependency on REST and remains eligible throughout a quota wait.
    ready: BTreeSet<u64>,
    local: BTreeSet<u64>,
    sleeping: BTreeSet<(Instant, u64)>,
    market_retry: Option<Instant>,
}

impl Schedule {
    fn new((generation, stored): staged::Index) -> Self {
        Self {
            generation,
            stored,
            ..Self::default()
        }
    }

    fn refresh(&mut self, snapshots: &[Snapshot], active: Option<u64>, withdrawn: u64) -> bool {
        let layout = Layout {
            windows: snapshots.len(),
            last: snapshots.last().map(|s| s.start_ms),
            active,
            withdrawn,
        };
        if self.layout.as_ref() == Some(&layout) {
            return false;
        }
        self.layout = Some(layout);
        let current = |start: &u64| {
            active == Some(*start)
                || snapshots
                    .binary_search_by_key(start, |s| s.start_ms)
                    .is_ok_and(|i| snapshots[i].gaps > 0)
        };
        self.work.retain(|start, _| current(start));
        self.stored.retain(current);
        self.sleeping
            .retain(|(_, start)| self.work.contains_key(start));
        self.ready.clear();
        self.local.clear();
        for s in snapshots.iter().filter(|s| s.gaps != 0) {
            self.enqueue(s.start_ms);
        }
        true
    }

    fn enqueue(&mut self, start: u64) {
        let pending = self.work.get(&start);
        if pending
            .is_some_and(|p| p.closed_expired || (p.retry_at.is_some() && p.staged.is_empty()))
        {
            return;
        }
        self.ready.insert(start);
        if self.stored.contains(&start)
            || pending.is_some_and(|p| !p.staged.is_empty() || p.generation.is_none())
        {
            self.local.insert(start);
        }
    }

    fn wake(&mut self, now: Instant) {
        while let Some(&(at, start)) = self.sleeping.first() {
            if at > now {
                break;
            }
            self.sleeping.pop_first();
            if let Some(p) = self.work.get_mut(&start) {
                p.retry_at = None;
                if self.layout.as_ref().and_then(|l| l.active) != Some(start) {
                    self.enqueue(start);
                }
            }
        }
    }

    fn begin(&mut self, start: u64) -> &mut Progress {
        self.ready.remove(&start);
        self.local.remove(&start);
        let p = self.work.entry(start).or_insert_with(|| Progress {
            generation: (!self.stored.remove(&start)).then_some(self.generation),
            ..Progress::default()
        });
        // A seal with staged fills or a newer hole after an empty page
        // may legitimately run ahead of the previous timer.
        if let Some(at) = p.retry_at.take() {
            self.sleeping.remove(&(at, start));
        }
        p.empty_through = None;
        p
    }

    fn finish(&mut self, start: u64) {
        let p = &self.work[&start];
        if let Some(at) = p.retry_at {
            self.sleeping.insert((at, start));
        }
        if self.layout.as_ref().and_then(|l| l.active) != Some(start) {
            self.enqueue(start);
        }
    }

    fn next_wake(&self) -> Option<Instant> {
        self.sleeping
            .first()
            .map(|&(at, _)| at)
            .into_iter()
            .chain(self.market_retry)
            .min()
    }

    fn select(
        &mut self,
        snapshots: &[Snapshot],
        active: Option<(u64, Vec<(u64, u64)>)>,
        tail_only: bool,
        blocked: Option<Instant>,
    ) -> Option<Job> {
        self.market_retry = blocked;
        if blocked.is_none()
            && let Some((start, gaps)) = active
            && let Some((first, last)) = self
                .work
                .get(&start)
                .unwrap_or(&Progress::default())
                .stage_page(&gaps, tail_only)
        {
            return Some(Job::Stage {
                start,
                first,
                last,
                gaps,
            });
        }
        while let Some(&start) = if self.market_retry.is_some() {
            self.local.last()
        } else {
            self.ready.last()
        } {
            if let Ok(index) = snapshots.binary_search_by_key(&start, |s| s.start_ms)
                && snapshots[index].gaps > 0
            {
                return Some(Job::Closed(snapshots[index].clone()));
            }
            // A successful revision can remove the last gap without
            // rotating the manifest. Discard only that cursor.
            self.ready.remove(&start);
            self.local.remove(&start);
            self.work.remove(&start);
        }
        None
    }
}

impl Service {
    async fn schedule(&self) -> Option<Schedule> {
        // One FIFO read per worker generation, including pause/resume.
        // No per-window disk probe is needed to find durable sidecars.
        let (reply, done) = oneshot::channel();
        self.tx.send(Command::NumericStages(reply)).await.ok()?;
        Some(Schedule::new(done.await.ok()?))
    }

    fn choose(&self, schedule: &mut Schedule) -> Option<Job> {
        let (snapshots, active, withdrawn) = {
            let cache = self.stats.cache.lock().unwrap();
            if cache.gaps == 0 && cache.current_gaps == 0 {
                drop(cache);
                *schedule = Schedule::new((schedule.generation, BTreeSet::new()));
                set_status(&self.stats, "idle", None);
                return None;
            }
            (
                cache.snapshots.clone(),
                cache.active_gaps.clone(),
                cache.integrity.quarantined_windows,
            )
        };
        let current = active.as_ref().map(|(start, _)| *start);
        if schedule.refresh(&snapshots, current, withdrawn) {
            let mut status = self.stats.recovery.lock().unwrap();
            Arc::make_mut(&mut status.expired).retain(|start| schedule.work.contains_key(start));
        }
        schedule.wake(Instant::now());

        // Recheck once for this stream on every wake, including extensions
        // imposed by another route. Do not schedule one failure per window.
        let cached =
            self.tail_only() && self.tail.fetched.is_some_and(|at| at.elapsed() < TAIL_TTL);
        let limit = if cached || (schedule.ready.is_empty() && active.is_none()) {
            None
        } else {
            self.adapter.check_backfill(self.config.market).err()
        };
        if let Some(job) = schedule.select(
            &snapshots,
            active,
            self.tail_only(),
            limit.as_ref().and_then(super::throttle_deadline),
        ) {
            return Some(job);
        }
        if let Some(error) = limit {
            set_status(&self.stats, "retrying", Some(format!("{error:#}")));
        } else if let Some(p) = schedule.work.values().find(|p| p.error.is_some()) {
            set_status(
                &self.stats,
                if p.failures >= 3 || p.retry_at.is_none() {
                    "unavailable"
                } else {
                    "retrying"
                },
                p.error.clone(),
            );
        } else {
            set_status(&self.stats, "pending", None);
        }
        None
    }

    fn tail_only(&self) -> bool {
        self.config.exchange == "binance"
            && self.config.market == Market::Futures
            && self.config.feed == Feed::Trades
    }

    async fn refresh_tail(&mut self, last: u64) -> Result<Option<Instant>> {
        if last < self.tail.floor {
            return Ok(None);
        }
        if self.tail.fetched.is_some_and(|at| at.elapsed() < TAIL_TTL) {
            return Ok(self.tail.recheck_at(last));
        }
        let rows = self.adapter.recent_backfill(&self.config).await?;
        self.tail.update(rows)?;
        Ok(None)
    }

    async fn page(&self, first: u64, last: u64) -> Result<Vec<Trade>> {
        let rows = self.adapter.backfill(&self.config, first, last).await?;
        ensure!(
            rows.len() as u64 <= last - first + 1
                && rows
                    .iter()
                    .all(|t| t.recovered
                        && t.id.number().is_some_and(|id| (first..=last).contains(&id))),
            "Unexpected historical trade response"
        );
        Ok(rows)
    }

    async fn restore(&self, start: u64, progress: &mut Progress) -> Result<()> {
        let (reply, done) = oneshot::channel();
        self.tx
            .send(Command::LoadNumeric(start, reply))
            .await
            .context("Writer closed")?;
        let (generation, source) = done.await??;
        if let Some(source) = source {
            let config = self.config.clone();
            progress.staged = tokio::task::spawn_blocking(move || source.read(&config)).await??;
            if !self.tail_only()
                && let Some(last) = progress.staged.last()
            {
                progress.next = last.id.number().unwrap().saturating_add(1);
            }
        }
        progress.generation = Some(generation);
        Ok(())
    }

    async fn process(&mut self, job: Job, start: u64, progress: &mut Progress) -> Result<bool> {
        if progress.generation.is_none() {
            self.restore(start, progress).await?;
            // Recompute the next page from the durable cursor. A restored
            // window may have closed while the file was being decoded.
            if !progress.staged.is_empty() {
                return Ok(false);
            }
        }
        let (first, last, gaps) = match job {
            Job::Stage {
                first, last, gaps, ..
            } => (first, last, gaps),
            Job::Closed(snapshot) => return self.closed(snapshot, progress).await,
        };

        let rows = if self.tail_only() {
            let recheck = self.refresh_tail(last).await?;
            if last < self.tail.floor {
                progress.past_tail(Some(last));
                return Ok(false);
            }
            let rows = self.tail.matches(&gaps, first, last, &progress.staged);
            if rows.is_empty() && recheck.is_some() {
                progress.empty_through = Some(last);
                progress.retry_at = recheck;
                return Ok(false);
            }
            rows
        } else {
            self.page(first, last).await?
        };
        if rows.is_empty() {
            progress.empty_through = next_gap(&gaps, last).map(|(_, end)| end);
            anyhow::bail!("No matching trades in public history yet");
        }

        // A rolling tail has no page cursor. Only retire IDs that a full
        // page has proved expired, including after a restart.
        let next = if self.tail_only() {
            self.tail.floor
        } else {
            rows.last()
                .and_then(|t| t.id.number())
                .context("Missing recovery cursor")?
                .saturating_add(1)
        };
        self.stage(start, rows, progress).await?;
        progress.next = next;
        Ok(true)
    }

    async fn stage(&self, start: u64, rows: Vec<Trade>, progress: &mut Progress) -> Result<()> {
        // Keep the previous sidecar authoritative until the writer acknowledges
        // its atomic replacement. Reload that version after any failed write.
        let mut staged = std::mem::take(&mut progress.staged);
        let reorder = staged
            .last()
            .zip(rows.first())
            .is_some_and(|(a, b)| a.id.number() > b.id.number());
        staged.extend(rows);
        let generation = progress
            .generation
            .take()
            .context("Missing recovery generation")?;
        let config = self.config.clone();
        let (batch, rows) = tokio::task::spawn_blocking(move || {
            if reorder {
                staged.sort_unstable_by_key(|t| t.id.number());
            }
            staged::encode(&config, generation, start, staged)
        })
        .await??;
        let claim = self.space.claim(batch.len())?;
        let (reply, done) = oneshot::channel();
        self.tx
            .send(Command::StageNumeric(batch, claim, reply))
            .await
            .context("Writer closed")?;
        done.await??;
        progress.generation = Some(generation);
        progress.staged = rows;
        Ok(())
    }

    async fn closed(&mut self, snapshot: Snapshot, progress: &mut Progress) -> Result<bool> {
        let generation = progress.generation;
        let mut recovered = std::mem::take(&mut progress.staged);
        let mut expires_after_commit = false;
        let mut extended = None;
        let mut remaining = repair::Ranges::default();
        if recovered.is_empty() && self.tail_only() {
            // Durable staged rows take priority over the rolling cutoff.
            let last = snapshot
                .last_id
                .number()
                .context("Expected numeric trade ID")?;
            let recheck = self.refresh_tail(last.saturating_sub(1)).await?;
            let floor = self.tail.floor;
            if last <= floor {
                progress.past_tail(None);
                return Ok(false);
            }
            let dir = self.dir.clone();
            let meta = snapshot.clone();
            let page = self.tail.rows.clone();
            let permit = DISK.acquire().await?;
            let space = self.space.clone();
            let (eligible, fills) = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                repair::match_tail(&dir, &meta, floor, &page, &space)
            })
            .await??;
            if eligible == 0 {
                progress.past_tail(None);
                return Ok(false);
            }
            if fills.is_empty() && recheck.is_some() {
                progress.retry_at = recheck;
                return Ok(false);
            }
            ensure!(
                !fills.is_empty(),
                "Missing IDs are unavailable in the exchange's public history"
            );
            expires_after_commit = eligible < snapshot.gaps && fills.len() as u64 == eligible;
            recovered = fills;
        } else if recovered.is_empty() {
            // Other windows can share a blocked market. Avoid scanning
            // their archives while still committing already staged fills.
            self.adapter.check_backfill(self.config.market)?;
            let from = progress.next;
            self.space.preflight(snapshot.bytes)?;
            let gaps = if let Some(ranges) = self
                .continuation
                .take()
                .and_then(|c| c.resume(&snapshot, from))
            {
                ranges
            } else {
                let dir = self.dir.clone();
                let meta = snapshot.clone();
                let permit = DISK.acquire().await?;
                let space = self.space.clone();
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    repair::ranges(&dir, &meta, from, &space)
                })
                .await??
            };
            ensure!(
                !gaps.intervals.is_empty(),
                "Exchange history did not cover all missing IDs"
            );
            let mut requests = 0;
            // If even the last fetched page of this scan was empty, retain
            // the cursor for the next scan instead of restarting at ID zero.
            let mut more_pages = gaps.truncated;
            // Amortize a streaming rewrite over multiple pages. Never reserve
            // space proportional to the size of an observed gap.
            'ranges: for &(mut first, last) in &gaps.intervals {
                while first <= last {
                    if requests == NORMAL_PAGES {
                        extended = EXTENDED.try_acquire().ok();
                    }
                    if requests == MAX_PAGES || (requests >= NORMAL_PAGES && extended.is_none()) {
                        more_pages = true;
                        break 'ranges;
                    }
                    let end = last.min(first.saturating_add(PAGE - 1));
                    let rows = match self.page(first, end).await {
                        Ok(rows) => rows,
                        // Commit the successful part before retrying. A
                        // failing page must not block the preceding pages.
                        Err(_) if !recovered.is_empty() => break 'ranges,
                        Err(e) => return Err(e),
                    };
                    requests += 1;
                    progress.next = end.saturating_add(1);
                    recovered.extend(rows);
                    first = progress.next;
                }
            }
            if more_pages {
                remaining = gaps;
            }
            if recovered.is_empty() {
                // Advance past a permanently unavailable range so that it
                // cannot starve later holes in this window.
                if more_pages {
                    self.continuation = Continuation::after(&snapshot, progress.next, remaining);
                    return Ok(false);
                }
                anyhow::bail!("Missing IDs are unavailable in the exchange's public history");
            }
        } else {
            // A failed revision must be retried from the durable stage.
            progress.generation = None;
            progress.next = 0;
        }
        let dir = self.dir.clone();
        let permit = DISK.acquire().await?;
        let space = self.space.clone();
        let candidate = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _extended = extended;
            repair::prepare_guarded(&dir, &snapshot, recovered, &space)
        })
        .await??;
        let continuation = Continuation::after(&candidate.snapshot, progress.next, remaining);
        let added = candidate.snapshot.recovered - candidate.base_recovered;
        ensure!(added > 0, "No missing IDs found in the recovery page");
        let (reply, done) = oneshot::channel();
        self.tx
            .send(Command::Repair(Box::new(candidate), reply))
            .await
            .context("Writer closed")?;
        let committed = done.await??;
        if committed {
            // A published revision supersedes its original sidecar.
            progress.generation = generation;
            self.continuation = continuation;
            tracing::info!(stream=%self.config.id(),added,"Recovered missing exchange trades");
            if expires_after_commit {
                progress.past_tail(None);
            }
        }
        Ok(committed)
    }
}

pub(super) async fn run(
    dir: PathBuf,
    config: Subscription,
    adapter: Arc<dyn Exchange>,
    tx: mpsc::Sender<Command>,
    stats: Arc<Stats>,
    budget: repair::Budget,
) {
    let (space, _cancel) = budget.session();
    let mut service = Service {
        continuation: None,
        space,
        dir,
        config,
        adapter,
        tx,
        stats,
        tail: Tail::default(),
    };
    let Some(mut work) = service.schedule().await else {
        return;
    };
    loop {
        if service.tx.is_closed() {
            return;
        }
        let Some(job) = service.choose(&mut work) else {
            if service.tail.fetched.take().is_some() {
                service.tail.rows = Arc::default();
            }
            // Wake immediately when the writer detects a new gap. No polling
            // is needed for idle streams or a staged page waiting for a seal.
            let retry = work.next_wake();
            tokio::select! {
                _ = service.stats.wake.notified() => (),
                _ = service.tx.closed() => return,
                _ = sleep(retry.map_or(Duration::ZERO, |t| t.saturating_duration_since(Instant::now()))), if retry.is_some() => (),
            }
            continue;
        };
        set_status(&service.stats, "fetching", None);
        let start = match &job {
            Job::Stage { start, .. } => *start,
            Job::Closed(s) => s.start_ms,
        };
        let progress = work.begin(start);
        let result = service.process(job, start, progress).await;
        match result {
            Err(error) => {
                progress.defer(&error);
                tracing::warn!(stream=%service.config.id(),start,reason=progress.error.as_deref(),"Could not recover all exchange IDs");
            }
            Ok(added) => progress.advance(added),
        }
        if progress.closed_expired {
            let mut status = service.stats.recovery.lock().unwrap();
            Arc::make_mut(&mut status.expired).insert(start);
        }
        work.finish(start);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use super::super::write_loop;
    use crate::{
        exchange::{adapters, recorded_trades},
        model::{IdPolicy, Record},
        storage::Store,
    };

    fn writer(
        dir: &std::path::Path,
        config: &Subscription,
        now: u64,
    ) -> Result<(Service, tokio::task::JoinHandle<Result<()>>)> {
        let store = Store::open(dir, config, now, IdPolicy::Sequential)?;
        let stats = Arc::new(Stats::new(&store));
        let (tx, rx) = mpsc::channel(16);
        let service = Service {
            continuation: None,
            dir: dir.to_path_buf(),
            config: config.clone(),
            adapter: adapters()?.remove("binance").unwrap(),
            tx,
            stats: stats.clone(),
            tail: Tail::default(),
            space: repair::Space::testing(),
        };
        Ok((
            service,
            tokio::spawn(async move { write_loop(store, rx, &stats).await }),
        ))
    }

    fn config() -> Subscription {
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

    #[test]
    fn pause_keeps_the_known_recent_history_cutoff() {
        let row = &recorded_trades()[0];
        let window = config().interval_ms();
        let start = row.received_ms / window * window;
        let mut status = Status {
            state: "unavailable",
            last_error: Some("Outside recent history".into()),
            local_retry: false,
            expired: Arc::new(BTreeSet::from([start])),
        };
        status.pause();
        assert!(status.expired.contains(&start));
        assert_eq!(status.state, "idle");
        assert!(status.last_error.is_none());
    }

    #[tokio::test]
    #[ignore = "Downloads a 10,000-ID Binance Spot gap and both real endpoints in a private directory"]
    async fn live_large_gap_commits_ten_pages_in_one_revision() -> Result<()> {
        const MISSING: u64 = 10_000;
        let dir = tempfile::tempdir()?;
        let cfg = Subscription {
            market: Market::Spot,
            feed: Feed::AggTrades,
            interval_minutes: 15,
            retention_hours: 48,
            ..config()
        };
        let client = adapters()?.remove("binance").unwrap();
        let last = client
            .trade_head(&cfg)
            .await?
            .and_then(|key| key.id.number())
            .context("Missing Spot head")?;
        let first = last.checked_sub(MISSING + 1).context("Not enough trades")?;
        // Only the two boundary trades go into the recorder. Obtain all
        // middle rows through the production paged recovery path.
        let mut left = client
            .backfill(&cfg, first, first)
            .await?
            .pop()
            .context("Missing left trade")?;
        let mut right = client
            .backfill(&cfg, last, last)
            .await?
            .pop()
            .context("Missing right trade")?;
        // These two REST observations are the original contents of the
        // test archive. Only IDs added by the repair count as recovered.
        left.recovered = false;
        right.recovered = false;
        let end = (right.received_ms / cfg.interval_ms() + 1) * cfg.interval_ms();
        {
            let mut store = Store::open(dir.path(), &cfg, left.received_ms, IdPolicy::Sequential)?;
            assert!(store.append(&left)?);
            assert!(store.append(&right)?);
            store.tick(end)?;
        }
        let (mut service, handle) = writer(dir.path(), &cfg, end)?;
        service.adapter = client;
        // Ten sequential requests can outlive a single free-space reading.
        let mut host = crate::metrics::monitor(dir.path().to_owned());
        tokio::time::timeout(Duration::from_secs(6), host.changed()).await??;
        let budget = repair::Budget::default();
        budget.bind(host, 64 << 20);
        let (space, _guard) = budget.session();
        service.space = space;
        let snapshot = service
            .stats
            .cache
            .lock()
            .unwrap()
            .snapshots
            .last()
            .unwrap()
            .clone();
        assert_eq!(snapshot.gaps, MISSING);
        assert!(service.closed(snapshot, &mut Progress::default()).await?);
        let windows = service.stats.cache.lock().unwrap().snapshots.clone();
        let repaired = windows.last().unwrap();
        assert_eq!((repaired.recovered, repaired.gaps), (MISSING, 0));
        let mut next = first;
        for window in windows.iter() {
            repair::scan_trades(dir.path(), window, |_, row, _| {
                assert_eq!(row.id.number(), Some(next));
                next += 1;
                Ok(())
            })?;
        }
        assert_eq!(next, last + 1);
        println!("Verified aggregate IDs {first} through {last} in one repair");
        drop(service);
        handle.await??;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Queries one real Binance USD-M SOLUSDT recent-trades page"]
    async fn live_futures_page_groups_holes_and_retires_only_older_ids() -> Result<()> {
        let cfg = config();
        let client = adapters()?.remove("binance").unwrap();
        let rows = client.recent_backfill(&cfg).await?;
        ensure!(rows.len() as u64 == PAGE, "Incomplete public tail");
        let id = |n: usize| rows[n].id.number().unwrap();
        let (first, a, b, c) = (id(0), id(2), id(5), id(6));
        let mut tail = Tail::default();
        tail.update(rows)?;
        assert_eq!(tail.floor, first);
        let gaps = [(a, a), (b, c)];
        let mut progress = Progress::default();
        progress.past_tail(Some(first - 1));
        let (from, to) = progress.stage_page(&gaps, true).unwrap();
        assert_eq!(from, a);
        assert_eq!(to, c);
        let matches = tail.matches(&gaps, from, to, &[]);
        assert_eq!(
            matches
                .iter()
                .map(|t| t.id.number().unwrap())
                .collect::<Vec<_>>(),
            [a, b, c]
        );
        Ok(())
    }

    #[test]
    fn cached_gap_suffix_is_bound_to_the_committed_revision_and_cursor() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let rows = recorded_trades();
        let cfg = config();
        let mut store = Store::open(dir.path(), &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
        for i in [0, 3, 6] {
            store.append(&rows[i])?;
        }
        store.tick(rows[6].received_ms + cfg.interval_ms())?;
        let old = &store.snapshots()[0];
        let space = repair::Space::testing();
        let ranges = repair::ranges(dir.path(), old, 0, &space)?;
        let revised = repair::prepare(dir.path(), old, vec![rows[1].clone()])?;
        let next = rows[2].id.number().unwrap();
        let suffix = || Continuation::after(&revised.snapshot, next, ranges.clone()).unwrap();
        assert!(suffix().resume(old, next).is_none());
        assert!(suffix().resume(&revised.snapshot, next + 1).is_none());
        let cached = suffix();
        assert!(store.commit_repair(revised)?);
        let current = &store.snapshots()[0];
        assert_eq!(
            cached.resume(current, next).unwrap(),
            repair::ranges(dir.path(), current, next, &space)?
        );
        Ok(())
    }

    #[test]
    fn incomplete_pages_do_not_retire_gaps() -> Result<()> {
        let mut rows = recorded_trades();
        for row in &mut rows {
            row.recovered = true;
        }
        let mut tail = Tail::default();
        tail.update(rows)?;
        assert_eq!(tail.floor, 0);
        Ok(())
    }

    #[tokio::test]
    async fn withdrawing_a_gap_wakes_recovery_without_a_new_trade() -> Result<()> {
        use crate::storage::{archive_path, integrity};

        let dir = tempfile::tempdir()?;
        let cfg = config();
        let rows = recorded_trades();
        let now = rows[0].received_ms;
        let end = (now / cfg.interval_ms() + 1) * cfg.interval_ms();
        let mut store = Store::open(dir.path(), &cfg, now, IdPolicy::Sequential)?;
        store.append(&rows[0])?;
        store.append(&rows[2])?;
        store.tick(end)?;
        drop(store);

        let (service, handle) = writer(dir.path(), &cfg, end)?;
        let mut work = service.schedule().await.unwrap();
        let Some(Job::Closed(snapshot)) = service.choose(&mut work) else {
            anyhow::bail!("Expected a closed window with a gap");
        };
        work.begin(snapshot.start_ms).past_tail(None);
        work.finish(snapshot.start_ms);
        assert!(service.choose(&mut work).is_none());
        let target =
            integrity::Target::new(&snapshot, service.stats.cache.lock().unwrap().integrity);
        std::fs::remove_file(archive_path(dir.path(), &snapshot))?;
        let report = target.check(dir.path()).await;
        service.tx.send(Command::Integrity(report)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), service.stats.wake.notified()).await?;
        assert!(service.choose(&mut work).is_none());
        assert!(work.work.is_empty());
        assert_eq!(service.stats.recovery.lock().unwrap().state, "idle");
        drop(service);
        handle.await??;
        Ok(())
    }

    #[tokio::test]
    async fn gap_wakes_without_tick_and_recovery_survives_two_restarts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = config();
        let fills = recorded_trades();
        let now = fills[0].received_ms;
        let start = now / cfg.interval_ms() * cfg.interval_ms();
        let (service, handle) = writer(dir.path(), &cfg, now)?;
        for row in [&fills[0], &fills[3]] {
            service
                .tx
                .send(Command::recorded(Record::Trade(row.clone())))
                .await
                .unwrap();
        }
        // No timer runs in this writer. A new gap must notify immediately.
        tokio::time::timeout(Duration::from_secs(2), service.stats.wake.notified()).await?;
        assert_eq!(service.stats.cache.lock().unwrap().current_gaps, 2);
        let mut progress = Progress::default();
        service.restore(start, &mut progress).await?;
        for row in &fills[1..3] {
            let mut row = row.clone();
            row.recovered = true;
            service.stage(start, vec![row], &mut progress).await?;
        }
        drop(service);
        handle.await??;

        let (service, handle) = writer(dir.path(), &cfg, now)?;
        let mut schedule = service.schedule().await.unwrap();
        assert!(schedule.stored.contains(&start));
        let progress = schedule.begin(start);
        assert!(progress.generation.is_none());
        service.restore(start, progress).await?;
        assert_eq!(progress.staged.len(), 2);
        assert_eq!(
            progress.stage_page(
                &[(fills[1].id.number().unwrap(), fills[2].id.number().unwrap())],
                true
            ),
            None
        );
        service
            .tx
            .send(Command::Tick(start + cfg.interval_ms(), Instant::now()))
            .await
            .unwrap();
        drop(service);
        handle.await??;

        // The second startup must use the sealed sidecar without REST access.
        let (mut service, handle) = writer(dir.path(), &cfg, start + cfg.interval_ms())?;
        let mut schedule = service.schedule().await.unwrap();
        let snapshots = service.stats.cache.lock().unwrap().snapshots.clone();
        assert!(schedule.refresh(&snapshots, None, 0));
        let deadline = Instant::now() + Duration::from_secs(60);
        // Load the real persisted sidecar, then publish the recovered fills
        // locally. Neither turn depends on an available exchange quota.
        for commit in [false, true] {
            let job = schedule
                .select(&snapshots, None, true, Some(deadline))
                .unwrap();
            let progress = schedule.begin(start);
            assert_eq!(service.process(job, start, progress).await?, commit);
            schedule.finish(start);
        }
        assert!(service.schedule().await.unwrap().stored.is_empty());
        assert!(service.choose(&mut schedule).is_none());
        assert_eq!(schedule.next_wake(), None);
        let revised = service.stats.cache.lock().unwrap().snapshots[0].clone();
        assert_eq!((revised.rows, revised.recovered, revised.gaps), (4, 2, 0));
        let mut ids = Vec::new();
        let file = std::fs::File::open(crate::storage::archive_path(dir.path(), &revised))?;
        let decoded = flate2::read::GzDecoder::new(file);
        for row in serde_json::Deserializer::from_reader(decoded).into_iter::<Trade>() {
            ids.push(row?.id);
        }
        assert_eq!(
            ids,
            fills[..4].iter().map(|r| r.id.clone()).collect::<Vec<_>>()
        );
        drop(service);
        handle.await??;
        Ok(())
    }

    #[test]
    fn fresh_gaps_bypass_empty_pages_but_respect_transport_backoff() {
        let mut progress = Progress::default();
        progress.defer(&std::io::Error::from(std::io::ErrorKind::TimedOut).into());
        let gaps = [(1, 3), (5, 6), (9, 9)];
        assert_eq!(progress.stage_page(&gaps, true), None);
        progress.empty_through = Some(3);
        assert_eq!(progress.stage_page(&gaps[..1], true), None);
        assert_eq!(progress.stage_page(&gaps, true), Some((1, 9)));
        assert_eq!(progress.stage_page(&gaps, false), Some((5, 6)));
    }

    #[test]
    fn recent_pages_match_the_whole_gap_even_if_ids_are_sparse() {
        let progress = Progress::default();
        let gaps = [(1, PAGE * 2)];
        assert_eq!(progress.stage_page(&gaps, true), Some((1, PAGE * 2)));
        assert_eq!(progress.stage_page(&gaps, false), Some((1, PAGE)));
    }

    #[tokio::test]
    async fn rolling_tail_revisits_earlier_holes_after_a_partial_page_and_restore() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = config();
        let fills = recorded_trades();
        let id = |i: usize| fills[i].id.number().unwrap();
        let now = fills[0].received_ms;
        let start = now / cfg.interval_ms() * cfg.interval_ms();
        let gaps = [(id(1), id(2)), (id(4), id(5))];
        let recovered = |i: usize| {
            let mut row = fills[i].clone();
            row.recovered = true;
            row
        };
        let (service, handle) = writer(dir.path(), &cfg, now)?;
        for i in [0, 3, 6] {
            service
                .tx
                .send(Command::recorded(Record::Trade(fills[i].clone())))
                .await
                .unwrap();
        }
        let mut progress = Progress::default();
        service.restore(start, &mut progress).await?;
        progress.defer(&std::io::Error::from(std::io::ErrorKind::TimedOut).into());
        progress.empty_through = Some(id(2));
        let (first, last) = progress.stage_page(&gaps, true).unwrap();
        let mut tail = Tail::default();
        tail.update(vec![recovered(1), recovered(5)])?;
        let rows = tail.matches(&gaps, first, last, &progress.staged);
        assert_eq!(rows.len(), 2);
        service.stage(start, rows, &mut progress).await?;
        drop(service);
        handle.await??;

        let (service, handle) = writer(dir.path(), &cfg, now)?;
        let mut progress = Progress::default();
        service.restore(start, &mut progress).await?;
        let (first, last) = progress.stage_page(&gaps, true).unwrap();
        assert_eq!(last, id(4));
        tail.update((0..7).map(recovered).collect())?;
        let rows = tail.matches(&gaps, first, last, &progress.staged);
        assert_eq!(rows.len(), 2);
        service.stage(start, rows, &mut progress).await?;
        assert_eq!(
            progress
                .staged
                .iter()
                .map(|t| t.id.number().unwrap())
                .collect::<Vec<_>>(),
            [id(1), id(2), id(4), id(5)]
        );
        assert_eq!(progress.stage_page(&gaps, true), None);
        drop(service);
        handle.await??;
        Ok(())
    }

    #[test]
    fn cached_tail_miss_for_a_newer_gap_waits_only_for_page_expiry() -> Result<()> {
        let rows = recorded_trades();
        let mut first = rows[0].clone();
        first.recovered = true;
        let mut tail = Tail::default();
        tail.update(vec![first])?;
        assert!(tail.recheck_at(rows[0].id.number().unwrap()).is_none());
        let newer = rows[1].id.number().unwrap();
        assert_eq!(tail.recheck_at(newer), tail.fetched.map(|at| at + TAIL_TTL));
        let progress = Progress {
            retry_at: tail.recheck_at(newer),
            empty_through: Some(newer),
            ..Default::default()
        };
        assert_eq!(progress.stage_page(&[(newer, newer)], true), None);
        let next = rows[3].id.number().unwrap();
        assert_eq!(
            progress.stage_page(&[(newer, newer), (next, next)], true),
            Some((newer, next))
        );
        Ok(())
    }

    #[test]
    fn one_market_deadline_parks_all_remote_windows_and_preserves_local_timers() {
        let mut schedule = Schedule::new((7, BTreeSet::new()));
        // This is the scheduler's queue of window keys, not exchange rows.
        for start in 0..1_000 {
            schedule.enqueue(start);
        }
        let now = Instant::now();
        for delay in [60, 90] {
            let until = now + Duration::from_secs(delay);
            assert!(
                schedule
                    .select(&[], Some((1_000, vec![(1, 2)])), true, Some(until))
                    .is_none()
            );
            assert_eq!(schedule.ready.len(), 1_000);
            assert!(schedule.work.is_empty());
            assert!(schedule.sleeping.is_empty());
            assert_eq!(schedule.next_wake(), Some(until));
        }
        let p = schedule.begin(999);
        assert_eq!(p.generation, Some(7));
        let due = now + Duration::from_secs(5);
        p.retry_at = Some(due);
        schedule.finish(999);
        assert_eq!(schedule.next_wake(), Some(due));
        assert_eq!(schedule.ready.len(), 999);
        schedule.wake(due);
        assert_eq!(schedule.ready.len(), 1_000);
        assert_eq!(schedule.next_wake(), Some(now + Duration::from_secs(90)));
        assert!(matches!(
            schedule.select(&[], Some((1_000, vec![(1, 2)])), true, None),
            Some(Job::Stage { start: 1_000, .. })
        ));
        assert_eq!(schedule.next_wake(), None);
    }

    #[test]
    fn quota_wait_preserves_page_cursor_and_blocks_new_tail_gaps() {
        let mut progress = Progress {
            next: 3,
            empty_through: Some(4),
            ..Progress::default()
        };
        for seconds in [60, 120] {
            let until = Instant::now() + Duration::from_secs(seconds);
            let error = anyhow::Error::new(crate::exchange::RestThrottle(until));
            progress.defer(&error);
            assert_eq!(progress.retry_at, Some(until));
            assert_eq!(progress.next, 3);
            assert_eq!(progress.failures, 0);
            for tail_only in [true, false] {
                assert_eq!(progress.stage_page(&[(3, 4), (8, 9)], tail_only), None);
            }
        }
        progress.retry_at = Some(Instant::now());
        assert_eq!(progress.stage_page(&[(3, 4), (8, 9)], true), Some((3, 9)));
    }

    #[test]
    fn cursor_only_progress_preserves_backoff() {
        let mut progress = Progress::default();
        for failures in 1..=4 {
            progress.defer(&std::io::Error::from(std::io::ErrorKind::TimedOut).into());
            progress.advance(false);
            assert_eq!(progress.failures, failures);
            assert!(!progress.ready());
        }
        progress.advance(true);
        assert_eq!(progress.failures, 0);
        assert!(progress.ready());
    }
}
