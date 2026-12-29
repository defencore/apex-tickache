//! Direct HTTP exports and prepared exports compete for one execution slot.
//! A lease follows the actual worker, even after its HTTP client disconnects.
mod activity;
pub(super) use activity::Stage;
pub(in crate::api) mod audit;
mod durable;
mod members;
pub(super) use members::{DigestBlock, Member, OutputHash};
mod resources;
mod settings;
pub(in crate::api::history) use settings::Policy;
pub(in crate::api) use settings::update_resources;
mod startup;
use super::{delivery::Delivery, export::RawCache};
pub(super) use durable::{Edit, Progress};
use std::path::PathBuf;
#[cfg(test)]
mod tests;
use super::{ApiError, App, Plan, Request};
pub(crate) use crate::exchange::archives::Conversion;
use crate::{
    exchange::{
        archives::{Priority, RangeLimits},
        history_trades::Pagination,
    },
    model::{Feed, candle_ms, now_ms},
};
use axum::http::StatusCode;
use resources::Resources;
pub(crate) use resources::{CpuBudget, Reservation};
use serde_json::{Value, json};
use std::{
    fs::File,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const WAITING: usize = 12;
const FINISHED: usize = 16;
const TTL: Duration = Duration::from_secs(1800);
const PROMOTE_SECS: u64 = 60;

pub(crate) struct Queue {
    pub(super) series: super::series::Series,
    pub(super) ranges: super::ranges::Settings,
    audit: audit::Checks,
    pub(super) cooldowns: Arc<super::cooldown::Registry>,
    // Zero only after restoration has registered every saved worker.
    retry_seconds: AtomicU64,
    started: AtomicBool,
    entries: Mutex<Vec<Entry>>,
    removals: Mutex<Removals>,
    resources: Arc<Resources>,
    pub(super) raw: Arc<RawCache>,
    pub(super) delivery: Arc<Delivery>,
    pub(super) root: PathBuf,
    // Queue concurrent index mutations as async waiters instead of dedicating a
    // blocking thread to each client waiting on the same index write.
    pub(super) mutations: Arc<tokio::sync::Mutex<()>>,
    persist_lock: Mutex<()>,
    dirty: std::sync::atomic::AtomicBool,
    index_retry: Mutex<Backoff>,
    prefix: u64,
    serial: AtomicU64,
}

struct Entry {
    job: Arc<Job>,
    priority: Priority,
    queued_at: Instant,
    state: State,
}

#[derive(Clone, Copy, Default)]
struct Backoff {
    failures: u8,
    next: Option<Instant>,
}

impl Backoff {
    fn due(self) -> bool {
        self.next.is_none_or(|next| Instant::now() >= next)
    }

    fn failed(&mut self) {
        let seconds = (1u64 << self.failures).min(60);
        self.next = Some(Instant::now() + Duration::from_secs(seconds));
        self.failures = (self.failures + 1).min(6);
    }
}

// Keep just the name and the byte charge while the index is being committed.
// Retaining an entire job here would also pin open files and digest tables.
struct Removal {
    id: String,
    // Only an index commit can authorize the first unlink attempt.
    retry: Option<Backoff>,
    _storage: Arc<Mutex<Reservation>>,
}

#[derive(Default)]
struct Removals {
    files: Vec<Removal>,
    in_flight: usize,
    // A previous run may have left arbitrarily many unindexed files.
    // Charge them together without retaining their names in memory.
    orphans: Option<Orphans>,
}

struct Orphans {
    count: usize,
    storage: Reservation,
    retry_at: Instant,
}

impl Removals {
    fn len(&self) -> usize {
        (self.files.len() + self.in_flight)
            .saturating_add(self.orphans.as_ref().map_or(0, |o| o.count))
    }

    fn due(&self) -> bool {
        self.files.iter().any(|f| f.retry.is_some_and(Backoff::due))
            || self
                .orphans
                .as_ref()
                .is_some_and(|o| Instant::now() >= o.retry_at)
    }
}

enum State {
    // Reserve capacity while committing the index. The job cannot be
    // dispatched, listed, reused or looked up before the write succeeds.
    Admitting,
    Queued,
    Running,
    // Direct output is backed up. Keep the bounded converter and its input,
    // but let another job use the execution slot until the reader advances.
    WaitingForReader,
    Pausing,
    Paused,
    // The file is complete and synced. Keep it private until the index
    // containing this exact result has also been made durable.
    Finalizing(Arc<Artifact>),
    Finished {
        at: Instant,
        expires_ms: u64,
        result: Outcome,
    },
}

pub(super) struct Artifact {
    pub file: File,
    pub length: u64,
    pub(super) integrity: Vec<DigestBlock>,
    pub filename: String,
    pub coverage: Option<&'static str>,
    pub summary: DownloadSummary,
    pub _storage: Arc<Mutex<Reservation>>,
}

pub(super) struct DownloadSummary {
    pub rows: u64,
    pub missing_bars: Option<u64>,
    pub pagination: Option<Pagination>,
}

type Outcome = Result<Arc<Artifact>, Failure>;

pub(super) struct Failure {
    message: String,
    status: Option<u16>,
    retry_at_ms: Option<u64>,
}

impl From<ApiError> for Failure {
    fn from(ApiError(status, message, retry_after): ApiError) -> Self {
        Self {
            message,
            status: Some(status.as_u16()),
            retry_at_ms: retry_after.map(|s| now_ms().saturating_add(s.saturating_mul(1000))),
        }
    }
}

impl From<&str> for Failure {
    fn from(message: &str) -> Self {
        ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, message).into()
    }
}

pub(crate) struct Job {
    pub(super) id: String,
    pub(super) request: Request,
    activity: Mutex<activity::Activity>,
    pub raw: Arc<RawCache>,
    pub(super) storage: Arc<Mutex<Reservation>>,
    // A worker can finish the last write just as pause wins the queue lock.
    // Keep the suffix charged until the blocking index writer removes it.
    pending_trim: Mutex<Option<Backoff>>,
    refresh: bool,
    pub(super) checkpoint: Mutex<Progress>,
    pub(super) okx_tail: Mutex<Option<[u8; 32]>>,
    members: Mutex<Vec<members::Block>>,
    digests: Mutex<members::Digests>,
    spill: std::sync::atomic::AtomicBool,
    reused_periods: AtomicU64,
    reused_files: AtomicU64,
    reused_bytes: AtomicU64,
    cached: AtomicU64,
    total: AtomicU64,
    schema_version: u8,
    legacy_boundaries: bool,
    pub(super) direct: bool,
    // A server export borrows a transient direct slot, but still needs a
    // checksum for the file that will outlive that slot.
    pub(super) series_id: std::sync::OnceLock<String>,
    created_ms: u64,
    ready: Notify,
    pub cancel: CancellationToken,
    pub conversion: Conversion,
    pub filename: String,
    resources: Arc<Resources>,
    next_byte: Mutex<Instant>,
    files: AtomicU64,
    downloaded: AtomicU64,
    converted: AtomicU64,
    received: AtomicU64,
    rows: AtomicU64,
    output: AtomicU64,
    pub(super) missing_bars: AtomicU64,
    pub(super) effective_to_ms: AtomicU64,
    pub(super) partial: AtomicBool,
    pub(super) pagination: Mutex<Option<Pagination>>,
    yielded: std::sync::atomic::AtomicBool,
    reader_blocked: std::sync::atomic::AtomicBool,
}

impl Job {
    fn defer_trim(&self, committed: u64) {
        if self.storage.lock().unwrap().exceeds(committed) {
            *self.pending_trim.lock().unwrap() = Some(Backoff::default());
        }
    }

    pub(super) async fn wait_turn(&self) {
        self.ready.notified().await;
    }

    pub(super) fn execution_plan(&self, now: u64) -> anyhow::Result<Plan> {
        let checkpoint = *self.checkpoint.lock().unwrap();
        if self.request.feed == Feed::Kline && checkpoint.kline.is_some() {
            // Previously committed pages can fall outside rolling venue
            // retention. Only the still-unfetched interval needs to be served.
            let plan = self.request.clone().restore_plan(now)?;
            let q = &plan.request;
            crate::exchange::kline::validate_range(
                &q.exchange,
                q.market,
                q.kline_interval.as_deref().unwrap_or_default(),
                super::klines::remaining(q, checkpoint)?,
                now,
            )?;
            Ok(plan)
        } else {
            // The operator's range limits govern new admissions. Previously
            // accepted jobs still check the venue lookback and current time.
            let mut plan = self
                .request
                .clone()
                .plan_with_limits(now, RangeLimits::MAX)?;
            if self.refresh {
                // The downloader clones the first archive when discovering
                // further Bitget parts, including alternate naming layouts.
                for archive in &mut plan.archives {
                    archive.refresh = true;
                }
            }
            Ok(plan)
        }
    }

    fn matches(&self, plan: &Plan) -> bool {
        self.conversion == plan.request.conversion && self.same_input(plan)
    }

    fn same_input(&self, plan: &Plan) -> bool {
        let q = &plan.request;
        self.same_stream(plan)
            && self.request.from_ms == q.from_ms
            && self.request.to_ms == q.to_ms
            && self.request.after_id == q.after_id
    }

    // Kline windows select opening times, but only closed candles qualify.
    // Identical query strings can therefore represent different final bars.
    fn matches_cutoff(&self, now: u64, queued: bool) -> bool {
        let Some(interval) = &self.request.kline_interval else {
            return true;
        };
        let Ok(step) = candle_ms(interval) else {
            return false;
        };
        let boundary = self.request.window().end.div_ceil(step) * step;
        match self.effective_to_ms.load(Relaxed) {
            // An unstarted job still selects its cutoff at dispatch. A
            // running worker may already be pinning a pre-rollover cutoff.
            0 => queued || self.created_ms >= boundary,
            end => end == boundary.min(now / step * step),
        }
    }

    pub(super) fn summary(&self) -> DownloadSummary {
        DownloadSummary {
            rows: self.rows.load(Relaxed),
            missing_bars: (self.request.feed == Feed::Kline)
                .then(|| self.missing_bars.load(Relaxed)),
            pagination: *self.pagination.lock().unwrap(),
        }
    }

    pub(super) fn coverage(&self) -> Option<&'static str> {
        use crate::exchange::archives::Kind;
        if self.legacy_boundaries {
            Some("unverified")
        } else if self.request.feed == Feed::Kline || self.request.source == Some(Kind::Archive) {
            None
        } else if self.partial.load(Relaxed) {
            Some("partial")
        } else {
            Some("unverified")
        }
    }

    fn same_stream(&self, plan: &Plan) -> bool {
        let q = &plan.request;
        let r = &self.request;
        !self.legacy_boundaries
            && self.schema_version == plan.schema_version
            && r.exchange == q.exchange
            && r.market == q.market
            && r.symbol == q.symbol
            && r.feed == q.feed
            && r.kline_interval == q.kline_interval
            && r.source == q.source
    }

    pub fn downloaded(&self) {
        self.downloaded.fetch_add(1, Relaxed);
    }
    pub fn converted(&self) {
        self.converted.fetch_add(1, Relaxed);
    }
    pub fn cached(&self, n: u64) {
        self.cached.fetch_add(n, Relaxed);
    }
    pub(super) fn input_size(&self, files: &[super::Archive]) {
        let size = files
            .iter()
            .map(|a| a.bytes)
            .try_fold(0u64, |s, b| s.checked_add(b?));
        if self.files.load(Relaxed) == files.len() as u64 {
            self.total.store(size.unwrap_or(0), Relaxed);
        }
    }
    pub(crate) fn input_length(&self, bytes: u64) {
        if self.files.load(Relaxed) == 1 {
            self.total.store(bytes, Relaxed);
        }
    }
    pub fn add_part(&self) {
        self.total.store(0, Relaxed);
        self.files.fetch_add(1, Relaxed);
    }
    pub fn add_rows(&self, n: u64) {
        self.rows.fetch_add(n, Relaxed);
    }
    pub fn add_bytes(&self, n: u64) {
        self.received.fetch_add(n, Relaxed);
    }
    pub fn add_output(&self, n: u64) {
        self.output.fetch_add(n, Relaxed);
    }
}

impl Entry {
    fn view(&self, position: Option<usize>) -> Value {
        let job = &self.job;
        let (state, expires, error) = match &self.state {
            State::Paused | State::Pausing => ("paused", None, None),
            State::Admitting | State::Queued => ("queued", None, None),
            State::Running | State::WaitingForReader | State::Finalizing(_) => {
                ("running", None, None)
            }
            State::Finished {
                expires_ms, result, ..
            } => (
                if result.is_ok() { "ready" } else { "failed" },
                Some(*expires_ms),
                result.as_ref().err(),
            ),
        };
        let q = &job.request;
        let mut result = json!({
            "exchange":q.exchange,"symbol":q.symbol,"market":q.market,"feed":q.feed,
            "source":q.source,"schema_version":job.schema_version,"from_ms":q.from_ms,"to_ms":q.to_ms,
            "id":job.id,"direct":job.direct,"priority":self.priority,"conversion":job.conversion,
            "position":position,"state":state,"filename":job.filename,
            "created_ms":job.created_ms,"expires_ms":expires,"error":error.map(|err| &err.message),
            "files_total":job.files.load(Relaxed),"downloaded":job.downloaded.load(Relaxed),
            "converted":job.converted.load(Relaxed),"downloaded_bytes":job.received.load(Relaxed),
            "reused_periods":job.reused_periods.load(Relaxed),"reused_bytes":job.reused_bytes.load(Relaxed),
            "reused_files":job.reused_files.load(Relaxed),
            "cached_bytes":job.cached.load(Relaxed),"checkpoint_files":job.checkpoint.lock().unwrap().periods,
            "input_bytes_total":std::num::NonZeroU64::new(job.total.load(Relaxed)),
            "rows":job.rows.load(Relaxed),"bytes":job.output.load(Relaxed)
        });
        if matches!(self.state, State::Running)
            && let Some(activity) = job.activity.lock().unwrap().view()
        {
            result["activity"] = activity;
        }
        if let Some(status) = error.and_then(|e| e.status) {
            result["error_status"] = json!(status);
        }
        if let Some(deadline) = error.and_then(|e| e.retry_at_ms) {
            result["retry_at_ms"] = json!(deadline);
        }
        if matches!(self.state, State::WaitingForReader) {
            result["waiting_for_reader"] = json!(true);
        }
        if matches!(self.state, State::Pausing) {
            result["pausing"] = json!(true);
        }
        if matches!(self.state, State::Finalizing(_)) {
            result["finalizing"] = json!(true);
        }
        if let Some(id) = q.after_id {
            result["after_id"] = json!(id);
        }
        if let Some(interval) = &q.kline_interval {
            result["kline_interval"] = json!(interval);
            let end = job.effective_to_ms.load(Relaxed);
            if end != 0 {
                result["effective_to_ms"] = json!(end);
            }
            if state == "ready" {
                result["missing_bars"] = json!(job.missing_bars.load(Relaxed));
            } else if let Some(cursor) = job.checkpoint.lock().unwrap().kline {
                result["checkpoint_next_ms"] = json!(cursor.next_ms);
            }
        }
        if state == "ready"
            && let Some(coverage) = job.coverage()
        {
            result["coverage"] = json!(coverage);
            if let Some(page) = *job.pagination.lock().unwrap() {
                result["stop_reason"] = json!(page.stop_reason);
                if let Some(id) = page.next_after_id {
                    result["next_after_id"] = json!(id.to_string());
                }
                if page.id_gap {
                    result["id_gap"] = json!(true);
                }
            }
        }
        result
    }

    fn base_rank(&self) -> u64 {
        match self.priority {
            Priority::Low => 0,
            Priority::Normal => 1,
            Priority::High => 2,
        }
    }

    fn rank(&self, now: Instant) -> u64 {
        (self.base_rank() + now.saturating_duration_since(self.queued_at).as_secs() / PROMOTE_SECS)
            .min(2)
    }

    fn enqueue(&mut self) {
        self.state = State::Queued;
        self.queued_at = Instant::now();
    }

    fn check_retry(&self, now: u64) -> Result<(), ApiError> {
        if let State::Finished {
            result: Err(error), ..
        } = &self.state
            && let Some(deadline) = error.retry_at_ms
            && deadline > now
        {
            return Err(ApiError::rate_limited(
                (deadline - now).div_ceil(1000),
                "This History request is rate limited. Wait until retry_at_ms.",
            ));
        }
        Ok(())
    }
}

fn check_duplicate_retry(entries: &[Entry], plan: &Plan) -> Result<(), ApiError> {
    // Changing the priority or conversion mode of an identical input must
    // not bypass a saved cooldown, including on another paused job.
    let now = now_ms();
    for entry in entries {
        if matches!(entry.state, State::Finished { result: Err(_), .. })
            && entry.job.same_input(plan)
        {
            entry.check_retry(now)?;
        }
    }
    Ok(())
}

fn waiting(entries: &[Entry]) -> Vec<usize> {
    let now = Instant::now();
    let mut order: Vec<_> = entries
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e.state, State::Queued))
        .map(|(i, _)| i)
        .collect();
    // FIFO at each effective rank. A job that yielded goes to the back of
    // its tier and must earn its promotion again while actually queued.
    order.sort_by_key(|&i| {
        (
            std::cmp::Reverse(entries[i].rank(now)),
            entries[i].queued_at,
        )
    });
    order
}

fn dispatch(entries: &mut [Entry]) {
    if entries
        .iter()
        .any(|e| matches!(e.state, State::Running | State::Pausing))
    {
        return;
    }
    if let Some(&i) = waiting(entries).first() {
        entries[i].state = State::Running;
        entries[i].job.ready.notify_one();
    }
}

fn unknown() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "History job not found or expired")
}
fn lookup(entries: &[Entry], id: &str) -> Result<usize, ApiError> {
    entries
        .iter()
        .position(|e| e.job.id == id && !matches!(e.state, State::Admitting))
        .ok_or_else(unknown)
}
fn view(entries: &[Entry], i: usize) -> Value {
    let pos = waiting(entries).iter().position(|&n| n == i).map(|n| n + 1);
    entries[i].view(pos)
}

impl Queue {
    #[cfg(test)]
    pub(crate) fn configured() -> anyhow::Result<Arc<Self>> {
        Self::build(PathBuf::new())
    }

    fn build(root: PathBuf) -> anyhow::Result<Arc<Self>> {
        let policy = Arc::new(Policy::load(&root)?);
        let resources = Arc::new(Resources::new(policy.clone()));
        Ok(Arc::new(Self {
            series: Default::default(),
            ranges: super::ranges::Settings::load(&root),
            audit: audit::Checks::configured()?,
            cooldowns: super::cooldown::Registry::for_queue(&root),
            retry_seconds: AtomicU64::default(),
            started: AtomicBool::default(),
            raw: Arc::new(RawCache::new(policy.clone())),
            delivery: Arc::new(Delivery::new(policy)),
            root,
            mutations: Default::default(),
            persist_lock: Mutex::new(()),
            dirty: Default::default(),
            index_retry: Default::default(),
            entries: Mutex::default(),
            removals: Mutex::default(),
            resources,
            prefix: rand::random(),
            serial: AtomicU64::default(),
        }))
    }

    pub(super) fn pressure(&self) -> u8 {
        self.resources.limits().level
    }

    // Keep probes independent of index writes, file cleanup and queue
    // locks. Missed ticks must not produce zero-length admission samples.
    fn start_pressure(&self, app: &App) {
        use tokio::time::{MissedTickBehavior, interval_at};
        const PERIOD: Duration = Duration::from_millis(500);
        let resources = Arc::downgrade(&self.resources);
        let engine = Arc::downgrade(&app.engine);
        let host = app.host.clone();
        let stop = app.stop.clone();
        let start = Instant::now();
        self.resources
            .record_pressure(start, app.engine.history_pressure(&host.borrow()));
        let mut timer = interval_at((start + PERIOD).into(), PERIOD);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    _ = timer.tick() => {}
                }
                let (Some(r), Some(engine)) = (resources.upgrade(), engine.upgrade()) else {
                    break;
                };
                r.record_pressure(Instant::now(), engine.history_pressure(&host.borrow()));
            }
        });
    }

    pub(crate) fn start_cleanup(self: &Arc<Self>, app: &App) {
        if self.started.swap(true, Relaxed) {
            return;
        }
        self.start_pressure(app);
        if self.is_ready() {
            self.start_workers(app);
        } else {
            let state = app.clone();
            app.jobs.spawn(async move {
                state.history.restore_when_available(&state).await;
            });
        }
    }

    fn start_workers(self: &Arc<Self>, app: &App) {
        self.restart(app);
        self.audit.schedule(app);
        let queue = Arc::downgrade(self);
        let engine = Arc::downgrade(&app.engine);
        let host = app.host.clone();
        let stop = app.stop.clone();
        // Join outstanding index writes before the next recorder generation.
        app.jobs.spawn(async move {
            loop {
                if stop.is_cancelled() {
                    break;
                }
                let (Some(q), Some(engine)) = (queue.upgrade(), engine.upgrade()) else {
                    break;
                };
                if q.raw.bytes() > 0 {
                    let low_space = engine
                        .history_scratch(host.borrow().history_free(), 0)
                        .is_none();
                    q.raw
                        .evict_async(if low_space { u64::MAX } else { 0 })
                        .await;
                }
                drop(engine);
                let trim_due = {
                    let mut entries = q.entries.lock().unwrap();
                    q.trim(&mut entries);
                    entries
                        .iter()
                        .any(|e| e.job.pending_trim.lock().unwrap().is_some_and(Backoff::due))
                };
                if (q.dirty.load(Relaxed) && q.index_retry.lock().unwrap().due())
                    || trim_due
                    || q.removals.lock().unwrap().due()
                {
                    q.save_logged().await;
                }
                drop(q);
                tokio::select! {
                    _=stop.cancelled()=>break,
                    _=tokio::time::sleep(Duration::from_millis(500))=>()
                }
            }
        });
    }

    // Called with the entries lock held as a job leaves the queue permanently.
    // Active writers keep their entries until the last lease is released.
    fn retire(&self, entry: &Entry) {
        if !entry.job.direct && !matches!(entry.state, State::Admitting) {
            self.removals.lock().unwrap().files.push(Removal {
                id: entry.job.id.clone(),
                retry: None,
                _storage: entry.job.storage.clone(),
            });
        }
    }

    fn trim(&self, entries: &mut Vec<Entry>) {
        let before = entries.len();
        entries.retain(|e| {
            if matches!(e.state, State::Finished { at, .. } if at.elapsed() >= TTL) {
                self.retire(e);
                return false;
            }
            true
        });
        // An index retry can publish several previously private results.
        loop {
            let done = entries
                .iter()
                .enumerate()
                .filter_map(|(i, e)| match e.state {
                    State::Finished { at, .. } => Some((at, i)),
                    _ => None,
                });
            if done.clone().count() <= FINISHED {
                break;
            }
            let (_, i) = done.min().unwrap();
            self.retire(&entries.remove(i));
        }
        if entries.len() != before {
            self.changed();
        }
    }

    fn changed(&self) {
        self.index_retry.lock().unwrap().next = None;
        self.dirty.store(true, Relaxed);
    }

    pub(super) fn ready_archive(&self, plan: &Plan) -> Option<Arc<Artifact>> {
        if plan.archives.is_empty() {
            return None;
        }
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        entries.iter().find_map(|e| {
            if let State::Finished {
                result: Ok(file), ..
            } = &e.state
                && e.job.matches(plan)
            {
                Some(file.clone())
            } else {
                None
            }
        })
    }

    fn make_job(
        &self,
        plan: &Plan,
        direct: bool,
        id: String,
        created_ms: u64,
        storage: Option<Arc<Mutex<Reservation>>>,
        refresh: bool,
    ) -> Arc<Job> {
        let q = &plan.request;
        Arc::new(Job {
            id,
            request: q.clone(),
            activity: Mutex::default(),
            series_id: Default::default(),
            direct,
            created_ms,
            ready: Notify::new(),
            cancel: CancellationToken::new(),
            conversion: q.conversion,
            schema_version: plan.schema_version,
            legacy_boundaries: false,
            filename: super::filename(q),
            resources: self.resources.clone(),
            storage: storage.unwrap_or_else(|| {
                Arc::new(Mutex::new(Reservation::new(&self.resources, &self.raw)))
            }),
            pending_trim: Default::default(),
            refresh,
            raw: self.raw.clone(),
            checkpoint: Mutex::default(),
            okx_tail: Mutex::default(),
            members: Mutex::default(),
            digests: Mutex::default(),
            spill: Default::default(),
            reused_periods: AtomicU64::default(),
            reused_files: AtomicU64::default(),
            reused_bytes: AtomicU64::default(),
            cached: AtomicU64::default(),
            total: AtomicU64::default(),
            next_byte: Mutex::new(Instant::now()),
            files: AtomicU64::new(plan.archives.len() as u64),
            downloaded: AtomicU64::default(),
            converted: AtomicU64::default(),
            received: AtomicU64::default(),
            rows: AtomicU64::default(),
            output: AtomicU64::default(),
            missing_bars: AtomicU64::default(),
            effective_to_ms: AtomicU64::default(),
            partial: AtomicBool::default(),
            pagination: Mutex::default(),
            yielded: Default::default(),
            reader_blocked: Default::default(),
        })
    }

    fn permit(self: &Arc<Self>, job: Arc<Job>) -> Permit {
        Permit {
            lease: Arc::new(Lease {
                queue: self.clone(),
                job: job.clone(),
                stopping: Default::default(),
                outcome: Mutex::default(),
            }),
            job,
        }
    }

    fn insert(
        self: &Arc<Self>,
        entries: &mut Vec<Entry>,
        plan: &Plan,
        direct: bool,
        state: State,
    ) -> Result<Permit, ApiError> {
        check_duplicate_retry(entries, plan)?;
        // Bound the retry list even if unlink persistently fails on tiny files.
        if !direct && self.removals.lock().unwrap().len() > WAITING + FINISHED {
            return Err(ApiError::new(
                StatusCode::INSUFFICIENT_STORAGE,
                "History output cleanup is blocked. Check storage and retry later.",
            ));
        }
        if entries
            .iter()
            .filter(|e| !matches!(e.state, State::Finished { .. }))
            .count()
            > WAITING
        {
            return Err(ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "History queue is full. Retry later.",
            ));
        }
        let id = format!("{:016x}-{}", self.prefix, self.serial.fetch_add(1, Relaxed));
        let job = self.make_job(plan, direct, id, now_ms(), None, false);
        entries.push(Entry {
            job: job.clone(),
            priority: plan.request.priority,
            queued_at: Instant::now(),
            state,
        });
        Ok(self.permit(job))
    }

    pub(in crate::api) fn submit(
        self: &Arc<Self>,
        plan: &Plan,
        direct: bool,
    ) -> Result<Permit, ApiError> {
        self.ensure_ready()?;
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        let slot = self.insert(&mut entries, plan, direct, State::Queued)?;
        dispatch(&mut entries);
        Ok(slot)
    }

    pub(super) fn submit_background(
        self: &Arc<Self>,
        plan: &Plan,
    ) -> Result<(Value, Option<Permit>), ApiError> {
        self.ensure_ready()?;
        // Blocking. Serialize the duplicate check with every durable queue
        // mutation, including resume and remove. Readers and direct exports
        // can continue while the index is on its way to disk.
        let _writer = self.persist_lock.lock().unwrap();
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        // Reuse identical in-flight Kline requests. A completed REST export
        // can gain bars later as the latest interval closes or gaps are filled.
        let archive = !plan.archives.is_empty();
        if (archive || plan.request.feed == Feed::Kline)
            && let Some(i) = entries.iter().position(|e| {
                let j = &e.job;
                !j.direct
                    && !j.cancel.is_cancelled()
                    && (matches!(
                        e.state,
                        State::Running | State::Queued | State::Finalizing(_)
                    ) || (archive && matches!(e.state, State::Finished { result: Ok(_), .. })))
                    && j.matches(plan)
                    && j.matches_cutoff(now_ms(), matches!(e.state, State::Queued))
            })
        {
            let mut response = view(&entries, i);
            response["reused"] = json!(true);
            return Ok((response, None));
        }
        let slot = self.insert(&mut entries, plan, false, State::Admitting)?;
        drop(entries);
        if let Err(error) = self.commit() {
            slot.job.cancel.cancel();
            drop(slot);
            self.reassert_index();
            return Err(error.into());
        }
        let mut entries = self.entries.lock().unwrap();
        // Direct jobs can arrive and finish during the write. The reserved
        // entry itself is invisible to dispatch and exempt from expiry.
        let i = entries
            .iter()
            .position(|e| Arc::ptr_eq(&e.job, &slot.job))
            .expect("History admission reservation");
        entries[i].enqueue();
        dispatch(&mut entries);
        Ok((view(&entries, i), Some(slot)))
    }

    fn begin_resume(
        self: &Arc<Self>,
        id: &str,
        retry: bool,
    ) -> Result<(Value, Permit, Entry), ApiError> {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        let mut i = lookup(&entries, id)?;
        if retry {
            entries[i].check_retry(now_ms())?;
        }
        if entries[i].job.pending_trim.lock().unwrap().is_some() {
            // Resume can get the persistence lock before the regular sweep.
            // Never attach a fresh reservation to an untrimmed file.
            let job = entries[i].job.clone();
            drop(entries);
            self.trim_output(&job).map_err(|error| {
                tracing::warn!(%error, %id, "Could not roll back history output");
                super::jobs::space()
            })?;
            entries = self.entries.lock().unwrap();
            i = lookup(&entries, id)?;
        }
        let e = &entries[i];
        if !matches!(
            (&e.state, retry),
            (State::Paused, false) | (State::Finished { result: Err(_), .. }, true)
        ) {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "Wait for a paused job to stop before resuming, or retry a failed job.",
            ));
        }
        if retry
            && entries
                .iter()
                .filter(|e| !matches!(e.state, State::Finished { .. }))
                .count()
                > WAITING
        {
            return Err(ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "History queue is full.",
            ));
        }
        let progress = *e.job.checkpoint.lock().unwrap();
        // Retry all pages after a wholly empty Kline result. The exchange
        // may have published previously absent candles in the meantime.
        let empty_klines = retry
            && progress.kline.is_some()
            && progress.rows == 0
            && matches!(&e.state, State::Finished { result: Err(error), .. }
                if error.message == super::klines::NO_CANDLES);
        let plan = if empty_klines {
            e.job
                .request
                .clone()
                .plan_with_limits(now_ms(), RangeLimits::MAX)
        } else {
            e.job.execution_plan(now_ms())
        }
        .map_err(|err| ApiError::new(StatusCode::CONFLICT, err.to_string()))?;
        check_duplicate_retry(&entries, &plan)?;
        // A sequential export can commit every empty period, then fail
        // because there were no matching rows. Rechecking that request must
        // start from period zero and fetch fresh input from the venue.
        let empty = retry
            && !plan.archives.is_empty()
            && progress.bytes == 0
            && (progress.periods == plan.archives.len()
                || matches!(&e.state, State::Finished { result: Err(error), .. }
                    if error.message == super::export::NO_ROWS));
        let job = self.make_job(
            &plan,
            false,
            id.into(),
            e.job.created_ms,
            // A failed integrity check resets the checkpoint. Readers of the
            // retired file keep its reservation separate from the next run.
            (progress.bytes > 0).then(|| e.job.storage.clone()),
            empty || e.job.refresh,
        );
        if empty_klines {
            super::klines::remaining(&plan.request, progress)?;
            job.restore_progress(progress.without_output(&plan.request));
        } else if !empty {
            job.restore_progress(progress);
            *job.members.lock().unwrap() = e.job.members.lock().unwrap().clone();
            job.restore_digests(e.job.digest_blocks(progress.bytes));
        }
        let replacement = Entry {
            job: job.clone(),
            state: State::Queued,
            queued_at: Instant::now(),
            priority: e.priority,
        };
        let previous = std::mem::replace(&mut entries[i], replacement);
        dispatch(&mut entries);
        Ok((view(&entries, i), self.permit(job), previous))
    }

    pub(super) fn list(&self) -> Value {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        let order = waiting(&entries);
        let mut jobs = Vec::with_capacity(entries.len());
        for entry in entries.iter().filter(|e| {
            matches!(
                e.state,
                State::Running | State::Pausing | State::WaitingForReader | State::Finalizing(_)
            )
        }) {
            jobs.push(entry.view(None));
        }
        for (pos, i) in order.into_iter().enumerate() {
            jobs.push(entries[i].view(Some(pos + 1)));
        }
        for entry in entries.iter().filter(|e| matches!(e.state, State::Paused)) {
            jobs.push(entry.view(None));
        }
        for entry in entries
            .iter()
            .rev()
            .filter(|e| matches!(e.state, State::Finished { .. }))
        {
            jobs.push(entry.view(None));
        }
        drop(entries);
        let r = &self.resources;
        let limits = r.limits();
        let level = limits.level;
        let config = limits.config;
        json!({"jobs":jobs,"server_export":self.series.status(),
            "resource_limits":config,"resource_defaults":r.policy.defaults,
            "resource_minima":r.policy.minima,"resource_maxima":r.policy.maxima,
            "limits":{"max_waiting":WAITING,"scratch_bytes":config.scratch_bytes,
            "used_bytes":r.used.load(Relaxed),"download_bytes_per_second":config.download_bytes_per_second,
            "cpu_percent":config.cpu_percent,"ttl_ms":TTL.as_millis(),"throttled":level>0,
            "pressure":(["normal","moderate","high","critical"][level as usize]),
            "pressure_age_ms":limits.age_ms,
            "pending_removals":self.removals.lock().unwrap().len(),
            "effective_download_bps":limits.input_rate,"effective_cpu_percent":limits.cpu_percent,
            "output_bps":Delivery::effective_rate(config.output_bps, level),
            "raw_cache_bytes":self.raw.bytes(),"raw_cache_limit":config.raw_cache_limit,"raw_cache_hits":self.raw.hits()}})
    }

    pub(super) fn detail(&self, id: &str) -> Result<Value, ApiError> {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        Ok(view(&entries, lookup(&entries, id)?))
    }

    // The archive worker calls this only while the compressor is stopped at
    // a bounded output frame. Parallel prefetch observes the same pause.
    pub(super) fn wait_for_reader(&self, job: &Arc<Job>) -> anyhow::Result<()> {
        let mut entries = self.entries.lock().unwrap();
        let Some(entry) = entries.iter_mut().find(|e| Arc::ptr_eq(&e.job, job)) else {
            anyhow::bail!("History export removed");
        };
        anyhow::ensure!(
            job.direct && matches!(entry.state, State::Running),
            "Expected an active direct export"
        );
        job.reader_blocked.store(true, Relaxed);
        entry.state = State::WaitingForReader;
        dispatch(&mut entries);
        Ok(())
    }

    pub(super) async fn reader_ready(&self, job: &Arc<Job>) -> anyhow::Result<()> {
        {
            let mut entries = self.entries.lock().unwrap();
            let Some(entry) = entries.iter_mut().find(|e| Arc::ptr_eq(&e.job, job)) else {
                anyhow::bail!("History export removed");
            };
            anyhow::ensure!(
                matches!(entry.state, State::WaitingForReader),
                "Expected a blocked direct export"
            );
            entry.enqueue();
            dispatch(&mut entries);
        }
        job.wait_turn().await;
        job.reader_blocked.store(false, Relaxed);
        Ok(())
    }

    pub(super) fn artifact(&self, id: &str) -> Result<Arc<Artifact>, ApiError> {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        match &entries[lookup(&entries, id)?].state {
            State::Finished {
                result: Ok(file), ..
            } => Ok(file.clone()),
            _ => Err(ApiError::new(
                StatusCode::CONFLICT,
                "History file is not ready.",
            )),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Permit {
    pub job: Arc<Job>,
    lease: Arc<Lease>,
}

impl Permit {
    pub(super) fn yield_to_waiter(&self) -> bool {
        let mut entries = self.lease.queue.entries.lock().unwrap();
        let Ok(i) = lookup(&entries, &self.job.id) else {
            return false;
        };
        if !matches!(entries[i].state, State::Running) {
            return false;
        }
        let Some(&next) = waiting(&entries).first() else {
            return false;
        };
        if entries[next].rank(Instant::now()) < entries[i].base_rank() {
            return false;
        }
        self.job.yielded.store(true, Relaxed);
        entries[i].enqueue();
        entries[next].state = State::Running;
        entries[next].job.ready.notify_one();
        true
    }
    #[cfg(test)]
    pub(super) fn view(&self) -> Result<Value, ApiError> {
        self.lease.queue.detail(&self.job.id)
    }

    pub(super) fn stopping(&self) {
        self.lease.stopping.store(true, Relaxed);
    }
    pub(super) fn finish(&self, result: Outcome) {
        *self.lease.outcome.lock().unwrap() = Some(result);
    }

    pub(super) async fn wait(
        &self,
        app: &App,
        revoked: &CancellationToken,
    ) -> Result<(), ApiError> {
        let admitted = async {
            self.job.wait_turn().await;
            // A restored background job can be dispatched before the first
            // disk sample when the recorder's free-space guard is disabled.
            if !self.job.direct
                || self.job.request.feed == Feed::Kline
                || self.job.request.source == Some(crate::exchange::archives::Kind::Archive)
            {
                let mut host = app.host.clone();
                if host.borrow_and_update().disk_free_bytes.is_none() {
                    let _ = tokio::time::timeout(Duration::from_secs(3), host.changed()).await;
                }
            }
            self.job.wait_input().await;
        };
        tokio::select! {
            biased;
            _=app.stop.cancelled()=>Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE,"Service stopping")),
            _=revoked.cancelled()=>Err(ApiError::new(StatusCode::UNAUTHORIZED,"Token revoked")),
            _=self.job.cancel.cancelled()=>Err(cancelled()),
            _=admitted=>Ok(()),
        }
    }
}

pub(super) fn cancelled() -> ApiError {
    ApiError::new(StatusCode::CONFLICT, "History job cancelled")
}

struct Lease {
    queue: Arc<Queue>,
    job: Arc<Job>,
    outcome: Mutex<Option<Outcome>>,
    stopping: std::sync::atomic::AtomicBool,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut entries = self.queue.entries.lock().unwrap();
        if !self.job.direct {
            self.queue.changed();
        }
        let Some(i) = entries.iter().position(|e| Arc::ptr_eq(&e.job, &self.job)) else {
            return;
        };
        let entry = &mut entries[i];
        if matches!(entry.state, State::Pausing | State::Paused) {
            // Close a completed but unpublished artifact before the sweep
            // can unlink its path and return its space to other jobs.
            drop(self.outcome.get_mut().unwrap().take());
            let progress = *entry.job.checkpoint.lock().unwrap();
            entry.job.restore_progress(progress);
            entry.job.defer_trim(progress.bytes);
            entry.state = State::Paused;
        } else if self.stopping.load(Relaxed) && !entry.job.cancel.is_cancelled() {
            entry.enqueue();
        } else if entry.job.direct || entry.job.cancel.is_cancelled() {
            self.queue.retire(&entries.remove(i));
        } else {
            let result = self
                .outcome
                .get_mut()
                .unwrap()
                .take()
                .unwrap_or_else(|| Err("History worker stopped unexpectedly.".into()));
            entry.state = match result {
                Ok(file) => State::Finalizing(file),
                Err(message) => {
                    let committed = entry.job.checkpoint.lock().unwrap().bytes;
                    entry.job.defer_trim(committed);
                    State::Finished {
                        at: Instant::now(),
                        expires_ms: now_ms() + TTL.as_millis() as u64,
                        result: Err(message),
                    }
                }
            };
            self.queue.trim(&mut entries);
        }
        dispatch(&mut entries);
    }
}
