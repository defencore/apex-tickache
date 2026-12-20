//! Direct HTTP exports and prepared exports compete for one execution slot.
//! A lease follows the actual worker, even after its HTTP client disconnects.
mod durable;
mod members;
pub(super) use members::Member;
mod resources;
use super::{delivery::Delivery, export::RawCache};
use durable::Progress;
use std::path::PathBuf;
#[cfg(test)]
mod tests;
use super::{ApiError, App, Plan, Request};
pub(crate) use crate::exchange::archives::Conversion;
use crate::{exchange::archives::Priority, model::now_ms};
use axum::http::StatusCode;
use resources::Resources;
pub(crate) use resources::{CpuBudget, Reservation};
use serde_json::{Value, json};
use std::{
    fs::File,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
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
    entries: Mutex<Vec<Entry>>,
    resources: Arc<Resources>,
    pub(super) raw: Arc<RawCache>,
    pub(super) delivery: Arc<Delivery>,
    pub(super) root: PathBuf,
    persist_lock: Mutex<()>,
    dirty: std::sync::atomic::AtomicBool,
    prefix: u64,
    serial: AtomicU64,
}

struct Entry {
    job: Arc<Job>,
    priority: Priority,
    state: State,
}

enum State {
    Queued,
    Running,
    Pausing,
    Paused,
    Finished {
        at: Instant,
        expires_ms: u64,
        result: Outcome,
    },
}

pub(super) struct Artifact {
    pub file: File,
    pub length: u64,
    pub filename: String,
    pub _storage: Arc<Mutex<Reservation>>,
}

type Outcome = Result<Arc<Artifact>, String>;

pub(crate) struct Job {
    pub(super) id: String,
    pub(super) request: Request,
    pub raw: Arc<RawCache>,
    pub(super) storage: Arc<Mutex<Reservation>>,
    pub(super) checkpoint: Mutex<Progress>,
    members: Mutex<Vec<members::Block>>,
    spill: std::sync::atomic::AtomicBool,
    reused_periods: AtomicU64,
    reused_files: AtomicU64,
    reused_bytes: AtomicU64,
    cached: AtomicU64,
    total: AtomicU64,
    schema_version: u8,
    direct: bool,
    created_ms: u64,
    created: Instant,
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
}

impl Job {
    fn matches(&self, plan: &Plan) -> bool {
        let q = &plan.request;
        self.conversion == q.conversion
            && self.same_stream(plan)
            && self.request.from_ms == q.from_ms
            && self.request.to_ms == q.to_ms
    }
    fn same_stream(&self, plan: &Plan) -> bool {
        let q = &plan.request;
        let r = &self.request;
        self.schema_version == plan.schema_version
            && r.exchange == q.exchange
            && r.market == q.market
            && r.symbol == q.symbol
            && r.feed == q.feed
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
            State::Queued => ("queued", None, None),
            State::Running => ("running", None, None),
            State::Finished {
                expires_ms, result, ..
            } => (
                if result.is_ok() { "ready" } else { "failed" },
                Some(*expires_ms),
                result.as_ref().err(),
            ),
        };
        let q = &job.request;
        json!({
            "exchange":q.exchange,"symbol":q.symbol,"market":q.market,"feed":q.feed,
            "source":q.source,"schema_version":job.schema_version,"from_ms":q.from_ms,"to_ms":q.to_ms,
            "id":job.id,"direct":job.direct,"priority":self.priority,"conversion":job.conversion,
            "position":position,"state":state,"filename":job.filename,
            "created_ms":job.created_ms,"expires_ms":expires,"error":error,
            "files_total":job.files.load(Relaxed),"downloaded":job.downloaded.load(Relaxed),
            "converted":job.converted.load(Relaxed),"downloaded_bytes":job.received.load(Relaxed),
            "reused_periods":job.reused_periods.load(Relaxed),"reused_bytes":job.reused_bytes.load(Relaxed),
            "reused_files":job.reused_files.load(Relaxed),
            "cached_bytes":job.cached.load(Relaxed),"checkpoint_files":job.checkpoint.lock().unwrap().periods,
            "input_bytes_total":std::num::NonZeroU64::new(job.total.load(Relaxed)),
            "rows":job.rows.load(Relaxed),"bytes":job.output.load(Relaxed)
        })
    }

    fn rank(&self, now: Instant) -> u64 {
        let base = match self.priority {
            Priority::Low => 0,
            Priority::Normal => 1,
            Priority::High => 2,
        };
        (base + now.saturating_duration_since(self.job.created).as_secs() / PROMOTE_SECS).min(2)
    }
}

fn waiting(entries: &[Entry]) -> Vec<usize> {
    let now = Instant::now();
    let mut order: Vec<_> = entries
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e.state, State::Queued))
        .map(|(i, _)| i)
        .collect();
    // Stable sort gives FIFO within an effective priority, including promotions.
    order.sort_by_key(|&i| std::cmp::Reverse(entries[i].rank(now)));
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

fn prune(entries: &mut Vec<Entry>) -> bool {
    let before = entries.len();
    entries.retain(|e| !matches!(e.state,State::Finished{at,..} if at.elapsed()>=TTL));
    let done = entries
        .iter()
        .enumerate()
        .filter_map(|(i, e)| match e.state {
            State::Finished { at, .. } => Some((at, i)),
            _ => None,
        });
    if done.clone().count() > FINISHED
        && let Some((_, i)) = done.min()
    {
        entries.remove(i);
    }
    entries.len() != before
}

fn unknown() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "History job not found or expired")
}
fn lookup(entries: &[Entry], id: &str) -> Result<usize, ApiError> {
    entries
        .iter()
        .position(|e| e.job.id == id)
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
        let resources = Arc::new(Resources::configured()?);
        Ok(Arc::new(Self {
            raw: Arc::new(RawCache::new(resources.scratch)?),
            delivery: Delivery::configured()?,
            root,
            persist_lock: Mutex::new(()),
            dirty: Default::default(),
            entries: Mutex::default(),
            resources,
            prefix: rand::random(),
            serial: AtomicU64::default(),
        }))
    }

    pub(super) fn pressure(&self) -> u8 {
        self.resources.pressure.load(Relaxed)
    }

    pub(crate) fn start_cleanup(self: &Arc<Self>, app: &App) {
        self.restart(app);
        let queue = Arc::downgrade(self);
        let engine = Arc::downgrade(&app.engine);
        let host = app.host.clone();
        let stop = app.stop.clone();
        tokio::spawn(async move {
            loop {
                let (Some(q), Some(engine)) = (queue.upgrade(), engine.upgrade()) else {
                    break;
                };
                let level = engine.history_pressure(&host.borrow());
                q.resources.pressure.store(level, Relaxed);
                q.raw.prune();
                if q.raw.bytes() > 0
                    && engine
                        .history_scratch(host.borrow().disk_free_bytes, 0)
                        .is_none()
                {
                    q.raw.evict(u64::MAX);
                }
                let changed = prune(&mut q.entries.lock().unwrap());
                if changed || q.dirty.load(Relaxed) {
                    q.save_logged().await;
                }
                drop(engine);
                drop(q);
                tokio::select! {
                    _=stop.cancelled()=>break,
                    _=tokio::time::sleep(Duration::from_millis(500))=>()
                }
            }
        });
    }

    fn trim(&self, entries: &mut Vec<Entry>) {
        if prune(entries) {
            self.dirty.store(true, Relaxed);
        }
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
    ) -> Arc<Job> {
        let q = &plan.request;
        let age =
            Duration::from_millis(now_ms().saturating_sub(created_ms).min(PROMOTE_SECS * 2000));
        Arc::new(Job {
            id,
            request: q.clone(),
            direct,
            created_ms,
            created: Instant::now().checked_sub(age).unwrap_or_else(Instant::now),
            ready: Notify::new(),
            cancel: CancellationToken::new(),
            conversion: q.conversion,
            schema_version: plan.schema_version,
            filename: super::filename(q),
            resources: self.resources.clone(),
            storage: storage.unwrap_or_else(|| {
                Arc::new(Mutex::new(Reservation::new(&self.resources, &self.raw)))
            }),
            raw: self.raw.clone(),
            checkpoint: Mutex::default(),
            members: Mutex::default(),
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
    ) -> Result<Permit, ApiError> {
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
        let job = self.make_job(plan, direct, id, now_ms(), None);
        entries.push(Entry {
            job: job.clone(),
            priority: plan.request.priority,
            state: State::Queued,
        });
        dispatch(entries);
        Ok(self.permit(job))
    }

    pub(in crate::api) fn submit(
        self: &Arc<Self>,
        plan: &Plan,
        direct: bool,
    ) -> Result<Permit, ApiError> {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        self.insert(&mut entries, plan, direct)
    }

    pub(super) fn submit_background(
        self: &Arc<Self>,
        plan: &Plan,
    ) -> Result<(Value, Option<Permit>), ApiError> {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        if !plan.archives.is_empty()
            && let Some(i) = entries.iter().position(|e| {
                let j = &e.job;
                !j.direct
                    && !j.cancel.is_cancelled()
                    && matches!(
                        e.state,
                        State::Running | State::Queued | State::Finished { result: Ok(_), .. }
                    )
                    && j.matches(plan)
            })
        {
            let mut response = view(&entries, i);
            response["reused"] = json!(true);
            return Ok((response, None));
        }
        let slot = self.insert(&mut entries, plan, false)?;
        Ok((view(&entries, entries.len() - 1), Some(slot)))
    }

    pub(super) fn pause(&self, id: &str) -> Result<Value, ApiError> {
        let mut entries = self.entries.lock().unwrap();
        let i = lookup(&entries, id)?;
        let e = &mut entries[i];
        if e.job.direct
            || e.job.cancel.is_cancelled()
            || !matches!(e.state, State::Queued | State::Running)
        {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "Only active background jobs can be paused.",
            ));
        }
        // A yielded sequential job can still own an open output file.
        // Let it finish cleanup before a new attempt reopens the same path.
        e.state =
            if matches!(e.state, State::Running) || e.job.checkpoint.lock().unwrap().periods > 0 {
                State::Pausing
            } else {
                State::Paused
            };
        e.job.cancel.cancel();
        Ok(view(&entries, i))
    }

    pub(super) fn resume(
        self: &Arc<Self>,
        id: &str,
        retry: bool,
    ) -> Result<(Value, Permit), ApiError> {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        let i = lookup(&entries, id)?;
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
        let plan = e
            .job
            .request
            .clone()
            .plan(now_ms())
            .map_err(|err| ApiError::new(StatusCode::CONFLICT, err.to_string()))?;
        let job = self.make_job(
            &plan,
            false,
            id.into(),
            e.job.created_ms,
            Some(e.job.storage.clone()),
        );
        job.restore_progress(*e.job.checkpoint.lock().unwrap());
        *job.members.lock().unwrap() = e.job.members.lock().unwrap().clone();
        entries[i].job = job.clone();
        entries[i].state = State::Queued;
        dispatch(&mut entries);
        Ok((view(&entries, i), self.permit(job)))
    }

    pub(super) fn list(&self) -> Value {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        let order = waiting(&entries);
        let mut jobs = Vec::with_capacity(entries.len());
        for entry in entries
            .iter()
            .filter(|e| matches!(e.state, State::Running | State::Pausing))
        {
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
        let r = &self.resources;
        json!({"jobs":jobs,"limits":{"max_waiting":WAITING,"scratch_bytes":r.scratch,
            "used_bytes":r.used.load(Relaxed),"download_bytes_per_second":r.bps,
            "cpu_percent":r.percent,"ttl_ms":TTL.as_millis(),"throttled":self.pressure()>0,
            "pressure":(["normal","moderate","high","critical"][self.pressure() as usize]),
            "effective_download_bps":r.input_rate(),"effective_cpu_percent":r.cpu_percent(),
            "output_bps":self.delivery.rate(self.pressure()),
            "raw_cache_bytes":self.raw.bytes(),"raw_cache_limit":self.raw.limit(),"raw_cache_hits":self.raw.hits()}})
    }

    pub(super) fn detail(&self, id: &str) -> Result<Value, ApiError> {
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        Ok(view(&entries, lookup(&entries, id)?))
    }

    pub(super) fn priority(&self, id: &str, priority: Priority) -> Result<Value, ApiError> {
        let mut entries = self.entries.lock().unwrap();
        let i = lookup(&entries, id)?;
        if !matches!(entries[i].state, State::Queued | State::Paused) {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "Only waiting or paused jobs can change priority.",
            ));
        }
        entries[i].priority = priority;
        Ok(view(&entries, i))
    }

    pub(super) fn remove(&self, id: &str) -> Result<(), ApiError> {
        let mut entries = self.entries.lock().unwrap();
        let i = lookup(&entries, id)?;
        entries[i].job.cancel.cancel();
        // The active job holds the slot through worker teardown.
        if matches!(entries[i].state, State::Pausing) {
            entries[i].state = State::Running;
        }
        if !matches!(entries[i].state, State::Running) {
            entries.remove(i);
        }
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
    pub(super) fn yield_to_higher_priority(&self) -> bool {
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
        let base = match entries[i].priority {
            Priority::High => 2,
            Priority::Normal => 1,
            Priority::Low => 0,
        };
        if entries[next].rank(Instant::now()) <= base {
            return false;
        }
        entries[i].state = State::Queued;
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
            self.job.ready.notified().await;
            // A restored background job can be dispatched before the first
            // disk sample when the recorder's free-space guard is disabled.
            if !self.job.direct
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
            self.queue.dirty.store(true, Relaxed);
        }
        let Some(i) = entries.iter().position(|e| Arc::ptr_eq(&e.job, &self.job)) else {
            return;
        };
        let entry = &mut entries[i];
        if matches!(entry.state, State::Pausing | State::Paused) {
            let progress = *entry.job.checkpoint.lock().unwrap();
            entry.job.restore_progress(progress);
            entry.job.storage.lock().unwrap().truncate(progress.bytes);
            entry.state = State::Paused;
        } else if self.stopping.load(Relaxed) && !entry.job.cancel.is_cancelled() {
            entry.state = State::Queued;
        } else if entry.job.direct || entry.job.cancel.is_cancelled() {
            entries.remove(i);
        } else {
            let result = self
                .outcome
                .get_mut()
                .unwrap()
                .take()
                .unwrap_or_else(|| Err("History worker stopped unexpectedly.".to_owned()));
            entry.state = State::Finished {
                at: Instant::now(),
                expires_ms: now_ms() + TTL.as_millis() as u64,
                result,
            };
            self.queue.trim(&mut entries);
        }
        dispatch(&mut entries);
    }
}
