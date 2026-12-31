//! A long export uses one transient queue slot at a time. Completed parts
//! live outside the scratch queue. Their receipts are the resume cursor.
mod clip;
mod inventory;
pub(in crate::api) mod quality;
mod reuse;
mod storage;

use super::{ApiError, App, Plan, Request, delivery, execute, filename, jobs, klines, queue};
use crate::exchange::archives::RangeLimits;
use crate::model::{Feed, now_ms};
use anyhow::Context;
use axum::{
    Extension, Json,
    extract::{Path, Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::Response,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use tokio::sync::{RwLock, Semaphore};
use tokio_util::sync::CancellationToken;

pub(super) struct Series {
    inspections: Arc<Semaphore>,
    current: Mutex<Option<Arc<Run>>>,
    scans: Arc<Semaphore>,
    // Serialize removal with admission, catalog scans and opening a file.
    // An already opened download keeps its own descriptor until it finishes.
    access: Arc<RwLock<()>>,
}

impl Default for Series {
    fn default() -> Self {
        Self {
            inspections: Arc::new(Semaphore::new(1)),
            current: Mutex::default(),
            scans: Arc::new(Semaphore::new(2)),
            access: Arc::default(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Running,
    Cancelling,
    Cancelled,
    Ready,
    Failed,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Order {
    #[default]
    NewestFirst,
    OldestFirst,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct SubmitQuery {
    #[serde(default)]
    order: Order,
}

impl Order {
    fn plan(self, q: &Request, now: u64, limits: RangeLimits) -> Result<Plan, ApiError> {
        match self {
            Self::NewestFirst => q.series_tail(now, limits),
            Self::OldestFirst => q.series_part(now, limits),
        }
        .map_err(invalid)
    }

    fn cursor(self, remaining: &Range<u64>) -> u64 {
        match self {
            Self::NewestFirst => remaining.end,
            Self::OldestFirst => remaining.start,
        }
    }
}

#[derive(Serialize)]
struct Status {
    state: Phase,
    next_ms: u64,
    part_from_ms: u64,
    part_to_ms: u64,
    parts: u64,
    rows: u64,
    bytes: u64,
    reused_parts: u64,
    reused_rows: u64,
    reused_bytes: u64,
    missing_bars: u64,
    job_id: Option<String>,
    error: Option<String>,
    retry_at_ms: Option<u64>,
}

struct Run {
    id: String,
    request: Request,
    order: Order,
    key: String,
    schema_version: u8,
    progress: Mutex<Status>,
    cancel: CancellationToken,
}

impl Series {
    pub(super) fn status(&self) -> Value {
        self.current
            .lock()
            .unwrap()
            .as_ref()
            .map_or(Value::Null, |s| s.view())
    }

    fn begin(&self, run: Arc<Run>) -> Result<(), ApiError> {
        let _access = self.access.try_read().map_err(|_| busy())?;
        let mut current = self.current.lock().unwrap();
        if current.as_ref().is_some_and(|s| s.active()) {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "Another server export is active. Wait for it to finish or cancel it.",
            ));
        }
        *current = Some(run);
        Ok(())
    }
}

impl Run {
    fn new(first: &Plan, window: Range<u64>, order: Order) -> Self {
        let mut request = first.request.clone();
        request.from_ms = window.start;
        request.to_ms = Some(window.end);
        let key = format!(
            "{}-v{}",
            filename(&request).trim_end_matches(".ndjson.gz"),
            first.schema_version
        );
        Self {
            id: format!("{:032x}", rand::random::<u128>()),
            progress: Mutex::new(Status {
                state: Phase::Running,
                next_ms: order.cursor(&window),
                part_from_ms: first.request.from_ms,
                part_to_ms: first.request.window().end,
                parts: 0,
                rows: 0,
                bytes: 0,
                reused_parts: 0,
                reused_rows: 0,
                reused_bytes: 0,
                missing_bars: 0,
                job_id: None,
                error: None,
                retry_at_ms: None,
            }),
            request,
            order,
            key,
            schema_version: first.schema_version,
            cancel: CancellationToken::new(),
        }
    }

    fn view(&self) -> Value {
        let mut view = serde_json::to_value(&self.request).expect("History request");
        let progress = self.progress.lock().unwrap();
        let fields = serde_json::to_value(&*progress).expect("History progress");
        view.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        view["id"] = self.id.clone().into();
        view["order"] = serde_json::json!(self.order);
        view["directory"] = format!("exports/{}", self.key).into();
        view["key"] = self.key.clone().into();
        view["schema_version"] = self.schema_version.into();
        view["kline_interval"] = self.request.kline_interval.clone().into();
        view
    }

    fn active(&self) -> bool {
        matches!(
            self.progress.lock().unwrap().state,
            Phase::Running | Phase::Cancelling
        )
    }

    fn finish(&self, result: Result<(), ApiError>) {
        let mut status = self.progress.lock().unwrap();
        status.job_id = None;
        status.state = match result {
            Ok(()) => Phase::Ready,
            Err(_) if self.cancel.is_cancelled() => Phase::Cancelled,
            Err(ApiError(_, message, retry)) => {
                status.error = Some(message);
                status.retry_at_ms = retry.map(|s| now_ms().saturating_add(s.saturating_mul(1000)));
                Phase::Failed
            }
        };
    }
}

fn invalid(e: anyhow::Error) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, e.to_string())
}

fn busy() -> ApiError {
    ApiError::new(
        StatusCode::CONFLICT,
        "Saved History is busy. Retry shortly.",
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct SeriesQuery {
    after: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct PartsQuery {
    after_ms: Option<u64>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct RemoveQuery {
    parts: u64,
    bytes: u64,
}

// Keep scans separate from the exchange listing permits. Hold the permit
// inside the worker so a disconnected client cannot start unbounded scans.
async fn scan(
    app: &App,
    limit: Option<usize>,
    read: impl FnOnce(&std::path::Path, usize) -> Result<Value, ApiError> + Send + 'static,
) -> Result<Json<Value>, ApiError> {
    let limit = limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Choose a limit between 1 and 100.",
        ));
    }
    let root = app
        .history
        .root
        .parent()
        .context("Missing data directory")?
        .join("exports");
    let permit = app
        .history
        .series
        .scans
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "Saved History is busy. Retry shortly.",
            )
        })?;
    let access = app
        .history
        .series
        .access
        .clone()
        .try_read_owned()
        .map_err(|_| busy())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _access = access;
        read(&root, limit).map(Json)
    })
    .await
    .map_err(anyhow::Error::from)?
}

pub(in crate::api) async fn list(
    State(app): State<App>,
    Query(q): Query<SeriesQuery>,
) -> Result<Json<Value>, ApiError> {
    scan(&app, q.limit, move |root, limit| {
        inventory::list(root, q.after.as_deref(), limit)
    })
    .await
}

pub(in crate::api) async fn parts(
    State(app): State<App>,
    Path(key): Path<String>,
    Query(q): Query<PartsQuery>,
) -> Result<Json<Value>, ApiError> {
    scan(&app, q.limit, move |root, limit| {
        inventory::parts(root, &key, q.after_ms, limit)
    })
    .await
}

pub(in crate::api) async fn remove(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    Path(key): Path<String>,
    Query(expected): Query<RemoveQuery>,
) -> Result<StatusCode, ApiError> {
    app.history.ensure_ready()?;
    let series = &app.history.series;
    let access = series
        .access
        .clone()
        .try_write_owned()
        .map_err(|_| busy())?;
    if series
        .current
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|r| r.active())
    {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "Wait for the active server export to finish before deleting saved data.",
        ));
    }
    // A disconnect cannot drop the lock while the filesystem is changing.
    app.jobs
        .clone()
        .spawn_blocking(move || {
            let _access = access;
            let root = app
                .history
                .root
                .parent()
                .context("Missing data directory")?
                .join("exports");
            inventory::remove(&root, &key, expected, &revoked)?;
            let mut current = app.history.series.current.lock().unwrap();
            if current.as_ref().is_some_and(|r| r.key == key) {
                *current = None;
            }
            Ok(StatusCode::NO_CONTENT)
        })
        .await
        .map_err(anyhow::Error::from)?
}

// A key names a committed export, independent of the ephemeral run ID.
// Never accept a filesystem path or require a new exchange request to read it.
async fn open_part(
    app: &App,
    key: String,
    start: u64,
) -> Result<(storage::Receipt, std::fs::File), ApiError> {
    let version =
        match key.rsplit_once("-v") {
            Some((name, v @ ("1" | "2")))
                if (1..=180).contains(&name.len())
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')) =>
            {
                if v == "1" { 1 } else { 2 }
            }
            _ => {
                return Err(ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "Invalid server export key.",
                ));
            }
        };
    let root = app
        .history
        .root
        .parent()
        .context("Missing data directory")?
        .join("exports");
    let access = app
        .history
        .series
        .access
        .clone()
        .try_read_owned()
        .map_err(|_| busy())?;
    tokio::task::spawn_blocking(move || {
        let _access = access;
        storage::open_saved(&root, &key, start, version)
    })
    .await
    .map_err(anyhow::Error::from)?
}

pub(in crate::api) async fn receipt(
    State(app): State<App>,
    Path((key, start)): Path<(String, u64)>,
) -> Result<Json<storage::Receipt>, ApiError> {
    let (receipt, _) = open_part(&app, key, start).await?;
    Ok(Json(receipt))
}

pub(in crate::api) async fn download(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    Path((key, start)): Path<(String, u64)>,
) -> Result<Response, ApiError> {
    let name = format!("{key}-{start}.ndjson.gz");
    let (part, file) = open_part(&app, key, start).await?;
    let response = super::attachment(&name)
        .header(axum::http::header::CONTENT_LENGTH, part.bytes)
        .header("x-history-rows", part.rows)
        .header("x-history-schema-version", u16::from(part.schema_version))
        .header("x-history-sha256", &part.sha256);
    let block = queue::DigestBlock {
        end: part.bytes,
        sha256: part.digest()?,
    };
    delivery::saved(app, revoked, response, file, block)
}

pub(in crate::api) async fn submit(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    Query(SubmitQuery { order }): Query<SubmitQuery>,
    body: Result<Json<Request>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(q) =
        body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid server export request."))?;
    app.history.ensure_ready()?;
    let now = now_ms();
    let window = q.series_window(now).map_err(invalid)?;
    let first = order.plan(&q, now, app.history.ranges.get())?;
    let run = Arc::new(Run::new(&first, window, order));
    app.history.series.begin(run.clone())?;
    let response = run.view();
    app.jobs.clone().spawn(async move {
        let result = run.execute(&app, &revoked, first).await;
        run.finish(result);
    });
    Ok((StatusCode::ACCEPTED, Json(response)))
}

pub(in crate::api) async fn cancel(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let current = app.history.series.current.lock().unwrap();
    let run = current
        .as_ref()
        .filter(|r| r.id == id)
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "Server export not found."))?;
    let mut p = run.progress.lock().unwrap();
    if matches!(p.state, Phase::Running) {
        p.state = Phase::Cancelling;
        run.cancel.cancel();
    }
    Ok(StatusCode::NO_CONTENT)
}

impl Run {
    async fn execute(
        &self,
        app: &App,
        revoked: &CancellationToken,
        mut plan: Plan,
    ) -> Result<(), ApiError> {
        let base = app
            .history
            .root
            .parent()
            .context("Missing data directory")?
            .to_owned();
        let mut remaining = self.request.clone();
        let mut saved = reuse::Catalog::find(self, &base, app, revoked).await?;
        loop {
            if self.cancel.is_cancelled() || revoked.is_cancelled() || app.stop.is_cancelled() {
                return Err(queue::cancelled());
            }
            let source = saved.select(&mut plan, remaining.window());
            let range = plan.request.window();
            let slot = app.history.submit(&plan, true)?;
            slot.job
                .series_id
                .set(self.id.clone())
                .expect("New export slot");
            {
                let mut p = self.progress.lock().unwrap();
                p.job_id = Some(slot.job.id.clone());
                p.part_from_ms = range.start;
                p.part_to_ms = range.end;
            }
            let mut result = 'work: {
                let part = self.part(app, revoked, &slot, plan, &base, source);
                tokio::pin!(part);
                let stopped = tokio::select! {
                    biased;
                    _=app.stop.cancelled()=>queue::cancelled(),
                    _=revoked.cancelled()=>ApiError::new(StatusCode::UNAUTHORIZED,"Token revoked"),
                    _=self.cancel.cancelled()=>queue::cancelled(),
                    _=slot.job.cancel.cancelled()=>queue::cancelled(),
                    result=&mut part=>break 'work result,
                };

                // Join any filesystem worker before a new run can clean
                // unfinished parts in the same directory.
                slot.job.cancel.cancel();
                let _ = part.await;
                Err(stopped)
            };
            // Once a whole part is synced, finish the atomic publication
            // even if a stop arrives. Never detach a publisher on cancellation.
            if let Ok((Some(stage), receipt, _)) = &mut result {
                stage.publish(receipt).await?;
            }
            if result.is_err() {
                slot.job.cancel.cancel();
            }
            drop(slot);
            let (_, part, reused) = result?;
            match self.order {
                Order::NewestFirst => remaining.to_ms = Some(range.start),
                Order::OldestFirst => remaining.from_ms = part.to_ms,
            }
            {
                let mut p = self.progress.lock().unwrap();
                p.job_id = None;
                p.next_ms = self.order.cursor(&remaining.window());
                p.parts += 1;
                p.bytes += part.bytes;
                p.rows += part.rows;
                if reused {
                    p.reused_parts += 1;
                    p.reused_rows += part.rows;
                    p.reused_bytes += part.bytes;
                }
                p.missing_bars += part.missing_bars;
            }
            if remaining.window().is_empty() {
                return Ok(());
            }
            plan = self
                .order
                .plan(&remaining, now_ms(), app.history.ranges.get())?;
        }
    }

    async fn part(
        &self,
        app: &App,
        revoked: &CancellationToken,
        slot: &queue::Permit,
        plan: Plan,
        base: &std::path::Path,
        source: reuse::Source,
    ) -> Result<(Option<storage::Stage>, storage::Receipt, bool), ApiError> {
        slot.wait(app, revoked).await?;
        let job = &slot.job;
        let range = plan.request.window();
        let dir = base.join("exports").join(&self.key);
        let end = range.end;
        let start = range.start;
        let first = self.order.cursor(&range) == self.order.cursor(&self.request.window());
        let worker = job.clone();
        let stop = self.cancel.clone();
        let version = self.schema_version;
        let existing = tokio::task::spawn_blocking(move || {
            let mut budget = worker.cpu_budget_with_cancel(stop.clone());
            storage::prepare(&dir, first, start, end, version, || {
                budget.pace();
                !stop.is_cancelled() && !worker.cancel.is_cancelled()
            })
        })
        .await
        .map_err(anyhow::Error::from)??;
        let (stage, file) = match existing {
            storage::Part::Complete(receipt) if receipt.to_ms == end => {
                return Ok((None, receipt, true));
            }
            storage::Part::Complete(_) => return Err(reuse::conflict(start)),
            storage::Part::Pending(..) if matches!(source, reuse::Source::Existing) => {
                return Err(reuse::conflict(start));
            }
            storage::Part::Pending(stage, file) => (stage, file),
        };
        if let reuse::Source::Saved(source) = source {
            let app = app.clone();
            let worker = job.clone();
            let (stage, receipt) = tokio::task::spawn_blocking(move || {
                source.reuse(&app, &worker, stage, file, &plan.request, version)
            })
            .await
            .map_err(anyhow::Error::from)??;
            return Ok((Some(stage), receipt, true));
        }
        app.engine
            .series_scratch(app.host.borrow().history_free(), 65536)
            .ok_or_else(jobs::space)?;
        let mut file = tokio::fs::File::from_std(file);
        let mut bytes = 0;
        if plan.request.feed == Feed::Kline {
            bytes = klines::write(app, revoked, slot, &mut file).await?.bytes;
        } else {
            let response = execute(app.clone(), revoked.clone(), plan, slot.clone()).await?;
            jobs::write(app, slot, &mut file, &mut bytes, response.into_body()).await?;
        }
        file.sync_all().await.map_err(|_| jobs::space())?;
        drop(file);
        let digest = job.take_period_digest(bytes)?;
        let summary = job.summary();
        let receipt = storage::Receipt::new(range, bytes, summary, digest, version);
        Ok((Some(stage), receipt, false))
    }
}
