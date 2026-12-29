//! History reads public market data without creating subscriptions. Native
//! candles share symbol discovery and exchange budgets with live capture.
//! Exports stay out of recorder queues, retention and latency statistics.
mod cooldown;
pub(super) mod delivery;
mod export;
pub(crate) use export::worker_main;
pub(super) mod jobs;
mod klines;
mod public;
mod ranges;
pub(super) mod series;
pub(super) use ranges::update_limits;
pub(crate) mod queue;

use super::{ApiError, App, Role};
use crate::exchange::archives::Priority;
use crate::{
    exchange::archives::{self, Archive, Availability, Kind, MAX_FILE, Plan, RangeLimits, Request},
    model::{Feed, now_ms},
};
use anyhow::Context;
use axum::{
    Extension, Json,
    body::Body,
    extract::{Query, State, rejection::QueryRejection},
    http::{Method, StatusCode, header},
    response::Response,
};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

static LISTS: Semaphore = Semaphore::const_new(2);
const PROBE_TIMEOUT: Duration = Duration::from_secs(8);
const LIST_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) async fn sources(State(app): State<App>) -> Json<Value> {
    source_catalog(&app, app.history.ranges.get())
}

fn source_catalog(app: &App, limits: RangeLimits) -> Json<Value> {
    Json(json!({
        "server_ms": now_ms(),
        "sources": archives::sources_with_limits(app.engine.exchanges(), limits),
        "max_days": limits.daily_files,
        "max_archive_bytes": MAX_FILE,
        "range_limits": limits,
        "range_defaults": RangeLimits::default(),
        "range_maxima": RangeLimits::MAX,
        "server_export": true,
        "server_export_orders": ["newest_first", "oldest_first"],
        "server_export_reuse": true,
        "server_export_inventory": true,
        "server_export_delete": true,
    }))
}

fn admit(queue: &queue::Queue, request: Request) -> Result<Plan, ApiError> {
    let plan = request
        .plan_with_limits(now_ms(), queue.ranges.get())
        .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, err.to_string()))?;
    check_staging(&plan)?;
    Ok(plan)
}

fn check_staging(plan: &Plan) -> Result<(), ApiError> {
    // Avoid probing and downloading dozens of archives for a conversion
    // that cannot fit. The downloader also counts dynamically discovered parts.
    if plan.request.conversion == queue::Conversion::AfterDownload
        && plan.archives.len() > export::MAX_STAGED_FILES
    {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Download first supports up to 64 files including parts. Select sequential or parallel conversion.",
        ));
    }
    Ok(())
}

fn plan(
    queue: &queue::Queue,
    query: Result<Query<Request>, QueryRejection>,
) -> Result<Plan, ApiError> {
    let Query(request) = query.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Check exchange, market, symbol, feed, source, kline_interval, from_ms, to_ms and after_id",
        )
    })?;
    admit(queue, request)
}

// A dedicated client keeps authorization and the venue's live connection
// budget out of this path. Never accept a user URL or follow a redirect.
#[derive(Clone)]
struct Client {
    http: reqwest::Client,
    limits: Arc<cooldown::Registry>,
}

fn client(queue: &queue::Queue) -> Result<Client, ApiError> {
    Ok(Client {
        http: http_client()?,
        limits: queue.cooldowns.clone(),
    })
}

fn http_client() -> Result<reqwest::Client, ApiError> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    if let Some(c) = CLIENT.get() {
        return Ok(c.clone());
    }
    let client = reqwest::Client::builder()
        .user_agent(concat!(
            env!("CARGO_PKG_NAME"),
            "/",
            env!("CARGO_PKG_VERSION")
        ))
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(cooldown::PER_HOST)
        .connect_timeout(PROBE_TIMEOUT)
        .read_timeout(Duration::from_secs(20))
        .build()
        .map_err(|_| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not start archive client",
            )
        })?;
    Ok(CLIENT.get_or_init(|| client).clone())
}

// Every HTTP attempt goes through the same check, including a fallback
// layout, retry, range resume and checksum. The pressure level can change
// during host admission. Release the slot before waiting for local relief.
impl Client {
    async fn acquire(&self, url: &str, job: &queue::Job) -> Result<OwnedSemaphorePermit, ApiError> {
        loop {
            if job.wait_input().await == 0 {
                return Err(queue::cancelled());
            }
            let permit = self.limits.acquire(url).await?;
            if job.input_rate() > 0 {
                return Ok(permit);
            }
        }
    }
}

async fn probe(
    client: &Client,
    file: &mut Archive,
    job: Option<&queue::Job>,
) -> Result<(), ApiError> {
    if file.status == Availability::Missing {
        return Ok(());
    }
    (file.status, file.bytes) = probe_url(client, &file.url, job).await?;
    if file.status == Availability::Available {
        return Ok(());
    }
    // Bitget and OKX have changed file naming conventions over time.
    for candidate in std::mem::take(&mut file.alternatives) {
        if file.status == Availability::Available {
            // An unprobed layout is still usable if GET later returns 404.
            file.alternatives.push(candidate);
        } else {
            let (status, bytes) = probe_url(client, &candidate, job).await?;
            consider_candidate(file, candidate, status, bytes);
        }
    }
    Ok(())
}

// Prefer a positive HEAD, then keep every inconclusive layout in catalog
// order. Only a definitive 404/410 eliminates a candidate.
fn consider_candidate(file: &mut Archive, url: String, status: Availability, bytes: Option<u64>) {
    if status == Availability::Missing {
        return;
    }
    if file.status == Availability::Unknown && status == Availability::Unknown {
        file.alternatives.push(url);
        return;
    }
    let previous = std::mem::replace(&mut file.url, url);
    if file.status == Availability::Unknown {
        file.alternatives.insert(0, previous);
    }
    file.status = status;
    file.bytes = bytes;
}

#[test]
fn inconclusive_archive_heads_preserve_only_viable_layouts() {
    use Availability::{Available, Missing, Unknown};
    let request: Request = serde_json::from_value(json!({
        "exchange":"bitget", "market":"spot", "symbol":"BTCUSDT",
        "feed":"trades", "source":"archive",
        "from_ms":1_746_403_200_000u64, "to_ms":1_746_489_600_000u64
    }))
    .unwrap();
    let mut file = request.plan(now_ms()).unwrap().archives.remove(0);
    let primary = file.url.clone();
    let mut alternatives = std::mem::take(&mut file.alternatives).into_iter();
    let second = alternatives.next().unwrap();
    let third = alternatives.next().unwrap();
    for first in [Missing, Unknown] {
        for next in [Missing, Unknown] {
            for last in [Missing, Unknown, Available] {
                let mut tested = file.clone();
                tested.status = first;
                consider_candidate(&mut tested, second.clone(), next, None);
                consider_candidate(&mut tested, third.clone(), last, None);
                let mut expected = Vec::new();
                if last == Available {
                    expected.push(third.clone());
                }
                if first == Unknown {
                    expected.push(primary.clone());
                }
                if next == Unknown {
                    expected.push(second.clone());
                }
                if last == Unknown {
                    expected.push(third.clone());
                }
                if expected.is_empty() {
                    assert_eq!(tested.status, Missing);
                    assert!(tested.alternatives.is_empty());
                } else {
                    assert_eq!(
                        tested.status,
                        if last == Available {
                            Available
                        } else {
                            Unknown
                        }
                    );
                    assert_eq!(tested.url, expected.remove(0));
                    assert_eq!(tested.alternatives, expected);
                }
            }
        }
    }
}

async fn probe_url(
    client: &Client,
    url: &str,
    job: Option<&queue::Job>,
) -> Result<(Availability, Option<u64>), ApiError> {
    let _slot = match job {
        Some(job) => client.acquire(url, job).await?,
        None => client.limits.acquire(url).await?,
    };
    let Ok(response) = client.http.head(url).timeout(PROBE_TIMEOUT).send().await else {
        return Ok((Availability::Unknown, None));
    };
    client.limits.observe(&response).await?;
    match response.status() {
        StatusCode::OK => {
            // HEAD has no body, so Response::content_length can be zero.
            let bytes = response
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|h| h.to_str().ok()?.parse::<u64>().ok());
            if bytes != Some(0) {
                return Ok((Availability::Available, bytes));
            }
        }
        StatusCode::NOT_FOUND | StatusCode::GONE => return Ok((Availability::Missing, None)),
        _ => (),
    }
    Ok((Availability::Unknown, None))
}

fn check_archive(file: &Archive) -> Result<(), ApiError> {
    if file.status == Availability::Missing {
        return Err(missing(file));
    }
    if file.bytes.is_some_and(|n| n > MAX_FILE) {
        return Err(too_large(file));
    }
    Ok(())
}

// Discovery keeps every completed result. An export can stop as soon as
// any required period fails, dropping pending HEAD requests and their retries.
async fn inspect(
    stop: &CancellationToken,
    revoked: &CancellationToken,
    client: &Client,
    files: &mut [Archive],
    export: Option<&queue::Job>,
) -> Result<(), ApiError> {
    let probes = stream::iter(files).map(Ok).try_for_each_concurrent(
        cooldown::PER_HOST,
        |file| async move {
            let Some(job) = export else {
                // Commit only completed probes. If the listing deadline
                // expires after a primary 404, untried alternatives must
                // not be lost or counted as missing.
                let mut candidate = file.clone();
                probe(client, &mut candidate, None).await?;
                *file = candidate;
                return Ok(());
            };
            if file.status != Availability::Available && !job.raw.resolve(file) {
                job.checking(file);
                probe(client, file, Some(job)).await?;
            }
            check_archive(file)?;
            job.checked(file);
            Ok(())
        },
    );
    tokio::select! {
        _ = stop.cancelled() => Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        result = probes => result,
    }
}

#[derive(serde::Serialize)]
pub(super) struct ArchiveListing {
    #[serde(flatten)]
    plan: Plan,
    required_neighbors: Vec<Archive>,
    probe_timed_out: bool,
}

impl ArchiveListing {
    // Keep the requested calendar stable for pagination and consumers that
    // count nominal days, even if a conversion needs two additional files.
    fn from_probed(mut plan: Plan, probe_timed_out: bool) -> Self {
        let (neighbors, nominal) = plan.archives.into_iter().partition(|a| a.guard);
        plan.archives = nominal;
        Self {
            plan,
            required_neighbors: neighbors,
            probe_timed_out,
        }
    }
}

async fn listing(
    queue: &queue::Queue,
    stop: &CancellationToken,
    revoked: &CancellationToken,
    mut plan: Plan,
    budget: Duration,
) -> Result<ArchiveListing, ApiError> {
    // Include host permits and every alternative in a single request budget.
    // Exports still run a separate, mandatory preflight.
    let client = client(queue)?;
    let probes = inspect(stop, revoked, &client, &mut plan.archives, None);
    let timed_out = match tokio::time::timeout(budget, probes).await {
        Ok(result) => {
            result?;
            false
        }
        Err(_) => true,
    };
    Ok(ArchiveListing::from_probed(plan, timed_out))
}

pub(super) async fn archives(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    query: Result<Query<Request>, QueryRejection>,
) -> Result<Json<ArchiveListing>, ApiError> {
    let mut plan = plan(&app.history, query)?;
    if plan.request.source != Some(Kind::Archive) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "This source provides API records only. Use /history/download.",
        ));
    }
    let _slot = LISTS.try_acquire().map_err(|_| {
        ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "Archive checks are busy. Retry shortly.",
        )
    })?;
    plan.guard_okx(now_ms(), false)?;
    let budget = probe_budget(plan.archives.len());
    listing(&app.history, &app.stop, &revoked, plan, budget)
        .await
        .map(Json)
}

#[tokio::test]
async fn listing_deadline_keeps_unprobed_layouts_unknown() {
    let request: Request = serde_json::from_value(json!({
        "exchange":"bitget", "market":"spot", "symbol":"BTCUSDT",
        "feed":"trades", "source":"archive",
        "from_ms":1_746_403_200_000u64, "to_ms":1_746_489_600_000u64
    }))
    .unwrap();
    let plan = request.plan(now_ms()).unwrap();
    let alternatives = plan.archives[0].alternatives.clone();
    assert!(!alternatives.is_empty());
    let queue = queue::Queue::configured().unwrap();
    let mut held = Vec::new();
    for _ in 0..cooldown::PER_HOST {
        held.push(
            queue
                .cooldowns
                .acquire(&plan.archives[0].url)
                .await
                .unwrap(),
        );
    }
    let result = listing(
        &queue,
        &CancellationToken::new(),
        &CancellationToken::new(),
        plan,
        Duration::from_millis(5),
    )
    .await
    .unwrap();
    assert!(result.probe_timed_out);
    assert_eq!(result.plan.archives[0].status, Availability::Unknown);
    assert_eq!(result.plan.archives[0].alternatives, alternatives);
}

#[test]
fn archive_listing_separates_required_neighbors_from_nominal_days() -> anyhow::Result<()> {
    use crate::exchange::archives::DAY;
    let start = 1_746_403_200_000u64 - 8 * 3_600_000;
    let end = start + DAY;
    let query: Request = serde_json::from_value(json!({
        "exchange":"okx", "market":"spot", "symbol":"YFIUSDT",
        "feed":"trades", "source":"archive", "from_ms":start, "to_ms":end,
    }))?;
    for (from, to, required) in [
        (start, end, vec![start - DAY, end]),
        (start + 3_600_000, end, vec![end]),
        (start, end - 3_600_000, vec![start - DAY]),
        (start + 3_600_000, end - 3_600_000, vec![]),
    ] {
        let mut plan = Request {
            from_ms: from,
            to_ms: Some(to),
            ..query.clone()
        }
        .plan(end)?;
        plan.guard_okx(end, false)?;
        let response = serde_json::to_value(ArchiveListing::from_probed(plan, false))?;
        assert_eq!(response["probe_timed_out"], false);
        let nominal = response["archives"].as_array().unwrap();
        assert_eq!(nominal.len(), 1);
        assert_eq!(nominal[0]["start_ms"], start);
        assert_eq!(response["from_ms"], from);
        let neighbors = response["required_neighbors"].as_array().unwrap();
        assert_eq!(neighbors.len(), required.len());
        for (neighbor, expected) in neighbors.iter().zip(required) {
            assert_eq!(neighbor["start_ms"], expected);
            if expected == end {
                assert_eq!(neighbor["status"], "missing");
            }
        }
    }
    Ok(())
}

pub(super) async fn download(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    Extension(role): Extension<Role>,
    method: Method,
    query: Result<Query<Request>, QueryRejection>,
) -> Result<Response, ApiError> {
    if method == Method::HEAD {
        return Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .header(header::ALLOW, "GET")
            .body(Body::empty())
            .map_err(|err| anyhow::Error::from(err).into());
    }
    let plan = plan(&app.history, query)?;
    if role == Role::Reader && plan.request.priority == Priority::High {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "High priority requires an admin token.",
        ));
    }
    // A verified, immutable output is already normalized and paced by Delivery.
    // Keep the single-member direct format for sequential multi-period requests.
    if (plan.archives.len() == 1 || plan.request.conversion != queue::Conversion::Sequential)
        && let Some(file) = app.history.ready_archive(&plan)
    {
        return delivery::prepared(app, revoked, file);
    }
    if let [period] = &plan.archives[..]
        && let Some(hit) = app.history.member(&plan, period)
    {
        return delivery::member_download(app, revoked, hit, &filename(&plan.request));
    }
    let slot = app.history.submit(&plan, true)?;
    slot.wait(&app, &revoked).await?;
    // Reserve bounded delivery capacity before spending exchange requests.
    let transfer = app.history.delivery.direct_slot()?;
    let response = execute(app.clone(), revoked.clone(), plan, slot.clone()).await?;
    Ok(response.map(|body| delivery::direct(app.history, app.stop, revoked, body, slot, transfer)))
}

fn stream_name(q: &Request) -> String {
    let label = |v: Value| v.as_str().unwrap_or_default().to_owned();
    let mut feed = label(json!(q.feed));
    if let Some(interval) = &q.kline_interval {
        feed.push('-');
        feed.push_str(interval);
    }
    format!(
        "{}-{}-{}-{}-{}",
        q.exchange,
        label(json!(q.market)),
        q.symbol,
        feed,
        label(json!(q.source)),
    )
}

fn filename(q: &Request) -> String {
    let series = stream_name(q);
    if q.feed == Feed::Kline
        && let Some(date) = crate::download::utc_day(q.from_ms, q.window().end)
    {
        return format!("{date}-{series}.ndjson.gz");
    }
    let cursor = q
        .after_id
        .map(|id| format!("-after-{id}"))
        .unwrap_or_default();
    format!(
        "{series}-{}-{}{cursor}.ndjson.gz",
        q.from_ms,
        q.to_ms
            .map_or_else(|| "latest".to_owned(), |ms| ms.to_string())
    )
}

fn attachment(name: &str) -> axum::http::response::Builder {
    Response::builder()
        .header(header::CONTENT_TYPE, "application/gzip")
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{name}\""),
        )
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header("x-accel-buffering", "no")
}

async fn execute(
    app: App,
    revoked: CancellationToken,
    mut plan: Plan,
    slot: queue::Permit,
) -> Result<Response, ApiError> {
    if plan.request.feed == Feed::Kline {
        return klines::download(&app, &revoked, &slot).await;
    }
    let client = client(&app.history)?;
    let q = &plan.request;
    let source = q.source.context("Missing history source")?;
    let response = attachment(&slot.job.filename);
    if source != Kind::Archive {
        let job = slot.job.clone();
        let payload = public::load(&app, &revoked, &client.http, q, slot).await?;
        let mut response = public::pagination_headers(response, *job.pagination.lock().unwrap())
            .header("x-history-coverage", job.coverage().unwrap_or("unverified"))
            .header("x-history-rows", payload.count);
        if payload.count > 0 {
            response = response
                .header("x-history-first-ms", payload.first)
                .header("x-history-last-ms", payload.last);
        }
        return Ok(response
            .body(Body::from(payload.gzip))
            .map_err(anyhow::Error::from)?);
    }
    plan.guard_okx(now_ms(), false)?;
    preflight(&app, &revoked, &client, &mut plan, &slot).await?;
    let body = export::start(app, revoked, client, plan, slot, Default::default()).await?;
    Ok(response.body(body).map_err(anyhow::Error::from)?)
}

// Even without a competing job, the recorder can become busy during a
// multi-batch preflight. Do not spend transfer time or acquire a host slot
// while waiting for local pressure to clear.
async fn probe_batch(
    stop: &CancellationToken,
    revoked: &CancellationToken,
    slot: &queue::Permit,
    remaining: &mut Duration,
    probes: impl Future<Output = Result<(), ApiError>>,
) -> Result<(), ApiError> {
    let run = async {
        if slot.job.wait_input().await == 0 {
            return Err(queue::cancelled());
        }
        // The pressure sampler measures active time across the entire
        // batch. Poll in-flight HEADs during a hold to release host permits.
        // No periodic timeout ticks or separate per-request allowances.
        tokio::pin!(probes);
        loop {
            if remaining.is_zero() {
                return Err(ApiError::new(
                    StatusCode::GATEWAY_TIMEOUT,
                    "Archive preflight timed out. Retry or request fewer periods.",
                ));
            }
            if slot.job.input_rate() == 0 {
                tokio::select! {
                    result = &mut probes => return result,
                    rate = slot.job.wait_input() => {
                        if rate == 0 { return Err(queue::cancelled()); }
                    }
                }
                continue;
            }
            let since = slot.job.preflight_elapsed();
            let result = tokio::time::timeout(*remaining, &mut probes).await;
            let elapsed = slot.job.preflight_elapsed().saturating_sub(since);
            *remaining = remaining.saturating_sub(elapsed);
            if let Ok(result) = result {
                return result;
            }
        }
    };
    tokio::select! {
        biased;
        _ = stop.cancelled() => Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        _ = slot.job.cancel.cancelled() => Err(queue::cancelled()),
        result = run => result,
    }
}

// Listings and exports need time to check long ranges without raising
// per-host concurrency or changing the timeout for a single request.
fn probe_budget(files: usize) -> Duration {
    LIST_TIMEOUT + Duration::from_secs((files as u64).saturating_sub(31))
}

#[test]
fn listing_and_export_budgets_scale_with_archive_count() {
    assert_eq!(probe_budget(1), LIST_TIMEOUT);
    assert_eq!(probe_budget(31), LIST_TIMEOUT);
    assert_eq!(probe_budget(366), Duration::from_secs(365));
    assert_eq!(probe_budget(744), Duration::from_secs(743));
}

async fn preflight(
    app: &App,
    revoked: &CancellationToken,
    client: &Client,
    plan: &mut Plan,
    slot: &queue::Permit,
) -> Result<(), ApiError> {
    // Execution may have added adjacent OKX files after admission.
    check_staging(plan)?;
    // Reject known holes before sending any bytes. Some providers do not
    // implement HEAD, so an unknown result must still allow a real GET.
    plan.archives.iter().try_for_each(check_archive)?;
    if plan.archives.len() > 1
        || plan
            .archives
            .first()
            .is_some_and(|a| !a.alternatives.is_empty())
    {
        // Include host permits and fallback layouts. Time spent
        // yielding the execution slot is not part of the active probe budget.
        let _checks = slot.job.begin_checks(plan.archives.len());
        let mut remaining = probe_budget(plan.archives.len());
        for chunk in plan.archives.chunks_mut(cooldown::PER_HOST) {
            let probes = inspect(&app.stop, revoked, client, chunk, Some(&slot.job));
            probe_batch(&app.stop, revoked, slot, &mut remaining, probes).await?;
            if slot.yield_to_waiter() {
                slot.wait(app, revoked).await?;
            }
        }
    }
    slot.job.input_size(&plan.archives);
    Ok(())
}

fn missing(file: &Archive) -> ApiError {
    if file.guard {
        return ApiError::new(
            StatusCode::NOT_FOUND,
            format!(
                "Incomplete OKX trade boundary. Adjacent file {} is unavailable. Retry later or exclude the affected hour at the UTC+8 day boundary.",
                file.date
            ),
        );
    }
    ApiError::new(
        StatusCode::NOT_FOUND,
        format!(
            "No published archive for {}. Check the pair, market and publication date.",
            file.date
        ),
    )
}
fn too_large(file: &Archive) -> ApiError {
    ApiError::new(
        StatusCode::PAYLOAD_TOO_LARGE,
        format!(
            "Archive {} exceeds the conversion limit. Use the original file.",
            file.date
        ),
    )
}

#[test]
fn okx_unpublished_guard_rejects_the_request_before_network_io() {
    let end = 1_650_643_200_000u64; // UTC+8 midnight on 2022-04-23
    let request: Request = serde_json::from_value(json!({
        "exchange":"okx", "market":"spot", "symbol":"SOLUSDT",
        "feed":"trades", "source":"archive", "from_ms":end - 60_000, "to_ms":end
    }))
    .unwrap();
    let mut plan = request.plan(end).unwrap();
    assert_eq!(plan.archives.len(), 1);
    plan.guard_okx(end, false).unwrap();
    let issue = plan
        .archives
        .iter()
        .try_for_each(check_archive)
        .unwrap_err();
    assert_eq!(issue.0, StatusCode::NOT_FOUND);
    assert!(issue.1.contains("Incomplete OKX trade boundary"));
}

#[tokio::test]
async fn listing_keeps_unpublished_periods_while_exports_fail_preflight() {
    let now = 1_746_403_260_000u64;
    let request: Request = serde_json::from_value(json!({
        "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
        "feed":"trades", "source":"archive", "from_ms":now - 60_000, "to_ms":now
    }))
    .unwrap();
    // The real planner labels an unfinished UTC day missing without I/O.
    let mut plan = request.plan(now).unwrap();
    let stop = CancellationToken::new();
    let revoked = CancellationToken::new();
    let queue = queue::Queue::configured().unwrap();
    let http = client(&queue).unwrap();
    let slot = queue.submit(&plan, true).unwrap();
    let files = &mut plan.archives;
    inspect(&stop, &revoked, &http, files, None).await.unwrap();
    assert_eq!(files[0].status, Availability::Missing);
    assert!(matches!(
        inspect(&stop, &revoked, &http, files, Some(&slot.job)).await,
        Err(ApiError(StatusCode::NOT_FOUND, ..))
    ));
    let file = &mut files[0];
    file.status = Availability::Unknown;
    check_archive(file).unwrap();
    file.status = Availability::Available;
    file.bytes = Some(MAX_FILE);
    check_archive(file).unwrap();
    file.bytes = Some(MAX_FILE + 1);
    assert!(matches!(
        inspect(&stop, &revoked, &http, files, Some(&slot.job)).await,
        Err(ApiError(StatusCode::PAYLOAD_TOO_LARGE, ..))
    ));
}
