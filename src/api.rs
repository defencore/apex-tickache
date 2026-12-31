mod assets;
mod bootstrap;
mod clears;
mod continuity;
mod coverage;
mod history;
pub(crate) use history::queue::Queue as HistoryQueue;
pub(crate) use history::worker_main;
mod live;
mod pages;
mod prometheus;
mod trades;

use crate::{
    download,
    engine::{self, Change, Engine},
    files::{Role, Tokens},
    metrics::Host,
    model::{Feed, Market, Snapshot, Subscription, TimeBasis, exchange_key},
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Path, Query, Request, State, rejection::JsonRejection},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, SemaphorePermit, mpsc, watch};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tower_http::cors::CorsLayer;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Stop,
    Restart,
}

#[derive(Clone)]
pub struct App {
    pub(crate) history: Arc<HistoryQueue>,
    pub engine: Arc<Engine>,
    pub tokens: Arc<Tokens>,
    pub host: watch::Receiver<Host>,
    pub started: Instant,
    pub control: mpsc::Sender<Action>,
    pub jobs: TaskTracker,
    pub stop: tokio_util::sync::CancellationToken,
}

#[derive(Clone, Debug)]
pub struct ApiError(StatusCode, String, Option<u64>);
impl ApiError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self(status, message.into(), None)
    }
    pub(crate) fn rate_limited(seconds: u64, message: impl Into<String>) -> Self {
        Self(
            StatusCode::TOO_MANY_REQUESTS,
            message.into(),
            Some(seconds.max(1)),
        )
    }
    fn missing() -> Self {
        Self::new(StatusCode::NOT_FOUND, "Snapshot not found")
    }
}
impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        tracing::error!(%error,"API operation failed");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Operation failed. Check service logs and storage.",
        )
    }
}
impl From<engine::Error> for ApiError {
    fn from(error: engine::Error) -> Self {
        use engine::Error::*;
        match error {
            Precondition => Self::new(
                StatusCode::PRECONDITION_FAILED,
                "Subscription changed. Refresh settings before retrying.",
            ),
            Missing => Self::new(StatusCode::NOT_FOUND, "Unknown subscription"),
            Invalid(msg) => Self::new(StatusCode::BAD_REQUEST, msg),
            Conflict(msg) => Self::new(StatusCode::CONFLICT, msg),
            Upstream(msg) => Self::new(StatusCode::BAD_GATEWAY, msg),
            Internal(error) => error.into(),
        }
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.0, Json(json!({"error":self.1}))).into_response();
        if let Some(seconds) = self.2 {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(seconds));
        }
        response
    }
}

// A stalled socket stops polling its body. Revoke the underlying file or
// live reader independently, without reading ahead while the client is idle.
pub(crate) fn leased_stream<S>(
    frames: S,
    stop: CancellationToken,
    revoked: CancellationToken,
    stall: Duration,
    mut interrupted: Option<S::Item>,
) -> impl futures_util::Stream<Item = S::Item>
where
    S: futures_util::Stream + Send + 'static,
    S::Item: Send,
{
    use std::{sync::Mutex, task::Poll};
    use tokio::time::{Instant, sleep_until};
    let end = stop.child_token();
    let on_drop = end.clone().drop_guard();
    let mut deadline = Instant::now() + stall;
    let lease = Arc::new(Mutex::new((Some(Box::pin(frames)), deadline)));
    let weak = Arc::downgrade(&lease);
    let monitor = end.clone();
    let rotation = revoked.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = monitor.cancelled() => (),
                _ = rotation.cancelled() => (),
                _ = sleep_until(deadline) => (),
            }
            let Some(state) = weak.upgrade() else { return };
            let mut locked = state.lock().unwrap();
            deadline = locked.1;
            if monitor.is_cancelled() || rotation.is_cancelled() || Instant::now() >= deadline {
                locked.0.take();
                drop(locked);
                monitor.cancel();
                return;
            }
        }
    });
    let mut cancelled = Box::pin(end.cancelled_owned());
    let mut finished = false;
    futures_util::stream::poll_fn(move |cx| {
        let _guard = &on_drop;
        if finished {
            return Poll::Ready(None);
        }
        let mut locked = lease.lock().unwrap();
        let (active, deadline) = &mut *locked;
        let now = Instant::now();
        if now >= *deadline || revoked.is_cancelled() || cancelled.as_mut().poll(cx).is_ready() {
            active.take();
        }
        let Some(frames) = active else {
            finished = true;
            return Poll::Ready(interrupted.take());
        };
        let next = frames.as_mut().poll_next(cx);
        match &next {
            Poll::Ready(Some(_)) => *deadline = now + stall,
            Poll::Ready(None) => {
                active.take();
                finished = true;
            }
            Poll::Pending => (),
        }
        next
    })
}

async fn authenticate(State(app): State<App>, mut request: Request, next: Next) -> Response {
    let authorized = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .and_then(|s| app.tokens.authorize(s));
    let mut response = match authorized {
        Some((Role::Reader, _)) if !matches!(*request.method(), Method::GET | Method::HEAD) => {
            ApiError::new(StatusCode::FORBIDDEN, "An admin token is required").into_response()
        }
        Some((role, session)) => {
            request.extensions_mut().insert(role);
            request.extensions_mut().insert(session);
            next.run(request).await
        }
        None => {
            let mut res =
                ApiError::new(StatusCode::UNAUTHORIZED, "A valid bearer token is required")
                    .into_response();
            res.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            res
        }
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn history_ready(
    State(app): State<App>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    app.history.ensure_ready()?;
    Ok(next.run(request).await)
}

pub fn router(app: App, origins: Vec<HeaderValue>, private_hosts: Vec<HeaderValue>) -> Router {
    app.history.start_cleanup(&app);
    let cors = CorsLayer::new()
        .allow_origin(origins)
        .allow_methods([Method::GET, Method::HEAD, Method::POST, Method::DELETE])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::IF_MATCH,
            header::IF_NONE_MATCH,
        ])
        .expose_headers([
            header::CONTENT_DISPOSITION,
            header::ETAG,
            header::RETRY_AFTER,
            header::HeaderName::from_static("x-history-coverage"),
            header::HeaderName::from_static("x-history-stop-reason"),
            header::HeaderName::from_static("x-history-next-after-id"),
            header::HeaderName::from_static("x-history-id-gap"),
            header::HeaderName::from_static("x-manifest-version"),
            header::HeaderName::from_static("x-history-rows"),
            header::HeaderName::from_static("x-history-schema-version"),
            header::HeaderName::from_static("x-history-sha256"),
            header::HeaderName::from_static("x-history-missing"),
            header::HeaderName::from_static("x-history-first-ms"),
            header::HeaderName::from_static("x-history-last-ms"),
            header::HeaderName::from_static("x-window-start-ms"),
            header::HeaderName::from_static("x-window-rows"),
        ])
        .allow_private_network(true)
        .max_age(Duration::from_secs(300));
    let history_jobs = Router::new()
        .route(
            "/history/series",
            get(history::series::list).post(history::series::submit),
        )
        .route("/history/series/{id}", delete(history::series::cancel))
        .route(
            "/history/series/{key}/quality",
            get(history::series::quality::get).post(history::series::quality::verify),
        )
        .route(
            "/history/series/{key}/parts",
            get(history::series::parts).delete(history::series::remove),
        )
        .route(
            "/history/series/{key}/parts/{from_ms}",
            get(history::series::receipt),
        )
        .route(
            "/history/series/{key}/parts/{from_ms}/download",
            get(history::series::download),
        )
        .route("/history/download", get(history::download))
        .route(
            "/history/jobs",
            get(history::jobs::list).post(history::jobs::submit),
        )
        .route(
            "/history/jobs/{id}",
            get(history::jobs::detail).delete(history::jobs::remove),
        )
        .route("/history/jobs/{id}/priority", post(history::jobs::priority))
        .route(
            "/history/jobs/{id}/download",
            get(history::delivery::download),
        )
        .route("/history/jobs/{id}/pause", post(history::jobs::pause))
        .route("/history/jobs/{id}/resume", post(history::jobs::resume))
        .route("/history/jobs/{id}/retry", post(history::jobs::retry))
        .route_layer(middleware::from_fn_with_state(app.clone(), history_ready));
    let protected = Router::new()
        .route("/status", get(status))
        .route("/cache/{id}", delete(clear))
        .route("/cache", delete(clear_all))
        .layer(Extension(clears::Tracker::default()))
        .route(
            "/exchanges",
            get(|State(app): State<App>| async move {
                Json(json!({"exchanges":app.engine.exchanges(),"feeds":app.engine.feeds(),"market_feeds":app.engine.market_feeds(),"books":app.engine.books(),"kline_intervals":app.engine.kline_intervals()}))
            }),
        )
        .route("/pairs", get(pairs))
        .route("/history/sources", get(history::sources))
        .route("/history/limits", post(history::update_limits))
        .route("/history/resources", post(history::queue::update_resources))
        .route("/history/archives", get(history::archives))
        .merge(history_jobs)
        .route("/metrics", get(prometheus::scrape))
        .route("/readiness", get(readiness))
        .route("/coverage", get(coverage::inspect))
        .route("/subscriptions", get(subscriptions).post(subscribe))
        .route("/subscriptions/{id}", get(subscription_status).delete(pause))
        .route("/subscriptions/{id}/archive-check",
               get(history::queue::audit::status).post(history::queue::audit::submit))
        .route("/subscriptions/{id}/coverage", get(bootstrap::coverage))
        .route("/subscriptions/{id}/continuity", get(continuity::inspect))
        .route("/subscriptions/{id}/bootstrap", get(bootstrap::bootstrap))
        .route("/subscriptions/{id}/open", get(trades::open).head(trades::no_head))
        .route("/subscriptions/{id}/replay", get(trades::replay).head(trades::no_head))
        .route("/subscriptions/{id}/replay/stream", get(trades::replay_stream).head(trades::no_head))
        .route("/subscriptions/{id}/live", get(live::connect).head(trades::no_head))
        .route("/subscriptions/{id}/snapshots", get(list).layer(Extension(pages::Cache::default())))
        .route("/subscriptions/{id}/snapshots/{start}", get(single))
        .route(
            "/subscriptions/{id}/snapshots/{start}/preview",
            get(preview),
        )
        .route("/subscriptions/{id}/download", get(range))
        .route("/token", post(|State(app): State<App>| rotate(app, Role::Admin)))
        .route(
            "/reader-token",
            post(|State(app): State<App>| rotate(app, Role::Reader)).delete(revoke_reader),
        )
        .route(
            "/service/stop",
            post(|State(app): State<App>| control(app, Action::Stop)),
        )
        .route(
            "/service/restart",
            post(|State(app): State<App>| control(app, Action::Restart)),
        )
        .layer(DefaultBodyLimit::max(4096))
        .layer(middleware::from_fn_with_state(app.clone(), authenticate));
    macro_rules! asset {
        ($name:literal,$mime:literal) => {{
            static FILE: std::sync::LazyLock<assets::Asset> = std::sync::LazyLock::new(|| {
                assets::Asset::new(include_bytes!(concat!("../", $name)), $mime)
            });
            FILE.route()
        }};
    }
    Router::new()
        .nest("/api/v1", protected)
        .route("/healthz", get(health).layer(Extension(private_hosts)))
        .layer(cors)
        .route("/", asset!("web/index.html", "text/html; charset=utf-8"))
        .route(
            "/app.js",
            asset!("web/app.js", "text/javascript; charset=utf-8"),
        )
        .route(
            "/api.js",
            asset!("web/api.js", "text/javascript; charset=utf-8"),
        )
        .route(
            "/saved.js",
            asset!("web/saved.js", "text/javascript; charset=utf-8"),
        )
        .route(
            "/calendar.js",
            asset!("web/calendar.js", "text/javascript; charset=utf-8"),
        )
        .route(
            "/history.js",
            asset!("web/history.js", "text/javascript; charset=utf-8"),
        )
        .route(
            "/schemas.js",
            asset!("web/schemas.js", "text/javascript; charset=utf-8"),
        )
        .route(
            "/schemas.json",
            asset!("web/schemas.json", "application/json"),
        )
        .route(
            "/history-schemas.json",
            asset!("web/history-schemas.json", "application/json"),
        )
        .route(
            "/exchange-coverage.drawio.png",
            asset!("docs/exchange-coverage.drawio.png", "image/png"),
        )
        .route(
            "/service-flow.drawio.png",
            asset!("docs/service-flow.drawio.png", "image/png"),
        )
        .route(
            "/history-coverage.drawio.png",
            asset!("docs/history-coverage.drawio.png", "image/png"),
        )
        .route(
            "/history-flow.drawio.png",
            asset!("docs/history-flow.drawio.png", "image/png"),
        )
        .route(
            "/styles.css",
            asset!("web/styles.css", "text/css; charset=utf-8"),
        )
        .route("/mark.svg", asset!("web/mark.svg", "image/svg+xml"))
        .with_state(app)
}

async fn health(
    State(app): State<App>,
    Extension(hosts): Extension<Vec<HeaderValue>>,
    headers: axum::http::HeaderMap,
) -> Response {
    let mut response = if app.engine.healthy() {
        (StatusCode::OK, Json(json!({"status":"ok"})))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status":"busy_or_unhealthy"})),
        )
    }
    .into_response();
    if headers
        .get(header::HOST)
        .is_some_and(|host| hosts.contains(host))
    {
        response.headers_mut().insert(
            "x-tickache-tailnet",
            HeaderValue::from_static("same-origin"),
        );
    }
    response
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Catalog {
    exchange: String,
    market: Market,
}
async fn pairs(State(app): State<App>, Query(q): Query<Catalog>) -> Result<Json<Value>, ApiError> {
    let symbols = app
        .engine
        .pairs(&exchange_key(&q.exchange), q.market)
        .await?;
    Ok(Json(json!({"symbols":symbols})))
}
async fn readiness(State(app): State<App>) -> (StatusCode, Json<Value>) {
    let (ready, report) = app.engine.readiness().await;
    (
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(report),
    )
}

// Serialize dashboard builds before pinning views. Prometheus keeps its
// own single scrape slot so polling a dashboard cannot starve monitoring.
static DASHBOARD: Semaphore = Semaphore::const_new(1);

async fn render_report(
    app: App,
    permit: SemaphorePermit<'static>,
    render: impl FnOnce(&App, &engine::StatusBatch) -> Response + Send + 'static,
) -> Result<Response, ApiError> {
    let views = app.engine.status_batch().await;
    encode_report(permit, move || render(&app, &views)).await
}

async fn encode_report(
    permit: SemaphorePermit<'static>,
    render: impl FnOnce() -> Response + Send + 'static,
) -> Result<Response, ApiError> {
    tokio::task::spawn_blocking(move || {
        // A disconnected client cannot cancel CPU work already in progress.
        // Keep the permit until the final response bytes have been encoded.
        let _permit = permit;
        render()
    })
    .await
    .map_err(anyhow::Error::from)
    .map_err(ApiError::from)
}

#[derive(Deserialize, Clone, Copy)]
struct StatusQuery {
    #[serde(default)]
    receive_histogram: bool,
}

fn recorder_report(
    app: &App,
    views: &engine::StatusBatch,
    dashboard: Option<(Role, StatusQuery)>,
) -> Value {
    let host = if app.host.has_changed().is_err() {
        Host::default()
    } else {
        app.host.borrow().clone()
    };
    let mut v = json!(host);
    let histograms = dashboard.is_some_and(|(_, q)| q.receive_histogram);
    let (subscriptions, forecast) = if let Some((role, _)) = dashboard {
        v["instance_id"] = json!(format!("{:032x}", app.engine.instance_id));
        v["role"] = json!(role);
        v["reader_token_enabled"] = json!(app.tokens.reader_enabled());
        views.with_forecast(&app.engine, host.disk_free_bytes, histograms)
    } else {
        views.metrics(&app.engine, host.disk_free_bytes)
    };
    v["storage_forecast"] = forecast;
    v["cache_policy_supported"] = json!(true);
    v["server_ms"] = json!(crate::model::now_ms());
    if dashboard.is_some() {
        // Both status and validation iterate the registry in canonical ID order.
        v["cache_version"] = json!(engine::aggregate(subscriptions.iter().map(|row| {
            row["mutation_version"]
                .as_str()
                .expect("detailed stream revision")
        })));
    }
    v["subscriptions"] = Value::Array(subscriptions);
    v["storage_pressure"] = app.engine.storage_pressure();
    v["writer_queue"] = app.engine.writer_queue();
    v["shared_socket_queue"] = crate::exchange::shared_queue();
    v["history_ready"] = json!(app.history.is_ready());
    v["live_burst"] = app.engine.live_burst();
    v["uptime_ms"] = json!(app.started.elapsed().as_millis());
    app.engine.latency.write_receive_report(
        &mut v,
        "samples",
        histograms.then_some(app.engine.instance_id),
    );
    v
}
async fn status(
    State(app): State<App>,
    Extension(role): Extension<Role>,
    Extension(clears): Extension<clears::Tracker>,
    Query(query): Query<StatusQuery>,
) -> Result<Response, ApiError> {
    let slot = DASHBOARD.acquire().await.expect("dashboard stays open");
    // Capture receipts first so a completed clear cannot be paired
    // with a stream view from before it committed.
    let receipts = (role == Role::Admin).then(|| clears.report());
    render_report(app, slot, move |app, views| {
        let mut report = recorder_report(app, views, Some((role, query)));
        if let Some(receipts) = receipts {
            report["cache_clears"] = receipts;
        }
        Json(report).into_response()
    })
    .await
}
async fn subscriptions(State(app): State<App>) -> Result<Response, ApiError> {
    let slot = DASHBOARD.acquire().await.expect("dashboard stays open");
    render_report(app, slot, |_, views| {
        let mut result = json!({});
        result["subscriptions"] = Value::Array(views.subscriptions());
        Json(result).into_response()
    })
    .await
}

async fn subscription_status(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let slot = DASHBOARD.acquire().await.expect("dashboard stays open");
    let view = app.engine.status_view(&id).await?;
    encode_report(slot, move || Json(view.subscription()).into_response()).await
}

async fn mutate(
    app: App,
    change: Change,
    expected: Option<String>,
) -> Result<StatusCode, ApiError> {
    // A client disconnect must not interrupt a manifest commit, leave a
    // producer running after pause, or strand queued writes during clear.
    app.jobs
        .spawn(async move { app.engine.change_checked(change, expected).await })
        .await
        .map_err(anyhow::Error::from)??;
    Ok(StatusCode::NO_CONTENT)
}
// The wire request can omit a Kline window. Persisted subscriptions always
// have a concrete size, including legacy streams with shorter receipt files.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubscriptionRequest {
    cache_policy: Option<engine::CachePolicy>,
    exchange: String,
    market: Market,
    symbol: String,
    feed: Feed,
    kline_interval: Option<String>,
    #[serde(default, deserialize_with = "window_minutes")]
    interval_minutes: Option<u32>,
    retention_hours: u32,
    depth: Option<u16>,
    update_ms: Option<u32>,
}

fn window_minutes<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    // Only omission requests automatic sizing. An explicit null is invalid.
    u32::deserialize(d).map(Some)
}

fn subscription_condition(headers: &axum::http::HeaderMap) -> Result<engine::Condition, ApiError> {
    use engine::Condition;
    let mut version = headers.get_all(header::IF_MATCH).iter();
    let mut create = headers.get_all(header::IF_NONE_MATCH).iter();
    let invalid = || {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Use a single quoted config_version in If-Match or If-None-Match: *",
        )
    };
    let result = match (version.next(), create.next()) {
        (None, None) => Condition::Any,
        (None, Some(value)) if value == "*" => Condition::New,
        (Some(value), None) => {
            let tag = value
                .to_str()
                .ok()
                .and_then(|s| s.strip_prefix('"'))
                .and_then(|s| s.strip_suffix('"'))
                .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                .ok_or_else(invalid)?;
            Condition::Match(tag.to_owned())
        }
        _ => return Err(invalid()),
    };
    if version.next().is_some() || create.next().is_some() {
        return Err(invalid());
    }
    Ok(result)
}

async fn subscribe(
    State(app): State<App>,
    headers: axum::http::HeaderMap,
    body: Result<Json<SubscriptionRequest>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let Json(q) = body.map_err(|e| ApiError::new(e.status(), e.body_text()))?;
    if q.interval_minutes.is_none() && q.feed != Feed::Kline {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Missing field interval_minutes",
        ));
    }
    let config = Subscription {
        exchange: q.exchange,
        market: q.market,
        symbol: q.symbol,
        feed: q.feed,
        kline_interval: q.kline_interval,
        interval_minutes: q.interval_minutes.unwrap_or_default(),
        retention_hours: q.retention_hours,
        depth: q.depth,
        update_ms: q.update_ms,
    };
    mutate(
        app,
        Change::Subscribe {
            condition: subscription_condition(&headers)?,
            cache_policy: q.cache_policy,
            config,
            automatic_window: q.interval_minutes.is_none(),
        },
        None,
    )
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pause {
    #[serde(default)]
    forget: bool,
}
fn deletion_tag(headers: &axum::http::HeaderMap) -> Result<Option<String>, ApiError> {
    match subscription_condition(headers) {
        Ok(engine::Condition::Any) => Ok(None),
        Ok(engine::Condition::Match(tag)) => Ok(Some(tag)),
        _ => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Use a single quoted mutation_version or cache_version in If-Match",
        )),
    }
}

async fn pause(
    State(app): State<App>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<Pause>,
) -> Result<StatusCode, ApiError> {
    mutate(
        app,
        if q.forget {
            Change::Forget(id)
        } else {
            Change::Pause(id)
        },
        deletion_tag(&headers)?,
    )
    .await
}
async fn clear(
    State(app): State<App>,
    Extension(clears): Extension<clears::Tracker>,
    Query(options): Query<clears::Options>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Result<StatusCode, ApiError> {
    clears
        .clear(app, Some(id), deletion_tag(&headers)?, options)
        .await
}
async fn clear_all(
    State(app): State<App>,
    Extension(clears): Extension<clears::Tracker>,
    Query(options): Query<clears::Options>,
    headers: axum::http::HeaderMap,
) -> Result<StatusCode, ApiError> {
    clears
        .clear(app, None, deletion_tag(&headers)?, options)
        .await
}
#[cfg(test)]
mod selection_tests;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Period {
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    #[serde(default)]
    time_basis: TimeBasis,
    manifest_version: Option<String>,
}

fn manifest_pin(pin: Option<&str>) -> Result<Option<u128>, ApiError> {
    pin.map(|pin| {
        if pin.len() == 32
            && pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            && let Ok(n) = u128::from_str_radix(pin, 16)
        {
            return Ok(n);
        }
        Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Use the 32 lowercase hexadecimal digits of manifest_version",
        ))
    })
    .transpose()
}

fn check_version(pin: Option<u128>, version: u128) -> Result<(), ApiError> {
    if pin.is_some_and(|n| n != version) {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "Snapshot manifest changed. Restart from the first page.",
        ));
    }
    Ok(())
}

// Bound both CPU work and pinned generations. Wait before taking a view
// so queued requests cannot retain an old manifest through a rotation.
static MANIFEST_SLOTS: Semaphore = Semaphore::const_new(2);

fn small_manifest(windows: &[Snapshot]) -> bool {
    const LIMIT: usize = 128;
    if windows.len() >= LIMIT {
        return false;
    }
    let mut cost = windows.len();
    for window in windows {
        cost = cost.saturating_add(window.interruptions.len());
        if cost >= LIMIT || window.candle_index.is_some() {
            return false;
        }
    }
    true
}

async fn with_manifest<T: Send + 'static>(
    engine: &Engine,
    id: &str,
    project: impl FnOnce(engine::ManifestView) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    let slot = MANIFEST_SLOTS
        .acquire()
        .await
        .expect("manifest slots stay open");
    let view = engine.manifest(id).await?;
    // A narrow source-time query can scan the entire retained list. Even a
    // short page can hash a large reconciliation history for its revisions.
    if small_manifest(&view.windows) {
        return project(view);
    }
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        project(view)
    })
    .await
    .map_err(anyhow::Error::from)?
}

// Apply the same half-open bounds to lists and pinned range downloads.
fn selection(
    list: &[Snapshot],
    from: u64,
    to: u64,
    source: bool,
    after: Option<u64>,
) -> impl Iterator<Item = &Snapshot> {
    let offset = list.partition_point(|s| {
        after.is_some_and(|t| s.start_ms <= t) || (!source && s.end_ms <= from)
    });
    list[offset..]
        .iter()
        .take_while(move |s| source || s.start_ms < to)
        .filter(move |s| !source || s.source_overlap(from, to))
}

#[derive(serde::Serialize)]
struct SnapshotInfo {
    #[serde(flatten)]
    snapshot: Snapshot,
    revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pending_checks: Option<usize>,
}
impl From<Snapshot> for SnapshotInfo {
    fn from(snapshot: Snapshot) -> Self {
        let revision = snapshot.revision();
        // Most published entries need no redaction. Keep them shared.
        let count = snapshot.interruptions.len();
        let snapshot = if snapshot.candle_index.is_some() || count > 0 {
            // Copy only public fields. Arc::make_mut would first clone the
            // entire private index and interruption list just to drop them.
            crate::model::SnapshotData {
                candle_index: None,
                book_freshness: snapshot.book_freshness.clone(),
                interruptions: Vec::new(),
                first_id: snapshot.first_id.clone(),
                last_id: snapshot.last_id.clone(),
                sha256: snapshot.sha256.clone(),
                ..*snapshot
            }
            .into()
        } else {
            snapshot
        };
        Self {
            snapshot,
            revision,
            pending_checks: (count > 0).then_some(count),
        }
    }
}
#[derive(serde::Serialize)]
struct Manifest {
    total_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<WindowSummary>,
    manifest_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_after_start_ms: Option<u64>,
    snapshots: Vec<SnapshotInfo>,
    format: &'static str,
    time_basis: TimeBasis,
    selection_basis: TimeBasis,
    schema_version: u8,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    #[serde(default)]
    order: ListOrder,
    #[serde(default)]
    summary: bool,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    #[serde(default)]
    time_basis: TimeBasis,
    after_start_ms: Option<u64>,
    manifest_version: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
enum ListOrder {
    #[default]
    Asc,
    Desc,
}

#[derive(Clone, Copy, Default, serde::Serialize)]
struct WindowSummary {
    first_start_ms: Option<u64>,
    last_end_ms: Option<u64>,
    source_min_ms: Option<u64>,
    rows: u64,
    bytes: u64,
    gaps: u64,
    recovered: u64,
    pending_checks: usize,
    partial_windows: usize,
    unknown_source_windows: usize,
    stale_book_windows: usize,
    unknown_book_windows: usize,
}

impl WindowSummary {
    fn include(&mut self, s: &Snapshot) {
        self.first_start_ms.get_or_insert(s.start_ms);
        self.last_end_ms = Some(s.end_ms);
        if let Some(min) = s.source_min_ms {
            self.source_min_ms = Some(self.source_min_ms.map_or(min, |m| m.min(min)));
        }
        self.rows = self.rows.saturating_add(s.rows);
        self.bytes = self.bytes.saturating_add(s.bytes);
        self.gaps = self.gaps.saturating_add(s.gaps);
        self.recovered = self.recovered.saturating_add(s.recovered);
        self.pending_checks += s.interruptions.len();
        self.partial_windows += usize::from(s.partial);
        self.unknown_source_windows += usize::from(
            s.source_rows != Some(s.rows) || s.source_min_ms.is_none() || s.source_max_ms.is_none(),
        );
        self.unknown_book_windows += usize::from(s.book_freshness.is_none());
        self.stale_book_windows += usize::from(
            s.book_freshness
                .as_ref()
                .is_some_and(|book| book.has_delay()),
        );
    }
}

async fn list(
    State(app): State<App>,
    Extension(pages): Extension<pages::Cache>,
    Path(id): Path<String>,
    Query(q): Query<ListQuery>,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiError> {
    let (from, to) = (q.from_ms.unwrap_or(0), q.to_ms.unwrap_or(u64::MAX));
    if from >= to || q.limit.is_some_and(|n| !(1..=10_000).contains(&n)) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Use from_ms < to_ms and a limit from 1 to 10000",
        ));
    }
    let limit = q.limit.unwrap_or(10_000);
    let pin = manifest_pin(q.manifest_version.as_deref())?;
    let source = matches!(q.time_basis, TimeBasis::SourceMs);
    // Check the validator and select the page from the same pinned revision.
    // A 304 never copies the list or hashes individual rows.
    with_manifest(&app.engine, &id, move |view| {
        check_version(pin, view.version)?;
        let manifest_version = format!("{:032x}", view.version);
        let after = q.after_start_ms.map(|n| n as u128 + 1).unwrap_or_default();
        let desc = q.order == ListOrder::Desc;
        let tag = format!(
            r#""{manifest_version}-{from}-{to}-{source}-{after}-{limit}-{desc}-{}""#,
            q.summary
        );
        let matched = headers.get_all(header::IF_NONE_MATCH).iter().any(|field| {
            field.to_str().is_ok_and(|v| {
                v.split(',')
                    .map(str::trim)
                    .any(|value| value == "*" || value.strip_prefix("W/").unwrap_or(value) == tag)
            })
        });
        let mut response = if matched {
            StatusCode::NOT_MODIFIED.into_response()
        } else {
            let (mut rows, total_count, summary) =
                pages.page(&view.windows, view.version, &q, from, to, limit);
            // Release the shared vector before hashing and encoding the page.
            drop(view.windows);
            let next_after_start_ms = (rows.len() > limit).then(|| rows[limit - 1].start_ms);
            rows.truncate(limit);
            Json(Manifest {
                total_count,
                summary,
                manifest_version,
                next_after_start_ms,
                snapshots: rows.into_iter().map(SnapshotInfo::from).collect(),
                format: "ndjson.gz",
                time_basis: TimeBasis::ReceivedMs,
                selection_basis: q.time_basis,
                schema_version: if view.config.feed.is_trade() { 1 } else { 2 },
            })
            .into_response()
        };
        response.headers_mut().insert(
            header::ETAG,
            HeaderValue::from_str(&tag).expect("ASCII manifest tag"),
        );
        Ok(response)
    })
    .await
}
async fn range(
    State(app): State<App>,
    Path(id): Path<String>,
    Query(q): Query<Period>,
    Extension(revoked): Extension<CancellationToken>,
) -> Result<Response, ApiError> {
    let from = q.from_ms.unwrap_or(0);
    let to = q.to_ms.unwrap_or(u64::MAX);
    if from >= to {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "from_ms must precede to_ms",
        ));
    }
    let pin = manifest_pin(q.manifest_version.as_deref())?;
    let source = matches!(q.time_basis, TimeBasis::SourceMs);
    let (version, plan) = with_manifest(&app.engine, &id, move |view| {
        check_version(pin, view.version)?;
        let members = selection(&view.windows, from, to, source, None).map(Snapshot::member);
        Ok((view.version, download::ArchivePlan::prepare(members)?))
    })
    .await?;
    let dir = app.engine.stream_dir(&id);
    let mut response = plan.serve(dir, id, app.stop, revoked).await?;
    response.headers_mut().insert(
        "x-manifest-version",
        HeaderValue::from_str(&format!("{version:032x}")).expect("ASCII manifest version"),
    );
    Ok(response)
}
async fn lookup(app: &App, id: &str, start: u64) -> Result<(PathBuf, Snapshot), ApiError> {
    let (dir, snapshot) = app.engine.snapshot(id, start).await?;
    Ok((dir, snapshot.ok_or_else(ApiError::missing)?))
}

pub(crate) fn matches_revision(headers: &axum::http::HeaderMap, etag: Option<&str>) -> bool {
    !headers.contains_key(header::IF_MATCH)
        || headers.get_all(header::IF_MATCH).iter().any(|field| {
            field.to_str().is_ok_and(|value| {
                value.trim() == "*" || value.split(',').any(|tag| Some(tag.trim()) == etag)
            })
        })
}

async fn single(
    State(app): State<App>,
    Path((id, start)): Path<(String, u64)>,
    Extension(revoked): Extension<CancellationToken>,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiError> {
    let (dir, snapshot) = lookup(&app, &id, start).await?;
    let etag = snapshot.sha256.as_ref().map(|hash| format!("\"{hash}\""));
    if !matches_revision(&headers, etag.as_deref()) {
        return Err(ApiError::new(
            StatusCode::PRECONDITION_FAILED,
            "Snapshot revision does not match. Refresh the snapshot list.",
        ));
    }
    let mut response =
        download::archive(dir, id, vec![snapshot.member()], app.stop, revoked).await?;
    if let Some(tag) = etag {
        response.headers_mut().insert(
            header::ETAG,
            HeaderValue::from_str(&tag).map_err(anyhow::Error::from)?,
        );
    }
    Ok(response)
}
async fn preview(
    State(app): State<App>,
    Path((id, start)): Path<(String, u64)>,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiError> {
    let (dir, snapshot) = lookup(&app, &id, start).await?;
    let response = download::preview(dir, snapshot.clone(), headers).await?;
    // Repair, withdrawal and re-recording all replace the immutable snapshot.
    // Do not return a prefix read across a generation change at the same path.
    let (_, current) = lookup(&app, &id, start).await?;
    if !std::ptr::eq(&*snapshot, &*current) {
        return Err(ApiError::new(
            StatusCode::PRECONDITION_FAILED,
            "Snapshot changed during preview. Refresh the snapshot list.",
        ));
    }
    Ok(response)
}
async fn rotate(app: App, role: Role) -> Result<Json<Value>, ApiError> {
    let token = app
        .jobs
        .spawn_blocking(move || app.tokens.rotate(role))
        .await
        .map_err(anyhow::Error::from)??;
    Ok(Json(json!({"token":token})))
}
async fn revoke_reader(State(app): State<App>) -> Result<StatusCode, ApiError> {
    app.jobs
        .spawn_blocking(move || app.tokens.revoke_reader())
        .await
        .map_err(anyhow::Error::from)??;
    Ok(StatusCode::NO_CONTENT)
}
async fn control(app: App, action: Action) -> Result<StatusCode, ApiError> {
    app.control
        .try_send(action)
        .map_err(|_| ApiError::new(StatusCode::CONFLICT, "Shutdown already requested"))?;
    Ok(StatusCode::ACCEPTED)
}

#[cfg(test)]
mod tests;
