mod assets;
mod bootstrap;
mod history;
pub(crate) use history::queue::Queue as HistoryQueue;
pub(crate) use history::worker_main;
mod live;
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
use tokio::sync::{mpsc, watch};
use tokio_util::task::TaskTracker;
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

#[derive(Debug)]
pub struct ApiError(StatusCode, String);
impl ApiError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self(status, message.into())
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
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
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

pub fn router(app: App, origins: Vec<HeaderValue>) -> Router {
    app.history.start_cleanup(&app);
    let cors = CorsLayer::new()
        .allow_origin(origins)
        .allow_methods([Method::GET, Method::HEAD, Method::POST, Method::DELETE])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::IF_MATCH,
        ])
        .expose_headers([
            header::CONTENT_DISPOSITION,
            header::ETAG,
            header::HeaderName::from_static("x-history-rows"),
            header::HeaderName::from_static("x-history-first-ms"),
            header::HeaderName::from_static("x-history-last-ms"),
            header::HeaderName::from_static("x-window-start-ms"),
            header::HeaderName::from_static("x-window-rows"),
        ])
        .allow_private_network(true)
        .max_age(Duration::from_secs(300));
    let protected = Router::new()
        .route(
            "/exchanges",
            get(|State(app): State<App>| async move {
                Json(json!({"exchanges":app.engine.exchanges(),"feeds":app.engine.feeds(),"market_feeds":app.engine.market_feeds(),"books":app.engine.books()}))
            }),
        )
        .route("/pairs", get(pairs))
        .route("/history/sources", get(history::sources))
        .route("/history/archives", get(history::archives))
        .route("/history/download", get(history::download))
        .route("/history/jobs", get(history::jobs::list).post(history::jobs::submit))
        .route("/history/jobs/{id}", get(history::jobs::detail).delete(history::jobs::remove))
        .route("/history/jobs/{id}/priority", post(history::jobs::priority))
        .route("/history/jobs/{id}/download", get(history::delivery::download))
        .route("/history/jobs/{id}/pause", post(history::jobs::pause))
        .route("/history/jobs/{id}/resume", post(history::jobs::resume))
        .route("/history/jobs/{id}/retry", post(history::jobs::retry))
        .route("/status", get(status))
        .route("/readiness", get(readiness))
        .route("/subscriptions", get(subscriptions).post(subscribe))
        .route("/subscriptions/{id}", delete(pause))
        .route("/subscriptions/{id}/coverage", get(bootstrap::coverage))
        .route("/subscriptions/{id}/bootstrap", get(bootstrap::bootstrap))
        .route("/subscriptions/{id}/open", get(trades::open).head(trades::no_head))
        .route("/subscriptions/{id}/replay", get(trades::replay).head(trades::no_head))
        .route("/subscriptions/{id}/live", get(live::connect))
        .route("/subscriptions/{id}/snapshots", get(list))
        .route("/subscriptions/{id}/snapshots/{start}", get(single))
        .route(
            "/subscriptions/{id}/snapshots/{start}/preview",
            get(preview),
        )
        .route("/subscriptions/{id}/download", get(range))
        .route("/cache/{id}", delete(clear))
        .route("/cache", delete(clear_all))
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
        .route("/healthz", get(health))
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

async fn health(State(app): State<App>) -> (StatusCode, Json<Value>) {
    if app.engine.healthy() {
        (StatusCode::OK, Json(json!({"status":"ok"})))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status":"busy_or_unhealthy"})),
        )
    }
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

async fn status(State(app): State<App>, Extension(role): Extension<Role>) -> Json<Value> {
    let host = if app.host.has_changed().is_err() {
        Host::default()
    } else {
        app.host.borrow().clone()
    };
    let (subscriptions, forecast) = app.engine.status_with_forecast(host.disk_free_bytes).await;
    let mut v = json!(host);
    v["storage_forecast"] = forecast;
    v["subscriptions"] = Value::Array(subscriptions);
    v["role"] = json!(role);
    v["reader_token_enabled"] = json!(app.tokens.reader_enabled());
    v["storage_pressure"] = app.engine.storage_pressure();
    v["uptime_ms"] = json!(app.started.elapsed().as_millis());
    let (samples, receive_p999_ms) = app.engine.latency.snapshot();
    v["receive_p999_ms"] = json!(receive_p999_ms);
    v["samples"] = json!(samples);
    Json(v)
}
async fn subscriptions(State(app): State<App>) -> Json<Value> {
    let mut result = json!({});
    result["subscriptions"] = Value::Array(app.engine.status().await);
    Json(result)
}

async fn mutate(app: App, change: Change) -> Result<StatusCode, ApiError> {
    // A client disconnect must not interrupt a manifest commit, leave a
    // producer running after pause, or strand queued writes during clear.
    app.jobs
        .spawn(async move { app.engine.change(change).await })
        .await
        .map_err(anyhow::Error::from)??;
    Ok(StatusCode::NO_CONTENT)
}
async fn subscribe(
    State(app): State<App>,
    body: Result<Json<Subscription>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let Json(config) = body.map_err(|e| ApiError::new(e.status(), e.body_text()))?;
    mutate(app, Change::Subscribe(config)).await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pause {
    #[serde(default)]
    forget: bool,
}
async fn pause(
    State(app): State<App>,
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
    )
    .await
}
async fn clear(State(app): State<App>, Path(id): Path<String>) -> Result<StatusCode, ApiError> {
    mutate(app, Change::Clear(Some(id))).await
}
async fn clear_all(State(app): State<App>) -> Result<StatusCode, ApiError> {
    mutate(app, Change::Clear(None)).await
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
}

async fn selected<T>(
    app: &App,
    id: &str,
    q: &Period,
    project: fn(&Snapshot) -> T,
) -> Result<(PathBuf, Feed, Vec<T>), ApiError> {
    let from = q.from_ms.unwrap_or(0);
    let to = q.to_ms.unwrap_or(u64::MAX);
    if from >= to {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "from_ms must precede to_ms",
        ));
    }
    Ok(app
        .engine
        .snapshots(id, from, to, q.time_basis, project)
        .await?)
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
    fn from(mut snapshot: Snapshot) -> Self {
        use sha2::{Digest, Sha256};
        // Hash the persisted metadata, including the gzip digest and any
        // pending checks. Reconciliation can change only the metadata.
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, &snapshot).expect("serializable snapshot metadata");
        let revision = format!("{:x}", hash.finalize());
        let count = std::mem::take(&mut snapshot.interruptions).len();
        Self {
            snapshot,
            revision,
            pending_checks: (count > 0).then_some(count),
        }
    }
}
#[derive(serde::Serialize)]
struct Manifest {
    snapshots: Vec<SnapshotInfo>,
    format: &'static str,
    time_basis: TimeBasis,
    selection_basis: TimeBasis,
    schema_version: u8,
}
async fn list(
    State(app): State<App>,
    Path(id): Path<String>,
    Query(q): Query<Period>,
) -> Result<Json<Manifest>, ApiError> {
    let (_, feed, snapshots) = selected(&app, &id, &q, Snapshot::clone).await?;
    Ok(Json(Manifest {
        snapshots: snapshots.into_iter().map(SnapshotInfo::from).collect(),
        format: "ndjson.gz",
        time_basis: TimeBasis::ReceivedMs,
        selection_basis: q.time_basis,
        schema_version: if feed.is_trade() { 1 } else { 2 },
    }))
}
async fn range(
    State(app): State<App>,
    Path(id): Path<String>,
    Query(q): Query<Period>,
) -> Result<Response, ApiError> {
    let (dir, _, list) = selected(&app, &id, &q, Snapshot::member).await?;
    download::archive(dir, id, list).await
}
async fn lookup(app: &App, id: &str, start: u64) -> Result<(PathBuf, Snapshot), ApiError> {
    let (dir, snapshot) = app.engine.snapshot(id, start).await?;
    Ok((dir, snapshot.ok_or_else(ApiError::missing)?))
}

fn matches_revision(headers: &axum::http::HeaderMap, etag: Option<&str>) -> bool {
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
    let mut response = download::archive(dir, id, vec![snapshot.member()]).await?;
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
) -> Result<Response, ApiError> {
    let (dir, snapshot) = lookup(&app, &id, start).await?;
    download::preview(dir, snapshot).await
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
