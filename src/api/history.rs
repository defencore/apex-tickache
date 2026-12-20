//! History is read-only, independent of the live catalog and never enters
//! the recorder's write queues, retention, gap checks or latency statistics.
pub(super) mod delivery;
mod export;
pub(crate) use export::worker_main;
pub(super) mod jobs;
mod public;
pub(crate) mod queue;

use super::{ApiError, App, Role};
use crate::exchange::archives::Priority;
use crate::{
    exchange::archives::{self, Archive, Availability, Kind, MAX_DAYS, MAX_FILE, Plan, Request},
    model::now_ms,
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
use reqwest::Client;
use serde_json::{Value, json};
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

static LISTS: Semaphore = Semaphore::const_new(2);
const PROBE_TIMEOUT: Duration = Duration::from_secs(8);

pub(super) async fn sources(State(app): State<App>) -> Json<Value> {
    Json(
        json!({"sources":archives::sources(app.engine.exchanges()), "max_days":MAX_DAYS, "max_archive_bytes":MAX_FILE}),
    )
}

fn plan(query: Result<Query<Request>, QueryRejection>) -> Result<Plan, ApiError> {
    let Query(request) = query.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Check exchange, market, symbol, feed, source, from_ms and to_ms",
        )
    })?;
    request
        .plan(now_ms())
        .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, err.to_string()))
}

// A dedicated client keeps authorization and the venue's live connection
// budget out of this path. Never accept a user URL or follow a redirect.
fn client() -> Result<Client, ApiError> {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    if let Some(c) = CLIENT.get() {
        return Ok(c.clone());
    }
    let client = Client::builder()
        .user_agent(concat!(
            env!("CARGO_PKG_NAME"),
            "/",
            env!("CARGO_PKG_VERSION")
        ))
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(3)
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

async fn probe(client: &Client, file: &mut Archive) {
    if file.status == Availability::Missing {
        return;
    }
    probe_url(client, file).await;
    if file.status == Availability::Available {
        return;
    }
    // Bitget and OKX have changed file naming conventions over time.
    for candidate in std::mem::take(&mut file.alternatives) {
        let previous = std::mem::replace(&mut file.url, candidate);
        let status = file.status;
        file.status = Availability::Unknown;
        probe_url(client, file).await;
        if file.status == Availability::Available {
            break;
        }
        file.url = previous;
        if status == Availability::Unknown {
            file.status = status;
        }
    }
}

async fn probe_url(client: &Client, file: &mut Archive) {
    if file.status == Availability::Missing {
        return;
    }
    let Ok(response) = client.head(&file.url).timeout(PROBE_TIMEOUT).send().await else {
        return;
    };
    match response.status() {
        StatusCode::OK => {
            // HEAD has no body, so Response::content_length can be zero.
            file.bytes = response
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|h| h.to_str().ok()?.parse::<u64>().ok());
            if file.bytes != Some(0) {
                file.status = Availability::Available;
            }
        }
        StatusCode::NOT_FOUND | StatusCode::GONE => file.status = Availability::Missing,
        _ => (),
    }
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

// The availability list needs every result. An export can stop as soon as
// any required period fails, dropping pending HEAD requests and their retries.
async fn inspect(
    stop: &CancellationToken,
    revoked: &CancellationToken,
    client: &Client,
    files: &mut [Archive],
    cache: Option<&export::RawCache>,
) -> Result<(), ApiError> {
    let probes = stream::iter(files)
        .map(Ok)
        .try_for_each_concurrent(3, |file| async move {
            let Some(cache) = cache else {
                probe(client, file).await;
                return Ok(());
            };
            if file.status != Availability::Available && !cache.resolve(file) {
                probe(client, file).await;
            }
            check_archive(file)
        });
    tokio::select! {
        _ = stop.cancelled() => Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        result = probes => result,
    }
}

pub(super) async fn archives(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    query: Result<Query<Request>, QueryRejection>,
) -> Result<Json<Plan>, ApiError> {
    let mut plan = plan(query)?;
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
    inspect(&app.stop, &revoked, &client()?, &mut plan.archives, None).await?;
    Ok(Json(plan))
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
    let plan = plan(query)?;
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
    let response = execute(app.clone(), revoked.clone(), plan, slot.clone()).await?;
    Ok(response.map(|body| delivery::direct(&app, revoked, body, slot)))
}

fn filename(q: &Request) -> String {
    let label = |v: Value| v.as_str().unwrap_or_default().to_owned();
    format!(
        "{}-{}-{}-{}-{}-{}-{}.ndjson.gz",
        q.exchange,
        label(json!(q.market)),
        q.symbol,
        label(json!(q.feed)),
        label(json!(q.source)),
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
    let client = client()?;
    let q = &plan.request;
    let source = q.source.context("Missing history source")?;
    let response = attachment(&slot.job.filename);
    if source != Kind::Archive {
        let payload = public::load(&app, &revoked, &client, q, slot).await?;
        return Ok(response
            .header("x-history-rows", payload.count)
            .header("x-history-first-ms", payload.first)
            .header("x-history-last-ms", payload.last)
            .body(Body::from(payload.gzip))
            .map_err(anyhow::Error::from)?);
    }
    preflight(&app, &revoked, &client, &mut plan, &slot).await?;
    let body = export::start(app, revoked, client, plan, slot).await?;
    Ok(response.body(body).map_err(anyhow::Error::from)?)
}

async fn preflight(
    app: &App,
    revoked: &CancellationToken,
    client: &Client,
    plan: &mut Plan,
    slot: &queue::Permit,
) -> Result<(), ApiError> {
    // Reject known holes before sending any bytes. Some providers do not
    // implement HEAD, so an unknown result must still allow a real GET.
    plan.archives.iter().try_for_each(check_archive)?;
    if plan.archives.len() > 1 || !plan.archives[0].alternatives.is_empty() {
        tokio::select! {
            _ = slot.job.cancel.cancelled() => return Err(queue::cancelled()),
            inspected = inspect(&app.stop, revoked, client, &mut plan.archives, Some(&app.history.raw)) => inspected?,
        }
    }
    slot.job.input_size(&plan.archives);
    Ok(())
}

fn missing(file: &Archive) -> ApiError {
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
    let http = client().unwrap();
    let cache = export::RawCache::new(0).unwrap();
    let files = &mut plan.archives;
    inspect(&stop, &revoked, &http, files, None).await.unwrap();
    assert_eq!(files[0].status, Availability::Missing);
    assert!(matches!(
        inspect(&stop, &revoked, &http, files, Some(&cache)).await,
        Err(ApiError(StatusCode::NOT_FOUND, _))
    ));
    let file = &mut files[0];
    file.status = Availability::Unknown;
    check_archive(file).unwrap();
    file.status = Availability::Available;
    file.bytes = Some(MAX_FILE);
    check_archive(file).unwrap();
    file.bytes = Some(MAX_FILE + 1);
    assert!(matches!(
        inspect(&stop, &revoked, &http, files, Some(&cache)).await,
        Err(ApiError(StatusCode::PAYLOAD_TOO_LARGE, _))
    ));
}
