//! Use the production adapter, monitor, and HTTP stack. Only tests marked
//! "live_" call public exchange endpoints, and they require explicit opt-in.
mod history_jobs;
mod history_limits;
mod history_matrix;
use super::*;
use crate::{exchange, metrics, model::now_ms, storage::snapshot_path};
use axum::{
    body::{Body, Bytes, to_bytes},
    http::Request as HttpRequest,
};
use std::{fs, path::Path as FsPath};
use tempfile::tempdir;
use tokio::time::{sleep, timeout};
use tower::ServiceExt;

const ORIGIN: &str = "https://apex.tickache.defencore.com";
const ID: &str = "binance-futures-SOLUSDT-trades";

fn subscription() -> Value {
    json!({
        "exchange": "binance", "market": "futures", "symbol": "SOLUSDT",
        "feed": "trades", "interval_minutes": 15, "retention_hours": 48
    })
}

struct Client {
    history: Arc<HistoryQueue>,
    jobs: TaskTracker,
    router: Router,
    engine: Arc<Engine>,
    token: String,
    actions: mpsc::Receiver<Action>,
    stop: tokio_util::sync::CancellationToken,
}

impl Client {
    async fn application(dir: &FsPath) -> (App, mpsc::Receiver<Action>) {
        let adapters = exchange::adapters().unwrap();
        let engine = Arc::new(Engine::load(dir.to_owned(), adapters).await.unwrap());
        let (control, actions) = mpsc::channel(1);
        let app = App {
            history: HistoryQueue::open(dir).unwrap(),
            engine,
            tokens: Arc::new(Tokens::load(dir).unwrap()),
            host: metrics::monitor(dir.to_owned()),
            started: Instant::now(),
            control,
            jobs: TaskTracker::new(),
            stop: tokio_util::sync::CancellationToken::new(),
        };
        (app, actions)
    }

    async fn open(dir: &FsPath) -> Self {
        let (app, actions) = Self::application(dir).await;
        Self {
            history: app.history.clone(),
            jobs: app.jobs.clone(),
            stop: app.stop.clone(),
            engine: app.engine.clone(),
            router: router(app, vec![HeaderValue::from_static(ORIGIN)], Vec::new()),
            token: fs::read_to_string(dir.join("token")).unwrap().trim().into(),
            actions,
        }
    }

    async fn send(&self, request: Request, expected: u16) -> Response {
        let uri = request.uri().clone();
        let response = self.router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), expected, "{uri}");
        response
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        data: Option<Value>,
        expected: u16,
    ) -> Response {
        let mut request = HttpRequest::builder()
            .method(method)
            .uri(format!("/api/v1{path}"))
            .header(header::AUTHORIZATION, format!("Bearer {}", self.token));
        let body = match data {
            Some(data) => {
                request = request.header(header::CONTENT_TYPE, "application/json");
                Body::from(data.to_string())
            }
            None => Body::empty(),
        };
        self.send(request.body(body).unwrap(), expected).await
    }

    async fn get(&self, path: &str) -> Value {
        json_body(self.call(Method::GET, path, None, 200).await).await
    }

    async fn issue(&self, path: &str) -> String {
        let response = self.call(Method::POST, path, None, 200).await;
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let body = json_body(response).await;
        body["token"].as_str().unwrap().into()
    }

    async fn subscribe(&self, data: Value, expected: u16) {
        self.call(Method::POST, "/subscriptions", Some(data), expected)
            .await;
    }

    async fn wait_for_trades(&self, after: u64) {
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            let status = self.get("/status").await;
            let stream = &status["subscriptions"][0];
            if stream["state"] == "live" && stream["received"].as_u64().unwrap() > after {
                return;
            }
            assert!(Instant::now() < deadline, "No live Binance fill: {status}");
            sleep(Duration::from_millis(250)).await;
        }
    }

    async fn close(self) {
        self.stop.cancel();
        self.jobs.close();
        self.jobs.wait().await;
        self.engine.shutdown().await.unwrap();
    }
}

async fn bytes(response: Response) -> Bytes {
    to_bytes(response.into_body(), 16 * 1024 * 1024)
        .await
        .unwrap()
}

async fn json_body(response: Response) -> Value {
    serde_json::from_slice(&bytes(response).await).unwrap()
}

#[tokio::test]
async fn admitted_and_written_live_cursors_cannot_be_mixed() {
    use futures_util::StreamExt;
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":subscription(),"enabled":false}]).to_string(),
    )
    .unwrap();
    let client = Client::open(dir.path()).await;
    let path = format!("/subscriptions/{ID}/live");
    let mut cursors = Vec::new();
    for mode in ["admitted", "written"] {
        let mut stream = client
            .call(Method::GET, &format!("{path}?delivery={mode}"), None, 200)
            .await
            .into_body()
            .into_data_stream();
        let ready: Value = serde_json::from_slice(&stream.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(ready["type"], "ready");
        assert_eq!(ready["delivery"] == "admitted", mode == "admitted");
        cursors.push(ready["cursor"].as_str().unwrap().to_owned());
    }
    for (i, mode) in ["admitted", "written"].iter().enumerate() {
        for (j, cursor) in cursors.iter().enumerate() {
            client
                .call(
                    Method::GET,
                    &format!("{path}?delivery={mode}&after={cursor}"),
                    None,
                    if i == j { 200 } else { 409 },
                )
                .await;
        }
    }
    client
        .call(Method::GET, &format!("{path}?delivery=bad"), None, 400)
        .await;
    client.close().await;
}

#[tokio::test]
async fn idle_live_readers_exit_on_rotation_and_shutdown() {
    use futures_util::StreamExt;
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":subscription(),"enabled":false}]).to_string(),
    )
    .unwrap();
    let mut client = Client::open(dir.path()).await;
    let path = format!("/subscriptions/{ID}/live");
    for rotate in [true, false] {
        let response = client.call(Method::GET, &path, None, 200).await;
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let mut stream = response.into_body().into_data_stream();
        let ready: Value = serde_json::from_slice(&stream.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(ready["type"], "ready");
        if rotate {
            let response = client.call(Method::POST, "/token", None, 200).await;
            client.token = json_body(response).await["token"].as_str().unwrap().into();
        } else {
            client.stop.cancel();
        }
        assert!(
            timeout(Duration::from_secs(1), stream.next())
                .await
                .unwrap()
                .is_none()
        );
    }
    client.close().await;
}

#[tokio::test]
async fn rate_limit_headers_and_history_coverage_are_available_to_dashboard_clients() {
    let response = ApiError::rate_limited(13, "Exchange cooldown").into_response();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()[header::RETRY_AFTER], "13");
    assert_eq!(json_body(response).await["error"], "Exchange cooldown");
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let request = HttpRequest::get("/api/v1/history/jobs")
        .header(header::ORIGIN, ORIGIN)
        .header(header::AUTHORIZATION, format!("Bearer {}", client.token))
        .body(Body::empty())
        .unwrap();
    let response = client.send(request, 200).await;
    let exposed = response.headers()[header::ACCESS_CONTROL_EXPOSE_HEADERS]
        .to_str()
        .unwrap();
    for name in ["retry-after", "x-history-coverage"] {
        assert!(
            exposed
                .split(',')
                .any(|s| s.trim().eq_ignore_ascii_case(name))
        );
    }
    client.close().await;
}

#[tokio::test]
async fn cancelled_dashboard_keeps_its_slot_until_encoding_finishes() {
    static SLOT: Semaphore = Semaphore::const_new(1);
    let dir = tempdir().unwrap();
    let (app, _actions) = Client::application(dir.path()).await;
    let permit = SLOT.try_acquire().unwrap();
    let network_thread = std::thread::current().id();
    let (entered, started) = tokio::sync::oneshot::channel();
    let (finish, wait) = std::sync::mpsc::channel();
    let request = tokio::spawn(render_report(app.clone(), permit, move |_, views| {
        assert_ne!(network_thread, std::thread::current().id());
        entered.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
        Json(views.subscriptions()).into_response()
    }));
    started.await.unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert!(SLOT.try_acquire().is_err());
    assert!(
        timeout(Duration::from_secs(1), app.engine.readiness())
            .await
            .unwrap()
            .0
    );
    finish.send(()).unwrap();
    let _slot = timeout(Duration::from_secs(2), SLOT.acquire())
        .await
        .unwrap()
        .unwrap();
    app.engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn one_subscription_uses_the_list_contract_and_reports_keep_a_stable_instance() {
    let dir = tempdir().unwrap();
    let mut other = subscription();
    other["symbol"] = json!("BTCUSDT");
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":subscription(),"enabled":false},{"config":other,"enabled":false}])
            .to_string(),
    )
    .unwrap();
    let mut client = Client::open(dir.path()).await;
    let path = format!("/subscriptions/{ID}");
    let unauthenticated = HttpRequest::get(format!("/api/v1{path}"))
        .body(Body::empty())
        .unwrap();
    client.send(unauthenticated, 401).await;
    client.token = client.issue("/reader-token").await;
    client
        .call(Method::GET, "/subscriptions/missing", None, 404)
        .await;
    let list = client.get("/subscriptions").await;
    let rows = list["subscriptions"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let expected = rows.iter().find(|r| r["id"] == ID).unwrap();
    let row = client.get(&path).await;
    assert_eq!(row["id"], ID);
    assert_eq!(row["state"], "paused");
    assert_eq!(row["timing"], expected["timing"]);
    assert_eq!(
        row.as_object().unwrap().keys().collect::<Vec<_>>(),
        expected.as_object().unwrap().keys().collect::<Vec<_>>()
    );
    let id = client.get("/status").await["instance_id"].clone();
    assert_eq!(id.as_str().unwrap().len(), 32);
    assert_eq!(id, client.get("/status").await["instance_id"]);
    client.close().await;
    let new = Client::open(dir.path()).await;
    assert_ne!(id, new.get("/status").await["instance_id"]);
    new.close().await;
}

#[tokio::test]
async fn prometheus_uses_reader_auth_and_reports_no_credentials() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":subscription(),"enabled":false}]).to_string(),
    )
    .unwrap();
    let mut client = Client::open(dir.path()).await;
    let request = HttpRequest::get("/api/v1/metrics")
        .body(Body::empty())
        .unwrap();
    client.send(request, 401).await;
    client.token = client.issue("/reader-token").await;
    let response = client.call(Method::GET, "/metrics", None, 200).await;
    assert!(
        response.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .contains("version=0.0.4")
    );
    let body = String::from_utf8(
        to_bytes(response.into_body(), 128 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(body.contains("tickache_writer_queue_used_bytes 0\n"));
    for suffix in [
        "used_bytes",
        "limit_bytes",
        "rejected_payloads_total",
        "full_readers_total",
    ] {
        assert!(body.contains(&format!("tickache_shared_socket_queue_{suffix} ")));
    }
    let status = client.get("/status").await;
    let shared = &status["shared_socket_queue"];
    assert_eq!(shared["limit_bytes"], 8 << 20);
    assert!(shared["used_bytes"].as_u64().unwrap() <= 8 << 20);
    assert!(body.contains("tickache_capture_suspended 0\n"));
    assert!(body.contains("tickache_history_ready 1\n"));
    assert!(body.contains("tickache_live_burst_reserved_bytes 0\n"));
    assert!(body.contains("tickache_live_burst_limit_bytes "));
    for metric in [
        "clock_skew",
        "clock_skew_rows_total",
        "receive_outlier_rows_total",
        "suspended",
        "pending_checks",
        "quarantined_windows",
        "quarantined_journals",
        "verified_windows_total",
        "verified_bytes_total",
        "check_errors_total",
        "pending_revisions",
        "deferred_revisions",
        "timer_promotions_total",
        "queue_recent_peak_rows",
        "queue_high_milliseconds_total",
        "watchdog_reconnects_total",
        "live_short_span",
        "live_burst_denials_total",
        "live_trimmed_events_total",
        "admitted_short_span",
        "admitted_burst_denials_total",
        "admitted_trimmed_events_total",
        "live_retained_events",
        "admitted_expired_cursors_total",
    ] {
        assert!(
            body.contains(&format!("tickache_stream_{metric}{{stream=\"{ID}\"}} 0\n")),
            "{metric}"
        );
    }
    assert!(!body.contains("tickache_stream_queue_oldest_milliseconds"));
    assert!(!body.contains(&client.token));
    client.close().await;
}

#[tokio::test]
async fn rotation_revokes_previous_token_and_persists_the_replacement() {
    let dir = tempdir().unwrap();
    let mut client = Client::open(dir.path()).await;
    let unauthenticated = HttpRequest::post("/api/v1/token")
        .body(Body::empty())
        .unwrap();
    let denied = client.send(unauthenticated, 401).await;
    assert_eq!(denied.headers()[header::WWW_AUTHENTICATE], "Bearer");
    let rotated = client.call(Method::POST, "/token", None, 200).await;
    assert_eq!(rotated.headers()[header::CACHE_CONTROL], "no-store");
    let data = json_body(rotated).await;
    let new_token = data["token"].as_str().unwrap();
    assert_ne!(new_token, client.token);
    assert!(
        Tokens::load(dir.path())
            .unwrap()
            .authorize(new_token)
            .is_some()
    );
    client.call(Method::GET, "/status", None, 401).await;
    client.call(Method::POST, "/service/stop", None, 401).await;
    client.token = new_token.into();
    let status = client.get("/status").await;
    assert_eq!(status["samples"], 0);
    assert!(status["receive_p999_ms"].is_null());
    client
        .call(Method::POST, "/service/restart", None, 202)
        .await;
    client.call(Method::POST, "/service/stop", None, 409).await;
    assert_eq!(client.actions.try_recv().unwrap(), Action::Restart);
    client.call(Method::POST, "/service/stop", None, 202).await;
    assert_eq!(client.actions.try_recv().unwrap(), Action::Stop);
    client.close().await;
}

#[tokio::test]
async fn reader_is_optional_persistent_and_cannot_mutate_any_route() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("reader-token");
    let client = Client::open(dir.path()).await;
    let initial = client.get("/status").await;
    assert_eq!(initial["role"], "admin");
    assert_eq!(initial["reader_token_enabled"], false);
    assert!(!path.exists());

    let reader = client.issue("/reader-token").await;
    assert_ne!(reader, client.token);
    assert_eq!(fs::read_to_string(&path).unwrap().trim(), reader);
    client.close().await;

    let mut client = Client::open(dir.path()).await;
    let admin = std::mem::replace(&mut client.token, reader);
    let status = client.get("/status").await;
    assert_eq!(status["role"], "reader");
    assert!(status.get("cache_clears").is_none());
    assert_eq!(status["reader_token_enabled"], true);
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    let head = client.call(Method::HEAD, "/status", None, 200).await;
    assert!(bytes(head).await.is_empty());
    for (method, route) in [
        (Method::POST, "/token"),
        (Method::POST, "/reader-token"),
        (Method::DELETE, "/reader-token"),
        (Method::POST, "/history/limits"),
        (Method::POST, "/service/stop"),
        (Method::POST, "/service/restart"),
        (Method::POST, "/subscriptions"),
        (Method::DELETE, "/subscriptions/unknown?forget=true"),
        (Method::DELETE, "/cache/unknown"),
        (Method::DELETE, "/cache"),
    ] {
        let response = client.call(method, route, None, 403).await;
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert!(!response.headers().contains_key(header::WWW_AUTHENTICATE));
    }
    assert!(client.actions.try_recv().is_err());
    let reader = std::mem::replace(&mut client.token, admin);
    for _ in 0..2 {
        client
            .call(Method::DELETE, "/reader-token", None, 204)
            .await;
    }
    assert!(!path.exists());
    assert_eq!(client.get("/status").await["reader_token_enabled"], false);
    client.close().await;
    let mut client = Client::open(dir.path()).await;
    client.token = reader;
    client.call(Method::GET, "/status", None, 401).await;
    client.close().await;
}

#[tokio::test]
async fn reader_rotation_and_revocation_close_only_the_matching_live_streams() {
    use futures_util::StreamExt;
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":subscription(),"enabled":false}]).to_string(),
    )
    .unwrap();
    let mut client = Client::open(dir.path()).await;
    let path = format!("/subscriptions/{ID}/live");
    let reader = client.issue("/reader-token").await;
    let admin = client.issue("/token").await;
    client.token = admin.clone();
    let mut admin_stream = client
        .call(Method::GET, &path, None, 200)
        .await
        .into_body()
        .into_data_stream();

    let mut current = reader;
    for revoke in [false, true] {
        client.token = current.clone();
        client.get(&format!("/subscriptions/{ID}/snapshots")).await;
        let mut stream = client
            .call(Method::GET, &path, None, 200)
            .await
            .into_body()
            .into_data_stream();
        let ready: Value = serde_json::from_slice(&stream.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(ready["type"], "ready");
        client.token = admin.clone();
        let previous = current.clone();
        if revoke {
            client
                .call(Method::DELETE, "/reader-token", None, 204)
                .await;
        } else {
            current = client.issue("/reader-token").await;
            assert_ne!(current, previous);
        }
        assert!(
            timeout(Duration::from_secs(1), stream.next())
                .await
                .unwrap()
                .is_none()
        );
        client.token = previous;
        client.call(Method::GET, &path, None, 401).await;
    }
    // Even a pending ready event would be dropped if the admin were revoked.
    let ready: Value =
        serde_json::from_slice(&admin_stream.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(ready["type"], "ready");
    client.close().await;
}

#[tokio::test]
async fn pages_can_read_public_health_but_status_still_requires_auth() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let get = |path: &str, origin: &str| {
        HttpRequest::get(path)
            .header(header::ORIGIN, origin)
            .body(Body::empty())
            .unwrap()
    };
    let health = client.send(get("/healthz", ORIGIN), 200).await;
    assert_eq!(
        health.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
        ORIGIN
    );
    assert_eq!(json_body(health).await, json!({"status":"ok"}));
    let denied = client
        .send(get("/healthz", "https://other.github.io"), 200)
        .await;
    assert!(
        !denied
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    );
    let status = client.send(get("/api/v1/status", ORIGIN), 401).await;
    assert_eq!(
        status.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
        ORIGIN
    );
    client.close().await;
}

#[tokio::test]
async fn embedded_dashboard_scripts_are_public_javascript() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    for (path, script) in [
        ("/app.js", include_str!("../../web/app.js")),
        ("/api.js", include_str!("../../web/api.js")),
        ("/history.js", include_str!("../../web/history.js")),
        ("/calendar.js", include_str!("../../web/calendar.js")),
        ("/saved.js", include_str!("../../web/saved.js")),
        ("/schemas.js", include_str!("../../web/schemas.js")),
    ] {
        let response = client
            .send(HttpRequest::get(path).body(Body::empty()).unwrap(), 200)
            .await;
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            response.headers()[header::X_CONTENT_TYPE_OPTIONS],
            "nosniff"
        );
        assert_eq!(bytes(response).await.as_ref(), script.as_bytes());
    }
    client.close().await;
}

#[tokio::test]
async fn schema_reference_covers_every_market_feed_and_round_trips_real_rows() {
    use crate::model::Record;
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let asset = |path| HttpRequest::get(path).body(Body::empty()).unwrap();
    let response = client.send(asset("/schemas.json"), 200).await;
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let reference = json_body(response).await;
    let catalog = client.get("/exchanges").await;
    let venues = catalog["market_feeds"].as_object().unwrap();
    assert_eq!(reference.as_object().unwrap().len(), venues.len());
    for (venue, markets) in venues {
        let entries = reference[venue].as_object().unwrap();
        let mut expected = 0;
        for (market, feeds) in markets.as_object().unwrap() {
            for feed in feeds.as_array().unwrap() {
                expected += 1;
                let key = format!("{market}.{}", feed.as_str().unwrap());
                let source = &entries[&key];
                let envelope = match (venue.as_str(), feed.as_str().unwrap()) {
                    ("binance", "agg_trades") => Some("direct_or_combined"),
                    ("binance", "order_book" | "liquidations" | "mark_price") => Some("combined"),
                    _ => None,
                };
                assert_eq!(source["envelope"].as_str(), envelope, "{venue} {key}");
                let example = &source["example"];
                let raw: &serde_json::value::RawValue =
                    serde_json::from_str(example["original"].as_str().unwrap()).unwrap();
                assert!(raw.get().starts_with(['{', '[']));
                let text = example["row"].as_str().unwrap();
                let row: Record = serde_json::from_str(text).unwrap();
                let feed: Feed = serde_json::from_value(feed.clone()).unwrap();
                match &row {
                    Record::Trade(_) => assert!(feed.is_trade()),
                    Record::Observation(obs) => obs.validate(feed).unwrap(),
                }
                let json: Value = serde_json::from_str(text).unwrap();
                assert_eq!(serde_json::to_value(&row).unwrap(), json, "{venue} {key}");
                assert_eq!(json["received_ms"], example["received_ms"]);
                if feed == Feed::OrderBookL2 {
                    let alternate = &source["alternate"];
                    let text = alternate["row"].as_str().unwrap();
                    let Record::Observation(obs) = serde_json::from_str::<Record>(text).unwrap()
                    else {
                        panic!("Expected an L2 observation for {venue} {key}");
                    };
                    obs.validate(feed).unwrap();
                    let other: Value = serde_json::from_str(text).unwrap();
                    assert_eq!(serde_json::to_value(obs).unwrap(), other, "{venue} {key}");
                    assert_eq!(other["received_ms"], alternate["received_ms"]);
                    assert_eq!(other["depth"], json["depth"]);
                    assert_ne!(other["kind"], json["kind"]);
                    assert_eq!(alternate["symbol"], example["symbol"]);
                    assert!(alternate.get("original").is_none());
                }
                for field in json.as_object().unwrap().keys() {
                    if !matches!(field.as_str(), "feed" | "received_ms" | "recovered") {
                        assert!(
                            source["fields"][field]
                                .as_str()
                                .is_some_and(|s| !s.is_empty()),
                            "Missing mapping for {venue} {key} {field}"
                        );
                    }
                }
            }
        }
        assert_eq!(entries.len(), expected, "{venue}");
    }
    client.close().await;
}

#[tokio::test]
async fn public_diagrams_include_their_editable_drawio_models() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let dashboard = include_str!("../../web/index.html");
    for path in [
        "/exchange-coverage.drawio.png",
        "/service-flow.drawio.png",
        "/history-coverage.drawio.png",
        "/history-flow.drawio.png",
    ] {
        assert!(dashboard.contains(&format!("href=\".{path}\"")));
        let asset = |path| HttpRequest::get(path).body(Body::empty()).unwrap();
        let png = client.send(asset(path), 200).await;
        assert_eq!(png.headers()[header::CONTENT_TYPE], "image/png");
        let body = bytes(png).await;
        assert!(body.starts_with(b"\x89PNG\r\n\x1a\n"));
        assert!(body.windows(7).any(|w| w == b"mxfile\0"));
    }
    client.close().await;
}

#[tokio::test]
async fn history_schema_reference_matches_every_source_and_validates_export_rows() {
    use crate::model::Record;
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let request = HttpRequest::get("/history-schemas.json")
        .body(Body::empty())
        .unwrap();
    let response = client.send(request, 200).await;
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = bytes(response).await;
    let text = std::str::from_utf8(&body).unwrap().to_ascii_lowercase();
    for marker in [
        "authorization",
        "bearer ",
        "api_key",
        "apikey=",
        "signature=",
    ] {
        assert!(
            !text.contains(marker),
            "Credential marker in public reference"
        );
    }
    let mut entries: serde_json::Map<String, Value> = serde_json::from_slice(&body).unwrap();
    assert!(entries.len() >= 85);
    let catalog = client.get("/history/sources").await;
    for venue in catalog["sources"].as_array().unwrap() {
        let exchange = venue["exchange"].as_str().unwrap();
        let market = venue["market"].as_str().unwrap();
        for option in venue["options"].as_array().unwrap() {
            let name = option["feed"].as_str().unwrap();
            let provider = option["source"].as_str().unwrap();
            let key = format!("{exchange}.{market}.{name}.{provider}");
            let entry = entries
                .remove(&key)
                .unwrap_or_else(|| panic!("Missing or duplicate {key}"));
            let has_delta = name == "order_book_l2" && provider == "archive";
            assert_eq!(entry.get("delta").is_some(), has_delta, "{key}");
            for (label, kind) in [("example", "snapshot"), ("delta", "delta")] {
                if label == "delta" && !has_delta {
                    continue;
                }
                let example = &entry[label];
                let original = example["original"].as_str().unwrap().trim();
                assert!(!example["symbol"].as_str().unwrap().is_empty(), "{key}");
                match (provider, entry["transport"].as_str().unwrap()) {
                    ("archive", "CSV") => {
                        assert!(
                            original.contains(',') && original.lines().count() == 1,
                            "{key}"
                        );
                        assert!(!original.starts_with(['{', '[']), "{key}");
                    }
                    ("archive", "JSON") | ("recent" | "samples", "REST") => {
                        let raw: Value = serde_json::from_str(original).unwrap();
                        assert!(raw.is_object() || raw.is_array(), "{key}");
                    }
                    _ => panic!("Unexpected source format for {key}"),
                }
                let feed: Feed = serde_json::from_value(option["feed"].clone()).unwrap();
                assert_eq!(
                    option["schema_version"],
                    if feed.is_trade() { 1 } else { 2 },
                    "{key}"
                );
                let stored = example["row"].as_str().unwrap();
                let row: Record = serde_json::from_str(stored).unwrap();
                row.validate_history(feed)
                    .unwrap_or_else(|e| panic!("{key}: {e}"));
                let fields: Value = serde_json::from_str(stored).unwrap();
                assert_eq!(serde_json::to_value(&row).unwrap(), fields, "{key}");
                assert_eq!(row.received_ms(), example["received_ms"], "{key}");
                if has_delta {
                    assert_eq!(fields["kind"], kind, "{key}");
                    assert_eq!(entry["example"]["received_ms"], example["received_ms"]);
                }
                for field in fields.as_object().unwrap().keys() {
                    if !matches!(field.as_str(), "feed" | "received_ms") {
                        assert!(
                            entry["fields"][field]
                                .as_str()
                                .is_some_and(|s| !s.trim().is_empty()),
                            "Missing mapping for {key} {field}"
                        );
                    }
                }
            }
        }
    }
    assert!(
        entries.is_empty(),
        "Unexpected schemas: {:?}",
        entries.keys()
    );
    client.close().await;
}

#[tokio::test]
async fn cors_preflight_allows_only_the_configured_origin_without_credentials() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let preflight = |origin: &str| {
        HttpRequest::builder()
            .method(Method::OPTIONS)
            .uri("/api/v1/subscriptions")
            .header(header::ORIGIN, origin)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(
                header::ACCESS_CONTROL_REQUEST_HEADERS,
                "authorization,content-type",
            )
            .header("access-control-request-private-network", "true")
            .body(Body::empty())
            .unwrap()
    };
    let allowed = client.send(preflight(ORIGIN), 200).await;
    let headers = allowed.headers();
    assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], ORIGIN);
    assert_eq!(headers["access-control-allow-private-network"], "true");
    assert!(
        headers[header::ACCESS_CONTROL_ALLOW_HEADERS]
            .to_str()
            .unwrap()
            .contains("authorization")
    );
    assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS));
    for origin in [
        "https://defencore.github.io",
        "http://apex.tickache.defencore.com",
        "https://apex.tickache.defencore.com:8443",
    ] {
        let denied = client.send(preflight(origin), 200).await;
        assert!(
            !denied
                .headers()
                .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        );
    }
    client.close().await;
}

#[tokio::test]
async fn validates_options_and_request_limits_before_creating_streams() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let catalog = client.get("/exchanges").await;
    for name in ["Gate.io", "gateio", "GATE"] {
        assert_eq!(exchange_key(name), "gate");
    }
    let venues = [
        "binance",
        "bingx",
        "bitget",
        "bybit",
        "gate",
        "htx",
        "hyperliquid",
        "kucoin",
        "mexc",
        "okx",
    ];
    assert_eq!(catalog["exchanges"], json!(venues));
    for venue in venues {
        let mut spot = vec!["trades", "order_book", "order_book_l2", "book_ticker"];
        if matches!(venue, "binance" | "okx") {
            spot.insert(1, "agg_trades");
        }
        spot.push("kline");
        assert_eq!(catalog["market_feeds"][venue]["spot"], json!(spot));
        spot.pop();
        let mut futures = spot;
        if matches!(
            venue,
            "binance" | "bitget" | "bybit" | "gate" | "htx" | "okx"
        ) {
            futures.push("liquidations");
        }
        futures.extend(["open_interest", "mark_price", "kline"]);
        assert_eq!(catalog["market_feeds"][venue]["futures"], json!(futures));
        assert_eq!(catalog["feeds"][venue], json!(futures));
        for feed in ["liquidations", "open_interest", "mark_price"] {
            let mut bad = subscription();
            bad["exchange"] = json!(venue);
            bad["market"] = json!("spot");
            bad["feed"] = json!(feed);
            client.subscribe(bad, 400).await;
        }
    }
    let mut unsupported = subscription();
    unsupported["exchange"] = json!("hyperliquid");
    unsupported["feed"] = json!("liquidations");
    client.subscribe(unsupported, 400).await;
    for venue in venues
        .into_iter()
        .filter(|v| !matches!(*v, "binance" | "okx"))
    {
        let mut bad = subscription();
        bad["exchange"] = json!(venue);
        bad["feed"] = json!("agg_trades");
        client.subscribe(bad, 400).await;
    }
    for (key, value, status) in [
        ("exchange", json!("unknown"), 400),
        ("market", json!("unknown"), 422),
        ("symbol", json!("../SOL"), 400),
        ("interval_minutes", json!(7), 400),
        ("retention_hours", json!(0), 400),
        ("retention_hours", json!(721), 400),
        ("interval_minutes", json!(0), 400),
        ("feed", json!("candles"), 422),
        ("unexpected", json!(true), 422),
        ("symbol", json!("x".repeat(5000)), 413),
    ] {
        let mut bad = subscription();
        bad[key] = value;
        client.subscribe(bad, status).await;
    }
    client
        .call(Method::DELETE, "/cache/unknown", None, 404)
        .await;
    client
        .call(Method::GET, "/pairs?exchange=binance&market=bad", None, 400)
        .await;
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    client.close().await;
}

#[tokio::test]
async fn new_kline_windows_reject_invalid_requests_before_discovery() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let mut req = subscription();
    req.as_object_mut().unwrap().remove("interval_minutes");
    client.subscribe(req.clone(), 422).await;
    req["feed"] = json!("kline");
    req["kline_interval"] = json!("5m");
    for window in [0, 1, 8, 25] {
        let mut bad = req.clone();
        bad["interval_minutes"] = json!(window);
        client.subscribe(bad, 400).await;
    }
    let mut bad = req.clone();
    bad["interval_minutes"] = Value::Null;
    client.subscribe(bad, 422).await;
    req["kline_interval"] = json!("1d");
    req["retention_hours"] = json!(23);
    let response = client
        .call(Method::POST, "/subscriptions", Some(req.clone()), 400)
        .await;
    assert!(
        json_body(response).await["error"]
            .as_str()
            .unwrap()
            .contains("one candle")
    );
    req["kline_interval"] = json!("unknown");
    client.subscribe(req, 400).await;
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    client.close().await;
}

#[tokio::test]
async fn reports_measured_server_memory_without_subscriptions() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    timeout(Duration::from_secs(10), async {
        loop {
            let status = client.get("/status").await;
            if status["host_memory_total_bytes"]
                .as_u64()
                .is_some_and(|n| n > 0)
            {
                assert_eq!(status["subscriptions"], json!([]));
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("Host monitor did not publish its first memory sample");
    client.close().await;
}

#[tokio::test]
async fn paused_empty_cache_has_no_download_or_preview() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":subscription(),"enabled":false}]).to_string(),
    )
    .unwrap();
    let client = Client::open(dir.path()).await;
    let path = format!("/subscriptions/{ID}");
    let list = format!("{path}/snapshots");
    let download = format!("{path}/download");
    let catalog = client.get(&list).await;
    assert_eq!(catalog["format"], "ndjson.gz");
    assert_eq!(catalog["time_basis"], "received_ms");
    assert_eq!(catalog["snapshots"], json!([]));
    let response = client.call(Method::GET, &list, None, 200).await;
    let version = catalog["manifest_version"].as_str().unwrap();
    assert_eq!(version.len(), 32);
    let pinned = format!("{list}?limit=1&after_start_ms=0&manifest_version={version}");
    let pinned_download = format!("{download}?time_basis=source_ms&manifest_version={version}");
    assert_eq!(client.get(&pinned).await["manifest_version"], version);
    client.call(Method::GET, &pinned_download, None, 404).await;
    let query = format!("/coverage?id={ID}&manifest_version={version}");
    let report = client.get(&query).await;
    assert_eq!(report["manifest_version"], version);
    assert_eq!(report["live_ready"], false);
    assert_eq!(report["sealed_complete"], false);
    assert_eq!(
        report["receipt"]["missing_ranges"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(report.get("candles").is_none());
    let stale = u128::from_str_radix(version, 16).unwrap() ^ 1;
    client
        .call(
            Method::GET,
            &format!("/coverage?id={ID}&manifest_version={stale:032x}"),
            None,
            409,
        )
        .await;
    client
        .call(Method::GET, "/coverage?id=missing", None, 404)
        .await;
    for bad in [
        String::new(),
        format!("?id={ID}&from_ms=0"),
        format!("?id={ID}&other=1"),
    ] {
        client
            .call(Method::GET, &format!("/coverage{bad}"), None, 400)
            .await;
    }
    client
        .send(
            HttpRequest::get(format!("/api/v1{query}"))
                .body(Body::empty())
                .unwrap(),
            401,
        )
        .await;
    let continuity = client.get(&format!("{path}/continuity")).await;
    assert_eq!(continuity["manifest_version"], version);
    assert_eq!(continuity["complete"], false);
    assert_eq!(continuity["verified_ranges"], json!([]));
    assert_eq!(continuity["missing_ranges"].as_array().unwrap().len(), 1);
    for bad in [
        "",
        "12",
        "XYZ",
        "gggggggggggggggggggggggggggggggg",
        "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF",
    ] {
        for path in [&list, &download] {
            client
                .call(
                    Method::GET,
                    &format!("{path}?manifest_version={bad}"),
                    None,
                    400,
                )
                .await;
        }
    }
    let tag = &response.headers()[header::ETAG];
    for (suffix, expected) in [("", 304), ("?limit=1", 200), ("?time_basis=source_ms", 200)] {
        let request = HttpRequest::builder()
            .uri(format!("/api/v1{list}{suffix}"))
            .header(header::AUTHORIZATION, format!("Bearer {}", client.token))
            .header(header::IF_NONE_MATCH, tag)
            .body(Body::empty())
            .unwrap();
        let actual = client.send(request, expected).await;
        assert_eq!(actual.headers()[header::ETAG] == *tag, expected == 304);
    }
    for limit in [0, 10001] {
        client
            .call(Method::GET, &format!("{list}?limit={limit}"), None, 400)
            .await;
    }
    let current = now_ms() / 900_000 * 900_000;
    for (uri, status) in [
        (format!("{list}/{current}"), 404),
        (format!("{list}/{current}/preview"), 404),
        (download.clone(), 404),
        (format!("{download}?from_ms={current}"), 404),
        (format!("{list}?from_ms=2&to_ms=2"), 400),
        (format!("{list}?start=10"), 400),
        (format!("{list}/bad"), 400),
    ] {
        client.call(Method::GET, &uri, None, status).await;
    }
    client.call(Method::DELETE, "/cache", None, 204).await;
    let current = client.call(Method::GET, &list, None, 200).await;
    assert_ne!(current.headers()[header::ETAG], *tag);
    let request = HttpRequest::builder()
        .uri(format!("/api/v1{pinned}"))
        .header(header::AUTHORIZATION, format!("Bearer {}", client.token))
        .header(header::IF_NONE_MATCH, "*")
        .body(Body::empty())
        .unwrap();
    client.send(request, 409).await;
    client.call(Method::GET, &pinned_download, None, 409).await;

    client
        .call(Method::DELETE, &format!("{path}?forget=true"), None, 204)
        .await;
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    client.close().await;
}

#[tokio::test]
#[ignore = "Uses the public Binance catalog and individual Futures fills"]
async fn live_subscribe_pause_reload_reconfigure_resume_and_forget() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let pairs = client.get("/pairs?exchange=binance&market=spot").await;
    assert!(
        pairs["symbols"]
            .as_array()
            .unwrap()
            .contains(&json!("BTCUSDT"))
    );
    let mut config = subscription();
    config["symbol"] = json!("sol/usdt");
    client.subscribe(config.clone(), 204).await;
    client.wait_for_trades(0).await;
    client.subscribe(subscription(), 204).await;
    let status = client.get("/status?receive_histogram=true").await;
    assert!(status["samples"].as_u64().unwrap() > 0);
    assert!(status["receive_p999_ms"].is_number());
    for (measurement, key) in [
        (&status, "samples"),
        (&status["subscriptions"][0], "received"),
    ] {
        let bins = measurement["receive_histogram"]["bins"].as_array().unwrap();
        let total: u64 = bins.iter().map(|pair| pair[1].as_u64().unwrap()).sum();
        assert_eq!(total, measurement[key]);
        let mut count = 0;
        let rank = bins
            .iter()
            .find(|pair| {
                count += pair[1].as_u64().unwrap();
                count >= total - total / 1000
            })
            .unwrap();
        assert_eq!(rank[0], measurement["receive_p999_ms"]);
    }
    let streams = status["subscriptions"].as_array().unwrap();
    assert_eq!(streams.len(), 1);
    assert_eq!(streams[0]["id"], ID);
    assert_eq!(streams[0]["symbol"], "SOLUSDT");
    assert_eq!(streams[0]["state"], "live");
    let probe = client.get("/readiness").await;
    assert_eq!(probe["ready"], true);
    assert_eq!(probe["streams"][0]["id"], ID);
    assert_eq!(probe["streams"][0]["reason"], "fresh");

    let path = format!("/subscriptions/{ID}");
    let forget = format!("{path}?forget=true");
    config["interval_minutes"] = json!(30);
    client.subscribe(config.clone(), 409).await;
    client.call(Method::DELETE, &path, None, 204).await;
    client.close().await;

    let client = Client::open(dir.path()).await;
    let paused = &client.get("/subscriptions").await["subscriptions"][0];
    assert_eq!(paused["state"], "paused");
    assert_eq!(client.get("/readiness").await["streams"], json!([]));
    assert!(paused["cache_bytes"].as_u64().unwrap() > 0);
    client.subscribe(config.clone(), 409).await;
    client.call(Method::DELETE, &forget, None, 409).await;
    client
        .call(Method::DELETE, &format!("/cache/{ID}"), None, 204)
        .await;
    client.subscribe(config, 204).await;
    client.wait_for_trades(0).await;
    client.close().await;

    let client = Client::open(dir.path()).await;
    client.wait_for_trades(0).await;
    let resumed = &client.get("/status").await["subscriptions"][0];
    assert_eq!(resumed["interval_minutes"], 30);
    assert_eq!(resumed["state"], "live");
    assert!(resumed["received"].as_u64().unwrap() > 0);
    client.call(Method::DELETE, &path, None, 204).await;
    client.call(Method::DELETE, "/cache", None, 204).await;
    client.call(Method::DELETE, &forget, None, 204).await;
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    client.close().await;
}

#[tokio::test]
#[ignore = "Collects two real one-minute UTC windows of Binance USD-M trades"]
async fn live_snapshot_selection_preview_and_download() {
    use flate2::read::GzDecoder;
    use std::io::{BufRead, BufReader};

    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let mut config = subscription();
    config["interval_minutes"] = json!(1);
    client.subscribe(config, 204).await;
    let stream_dir = dir.path().join("streams").join(ID);
    let list = format!("/subscriptions/{ID}/snapshots");
    let download = format!("/subscriptions/{ID}/download");
    let deadline = Instant::now() + Duration::from_secs(185);
    let catalog = loop {
        let catalog = client.get(&list).await;
        if catalog["snapshots"].as_array().unwrap().len() >= 2 {
            break catalog;
        }
        assert!(
            Instant::now() < deadline,
            "Missing completed windows: {}",
            client.get("/status").await
        );
        sleep(Duration::from_secs(1)).await;
    };
    let first = catalog["snapshots"][0]["start_ms"].as_u64().unwrap();
    let second = catalog["snapshots"][1]["start_ms"].as_u64().unwrap();
    let end = catalog["snapshots"][1]["end_ms"].as_u64().unwrap();
    assert!(first < second && end <= now_ms());
    let query = format!("?from_ms={}&to_ms={second}", first + 1);
    let selected = client.get(&format!("{list}{query}")).await;
    assert_eq!(selected["snapshots"], json!([catalog["snapshots"][0]]));

    let a = fs::read(snapshot_path(&stream_dir, first)).unwrap();
    let b = fs::read(snapshot_path(&stream_dir, second)).unwrap();
    let version = selected["manifest_version"].as_str().unwrap();
    let pinned = format!("{download}{query}&manifest_version={version}");
    let response = client.call(Method::GET, &pinned, None, 200).await;
    assert_eq!(response.headers()["x-manifest-version"], version);
    assert_eq!(bytes(response).await.as_ref(), &a);
    let preview = client.get(&format!("{list}/{second}/preview")).await;
    let rows: Vec<Value> = BufReader::new(GzDecoder::new(&b[..]))
        .lines()
        .take(10)
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
        .collect();
    assert!(!rows.is_empty());
    assert_eq!(preview["trades"], json!(rows));
    for (uri, expected) in [
        (format!("{list}/{first}"), a.clone()),
        (format!("{download}{query}"), a.clone()),
        (format!("{download}?to_ms={end}"), [a, b].concat()),
    ] {
        let response = client.call(Method::GET, &uri, None, 200).await;
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/gzip");
        assert_eq!(bytes(response).await.as_ref(), expected);
    }
    client.close().await;
}

#[tokio::test]
#[ignore = "Uses a live Binance stream before and after cache deletion"]
async fn live_clear_fences_the_writer_and_restarts_the_source() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    client.subscribe(subscription(), 204).await;
    client.wait_for_trades(0).await;
    let before = client.get("/status").await["subscriptions"][0]["received"]
        .as_u64()
        .unwrap();
    client
        .call(Method::DELETE, &format!("/cache/{ID}"), None, 204)
        .await;
    client.wait_for_trades(before).await;
    client
        .call(Method::DELETE, &format!("/subscriptions/{ID}"), None, 204)
        .await;
    let status = client.get("/status").await;
    let stream = &status["subscriptions"][0];
    let archived: u64 = client
        .engine
        .snapshots(ID, 0, u64::MAX, TimeBasis::ReceivedMs, |s| s.rows)
        .await
        .unwrap()
        .2
        .into_iter()
        .sum();
    let retained = archived + stream["current_rows"].as_u64().unwrap();
    assert!(retained > 0);
    assert!(retained <= stream["received"].as_u64().unwrap() - before);
    client.close().await;
}

#[tokio::test]
async fn historical_downloads_are_protected_and_independent_of_subscriptions() {
    let dir = tempdir().unwrap();
    let mut client = Client::open(dir.path()).await;
    for path in ["sources", "archives", "download"] {
        let request = HttpRequest::get(format!("/api/v1/history/{path}"))
            .body(Body::empty())
            .unwrap();
        client.send(request, 401).await;
    }
    client.token = client.issue("/reader-token").await;
    let catalog = client.get("/history/sources").await;
    assert_eq!(catalog["max_days"], 31);
    let sources = catalog["sources"].as_array().unwrap();
    assert_eq!(sources.len(), 20);
    for exchange in client.engine.exchanges() {
        for market in ["spot", "futures"] {
            let venue = sources
                .iter()
                .find(|s| s["exchange"] == exchange && s["market"] == market)
                .unwrap();
            let options = venue["options"].as_array().unwrap();
            assert!(
                options
                    .iter()
                    .any(|o| o["feed"] == "trades" && o["source"] == "recent")
            );
            for option in options {
                let mut args = json!({"exchange":exchange,"market":market,"symbol":"SOLUSDT","feed":option["feed"],
                    "source":option["source"],"from_ms":1746403200000u64,"to_ms":1746403260000u64});
                if option["feed"] == "kline" {
                    let end = now_ms() / 60_000 * 60_000;
                    args["from_ms"] = json!(end - 60_000);
                    args["to_ms"] = json!(end);
                    assert_eq!(option["max_days"], 31);
                    assert!(
                        option["kline_intervals"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|t| t == "1m")
                    );
                }
                if exchange == "hyperliquid" {
                    args["symbol"] = json!(if market == "spot" {
                        "HYPEUSDC"
                    } else {
                        "BTCUSD"
                    });
                }
                let request: crate::exchange::archives::Request =
                    serde_json::from_value(args).unwrap();
                let plan = request.plan(crate::model::now_ms()).unwrap();
                assert_eq!(plan.schema_version, option["schema_version"]);
                assert_eq!(!plan.archives.is_empty(), option["source"] == "archive");
            }
        }
    }
    client.call(Method::GET,"/history/archives?source=recent&exchange=binance&market=spot&symbol=SOLUSDT&feed=trades&from_ms=1746403200000&to_ms=1746403260000",None,400).await;
    client
        .call(Method::HEAD, "/history/download", None, 405)
        .await;
    let path = "/history/download?exchange=binance&market=futures&symbol=SOLUSDT&feed=trades&from_ms=1746403200000&to_ms=1746403200000";
    client.call(Method::GET, path, None, 400).await;
    client
        .call(
            Method::GET,
            "/history/archives?url=https://example.com",
            None,
            400,
        )
        .await;
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    client.close().await;
}

#[tokio::test]
#[ignore = "Downloads a real Binance Vision daily ZIP and its published checksum"]
async fn live_historical_export_filters_execution_ms_and_leaves_cache_empty() {
    use std::io::Read;
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let query = "exchange=binance&market=spot&symbol=sol%2Fusdt&feed=agg_trades&from_ms=1746403200057&to_ms=1746403200324";
    let manifest = client.get(&format!("/history/archives?{query}")).await;
    assert_eq!(manifest["symbol"], "SOLUSDT");
    assert_eq!(manifest["archives"][0]["status"], "available");
    let result = client
        .call(
            Method::GET,
            &format!("/history/download?{query}"),
            None,
            200,
        )
        .await;
    assert_eq!(result.headers()[header::CONTENT_TYPE], "application/gzip");
    let body = bytes(result).await;
    let mut jsonl = String::new();
    flate2::read::GzDecoder::new(body.as_ref())
        .read_to_string(&mut jsonl)
        .unwrap();
    let trade: crate::model::Trade = serde_json::from_str(&jsonl).unwrap();
    assert_eq!(trade.id.number(), Some(532285866));
    assert_eq!(trade.trade_ms, 1746403200057);
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    assert_eq!(client.get("/status").await["samples"], 0);
    client.close().await;
}

#[tokio::test]
async fn kline_status_and_metrics_show_missing_closes_before_any_rows() {
    let dir = tempdir().unwrap();
    let mut candle = subscription();
    candle["feed"] = json!("kline");
    candle["kline_interval"] = json!("5m");
    candle["interval_minutes"] = json!(1440);
    let id = "binance-futures-SOLUSDT-kline-5m";
    let stream = dir.path().join("streams").join(id);
    fs::create_dir_all(&stream).unwrap();
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":candle,"enabled":false}]).to_string(),
    )
    .unwrap();
    // Only a durable start marker exists. Never manufacture a candle.
    let step = 300_000;
    let first = now_ms() / step * step - 3 * step;
    fs::write(
        stream.join(".kline-start"),
        json!([step, first]).to_string(),
    )
    .unwrap();
    let client = Client::open(dir.path()).await;
    let status = client.get("/status").await;
    let row = &status["subscriptions"][0];
    let coverage = &row["kline_coverage"];
    assert_eq!(row["current_rows"], 0);
    assert_eq!(row["snapshot_count"], 0);
    assert_eq!(coverage["from_open_ms"], first);
    assert!(coverage["last_finalized_open_ms"].is_null());
    assert!(coverage["overdue_intervals"].as_u64().unwrap() >= 2);
    let metrics = client.call(Method::GET, "/metrics", None, 200).await;
    let text = String::from_utf8(bytes(metrics).await.to_vec()).unwrap();
    assert!(
        text.lines()
            .any(|line| line.starts_with("tickache_stream_overdue_candles{")
                && line.rsplit_once(' ').unwrap().1.parse::<u64>().unwrap() >= 2)
    );
    client.close().await;
}

#[tokio::test]
async fn trade_start_authentication_limits_and_empty_windows() {
    let dir = tempdir().unwrap();
    let mut other = subscription();
    other["exchange"] = json!("bybit");
    let mut quote = subscription();
    quote["feed"] = json!("book_ticker");
    let mut candle = subscription();
    candle["feed"] = json!("kline");
    candle["kline_interval"] = json!("5m");
    candle["interval_minutes"] = json!(1440);
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([
            {"config":subscription(),"enabled":false},
            {"config":other,"enabled":false},
            {"config":quote,"enabled":false},
            {"config":candle,"enabled":false},
        ])
        .to_string(),
    )
    .unwrap();
    let mut client = Client::open(dir.path()).await;
    client.token = client.issue("/reader-token").await;
    let base = format!("/subscriptions/{ID}");
    let kline = "/subscriptions/binance-futures-SOLUSDT-kline-5m";
    let from = 1_700_000_100_000u64;
    for (id, feed) in [
        ("binance-futures-SOLUSDT-kline-5m", "kline"),
        ("binance-futures-SOLUSDT-book_ticker", "book_ticker"),
        ("bybit-futures-SOLUSDT-trades", "trades"),
    ] {
        let report = client
            .get(&format!(
                "/coverage?id={id}&from_ms={from}&to_ms={}",
                from + 300_000
            ))
            .await;
        assert_eq!(report["feed"], feed);
        assert_eq!(report["sealed_complete"], false);
        assert_eq!(report["receipt"]["sequential_ids"], false);
        if feed == "kline" {
            assert_eq!(report["candles"]["overdue"], 1);
            assert_eq!(report["candles"]["retry_candidates"], json!([]));
        }
    }
    for (path, status) in [
        ("open", 204),
        ("coverage", 400),
        ("bootstrap", 400),
        ("replay?after_id=1", 400),
    ] {
        client
            .call(Method::GET, &format!("{kline}/{path}"), None, status)
            .await;
    }
    for path in ["open", "coverage", "bootstrap", "replay?after_id=1"] {
        client
            .send(
                HttpRequest::get(format!("/api/v1{base}/{path}"))
                    .body(Body::empty())
                    .unwrap(),
                401,
            )
            .await;
        client
            .call(
                Method::GET,
                &format!("/subscriptions/unknown/{path}"),
                None,
                404,
            )
            .await;
        client
            .call(
                Method::GET,
                &format!("/subscriptions/binance-futures-SOLUSDT-book_ticker/{path}"),
                None,
                400,
            )
            .await;
    }
    for path in ["open", "replay", "replay/stream", "live"] {
        let response = client
            .call(Method::HEAD, &format!("{base}/{path}"), None, 405)
            .await;
        assert_eq!(response.headers()[header::ALLOW], "GET");
    }
    // Reject before subscription lookup or any live-reader side effect.
    client
        .call(Method::HEAD, "/subscriptions/unknown/live", None, 405)
        .await;
    client
        .send(
            HttpRequest::head(format!("/api/v1{base}/live"))
                .body(Body::empty())
                .unwrap(),
            401,
        )
        .await;
    for query in [
        "",
        "?after_id=-1",
        "?after_id=1&limit=0",
        "?after_id=1&limit=4001",
        "?after_id=1&until=2",
    ] {
        client
            .call(Method::GET, &format!("{base}/replay{query}"), None, 400)
            .await;
    }
    client
        .call(
            Method::GET,
            "/subscriptions/bybit-futures-SOLUSDT-trades/replay?after_id=1",
            None,
            400,
        )
        .await;
    client
        .call(Method::GET, &format!("{base}/open"), None, 204)
        .await;
    client
        .call(Method::GET, &format!("{base}/replay?after_id=1"), None, 409)
        .await;
    let plan = client.get(&format!("{base}/bootstrap")).await;
    assert_eq!(plan["coverage"]["snapshot_count"], 0);
    assert_eq!(plan["live_path"], format!("{base}/live"));
    assert_eq!(
        plan["coverage"]["missing_ranges"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        client.get(&format!("{base}/coverage")).await["snapshot_count"],
        0
    );
    client.close().await;
}

#[tokio::test]
async fn paused_intent_and_subscription_preconditions_are_checked_before_discovery() {
    let root = tempdir().unwrap();
    let policy = json!({"priority":"high","max_bytes":1048576,"auto_trim":true});
    fs::write(
        root.path().join("subscriptions.json"),
        json!([{
           "config":subscription(), "enabled":false, "cache_policy":policy
        }])
        .to_string(),
    )
    .unwrap();
    let client = Client::open(root.path()).await;
    let status = client.get("/status").await;
    assert_eq!(status["cache_policy_supported"], true);
    assert!(status["server_ms"].as_u64().unwrap() > 0);
    let stream = &status["subscriptions"][0];
    assert_eq!(stream["cache_policy"], policy);
    assert_eq!(stream["config_version"].as_str().unwrap().len(), 64);
    assert!(stream["storage"]["budget_pressure"].is_null());
    for (name, value, code) in [
        (header::IF_MATCH, format!("\"{:064}\"", 0), 412),
        (header::IF_NONE_MATCH, "*".into(), 412),
        (header::IF_MATCH, "*".into(), 400),
    ] {
        let request = HttpRequest::post("/api/v1/subscriptions")
            .header(header::AUTHORIZATION, format!("Bearer {}", client.token))
            .header(header::CONTENT_TYPE, "application/json")
            .header(name, value)
            .body(Body::from(subscription().to_string()))
            .unwrap();
        client.send(request, code).await;
    }
    let mut invalid = subscription();
    invalid["cache_policy"] = json!({"auto_trim":true});
    client.subscribe(invalid, 400).await;
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"][0]["config_version"],
        stream["config_version"]
    );
    client.close().await;
}

#[tokio::test]
async fn receive_histograms_are_opt_in_and_bind_to_one_instance() {
    let root = tempdir().unwrap();
    fs::write(
        root.path().join("subscriptions.json"),
        json!([{"config":subscription(),"enabled":false}]).to_string(),
    )
    .unwrap();
    let client = Client::open(root.path()).await;
    for path in [
        "/status",
        "/status?receive_histogram=false",
        "/subscriptions",
    ] {
        let ordinary = client.get(path).await;
        assert!(ordinary.get("receive_histogram").is_none());
        assert!(
            ordinary["subscriptions"][0]
                .get("receive_histogram")
                .is_none()
        );
    }
    client
        .call(Method::GET, "/status?receive_histogram=invalid", None, 400)
        .await;
    let path = "/status?receive_histogram=true";
    let previous = client.get(path).await;
    let stream = &previous["subscriptions"][0]["receive_histogram"];
    assert_eq!(
        previous["receive_histogram"]["epoch"],
        previous["instance_id"]
    );
    assert_eq!(previous["receive_histogram"]["bins"], json!([]));
    assert_eq!(stream["epoch"].as_str().unwrap().len(), 32);
    assert_eq!(stream["bins"], json!([]));
    assert_eq!(
        client.get(path).await["subscriptions"][0]["receive_histogram"],
        *stream
    );
    client.close().await;
    let reopened = Client::open(root.path()).await;
    let next = reopened.get(path).await;
    assert_ne!(
        next["subscriptions"][0]["receive_histogram"]["epoch"],
        stream["epoch"]
    );
    assert_ne!(next["receive_histogram"]["epoch"], previous["instance_id"]);
    reopened.close().await;
}

#[tokio::test]
async fn conditional_deletion_rejects_a_stale_stream_and_cache_generation() {
    let root = tempdir().unwrap();
    fs::write(
        root.path().join("subscriptions.json"),
        json!([{"config":subscription(),"enabled":false}]).to_string(),
    )
    .unwrap();
    let client = Client::open(root.path()).await;
    let original = client.get("/status").await;
    let tag = &original["subscriptions"][0]["mutation_version"];
    assert_eq!(tag.as_str().unwrap().len(), 64);
    let delete = |path: String, version: &Value| {
        HttpRequest::delete(format!("/api/v1{path}"))
            .header(header::AUTHORIZATION, format!("Bearer {}", client.token))
            .header(header::IF_MATCH, version.to_string())
            .body(Body::empty())
            .unwrap()
    };
    let instance = original["instance_id"].as_str().unwrap();
    let key = format!("{instance}-{:032x}", 1);
    let path = format!("/cache/{ID}?clear_id={key}");
    client
        .send(delete(format!("/cache/{ID}?clear_id=bad"), tag), 400)
        .await;
    client.call(Method::DELETE, &path, None, 400).await;
    client.send(delete(path.clone(), tag), 204).await;
    let report = client.get("/status").await;
    assert_eq!(
        report["cache_clears"],
        json!([{"clear_id":key,"stream_id":ID,"state":"completed"}])
    );
    client.send(delete(path, tag), 204).await;
    assert_eq!(
        client.get("/status").await["cache_version"],
        report["cache_version"]
    );
    client
        .send(delete(format!("/cache?clear_id={key}"), tag), 409)
        .await;
    let restarted = format!(
        "/cache?clear_id={:032x}-{:032x}",
        !u128::from_str_radix(instance, 16).unwrap(),
        2
    );
    client.send(delete(restarted, tag), 409).await;
    for path in [
        format!("/cache/{ID}"),
        format!("/subscriptions/{ID}"),
        format!("/subscriptions/{ID}?forget=true"),
    ] {
        client.send(delete(path, tag), 412).await;
    }
    client
        .send(
            delete(
                format!("/cache?clear_id={instance}-{:032x}", 2),
                &original["cache_version"],
            ),
            412,
        )
        .await;
    let updated = client.get("/status").await;
    assert_eq!(updated["cache_clears"][1]["state"], "failed");
    assert_eq!(updated["cache_clears"][1]["error_status"], 412);
    assert!(updated["cache_clears"][1]["stream_id"].is_null());
    assert_ne!(updated["cache_version"], original["cache_version"]);
    assert_eq!(
        updated["subscriptions"][0]["config_version"],
        original["subscriptions"][0]["config_version"]
    );
    client
        .send(delete("/cache".into(), &updated["cache_version"]), 204)
        .await;
    client.close().await;
}
