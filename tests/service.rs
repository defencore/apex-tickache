//! Black-box checks against a private, temporary service and data directory.
#[path = "service/candles.rs"]
mod candles;
#[path = "service/depth.rs"]
mod depth;

use anyhow::{Result, bail, ensure};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs,
    net::TcpListener,
    process::{Child, Command},
    time::Duration,
};
use tokio::time::{Instant, sleep};

struct Service {
    process: Child,
    command: Command,
    address: String,
    dir: tempfile::TempDir,
    client: Client,
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Service {
    async fn start() -> Result<Self> {
        Self::start_with_origin("").await
    }
    async fn start_with_origin(origin: &str) -> Result<Self> {
        Self::start_with_limits(origin, 0, 0).await
    }
    async fn start_with_limits(origin: &str, max_cache: u64, min_free: u64) -> Result<Self> {
        Self::configured(origin, max_cache, min_free, &[]).await
    }
    async fn configured(
        origin: &str,
        max_cache: u64,
        min_free: u64,
        settings: &[(&str, &str)],
    ) -> Result<Self> {
        // Serialise the short reservation-to-bind handoff between private
        // recorders. Public API requests from other tests still run in parallel.
        static START: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _start = START.lock().await;
        let dir = tempfile::tempdir()?;
        let addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_apex-tickache"));
        command
            .env("TICKACHE_DATA_DIR", dir.path())
            .env("TICKACHE_BIND", addr.to_string())
            .stderr(fs::File::create(dir.path().join("startup.err"))?)
            .env_remove("NOTIFY_SOCKET")
            .env("TICKACHE_ORIGINS", origin)
            .env("TICKACHE_MAX_CACHE_BYTES", max_cache.to_string())
            .env("TICKACHE_MIN_FREE_BYTES", min_free.to_string())
            .envs(settings.iter().copied());
        let mut s = Self {
            process: command.spawn()?,
            command,
            address: format!("http://{addr}"),
            dir,
            client: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(15))
                .build()?,
        };
        s.ready().await?;
        Ok(s)
    }
    async fn ready(&mut self) -> Result<()> {
        let mut retries = 0;
        for _ in 0..100 {
            if let Some(exit) = self.process.try_wait()? {
                let error = fs::read_to_string(self.dir.path().join("startup.err"))?;
                // Another outbound connection may take an ephemeral port
                // between dropping the reservation and spawning the child.
                if retries < 3
                    && !self.dir.path().join("token").exists()
                    && error.contains("Cannot bind API listener")
                    && error.contains("Address already in use")
                {
                    retries += 1;
                    let addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
                    self.address = format!("http://{addr}");
                    self.process = self
                        .command
                        .env("TICKACHE_BIND", addr.to_string())
                        .stderr(fs::File::create(self.dir.path().join("startup.err"))?)
                        .spawn()?;
                    continue;
                }
                bail!("Service exited: {exit}. {error}");
            }
            if self.dir.path().join("token").exists()
                && self
                    .client
                    .get(format!("{}/healthz", self.address))
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success())
            {
                return Ok(());
            }
            sleep(Duration::from_millis(50)).await;
        }
        bail!("Service never became healthy")
    }
    fn token(&self) -> String {
        fs::read_to_string(self.dir.path().join("token"))
            .unwrap()
            .trim()
            .to_owned()
    }
    fn post(&self, path: &str) -> reqwest::RequestBuilder {
        self.client
            .post(format!("{}/api/v1/{path}", self.address))
            .bearer_auth(self.token())
    }
    async fn get(&self, path: &str) -> Result<Value> {
        Ok(self
            .client
            .get(format!("{}/api/v1/{path}", self.address))
            .bearer_auth(self.token())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
    async fn restart(&mut self) -> Result<()> {
        assert_eq!(
            self.post("service/restart").send().await?.status(),
            StatusCode::ACCEPTED
        );
        sleep(Duration::from_millis(300)).await;
        self.ready().await
    }
    async fn stop(&mut self) -> Result<()> {
        assert_eq!(
            self.post("service/stop").send().await?.status(),
            StatusCode::ACCEPTED
        );
        for _ in 0..100 {
            if let Some(exit) = self.process.try_wait()? {
                ensure!(exit.success(), "Failed shutdown: {exit}");
                return Ok(());
            }
            sleep(Duration::from_millis(50)).await;
        }
        bail!("Stop request timed out")
    }
}

#[tokio::test]
async fn pages_origin_reaches_local_api_with_deployment_settings() -> Result<()> {
    let origin = include_str!("../deploy/apex-tickache.service")
        .lines()
        .find_map(|line| line.strip_prefix("Environment=TICKACHE_ORIGINS="))
        .expect("Missing dashboard origin in the systemd unit");
    assert_eq!(
        origin,
        format!("https://{}", include_str!("../web/CNAME").trim())
    );
    let mut service = Service::start_with_origin(origin).await?;
    let url = format!("{}/api/v1/status", service.address);
    let response = service
        .client
        .request(reqwest::Method::OPTIONS, &url)
        .header("origin", origin)
        .header("access-control-request-method", "GET")
        .header("access-control-request-headers", "authorization")
        .header("access-control-request-private-network", "true")
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(response.headers()["access-control-allow-origin"], origin);
    assert_eq!(
        response.headers()["access-control-allow-private-network"],
        "true"
    );
    let response = service
        .client
        .get(&url)
        .header("origin", origin)
        .bearer_auth(service.token())
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(response.headers()["access-control-allow-origin"], origin);
    assert_eq!(response.json::<Value>().await?["subscriptions"], json!([]));
    service.stop().await
}

#[tokio::test]
async fn readiness_requires_authorization_and_is_separate_from_liveness() -> Result<()> {
    let mut service = Service::start_with_limits("", 0, u64::MAX).await?;
    let probe = format!("{}/api/v1/readiness", service.address);
    let get = || service.client.get(&probe);
    assert_eq!(get().send().await?.status(), StatusCode::UNAUTHORIZED);
    let reader = service
        .post("reader-token")
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let response = get()
        .bearer_auth(reader["token"].as_str().unwrap())
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.json::<Value>().await?,
        json!({"ready":false, "streams":[]})
    );
    service
        .client
        .get(format!("{}/healthz", service.address))
        .send()
        .await?
        .error_for_status()?;
    service.stop().await
}

#[tokio::test]
async fn local_server_restarts_and_stops() -> Result<()> {
    let mut s = Service::start().await?;
    let page = s.client.get(&s.address).send().await?.text().await?;
    assert!(page.contains("APEX"));
    let status = s.get("status").await?;
    assert_eq!(status["subscriptions"], json!([]));
    assert_eq!(
        status["storage_pressure"],
        json!({"max_cache_bytes":0,"min_free_bytes":0,"suspended":false,"reason":null})
    );
    let before = s.token();
    s.restart().await?;
    assert_eq!(before, s.token());
    assert_eq!(s.get("status").await?["samples"], 0);
    s.stop().await
}

#[tokio::test]
async fn disk_reserve_blocks_capture_before_exchange_discovery() -> Result<()> {
    let mut s = Service::start_with_limits("", 0, u64::MAX).await?;
    let status = s.get("status").await?;
    let pressure = &status["storage_pressure"];
    assert_eq!(pressure["min_free_bytes"], u64::MAX);
    assert_eq!(pressure["suspended"], true);
    assert!(matches!(
        pressure["reason"].as_str(),
        Some("disk_reserve" | "disk_unavailable")
    ));
    let response = s
        .post("subscriptions")
        .json(&json!({
            "exchange":"binance","symbol":"SOLUSDT","feed":"trades","market":"futures",
            "interval_minutes":15,"retention_hours":48
        }))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(s.get("subscriptions").await?["subscriptions"], json!([]));
    s.stop().await
}

fn has_live_samples(stream: &Value) -> bool {
    stream["state"] == "live"
        && stream["received"].as_u64().is_some_and(|n| n > 0)
        && stream["quality"]["samples"].as_u64().is_some_and(|n| n > 0)
}

// Every timestamp in a production record must be an integer Unix
// millisecond, including nested funding times, and never a native ID.
fn verify_time_units(row: &Value) {
    for (name, value) in row.as_object().unwrap() {
        if name.ends_with("_ms") && !value.is_null() {
            let epoch = value.as_u64().unwrap();
            assert!(
                (1_230_768_000_000..4_102_444_800_000).contains(&epoch),
                "{name}={epoch}"
            );
        }
    }
}

fn latency_ms(value: &Value) -> f64 {
    let ms = value.as_f64().unwrap();
    assert!(ms.is_finite() && ms >= 0.0);
    assert!((ms * 1000.0 - (ms * 1000.0).round()).abs() < 1e-6);
    ms
}

fn verify_recovery(data: &Value, enabled: bool) {
    if let Some(checks) = data.get("pending_checks") {
        assert!(enabled && checks.as_u64().is_some_and(|count| count > 0));
    }
    if let Some(result) = data.get("reconciliation") {
        assert!(enabled);
        assert!(matches!(
            result.as_str(),
            Some("verified" | "recovered" | "partial" | "unrecoverable")
        ));
    }
}

fn verify_quality(stream: &Value) {
    let report = &stream["quality"];
    let polling = stream["exchange"] == "binance"
        && stream["market"] == "futures"
        && stream["feed"] == "trades";
    let has_event = match stream["exchange"].as_str().unwrap() {
        "binance" => !polling,
        "bingx" => stream["market"] == "spot",
        "bitget" | "bybit" | "gate" | "htx" | "mexc" => true,
        _ => false,
    };
    let samples = report["samples"].as_u64().unwrap();
    assert!((1..=2048).contains(&samples));
    assert_eq!(report["capacity"], 2048);
    assert_eq!(report["window_ms"], 60_000);
    let age_limit = if polling { 2000 } else { 500 };
    let limits = &report["thresholds"];
    assert_eq!(limits["trade_age_p95_ms"], age_limit);
    assert_eq!(limits["local_queue_p999_ms"].as_f64(), Some(2.0));
    assert_eq!(limits["idle_ms"], 30_000);
    assert_eq!(limits["min_samples"], 20);

    // The timestamps within this report refer to the same fill. The feed
    // may advance while the service collects the outer stream counters.
    let received = report["last_received_ms"].as_i64().unwrap();
    let trade = report["last_trade_ms"].as_i64().unwrap();
    assert!(received > 0 && trade > 0);
    assert_eq!(report["trade_age_ms"]["latest"], received - trade);
    latency_ms(&report["local_queue_ms"]["latest"]);
    latency_ms(&stream["receive_p999_ms"]);
    if has_event {
        let event = report["last_event_ms"].as_i64().unwrap();
        assert!(event > 0);
        assert_eq!(report["exchange_processing_ms"]["latest"], event - trade);
        assert_eq!(report["delivery_ms"]["latest"], received - event);
    } else {
        assert_eq!(report.get("last_event_ms"), Some(&Value::Null));
    }
    for key in [
        "trade_age_ms",
        "local_queue_ms",
        "exchange_processing_ms",
        "delivery_ms",
    ] {
        let summary = &report[key];
        if !has_event && matches!(key, "exchange_processing_ms" | "delivery_ms") {
            assert_eq!(summary["samples"], 0);
            for field in ["latest", "p50", "p95", "p99", "p999"] {
                assert_eq!(summary.get(field), Some(&Value::Null));
            }
        } else {
            assert_eq!(summary["samples"], samples);
            let quantiles = ["p50", "p95", "p99", "p999"].map(|p| {
                if key == "local_queue_ms" {
                    latency_ms(&summary[p])
                } else {
                    summary[p].as_i64().unwrap() as f64
                }
            });
            assert!(quantiles.is_sorted(), "{key}: {summary}");
        }
    }
    let since = report["since_update_ms"].as_i64().unwrap();
    let server = report["server_ms"].as_i64().unwrap();
    assert_eq!(since, server - received);
    assert_eq!(report["since_trade_ms"], server - trade);
    let skew = report["clock_skew"].as_bool().unwrap();
    if report["negative_deltas"].as_u64().unwrap() > 0 || since < 0 {
        assert!(skew);
    }
    let expected = if skew {
        "clock_skew"
    } else if since >= 30_000 {
        "idle"
    } else if samples < 20 {
        "insufficient"
    } else if report["trade_age_ms"]["p95"].as_i64().unwrap() > age_limit
        || report["local_queue_ms"]["p999"].as_f64().unwrap() >= 2.0
    {
        "slow"
    } else {
        "healthy"
    };
    assert_eq!(report["assessment"], expected, "{report}");
    assert!(report["reason"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(stream["recovered"].is_u64());
    let mode = match (stream["exchange"].as_str(), stream["feed"].as_str()) {
        (Some("binance"), _) => "sequential",
        (Some("bitget" | "gate" | "okx"), Some("trades")) => "paged",
        (Some("bybit" | "htx" | "hyperliquid" | "kucoin"), Some("trades")) => "recent",
        (Some("mexc"), Some("trades")) if stream["market"] == "futures" => "recent",
        _ => "none",
    };
    assert_eq!(stream["recovery_mode"], mode);
    verify_recovery(stream, matches!(mode, "paged" | "recent"));
    if mode == "none" {
        assert_eq!(stream["recovered"], 0);
    }
    let recovery = &stream["recovery"];
    assert!(matches!(
        recovery["state"].as_str(),
        Some("idle" | "pending" | "fetching" | "retrying" | "unavailable")
    ));
    assert!(matches!(
        recovery.get("last_error"),
        Some(Value::Null | Value::String(_))
    ));
}

#[tokio::test]
#[ignore = "Uses public Binance network access. Run explicitly on the target VPS."]
async fn live_binance() -> Result<()> {
    let mut s = Service::start().await?;
    let mut issues = vec![];
    let feeds = [
        ("spot", "trades"),
        ("futures", "trades"),
        ("futures", "agg_trades"),
    ];
    for (market, feed) in feeds {
        let response = s
            .post("subscriptions")
            .json(&json!({
                "exchange":"binance","symbol":"sol-usdt","feed":feed,"market":market,
                "retention_hours":48,"interval_minutes":15
            }))
            .send()
            .await?;
        if !response.status().is_success() {
            issues.push(format!("{market} {feed}: {}", response.text().await?));
        }
    }
    let deadline = Instant::now() + Duration::from_secs(35);
    loop {
        let status = s.get("status").await?;
        let subs = status["subscriptions"].as_array().unwrap();
        ensure!(
            subs.len() + issues.len() == feeds.len(),
            "Missing Binance subscriptions: {status}"
        );
        if subs.iter().all(has_live_samples) || Instant::now() >= deadline {
            println!("{status}");
            for sub in subs {
                if has_live_samples(sub) {
                    verify_quality(sub);
                } else {
                    issues.push(format!(
                        "No live samples from {} ({})",
                        sub["id"], sub["last_error"]
                    ));
                }
            }
            break;
        }
        sleep(Duration::from_secs(1)).await;
    }
    s.stop().await?;
    ensure!(issues.is_empty(), "{}", issues.join("\n"));
    Ok(())
}

#[tokio::test]
#[ignore = "Streams Binance Futures aggregate trades from a private recorder before UTC close"]
async fn live_record_replay_and_clear() -> Result<()> {
    let mut s = Service::start().await?;
    let id = "binance-futures-SOLUSDT-agg_trades";
    s.post("subscriptions")
        .json(&json!({
            "exchange":"binance","symbol":"SOLUSDT","feed":"agg_trades",
            "market":"futures","interval_minutes":15,"retention_hours":48
        }))
        .send()
        .await?
        .error_for_status()?;
    let url = format!("{}/api/v1/subscriptions/{id}/live", s.address);
    let live = || s.client.get(&url).bearer_auth(s.token());
    assert_eq!(
        s.client.get(&url).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    for query in [("limit", "0"), ("limit", "1001"), ("after", "invalid")] {
        assert_eq!(
            live().query(&[query]).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
    }

    // Read two complete lines of market data from an open-ended HTTP body.
    // A TCP chunk can split a JSON record or carry several events.
    let mut response = live()
        .timeout(Duration::from_secs(45))
        .send()
        .await?
        .error_for_status()?;
    assert!(
        response.headers()["content-type"]
            .to_str()?
            .starts_with("application/x-ndjson")
    );
    let mut pending = Vec::new();
    let mut ready = false;
    let mut records = Vec::new();
    while records.len() < 2 {
        let Some(chunk) = response.chunk().await? else {
            bail!("Live stream closed before two records arrived");
        };
        pending.extend_from_slice(&chunk);
        while let Some(end) = pending.iter().position(|&byte| byte == b'\n') {
            let event: Value = serde_json::from_slice(&pending[..end])?;
            pending.drain(..=end);
            if !ready {
                assert_eq!(event["type"], "ready");
                assert_eq!(event["id"], id);
                assert_eq!(event["schema_version"], 1);
                assert!(event["cursor"].is_string());
                ready = true;
            } else if event["type"] == "record" {
                let row = &event["data"];
                verify_time_units(row);
                let received = row["received_ms"].as_u64().unwrap();
                assert_eq!(event["window_start_ms"], received / 900_000 * 900_000);
                assert!(row["price"].is_string() && row["quantity"].is_string());
                assert_ne!(row["recovered"], true);
                records.push(event);
                if records.len() == 2 {
                    break;
                }
            } else {
                assert!(matches!(
                    event["type"].as_str(),
                    Some("heartbeat" | "interrupted" | "snapshot")
                ));
            }
        }
    }
    drop(response);
    let cursor = records[0]["cursor"].as_str().unwrap();
    assert_ne!(records[1]["cursor"], cursor);
    let resume = || live().query(&[("after", cursor), ("limit", "1")]);
    let body = resume().send().await?.error_for_status()?.text().await?;
    assert!(body.ends_with('\n'));
    let events = body
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(events[0]["type"], "ready");
    assert_eq!(events[0]["cursor"], cursor);
    let replayed: Vec<_> = events.iter().filter(|e| e["type"] == "record").collect();
    assert_eq!(replayed, [&records[1]]);
    s.client
        .delete(format!("{}/api/v1/cache/{id}", s.address))
        .bearer_auth(s.token())
        .send()
        .await?
        .error_for_status()?;
    let conflict = resume().send().await?;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    let body: Value = conflict.json().await?;
    let recovery = &body["recovery"];
    for path in ["live", "replay", "open", "bootstrap", "snapshots"] {
        assert_eq!(
            recovery[format!("{path}_path")],
            format!("/subscriptions/{id}/{path}")
        );
    }
    let fresh = live()
        .query(&[("delivery", "admitted"), ("after", cursor)])
        .send()
        .await?;
    assert_eq!(fresh.status(), StatusCode::CONFLICT);
    let guidance: Value = fresh.json().await?;
    assert_eq!(
        guidance["recovery"]["live_path"],
        format!("/subscriptions/{id}/live?delivery=admitted")
    );
    s.stop().await
}

#[tokio::test]
#[ignore = "Kills a private Binance Futures recorder after sync, then checks real rows at UTC close"]
async fn live_packed_journal_crash_recovery() -> Result<()> {
    check_journal_crash("zstd", b"ATJ2").await
}

#[tokio::test]
#[ignore = "Restarts an interrupted single-pass gzip recording and checks the published rows"]
async fn live_indexed_gzip_crash_recovery() -> Result<()> {
    check_journal_crash("gzip", b"ATJ3").await
}

async fn check_journal_crash(codec: &str, magic: &[u8]) -> Result<()> {
    use std::io::Read;
    let mut s = Service::configured(
        "",
        0,
        0,
        &[
            ("TICKACHE_JOURNAL_CODEC", codec),
            ("TICKACHE_WRITER_THREADS", "2"),
            ("TICKACHE_JOURNAL_SYNC_MS", "1000"),
            ("TICKACHE_COMPACT_SNAPSHOTS", "1"),
        ],
    )
    .await?;
    let id = "binance-futures-SOLUSDT-agg_trades";
    let base = format!("{}/api/v1/subscriptions/{id}", s.address);
    let dir = s.dir.path().join("streams").join(id);
    let journal = dir.join("current/trades.atj");
    let issued: Value = s
        .post("reader-token")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let reader = issued["token"].as_str().unwrap();
    s.post("subscriptions")
        .json(&json!({
            "exchange":"binance","symbol":"SOLUSDT","feed":"agg_trades",
            "market":"futures","interval_minutes":1,"retention_hours":1
        }))
        .send()
        .await?
        .error_for_status()?;

    // Wait for a sync covering bytes appended *after* the live event was
    // received. If the minute is nearly over, capture the following window.
    let deadline = Instant::now() + Duration::from_secs(90);
    let (start, captured) = 'capture: loop {
        ensure!(
            Instant::now() < deadline,
            "No synced trade before UTC close"
        );
        let body = s
            .client
            .get(format!("{base}/live?limit=1"))
            .bearer_auth(reader)
            .timeout(Duration::from_secs(40))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        let row: Value = serde_json::from_str(body.lines().last().unwrap())?;
        ensure!(
            row["type"] == "record",
            "Live feed ended before the first record"
        );
        let start = row["window_start_ms"].as_u64().unwrap();
        let observed = match fs::metadata(&journal) {
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        loop {
            ensure!(
                Instant::now() < deadline,
                "Timed out waiting for a durable journal block"
            );
            let status = s.get("status").await?;
            let sub = &status["subscriptions"][0];
            let now = sub["quality"]["server_ms"].as_u64().unwrap();
            if now >= start + 55_000 {
                sleep(Duration::from_millis((start + 60_100).saturating_sub(now))).await;
                continue 'capture;
            }
            let storage = &sub["storage"];
            if storage["journal_synced_bytes"].as_u64().unwrap() > observed {
                assert_eq!(storage["journal_format"], codec);
                assert_eq!(storage["journal_sync_ms"], 1000);
                assert_eq!(storage["compact_snapshots"], true);
                break 'capture (start, row["data"].clone());
            }
            sleep(Duration::from_millis(200)).await;
        }
    };
    // This child alone owns the temp directory and an ephemeral listener.
    s.process.kill()?;
    let exit = s.process.wait()?;
    assert!(!exit.success());
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&exit),
        Some(9)
    );
    assert!(fs::read(journal)?.starts_with(magic));
    s.process = s.command.spawn()?;
    s.ready().await?;
    let denied = s
        .client
        .post(format!("{}/api/v1/reader-token", s.address))
        .bearer_auth(reader)
        .send()
        .await?;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    // If reconnect caused a gap, the repaired window remains mutable. Also
    // verify a subsequent packed window and check the index stays off the wire.
    let deadline = Instant::now() + Duration::from_secs(155);
    let mut restored = false;
    let mut packed = false;
    while !restored || !packed {
        ensure!(
            Instant::now() < deadline,
            "Missing restored or compact window"
        );
        let catalog: Value = s
            .client
            .get(format!("{base}/snapshots?from_ms={start}"))
            .bearer_auth(reader)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        for window in catalog["snapshots"].as_array().unwrap() {
            let key = window["start_ms"].as_u64().unwrap();
            let container = dir.join(key.to_string()).join("snapshot.atc");
            if (key != start || restored) && !container.is_file() {
                continue;
            }
            let tag = format!("\"{}\"", window["sha256"].as_str().unwrap());
            let response = s
                .client
                .get(format!("{base}/snapshots/{key}"))
                .bearer_auth(reader)
                .header("if-match", &tag)
                .send()
                .await?;
            if matches!(
                response.status(),
                StatusCode::PRECONDITION_FAILED | StatusCode::GONE
            ) {
                continue;
            }
            let response = response.error_for_status()?;
            assert_eq!(response.headers()["etag"], tag);
            let bytes = response.bytes().await?;
            assert_eq!(window["sha256"], format!("{:x}", Sha256::digest(&bytes)));
            assert_eq!(window["bytes"], bytes.len() as u64);
            if container.is_file() {
                let disk = fs::read(container)?;
                assert!(disk.starts_with(&bytes) && disk.len() > bytes.len());
                packed = true;
            }
            if key == start {
                assert_eq!(window["partial"], true);
                let mut rows = String::new();
                flate2::read::GzDecoder::new(&bytes[..]).read_to_string(&mut rows)?;
                let decoded: Vec<Value> = rows
                    .lines()
                    .map(serde_json::from_str)
                    .collect::<Result<_, _>>()?;
                assert_eq!(decoded.iter().filter(|r| **r == captured).count(), 1);
                restored = true;
            }
        }
        if !restored || !packed {
            sleep(Duration::from_secs(1)).await;
        }
    }
    s.stop().await
}

#[tokio::test]
#[ignore = "Checks suspension, restart and automatic resume on a private live Binance recorder"]
async fn live_storage_limit() -> Result<()> {
    // Even one real record crosses this threshold. No other recorder shares
    // the test's temporary directory or listener.
    let mut s = Service::start_with_limits("", 1, 0).await?;
    let id = "binance-futures-SOLUSDT-agg_trades";
    s.post("subscriptions")
        .json(&json!({
            "exchange":"binance","symbol":"SOLUSDT","feed":"agg_trades",
            "market":"futures","interval_minutes":15,"retention_hours":48
        }))
        .send()
        .await?
        .error_for_status()?;
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        let status = s.get("status").await?;
        if status["storage_pressure"]["suspended"] == true {
            let sub = &status["subscriptions"][0];
            assert_eq!(status["storage_pressure"]["reason"], "cache_limit");
            assert_eq!(sub["state"], "suspended");
            assert_eq!(sub["quality"]["assessment"], "suspended");
            assert!(sub["storage"]["journal_bytes"].as_u64().unwrap() > 0);
            break;
        }
        ensure!(Instant::now() < deadline, "Capture did not suspend");
        sleep(Duration::from_millis(250)).await;
    }
    s.restart().await?;
    let status = s.get("status").await?;
    let sub = &status["subscriptions"][0];
    assert_eq!(sub["state"], "suspended");
    assert_eq!(sub["received"], 0);
    assert!(sub["cache_bytes"].as_u64().unwrap() > 0);
    assert_eq!(sub["storage"]["journal_bytes"], 0);
    s.client
        .delete(format!("{}/api/v1/cache/{id}", s.address))
        .bearer_auth(s.token())
        .send()
        .await?
        .error_for_status()?;
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        let status = s.get("status").await?;
        if status["subscriptions"][0]["received"].as_u64().unwrap() > 0 {
            break;
        }
        ensure!(Instant::now() < deadline, "Capture did not resume");
        sleep(Duration::from_millis(250)).await;
    }
    s.stop().await
}

#[tokio::test]
#[ignore = "Records public Binance Futures trades in two isolated local caches"]
async fn live_stream_budget_and_conditional_resume() -> Result<()> {
    let mut service = Service::start_with_limits("", 0, 0).await?;
    let mut config = json!({"exchange":"binance","market":"futures","symbol":"SOLUSDT",
        "feed":"agg_trades","interval_minutes":1,"retention_hours":48});
    let policy = json!({"max_bytes":1,"priority":"low","auto_trim":false});
    config["cache_policy"] = policy.clone();
    service
        .post("subscriptions")
        .header("if-none-match", "*")
        .json(&config)
        .send()
        .await?
        .error_for_status()?;
    config.as_object_mut().unwrap().remove("cache_policy");
    let mut other = config.clone();
    other["symbol"] = json!("BTCUSDT");
    service
        .post("subscriptions")
        .json(&other)
        .send()
        .await?
        .error_for_status()?;
    let deadline = Instant::now() + Duration::from_secs(45);
    let stream = loop {
        let status = service.get("status").await?;
        assert_eq!(status["storage_pressure"]["suspended"], false);
        let streams = status["subscriptions"].as_array().unwrap();
        let capped = streams.iter().find(|s| s["symbol"] == "SOLUSDT").unwrap();
        let active = streams.iter().find(|s| s["symbol"] == "BTCUSDT").unwrap();
        if capped["state"] == "suspended" && has_live_samples(active) {
            assert_eq!(capped["storage"]["budget_pressure"], "stream_limit");
            break capped.clone();
        }
        ensure!(
            Instant::now() < deadline,
            "The stream limit did not isolate capture"
        );
        sleep(Duration::from_millis(300)).await;
    };
    let id = stream["id"].as_str().unwrap();
    let path = format!("subscriptions/{id}");
    service.restart().await?;
    let current = service.get(&path).await?;
    assert_eq!(current["cache_policy"], policy);
    assert_eq!(current["config_version"], stream["config_version"]);
    assert_eq!(current["state"], "suspended");
    assert_eq!(current["received"], 0);
    service
        .client
        .delete(format!("{}/api/v1/{path}", service.address))
        .bearer_auth(service.token())
        .send()
        .await?
        .error_for_status()?;
    let paused = service.get(&path).await?;
    assert_ne!(paused["config_version"], current["config_version"]);
    for (version, expected) in [
        (&current["config_version"], 412),
        (&paused["config_version"], 204),
    ] {
        let response = service
            .post("subscriptions")
            .header("if-match", version.to_string())
            .json(&config)
            .send()
            .await?;
        assert_eq!(response.status(), expected);
    }
    assert_eq!(service.get(&path).await?["cache_policy"], policy);
    service.stop().await
}

#[tokio::test]
#[ignore = "Waits for a UTC boundary and uses the public Binance Futures API."]
async fn live_snapshot() -> Result<()> {
    let mut s = Service::start().await?;
    s.post("subscriptions")
        .json(&json!({
            "exchange":"binance","symbol":"SOLUSDT","feed":"trades","market":"futures",
            "interval_minutes":1,"retention_hours":48
        }))
        .send()
        .await?
        .error_for_status()?;
    let id = "binance-futures-SOLUSDT-trades";
    verify_snapshot(&s, id).await?;
    verify_source_selection(&s, id).await?;
    let streams = s.get("subscriptions").await?;
    let storage = &streams["subscriptions"][0]["storage"];
    assert!(storage["input_bytes"].as_u64().unwrap() > 0);
    assert!(storage["journal_bytes"].as_u64().unwrap() > 0);
    assert!(matches!(
        storage["journal_codec"].as_str(),
        Some("lz4" | "zstd" | "gzip")
    ));
    assert!(storage["archive_bytes"].as_u64().unwrap() > 0);
    assert!(storage["compression_ratio"].as_f64().unwrap() > 0.0);
    assert!((1..=2048).contains(&storage["peak_queue_depth"].as_u64().unwrap()));
    latency_ms(&storage["last_flush_ms"]);
    latency_ms(&storage["last_seal_ms"]);
    s.stop().await
}

async fn verify_source_selection(s: &Service, id: &str) -> Result<()> {
    let path = format!("subscriptions/{id}/snapshots");
    let manifest = s.get(&path).await?;
    assert_eq!(manifest["selection_basis"], "received_ms");
    let snapshot = &manifest["snapshots"][0];
    let start = &snapshot["start_ms"];
    let min = snapshot["source_min_ms"].as_u64().unwrap();
    let max = snapshot["source_max_ms"].as_u64().unwrap();
    let hash = snapshot["sha256"].as_str().unwrap();
    let tag = format!("\"{hash}\"");
    let download = |etag: &str| {
        s.client
            .get(format!("{}/api/v1/{path}/{start}", s.address))
            .bearer_auth(s.token())
            .header("if-match", etag)
    };
    let response = download(&tag).send().await?.error_for_status()?;
    assert_eq!(response.headers()["etag"], tag);
    let payload = response.bytes().await?;
    assert_eq!(format!("{:x}", Sha256::digest(&payload)), hash);
    let stale = format!("\"{:x}\"", Sha256::digest(&payload[1..]));
    assert_eq!(
        download(&stale).send().await?.status(),
        StatusCode::PRECONDITION_FAILED
    );

    // Both source bounds are inclusive. Query end remains exclusive.
    for (from, to, matches) in [
        (min - 1, min, false),
        (min, min + 1, true),
        (max, max + 1, true),
        (max + 1, max + 2, false),
    ] {
        let selected = s
            .get(&format!(
                "{path}?time_basis=source_ms&from_ms={from}&to_ms={to}"
            ))
            .await?;
        assert_eq!(selected["time_basis"], "received_ms");
        assert_eq!(selected["selection_basis"], "source_ms");
        let windows = selected["snapshots"].as_array().unwrap();
        assert_eq!(windows.iter().any(|w| w["start_ms"] == *start), matches);
    }
    Ok(())
}

async fn verify_snapshot(s: &Service, stream: &str) -> Result<()> {
    verify_trade_window(s, stream, 0, &mut HashSet::new()).await
}

async fn verify_trade_window(
    s: &Service,
    stream: &str,
    from: u64,
    seen: &mut HashSet<(u64, Value)>,
) -> Result<()> {
    use std::io::Read;
    let path = format!("subscriptions/{stream}");
    let deadline = Instant::now() + Duration::from_secs(125);
    let manifest = format!("{path}/snapshots");
    let selected = format!("{manifest}?from_ms={from}");
    let (metadata, start, end, preview, bytes) = loop {
        ensure!(
            Instant::now() < deadline,
            "No stable snapshot. Status: {}",
            s.get("status").await?
        );
        let list = s.get(&selected).await?;
        let Some(snapshot) = list["snapshots"].as_array().unwrap().first() else {
            sleep(Duration::from_secs(1)).await;
            continue;
        };
        let start = snapshot["start_ms"].as_u64().unwrap();
        if from > 0 {
            assert_eq!(start, from);
        }
        let end = snapshot["end_ms"].as_u64().unwrap();
        assert_eq!(start % 60_000, 0);
        assert_eq!(end, start + 60_000);
        let preview = s.get(&format!("{manifest}/{start}/preview")).await;
        let download = s
            .client
            .get(format!(
                "{}/api/v1/{path}/download?from_ms={start}&to_ms={end}",
                s.address
            ))
            .bearer_auth(s.token())
            .send()
            .await?;
        // A gap repair can replace the archive between the three requests.
        // Compare the preview and bytes only against the same revision.
        if s.get(&selected).await?["snapshots"][0] != *snapshot {
            continue;
        }
        break (
            snapshot.clone(),
            start,
            end,
            preview?,
            download.error_for_status()?.bytes().await?,
        );
    };
    assert_eq!(bytes.len() as u64, metadata["bytes"]);
    assert_eq!(metadata["sha256"], format!("{:x}", Sha256::digest(&bytes)));
    let mut lines = String::new();
    flate2::read::GzDecoder::new(&bytes[..]).read_to_string(&mut lines)?;
    let mut prev = Value::Null;
    let previous_rows = seen.len();
    let (venue, rest) = stream.split_once('-').unwrap();
    let market = rest.split_once('-').unwrap().0;
    let opaque = stream.ends_with("-trades")
        && !matches!(venue, "binance" | "bingx")
        && !(venue == "mexc" && market == "spot");
    verify_recovery(&metadata, opaque);
    let mut recovered = 0u64;
    let (mut earliest, mut latest) = (u64::MAX, 0);
    for (index, line) in lines.lines().enumerate() {
        let row: Value = serde_json::from_str(line)?;
        verify_time_units(&row);
        let id = &row["id"];
        let trade_ms = row["trade_ms"].as_u64().unwrap();
        earliest = earliest.min(trade_ms);
        latest = latest.max(trade_ms);
        assert!(seen.insert((trade_ms, id.clone())));
        if index == 0 {
            assert_eq!(metadata["first_id"], *id);
        }
        if stream.starts_with("binance-") {
            let n = id.as_u64().unwrap();
            assert!(prev.as_u64().is_none_or(|p| p < n));
        } else {
            assert_eq!(metadata["gaps"], 0);
            if stream.starts_with("hyperliquid-") {
                assert!(id.is_u64());
            } else {
                assert!(id.as_str().is_some_and(|s| !s.is_empty()));
            }
        }
        if in_contracts(venue, market) {
            assert_eq!(row["quantity_unit"], "contracts");
        }
        if stream.starts_with("okx-") && stream.ends_with("-agg_trades") {
            let count = row["trade_count"].as_u64().unwrap();
            assert!(count >= 1);
            assert_eq!(
                row["first_id"].as_u64().unwrap() + count - 1,
                row["last_id"]
            );
        }
        let received = row["received_ms"].as_u64().unwrap();
        if let Some(flag) = row.get("recovered") {
            // The REST receipt can fall inside the window for a staged
            // repair, or after its end for a later download.
            assert_eq!(*flag, true);
            assert!(stream.starts_with("binance-") || opaque);
            assert!(received >= start);
            assert_eq!(row.get("event_ms"), Some(&Value::Null));
            assert!((index as u64) + 1 < metadata["rows"].as_u64().unwrap());
            recovered += 1;
        } else {
            assert!((start..end).contains(&received));
        }
        if index < 10 {
            assert_eq!(preview["trades"][index], row);
        }
        prev = id.clone();
    }
    assert_eq!((seen.len() - previous_rows) as u64, metadata["rows"]);
    assert_eq!(metadata["source_rows"], metadata["rows"]);
    assert_eq!(metadata["source_min_ms"], earliest);
    assert_eq!(metadata["source_max_ms"], latest);
    assert_eq!(prev, metadata["last_id"]);
    assert_eq!(metadata["recovered"], recovered);
    if recovered > 0 || metadata["gaps"].as_u64().unwrap() > 0 {
        assert_eq!(metadata["partial"], true);
    }
    println!("{stream} snapshot={metadata}");
    Ok(())
}

/// Discover both markets from the running service before opening their feeds.
/// Never substitute a different exchange if its catalog or stream is unavailable.
async fn subscribe_market(
    service: &Service,
    exchange: &str,
    market: &str,
    feed: &str,
    candidates: &[&str],
) -> Result<String> {
    let catalog = service
        .client
        .get(format!("{}/api/v1/pairs", service.address))
        .query(&[("exchange", exchange), ("market", market)])
        .bearer_auth(service.token())
        .timeout(Duration::from_secs(if matches!(exchange, "gate" | "htx") {
            65
        } else {
            35
        }))
        .send()
        .await?;
    ensure!(
        catalog.status().is_success(),
        "{exchange} {market} catalog: {}",
        catalog.text().await?
    );
    let data: Value = catalog.json().await?;
    let Some(symbols) = data["symbols"].as_array() else {
        bail!("Missing symbols in {exchange} {market} catalog")
    };
    let Some(symbol) = candidates
        .iter()
        .copied()
        .find(|pair| symbols.iter().any(|entry| entry.as_str() == Some(*pair)))
    else {
        bail!("{exchange} {market} lists none of {candidates:?}")
    };
    println!(
        "{exchange} {market}: {} pairs, subscribing to {symbol}",
        symbols.len()
    );
    let response = service
        .post("subscriptions")
        .json(&json!({
            "exchange": exchange, "market": market, "symbol": symbol,
            "feed": feed, "retention_hours": 48, "interval_minutes": 1
        }))
        .send()
        .await?;
    ensure!(
        response.status() == StatusCode::NO_CONTENT,
        "{exchange} {market} {symbol} subscription: {}",
        response.text().await?
    );
    Ok(format!("{exchange}-{market}-{symbol}-{feed}"))
}

async fn check_venue(exchange: &str, spot: &[&str], futures: &[&str]) -> Result<()> {
    let mut service = Service::start().await?;
    let (spot_id, futures_id) = tokio::try_join!(
        subscribe_market(&service, exchange, "spot", "trades", spot),
        subscribe_market(&service, exchange, "futures", "trades", futures)
    )?;
    let mut ids = vec![spot_id, futures_id];
    if exchange == "okx" {
        for (market, pairs) in [("spot", spot), ("futures", futures)] {
            ids.push(subscribe_market(&service, exchange, market, "agg_trades", pairs).await?);
        }
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let status = service.get("status").await?;
        let Some(streams) = status["subscriptions"].as_array() else {
            bail!("Missing {exchange} subscriptions: {status}")
        };
        let active = ids.iter().all(|id| {
            streams.iter().any(|stream| {
                stream["id"].as_str() == Some(id.as_str())
                    && has_live_samples(stream)
                    && stream["last_received_ms"].as_u64().is_some_and(|ms| ms > 0)
                    && stream["cache_bytes"].as_u64().is_some_and(|size| size > 0)
            })
        });
        if active {
            println!("{status}");
            for stream in streams {
                verify_quality(stream);
            }
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "Missing live {exchange} trades: {status}"
        );
        sleep(Duration::from_secs(1)).await;
    }
    for id in ids {
        verify_snapshot(&service, &id).await?;
    }
    service.stop().await
}

#[tokio::test]
#[ignore = "Uses live Bybit Spot and linear perpetual trades"]
async fn live_venues_bybit() -> Result<()> {
    check_venue("bybit", &["BTCUSDT"], &["BTCUSDT"]).await
}

#[tokio::test]
#[ignore = "Uses live OKX Spot and perpetual swap trades"]
async fn live_venues_okx() -> Result<()> {
    check_venue("okx", &["BTCUSDT"], &["BTCUSDT"]).await
}

#[tokio::test]
#[ignore = "Uses live Hyperliquid Spot and perpetual trades"]
async fn live_venues_hyperliquid() -> Result<()> {
    check_venue("hyperliquid", &["HYPEUSDC", "UBTCUSDC"], &["BTCUSD"]).await
}

#[tokio::test]
#[ignore = "Restarts a private recorder with live history feeds and waits for UTC close"]
async fn live_venues_recovery_after_restart() -> Result<()> {
    let mut service = Service::start().await?;
    let mut subscriptions = Vec::new();
    for venue in [
        "bitget",
        "bybit",
        "gate",
        "htx",
        "hyperliquid",
        "kucoin",
        "mexc",
        "okx",
    ] {
        let futures = if venue == "hyperliquid" {
            &["BTCUSD"]
        } else {
            &["BTCUSDT"]
        };
        subscriptions.push(subscribe_market(
            &service, venue, "futures", "trades", futures,
        ));
        if matches!(venue, "bitget" | "gate" | "htx" | "kucoin") {
            let spot = if venue == "htx" {
                &["TRXUSDT"]
            } else {
                &["BTCUSDT"]
            };
            subscriptions.push(subscribe_market(&service, venue, "spot", "trades", spot));
        }
    }
    let ids = futures_util::future::try_join_all(subscriptions).await?;

    // Each stream needs at least one accepted trade for a recovery boundary.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let status = service.get("status").await?;
        let streams = status["subscriptions"].as_array().unwrap();
        if streams.len() == ids.len()
            && streams.iter().all(|stream| {
                has_live_samples(stream) && stream["cache_bytes"].as_u64().is_some_and(|n| n > 0)
            })
        {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "Missing pre-restart trades: {status}"
        );
        sleep(Duration::from_secs(1)).await;
    }
    service.restart().await?;

    let deadline = Instant::now() + Duration::from_secs(120);
    let status = loop {
        let status = service.get("status").await?;
        let streams = status["subscriptions"].as_array().unwrap();
        if streams.len() == ids.len()
            && streams.iter().all(|stream| {
                has_live_samples(stream)
                    && stream["reconciliation"].is_string()
                    && stream.get("pending_checks").is_none()
            })
        {
            break status;
        }
        ensure!(
            Instant::now() < deadline,
            "Unsettled restart recovery: {status}"
        );
        sleep(Duration::from_secs(1)).await;
    };
    latency_ms(&status["receive_p999_ms"]);
    let mut history_available = false;
    for stream in status["subscriptions"].as_array().unwrap() {
        verify_quality(stream);
        let id = stream["id"].as_str().unwrap();
        println!(
            "{id} reconnect={} recovered={}",
            stream["reconciliation"], stream["recovered"]
        );
        assert!(ids.iter().any(|stream_id| stream_id == id));
        let manifest = service
            .get(&format!("subscriptions/{id}/snapshots"))
            .await?;
        let mut seen = HashSet::new();
        let mut checked = false;
        let mut recovered = 0;
        // A restart can straddle the UTC boundary. Check native identities
        // across both archives without assuming that numeric IDs are sorted.
        for snapshot in manifest["snapshots"].as_array().unwrap() {
            if let Some(result) = snapshot.get("reconciliation") {
                checked = true;
                history_available |= result != "unrecoverable";
                assert_eq!(snapshot["partial"], true);
                assert!(snapshot.get("pending_checks").is_none());
            }
            recovered += snapshot["recovered"].as_u64().unwrap();
            verify_trade_window(
                &service,
                id,
                snapshot["start_ms"].as_u64().unwrap(),
                &mut seen,
            )
            .await?;
        }
        assert!(checked, "No reconciled snapshot for {id}");
        assert_eq!(stream["recovered"], recovered);
    }
    service.stop().await?;
    ensure!(history_available, "No venue supplied usable trade history");
    Ok(())
}

fn timestamp_unavailable(stream: &Value) -> bool {
    (stream["exchange"] == "binance" && stream["market"] == "spot")
        || (stream["exchange"] == "hyperliquid" && stream["feed"] != "order_book")
}

fn verify_observation_quality(stream: &Value) {
    let quality = &stream["quality"];
    assert_eq!(stream["gaps"], 0, "{}", stream["id"]);
    assert_eq!(stream["recovered"], 0);
    let count = quality["samples"].as_u64().unwrap();
    assert!(count <= 2048);
    assert_eq!(stream["recovery_mode"], "none");
    verify_recovery(stream, false);
    assert_eq!(quality["local_queue_ms"]["samples"], count);
    assert!(quality["assessment"].is_string());
    if quality["last_received_ms"].is_null() {
        assert_eq!(stream["feed"], "liquidations");
        assert_eq!(count, 0);
        assert_eq!(quality["source_age_ms"]["samples"], 0);
        assert!(quality["local_queue_ms"]["p999"].is_null());
        return;
    }
    let received = quality["last_received_ms"].as_i64().unwrap();
    assert!(received > 0);
    assert_eq!(
        quality["since_update_ms"],
        quality["server_ms"].as_i64().unwrap() - received
    );
    // Liquidations can legitimately age out of the rolling quality window.
    if count == 0 {
        assert_eq!(stream["feed"], "liquidations");
        return;
    }
    latency_ms(&quality["local_queue_ms"]["p999"]);
    latency_ms(&stream["receive_p999_ms"]);
    if timestamp_unavailable(stream) {
        assert!(quality["last_source_ms"].is_null());
        assert!(quality["since_source_ms"].is_null());
        assert_eq!(quality["source_age_ms"]["samples"], 0);
        assert!(quality["source_age_ms"]["latest"].is_null());
        assert!(stream["source_age_p999_ms"].is_null());
    } else {
        let source = quality["last_source_ms"].as_i64().unwrap();
        assert!(source > 0);
        assert_eq!(quality["source_age_ms"]["latest"], received - source);
        if let Some(event) = quality["last_event_ms"].as_i64() {
            assert_eq!(quality["exchange_processing_ms"]["latest"], event - source);
            assert_eq!(quality["delivery_ms"]["latest"], received - event);
        }
    }
}

fn in_contracts(venue: &str, market: &str) -> bool {
    market == "futures" && matches!(venue, "gate" | "htx" | "kucoin" | "mexc" | "okx")
}

fn observation_payload(row: &Value, stream: &Value) {
    verify_time_units(row);
    let decimal = |v: &Value| {
        let s = v.as_str().unwrap();
        assert!(s.parse::<f64>().is_ok_and(|x| x.is_finite() && x >= 0.0));
    };
    assert!(row.get("trade_ms").is_none());
    let venue = stream["exchange"].as_str().unwrap();
    let market = stream["market"].as_str().unwrap();
    let feed = stream["feed"].as_str().unwrap();
    if matches!(feed, "book_ticker" | "order_book_l2") {
        for key in ["best_bid", "best_ask", "best_bid_qty", "best_ask_qty"] {
            decimal(&row[key]);
        }
        assert_eq!(
            row["quantity_unit"],
            if in_contracts(venue, market) {
                "contracts"
            } else {
                "base"
            }
        );
        if feed == "order_book_l2" {
            assert_eq!(row["depth"], stream["depth"]);
            assert!(matches!(row["kind"].as_str(), Some("snapshot" | "delta")));
        }
        return;
    }
    match (venue, market, feed) {
        ("binance" | "bybit", _, "order_book") => assert!(row["id"].is_u64()),
        ("okx", _, "order_book") => assert!(row["id"].is_null() || row["id"].is_u64()),
        ("hyperliquid", _, "order_book") | ("bingx", "futures", "order_book") => {
            assert_eq!(row.get("id"), Some(&Value::Null))
        }
        ("kucoin" | "mexc", _, "order_book") if row["id"].is_null() => (),
        (_, _, "order_book") => assert!(row["id"].as_str().is_some_and(|s| !s.is_empty())),
        _ => assert_eq!(row.get("id"), Some(&Value::Null)),
    }
    if timestamp_unavailable(stream) {
        assert_eq!(row.get("source_ms"), Some(&Value::Null));
        assert_eq!(row.get("event_ms"), Some(&Value::Null));
    } else {
        assert!(row["source_ms"].as_u64().is_some_and(|t| t > 0));
    }
    if feed != "mark_price" {
        let unit = match (venue, feed) {
            ("bitget", "liquidations") => "quote",
            ("bingx", "open_interest") => "unspecified",
            _ if in_contracts(venue, market) => "contracts",
            _ => "base",
        };
        assert_eq!(row["quantity_unit"], unit);
    }
    match feed {
        "order_book" => {
            for side in ["bids", "asks"] {
                let levels = row[side].as_array().unwrap();
                let depth = stream["depth"].as_u64().unwrap_or(5) as usize;
                assert!((1..=depth).contains(&levels.len()));
                for pair in levels.windows(2) {
                    let price = |level: &Value| level[0].as_str().unwrap().parse::<f64>().unwrap();
                    let (a, b) = (price(&pair[0]), price(&pair[1]));
                    assert!(
                        if side == "bids" { a > b } else { a < b },
                        "{venue} {market} {side}: {levels:?}"
                    );
                }
                for level in levels {
                    assert_eq!(level.as_array().unwrap().len(), 2);
                    decimal(&level[0]);
                    decimal(&level[1]);
                }
            }
        }
        "open_interest" => decimal(&row["open_interest"]),
        "mark_price" => decimal(&row["mark_price"]),
        "liquidations" => {
            assert!(matches!(row["side"].as_str(), Some("buy" | "sell")));
            assert!(matches!(
                row["price_type"].as_str(),
                Some("order" | "bankruptcy" | "liquidation_mark" | "liquidation")
            ));
            decimal(&row["price"]);
            decimal(&row["quantity"]);
        }
        other => panic!("Unexpected market feed {other}"),
    }
}

async fn verify_observation_snapshot(service: &Service, stream: &Value) -> Result<bool> {
    use std::io::{BufRead, BufReader};

    let id = stream["id"].as_str().unwrap();
    let path = format!("subscriptions/{id}/snapshots");
    let manifest = service.get(&path).await?;
    assert_eq!(manifest["schema_version"], 2, "{id}");
    assert_eq!(manifest["time_basis"], "received_ms");
    assert_eq!(manifest["format"], "ndjson.gz");
    let Some(meta) = manifest["snapshots"].as_array().unwrap().first() else {
        // A sparse event arriving in the new minute may still be unsealed.
        ensure!(
            stream["feed"] == "liquidations" && stream["snapshot_count"] == 0,
            "Missing archive for {id}"
        );
        return Ok(false);
    };
    let start = meta["start_ms"].as_u64().unwrap();
    let end = meta["end_ms"].as_u64().unwrap();
    assert_eq!(start % 60_000, 0);
    assert_eq!(end, start + 60_000);
    assert_eq!(meta["gaps"], 0);
    let preview = service.get(&format!("{path}/{start}/preview")).await?;
    let records = preview["records"].as_array().unwrap();
    let bytes = service
        .client
        .get(format!("{}/api/v1/{path}/{start}", service.address))
        .bearer_auth(service.token())
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    assert_eq!(bytes.len() as u64, meta["bytes"]);
    assert_eq!(meta["sha256"], format!("{:x}", Sha256::digest(&bytes)));
    let gzip = flate2::read::GzDecoder::new(&bytes[..]);
    let mut count = 0;
    let (mut dated, mut earliest, mut latest) = (0u64, u64::MAX, 0);
    let mut last = Value::Null;
    for line in BufReader::new(gzip).lines() {
        let row: Value = serde_json::from_str(&line?)?;
        assert_eq!(row["feed"], stream["feed"], "{id}");
        assert!((start..end).contains(&row["received_ms"].as_u64().unwrap()));
        if count < 10 {
            assert_eq!(records[count], row);
        }
        if count == 0 {
            assert_eq!(meta["first_id"], row["id"]);
        }
        if let Some(ms) = row["source_ms"].as_u64() {
            dated += 1;
            earliest = earliest.min(ms);
            latest = latest.max(ms);
        }
        observation_payload(&row, stream);
        last = row["id"].clone();
        count += 1;
    }
    assert!(count > 0);
    assert_eq!(records.len(), count.min(10));
    assert_eq!(meta["rows"], count);
    assert_eq!(meta["source_rows"], dated);
    assert_eq!(
        meta["source_min_ms"].as_u64(),
        (dated > 0).then_some(earliest)
    );
    assert_eq!(
        meta["source_max_ms"].as_u64(),
        (dated > 0).then_some(latest)
    );
    assert_eq!(meta["last_id"], last);
    Ok(true)
}

#[tokio::test]
#[ignore = "Opens 19 live public market feeds and waits for a UTC minute boundary"]
async fn live_market_data() -> Result<()> {
    let mut service = Service::start().await?;
    let mut subscriptions = vec![];
    for exchange in ["binance", "bybit", "okx", "hyperliquid"] {
        let (spot, perpetual): (&[&str], &[&str]) = if exchange == "hyperliquid" {
            (&["HYPEUSDC", "UBTCUSDC"], &["BTCUSD"])
        } else {
            (&["BTCUSDT"], &["BTCUSDT"])
        };
        // The service coalesces concurrent requests to the same venue catalog.
        subscriptions.push(subscribe_market(
            &service,
            exchange,
            "spot",
            "order_book",
            spot,
        ));
        for feed in ["order_book", "open_interest", "mark_price", "liquidations"] {
            if exchange == "hyperliquid" && feed == "liquidations" {
                continue;
            }
            subscriptions.push(subscribe_market(
                &service, exchange, "futures", feed, perpetual,
            ));
        }
    }
    let ids = futures_util::future::try_join_all(subscriptions).await?;
    assert_eq!(ids.len(), 19);
    check_streams(&service, &ids).await?;
    service.stop().await
}

async fn check_streams(service: &Service, ids: &[String]) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(150);
    let streams = loop {
        let status = service.get("status").await?;
        let streams = status["subscriptions"].as_array().unwrap();
        let mut pending = Vec::new();
        for stream in streams {
            let sparse = stream["feed"] == "liquidations";
            let ready = stream["state"] == "live"
                && (sparse || (has_live_samples(stream) && stream["snapshot_count"] != 0));
            if !ready {
                pending.push(format!(
                    "{} {} {}",
                    stream["id"], stream["state"], stream["last_error"]
                ));
            }
        }
        if pending.is_empty() && streams.len() == ids.len() {
            break streams.clone();
        }
        ensure!(
            Instant::now() < deadline,
            "Only {} of {} streams ready. Pending: {}",
            streams.len() - pending.len(),
            ids.len(),
            pending.join(", ")
        );
        sleep(Duration::from_secs(1)).await;
    };
    let mut archives = 0;
    for stream in &streams {
        assert!(ids.iter().any(|id| stream["id"] == id.as_str()));
        if stream["feed"] == "trades" {
            verify_quality(stream);
            verify_snapshot(service, stream["id"].as_str().unwrap()).await?;
            archives += 1;
        } else {
            verify_observation_quality(stream);
            if verify_observation_snapshot(service, stream).await? {
                archives += 1;
            }
        }
    }
    let sparse = streams
        .iter()
        .filter(|s| s["feed"] == "liquidations")
        .count();
    assert!(archives >= ids.len() - sparse);
    println!("{} live feeds, {archives} verified archives", ids.len());
    Ok(())
}

// Each venue runs in isolation, so one unavailable API cannot mask the others.
async fn check_public_feeds(exchange: &str) -> Result<()> {
    let mut service = Service::start().await?;
    let catalog = service.get("exchanges").await?;
    let mut subscriptions = Vec::new();
    for market in ["spot", "futures"] {
        let symbols = if exchange == "htx" && market == "spot" {
            &["TRXUSDT"]
        } else {
            &["BTCUSDT"]
        };
        for feed in catalog["market_feeds"][exchange][market]
            .as_array()
            .unwrap()
        {
            // The depth suite checks these by replaying full windows independently.
            if matches!(feed.as_str(), Some("order_book_l2" | "book_ticker")) {
                continue;
            }
            subscriptions.push(subscribe_market(
                &service,
                exchange,
                market,
                feed.as_str().unwrap(),
                symbols,
            ));
        }
    }
    let ids = futures_util::future::try_join_all(subscriptions).await?;
    ensure!(ids.len() >= 6, "Missing {exchange} feeds");
    check_streams(&service, &ids).await?;
    service.stop().await
}

macro_rules! live_public_test {
    ($name:ident, $exchange:literal) => {
        #[tokio::test]
        #[ignore = "Uses public exchange feeds and waits for a UTC minute boundary"]
        async fn $name() -> Result<()> {
            check_public_feeds($exchange).await
        }
    };
}

live_public_test!(live_public_bitget, "bitget");
live_public_test!(live_public_bingx, "bingx");
live_public_test!(live_public_gate, "gate");
live_public_test!(live_public_htx, "htx");
live_public_test!(live_public_kucoin, "kucoin");
live_public_test!(live_public_mexc, "mexc");
