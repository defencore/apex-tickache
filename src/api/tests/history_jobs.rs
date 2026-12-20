use super::*;
use crate::model::Record;
use flate2::read::MultiGzDecoder;

use std::io::Read;

const JOBS: &str = "/history/jobs";
const MIDNIGHT: u64 = 1_746_403_200_000; // 2025-05-05 UTC

fn request(mode: &str) -> Value {
    json!({
        "exchange": "binance", "market": "futures", "symbol": "SOLUSDT",
        "source": "archive", "feed": "mark_price", "conversion": mode,
        "from_ms": MIDNIGHT - 60_000, "to_ms": MIDNIGHT + 60_000,
        "priority": "low"
    })
}

async fn submit(client: &Client, mode: &str) -> (String, Value) {
    let response = client
        .call(Method::POST, JOBS, Some(request(mode)), 202)
        .await;
    let job = json_body(response).await;
    assert_eq!(job["conversion"], mode);
    assert_eq!(job["files_total"], 2);
    assert_eq!(job["schema_version"], 2);
    (format!("{JOBS}/{}", job["id"].as_str().unwrap()), job)
}

#[tokio::test(flavor = "current_thread")]
async fn queued_jobs_enforce_roles_priorities_and_cancellation() {
    let dir = tempdir().unwrap();
    let mut client = Client::open(dir.path()).await;
    for (method, path) in [
        (Method::GET, JOBS),
        (Method::POST, JOBS),
        (Method::GET, "/history/jobs/unknown"),
        (Method::GET, "/history/jobs/unknown/download"),
        (Method::POST, "/history/jobs/unknown/priority"),
        (Method::POST, "/history/jobs/unknown/pause"),
        (Method::POST, "/history/jobs/unknown/resume"),
        (Method::POST, "/history/jobs/unknown/retry"),
        (Method::DELETE, "/history/jobs/unknown"),
    ] {
        let req = HttpRequest::builder()
            .method(method)
            .uri(format!("/api/v1{path}"))
            .body(Body::empty())
            .unwrap();
        client.send(req, 401).await;
    }
    let reader = client.issue("/reader-token").await;
    client
        .call(Method::POST, JOBS, Some(request("invalid")), 400)
        .await;

    // Hold the real scheduler slot to keep this test offline.
    let req: crate::exchange::archives::Request =
        serde_json::from_value(request("sequential")).unwrap();
    let blocker = client
        .history
        .submit(&req.plan(now_ms()).unwrap(), true)
        .unwrap();
    {
        let first = client.get(JOBS).await["jobs"][0].clone();
        let running = format!("{JOBS}/{}", first["id"].as_str().unwrap());
        let (queued, second) = submit(&client, "parallel").await;
        assert_eq!(first["state"], "running");
        assert_eq!(second["state"], "queued");
        assert_eq!(second["position"], 1);
        let (same, duplicate) = submit(&client, "parallel").await;
        assert_eq!(queued, same);
        assert_eq!(duplicate["reused"], true);
        let priority = format!("{queued}/priority");
        let high = json!({"priority": "high"});

        let admin = std::mem::replace(&mut client.token, reader);
        assert_eq!(client.get(JOBS).await["jobs"][1], second);
        assert_eq!(client.get(&queued).await["priority"], "low");
        client
            .call(Method::POST, JOBS, Some(request("sequential")), 403)
            .await;
        client
            .call(Method::POST, &priority, Some(high.clone()), 403)
            .await;
        client.call(Method::DELETE, &queued, None, 403).await;
        for op in ["pause", "resume", "retry"] {
            client
                .call(Method::POST, &format!("{queued}/{op}"), None, 403)
                .await;
        }
        client
            .call(Method::GET, &format!("{queued}/download"), None, 409)
            .await;
        let direct = concat!(
            "/history/download?exchange=binance&market=futures&symbol=SOLUSDT",
            "&feed=mark_price&source=archive&from_ms=1746403200000&to_ms=1746403260000",
            "&priority=high"
        );
        client.call(Method::GET, direct, None, 403).await;

        client.token = admin;
        client
            .call(
                Method::POST,
                &format!("{running}/priority"),
                Some(high.clone()),
                409,
            )
            .await;
        client
            .call(
                Method::POST,
                &priority,
                Some(json!({"priority":"invalid"})),
                400,
            )
            .await;
        client
            .call(Method::POST, &format!("{running}/pause"), None, 409)
            .await;
        client
            .call(Method::POST, &format!("{queued}/pause"), None, 200)
            .await;
        assert_eq!(client.get(&queued).await["state"], "paused");
        client.call(Method::POST, &priority, Some(high), 200).await;
        client
            .call(Method::POST, &format!("{queued}/resume"), None, 200)
            .await;
        assert_eq!(client.get(&queued).await["state"], "queued");
        client
            .call(Method::POST, &format!("{queued}/retry"), None, 409)
            .await;
        assert_eq!(client.get(&queued).await["priority"], "high");
        client.call(Method::DELETE, &queued, None, 204).await;
        client.call(Method::GET, &queued, None, 404).await;
        client.call(Method::DELETE, &running, None, 204).await;
    }
    drop(blocker);

    timeout(Duration::from_secs(2), async {
        while client.get(JOBS).await["jobs"] != json!([]) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(client.get(JOBS).await["limits"]["used_bytes"], 0);
    client.close().await;
}

#[tokio::test]
#[ignore = "Downloads two small Binance Vision mark price files in each conversion mode"]
async fn live_history_jobs_prepare_download_and_delete_across_midnight() {
    let dir = tempdir().unwrap();
    let mut client = Client::open(dir.path()).await;
    let reader = client.issue("/reader-token").await;
    for mode in ["sequential", "after_download", "parallel"] {
        let (path, _) = submit(&client, mode).await;
        let ready = timeout(Duration::from_secs(90), async {
            loop {
                let job = client.get(&path).await;
                match job["state"].as_str() {
                    Some("ready") => break job,
                    Some("running" | "queued") => sleep(Duration::from_millis(100)).await,
                    _ => panic!("{mode} export failed: {job}"),
                }
            }
        })
        .await
        .expect("Timed out waiting for Binance Vision");
        for key in ["downloaded", "converted", "rows"] {
            assert_eq!(ready[key], 2, "{mode}: {key}");
        }
        if mode == "sequential" {
            assert_eq!(ready["checkpoint_files"], 2);
            client.close().await;
            client = Client::open(dir.path()).await;
            assert_eq!(client.get(&path).await["state"], "ready");
        }
        if mode == "parallel"
            && client.get(JOBS).await["limits"]["raw_cache_limit"]
                .as_u64()
                .unwrap()
                > 1 << 20
        {
            assert!(ready["cached_bytes"].as_u64().unwrap() > 0);
            assert_eq!(ready["downloaded_bytes"], 0);
        }
        let download = format!("{path}/download");
        let admin = std::mem::replace(&mut client.token, reader.clone());
        let response = client.call(Method::GET, &download, None, 200).await;
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/gzip");
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            ready["bytes"].to_string()
        );
        client.token = admin;

        // Removing a job prevents new reads but must not interrupt an open one.
        client.call(Method::DELETE, &path, None, 204).await;
        client.call(Method::GET, &download, None, 404).await;
        let limits = client.get(JOBS).await["limits"].clone();
        assert_eq!(
            limits["used_bytes"].as_u64().unwrap() - limits["raw_cache_bytes"].as_u64().unwrap(),
            ready["bytes"].as_u64().unwrap()
        );
        let body = bytes(response).await;
        assert_eq!(body.len() as u64, ready["bytes"].as_u64().unwrap());
        let limits = client.get(JOBS).await["limits"].clone();
        assert_eq!(limits["used_bytes"], limits["raw_cache_bytes"]);
        let mut text = String::new();
        MultiGzDecoder::new(&body[..])
            .read_to_string(&mut text)
            .unwrap();
        let mut times = Vec::new();
        for line in text.lines() {
            let row: Record = serde_json::from_str(line).unwrap();
            row.validate_history(Feed::MarkPrice).unwrap();
            times.push(row.source_ms().unwrap());
        }
        assert_eq!(times, [MIDNIGHT - 1, MIDNIGHT + 59_999]);
    }
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    client.close().await;
}

#[tokio::test]
#[ignore = "Checks overlapping periods against public Binance Vision open interest"]
async fn live_history_members_survive_restart_and_respect_time_bounds() {
    const DAY: u64 = 86_400_000;
    async fn prepare(client: &Client, start: u64, end: u64) -> (Value, Bytes) {
        let mut q = request("sequential");
        q["feed"] = json!("open_interest");
        q["from_ms"] = json!(start);
        q["to_ms"] = json!(end);
        let job = json_body(client.call(Method::POST, JOBS, Some(q), 202).await).await;
        let path = format!("{JOBS}/{}", job["id"].as_str().unwrap());
        let done = timeout(Duration::from_secs(45), async {
            loop {
                let state = client.get(&path).await;
                match state["state"].as_str() {
                    Some("ready") => return state,
                    Some("queued" | "running") => sleep(Duration::from_millis(50)).await,
                    _ => panic!("Unexpected job state: {state}"),
                }
            }
        })
        .await
        .unwrap();
        let gz = bytes(
            client
                .call(Method::GET, &format!("{path}/download"), None, 200)
                .await,
        )
        .await;
        let mut rows = String::new();
        MultiGzDecoder::new(&gz[..])
            .read_to_string(&mut rows)
            .unwrap();
        assert_eq!(
            rows.lines()
                .map(|s| serde_json::from_str::<Record>(s)
                    .unwrap()
                    .source_ms()
                    .unwrap())
                .collect::<Vec<_>>(),
            (start..end).step_by(300_000).collect::<Vec<_>>()
        );
        (done, gz)
    }

    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let (first, original) = prepare(&client, MIDNIGHT, MIDNIGHT + 2 * DAY).await;
    assert_eq!(first["reused_periods"], 0);
    client.close().await;
    let client = Client::open(dir.path()).await;
    let (day, member) = prepare(&client, MIDNIGHT + DAY, MIDNIGHT + 2 * DAY).await;
    assert_eq!(day["reused_periods"], 1);
    assert_eq!(day["reused_files"], 1);
    assert_eq!(day["reused_bytes"], member.len());
    assert_eq!(day["cached_bytes"], 0);
    assert_eq!(day["downloaded_bytes"], 0);
    assert!(original.ends_with(&member));
    client
        .call(
            Method::DELETE,
            &format!("{JOBS}/{}", day["id"].as_str().unwrap()),
            None,
            204,
        )
        .await;
    let url = format!(
        "/history/download?exchange=binance&market=futures&source=archive&feed=open_interest&symbol=SOLUSDT&from_ms={}&to_ms={}",
        MIDNIGHT + DAY,
        MIDNIGHT + 2 * DAY
    );
    let response = client.call(Method::GET, &url, None, 200).await;
    assert_eq!(
        response.headers()[header::CONTENT_LENGTH],
        member.len().to_string()
    );
    assert_eq!(bytes(response).await, member);
    let (partial, _) = prepare(&client, MIDNIGHT + 300_000, MIDNIGHT + 2 * DAY).await;
    assert_eq!(partial["reused_periods"], 1);
    assert_eq!(partial["reused_bytes"], member.len());
    assert!(partial["downloaded_bytes"].as_u64().unwrap() > 0);
    client.close().await;
}
