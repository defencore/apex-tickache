use super::*;

const PATH: &str = "/history/limits";

#[tokio::test]
async fn saved_history_limits_apply_to_list_download_and_queue_and_survive_restart() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let initial = client.get("/history/sources").await;
    assert_eq!(initial["range_limits"], initial["range_defaults"]);
    let mut limits = initial["range_maxima"].clone();
    limits["daily_files"] = json!(366);
    limits["hourly_files"] = json!(48);
    limits["kline_days"] = json!(365);
    let mut q = json!({
        "exchange":"binance","market":"futures","feed":"trades","symbol":"SOLUSDT",
        "source":"archive","from_ms":1_704_067_200_000u64,"to_ms":1_735_689_600_000u64
    });
    let query = "exchange=binance&market=futures&feed=trades&symbol=SOLUSDT&source=archive&from_ms=1704067200000&to_ms=1735689600000";
    for path in ["archives", "download"] {
        client
            .call(Method::GET, &format!("/history/{path}?{query}"), None, 400)
            .await;
    }
    client
        .call(Method::POST, "/history/jobs", Some(q.clone()), 400)
        .await;
    let saved = json_body(
        client
            .call(Method::POST, PATH, Some(limits.clone()), 200)
            .await,
    )
    .await;
    assert_eq!(saved["range_limits"], limits);
    assert_eq!(saved["max_days"], 366);
    for option in saved["sources"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|s| s["options"].as_array().unwrap())
    {
        match option["period"].as_str().unwrap() {
            "day" => assert_eq!(option["max_files"], 366),
            "hour" => assert_eq!(option["max_files"], 48),
            "month" => assert_eq!(option["max_files"], 13),
            "range" if option["feed"] == "kline" => assert_eq!(option["max_days"], 365),
            "range" => assert_eq!(option["max_files"], 0),
            _ => unreachable!(),
        }
    }
    // A full leap year now passes range admission. Staging all inputs
    // intentionally fails before a single network request can be made.
    client
        .call(
            Method::GET,
            &format!("/history/download?{query}&conversion=after_download"),
            None,
            413,
        )
        .await;
    q["conversion"] = json!("after_download");
    client
        .call(Method::POST, "/history/jobs", Some(q), 413)
        .await;
    assert_eq!(client.get("/history/jobs").await["range_limits"], limits);
    for (field, value) in [
        ("kline_days", json!(0)),
        ("daily_files", json!(368)),
        ("extra", json!(1)),
        ("hourly_files", json!(0.5)),
    ] {
        let mut invalid = limits.clone();
        invalid[field] = value;
        client.call(Method::POST, PATH, Some(invalid), 400).await;
    }
    client
        .call(Method::POST, PATH, Some(json!({"daily_files":366})), 400)
        .await;
    client.close().await;
    let client = Client::open(dir.path()).await;
    let report = client.get("/history/sources").await;
    assert_eq!(report["range_limits"], limits);
    let defaults = report["range_defaults"].clone();
    client
        .call(Method::POST, PATH, Some(defaults.clone()), 200)
        .await;
    assert_eq!(client.get("/history/jobs").await["range_limits"], defaults);
    assert!(
        client.get("/history/jobs").await["jobs"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    client.close().await;
}

#[tokio::test]
async fn history_limits_keep_last_good_settings_on_write_failure() {
    let dir = tempdir().unwrap();
    let file = dir.path().join("history-limits.json");
    fs::write(&file, b"{}").unwrap();
    let client = Client::open(dir.path()).await;
    let catalog = client.get("/history/sources").await;
    assert_eq!(catalog["range_limits"], catalog["range_defaults"]);
    fs::create_dir(file.with_extension("tmp")).unwrap();
    client
        .call(
            Method::POST,
            PATH,
            Some(catalog["range_maxima"].clone()),
            500,
        )
        .await;
    assert_eq!(
        client.get("/history/sources").await["range_limits"],
        catalog["range_defaults"]
    );
    assert_eq!(fs::read(file).unwrap(), b"{}");
    client.close().await;
}

#[tokio::test]
async fn history_resources_require_admin_and_apply_to_running_jobs_after_save() {
    const RESOURCES: &str = "/history/resources";
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let initial = client.get("/history/jobs").await;
    assert_eq!(initial["resource_limits"], initial["resource_defaults"]);
    let next = json!({
        "scratch_bytes": 16 << 20,
        "raw_cache_limit": 2 << 20,
        "download_bytes_per_second": 128 << 10,
        "output_bps": 64 << 10,
        "cpu_percent": 1
    });
    let reader = client.issue("/reader-token").await;
    let unauthorized = HttpRequest::builder()
        .method(Method::POST)
        .uri(format!("/api/v1{RESOURCES}"))
        .header(header::AUTHORIZATION, format!("Bearer {reader}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(next.to_string()))
        .unwrap();
    client.send(unauthorized, 403).await;
    for (key, value) in [
        ("raw_cache_limit", json!((4 << 20) + 1)),
        ("download_bytes_per_second", json!(0)),
        ("scratch_bytes", json!(0)),
        ("output_bps", json!(16383)),
        ("cpu_percent", json!(101)),
        ("extra", json!(true)),
    ] {
        let mut invalid = next.clone();
        invalid[key] = value;
        client
            .call(Method::POST, RESOURCES, Some(invalid), 400)
            .await;
    }
    let path = dir.path().join("history-resources.json");
    assert!(!path.exists());
    let req: exchange::archives::Request = serde_json::from_value(json!({
        "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
        "source":"archive", "feed":"trades", "from_ms":1746403200000u64, "to_ms":1746489600000u64
    }))
    .unwrap();
    let slot = client
        .history
        .submit(&req.plan(now_ms()).unwrap(), true)
        .unwrap();
    let result = json_body(
        client
            .call(Method::POST, RESOURCES, Some(next.clone()), 200)
            .await,
    )
    .await;
    assert_eq!(result["resource_limits"], next);
    assert_eq!(result["range_limits"], initial["range_limits"]);
    assert_eq!(result["resource_defaults"], initial["resource_defaults"]);
    assert_eq!(result["limits"]["raw_cache_limit"], next["raw_cache_limit"]);
    assert_eq!(result["limits"]["cpu_percent"], 1);
    assert_eq!(result["jobs"][0]["state"], "running");
    let mut held = slot.job.reserve();
    held.grow(16 << 20).unwrap();
    assert_eq!(
        held.grow(1).unwrap_err().0,
        StatusCode::INSUFFICIENT_STORAGE
    );
    let mut smaller = next.clone();
    smaller["scratch_bytes"] = json!(8 << 20);
    client
        .call(Method::POST, RESOURCES, Some(smaller.clone()), 409)
        .await;
    drop(held);
    drop(slot);
    fs::create_dir(path.with_extension("tmp")).unwrap();
    client
        .call(Method::POST, RESOURCES, Some(smaller), 500)
        .await;
    assert_eq!(client.get("/history/jobs").await["resource_limits"], next);
    client.close().await;
    let client = Client::open(dir.path()).await;
    assert_eq!(client.get("/history/jobs").await["resource_limits"], next);
    client.close().await;
    fs::write(&path, b"{}").unwrap();
    let client = Client::open(dir.path()).await;
    assert_eq!(
        client.get("/history/jobs").await["resource_limits"],
        initial["resource_defaults"]
    );
    client.close().await;
}
