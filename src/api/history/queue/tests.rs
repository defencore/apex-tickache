use super::*;
use crate::{
    exchange::archives::Kind,
    model::{Feed, Market},
};

pub(super) fn submit(q: &Arc<Queue>, priority: Priority, direct: bool) -> Result<Permit, ApiError> {
    let plan = Request {
        priority,
        conversion: Conversion::Sequential,
        source: Some(Kind::Archive),
        exchange: "binance".into(),
        market: Market::Futures,
        feed: Feed::OpenInterest,
        kline_interval: None,
        symbol: "SOLUSDT".into(),
        from_ms: 1746403200000,
        to_ms: Some(1746489600000),
        after_id: None,
    }
    .plan(now_ms())
    .unwrap();
    q.submit(&plan, direct)
}

#[tokio::test]
async fn retry_deadline_survives_reopen_and_blocks_duplicate_admission() {
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    let slot = submit(&q, Priority::Low, false).unwrap();
    let id = slot.job.id.clone();
    let plan = slot.job.execution_plan(now_ms()).unwrap();
    let start = now_ms();
    slot.finish(Err(ApiError::rate_limited(90, "Exchange cooldown").into()));
    drop(slot);
    q.save().await.unwrap();
    let view = q.detail(&id).unwrap();
    assert_eq!(view["error_status"], 429);
    assert_eq!(view["error"], "Exchange cooldown");
    let deadline = view["retry_at_ms"].as_u64().unwrap();
    assert!(deadline >= start + 90_000 && deadline <= now_ms() + 90_000);
    drop(q);

    let q = Queue::open(dir.path()).unwrap();
    assert_eq!(q.detail(&id).unwrap(), view);
    let index = q.root.join("queue.json");
    let saved = std::fs::read(&index).unwrap();
    assert!(matches!(
        q.resume(&id, true).await,
        Err(ApiError(StatusCode::TOO_MANY_REQUESTS, _, Some(1..=90)))
    ));
    assert!(matches!(
        q.submit_background(&plan),
        Err(ApiError(StatusCode::TOO_MANY_REQUESTS, _, Some(_)))
    ));
    assert!(matches!(
        submit(&q, Priority::High, true),
        Err(ApiError(StatusCode::TOO_MANY_REQUESTS, _, Some(_)))
    ));
    assert_eq!(std::fs::read(index).unwrap(), saved);
    let entries = q.entries.lock().unwrap();
    assert_eq!(entries[0].check_retry(deadline - 1).unwrap_err().2, Some(1));
    assert!(entries[0].check_retry(deadline).is_ok());
}

#[tokio::test]
async fn queue_updates_wait_for_async_admission_before_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    // Only queued jobs accept a priority change. Keep the active slot
    // occupied until the update has been committed.
    let _active = submit(&q, Priority::Normal, true).unwrap();
    let slot = submit(&q, Priority::Low, false).unwrap();
    let id = slot.job.id.clone();
    let guard = q.mutations.lock().await;
    let mut edit = std::pin::pin!(q.edit(id.clone(), Edit::Priority(Priority::High)));
    assert!(
        tokio::time::timeout(Duration::from_millis(25), &mut edit)
            .await
            .is_err()
    );
    assert_eq!(q.detail(&id).unwrap()["priority"], "low");
    drop(guard);
    assert_eq!(edit.await.unwrap()["priority"], "high");
}

#[tokio::test]
async fn cancelled_worker_releases_slot_only_after_teardown() {
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    let running = submit(&q, Priority::Low, true).unwrap();
    let worker = running.clone();
    let next = submit(&q, Priority::Low, false).unwrap();
    let high = submit(&q, Priority::High, true).unwrap();
    assert_eq!(next.view().unwrap()["position"], 2);
    assert_eq!(
        q.edit(next.job.id.clone(), Edit::Priority(Priority::High))
            .await
            .unwrap()["position"],
        1
    );
    assert_eq!(high.view().unwrap()["position"], 2);
    q.edit(running.job.id.clone(), Edit::Remove).await.unwrap();
    assert!(worker.job.cancel.is_cancelled());
    drop(running);
    assert_eq!(next.view().unwrap()["state"], "queued");
    drop(worker);
    assert_eq!(next.view().unwrap()["state"], "running");
    q.edit(high.job.id.clone(), Edit::Remove).await.unwrap();
    drop(high);
    assert_eq!(q.list()["jobs"].as_array().unwrap().len(), 1);
    q.edit(next.job.id.clone(), Edit::Remove).await.unwrap();
    drop(next);
    assert_eq!(q.list()["jobs"], json!([]));
}

#[test]
fn uncommitted_job_only_reserves_queue_capacity() {
    let queue = Queue::configured().unwrap();
    let running = submit(&queue, Priority::Normal, true).unwrap();
    let plan = running.job.execution_plan(now_ms()).unwrap();
    let pending = queue
        .insert(
            &mut queue.entries.lock().unwrap(),
            &plan,
            false,
            State::Admitting,
        )
        .unwrap();
    drop(running);
    assert_eq!(queue.list()["jobs"], json!([]));
    assert!(queue.detail(&pending.job.id).is_err());
    let active = submit(&queue, Priority::Low, true).unwrap();
    assert_eq!(active.view().unwrap()["state"], "running");
    let _waiting: Vec<_> = (1..WAITING)
        .map(|_| submit(&queue, Priority::Normal, true).unwrap())
        .collect();
    assert!(matches!(
        submit(&queue, Priority::Low, true),
        Err(ApiError(StatusCode::TOO_MANY_REQUESTS, ..))
    ));
    pending.job.cancel.cancel();
    drop(pending);
    assert!(submit(&queue, Priority::Low, true).is_ok());
}

#[test]
fn waiting_limit_and_promotion() {
    let q = Queue::configured().unwrap();
    let running = submit(&q, Priority::Normal, true).unwrap();
    let waiting: Vec<_> = (0..WAITING)
        .map(|_| submit(&q, Priority::Low, true).unwrap())
        .collect();
    assert!(matches!(
        submit(&q, Priority::High, true),
        Err(ApiError(StatusCode::TOO_MANY_REQUESTS, ..))
    ));
    {
        let entries = q.entries.lock().unwrap();
        let low = &entries[1];
        for level in 0..=3 {
            let when = low.queued_at + Duration::from_secs(level * PROMOTE_SECS);
            assert_eq!(low.rank(when), level.min(2));
        }
    }
    drop(running);
    assert_eq!(waiting[0].view().unwrap()["state"], "running");
}

#[test]
fn concurrent_reservations_cannot_spend_the_same_free_space() {
    let q = Queue::configured().unwrap();
    let job = submit(&q, Priority::Normal, true).unwrap();
    let mut reserved = job.job.reserve();
    reserved.grow(q.resources.scratch - 1).unwrap();
    let start = std::sync::Barrier::new(4);
    let claims = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    let mut claim = job.job.reserve();
                    start.wait();
                    claim.grow(1).map(|_| claim)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(claims.iter().filter(|c| c.is_ok()).count(), 1);
    assert_eq!(q.resources.used.load(Relaxed), q.resources.scratch);
    assert!(reserved.grow(u64::MAX).is_err());
    drop(claims);
    reserved.grow(1).unwrap();
    drop(reserved);
    assert_eq!(q.resources.used.load(Relaxed), 0);
}

#[tokio::test]
async fn bounded_results_and_disk_reservations_follow_the_last_reader() {
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    for _ in 0..FINISHED {
        let job = submit(&q, Priority::Low, false).unwrap();
        job.finish(Err("Cancelled before download".into()));
    }
    let job = submit(&q, Priority::Low, false).unwrap();
    let id = job.job.id.clone();
    let mut raw = job.job.reserve();
    let mut output = job.job.reserve();
    raw.grow(q.resources.scratch - 1).unwrap();
    assert!(matches!(
        output.grow(2),
        Err(ApiError(StatusCode::INSUFFICIENT_STORAGE, ..))
    ));
    output.grow(1).unwrap();
    drop(raw);
    job.finish(Ok(Arc::new(Artifact {
        file: tempfile::tempfile().unwrap(),
        length: 0,
        integrity: Vec::new(),
        filename: job.job.filename.clone(),
        coverage: job.job.coverage(),
        summary: job.job.summary(),
        _storage: Arc::new(Mutex::new(output)),
    })));
    drop(job);
    q.save().await.unwrap();
    let reader = q.artifact(&id).unwrap();
    assert_eq!(q.list()["jobs"].as_array().unwrap().len(), FINISHED);
    {
        let mut entries = q.entries.lock().unwrap();
        for e in entries.iter_mut() {
            if let State::Finished { at, .. } = &mut e.state {
                *at -= TTL;
            }
        }
    }
    assert_eq!(q.list()["jobs"], json!([]));
    assert_eq!(q.resources.used.load(Relaxed), 1);
    drop(reader);
    assert_eq!(q.resources.used.load(Relaxed), 0);
}

#[tokio::test]
async fn a_paused_job_survives_reopen_without_restoring_direct_requests() {
    let dir = tempfile::tempdir().unwrap();
    let id;
    {
        let q = Queue::open(dir.path()).unwrap();
        let _direct = submit(&q, Priority::Normal, true).unwrap();
        let waiting = submit(&q, Priority::Low, false).unwrap();
        id = waiting.job.id.clone();
        q.edit(id.clone(), Edit::Pause).await.unwrap();
        q.edit(id.clone(), Edit::Priority(Priority::High))
            .await
            .unwrap();
        drop(waiting);
        q.save().await.unwrap();
    }
    let q = Queue::open(dir.path()).unwrap();
    assert_eq!(q.list()["jobs"].as_array().unwrap().len(), 1);
    let job = q.detail(&id).unwrap();
    assert_eq!(job["state"], "paused");
    assert_eq!(job["priority"], "high");
    let (_, running) = q.resume(&id, false).await.unwrap();
    assert_eq!(running.view().unwrap()["state"], "running");
    q.edit(id.clone(), Edit::Remove).await.unwrap();
    drop(running);
    q.save().await.unwrap();
    assert_eq!(Queue::open(dir.path()).unwrap().list()["jobs"], json!([]));
}

#[tokio::test]
async fn failed_edit_preserves_queue_and_running_workers() {
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    let active = submit(&q, Priority::Normal, false).unwrap();
    let queued = submit(&q, Priority::Low, false).unwrap();
    q.save().await.unwrap();
    let index = q.root.join("queue.json");
    let tmp = q.root.join("queue.tmp");
    let snapshot = std::fs::read(&index).unwrap();
    let before = q.list();
    std::fs::create_dir(&tmp).unwrap();
    for (permit, edit) in [
        (&active, Edit::Pause),
        (&active, Edit::Remove),
        (&queued, Edit::Priority(Priority::High)),
        (&queued, Edit::Pause),
        (&queued, Edit::Remove),
    ] {
        let error = q.edit(permit.job.id.clone(), edit).await.unwrap_err();
        assert_eq!(error.0, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!permit.job.cancel.is_cancelled());
        assert_eq!(q.list(), before);
        assert_eq!(std::fs::read(&index).unwrap(), snapshot);
    }
    std::fs::remove_dir(tmp).unwrap();
    q.save().await.unwrap();
    assert_eq!(std::fs::read(&index).unwrap(), snapshot);
    let restored = Queue::open(dir.path()).unwrap();
    assert_eq!(restored.detail(&active.job.id).unwrap()["state"], "running");
    assert_eq!(restored.detail(&queued.job.id).unwrap()["priority"], "low");
}

#[test]
fn malformed_queue_is_preserved_without_blocking_capture() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("history");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("queue.json"), b"[").unwrap();
    let q = Queue::open(dir.path()).unwrap();
    assert_eq!(q.list()["jobs"], json!([]));
    let saved = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .find(|f| {
            f.file_name()
                .to_string_lossy()
                .starts_with("history.quarantine-")
        })
        .unwrap();
    assert_eq!(
        std::fs::read(saved.path().join("queue.json")).unwrap(),
        b"["
    );
}

#[test]
fn recent_aggregate_resume_survives_a_queue_restart() -> anyhow::Result<()> {
    let examples: Value =
        serde_json::from_str(include_str!("../../../../web/history-schemas.json"))?;
    let example = &examples["binance.futures.agg_trades.recent"]["example"];
    let row: Value = serde_json::from_str(example["row"].as_str().unwrap())?;
    let id = row["id"].as_u64().unwrap();
    let end = example["received_ms"].as_u64().unwrap();
    let req: Request = serde_json::from_value(json!({
        "exchange":"binance", "symbol":example["symbol"], "market":"futures",
        "feed":"agg_trades", "source":"recent", "from_ms":row["trade_ms"],
        "to_ms":end, "after_id":id,
    }))?;
    let dir = tempfile::tempdir()?;
    let q = Queue::open(dir.path())?;
    let plan = req.clone().plan(end)?;
    let (response, permit) = q.submit_background(&plan).unwrap();
    let filename = response["filename"].as_str().unwrap();
    assert!(filename.ends_with(&format!("-after-{id}.ndjson.gz")));
    assert_eq!(response["after_id"], id);
    let permit = permit.unwrap();
    let mut initial = req.clone();
    initial.after_id = None;
    assert!(!permit.job.matches(&initial.plan(end)?));
    drop(permit);
    drop(q);

    let restored = Queue::open(dir.path())?;
    let detail = restored.detail(response["id"].as_str().unwrap()).unwrap();
    assert_eq!(detail["after_id"], id);
    assert_eq!(detail["filename"], filename);
    for unsupported in [
        Request {
            feed: Feed::Trades,
            ..req.clone()
        },
        Request {
            source: Some(Kind::Archive),
            ..req.clone()
        },
        Request {
            exchange: "mexc".into(),
            market: Market::Spot,
            ..req.clone()
        },
        Request {
            after_id: Some(u64::MAX),
            ..req
        },
    ] {
        assert!(unsupported.plan(end).is_err());
    }
    Ok(())
}

pub(super) fn finish_captured_trade(q: &Arc<Queue>) -> (Permit, Vec<u8>) {
    use crate::exchange::{archives::DAY, recorded_trades};
    use flate2::{Compression, write::GzEncoder};
    use std::{fs, io::Write};

    let trade = &recorded_trades()[0];
    let plan = Request {
        priority: Priority::Low,
        conversion: Conversion::Sequential,
        source: Some(Kind::Recent),
        exchange: "binance".into(),
        market: Market::Futures,
        feed: Feed::Trades,
        kline_interval: None,
        symbol: "SOLUSDT".into(),
        from_ms: trade.received_ms - DAY + 60_000,
        to_ms: None,
        after_id: None,
    }
    .plan(trade.received_ms)
    .unwrap();
    let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
    serde_json::to_writer(&mut gzip, trade).unwrap();
    gzip.write_all(b"\n").unwrap();
    let bytes = gzip.finish().unwrap();
    let length = bytes.len() as u64;
    let slot = q.submit(&plan, false).unwrap();
    let job = &slot.job;
    let path = q.path(&job.id);
    fs::write(&path, &bytes).unwrap();
    assert_eq!(job.coverage(), Some("unverified"));
    job.partial.store(true, Relaxed);
    job.add_rows(1);
    job.add_output(length);
    job.hash_output(&bytes);
    job.storage.lock().unwrap().grow(length).unwrap();
    slot.finish(Ok(Arc::new(Artifact {
        file: File::open(path).unwrap(),
        length,
        integrity: job.digest_blocks(length),
        filename: job.filename.clone(),
        coverage: job.coverage(),
        summary: job.summary(),
        _storage: job.storage.clone(),
    })));
    (slot, bytes)
}

#[cfg(unix)]
#[tokio::test]
async fn a_failed_read_never_quarantines_a_valid_queue_or_charges_partial_recovery()
-> anyhow::Result<()> {
    use std::{fs, os::unix::fs::PermissionsExt};
    let dir = tempfile::tempdir()?;
    let saved = Queue::open(dir.path())?;
    let (first, bytes) = finish_captured_trade(&saved);
    drop(first);
    let (second, _) = finish_captured_trade(&saved);
    let output = saved.path(&second.job.id);
    drop(second);
    saved.save().await.unwrap();
    let index = saved.root.join("queue.json");
    let original = fs::read(&index)?;
    drop(saved);
    let restoring = Queue::deferred(dir.path())?;
    for path in [&index, &output] {
        let permissions = fs::metadata(path)?.permissions();
        fs::set_permissions(path, fs::Permissions::from_mode(0o000))?;
        // Privileged runners can bypass ordinary permissions.
        let denied = File::open(path).is_err();
        let attempt = denied.then(|| restoring.load_index());
        fs::set_permissions(path, permissions)?;
        if let Some(result) = attempt {
            assert!(result.unwrap_err().is::<std::io::Error>());
            assert!(restoring.entries.lock().unwrap().is_empty());
            assert_eq!(restoring.resources.used.load(Relaxed), 0);
            assert_eq!(fs::read_dir(dir.path())?.count(), 1);
            assert_eq!(fs::read(&index)?, original);
            assert_eq!(fs::read(&output)?, bytes);
        }
    }
    restoring.load_index()?;
    assert_eq!(restoring.entries.lock().unwrap().len(), 2);
    assert_eq!(
        restoring.resources.used.load(Relaxed),
        bytes.len() as u64 * 2
    );
    Ok(())
}

pub(super) async fn history_test_app(
    dir: &std::path::Path,
    history: Arc<Queue>,
) -> anyhow::Result<App> {
    use crate::{engine::Engine, files::Tokens, metrics::Host};
    Ok(App {
        history,
        engine: Arc::new(Engine::load(dir.to_owned(), Default::default()).await?),
        tokens: Arc::new(Tokens::load(dir)?),
        host: tokio::sync::watch::channel(Host::default()).1,
        started: Instant::now(),
        control: tokio::sync::mpsc::channel(1).0,
        jobs: tokio_util::task::TaskTracker::new(),
        stop: CancellationToken::new(),
    })
}

#[tokio::test]
#[ignore = "Holds all host permits through the real 30-second export deadline"]
async fn archive_preflight_bounds_time_waiting_for_host_permits() -> anyhow::Result<()> {
    use crate::api::history::{LIST_TIMEOUT, client, cooldown, preflight};
    let dir = tempfile::tempdir()?;
    let app = history_test_app(dir.path(), Queue::open(dir.path())?).await?;
    let q: Request = serde_json::from_value(json!({
        "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
        "feed":"trades", "source":"archive", "from_ms":1_746_403_200_000u64,
        "to_ms":1_746_748_800_000u64
    }))?;
    let mut plan = q.plan(now_ms())?;
    assert!(plan.archives.len() > cooldown::PER_HOST);
    let slot = app.history.submit(&plan, true).unwrap();
    let mut held = Vec::new();
    for _ in 0..cooldown::PER_HOST {
        held.push(
            app.history
                .cooldowns
                .acquire(&plan.archives[0].url)
                .await
                .unwrap(),
        );
    }
    let http = client(&app.history).unwrap();
    let revoked = CancellationToken::new();
    let start = Instant::now();
    let result = tokio::time::timeout(
        LIST_TIMEOUT + Duration::from_secs(3),
        preflight(&app, &revoked, &http, &mut plan, &slot),
    )
    .await?;
    assert!(matches!(
        result,
        Err(ApiError(StatusCode::GATEWAY_TIMEOUT, ..))
    ));
    assert!(start.elapsed() >= LIST_TIMEOUT);
    drop(slot);
    drop(held);
    app.stop.cancel();
    app.engine.shutdown().await
}

#[tokio::test]
async fn history_recovers_in_place_after_storage_returns() -> anyhow::Result<()> {
    use axum::{
        body::{Body, to_bytes},
        http::{Request as HttpRequest, header},
    };
    use std::fs;
    use tokio::time::{sleep, timeout};
    use tower::ServiceExt;
    let dir = tempfile::tempdir()?;
    let saved = Queue::open(dir.path())?;
    let (slot, bytes) = finish_captured_trade(&saved);
    let id = slot.job.id.clone();
    drop(slot);
    saved.save().await.unwrap();
    let root = saved.root.clone();
    drop(saved);
    let offline = dir.path().join("offline");
    fs::rename(&root, &offline)?;
    fs::write(&root, [])?;
    let history = Queue::deferred(dir.path())?;
    let app = history_test_app(dir.path(), history.clone()).await?;
    assert!(!history.is_ready());
    let router = crate::api::router(app.clone(), vec![]);
    let token = fs::read_to_string(dir.path().join("token"))?;
    let get = async |path: &str, authorized: bool| {
        let mut request = HttpRequest::get(format!("/api/v1{path}"));
        if authorized {
            request = request.header(header::AUTHORIZATION, format!("Bearer {}", token.trim()));
        }
        router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
    };
    let check_status = async |ready: bool| {
        let response = get("/status", true).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["history_ready"], ready);
    };
    check_status(false).await;
    assert_eq!(
        get("/history/jobs", false).await.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(get("/history/sources", true).await.status(), StatusCode::OK);
    for path in [
        "/history/download",
        "/history/jobs",
        "/history/jobs/unknown",
    ] {
        let response = get(path, true).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().contains_key(header::RETRY_AFTER));
    }
    // The second attempt confirms the first one failed and backed off.
    timeout(Duration::from_secs(5), async {
        while history.retry_seconds.load(Relaxed) < 2 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(app.engine.healthy());
    assert!(matches!(
        submit(&history, Priority::Normal, true),
        Err(ApiError(StatusCode::SERVICE_UNAVAILABLE, _, Some(2)))
    ));
    fs::remove_file(&root)?;
    fs::rename(offline, &root)?;
    timeout(Duration::from_secs(6), async {
        while !history.is_ready() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(history.ensure_ready().is_ok());
    check_status(true).await;
    assert_eq!(get("/history/jobs", true).await.status(), StatusCode::OK);
    let output = get(&format!("/history/jobs/{id}/download"), true).await;
    assert_eq!(output.status(), StatusCode::OK);
    assert_eq!(to_bytes(output.into_body(), bytes.len()).await?, bytes);
    assert_eq!(history.resources.used.load(Relaxed), bytes.len() as u64);
    assert_eq!(history.list()["jobs"].as_array().unwrap().len(), 1);
    app.stop.cancel();
    app.jobs.close();
    app.jobs.wait().await;
    app.engine.shutdown().await
}

#[tokio::test]
async fn removed_outputs_remain_charged_until_unlink_succeeds() {
    use std::fs;
    enum Cause {
        Deleted,
        Expired,
        Evicted,
        Cancelled,
    }
    use Cause::*;
    for cause in [Deleted, Expired, Evicted, Cancelled] {
        let dir = tempfile::tempdir().unwrap();
        let q = Queue::open(dir.path()).unwrap();
        let (slot, bytes) = finish_captured_trade(&q);
        let id = slot.job.id.clone();
        let path = q.path(&id);
        if matches!(cause, Cancelled) {
            q.edit(id.clone(), Edit::Remove).await.unwrap();
            // The worker still owns its lease and its output path.
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
        drop(slot);
        if !matches!(cause, Cancelled) {
            q.save().await.unwrap();
        }
        let length = bytes.len() as u64;
        let held = dir.path().join("held");
        fs::rename(&path, &held).unwrap();
        fs::create_dir(&path).unwrap();
        match cause {
            Deleted => {
                q.edit(id.clone(), Edit::Remove).await.unwrap();
            }
            Expired => {
                let mut entries = q.entries.lock().unwrap();
                let State::Finished { at, .. } = &mut entries[0].state else {
                    panic!("Expected completed job");
                };
                *at -= TTL;
            }
            Evicted => {
                for _ in 0..FINISHED {
                    submit(&q, Priority::Normal, false)
                        .unwrap()
                        .finish(Err("Stopped".into()));
                }
            }
            Cancelled => (),
        }
        assert!(q.detail(&id).is_err());
        assert_eq!(q.resources.used.load(Relaxed), length);
        q.save().await.unwrap();
        assert!(!q.dirty.load(Relaxed));
        assert_eq!(q.list()["limits"]["pending_removals"], 1);
        assert_eq!(q.resources.used.load(Relaxed), length);
        let mut extra = Reservation::new(&q.resources, &q.raw);
        assert!(extra.grow(q.resources.scratch).is_err());
        fs::remove_dir(&path).unwrap();
        fs::rename(held, &path).unwrap();
        // A retry needs no queue rewrite, even if a new index cannot be staged.
        fs::create_dir(q.root.join("queue.tmp")).unwrap();
        q.save_logged().await;
        // The failed unlink is still in backoff and stays fully charged.
        assert!(path.exists());
        assert_eq!(q.resources.used.load(Relaxed), length);
        {
            let mut pending = q.removals.lock().unwrap();
            assert!(!pending.due());
            let retry = pending.files[0].retry.as_mut().unwrap();
            assert_eq!(retry.failures, 1);
            retry.next = Some(Instant::now());
        }
        q.save_logged().await;
        assert!(!q.dirty.load(Relaxed));
        assert_eq!(q.removals.lock().unwrap().len(), 0);
        assert!(!path.exists());
        assert_eq!(q.list()["limits"]["pending_removals"], 0);
        assert_eq!(q.resources.used.load(Relaxed), 0);
        extra.grow(q.resources.scratch).unwrap();
    }
}

#[tokio::test]
async fn rollback_retries_only_the_failed_file_without_resaving_the_queue() -> anyhow::Result<()> {
    use std::fs;
    let dir = tempfile::tempdir()?;
    let q = Queue::open(dir.path())?;
    let (slot, bytes) = finish_captured_trade(&q);
    let job = slot.job.clone();
    let path = q.path(&job.id);
    q.edit(job.id.clone(), Edit::Pause).await.unwrap();
    drop(slot);

    let held = dir.path().join("held");
    fs::rename(&path, &held)?;
    fs::create_dir(&path)?;
    q.save().await.unwrap();
    assert!(!q.dirty.load(Relaxed));
    let deadline = |when| {
        job.pending_trim.lock().unwrap().as_mut().unwrap().next = Some(when);
    };
    let attempts = || job.pending_trim.lock().unwrap().unwrap().failures;
    assert_eq!(attempts(), 1);
    // An unavailable index must not block a retry of a committed trim.
    fs::create_dir(q.root.join("queue.tmp"))?;
    deadline(Instant::now() + Duration::from_secs(60));
    for _ in 0..3 {
        q.save_logged().await;
    }
    assert_eq!(attempts(), 1);
    deadline(Instant::now());
    q.save_logged().await;
    assert_eq!(attempts(), 2);
    assert_eq!(q.resources.used.load(Relaxed), bytes.len() as u64);
    fs::remove_dir(&path)?;
    fs::rename(held, &path)?;
    deadline(Instant::now());
    q.save_logged().await;
    assert!(!q.dirty.load(Relaxed));
    assert!(job.pending_trim.lock().unwrap().is_none());
    assert!(!path.exists());
    assert_eq!(q.resources.used.load(Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn bounded_cleanup_backlog_allows_direct_reads_and_recovers_on_missing_files() {
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    for _ in 0..=WAITING + FINISHED {
        // Cancellation before file creation must still be safe to sweep.
        let slot = submit(&q, Priority::Low, false).unwrap();
        slot.job.cancel.cancel();
    }
    assert!(matches!(
        submit(&q, Priority::Low, false),
        Err(ApiError(StatusCode::INSUFFICIENT_STORAGE, ..))
    ));
    drop(submit(&q, Priority::Low, true).unwrap());
    q.save().await.unwrap();
    assert!(!q.dirty.load(Relaxed));
    assert_eq!(q.removals.lock().unwrap().len(), 0);
    assert!(submit(&q, Priority::Low, false).is_ok());
}

#[tokio::test]
#[cfg(unix)]
async fn startup_charges_orphans_without_retaining_unbounded_names_or_touching_live_files() {
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    let (slot, bytes) = finish_captured_trade(&q);
    let id = slot.job.id.clone();
    drop(slot);
    q.save().await.unwrap();
    let keep = q.path(&id);
    let link = q.path("0123456789abcdef-97");
    let directory = q.path("0123456789abcdef-98");
    symlink(&keep, &link).unwrap();
    fs::create_dir(&directory).unwrap();
    let count = WAITING + FINISHED + 3;
    for i in 0..count {
        fs::write(q.path(&format!("0123456789abcdef-{i}")), &bytes).unwrap();
    }
    let probe = q.root.join("probe");
    fs::write(&probe, []).unwrap();
    let root = q.root.clone();
    drop(q);
    fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).unwrap();
    // Privileged test runners can bypass Unix directory permissions.
    let denied = fs::remove_file(&probe).is_err();
    let opened = Queue::open(dir.path());
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let q = opened.unwrap();
    let length = bytes.len() as u64;
    if denied {
        assert_eq!(q.resources.used.load(Relaxed), (count as u64 + 1) * length);
        assert!(matches!(
            submit(&q, Priority::Low, false),
            Err(ApiError(StatusCode::INSUFFICIENT_STORAGE, ..))
        ));
        {
            let mut pending = q.removals.lock().unwrap();
            assert!(pending.files.is_empty());
            assert_eq!(pending.len(), count);
            assert!(!pending.due());
            pending.orphans.as_mut().unwrap().retry_at = Instant::now();
        }
        q.save_logged().await;
    }
    assert_eq!(q.removals.lock().unwrap().len(), 0);
    assert_eq!(q.resources.used.load(Relaxed), length);
    assert_eq!(q.artifact(&id).unwrap().length, length);
    assert_eq!(fs::read(&keep).unwrap(), bytes);
    assert!(link.is_symlink());
    assert!(directory.is_dir());
    for i in 0..count {
        assert!(!q.path(&format!("0123456789abcdef-{i}")).exists());
    }
    assert!(submit(&q, Priority::Low, false).is_ok());
}

#[tokio::test]
async fn ready_recent_file_survives_the_rolling_cutoff_and_legacy_index() {
    use std::fs;
    let dir = tempfile::tempdir().unwrap();
    let (id, bytes) = {
        let q = Queue::open(dir.path()).unwrap();
        let (slot, bytes) = finish_captured_trade(&q);
        let id = slot.job.id.clone();
        drop(slot);
        q.save().await.unwrap();
        (id, bytes)
    };
    let length = bytes.len() as u64;
    let index = dir.path().join("history/queue.json");
    let mut saved: Value = serde_json::from_slice(&fs::read(&index).unwrap()).unwrap();
    assert_eq!(saved[0]["schema_version"], 1);
    assert_eq!(saved[0]["integrity"][0]["end"], length);
    {
        // Use the same startup code with a smaller quota, without changing
        // the process environment shared with parallel tests.
        let mut q = Queue::build(dir.path().join("history")).unwrap();
        Arc::get_mut(&mut Arc::get_mut(&mut q).unwrap().resources)
            .unwrap()
            .scratch = length - 1;
        q.load_index().unwrap();
        let result = q.artifact(&id).unwrap();
        assert_eq!(result.integrity.len(), 1);
        assert_eq!(result.coverage, Some("partial"));
        assert_eq!(q.detail(&id).unwrap()["coverage"], "partial");
        assert_eq!(result.length, length);
        assert_eq!(q.resources.used.load(Relaxed), length);
        assert_eq!(fs::read(q.path(&id)).unwrap(), bytes);
        let mut extra = Reservation::new(&q.resources, &q.raw);
        assert!(extra.grow(1).is_err());
        q.edit(id.clone(), Edit::Remove).await.unwrap();
        assert!(!q.path(&id).exists());
        assert!(extra.grow(1).is_err());
        drop(result);
        assert_eq!(q.resources.used.load(Relaxed), 0);
        extra.grow(1).unwrap();
    }
    // Restore the captured output to check legacy metadata independently.
    fs::write(dir.path().join(format!("history/{id}.ndjson.gz")), &bytes).unwrap();
    for schema in [None, Some(3)] {
        if let Some(version) = schema {
            saved[0]["schema_version"] = json!(version);
        } else {
            saved[0].as_object_mut().unwrap().remove("schema_version");
        }
        fs::write(&index, serde_json::to_vec(&saved).unwrap()).unwrap();
        let q = Queue::open(dir.path()).unwrap();
        let detail = q.detail(&id).unwrap();
        assert_eq!(detail["state"], "ready");
        assert_eq!(detail["schema_version"], schema.unwrap_or(1));
        assert_eq!(q.artifact(&id).unwrap().length, length);
        assert_eq!(fs::read(q.path(&id)).unwrap(), bytes);
    }
    // Neither an absent index nor unsupported metadata should let orphan
    // cleanup discard a completed export.
    saved[0]["request"]["exchange"] = json!("unknown");
    for missing in [false, true] {
        let copy = tempfile::tempdir().unwrap();
        let root = copy.path().join("history");
        fs::create_dir(&root).unwrap();
        fs::write(root.join(format!("{id}.ndjson.gz")), &bytes).unwrap();
        if !missing {
            fs::write(root.join("queue.json"), serde_json::to_vec(&saved).unwrap()).unwrap();
        }
        let q = Queue::open(copy.path()).unwrap();
        assert!(q.artifact(&id).is_err());
        let isolated = fs::read_dir(copy.path())
            .unwrap()
            .flatten()
            .find(|f| {
                f.file_name()
                    .to_string_lossy()
                    .starts_with("history.quarantine-")
            })
            .unwrap();
        assert_eq!(
            fs::read(isolated.path().join(format!("{id}.ndjson.gz"))).unwrap(),
            bytes
        );
    }
}

#[tokio::test]
async fn retry_rechecks_all_empty_periods_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let id = {
        let q = Queue::open(dir.path()).unwrap();
        let slot = submit(&q, Priority::Low, false).unwrap();
        let id = slot.job.id.clone();
        let plan = slot.job.request.clone().plan(now_ms()).unwrap();
        slot.job.downloaded();
        slot.job.converted();
        slot.job
            .commit_period(&plan.archives[0], 1, 0, None)
            .unwrap();
        slot.finish(Err(super::super::export::NO_ROWS.into()));
        drop(slot);
        q.save().await.unwrap();
        id
    };
    let q = Queue::open(dir.path()).unwrap();
    assert_eq!(q.detail(&id).unwrap()["checkpoint_files"], 1);
    let (view, _slot) = q.resume(&id, true).await.unwrap();
    assert_eq!(view["checkpoint_files"], 0);
    assert_eq!(view["files_total"], 1);
    assert_eq!(view["converted"], 0);
    assert_eq!(view["downloaded"], 0);
}

#[tokio::test]
async fn bitget_empty_retry_bypasses_cache_across_parts_and_restart() {
    use crate::exchange::more_files;
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path()).unwrap();
    let request: Request = serde_json::from_value(json!({
        "exchange":"bitget", "market":"futures", "symbol":"BTCUSDT",
        "feed":"trades", "source":"archive", "conversion":"parallel",
        "from_ms":1746403200000u64, "to_ms":1746489600000u64
    }))
    .unwrap();
    let plan = request.plan(now_ms()).unwrap();
    let slot = q.submit(&plan, false).unwrap();
    let id = slot.job.id.clone();
    assert!(!slot.job.execution_plan(now_ms()).unwrap().archives[0].refresh);
    slot.finish(Err(super::super::export::NO_ROWS.into()));
    drop(slot);
    let (_, retry) = q.resume(&id, true).await.unwrap();
    let first = &retry.job.execution_plan(now_ms()).unwrap().archives[0];
    assert!(first.refresh);
    assert_eq!(first.alternatives.len(), 2);
    for url in std::iter::once(&first.url).chain(&first.alternatives) {
        let mut next = first.clone();
        next.url = more_files::bitget_part(url, 2).unwrap();
        assert!(next.refresh);
    }
    q.edit(id.clone(), Edit::Pause).await.unwrap();
    drop(retry);
    q.save().await.unwrap();
    drop(q);
    let q = Queue::open(dir.path()).unwrap();
    let (_, resumed) = q.resume(&id, false).await.unwrap();
    assert!(resumed.job.execution_plan(now_ms()).unwrap().archives[0].refresh);
}

#[test]
fn promotion_charges_only_wait_time_and_rotates_at_checkpoints() {
    let q = Queue::configured().unwrap();
    let first = submit(&q, Priority::Low, false).unwrap();
    let second = submit(&q, Priority::Low, false).unwrap();
    let normal = submit(&q, Priority::Normal, false).unwrap();
    {
        let mut entries = q.entries.lock().unwrap();
        for entry in &mut entries[..2] {
            entry.queued_at -= Duration::from_secs(2 * PROMOTE_SECS);
        }
    }
    let high = submit(&q, Priority::High, false).unwrap();
    // One already-promoted waiter is ahead. The running Low job loses
    // its old age and cannot jump back ahead of the new High job.
    assert!(first.yield_to_waiter());
    assert_eq!(second.view().unwrap()["state"], "running");
    assert_eq!(high.view().unwrap()["position"], 1);
    assert!(second.yield_to_waiter());
    assert_eq!(high.view().unwrap()["state"], "running");
    assert_eq!(normal.view().unwrap()["position"], 1);
    assert!(!high.yield_to_waiter());
    // A waiting Normal gets its turn even if new High jobs keep arriving.
    q.entries.lock().unwrap()[2].queued_at -= Duration::from_secs(PROMOTE_SECS);
    let later = submit(&q, Priority::High, false).unwrap();
    assert!(high.yield_to_waiter());
    assert_eq!(normal.view().unwrap()["state"], "running");
    assert_eq!(later.view().unwrap()["position"], 1);
    assert!(normal.yield_to_waiter());
    assert_eq!(later.view().unwrap()["state"], "running");
}

#[test]
fn checkpoint_yields_to_a_higher_priority_and_keeps_lower_jobs_waiting() {
    let q = Queue::configured().unwrap();
    let current = submit(&q, Priority::Normal, false).unwrap();
    let low = submit(&q, Priority::Low, true).unwrap();
    assert!(!current.yield_to_waiter());
    let urgent = submit(&q, Priority::High, true).unwrap();
    assert!(current.yield_to_waiter());
    assert_eq!(urgent.view().unwrap()["state"], "running");
    assert_eq!(current.view().unwrap()["position"], 1);
    drop(urgent);
    assert_eq!(current.view().unwrap()["state"], "running");
    assert_eq!(low.view().unwrap()["position"], 1);
}

#[tokio::test]
async fn queued_kline_shares_an_unpinned_cut_but_not_a_previous_close() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::open(dir.path()).unwrap();
    let _active = submit(&queue, Priority::Normal, true).unwrap();
    // Recreate admission during the open minute without relying on a timer.
    let cut = 1_746_489_600_000;
    let admitted = cut + 1;
    let plan = Request {
        priority: Priority::Low,
        conversion: Conversion::Sequential,
        source: Some(Kind::Samples),
        exchange: "binance".into(),
        market: Market::Spot,
        feed: Feed::Kline,
        kline_interval: None,
        symbol: "BTCUSDT".into(),
        from_ms: cut - 60_000,
        to_ms: Some(admitted),
        after_id: None,
    }
    .plan(admitted)
    .unwrap();
    let job = queue.make_job(
        &plan,
        false,
        "0000000000000000-1".into(),
        admitted,
        None,
        false,
    );
    queue.entries.lock().unwrap().push(Entry {
        job: job.clone(),
        priority: plan.request.priority,
        queued_at: Instant::now(),
        state: State::Queued,
    });
    let (same, skipped) = queue.submit_background(&plan).unwrap();
    assert_eq!(same["id"], job.id);
    assert_eq!(same["reused"], true);
    assert!(skipped.is_none());

    job.effective_to_ms.store(cut, Relaxed);
    assert!(job.matches_cutoff(admitted, true));
    let (fresh, slot) = queue.submit_background(&plan).unwrap();
    assert_ne!(fresh["id"], job.id);
    assert!(slot.is_some());
}

#[tokio::test]
async fn kline_jobs_match_only_the_same_interval_and_wait_for_pause_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::open(dir.path()).unwrap();
    let mut plan = Request {
        priority: Priority::Low,
        conversion: Conversion::Sequential,
        source: Some(Kind::Samples),
        exchange: "binance".into(),
        market: Market::Spot,
        feed: Feed::Kline,
        kline_interval: None,
        symbol: "BTCUSDT".into(),
        from_ms: 1746403200000,
        to_ms: Some(1746489600000),
        after_id: None,
    }
    .plan(now_ms())
    .unwrap();
    let (first, permit) = queue.submit_background(&plan).unwrap();
    let first_permit = permit.unwrap();
    assert_eq!(first["kline_interval"], "1m");
    assert_eq!(
        first["filename"],
        "2025-05-05-binance-spot-BTCUSDT-kline-1m-samples.ndjson.gz"
    );
    let (same, skipped) = queue.submit_background(&plan).unwrap();
    assert_eq!(same["id"], first["id"]);
    assert_eq!(same["reused"], true);
    assert!(skipped.is_none());

    plan.request.kline_interval = Some("15m".into());
    plan.request.priority = Priority::High;
    let (other, second) = queue.submit_background(&plan).unwrap();
    assert_ne!(other["id"], first["id"]);
    assert_eq!(other["kline_interval"], "15m");
    assert_ne!(other["filename"], first["filename"]);
    assert!(first_permit.yield_to_waiter());
    let id = first["id"].as_str().unwrap();
    let response = queue.edit(id.into(), Edit::Pause).await.unwrap();
    assert_eq!(response["state"], "paused");
    assert_eq!(response["pausing"], true);
    assert_eq!(queue.detail(id).unwrap()["pausing"], true);
    assert!(queue.resume(id, false).await.is_err());
    assert!(
        queue
            .edit(id.into(), Edit::Priority(Priority::High))
            .await
            .is_err()
    );
    drop(first_permit);
    let paused = queue.detail(id).unwrap();
    assert_eq!(paused["state"], "paused");
    assert!(paused.get("pausing").is_none());
    queue
        .edit(id.into(), Edit::Priority(Priority::High))
        .await
        .unwrap();
    let (resumed, _slot) = queue.resume(id, false).await.unwrap();
    assert_eq!(resumed["state"], "queued");
    assert_eq!(resumed["kline_interval"], "1m");
    drop(second);
}
