use super::*;
use crate::{
    exchange::archives::Kind,
    model::{Feed, Market},
};

fn submit(q: &Arc<Queue>, priority: Priority, direct: bool) -> Result<Permit, ApiError> {
    let plan = Request {
        priority,
        conversion: Conversion::Sequential,
        source: Some(Kind::Archive),
        exchange: "binance".into(),
        market: Market::Futures,
        feed: Feed::OpenInterest,
        symbol: "SOLUSDT".into(),
        from_ms: 1746403200000,
        to_ms: Some(1746489600000),
    }
    .plan(now_ms())
    .unwrap();
    q.submit(&plan, direct)
}

#[test]
fn cancelled_worker_releases_slot_only_after_teardown() {
    let q = Queue::configured().unwrap();
    let running = submit(&q, Priority::Low, true).unwrap();
    let worker = running.clone();
    let next = submit(&q, Priority::Low, false).unwrap();
    let high = submit(&q, Priority::High, true).unwrap();
    assert_eq!(next.view().unwrap()["position"], 2);
    assert_eq!(
        q.priority(&next.job.id, Priority::High).unwrap()["position"],
        1
    );
    assert_eq!(high.view().unwrap()["position"], 2);
    q.remove(&running.job.id).unwrap();
    assert!(worker.job.cancel.is_cancelled());
    drop(running);
    assert_eq!(next.view().unwrap()["state"], "queued");
    drop(worker);
    assert_eq!(next.view().unwrap()["state"], "running");
    q.remove(&high.job.id).unwrap();
    drop(high);
    assert_eq!(q.list()["jobs"].as_array().unwrap().len(), 1);
    q.remove(&next.job.id).unwrap();
    drop(next);
    assert_eq!(q.list()["jobs"], json!([]));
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
        Err(ApiError(StatusCode::TOO_MANY_REQUESTS, _))
    ));
    {
        let entries = q.entries.lock().unwrap();
        let low = &entries[1];
        for level in 0..=3 {
            let when = low.job.created + Duration::from_secs(level * PROMOTE_SECS);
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

#[test]
fn bounded_results_and_disk_reservations_follow_the_last_reader() {
    let q = Queue::configured().unwrap();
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
        Err(ApiError(StatusCode::INSUFFICIENT_STORAGE, _))
    ));
    output.grow(1).unwrap();
    drop(raw);
    job.finish(Ok(Arc::new(Artifact {
        file: tempfile::tempfile().unwrap(),
        length: 0,
        filename: job.job.filename.clone(),
        _storage: Arc::new(Mutex::new(output)),
    })));
    drop(job);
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
        q.pause(&id).unwrap();
        q.priority(&id, Priority::High).unwrap();
        drop(waiting);
        q.save().await.unwrap();
    }
    let q = Queue::open(dir.path()).unwrap();
    assert_eq!(q.list()["jobs"].as_array().unwrap().len(), 1);
    let job = q.detail(&id).unwrap();
    assert_eq!(job["state"], "paused");
    assert_eq!(job["priority"], "high");
    let (_, running) = q.resume(&id, false).unwrap();
    assert_eq!(running.view().unwrap()["state"], "running");
    q.remove(&id).unwrap();
    drop(running);
    q.save().await.unwrap();
    assert_eq!(Queue::open(dir.path()).unwrap().list()["jobs"], json!([]));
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
fn checkpoint_yields_only_to_a_higher_priority() {
    let q = Queue::configured().unwrap();
    let current = submit(&q, Priority::Normal, false).unwrap();
    let low = submit(&q, Priority::Low, true).unwrap();
    assert!(!current.yield_to_higher_priority());
    let urgent = submit(&q, Priority::High, true).unwrap();
    assert!(current.yield_to_higher_priority());
    assert_eq!(urgent.view().unwrap()["state"], "running");
    assert_eq!(current.view().unwrap()["position"], 1);
    drop(urgent);
    assert_eq!(current.view().unwrap()["state"], "running");
    assert_eq!(low.view().unwrap()["position"], 1);
}
