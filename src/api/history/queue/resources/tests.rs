use super::super::{Queue, tests::submit};
use super::*;
use crate::{api::App, exchange::archives::Priority, files::Tokens, metrics};
use tokio::time::{sleep, timeout};

#[test]
fn concurrent_conversion_shares_one_budget_and_yields_under_load() {
    let resources = Resources::new(Arc::new(Policy::load(std::path::Path::new("")).unwrap()));
    resources.policy.adjust(|budget| {
        budget.download_bytes_per_second = 4096;
        budget.cpu_percent = 40;
    });
    let start = Instant::now() + Duration::from_secs(1);
    let burst = Duration::from_millis(2);
    assert_eq!(resources.limits().input_rate, 4096);
    assert_eq!(
        resources.cpu_deadline(start, burst) - start,
        Duration::from_millis(3)
    );
    assert_eq!(
        resources.cpu_deadline(start, burst) - start,
        Duration::from_millis(8)
    );
    resources.record_pressure(Instant::now(), 2);
    let resumed = start + Duration::from_secs(1);
    assert_eq!(resources.limits().input_rate, 1024);
    assert_eq!(
        resources.cpu_deadline(resumed, burst) - resumed,
        Duration::from_millis(18)
    );
    resources.record_pressure(Instant::now(), 3);
    let held = resources.limits();
    assert_eq!((held.input_rate, held.cpu_percent), (0, 0));
}

#[tokio::test]
async fn stale_probe_holds_input_and_conversion_and_reports_the_same_limits() -> Result<()> {
    let mut queue = Queue::configured()?;
    let r = Arc::get_mut(&mut Arc::get_mut(&mut queue).unwrap().resources).unwrap();
    r.started -= Engine::HISTORY_PRESSURE_TIMEOUT;
    r.record_pressure(r.started, 0);
    let slot = submit(&queue, Priority::Normal, true).unwrap();
    let report = &queue.list()["limits"];
    assert_eq!(report["pressure"], "critical");
    assert!(report["pressure_age_ms"].as_u64().unwrap() >= 3000);
    assert_eq!(report["throttled"], true);
    assert_eq!(report["effective_download_bps"], 0);
    assert_eq!(report["effective_cpu_percent"], 0);
    assert_eq!(report["output_bps"], queue.delivery.rate(3));
    assert!(futures_util::poll!(std::pin::pin!(slot.job.wait_input())).is_pending());
    queue.resources.record_pressure(Instant::now(), 2);
    assert_eq!(
        slot.job.wait_input().await,
        queue.resources.limits().input_rate
    );
    assert_eq!(queue.list()["limits"]["pressure"], "high");
    queue.resources.record_pressure(Instant::now(), 3);
    let mut waiting = std::pin::pin!(slot.job.wait_input());
    assert!(futures_util::poll!(&mut waiting).is_pending());
    slot.job.cancel.cancel();
    assert_eq!(waiting.await, 0);
    Ok(())
}

#[tokio::test]
async fn preflight_holds_each_batch_without_spending_its_timeout() -> Result<()> {
    use crate::api::history::probe_batch;
    use tokio_util::sync::CancellationToken;

    let queue = Queue::configured()?;
    let slot = submit(&queue, Priority::Normal, true).unwrap();
    let stop = CancellationToken::new();
    let revoked = CancellationToken::new();
    let mut budget = Duration::from_millis(50);
    // No competing job or priority hand-off. Only pressure changes.
    for _ in 0..2 {
        queue.resources.record_pressure(Instant::now(), 3);
        let mut held = std::pin::pin!(probe_batch(
            &stop,
            &revoked,
            &slot,
            &mut budget,
            std::future::ready(Ok(()))
        ));
        assert!(futures_util::poll!(&mut held).is_pending());
        queue.resources.record_pressure(Instant::now(), 0);
        held.await.unwrap();
    }
    assert!(!budget.is_zero());
    queue.resources.record_pressure(Instant::now(), 3);
    for code in [
        StatusCode::UNAUTHORIZED,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::CONFLICT,
    ] {
        let stop = CancellationToken::new();
        let revoked = CancellationToken::new();
        let mut held = std::pin::pin!(probe_batch(
            &stop,
            &revoked,
            &slot,
            &mut budget,
            std::future::ready(Ok(()))
        ));
        assert!(futures_util::poll!(&mut held).is_pending());
        match code {
            StatusCode::UNAUTHORIZED => revoked.cancel(),
            StatusCode::SERVICE_UNAVAILABLE => stop.cancel(),
            _ => slot.job.cancel.cancel(),
        }
        assert_eq!(held.await.unwrap_err().0, code);
    }
    Ok(())
}

#[tokio::test]
async fn export_admission_rechecks_pressure_after_waiting_for_a_host() -> Result<()> {
    use crate::api::history::{client, cooldown};
    let queue = Queue::configured()?;
    let slot = submit(&queue, Priority::Normal, true).unwrap();
    let http = client(&queue).unwrap();
    let url = "https://data.binance.vision";
    let mut leases = Vec::new();
    for _ in 0..cooldown::PER_HOST {
        leases.push(queue.cooldowns.acquire(url).await.unwrap());
    }
    let mut attempt = std::pin::pin!(http.acquire(url, &slot.job));
    assert!(futures_util::poll!(&mut attempt).is_pending());
    queue.resources.record_pressure(Instant::now(), 3);
    leases.pop();
    assert!(futures_util::poll!(&mut attempt).is_pending());
    // An interactive listing can still use the slot while the export waits.
    let listing = timeout(Duration::from_secs(1), queue.cooldowns.acquire(url))
        .await?
        .unwrap();
    drop(listing);
    queue.resources.record_pressure(Instant::now(), 0);
    drop(timeout(Duration::from_secs(1), attempt).await?.unwrap());
    queue.resources.record_pressure(Instant::now(), 3);
    let mut retry = std::pin::pin!(http.acquire(url, &slot.job));
    assert!(futures_util::poll!(&mut retry).is_pending());
    slot.job.cancel.cancel();
    assert_eq!(retry.await.unwrap_err().0, StatusCode::CONFLICT);
    Ok(())
}

#[test]
fn preflight_clock_counts_only_admitted_time_across_holds_and_stale_samples() {
    let start = Instant::now();
    let mut clock = PreflightClock {
        accrued: Duration::ZERO,
        since: start,
        until: None,
    };
    let active = Duration::from_millis(17);
    let held = Duration::from_secs(60);
    clock.sample(start + active, 3);
    clock.sample(start + active + held, 3);
    let resumed = start + active + held * 2;
    assert_eq!(clock.elapsed(resumed), active);
    clock.sample(resumed, 2);
    assert_eq!(clock.elapsed(resumed + active), active * 2);
    let before = active + Engine::HISTORY_PRESSURE_TIMEOUT;
    assert_eq!(clock.elapsed(resumed + held), before);
    clock.sample(resumed + held, 0);
    assert_eq!(clock.elapsed(resumed + held + active), before + active);
}

#[tokio::test]
async fn preflight_excludes_a_hold_between_attempts() -> Result<()> {
    use crate::api::history::{client, probe_batch};
    use tokio_util::sync::CancellationToken;
    let queue = Queue::configured()?;
    let slot = submit(&queue, Priority::Normal, true).unwrap();
    let http = client(&queue).unwrap();
    let stop = CancellationToken::new();
    let revoked = CancellationToken::new();
    let url = "https://www.okx.com";
    let mut remaining = Duration::from_millis(50);
    let attempts = async {
        drop(http.acquire(url, &slot.job).await?);
        queue.resources.record_pressure(Instant::now(), 3);
        drop(http.acquire(url, &slot.job).await?);
        Ok(())
    };
    let mut batch = std::pin::pin!(probe_batch(
        &stop,
        &revoked,
        &slot,
        &mut remaining,
        attempts
    ));
    assert!(futures_util::poll!(&mut batch).is_pending());
    assert!(
        timeout(Duration::from_millis(150), &mut batch)
            .await
            .is_err()
    );
    queue.resources.record_pressure(Instant::now(), 0);
    timeout(Duration::from_secs(1), batch).await?.unwrap();
    Ok(())
}

#[tokio::test]
async fn probes_continue_while_the_index_writer_is_blocked() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let queue = Queue::open(dir.path())?;
    let app = App {
        history: queue.clone(),
        engine: Arc::new(Engine::load(dir.path().to_owned(), Default::default()).await?),
        tokens: Arc::new(Tokens::load(dir.path())?),
        host: metrics::monitor(dir.path().to_owned()),
        started: Instant::now(),
        control: tokio::sync::mpsc::channel(1).0,
        jobs: tokio_util::task::TaskTracker::new(),
        stop: tokio_util::sync::CancellationToken::new(),
    };
    let (locked, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let writer = queue.clone();
    let blocker = tokio::task::spawn_blocking(move || {
        let _lock = writer.persist_lock.lock().unwrap();
        let _ = locked.send(());
        let _ = blocked.recv();
    });
    ready.await?;
    queue.dirty.store(true, Relaxed);
    queue.start_cleanup(&app);
    let sample = || queue.resources.pressure.load(Relaxed) >> 2;
    let first = sample();
    assert!(first > 0);
    timeout(Duration::from_secs(2), async {
        while sample() == first {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    assert!(queue.dirty.load(Relaxed));
    drop(release);
    blocker.await?;
    timeout(Duration::from_secs(2), async {
        while queue.dirty.load(Relaxed) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    app.stop.cancel();
    // commit() clears dirty before writing. Do not remove the temporary
    // directory until the blocking writer has actually finished.
    tokio::task::spawn_blocking(move || drop(queue.persist_lock.lock().unwrap())).await?;
    app.engine.shutdown().await
}
