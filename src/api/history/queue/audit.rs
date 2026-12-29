//! Optional archive comparisons use ordinary low-priority History jobs. The
//! result describes one execution-time period, never an entire subscription.
mod compare;
use super::{ApiError, App, Conversion, Priority, Request, State as JobState};
use crate::api::with_manifest;
use crate::{
    engine::ManifestView,
    exchange::archives::{Availability, DAY, Kind, MergeStrategy, merge_strategy},
    model::{Snapshot, Subscription, now_ms},
};
use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

const RETRY_MS: u64 = 30 * 60_000;

#[derive(Default)]
struct Latest {
    data: Value,
    // A manual subrange replaces the report but must not rearm daily downloads.
    auto_after: u64,
}

pub(super) struct Checks {
    automatic: bool,
    slot: Arc<Semaphore>,
    results: Mutex<BTreeMap<String, Latest>>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct Bounds {
    from_ms: Option<u64>,
    to_ms: Option<u64>,
}

fn previous_day(now: u64) -> Range<u64> {
    let end = now / DAY * DAY;
    end.saturating_sub(DAY)..end
}

fn supported(c: &Subscription, now: u64) -> bool {
    // The merge strategy only describes identity. The actual History planner
    // also validates the archive offer, market and instrument restrictions.
    // An unpublished file is still a supported source.
    c.feed.is_trade()
        && merge_strategy(&c.exchange, c.market, c.feed, Kind::Archive) == MergeStrategy::NativeId
        && request(c, previous_day(now)).plan(now).is_ok()
}

// Check both ends of the retained receipt span before downloading a full
// day. Interior gaps are deliberately allowed so the comparison can find them.
fn retained(view: &ManifestView, range: &Range<u64>, now: u64) -> bool {
    now.saturating_sub(range.start) < view.config.retention_ms()
        && view
            .windows
            .first()
            .is_some_and(|s| s.start_ms <= range.start)
        && view.windows.last().is_some_and(|s| s.end_ms >= range.end)
}

fn next_automatic(
    range: &Range<u64>,
    started: u64,
    finished: u64,
    result: &anyhow::Result<()>,
) -> u64 {
    if *range != previous_day(started) {
        return 0;
    }
    let midnight = range.end + DAY;
    if result.is_ok()
        || result
            .as_ref()
            .is_err_and(|error| error.is::<compare::Limit>())
    {
        midnight
    } else {
        finished.saturating_add(RETRY_MS).min(midnight)
    }
}

// Only fully enclosed, fully indexed windows give a known row count.
// Never reject a short manual range based on the containing day's size.
fn known_rows<'a>(windows: impl Iterator<Item = &'a Snapshot>, range: &Range<u64>) -> u64 {
    windows
        .filter(|s| {
            s.source_rows == Some(s.rows)
                && s.source_min_ms.is_some_and(|t| range.contains(&t))
                && s.source_max_ms.is_some_and(|t| range.contains(&t))
        })
        .fold(0u64, |total, s| total.saturating_add(s.rows))
}

fn request(c: &Subscription, range: Range<u64>) -> Request {
    Request {
        priority: Priority::Low,
        conversion: Conversion::Sequential,
        source: Some(Kind::Archive),
        exchange: c.exchange.clone(),
        market: c.market,
        symbol: c.symbol.clone(),
        feed: c.feed,
        kline_interval: None,
        from_ms: range.start,
        to_ms: Some(range.end),
        after_id: None,
    }
}
fn selected<'a>(
    view: &'a ManifestView,
    range: &'a Range<u64>,
) -> impl Iterator<Item = &'a Snapshot> {
    view.windows
        .iter()
        .filter(|s| s.source_overlap(range.start, range.end))
}

// Unrelated rotations must not invalidate a matching archived period.
fn stamp(view: &ManifestView, range: &Range<u64>) -> String {
    let mut h = Sha256::new();
    for s in selected(view, range) {
        h.update(s.start_ms.to_be_bytes());
        h.update(s.end_ms.to_be_bytes());
        h.update(s.sha256.as_deref().unwrap_or_default().as_bytes());
    }
    format!("{:x}", h.finalize())
}

fn unavailable(message: &str) -> ApiError {
    ApiError::new(StatusCode::CONFLICT, message)
}

impl Checks {
    pub(super) fn configured() -> anyhow::Result<Self> {
        let automatic = match std::env::var("TICKACHE_ARCHIVE_AUDIT").as_deref() {
            Ok("1") => true,
            Ok("0") | Err(std::env::VarError::NotPresent) => false,
            _ => anyhow::bail!("TICKACHE_ARCHIVE_AUDIT must be 0 or 1"),
        };
        Ok(Self {
            automatic,
            slot: Arc::new(Semaphore::new(1)),
            results: Mutex::default(),
        })
    }
    fn get(&self, id: &str) -> Option<Value> {
        self.results.lock().unwrap().get(id).map(|v| v.data.clone())
    }
    fn due(&self, id: &str, now: u64) -> bool {
        self.results
            .lock()
            .unwrap()
            .get(id)
            .is_none_or(|v| now >= v.auto_after)
    }
    fn store(&self, id: &str, report: Value, auto_after: u64) {
        let mut results = self.results.lock().unwrap();
        if !results.contains_key(id)
            && results.len() >= 64
            && let Some(old) = results
                .iter()
                .min_by_key(|(_, v)| v.data["started_ms"].as_u64())
                .map(|(k, _)| k.clone())
        {
            results.remove(&old);
        }
        let latest = results.entry(id.to_owned()).or_default();
        latest.data = report;
        latest.auto_after = latest.auto_after.max(auto_after);
    }
    pub(super) fn schedule(&self, app: &App) {
        if !self.automatic {
            return;
        }
        let state = app.clone();
        app.jobs.spawn(async move {
            let mut last = String::new();
            loop {
                tokio::select! {
                    _=state.stop.cancelled()=>break,
                    _=tokio::time::sleep(Duration::from_secs(60))=>{}
                }
                let queue = &state.history;
                if !queue.is_ready()
                    || queue.pressure() != 0
                    || queue.audit.slot.available_permits() == 0
                    || queue
                        .entries
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|e| !matches!(e.state, JobState::Finished { .. } | JobState::Paused))
                {
                    continue;
                }
                let mut ids = state.engine.recorded_trades().await;
                let start = ids.partition_point(|s| s <= &last);
                ids.rotate_left(start);
                for id in ids {
                    if state.stop.is_cancelled() {
                        break;
                    }
                    if begin(&state, &id, Bounds::default(), state.stop.clone(), true)
                        .await
                        .is_ok()
                    {
                        last = id;
                        break;
                    }
                }
            }
        });
    }
}

pub(in crate::api) async fn status(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let previous = app.history.audit.get(&id);
    let automatic = app.history.audit.automatic;
    with_manifest(&app.engine, &id, move |view| {
        let compatible = supported(&view.config, now_ms());
        let mut data = previous.unwrap_or_else(|| {
            json!({
                "id":view.config.id(), "state": if compatible {"unchecked"} else {"unverifiable"}
            })
        });
        if let (Some(old), Some(start), Some(end)) = (
            data["selection"].as_str(),
            data["from_ms"].as_u64(),
            data["to_ms"].as_u64(),
        ) && old != stamp(&view, &(start..end))
        {
            data["state"] = json!("stale");
        }
        data["automatic"] = json!(automatic);
        data["supported"] = json!(compatible);
        Ok(Json(data))
    })
    .await
}

pub(in crate::api) async fn submit(
    State(app): State<App>,
    Path(id): Path<String>,
    Extension(revoked): Extension<CancellationToken>,
    bounds: Result<Json<Bounds>, axum::extract::rejection::JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(bounds) = bounds.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Use a JSON object with optional from_ms and to_ms",
        )
    })?;
    let task = app.clone();
    app.jobs
        .spawn(async move {
            let result = begin(&task, &id, bounds, revoked, false).await?;
            Ok((StatusCode::ACCEPTED, Json(result)))
        })
        .await
        .map_err(anyhow::Error::from)?
}

async fn begin(
    app: &App,
    id: &str,
    bounds: Bounds,
    revoked: CancellationToken,
    automatic: bool,
) -> Result<Value, ApiError> {
    let q = &app.history;
    q.ensure_ready()?;
    let slot = q
        .audit
        .slot
        .clone()
        .try_acquire_owned()
        .map_err(|_| unavailable("An archive check is already active"))?;
    let now = now_ms();
    if automatic && !q.audit.due(id, now) {
        return Err(unavailable("This period has already been checked"));
    }
    let (input, range, local) = with_manifest(&app.engine, id, move |view| {
        let c = &view.config;
        if automatic && !retained(&view, &previous_day(now), now) {
            return Err(unavailable(
                "The previous UTC day is outside the sealed cache",
            ));
        }
        if !supported(c, now) {
            return Err(unavailable(
                "No compatible public trade archive with matching live IDs",
            ));
        }

        let range = match (bounds.from_ms, bounds.to_ms) {
            (Some(a), Some(b)) if b > a && b - a <= DAY => a..b,
            (None, None) => previous_day(now),
            _ => {
                return Err(ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "Use both UTC bounds for at most one day, or omit both",
                ));
            }
        };
        if range.end > now / c.interval_ms() * c.interval_ms()
            || selected(&view, &range).next().is_none()
        {
            return Err(unavailable(
                "No matching closed receipts or the requested period is still open",
            ));
        }
        let input = request(c, range.clone());
        let local = known_rows(view.windows.iter(), &range);
        Ok((input, range, local))
    })
    .await?;
    let mut plan = input
        .clone()
        .plan(now)
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, e.to_string()))?;
    plan.guard_okx(now, false)
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, e.to_string()))?;
    if plan
        .archives
        .iter()
        .any(|f| f.status == Availability::Missing)
    {
        return Err(unavailable(
            "At least one required exchange file has not closed yet",
        ));
    }
    if let Err(limit) = compare::capacity(local, 0, 0, q.resources.scratch()) {
        let message = limit.to_string();
        if automatic {
            let finished = now_ms();
            q.audit.store(
                id,
                json!({"id":id, "state":"failed", "started_ms":now, "finished_ms":finished,
                    "from_ms":range.start, "to_ms":range.end, "error":message}),
                next_automatic(&range, now, finished, &Err(limit.into())),
            );
        }
        return Err(unavailable(&message));
    }
    let (_, Json(job)) = super::super::jobs::submit(
        State(app.clone()),
        Extension(revoked.clone()),
        Ok(Json(input)),
    )
    .await?;
    let mut report = json!({"id":id,"state":"queued","started_ms":now,"job_id":job["id"],
        "from_ms":range.start,"to_ms":range.end});
    q.audit.store(id, report.clone(), 0);
    let response = report.clone();
    let task = app.clone();
    let id = id.to_string();
    app.jobs.spawn(async move {
        let _slot: OwnedSemaphorePermit = slot;
        let result = check(&task, &id, range.clone(), &revoked, &mut report, automatic).await;
        let finished = now_ms();
        let next = next_automatic(&range, now, finished, &result);
        if let Err(error) = result {
            tracing::warn!(%error,stream=%id,"Archive check stopped");
            report["state"] = json!("failed");
            report["error"] = match error.downcast_ref::<compare::Limit>() {
                Some(limit) => json!(limit.to_string()),
                None => json!(
                    "Archive check could not finish. Review the History job, cache and disk limits."
                ),
            };
        }
        report["finished_ms"] = json!(finished);
        task.history.audit.store(&id, report, next);
    });
    Ok(response)
}

async fn check(
    app: &App,
    id: &str,
    range: Range<u64>,
    revoked: &CancellationToken,
    report: &mut Value,
    automatic: bool,
) -> anyhow::Result<()> {
    let job_id = report["job_id"].as_str().unwrap().to_string();
    let (job, file) = loop {
        tokio::select! {
            _=app.stop.cancelled()=>anyhow::bail!("Service stopping"),
            _=revoked.cancelled()=>anyhow::bail!("Access revoked"),
            _=tokio::time::sleep(Duration::from_millis(500))=>{}
        }
        let list = app.history.entries.lock().unwrap();
        let e = list
            .iter()
            .find(|e| e.job.id == job_id)
            .ok_or_else(|| anyhow::anyhow!("Export removed"))?;
        match &e.state {
            JobState::Finished {
                result: Ok(file), ..
            } => break (e.job.clone(), file.clone()),
            JobState::Finished {
                result: Err(error), ..
            } if error.status == Some(StatusCode::PAYLOAD_TOO_LARGE.as_u16()) => {
                return Err(compare::Limit::Archive.into());
            }
            JobState::Paused | JobState::Pausing | JobState::Finished { result: Err(_), .. } => {
                anyhow::bail!("History export not available")
            }
            _ => {}
        }
    };
    let period = range.clone();
    let selection = with_manifest(&app.engine, id, move |view| {
        if automatic && !retained(&view, &period, now_ms()) {
            return Ok(None);
        }
        let windows = selected(&view, &period).cloned().collect::<Vec<_>>();
        Ok(Some((stamp(&view, &period), windows)))
    })
    .await
    .map_err(|_| anyhow::anyhow!("Stream unavailable"))?;
    let Some((mark, windows)) = selection else {
        // The job waited long enough for the receipt horizon to expire.
        report["state"] = json!("stale");
        return Ok(());
    };
    anyhow::ensure!(!windows.is_empty(), "Sealed windows expired");
    report["selection"] = json!(mark);
    report["state"] = json!("checking");
    app.history.audit.store(id, report.clone(), 0);
    let dir = app.engine.stream_dir(id);
    let stop = app.stop.child_token();
    let cancelled = stop.clone();
    let worker = app.clone();
    let task = tokio::task::spawn_blocking(move || {
        compare::compare(&worker, &job, &file, &dir, &windows, range, stop)
    });
    tokio::pin!(task);
    let counts = tokio::select! {
        result = &mut task => result??,
        _ = revoked.cancelled() => {
            cancelled.cancel();
            let _ = task.await;
            anyhow::bail!("Access revoked")
        }
    };
    report["state"] = json!(counts.outcome());
    report["counts"] = serde_json::to_value(counts)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exchange::recorded_trades,
        model::{Feed, IdPolicy, Market},
        storage::Store,
    };

    #[test]
    fn daily_check_requires_retention_and_sealed_receipt_span() -> anyhow::Result<()> {
        let trades = recorded_trades();
        let end = (trades[0].received_ms / DAY + 1) * DAY;
        let now = end + DAY / 2;
        let range = previous_day(now);
        for minutes in [15, 1440] {
            let config = Subscription {
                exchange: "binance".into(),
                market: Market::Futures,
                symbol: "SOLUSDT".into(),
                feed: Feed::Trades,
                kline_interval: None,
                interval_minutes: minutes,
                retention_hours: 48,
                depth: None,
                update_ms: None,
            };
            let root = tempfile::tempdir()?;
            let mut store = Store::open(root.path(), &config, range.start, IdPolicy::Sequential)?;
            store.append(&trades[0])?;
            store.tick(end)?;
            let mut view = ManifestView {
                config,
                version: 0,
                windows: store.snapshots().to_vec().into(),
                expired: Default::default(),
            };
            // A single overlapping receipt is still available to a manual check.
            assert_eq!(selected(&view, &range).count(), 1);
            assert_eq!(known_rows(view.windows.iter(), &range), 1);
            // A manual request can exclude part of a file. Even a very
            // large window is not a lower bound unless fully enclosed.
            let mut window = view.windows[0].clone();
            let stamp = trades[0].trade_ms;
            assert_eq!(known_rows([&window].into_iter(), &(stamp..stamp + 1)), 1);
            assert_eq!(known_rows([&window].into_iter(), &(stamp - 1..stamp)), 0);
            window.source_rows = None;
            assert_eq!(known_rows([&window].into_iter(), &range), 0);
            assert_eq!(retained(&view, &range, now), minutes == 1440);
            // A daily file can outlive the start of the retention horizon.
            view.config.retention_hours = 24;
            assert!(!retained(&view, &range, now));
        }
        Ok(())
    }

    #[test]
    fn daily_check_survives_expiry_and_manual_reports_without_rearming() -> anyhow::Result<()> {
        let checks = Checks::configured()?;
        let now = recorded_trades()[0].received_ms / DAY * DAY + DAY;
        let range = previous_day(now);
        let stream = "binance-futures-SOLUSDT-trades";
        let transient = Err(anyhow::anyhow!("Temporary disk pressure"));
        let failed = next_automatic(&range, now, now + 60_000, &transient);
        checks.store(stream, json!({"state":"failed"}), failed);
        assert!(!checks.due(stream, now + RETRY_MS));
        assert!(checks.due(stream, now + RETRY_MS + 60_000));
        let done = next_automatic(&range, now, now + 2 * RETRY_MS, &Ok(()));
        checks.store(stream, json!({"state":"incomplete"}), done);
        let manual = next_automatic(&(range.start..range.start + 60_000), now, now, &Ok(()));
        checks.store(stream, json!({"state":"stale"}), manual);
        assert!(!checks.due(stream, now + DAY - 1));
        assert!(checks.due(stream, now + DAY));
        Ok(())
    }

    #[test]
    fn permanent_size_limits_suppress_daily_retries_only_for_the_full_day() {
        let now = recorded_trades()[0].received_ms / DAY * DAY + DAY;
        let range = previous_day(now);
        let short = range.start..range.start + 60_000;
        for reason in [
            compare::Limit::Rows,
            compare::Limit::Scratch,
            compare::Limit::Archive,
        ] {
            let result = Err(anyhow::Error::new(reason).context("Daily comparison"));
            assert_eq!(
                next_automatic(&range, now, now + 60_000, &result),
                now + DAY
            );
            assert_eq!(next_automatic(&short, now, now + 60_000, &result), 0);
        }
    }
}
