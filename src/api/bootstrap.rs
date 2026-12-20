//! Plan catch-up from sealed receipt windows. No exchange requests or export jobs.
use super::{ApiError, App};
use crate::{
    exchange::{
        archives::{Availability, Conversion, DAY, Kind, Priority, Request},
        history_trades,
    },
    model::{Reconciliation, Snapshot, Subscription, TimeBasis, now_ms},
};
use axum::{
    Json,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const MAX_RANGE: u64 = 30 * DAY;
const EARLIEST: u64 = 1_483_228_800_000; // Exchange history starts in 2017.

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Bounds {
    from_ms: Option<u64>,
    to_ms: Option<u64>,
}

#[derive(Clone, Copy, Serialize, Debug, PartialEq, Eq)]
struct Span {
    from_ms: u64,
    to_ms: u64,
}

fn invalid() -> ApiError {
    ApiError::new(
        StatusCode::BAD_REQUEST,
        "Use up to 30 days in UTC milliseconds with 2017-01-01 <= from_ms < to_ms <= now",
    )
}

impl Bounds {
    fn resolve(self, now: u64) -> Result<Span, ApiError> {
        let to_ms = self.to_ms.unwrap_or(now);
        let earliest = to_ms.saturating_sub(MAX_RANGE).max(EARLIEST);
        let from_ms = self.from_ms.unwrap_or(earliest);
        if from_ms < earliest || from_ms >= to_ms || to_ms > now {
            return Err(invalid());
        }
        Ok(Span { from_ms, to_ms })
    }
}

fn push(ranges: &mut Vec<Span>, from_ms: u64, to_ms: u64) {
    if from_ms < to_ms {
        if let Some(last) = ranges.last_mut()
            && last.to_ms == from_ms
        {
            last.to_ms = to_ms;
        } else {
            ranges.push(Span { from_ms, to_ms });
        }
    }
}

// Copy only fixed-size metadata while holding the stream's cache lock.
struct Window {
    start: u64,
    end: u64,
    partial: bool,
    warning: bool,
    gaps: u64,
    pending: usize,
    recovered: u64,
}

fn window(s: &Snapshot) -> Window {
    Window {
        start: s.start_ms,
        end: s.end_ms,
        partial: s.partial,
        warning: s.partial
            || s.gaps > 0
            || !s.interruptions.is_empty()
            || s.source_rows != Some(s.rows)
            || s.source_min_ms.is_none()
            || s.source_max_ms.is_none()
            || matches!(
                s.reconciliation,
                Some(Reconciliation::Partial | Reconciliation::Unrecoverable)
            ),
        gaps: s.gaps,
        pending: s.interruptions.len(),
        recovered: s.recovered,
    }
}

#[derive(Serialize)]
pub(super) struct Coverage {
    id: String,
    #[serde(flatten)]
    bounds: Span,
    time_basis: TimeBasis,
    snapshot_count: usize,
    partial_windows: usize,
    gaps: u64,
    pending_checks: usize,
    recovered: u64,
    covered_ranges: Vec<Span>,
    missing_ranges: Vec<Span>,
    warning_ranges: Vec<Span>,
    note: &'static str,
}

fn summarize(id: String, bounds: Span, windows: Vec<Window>) -> Coverage {
    let mut report = Coverage {
        id,
        bounds,
        time_basis: TimeBasis::ReceivedMs,
        snapshot_count: windows.len(),
        partial_windows: 0,
        gaps: 0,
        pending_checks: 0,
        recovered: 0,
        covered_ranges: vec![],
        missing_ranges: vec![],
        warning_ranges: vec![],
        note: "Covered means a sealed receipt window exists. Missing can include empty, expired or open windows. Counts cover whole matching windows. Neither coverage nor zero known gaps proves complete exchange data.",
    };
    let mut next = bounds.from_ms;
    for w in windows {
        let start = w.start.max(bounds.from_ms);
        let end = w.end.min(bounds.to_ms);
        push(&mut report.missing_ranges, next, start);
        push(&mut report.covered_ranges, start, end);
        if w.warning {
            push(&mut report.warning_ranges, start, end);
        }
        report.partial_windows += usize::from(w.partial);
        report.gaps = report.gaps.saturating_add(w.gaps);
        report.pending_checks += w.pending;
        report.recovered = report.recovered.saturating_add(w.recovered);
        next = end;
    }
    push(&mut report.missing_ranges, next, bounds.to_ms);
    report
}

async fn inspect(
    app: &App,
    id: String,
    query: Result<Query<Bounds>, QueryRejection>,
    now: u64,
) -> Result<(Subscription, Coverage), ApiError> {
    let bounds = query.map_err(|_| invalid())?.0.resolve(now)?;
    let cfg = app.engine.stream_config(&id).await?;
    if !cfg.feed.is_trade() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Select trades or agg_trades",
        ));
    }
    let (_, _, windows) = app
        .engine
        .snapshots(
            &id,
            bounds.from_ms,
            bounds.to_ms,
            TimeBasis::ReceivedMs,
            window,
        )
        .await?;
    Ok((cfg, summarize(id, bounds, windows)))
}

pub(super) async fn coverage(
    State(app): State<App>,
    Path(id): Path<String>,
    query: Result<Query<Bounds>, QueryRejection>,
) -> Result<Json<Coverage>, ApiError> {
    Ok(Json(inspect(&app, id, query, now_ms()).await?.1))
}

#[derive(Serialize)]
pub(super) struct Bootstrap {
    coverage: Coverage,
    live_path: String,
    open_path: String,
    snapshots_path: String,
    archive_supported: bool,
    recent_supported: bool,
    history: Vec<Value>,
    note: String,
}

// A single file can contain thousands of disjoint warnings. Include the
// overlap between them rather than scheduling repeated reads of the same file.
fn needed(report: &Coverage, from: u64, to: u64) -> Option<Span> {
    if from >= to {
        return None;
    }
    let mut first = to;
    let mut last = from;
    for spans in [&report.missing_ranges, &report.warning_ranges] {
        let i = spans.partition_point(|r| r.to_ms <= from);
        let j = spans.partition_point(|r| r.from_ms < to);
        if i < j {
            first = first.min(spans[i].from_ms.max(from));
            last = last.max(spans[j - 1].to_ms.min(to));
        }
    }
    (first < last).then_some(Span {
        from_ms: first,
        to_ms: last,
    })
}

fn plan(cfg: &Subscription, coverage: Coverage, now: u64) -> Bootstrap {
    let Span { from_ms, to_ms } = coverage.bounds;
    // Use the same quote restrictions, file calendars and limits as History.
    // A closed calendar period still needs a real availability check.
    let source = |kind, start| {
        Request {
            exchange: cfg.exchange.clone(),
            market: cfg.market,
            symbol: cfg.symbol.clone(),
            feed: cfg.feed,
            source: Some(kind),
            priority: Priority::Low,
            conversion: Conversion::Sequential,
            from_ms: start,
            to_ms: Some(to_ms),
        }
        .plan(now)
    };
    let archive = source(Kind::Archive, from_ms);
    let recent_supported = source(Kind::Recent, from_ms.max(to_ms - DAY)).is_ok();
    let mut end = from_ms;
    let mut ranges = Vec::new();
    if let Ok(plan) = &archive {
        for file in &plan.archives {
            if file.status == Availability::Missing {
                continue;
            }
            end = file.end_ms.min(to_ms);
            if let Some(r) = needed(&coverage, file.start_ms, end) {
                push(&mut ranges, r.from_ms, r.to_ms);
            }
        }
    }
    let job = |source: Kind, priority: Priority, span: Span| {
        json!({
            "exchange":cfg.exchange, "market":cfg.market, "symbol":cfg.symbol, "feed":cfg.feed,
            "source":source, "priority":priority, "conversion":Conversion::Sequential,
            "from_ms":span.from_ms, "to_ms":span.to_ms
        })
    };
    let mut history = Vec::new();
    // Fetch the short-lived REST tail first. A latest-only page can move
    // while a large archive job runs.
    if recent_supported && let Some(r) = needed(&coverage, end.max(now - DAY), to_ms) {
        history.push(job(Kind::Recent, Priority::Normal, r));
    }
    history.extend(
        ranges
            .into_iter()
            .map(|r| job(Kind::Archive, Priority::Low, r)),
    );
    let mut note = String::from(
        "Buffer live first, read the provisional open window, then reconcile sealed and revised snapshots. Filter by trade_ms and deduplicate using reliable native IDs where available. History jobs are suggestions only. Some gaps can remain unfilled.",
    );
    if archive.is_ok() {
        note.push_str(" Check /history/archives before submitting archive jobs. If an archive is unpublished, use retained windows or recent trades where supported and retry the file later.");
    }
    if recent_supported {
        note.push_str(" Recent results can be empty or partial. ");
        note.push_str(history_trades::note(&cfg.exchange, cfg.market, cfg.feed));
    }
    let prefix = format!("/subscriptions/{}", coverage.id);
    Bootstrap {
        coverage,
        live_path: format!("{prefix}/live"),
        open_path: format!("{prefix}/open"),
        snapshots_path: format!(
            "{prefix}/snapshots?time_basis=source_ms&from_ms={from_ms}&to_ms={to_ms}"
        ),
        archive_supported: archive.is_ok(),
        recent_supported,
        history,
        note,
    }
}

pub(super) async fn bootstrap(
    State(app): State<App>,
    Path(id): Path<String>,
    query: Result<Query<Bounds>, QueryRejection>,
) -> Result<Json<Bootstrap>, ApiError> {
    let now = now_ms();
    let (cfg, report) = inspect(&app, id, query, now).await?;
    Ok(Json(plan(&cfg, report, now)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exchange::recorded_trades,
        model::{Feed, IdPolicy, Market},
        storage::Store,
    };

    fn stream() -> Subscription {
        Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        }
    }

    #[test]
    fn coverage_uses_clipped_sealed_intervals_and_flags_known_gaps() -> anyhow::Result<()> {
        let cfg = stream();
        let root = tempfile::tempdir()?;
        let trades = recorded_trades();
        let first = trades[0].received_ms / cfg.interval_ms() * cfg.interval_ms();
        let end = first + cfg.interval_ms();
        let bounds = Span {
            from_ms: first + 1,
            to_ms: end + 1,
        };
        let mut store = Store::open(root.path(), &cfg, first, IdPolicy::Sequential)?;
        store.append(&trades[0])?;
        store.append(&trades[2])?;
        assert!(store.snapshots().is_empty());
        let open = summarize(cfg.id(), bounds, vec![]);
        assert_eq!(open.missing_ranges, [bounds]);
        store.tick(end)?;
        let report = summarize(
            cfg.id(),
            bounds,
            store.snapshots().iter().map(window).collect(),
        );
        let closed = Span {
            from_ms: first + 1,
            to_ms: end,
        };
        assert_eq!(report.covered_ranges, [closed]);
        assert_eq!(report.warning_ranges, [closed]);
        assert_eq!(
            report.missing_ranges,
            [Span {
                from_ms: end,
                to_ms: end + 1
            }]
        );
        assert_eq!(report.gaps, 1);
        assert_eq!(needed(&report, first, end + 1), Some(bounds));
        Ok(())
    }

    #[test]
    fn thirty_day_bootstrap_only_suggests_valid_requests() -> anyhow::Result<()> {
        let now = recorded_trades()[0].received_ms;
        let bounds = Bounds::default().resolve(now).unwrap();
        assert_eq!(bounds.to_ms - bounds.from_ms, MAX_RANGE);
        let mut cfg = stream();
        cfg.feed = Feed::AggTrades;
        let result = plan(&cfg, summarize(cfg.id(), bounds, vec![]), now);
        assert!(result.archive_supported && result.recent_supported);
        assert_eq!(result.history.len(), 2);
        let cutoff = now / DAY * DAY;
        let tail = &result.history[0];
        assert_eq!(tail["source"], "recent");
        assert_eq!(tail["from_ms"], cutoff);
        assert_eq!(tail["to_ms"], now);
        let archive = &result.history[1];
        assert_eq!(archive["source"], "archive");
        assert_eq!(archive["from_ms"], bounds.from_ms);
        assert_eq!(archive["to_ms"], cutoff);
        for body in result.history {
            let q: Request = serde_json::from_value(body)?;
            assert_eq!(q.feed, Feed::AggTrades);
            assert!(q.plan(now)?.archives.iter().all(|a| a.end_ms <= now));
        }
        Ok(())
    }

    #[test]
    fn recent_only_does_not_hide_an_unfillable_gap() -> anyhow::Result<()> {
        let now = recorded_trades()[0].received_ms;
        let mut cfg = stream();
        cfg.exchange = "mexc".into();
        let bounds = Bounds::default().resolve(now).unwrap();
        let result = plan(&cfg, summarize(cfg.id(), bounds, vec![]), now);
        assert!(!result.archive_supported && result.recent_supported);
        assert_eq!(result.coverage.missing_ranges, [bounds]);
        assert_eq!(result.history.len(), 1);
        let job: Request = serde_json::from_value(result.history[0].clone())?;
        assert_eq!(job.source, Some(Kind::Recent));
        assert_eq!(job.window(), now - DAY..now);
        assert!(job.plan(now)?.archives.is_empty());
        assert!(
            result
                .note
                .contains(history_trades::note(&cfg.exchange, cfg.market, cfg.feed))
        );
        Ok(())
    }

    #[test]
    fn planner_respects_file_calendars_unsupported_sources_and_historical_end() {
        let now = recorded_trades()[0].received_ms;
        let mut cfg = stream();
        let bounds = Bounds::default().resolve(now).unwrap();
        cfg.exchange = "htx".into();
        let offset = 8 * 3_600_000;
        let cutoff = (now + offset) / DAY * DAY - offset;
        let jobs = plan(&cfg, summarize(cfg.id(), bounds, vec![]), now).history;
        assert_eq!(jobs.last().unwrap()["to_ms"], cutoff);

        cfg.exchange = "okx".into();
        cfg.feed = Feed::AggTrades;
        let unsupported = plan(&cfg, summarize(cfg.id(), bounds, vec![]), now);
        assert!(!unsupported.recent_supported && !unsupported.archive_supported);
        assert!(unsupported.history.is_empty());
        cfg.exchange = "mexc".into();
        cfg.feed = Feed::Trades;
        let historical = Span {
            from_ms: now - 2 * DAY,
            to_ms: now - DAY,
        };
        let old = plan(&cfg, summarize(cfg.id(), historical, vec![]), now);
        assert!(old.recent_supported && old.history.is_empty());
        for (from_ms, to_ms) in [
            (now, now),
            (now - MAX_RANGE - 1, now),
            (now, now + 1),
            (0, 1),
        ] {
            assert!(
                Bounds {
                    from_ms: Some(from_ms),
                    to_ms: Some(to_ms)
                }
                .resolve(now)
                .is_err()
            );
        }
    }
}
