//! Plan catch-up from sealed receipt windows. No exchange requests or export jobs.
use super::{ApiError, App};
use crate::{
    exchange::{
        archives::{
            Availability, Conversion, DAY, Kind, MergeStrategy, Priority, Request, merge_strategy,
        },
        history_trades,
    },
    model::{IdPolicy, Reconciliation, Snapshot, Subscription, TimeBasis, now_ms},
};
use axum::{
    Json,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const MAX_RANGE: u64 = 30 * DAY;
const EARLIEST: u64 = 1_483_228_800_000; // Exchange history starts in 2017.
// A minimum overlap, never an upper bound on delivery delay. Source extrema
// can widen the request well beyond this margin during an outage.
const OVERLAP_MS: u64 = 5_000;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Bounds {
    pub(super) from_ms: Option<u64>,
    pub(super) to_ms: Option<u64>,
}

#[derive(Clone, Copy, Serialize, Debug, PartialEq, Eq)]
pub(super) struct Span {
    pub(super) from_ms: u64,
    pub(super) to_ms: u64,
}

pub(super) fn invalid() -> ApiError {
    ApiError::new(
        StatusCode::BAD_REQUEST,
        "Use up to 30 days in UTC milliseconds with 2017-01-01 <= from_ms < to_ms <= now",
    )
}

impl Bounds {
    pub(super) fn resolve(self, now: u64) -> Result<Span, ApiError> {
        let to_ms = self.to_ms.unwrap_or(now);
        let earliest = to_ms.saturating_sub(MAX_RANGE).max(EARLIEST);
        let from_ms = self.from_ms.unwrap_or(earliest);
        if from_ms < earliest || from_ms >= to_ms || to_ms > now {
            return Err(invalid());
        }
        Ok(Span { from_ms, to_ms })
    }
}

pub(super) fn push(ranges: &mut Vec<Span>, from_ms: u64, to_ms: u64) {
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

// Project only the fixed-size metadata needed for the requested ranges.
struct Window {
    start: u64,
    end: u64,
    guard_start: bool,
    source_min: Option<u64>,
    source_max: Option<u64>,
    partial: bool,
    warning: bool,
    gaps: u64,
    pending: usize,
    recovered: u64,
}

pub(super) fn warning(s: &Snapshot) -> bool {
    s.partial
        || s.gaps > 0
        || !s.interruptions.is_empty()
        || s.source_rows != Some(s.rows)
        || s.source_min_ms.is_none()
        || s.source_max_ms.is_none()
        || matches!(
            s.reconciliation,
            Some(Reconciliation::Partial | Reconciliation::Unrecoverable)
        )
}

fn window(s: &Snapshot) -> Window {
    Window {
        start: s.start_ms,
        end: s.end_ms,
        guard_start: false,
        source_min: s.source_min_ms,
        source_max: s.source_max_ms,
        partial: s.partial,
        warning: warning(s),
        gaps: s.gaps,
        pending: s.interruptions.len(),
        recovered: s.recovered,
    }
}

#[derive(Serialize)]
pub(super) struct Coverage {
    id: String,
    manifest_version: String,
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
    #[serde(skip)]
    history_ranges: Vec<Span>,
    note: &'static str,
}

impl Coverage {
    // A trade executed just before a missing receipt window may belong to
    // that window. Include adjacent recorded exchange timestamps, including
    // ties, and clip to the requested exchange-time bounds. Repaired windows
    // can reach backwards across several previously added spans.
    fn repair(&mut self, from: u64, to: u64, left: Option<u64>, right: Option<u64>) {
        let mut start = from
            .saturating_sub(OVERLAP_MS)
            .min(left.unwrap_or(from))
            .max(self.bounds.from_ms);
        let mut end = to
            .saturating_add(OVERLAP_MS)
            .max(right.unwrap_or(to).saturating_add(1))
            .min(self.bounds.to_ms);
        while let Some(last) = self.history_ranges.last()
            && last.to_ms >= start
        {
            start = start.min(last.from_ms);
            end = end.max(last.to_ms);
            self.history_ranges.pop();
        }
        self.history_ranges.push(Span {
            from_ms: start,
            to_ms: end,
        });
    }
}

fn select(list: &[Snapshot], bounds: Span, sequential: bool, plan_history: bool) -> Vec<Window> {
    let first = list.partition_point(|s| s.end_ms <= bounds.from_ms);
    let end = list.partition_point(|s| s.start_ms < bounds.to_ms);
    // A host clock behind the exchange can put in-range trades into older
    // receipt windows. Repairs can make source maxima non-monotonic.
    let begin = if plan_history && first < end {
        list[..first]
            .iter()
            .position(|s| s.source_max_ms.is_some_and(|t| t >= bounds.from_ms))
            .unwrap_or(first)
    } else {
        first
    };
    // Source times need not be monotonic across repairs. Look through the
    // last delayed window and keep one successor to check the join. Plain
    // receipt coverage does not need the source-time lookahead.
    let stop = if plan_history && first < end {
        let tail = &list[end..];
        let delayed = tail
            .iter()
            .rposition(|s| s.source_min_ms.is_some_and(|t| t < bounds.to_ms))
            .map_or(0, |i| i + 1);
        end + (delayed + 1).min(tail.len())
    } else {
        end
    };
    (begin..stop)
        .map(|i| {
            let mut w = window(&list[i]);
            // Expiry can remove the receipt immediately before the cut.
            // An exchange clock ahead of this host can put in-range fills
            // into that missing file, even with a clean first surviving ID.
            w.guard_start = plan_history
                && i == first
                && first == begin
                && list[..i]
                    .last()
                    .is_none_or(|p| p.end_ms != w.start || warning(p));
            if sequential && !w.warning {
                w.warning = !super::continuity::continuous(list[..i].last(), &list[i]);
            }
            w
        })
        .collect()
}

fn summarize(id: String, bounds: Span, version: u128, windows: Vec<Window>) -> Coverage {
    // Neither source-time extension changes receipt coverage or gap totals.
    let split = windows.partition_point(|w| w.end <= bounds.from_ms);
    let (earlier, windows) = windows.split_at(split);
    let count = windows.partition_point(|w| w.start < bounds.to_ms);
    let mut report = Coverage {
        id,
        manifest_version: format!("{version:032x}"),
        bounds,
        time_basis: TimeBasis::ReceivedMs,
        snapshot_count: count,
        partial_windows: 0,
        gaps: 0,
        pending_checks: 0,
        recovered: 0,
        covered_ranges: vec![],
        missing_ranges: vec![],
        warning_ranges: vec![],
        history_ranges: vec![],
        note: "Covered means a sealed receipt window exists. Missing can include empty, expired or open windows. Counts cover whole matching windows. Neither coverage nor zero known gaps proves complete exchange data.",
    };
    // The upper trade timestamp is inclusive. Protect even a single trade
    // stamped exactly at the cut, including a gap just before a clean join.
    let mut right = windows
        .first()
        .filter(|w| w.guard_start && w.start <= bounds.from_ms)
        .and_then(|w| w.source_min);
    for (before, after) in earlier.iter().zip(earlier.iter().skip(1).chain(windows)) {
        if before.warning || before.end < after.start {
            right = right.max(before.source_max).max(after.source_min);
        }
    }
    if let Some(last) = right.filter(|&t| t >= bounds.from_ms) {
        report.repair(bounds.from_ms, bounds.from_ms, None, Some(last));
    }
    let mut next = bounds.from_ms;
    let mut previous = None;
    for (i, w) in windows[..count].iter().enumerate() {
        let start = w.start.max(bounds.from_ms);
        let end = w.end.min(bounds.to_ms);
        push(&mut report.missing_ranges, next, start);
        if next < start {
            report.repair(next, start, previous, w.source_min);
        }
        push(&mut report.covered_ranges, start, end);
        if w.warning {
            push(&mut report.warning_ranges, start, end);
            let left = previous.into_iter().chain(w.source_min).min();
            let right = w
                .source_max
                .into_iter()
                .chain(windows.get(i + 1).and_then(|next| next.source_min))
                .max();
            report.repair(start, end, left, right);
        }
        report.partial_windows += usize::from(w.partial);
        report.gaps = report.gaps.saturating_add(w.gaps);
        report.pending_checks += w.pending;
        report.recovered = report.recovered.saturating_add(w.recovered);
        next = end;
        previous = w.source_max;
    }
    push(&mut report.missing_ranges, next, bounds.to_ms);
    if next < bounds.to_ms {
        report.repair(next, bounds.to_ms, previous, None);
    }
    // A gap after the receipt cut can still hide trades before an arbitrary
    // exchange-time end. A later repair can reach back past a clean neighbor.
    // All such candidates end at the cut, so only the earliest start matters.
    if count > 0 {
        let mut left = bounds.to_ms;
        let mut before = &windows[count - 1];
        for after in &windows[count..] {
            if after.warning || after.start > before.end {
                left = left.min(before.source_max.unwrap_or(left));
                left = left.min(after.source_min.unwrap_or(left));
            }
            before = after;
        }
        left = left.min(before.source_max.unwrap_or(left));
        if left < bounds.to_ms {
            report.repair(bounds.to_ms, bounds.to_ms, Some(left), None);
        }
    }
    report
}

async fn inspect(
    app: &App,
    id: String,
    query: Result<Query<Bounds>, QueryRejection>,
    now: u64,
    plan_history: bool,
) -> Result<Response, ApiError> {
    let bounds = query.map_err(|_| invalid())?.0.resolve(now)?;
    let engine = app.engine.clone();
    let stream = id.clone();
    super::with_manifest(&app.engine, &id, move |view| {
        let cfg = view.config;
        if !cfg.feed.is_trade() {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "Select trades or agg_trades",
            ));
        }
        let adapter = engine
            .history_adapter(&cfg.exchange)
            .ok_or_else(|| ApiError::new(StatusCode::CONFLICT, "Exchange unavailable"))?;
        let sequential = cfg.feed.policy(adapter) == IdPolicy::Sequential;
        let windows = select(&view.windows, bounds, sequential, plan_history);
        drop(view.windows);
        let report = summarize(stream, bounds, view.version, windows);
        Ok(if plan_history {
            Json(plan(&cfg, report, now)).into_response()
        } else {
            Json(report).into_response()
        })
    })
    .await
}

pub(super) async fn coverage(
    State(app): State<App>,
    Path(id): Path<String>,
    query: Result<Query<Bounds>, QueryRejection>,
) -> Result<Response, ApiError> {
    inspect(&app, id, query, now_ms(), false).await
}

#[derive(Serialize)]
struct SourceMerge {
    #[serde(skip_serializing_if = "Option::is_none")]
    archive: Option<MergeStrategy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recent: Option<MergeStrategy>,
}

#[derive(Serialize)]
pub(super) struct Bootstrap {
    coverage: Coverage,
    overlap_ms: u64,
    history_ranges: Vec<Span>,
    live_path: String,
    open_path: String,
    snapshots_path: String,
    archive_supported: bool,
    recent_supported: bool,
    merge_strategy: SourceMerge,
    deferred_archive_ranges: Vec<Span>,
    recent_limits: Option<history_trades::RecentLimits>,
    history: Vec<Value>,
    recent_fallback: Option<Value>,
    recent_fallbacks: Vec<Value>,
    note: String,
}

// A single file can contain thousands of disjoint warnings. Include the
// overlap between them rather than scheduling repeated reads of the same file.
fn overlapping(report: &Coverage, from: u64, to: u64) -> &[Span] {
    if from >= to {
        return &[];
    }
    let spans = &report.history_ranges;
    let i = spans.partition_point(|r| r.to_ms <= from);
    let j = spans.partition_point(|r| r.from_ms < to);
    &spans[i..j]
}

fn envelope(ranges: &[Span], from: u64, to: u64) -> Option<Span> {
    Some(Span {
        from_ms: ranges.first()?.from_ms.max(from),
        to_ms: ranges.last()?.to_ms.min(to),
    })
}

fn needed(report: &Coverage, from: u64, to: u64) -> Option<Span> {
    envelope(overlapping(report, from, to), from, to)
}

// Keep existing overlap margins from Coverage::repair. For pageable REST
// exports skip the largest covered stretches while bounding the number of
// jobs even when thousands of disjoint warnings land in the same day.
fn cursor_spans(ranges: &[Span], from: u64, to: u64) -> Vec<Span> {
    const MAX_JOBS_PER_SLICE: usize = 8;
    let mut cuts = Vec::with_capacity(MAX_JOBS_PER_SLICE);
    for (i, pair) in ranges.windows(2).enumerate() {
        let saved = pair[1].from_ms.saturating_sub(pair[0].to_ms);
        if saved > 0 {
            let at = cuts.partition_point(|&(width, _)| width >= saved);
            if at < MAX_JOBS_PER_SLICE - 1 {
                cuts.insert(at, (saved, i + 1));
                cuts.truncate(MAX_JOBS_PER_SLICE - 1);
            }
        }
    }
    cuts.sort_unstable_by_key(|&(_, split)| split);
    cuts.push((0, ranges.len()));
    let mut start = 0;
    cuts.into_iter()
        .filter_map(|(_, split)| {
            let part = envelope(&ranges[start..split], from, to);
            start = split;
            part
        })
        .collect()
}

// Split before selecting missing ranges so that each proposed body respects
// the endpoint's span, even when the venue can look back more than one day.
// Keep archive boundaries separate so an unavailable file can be retried
// without requesting a second file that was already published.
fn recent_spans<'a>(
    coverage: &'a Coverage,
    limits: &history_trades::RecentLimits,
    now: u64,
    from: u64,
    to: u64,
) -> impl Iterator<Item = Span> + 'a {
    let start = from.max(now.saturating_sub(limits.planning_horizon_ms));
    let step = limits.max_request_ms;
    let pageable = limits.supports_after_id;
    (start..to).step_by(step as usize).flat_map(move |at| {
        let end = at.saturating_add(step).min(to);
        let spans = overlapping(coverage, at, end);
        if pageable {
            cursor_spans(spans, at, end)
        } else {
            envelope(spans, at, end).into_iter().collect()
        }
    })
}

fn plan(cfg: &Subscription, mut coverage: Coverage, now: u64) -> Bootstrap {
    let Span { from_ms, to_ms } = coverage.bounds;
    // Use the same quote restrictions, file calendars and limits as History.
    // A closed calendar period still needs a real availability check.
    let source = |kind, start| {
        Request {
            exchange: cfg.exchange.clone(),
            market: cfg.market,
            symbol: cfg.symbol.clone(),
            feed: cfg.feed,
            kline_interval: None,
            source: Some(kind),
            priority: Priority::Low,
            conversion: Conversion::Sequential,
            from_ms: start,
            to_ms: Some(to_ms),
            after_id: None,
        }
        .plan(now)
    };
    let archive = source(Kind::Archive, from_ms);
    let limits = history_trades::recent_limits(&cfg.exchange, cfg.market, cfg.feed);
    let recent_supported = source(Kind::Recent, from_ms.max(to_ms - limits.max_request_ms)).is_ok();
    let recent_limits = recent_supported.then_some(limits);
    let mut end = from_ms;
    let mut ranges = Vec::new();
    let mut deferred_archive_ranges = Vec::new();
    let mut fallbacks = Vec::new();
    if let Ok(plan) = &archive {
        for file in &plan.archives {
            if file.status == Availability::Missing {
                continue;
            }
            let nominal_end = file.end_ms.min(to_ms);
            end = plan.usable_end(file, now).min(to_ms).max(from_ms);
            // Keep the last guard-dependent hour out of the archive
            // request even when the request ends exactly at midnight.
            // The recent planner below picks it up within the REST horizon.
            for span in overlapping(&coverage, end, nominal_end) {
                push(
                    &mut deferred_archive_ranges,
                    span.from_ms.max(end),
                    span.to_ms.min(nominal_end),
                );
            }
            if let Some(r) = needed(&coverage, file.start_ms, end) {
                push(&mut ranges, r.from_ms, r.to_ms);
                // A closed period need not be published yet. Its fallback
                // stays out of the normal job list until availability is known.
                if file.status == Availability::Unknown
                    && let Some(limits) = &recent_limits
                {
                    fallbacks.extend(recent_spans(&coverage, limits, now, r.from_ms, r.to_ms));
                }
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
    // Preserve the historical last-day projection for older consumers.
    // Older gaps also get one valid candidate when that projection is empty.
    let fallback = fallbacks
        .last()
        .map(|&span| needed(&coverage, span.from_ms.max(now - DAY), span.to_ms).unwrap_or(span));
    // Fetch the short-lived REST tail first. A latest-only page can move
    // while a large archive job runs.
    let recent = |span| job(Kind::Recent, Priority::Normal, span);
    if let Some(limits) = &recent_limits {
        history.extend(recent_spans(&coverage, limits, now, end, to_ms).map(recent));
    }
    history.extend(
        ranges
            .into_iter()
            .map(|r| job(Kind::Archive, Priority::Low, r)),
    );
    let mut note = String::from(
        "Buffer live first and read the provisional open window. Refresh this plan on HTTP 409. History ranges overlap receipt boundaries and use trade_ms. Filter to the requested interval and check ID continuity across each join. Follow merge_strategy for each source. If either side requires single_source, select one source for the overlap and flag it for review. Some gaps can remain unfilled.",
    );
    if archive.is_ok() {
        note.push_str(" Check /history/archives before submitting archive jobs. If an archive is unpublished, use retained windows or recent trades where supported and retry the file later.");
        if cfg.exchange == "okx" {
            note.push_str(" OKX trade exports also check adjacent files within one hour of UTC+8 day boundaries. If a neighbor is unpublished, retry later or exclude the affected hour.");
            if !deferred_archive_ranges.is_empty() {
                note.push_str(" The next file has not closed. Recheck deferred_archive_ranges after publication even if a recent request overlaps them.");
            }
        }
    }
    if fallback.is_some() {
        note.push_str(" Use recent_fallbacks only for unavailable archives. The single recent_fallback is a compatibility alternative and can overlap those requests.");
    }
    if recent_supported {
        note.push_str(" Recent results can be empty or partial. ");
        note.push_str(history_trades::note(&cfg.exchange, cfg.market, cfg.feed));
    }
    let prefix = format!("/subscriptions/{}", coverage.id);
    let version = &coverage.manifest_version;
    let strategy = |source| merge_strategy(&cfg.exchange, cfg.market, cfg.feed, source);
    Bootstrap {
        overlap_ms: OVERLAP_MS,
        history_ranges: std::mem::take(&mut coverage.history_ranges),
        live_path: format!("{prefix}/live"),
        open_path: format!("{prefix}/open"),
        snapshots_path: format!(
            "{prefix}/snapshots?time_basis=source_ms&from_ms={from_ms}&to_ms={to_ms}&manifest_version={version}"
        ),
        coverage,
        archive_supported: archive.is_ok(),
        recent_supported,
        merge_strategy: SourceMerge {
            archive: archive.is_ok().then(|| strategy(Kind::Archive)),
            recent: recent_supported.then(|| strategy(Kind::Recent)),
        },
        deferred_archive_ranges,
        recent_limits,
        history,
        recent_fallback: fallback.map(recent),
        recent_fallbacks: fallbacks.into_iter().map(recent).collect(),
        note,
    }
}

pub(super) async fn bootstrap(
    State(app): State<App>,
    Path(id): Path<String>,
    query: Result<Query<Bounds>, QueryRejection>,
) -> Result<Response, ApiError> {
    inspect(&app, id, query, now_ms(), true).await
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
            kline_interval: None,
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
        let open = summarize(cfg.id(), bounds, 7, vec![]);
        assert_eq!(open.missing_ranges, [bounds]);
        store.tick(end)?;
        let report = summarize(
            cfg.id(),
            bounds,
            7,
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
    fn missing_and_uncertain_receipts_include_fills_before_the_boundary() -> anyhow::Result<()> {
        let windows = crate::api::selection_tests::sealed_windows()?;
        let [first, last] = windows.as_slice() else {
            anyhow::bail!("Expected two receipt windows")
        };
        let bounds = Span {
            from_ms: first.start_ms,
            to_ms: last.end_ms,
        };
        let early = last.source_min_ms.unwrap();
        assert!(early + OVERLAP_MS < last.start_ms);
        assert!(last.gaps > 0);
        let cfg = stream();
        for present in [false, true] {
            for now in [last.end_ms, last.end_ms + 2 * DAY] {
                let selected = if present {
                    vec![window(first), window(last)]
                } else {
                    vec![window(first)]
                };
                let coverage = summarize(cfg.id(), bounds, 7, selected);
                let issue = if present {
                    &coverage.warning_ranges
                } else {
                    &coverage.missing_ranges
                };
                assert_eq!(issue[0].from_ms, last.start_ms);
                let result = plan(&cfg, coverage, now);
                assert_eq!(result.history_ranges.len(), 1);
                let suggested = result.history_ranges[0];
                assert_eq!(suggested.from_ms, first.source_max_ms.unwrap());
                assert_eq!(suggested.to_ms, bounds.to_ms);
                assert_eq!(result.history.len(), 1);
                let body: Request = serde_json::from_value(result.history[0].clone())?;
                assert!(body.window().contains(&early));
                assert!(body.plan(now).is_ok());
                assert!(
                    result
                        .snapshots_path
                        .ends_with(&format!("manifest_version={:032x}", 7))
                );
            }
        }
        Ok(())
    }

    #[test]
    fn early_warning_extends_history_without_counting_earlier_receipts() -> anyhow::Result<()> {
        let mut windows = crate::api::selection_tests::sealed_windows()?;
        // Move receipt boundaries relative to captured source timestamps,
        // preserving the exchange data and exercising a skewed host clock.
        let from_ms = windows[0].source_max_ms.unwrap();
        let to_ms = from_ms + 2 * OVERLAP_MS;
        windows[0].end_ms = from_ms;
        windows[0].partial = true;
        windows[1].start_ms = from_ms;
        windows[1].partial = false;
        windows[1].gaps = 0;
        let bounds = Span { from_ms, to_ms };
        for history in [false, true] {
            let picked = select(&windows, bounds, false, history);
            let coverage = summarize(stream().id(), bounds, 7, picked);
            assert_eq!(coverage.snapshot_count, 1);
            assert_eq!(coverage.partial_windows, 0);
            assert!(coverage.warning_ranges.is_empty());
            assert_eq!(coverage.covered_ranges, [bounds]);
            assert_eq!(
                coverage.history_ranges.first().map(|s| s.from_ms),
                history.then_some(from_ms)
            );
        }
        Ok(())
    }

    #[test]
    fn bootstrap_guards_source_time_after_predecessor_expiry() -> anyhow::Result<()> {
        let mut windows = crate::api::selection_tests::sealed_windows()?;
        let first = &mut windows[0];
        let cut = first.source_min_ms.unwrap();
        // Shift only receipt bounds, leaving the exchange capture unchanged.
        first.start_ms = cut - 6000;
        let bounds = Span {
            from_ms: first.start_ms,
            to_ms: first.end_ms,
        };
        for history in [false, true] {
            let selected = select(&windows[..1], bounds, true, history);
            let report = summarize(stream().id(), bounds, 7, selected);
            assert_eq!(report.covered_ranges, [bounds]);
            assert!(report.warning_ranges.is_empty());
            let protected = report
                .history_ranges
                .iter()
                .any(|r| r.from_ms == bounds.from_ms && r.to_ms > cut);
            assert_eq!(protected, history);
        }
        Ok(())
    }

    #[test]
    fn delayed_warning_guards_aligned_and_clipped_ends() -> anyhow::Result<()> {
        let windows = crate::api::selection_tests::sealed_windows()?;
        let first = &windows[0];
        let next = &windows[1];
        let cfg = stream();
        let mark = first.source_max_ms.unwrap();
        let delayed = next.source_min_ms.unwrap();
        assert!(!warning(first) && warning(next));
        assert!(mark < delayed && delayed + OVERLAP_MS < first.end_ms);
        for count in [1, 2] {
            for to_ms in [
                first.end_ms,
                first.end_ms - 1,
                delayed + 1,
                delayed,
                mark + 1,
                mark,
            ] {
                for from_ms in [first.start_ms, mark, mark + 1] {
                    if from_ms >= to_ms {
                        continue;
                    }
                    let bounds = Span { from_ms, to_ms };
                    let selected = select(&windows[..count], bounds, true, true);
                    let coverage = summarize(cfg.id(), bounds, 7, selected);
                    assert_eq!(coverage.snapshot_count, 1);
                    assert_eq!(coverage.gaps, 0);
                    assert_eq!(coverage.covered_ranges, [bounds]);
                    assert!(
                        coverage.missing_ranges.is_empty() && coverage.warning_ranges.is_empty()
                    );
                    let result = plan(&cfg, coverage, next.end_ms);
                    if to_ms == mark {
                        assert!(result.history_ranges.is_empty() && result.history.is_empty());
                    } else {
                        assert_eq!(result.history_ranges.len(), 1);
                        let span = result.history_ranges[0];
                        assert_eq!(span.to_ms, to_ms);
                        assert_eq!(span.from_ms, mark.min(to_ms - OVERLAP_MS).max(from_ms));
                        let job: Request = serde_json::from_value(result.history[0].clone())?;
                        assert_eq!(job.window(), span.from_ms..to_ms);
                        assert!(job.plan(next.end_ms).is_ok());
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn thirty_day_bootstrap_only_suggests_valid_requests() -> anyhow::Result<()> {
        let now = recorded_trades()[0].received_ms;
        let bounds = Bounds::default().resolve(now).unwrap();
        assert_eq!(bounds.to_ms - bounds.from_ms, MAX_RANGE);
        let mut cfg = stream();
        cfg.feed = Feed::AggTrades;
        let result = plan(&cfg, summarize(cfg.id(), bounds, 7, vec![]), now);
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
        let fallback: Request = serde_json::from_value(result.recent_fallback.unwrap())?;
        assert_eq!(fallback.source, Some(Kind::Recent));
        assert_eq!(fallback.window(), now - DAY..cutoff);
        assert!(fallback.plan(now)?.archives.is_empty());
        let limits = result.recent_limits.unwrap();
        assert_eq!(limits.planning_horizon_ms, 2 * DAY);
        assert_eq!(limits.max_request_ms, DAY);
        assert_eq!(limits.max_rows, Some(4000));
        assert!(limits.supports_after_id);
        assert_eq!(result.recent_fallbacks.len(), 2);
        let mut next = now - 2 * DAY;
        for body in result.recent_fallbacks {
            let part: Request = serde_json::from_value(body)?;
            assert_eq!(part.source, Some(Kind::Recent));
            assert_eq!(part.from_ms, next);
            next = part.window().end;
            assert_eq!(next % DAY, 0);
            assert!(part.plan(now)?.archives.is_empty());
        }
        assert_eq!(next, cutoff);
        for body in result.history {
            let q: Request = serde_json::from_value(body)?;
            assert_eq!(q.feed, Feed::AggTrades);
            assert!(q.plan(now)?.archives.iter().all(|a| a.end_ms <= now));
        }
        Ok(())
    }

    #[test]
    fn okx_defers_only_the_hour_requiring_an_unclosed_neighbor() -> anyhow::Result<()> {
        const HOUR: u64 = 3_600_000;
        let mut cfg = stream();
        cfg.exchange = "okx".into();
        let cutoff = (recorded_trades()[0].received_ms + 8 * HOUR) / DAY * DAY - 8 * HOUR;
        let tail = Span {
            from_ms: cutoff - HOUR,
            to_ms: cutoff,
        };
        for now in [cutoff, cutoff + DAY / 2, cutoff + DAY - 1] {
            let bounds = Bounds::default().resolve(now).unwrap();
            let result = plan(&cfg, summarize(cfg.id(), bounds, 7, vec![]), now);
            assert_eq!(result.deferred_archive_ranges, [tail]);
            assert_eq!(result.history[0]["source"], "recent");
            assert_eq!(result.history[0]["from_ms"], tail.from_ms.max(now - DAY));
            assert_eq!(result.history.last().unwrap()["source"], "archive");
            assert_eq!(result.history.last().unwrap()["to_ms"], tail.from_ms);
            for body in result.history {
                let request: Request = serde_json::from_value(body)?;
                let mut checked = request.plan(now)?;
                checked.guard_okx(now, false)?;
                assert!(
                    checked
                        .archives
                        .iter()
                        .all(|a| a.status != Availability::Missing)
                );
            }
        }
        let last = Span {
            from_ms: cutoff - 1,
            to_ms: cutoff,
        };
        let deferred = plan(&cfg, summarize(cfg.id(), last, 7, vec![]), cutoff);
        assert_eq!(deferred.deferred_archive_ranges, [last]);
        assert_eq!(deferred.history.len(), 1);
        assert_eq!(deferred.history[0]["source"], "recent");
        let ready = plan(&cfg, summarize(cfg.id(), last, 7, vec![]), cutoff + DAY);
        assert!(ready.deferred_archive_ranges.is_empty());
        assert_eq!(ready.history.len(), 1);
        assert_eq!(ready.history[0]["source"], "archive");
        Ok(())
    }

    #[test]
    fn bootstrap_distinguishes_archive_and_recent_identity() {
        let now = recorded_trades()[0].received_ms;
        let bounds = Bounds::default().resolve(now).unwrap();
        let mut cfg = stream();
        for (exchange, market, archive, recent) in [
            ("gate", Market::Spot, "single_source", "trade_ms_and_id"),
            ("htx", Market::Futures, "single_source", "single_source"),
            ("binance", Market::Futures, "native_id", "native_id"),
        ] {
            cfg.exchange = exchange.into();
            cfg.market = market;
            let result = plan(&cfg, summarize(cfg.id(), bounds, 7, vec![]), now);
            assert_eq!(
                json!(result.merge_strategy),
                json!({"archive":archive, "recent":recent})
            );
        }
    }

    #[test]
    fn only_usd_m_aggregates_plan_the_previous_rolling_day() -> anyhow::Result<()> {
        let now = recorded_trades()[0].received_ms;
        let mut cfg = stream();
        let bounds = Span {
            from_ms: now - 3 * DAY,
            to_ms: now - DAY - 3_600_000,
        };
        for (market, feed, eligible) in [
            (Market::Futures, Feed::AggTrades, true),
            (Market::Spot, Feed::AggTrades, false),
            (Market::Futures, Feed::Trades, false),
        ] {
            cfg.market = market;
            cfg.feed = feed;
            let result = plan(&cfg, summarize(cfg.id(), bounds, 7, vec![]), now);
            assert!(result.archive_supported && result.recent_supported);
            assert!(result.history.iter().all(|job| job["source"] == "archive"));
            assert_eq!(result.recent_fallback.is_some(), eligible);
            assert_eq!(!result.recent_fallbacks.is_empty(), eligible);
            if eligible {
                assert_eq!(result.recent_fallbacks[0]["from_ms"], now - 2 * DAY);
                assert_eq!(
                    result.recent_fallbacks.last().unwrap()["to_ms"],
                    bounds.to_ms
                );
                assert_eq!(
                    result.recent_fallback.as_ref(),
                    result.recent_fallbacks.last()
                );
                for body in result.recent_fallbacks {
                    let request: Request = serde_json::from_value(body)?;
                    assert_eq!(request.source, Some(Kind::Recent));
                    assert!(request.plan(now)?.archives.is_empty());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn cursor_requests_skip_covered_time_and_bound_large_plans() {
        let now = recorded_trades()[0].received_ms;
        let from = now - DAY;
        let bounds = Span {
            from_ms: from,
            to_ms: now,
        };
        let mut coverage = summarize(stream().id(), bounds, 7, vec![]);
        coverage.history_ranges = vec![
            Span {
                from_ms: from,
                to_ms: from + 60_000,
            },
            Span {
                from_ms: now - 60_000,
                to_ms: now,
            },
        ];
        let limits = history_trades::recent_limits("binance", Market::Futures, Feed::AggTrades);
        let jobs = recent_spans(&coverage, &limits, now, from, now).collect::<Vec<_>>();
        assert_eq!(jobs, coverage.history_ranges);
        let latest = history_trades::recent_limits("binance", Market::Futures, Feed::Trades);
        assert_eq!(
            recent_spans(&coverage, &latest, now, from, now).collect::<Vec<_>>(),
            [bounds]
        );
        assert_eq!(needed(&coverage, from, now), Some(bounds));

        for i in 1..1000 {
            let at = from + i * 80_000;
            coverage.history_ranges.insert(
                i as usize,
                Span {
                    from_ms: at,
                    to_ms: at + 5_000,
                },
            );
        }
        let jobs = recent_spans(&coverage, &limits, now, from, now).collect::<Vec<_>>();
        assert_eq!(jobs.len(), 8);
        assert_eq!(jobs.last(), coverage.history_ranges.last());
        assert!(jobs.windows(2).all(|pair| pair[0].to_ms < pair[1].from_ms));
        for span in &coverage.history_ranges {
            assert!(
                jobs.iter()
                    .any(|job| job.from_ms <= span.from_ms && job.to_ms >= span.to_ms)
            );
        }
    }

    #[test]
    fn mexc_aggregate_plan_never_truncates_a_multi_hour_request() -> anyhow::Result<()> {
        let now = recorded_trades()[0].received_ms;
        let bounds = Bounds::default().resolve(now).unwrap();
        let mut cfg = stream();
        cfg.exchange = "mexc".to_owned();
        cfg.market = Market::Spot;
        cfg.feed = Feed::AggTrades;
        let result = plan(&cfg, summarize(cfg.id(), bounds, 7, vec![]), now);
        assert!(!result.archive_supported);
        assert!(result.recent_fallbacks.is_empty());
        assert_eq!(result.history.len(), 24);
        let mut expected = now - DAY;
        for body in result.history {
            let request: Request = serde_json::from_value(body)?;
            assert_eq!(request.window(), expected..expected + 3_600_000);
            assert!(request.plan(now)?.archives.is_empty());
            expected += 3_600_000;
        }
        assert_eq!(expected, now);
        Ok(())
    }

    #[test]
    fn recent_only_does_not_hide_an_unfillable_gap() -> anyhow::Result<()> {
        let now = recorded_trades()[0].received_ms;
        let mut cfg = stream();
        cfg.exchange = "mexc".into();
        let bounds = Bounds::default().resolve(now).unwrap();
        let result = plan(&cfg, summarize(cfg.id(), bounds, 7, vec![]), now);
        assert!(!result.archive_supported && result.recent_supported);
        assert!(result.recent_fallback.is_none());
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
        let htx = plan(&cfg, summarize(cfg.id(), bounds, 7, vec![]), now);
        assert_eq!(htx.history.last().unwrap()["to_ms"], cutoff);
        let fallback = htx.recent_fallback.unwrap();
        assert_eq!(fallback["from_ms"], now - DAY);
        assert_eq!(fallback["to_ms"], cutoff);
        let yesterday = Span {
            from_ms: now - 2 * DAY,
            to_ms: now - DAY,
        };
        let old_archive = plan(&cfg, summarize(cfg.id(), yesterday, 7, vec![]), now);
        assert!(old_archive.recent_fallback.is_none());

        cfg.exchange = "okx".into();
        cfg.feed = Feed::AggTrades;
        let unsupported = plan(&cfg, summarize(cfg.id(), bounds, 7, vec![]), now);
        assert!(!unsupported.recent_supported && !unsupported.archive_supported);
        assert!(unsupported.recent_limits.is_none());
        assert!(unsupported.recent_fallbacks.is_empty());
        assert!(unsupported.history.is_empty());
        cfg.exchange = "mexc".into();
        cfg.feed = Feed::Trades;
        let old = plan(&cfg, summarize(cfg.id(), yesterday, 7, vec![]), now);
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
