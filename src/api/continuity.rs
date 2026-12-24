//! A conservative hand-off check for consumers joining sealed trade windows.
//! This reads the same immutable view as a pinned manifest, without opening
//! archives, assuming an exchange published a file, or inferring opaque IDs.
use super::{
    ApiError, App,
    bootstrap::{self, Bounds, Span, push},
};
use crate::model::{HistoryMode, IdPolicy, Reconciliation, Snapshot, TimeBasis, now_ms};
use axum::{
    Json,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use std::collections::BTreeSet;

#[derive(Serialize)]
pub(super) struct Report {
    id: String,
    #[serde(flatten)]
    bounds: Span,
    time_basis: TimeBasis,
    manifest_version: String,
    sequential_ids: bool,
    pub(super) complete: bool,
    verified_from_ms: Option<u64>,
    verified_to_ms: Option<u64>,
    verified_ranges: Vec<Span>,
    missing_ranges: Vec<Span>,
    uncertain_ranges: Vec<Span>,
    recoverable_ranges: Vec<Span>,
    unrecoverable_ranges: Vec<Span>,
    expired_ranges: Vec<Span>,
    pending_recovery: bool,
    note: &'static str,
}

pub(super) fn continuous(previous: Option<&Snapshot>, window: &Snapshot) -> bool {
    let (Some(first), Some(last)) = (window.first_id.number(), window.last_id.number()) else {
        return false;
    };
    !bootstrap::warning(window)
        && last.checked_sub(first).and_then(|n| n.checked_add(1)) == Some(window.rows)
        && previous.is_none_or(|before| {
            before.end_ms != window.start_ms
                || before.last_id.number().and_then(|n| n.checked_add(1)) == Some(first)
        })
}

pub(super) fn summarize(
    id: String,
    bounds: Span,
    version: u128,
    windows: &[Snapshot],
    sequential_ids: bool,
    can_recover: bool,
    expired: &BTreeSet<u64>,
) -> Report {
    let mut verified_ranges = vec![];
    let mut missing_ranges = vec![];
    let mut uncertain_ranges = vec![];
    let mut recoverable_ranges = vec![];
    let mut unrecoverable_ranges = vec![];
    let mut expired_ranges = vec![];
    let offset = windows.partition_point(|s| s.end_ms <= bounds.from_ms);
    let mut previous = windows[..offset].last();
    let mut next = bounds.from_ms;
    for w in windows[offset..]
        .iter()
        .take_while(|w| w.start_ms < bounds.to_ms)
    {
        let start = w.start_ms.max(bounds.from_ms);
        let end = w.end_ms.min(bounds.to_ms);
        push(&mut missing_ranges, next, start);
        if sequential_ids && continuous(previous, w) {
            push(&mut verified_ranges, start, end);
        } else {
            push(&mut uncertain_ranges, start, end);
            let past_tail = w.gaps > 0 && expired.contains(&w.start_ms);
            if past_tail {
                push(&mut expired_ranges, start, end);
            }
            if past_tail || w.reconciliation == Some(Reconciliation::Unrecoverable) {
                push(&mut unrecoverable_ranges, start, end);
            }
            // A window can have both a failed reconciliation and a newer
            // interruption awaiting its own check.
            if can_recover && ((w.gaps > 0 && !past_tail) || !w.interruptions.is_empty()) {
                push(&mut recoverable_ranges, start, end);
            }
        }
        next = end;
        previous = Some(w);
    }
    push(&mut missing_ranges, next, bounds.to_ms);
    let longest = verified_ranges.iter().max_by_key(|r| r.to_ms - r.from_ms);
    Report {
        id,
        bounds,
        time_basis: TimeBasis::ReceivedMs,
        manifest_version: format!("{version:032x}"),
        sequential_ids,
        complete: verified_ranges == [bounds],
        verified_from_ms: longest.map(|r| r.from_ms),
        verified_to_ms: longest.map(|r| r.to_ms),
        pending_recovery: !recoverable_ranges.is_empty(),
        verified_ranges,
        missing_ranges,
        uncertain_ranges,
        recoverable_ranges,
        unrecoverable_ranges,
        expired_ranges,
        note: "Only sealed receipt windows with consecutive IDs and complete metadata can be verified. This does not prove source-time coverage. Expired gaps are outside the recent-trades feed according to the current recovery worker. Check History archives and the open window separately.",
    }
}

pub(super) async fn inspect(
    State(app): State<App>,
    Path(id): Path<String>,
    query: Result<Query<Bounds>, QueryRejection>,
) -> Result<Response, ApiError> {
    let bounds = query
        .map_err(|_| bootstrap::invalid())?
        .0
        .resolve(now_ms())?;
    let engine = app.engine.clone();
    let stream = id.clone();
    super::with_manifest(&app.engine, &id, move |view| {
        let config = view.config;
        if !config.feed.is_trade() {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "Select trades or agg_trades",
            ));
        }
        let adapter = engine
            .history_adapter(&config.exchange)
            .ok_or_else(|| ApiError::new(StatusCode::CONFLICT, "Exchange unavailable"))?;
        let sequential = config.feed.policy(adapter) == IdPolicy::Sequential;
        let can_recover =
            sequential || adapter.history_mode(config.market, config.feed) != HistoryMode::None;
        let report = summarize(
            stream,
            bounds,
            view.version,
            &view.windows,
            sequential,
            can_recover,
            &view.expired,
        );
        drop(view.windows);
        Ok(Json(report).into_response())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_known_holes_without_certifying_opaque_ids_or_unsealed_ranges() -> anyhow::Result<()>
    {
        let windows = crate::api::selection_tests::sealed_windows()?;
        let first = &windows[0];
        let last = windows.last().unwrap();
        let span = Span {
            from_ms: first.start_ms + 1,
            to_ms: first.end_ms,
        };
        assert!(!first.partial);
        let report = summarize(
            String::new(),
            span,
            7,
            &windows,
            true,
            true,
            &BTreeSet::new(),
        );
        assert!(report.complete);
        assert_eq!(report.verified_ranges, [span]);
        let opaque = summarize(
            String::new(),
            span,
            7,
            &windows,
            false,
            true,
            &BTreeSet::new(),
        );
        assert!(!opaque.complete);
        assert_eq!(opaque.uncertain_ranges, [span]);
        assert!(opaque.verified_from_ms.is_none());
        let all = Span {
            from_ms: span.from_ms,
            to_ms: last.end_ms + 1,
        };
        let report = summarize(
            String::new(),
            all,
            7,
            &windows,
            true,
            true,
            &BTreeSet::new(),
        );
        assert!(!report.complete);
        assert!(report.pending_recovery);
        assert_eq!(report.verified_to_ms, Some(first.end_ms));
        assert_eq!(report.missing_ranges.last().unwrap().from_ms, last.end_ms);
        assert_eq!(report.recoverable_ranges.last().unwrap().to_ms, last.end_ms);
        // Only an explicit retirement can remove the gap from candidates.
        let expired = BTreeSet::from([last.start_ms]);
        let retired = summarize(String::new(), all, 7, &windows, true, true, &expired);
        assert!(!retired.pending_recovery);
        assert!(!retired.complete);
        assert_eq!(retired.expired_ranges, report.recoverable_ranges);
        assert_eq!(retired.unrecoverable_ranges, retired.expired_ranges);
        assert_eq!(retired.uncertain_ranges, report.uncertain_ranges);
        Ok(())
    }
}
