//! Read-only handoff checks. A current connection, a sealed receipt window
//! and an exchange candle with a final value are separate observations.
use super::{
    ApiError, App, MANIFEST_SLOTS,
    bootstrap::{Bounds, Span, push},
    check_version, continuity, manifest_pin,
};
use crate::{
    engine::CoverageView,
    model::{
        Feed, HistoryMode, IdPolicy, Snapshot, candle_ms,
        candles::{CLOSE_GRACE_MS, CandleIndex, poll_bounds},
        now_ms,
    },
};
use axum::{
    Json,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selection {
    id: String,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    manifest_version: Option<String>,
}

#[derive(Serialize)]
struct Summary {
    id: String,
    feed: Feed,
    checked_ms: u64,
    manifest_version: String,
    live_ready: bool,
    sealed_complete: bool,
    snapshot_count: usize,
    partial_windows: usize,
    skipped_ids: u64,
    pending_checks: usize,
    receipt: continuity::Report,
    #[serde(skip_serializing_if = "Option::is_none")]
    candles: Option<Candles>,
}

#[derive(Default, Serialize)]
struct Candles {
    interval_ms: u64,
    expected: u64,
    sealed: u64,
    unsealed: u64,
    pending: u64,
    overdue: u64,
    sealed_ranges: Vec<Span>,
    unsealed_ranges: Vec<Span>,
    pending_ranges: Vec<Span>,
    overdue_ranges: Vec<Span>,
    retry_candidates: Vec<Span>,
}

// Ranges select UTC openings, not the receipt time of a later final update.
// Even a final in the next day's file must count exactly once.
fn candles(
    windows: &[Snapshot],
    combined: Option<&CandleIndex>,
    bounds: Span,
    step: u64,
    now: u64,
    retry_from: Option<u64>,
) -> Candles {
    let mut sealed = None;
    for index in windows.iter().filter_map(|w| w.candle_index.as_deref()) {
        CandleIndex::merge(&mut sealed, index);
    }
    let mut report = Candles {
        interval_ms: step,
        ..Default::default()
    };
    let first = bounds.from_ms.div_ceil(step) * step;
    // Bounds limit this loop to at most 43,200 openings, off the async runtime.
    for t in (first..bounds.to_ms).step_by(step as usize) {
        let end = (t + step).min(bounds.to_ms);
        report.expected += 1;
        if sealed.as_ref().is_some_and(|index| index.has_final(t)) {
            report.sealed += 1;
            push(&mut report.sealed_ranges, t, end);
        } else if combined.is_some_and(|index| index.has_final(t)) {
            report.unsealed += 1;
            push(&mut report.unsealed_ranges, t, end);
        } else if now < t + step + CLOSE_GRACE_MS {
            report.pending += 1;
            push(&mut report.pending_ranges, t, end);
        } else {
            report.overdue += 1;
            push(&mut report.overdue_ranges, t, end);
            if retry_from.is_some_and(|first| t >= first) {
                push(&mut report.retry_candidates, t, end);
            }
        }
    }
    report
}

fn summarize(
    view: CoverageView,
    bounds: Span,
    now: u64,
    sequential: bool,
    recoverable: bool,
) -> Result<Summary, ApiError> {
    let manifest = view.manifest;
    let cfg = manifest.config;
    let id = cfg.id();
    let windows = &manifest.windows;
    let offset = windows.partition_point(|w| w.end_ms <= bounds.from_ms);
    let count = windows[offset..].partition_point(|w| w.start_ms < bounds.to_ms);
    let matched = &windows[offset..offset + count];
    let receipt = continuity::summarize(
        id.clone(),
        bounds,
        manifest.version,
        windows,
        sequential,
        recoverable,
        &manifest.expired,
    );
    let candles = if cfg.feed == Feed::Kline {
        let step = candle_ms(cfg.kline_interval.as_deref().unwrap_or("1m"))?;
        // The ordinary REST page overlaps earlier openings, but the
        // recorder always discards rows before the first tracked opening.
        let first = view
            .candle_start
            .into_iter()
            .chain(view.candles.as_deref().map(CandleIndex::first_open))
            .min();
        let retry_from = first.filter(|_| view.enabled).map(|t| {
            let (oldest, _) = poll_bounds(now / step * step, step, cfg.retention_ms());
            t.max(oldest)
        });
        Some(candles(
            windows,
            view.candles.as_deref(),
            bounds,
            step,
            now,
            retry_from,
        ))
    } else {
        None
    };
    let sealed_complete = candles.as_ref().map_or(receipt.complete, |c| {
        c.expected > 0 && c.sealed == c.expected
    });
    Ok(Summary {
        id,
        feed: cfg.feed,
        checked_ms: now,
        manifest_version: format!("{:032x}", manifest.version),
        live_ready: view.live_ready,
        sealed_complete,
        snapshot_count: count,
        partial_windows: matched.iter().filter(|w| w.partial).count(),
        skipped_ids: matched
            .iter()
            .fold(0u64, |sum, w| sum.saturating_add(w.gaps)),
        pending_checks: matched.iter().map(|w| w.interruptions.len()).sum(),
        receipt,
        candles,
    })
}

pub(super) async fn inspect(
    State(app): State<App>,
    query: Result<Query<Selection>, QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(q) = query.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Provide a subscription id and optional UTC bounds and manifest_version",
        )
    })?;
    if q.id.is_empty() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Provide a subscription id",
        ));
    }
    let pin = manifest_pin(q.manifest_version.as_deref())?;
    let permit = MANIFEST_SLOTS
        .acquire()
        .await
        .expect("manifest slots stay open");
    let now = now_ms();
    let bounds = Bounds {
        from_ms: q.from_ms,
        to_ms: q.to_ms,
    }
    .resolve(now)?;
    let view = app.engine.coverage_view(&q.id).await?;
    check_version(pin, view.manifest.version)?;
    let cfg = &view.manifest.config;
    let adapter = app
        .engine
        .history_adapter(&cfg.exchange)
        .ok_or_else(|| ApiError::new(StatusCode::CONFLICT, "Exchange unavailable"))?;
    let sequential = cfg.feed.is_trade() && cfg.feed.policy(adapter) == IdPolicy::Sequential;
    let recoverable = sequential
        || (cfg.feed.is_trade() && adapter.history_mode(cfg.market, cfg.feed) != HistoryMode::None);
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let report = summarize(view, bounds, now, sequential, recoverable)?;
        Ok(Json(report).into_response())
    })
    .await
    .map_err(anyhow::Error::from)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::ManifestView,
        exchange::kline::captured_final,
        model::{Market, Record, Subscription},
        storage::Store,
    };

    #[test]
    fn sequential_receipts_can_be_complete_while_live_is_paused() -> anyhow::Result<()> {
        let windows = crate::api::selection_tests::sealed_windows()?;
        let bounds = Span {
            from_ms: windows[0].start_ms,
            to_ms: windows[0].end_ms,
        };
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let report = summarize(
            CoverageView {
                manifest: ManifestView {
                    version: 1,
                    config,
                    windows: windows.into(),
                    expired: Default::default(),
                },
                candles: None,
                candle_start: None,
                enabled: false,
                live_ready: false,
            },
            bounds,
            bounds.to_ms,
            true,
            true,
        )
        .unwrap();
        assert!(report.sealed_complete && report.receipt.complete);
        assert!(!report.live_ready);
        assert_eq!(
            (
                report.snapshot_count,
                report.skipped_ids,
                report.partial_windows
            ),
            (1, 0, 0)
        );
        assert!(report.candles.is_none());
        Ok(())
    }

    #[test]
    fn a_late_final_is_downloadable_only_after_its_receipt_file_seals() -> anyhow::Result<()> {
        let (symbol, row) = captured_final()?;
        let at = row.received_ms;
        let open = row.source_ms.unwrap();
        let step = candle_ms("1m")?;
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol,
            feed: Feed::Kline,
            kline_interval: Some("1m".into()),
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let bounds = Span {
            from_ms: open,
            to_ms: open + step,
        };
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path(), &config, at, IdPolicy::Observation)?;
        assert!(store.append_record(&Record::Observation(row))?);
        let check = |store: &Store, now| {
            summarize(
                CoverageView {
                    manifest: ManifestView {
                        version: 1,
                        config: config.clone(),
                        windows: store.snapshots().to_vec().into(),
                        expired: Default::default(),
                    },
                    candles: store.active_candles().cloned().map(Box::new),
                    candle_start: Some(open),
                    enabled: false,
                    live_ready: false,
                },
                bounds,
                now,
                false,
                false,
            )
            .unwrap()
        };
        let before = check(&store, at);
        assert!(!before.sealed_complete);
        assert_eq!(before.candles.unwrap().unsealed_ranges, [bounds]);
        store.tick(at + step)?;
        let after = check(&store, at + step);
        assert!(after.sealed_complete);
        assert_eq!(after.snapshot_count, 0);
        assert!(!after.receipt.complete);
        assert_eq!(after.candles.unwrap().sealed_ranges, [bounds]);
        Ok(())
    }

    #[test]
    fn retry_candidates_never_precede_tracking_even_with_poll_overlap() -> anyhow::Result<()> {
        let (symbol, row) = captured_final()?;
        let step = candle_ms("1m")?;
        let start = row.source_ms.unwrap();
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol,
            feed: Feed::Kline,
            kline_interval: Some("1m".into()),
            interval_minutes: 1440,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let now = start + step + CLOSE_GRACE_MS;
        let bounds = Span {
            from_ms: start - 2 * step,
            to_ms: now,
        };
        let inspect = |candle_start| {
            summarize(
                CoverageView {
                    manifest: ManifestView {
                        version: 1,
                        config: config.clone(),
                        windows: Default::default(),
                        expired: Default::default(),
                    },
                    candles: None,
                    candle_start,
                    enabled: true,
                    live_ready: false,
                },
                bounds,
                now,
                false,
                false,
            )
            .unwrap()
            .candles
            .unwrap()
        };
        let tracked = inspect(Some(start));
        assert_eq!(tracked.overdue, 3);
        assert_eq!(
            tracked.retry_candidates,
            [Span {
                from_ms: start,
                to_ms: start + step
            }]
        );
        assert!(inspect(Some(start + step)).retry_candidates.is_empty());
        assert!(inspect(None).retry_candidates.is_empty());
        Ok(())
    }

    #[test]
    fn candle_open_selection_respects_grace_retry_horizon_and_exclusive_end() {
        let step = 60_000;
        let active = 1_800_000_000_000;
        let from_ms = active - 61 * step;
        let bounds = Span {
            from_ms,
            to_ms: active + 1,
        };
        let (oldest, _) = poll_bounds(active, step, 48 * 3_600_000);
        let early = candles(&[], None, bounds, step, active + 1, Some(oldest));
        assert_eq!((early.expected, early.pending, early.overdue), (62, 2, 60));
        assert_eq!(
            early.retry_candidates,
            [Span {
                from_ms: from_ms + step,
                to_ms: active - step
            }]
        );
        let late = candles(&[], None, bounds, step, active + CLOSE_GRACE_MS, None);
        assert_eq!((late.overdue, late.pending), (61, 1));
        assert!(late.retry_candidates.is_empty());
        let between = Span {
            from_ms: active - step + 1,
            to_ms: active,
        };
        assert_eq!(candles(&[], None, between, step, active, None).expected, 0);
    }
}
