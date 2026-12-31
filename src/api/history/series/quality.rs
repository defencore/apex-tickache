//! A complete set of files and a complete timeline are separate guarantees.
//! Readers see the most recent explicit check of this exact set of parts.
mod source;
mod timeline;

use super::{
    ApiError, App, Feed, Request, StatusCode,
    inventory::{self, Coverage, Selection},
    storage,
};
use crate::{
    exchange::archives::DAY,
    model::{Market, now_ms},
};
use anyhow::Context;
use axum::{
    Extension, Json,
    extract::{Path, State},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fs, path::Path as Dir, time::Duration};
use tokio_util::sync::CancellationToken;

const MAX_RANGES: usize = 4096;
const MAX_REPORT: u64 = 1 << 20;
const MAX_PROBES: usize = 8;

pub(super) fn interval(s: &Selection) -> Option<u64> {
    let q = &s.request;
    if q.feed == Feed::OpenInterest && q.exchange == "binance" && q.market == Market::Futures {
        Some(300_000)
    } else {
        s.step
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Reason {
    SourceGap,
    Recoverable,
    Unverified,
    NotDownloaded,
}

#[derive(Serialize, Deserialize, Debug)]
struct Gap {
    from_ms: u64,
    to_ms: u64,
    missing: u64,
    reason: Reason,
}

#[derive(Serialize, Deserialize, Default, Debug)]
struct Gaps(Vec<Gap>);

impl Gaps {
    fn push(&mut self, start: u64, end: u64, step: u64, reason: Reason) -> Result<(), ApiError> {
        if start >= end {
            return Ok(());
        }
        let count = (end - start).div_ceil(step);
        if let Some(last) = self.0.last_mut()
            && last.reason == reason
            && last.to_ms == start
        {
            last.to_ms = end;
            last.missing += count;
        } else {
            if self.0.len() >= MAX_RANGES {
                return Err(ApiError::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "More than 4096 gap ranges. Check a shorter export.",
                ));
            }
            self.0.push(Gap {
                from_ms: start,
                to_ms: end,
                missing: count,
                reason,
            });
        }
        Ok(())
    }

    fn classify(&mut self, from: u64, to: u64, step: u64, present: &[u64]) -> Result<(), ApiError> {
        // Successful probes return unique sorted timestamps for a bounded
        // window. A day of metrics can include other samples outside the gap.
        let mut cursor = from;
        for &ts in present {
            if ts < cursor || ts >= to {
                continue;
            }
            self.push(cursor, ts, step, Reason::SourceGap)?;
            self.push(ts, ts + step, step, Reason::Recoverable)?;
            cursor = ts + step;
        }
        self.push(cursor, to, step, Reason::SourceGap)
    }
}

#[derive(Serialize, Deserialize)]
struct Check {
    signature: String,
    checked_ms: u64,
    corrupt_part: Option<u64>,
    gaps: Gaps,
}

fn report(s: &Selection, invalid: bool, check: Option<&Check>) -> Value {
    let step = interval(s);
    let window = s.request.window();
    let expected = step.map(|ms| window.end.div_ceil(ms) - window.start.div_ceil(ms));
    let mut value = json!({
        "status":"unchecked","supported":step.is_some(),"checked_ms":check.map(|c|c.checked_ms),
        "interval_ms":step, "expected":expected,"available":null,"missing":null,"coverage_percent":null,
        "recoverable":null,"source_missing":null,"unverified":null,"reason":null
    });
    if invalid || check.is_some_and(|c| c.corrupt_part.is_some()) {
        value["status"] = "corrupted".into();
        value["reason"] = if let Some(ms) = check.and_then(|c| c.corrupt_part) {
            format!("Part {ms} failed integrity, ordering or record validation.")
        } else {
            "Invalid file, receipt or overlapping part.".to_owned()
        }
        .into();
    } else if let (Some(total), Some(check)) = (expected, check) {
        let count = |r| {
            check
                .gaps
                .0
                .iter()
                .filter(|g| g.reason == r)
                .map(|g| g.missing)
                .sum::<u64>()
        };
        let source = count(Reason::SourceGap);
        let recoverable = count(Reason::Recoverable);
        let unknown = count(Reason::Unverified) + count(Reason::NotDownloaded);
        let missing = source + recoverable + unknown;
        let available = total - missing;
        value["available"] = available.into();
        value["missing"] = missing.into();
        value["source_missing"] = source.into();
        value["recoverable"] = recoverable.into();
        value["unverified"] = unknown.into();
        if total > 0 {
            value["coverage_percent"] =
                json!((available as f64 * 10_000_000.0 / total as f64).round() / 100_000.0);
        }
        let (status, reason) = if unknown > 0 {
            (
                "unchecked",
                Some("Some expected timestamps were not downloaded or could not be verified."),
            )
        } else if recoverable > 0 {
            (
                "recoverable_gaps",
                Some("The source currently returns missing samples. No files were changed."),
            )
        } else if source > 0 {
            (
                "source_gaps",
                Some("The exchange also omitted these samples when checked."),
            )
        } else if total == 0 {
            ("unchecked", Some("No sample falls in this time range."))
        } else {
            ("complete", None)
        };
        value["status"] = status.into();
        value["reason"] = json!(reason);
    } else if step.is_none() {
        value["reason"] = "No fixed sampling interval is checked for this stream.".into();
    } else {
        value["reason"] = "No current timeline check for these files.".into();
    }
    value
}

fn cached(root: &Dir, key: &str, s: &Selection, coverage: &Coverage) -> Option<Check> {
    let folder = root.join(".quality");
    if coverage.invalid_parts > 0
        || interval(s).is_none()
        || !fs::symlink_metadata(&folder).ok()?.is_dir()
    {
        return None;
    }
    let file = folder.join(format!("{key}.json"));
    let m = fs::symlink_metadata(&file).ok()?;
    if !m.is_file() || m.len() > MAX_REPORT {
        return None;
    }
    let c: Check = serde_json::from_slice(&fs::read(file).ok()?).ok()?;
    if c.signature != coverage.signature() || c.gaps.0.len() > MAX_RANGES {
        return None;
    }
    let step = interval(s)?;
    let window = s.request.window();
    let mut next = window.start;
    for g in &c.gaps.0 {
        if g.from_ms < next
            || g.from_ms >= g.to_ms
            || !g.from_ms.is_multiple_of(step)
            || g.to_ms > window.end.next_multiple_of(step)
            || !g.to_ms.is_multiple_of(step)
            || g.missing != (g.to_ms - g.from_ms) / step
        {
            return None;
        }
        next = g.to_ms;
    }
    Some(c)
}

pub(super) fn forget(root: &Dir, key: &str) {
    let folder = root.join(".quality");
    if fs::symlink_metadata(&folder).is_ok_and(|m| m.is_dir())
        && let Err(e) = fs::remove_file(folder.join(format!("{key}.json")))
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%e,"Could not remove stale quality report");
    }
}

pub(super) fn summary(root: &Dir, key: &str, s: &Selection, coverage: &Coverage) -> Value {
    report(
        s,
        coverage.invalid_parts > 0,
        cached(root, key, s, coverage).as_ref(),
    )
}

fn details(key: &str, s: &Selection, coverage: &Coverage, check: Option<&Check>) -> Value {
    let mut result = report(s, coverage.invalid_parts > 0, check);
    result["key"] = key.into();
    result["gaps"] = json!(check.map(|c| c.gaps.0.as_slice()).unwrap_or_default());
    result
}

pub(in crate::api) async fn get(
    State(app): State<App>,
    Path(key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    super::scan(&app, None, move |root, _| {
        let selection = inventory::selection(root, &key)?;
        let coverage = selection.scan(&root.join(&key), |_, _| {})?;
        let saved = cached(root, &key, &selection, &coverage);
        Ok(details(&key, &selection, &coverage, saved.as_ref()))
    })
    .await
}

// Only request evidence for actual gaps, at most once per missing UTC
// metrics day. An upstream failure never becomes a confirmed source gap.
async fn reconcile(app: &App, q: &Request, step: u64, gaps: Gaps) -> Result<Gaps, ApiError> {
    let mut out = Gaps::default();
    let mut probes = 0;
    let mut metrics_day = None;
    let mut evidence = None;
    for gap in gaps.0 {
        if gap.reason == Reason::NotDownloaded {
            out.push(gap.from_ms, gap.to_ms, step, gap.reason)?;
            continue;
        }
        let mut start = gap.from_ms;
        while start < gap.to_ms {
            let day = start - start % DAY;
            let end = gap.to_ms.min(day + DAY);
            let metrics = q.feed == Feed::OpenInterest;
            if !metrics || metrics_day != Some(day) {
                if probes >= MAX_PROBES || app.history.pressure() >= 3 {
                    out.push(start, gap.to_ms, step, Reason::Unverified)?;
                    break;
                }
                metrics_day = Some(day);
                probes += 1;
                let (a, b) = if metrics {
                    (day, day + DAY)
                } else {
                    (start, end)
                };
                evidence = match tokio::time::timeout(
                    Duration::from_secs(25),
                    source::probe(app, q, a, b),
                )
                .await
                {
                    Ok(Ok(v)) => Some(v),
                    _ => None,
                };
            }
            if let Some(found) = &evidence {
                out.classify(start, end, step, found)?;
            } else {
                out.push(start, end, step, Reason::Unverified)?;
            }
            start = end;
        }
    }
    Ok(out)
}

pub(in crate::api) async fn verify(
    State(mut app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    Path(key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    app.history.ensure_ready()?;
    let queue = &app.history;
    let root = queue
        .root
        .parent()
        .context("Missing data directory")?
        .join("exports");
    let slot = queue
        .series
        .inspections
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::rate_limited(5, "A timeline check is already running."))?;
    let lock = queue
        .series
        .access
        .clone()
        .try_read_owned()
        .map_err(|_| super::busy())?;
    let cancel = app.stop.child_token();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let mut budget = queue.inspection_budget(cancel.clone(), revoked.clone());
    let scan = app
        .jobs
        .spawn_blocking(move || {
            let s = inventory::selection(&root, &key)?;
            let step = interval(&s).ok_or_else(|| {
                ApiError::new(
                    StatusCode::CONFLICT,
                    "This export has no supported timeline check.",
                )
            })?;
            let dir = root.join(&key);
            let mut parts = Vec::new();
            let coverage = s.scan(&dir, |_, r| parts.push(r))?;
            let checked = if coverage.invalid_parts == 0 {
                timeline::inspect(&s.request, step, &dir, &parts, &mut budget, || {
                    cancel.is_cancelled() || revoked.is_cancelled()
                })?
            } else {
                (Gaps::default(), None)
            };
            Ok::<_, ApiError>((
                key, root, slot, lock, s, coverage, step, checked, cancel, revoked,
            ))
        })
        .await
        .map_err(anyhow::Error::from)??;
    let (key, root, slot, lock, s, coverage, step, (gaps, corrupt_part), cancel, revoked) = scan;
    if coverage.invalid_parts > 0 {
        return Ok(Json(details(&key, &s, &coverage, None)));
    }
    let gaps = tokio::select! {
        _ = cancel.cancelled() => return Err(super::queue::cancelled()),
        _ = revoked.cancelled() => return Err(super::queue::cancelled()),
        result = reconcile(&app, &s.request, step, gaps) => result?,
    };
    let check = Check {
        signature: coverage.signature(),
        checked_ms: now_ms(),
        corrupt_part,
        gaps,
    };
    let bytes = serde_json::to_vec(&check).map_err(anyhow::Error::from)?;
    // A short check can finish before the first asynchronous disk sample.
    // Wait for a fresh measurement, then reserve the write against the same
    // physical headroom as concurrent server exports.
    let space = {
        let host = tokio::time::timeout(
            Duration::from_secs(3),
            app.host.wait_for(|h| h.history_free().is_some()),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(super::jobs::space)?;
        app.engine
            .series_write(&host, bytes.len() as u64 + 4096)
            .ok_or_else(super::jobs::space)?
    };
    app.jobs
        .spawn_blocking(move || {
            let _guards = (slot, lock, space);
            let current = s.scan(&root.join(&key), |_, _| {})?;
            if current.invalid_parts > 0 || current.signature() != check.signature {
                return Err(super::busy());
            }
            if cancel.is_cancelled() || revoked.is_cancelled() {
                return Err(super::queue::cancelled());
            }
            let folder = root.join(".quality");
            storage::directory(&folder)?;
            crate::files::replace(&folder.join(format!("{key}.json")), &bytes)?;
            Ok(Json(details(&key, &s, &coverage, Some(&check))))
        })
        .await
        .map_err(anyhow::Error::from)?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_source_evidence_without_filling_any_missing_rows() {
        // Binance SOLUSDT OI, 2025-08-29 06:25 to 06:40 UTC.
        let start = 1_756_448_700_000;
        let end = start + 900_000;
        let mut gaps = Gaps::default();
        gaps.classify(start, end, 300_000, &[]).unwrap();
        assert_eq!(gaps.0.len(), 1);
        assert_eq!(gaps.0[0].reason, Reason::SourceGap);
        assert_eq!(gaps.0[0].missing, 3);
        let mut mixed = Gaps::default();
        mixed
            .classify(start, end, 300_000, &[start + 300_000])
            .unwrap();
        assert_eq!(
            mixed.0.iter().map(|g| g.reason).collect::<Vec<_>>(),
            [Reason::SourceGap, Reason::Recoverable, Reason::SourceGap]
        );
        assert_eq!(mixed.0.iter().map(|g| g.missing).sum::<u64>(), 3);
    }
}
