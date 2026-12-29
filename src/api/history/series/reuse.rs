//! Look up committed parts once per run. A new selection can cross the
//! boundaries of earlier exports. Never fetch beyond the next local part.
use super::{ApiError, App, Feed, Order, Plan, Request, Run, StatusCode, clip, queue, storage};
use crate::{exchange::archives::DAY, model::candle_ms};
use chrono::NaiveDate;
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File},
    io::ErrorKind,
    ops::Range,
    path::{Path, PathBuf},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(super) struct Saved {
    path: PathBuf,
    range: Range<u64>,
}

pub(super) enum Source {
    Network,
    Saved(Saved),
    Existing,
}

// Map both traversal directions onto the same increasing half-open axis.
// Applying this transformation twice restores the original UTC boundaries.
// Only the in-memory search index uses this axis, never files or API times.
impl Order {
    fn orient(self, range: Range<u64>) -> Range<u64> {
        match self {
            Self::NewestFirst => (u64::MAX - range.end)..(u64::MAX - range.start),
            Self::OldestFirst => range,
        }
    }
}

pub(super) struct Catalog {
    order: Order,
    existing: VecDeque<Range<u64>>,
    parts: VecDeque<Saved>,
    clip: bool,
}

fn bounds(key: &str, stream: &str, version: u8, candle: bool) -> Option<Range<u64>> {
    let name = key.strip_suffix(&format!("-v{version}"))?;
    if candle && let Some(date) = name.strip_suffix(&format!("-{stream}")) {
        let date = NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;
        let start = u64::try_from(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis()).ok()?;
        return Some(start..start + DAY);
    }
    if let Some(times) = name.strip_prefix(stream)?.strip_prefix('-') {
        let (start, end) = times.split_once('-')?;
        return Some(start.parse().ok()?..end.parse().ok()?);
    }
    None
}

pub(super) fn conflict(start: u64) -> ApiError {
    ApiError::new(
        StatusCode::CONFLICT,
        format!(
            "Saved part {start} failed verification. Inspect it on the server before retrying."
        ),
    )
}

impl Catalog {
    pub(super) async fn find(
        run: &Run,
        base: &Path,
        app: &App,
        revoked: &CancellationToken,
    ) -> Result<Self, ApiError> {
        let root = base.join("exports");
        let order = run.order;
        let stream = super::super::stream_name(&run.request);
        let key = run.key.clone();
        let version = run.schema_version;
        let requested = run.request.window();
        let clip = matches!(
            (run.request.feed, version),
            (Feed::Trades | Feed::AggTrades, 1) | (Feed::Kline, 2)
        );
        let step = run
            .request
            .kline_interval
            .as_deref()
            .map(candle_ms)
            .transpose()?;
        let stop = [run.cancel.clone(), app.stop.clone(), revoked.clone()];
        tokio::task::spawn_blocking(move || {
            let mut catalog = Self {
                order,
                existing: VecDeque::new(),
                parts: VecDeque::new(),
                clip,
            };
            match fs::symlink_metadata(&root) {
                Ok(meta) if meta.is_dir() => (),
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(catalog),
                _ => return Err(conflict(requested.start)),
            }
            let mut found = BTreeMap::new();
            for series in fs::read_dir(root).map_err(anyhow::Error::from)? {
                if stop.iter().any(CancellationToken::is_cancelled) {
                    return Err(queue::cancelled());
                }
                let series = series.map_err(anyhow::Error::from)?;
                let name = series.file_name();
                let Some(name) = name.to_str() else { continue };
                let Some(range) = bounds(name, &stream, version, step.is_some()) else {
                    continue;
                };
                if range.end <= requested.start
                    || requested.end <= range.start
                    || !series.file_type().map_err(anyhow::Error::from)?.is_dir()
                {
                    continue;
                }
                for entry in fs::read_dir(series.path()).map_err(anyhow::Error::from)? {
                    if stop.iter().any(CancellationToken::is_cancelled) {
                        return Err(queue::cancelled());
                    }
                    let entry = entry.map_err(anyhow::Error::from)?;
                    let Some(start) = entry
                        .file_name()
                        .to_str()
                        .and_then(|v| v.parse::<u64>().ok())
                    else {
                        continue;
                    };
                    if name == key
                        && (!requested.contains(&start)
                            || entry.file_name() != start.to_string().as_str())
                    {
                        return Err(conflict(start));
                    }
                    if !range.contains(&start)
                        || start >= requested.end
                        || (!clip && start < requested.start)
                    {
                        continue;
                    }
                    if !entry.file_type().map_err(anyhow::Error::from)?.is_dir() {
                        return Err(conflict(start));
                    }
                    let receipt = storage::metadata(&entry.path(), start, range.end, version)
                        .map_err(|_| conflict(start))?;
                    let end = receipt.to_ms;
                    if end <= requested.start || (!clip && end > requested.end) {
                        continue;
                    }
                    if step.is_some_and(|step| {
                        !start.is_multiple_of(step) || !end.is_multiple_of(step)
                    }) {
                        return Err(conflict(start));
                    }
                    let span = order.orient(start..end);
                    if name == key {
                        // A previous run may have used different part sizes or
                        // the opposite direction. Its boundaries take priority.
                        catalog.existing.push_back(span);
                        continue;
                    }
                    // Keep one entry per interval, longest first at equal starts.
                    found
                        .entry((span.start, std::cmp::Reverse(span.end)))
                        .or_insert_with(|| Saved {
                            path: entry.path(),
                            range: start..end,
                        });
                }
            }
            let existing = catalog.existing.make_contiguous();
            existing.sort_unstable_by_key(|r| r.start);
            for pair in existing.windows(2) {
                if pair[0].end > pair[1].start {
                    return Err(conflict(order.orient(pair[1].clone()).start));
                }
            }
            catalog.parts = found.into_values().collect();
            Ok(catalog)
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    pub(super) fn select(&mut self, plan: &mut Plan, remaining: Range<u64>) -> Source {
        let mut window = self.order.orient(plan.request.window());
        let mut limit = self.order.orient(remaining).end;
        if let Some(next) = self.existing.front() {
            if next.start == window.start {
                let range = self.order.orient(self.existing.pop_front().expect("front"));
                plan.request.from_ms = range.start;
                plan.request.to_ms = Some(range.end);
                plan.archives.clear();
                return Source::Existing;
            }
            // Never extend a new part over a committed one, even when a
            // matching export from another selection spans the whole gap.
            limit = limit.min(next.start);
        }
        window.end = window.end.min(limit);
        let mut best: Option<Saved> = None;
        let mut covered = window.start;
        while let Some(next) = self.parts.front() {
            let span = self.order.orient(next.range.clone());
            if span.start > window.start {
                window.end = window.end.min(span.start);
                break;
            }
            let part = self.parts.pop_front().expect("front");
            if span.end <= window.start {
                continue;
            }
            if span.start == window.start && span.end <= limit {
                // Prefer a hard link. Keep any longer overlap for the next gap.
                if let Some(previous) = best
                    && covered > span.end
                {
                    self.parts.push_front(previous);
                }
                best = Some(part);
                covered = span.end;
                break;
            }
            if self.clip && span.end > covered {
                best = Some(part);
                covered = span.end;
            }
        }
        let source = if let Some(part) = best {
            window.end = covered.min(limit);
            if covered > limit {
                self.parts.push_front(part.clone());
            }
            plan.archives.clear();
            Source::Saved(part)
        } else {
            Source::Network
        };
        let range = self.order.orient(window);
        plan.request.from_ms = range.start;
        plan.request.to_ms = Some(range.end);
        plan.archives
            .retain(|a| a.start_ms < range.end && a.end_ms > range.start);
        source
    }
}

impl Saved {
    pub(super) fn reuse(
        self,
        app: &App,
        job: &queue::Job,
        stage: storage::Stage,
        file: File,
        request: &Request,
        version: u8,
    ) -> Result<(storage::Stage, storage::Receipt), ApiError> {
        let mut budget = job.cpu_budget_with_cancel(job.cancel.clone());
        let (receipt, input) = storage::verify(
            &self.path,
            self.range.start,
            self.range.end,
            version,
            || {
                budget.pace();
                !job.cancel.is_cancelled()
            },
        )
        .map_err(|e| {
            tracing::warn!(%e, start=self.range.start, "Cannot reuse saved part");
            conflict(self.range.start)
        })?;
        if receipt.to_ms != self.range.end {
            return Err(conflict(self.range.start));
        }
        let receipt = if self.range == request.window() {
            drop(file);
            stage.link(&self.path, &input)?;
            receipt
        } else {
            clip::write(app, job, input, file, request, version)?
        };
        Ok((stage, receipt))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::archives::RangeLimits;
    use serde_json::json;

    #[test]
    fn two_year_selection_only_fetches_the_uncovered_year() {
        let first = 1_735_689_600_000u64; // 2025-01-01 UTC
        let existing = first + 365 * DAY;
        let end = existing + 359 * DAY;
        let q: Request = serde_json::from_value(json!({
            "exchange":"binance","market":"futures","symbol":"SOLUSDT",
            "feed":"trades","source":"archive","from_ms":first,"to_ms":end
        }))
        .unwrap();
        for order in [Order::OldestFirst, Order::NewestFirst] {
            let mut request = q.clone();
            let mut catalog = Catalog {
                order,
                existing: VecDeque::new(),
                parts: (0..359)
                    .map(|i| {
                        let index = if order == Order::NewestFirst {
                            358 - i
                        } else {
                            i
                        };
                        let start = existing + index * DAY;
                        Saved {
                            path: PathBuf::new(),
                            range: start..start + DAY,
                        }
                    })
                    .collect(),
                clip: true,
            };
            let (mut downloaded, mut reused) = (0, 0);
            while !request.window().is_empty() {
                let mut plan = order.plan(&request, end, RangeLimits::MAX).unwrap();
                if let Source::Saved(saved) = catalog.select(&mut plan, request.window()) {
                    assert_eq!(saved.range, plan.request.window());
                    assert!(plan.archives.is_empty());
                    reused += 1;
                } else {
                    assert!(plan.archives.iter().all(|a| a.end_ms <= existing));
                    if order == Order::NewestFirst {
                        assert_eq!(reused, 359);
                        assert_eq!(plan.archives.len(), 1);
                        assert_eq!(plan.archives[0].end_ms, existing - downloaded as u64 * DAY);
                    }
                    downloaded += plan.archives.len();
                }
                let range = plan.request.window();
                assert!(!range.is_empty());
                assert_eq!(order.cursor(&range), order.cursor(&request.window()));
                match order {
                    Order::NewestFirst => request.to_ms = Some(range.start),
                    Order::OldestFirst => request.from_ms = range.end,
                }
            }
            assert_eq!((downloaded, reused), (365, 359));
        }
    }

    #[test]
    fn reverse_plan_fills_only_the_gap_before_a_legacy_suffix() {
        let start = 1_735_689_600_000u64;
        let end = start + 70 * DAY;
        let mut q: Request = serde_json::from_value(json!({
            "exchange":"binance","market":"spot","symbol":"SOLUSDT",
            "feed":"trades","source":"archive","from_ms":start,"to_ms":end
        }))
        .unwrap();
        let order = Order::NewestFirst;
        let prefix = start..start + 31 * DAY;
        let suffix = start + 33 * DAY..end;
        let mut catalog = Catalog {
            order,
            parts: VecDeque::new(),
            clip: true,
            existing: [order.orient(suffix.clone()), order.orient(prefix.clone())].into(),
        };
        for range in [
            suffix,
            start + 32 * DAY..start + 33 * DAY,
            start + 31 * DAY..start + 32 * DAY,
            prefix,
        ] {
            let mut plan = order.plan(&q, end, RangeLimits::MAX).unwrap();
            let source = catalog.select(&mut plan, q.window());
            let network = range.end - range.start == DAY;
            assert_eq!(matches!(source, Source::Network), network);
            assert_eq!(plan.archives.len(), usize::from(network));
            assert_eq!(plan.request.window(), range);
            q.to_ms = Some(range.start);
        }
        assert!(q.window().is_empty());
    }

    #[test]
    fn exact_stream_schema_and_daily_candle_key_are_required() {
        let stream = "binance-futures-SOLUSDT-kline-1m-samples";
        let key = format!("2026-01-01-{stream}-v2");
        assert_eq!(
            bounds(&key, stream, 2, true),
            Some(1_767_225_600_000..1_767_312_000_000)
        );
        assert!(bounds(&key, stream, 1, true).is_none());
        for changed in [
            stream.replace("1m", "1h"),
            stream.replace("SOL", "ETH"),
            stream.replace("futures", "spot"),
            stream.replace("samples", "archive"),
        ] {
            assert!(bounds(&key, &changed, 2, true).is_none());
        }
    }
}
