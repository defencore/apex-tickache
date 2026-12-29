//! Look up committed parts once per run. A new selection can cross the
//! boundaries of earlier exports. Never fetch beyond the next local part.
use super::{ApiError, App, Feed, Plan, Request, Run, StatusCode, clip, queue, storage};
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

pub(super) struct Catalog {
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

fn conflict(start: u64) -> ApiError {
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
                // The target is checked by prepare(), including legacy receipts.
                if name == key {
                    continue;
                }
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
                    if !range.contains(&start)
                        || start >= requested.end
                        || (!clip && start < requested.start)
                    {
                        continue;
                    }
                    if !entry.file_type().map_err(anyhow::Error::from)?.is_dir() {
                        return Err(conflict(start));
                    }
                    let (receipt, _) = storage::load(&entry.path(), start, range.end, version)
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
                    // Keep one entry per interval, longest first at equal starts.
                    found
                        .entry((start, std::cmp::Reverse(end)))
                        .or_insert_with(|| Saved {
                            path: entry.path(),
                            range: start..end,
                        });
                }
            }
            catalog.parts = found.into_values().collect();
            Ok(catalog)
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    pub(super) fn select(&mut self, plan: &mut Plan, end: u64) -> Option<Saved> {
        let window = plan.request.window();
        let mut best: Option<Saved> = None;
        while let Some(next) = self.parts.front() {
            if next.range.start > window.start {
                if best.is_none() && next.range.start < window.end {
                    plan.request.to_ms = Some(next.range.start);
                    plan.archives.retain(|a| a.start_ms < next.range.start);
                }
                break;
            }
            let part = self.parts.pop_front().expect("front");
            if part.range.end <= window.start || (!self.clip && part.range.start != window.start) {
                continue;
            }
            let whole = part.range.start == window.start && part.range.end <= end;
            if whole {
                // Prefer a byte-for-byte link. Keep a longer overlap for the next cursor.
                if let Some(previous) = best
                    && previous.range.end > part.range.end
                {
                    self.parts.push_front(previous);
                }
                best = Some(part);
                break;
            }
            if best.as_ref().is_none_or(|b| part.range.end > b.range.end) {
                best = Some(part);
            }
        }
        if let Some(part) = &best {
            plan.request.to_ms = Some(end.min(part.range.end));
            plan.archives.clear();
            // prepare() can find a shorter part already committed in the
            // target. Keep the source available until its end is consumed.
            self.parts.push_front(part.clone());
        }
        best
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
        let mut request: Request = serde_json::from_value(json!({
            "exchange":"binance","market":"futures","symbol":"SOLUSDT",
            "feed":"trades","source":"archive","from_ms":first,"to_ms":end
        }))
        .unwrap();
        let mut catalog = Catalog {
            parts: (0..359)
                .map(|i| {
                    let start = existing + i * DAY;
                    Saved {
                        path: PathBuf::new(),
                        range: start..start + DAY,
                    }
                })
                .collect(),
            clip: true,
        };
        let (mut downloaded, mut reused) = (0, 0);
        while request.from_ms < end {
            let mut plan = request.series_part(end, RangeLimits::MAX).unwrap();
            if let Some(saved) = catalog.select(&mut plan, end) {
                assert_eq!(saved.range, plan.request.window());
                assert!(plan.archives.is_empty());
                reused += 1;
            } else {
                assert!(plan.archives.iter().all(|a| a.end_ms <= existing));
                downloaded += plan.archives.len();
            }
            let next = plan.request.window().end;
            assert!(next > request.from_ms && next <= end);
            request.from_ms = next;
        }
        assert_eq!((downloaded, reused), (365, 359));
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
