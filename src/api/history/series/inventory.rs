//! Read only committed receipts. Listing checks file type and length without
//! hashing or decoding payloads. Reuse and delivery still verify those bytes.
use super::{ApiError, Feed, Request, StatusCode, quality, storage};
use crate::{exchange::archives::DAY, model::candle_ms};
use anyhow::Context;
use chrono::NaiveDate;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, io::ErrorKind, path::Path};

pub(super) struct Selection {
    pub(super) request: Request,
    version: u8,
    pub(super) step: Option<u64>,
}

fn bad_key() -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, "Invalid server export key.")
}

impl Selection {
    fn parse(key: &str) -> Option<Self> {
        let (name, version) = key.rsplit_once("-v")?;
        if !(1..=180).contains(&name.len())
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            || !matches!(version, "1" | "2")
        {
            return None;
        }
        // A daily Kline file has a UTC date prefix. Older daily exports
        // and all other periods use an explicit pair of millisecond bounds.
        let daily = name.as_bytes().first()?.is_ascii_digit();
        let (stream, start, end) = if daily {
            let date = NaiveDate::parse_from_str(name.get(..10)?, "%Y-%m-%d").ok()?;
            let start =
                u64::try_from(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis()).ok()?;
            (name.get(10..)?.strip_prefix('-')?, start, start + DAY)
        } else {
            let (prefix, end) = name.rsplit_once('-')?;
            let (stream, start) = prefix.rsplit_once('-')?;
            (stream, start.parse().ok()?, end.parse().ok()?)
        };
        let mut tokens = stream.split('-');
        let (exchange, market, symbol, feed) = (
            tokens.next()?,
            tokens.next()?,
            tokens.next()?,
            tokens.next()?,
        );
        let interval = if feed == "kline" {
            Some(tokens.next()?)
        } else {
            None
        };
        let source = tokens.next()?;
        if tokens.next().is_some() || (daily && interval.is_none()) {
            return None;
        }
        let request: Request = serde_json::from_value(json!({
            "exchange": exchange, "market": market, "symbol": symbol, "feed": feed,
            "kline_interval": interval, "source": source, "from_ms": start, "to_ms": end,
        }))
        .ok()?;
        if request.series_window(end).ok()? != (start..end) {
            return None;
        }
        // Validate the stream against the same catalog as the exporter.
        // Restore just one instant to avoid planning a multi-year file list
        // or applying a moving exchange retention limit to saved history.
        let mut probe = request.clone();
        probe.to_ms = Some(start + 1);
        let plan = probe.restore_plan(end).ok()?;
        if plan.schema_version != version.parse::<u8>().ok()?
            || super::super::stream_name(&plan.request) != stream
        {
            return None;
        }
        let step = if request.feed == Feed::Kline {
            Some(candle_ms(interval?).ok()?)
        } else {
            None
        };
        Some(Self {
            request,
            version: plan.schema_version,
            step,
        })
    }

    pub(super) fn scan(
        &self,
        path: &Path,
        mut visit: impl FnMut(u64, storage::Receipt),
    ) -> anyhow::Result<Coverage> {
        let mut result = Coverage::default();
        let mut starts = Vec::new();
        let window = self.request.window();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            // A .writing-* staging directory never represents a saved part.
            let Ok(start) = name.parse::<u64>() else {
                continue;
            };
            if !entry.file_type()?.is_dir() || !window.contains(&start) || name != start.to_string()
            {
                result.invalid_parts += 1;
                continue;
            }
            starts.push(start);
        }
        starts.sort_unstable();
        for start in starts {
            let file = path.join(start.to_string());
            let Ok((part, metadata)) = storage::inspect(&file, start, window.end, self.version)
            else {
                result.invalid_parts += 1;
                continue;
            };
            if result.ranges.last().is_some_and(|r| r.to_ms > start)
                || self.step.is_some_and(|step| {
                    !start.is_multiple_of(step) || !part.to_ms.is_multiple_of(step)
                })
            {
                result.invalid_parts += 1;
                continue;
            }
            if let Some(last) = result.ranges.last_mut()
                && last.to_ms == start
            {
                last.to_ms = part.to_ms;
            } else {
                result.ranges.push(Span {
                    from_ms: start,
                    to_ms: part.to_ms,
                });
            }
            result.parts += 1;
            result.rows = result
                .rows
                .checked_add(part.rows)
                .context("Invalid row count")?;
            result.bytes = result
                .bytes
                .checked_add(part.bytes)
                .context("Invalid byte count")?;
            result.missing_bars = result
                .missing_bars
                .checked_add(part.missing_bars)
                .context("Invalid candle count")?;
            if quality::interval(self).is_some() {
                let hash = &mut result.fingerprint;
                for n in [start, part.to_ms, part.rows, part.bytes, part.missing_bars] {
                    hash.update(n.to_le_bytes());
                }
                hash.update(part.sha256.as_bytes());
                hash.update(
                    metadata
                        .modified()?
                        .duration_since(std::time::UNIX_EPOCH)?
                        .as_nanos()
                        .to_le_bytes(),
                );
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    hash.update(metadata.ino().to_le_bytes());
                    hash.update(metadata.ctime().to_le_bytes());
                    hash.update(metadata.ctime_nsec().to_le_bytes());
                }
            }
            visit(start, part);
        }
        result.complete = result.invalid_parts == 0
            && matches!(&result.ranges[..], [r]
            if r.from_ms == window.start && r.to_ms == window.end);
        Ok(result)
    }
}

#[derive(Serialize)]
struct Span {
    from_ms: u64,
    to_ms: u64,
}

#[derive(Default, Serialize)]
pub(super) struct Coverage {
    #[serde(skip)]
    fingerprint: Sha256,
    ranges: Vec<Span>,
    parts: u64,
    pub(super) invalid_parts: u64,
    bytes: u64,
    rows: u64,
    missing_bars: u64,
    complete: bool,
}

impl Coverage {
    pub(super) fn signature(&self) -> String {
        format!("{:x}", self.fingerprint.clone().finalize())
    }
}

pub(super) fn selection(root: &Path, key: &str) -> Result<Selection, ApiError> {
    let selection = Selection::parse(key).ok_or_else(bad_key)?;
    if !directory(root)? || !directory(&root.join(key))? {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "Server export not found.",
        ));
    }
    Ok(selection)
}

fn directory(path: &Path) -> Result<bool, ApiError> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        _ => Err(ApiError::new(
            StatusCode::CONFLICT,
            "Invalid server export directory.",
        )),
    }
}

pub(super) fn remove(
    root: &Path,
    key: &str,
    expected: super::RemoveQuery,
    revoked: &tokio_util::sync::CancellationToken,
) -> Result<(), ApiError> {
    let selection = Selection::parse(key).ok_or_else(bad_key)?;
    let dir = root.join(key);
    if !directory(root)? || !directory(&dir)? {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "Server export not found.",
        ));
    }
    let unsafe_files = || {
        ApiError::new(
            StatusCode::CONFLICT,
            "Unexpected files or invalid parts. Inspect this export on the server before deleting it.",
        )
    };
    let coverage = selection.scan(&dir, |_, _| {})?;
    if coverage.invalid_parts > 0 || coverage.parts == 0 {
        return Err(unsafe_files());
    }
    if (expected.parts, expected.bytes) != (coverage.parts, coverage.bytes) {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "The saved export changed. Refresh Saved on server and confirm the new size.",
        ));
    }
    // Listing intentionally ignores unknown files and unfinished writes.
    // Deletion must reject both, even in one subdirectory of a large export.
    for entry in fs::read_dir(&dir).map_err(anyhow::Error::from)? {
        let entry = entry.map_err(anyhow::Error::from)?;
        let name = entry.file_name();
        if !entry.file_type().map_err(anyhow::Error::from)?.is_dir()
            || name.to_str().and_then(|v| v.parse::<u64>().ok()).is_none()
        {
            return Err(unsafe_files());
        }
        for child in fs::read_dir(entry.path()).map_err(anyhow::Error::from)? {
            let child = child.map_err(anyhow::Error::from)?;
            if !child.file_type().map_err(anyhow::Error::from)?.is_file()
                || !matches!(
                    child.file_name().to_str(),
                    Some(storage::DATA | storage::META)
                )
            {
                return Err(unsafe_files());
            }
        }
    }
    if revoked.is_cancelled() {
        return Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked"));
    }
    // A single rename takes only this key out of the visible inventory.
    // Unlinking its files preserves open downloads and links in other exports.
    let trash = tempfile::Builder::new()
        .prefix(".deleting-")
        .tempdir_in(root)
        .context("Cannot stage server export removal")?;
    fs::rename(&dir, trash.path().join("parts")).context("Cannot detach saved export")?;
    quality::forget(root, key);
    trash.close().context("Cannot remove saved export files")?;
    crate::files::sync_parent(&dir)?;
    Ok(())
}

pub(super) fn list(root: &Path, after: Option<&str>, limit: usize) -> Result<Value, ApiError> {
    if after.is_some_and(|key| Selection::parse(key).is_none()) {
        return Err(bad_key());
    }
    let mut skipped = 0u64;
    let mut keys = Vec::new();
    if directory(root)? {
        for entry in fs::read_dir(root).map_err(anyhow::Error::from)? {
            let entry = entry.map_err(anyhow::Error::from)?;
            let kind = entry.file_type().map_err(anyhow::Error::from)?;
            if kind.is_file() || entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            let Ok(name) = entry.file_name().into_string() else {
                skipped += 1;
                continue;
            };
            if after.is_some_and(|cursor| name.as_str() <= cursor) {
                continue;
            }
            if kind.is_dir() {
                keys.push(name);
            } else {
                skipped += 1;
            }
        }
    }
    keys.sort_unstable();
    let mut series = Vec::<Value>::new();
    let mut next = None;
    for key in keys {
        let Some(selection) = Selection::parse(&key) else {
            skipped += 1;
            continue;
        };
        let path = root.join(&key);
        let coverage = selection.scan(&path, |_, _| {})?;
        if coverage.parts == 0 && coverage.invalid_parts == 0 {
            continue;
        }
        if series.len() == limit {
            next = series.last().map(|s| s["key"].clone());
            break;
        }
        let mut item = json!(coverage);
        item["quality"] = quality::summary(root, &key, &selection, &coverage);
        let fields = item.as_object_mut().expect("Coverage object");
        fields.extend(
            json!(selection.request)
                .as_object()
                .expect("History request")
                .clone(),
        );
        item["key"] = key.into();
        item["schema_version"] = selection.version.into();
        item["kline_interval"] = selection.request.kline_interval.into();
        series.push(item);
    }
    Ok(json!({"series":series,"next_after":next,"skipped_series":skipped}))
}

pub(super) fn parts(
    root: &Path,
    key: &str,
    after_ms: Option<u64>,
    limit: usize,
) -> Result<Value, ApiError> {
    let selection = Selection::parse(key).ok_or_else(bad_key)?;
    let dir = root.join(key);
    if !directory(root)? || !directory(&dir)? {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "Server export not found.",
        ));
    }
    let mut parts = Vec::new();
    let mut last = None;
    let mut more = false;
    let coverage = selection.scan(&dir, |start, part| {
        if after_ms.is_none_or(|after| start > after) {
            if parts.len() < limit {
                last = Some(start);
                parts.push(part);
            } else {
                more = true;
            }
        }
    })?;
    Ok(
        json!({"key":key,"parts":parts,"next_after_ms":if more { last } else { None },
        "invalid_parts":coverage.invalid_parts}),
    )
}
