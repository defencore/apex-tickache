//! Pinned, sealed-only replay. A checkpoint commits only the requested
//! rows of one member, after the entire compressed member was verified.
use super::{ApiError, App, Output, Snapshot, conflict, scan_trades, slot, stream_body};
use crate::{
    api::{check_version, manifest_pin, with_manifest},
    model::MemberDigest,
};
use anyhow::{Context, ensure};
use axum::{
    Extension,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use std::{io::Write, path::Path as FsPath};
use tokio_util::sync::CancellationToken;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct Options {
    after_id: u64,
    through_id: Option<u64>,
    manifest_version: Option<String>,
}

struct Transfer {
    after: u64,
    windows: Vec<(Snapshot, u64)>,
}

impl Transfer {
    fn plan(list: &[Snapshot], after: u64, through: Option<u64>) -> Result<Self, ApiError> {
        if through.is_some_and(|end| end <= after) {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "Use through_id greater than after_id",
            ));
        }
        let tip = list
            .last()
            .and_then(|w| w.last_id.number())
            .ok_or_else(conflict)?;
        let through = through.unwrap_or(tip);
        if through > tip || after > tip {
            return Err(conflict());
        }
        let offset = list.partition_point(|w| w.last_id.number().is_some_and(|n| n <= after));
        let mut cursor = after;
        let mut windows = Vec::new();
        for w in &list[offset..] {
            if cursor == through {
                break;
            }
            let next = cursor + 1;
            let first = w.first_id.number().ok_or_else(conflict)?;
            let last = w.last_id.number().ok_or_else(conflict)?;
            // Reject known holes before committing HTTP headers. A clipped
            // member can have gaps outside the requested range.
            if !(first..=last).contains(&next)
                || (!windows.is_empty() && first != next)
                || (first == next
                    && last <= through
                    && (last - first).checked_add(1) != Some(w.rows))
                || !matches!(w.member().digest, MemberDigest::Expected(_))
            {
                return Err(conflict());
            }
            cursor = last.min(through);
            windows.push((w.clone(), cursor));
        }
        if cursor != through {
            return Err(conflict());
        }
        Ok(Self { after, windows })
    }

    fn send(self, dir: &FsPath, out: &mut Output) -> anyhow::Result<()> {
        let mut cursor = self.after;
        for (snapshot, end) in self.windows {
            let start = snapshot.start_ms;
            let before = cursor;
            let mut previous = None;
            let prefix = format!(
                r#"{{"type":"record","window_start_ms":{start},"provisional":true,"data":"#
            );
            scan_trades(dir, &snapshot, |_, trade, line| {
                // A clipped request may have a large prefix or suffix during
                // which no output is produced. Check cancellation there too.
                ensure!(
                    !out.tx.is_closed() && !out.stop.is_cancelled() && !out.revoked.is_cancelled(),
                    "Trade replay cancelled"
                );
                let id = trade.id.number().context("Expected a numeric trade ID")?;
                ensure!(previous.is_none_or(|p| p < id), "Unordered trade IDs");
                previous = Some(id);
                if id <= before || id > end {
                    return Ok(());
                }
                ensure!(cursor.checked_add(1) == Some(id), "Missing trade ID");
                cursor = id;
                // scan_trades has already parsed this complete JSON line.
                // Preserve decimal text without serializing the trade again.
                out.chunk.extend_from_slice(prefix.as_bytes());
                out.chunk.extend_from_slice(&line[..line.len() - 1]);
                out.chunk.push(b'}');
                out.finish_line()
            })?;
            ensure!(cursor == end, "Incomplete trade member");
            write!(
                out.chunk,
                r#"{{"type":"checkpoint","window_start_ms":{start},"next_after_id":{cursor},"rows":{}}}"#,
                cursor - before
            )?;
            out.finish_line()?;
        }
        write!(
            out.chunk,
            r#"{{"type":"complete","next_after_id":{cursor},"rows":{}}}"#,
            cursor - self.after
        )?;
        out.finish_line()
    }
}

pub(in crate::api) async fn replay_stream(
    State(app): State<App>,
    Path(id): Path<String>,
    Extension(revoked): Extension<CancellationToken>,
    query: Result<Query<Options>, QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(q) = query.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Use numeric after_id and optional through_id and manifest_version",
        )
    })?;
    let pin = manifest_pin(q.manifest_version.as_deref())?;
    let permit = slot()?;
    let (version, transfer) = with_manifest(&app.engine, &id, move |view| {
        if view.config.exchange != "binance" || !view.config.feed.is_trade() {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "ID replay requires Binance trades or agg_trades",
            ));
        }
        check_version(pin, view.version)?;
        Ok((
            view.version,
            Transfer::plan(&view.windows, q.after_id, q.through_id)?,
        ))
    })
    .await?;
    let dir = app.engine.stream_dir(&id);
    let body = stream_body(&app, revoked, permit, move |out| transfer.send(&dir, out));
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-ndjson".to_owned()),
            (
                header::HeaderName::from_static("x-manifest-version"),
                format!("{version:032x}"),
            ),
        ],
        body,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::super::tests::config;
    use super::*;
    use crate::{
        exchange::recorded_trades,
        model::IdPolicy,
        storage::{Store, archive_path},
    };
    use serde_json::{Value, json};
    use tokio::sync::mpsc;

    #[test]
    fn sealed_stream_checks_ids_and_commits_only_the_selected_rows() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let rows = recorded_trades();
        let id = |n: usize| rows[n].id.number().unwrap();
        let mut store = Store::open(
            root.path(),
            &config(),
            rows[0].received_ms,
            IdPolicy::Sequential,
        )?;
        for row in &rows {
            store.append(row)?;
        }
        store.tick(rows.last().unwrap().received_ms + config().interval_ms())?;
        let windows = store.snapshots();
        assert_eq!(windows.len(), 2);
        // The two captured pages have a real gap. No stream may silently
        // bridge it, including one that starts in the first member.
        let plan = |after, through| Transfer::plan(windows, after, through);
        assert_eq!(plan(id(0), None).err().unwrap().0, StatusCode::CONFLICT);
        assert!(plan(id(0) - 2, None).is_err());
        assert!(plan(id(63), Some(id(63))).is_err());
        assert!(plan(id(63), Some(id(63) + 1)).is_err());
        assert!(plan(id(63), None).unwrap().windows.is_empty());
        let (tx, _rx) = mpsc::channel(2);
        let mut out = Output {
            chunk: Vec::new(),
            tx,
            stop: CancellationToken::new(),
            revoked: CancellationToken::new(),
        };
        let start = windows[0].start_ms;
        plan(id(1), Some(id(9)))
            .unwrap()
            .send(root.path(), &mut out)?;
        let frames = serde_json::Deserializer::from_slice(&out.chunk)
            .into_iter::<Value>()
            .collect::<serde_json::Result<Vec<_>>>()?;
        assert_eq!(frames.len(), 10);
        for (frame, trade) in frames[..8].iter().zip(&rows[2..10]) {
            assert_eq!(
                *frame,
                json!({
                    "type":"record", "window_start_ms":start, "data":trade, "provisional":true
                })
            );
        }
        assert_eq!(
            frames[8],
            json!({
                "type":"checkpoint", "window_start_ms":start, "next_after_id":id(9), "rows":8
            })
        );
        assert_eq!(
            frames[9],
            json!({"type":"complete", "next_after_id":id(9), "rows":8})
        );
        out.chunk.clear();
        out.revoked.cancel();
        assert!(
            plan(id(32), None)
                .unwrap()
                .send(root.path(), &mut out)
                .is_err()
        );
        assert!(out.chunk.is_empty());
        Ok(())
    }

    #[test]
    fn sealed_stream_never_commits_damaged_expired_or_gapped_members() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let rows = recorded_trades();
        let id = |n: usize| rows[n].id.number().unwrap();
        let mut store = Store::open(
            root.path(),
            &config(),
            rows[0].received_ms,
            IdPolicy::Sequential,
        )?;
        for i in [0, 1, 2, 4, 5] {
            store.append(&rows[i])?;
        }
        store.tick(rows[0].received_ms + config().interval_ms())?;
        let windows = store.snapshots();
        let (tx, _rx) = mpsc::channel(2);
        let mut out = Output {
            chunk: Vec::new(),
            tx,
            stop: CancellationToken::new(),
            revoked: CancellationToken::new(),
        };
        assert!(Transfer::plan(windows, id(0) - 1, None).is_err());
        // A hole may only become visible during the decode of a clipped window.
        let transfer = Transfer::plan(windows, id(0), Some(id(4))).unwrap();
        assert!(transfer.send(root.path(), &mut out).is_err());
        let path = archive_path(root.path(), &windows[0]);
        let mut damaged = std::fs::read(&path)?;
        damaged[4] ^= 1; // Gzip MTIME leaves the rows and decoder CRC intact.
        std::fs::write(&path, damaged)?;
        let read = || Transfer::plan(windows, id(0), Some(id(1))).unwrap();
        assert!(read().send(root.path(), &mut out).is_err());
        std::fs::remove_file(path)?;
        assert!(read().send(root.path(), &mut out).is_err());
        for frame in serde_json::Deserializer::from_slice(&out.chunk).into_iter::<Value>() {
            assert_eq!(frame?["type"], "record");
        }
        let mut legacy = windows[0].clone();
        legacy.sha256 = None;
        assert!(Transfer::plan(&[legacy], id(0), Some(id(1))).is_err());
        Ok(())
    }
}
