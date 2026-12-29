//! Prepared exports use the same scheduler as direct downloads. Committed
//! gzip members form restart boundaries for sequential archives and Kline.
use super::{
    ApiError, App, Plan, Request, client, delivery, execute, export, preflight,
    queue::{self, Artifact, Conversion, Edit, Permit},
};
use crate::exchange::archives::Availability;
use crate::{
    exchange::archives::Priority,
    model::{Feed, now_ms},
};
use axum::{
    Extension, Json,
    body::Body,
    extract::{Path, State, rejection::JsonRejection},
    http::StatusCode,
};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use tokio::{fs::File, io::AsyncWriteExt};
use tokio_util::sync::CancellationToken;

pub(crate) async fn list(State(app): State<App>) -> Json<Value> {
    let mut report = app.history.list();
    report["server_ms"] = crate::model::now_ms().into();
    report["range_limits"] = serde_json::json!(app.history.ranges.get());
    Json(report)
}
pub(crate) async fn detail(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    app.history.detail(&id).map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Update {
    priority: Priority,
}

pub(crate) async fn priority(
    State(app): State<App>,
    Path(id): Path<String>,
    body: Result<Json<Update>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(update) = body.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Specify low, normal or high priority.",
        )
    })?;
    app.history
        .edit(id, Edit::Priority(update.priority))
        .await
        .map(Json)
}

pub(crate) async fn remove(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    app.history.edit(id, Edit::Remove).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn pause(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    app.history.edit(id, Edit::Pause).await.map(Json)
}

pub(crate) async fn resume(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    restart(app, revoked, id, false).await
}
pub(crate) async fn retry(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    restart(app, revoked, id, true).await
}

async fn restart(
    app: App,
    revoked: CancellationToken,
    id: String,
    retry: bool,
) -> Result<Json<Value>, ApiError> {
    // Keep the commit and worker launch together if the client disconnects.
    app.jobs
        .clone()
        .spawn(async move {
            let (response, slot) = app.history.resume(&id, retry).await?;
            launch(app, revoked, slot);
            Ok(Json(response))
        })
        .await
        .map_err(anyhow::Error::from)?
}

pub(crate) async fn submit(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    body: Result<Json<Request>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(q) = body.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid history request. Check the fields, priority and conversion mode.",
        )
    })?;
    let submission = tokio::select! {
        biased;
        _ = app.stop.cancelled() => return Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => return Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        guard = app.history.mutations.clone().lock_owned() => guard,
    };
    // Keep admission and launch in one tracked task even if the caller
    // disconnects before we finish synchronizing the queue index.
    app.jobs
        .clone()
        .spawn_blocking(move || {
            let _submission = submission;
            let plan = super::admit(&app.history, q)?;
            let (response, slot) = app.history.submit_background(&plan)?;
            if let Some(slot) = slot {
                launch(app, revoked, slot);
            }
            Ok((StatusCode::ACCEPTED, Json(response)))
        })
        .await
        .map_err(anyhow::Error::from)?
}

pub(super) fn launch(app: App, revoked: CancellationToken, slot: Permit) {
    app.jobs.clone().spawn(async move {
        let result = prepare(&app, &revoked, &slot).await;
        if result.as_ref().is_err_and(|error| error.2.is_none()) && app.stop.is_cancelled() {
            slot.stopping();
        } else {
            slot.finish(result.map_err(Into::into));
        }
        drop(slot);
        app.history.save_logged().await;
    });
}

pub(super) fn space() -> ApiError {
    ApiError::new(
        StatusCode::INSUFFICIENT_STORAGE,
        "Insufficient disk space for History. Check free space and the recorder disk reserve.",
    )
}

pub(super) fn corrupt_checkpoint(slot: &Permit) -> ApiError {
    // Leave the output reservation in place until normal worker cleanup
    // removes the file. An explicit retry must rebuild from the first page.
    slot.job.reset_checkpoint();
    ApiError::new(
        StatusCode::CONFLICT,
        "History checkpoint failed verification. Retry to rebuild.",
    )
}

async fn prepare(
    app: &App,
    revoked: &CancellationToken,
    slot: &Permit,
) -> Result<Arc<Artifact>, ApiError> {
    slot.wait(app, revoked).await?;
    let job = &slot.job;
    let start = *job.checkpoint.lock().unwrap();
    app.engine
        .history_scratch(app.host.borrow().history_free(), 65536)
        .ok_or_else(space)?;
    let mut options = File::options();
    options.append(true).read(true);
    if start.bytes == 0 {
        // An interrupted first member may have left an uncommitted file.
        match tokio::fs::remove_file(app.history.path(&job.id)).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(space()),
            _ => (),
        }
        options.create_new(true);
    }
    #[cfg(unix)]
    options.mode(0o600);
    let path = app.history.path(&job.id);
    let mut file = options.open(&path).await.map_err(|error| {
        if start.bytes > 0 && error.kind() == std::io::ErrorKind::NotFound {
            corrupt_checkpoint(slot)
        } else {
            space()
        }
    })?;
    if start.bytes > 0 {
        let bytes = file.metadata().await.map_err(|_| space())?.len();
        if bytes < start.bytes {
            return Err(corrupt_checkpoint(slot));
        }
        // A pause can race final worker teardown after the last write has
        // completed. Discard that uncommitted suffix just as on cold restart.
        if bytes > start.bytes {
            file.set_len(start.bytes).await.map_err(|_| space())?;
        }
    }
    let run = async {
        if start.bytes > 0 {
            delivery::verify_checkpoint(&app.history, slot, &file, start.bytes).await?;
        }
        let plan = job
            .execution_plan(now_ms())
            .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, err.to_string()))?;
        let mut length = start.bytes;
        if !plan.archives.is_empty() && job.conversion == Conversion::Sequential {
            periods(app, revoked, slot, plan, &mut file, &mut length).await?;
        } else {
            if plan.request.feed == Feed::Kline {
                length = super::klines::write(app, revoked, slot, &mut file)
                    .await?
                    .bytes;
            } else {
                let response = execute(app.clone(), revoked.clone(), plan, slot.clone()).await?;
                write(app, slot, &mut file, &mut length, response.into_body()).await?;
            }
            file.sync_data().await.map_err(|_| space())?;
        }
        let integrity = job.digest_blocks(length);
        if integrity.last().is_none_or(|block| block.end != length) {
            return Err(ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Missing history output digest.",
            ));
        }
        Ok::<_, ApiError>((length, integrity))
    };
    let outcome = tokio::select! {
        biased;
        _=app.stop.cancelled()=>Err(queue::cancelled()),
        _=revoked.cancelled()=>Err(ApiError::new(StatusCode::UNAUTHORIZED,"Token revoked")),
        _=job.cancel.cancelled()=>Err(queue::cancelled()),
        result=run=>result,
    };
    let (length, integrity) = match outcome {
        Ok(n) => n,
        Err(error) => {
            let cp = *job.checkpoint.lock().unwrap();
            let _ = file.flush().await;
            job.restore_progress(cp);
            if cp.bytes == 0 {
                drop(file);
                if let Err(e) = tokio::fs::remove_file(path).await
                    && e.kind() != std::io::ErrorKind::NotFound
                {
                    return Err(space());
                }
            } else {
                file.set_len(cp.bytes).await.map_err(|_| space())?;
            }
            job.storage.lock().unwrap().truncate(cp.bytes);
            return Err(error);
        }
    };
    Ok(Arc::new(Artifact {
        file: file.into_std().await,
        length,
        integrity,
        filename: job.filename.clone(),
        coverage: job.coverage(),
        summary: job.summary(),
        _storage: job.storage.clone(),
    }))
}

async fn periods(
    app: &App,
    revoked: &CancellationToken,
    slot: &Permit,
    mut plan: Plan,
    file: &mut File,
    length: &mut u64,
) -> Result<(), ApiError> {
    let client = client(&app.history)?;
    let start = slot.job.checkpoint.lock().unwrap().periods;
    let count = plan.archives.len();
    plan.archives.drain(..start);
    // Skip network probes for reusable periods. Do not pin earlier exports
    // through a long download or a preemption. Recheck each hit before use.
    let hits: Vec<_> = plan
        .archives
        .iter()
        .map(|f| app.history.member(&plan, f).is_some())
        .collect();
    for (archive, hit) in plan.archives.iter_mut().zip(&hits) {
        if *hit {
            archive.status = Availability::Available;
        }
    }
    if !plan.archives.is_empty() {
        plan.guard_okx(now_ms(), start > 0)?;
        preflight(app, revoked, &client, &mut plan, slot).await?;
    }
    // Keep nominal checkpoint numbers. The first and last gzip members
    // include any selected rows from the corresponding adjacent file.
    let mut before = plan
        .archives
        .first()
        .is_some_and(|f| f.guard)
        .then(|| plan.archives.remove(0));
    let mut after = if plan.archives.last().is_some_and(|f| f.guard) {
        plan.archives.pop()
    } else {
        None
    };
    let join = export::Join::default();
    for (index, (archive, was_hit)) in plan.archives.into_iter().zip(hits).enumerate() {
        let mut single = Plan {
            request: plan.request.clone(),
            instrument: plan.instrument.clone(),
            schema_version: plan.schema_version,
            archives: vec![archive.clone()],
        };
        let hit = app.history.member(&single, &single.archives[0]);
        if let Some(member) = &hit {
            let _reuse = slot.job.stage(queue::Stage::Reusing, &archive);
            let body = delivery::member_body(app.history.clone(), member, slot.job.clone());
            write(app, slot, file, length, body).await?;
        } else {
            if was_hit {
                single.archives[0].status = Availability::Unknown;
                preflight(app, revoked, &client, &mut single, slot).await?;
            }
            if let Some(extra) = before.take() {
                single.archives.insert(0, extra);
            }
            if start + index + 1 == count {
                single.archives.extend(after.take());
            }
            let body = export::start(
                app.clone(),
                revoked.clone(),
                client.clone(),
                single,
                slot.clone(),
                join.clone(),
            )
            .await;
            match body {
                Ok(body) => write(app, slot, file, length, body).await?,
                Err(ApiError(StatusCode::NOT_FOUND, message, ..)) if message == export::NO_ROWS => {
                }
                Err(err) => return Err(err),
            }
        }
        file.sync_data().await.map_err(|_| space())?;
        let done = start + index + 1;
        slot.job.commit_period(&archive, done, *length, hit)?;
        if done == count {
            break;
        }
        app.history.save().await?;
        if slot.yield_to_waiter() {
            slot.wait(app, revoked).await?;
        }
    }
    if *length == 0 {
        return Err(ApiError::new(StatusCode::NOT_FOUND, export::NO_ROWS));
    }
    Ok(())
}

// A parallel archive fetch may be throttled after the first output frame.
// Carry its typed status through the internal body to the durable job.
#[derive(Debug)]
struct StreamError(ApiError);

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.1)
    }
}

impl std::error::Error for StreamError {}

pub(super) fn stream_error(error: ApiError) -> std::io::Error {
    std::io::Error::other(StreamError(error))
}

fn body_error(error: axum::Error) -> ApiError {
    // Axum wraps both the source stream and the boxed body. Inspect the
    // chain so the number of transport wrappers does not affect retries.
    let error = anyhow::Error::new(error);
    if let Some(cause) = error.chain().find_map(|source| {
        source
            .downcast_ref::<std::io::Error>()?
            .get_ref()?
            .downcast_ref::<StreamError>()
    }) {
        let ApiError(status, message, retry) = &cause.0;
        return ApiError(*status, message.clone(), *retry);
    }
    ApiError::new(
        StatusCode::BAD_GATEWAY,
        format!("Export interrupted. {error}"),
    )
}

pub(super) async fn write(
    app: &App,
    slot: &Permit,
    file: &mut File,
    length: &mut u64,
    body: Body,
) -> Result<(), ApiError> {
    let mut data = body.into_data_stream();
    let mut pending = None;
    while let Some(piece) = data.next().await {
        let piece = piece.map_err(body_error)?;
        let n = piece.len() as u64;
        if n == 0 {
            continue;
        }
        let claim = slot.job.claim_write(app, n).ok_or_else(space)?;
        slot.job.grow_output(n).await?;
        file.write_all(&piece).await.map_err(|_| space())?;
        // Tokio can return with the last write still running. Its predecessor
        // has completed by the time the next nonempty write succeeds.
        drop(pending.replace(claim));
        *length += n;
    }
    file.flush().await.map_err(|_| space())
}

#[tokio::test]
async fn preserve_throttle_after_streaming_has_started() {
    let failure = stream_error(ApiError::rate_limited(23, "Exchange cooldown"));
    let source = futures_util::stream::iter([
        Ok(axum::body::Bytes::from_static(include_bytes!(
            "../../../tests/data/futures-trades.json"
        ))),
        Err(failure),
    ]);
    let mut frames = Body::from_stream(source).into_data_stream();
    assert!(frames.next().await.unwrap().is_ok());
    let error = body_error(frames.next().await.unwrap().unwrap_err());
    assert_eq!(error.0, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(error.2, Some(23));
}
