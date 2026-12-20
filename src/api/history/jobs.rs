//! Prepared exports use the same scheduler as direct downloads. Committed
//! gzip members form restart boundaries for sequential archive jobs.
use super::{
    ApiError, App, Plan, Request, client, delivery, execute, export, preflight,
    queue::{self, Artifact, Conversion, Permit},
};
use crate::exchange::archives::Availability;
use crate::{exchange::archives::Priority, model::now_ms};
use axum::{
    Extension, Json,
    body::Body,
    extract::{Path, State, rejection::JsonRejection},
    http::StatusCode,
};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::{fs::File, io::AsyncWriteExt};
use tokio_util::sync::CancellationToken;

pub(crate) async fn list(State(app): State<App>) -> Json<Value> {
    Json(app.history.list())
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
    let result = app.history.priority(&id, update.priority)?;
    app.history.save().await?;
    Ok(Json(result))
}

pub(crate) async fn remove(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    app.history.remove(&id)?;
    app.history.save().await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn pause(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let result = app.history.pause(&id)?;
    app.history.save().await?;
    Ok(Json(result))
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
    let (response, slot) = app.history.resume(&id, retry)?;
    enqueue(app, revoked, slot).await?;
    Ok(Json(response))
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
    let plan = q
        .plan(now_ms())
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, e.to_string()))?;
    let (response, slot) = app.history.submit_background(&plan)?;
    if let Some(slot) = slot {
        enqueue(app, revoked, slot).await?;
    }
    Ok((StatusCode::ACCEPTED, Json(response)))
}

async fn enqueue(app: App, revoked: CancellationToken, slot: Permit) -> Result<(), ApiError> {
    // Finish admission even if the caller disconnects during the atomic write.
    app.jobs
        .clone()
        .spawn(async move {
            if let Err(err) = app.history.save().await {
                slot.job.cancel.cancel();
                return Err(err);
            }
            launch(app, revoked, slot);
            Ok(())
        })
        .await
        .map_err(anyhow::Error::from)?
}

pub(super) fn launch(app: App, revoked: CancellationToken, slot: Permit) {
    app.jobs.clone().spawn(async move {
        let result = prepare(&app, &revoked, &slot).await;
        if result.is_err() && app.stop.is_cancelled() {
            slot.stopping();
        } else {
            slot.finish(result.map_err(|err| err.1));
        }
        drop(slot);
        app.history.save_logged().await;
    });
}

fn space() -> ApiError {
    ApiError::new(
        StatusCode::INSUFFICIENT_STORAGE,
        "Insufficient space for the prepared export. Remove completed jobs or use direct download.",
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
        .history_scratch(app.host.borrow().disk_free_bytes, 65536)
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
    let mut file = options.open(&path).await.map_err(|_| space())?;
    if start.bytes > 0 && file.metadata().await.map_err(|_| space())?.len() != start.bytes {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "History checkpoint length changed. Remove this job and submit a new export.",
        ));
    }
    let run = async {
        let plan = job.request.clone().plan(now_ms())?;
        let mut length = start.bytes;
        if !plan.archives.is_empty() && job.conversion == Conversion::Sequential {
            periods(app, revoked, slot, plan, &mut file, &mut length).await?;
        } else {
            let response = execute(app.clone(), revoked.clone(), plan, slot.clone()).await?;
            write(
                app,
                slot,
                &mut file,
                &mut length,
                response.into_body(),
                None,
            )
            .await?;
            file.flush().await.map_err(|_| space())?;
            file.sync_data().await.map_err(|_| space())?;
        }
        Ok::<_, ApiError>(length)
    };
    let outcome = tokio::select! {
        biased;
        _=app.stop.cancelled()=>Err(queue::cancelled()),
        _=revoked.cancelled()=>Err(ApiError::new(StatusCode::UNAUTHORIZED,"Token revoked")),
        _=job.cancel.cancelled()=>Err(queue::cancelled()),
        result=run=>result,
    };
    let length = match outcome {
        Ok(n) => n,
        Err(error) => {
            let cp = *job.checkpoint.lock().unwrap();
            let _ = file.flush().await;
            if cp.bytes == 0 {
                drop(file);
                let _ = tokio::fs::remove_file(path).await;
            } else {
                file.set_len(cp.bytes).await.map_err(|_| space())?;
            }
            job.storage.lock().unwrap().truncate(cp.bytes);
            job.restore_progress(cp);
            return Err(error);
        }
    };
    Ok(Arc::new(Artifact {
        file: file.into_std().await,
        length,
        filename: job.filename.clone(),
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
    let client = client()?;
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
        preflight(app, revoked, &client, &mut plan, slot).await?;
    }
    for (index, (archive, was_hit)) in plan.archives.into_iter().zip(hits).enumerate() {
        let mut single = Plan {
            request: plan.request.clone(),
            instrument: plan.instrument.clone(),
            schema_version: plan.schema_version,
            archives: vec![archive.clone()],
        };
        let hit = app.history.member(&single, &single.archives[0]);
        let mut digest = Sha256::new();
        if let Some(member) = &hit {
            let body = delivery::member_body(app.history.clone(), member, slot.job.clone());
            write(app, slot, file, length, body, None).await?;
        } else {
            if was_hit {
                single.archives[0].status = Availability::Unknown;
                preflight(app, revoked, &client, &mut single, slot).await?;
            }
            let body = export::start(
                app.clone(),
                revoked.clone(),
                client.clone(),
                single,
                slot.clone(),
            )
            .await;
            match body {
                Ok(body) => write(app, slot, file, length, body, Some(&mut digest)).await?,
                Err(ApiError(StatusCode::NOT_FOUND, message)) if message == export::NO_ROWS => {}
                Err(err) => return Err(err),
            }
        }
        file.flush().await.map_err(|_| space())?;
        file.sync_data().await.map_err(|_| space())?;
        let done = start + index + 1;
        slot.job
            .commit_period(&archive, done, digest.finalize().into(), hit);
        if done == count {
            break;
        }
        app.history.save().await?;
        if slot.yield_to_higher_priority() {
            slot.wait(app, revoked).await?;
        }
    }
    if *length == 0 {
        return Err(ApiError::new(StatusCode::NOT_FOUND, export::NO_ROWS));
    }
    Ok(())
}

async fn write(
    app: &App,
    slot: &Permit,
    file: &mut File,
    length: &mut u64,
    body: Body,
    mut digest: Option<&mut Sha256>,
) -> Result<(), ApiError> {
    let mut data = body.into_data_stream();
    while let Some(piece) = data.next().await {
        let piece = piece.map_err(|err| {
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                format!("Export interrupted. {err}"),
            )
        })?;
        if let Some(hash) = &mut digest {
            hash.update(&piece);
        }
        let n = piece.len() as u64;
        app.engine
            .history_scratch(app.host.borrow().disk_free_bytes, n)
            .ok_or_else(space)?;
        slot.job.storage.lock().unwrap().grow(n)?;
        file.write_all(&piece).await.map_err(|_| space())?;
        *length += n;
    }
    Ok(())
}
