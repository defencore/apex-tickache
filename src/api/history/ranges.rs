//! Per-recorder request limits. Store these outside the transient export
//! directory so recovery or quarantine of a queue cannot reset the policy.
use super::{ApiError, App, RangeLimits, source_catalog};
use crate::files;
use anyhow::{Result, ensure};
use axum::{
    Extension, Json,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
};
use serde_json::Value;
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::RwLock,
};
use tokio_util::sync::CancellationToken;

pub(super) struct Settings {
    path: Option<PathBuf>,
    limits: RwLock<RangeLimits>,
}

fn read(path: &Path) -> Result<RangeLimits> {
    let meta = match fs::symlink_metadata(path) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(RangeLimits::default()),
        result => result?,
    };
    ensure!(
        meta.is_file() && meta.len() <= 4096,
        "Invalid History limits file"
    );
    let limits: RangeLimits = serde_json::from_slice(&fs::read(path)?)?;
    limits.validate()?;
    Ok(limits)
}

impl Settings {
    pub(super) fn load(queue: &Path) -> Self {
        let path = queue.parent().map(|dir| dir.join("history-limits.json"));
        let limits = path.as_deref().map_or_else(RangeLimits::default, |path| {
            read(path).unwrap_or_else(|error| {
                // A broken History preference must not stop live recording.
                tracing::warn!(%error, "Cannot read History limits, using defaults");
                RangeLimits::default()
            })
        });
        Self {
            path,
            limits: RwLock::new(limits),
        }
    }

    pub(super) fn get(&self) -> RangeLimits {
        *self.limits.read().unwrap()
    }

    // The queue mutation permit serializes writers. Readers keep using
    // the previous limits until the complete replacement is visible.
    fn save(&self, next: RangeLimits) -> Result<()> {
        let path = self
            .path
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("Missing data directory"))?;
        let published = files::publish(path, &serde_json::to_vec(&next)?)?;
        *self.limits.write().unwrap() = next;
        published.confirm()
    }
}

pub(in crate::api) async fn update_limits(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    body: Result<Json<RangeLimits>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(limits) = body.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Specify integer daily_files, hourly_files, monthly_files and kline_days.",
        )
    })?;
    limits
        .validate()
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, e.to_string()))?;
    let history = app.history.clone();
    let permit = tokio::select! {
        biased;
        _ = app.stop.cancelled() => return Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => return Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        permit = history.mutations.clone().lock_owned() => permit,
    };
    app.jobs
        .spawn_blocking(move || {
            let _permit = permit;
            history.ranges.save(limits)
        })
        .await
        .map_err(anyhow::Error::from)??;
    Ok(source_catalog(&app, limits))
}
