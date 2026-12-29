//! A single policy for the downloader, output readers, converter and cache.
//! Only application limits are mutable. Kernel ceilings remain host policy.
use super::{ApiError, App, Queue, StatusCode};
use crate::files;
use anyhow::{Context, Result, ensure};
use axum::{
    Extension, Json,
    extract::{State, rejection::JsonRejection},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    env, fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{RwLock, RwLockReadGuard, atomic::Ordering::Relaxed},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct Budget {
    pub scratch_bytes: u64,
    pub raw_cache_limit: u64,
    pub download_bytes_per_second: u64,
    pub output_bps: u64,
    pub cpu_percent: u64,
}

fn number(key: &str, default: u64) -> Result<u64> {
    match env::var(key) {
        Ok(value) => value.parse().with_context(|| format!("Invalid {key}")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

pub(in crate::api::history) struct Policy {
    current: RwLock<Budget>,
    pub defaults: Budget,
    pub minima: Budget,
    pub maxima: Budget,
    path: Option<PathBuf>,
}

impl Policy {
    pub(super) fn load(queue: &Path) -> Result<Self> {
        let scratch = number("TICKACHE_HISTORY_SCRATCH_BYTES", 1 << 30)?;
        let input = number("TICKACHE_HISTORY_DOWNLOAD_BPS", 4 << 20)?;
        let output = number("TICKACHE_HISTORY_OUTPUT_BPS", 8 << 20)?;
        let cpu = number("TICKACHE_HISTORY_CPU_PERCENT", 40)?;
        ensure!(
            scratch > 0,
            "TICKACHE_HISTORY_SCRATCH_BYTES must be positive"
        );
        ensure!(input > 0, "TICKACHE_HISTORY_DOWNLOAD_BPS must be positive");
        ensure!(
            output >= 16 << 10,
            "TICKACHE_HISTORY_OUTPUT_BPS must be at least 16384"
        );
        ensure!(
            (1..=100).contains(&cpu),
            "TICKACHE_HISTORY_CPU_PERCENT must be 1–100"
        );
        let defaults = Budget {
            scratch_bytes: scratch,
            raw_cache_limit: number("TICKACHE_HISTORY_RAW_CACHE_BYTES", 256 << 20)?
                .min(scratch / 4),
            download_bytes_per_second: input,
            output_bps: output,
            cpu_percent: cpu,
        };
        let mut policy = Self {
            current: RwLock::new(defaults),
            defaults,
            minima: Budget {
                // Existing installations can use lower custom startup values.
                scratch_bytes: scratch.min(1 << 20),
                raw_cache_limit: 0,
                download_bytes_per_second: input.min(16 << 10),
                output_bps: 16 << 10,
                cpu_percent: 1,
            },
            maxima: Budget {
                scratch_bytes: scratch.max(1 << 40),
                raw_cache_limit: scratch.max(1 << 40) / 4,
                download_bytes_per_second: input.max(1 << 30),
                output_bps: output.max(1 << 30),
                cpu_percent: if env::var("TICKACHE_HISTORY_CGROUP").as_deref() == Ok("1") {
                    cpu
                } else {
                    100
                },
            },
            path: queue.parent().map(|p| p.join("history-resources.json")),
        };
        if let Some(path) = &policy.path {
            match policy.read(path) {
                Ok(saved) => *policy.current.get_mut().unwrap() = saved,
                Err(error) => {
                    tracing::warn!(%error, "Cannot read History resource limits, using startup defaults")
                }
            }
        }
        Ok(policy)
    }

    fn read(&self, path: &Path) -> Result<Budget> {
        let meta = match fs::symlink_metadata(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(self.defaults),
            result => result?,
        };
        ensure!(
            meta.is_file() && meta.len() <= 4096,
            "Invalid History resource file"
        );
        let saved = serde_json::from_slice(&fs::read(path)?)?;
        self.validate(saved)?;
        Ok(saved)
    }

    fn validate(&self, next: Budget) -> Result<()> {
        let lo = self.minima;
        let hi = self.maxima;
        for (key, value, min, max) in [
            (
                "scratch_bytes",
                next.scratch_bytes,
                lo.scratch_bytes,
                hi.scratch_bytes,
            ),
            (
                "raw_cache_limit",
                next.raw_cache_limit,
                0,
                next.scratch_bytes / 4,
            ),
            (
                "download_bytes_per_second",
                next.download_bytes_per_second,
                lo.download_bytes_per_second,
                hi.download_bytes_per_second,
            ),
            ("output_bps", next.output_bps, lo.output_bps, hi.output_bps),
            ("cpu_percent", next.cpu_percent, 1, hi.cpu_percent),
        ] {
            ensure!(
                (min..=max).contains(&value),
                "{key} must be between {min} and {max}"
            );
        }
        Ok(())
    }

    pub(super) fn guard(&self) -> RwLockReadGuard<'_, Budget> {
        self.current.read().unwrap()
    }

    pub(in crate::api::history) fn get(&self) -> Budget {
        *self.guard()
    }

    #[cfg(test)]
    pub(in crate::api::history) fn adjust(&self, change: impl FnOnce(&mut Budget)) {
        change(&mut self.current.write().unwrap());
    }
}

impl Queue {
    // Queue mutations serialize publishers. Keep fsync off the recorder
    // runtime and outside the policy lock. Existing reservations, including
    // writes admitted during fsync, continue to count against the new limit.
    fn save_resources(&self, next: Budget) -> Result<(), ApiError> {
        let policy = &self.resources.policy;
        policy
            .validate(next)
            .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, e.to_string()))?;
        if next.scratch_bytes < policy.get().scratch_bytes
            && next.scratch_bytes < self.resources.used.load(Relaxed)
        {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "Scratch space is already reserved. Free space or choose a higher limit.",
            ));
        }
        let path = policy.path.as_deref().context("Missing data directory")?;
        let published = files::publish(
            path,
            &serde_json::to_vec(&next).map_err(anyhow::Error::from)?,
        )?;
        *policy.current.write().unwrap() = next;
        self.raw.trim_to_limit();
        published.confirm()?;
        Ok(())
    }
}

pub(in crate::api) async fn update_resources(
    State(app): State<App>,
    Extension(revoked): Extension<CancellationToken>,
    body: Result<Json<Budget>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(next) = body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST,
        "Specify integer scratch_bytes, raw_cache_limit, download_bytes_per_second, output_bps and cpu_percent."))?;
    let history = app.history.clone();
    history.ensure_ready()?;
    let permit = tokio::select! {
        biased;
        _ = app.stop.cancelled() => return Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Service stopping")),
        _ = revoked.cancelled() => return Err(ApiError::new(StatusCode::UNAUTHORIZED, "Token revoked")),
        permit = history.mutations.clone().lock_owned() => permit,
    };
    app.jobs
        .spawn_blocking(move || {
            let _permit = permit;
            history.save_resources(next)
        })
        .await
        .map_err(anyhow::Error::from)??;
    Ok(super::super::jobs::list(State(app)).await)
}
