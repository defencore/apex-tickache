use super::{Adapters, Engine, Worker};
use crate::metrics::Host;
use crate::model::{Snapshot, Subscription};
use anyhow::{Context, Result};
use futures_util::future::join_all;
use serde_json::{Value, json};
use std::{
    env,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, time};
use tokio_util::sync::CancellationToken;

const POLL: Duration = Duration::from_secs(2);

// Advisory only. Limit enforcement always uses actual cache and disk samples.
#[derive(Default)]
pub(super) struct Forecast {
    enabled: usize,
    sampled: usize,
    projected: u64,
    growth: u64,
}

impl Forecast {
    pub(super) fn include(
        &mut self,
        config: &Subscription,
        enabled: bool,
        current: u64,
        snapshots: &[Snapshot],
    ) -> (usize, Option<u64>) {
        let mut count = 0;
        let mut bytes = 0u128;
        if enabled {
            self.enabled += 1;
            // Bound status cost independently of retention. Ignore windows
            // affected by startup, disconnects and unresolved coverage.
            for s in snapshots.iter().rev().take(60) {
                if !s.partial && s.gaps == 0 && s.interruptions.is_empty() {
                    count += 1;
                    bytes += u128::from(s.bytes);
                }
            }
        }
        let estimate = (count > 0).then(|| {
            self.sampled += 1;
            let windows = config.retention_ms().div_ceil(config.interval_ms());
            let projected = (bytes * u128::from(windows)).div_ceil(count as u128);
            u64::try_from(projected).unwrap_or(u64::MAX)
        });
        // A quiet stream cannot cancel the projected growth of a busy one.
        let target = current.max(estimate.unwrap_or_default());
        self.projected = self.projected.saturating_add(target);
        self.growth = self.growth.saturating_add(target - current);
        (count, estimate)
    }

    pub(super) fn report(&self, limits: &Pressure, free: Option<u64>) -> Value {
        let limit = limits.max_cache_bytes;
        json!({
            "enabled_streams": self.enabled,
            "sampled_streams": self.sampled,
            "projected_cache_bytes": self.projected,
            "cache_limit_exceeded": limit > 0 && self.projected >= limit,
            "disk_reserve_at_risk": free.map(|n| self.growth >= n.saturating_sub(limits.min_free_bytes)),
        })
    }
}

#[derive(Default)]
pub(super) struct Pressure {
    max_cache_bytes: u64,
    min_free_bytes: u64,
    reason: Mutex<Option<&'static str>>,
}

fn limit(key: &str, default: u64) -> Result<u64> {
    match env::var(key) {
        Ok(value) => value
            .parse()
            .with_context(|| format!("Invalid byte limit in {key}")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error).context(format!("Invalid byte limit in {key}")),
    }
}

impl Pressure {
    pub(super) fn configured(&self) -> bool {
        self.max_cache_bytes > 0 || self.min_free_bytes > 0
    }

    pub(super) fn suspended(&self) -> bool {
        self.reason.lock().unwrap().is_some()
    }

    fn check(&self, used: u64, free: Option<u64>, suspended: bool) -> Option<&'static str> {
        let max = self.max_cache_bytes;
        let min = self.min_free_bytes;
        // Resume with 5% headroom, rounded up even for a sub-20-byte limit.
        // Subtract to avoid overflow for limits near u64::MAX.
        let margin = |limit: u64| if suspended { limit.div_ceil(20) } else { 1 };
        if min > 0 {
            let Some(free) = free else {
                return Some("disk_unavailable");
            };
            if free.saturating_sub(min) < margin(min) {
                return Some("disk_reserve");
            }
        }
        (max > 0 && max.saturating_sub(used) < margin(max)).then_some("cache_limit")
    }
}

impl Engine {
    pub async fn load_guarded(
        root: PathBuf,
        adapters: Adapters,
        stop: CancellationToken,
    ) -> Result<(Arc<Self>, watch::Receiver<Host>)> {
        crate::storage::Settings::read()?;
        let pressure = Pressure {
            max_cache_bytes: limit("TICKACHE_MAX_CACHE_BYTES", 4 << 30)?,
            min_free_bytes: limit("TICKACHE_MIN_FREE_BYTES", 1 << 30)?,
            ..Pressure::default()
        };
        if !pressure.configured() {
            let engine = Self::load(root, adapters).await?;
            let host = crate::metrics::monitor(engine.root.clone());
            return Ok((Arc::new(engine), host));
        }
        let engine = Arc::new(Self::restore(root, adapters, pressure).await?);
        // Replay and expiry can materially change available space. Only
        // admit producers on the basis of a post-recovery disk sample.
        let mut host = crate::metrics::monitor(engine.root.clone());
        if engine.pressure.min_free_bytes > 0 && host.borrow().disk_free_bytes.is_none() {
            let _ = time::timeout(POLL, host.changed()).await;
        }
        let free = host.borrow_and_update().disk_free_bytes;
        engine.apply_pressure(free, true, &stop).await?;
        let weak = Arc::downgrade(&engine);
        let api_host = host.clone();
        tokio::spawn(async move {
            let mut sampled = time::Instant::now();
            loop {
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = time::sleep(POLL) => {}
                }
                let Some(engine) = weak.upgrade() else { break };
                let free = match host.has_changed() {
                    Ok(true) => {
                        sampled = time::Instant::now();
                        host.borrow_and_update().disk_free_bytes
                    }
                    Ok(false) if sampled.elapsed() < 3 * POLL => host.borrow().disk_free_bytes,
                    _ => None,
                };
                if let Err(error) = engine.apply_pressure(free, false, &stop).await {
                    tracing::error!(%error, "Could not suspend all writers cleanly");
                }
            }
        });
        Ok((engine, api_host))
    }

    /// Temporary history downloads share the recorder's volume. Never spend
    /// the configured reserve or compete with a suspended cache for free space.
    pub(crate) fn history_scratch(
        &self,
        free: Option<u64>,
        bytes: u64,
    ) -> Option<&std::path::Path> {
        let needed = self
            .pressure
            .min_free_bytes
            .checked_add(bytes)?
            .checked_add(64 << 20)?;
        (!self.pressure.suspended() && free? > needed).then_some(&self.root)
    }

    pub fn storage_pressure(&self) -> Value {
        let reason = *self.pressure.reason.lock().unwrap();
        json!({
            "max_cache_bytes": self.pressure.max_cache_bytes,
            "min_free_bytes": self.pressure.min_free_bytes,
            "suspended": reason.is_some(),
            "reason": reason,
        })
    }

    async fn apply_pressure(
        &self,
        free: Option<u64>,
        initial: bool,
        stop: &CancellationToken,
    ) -> Result<()> {
        // Serialize source transitions with subscribe, pause, clear and shutdown.
        // Never change a subscription's persisted intent during an automatic suspension.
        let mut workers = self.workers.lock().await;
        if stop.is_cancelled() {
            return Ok(());
        }
        let used = workers
            .values()
            .map(Worker::cache_bytes)
            .fold(0, u64::saturating_add);
        let suspended = self.pressure.suspended();
        let reason = self.pressure.check(used, free, suspended);
        *self.pressure.reason.lock().unwrap() = reason;
        if !initial && reason.is_some() == suspended {
            return Ok(());
        }
        let enabled = workers.values_mut().filter(|worker| worker.enabled);
        if let Some(reason) = reason {
            tracing::warn!(
                reason,
                used,
                ?free,
                "Suspending capture for storage pressure"
            );
            for result in join_all(enabled.map(Worker::suspend)).await {
                result?;
            }
        } else {
            if suspended {
                tracing::info!(used, ?free, "Resuming capture after storage pressure");
            }
            for worker in enabled {
                worker.start(
                    self.adapters[&worker.config.exchange].clone(),
                    self.latency.clone(),
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::{Change, Error, Saved},
        exchange,
        model::{Feed, Market, Subscription},
    };
    use std::fs;

    #[test]
    fn retention_forecast_uses_complete_archives_and_only_charges_growth() -> Result<()> {
        use crate::{model::IdPolicy, storage::Store};
        let dir = tempfile::tempdir()?;
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = exchange::recorded_trades();
        let start = rows[0].received_ms / cfg.interval_ms() * cfg.interval_ms();
        let mut store = Store::open(dir.path(), &cfg, start, IdPolicy::Sequential)?;
        store.append(&rows[0])?;
        store.tick(start + cfg.interval_ms())?;
        let archive = &store.snapshots()[0];
        let size = archive.bytes;
        let mut forecast = Forecast::default();
        assert_eq!(
            forecast.include(&cfg, true, size, store.snapshots()),
            (1, Some(size * 192))
        );
        let mut interrupted = archive.clone();
        interrupted.partial = true;
        assert_eq!(
            forecast.include(&cfg, true, size, &[interrupted]),
            (0, None)
        );
        assert_eq!(
            forecast.include(&cfg, false, size, store.snapshots()),
            (0, None)
        );
        let limits = Pressure {
            max_cache_bytes: size * 194,
            min_free_bytes: size,
            ..Pressure::default()
        };
        let report = forecast.report(&limits, Some(size * 192));
        assert_eq!(report["enabled_streams"], 2);
        assert_eq!(report["sampled_streams"], 1);
        assert_eq!(report["projected_cache_bytes"], size * 194);
        assert_eq!(report["cache_limit_exceeded"], true);
        assert_eq!(report["disk_reserve_at_risk"], true);
        assert_eq!(
            forecast.report(&limits, Some(size * 192 + 1))["disk_reserve_at_risk"],
            false
        );
        assert!(forecast.report(&limits, None)["disk_reserve_at_risk"].is_null());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn suspension_preserves_capture_intent_and_respects_a_manual_pause() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("subscriptions.json");
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::OrderBook,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let saved = serde_json::to_vec(&[Saved {
            config: config.clone(),
            enabled: true,
        }])?;
        fs::write(&path, &saved)?;
        let pressure = Pressure {
            min_free_bytes: 100,
            ..Pressure::default()
        };
        let engine =
            Engine::restore(dir.path().to_owned(), exchange::adapters()?, pressure).await?;
        let stop = CancellationToken::new();
        engine.apply_pressure(None, true, &stop).await?;
        assert_eq!(engine.storage_pressure()["reason"], "disk_unavailable");
        let (ready, status) = engine.readiness().await;
        assert!(!ready);
        assert_eq!(status["streams"][0]["reason"], "suspended");
        assert_eq!(engine.status().await[0]["state"], "suspended");
        assert!(engine.healthy());
        // Repeating an already enabled subscription stays idempotent.
        engine
            .change(Change::Subscribe(config.clone()))
            .await
            .unwrap();
        engine.change(Change::Clear(None)).await.unwrap();
        engine.apply_pressure(Some(104), false, &stop).await?;
        assert_eq!(engine.status().await[0]["state"], "suspended");
        assert_eq!(engine.storage_pressure()["reason"], "disk_reserve");

        // Resume and suspend on the same runtime thread before the production
        // socket task is polled. This test requires no network access.
        engine.apply_pressure(Some(105), false, &stop).await?;
        assert_eq!(engine.status().await[0]["state"], "connecting");
        engine.apply_pressure(Some(100), false, &stop).await?;
        assert_eq!(engine.status().await[0]["state"], "suspended");
        assert_eq!(fs::read(&path)?, saved);

        engine.change(Change::Pause(config.id())).await.unwrap();
        assert!(matches!(
            engine.change(Change::Subscribe(config)).await,
            Err(Error::Conflict(_))
        ));
        engine.apply_pressure(Some(105), false, &stop).await?;
        assert!(!engine.pressure.suspended());
        assert_eq!(engine.status().await[0]["state"], "paused");
        assert!(!serde_json::from_slice::<Vec<Saved>>(&fs::read(&path)?)?[0].enabled);
        engine.shutdown().await
    }

    #[test]
    fn explicit_zero_disables_each_limit_independently() {
        let mut p = Pressure::default();
        assert!(!p.configured());
        assert_eq!(p.check(u64::MAX, None, false), None);
        p.max_cache_bytes = 1_000;
        assert_eq!(p.check(999, None, false), None);
        assert_eq!(p.check(1_000, None, false), Some("cache_limit"));
        assert_eq!(p.check(951, None, true), Some("cache_limit"));
        assert_eq!(p.check(950, None, true), None);
        p.min_free_bytes = 100;
        assert_eq!(p.check(0, None, false), Some("disk_unavailable"));
        assert_eq!(p.check(0, Some(100), false), Some("disk_reserve"));
        assert_eq!(p.check(0, Some(101), false), None);
        assert_eq!(p.check(950, Some(104), true), Some("disk_reserve"));
        assert_eq!(p.check(951, Some(105), true), Some("cache_limit"));
        assert_eq!(p.check(950, Some(105), true), None);
    }

    #[test]
    fn headroom_rounds_up_without_overflow() {
        let p = Pressure {
            max_cache_bytes: 1,
            min_free_bytes: 1,
            ..Pressure::default()
        };
        assert_eq!(p.check(1, Some(1), true), Some("disk_reserve"));
        assert_eq!(p.check(0, Some(2), true), None);
        let p = Pressure {
            min_free_bytes: u64::MAX - 1,
            ..Pressure::default()
        };
        assert_eq!(p.check(0, Some(u64::MAX), true), Some("disk_reserve"));
    }
}
