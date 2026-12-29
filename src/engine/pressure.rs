use super::{Adapters, Engine, OpenMode, Worker};
use crate::metrics::Host;
use crate::model::{Snapshot, Subscription};
use crate::storage::replay::Accounting;
use anyhow::{Context, Result};
use futures_util::future::join_all;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, time};
use tokio_util::sync::CancellationToken;

const POLL: Duration = Duration::from_secs(2);
const FIRST_RETRY: Duration = Duration::from_secs(10);
const MAX_RETRY: Duration = Duration::from_secs(120);

// A repeatedly failing stream must neither spin nor delay another stream's
// first attempt. Forget its history after two minutes of stable operation.
struct Retry {
    after: time::Instant,
    delay: Duration,
}

impl Retry {
    fn schedule(previous: Option<&Retry>) -> Self {
        let delay = previous.map_or(FIRST_RETRY, |r| (r.delay * 2).min(MAX_RETRY));
        Self {
            after: time::Instant::now() + delay,
            delay,
        }
    }
}

// Advisory only. Limit enforcement always uses actual cache and disk samples.
#[derive(Default)]
pub(super) struct Forecast {
    enabled: usize,
    sampled: usize,
    estimated: usize,
    incomplete: usize,
    projected: u64,
    growth: u64,
    used: u64,
    // Remaining growth, projected bytes and time to produce those bytes.
    // Each subscription stops growing at its own retention ceiling.
    rates: Vec<(u64, u64, u64)>,
}

impl Forecast {
    // Paused or unavailable streams still consume cache capacity.
    pub(super) fn note_accounting(&mut self, accounting: Accounting) {
        match accounting {
            Accounting::Manifest => (),
            Accounting::Estimated => self.estimated += 1,
            Accounting::Incomplete => self.incomplete += 1,
        }
    }

    pub(super) fn include(
        &mut self,
        config: &Subscription,
        enabled: bool,
        policy: super::CachePolicy,
        suspended: bool,
        current: u64,
        snapshots: &[Snapshot],
    ) -> (usize, Option<u64>) {
        let mut count = 0;
        let mut bytes = 0u128;
        if enabled {
            self.enabled += 1;
        }
        // Bound status cost independently of retention. Ignore windows
        // affected by startup, disconnects and unresolved coverage.
        for s in snapshots.iter().rev().take(60) {
            if !s.partial && s.gaps == 0 && s.interruptions.is_empty() {
                count += 1;
                bytes += u128::from(s.bytes);
            }
        }
        let estimate = (count > 0).then(|| {
            self.sampled += usize::from(enabled);
            let windows = config.retention_ms().div_ceil(config.interval_ms());
            let projected = (bytes * u128::from(windows)).div_ceil(count as u128);
            u64::try_from(projected).unwrap_or(u64::MAX)
        });
        // A quiet stream cannot cancel the projected growth of a busy one.
        // Keep the full retention estimate for the subscription editor.
        // Shared capacity only includes growth permitted by the stream policy.
        let demand = estimate.unwrap_or_default();
        let ceiling = if policy.max_bytes > 0 {
            demand.min(policy.max_bytes)
        } else {
            demand
        };
        let target = if enabled && !suspended {
            current.max(ceiling)
        } else {
            current
        };
        self.used = self.used.saturating_add(current);
        if target > current {
            let horizon =
                config.retention_ms().div_ceil(config.interval_ms()) * config.interval_ms();
            // An earlier cutoff limits total growth without slowing the
            // measured incoming rate used to determine time to exhaustion.
            self.rates.push((target - current, demand, horizon));
        }
        self.projected = self.projected.saturating_add(target);
        self.growth = self.growth.saturating_add(target - current);
        (count, estimate)
    }

    // Find the first millisecond at which the combined projection reaches
    // headroom. Never extrapolate short-retention streams indefinitely.
    fn eta(&self, headroom: u64) -> Option<u64> {
        if headroom == 0 {
            return Some(0);
        }
        if headroom > self.growth
            || self.enabled != self.sampled
            || self.incomplete != 0
            || self.estimated != 0
        {
            return None;
        }
        let mut high = self.rates.iter().map(|r| r.2).max()?;
        let mut low = 0;
        while low < high {
            let ms = low + (high - low) / 2;
            let total: u128 = self
                .rates
                .iter()
                .map(|&(remaining, size, horizon)| {
                    (u128::from(size) * u128::from(ms) / u128::from(horizon))
                        .min(u128::from(remaining))
                })
                .sum();
            if total >= u128::from(headroom) {
                high = ms;
            } else {
                low = ms + 1;
            }
        }
        Some(low)
    }

    pub(super) fn report(&self, limits: &Pressure, free: Option<u64>) -> Value {
        let limit = limits.max_cache_bytes;
        json!({
            "enabled_streams": self.enabled,
            "sampled_streams": self.sampled,
            "estimated_streams": self.estimated,
            "incomplete_streams": self.incomplete,
            "projected_cache_bytes": self.projected,
            "cache_limit_eta_ms": (limit > 0).then(|| self.eta(limit.saturating_sub(self.used))).flatten(),
            "disk_reserve_eta_ms": free.filter(|_| limits.min_free_bytes > 0).and_then(|n| self.eta(n.saturating_sub(limits.min_free_bytes))),
            "cache_limit_exceeded": limit > 0 && self.projected >= limit,
            "disk_reserve_at_risk": free.map(|n| self.growth >= n.saturating_sub(limits.min_free_bytes)),
        })
    }
}

#[derive(Default)]
pub(super) struct Pressure {
    max_cache_bytes: u64,
    pub(super) min_free_bytes: u64,
    pub(super) repairs: crate::storage::repair::Budget,
    reason: Mutex<Option<&'static str>>,
    last_free: Mutex<Option<u64>>,
    // Lock order is changes (administrative calls only), transition, workers.
    // Pressure probes must not queue behind a long purge or journal replay.
    pub(super) transition: tokio::sync::Mutex<()>,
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

// Measure a single set of priorities and limits for a pressure pass.
// Admission also uses this path, before a source can open its first socket.
struct Headroom {
    used: u64,
    free: Option<u64>,
    highest: super::policy::Priority,
}

impl Headroom {
    fn measure(workers: &super::Workers, free: Option<u64>) -> Self {
        let mut used = 0u64;
        let mut highest = None;
        for w in workers.values() {
            let bytes = w.cache_bytes();
            used = used.saturating_add(bytes);
            if w.enabled
                && !w.writer_closed()
                && !w.clearing
                && !w.reconfiguring
                && !w
                    .cache_policy
                    .capped(bytes, w.budget_pressure == Some("stream_limit"))
            {
                highest = highest.max(Some(w.cache_policy.priority));
            }
        }
        Self {
            used,
            free,
            highest: highest.unwrap_or_default(),
        }
    }

    fn restriction(&self, pressure: &Pressure, worker: &Worker) -> Option<&'static str> {
        let policy = worker.cache_policy;
        let prior = worker.budget_pressure;
        let reserved = prior == Some("priority_reserve");
        let max = pressure.max_cache_bytes;
        let min = pressure.min_free_bytes;
        if policy.capped(worker.cache_bytes(), prior == Some("stream_limit")) {
            Some("stream_limit")
        } else if policy.reserved(self.highest, reserved, max, max.saturating_sub(self.used))
            || self.free.is_some_and(|n| {
                policy.reserved(self.highest, reserved, min, n.saturating_sub(min))
            })
        {
            Some("priority_reserve")
        } else {
            None
        }
    }
}

impl Pressure {
    // Called under the registry lock, as is the periodic free-space update.
    // Keep existing suspensions until the monitor observes enough headroom.
    pub(super) fn allows_start(&self, workers: &mut super::Workers, id: &str) -> bool {
        let worker = &workers[id];
        if worker.budget_pressure.is_some() || self.suspended() {
            return false;
        }
        if !self.configured() {
            return true;
        }
        let free = *self.last_free.lock().unwrap();
        let room = Headroom::measure(workers, free);
        let reason = room.restriction(self, worker);
        workers.get_mut(id).unwrap().budget_pressure = reason;
        reason.is_none() && self.check(room.used, free, false).is_none()
    }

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
        let pressure = Pressure {
            max_cache_bytes: limit("TICKACHE_MAX_CACHE_BYTES", 4 << 30)?,
            min_free_bytes: limit("TICKACHE_MIN_FREE_BYTES", 1 << 30)?,
            ..Pressure::default()
        };
        let engine = Arc::new(if pressure.configured() {
            Self::restore(root, adapters, pressure).await?
        } else {
            Self::load(root, adapters).await?
        });
        // Replay and expiry can materially change available space. Only
        // admit producers on the basis of a post-recovery disk sample.
        let mut host = crate::metrics::monitor(engine.root.clone());
        engine.pressure.repairs.bind(
            host.clone(),
            engine.pressure.min_free_bytes.saturating_add(64 << 20),
        );
        if engine.pressure.min_free_bytes > 0 && host.borrow().disk_free_bytes.is_none() {
            let _ = time::timeout(POLL, host.changed()).await;
        }
        let free = host.borrow_and_update().disk_free_bytes;
        engine.apply_pressure(free, true, &stop).await?;
        // A writer can fail after startup even with both limits disabled.
        // Keep recovery separate so disk replay never stalls pressure probes.
        let mut retries = engine
            .workers
            .lock()
            .await
            .iter()
            .filter(|(_, w)| w.restore_pending())
            .map(|(id, _)| (id.clone(), Retry::schedule(None)))
            .collect();
        let restores = {
            let weak = Arc::downgrade(&engine);
            let stop = stop.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = stop.cancelled() => break,
                        _ = time::sleep(POLL) => {}
                    }
                    let Some(engine) = weak.upgrade() else { break };
                    engine.supervision.reopen.mark();
                    engine.retry_restores(&stop, &mut retries).await;
                }
            })
        };
        let weak = Arc::downgrade(&engine);
        let api_host = host.clone();
        let pressure = tokio::spawn(async move {
            let mut sampled = time::Instant::now();
            loop {
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = time::sleep(POLL) => {}
                }
                let Some(engine) = weak.upgrade() else { break };
                engine.supervision.pressure.mark();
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
        engine
            .supervision
            .watch([restores.abort_handle(), pressure.abort_handle()]);
        Ok((engine, api_host))
    }

    // Never hold the reader map or stall the shared pressure monitor during
    // replay. Only this task retries saved streams, one store at a time.
    async fn retry_restores(
        &self,
        stop: &CancellationToken,
        retries: &mut BTreeMap<String, Retry>,
    ) {
        let pending: Vec<_> = {
            let workers = self.workers.lock().await;
            let now = time::Instant::now();
            retries.retain(|id, r| {
                workers
                    .get(id)
                    .is_some_and(|w| w.writer_closed() || now < r.after + (MAX_RETRY - r.delay))
            });
            workers
                .iter()
                .filter(|(id, w)| {
                    w.writer_closed()
                        && (!w.restore_pending() || retries.get(*id).is_none_or(|r| r.after <= now))
                })
                .map(|(id, _)| id.clone())
                .collect()
        };
        for id in pending {
            self.supervision.reopen.mark();
            let change = self.changes.lock().await;
            if stop.is_cancelled() {
                return;
            }
            let _replay = self.replay.lock().await;
            let (config, drain) = {
                let _transition = self.pressure.transition.lock().await;
                let mut workers = self.workers.lock().await;
                let Some(worker) = workers.get_mut(&id).filter(|w| w.writer_closed()) else {
                    continue;
                };
                let drain = (!worker.restore_pending()).then(|| worker.retire_failed());
                (worker.config.clone(), drain)
            };
            // The pending entry fences reads, clear, forget and reconfigure.
            // Pause can still commit its intent while we drain and reopen.
            drop(change);
            if let Some(drain) = drain {
                if let Err(error) = drain.await {
                    tracing::warn!(stream=%id, %error, "Recovering failed writer from disk");
                }
                let mut workers = self.workers.lock().await;
                let Some(pending) = workers.get_mut(&id) else {
                    return;
                };
                // The retiring writer can report failure after a concurrent
                // pause. Keep the pause visible even during retry backoff.
                if !pending.enabled {
                    pending.restore_intent(false);
                }
            }
            if stop.is_cancelled() {
                return;
            }
            let previous = retries.get(&id);
            if previous.is_some_and(|r| r.after > time::Instant::now()) {
                continue;
            }
            retries.insert(id.clone(), Retry::schedule(previous));
            let adapter = &self.adapters[&config.exchange];
            let mut worker = match Worker::open(
                self.stream_dir(&id),
                config,
                adapter.as_ref(),
                &self.writers,
                self.pressure.min_free_bytes,
                crate::model::now_ms(),
                OpenMode::Retry(self.supervision.reopen.clone()),
            )
            .await
            {
                Ok(worker) => worker,
                Err(error) => {
                    if let Some(worker) = self.workers.lock().await.get(&id) {
                        worker.restore_failed(&error);
                    }
                    tracing::error!(stream=%id, error=%format_args!("{error:#}"), "Stream storage recovery retry failed");
                    continue;
                }
            };
            let mut workers = self.workers.lock().await;
            let Some(pending) = workers.get_mut(&id) else {
                // Shutdown already took the registry while we were opening.
                drop(workers);
                if let Err(error) = worker.shutdown().await {
                    tracing::error!(stream=%id, %error, "Recovered writer failed during shutdown");
                }
                return;
            };
            debug_assert!(pending.restore_pending() && pending.config == worker.config);
            worker.set_policy(pending.cache_policy, pending.enabled);
            worker.restore_intent(pending.enabled);
            *pending = worker;
            if !pending.restore_pending() {
                tracing::info!(stream=%id, "Stream storage recovery complete");
            }
        }
    }

    fn history_floor(&self, persistent: bool) -> Option<u64> {
        // A full live cache is a retention policy, not a full filesystem.
        // Disk failures and the recorder's physical reserve still apply.
        match *self.pressure.reason.lock().unwrap() {
            None => {}
            Some("cache_limit") if persistent => {}
            Some(_) => return None,
        }
        let floor = self.pressure.min_free_bytes.checked_add(64 << 20)?;
        Some(if persistent {
            floor.max(2 << 30)
        } else {
            floor
        })
    }

    /// Preflight only. Every actual write must also claim space so parallel
    /// conversion and download cannot spend the same headroom.
    pub(crate) fn history_scratch(
        &self,
        free: Option<u64>,
        bytes: u64,
    ) -> Option<&std::path::Path> {
        (free? > self.history_floor(false)?.checked_add(bytes)?).then_some(&self.root)
    }

    pub(crate) fn history_write(
        &self,
        host: &Host,
        bytes: u64,
    ) -> Option<crate::metrics::HistoryWrite> {
        host.history_write(self.history_floor(false)?, bytes)
    }

    /// Series inputs and saved parts share the recorder's disk sample and
    /// pending writes. Keep at least 2 GiB available on that filesystem.
    pub(crate) fn series_scratch(&self, free: Option<u64>, bytes: u64) -> Option<&std::path::Path> {
        (free? > self.history_floor(true)?.checked_add(bytes)?).then_some(&self.root)
    }

    pub(crate) fn series_write(
        &self,
        host: &Host,
        bytes: u64,
    ) -> Option<crate::metrics::HistoryWrite> {
        host.history_write(self.history_floor(true)?, bytes)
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
        // Hold the transition gate until every drained cursor is installed.
        // Administrative operations fence their stream before releasing it.
        let _transition = self.pressure.transition.lock().await;
        let mut workers = self.workers.lock().await;
        if stop.is_cancelled() {
            return Ok(());
        }
        *self.pressure.last_free.lock().unwrap() = free;
        let room = Headroom::measure(&workers, free);
        let used = room.used;
        let suspended = self.pressure.suspended();
        let reason = self.pressure.check(used, free, suspended);
        *self.pressure.reason.lock().unwrap() = reason;
        if let Some(reason) = reason {
            if initial || !suspended {
                tracing::warn!(
                    reason,
                    used,
                    ?free,
                    "Suspending capture for storage pressure"
                );
            }
        } else if suspended {
            tracing::info!(used, ?free, "Resuming capture after storage pressure");
        }
        let mut drains = Vec::new();
        for worker in workers
            .values_mut()
            .filter(|w| w.enabled && !w.clearing && !w.reconfiguring && !w.writer_closed())
        {
            worker.budget_pressure = room.restriction(&self.pressure, worker);
            if reason.is_some() || worker.budget_pressure.is_some() {
                if initial || !worker.waiting_to_start() {
                    let id = worker.config.id();
                    let drain = worker.suspend();
                    drains.push(async move { (id, drain.await) });
                }
            } else if worker.waiting_to_start() {
                worker.start(
                    self.adapters[&worker.config.exchange].clone(),
                    self.latency.clone(),
                    self.pressure.repairs.clone(),
                );
            }
        }
        if drains.is_empty() {
            return Ok(());
        }
        drop(workers);
        let results = join_all(drains).await;
        let mut workers = self.workers.lock().await;
        // A single failed writer must not discard the cursors of others.
        let mut outcome = Ok(());
        for (id, result) in results {
            match result {
                Ok(cursor) => workers
                    .get_mut(&id)
                    .context("Suspended worker missing")?
                    .suspended_at(cursor),
                Err(error) => outcome = Err(error.context(id)),
            }
        }
        outcome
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

    #[tokio::test]
    async fn series_shares_disk_claims_but_not_the_live_cache_cap() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut engine = Engine::load(root.path().to_owned(), Default::default()).await?;
        let floor = 2 << 30;
        let host = Host::test_disk(floor + 10);
        assert!(engine.series_scratch(None, 1).is_none());
        assert!(engine.series_write(&Host::default(), 1).is_none());
        assert!(engine.series_scratch(host.history_free(), 10).is_none());
        assert!(engine.series_scratch(host.history_free(), 9).is_some());
        let _pending = engine.history_write(&host, 4).unwrap();
        *engine.pressure.reason.lock().unwrap() = Some("cache_limit");
        assert!(engine.history_scratch(host.history_free(), 1).is_none());
        assert!(engine.history_write(&host, 1).is_none());
        assert!(engine.series_scratch(host.history_free(), 5).is_some());
        assert!(engine.series_write(&host, 6).is_none());
        let _saved = engine.series_write(&host, 5).unwrap();
        assert!(engine.series_write(&host, 1).is_none());

        let ample = Host::test_disk(8 << 30);
        for reason in ["disk_reserve", "disk_unavailable"] {
            *engine.pressure.reason.lock().unwrap() = Some(reason);
            assert!(engine.series_scratch(ample.history_free(), 1).is_none());
            assert!(engine.series_write(&ample, 1).is_none());
        }
        *engine.pressure.reason.lock().unwrap() = None;
        engine.pressure.min_free_bytes = 3 << 30;
        let limited = Host::test_disk((3 << 30) + (64 << 20) + 2);
        assert!(engine.series_write(&limited, 2).is_none());
        assert!(engine.series_write(&limited, 1).is_some());
        engine.pressure.min_free_bytes = u64::MAX;
        assert!(engine.series_scratch(Some(u64::MAX), 0).is_none());
        assert!(engine.series_write(&ample, 1).is_none());
        engine.shutdown().await
    }

    #[tokio::test]
    async fn startup_prioritizes_enabled_streams_and_checks_exchange_limits() -> Result<()> {
        let root = tempfile::tempdir()?;
        let engine = Engine::load(root.path().to_owned(), exchange::adapters()?).await?;
        let entries = |pause_first: bool| {
            ["SOLUSDT", "BTCUSDT", "ETHUSDT", "XRPUSDT", "BNBUSDT"]
                .into_iter()
                .enumerate()
                .map(|(index, symbol)| Saved {
                    cache_policy: Default::default(),
                    config: Subscription {
                        symbol: symbol.into(),
                        exchange: "binance".into(),
                        market: Market::Futures,
                        feed: Feed::Trades,
                        kline_interval: None,
                        interval_minutes: 15,
                        retention_hours: 48,
                        depth: None,
                        update_ms: None,
                    },
                    enabled: !pause_first || index > 0,
                })
                .collect()
        };
        let plan = engine.startup_plan(entries(true))?;
        assert!(plan[..4].iter().all(|(_, entry)| entry.enabled));
        assert!(!plan[4].1.enabled);
        assert!(engine.startup_plan(entries(false)).is_err());
        engine.shutdown().await
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unavailable_store_still_counts_toward_the_logical_limit() -> Result<()> {
        use crate::{model::IdPolicy, storage::Store};
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let id = config.id();
        let root = tempfile::tempdir()?;
        let dir = root.path().join("streams").join(&id);
        let row = exchange::recorded_trades().remove(0);
        let start = row.received_ms / config.interval_ms() * config.interval_ms();
        let mut store = Store::open(&dir, &config, start, IdPolicy::Sequential)?;
        store.append(&row)?;
        store.tick(start + config.interval_ms())?;
        let size = store.snapshots()[0].bytes;
        drop(store);
        fs::write(
            root.path().join("subscriptions.json"),
            serde_json::to_vec(&[Saved {
                cache_policy: Default::default(),
                config,
                enabled: false,
            }])?,
        )?;
        // Fail before the store can read any snapshot metadata.
        let obstruction = dir.join(".retired");
        fs::write(&obstruction, [])?;
        let limits = Pressure {
            max_cache_bytes: size,
            min_free_bytes: 1,
            ..Pressure::default()
        };
        let engine = Engine::restore(root.path().to_owned(), exchange::adapters()?, limits).await?;
        let stop = CancellationToken::new();
        engine.apply_pressure(Some(u64::MAX), true, &stop).await?;
        assert_eq!(engine.storage_pressure()["reason"], "cache_limit");
        let (streams, forecast) =
            engine
                .status_batch()
                .await
                .with_forecast(&engine, Some(u64::MAX), false);
        assert_eq!(forecast["estimated_streams"], 1);
        assert_eq!(forecast["incomplete_streams"], 0);
        let (brief, scrape) = engine.status_batch().await.metrics(&engine, Some(0));
        assert_eq!(scrape["cache_limit_eta_ms"], 0);
        assert_eq!(scrape["disk_reserve_eta_ms"], 0);
        assert_eq!(
            brief[0]["storage"]["last_seal_sync_ms"],
            streams[0]["storage"]["last_seal_sync_ms"]
        );
        assert!(brief[0]["storage"].get("last_seal_sync_ms").is_some());
        assert!(brief[0]["quality"].get("local_queue_ms").is_none());
        assert_eq!(streams[0]["cache_accounting"], "estimated");
        let usage = streams[0]["cache_bytes"].as_u64().unwrap();
        assert!(usage >= size && size > 0);

        // The next scan cannot read the window. Keep charging the last
        // measurement until recovery establishes the authoritative count.
        let window = dir.join(start.to_string());
        let saved = root.path().join("saved");
        fs::rename(&window, &saved)?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&saved, &window)?;
        #[cfg(not(unix))]
        fs::write(&window, [])?;
        let mut retries = BTreeMap::new();
        engine.retry_restores(&stop, &mut retries).await;
        let (streams, forecast) =
            engine
                .status_batch()
                .await
                .with_forecast(&engine, Some(u64::MAX), false);
        assert_eq!(forecast["estimated_streams"], 0);
        assert_eq!(forecast["incomplete_streams"], 1);
        assert_eq!(streams[0]["cache_accounting"], "incomplete");
        assert_eq!(streams[0]["cache_bytes"], usage);
        fs::remove_file(&window)?;
        fs::rename(saved, window)?;
        fs::remove_file(obstruction)?;
        retries.get_mut(&id).unwrap().after = time::Instant::now();
        engine.retry_restores(&stop, &mut retries).await;
        assert_eq!(engine.status().await[0]["cache_accounting"], "manifest");
        engine.shutdown().await
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unreadable_saved_store_is_fenced_without_disabling_other_streams() -> Result<()> {
        let good = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let broken = Subscription {
            symbol: "BTCUSDT".into(),
            ..good.clone()
        };
        let id = broken.id();
        for enabled in [true, false] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("subscriptions.json");
            let saved = serde_json::to_vec(&[
                Saved {
                    cache_policy: Default::default(),
                    config: broken.clone(),
                    enabled,
                },
                Saved {
                    cache_policy: Default::default(),
                    config: good.clone(),
                    enabled: false,
                },
            ])?;
            fs::write(&path, &saved)?;
            let dir = root.path().join("streams").join(&id);
            fs::create_dir_all(&dir)?;
            // A real filesystem error even when tests run as root. An old
            // retirement directory cannot be cleaned up if it is a file.
            let obstruction = dir.join(".retired");
            fs::write(&obstruction, [])?;
            let engine = Engine::load(root.path().to_owned(), exchange::adapters()?).await?;
            assert!(engine.healthy());
            assert!(engine.open_window(&good.id()).await.unwrap().is_none());
            assert!(matches!(
                engine.open_window(&id).await,
                Err(Error::Conflict(_))
            ));
            assert!(matches!(
                engine.change(Change::Clear(None)).await,
                Err(Error::Conflict(_))
            ));
            let (ready, report) = engine.readiness().await;
            assert_eq!(ready, !enabled);
            if enabled {
                assert_eq!(report["streams"][0]["reason"], "failed");
            }
            let statuses = engine.status().await;
            let failed = statuses.iter().find(|s| s["id"] == id).unwrap();
            assert_eq!(failed["state"], if enabled { "failed" } else { "paused" });
            assert!(failed["last_error"].as_str().unwrap().contains("Retrying"));
            let stop = CancellationToken::new();
            let mut retries = BTreeMap::new();
            engine.retry_restores(&stop, &mut retries).await;
            assert_eq!(retries[&id].delay, FIRST_RETRY);
            assert!(obstruction.is_file());
            fs::remove_file(&obstruction)?;
            engine.retry_restores(&stop, &mut retries).await;
            assert!(engine.workers.lock().await[&id].restore_pending());
            retries.get_mut(&id).unwrap().after = time::Instant::now();
            engine.retry_restores(&stop, &mut retries).await;
            assert_eq!(engine.workers.lock().await[&id].waiting_to_start(), enabled);
            assert!(engine.open_window(&id).await.unwrap().is_none());
            assert_eq!(fs::read(&path)?, saved);
            assert!(
                engine
                    .status()
                    .await
                    .iter()
                    .all(|s| s["last_error"].is_null())
            );
            engine.shutdown().await?;

            // Local storage isolation must never mask an invalid subscription.
            let mut invalid = broken.clone();
            invalid.interval_minutes = 0;
            let untouched = root.path().join("streams").join(good.id()).join(".retired");
            fs::create_dir(&untouched)?;
            fs::write(
                &path,
                serde_json::to_vec(&[
                    Saved {
                        cache_policy: Default::default(),
                        config: good.clone(),
                        enabled: false,
                    },
                    Saved {
                        cache_policy: Default::default(),
                        config: invalid,
                        enabled,
                    },
                ])?,
            )?;
            assert!(
                Engine::load(root.path().to_owned(), exchange::adapters()?)
                    .await
                    .is_err()
            );
            assert!(
                untouched.is_dir(),
                "validation must precede all disk recovery"
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn failed_writer_rejects_duplicate_subscriptions_and_recovers_per_stream() -> Result<()> {
        use crate::{api::Action, model::IdPolicy, storage::Store};
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let id = config.id();
        let rows = exchange::recorded_trades();
        let start = rows[0].received_ms / config.interval_ms() * config.interval_ms();
        let now = start + config.interval_ms();
        for action in [None, Some(Action::Stop), Some(Action::Restart)] {
            let root = tempfile::tempdir()?;
            let engine = Engine::load(root.path().to_owned(), exchange::adapters()?).await?;
            let dir = engine.stream_dir(&id);
            let mut store = Store::open(&dir, &config, start, IdPolicy::Sequential)?;
            store.append(&rows[0])?;
            store.tick(now)?;
            drop(store);
            let mut worker = Worker::open(
                dir.clone(),
                config.clone(),
                engine.adapters[&config.exchange].as_ref(),
                &engine.writers,
                0,
                now,
                OpenMode::Strict,
            )
            .await?;
            worker.enabled = true;
            engine.workers.lock().await.insert(id.clone(), worker);

            // The real retire rename must fail without deleting the archive.
            let obstruction = dir.join(".retired");
            fs::write(&obstruction, [])?;
            assert!(
                engine
                    .change(Change::Clear(Some(id.clone())))
                    .await
                    .is_err()
            );
            time::timeout(Duration::from_secs(2), async {
                while !engine.workers.lock().await[&id].writer_closed() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            assert!(!engine.readiness().await.0);
            assert!(matches!(
                engine
                    .change(Change::Subscribe {
                        condition: Default::default(),
                        cache_policy: None,
                        config: config.clone(),
                        automatic_window: false
                    })
                    .await,
                Err(Error::Conflict(_))
            ));
            if let Some(action) = action {
                let result = engine.shutdown().await;
                assert!(result.is_err());
                assert_eq!(
                    crate::drained(action, result).is_ok(),
                    action == Action::Restart
                );
                continue;
            }

            let stop = CancellationToken::new();
            let mut retries = BTreeMap::new();
            engine.retry_restores(&stop, &mut retries).await;
            assert!(engine.workers.lock().await[&id].restore_pending());
            assert!(!engine.readiness().await.0);
            assert!(engine.healthy());
            assert_eq!(retries[&id].delay, FIRST_RETRY);
            fs::remove_file(&obstruction)?;
            engine.retry_restores(&stop, &mut retries).await;
            assert!(engine.workers.lock().await[&id].restore_pending());
            retries.get_mut(&id).unwrap().after = time::Instant::now();
            engine.retry_restores(&stop, &mut retries).await;
            assert_eq!(retries[&id].delay, FIRST_RETRY * 2);
            assert!(engine.workers.lock().await[&id].waiting_to_start());
            assert_eq!(engine.status().await[0]["state"], "suspended");
            engine.apply_pressure(Some(u64::MAX), false, &stop).await?;
            assert_eq!(engine.status().await[0]["state"], "connecting");
            engine.shutdown().await?;
        }
        Ok(())
    }

    #[test]
    fn eta_caps_each_stream_and_withholds_incomplete_projections() {
        let mut f = Forecast {
            used: 100,
            enabled: 2,
            sampled: 2,
            growth: 120,
            rates: vec![(20, 100, 1000), (100, 100, 2000)],
            ..Default::default()
        };
        let limits = Pressure {
            max_cache_bytes: 150,
            min_free_bytes: 100,
            ..Default::default()
        };
        assert_eq!(f.eta(0), Some(0));
        assert_eq!(f.eta(15), Some(100));
        assert_eq!(f.eta(121), None);
        let report = f.report(&limits, Some(220));
        assert_eq!(report["cache_limit_eta_ms"], 600);
        assert_eq!(report["disk_reserve_eta_ms"], 2000);
        assert!(f.report(&Pressure::default(), None)["cache_limit_eta_ms"].is_null());
        f.sampled = 1;
        assert_eq!(f.eta(1), None);
        assert_eq!(f.eta(0), Some(0));
    }

    #[test]
    fn retention_forecast_uses_complete_archives_and_only_charges_growth() -> Result<()> {
        use crate::{model::IdPolicy, storage::Store};
        let dir = tempfile::tempdir()?;
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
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
            forecast.include(
                &cfg,
                true,
                Default::default(),
                false,
                size,
                store.snapshots()
            ),
            (1, Some(size * 192))
        );
        let mut limited = Forecast::default();
        let policy = super::super::CachePolicy {
            max_bytes: size * 6,
            ..Default::default()
        };
        for (suspended, used) in [(false, size), (true, size), (false, size * 7)] {
            assert_eq!(
                limited.include(&cfg, true, policy, suspended, used, store.snapshots()),
                (1, Some(size * 192))
            );
        }
        assert_eq!(limited.projected, size * 14);
        assert_eq!(limited.growth, size * 5);
        assert_eq!(limited.eta(size), Some(cfg.interval_ms()));
        assert_eq!(limited.eta(size * 6), None);
        let mut interrupted = archive.clone();
        interrupted.partial = true;
        assert_eq!(
            forecast.include(&cfg, true, Default::default(), false, size, &[interrupted]),
            (0, None)
        );
        assert_eq!(
            forecast.include(
                &cfg,
                false,
                Default::default(),
                false,
                size,
                store.snapshots()
            ),
            (1, Some(size * 192))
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

    #[test]
    fn pending_replay_keeps_control_available_and_retries_without_losing_pause() -> Result<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?
            .block_on(check_replay_controls())
    }

    async fn check_replay_controls() -> Result<()> {
        use crate::{model::IdPolicy, storage::Store};
        enum DuringReplay {
            Resume,
            Pause,
            Shutdown,
        }
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let rows = exchange::recorded_trades();
        let id = config.id();
        for action in [
            DuringReplay::Resume,
            DuringReplay::Pause,
            DuringReplay::Shutdown,
        ] {
            let root = tempfile::tempdir()?;
            let other = Subscription {
                symbol: "XRPUSDT".into(),
                ..config.clone()
            };
            let other_id = other.id();
            let pause = matches!(action, DuringReplay::Pause);
            if pause {
                fs::write(
                    root.path().join("subscriptions.json"),
                    serde_json::to_vec(&[Saved {
                        cache_policy: Default::default(),
                        config: other,
                        enabled: false,
                    }])?,
                )?;
            }
            let engine = Engine::load(root.path().to_owned(), exchange::adapters()?).await?;
            let dir = root.path().join("streams").join(&id);
            let mut store = Store::open(&dir, &config, rows[0].received_ms, IdPolicy::Sequential)?;
            store.append(&rows[0])?;
            store.shutdown()?;
            drop(store);
            // Make the first replay impossible without exhausting the test
            // volume. The following retry uses the engine's real limits.
            let mut worker = Worker::open(
                dir,
                config.clone(),
                engine.adapters[&config.exchange].as_ref(),
                &engine.writers,
                u64::MAX,
                rows[0].received_ms,
                OpenMode::Strict,
            )
            .await?;
            assert!(worker.restore_pending());
            assert!(worker.cache_bytes() > 0);
            worker.enabled = true;
            engine.workers.lock().await.insert(id.clone(), worker);
            let stop = CancellationToken::new();
            engine.apply_pressure(Some(u64::MAX), true, &stop).await?;
            assert!(engine.healthy());
            assert!(!engine.readiness().await.0);
            assert_eq!(engine.status().await[0]["state"], "suspended");
            assert!(matches!(
                engine.open_window(&id).await,
                Err(Error::Conflict(_))
            ));
            assert!(matches!(
                engine.change(Change::Clear(None)).await,
                Err(Error::Conflict(_))
            ));
            // Hold the only blocking slot until the open has been submitted.
            // Leave the retry future unpolled while running real admin calls.
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = blocked.recv();
            });
            let mut retries = BTreeMap::new();
            let mut retry = std::pin::pin!(engine.retry_restores(&stop, &mut retries));
            assert!(futures_util::poll!(&mut retry).is_pending());
            assert!(engine.replay.try_lock().is_err());
            assert!(engine.changes.try_lock().is_ok());
            drop(release);
            blocker.await?;
            if matches!(action, DuringReplay::Shutdown) {
                stop.cancel();
                let mut shutdown = std::pin::pin!(engine.shutdown());
                assert!(futures_util::poll!(&mut shutdown).is_pending());
                assert!(engine.workers.lock().await.is_empty());
                retry.await;
                shutdown.await?;
                assert!(engine.workers.lock().await.is_empty());
                continue;
            }
            if pause {
                engine
                    .change(Change::Clear(Some(other_id.clone())))
                    .await
                    .unwrap();
                engine.change(Change::Forget(other_id)).await.unwrap();
                engine.change(Change::Pause(id.clone())).await.unwrap();
                assert!(matches!(
                    engine.change(Change::Forget(id.clone())).await,
                    Err(Error::Conflict(_))
                ));
            }
            retry.await;
            assert!(!engine.workers.lock().await[&id].restore_pending());
            engine.apply_pressure(Some(u64::MAX), false, &stop).await?;
            assert_eq!(
                engine.status().await[0]["state"],
                if pause { "paused" } else { "connecting" }
            );
            // On this single-threaded runtime the source is cancelled before
            // the first poll. No exchange connection is required.
            engine.shutdown().await?;
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn blocked_suspend_keeps_readers_available_and_serializes_shutdown() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::OrderBookL2,
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: Some(100),
            update_ms: None,
        }
        .normalized()?;
        let id = config.id();
        fs::write(
            dir.path().join("subscriptions.json"),
            serde_json::to_vec(&[Saved {
                cache_policy: Default::default(),
                config,
                enabled: true,
            }])?,
        )?;
        let pressure = Pressure {
            min_free_bytes: 100,
            ..Pressure::default()
        };
        let engine =
            Engine::restore(dir.path().to_owned(), exchange::adapters()?, pressure).await?;
        let slots = engine.workers.lock().await[&id].hold_fifo().await;
        let stop = CancellationToken::new();
        // A configuration save can be in flight when the reserve runs out.
        let changes = engine.changes.lock().await;
        let mut suspend = std::pin::pin!(engine.apply_pressure(None, true, &stop));
        assert!(futures_util::poll!(&mut suspend).is_pending());
        assert!(engine.pressure.suspended());
        assert!(engine.workers.try_lock().is_ok());
        drop(changes);
        let mut shutdown = std::pin::pin!(engine.shutdown());
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        time::timeout(Duration::from_secs(1), async {
            assert!(!engine.readiness().await.0);
            assert_eq!(engine.status().await[0]["state"], "suspended");
            assert!(engine.healthy());
            assert!(engine.history_scratch(Some(u64::MAX), 0).is_none());
        })
        .await?;
        drop(slots);
        time::timeout(Duration::from_secs(3), suspend).await??;
        time::timeout(Duration::from_secs(3), shutdown).await??;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn priority_reserve_uses_shared_headroom_and_never_overrides_the_hard_floor() -> Result<()>
    {
        use crate::engine::{CachePolicy, policy::Priority};
        let dir = tempfile::tempdir()?;
        let entry = |symbol: &str, priority| Saved {
            cache_policy: CachePolicy {
                priority,
                ..Default::default()
            },
            config: Subscription {
                exchange: "binance".into(),
                market: Market::Futures,
                symbol: symbol.into(),
                feed: Feed::Trades,
                kline_interval: None,
                interval_minutes: 15,
                retention_hours: 48,
                depth: None,
                update_ms: None,
            },
            enabled: true,
        };
        let low = entry("SOLUSDT", Priority::Low);
        let high = entry("BTCUSDT", Priority::High);
        let low_id = low.config.id();
        let high_id = high.config.id();
        fs::write(
            dir.path().join("subscriptions.json"),
            serde_json::to_vec(&[low, high])?,
        )?;
        let pressure = Pressure {
            min_free_bytes: 100,
            ..Pressure::default()
        };
        let engine =
            Engine::restore(dir.path().to_owned(), exchange::adapters()?, pressure).await?;
        let stop = CancellationToken::new();
        // New and resumed streams use the last free-space probe even
        // before another periodic pass. No upstream request is needed.
        {
            let mut workers = engine.workers.lock().await;
            *engine.pressure.last_free.lock().unwrap() = Some(108);
            assert!(!engine.pressure.allows_start(&mut workers, &low_id));
            assert_eq!(workers[&low_id].budget_pressure, Some("priority_reserve"));
            assert!(engine.pressure.allows_start(&mut workers, &high_id));
            let policy = workers[&low_id].cache_policy;
            workers.get_mut(&low_id).unwrap().set_policy(policy, true);
            assert!(!engine.pressure.allows_start(&mut workers, &low_id));
            let room = Headroom {
                used: 94,
                free: None,
                highest: Priority::High,
            };
            let limits = Pressure {
                max_cache_bytes: 100,
                ..Default::default()
            };
            assert_eq!(
                room.restriction(&limits, &workers[&low_id]),
                Some("priority_reserve")
            );
            assert_eq!(room.restriction(&limits, &workers[&high_id]), None);
        }
        // A reserve-only suspension must retain the enabled intent across
        // Clear. No sockets have started on this guarded engine.
        engine
            .change(Change::Clear(Some(low_id.clone())))
            .await
            .unwrap();
        let status = engine.status().await;
        let stream = status.iter().find(|s| s["id"] == low_id).unwrap();
        assert_eq!(stream["state"], "suspended");
        assert_eq!(stream["storage"]["budget_pressure"], "priority_reserve");
        // Start with both producers suspended, then admit only the high
        // priority stream. No network task runs between these transitions.
        engine.apply_pressure(Some(100), true, &stop).await?;
        assert!(engine.pressure.suspended());
        for free in [108, 113] {
            engine.apply_pressure(Some(free), false, &stop).await?;
            assert!(!engine.pressure.suspended());
            let workers = engine.workers.lock().await;
            assert_eq!(workers[&low_id].budget_pressure, Some("priority_reserve"));
            assert!(workers[&low_id].waiting_to_start());
            assert!(!workers[&high_id].waiting_to_start());
        }
        engine.apply_pressure(Some(116), false, &stop).await?;
        assert!(!engine.workers.lock().await[&low_id].waiting_to_start());
        engine.apply_pressure(Some(100), false, &stop).await?;
        assert!(engine.pressure.suspended());
        assert!(
            engine
                .workers
                .lock()
                .await
                .values()
                .all(Worker::waiting_to_start)
        );
        engine.shutdown().await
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
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let saved = serde_json::to_vec(&[Saved {
            cache_policy: Default::default(),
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
            .change(Change::Subscribe {
                condition: Default::default(),
                cache_policy: None,
                config: config.clone(),
                automatic_window: false,
            })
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
        // A repeated request must resolve in one poll without a catalog
        // lookup, including when capture is enabled and no longer suspended.
        let repeat = engine.change(Change::Subscribe {
            condition: Default::default(),
            cache_policy: None,
            config: config.clone(),
            automatic_window: false,
        });
        assert!(matches!(
            futures_util::poll!(Box::pin(repeat)),
            std::task::Poll::Ready(Ok(()))
        ));
        engine.apply_pressure(Some(100), false, &stop).await?;
        assert_eq!(engine.status().await[0]["state"], "suspended");
        assert_eq!(fs::read(&path)?, saved);

        engine.change(Change::Pause(config.id())).await.unwrap();
        assert!(matches!(
            engine
                .change(Change::Subscribe {
                    condition: Default::default(),
                    cache_policy: None,
                    config,
                    automatic_window: false
                })
                .await,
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
