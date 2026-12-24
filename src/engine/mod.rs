mod allocation;
mod book;
pub(crate) mod depth;
pub(crate) use book::BookFault;
mod history;
pub(crate) mod live;
mod policy;
pub(crate) use policy::{CachePolicy, Condition, aggregate};
mod pressure;
mod supervision;
mod worker;
mod writers;
use crate::{
    files,
    metrics::Latency,
    model::{Exchange, Feed, Market, Snapshot, Subscription, books},
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use pressure::Pressure;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
pub use worker::Sink;
pub(crate) use worker::rotation::Fence as RotationFence;
use worker::{Control, OpenMode, Worker};
use writers::Writers;

pub type Adapters = BTreeMap<String, Arc<dyn Exchange>>;
type Workers = BTreeMap<String, Worker>;
const MAX_STREAMS: usize = 32;

// The writer releases the control-plane lock while purging a cache. Until
// it commits the empty manifest, its old validator must not produce a 304.
fn readable<'a>(workers: &'a Workers, id: &str) -> Result<&'a Worker, Error> {
    let worker = workers.get(id).ok_or(Error::Missing)?;
    if worker.clearing {
        return Err(Error::Conflict(
            "Cache is being cleared. Retry after the purge.",
        ));
    }
    if worker.reconfiguring {
        return Err(Error::Conflict("Subscription is being reconfigured"));
    }
    if worker.restore_pending() {
        return Err(Error::Conflict("Waiting for stream storage recovery"));
    }
    // A failed clear can leave only a prefix removed. Never validate or
    // return the previous manifest after the writer has exited.
    if worker.writer_closed() {
        return Err(Error::Conflict("Writer unavailable"));
    }
    Ok(worker)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    #[serde(default, skip_serializing_if = "CachePolicy::is_default")]
    cache_policy: CachePolicy,
    config: Subscription,
    enabled: bool,
}

pub enum Change {
    Subscribe {
        config: Subscription,
        automatic_window: bool,
        cache_policy: Option<CachePolicy>,
        condition: Condition,
    },
    Pause(String),
    Forget(String),
    Clear(Option<String>),
}

#[derive(Debug)]
pub enum Error {
    Precondition,
    Invalid(String),
    Conflict(&'static str),
    Missing,
    Upstream(String),
    Internal(anyhow::Error),
}
impl From<anyhow::Error> for Error {
    fn from(error: anyhow::Error) -> Self {
        Self::Internal(error)
    }
}

/// A single revision of the writer cache. Readers can scan it without
/// holding either the worker registry or the writer lock.
pub(crate) struct ManifestView {
    pub version: u128,
    pub config: Subscription,
    pub windows: Arc<Vec<Snapshot>>,
    pub expired: Arc<std::collections::BTreeSet<u64>>,
}

pub(crate) struct CoverageView {
    pub manifest: ManifestView,
    pub candles: Option<Box<crate::model::candles::CandleIndex>>,
    pub candle_start: Option<u64>,
    pub live_ready: bool,
    pub enabled: bool,
}

pub struct Engine {
    // Changes on both process startup and an in-process recorder restart.
    pub(crate) instance_id: u128,
    root: PathBuf,
    adapters: Adapters,
    // Only the control plane locks this map. Each feed has an independent
    // bounded FIFO even when streams share the disk writer pool.
    workers: Mutex<Workers>,
    // Serialize configuration changes without denying readers the map
    // during a long disk purge. Pressure transitions still run independently.
    changes: Mutex<()>,
    // Only an in-flight background replay and shutdown need this barrier.
    // Recovery drops changes before doing I/O and never reacquires it
    // while holding replay.
    replay: Mutex<()>,
    writers: Writers,
    pressure: Pressure,
    history_governor: std::sync::Mutex<history::Governor>,
    busy_since: std::sync::Mutex<Option<Instant>>,
    supervision: supervision::Supervision,
    pub latency: Arc<Latency>,
}

// Own only lightweight views. Rendering never needs the registry lock or
// a live writer sender and can run on a blocking worker after capture.
pub(crate) struct StatusBatch(Vec<worker::StatusView>);

impl StatusBatch {
    fn collect(
        &self,
        forecast: &mut pressure::Forecast,
        detail: worker::StatusDetail,
    ) -> Vec<serde_json::Value> {
        let mut scratch = crate::metrics::quality::Scratch::default();
        self.0
            .iter()
            .map(|view| view.status(&mut scratch, forecast, detail))
            .collect()
    }

    pub(crate) fn subscriptions(&self) -> Vec<serde_json::Value> {
        self.collect(
            &mut pressure::Forecast::default(),
            worker::StatusDetail::Standard,
        )
    }

    pub(crate) fn metrics(
        &self,
        engine: &Engine,
        free: Option<u64>,
    ) -> (Vec<serde_json::Value>, serde_json::Value) {
        self.report(engine, free, worker::StatusDetail::Scrape)
    }

    pub(crate) fn with_forecast(
        &self,
        engine: &Engine,
        free: Option<u64>,
        histograms: bool,
    ) -> (Vec<serde_json::Value>, serde_json::Value) {
        let detail = if histograms {
            worker::StatusDetail::Histograms
        } else {
            worker::StatusDetail::Standard
        };
        self.report(engine, free, detail)
    }

    fn report(
        &self,
        engine: &Engine,
        free: Option<u64>,
        detail: worker::StatusDetail,
    ) -> (Vec<serde_json::Value>, serde_json::Value) {
        let mut forecast = pressure::Forecast::default();
        let streams = self.collect(&mut forecast, detail);
        (streams, forecast.report(&engine.pressure, free))
    }
}

impl Engine {
    pub async fn load(root: PathBuf, adapters: Adapters) -> Result<Self> {
        Self::restore(root, adapters, Pressure::default()).await
    }

    async fn restore(root: PathBuf, adapters: Adapters, pressure: Pressure) -> Result<Self> {
        // Validate global settings before any stream-local open can be deferred.
        crate::storage::Settings::read()?;
        let path = root.join("subscriptions.json");
        let saved: Vec<Saved> = if path.try_exists()? {
            serde_json::from_slice(&std::fs::read(&path)?).context("Invalid subscriptions.json")?
        } else {
            Vec::new()
        };
        ensure!(saved.len() <= MAX_STREAMS, "Too many saved subscriptions");
        let mut engine = Self {
            instance_id: rand::random(),
            root,
            adapters,
            workers: Mutex::new(Workers::new()),
            changes: Mutex::new(()),
            replay: Mutex::new(()),
            writers: Writers::configured()?,
            pressure,
            history_governor: std::sync::Mutex::default(),
            busy_since: std::sync::Mutex::new(None),
            supervision: Default::default(),
            latency: Arc::new(Latency::default()),
        };
        if let Err(error) = engine.restore_saved(saved).await {
            engine.shutdown().await?;
            return Err(error);
        }
        Ok(engine)
    }

    // Validate every saved entry before opening a single store. Opening can
    // expire files, replay journals or move damaged windows to quarantine.
    fn startup_plan(&self, saved: Vec<Saved>) -> Result<Vec<(String, Saved)>> {
        let mut plan: Vec<(String, Saved)> = Vec::with_capacity(saved.len());
        for entry in saved {
            entry.cache_policy.validate()?;
            let config = entry.config.normalized()?;
            let id = config.id();
            ensure!(
                !plan.iter().any(|(key, _)| *key == id),
                "Duplicate saved stream {id}"
            );
            let adapter = self
                .adapters
                .get(&config.exchange)
                .context("Saved exchange is unavailable")?;
            ensure!(
                adapter.supports(config.market, config.feed),
                "Unsupported feed for saved stream {id}"
            );
            let enabled = plan
                .iter()
                .filter(|(_, item)| item.enabled)
                .map(|(_, item)| &item.config);
            ensure!(
                !entry.enabled || Self::has_capacity(&**adapter, enabled, &config),
                "Exchange limit exceeded for saved stream {id}"
            );
            plan.push((
                id,
                Saved {
                    cache_policy: entry.cache_policy,
                    config,
                    enabled: entry.enabled,
                },
            ));
        }
        plan.sort_by_key(|(_, item)| !item.enabled);
        Ok(plan)
    }

    async fn restore_saved(&mut self, saved: Vec<Saved>) -> Result<()> {
        let plan = self.startup_plan(saved)?;
        // Overlap metadata scans on independent stores. Journal writes that
        // require a free-space reserve remain serialized by replay::Budget.
        // Drain every open before returning an error so shutdown can join
        // all spawned writers and no blocking job outlives the root lock.
        let writers = &self.writers;
        let adapters = &self.adapters;
        let root = self.root.join("streams");
        let reserve = self.pressure.min_free_bytes;
        let mut opening = stream::iter(plan)
            .map(|(id, entry)| {
                let dir = root.join(&id);
                let adapter = &adapters[&entry.config.exchange];
                async move {
                    let worker = Worker::open(
                        dir,
                        entry.config,
                        adapter.as_ref(),
                        writers,
                        reserve,
                        crate::model::now_ms(),
                        OpenMode::Startup,
                    )
                    .await;
                    (id, entry.enabled, entry.cache_policy, worker)
                }
            })
            .buffer_unordered(2);
        let workers = self.workers.get_mut();
        let mut outcome = Ok(());
        while let Some((id, enabled, policy, result)) = opening.next().await {
            match result {
                Ok(mut worker) => {
                    worker.set_policy(policy, enabled);
                    worker.restore_intent(enabled);
                    workers.insert(id, worker);
                }
                Err(error) => outcome = outcome.and(Err(error)),
            }
        }
        outcome?;
        // A guarded engine waits for its first combined pressure check.
        if !self.pressure.configured() {
            for worker in workers
                .values_mut()
                .filter(|w| w.waiting_to_start() && w.budget_pressure.is_none())
            {
                worker.start(
                    self.adapters[&worker.config.exchange].clone(),
                    self.latency.clone(),
                    self.pressure.repairs.clone(),
                );
            }
        }
        Ok(())
    }

    pub(crate) fn history_adapter(&self, exchange: &str) -> Option<&dyn Exchange> {
        self.adapters.get(exchange).map(Arc::as_ref)
    }

    pub(crate) fn stream_dir(&self, id: &str) -> PathBuf {
        self.root.join("streams").join(id)
    }

    pub fn exchanges(&self) -> Vec<&str> {
        self.adapters.keys().map(String::as_str).collect()
    }

    fn advertised(adapter: &dyn Exchange) -> impl Iterator<Item = Feed> + '_ {
        adapter.feeds().iter().copied().flat_map(|feed| {
            let extra = (feed == Feed::OrderBook).then_some([Feed::OrderBookL2, Feed::BookTicker]);
            std::iter::once(feed).chain(extra.into_iter().flatten())
        })
    }

    pub fn feeds(&self) -> BTreeMap<&str, Vec<Feed>> {
        self.adapters
            .iter()
            .map(|(name, adapter)| (name.as_str(), Self::advertised(&**adapter).collect()))
            .collect()
    }

    pub fn kline_intervals(&self) -> serde_json::Value {
        use crate::exchange::kline::intervals;
        self.adapters.keys().map(|name| (name.clone(),serde_json::json!({
            "spot": intervals(name,Market::Spot), "futures": intervals(name,Market::Futures)
        }))).collect::<serde_json::Map<_,_>>().into()
    }

    pub fn books(&self) -> serde_json::Value {
        let mut catalog = serde_json::Map::new();
        for (exchange, adapter) in &self.adapters {
            let mut markets = serde_json::Map::new();
            for (label, market) in [("spot", Market::Spot), ("futures", Market::Futures)] {
                if !adapter.supports(market, Feed::OrderBook) {
                    continue;
                }
                markets.insert(
                    label.into(),
                    serde_json::json!({
                        "order_book": books::options(exchange, market, Feed::OrderBook),
                        "order_book_l2": books::options(exchange, market, Feed::OrderBookL2),
                        "book_ticker": books::options(exchange, market, Feed::BookTicker),
                    }),
                );
            }
            catalog.insert(exchange.clone(), markets.into());
        }
        catalog.into()
    }

    pub fn market_feeds(&self) -> BTreeMap<&str, BTreeMap<&str, Vec<Feed>>> {
        self.adapters
            .iter()
            .map(|(name, adapter)| {
                let markets = [("spot", Market::Spot), ("futures", Market::Futures)]
                    .into_iter()
                    .map(|(label, market)| {
                        let feeds = Self::advertised(&**adapter)
                            .filter(|feed| adapter.supports(market, *feed))
                            .collect();
                        (label, feeds)
                    })
                    .collect();
                (name.as_str(), markets)
            })
            .collect()
    }

    fn has_capacity<'a>(
        adapter: &dyn Exchange,
        enabled: impl Iterator<Item = &'a Subscription>,
        config: &Subscription,
    ) -> bool {
        let mut total = 0;
        let mut matching = 0;
        for other in enabled.filter(|c| c.exchange == config.exchange) {
            total += 1;
            matching += usize::from(if config.feed == Feed::Kline {
                other.feed == Feed::Kline
            } else {
                other.market == config.market && other.wire_feed() == config.wire_feed()
            });
        }
        if adapter.exchange_limit().is_some_and(|limit| total >= limit) {
            return false;
        }
        if config.feed == Feed::Kline {
            return matching < crate::exchange::kline::stream_limit(&config.exchange);
        }
        adapter
            .stream_limit(config.market, config.wire_feed())
            .is_none_or(|limit| matching < limit)
    }

    pub async fn pairs(&self, name: &str, market: Market) -> Result<Vec<String>, Error> {
        let adapter = self
            .adapters
            .get(name)
            .ok_or_else(|| Error::Invalid("Unknown exchange".into()))?;
        adapter
            .pairs(market)
            .await
            .map_err(|e| Error::Upstream(format!("Market discovery failed: {e:#}")))
    }

    pub fn healthy(&self) -> bool {
        if let Some(healthy) = self.supervision.draining() {
            return healthy;
        }
        if !self.supervision.running() {
            return false;
        }
        let mut busy = self.busy_since.lock().unwrap();
        match self.workers.try_lock() {
            Ok(workers) => {
                *busy = None;
                workers.values().all(Worker::healthy)
            }
            // A pending config save or a cache purge can span a probe.
            Err(_) => busy.get_or_insert_with(Instant::now).elapsed() < Duration::from_secs(30),
        }
    }
    pub async fn readiness(&self) -> (bool, serde_json::Value) {
        let workers = self.workers.lock().await;
        let streams: Vec<_> = workers
            .values()
            .filter(|w| w.enabled)
            .map(Worker::readiness)
            .collect();
        let ready = self.supervision.running()
            && !self.pressure.suspended()
            && streams.iter().all(|s| s["ready"] == true);
        (ready, serde_json::json!({"ready":ready,"streams":streams}))
    }

    pub(crate) fn live_burst(&self) -> serde_json::Value {
        self.writers.replay.report()
    }

    pub(crate) fn writer_queue(&self) -> serde_json::Value {
        self.writers.budget.report()
    }

    #[cfg(test)]
    pub async fn status(&self) -> Vec<serde_json::Value> {
        self.status_batch().await.subscriptions()
    }

    pub(crate) async fn status_batch(&self) -> StatusBatch {
        StatusBatch(
            self.workers
                .lock()
                .await
                .values()
                .map(Worker::view)
                .collect(),
        )
    }

    // Diagnostics must also be available while a stream is paused, being
    // cleared or waiting for storage. Do not require a readable manifest.
    pub(crate) async fn status_view(&self, id: &str) -> Result<worker::StatusView, Error> {
        self.workers
            .lock()
            .await
            .get(id)
            .map(Worker::view)
            .ok_or(Error::Missing)
    }

    pub(crate) async fn live(
        &self,
        id: &str,
        after: Option<live::Cursor>,
        delivery: live::Delivery,
    ) -> Result<(live::Source, live::Reader), live::ConnectError> {
        let workers = self.workers.lock().await;
        let worker = readable(&workers, id).map_err(live::ConnectError::Service)?;
        let source = live::Source {
            feed: worker.config.feed,
            id_replay: worker.config.exchange == "binance" && worker.config.feed.is_trade(),
        };
        let lease = match delivery {
            live::Delivery::Written => self.writers.disk.written_lease(),
            live::Delivery::Admitted => None,
        };
        let mut reader = worker
            .reader(after, delivery)
            .map_err(|error| match error {
                live::JoinError::WriterUnavailable => {
                    live::ConnectError::Service(Error::Conflict("Writer unavailable"))
                }
                live::JoinError::Cursor => live::ConnectError::Cursor(source),
            })?;
        reader.written_lease = lease;
        Ok((source, reader))
    }

    pub(crate) async fn open_window(
        &self,
        id: &str,
    ) -> Result<Option<crate::storage::OpenWindow>, Error> {
        let reply = {
            let workers = self.workers.lock().await;
            readable(&workers, id)?.open_window()?
        };
        reply
            .await
            .map_err(|_| Error::Conflict("Writer unavailable"))?
            .map_err(Error::from)
    }

    pub(crate) async fn replay_snapshots(
        &self,
        id: &str,
        to: u64,
        after_id: u64,
        limit: usize,
    ) -> Result<(PathBuf, Vec<Snapshot>), Error> {
        let workers = self.workers.lock().await;
        let worker = readable(&workers, id)?;
        if worker.config.exchange != "binance" || !worker.config.feed.is_trade() {
            return Err(Error::Invalid(
                "ID replay requires Binance trades or agg_trades".into(),
            ));
        }
        Ok((
            self.stream_dir(id),
            worker.replay_snapshots(to, after_id, limit),
        ))
    }

    pub(crate) async fn recorded_trades(&self) -> Vec<String> {
        self.workers
            .lock()
            .await
            .iter()
            .filter(|(_, w)| w.enabled && w.config.feed.is_trade())
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub(crate) async fn coverage_view(&self, id: &str) -> Result<CoverageView, Error> {
        let workers = self.workers.lock().await;
        let mut view = readable(&workers, id)?.coverage_view();
        view.live_ready &= self.supervision.running() && !self.pressure.suspended();
        Ok(view)
    }

    pub(crate) async fn manifest(&self, id: &str) -> Result<ManifestView, Error> {
        let workers = self.workers.lock().await;
        Ok(readable(&workers, id)?.manifest())
    }

    #[cfg(test)]
    pub async fn snapshots<T>(
        &self,
        id: &str,
        from: u64,
        to: u64,
        basis: crate::model::TimeBasis,
        project: fn(&Snapshot) -> T,
    ) -> Result<(PathBuf, Feed, Vec<T>), Error> {
        let workers = self.workers.lock().await;
        let worker = readable(&workers, id)?;
        Ok((
            self.stream_dir(id),
            worker.config.feed,
            worker.snapshots(from, to, basis, project),
        ))
    }
    pub async fn snapshot(
        &self,
        id: &str,
        start: u64,
    ) -> Result<(PathBuf, Option<Snapshot>), Error> {
        let workers = self.workers.lock().await;
        let snapshot = readable(&workers, id)?.snapshot(start);
        Ok((self.stream_dir(id), snapshot))
    }
    // Serialize the intent under changes, but release the shared workers map
    // before writing or syncing subscriptions.json.
    fn save_request(
        &self,
        workers: &Workers,
        id: &str,
        entry: Option<Saved>,
    ) -> impl Future<Output = Result<files::Published>> + use<> {
        let mut list: Vec<_> = workers
            .iter()
            .filter(|(k, _)| k.as_str() != id)
            .map(|(_, w)| Saved {
                cache_policy: w.cache_policy,
                config: w.config.clone(),
                enabled: w.enabled,
            })
            .collect();
        list.extend(entry);
        let path = self.root.join("subscriptions.json");
        async move {
            tokio::task::spawn_blocking(move || {
                files::publish(&path, &serde_json::to_vec_pretty(&list)?)
            })
            .await?
        }
    }
    async fn subscribe(
        &self,
        config: Subscription,
        automatic_window: bool,
        policy: Option<CachePolicy>,
        condition: Condition,
    ) -> Result<(), Error> {
        let mut config = config
            .normalize_stream()
            .map_err(|e| Error::Invalid(e.to_string()))?;
        let id = config.id();
        if let Some(policy) = policy {
            policy
                .validate()
                .map_err(|e| Error::Invalid(e.to_string()))?;
        }
        let saved_window = |workers: &Workers| workers.get(&id).map(|w| w.config.interval_minutes);
        let previous = {
            let workers = self.workers.lock().await;
            condition.check(workers.get(&id))?;
            let previous = saved_window(&workers);
            config
                .resolve_window(automatic_window, previous)
                .map_err(|e| Error::Invalid(e.to_string()))?;
            if previous.is_some() {
                let existing = readable(&workers, &id)?;
                if existing.enabled
                    && existing.config == config
                    && policy.is_none_or(|p| p == existing.cache_policy)
                    && existing.healthy()
                {
                    return Ok(());
                }
            }
            previous
        };
        let adapter = self
            .adapters
            .get(&config.exchange)
            .ok_or_else(|| Error::Invalid("Unknown exchange".into()))?
            .clone();
        if !adapter.supports(config.market, config.feed) {
            return Err(Error::Invalid(
                "Unsupported feed for this exchange and market".into(),
            ));
        }
        // Avoid market discovery while suspended. Recheck after any network
        // wait so a storage transition cannot be bypassed by an in-flight request.
        let suspended = self.pressure.suspended();
        if !suspended {
            let pairs = self.pairs(&config.exchange, config.market).await?;
            if !pairs.contains(&config.symbol) {
                return Err(Error::Invalid(
                    "Symbol is not trading on this market".into(),
                ));
            }
        }
        let _change = self.changes.lock().await;
        let workers = self.workers.lock().await;
        condition.check(workers.get(&id))?;
        let cache_policy = policy
            .or_else(|| workers.get(&id).map(|w| w.cache_policy))
            .unwrap_or_default();
        // A concurrent subscribe or forget can change the window while the
        // exchange catalog is loading. Never hold this lock during discovery.
        if config.feed == Feed::Kline && saved_window(&workers) != previous {
            config
                .resolve_window(automatic_window, saved_window(&workers))
                .map_err(|e| Error::Invalid(e.to_string()))?;
        }
        if let Some(old) = workers.get(&id) {
            readable(&workers, &id)?;
            if old.enabled {
                if !old.healthy() {
                    return Err(Error::Conflict("Subscription is unhealthy"));
                }
                return if old.config == config && old.cache_policy == cache_policy {
                    Ok(())
                } else {
                    Err(Error::Conflict("Pause before changing settings"))
                };
            }
            if old.config.interval_minutes != config.interval_minutes && !old.empty() {
                return Err(Error::Conflict(
                    "Clear cached data before changing the interval",
                ));
            }
        } else if workers.len() >= MAX_STREAMS {
            return Err(Error::Conflict("Maximum of 32 saved streams reached"));
        }
        if suspended || self.pressure.suspended() {
            return Err(Error::Conflict("Storage limits have suspended capture"));
        }
        let enabled = workers.values().filter(|w| w.enabled).map(|w| &w.config);
        if !Self::has_capacity(&*adapter, enabled, &config) {
            return Err(Error::Conflict("Exchange subscription limit reached"));
        }
        let saved = Some(Saved {
            cache_policy,
            config: config.clone(),
            enabled: true,
        });
        let existing = workers.contains_key(&id);
        let save = self.save_request(&workers, &id, saved);
        drop(workers);
        // A late directory sync failure leaves the new intent on disk.
        // Finish applying it before reporting uncertain durability.
        let published = if existing {
            let published = save.await?;
            let command = {
                let mut workers = self.workers.lock().await;
                let worker = workers.get_mut(&id).ok_or(Error::Missing)?;
                // Reconfiguration can expire thousands of windows. Fence only
                // this stream while the writer updates its manifest. The
                // durable intent also governs replay if this command fails.
                worker.config = config;
                worker.set_policy(cache_policy, true);
                worker.enabled = true;
                worker.reconfiguring = true;
                worker.control_request(Control::Configure(worker.config.clone()))
            };
            let result = command.await;
            let mut workers = self.workers.lock().await;
            let worker = workers.get_mut(&id).ok_or(Error::Missing)?;
            worker.reconfiguring = false;
            result?;
            worker.set_policy(cache_policy, true);
            self.start_checked(&mut workers, &id, adapter);
            published
        } else {
            let mut worker = Worker::open(
                self.stream_dir(&id),
                config,
                adapter.as_ref(),
                &self.writers,
                self.pressure.min_free_bytes,
                crate::model::now_ms(),
                OpenMode::Strict,
            )
            .await?;
            if worker.restore_pending() {
                return Err(Error::Conflict("Insufficient space for journal recovery"));
            }
            if self.pressure.suspended() {
                worker.shutdown().await?;
                return Err(Error::Conflict("Storage limits have suspended capture"));
            }
            let published = match save.await {
                Ok(published) => published,
                Err(error) => {
                    worker.shutdown().await?;
                    return Err(error.into());
                }
            };
            let mut workers = self.workers.lock().await;
            worker.set_policy(cache_policy, true);
            worker.enabled = true;
            workers.insert(id.clone(), worker);
            self.start_checked(&mut workers, &id, adapter);
            published
        };
        published.confirm()?;
        Ok(())
    }

    fn start_checked(&self, workers: &mut Workers, id: &str, adapter: Arc<dyn Exchange>) {
        let allowed = self.pressure.allows_start(workers, id);
        let worker = workers.get_mut(id).expect("registered subscription");
        if allowed {
            worker.start(adapter, self.latency.clone(), self.pressure.repairs.clone());
        } else {
            worker.await_pressure_check();
        }
    }

    #[cfg(test)]
    pub async fn change(&self, action: Change) -> Result<(), Error> {
        self.change_checked(action, None).await
    }

    // The caller holds changes. An admitted row may still be waiting behind
    // a disk operation when the first check passes. Fence all selected FIFOs
    // before validating again, without holding the registry during the wait.
    // For a bulk clear, no producer stops until the whole set passes.
    async fn mutation_workers(
        &self,
        id: Option<&str>,
        expected: Option<&str>,
    ) -> Result<tokio::sync::MutexGuard<'_, Workers>, Error> {
        let workers = self.workers.lock().await;
        let Some(expected) = expected else {
            return Ok(workers);
        };
        policy::check_mutation(&workers, id, expected)?;
        let mut fences = Vec::new();
        for (name, worker) in workers.iter() {
            // Pause remains available for failed writers and pending replay.
            // Clear and forget separately require a readable writer.
            if id.is_none_or(|target| target == name) && !worker.writer_closed() {
                fences.push(worker.mutation_fence()?);
            }
        }
        drop(workers);
        for wait in fences {
            wait.await
                .map_err(|_| Error::Conflict("Writer unavailable"))?;
        }
        let workers = self.workers.lock().await;
        policy::check_mutation(&workers, id, expected)?;
        Ok(workers)
    }

    pub(crate) async fn change_checked(
        &self,
        action: Change,
        expected: Option<String>,
    ) -> Result<(), Error> {
        match action {
            Change::Subscribe {
                config,
                automatic_window,
                cache_policy,
                condition,
            } => {
                self.subscribe(config, automatic_window, cache_policy, condition)
                    .await?
            }
            Change::Forget(id) => {
                let _change = self.changes.lock().await;
                let workers = self
                    .mutation_workers(Some(&id), expected.as_deref())
                    .await?;
                let worker = readable(&workers, &id)?;
                if worker.enabled || !worker.empty() {
                    return Err(Error::Conflict("Pause and clear the stream first"));
                }
                // An empty Kline stream can still have a durable start even
                // if the venue has never returned an observation.
                let reset = (worker.config.feed == Feed::Kline)
                    .then(|| worker.control_request(Control::Clear));
                let save = self.save_request(&workers, &id, None);
                drop(workers);
                if let Some(reset) = reset {
                    reset.await?;
                }
                let published = save.await?;
                let worker = self
                    .workers
                    .lock()
                    .await
                    .remove(&id)
                    .ok_or(Error::Missing)?;
                worker.shutdown().await?;
                published.confirm()?;
            }
            Change::Pause(id) => {
                let _change = self.changes.lock().await;
                let workers = self
                    .mutation_workers(Some(&id), expected.as_deref())
                    .await?;
                let worker = workers.get(&id).ok_or(Error::Missing)?;
                if !worker.enabled {
                    return Ok(());
                }
                let save = self.save_request(
                    &workers,
                    &id,
                    Some(Saved {
                        cache_policy: worker.cache_policy,
                        config: worker.config.clone(),
                        enabled: false,
                    }),
                );
                drop(workers);
                let published = save.await?;
                let (stopped, pause) = {
                    let _transition = self.pressure.transition.lock().await;
                    let mut workers = self.workers.lock().await;
                    let worker = workers.get_mut(&id).ok_or(Error::Missing)?;
                    worker.enabled = false;
                    worker.set_policy(worker.cache_policy, false);
                    let stopped = worker.stop_source();
                    let pause =
                        (!worker.writer_closed()).then(|| worker.control_request(Control::Pause));
                    (stopped, pause)
                };
                stopped.await;
                if let Some(pause) = pause {
                    pause.await?;
                }
                published.confirm()?;
            }
            Change::Clear(target) => {
                let _change = self.changes.lock().await;
                let ids = {
                    let workers = self
                        .mutation_workers(target.as_deref(), expected.as_deref())
                        .await?;
                    let ids = match target {
                        Some(id) => vec![id],
                        None => workers.keys().cloned().collect(),
                    };
                    // Reject a bulk clear before deleting any earlier stream.
                    for id in &ids {
                        readable(&workers, id)?;
                    }
                    ids
                };
                for id in ids {
                    let (stopped, clear) = {
                        let _transition = self.pressure.transition.lock().await;
                        let mut workers = self.workers.lock().await;
                        let worker = workers.get_mut(&id).ok_or(Error::Missing)?;
                        worker.clearing = true;
                        (worker.stop_source(), worker.control_request(Control::Clear))
                    };
                    stopped.await;
                    let mut result = clear.await;
                    let mut workers = self.workers.lock().await;
                    let enabled = workers.get(&id).ok_or(Error::Missing)?.enabled;
                    let resume =
                        result.is_ok() && enabled && self.pressure.allows_start(&mut workers, &id);
                    if result.is_ok() && enabled && !resume {
                        // Keep the stream fenced while marking the next window
                        // partial. A cleared store has no cursor to restore.
                        let suspend = workers.get_mut(&id).ok_or(Error::Missing)?.suspend();
                        drop(workers);
                        result = suspend.await.map(|_| ());
                        workers = self.workers.lock().await;
                    }
                    let worker = workers.get_mut(&id).ok_or(Error::Missing)?;
                    worker.clearing = false;
                    result?;
                    if resume {
                        worker.start(
                            self.adapters[&worker.config.exchange].clone(),
                            self.latency.clone(),
                            self.pressure.repairs.clone(),
                        );
                    }
                }
            }
        }
        Ok(())
    }

    pub fn drain_progress(&self) {
        self.supervision.progress();
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.drain_progress();
        let _change = self.changes.lock().await;
        let workers = {
            let _transition = self.pressure.transition.lock().await;
            std::mem::take(&mut *self.workers.lock().await)
        };
        let results = futures_util::future::join_all(workers.into_values().map(|worker| async {
            let result = worker.shutdown().await;
            self.drain_progress();
            result
        }))
        .await;
        // Drain healthy writers immediately. An in-flight open must finish
        // and close its own files before a replacement engine can start.
        let _replay = self.replay.lock().await;
        for result in results {
            result?;
        }
        Ok(())
    }
}
