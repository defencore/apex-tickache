mod allocation;
mod book;
pub(crate) mod depth;
pub(crate) use book::BookFault;
mod history;
pub(crate) mod live;
mod pressure;
mod worker;
mod writers;
use crate::{
    files,
    metrics::Latency,
    model::{Exchange, Feed, Market, Snapshot, Subscription, TimeBasis, books},
};
use anyhow::{Context, Result, ensure};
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
use worker::{Control, Worker};
use writers::Writers;

pub type Adapters = BTreeMap<String, Arc<dyn Exchange>>;
type Workers = BTreeMap<String, Worker>;
const MAX_STREAMS: usize = 32;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    config: Subscription,
    enabled: bool,
}

pub enum Change {
    Subscribe(Subscription),
    Pause(String),
    Forget(String),
    Clear(Option<String>),
}

#[derive(Debug)]
pub enum Error {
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

pub struct Engine {
    root: PathBuf,
    adapters: Adapters,
    // Only the control plane locks this map. Each feed has an independent
    // bounded FIFO even when streams share the disk writer pool.
    workers: Mutex<Workers>,
    writers: Writers,
    pressure: Pressure,
    history_governor: std::sync::Mutex<history::Governor>,
    busy_since: std::sync::Mutex<Option<Instant>>,
    pub latency: Arc<Latency>,
}

impl Engine {
    pub async fn load(root: PathBuf, adapters: Adapters) -> Result<Self> {
        Self::restore(root, adapters, Pressure::default()).await
    }

    async fn restore(root: PathBuf, adapters: Adapters, pressure: Pressure) -> Result<Self> {
        let path = root.join("subscriptions.json");
        let saved: Vec<Saved> = if path.try_exists()? {
            serde_json::from_slice(&std::fs::read(&path)?).context("Invalid subscriptions.json")?
        } else {
            Vec::new()
        };
        ensure!(saved.len() <= MAX_STREAMS, "Too many saved subscriptions");
        let mut engine = Self {
            root,
            adapters,
            workers: Mutex::new(Workers::new()),
            writers: Writers::configured()?,
            pressure,
            history_governor: std::sync::Mutex::default(),
            busy_since: std::sync::Mutex::new(None),
            latency: Arc::new(Latency::default()),
        };
        if let Err(error) = engine.restore_saved(saved).await {
            engine.shutdown().await?;
            return Err(error);
        }
        Ok(engine)
    }

    async fn restore_saved(&mut self, saved: Vec<Saved>) -> Result<()> {
        let workers = self.workers.get_mut();
        for entry in saved {
            let config = entry.config.normalized()?;
            let id = config.id();
            ensure!(!workers.contains_key(&id), "Duplicate saved stream {id}");
            let adapter = self
                .adapters
                .get(&config.exchange)
                .context("Saved exchange is unavailable")?;
            ensure!(
                adapter.supports(config.market, config.feed),
                "Unsupported feed for saved stream {id}"
            );
            ensure!(
                !entry.enabled || Self::has_capacity(&**adapter, workers, &config),
                "Exchange limit exceeded for saved stream {id}"
            );
            let mut worker = Worker::open(
                self.root.join("streams").join(&id),
                config,
                adapter.as_ref(),
                &self.writers,
            )
            .await?;
            if !entry.enabled {
                // An intentional pause must not backfill from a restored REST cursor.
                worker.stop_source().await;
            }
            worker.enabled = entry.enabled;
            workers.insert(id, worker);
        }
        // Open all writers first. A malformed later entry cannot leave
        // producers running while startup unwinds. A guarded engine also
        // waits for its first combined storage pressure check.
        if !self.pressure.configured() {
            for worker in workers.values_mut().filter(|w| w.enabled) {
                worker.start(
                    self.adapters[&worker.config.exchange].clone(),
                    self.latency.clone(),
                );
            }
        }
        Ok(())
    }

    pub(crate) fn history_adapter(&self, exchange: &str) -> Option<&dyn Exchange> {
        self.adapters.get(exchange).map(Arc::as_ref)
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

    fn has_capacity(adapter: &dyn Exchange, workers: &Workers, config: &Subscription) -> bool {
        if let Some(limit) = adapter.exchange_limit()
            && workers
                .values()
                .filter(|w| w.enabled && w.config.exchange == config.exchange)
                .count()
                >= limit
        {
            return false;
        }
        adapter
            .stream_limit(config.market, config.wire_feed())
            .is_none_or(|limit| {
                workers
                    .values()
                    .filter(|w| {
                        w.enabled
                            && w.config.exchange == config.exchange
                            && w.config.market == config.market
                            && w.config.wire_feed() == config.wire_feed()
                    })
                    .count()
                    < limit
            })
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
        let ready = !self.pressure.suspended() && streams.iter().all(|s| s["ready"] == true);
        (ready, serde_json::json!({"ready":ready,"streams":streams}))
    }

    pub async fn status(&self) -> Vec<serde_json::Value> {
        self.collect_status(&mut pressure::Forecast::default())
            .await
    }

    pub async fn status_with_forecast(
        &self,
        free: Option<u64>,
    ) -> (Vec<serde_json::Value>, serde_json::Value) {
        let mut forecast = pressure::Forecast::default();
        let streams = self.collect_status(&mut forecast).await;
        (streams, forecast.report(&self.pressure, free))
    }

    async fn collect_status(&self, forecast: &mut pressure::Forecast) -> Vec<serde_json::Value> {
        let mut scratch = crate::metrics::quality::Scratch::default();
        self.workers
            .lock()
            .await
            .values()
            .map(|w| w.status(&mut scratch, forecast))
            .collect()
    }
    pub(crate) async fn live(
        &self,
        id: &str,
        after: Option<live::Cursor>,
    ) -> Result<(Feed, live::Reader), Error> {
        let workers = self.workers.lock().await;
        let worker = workers.get(id).ok_or(Error::Missing)?;
        Ok((worker.config.feed, worker.reader(after)?))
    }

    pub(crate) async fn stream_config(&self, id: &str) -> Result<Subscription, Error> {
        let workers = self.workers.lock().await;
        Ok(workers.get(id).ok_or(Error::Missing)?.config.clone())
    }

    pub(crate) async fn open_trades(
        &self,
        id: &str,
    ) -> Result<Option<crate::storage::OpenTrades>, Error> {
        let reply = {
            let workers = self.workers.lock().await;
            workers.get(id).ok_or(Error::Missing)?.open_trades()?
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
        let worker = workers.get(id).ok_or(Error::Missing)?;
        if worker.config.exchange != "binance" || !worker.config.feed.is_trade() {
            return Err(Error::Invalid(
                "ID replay requires Binance trades or agg_trades".into(),
            ));
        }
        Ok((
            self.root.join("streams").join(id),
            worker.replay_snapshots(to, after_id, limit),
        ))
    }

    pub async fn snapshots<T>(
        &self,
        id: &str,
        from: u64,
        to: u64,
        basis: TimeBasis,
        project: fn(&Snapshot) -> T,
    ) -> Result<(PathBuf, Feed, Vec<T>), Error> {
        let workers = self.workers.lock().await;
        let worker = workers.get(id).ok_or(Error::Missing)?;
        Ok((
            self.root.join("streams").join(id),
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
        let snapshot = workers.get(id).ok_or(Error::Missing)?.snapshot(start);
        Ok((self.root.join("streams").join(id), snapshot))
    }
    async fn save(&self, workers: &Workers, id: &str, entry: Option<Saved>) -> Result<()> {
        let mut list: Vec<_> = workers
            .iter()
            .filter(|(k, _)| k.as_str() != id)
            .map(|(_, w)| Saved {
                config: w.config.clone(),
                enabled: w.enabled,
            })
            .collect();
        list.extend(entry);
        let path = self.root.join("subscriptions.json");
        tokio::task::spawn_blocking(move || {
            files::replace(&path, &serde_json::to_vec_pretty(&list)?)
        })
        .await??;
        Ok(())
    }
    async fn subscribe(&self, config: Subscription) -> Result<(), Error> {
        let config = config
            .normalized()
            .map_err(|e| Error::Invalid(e.to_string()))?;
        let id = config.id();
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
        let mut workers = self.workers.lock().await;
        if let Some(old) = workers.get(&id) {
            if old.enabled {
                return if old.config == config {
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
        if !Self::has_capacity(&*adapter, &workers, &config) {
            return Err(Error::Conflict("Exchange subscription limit reached"));
        }
        let saved = Some(Saved {
            config: config.clone(),
            enabled: true,
        });
        if workers.contains_key(&id) {
            self.save(&workers, &id, saved).await?;
            let worker = workers.get_mut(&id).unwrap();
            worker.control(Control::Configure(config.clone())).await?;
            worker.config = config;
            worker.start(adapter, self.latency.clone());
        } else {
            let mut worker = Worker::open(
                self.root.join("streams").join(&id),
                config,
                adapter.as_ref(),
                &self.writers,
            )
            .await?;
            if let Err(error) = self.save(&workers, &id, saved).await {
                worker.shutdown().await?;
                return Err(error.into());
            }
            worker.start(adapter, self.latency.clone());
            workers.insert(id, worker);
        }
        Ok(())
    }

    pub async fn change(&self, action: Change) -> Result<(), Error> {
        match action {
            Change::Subscribe(config) => self.subscribe(config).await?,
            Change::Forget(id) => {
                let mut workers = self.workers.lock().await;
                let worker = workers.get(&id).ok_or(Error::Missing)?;
                if worker.enabled || !worker.empty() {
                    return Err(Error::Conflict("Pause and clear the stream first"));
                }
                self.save(&workers, &id, None).await?;
                workers.remove(&id).unwrap().shutdown().await?;
            }
            Change::Pause(id) => {
                let mut workers = self.workers.lock().await;
                let worker = workers.get(&id).ok_or(Error::Missing)?;
                if !worker.enabled {
                    return Ok(());
                }
                self.save(
                    &workers,
                    &id,
                    Some(Saved {
                        config: worker.config.clone(),
                        enabled: false,
                    }),
                )
                .await?;
                let worker = workers.get_mut(&id).unwrap();
                worker.enabled = false;
                worker.stop_source().await;
                worker.control(Control::Pause).await?;
            }
            Change::Clear(target) => {
                let mut workers = self.workers.lock().await;
                if target.as_ref().is_some_and(|id| !workers.contains_key(id)) {
                    return Err(Error::Missing);
                }
                for (id, worker) in workers.iter_mut() {
                    if target.as_ref().is_some_and(|key| key != id) {
                        continue;
                    }
                    // Fence old producers and queued rows before resetting the
                    // polling cursor. A cleared page cannot refill the cache.
                    worker.stop_source().await;
                    worker.control(Control::Clear).await?;
                    if worker.enabled && self.pressure.suspended() {
                        worker.suspend().await?;
                    } else if worker.enabled {
                        worker.start(
                            self.adapters[&worker.config.exchange].clone(),
                            self.latency.clone(),
                        );
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<()> {
        let mut workers = self.workers.lock().await;
        let results = futures_util::future::join_all(
            std::mem::take(&mut *workers)
                .into_values()
                .map(Worker::shutdown),
        )
        .await;
        for result in results {
            result?;
        }
        Ok(())
    }
}
