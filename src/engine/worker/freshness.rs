//! Data readiness is independent of process liveness. An exchange outage
//! must not cause systemd to restart healthy writers for other venues.
use super::{Feed, Stats, Worker, now_ms};
use crate::metrics::quality::{Latest, idle_ms};
use crate::model::book_freshness::Limits as BookLimits;
use crate::model::{Exchange, Subscription};
use anyhow::{Result, bail};
use serde::Serialize;
use serde_json::{Value, json};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};
use tokio::time::{Instant, sleep};

mod trades;

const GRACE: Duration = Duration::from_secs(15);
const COOLDOWN: Duration = Duration::from_secs(300);
const DELAYED_BOOK_GRACE: Duration = Duration::from_secs(5);
const DELAYED_BOOK_COOLDOWN: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Silence {
    Waiting,
    Idle {
        id: u64,
        received_ms: u64,
        source_ms: u64,
    },
}

impl Silence {
    fn behind(self, initial: &mut Option<u64>, head: u64) -> bool {
        let last = match self {
            // Old trades can predate a new subscription. Without a live
            // baseline, require two REST readings proving ID advancement.
            Self::Waiting => *initial.get_or_insert(head),
            Self::Idle { id, .. } => id,
        };
        head > last
    }
}

#[derive(Serialize)]
pub(super) struct Report {
    pub ready: bool,
    pub reason: &'static str,
    receive_age_ms: Option<u64>,
    source_age_ms: Option<u64>,
    watchdog_reconnects: u64,
    #[serde(flatten)]
    book: Option<BookLimits>,
}

impl Report {
    fn sample(
        state: &'static str,
        feed: Feed,
        latest: Option<Latest>,
        now: u64,
        watchdog_reconnects: u64,
        book: Option<BookLimits>,
    ) -> Self {
        let limit = book.map_or_else(|| idle_ms(feed), |b| b.idle_limit_ms);
        let receive = latest.map(|row| row.received_ms);
        let source = latest.and_then(|row| row.source_ms);
        let receive_age_ms = receive.map(|t| now.saturating_sub(t));
        let source_age_ms = source.map(|t| now.saturating_sub(t));
        let idle = receive_age_ms.is_none_or(|ms| ms >= limit);
        // A quiet book is different from one still delivering old updates.
        // Evaluate delivery delay at receipt, using the archive's policy.
        let stale = match (book, receive) {
            (Some(b), Some(at)) => b.delayed(at, source),
            _ => source_age_ms.is_some_and(|ms| ms >= limit),
        };
        let (ready, reason) = match state {
            "live"
                if receive
                    .into_iter()
                    .chain(source)
                    .any(|ms| ms.saturating_sub(now) > 1000) =>
            {
                (false, "clock_skew")
            }
            "live" if idle && feed == Feed::Liquidations => (true, "waiting"),
            "live" if receive.is_none() => (false, "waiting"),
            "live" if idle => (false, "idle"),
            "live" if stale => (false, "stale_source"),
            // A venue can publish anomalous prices over a healthy socket.
            // Warn consumers without putting the reconnect watchdog in a loop.
            "live" if latest.is_some_and(|row| row.book_anomaly) => (false, "book_anomaly"),
            "live" if source.is_none() => (true, "receipt_only"),
            "live" => (true, "fresh"),
            other => (false, other),
        };
        Self {
            ready,
            reason,
            receive_age_ms,
            source_age_ms,
            watchdog_reconnects,
            book,
        }
    }

    fn book_deadlines(&self, progressed: bool) -> (Duration, Duration) {
        // A single old snapshot on an inactive pair cannot prove a backlog.
        // Only accelerate reconnects for sustained delayed traffic.
        if progressed
            && self.reason == "stale_source"
            && self.book.is_some_and(|limits| {
                self.receive_age_ms
                    .is_some_and(|age| age < limits.source_limit_ms)
            })
        {
            (DELAYED_BOOK_GRACE, DELAYED_BOOK_COOLDOWN)
        } else {
            (GRACE, COOLDOWN)
        }
    }
}

// Per-subscription silence on a shared connection is invisible to socket
// heartbeats. A ticker that only emits changes needs an observed cadence
// before silence is actionable. Use monotonic elapsed time throughout.
#[derive(Default)]
struct IndicatorWatch {
    latest: Option<(Option<u64>, Instant)>,
    active: bool,
}

impl IndicatorWatch {
    fn stalled(
        &mut self,
        receipt: Option<u64>,
        now: Instant,
        periodic: bool,
        idle: Duration,
    ) -> bool {
        let (last, since) = self.latest.get_or_insert((receipt, now));
        let elapsed = now.duration_since(*since);
        if *last != receipt {
            self.active = last.is_some() && receipt.is_some() && elapsed < idle;
            (*last, *since) = (receipt, now);
            return false;
        }
        (periodic || self.active) && elapsed >= idle + GRACE
    }
}

impl Stats {
    fn freshness(&self, feed: Feed, state: &'static str, book: Option<BookLimits>) -> Report {
        let state = if state == "live" && feed == Feed::OrderBookL2 && !self.sync.synced() {
            "syncing"
        } else {
            state
        };
        let now = now_ms();
        Report::sample(
            state,
            feed,
            self.quality.latest(feed, now),
            now,
            self.watchdog_reconnects.load(Relaxed),
            book,
        )
    }

    fn can_check_quiet(&self, expected_state: &str) -> bool {
        self.can_check(expected_state, |report| report.recent_peak_rows == 0)
    }

    fn can_check(
        &self,
        expected_state: &str,
        accept: impl FnOnce(super::backlog::Report) -> bool,
    ) -> bool {
        {
            let health = self.health.lock().unwrap();
            if health.state != expected_state
                || health.heartbeat.elapsed() >= Duration::from_secs(2)
            {
                return false;
            }
        }
        !self.fence.busy()
            && !self
                .upstream
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|source| (source.pending)())
            && self
                .backlog
                .try_report(std::time::Instant::now())
                .is_some_and(accept)
    }

    // Give delayed sockets a full grace period after local congestion
    // clears. The socket task can yield while decoded rows or raw frames
    // are still waiting in another queue.
    fn caught_up(&self, state: &str) -> bool {
        self.can_check(state, |r| r.pending_rows == 0 && r.recent_max_wait_ms < 100)
    }

    fn check_book(
        &self,
        state: &str,
        report: &Report,
        stalled: &mut Option<(Instant, u64, bool)>,
        cooldown: &mut Instant,
        now: Instant,
    ) -> Result<()> {
        if !matches!(
            report.reason,
            "idle" | "stale_source" | "waiting" | "syncing"
        ) || !self.caught_up(state)
        {
            *stalled = None;
            return Ok(());
        }
        let receipt = self.last_received.load(Relaxed);
        let delayed = report.reason == "stale_source";
        let (since, initial, was_delayed) = stalled.get_or_insert((now, receipt, delayed));
        if delayed != *was_delayed {
            // Waiting for the first snapshot must not shorten the grace
            // period for slow delivery once that snapshot arrives.
            (*since, *initial, *was_delayed) = (now, receipt, delayed);
        }
        let (grace, retry) = report.book_deadlines(receipt > *initial);
        if now >= *cooldown && now.duration_since(*since) >= grace {
            self.watchdog_reconnects.fetch_add(1, Relaxed);
            *cooldown = now + retry;
            bail!("Book freshness watchdog: {}", report.reason);
        }
        Ok(())
    }

    // Only the supervising task polls both the producer and this watchdog.
    // A valid current-session receipt makes last_trade_id meaningful, even
    // for ID zero. The writer's stored cursor can be behind live admission.
    fn trade_silence(&self, feed: Feed, now: u64) -> Option<Silence> {
        let silence = match self.quality.latest(feed, now) {
            None => Silence::Waiting,
            Some(row) if now.saturating_sub(row.received_ms) >= idle_ms(feed) => Silence::Idle {
                id: self.last_trade_id.load(Relaxed),
                received_ms: row.received_ms,
                source_ms: row.source_ms?,
            },
            _ => return None,
        };
        self.can_check_quiet("live").then_some(silence)
    }

    async fn watch_indicators(&self, config: &Subscription, cooldown: &mut Instant) -> Result<()> {
        let feed = config.feed;
        let periodic = matches!(
            (config.exchange.as_str(), feed),
            ("okx", Feed::MarkPrice | Feed::OpenInterest) | ("binance" | "htx", Feed::MarkPrice)
        );
        let mut watch = IndicatorWatch::default();
        loop {
            sleep(Duration::from_secs(5)).await;
            self.check_indicator(feed, periodic, &mut watch, cooldown, Instant::now())?;
        }
    }

    fn check_indicator(
        &self,
        feed: Feed,
        periodic: bool,
        watch: &mut IndicatorWatch,
        cooldown: &mut Instant,
        now: Instant,
    ) -> Result<()> {
        let idle = Duration::from_millis(idle_ms(feed));
        let state = self.health.lock().unwrap().state;
        let shared = self
            .upstream
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|source| source.ticker.clone());
        // A shared ticker only marks its reader live at the first tick.
        // Venue heartbeat replies alone must not leave it waiting forever.
        let waiting = shared.is_some() && matches!(state, "connecting" | "retrying");
        if state != "live" && !waiting {
            *watch = IndicatorWatch::default();
            return Ok(());
        }
        let receipt = self
            .quality
            .latest(feed, now_ms())
            .map(|row| row.received_ms);
        if watch.stalled(receipt, now, periodic || waiting, idle)
            && now >= *cooldown
            && self.can_check_quiet(state)
        {
            if let Some(shared) = shared {
                // Both subscribers must leave the same generation. A
                // staggered retry must never rejoin the stalled producer.
                shared.cancel();
            }
            self.watchdog_reconnects.fetch_add(1, Relaxed);
            *cooldown = now + COOLDOWN;
            bail!("Indicator freshness watchdog: no update on the subscribed channel");
        }
        Ok(())
    }

    async fn watch_trades(
        &self,
        mut probe: trades::Probe,
        config: &Subscription,
        adapter: &dyn Exchange,
        cooldown: &mut Instant,
    ) -> Result<()> {
        let interval = Duration::from_millis(idle_ms(config.feed));
        let mut delay = interval;
        loop {
            sleep(delay).await;
            delay = interval;
            if Instant::now() < *cooldown {
                continue;
            }
            match probe.check(self, config, adapter).await {
                Ok(trades::Decision::Wait) => (),
                Ok(trades::Decision::Busy) => {
                    // Recovery has priority. Stagger retries for pairs
                    // sharing a request budget after simultaneous startup.
                    delay = Duration::from_millis(rand::random_range(3000..=9000));
                }
                Ok(trades::Decision::Reconnect(reason)) => {
                    self.watchdog_reconnects.fetch_add(1, Relaxed);
                    *cooldown = Instant::now() + COOLDOWN;
                    bail!("Trade freshness watchdog: {reason}");
                }
                Err(error) => {
                    tracing::debug!(stream=%config.id(), %error, "Trade freshness probe unavailable");
                }
            }
        }
    }

    pub(super) async fn watch_stream(
        &self,
        feed: Feed,
        config: &Subscription,
        adapter: &dyn Exchange,
        cooldown: &mut Instant,
    ) -> Result<()> {
        if let Some(probe) = trades::Probe::for_stream(feed, config, adapter) {
            return self.watch_trades(probe, config, adapter, cooldown).await;
        }
        if matches!(feed, Feed::MarkPrice | Feed::OpenInterest)
            && !adapter.polls(config.market, feed)
        {
            return self.watch_indicators(config, cooldown).await;
        }
        if !matches!(feed, Feed::OrderBookL2 | Feed::OrderBook | Feed::BookTicker) {
            return std::future::pending().await;
        }
        let mut stalled = None;
        let book = BookLimits::for_stream(config);
        loop {
            sleep(Duration::from_secs(2)).await;
            let state = self.health.lock().unwrap().state;
            let report = self.freshness(feed, state, book);
            self.check_book(state, &report, &mut stalled, cooldown, Instant::now())?;
        }
    }
}

impl Worker {
    pub(super) fn freshness(&self, state: &'static str) -> Report {
        let state = if !self.healthy() && state != "failed" {
            "unhealthy"
        } else {
            state
        };
        self.stats.freshness(
            self.config.feed,
            state,
            BookLimits::for_stream(&self.config),
        )
    }

    pub(in crate::engine) fn readiness(&self) -> Value {
        let state = self.stats.health.lock().unwrap().state;
        let mut value = json!(self.freshness(state));
        value["id"] = json!(self.config.id());
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_indicator_waits_for_the_writer_before_retiring_a_silent_socket() -> Result<()> {
        let stats = Stats::with_cache(Default::default());
        let token = tokio_util::sync::CancellationToken::new();
        let feed = Feed::OpenInterest;
        let now = Instant::now();
        let deadline = now + Duration::from_millis(idle_ms(feed)) + GRACE;
        let mut cooldown = now;
        let mut watch = IndicatorWatch::default();
        stats.state("connecting", None);
        // A dedicated socket's own handshake timeout is authoritative.
        stats.check_indicator(feed, false, &mut watch, &mut cooldown, now)?;
        stats.check_indicator(feed, false, &mut watch, &mut cooldown, deadline)?;
        *stats.upstream.lock().unwrap() = Some(super::super::Upstream {
            pending: Box::new(|| false),
            ticker: Some(token.clone()),
        });
        stats.state("retrying", None);
        stats.check_indicator(feed, false, &mut watch, &mut cooldown, now)?;
        stats.check_indicator(feed, false, &mut watch, &mut cooldown, deadline - GRACE)?;
        let guard = stats.fence.enter();
        stats.check_indicator(feed, false, &mut watch, &mut cooldown, deadline)?;
        assert!(!token.is_cancelled());
        drop(guard);
        assert!(
            stats
                .check_indicator(feed, false, &mut watch, &mut cooldown, deadline)
                .is_err()
        );
        assert!(token.is_cancelled());
        assert_eq!(stats.watchdog_reconnects.load(Relaxed), 1);
        assert_eq!(cooldown, deadline + COOLDOWN);
        Ok(())
    }

    #[test]
    fn indicator_silence_requires_a_periodic_channel_or_active_ticker() -> Result<()> {
        let captures: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/data/market-records.json"))?;
        let rows = &captures
            .iter()
            .find(|v| v["config"]["feed"] == "open_interest")
            .unwrap()["records"];
        let mut watch = IndicatorWatch::default();
        let mut now = Instant::now();
        let idle = Duration::from_millis(idle_ms(Feed::OpenInterest));
        let first = rows[0]["received_ms"].as_u64();
        let next = rows[1]["received_ms"].as_u64();
        assert!(first.is_some() && next.is_some() && first != next);
        assert!(!watch.stalled(None, now, true, idle));
        now += idle;
        assert!(!watch.stalled(None, now, true, idle));
        now += GRACE;
        assert!(watch.stalled(None, now, true, idle));
        assert!(!watch.stalled(None, now, false, idle));
        assert!(!watch.stalled(first, now, false, idle));
        now += idle + GRACE;
        assert!(!watch.stalled(first, now, false, idle));
        assert!(!watch.stalled(next, now, false, idle));
        now += GRACE;
        assert!(!watch.stalled(first, now, false, idle));
        now += idle;
        assert!(!watch.stalled(first, now, false, idle));
        now += GRACE;
        assert!(watch.stalled(first, now, false, idle));
        assert!(!watch.stalled(next, now, false, idle));
        Ok(())
    }

    #[test]
    fn trade_watchdog_requires_new_native_ids_and_an_idle_writer() {
        let rows = crate::exchange::recorded_trades();
        let first = &rows[0];
        let id = first.id.number().unwrap();
        let next = rows[1].id.number().unwrap();
        let mut baseline = None;
        let stats = Stats::with_cache(Default::default());
        let quiet = first.received_ms + idle_ms(Feed::Trades);
        let check = || stats.trade_silence(Feed::Trades, quiet);
        assert!(check().is_none());
        stats.state("live", None);
        let waiting = check().unwrap();
        assert!(!waiting.behind(&mut baseline, id));
        assert!(!waiting.behind(&mut baseline, id));
        assert!(waiting.behind(&mut baseline, next));

        let record = |row: &crate::model::Trade| {
            stats.last_trade_id.store(row.id.number().unwrap(), Relaxed);
            stats.quality.record(
                row.received_ms,
                Some(row.trade_ms),
                row.event_ms,
                Duration::ZERO,
                Default::default(),
            );
        };
        record(first);
        assert!(stats.trade_silence(Feed::Trades, quiet - 1).is_none());
        let idle = check().unwrap();
        assert!(idle != waiting);
        assert!(!idle.behind(&mut baseline, id));
        assert!(idle.behind(&mut baseline, next));
        let guard = stats.fence.enter();
        assert!(check().is_none());
        drop(guard);
        *stats.upstream.lock().unwrap() = Some(super::super::Upstream {
            pending: Box::new(|| true),
            ticker: None,
        });
        assert!(check().is_none());
        *stats.upstream.lock().unwrap() = None;
        record(&rows[1]);
        // Even events from the same REST page can have identical receipts.
        // The numeric cursor must still invalidate an earlier decision.
        assert!(check() != Some(idle));
        stats.backlog.push(std::time::Instant::now(), 32);
        assert!(check().is_none());
    }

    #[tokio::test]
    async fn closed_candles_queue_without_refreshing_the_current_poll() -> Result<()> {
        use super::super::{Command, Sink};
        use crate::{
            engine::Writers,
            model::{IdPolicy, Market, Observation, Subscription},
            storage::{Store, archive_path, integrity},
        };
        use std::{sync::Arc, time::Instant};
        let live: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        let history: Value =
            serde_json::from_str(include_str!("../../../web/history-schemas.json"))?;
        let current: Observation = serde_json::from_str(
            live["htx"]["spot.kline"]["example"]["row"]
                .as_str()
                .unwrap(),
        )?;
        let close_row = history["htx.spot.kline.samples"]["example"]["row"]
            .as_str()
            .unwrap();
        let closed: Observation = serde_json::from_str(close_row)?;
        let at = current.received_ms;
        let config = Subscription {
            exchange: "htx".into(),
            market: Market::Spot,
            symbol: "BTCUSDT".into(),
            feed: Feed::Kline,
            kline_interval: Some("1m".into()),
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
        let dir = tempfile::tempdir()?;
        let store = Store::open(dir.path(), &config, at, IdPolicy::Observation)?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let stats = Arc::new(Stats::new(&store));
        let mut sink = Sink {
            input_stage: None,
            budget: Writers::new(0)?.budget.clone(),
            tx,
            stats: stats.clone(),
            total: Arc::default(),
            cursor: None,
            policy: IdPolicy::Observation,
            feed: Feed::Kline,
            interval_ms: config.interval_ms(),
            candle_interval: config.kline_interval.clone(),
            depth: None,
            book: None,
            started: at,
        };
        let report = |now| {
            Report::sample(
                "live",
                Feed::Kline,
                stats.quality.latest(Feed::Kline, now),
                now,
                0,
                None,
            )
        };
        sink.observe(current, Instant::now()).await?;
        sink.candle_poll(at);
        assert!(matches!(rx.try_recv()?, Command::Row(_, Some(_), ..)));
        assert!(report(at).ready);
        sink.observe(closed, Instant::now()).await?;
        let queued = rx.try_recv()?;
        assert!(matches!(queued, Command::Row(_, None, ..)));
        assert_eq!(stats.latency.snapshot().0, 1);
        assert_eq!(sink.total.snapshot().0, 1);
        assert_eq!(stats.last_received.load(Relaxed), at);
        assert_eq!(report(at + 30_000).reason, "idle");
        stats.quality.reset();
        assert_eq!(report(at).reason, "waiting");

        // A close waiting in the FIFO must be included in the refreshed
        // tail, even before the next regular cache update.
        sink.tx.try_send(queued).unwrap();
        assert!(stats.cache.lock().unwrap().candles.is_none());
        let writer = tokio::spawn(async move { super::super::write_loop(store, rx, &stats).await });
        let (first, finalized) = sink.candle_tail(at + 60_000).await?;
        assert_eq!(first, at / 60_000 * 60_000);
        assert_eq!(finalized.into_iter().collect::<Vec<_>>(), [first]);
        // A clock error should pause the producer without killing the
        // writer or dropping a close already present in the journal.
        let skew = sink.candle_tail(first - 1).await.unwrap_err();
        assert!(skew.to_string().contains("clock skew"));
        assert!(sink.candle_tail(at + 60_000).await?.1.contains(&first));

        // Seal and withdraw this close while the same producer is alive.
        let next = first + 120_000;
        sink.tx
            .try_send(Command::Tick(next, Instant::now()))
            .unwrap();
        assert_eq!(sink.candle_tail(next).await?.0, first);
        let (target, file) = {
            let cache = sink.stats.cache.lock().unwrap();
            let snapshot = &cache.snapshots[0];
            (
                integrity::Target::new(snapshot, cache.integrity),
                archive_path(dir.path(), snapshot),
            )
        };
        assert_eq!(sink.candle_revision(), 0);
        std::fs::remove_file(file)?;
        sink.tx
            .try_send(Command::Integrity(target.check(dir.path()).await))
            .unwrap();
        assert_eq!(sink.candle_tail(next).await?, (first, Default::default()));
        assert_eq!(sink.candle_revision(), 1);
        // A clock rollback can deliver a previously valid close after
        // the corresponding receipt window has already sealed.
        sink.observe(serde_json::from_str(close_row)?, Instant::now())
            .await?;
        assert_eq!(sink.candle_tail(next).await?, (first, Default::default()));
        assert_eq!(sink.candle_revision(), 2);
        drop(sink);
        writer.await??;
        Ok(())
    }

    #[test]
    fn book_watchdog_restarts_grace_after_raw_or_writer_backlog() -> Result<()> {
        let stats = Stats::with_cache(Default::default());
        stats.state("live", None);
        let now = Instant::now();
        let mut cooldown = now;
        let mut stalled = None;
        let waiting = Report::sample("live", Feed::OrderBookL2, None, now_ms(), 0, None);
        stats.check_book("live", &waiting, &mut stalled, &mut cooldown, now)?;
        *stats.upstream.lock().unwrap() = Some(super::super::Upstream {
            pending: Box::new(|| true),
            ticker: None,
        });
        stats.check_book("live", &waiting, &mut stalled, &mut cooldown, now + GRACE)?;
        assert!(stalled.is_none());
        *stats.upstream.lock().unwrap() = None;
        stats.check_book("live", &waiting, &mut stalled, &mut cooldown, now + GRACE)?;
        let queued = std::time::Instant::now();
        stats.backlog.push(queued, 32);
        stats.check_book(
            "live",
            &waiting,
            &mut stalled,
            &mut cooldown,
            now + GRACE * 2,
        )?;
        assert!(stalled.is_none());
        stats.backlog.pop(queued, 32);
        let drained = now + GRACE * 3;
        stats.check_book("live", &waiting, &mut stalled, &mut cooldown, drained)?;
        assert_eq!(stats.watchdog_reconnects.load(Relaxed), 0);
        assert!(
            stats
                .check_book(
                    "live",
                    &waiting,
                    &mut stalled,
                    &mut cooldown,
                    drained + GRACE
                )
                .is_err()
        );
        assert_eq!(stats.watchdog_reconnects.load(Relaxed), 1);
        // Even a drained queue should not trigger a reconnect right after
        // a slow write, or if the writer failed its heartbeat check.
        stats.backlog.push(queued, 32);
        stats.backlog.pop(queued + Duration::from_millis(100), 32);
        assert!(!stats.caught_up("live"));
        Ok(())
    }

    #[test]
    fn fast_books_distinguish_silence_from_late_receipts() -> Result<()> {
        let data: Value =
            serde_json::from_str(include_str!("../../../tests/data/market-records.json"))?;
        let mut config: Subscription = serde_json::from_value(data[0]["config"].clone())?;
        let row: crate::model::Observation = serde_json::from_value(data[0]["records"][0].clone())?;
        let latest = Some(Latest {
            received_ms: row.received_ms,
            source_ms: row.source_ms,
            book_anomaly: false,
        });
        let sample =
            |limits, now| Report::sample("live", Feed::OrderBook, latest, now, 0, Some(limits));
        let mut limits = BookLimits::for_stream(&config).unwrap();
        assert_eq!(limits.source_limit_ms, 4_000);
        config.update_ms = Some(100);
        limits = BookLimits::for_stream(&config).unwrap();
        assert_eq!(limits.source_limit_ms, 3_000);
        let quiet = sample(limits, row.received_ms + 5_000);
        assert!(quiet.ready);
        assert_eq!(json!(quiet)["source_limit_ms"], 3_000);
        let idle = sample(limits, row.received_ms + limits.idle_limit_ms);
        assert_eq!(idle.reason, "idle");
        assert_eq!(idle.book_deadlines(true), (GRACE, COOLDOWN));
        // Move the threshold to the measured transit time, preserving both
        // timestamps from the captured Binance Futures book.
        limits.source_limit_ms = row.received_ms - row.source_ms.unwrap();
        let delayed = sample(limits, row.received_ms);
        assert_eq!(delayed.reason, "stale_source");
        assert_eq!(delayed.book_deadlines(false), (GRACE, COOLDOWN));
        assert_eq!(
            delayed.book_deadlines(true),
            (DELAYED_BOOK_GRACE, DELAYED_BOOK_COOLDOWN)
        );
        Ok(())
    }

    #[test]
    fn distinguishes_delayed_data_silence_and_sparse_feeds() {
        let captures: Value =
            serde_json::from_str(include_str!("../../../tests/data/binance.json")).unwrap();
        let frame = &captures["aggregate"];
        let arrival = frame["received_ms"].as_u64().unwrap();
        let source = frame["data"]["T"].as_u64().unwrap();
        let latest = Some(Latest {
            received_ms: arrival,
            source_ms: Some(source),
            book_anomaly: false,
        });
        let sample = |feed, time| Report::sample("live", feed, latest, time, 0, None);
        assert!(sample(Feed::AggTrades, arrival).ready);
        assert_eq!(
            sample(Feed::AggTrades, source + 30_000).reason,
            "stale_source"
        );
        assert_eq!(sample(Feed::AggTrades, arrival + 30_000).reason, "idle");
        assert_eq!(sample(Feed::AggTrades, source - 1001).reason, "clock_skew");
        assert!(Report::sample("live", Feed::Liquidations, None, arrival, 0, None).ready);
        assert!(!Report::sample("retrying", Feed::Liquidations, None, arrival, 0, None).ready);
        assert!(!Report::sample("live", Feed::OrderBookL2, None, arrival, 0, None).ready);
        assert!(!Report::sample("suspended", Feed::AggTrades, latest, arrival, 0, None).ready);
    }
}
