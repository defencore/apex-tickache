//! Data readiness is independent of process liveness. An exchange outage
//! must not cause systemd to restart healthy writers for other venues.
use super::{Feed, Stats, Worker, now_ms};
use anyhow::{Result, bail};
use serde::Serialize;
use serde_json::{Value, json};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};
use tokio::time::{Instant, sleep};

const GRACE: Duration = Duration::from_secs(15);
const COOLDOWN: Duration = Duration::from_secs(300);

#[derive(Serialize)]
pub(super) struct Report {
    pub ready: bool,
    pub reason: &'static str,
    receive_age_ms: Option<u64>,
    source_age_ms: Option<u64>,
    watchdog_reconnects: u64,
}

impl Report {
    fn sample(
        state: &'static str,
        feed: Feed,
        latest: Option<(u64, Option<u64>)>,
        now: u64,
        watchdog_reconnects: u64,
    ) -> Self {
        let limit = match feed {
            Feed::OpenInterest | Feed::MarkPrice => 120_000,
            _ => 30_000,
        };
        let receive = latest.map(|(ms, _)| ms);
        let source = latest.and_then(|(_, ms)| ms);
        let receive_age_ms = receive.map(|t| now.saturating_sub(t));
        let source_age_ms = source.map(|t| now.saturating_sub(t));
        let idle = receive_age_ms.is_none_or(|ms| ms >= limit);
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
            "live" if source_age_ms.is_some_and(|ms| ms >= limit) => (false, "stale_source"),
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
        }
    }
}

impl Stats {
    fn freshness(&self, feed: Feed, state: &'static str) -> Report {
        let state = if state == "live" && feed == Feed::OrderBookL2 && !self.sync.synced() {
            "syncing"
        } else {
            state
        };
        Report::sample(
            state,
            feed,
            self.quality.latest(),
            now_ms(),
            self.watchdog_reconnects.load(Relaxed),
        )
    }

    pub(super) async fn watch_book(&self, feed: Feed, cooldown: &mut Instant) -> Result<()> {
        if !matches!(feed, Feed::OrderBookL2 | Feed::OrderBook | Feed::BookTicker) {
            return std::future::pending().await;
        }
        let mut stalled = None;
        loop {
            sleep(Duration::from_secs(2)).await;
            let state = self.health.lock().unwrap().state;
            let report = self.freshness(feed, state);
            let now = Instant::now();
            if !matches!(
                report.reason,
                "idle" | "stale_source" | "waiting" | "syncing"
            ) {
                stalled = None;
                continue;
            }
            let since = *stalled.get_or_insert(now);
            if now >= *cooldown && now.duration_since(since) >= GRACE && !self.fence.busy() {
                self.watchdog_reconnects.fetch_add(1, Relaxed);
                *cooldown = now + COOLDOWN;
                bail!("Book freshness watchdog: {}", report.reason);
            }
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
        self.stats.freshness(self.config.feed, state)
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
    fn distinguishes_delayed_data_silence_and_sparse_feeds() {
        let captures: Value =
            serde_json::from_str(include_str!("../../../tests/data/binance.json")).unwrap();
        let frame = &captures["aggregate"];
        let arrival = frame["received_ms"].as_u64().unwrap();
        let source = frame["data"]["T"].as_u64().unwrap();
        let latest = Some((arrival, Some(source)));
        let sample = |feed, time| Report::sample("live", feed, latest, time, 0);
        assert!(sample(Feed::AggTrades, arrival).ready);
        assert_eq!(
            sample(Feed::AggTrades, source + 30_000).reason,
            "stale_source"
        );
        assert_eq!(sample(Feed::AggTrades, arrival + 30_000).reason, "idle");
        assert_eq!(sample(Feed::AggTrades, source - 1001).reason, "clock_skew");
        assert!(Report::sample("live", Feed::Liquidations, None, arrival, 0).ready);
        assert!(!Report::sample("retrying", Feed::Liquidations, None, arrival, 0).ready);
        assert!(!Report::sample("live", Feed::OrderBookL2, None, arrival, 0).ready);
        assert!(!Report::sample("suspended", Feed::AggTrades, latest, arrival, 0).ready);
    }
}
