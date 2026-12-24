//! Both silence and stale trade delivery need independent proof of activity.
//! Only probe routes that can identify the same trades as the live stream.
use super::{Exchange, Feed, GRACE, Silence, Stats, Subscription, idle_ms, now_ms};
use crate::{
    exchange::archives::{Kind, MergeStrategy, merge_strategy},
    model::{HistoryMode, IdPolicy, TradeId, TradeKey},
};
use anyhow::{Context, Result};
use std::{
    sync::{Mutex, atomic::Ordering::Relaxed},
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    time::{Instant, sleep, timeout},
};

pub(super) enum Probe {
    Sequential(Option<u64>),
    Recent(Option<(Silence, TradeKey)>),
}

pub(super) enum Decision {
    Wait,
    Busy,
    Reconnect(&'static str),
}

#[derive(Clone, Copy)]
struct Delayed {
    received_ms: u64,
    source_ms: u64,
    id: Option<u64>,
}

impl Delayed {
    // A clock offset affects socket and REST times alike. Require a
    // contemporary REST execution well ahead of the delayed socket.
    fn behind(self, head: &TradeKey, now: u64) -> bool {
        head.id != TradeId::Absent
            && head.trade_ms.saturating_sub(now) <= 1_000
            && now.saturating_sub(head.trade_ms) <= 5_000
            && head.trade_ms.saturating_sub(self.source_ms) >= idle_ms(Feed::Trades) / 2
            && self
                .id
                .is_none_or(|id| head.id.number().is_some_and(|n| n > id))
    }

    // A single late fill followed by silence must not trigger another
    // request. A socket that reached the first probe may be catching up.
    fn still_behind(self, later: Self, first: &TradeKey) -> bool {
        later.received_ms > self.received_ms && later.source_ms < first.trade_ms
    }

    fn persists(self, later: Self, first: &TradeKey, second: &TradeKey) -> bool {
        // Never infer order from opaque IDs or tied times.
        self.still_behind(later, first)
            && second.trade_ms > first.trade_ms
            && match (&first.id, &second.id) {
                (TradeId::Numeric(a), TradeId::Numeric(b)) if self.id.is_some() => b > a,
                (a, b) => a != b,
            }
    }
}

impl Probe {
    pub(super) fn for_stream(
        feed: Feed,
        config: &Subscription,
        adapter: &dyn Exchange,
    ) -> Option<Self> {
        if !feed.is_trade() || adapter.polls(config.market, feed) {
            return None;
        }
        match feed.policy(adapter) {
            IdPolicy::Sequential => Some(Self::Sequential(None)),
            IdPolicy::Opaque
                if feed == Feed::Trades
                    && adapter.history_mode(config.market, feed) != HistoryMode::None
                    && matches!(
                        merge_strategy(&config.exchange, config.market, feed, Kind::Recent),
                        MergeStrategy::NativeId | MergeStrategy::TradeMsAndId
                    ) =>
            {
                Some(Self::Recent(None))
            }
            _ => None,
        }
    }

    pub(super) fn silence(&self, stats: &Stats, feed: Feed) -> Option<Silence> {
        let silent = stats.trade_silence(feed, now_ms())?;
        if matches!(self, Self::Recent(_)) && !stats.recovery.try_lock().ok()?.can_probe() {
            return None;
        }
        Some(silent)
    }

    fn delayed(&self, stats: &Stats, feed: Feed, now: u64) -> Option<Delayed> {
        let row = stats.quality.latest(feed, now)?;
        let source_ms = row.source_ms?;
        // Measure lag at receipt. A normally delivered trade that has
        // simply grown old on a quiet pair belongs to the silence path.
        if now.checked_sub(row.received_ms)? >= idle_ms(feed)
            || row.received_ms.checked_sub(source_ms)? < idle_ms(feed)
            || !stats.recovery.try_lock().ok()?.can_probe()
            || !stats.caught_up("live")
        {
            return None;
        }
        Some(Delayed {
            received_ms: row.received_ms,
            source_ms,
            id: matches!(self, Self::Sequential(_)).then(|| stats.last_trade_id.load(Relaxed)),
        })
    }

    pub(super) async fn check(
        &mut self,
        stats: &Stats,
        config: &Subscription,
        adapter: &dyn Exchange,
    ) -> Result<Decision> {
        let feed = config.feed;
        if let Some(before) = self.silence(stats, feed) {
            let Some(head) = self.head(adapter, config).await? else {
                return Ok(Decision::Busy);
            };
            let advanced = match self {
                Self::Sequential(initial) => head
                    .id
                    .number()
                    .is_some_and(|id| before.behind(initial, id)),
                Self::Recent(baseline) => progress(baseline, before, head, now_ms()),
            };
            if advanced {
                // A fresh REST trade can race its WebSocket event. Recheck
                // the ID, writer and in-flight frames after the grace period.
                sleep(GRACE).await;
                if self.silence(stats, feed) == Some(before) {
                    return Ok(Decision::Reconnect(
                        "REST advanced while the socket was silent",
                    ));
                }
            }
            return Ok(Decision::Wait);
        }

        let Some(before) = self.delayed(stats, feed, now_ms()) else {
            return Ok(Decision::Wait);
        };
        let Some(first) = self.head(adapter, config).await? else {
            return Ok(Decision::Busy);
        };
        let start = Instant::now();
        let wall = now_ms();
        if !before.behind(&first, wall) {
            return Ok(Decision::Wait);
        }
        // Poll locally during grace, with no HTTP work. A fresh receipt,
        // a backlog or a clock jump cancels the intervention.
        for step in 1..=3 {
            sleep(GRACE / 3).await;
            let Some(current) = self.delayed(stats, feed, now_ms()) else {
                return Ok(Decision::Wait);
            };
            if step == 3 && !before.still_behind(current, &first) {
                return Ok(Decision::Wait);
            }
        }
        let Some(second) = self.head(adapter, config).await? else {
            return Ok(Decision::Busy);
        };
        let now = now_ms();
        if let Some(later) = self.delayed(stats, feed, now)
            && start
                .elapsed()
                .as_millis()
                .abs_diff(u128::from(now.saturating_sub(wall)))
                <= 1_000
            && later.behind(&second, now)
            && before.persists(later, &first, &second)
        {
            return Ok(Decision::Reconnect(
                "REST advanced while socket trades stayed delayed",
            ));
        }
        Ok(Decision::Wait)
    }

    async fn head(
        &self,
        adapter: &dyn Exchange,
        config: &Subscription,
    ) -> Result<Option<TradeKey>> {
        if matches!(self, Self::Sequential(_)) {
            return adapter.trade_head(config).await;
        }
        // Never queue probes behind one another. The adapter still enforces
        // its normal REST pacing and cooldowns. One bounded page is discarded
        // immediately, without staging recovery or occupying the writer.
        static SLOT: Semaphore = Semaphore::const_new(1);
        static NEXT: Mutex<Vec<(String, Instant)>> = Mutex::new(Vec::new());
        let Ok(_permit) = SLOT.try_acquire() else {
            return Ok(None);
        };
        if !reserve(&mut NEXT.lock().unwrap(), &config.exchange, Instant::now()) {
            return Ok(None);
        }
        let rows = timeout(Duration::from_secs(10), adapter.history(config, None))
            .await
            .context("Recent trade probe timed out")??;
        let head = rows
            .iter()
            .max_by_key(|trade| trade.trade_ms)
            .context("No trade head available")?;
        Ok(Some(head.key()))
    }
}

// Independent of the number of silent symbols on a venue. Hyperliquid
// charges a weighted info request shared with live polls and recovery.
fn reserve(next: &mut Vec<(String, Instant)>, exchange: &str, now: Instant) -> bool {
    next.retain(|(_, until)| *until > now);
    if next.iter().any(|(name, _)| name == exchange) {
        return false;
    }
    let seconds = if exchange == "hyperliquid" { 15 } else { 2 };
    next.push((exchange.to_owned(), now + Duration::from_secs(seconds)));
    true
}

fn progress(
    baseline: &mut Option<(Silence, TradeKey)>,
    before: Silence,
    head: TradeKey,
    now: u64,
) -> bool {
    if head.id == TradeId::Absent || head.trade_ms > now.saturating_add(1000) {
        return false;
    }
    // Opaque IDs cannot be ordered. A first page, a timestamp tie, an old
    // REST tail catching up, or a new live receipt cannot justify reconnect.
    let Some((socket, last)) = baseline.as_ref().filter(|(socket, _)| *socket == before) else {
        *baseline = Some((before, head));
        return false;
    };
    if head.trade_ms <= last.trade_ms {
        return false;
    }
    let ahead = head.id != last.id
        && now.saturating_sub(head.trade_ms) < idle_ms(Feed::Trades)
        && match socket {
            Silence::Waiting => true,
            Silence::Idle { source_ms, .. } => head.trade_ms > *source_ms,
        };
    *baseline = Some((before, head));
    ahead
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Market, Trade};

    #[test]
    fn require_two_advancing_recent_heads_during_the_same_silence() -> Result<()> {
        let captures: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/data/venue-trades.json"))?;
        let rows: Vec<Trade> = serde_json::from_value(captures[0]["trades"].clone())?;
        let mut baseline = None;
        let mut check =
            |silence, index: usize, now| progress(&mut baseline, silence, rows[index].key(), now);
        let now = rows.last().unwrap().received_ms;
        let idle = Silence::Idle {
            id: 0,
            received_ms: rows[2].received_ms,
            source_ms: rows[2].trade_ms,
        };
        assert!(!check(Silence::Waiting, 1, now));
        assert!(!check(Silence::Waiting, 0, now));
        assert!(!check(Silence::Waiting, 1, now));
        assert!(check(Silence::Waiting, 2, now));
        assert_eq!(rows[2].trade_ms, rows[3].trade_ms);
        assert!(!check(Silence::Waiting, 3, now));
        assert!(!check(idle, 0, now));
        assert!(!check(idle, 1, now));
        assert!(!check(idle, 2, now));
        let later = rows
            .iter()
            .position(|t| t.trade_ms > rows[2].trade_ms)
            .unwrap();
        assert!(check(idle, later, now));
        assert!(!check(Silence::Waiting, 0, now));
        assert!(!check(Silence::Waiting, later, now + idle_ms(Feed::Trades)));
        Ok(())
    }

    #[test]
    fn delayed_socket_requires_two_advancing_and_timely_rest_heads() {
        let rows = crate::exchange::recorded_trades();
        let late = |socket: &Trade, receipt: &Trade| Delayed {
            received_ms: receipt.received_ms,
            source_ms: socket.trade_ms,
            id: socket.id.number(),
        };
        let first = rows[32].key();
        let second = rows.last().unwrap().key();
        let before = late(&rows[0], &rows[0]);
        let after = late(&rows[1], &rows[32]);
        assert!(before.behind(&first, first.trade_ms));
        assert!(after.behind(&second, second.trade_ms));
        assert!(before.still_behind(after, &first));
        assert!(!before.still_behind(before, &first));
        assert!(before.persists(after, &first, &second));
        assert!(!before.persists(before, &first, &second));
        assert!(!before.persists(after, &first, &first));
        assert!(!before.persists(late(&rows[32], &rows[32]), &first, &second));
        assert!(!before.behind(&first, first.trade_ms - 1_001));
        assert!(!before.behind(&first, first.trade_ms + 5_001));
        assert!(!before.behind(&rows[0].key(), rows[0].trade_ms));
        // Opaque native IDs may only be compared for equality.
        let opaque = Delayed { id: None, ..before };
        assert!(opaque.persists(after, &first, &second));
    }

    #[test]
    fn delayed_probe_defers_to_local_work_and_known_recovery() {
        use crate::engine::worker::recovery::set_status;
        let rows = crate::exchange::recorded_trades();
        let first = &rows[0];
        let now = rows.last().unwrap().received_ms;
        let stats = Stats::with_cache(Default::default());
        let probe = Probe::Sequential(None);
        let check = || probe.delayed(&stats, Feed::Trades, now);
        // Deliver an actual captured fill at the next page's receipt time.
        let record = |row: &Trade| {
            stats.last_trade_id.store(row.id.number().unwrap(), Relaxed);
            stats.quality.record(
                now,
                Some(row.trade_ms),
                row.event_ms,
                Duration::ZERO,
                Default::default(),
            );
        };
        record(first);
        assert!(check().is_none());
        stats.state("live", None);
        assert_eq!(check().unwrap().id, first.id.number());
        assert!(probe.delayed(&stats, Feed::Trades, now - 1).is_none());
        assert!(
            probe
                .delayed(&stats, Feed::Trades, now + idle_ms(Feed::Trades))
                .is_none()
        );
        let guard = stats.fence.enter();
        assert!(check().is_none());
        drop(guard);
        set_status(&stats, "fetching", None);
        assert!(check().is_none());
        set_status(&stats, "idle", None);
        let queued = std::time::Instant::now();
        stats.backlog.push(queued, 8);
        assert!(check().is_none());
        stats.backlog.pop(queued, 8);
        assert!(check().is_some());
        record(rows.last().unwrap());
        assert!(check().is_none());
    }

    #[test]
    fn probe_budget_is_shared_across_pairs_independent_of_adapter_limits() {
        let mut next = Vec::new();
        let now = Instant::now();
        assert!(reserve(&mut next, "bybit", now));
        assert!(!reserve(&mut next, "bybit", now));
        assert!(reserve(&mut next, "hyperliquid", now));
        assert!(reserve(&mut next, "bybit", now + Duration::from_secs(2)));
        assert!(!reserve(
            &mut next,
            "hyperliquid",
            now + Duration::from_secs(2)
        ));
    }

    #[test]
    fn probing_yields_to_recovery_and_the_writer() {
        use crate::engine::worker::recovery::set_status;
        let stats = Stats::with_cache(Default::default());
        stats.state("live", None);
        let probe = Probe::Recent(None);
        let quiet = || probe.silence(&stats, Feed::Trades);
        assert!(quiet().is_some());
        set_status(&stats, "fetching", None);
        assert!(quiet().is_none());
        set_status(&stats, "retrying", None);
        assert!(quiet().is_none());
        set_status(&stats, "pending", None);
        assert!(quiet().is_some());
        stats.backlog.push(std::time::Instant::now(), 8);
        assert!(quiet().is_none());
    }

    #[test]
    fn only_compatible_trade_sockets_are_probed() -> Result<()> {
        let adapters = crate::exchange::adapters()?;
        for (exchange, adapter) in adapters {
            for market in [Market::Spot, Market::Futures] {
                let config = Subscription {
                    exchange: exchange.clone(),
                    symbol: "BTCUSDT".to_owned(),
                    market,
                    feed: Feed::Trades,
                    kline_interval: None,
                    interval_minutes: 1,
                    retention_hours: 48,
                    depth: None,
                    update_ms: None,
                };
                let probe = Probe::for_stream(config.feed, &config, adapter.as_ref());
                let supported = !matches!(
                    (exchange.as_str(), market),
                    ("bingx", _) | ("htx" | "binance", Market::Futures) | ("mexc", Market::Spot)
                );
                assert_eq!(probe.is_some(), supported, "{exchange} {market:?}");
                if exchange != "binance" {
                    assert!(
                        Probe::for_stream(Feed::AggTrades, &config, adapter.as_ref()).is_none()
                    );
                }
            }
        }
        Ok(())
    }
}
