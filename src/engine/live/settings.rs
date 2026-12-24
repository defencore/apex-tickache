//! Per-stream replay settings. The base is always available. Rings can borrow
//! fixed-size grants during a burst without ever waiting for another reader.
use super::{DEFAULT_BYTES, Limits, RECONNECT_GRACE, Ring};
use anyhow::{Context, Result, ensure};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

const GRANT: usize = DEFAULT_BYTES;
const MAX_GRANTS: usize = 3;
const MAX_BURST_GRACE: Duration = Duration::from_secs(5);
const FIXED_TARGET_MS: u64 = 250;
const ADAPTIVE_TARGET_MS: u64 = 1_000;

#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Override {
    bytes: Option<usize>,
    events: Option<usize>,
    target_ms: Option<u64>,
}

#[derive(Clone)]
pub(in crate::engine) struct Profile {
    pub limits: Limits,
    pub target: Duration,
    pool: Option<Arc<Semaphore>>,
}

impl Default for Profile {
    fn default() -> Self {
        Limits::default().into()
    }
}

impl From<Limits> for Profile {
    fn from(limits: Limits) -> Self {
        Self {
            limits,
            target: Duration::from_millis(FIXED_TARGET_MS),
            pool: None,
        }
    }
}

#[derive(Default)]
pub(crate) struct Settings {
    base: Profile,
    streams: BTreeMap<String, Profile>,
    budget: usize,
}

impl Settings {
    pub(crate) fn configured() -> Result<Self> {
        let read = |name, default: &str| match std::env::var(name) {
            Ok(value) => Ok(value),
            Err(std::env::VarError::NotPresent) => Ok(default.to_owned()),
            Err(error) => Err(error),
        };
        let budget = read("TICKACHE_LIVE_BURST_BYTES", "0")?
            .parse()
            .context("Invalid TICKACHE_LIVE_BURST_BYTES")?;
        let target = match std::env::var("TICKACHE_LIVE_TARGET_MS") {
            Ok(ms) => Some(ms.parse().context("Invalid TICKACHE_LIVE_TARGET_MS")?),
            Err(std::env::VarError::NotPresent) => None,
            Err(error) => return Err(error).context("TICKACHE_LIVE_TARGET_MS"),
        };
        Self::parse_with_target(
            Limits::configured()?,
            budget,
            &read("TICKACHE_LIVE_BUFFER_OVERRIDES", "{}")?,
            target,
        )
    }

    #[cfg(test)]
    fn parse(limits: Limits, budget: usize, overrides: &str) -> Result<Self> {
        Self::parse_with_target(limits, budget, overrides, None)
    }

    fn parse_with_target(
        limits: Limits,
        budget: usize,
        overrides: &str,
        target_ms: Option<u64>,
    ) -> Result<Self> {
        ensure!(
            budget <= 64 << 20 && budget.is_multiple_of(GRANT),
            "TICKACHE_LIVE_BURST_BYTES must be a multiple of 256 KiB up to 64 MiB"
        );
        let mut base: Profile = limits.into();
        let target_ms = target_ms.unwrap_or(if budget == 0 {
            FIXED_TARGET_MS
        } else {
            ADAPTIVE_TARGET_MS
        });
        ensure!(
            target_ms <= 60_000,
            "TICKACHE_LIVE_TARGET_MS must be in 0..=60000"
        );
        base.target = Duration::from_millis(target_ms);
        base.pool = (budget > 0).then(|| Arc::new(Semaphore::new(budget / GRANT)));
        let options: BTreeMap<String, Override> =
            serde_json::from_str(overrides).context("Invalid TICKACHE_LIVE_BUFFER_OVERRIDES")?;
        let mut streams = BTreeMap::new();
        for (id, settings) in options {
            ensure!(
                !id.is_empty()
                    && id.len() <= 160
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
                "Expected a subscription ID in TICKACHE_LIVE_BUFFER_OVERRIDES"
            );
            let target = settings.target_ms.unwrap_or(target_ms);
            ensure!(
                target <= 60_000,
                "Live buffer target_ms must be between 0 and 60000"
            );
            let limits = Limits {
                bytes: settings.bytes.unwrap_or(limits.bytes),
                events: settings.events.unwrap_or(limits.events),
            }
            .validated()
            .with_context(|| format!("Invalid live buffer settings for {id}"))?;
            streams.insert(
                id,
                Profile {
                    limits,
                    target: Duration::from_millis(target),
                    pool: base.pool.clone(),
                },
            );
        }
        Ok(Self {
            base,
            streams,
            budget,
        })
    }

    pub(in crate::engine) fn for_stream(&self, id: &str) -> Profile {
        self.streams.get(id).unwrap_or(&self.base).clone()
    }

    pub(crate) fn report(&self) -> serde_json::Value {
        let free = self
            .base
            .pool
            .as_ref()
            .map_or(0, |s| s.available_permits() * GRANT);
        serde_json::json!({"limit_bytes":self.budget,"reserved_bytes":self.budget - free})
    }
}

impl Profile {
    // Leave room for a reconnect without reserving grants throughout the
    // much longer base grace. A timer reclaims surplus even on quiet feeds.
    fn resuming(&self, ring: &Ring, now: Instant) -> bool {
        ring.idle_until.is_some_and(|end| {
            end.saturating_duration_since(now) > RECONNECT_GRACE - self.target.min(MAX_BURST_GRACE)
        })
    }

    pub(super) fn effective(&self, ring: &Ring) -> Limits {
        let Some(lease) = &ring.burst else {
            return self.limits;
        };
        self.with_grants(lease.num_permits())
    }

    fn with_grants(&self, n: usize) -> Limits {
        Limits {
            events: (self.limits.events << n).min(4096),
            bytes: (self.limits.bytes + n * GRANT).min(1 << 20),
        }
    }

    pub(super) fn expand(&self, ring: &mut Ring, now: Instant) -> bool {
        let Some(pool) = &self.pool else { return false };
        if (ring.readers == 0 && !self.resuming(ring, now))
            || self.target.is_zero()
            || ring.retry_at.is_some_and(|t| t > now)
            || ring
                .burst
                .as_ref()
                .is_some_and(|lease| lease.num_permits() >= MAX_GRANTS)
        {
            return false;
        }
        // Compare the span after eviction. Even when the span is long
        // enough, a paused HTTP reader can need the oldest frame right now.
        // The head already counts the incoming frame. Only a cursor exactly
        // at this boundary can be saved by a grant. Ignore stale readers.
        if ring
            .entries
            .get(1)
            .is_some_and(|f| now.saturating_duration_since(f.published) >= self.target)
        {
            let before_first = ring.head.position - ring.entries.len() as u64 - 1;
            if !ring
                .positions
                .iter()
                .flatten()
                .any(|c| c.generation == ring.head.generation && c.position == before_first)
            {
                return false;
            }
        }
        let Ok(permit) = pool.clone().try_acquire_owned() else {
            ring.retry_at = Some(now + Duration::from_secs(1));
            ring.counters.burst_denials = ring.counters.burst_denials.saturating_add(1);
            return false;
        };
        if let Some(lease) = &mut ring.burst {
            lease.merge(permit);
        } else {
            ring.burst = Some(permit);
        }
        true
    }

    // Trim only old surplus, never an unread frame. Bound work under the
    // producer lock and retain a second target span to avoid oscillation.
    pub(super) fn trim(&self, ring: &mut Ring, now: Instant, budget: usize) {
        if ring.burst.is_none() || self.resuming(ring, now) {
            return;
        }
        let position = ring
            .positions
            .iter()
            .flatten()
            .filter(|c| c.generation == ring.head.generation)
            .map(|c| c.position)
            .min()
            .unwrap_or(ring.head.position);
        for _ in 0..budget {
            if ring.bytes <= self.limits.bytes && ring.entries.len() <= self.limits.events {
                break;
            }
            if ring.readers != 0
                && (position <= ring.head.position - ring.entries.len() as u64
                    || ring.entries.get(1).is_none_or(|next| {
                        now.saturating_duration_since(next.published) < self.target * 2
                    }))
            {
                break;
            }
            let oldest = ring.entries.pop_front().unwrap();
            ring.bytes -= oldest.bytes.len();
            ring.counters.trimmed_events = ring.counters.trimmed_events.saturating_add(1);
        }
        // A reader may still need more than the base, but less than the full
        // burst. Return spare permits so other streams can borrow them.
        if let Some(lease) = &mut ring.burst {
            let n = lease.num_permits();
            if let Some(keep) = (0..n).find(|&k| {
                let limits = self.with_grants(k);
                ring.bytes <= limits.bytes && ring.entries.len() <= limits.events
            }) {
                if keep == 0 {
                    ring.burst = None;
                } else {
                    drop(lease.split(n - keep));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::live::Hub;

    #[tokio::test]
    async fn burst_accounts_for_the_gap_after_evicting_the_oldest_frame() {
        let settings = Settings::parse(
            Limits::default(),
            GRANT,
            r#"{"a":{"events":16,"target_ms":1000}}"#,
        )
        .unwrap();
        let hub = Hub::with_profile(settings.for_stream("a"));
        let mut reader = hub.subscribe(None).unwrap();
        for _ in 0..16 {
            hub.interrupted();
        }
        for _ in 0..2 {
            reader.next().await.unwrap().unwrap();
        }
        // Retain the target after a normal eviction without borrowing.
        {
            let mut ring = reader.ring.lock().unwrap();
            let old = Instant::now() - Duration::from_millis(1500);
            ring.entries[0].published = old;
            ring.entries[1].published = old;
        }
        hub.interrupted();
        assert_eq!(hub.report()["evicted_events"], 1);
        assert_eq!(settings.report()["reserved_bytes"], 0);
        // The remaining old frame precedes a burst. Dropping it would
        // shorten the span below one second even with a free grant.
        hub.interrupted();
        assert_eq!(hub.report()["evicted_events"], 1);
        assert_eq!(hub.report()["retained_events"], 17);
        assert_eq!(settings.report()["reserved_bytes"], GRANT);
        assert_eq!(hub.report()["short_span"], false);
    }

    #[tokio::test]
    async fn shared_reserve_preserves_a_slow_cursor_then_returns_to_other_streams() {
        let id = "binance-futures-SOLUSDT-agg_trades";
        let config = r#"{"binance-futures-SOLUSDT-agg_trades":{"events":16,"target_ms":1000}}"#;
        let profiles = Settings::parse(Limits::default(), GRANT, config).unwrap();
        assert_eq!(profiles.for_stream("other").limits.events, 512);
        let hub = Hub::with_profile(profiles.for_stream(id));
        let second = Hub::with_profile(profiles.for_stream(id));
        let mut reader = hub.subscribe(None).unwrap();
        let other = second.subscribe(None).unwrap();
        let rows = crate::exchange::recorded_trades();
        for trade in &rows[..20] {
            let row = crate::model::Record::Trade(trade.clone());
            hub.provisional(&row, 60_000).unwrap();
            second.provisional(&row, 60_000).unwrap();
        }
        let report = hub.report();
        assert_eq!(report["limit_events"], 32);
        assert_eq!(report["evicted_events"], 0);
        assert_eq!(profiles.report()["reserved_bytes"], GRANT);
        assert_eq!(second.report()["evicted_events"], 4);
        assert_eq!(second.report()["burst_denials"], 1);
        assert_eq!(second.report()["short_span"], true);
        let later = Instant::now() + Duration::from_secs(3);
        hub.1.trim(&mut reader.ring.lock().unwrap(), later, 128);
        assert_eq!(hub.report()["retained_events"], 20);
        for _ in 0..20 {
            assert!(reader.next().await.unwrap().unwrap().is_record());
        }
        hub.1.trim(&mut reader.ring.lock().unwrap(), later, 128);
        assert_eq!(hub.report()["trimmed_events"], 4);
        assert_eq!(profiles.report()["reserved_bytes"], 0);
        other.ring.lock().unwrap().retry_at = None;
        second.interrupted();
        assert_eq!(profiles.report()["reserved_bytes"], GRANT);
        second.clear();
        assert_eq!(profiles.report()["reserved_bytes"], 0);
    }

    #[tokio::test]
    async fn reconnect_keeps_a_recent_burst_then_yields_to_active_reader() {
        let id = "binance-futures-SOLUSDT-agg_trades";
        let profiles = Settings::parse(
            Limits::default(),
            GRANT,
            r#"{"binance-futures-SOLUSDT-agg_trades":{"events":16,"target_ms":1000}}"#,
        )
        .unwrap();
        let a = Hub::with_profile(profiles.for_stream(id));
        let b = Hub::with_profile(profiles.for_stream(id));
        let reader = a.subscribe(None).unwrap();
        let _live = b.subscribe(None).unwrap();
        let rows = crate::exchange::recorded_trades();
        let publish = |hub: &Hub, trades: &[crate::model::Trade]| {
            for trade in trades {
                hub.provisional(&crate::model::Record::Trade(trade.clone()), 60_000)
                    .unwrap();
            }
        };
        publish(&a, &rows[..20]);
        assert_eq!(profiles.report()["reserved_bytes"], GRANT);
        let cursor = reader.cursor;
        drop(reader);
        publish(&a, &rows[20..24]);
        assert_eq!(a.report()["retained_events"], 24);
        let mut resumed = a.subscribe(Some(cursor)).unwrap();
        assert!(resumed.next().await.unwrap().unwrap().is_record());
        let ring = resumed.ring.clone();
        drop(resumed);
        a.1.trim(
            &mut ring.lock().unwrap(),
            Instant::now() + Duration::from_secs(2),
            128,
        );
        assert_eq!(profiles.report()["reserved_bytes"], 0);
        assert_eq!(a.report()["retained_events"], 16);
        publish(&b, &rows[..20]);
        assert_eq!(b.report()["retained_events"], 20);
        assert_eq!(profiles.report()["reserved_bytes"], GRANT);
    }

    #[tokio::test]
    async fn slow_readers_keep_exact_written_and_admitted_records_until_the_pool_fills()
    -> Result<()> {
        use crate::model::{Feed, IdPolicy, Market, Record, Subscription};
        use crate::storage::Store;
        let profiles = Settings::parse(
            Limits::default(),
            2 * GRANT,
            r#"{"a":{"events":16,"target_ms":1000}}"#,
        )?;
        let written = Hub::with_profile(profiles.for_stream("a"));
        let admitted = Hub::with_profile(profiles.for_stream("a"));
        let mut accepted = written.subscribe(None).unwrap();
        let mut early = admitted.subscribe(None).unwrap();
        let mut stalled = admitted.subscribe(None).unwrap();
        let rows = crate::exchange::recorded_trades();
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
        let dir = tempfile::tempdir()?;
        let mut store = Store::open(dir.path(), &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
        // Only the replay clock advances. Keep every captured market row intact.
        for (i, trade) in rows[..33].iter().enumerate() {
            if i == 16 {
                for (reader, pause) in [(&accepted, 1), (&early, 5)] {
                    let since = Instant::now() - Duration::from_secs(pause);
                    for frame in &mut reader.ring.lock().unwrap().entries {
                        frame.published = since;
                    }
                }
            }
            let record = Record::Trade(trade.clone());
            admitted.provisional(&record, cfg.interval_ms()).unwrap();
            assert!(store.append(trade)?);
            assert!(written.record(&store, false));
            if i == 16 {
                assert_eq!(profiles.report()["reserved_bytes"], 2 * GRANT);
            }
            if i == 31 {
                for expected in &rows[..32] {
                    let frame = accepted.next().await.unwrap().unwrap();
                    let row: serde_json::Value = serde_json::from_slice(&frame.bytes)?;
                    let expected = serde_json::to_value(Record::Trade(expected.clone()))?;
                    assert_eq!(row["data"], expected);
                    assert!(row.get("provisional").is_none());
                    let frame = early.next().await.unwrap().unwrap();
                    let row: serde_json::Value = serde_json::from_slice(&frame.bytes)?;
                    assert_eq!(row["data"], expected);
                    assert_eq!(row["provisional"], true);
                }
            }
        }
        assert!(accepted.next().await.unwrap().unwrap().is_record());
        assert!(early.next().await.unwrap().unwrap().is_record());
        assert!(matches!(stalled.next().await, Err("lagged")));
        assert!(admitted.subscribe(Some(stalled.cursor)).is_err());
        assert_eq!(admitted.report()["lag_resets"], 1);
        assert_eq!(admitted.report()["expired_cursors"], 1);
        assert_eq!(admitted.report()["retained_events"], 32);
        Ok(())
    }

    #[test]
    fn target_defaults_follow_the_reserve_and_overrides_take_precedence() {
        let fixed = Settings::parse(Limits::default(), 0, "{}").unwrap();
        assert_eq!(fixed.base.target, Duration::from_millis(250));
        let adaptive = Settings::parse(Limits::default(), GRANT, "{}").unwrap();
        assert_eq!(adaptive.base.target, Duration::from_secs(1));
        let custom = Settings::parse_with_target(
            Limits::default(),
            GRANT,
            r#"{"a":{"target_ms":0},"b":{"events":32}}"#,
            Some(5000),
        )
        .unwrap();
        assert!(custom.for_stream("a").target.is_zero());
        assert_eq!(custom.for_stream("b").target, Duration::from_secs(5));
        assert_eq!(custom.for_stream("other").target, Duration::from_secs(5));
        assert!(Settings::parse_with_target(Limits::default(), GRANT, "{}", Some(60001)).is_err());
    }

    #[tokio::test]
    async fn surplus_grants_return_even_with_unread_frames() {
        let settings = Settings::parse(
            Limits::default(),
            GRANT * 3,
            r#"{"a":{"events":16,"target_ms":1000}}"#,
        )
        .unwrap();
        let hub = Hub::with_profile(settings.for_stream("a"));
        let mut reader = hub.subscribe(None).unwrap();
        for _ in 0..80 {
            hub.interrupted();
        }
        assert_eq!(settings.report()["reserved_bytes"], 3 * GRANT);
        for _ in 0..60 {
            reader.next().await.unwrap().unwrap();
        }
        let later = Instant::now() + Duration::from_secs(3);
        hub.1.trim(&mut reader.ring.lock().unwrap(), later, 128);
        assert_eq!(settings.report()["reserved_bytes"], GRANT);
        assert_eq!(hub.report()["retained_events"], 20);
        for _ in 0..20 {
            reader.next().await.unwrap().unwrap();
        }
        hub.1.trim(&mut reader.ring.lock().unwrap(), later, 4);
        assert_eq!(settings.report()["reserved_bytes"], 0);
    }

    #[test]
    fn invalid_overrides_fail_and_zero_target_keeps_a_fixed_buffer() {
        for input in [
            r#"{"a":{"bytes":123}}"#,
            r#"{"a":{"events":0}}"#,
            r#"{"a":{"target_ms":60001}}"#,
            r#"{"a":{"limit":512}}"#,
        ] {
            assert!(Settings::parse(Limits::default(), GRANT, input).is_err());
        }
        assert!(Settings::parse(Limits::default(), GRANT - 1, "{}").is_err());
        let profiles = Settings::parse(
            Limits::default(),
            GRANT,
            r#"{"a":{"events":16,"target_ms":0}}"#,
        )
        .unwrap();
        let hub = Hub::with_profile(profiles.for_stream("a"));
        let _reader = hub.subscribe(None).unwrap();
        for _ in 0..20 {
            hub.interrupted();
        }
        assert_eq!(hub.report()["retained_events"], 16);
        assert_eq!(hub.report()["short_span"], false);
        assert_eq!(profiles.report()["reserved_bytes"], 0);
    }
}
