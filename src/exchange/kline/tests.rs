use super::*;
use crate::model::Record;
use serde_json::Value;

// Exercise native decoders against the public responses shown in Data schemas.
// JSON numbers are decoded from the original string, including trailing zeros.
#[test]
fn live_references_decode_to_the_documented_candles() -> Result<()> {
    let ui: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    for (venue, feeds) in ui.as_object().unwrap() {
        for (label, market) in [("spot", Market::Spot), ("futures", Market::Futures)] {
            let example = &feeds[format!("{label}.kline")]["example"];
            let expected: Value = serde_json::from_str(example["row"].as_str().unwrap())?;
            let wire = match (venue.as_str(), market) {
                ("htx", Market::Spot) => "btcusdt",
                ("htx", Market::Futures) => "BTC-USDT",
                ("hyperliquid", Market::Spot) => "@107",
                ("hyperliquid", Market::Futures) => "BTC",
                ("kucoin" | "okx", Market::Spot) | ("bingx", _) => "SOL-USDT",
                ("kucoin", Market::Futures) => "SOLUSDTM",
                ("okx", Market::Futures) => "SOL-USDT-SWAP",
                ("gate", _) | ("mexc", Market::Futures) => "SOL_USDT",
                _ => example["symbol"].as_str().unwrap(),
            };
            let s = Series {
                exchange: venue.clone(),
                market,
                wire: wire.to_owned(),
                interval: "1m".into(),
                step: 60_000,
            };
            let rows = s.decode(example["original"].as_str().unwrap().as_bytes(), true)?;
            let bar = rows
                .into_iter()
                .find(|c| expected["open_ms"] == c.open_ms)
                .context("Missing active candle")?;
            let received = example["received_ms"].as_u64().unwrap();
            assert!((bar.open_ms..bar.open_ms + s.step).contains(&received));
            let obs = s.observation(bar, received, false);
            obs.validate(Feed::Kline)?;
            assert_eq!(serde_json::to_value(&obs)?, expected, "{venue} {label}");
            assert!(
                Record::Observation(obs)
                    .validate_history(Feed::Kline)
                    .is_err()
            );
        }
    }
    Ok(())
}

#[test]
fn range_is_selected_by_open_time_and_pinned_to_closed_bars() -> Result<()> {
    let ui: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let now = ui["binance"]["spot.kline"]["example"]["received_ms"]
        .as_u64()
        .unwrap();
    let step = candle_ms("1m")?;
    let t = now / step * step;
    assert_eq!(aligned(t - 3 * step + 1..now, now, step), t - 2 * step..t);
    assert_eq!(
        aligned(t - 3 * step..t - step + 1, now, step),
        t - 3 * step..t
    );
    assert!(validate_range("htx", Market::Spot, "1d", t - DAY..t, now).is_err());
    assert!(validate_range("htx", Market::Spot, "1m", t - 2000 * step..t, now).is_err());
    validate_range("htx", Market::Spot, "1m", t - 1999 * step..t, now)?;
    assert!(
        validate_range(
            "hyperliquid",
            Market::Futures,
            "1m",
            t - 5000 * step..t,
            now
        )
        .is_err()
    );
    assert!(validate_range("gate", Market::Spot, "1m", t - 10_000 * step..t, now).is_err());
    Ok(())
}

#[test]
fn admission_rechecks_only_unfetched_bars_after_a_rollover() -> Result<()> {
    let examples: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let example = &examples["htx"]["spot.kline"]["example"];
    let step = candle_ms("1m")?;
    let now = example["received_ms"].as_u64().unwrap();
    let end = now / step * step;
    let s = Series {
        exchange: "htx".into(),
        market: Market::Spot,
        wire: example["symbol"].as_str().unwrap().to_lowercase(),
        interval: "1m".into(),
        step,
    };
    let oldest = end - 1999 * step;
    let page = oldest..end;
    s.check_history_page(&page, now)?;
    let error = s.check_history_page(&page, now + step).unwrap_err();
    assert!(error.is::<HistoryRange>());
    s.check_history_page(&(oldest + step..end), now + step)?;
    Ok(())
}

#[test]
fn restart_reconciles_only_missing_openings_and_rolls_the_coverage_index() -> Result<()> {
    use crate::{model::IdPolicy, storage::Store};
    let examples: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let example = &examples["binance"]["futures.kline"]["example"];
    let series = Series {
        exchange: "binance".into(),
        market: Market::Futures,
        wire: "SOLUSDT".into(),
        interval: "1m".into(),
        step: 60_000,
    };
    let candles = series.decode(example["original"].as_str().unwrap().as_bytes(), true)?;
    let at = example["received_ms"].as_u64().unwrap();
    let step = series.step;
    let active = at / step * step;
    let current: Observation = serde_json::from_str(example["row"].as_str().unwrap())?;
    let cfg = Subscription {
        exchange: series.exchange.clone(),
        market: series.market,
        symbol: series.wire.clone(),
        feed: Feed::Kline,
        kline_interval: Some(series.interval.clone()),
        interval_minutes: 1,
        retention_hours: 48,
        depth: None,
        update_ms: None,
    };
    let dir = tempfile::tempdir()?;
    let mut store = Store::open(dir.path(), &cfg, at, IdPolicy::Observation)?;
    // Omit a confirmed bar from the original public response. A newer
    // final must not suppress retry of this earlier opening.
    let hole = active - 3 * step;
    for bar in candles
        .iter()
        .filter(|bar| bar.open_ms < active && bar.open_ms != hole)
    {
        store.append_record(&Record::Observation(series.observation(
            bar.clone(),
            at,
            true,
        )))?;
    }
    store.append_record(&Record::Observation(current))?;
    store.shutdown()?;
    drop(store);
    let next = active + step;
    let store = Store::open(dir.path(), &cfg, next, IdPolicy::Observation)?;
    let index = store.snapshots()[0].candle_index.as_ref().unwrap();
    // The latest close already exists. Its grace period cannot hide an older hole.
    let before = index.coverage(active, None);
    assert_eq!((before.pending_intervals, before.overdue_intervals), (0, 1));
    let coverage = index.coverage(next, None);
    assert_eq!(coverage.missing_intervals, 2);
    assert_eq!(
        (coverage.pending_intervals, coverage.overdue_intervals),
        (1, 1)
    );
    assert_eq!(index.coverage(next + 29_999, None).pending_intervals, 1);
    assert_eq!(index.coverage(next + 30_000, None).overdue_intervals, 2);
    let (first, finalized) = index.tail(next);
    assert!(!finalized.contains(&active) && !finalized.contains(&hole));
    assert!(finalized.contains(&(active - step)));
    let mut live = Live {
        first_open: Some(first),
        finalized,
        ..Default::default()
    };
    assert_eq!(live.poll_start(next, step, cfg.retention_ms(), next), hole);
    // A failed admission or request must leave the retry eligible.
    assert!(live.expanded_at.is_none());
    assert_eq!(
        live.poll_start(next, step, cfg.retention_ms(), next + 1000),
        hole
    );
    live.poll_succeeded(hole, next, step, next + 1000);
    assert_eq!(
        live.poll_start(next, step, cfg.retention_ms(), next + 3000),
        next - 2 * step
    );
    drop(store);
    // The private index must also survive publication and disk reload.
    let mut store = Store::open(dir.path(), &cfg, next, IdPolicy::Observation)?;
    let snapshot = &store.snapshots()[0];
    let disk = snapshot.candle_index.as_ref().unwrap();
    assert_eq!(disk.coverage(next, None).missing_intervals, 2);
    let mut merged = Some(disk.clone());
    let final_bar = candles.into_iter().find(|bar| bar.open_ms == hole).unwrap();
    let closed = series.observation(final_bar, at, true);
    crate::model::candles::CandleIndex::observe(&mut merged, &closed)?;
    crate::model::candles::CandleIndex::observe(&mut merged, &closed)?;
    let merged = merged.unwrap();
    assert_eq!(merged.coverage(next, None).missing_intervals, 1);
    assert_eq!(merged.coverage(next, None).overdue_intervals, 0);

    // A withdrawn archive can remove one or all of the known closes.
    // Keep the original polling horizon while replacing the closed set.
    let mut running = Live::default();
    running.restore_tail(0, merged.tail(next));
    assert!(running.finalized.contains(&hole));
    running.restore_tail(1, disk.tail(next));
    assert!(!running.finalized.contains(&hole));
    assert!(running.finalized.contains(&(active - step)));
    assert_eq!(
        running.poll_start(next, step, cfg.retention_ms(), next),
        hole
    );
    running.restore_tail(2, (next, BTreeSet::new()));
    assert!(running.finalized.is_empty());
    assert_eq!(running.first_open, Some(first));
    assert_eq!(running.index_revision, Some(2));
    assert_eq!(
        running.poll_start(next, step, cfg.retention_ms(), next + step),
        first
    );
    store.clear(next)?;
    assert!(store.snapshots().is_empty() && store.active_candles().is_none());
    Ok(())
}

#[test]
fn retention_keeps_recovery_on_the_candle_grid() -> Result<()> {
    let examples: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let at = examples["binance"]["futures.kline"]["example"]["received_ms"]
        .as_u64()
        .unwrap();
    let hour = candle_ms("1h")?;
    for (interval, hours) in [("4h", 25), ("1d", 719)] {
        let step = candle_ms(interval)?;
        let active = at / step * step;
        let oldest = active - hours * hour / step * step;
        let mut live = Live {
            first_open: Some(oldest - step),
            finalized: (oldest..active).step_by(step as usize).collect(),
            ..Default::default()
        };
        assert_eq!(
            live.poll_start(active, step, hours * hour, at),
            active - 2 * step
        );
        assert!(live.expanded_at.is_none());
        live.finalized.remove(&oldest);
        assert_eq!(live.poll_start(active, step, hours * hour, at), oldest);
        assert_eq!(live.poll_start(active, step, hour, at), active - step);
    }
    Ok(())
}

#[test]
fn unflagged_close_waits_for_consistent_post_boundary_polls() -> Result<()> {
    let examples: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let example = &examples["binance"]["futures.kline"]["example"];
    let s = Series {
        exchange: "binance".into(),
        market: Market::Futures,
        wire: "SOLUSDT".into(),
        interval: "1m".into(),
        step: 60_000,
    };
    let bars = s.decode(example["original"].as_str().unwrap().as_bytes(), true)?;
    let bar = &bars[0];
    let end = bar.open_ms + s.step;
    let mut finality = Finality::default();
    assert!(!finality.confirmed(bar, end, end - 1));
    assert!(!finality.confirmed(bar, end, end + 1_000));
    assert!(!finality.confirmed(bar, end, end + 4_000));
    assert!(finality.confirmed(bar, end, end + 7_000));
    assert!(finality.confirmed(bar, end, end + 60_000));
    assert!(!finality.confirmed(bar, end, end + 7_000));
    assert!(!finality.confirmed(bar, end, end + 7_001));
    assert!(finality.confirmed(bar, end, end + 10_000));
    assert!(!finality.confirmed(bar, end, end + SETTLED_MS - 1));
    assert!(!finality.confirmed(bar, end, end + SETTLED_MS));
    assert!(finality.confirmed(bar, end, end + SETTLED_MS + RECHECK_MS));
    assert!(Finality::default().confirmed(bar, end, end + SETTLED_MS));
    // A first observation on the third poll is still provisional. The
    // subsequent request is scheduled at the settlement boundary.
    let third = end + SETTLE_MS + RECHECK_MS;
    let mut late = Finality::default();
    assert!(!late.confirmed(bar, end, third));
    let next = recheck_at(end, third, 2, true)?.unwrap();
    assert_eq!(next, end + SETTLED_MS);
    assert!(late.confirmed(bar, end, next));
    assert!(recheck_at(end, next, 3, false)?.is_none());
    Ok(())
}

#[test]
fn exchange_confirmation_overrides_age_only_after_rollover() -> Result<()> {
    let examples: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let example = &examples["okx"]["spot.kline"]["example"];
    let s = Series {
        exchange: "okx".into(),
        market: Market::Spot,
        wire: "SOL-USDT".into(),
        interval: "1m".into(),
        step: 60_000,
    };
    let bars = s.decode(example["original"].as_str().unwrap().as_bytes(), true)?;
    let current = bars
        .iter()
        .find(|bar| bar.confirmed == Some(false))
        .unwrap();
    let closed = bars.iter().find(|bar| bar.confirmed == Some(true)).unwrap();
    let mut finality = Finality::default();
    let end = current.open_ms + s.step;
    assert!(!finality.confirmed(current, end, end + SETTLED_MS));
    let mut requested = end;
    for attempt in 0..4 {
        assert!(!finality.confirmed(current, end, requested));
        requested = recheck_at(end, requested, attempt, true)?.unwrap();
    }
    assert_eq!(requested, end + SETTLED_MS + RECHECK_MS);
    assert!(
        recheck_at(end, requested, 4, true)
            .unwrap_err()
            .is::<Unsettled>()
    );
    // A genuinely absent slot is still reported as missing.
    assert_eq!(recheck_at(end, requested, 4, false)?, None);
    let end = closed.open_ms + s.step;
    assert!(!finality.confirmed(closed, end, end - 1));
    assert!(finality.confirmed(closed, end, end));
    Ok(())
}

#[test]
fn a_sparse_history_retry_cannot_hide_an_earlier_provisional_opening() -> Result<()> {
    let examples: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let example = &examples["okx"]["spot.kline"]["example"];
    let s = Series {
        exchange: "okx".into(),
        market: Market::Spot,
        wire: "SOL-USDT".into(),
        interval: "1m".into(),
        step: 60_000,
    };
    let bars = s.decode(example["original"].as_str().unwrap().as_bytes(), true)?;
    let pending = bars.iter().find(|b| b.confirmed == Some(false)).unwrap();
    let end = pending.open_ms + 2 * s.step;
    let requested = end + SETTLED_MS;
    let mut page = PageFinality::default();
    for bar in &bars {
        assert_eq!(
            page.accept(bar, s.step, end, requested, &[]),
            bar.confirmed == Some(true)
        );
    }
    // The final slot is absent. Only the preceding explicit pending opening
    // needs rechecking. Empty responses cannot turn it into a missing slot.
    for attempt in 0..4 {
        let (range, _) = page.retry(s.step, end, requested, attempt)?.unwrap();
        assert_eq!(range, pending.open_ms..pending.open_ms + s.step);
    }
    assert!(
        page.retry(s.step, end, requested, 4)
            .unwrap_err()
            .is::<Unsettled>()
    );
    Ok(())
}

#[test]
fn a_confirmed_tail_does_not_override_an_earlier_pending_close() -> Result<()> {
    let examples: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let example = &examples["binance"]["futures.kline"]["example"];
    let s = Series {
        exchange: "binance".into(),
        market: Market::Futures,
        wire: "SOLUSDT".into(),
        interval: "1m".into(),
        step: 60_000,
    };
    let bars = s.decode(example["original"].as_str().unwrap().as_bytes(), true)?;
    let (earlier, missing, later) = (&bars[0], &bars[1], &bars[2]);
    let end = later.open_ms + s.step;
    let mut page = PageFinality::default();
    // Observe the earlier close at rollover and confirm the newer one first.
    let first = earlier.open_ms + s.step;
    assert!(!page.accept(earlier, s.step, end, first, &[]));
    assert_eq!(
        page.retry(s.step, end, first, 0)?.unwrap().0,
        earlier.open_ms..end
    );
    let at = end + SETTLED_MS;
    assert!(page.accept(later, s.step, end, at, &[]));
    let (range, retry) = page.retry(s.step, end, at, 1)?.unwrap();
    assert_eq!(range, earlier.open_ms..earlier.open_ms + s.step);
    let prior = [s.observation(later.clone(), at, true)];
    assert!(page.accept(earlier, s.step, end, retry, &prior));
    assert!(!page.accept(later, s.step, end, retry, &prior));
    assert!(page.retry(s.step, end, retry, 2)?.is_none());

    // Two unresolved openings bound a previously unseen middle slot. A
    // successful recheck supplies all three captured bars, including the gap.
    let mut page = PageFinality::default();
    for bar in [earlier, later] {
        assert!(!page.accept(bar, s.step, end, first, &[]));
    }
    assert_eq!(
        page.retry(s.step, end, first, 0)?.unwrap().0,
        earlier.open_ms..end
    );
    for bar in [earlier, missing, later] {
        assert!(page.accept(bar, s.step, end, at, &[]));
    }
    assert!(page.retry(s.step, end, at, 1)?.is_none());
    Ok(())
}
