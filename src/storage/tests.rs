use super::*;
use crate::{
    exchange::recorded_trades,
    model::{Feed, Market},
};
use flate2::read::GzDecoder;
use tempfile::tempdir;

fn config() -> Subscription {
    Subscription {
        exchange: "binance".into(),
        market: Market::Futures,
        symbol: "SOLUSDT".into(),
        feed: Feed::Trades,
        interval_minutes: 1,
        retention_hours: 48,
    }
}

// Only the storage clock advances in these tests. The trade and local receipt
// timestamps stay exactly as recorded in the two public Binance responses.
fn start(row: &Trade, cfg: &Subscription) -> u64 {
    row.received_ms / cfg.interval_ms() * cfg.interval_ms()
}

fn read(dir: &Path, stats: &Snapshot) -> Result<Vec<Trade>> {
    let file = File::open(snapshot_path(dir, stats.start_ms))?;
    assert_eq!(file.metadata()?.len(), stats.bytes);
    let mut data = String::new();
    GzDecoder::new(file).read_to_string(&mut data)?;
    assert!(data.ends_with('\n'));
    assert_eq!(data.lines().count() as u64, stats.rows);
    Ok(data
        .lines()
        .map(serde_json::from_str)
        .collect::<serde_json::Result<_>>()?)
}

#[test]
fn utc_rotation_on_append_and_while_idle() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let split = rows.partition_point(|r| r.received_ms == rows[0].received_ms);
    let first_start = start(&rows[0], &cfg);
    let second_start = start(&rows[split], &cfg);
    assert!(first_start < second_start);
    let mut store = Store::open(dir, &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
    for row in &rows[..split] {
        assert!(store.append(row)?);
    }
    store.tick(first_start + cfg.interval_ms() - 1)?;
    assert!(store.snapshots().is_empty());
    assert!(!snapshot_path(dir, first_start).exists());
    assert!(store.current_bytes() > 0);
    assert!(store.append(&rows[split])?);
    assert_eq!(store.current_rows(), 1);
    let first = &store.snapshots()[0];
    assert_eq!(
        (first.start_ms, first.end_ms),
        (first_start, first_start + cfg.interval_ms())
    );
    assert_eq!(
        first.partial,
        rows[0].received_ms > first_start || first.gaps > 0
    );
    assert_eq!(
        serde_json::to_value(read(dir, first)?)?,
        serde_json::to_value(&rows[..split])?
    );
    assert!(!dir.join(first_start.to_string()).join(JOURNAL).exists());
    for row in &rows[split + 1..] {
        assert!(store.append(row)?);
    }
    store.tick(second_start + cfg.interval_ms())?;
    store.tick(second_start + cfg.interval_ms() * 2)?;
    assert_eq!(store.current_rows(), 0);
    assert_eq!(store.snapshots().len(), 2);
    let second = &store.snapshots()[1];
    assert_eq!(second.start_ms, second_start);
    assert_eq!(second.partial, second.gaps > 0);
    assert_eq!(
        serde_json::to_value(read(dir, second)?)?,
        serde_json::to_value(&rows[split..])?
    );
    Ok(())
}

#[test]
fn quarter_hour_window_is_hidden_until_boundary() -> Result<()> {
    let root = tempdir()?;
    let cfg = Subscription {
        interval_minutes: 15,
        ..config()
    };
    let row = &recorded_trades()[0];
    let boundary = start(row, &cfg) + cfg.interval_ms();
    let mut store = Store::open(root.path(), &cfg, start(row, &cfg), IdPolicy::Sequential)?;
    assert!(store.append(row)?);
    store.mark_partial();
    store.tick(boundary - 1)?;
    assert!(store.snapshots().is_empty());
    store.tick(boundary)?;
    let snapshot = &store.snapshots()[0];
    assert!(snapshot.partial);
    assert_eq!(snapshot.end_ms, boundary);
    assert_eq!(snapshot.end_ms - snapshot.start_ms, 900_000);
    assert!(snapshot.start_ms.is_multiple_of(900_000));
    assert_eq!(snapshot.first_id, row.id);
    Ok(())
}

#[test]
fn duplicates_gaps_and_late_rows_do_not_mutate_closed_windows() -> Result<()> {
    let root = tempdir()?;
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[1];
    let mut store = Store::open(root.path(), &cfg, start(first, &cfg), IdPolicy::Sequential)?;
    assert!(store.append(first)?);
    assert!(!store.append(first)?);
    assert!(!store.append(&rows[0])?);
    store.tick(start(first, &cfg) + cfg.interval_ms())?;
    assert!(!store.append(&rows[2])?);
    assert_eq!(store.last_id(), first.id.number());
    let last = rows.last().unwrap();
    assert!(store.append(&rows[rows.len() - 3])?);
    assert!(store.append(last)?);
    let skipped = last.id.number().unwrap() - first.id.number().unwrap() - 2;
    assert!(skipped > 0);
    assert_eq!(store.current_gaps(), skipped);
    store.tick(start(last, &cfg) + cfg.interval_ms())?;
    assert_eq!(store.snapshots()[0].rows, 1);
    assert!(!store.snapshots()[0].partial);
    assert_eq!(store.snapshots()[1].gaps, skipped);
    assert!(store.snapshots()[1].partial);
    Ok(())
}

#[test]
fn restart_repairs_torn_tail_and_recovers_watermark() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[0];
    let next = &rows[1];
    let end = start(first, &cfg) + cfg.interval_ms();
    let journal = dir.join(CURRENT).join(JOURNAL);
    let mut store = Store::open(dir, &cfg, start(first, &cfg), IdPolicy::Sequential)?;
    store.append(first)?;
    store.shutdown()?;
    drop(store);
    let valid = fs::metadata(&journal)?.len();
    let line = serde_json::to_vec(next)?;
    OpenOptions::new()
        .append(true)
        .open(&journal)?
        .write_all(&line[..line.len() / 2])?;
    File::create(dir.join(CURRENT).join(ARCHIVE))?;
    let mut store = Store::open(dir, &cfg, next.received_ms, IdPolicy::Sequential)?;
    assert_eq!(fs::metadata(&journal)?.len(), valid);
    assert_eq!(store.last_id(), first.id.number());
    assert!(!store.append(first)?);
    assert!(store.append(next)?);
    store.shutdown()?;
    drop(store);
    let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    assert!(store.snapshots()[0].partial);
    assert_eq!(
        serde_json::to_value(read(dir, &store.snapshots()[0])?)?,
        serde_json::to_value(&rows[..2])?
    );
    drop(store);
    let mut store = Store::open(dir, &cfg, end + 1, IdPolicy::Sequential)?;
    assert_eq!(store.last_id(), next.id.number());
    assert!(!store.append(next)?);
    Ok(())
}

#[test]
fn recovery_preserves_a_malformed_complete_journal() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    fs::create_dir(dir.join(CURRENT))?;
    let journal = dir.join(CURRENT).join(JOURNAL);
    let row = &recorded_trades()[0];
    let mut line = serde_json::to_vec(row)?;
    line.pop();
    line.push(b'\n');
    fs::write(&journal, &line)?;
    assert!(Store::open(dir, &config(), row.received_ms, IdPolicy::Sequential).is_err());
    assert_eq!(fs::read(&journal)?, line);
    Ok(())
}

#[test]
fn retention_keeps_overlapping_period() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let first = &rows[0];
    let last = rows.last().unwrap();
    let mut store = Store::open(dir, &cfg, first.received_ms, IdPolicy::Sequential)?;
    store.append(first)?;
    store.append(last)?;
    let expiry = cfg.retention_ms() + start(first, &cfg) + cfg.interval_ms();
    store.tick(expiry - 1)?;
    assert_eq!(store.snapshots().len(), 2);
    store.tick(expiry)?;
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.snapshots()[0].first_id, last.id);
    assert!(!snapshot_path(dir, start(first, &cfg)).exists());
    Ok(())
}

#[test]
fn clear_removes_active_and_archived_data() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let rows = recorded_trades();
    let last = rows.last().unwrap();
    let mut store = Store::open(dir, &cfg, rows[0].received_ms, IdPolicy::Sequential)?;
    store.append(&rows[0])?;
    store.append(last)?;
    assert_eq!(store.snapshots().len(), 1);
    assert_eq!(store.current_rows(), 1);
    store.clear(last.received_ms)?;
    assert_eq!(store.current_rows(), 0);
    assert!(store.snapshots().is_empty());
    assert_eq!(store.last_id(), None);
    assert!(fs::read_dir(dir)?.next().is_none());
    assert!(store.append(&rows[rows.len() - 2])?);
    store.tick(start(last, &cfg) + cfg.interval_ms())?;
    assert_eq!(store.snapshots()[0].rows, 1);
    Ok(())
}

#[test]
fn restart_finishes_publication_and_retirement_cleanup() -> Result<()> {
    let root = tempdir()?;
    let dir = root.path();
    let cfg = config();
    let row = &recorded_trades()[0];
    let begin = start(row, &cfg);
    let end = begin + cfg.interval_ms();
    let mut store = Store::open(dir, &cfg, begin, IdPolicy::Sequential)?;
    store.append(row)?;
    store.shutdown()?;
    let journal = fs::read(dir.join(CURRENT).join(JOURNAL))?;
    store.tick(end)?;
    drop(store);
    // A process can exit after either atomic rename, before file reclamation.
    let leftover = dir.join(begin.to_string()).join(JOURNAL);
    fs::write(&leftover, journal)?;
    fs::create_dir(dir.join(RETIRED))?;
    fs::copy(snapshot_path(dir, begin), dir.join(RETIRED).join(ARCHIVE))?;
    let store = Store::open(dir, &cfg, end, IdPolicy::Sequential)?;
    assert!(!leftover.exists());
    assert!(!dir.join(RETIRED).exists());
    assert_eq!(read(dir, &store.snapshots()[0])?[0].id, row.id);
    drop(store);
    File::create(snapshot_path(dir, begin))?;
    assert!(Store::open(dir, &cfg, end, IdPolicy::Sequential).is_err());
    Ok(())
}

#[test]
fn native_ids_round_trip_and_replays_are_deduplicated_after_recovery() -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Capture {
        stream: String,
        start_ms: u64,
        trades: Vec<Trade>,
    }
    let captures: Vec<Capture> =
        serde_json::from_str(include_str!("../../tests/data/venue-trades.json"))?;
    let adapters = crate::exchange::adapters()?;
    for capture in captures {
        let root = tempdir()?;
        let dir = root.path();
        let stream = &capture.stream;
        let cfg = Subscription {
            exchange: stream.split('-').next().unwrap().into(),
            symbol: if stream.starts_with("hyperliquid-") {
                "BTCUSD"
            } else {
                "BTCUSDT"
            }
            .into(),
            feed: if stream.ends_with("-agg_trades") {
                Feed::AggTrades
            } else {
                Feed::Trades
            },
            ..config()
        };
        assert_eq!(cfg.id(), *stream);
        let policy = adapters[&cfg.exchange].id_policy();
        let rows = capture.trades;
        match cfg.exchange.as_str() {
            "hyperliquid" => assert!(rows.windows(2).any(|w| w[0].id.number() > w[1].id.number())),
            "bybit" => assert!(matches!(rows[0].id, TradeId::Text(_))),
            "okx" => {
                assert_eq!(rows[0].quantity_unit.as_deref(), Some("contracts"));
                assert!(rows.iter().any(|r| r.trade_count.is_some_and(|n| n > 1)));
            }
            _ => panic!("unexpected capture"),
        }
        let mut store = Store::open(dir, &cfg, capture.start_ms, policy)?;
        for row in &rows[..3] {
            assert!(store.append(row)?);
        }
        assert_eq!(store.current_gaps(), 0);
        store.shutdown()?;
        drop(store);

        let mut store = Store::open(dir, &cfg, rows[2].received_ms, policy)?;
        assert_eq!(store.last_id(), None);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(store.append(row)?, i >= 3);
        }
        store.tick(capture.start_ms + cfg.interval_ms())?;
        drop(store);

        let store = Store::open(dir, &cfg, capture.start_ms + cfg.interval_ms(), policy)?;
        let snapshot = &store.snapshots()[0];
        assert_eq!(snapshot.first_id, rows[0].id);
        assert_eq!(snapshot.last_id, rows.last().unwrap().id);
        assert_eq!(snapshot.gaps, 0);
        assert_eq!(
            serde_json::to_value(read(dir, snapshot)?)?,
            serde_json::to_value(&rows)?
        );
    }
    Ok(())
}

#[test]
fn market_journals_reopen_and_seal_without_inventing_trade_ids() -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Capture {
        config: Subscription,
        records: Vec<serde_json::Value>,
    }
    let captures: Vec<Capture> =
        serde_json::from_str(include_str!("../../tests/data/market-records.json"))?;
    let adapters = crate::exchange::adapters()?;
    for Capture { config, records } in captures {
        let adapter = adapters[&config.exchange].as_ref();
        assert!(adapter.supports(config.market, config.feed));
        let policy = config.feed.policy(adapter);
        assert!(policy == IdPolicy::Observation);
        let root = tempdir()?;
        let dir = root.path();
        let now = records[0]["received_ms"].as_u64().unwrap();
        let end = (now / config.interval_ms() + 1) * config.interval_ms();
        let mut store = Store::open(dir, &config, now, policy)?;
        for original in &records {
            let row = serde_json::from_value::<Record>(original.clone())?;
            let Record::Observation(ref sample) = row else {
                panic!("Expected an observation")
            };
            sample.validate(config.feed)?;
            assert!(sample.validate(Feed::Trades).is_err());
            assert!(store.append_record(&row)?);
        }
        assert_eq!(store.current_gaps(), 0);
        store.shutdown()?;
        drop(store);
        let mut store = Store::open(dir, &config, end - 1, policy)?;
        assert_eq!(store.current_rows(), records.len() as u64);
        assert_eq!(store.last_id(), None);
        store.tick(end)?;
        drop(store);
        let store = Store::open(dir, &config, end, policy)?;
        let meta = &store.snapshots()[0];
        assert_eq!((meta.gaps, meta.recovered), (0, 0));
        assert_eq!(serde_json::to_value(&meta.first_id)?, records[0]["id"]);
        let archive = GzDecoder::new(File::open(archive_path(dir, meta))?);
        let mut lines = BufReader::new(archive).lines();
        for original in records {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&lines.next().unwrap()?)?,
                original
            );
        }
        assert!(lines.next().is_none());
    }
    Ok(())
}
