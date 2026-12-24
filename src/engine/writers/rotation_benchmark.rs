//! Compare identical simultaneous rotations with the written reserve
//! protected and with idle slots available to active row barriers.
use super::*;
use crate::{
    exchange::recorded_trades,
    metrics::barrier::Timing,
    model::{Feed, IdPolicy, Market, Subscription},
    storage::Store,
};
use tokio::sync::{Barrier, oneshot};

#[tokio::test]
#[ignore = "Local disk benchmark. Uses 32 temporary stores and captured Binance USD-M trades"]
async fn compare_simultaneous_rotations() -> Result<()> {
    let cfg = Subscription {
        exchange: "binance".into(),
        market: Market::Futures,
        symbol: "SOLUSDT".into(),
        feed: Feed::Trades,
        kline_interval: None,
        interval_minutes: 1,
        retention_hours: 1,
        depth: None,
        update_ms: None,
    };
    let rows = recorded_trades();
    let at = rows[0].received_ms;
    let end = (at / cfg.interval_ms() + 1) * cfg.interval_ms();
    let count = rows.partition_point(|row| row.received_ms < end);
    let writers = Writers::new(2)?;
    let mut expected_digest = None;
    for borrowing in [false, true, true, false, false, true, true, false] {
        let _guard = (!borrowing).then(|| writers.disk.written_lease().unwrap());
        let start = Arc::new(Barrier::new(MAX_STREAMS + 1));
        let mut pending = Vec::new();
        let mut directories = Vec::new();
        for _ in 0..MAX_STREAMS {
            let dir = tempfile::tempdir()?;
            let mut store = Store::open(dir.path(), &cfg, at, IdPolicy::Sequential)?;
            directories.push(dir);
            for (index, row) in rows[..count].iter().enumerate() {
                ensure!(store.append(row)?);
                if index == 0 {
                    store.shutdown()?; // The first journal sync persists file names.
                }
            }
            let start = start.clone();
            let disk = writers.disk.clone();
            let (done, result) = oneshot::channel();
            pending.push(result);
            writers.spawn(cfg.id(), async move {
                let timing = Timing::default();
                start.wait().await;
                let snapshot = disk
                    .barrier(
                        Priority::Recording,
                        Some(Trigger::Timer),
                        &timing,
                        move || {
                            store.tick(end)?;
                            ensure!(store.snapshots().len() == 1);
                            Ok(store.snapshots()[0].clone())
                        },
                    )
                    .await;
                let _ = done.send((snapshot, timing));
            })?;
        }
        start.wait().await;
        let mut total = 0.0f64;
        let mut permit = 0.0f64;
        let mut borrowed = 0;
        for result in pending {
            let (snapshot, timing) = result.await?;
            let snapshot = snapshot?;
            assert_eq!(snapshot.rows, count as u64);
            let digest = snapshot.sha256.as_ref().context("Missing archive digest")?;
            assert_eq!(
                expected_digest.get_or_insert_with(|| digest.clone()),
                digest
            );
            let timing = serde_json::to_value(timing.rotations())?;
            let latest = &timing["latest"];
            total = total.max(latest["total_ms"].as_f64().unwrap());
            permit = permit.max(latest["permit_ms"].as_f64().unwrap());
            borrowed += timing["borrowed"].as_u64().unwrap();
        }
        if !borrowing {
            assert_eq!(borrowed, 0);
        }
        println!(
            "borrow={borrowing} streams={MAX_STREAMS} rows_per_stream={count} borrowed={borrowed} max_permit_ms={permit:.3} max_total_ms={total:.3}"
        );
    }
    Ok(())
}
