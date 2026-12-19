use super::*;
use crate::{
    engine::{Change, Engine, live::Reader as LiveReader},
    exchange::{adapters, bybit::captured_ticker},
    model::now_ms,
};
use serde_json::Value;
use std::{future::pending, time::Duration};
use tokio::{sync::oneshot, time::timeout};

#[tokio::test]
async fn one_ticker_isolates_lag_and_drops_only_after_the_last_reader() -> Result<()> {
    let schemas: Value = serde_json::from_str(include_str!("../../../web/schemas.json"))?;
    let example = &schemas["bybit"]["futures.open_interest"]["example"];
    let wire = example["symbol"].as_str().unwrap();
    let raw = example["original"].as_str().unwrap().as_bytes();
    let recorded = example["received_ms"].as_u64().unwrap();
    let decode = |at| captured_ticker(raw, wire, at, recorded);
    let expected: Value = serde_json::from_str(example["row"].as_str().unwrap())?;

    let tickers = Tickers::default();
    let (send, receive) = oneshot::channel();
    let (stopped, done) = oneshot::channel::<()>();
    let mut slow = tickers.join(Market::Futures, wire, |publisher| async move {
        assert!(send.send(publisher).is_ok());
        let _guard = stopped;
        pending().await
    });
    let sender = receive.await?;
    let duplicate = |_| -> std::future::Pending<Result<()>> { panic!("second producer started") };
    let mut fast = tickers.join(Market::Futures, wire, duplicate);
    for _ in 0..=CAPACITY {
        sender.publish(decode(Instant::now())?);
        let row = fast.next().await?.project(Feed::OpenInterest)?;
        assert_eq!(serde_json::to_value(row)?, expected);
    }
    assert!(
        slow.next()
            .await
            .is_err_and(|e| e.to_string().contains("fell behind"))
    );
    drop(slow);
    let stale = decode(Instant::now())?;
    let mut resumed = tickers.join(Market::Futures, wire, duplicate);
    sender.publish(stale);
    let received = Instant::now();
    sender.publish(decode(received)?);
    let fresh = resumed.next().await?;
    assert_eq!(fresh.received, received);
    let price = fresh.project(Feed::MarkPrice)?;
    price.validate(Feed::MarkPrice)?;
    assert_eq!(price.received_ms, recorded);
    assert_eq!(price.source_ms.unwrap(), expected["source_ms"]);
    drop(fast);
    drop(resumed);
    assert!(timeout(Duration::from_secs(1), done).await?.is_err());
    Ok(())
}

async fn next(reader: &mut LiveReader, feed: Feed) -> Result<Observation> {
    loop {
        let frame = reader
            .next()
            .await
            .map_err(anyhow::Error::msg)?
            .expect("writer closed");
        if frame.is_record() {
            let mut value: Value = serde_json::from_slice(&frame.bytes)?;
            let row: Observation = serde_json::from_value(value["data"].take())?;
            row.validate(feed)?;
            return Ok(row);
        }
    }
}

async fn check_exchange(exchange: &str) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let engine = Engine::load(directory.path().to_owned(), adapters()?).await?;
    let price = Subscription {
        exchange: exchange.into(),
        feed: Feed::MarkPrice,
        symbol: "BTCUSDT".into(),
        market: Market::Futures,
        retention_hours: 1,
        depth: None,
        update_ms: None,
        interval_minutes: 1,
    };
    let interest = Subscription {
        feed: Feed::OpenInterest,
        ..price.clone()
    };
    for subscription in [&price, &interest] {
        engine
            .change(Change::Subscribe(subscription.clone()))
            .await
            .unwrap();
    }
    let (_, mut prices) = engine.live(&price.id(), None).await.unwrap();
    let (_, mut interests) = engine.live(&interest.id(), None).await.unwrap();
    let mut a = next(&mut prices, price.feed).await?;
    let mut b = next(&mut interests, interest.feed).await?;
    // The two requests to start following live records can straddle an update.
    while a.received_ms != b.received_ms {
        if a.received_ms < b.received_ms {
            a = next(&mut prices, price.feed).await?;
        } else {
            b = next(&mut interests, interest.feed).await?;
        }
    }
    assert_eq!((a.source_ms, a.event_ms), (b.source_ms, b.event_ms));
    engine.change(Change::Pause(price.id())).await.unwrap();
    let paused = now_ms();
    while next(&mut interests, interest.feed).await?.received_ms <= paused {}
    let resume = now_ms();
    engine
        .change(Change::Subscribe(price.clone()))
        .await
        .unwrap();
    let (_, mut resumed) = engine.live(&price.id(), None).await.unwrap();
    assert!(next(&mut resumed, price.feed).await?.received_ms >= resume);
    let status = engine.status().await;
    assert!(
        status
            .iter()
            .all(|s| s["reconnects"] == 0 && s["state"] == "live"),
        "{exchange} ticker unexpectedly interrupted"
    );
    engine.shutdown().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "Follows real paired BTCUSDT tickers, pauses and resumes the first subscriber"]
async fn live_shared_tickers() -> Result<()> {
    let checks = ["bitget", "bybit", "gate", "mexc"].map(|name| async move {
        timeout(Duration::from_secs(100), check_exchange(name))
            .await
            .map_err(|_| anyhow::anyhow!("{name} ticker check timed out"))?
    });
    futures_util::future::try_join_all(checks).await?;
    Ok(())
}
