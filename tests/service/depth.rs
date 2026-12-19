//! Black-box replay checks. Each venue uses a private recorder and live public data.
use super::{Service, observation_payload};
use anyhow::{Context, Result, ensure};
use flate2::read::GzDecoder;
use futures_util::future::try_join_all;
use reqwest::StatusCode;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader},
    time::Duration,
};
use tokio::time::{Instant, sleep};

#[tokio::test]
async fn unsupported_depth_settings_fail_before_market_discovery() -> Result<()> {
    // The reserve blocks valid requests before they could reach a public endpoint.
    let mut service = Service::start_with_limits("", 0, u64::MAX).await?;
    for (feed, option, value) in [
        ("order_book", "depth", 0),
        ("order_book_l2", "depth", 65535),
        ("order_book_l2", "update_ms", 13),
        ("book_ticker", "depth", 5),
        ("trades", "depth", 5),
    ] {
        let response = service
            .post("subscriptions")
            .json(&json!({
                "exchange": "binance", "symbol": "BTCUSDT", "market": "spot",
                "feed": feed, (option): value, "interval_minutes": 1, "retention_hours": 1
            }))
            .send()
            .await?;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "{feed} {option}"
        );
    }
    service.stop().await
}

// An independent consumer orders decimal keys without rounding prices.
fn decimal(value: &Value) -> (usize, String) {
    let text = value.as_str().unwrap();
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let whole = whole.trim_start_matches('0');
    (
        whole.len(),
        format!("{whole}.{}", fraction.trim_end_matches('0')),
    )
}

#[derive(Default)]
struct Replay {
    sides: [BTreeMap<(usize, String), Value>; 2],
    deltas: usize,
}

impl Replay {
    fn apply(&mut self, row: &Value, depth: usize) -> Result<()> {
        let snapshot = row["kind"] == "snapshot";
        if snapshot {
            ensure!(
                matches!(
                    row["reason"].as_str(),
                    Some("sync" | "window" | "checkpoint" | "resync" | "reset")
                ),
                "Missing checkpoint reason"
            );
        } else {
            ensure!(row["gap"] != true, "Delta after a missing update");
            self.deltas += 1;
        }
        for (side, levels, price, size) in [
            (0, "bids", "best_bid", "best_bid_qty"),
            (1, "asks", "best_ask", "best_ask_qty"),
        ] {
            let book = &mut self.sides[side];
            if snapshot {
                book.clear();
            }
            for level in row[levels].as_array().context("Missing levels")? {
                let key = decimal(&level[0]);
                let quantity = &level[1];
                if decimal(quantity).1 == "." {
                    ensure!(
                        !snapshot && book.remove(&key).is_some(),
                        "Unexpected {levels} deletion"
                    );
                } else {
                    let previous = book.insert(key, quantity.clone());
                    ensure!(!snapshot || previous.is_none(), "Duplicate {levels} price");
                }
            }
            ensure!(book.len() <= depth, "Exceeded depth {depth}");
            let (best, quantity) = if side == 0 {
                book.last_key_value()
            } else {
                book.first_key_value()
            }
            .context("Book side is empty")?;
            ensure!(*best == decimal(&row[price]), "Replayed {price} differs");
            ensure!(
                decimal(quantity) == decimal(&row[size]),
                "Replayed {size} differs"
            );
        }
        Ok(())
    }
}

async fn verify_stream(service: &Service, stream: &Value) -> Result<()> {
    let id = stream["id"].as_str().unwrap();
    let base = format!("subscriptions/{id}");
    let response = service
        .client
        .get(format!("{}/api/v1/{base}/live?limit=2", service.address))
        .bearer_auth(service.token())
        .timeout(Duration::from_secs(75))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let events = response
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(events[0]["type"], "ready");
    assert_eq!(events[0]["schema_version"], 2);
    let mut live = events
        .iter()
        .filter(|e| e["type"] == "record")
        .map(|e| &e["data"])
        .collect::<Vec<_>>();
    ensure!(live.len() == 2, "Not enough live records");
    if stream["feed"] == "order_book_l2" {
        ensure!(
            live[0]["kind"] == "snapshot",
            "New live reader needs an L2 checkpoint"
        );
    }
    let until = live.last().unwrap()["received_ms"].as_u64().unwrap();
    let path = format!("{base}/snapshots");
    let deadline = Instant::now() + Duration::from_secs(150);
    let manifest = loop {
        let manifest = service.get(&path).await?;
        let windows = manifest["snapshots"].as_array().unwrap();
        if windows.len() >= 2 && windows.last().unwrap()["end_ms"].as_u64().unwrap() > until {
            break manifest;
        }
        ensure!(Instant::now() < deadline, "Two windows did not seal");
        sleep(Duration::from_secs(1)).await;
    };
    let depth = stream["depth"].as_u64().unwrap_or(5) as usize;
    let mut deltas = 0;
    let mut max_levels = 0;
    for window in manifest["snapshots"].as_array().unwrap() {
        let start = window["start_ms"].as_u64().unwrap();
        let bytes = service
            .client
            .get(format!("{}/api/v1/{path}/{start}", service.address))
            .bearer_auth(service.token())
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;
        assert_eq!(window["sha256"], format!("{:x}", Sha256::digest(&bytes)));
        let mut replay = Replay::default();
        let mut count = 0;
        for line in BufReader::new(GzDecoder::new(&bytes[..])).lines() {
            let row: Value = serde_json::from_str(&line?)?;
            assert_eq!(row["feed"], stream["feed"]);
            assert!((start..start + 60_000).contains(&row["received_ms"].as_u64().unwrap()));
            observation_payload(&row, stream);
            if live.first() == Some(&&row) {
                live.remove(0);
            }
            if stream["feed"] == "order_book_l2" {
                if row["kind"] == "snapshot" {
                    assert_eq!(row["book_mode"], stream["book_mode"]);
                } else {
                    assert!(row.get("book_mode").is_none());
                }
                if count == 0 {
                    ensure!(
                        row["kind"] == "snapshot",
                        "Window {start} starts with a delta"
                    );
                }
                replay
                    .apply(&row, depth)
                    .with_context(|| format!("Window {start}, row {count}"))?;
            }
            if stream["feed"] == "order_book" || row["kind"] == "snapshot" {
                max_levels = max_levels.max(
                    row["bids"]
                        .as_array()
                        .unwrap()
                        .len()
                        .min(row["asks"].as_array().unwrap().len()),
                );
            }
            count += 1;
        }
        assert_eq!(window["rows"], count);
        deltas += replay.deltas;
    }
    let status = service.get("status").await?;
    let storage = &status["subscriptions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == id)
        .unwrap()["storage"];
    assert!(storage["peak_seal_ms"].is_number());
    let lag = storage["last_publication_lag_ms"].as_u64().unwrap();
    assert!(storage["peak_publication_lag_ms"].as_u64().unwrap() >= lag);
    ensure!(live.is_empty(), "Missing live rows in sealed archives");
    if stream["feed"] == "order_book_l2" {
        ensure!(deltas > 0, "No L2 deltas recorded");
    }
    if stream["feed"] != "book_ticker" {
        // KuCoin's futures depth-50 channel can have fewer than 50 active
        // levels. Check it still exceeds the five-level default.
        let expected = if stream["exchange"] == "kucoin" && stream["market"] == "futures" {
            depth.min(6)
        } else {
            depth
        };
        ensure!(
            (expected..=depth).contains(&max_levels),
            "Requested {depth} levels but got at most {max_levels}"
        );
    }
    Ok(())
}

async fn check_venue(exchange: &str) -> Result<()> {
    let mut service = Service::configured(
        "",
        0,
        0,
        &[
            ("TICKACHE_COMPACT_SNAPSHOTS", "1"),
            ("TICKACHE_JOURNAL_CODEC", "lz4"),
        ],
    )
    .await?;
    let catalog = service.get("exchanges").await?;
    let mut requests = Vec::new();
    for market in ["spot", "futures"] {
        let symbol = match (exchange, market) {
            ("hyperliquid", "spot") => "HYPEUSDC",
            ("hyperliquid", _) => "BTCUSD",
            ("htx", "spot") => "TRXUSDT",
            _ => "BTCUSDT",
        };
        for feed in ["order_book", "order_book_l2", "book_ticker"] {
            assert!(
                catalog["market_feeds"][exchange][market]
                    .as_array()
                    .unwrap()
                    .contains(&json!(feed))
            );
            let settings = &catalog["books"][exchange][market][feed];
            let mut config = json!({
                "exchange": exchange, "market": market, "symbol": symbol, "feed": feed,
                "interval_minutes": 1, "retention_hours": 1
            });
            if feed != "book_ticker" {
                config["depth"] = json!(
                    settings["depths"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(Value::as_u64)
                        .max()
                        .unwrap()
                );
            }
            if let Some(speed) = settings["update_ms"].as_array().unwrap().first() {
                config["update_ms"] = speed.clone();
            }
            let request = service
                .post("subscriptions")
                .json(&config)
                .timeout(Duration::from_secs(75));
            requests.push(async move {
                let response = request.send().await?;
                ensure!(
                    response.status() == StatusCode::NO_CONTENT,
                    "{config}: {}",
                    response.text().await?
                );
                Ok::<_, anyhow::Error>(config)
            });
        }
    }
    let configs = try_join_all(requests).await?;
    let status = service.get("subscriptions").await?;
    let streams = status["subscriptions"].as_array().unwrap();
    assert_eq!(streams.len(), configs.len());
    for config in &configs {
        assert!(
            streams
                .iter()
                .any(|s| config.as_object().unwrap().iter().all(|(k, v)| s[k] == *v)),
            "Missing {config}"
        );
    }
    let checks = streams.iter().map(|s| async {
        verify_stream(&service, s)
            .await
            .with_context(|| s["id"].to_string())
    });
    try_join_all(checks).await?;
    service.stop().await
}

macro_rules! depth_test {
    ($name:ident, $venue:literal) => {
        #[tokio::test]
        #[ignore = "Uses public order books and waits for two UTC minute boundaries"]
        async fn $name() -> Result<()> {
            check_venue($venue).await
        }
    };
}

depth_test!(live_depth_binance, "binance");
depth_test!(live_depth_bingx, "bingx");
depth_test!(live_depth_bitget, "bitget");
depth_test!(live_depth_bybit, "bybit");
depth_test!(live_depth_gate, "gate");
depth_test!(live_depth_htx, "htx");
depth_test!(live_depth_hyperliquid, "hyperliquid");
depth_test!(live_depth_kucoin, "kucoin");
depth_test!(live_depth_mexc, "mexc");
depth_test!(live_depth_okx, "okx");

#[tokio::test]
#[ignore = "Restarts a private SOLUSDT recorder and verifies a real L2 resynchronization"]
async fn live_depth_restart() -> Result<()> {
    let mut service = Service::configured(
        "",
        0,
        0,
        &[
            ("TICKACHE_COMPACT_SNAPSHOTS", "1"),
            ("TICKACHE_JOURNAL_CODEC", "lz4"),
        ],
    )
    .await?;
    service
        .post("subscriptions")
        .json(&json!({
            "exchange":"binance","market":"futures","symbol":"SOLUSDT",
            "feed":"order_book_l2","depth":20,"update_ms":250,
            "interval_minutes":1,"retention_hours":1
        }))
        .send()
        .await?
        .error_for_status()?;
    let id = "binance-futures-SOLUSDT-order_book_l2-d20-u250";
    let subscribe = |s: &Service| {
        s.client
            .get(format!(
                "{}/api/v1/subscriptions/{id}/live?limit=3",
                s.address
            ))
            .bearer_auth(s.token())
            .timeout(Duration::from_secs(75))
    };
    for restart in [false, true] {
        if restart {
            service.restart().await?;
        }
        let text = subscribe(&service)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        let mut replay = Replay::default();
        let mut count = 0;
        for line in text.lines() {
            let event: Value = serde_json::from_str(line)?;
            if event["type"] != "record" {
                continue;
            }
            let row = &event["data"];
            if count == 0 {
                ensure!(row["kind"] == "snapshot", "Reader started with an L2 delta");
                if restart && row["reason"] == "resync" {
                    ensure!(row["gap"] == true, "Missing interruption marker");
                }
            }
            replay.apply(row, 20)?;
            count += 1;
        }
        ensure!(count == 3 && replay.deltas > 0, "No L2 changes");
        let status = service.get("subscriptions").await?;
        let stream = &status["subscriptions"][0];
        assert_eq!(stream["id"], id);
        assert_eq!(stream["book_sync"]["sync_state"], "synced");
        if restart {
            ensure!(
                stream["book_sync"]["resync_count"].as_u64().unwrap() > 0,
                "Recorder did not replace the old book"
            );
        }
    }
    service.stop().await
}
