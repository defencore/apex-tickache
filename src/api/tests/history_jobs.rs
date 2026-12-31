use super::*;
use crate::model::Record;
use flate2::read::MultiGzDecoder;

use std::io::Read;

const JOBS: &str = "/history/jobs";
const MIDNIGHT: u64 = 1_746_403_200_000; // 2025-05-05 UTC

#[tokio::test]
#[ignore = "Requests two years of actual Binance USD-M daily candles"]
async fn live_history_series_two_years_via_reader_after_restart() {
    let q = json!({"exchange":"binance","market":"futures","symbol":"sol/usdt",
        "feed":"kline","kline_interval":"1d","source":"samples",
        "from_ms":1_704_067_200_000u64,"to_ms":1_767_225_600_000u64});
    let count = verify_saved_series(q, Feed::Kline, 2, 24).await;
    assert_eq!(count, 731);
}

#[tokio::test]
#[ignore = "Downloads thirteen monthly Gate.io Spot trade archives"]
async fn live_history_series_thirteen_months_of_trades() {
    let q = json!({"exchange":"gate.io","market":"spot","symbol":"YFI-USDT",
        "feed":"trades","source":"archive",
        "from_ms":1_714_521_600_000u64,"to_ms":1_748_736_000_000u64});
    verify_saved_series(q, Feed::Trades, 1, 13).await;
}

async fn run_series(client: &Client, q: Value, seconds: u64) -> Value {
    run_ordered(client, q, seconds, "/history/series").await
}

async fn run_ordered(client: &Client, q: Value, seconds: u64, path: &str) -> Value {
    let start = q["from_ms"].as_u64().unwrap();
    let end = q["to_ms"].as_u64().unwrap();
    let run = json_body(client.call(Method::POST, path, Some(q), 202).await).await;
    let key = run["key"].as_str().unwrap();
    assert_eq!(run["from_ms"], start);
    assert_eq!(run["to_ms"], end);
    let newest = !path.ends_with("oldest_first");
    assert_eq!(
        run["order"],
        if newest {
            "newest_first"
        } else {
            "oldest_first"
        }
    );
    let mut previous = if newest { end } else { start };
    assert_eq!(run["next_ms"], previous);
    timeout(Duration::from_secs(seconds), async {
        loop {
            let job = client.get(JOBS).await["server_export"].clone();
            assert_eq!(job["key"], key);
            let cursor = job["next_ms"].as_u64().unwrap();
            assert!((start..=end).contains(&cursor));
            assert!(if newest {
                cursor <= previous
            } else {
                cursor >= previous
            });
            previous = cursor;
            if job["state"] != "running" {
                break job;
            }
            sleep(Duration::from_millis(if seconds > 10 { 250 } else { 20 })).await;
        }
    })
    .await
    .unwrap()
}

fn assert_fully_reused(done: &Value, parts: u64) {
    assert_eq!(done["state"], "ready", "{done}");
    assert_eq!(done["parts"], parts);
    assert_eq!(done["reused_parts"], parts);
    assert_eq!(done["reused_rows"], done["rows"]);
    assert_eq!(done["reused_bytes"], done["bytes"]);
    assert_eq!(done["missing_bars"], 0);
    let boundary = if done["order"] == "newest_first" {
        "from_ms"
    } else {
        "to_ms"
    };
    assert_eq!(done["next_ms"], done[boundary]);
}

async fn verify_saved_series(mut q: Value, feed: Feed, version: u8, expected_parts: u64) -> u64 {
    use sha2::{Digest, Sha256};
    use std::io::{BufRead, BufReader};

    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let start = q["from_ms"].as_u64().unwrap();
    let end = q["to_ms"].as_u64().unwrap();
    let done = run_series(&client, q.clone(), 300).await;
    let key = done["key"].as_str().unwrap();
    assert_eq!(done["schema_version"], version);
    assert_eq!(done["state"], "ready", "{done}");
    assert_eq!(done["reused_parts"], 0);
    assert_eq!(done["missing_bars"], 0);
    assert_eq!(done["next_ms"], start);
    client.close().await;

    let mut reader = Client::open(dir.path()).await;
    // Reuse a complete part across keys and clip its neighbor after restart.
    q["to_ms"] = (start + 45 * 86_400_000).into();
    let overlap = run_series(&reader, q, 60).await;
    assert_ne!(overlap["key"], key);
    assert_fully_reused(&overlap, 2);
    if feed == Feed::Kline {
        assert_eq!(overlap["rows"], 45);
    }
    reader.token = reader.issue("/reader-token").await;
    let mut cursor = start;
    let mut parts = 0;
    let mut total = 0u64;
    let mut count = 0u64;
    while cursor < end {
        let path = format!("/history/series/{key}/parts/{cursor}");
        let receipt = reader.get(&path).await;
        let next = receipt["to_ms"].as_u64().unwrap();
        assert_eq!(receipt["from_ms"], cursor);
        assert_eq!(receipt["schema_version"], version);
        assert_eq!(receipt["missing_bars"], 0);
        assert!(cursor < next && next <= end);
        let response = reader
            .call(Method::GET, &format!("{path}/download"), None, 200)
            .await;
        assert_eq!(
            response.headers()["x-history-schema-version"],
            version.to_string()
        );
        assert_eq!(
            response.headers()["x-history-rows"],
            receipt["rows"].to_string()
        );
        assert_eq!(
            response.headers()["x-history-sha256"],
            receipt["sha256"].as_str().unwrap()
        );
        let data = bytes(response).await;
        assert_eq!(receipt["bytes"], data.len());
        assert_eq!(receipt["sha256"], format!("{:x}", Sha256::digest(&data)));
        let mut rows = 0u64;
        for line in BufReader::new(MultiGzDecoder::new(data.as_ref())).lines() {
            let row: Record = serde_json::from_str(&line.unwrap()).unwrap();
            row.validate_history(feed).unwrap();
            assert!((cursor..next).contains(&row.source_ms().unwrap()));
            if feed == Feed::Kline {
                let v = serde_json::to_value(row).unwrap();
                assert_eq!(v["open_ms"], cursor + rows * 86_400_000);
                assert_eq!(v["source_ms"], v["open_ms"]);
                assert_eq!(v["interval"], "1d");
                assert_eq!(v["closed"], true);
            } else {
                assert!(matches!(row.id(), crate::model::TradeId::Text(_)));
            }
            rows += 1;
        }
        assert!(rows > 0);
        if feed == Feed::Kline {
            assert_eq!(cursor + rows * 86_400_000, next);
        }
        count += rows;
        cursor = next;
        assert_eq!(receipt["rows"], rows);
        parts += 1;
        total += data.len() as u64;
    }
    assert_eq!(parts, expected_parts);
    assert_eq!(done["rows"], count);
    assert_eq!(done["parts"], parts);
    assert_eq!(done["bytes"], total);
    assert_eq!(reader.get(JOBS).await["jobs"], json!([]));
    reader.close().await;
    println!(
        "Verified {count} {feed:?} records via {parts} authenticated downloads ({total} bytes)"
    );
    count
}

#[tokio::test]
async fn saved_trade_series_links_and_clips_across_keys_and_rejects_corruption() {
    use flate2::{Compression, write::GzEncoder};
    use sha2::{Digest, Sha256};
    use std::io::Write;

    let dir = tempdir().unwrap();
    // The first recorded Binance page is contiguous, including several fills
    // sharing the timestamp at the exclusive upper bound.
    let trades = exchange::recorded_trades();
    let rows = &trades[..32];
    let start = rows[0].trade_ms;
    let split = rows[10].trade_ms;
    let cut = rows[24].trade_ms;
    let end = rows.last().unwrap().trade_ms + 1;
    let key = format!("binance-futures-SOLUSDT-trades-archive-{start}-{end}-v1");
    let saved = dir.path().join("exports").join(&key);
    let mut expected = Vec::new();
    for (from, to) in [(start, split), (split, end)] {
        let folder = saved.join(from.to_string());
        fs::create_dir_all(&folder).unwrap();
        let mut data = Vec::new();
        let mut count = 0;
        for row in rows.iter().filter(|row| (from..to).contains(&row.trade_ms)) {
            let mut line = serde_json::to_vec(row).unwrap();
            line.push(b'\n');
            if (split..cut).contains(&row.trade_ms) {
                expected.extend_from_slice(&line);
            }
            // Force the clip reader across concatenated gzip members.
            let mut gzip = GzEncoder::new(&mut data, Compression::fast());
            gzip.write_all(&line).unwrap();
            gzip.finish().unwrap();
            count += 1;
        }
        let receipt = json!({"from_ms":from,"to_ms":to,"rows":count,"bytes":data.len(),
            "missing_bars":0,"schema_version":1,"sha256":format!("{:x}",Sha256::digest(&data))});
        fs::write(folder.join("part.json"), receipt.to_string()).unwrap();
        fs::write(folder.join("data.ndjson.gz"), data).unwrap();
    }

    // Make accidental network fallback fail before the first HTTP request.
    fs::write(
        dir.path().join("history-cooldowns.json"),
        json!({"data.binance.vision":now_ms() + 60_000}).to_string(),
    )
    .unwrap();
    let client = Client::open(dir.path()).await;
    let query = |from, to| {
        json!({"exchange":"binance","market":"futures","symbol":"sol/usdt",
        "source":"archive","feed":"trades","from_ms":from,"to_ms":to})
    };
    let done = run_series(&client, query(start, cut), 5).await;
    assert_ne!(done["key"], key);
    assert_fully_reused(&done, 2);
    assert_eq!(
        done["rows"],
        rows.iter().filter(|r| r.trade_ms < cut).count()
    );
    let target = dir.path().join(done["directory"].as_str().unwrap());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let name = format!("{start}/data.ndjson.gz");
        assert_eq!(
            fs::metadata(saved.join(&name)).unwrap().ino(),
            fs::metadata(target.join(name)).unwrap().ino()
        );
    }
    let file = format!("{split}/data.ndjson.gz");
    let clipped = fs::read(target.join(&file)).unwrap();
    let mut decoded = Vec::new();
    MultiGzDecoder::new(clipped.as_slice())
        .read_to_end(&mut decoded)
        .unwrap();
    assert_eq!(decoded, expected);
    let part = client
        .get(&format!(
            "/history/series/{}/parts/{split}",
            done["key"].as_str().unwrap()
        ))
        .await;
    assert_eq!(part["to_ms"], cut);
    assert_eq!(part["sha256"], format!("{:x}", Sha256::digest(&clipped)));

    // Resuming an older export with a saved prefix must fill only the
    // suffix, without overwriting the original prefix or changing keys.
    fs::remove_dir_all(target.join(split.to_string())).unwrap();
    let resumed = run_series(&client, query(start, cut), 5).await;
    assert_eq!(resumed["key"], done["key"]);
    assert_fully_reused(&resumed, 2);
    assert_eq!(fs::read(target.join(&file)).unwrap(), clipped);
    // Conversely, keep a newly saved suffix while resuming oldest first.
    fs::remove_dir_all(target.join(start.to_string())).unwrap();
    let forward = run_ordered(
        &client,
        query(start, cut),
        5,
        "/history/series?order=oldest_first",
    )
    .await;
    assert_eq!(forward["key"], done["key"]);
    assert_fully_reused(&forward, 2);
    assert_eq!(fs::read(target.join(&file)).unwrap(), clipped);

    // Only the original part covers this suffix. Corrupt bytes outside the
    // slice without changing its length. No replacement should be published.
    let original = saved.join(file);
    let mut data = fs::read(&original).unwrap();
    data[4] ^= 1; // Change gzip MTIME without invalidating the compressed rows.
    fs::write(original, data).unwrap();
    let failed = run_series(&client, query(cut, end), 5).await;
    assert_eq!(failed["state"], "failed", "{failed}");
    assert!(
        failed["error"]
            .as_str()
            .unwrap()
            .contains(&format!("Saved part {split} failed verification"))
    );
    assert_eq!(failed["parts"], 0);
    assert!(
        !dir.path()
            .join(failed["directory"].as_str().unwrap())
            .join(cut.to_string())
            .exists()
    );
    client.close().await;
}

#[tokio::test]
async fn multi_year_server_export_is_bounded_and_can_be_cancelled_before_download() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    // Hold the scheduler, so this test cannot contact the venue.
    let request: crate::exchange::archives::Request =
        serde_json::from_value(request("sequential")).unwrap();
    let blocker = client
        .history
        .submit(&request.plan(now_ms()).unwrap(), true)
        .unwrap();
    let path = "/history/series";
    let q = json!({"exchange":"binance","market":"futures","feed":"trades","source":"archive",
        "symbol":"sol/usdt","from_ms":1_704_067_200_000u64,"to_ms":1_767_225_600_000u64});
    assert_eq!(client.get("/history/sources").await["server_export"], true);
    let first = json_body(client.call(Method::POST, path, Some(q.clone()), 202).await).await;
    assert_eq!(first["symbol"], "SOLUSDT");
    assert_eq!(first["schema_version"], 1);
    let key = first["key"].as_str().unwrap();
    assert_eq!(first["directory"], format!("exports/{key}"));
    client
        .call(
            Method::GET,
            &format!("{path}/{key}/parts/{}", q["from_ms"]),
            None,
            404,
        )
        .await;
    assert_eq!(first["to_ms"], q["to_ms"]);
    assert_eq!(first["order"], "newest_first");
    assert_eq!(first["next_ms"], q["to_ms"]);
    assert_eq!(first["part_from_ms"], 1_767_139_200_000u64);
    assert_eq!(first["part_to_ms"], q["to_ms"]);
    assert_eq!(
        client.get("/history/sources").await["server_export_orders"],
        json!(["newest_first", "oldest_first"])
    );
    client
        .call(
            Method::POST,
            "/history/series?order=invalid",
            Some(q.clone()),
            400,
        )
        .await;
    client.call(Method::POST, path, Some(q.clone()), 409).await;
    client
        .call(Method::DELETE, "/history/series/wrong", None, 404)
        .await;
    client
        .call(
            Method::DELETE,
            "/history/series/00000000000000000000000000000000",
            None,
            404,
        )
        .await;
    client
        .call(
            Method::DELETE,
            &format!("{path}/{key}/parts?parts=0&bytes=0"),
            None,
            409,
        )
        .await;
    assert_eq!(client.get(JOBS).await["server_export"]["state"], "running");
    let cancel = format!("{path}/{}", first["id"].as_str().unwrap());
    client.call(Method::DELETE, &cancel, None, 204).await;
    timeout(Duration::from_secs(5), async {
        loop {
            let report = client.get(JOBS).await;
            if report["server_export"]["state"] == "cancelled" {
                assert_eq!(report["server_export"]["parts"], 0);
                assert_eq!(report["jobs"].as_array().unwrap().len(), 1);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!dir.path().join("exports").exists());
    assert!(
        client.get("/status").await["subscriptions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(blocker);
    client.close().await;
}

// A single captured row is enough for a committed part. Test boundaries
// come from the recording, including the original candle open and close.
fn save_inventory_row(
    series: &FsPath,
    from: u64,
    to: u64,
    row: &impl serde::Serialize,
    version: u8,
) -> u64 {
    use flate2::{Compression, write::GzEncoder};
    use sha2::{Digest, Sha256};
    use std::io::Write;

    let part = series.join(from.to_string());
    fs::create_dir_all(&part).unwrap();
    let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
    serde_json::to_writer(&mut gzip, row).unwrap();
    gzip.write_all(b"\n").unwrap();
    let data = gzip.finish().unwrap();
    let receipt = json!({"from_ms":from,"to_ms":to,"rows":1,"bytes":data.len(),
        "missing_bars":0,"schema_version":version,"sha256":format!("{:x}",Sha256::digest(&data))});
    fs::write(part.join("part.json"), receipt.to_string()).unwrap();
    fs::write(part.join("data.ndjson.gz"), &data).unwrap();
    data.len() as u64
}

#[tokio::test]
async fn saved_series_delete_requires_admin_and_preserves_other_links_and_open_reads() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("exports");
    let trades = exchange::recorded_trades();
    let start = trades[2].trade_ms;
    let split = trades[3].trade_ms;
    let end = trades[4].trade_ms;
    let key = format!("binance-futures-SOLUSDT-trades-archive-{start}-{end}-v1");
    let other = format!("binance-futures-SOLUSDT-trades-archive-{start}-{split}-v1");
    let saved = root.join(&key);
    let size = save_inventory_row(&saved, start, split, &trades[2], 1)
        + save_inventory_row(&saved, split, end, &trades[3], 1);
    let shared = root.join(&other).join(start.to_string());
    fs::create_dir_all(&shared).unwrap();
    for file in ["data.ndjson.gz", "part.json"] {
        fs::hard_link(saved.join(start.to_string()).join(file), shared.join(file)).unwrap();
    }
    let expected = fs::read(shared.join("data.ndjson.gz")).unwrap();
    fs::write(
        dir.path().join("history-cooldowns.json"),
        json!({"data.binance.vision":now_ms() + 60_000}).to_string(),
    )
    .unwrap();
    let mut client = Client::open(dir.path()).await;
    assert_eq!(
        client.get("/history/sources").await["server_export_delete"],
        true
    );
    let run = run_series(
        &client,
        json!({"exchange":"binance","market":"futures","symbol":"SOLUSDT",
            "source":"archive","feed":"trades","from_ms":start,"to_ms":end}),
        5,
    )
    .await;
    assert_fully_reused(&run, 2);
    let parts = format!("/history/series/{key}/parts");
    let path = format!("{parts}?parts=2&bytes={size}");
    let download = format!("{parts}/{start}/download");
    let unauthenticated = HttpRequest::delete(format!("/api/v1{path}"))
        .body(Body::empty())
        .unwrap();
    client.send(unauthenticated, 401).await;
    let reader = client.issue("/reader-token").await;
    let admin = std::mem::replace(&mut client.token, reader);
    client.call(Method::DELETE, &path, None, 403).await;
    let opened = client.call(Method::GET, &download, None, 200).await;
    client.token = admin;
    for query in ["", "?parts=2", "?bytes=0", "?parts=-1&bytes=0"] {
        client
            .call(Method::DELETE, &format!("{parts}{query}"), None, 400)
            .await;
    }
    for query in [
        format!("parts=1&bytes={size}"),
        format!("parts=2&bytes={}", size - 1),
    ] {
        client
            .call(Method::DELETE, &format!("{parts}?{query}"), None, 409)
            .await;
        assert_eq!(
            client.get(&parts).await["parts"].as_array().unwrap().len(),
            2
        );
    }
    client.call(Method::DELETE, &path, None, 204).await;
    assert!(!saved.exists());
    assert_eq!(bytes(opened).await.as_ref(), expected);
    assert!(client.get(JOBS).await["server_export"].is_null());
    client.call(Method::DELETE, &path, None, 404).await;
    client.call(Method::GET, &download, None, 404).await;
    let list = client.get("/history/series").await;
    assert_eq!(list["series"].as_array().unwrap().len(), 1);
    assert_eq!(list["series"][0]["key"], other);
    let kept = client
        .call(Method::GET, &download.replace(&key, &other), None, 200)
        .await;
    assert_eq!(bytes(kept).await.as_ref(), expected);
    client.close().await;
}

#[tokio::test]
async fn saved_series_delete_validates_the_whole_tree_before_unlinking_any_part() {
    let dir = tempdir().unwrap();
    let trades = exchange::recorded_trades();
    let at = |i: usize| trades[i].trade_ms;
    let key = format!(
        "binance-futures-SOLUSDT-trades-archive-{}-{}-v1",
        at(2),
        at(6)
    );
    let saved = dir.path().join("exports").join(&key);
    // A cancelled export has a hole and must still be removable.
    for i in [2, 4] {
        save_inventory_row(&saved, at(i), at(i + 1), &trades[i], 1);
    }
    let client = Client::open(dir.path()).await;
    let original = client.get("/history/series").await;
    let path = format!(
        "/history/series/{key}/parts?parts=2&bytes={}",
        original["series"][0]["bytes"]
    );
    for invalid in ["bad.name-v1", "%2e%2e%2fsecret-v1", "invalid-v3"] {
        client
            .call(Method::DELETE, &path.replace(&key, invalid), None, 400)
            .await;
    }
    let part = saved.join(at(4).to_string());
    for extra in [saved.join("notes.txt"), part.join("notes.txt")] {
        fs::File::create(&extra).unwrap();
        client.call(Method::DELETE, &path, None, 409).await;
        assert!(extra.is_file());
        assert_eq!(client.get("/history/series").await, original);
        fs::remove_file(extra).unwrap();
    }
    #[cfg(unix)]
    {
        let alias = key.replace("SOLUSDT", "BTCUSDT");
        let link = dir.path().join("exports").join(&alias);
        std::os::unix::fs::symlink(&saved, &link).unwrap();
        client
            .call(Method::DELETE, &path.replace(&key, &alias), None, 409)
            .await;
        assert!(link.is_symlink());
        fs::remove_file(link).unwrap();
        let outside = dir.path().join("detached");
        fs::rename(&part, &outside).unwrap();
        std::os::unix::fs::symlink(&outside, &part).unwrap();
        client.call(Method::DELETE, &path, None, 409).await;
        assert!(part.is_symlink());
        fs::remove_file(&part).unwrap();
        fs::rename(&outside, &part).unwrap();
        assert_eq!(client.get("/history/series").await, original);
    }
    client.call(Method::DELETE, &path, None, 204).await;
    assert!(
        client.get("/history/series").await["series"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    client.close().await;
}

#[tokio::test]
async fn saved_series_inventory_pages_committed_ranges_and_keeps_gaps_visible() {
    const LIST: &str = "/history/series";
    let dir = tempdir().unwrap();
    let root = dir.path().join("exports");
    let trades = exchange::recorded_trades();
    let at = |i: usize| trades[i].trade_ms;
    let key = format!(
        "binance-futures-SOLUSDT-trades-archive-{}-{}-v1",
        at(2),
        at(7)
    );
    let saved = root.join(&key);
    let mut bytes = 0;
    // Publish out of order. The second and third valid parts are separated
    // by two damaged commits. Neither can contribute to the saved totals.
    for i in [6, 4, 3, 5, 2] {
        let size = save_inventory_row(&saved, at(i), at(i + 1), &trades[i], 1);
        let folder = saved.join(at(i).to_string());
        match i {
            4 => fs::write(folder.join("part.json"), b"{").unwrap(),
            5 => fs::write(folder.join("data.ndjson.gz"), b"").unwrap(),
            _ => bytes += size,
        }
    }
    fs::create_dir(saved.join(".writing-incomplete")).unwrap();
    let examples: Value =
        serde_json::from_str(include_str!("../../../web/history-schemas.json")).unwrap();
    let example = &examples["binance.futures.kline.samples"]["example"];
    let candle: Value = serde_json::from_str(example["row"].as_str().unwrap()).unwrap();
    let open = candle["open_ms"].as_u64().unwrap();
    let close = candle["close_ms"].as_u64().unwrap() + 1;
    let day = 86_400_000;
    let start = open - open % day;
    let date = crate::download::utc_day(start, start + day).unwrap();
    let candles = format!("{date}-binance-futures-SOLUSDT-kline-1m-samples-v2");
    save_inventory_row(&root.join(&candles), open, close, &candle, 2);

    let mut client = Client::open(dir.path()).await;
    let parts = format!("{LIST}/{key}/parts");
    let all = client.get(LIST).await;
    assert_eq!(all["series"].as_array().unwrap().len(), 2);
    assert_eq!(all["skipped_series"], 0);
    assert!(all["next_after"].is_null());
    client.token = client.issue("/reader-token").await;
    let first = client.get("/history/series?limit=1").await;
    assert_eq!(first["next_after"], candles);
    assert_eq!(first["series"], json!([all["series"][0]]));
    let bars = &first["series"][0];
    assert_eq!(bars["key"], candles);
    assert_eq!(bars["source"], "samples");
    assert_eq!(bars["feed"], "kline");
    assert_eq!(bars["kline_interval"], "1m");
    assert_eq!(bars["schema_version"], 2);
    assert_eq!(bars["from_ms"], start);
    assert_eq!(bars["to_ms"], start + day);
    assert_eq!(bars["complete"], false);
    assert_eq!(bars["ranges"], json!([{"from_ms":open,"to_ms":close}]));
    let second = client.get(&format!("{LIST}?limit=1&after={candles}")).await;
    assert!(second["next_after"].is_null());
    assert_eq!(second["series"], json!([all["series"][1]]));
    let entry = &second["series"][0];
    assert_eq!(entry["key"], key);
    assert_eq!(entry["exchange"], "binance");
    assert_eq!(entry["market"], "futures");
    assert_eq!(entry["symbol"], "SOLUSDT");
    assert_eq!(entry["feed"], "trades");
    assert_eq!(entry["source"], "archive");
    assert!(entry["kline_interval"].is_null());
    assert_eq!(entry["from_ms"], at(2));
    assert_eq!(entry["to_ms"], at(7));
    assert_eq!(entry["complete"], false);
    assert_eq!(entry["invalid_parts"], 2);
    assert_eq!(entry["parts"], 3);
    assert_eq!(entry["rows"], 3);
    assert_eq!(entry["bytes"], bytes);
    assert_eq!(
        entry["ranges"],
        json!([
            {"from_ms":at(2),"to_ms":at(4)}, {"from_ms":at(6),"to_ms":at(7)}
        ])
    );
    let page = client.get(&format!("{parts}?limit=2")).await;
    assert_eq!(page["key"], key);
    assert_eq!(page["invalid_parts"], 2);
    assert_eq!(page["parts"].as_array().unwrap().len(), 2);
    assert_eq!(page["parts"][0]["from_ms"], at(2));
    assert_eq!(page["parts"][1]["from_ms"], at(3));
    assert_eq!(page["next_after_ms"], at(3));
    let tail = client
        .get(&format!("{parts}?limit=2&after_ms={}", at(3)))
        .await;
    assert!(tail["next_after_ms"].is_null());
    let receipt = client.get(&format!("{parts}/{}", at(6))).await;
    assert_eq!(tail["parts"], json!([receipt]));
    assert!(client.get(JOBS).await["server_export"].is_null());
    client.close().await;
}

#[tokio::test]
async fn empty_inventory_requires_auth_and_validates_keys_and_cursors_before_lookup() {
    let dir = tempdir().unwrap();
    let mut client = Client::open(dir.path()).await;
    let list = "/history/series";
    let parts = format!(
        "{list}/binance-futures-SOLUSDT-trades-archive-{MIDNIGHT}-{}-v1/parts",
        MIDNIGHT + 1
    );
    for route in [list, parts.as_str()] {
        let req = HttpRequest::get(format!("/api/v1{route}"))
            .body(Body::empty())
            .unwrap();
        client.send(req, 401).await;
        for limit in [0, 101] {
            client
                .call(Method::GET, &format!("{route}?limit={limit}"), None, 400)
                .await;
        }
    }
    client.token = client.issue("/reader-token").await;
    client.call(Method::POST, list, None, 403).await;
    client
        .call(Method::GET, "/history/series/bad.name-v1/parts", None, 400)
        .await;
    client
        .call(Method::GET, "/history/series?after=bad.name-v1", None, 400)
        .await;
    client.call(Method::GET, &parts, None, 404).await;
    let empty = client.get(list).await;
    assert_eq!(empty["series"], json!([]));
    assert!(empty["next_after"].is_null());
    assert_eq!(empty["skipped_series"], 0);
    assert!(!dir.path().join("exports").exists());
    client.close().await;
}

#[tokio::test]
async fn saved_series_part_reads_legacy_receipts_and_checks_integrity_without_a_run() {
    use sha2::{Digest, Sha256};

    let dir = tempdir().unwrap();
    let row = &exchange::recorded_trades()[0];
    let start = row.trade_ms;
    let end = start + 1;
    let key = format!("binance-futures-SOLUSDT-trades-archive-{start}-{end}-v1");
    let series = dir.path().join("exports").join(&key);
    save_inventory_row(&series, start, end, row, 1);
    let folder = series.join(start.to_string());
    let manifest = folder.join("part.json");
    let body = folder.join("data.ndjson.gz");
    let mut data = fs::read(&body).unwrap();
    let sha = format!("{:x}", Sha256::digest(&data));
    let mut receipt = json!({"from_ms":start,"to_ms":end,"rows":1,"bytes":data.len(),
                             "missing_bars":0,"sha256":sha});
    fs::write(&manifest, receipt.to_string()).unwrap();
    let mut client = Client::open(dir.path()).await;
    let path = format!("/history/series/{key}/parts/{start}");
    let download = format!("{path}/download");
    for route in [&path, &download] {
        let req = HttpRequest::builder()
            .uri(format!("/api/v1{route}"))
            .body(Body::empty())
            .unwrap();
        client.send(req, 401).await;
    }
    client.token = client.issue("/reader-token").await;
    assert!(client.get(JOBS).await["server_export"].is_null());
    receipt["schema_version"] = 1.into();
    let listed = client.get("/history/series").await;
    assert_eq!(listed["series"][0]["complete"], true);
    assert_eq!(listed["series"][0]["schema_version"], 1);
    let parts = client.get(&format!("/history/series/{key}/parts")).await;
    assert_eq!(parts["parts"], json!([receipt]));
    assert_eq!(client.get(&path).await, receipt);
    let response = client.call(Method::GET, &download, None, 200).await;
    assert_eq!(response.headers()["x-history-rows"], "1");
    assert_eq!(response.headers()["x-history-schema-version"], "1");
    assert_eq!(response.headers()["x-history-sha256"], sha);
    assert_eq!(
        response.headers()[header::CONTENT_LENGTH],
        data.len().to_string()
    );
    let output = bytes(response).await;
    assert_eq!(output.as_ref(), data);
    let decoded: Record = serde_json::from_reader(MultiGzDecoder::new(output.as_ref())).unwrap();
    decoded.validate_history(Feed::Trades).unwrap();
    assert_eq!(decoded.source_ms(), Some(start));
    for bad in [
        "bad.name-v1",
        "incomplete",
        "invalid-v3",
        "%2e%2e%2fsecret-v1",
    ] {
        client
            .call(
                Method::GET,
                &format!("/history/series/{bad}/parts/{start}"),
                None,
                400,
            )
            .await;
    }
    #[cfg(unix)]
    {
        let root = dir.path().join("exports");
        let alias = key.replace("SOLUSDT", "BTCUSDT");
        std::os::unix::fs::symlink(root.join(&key), root.join(&alias)).unwrap();
        client
            .call(Method::GET, &path.replace(&key, &alias), None, 409)
            .await;
        client
            .call(
                Method::GET,
                &format!("/history/series/{alias}/parts"),
                None,
                409,
            )
            .await;
        let safe = client.get("/history/series").await;
        assert_eq!(safe["skipped_series"], 1);
        assert_eq!(safe["series"], listed["series"]);
    }
    data[0] ^= 1;
    fs::write(&body, &data).unwrap();
    let response = client.call(Method::GET, &download, None, 200).await;
    assert!(to_bytes(response.into_body(), data.len()).await.is_err());
    receipt["schema_version"] = 2.into();
    fs::write(&manifest, receipt.to_string()).unwrap();
    client.call(Method::GET, &path, None, 409).await;
    receipt["schema_version"] = 1.into();
    receipt["sha256"] = "+0".repeat(32).into();
    fs::write(&manifest, receipt.to_string()).unwrap();
    client.call(Method::GET, &download, None, 409).await;
    client.close().await;
}

fn request(mode: &str) -> Value {
    json!({
        "exchange": "binance", "market": "futures", "symbol": "SOLUSDT",
        "source": "archive", "feed": "mark_price", "conversion": mode,
        "from_ms": MIDNIGHT - 60_000, "to_ms": MIDNIGHT + 60_000,
        "priority": "low"
    })
}

async fn submit(client: &Client, mode: &str) -> (String, Value) {
    let response = client
        .call(Method::POST, JOBS, Some(request(mode)), 202)
        .await;
    let job = json_body(response).await;
    assert_eq!(job["conversion"], mode);
    assert_eq!(job["files_total"], 2);
    assert_eq!(job["schema_version"], 2);
    (format!("{JOBS}/{}", job["id"].as_str().unwrap()), job)
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_history_submissions_share_only_durable_jobs() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    // Force the atomic index write to fail before a worker can start.
    let tmp = dir.path().join("history/queue.tmp");
    fs::create_dir(&tmp).unwrap();
    tokio::join!(biased;
        client.call(Method::POST, JOBS, Some(request("sequential")), 500),
        client.call(Method::POST, JOBS, Some(request("sequential")), 500),
    );
    assert_eq!(client.get(JOBS).await["jobs"], json!([]));
    fs::remove_dir(tmp).unwrap();

    // Hold the execution slot so the successful retry stays offline.
    let req: crate::exchange::archives::Request =
        serde_json::from_value(request("sequential")).unwrap();
    let blocker = client
        .history
        .submit(&req.plan(now_ms()).unwrap(), true)
        .unwrap();
    let ((path, a), (same, b)) =
        tokio::join!(submit(&client, "sequential"), submit(&client, "sequential"),);
    assert_eq!(path, same);
    assert_ne!(a["reused"] == true, b["reused"] == true);
    assert_eq!(client.get(&path).await["state"], "queued");
    let saved: Value =
        serde_json::from_slice(&fs::read(dir.path().join("history/queue.json")).unwrap()).unwrap();
    assert_eq!(saved.as_array().unwrap().len(), 1);
    assert_eq!(saved[0]["id"], a["id"]);
    client.close().await;
    drop(blocker);
    let reopened = Client::open(dir.path()).await;
    assert_eq!(reopened.get(&path).await["id"], a["id"]);
    reopened.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn queued_jobs_enforce_roles_priorities_and_cancellation() {
    let dir = tempdir().unwrap();
    let mut client = Client::open(dir.path()).await;
    for (method, path) in [
        (Method::GET, JOBS),
        (Method::POST, JOBS),
        (Method::GET, "/history/jobs/unknown"),
        (Method::GET, "/history/jobs/unknown/download"),
        (Method::POST, "/history/jobs/unknown/priority"),
        (Method::POST, "/history/jobs/unknown/pause"),
        (Method::POST, "/history/jobs/unknown/resume"),
        (Method::POST, "/history/jobs/unknown/retry"),
        (Method::DELETE, "/history/jobs/unknown"),
    ] {
        let req = HttpRequest::builder()
            .method(method)
            .uri(format!("/api/v1{path}"))
            .body(Body::empty())
            .unwrap();
        client.send(req, 401).await;
    }
    let reader = client.issue("/reader-token").await;
    client
        .call(Method::POST, JOBS, Some(request("invalid")), 400)
        .await;

    // Hold the real scheduler slot to keep this test offline.
    let req: crate::exchange::archives::Request =
        serde_json::from_value(request("sequential")).unwrap();
    let blocker = client
        .history
        .submit(&req.plan(now_ms()).unwrap(), true)
        .unwrap();
    {
        let first = client.get(JOBS).await["jobs"][0].clone();
        let running = format!("{JOBS}/{}", first["id"].as_str().unwrap());
        let (queued, second) = submit(&client, "parallel").await;
        assert_eq!(first["state"], "running");
        assert_eq!(second["state"], "queued");
        assert_eq!(second["position"], 1);
        let (same, duplicate) = submit(&client, "parallel").await;
        assert_eq!(queued, same);
        assert_eq!(duplicate["reused"], true);
        let priority = format!("{queued}/priority");
        let high = json!({"priority": "high"});

        let admin = std::mem::replace(&mut client.token, reader);
        assert_eq!(client.get(JOBS).await["jobs"][1], second);
        assert_eq!(client.get(&queued).await["priority"], "low");
        client
            .call(Method::POST, JOBS, Some(request("sequential")), 403)
            .await;
        client
            .call(Method::POST, &priority, Some(high.clone()), 403)
            .await;
        client.call(Method::DELETE, &queued, None, 403).await;
        for op in ["pause", "resume", "retry"] {
            client
                .call(Method::POST, &format!("{queued}/{op}"), None, 403)
                .await;
        }
        client
            .call(Method::GET, &format!("{queued}/download"), None, 409)
            .await;
        let direct = concat!(
            "/history/download?exchange=binance&market=futures&symbol=SOLUSDT",
            "&feed=mark_price&source=archive&from_ms=1746403200000&to_ms=1746403260000",
            "&priority=high"
        );
        client.call(Method::GET, direct, None, 403).await;

        client.token = admin;
        client
            .call(
                Method::POST,
                &format!("{running}/priority"),
                Some(high.clone()),
                409,
            )
            .await;
        client
            .call(
                Method::POST,
                &priority,
                Some(json!({"priority":"invalid"})),
                400,
            )
            .await;
        client
            .call(Method::POST, &format!("{running}/pause"), None, 409)
            .await;
        client
            .call(Method::POST, &format!("{queued}/pause"), None, 200)
            .await;
        assert_eq!(client.get(&queued).await["state"], "paused");
        client.call(Method::POST, &priority, Some(high), 200).await;
        client
            .call(Method::POST, &format!("{queued}/resume"), None, 200)
            .await;
        assert_eq!(client.get(&queued).await["state"], "queued");
        client
            .call(Method::POST, &format!("{queued}/retry"), None, 409)
            .await;
        assert_eq!(client.get(&queued).await["priority"], "high");
        client.call(Method::DELETE, &queued, None, 204).await;
        client.call(Method::GET, &queued, None, 404).await;
        client.call(Method::DELETE, &running, None, 204).await;
    }
    drop(blocker);

    timeout(Duration::from_secs(2), async {
        while client.get(JOBS).await["jobs"] != json!([]) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(client.get(JOBS).await["limits"]["used_bytes"], 0);
    client.close().await;
}

#[tokio::test]
#[ignore = "Retries an interval between real Binance Vision mark closes"]
async fn live_history_retry_rechecks_an_empty_archive() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let mut query = request("sequential");
    query["from_ms"] = json!(MIDNIGHT);
    query["to_ms"] = json!(MIDNIGHT + 1_000);
    let first = json_body(client.call(Method::POST, JOBS, Some(query), 202).await).await;
    let path = format!("{JOBS}/{}", first["id"].as_str().unwrap());
    for retry in [false, true] {
        if retry {
            let response = client
                .call(Method::POST, &format!("{path}/retry"), None, 200)
                .await;
            assert_eq!(json_body(response).await["checkpoint_files"], 0);
        }
        let failed = timeout(Duration::from_secs(90), async {
            loop {
                let job = client.get(&path).await;
                match job["state"].as_str() {
                    Some("failed") => break job,
                    Some("running" | "queued") => sleep(Duration::from_millis(100)).await,
                    _ => panic!("Expected no close in the first second of the minute: {job}"),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(failed["error"], "No records in the requested interval.");
        assert_eq!(failed["checkpoint_files"], 1);
        assert_eq!(failed["cached_bytes"], 0);
        assert!(failed["downloaded_bytes"].as_u64().unwrap() > 0);
    }
    client.close().await;
}

#[tokio::test]
#[ignore = "Downloads two small Binance Vision mark price files in each conversion mode"]
async fn live_history_jobs_prepare_download_and_delete_across_midnight() {
    let dir = tempdir().unwrap();
    let mut client = Client::open(dir.path()).await;
    let reader = client.issue("/reader-token").await;
    for mode in ["sequential", "after_download", "parallel"] {
        let (path, _) = submit(&client, mode).await;
        let ready = timeout(Duration::from_secs(90), async {
            loop {
                let job = client.get(&path).await;
                match job["state"].as_str() {
                    Some("ready") => break job,
                    Some("running" | "queued") => sleep(Duration::from_millis(100)).await,
                    _ => panic!("{mode} export failed: {job}"),
                }
            }
        })
        .await
        .expect("Timed out waiting for Binance Vision");
        for key in ["downloaded", "converted", "rows"] {
            assert_eq!(ready[key], 2, "{mode}: {key}");
        }
        if mode == "sequential" {
            assert_eq!(ready["checkpoint_files"], 2);
            client.close().await;
            client = Client::open(dir.path()).await;
            assert_eq!(client.get(&path).await["state"], "ready");
        }
        if mode == "parallel"
            && client.get(JOBS).await["limits"]["raw_cache_limit"]
                .as_u64()
                .unwrap()
                > 1 << 20
        {
            assert!(ready["cached_bytes"].as_u64().unwrap() > 0);
            assert_eq!(ready["downloaded_bytes"], 0);
        }
        let download = format!("{path}/download");
        let admin = std::mem::replace(&mut client.token, reader.clone());
        let response = client.call(Method::GET, &download, None, 200).await;
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/gzip");
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            ready["bytes"].to_string()
        );
        client.token = admin;

        // Removing a job prevents new reads but must not interrupt an open one.
        client.call(Method::DELETE, &path, None, 204).await;
        client.call(Method::GET, &download, None, 404).await;
        let limits = client.get(JOBS).await["limits"].clone();
        assert_eq!(
            limits["used_bytes"].as_u64().unwrap() - limits["raw_cache_bytes"].as_u64().unwrap(),
            ready["bytes"].as_u64().unwrap()
        );
        let body = bytes(response).await;
        assert_eq!(body.len() as u64, ready["bytes"].as_u64().unwrap());
        let limits = client.get(JOBS).await["limits"].clone();
        assert_eq!(limits["used_bytes"], limits["raw_cache_bytes"]);
        let mut text = String::new();
        MultiGzDecoder::new(&body[..])
            .read_to_string(&mut text)
            .unwrap();
        let mut times = Vec::new();
        for line in text.lines() {
            let row: Record = serde_json::from_str(line).unwrap();
            row.validate_history(Feed::MarkPrice).unwrap();
            times.push(row.source_ms().unwrap());
        }
        assert_eq!(times, [MIDNIGHT - 1, MIDNIGHT + 59_999]);
    }
    assert_eq!(
        client.get("/subscriptions").await["subscriptions"],
        json!([])
    );
    client.close().await;
}

#[tokio::test]
#[ignore = "Checks overlapping periods against public Binance Vision open interest"]
async fn live_history_members_survive_restart_and_respect_time_bounds() {
    const DAY: u64 = 86_400_000;
    async fn prepare(client: &Client, start: u64, end: u64) -> (Value, Bytes) {
        let mut q = request("sequential");
        q["feed"] = json!("open_interest");
        q["from_ms"] = json!(start);
        q["to_ms"] = json!(end);
        let job = json_body(client.call(Method::POST, JOBS, Some(q), 202).await).await;
        let path = format!("{JOBS}/{}", job["id"].as_str().unwrap());
        let done = timeout(Duration::from_secs(45), async {
            loop {
                let state = client.get(&path).await;
                match state["state"].as_str() {
                    Some("ready") => return state,
                    Some("queued" | "running") => sleep(Duration::from_millis(50)).await,
                    _ => panic!("Unexpected job state: {state}"),
                }
            }
        })
        .await
        .unwrap();
        let gz = bytes(
            client
                .call(Method::GET, &format!("{path}/download"), None, 200)
                .await,
        )
        .await;
        let mut rows = String::new();
        MultiGzDecoder::new(&gz[..])
            .read_to_string(&mut rows)
            .unwrap();
        assert_eq!(
            rows.lines()
                .map(|s| serde_json::from_str::<Record>(s)
                    .unwrap()
                    .source_ms()
                    .unwrap())
                .collect::<Vec<_>>(),
            (start..end).step_by(300_000).collect::<Vec<_>>()
        );
        (done, gz)
    }

    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let (first, original) = prepare(&client, MIDNIGHT, MIDNIGHT + 2 * DAY).await;
    assert_eq!(first["reused_periods"], 0);
    client.close().await;
    let client = Client::open(dir.path()).await;
    let (day, member) = prepare(&client, MIDNIGHT + DAY, MIDNIGHT + 2 * DAY).await;
    assert_eq!(day["reused_periods"], 1);
    assert_eq!(day["reused_files"], 1);
    assert_eq!(day["reused_bytes"], member.len());
    assert_eq!(day["cached_bytes"], 0);
    assert_eq!(day["downloaded_bytes"], 0);
    assert!(original.ends_with(&member));
    client
        .call(
            Method::DELETE,
            &format!("{JOBS}/{}", day["id"].as_str().unwrap()),
            None,
            204,
        )
        .await;
    let url = format!(
        "/history/download?exchange=binance&market=futures&source=archive&feed=open_interest&symbol=SOLUSDT&from_ms={}&to_ms={}",
        MIDNIGHT + DAY,
        MIDNIGHT + 2 * DAY
    );
    let response = client.call(Method::GET, &url, None, 200).await;
    assert_eq!(
        response.headers()[header::CONTENT_LENGTH],
        member.len().to_string()
    );
    assert_eq!(bytes(response).await, member);
    let (partial, _) = prepare(&client, MIDNIGHT + 300_000, MIDNIGHT + 2 * DAY).await;
    assert_eq!(partial["reused_periods"], 1);
    assert_eq!(partial["reused_bytes"], member.len());
    assert!(partial["downloaded_bytes"].as_u64().unwrap() > 0);
    client.close().await;
}

#[tokio::test]
#[ignore = "Compares real Binance USD-M aggregates from 30 hours ago before and after ID resumption"]
async fn live_bootstrap_resumes_an_older_aggregate_gap() {
    let dir = tempdir().unwrap();
    let mut config = subscription();
    config["feed"] = json!("agg_trades");
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":config,"enabled":false}]).to_string(),
    )
    .unwrap();
    let client = Client::open(dir.path()).await;
    let start = (now_ms() / 60_000 - 30 * 60) * 60_000;
    let end = start + 60_000;
    let plan = client.get(&format!(
        "/subscriptions/binance-futures-SOLUSDT-agg_trades/bootstrap?from_ms={start}&to_ms={end}"
    )).await;
    assert_eq!(plan["recent_fallbacks"].as_array().unwrap().len(), 1);
    let range = &plan["recent_fallbacks"][0];
    assert_eq!(range["from_ms"], start);
    assert_eq!(range["to_ms"], end);
    assert_eq!(range["source"], "recent");
    assert_eq!(plan["recent_limits"]["supports_after_id"], true);
    let path = format!(
        "/history/download?exchange=binance&market=futures&symbol=SOLUSDT&feed=agg_trades&source=recent&from_ms={start}&to_ms={end}"
    );
    let read = async |query: &str| {
        let response = client.call(Method::GET, query, None, 200).await;
        let headers = response.headers().clone();
        let gzip = bytes(response).await;
        let mut lines = String::new();
        MultiGzDecoder::new(gzip.as_ref())
            .read_to_string(&mut lines)
            .unwrap();
        let records = lines
            .lines()
            .map(|line| {
                let mut trade: Value = serde_json::from_str(line).unwrap();
                trade.as_object_mut().unwrap().remove("received_ms");
                trade
            })
            .collect::<Vec<_>>();
        assert_eq!(headers["x-history-rows"], records.len().to_string());
        if records.is_empty() {
            assert!(!headers.contains_key("x-history-first-ms"));
            assert!(!headers.contains_key("x-history-last-ms"));
        }
        match headers["x-history-stop-reason"].to_str().unwrap() {
            "row_limit" | "page_limit" => {
                assert_eq!(
                    headers["x-history-next-after-id"],
                    records.last().unwrap()["id"].to_string()
                );
            }
            "source_exhausted" | "range_end" => {
                assert!(!headers.contains_key("x-history-next-after-id"))
            }
            reason => panic!("Unexpected stop reason {reason}"),
        }
        records
    };
    let trades = read(&path).await;
    assert!(trades.len() >= 2);
    let cut = trades.len() / 2;
    let id = trades[cut - 1]["id"].as_u64().unwrap();
    let resumed = read(&format!("{path}&after_id={id}")).await;
    assert_eq!(resumed[0]["id"], id + 1);
    if trades.len() < plan["recent_limits"]["max_rows"].as_u64().unwrap() as usize {
        assert_eq!(resumed.len(), trades.len() - cut);
        let last = trades.last().unwrap()["id"].as_u64().unwrap();
        assert!(read(&format!("{path}&after_id={last}")).await.is_empty());
    }
    assert_eq!(resumed[..trades.len() - cut], trades[cut..]);

    // The prepared continuation must keep the same control metadata across
    // a queue restart, including a cap that is independent of ID continuity.
    let request = json!({
        "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
        "feed":"agg_trades", "source":"recent", "from_ms":start, "to_ms":end,
        "after_id":id,
    });
    let job = json_body(client.call(Method::POST, JOBS, Some(request), 202).await).await;
    let job_path = format!("{JOBS}/{}", job["id"].as_str().unwrap());
    let ready = timeout(Duration::from_secs(120), async {
        loop {
            let job = client.get(&job_path).await;
            match job["state"].as_str() {
                Some("ready") => break job,
                Some("running" | "queued") => sleep(Duration::from_millis(100)).await,
                _ => panic!("Aggregate continuation failed: {job}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(ready["rows"], resumed.len());
    assert!(ready["stop_reason"].is_string());
    client.close().await;
    let client = Client::open(dir.path()).await;
    let saved = client.get(&job_path).await;
    for key in ["stop_reason", "id_gap", "next_after_id", "coverage", "rows"] {
        assert_eq!(saved[key], ready[key]);
    }
    let response = client
        .call(Method::GET, &format!("{job_path}/download"), None, 200)
        .await;
    let headers = response.headers();
    assert_eq!(
        headers["x-history-stop-reason"],
        saved["stop_reason"].as_str().unwrap()
    );
    assert_eq!(headers["x-history-rows"], resumed.len().to_string());
    assert_eq!(
        headers["x-history-coverage"],
        saved["coverage"].as_str().unwrap()
    );
    assert_eq!(
        headers
            .get("x-history-next-after-id")
            .map(|v| v.to_str().unwrap()),
        saved["next_after_id"].as_str()
    );
    assert_eq!(
        headers.contains_key("x-history-id-gap"),
        saved["id_gap"] == true
    );
    assert_eq!(
        bytes(response).await.len(),
        saved["bytes"].as_u64().unwrap() as usize
    );
    println!(
        "Verified {} USD-M trades, resumed after {id} with {} rows",
        trades.len(),
        resumed.len()
    );
    client.close().await;
}

#[tokio::test]
async fn candle_catalog_includes_market_intervals_and_rejects_invalid_options() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let catalog = client.get("/history/sources").await;
    let pairs = catalog["sources"].as_array().unwrap();
    assert_eq!(pairs.len(), 20);
    for pair in pairs {
        for option in pair["options"].as_array().unwrap() {
            let recent = option["source"] == "recent";
            assert_eq!(option.get("recent_limits").is_some(), recent);
            if recent {
                let limits = &option["recent_limits"];
                let paged = pair["exchange"] == "binance" && option["feed"] == "agg_trades";
                assert_eq!(limits["supports_after_id"], paged);
                if paged {
                    assert_eq!(limits["max_rows"], 4000);
                }
                if pair["exchange"] == "mexc" && option["feed"] == "agg_trades" {
                    assert_eq!(limits["max_request_ms"], 3_600_000);
                }
            }
        }
        let option = pair["options"]
            .as_array()
            .unwrap()
            .iter()
            .find(|o| o["feed"] == "kline")
            .unwrap();
        assert_eq!(option["source"], "samples");
        assert_eq!(option["period"], "range");
        assert_eq!(option["max_days"], 31);
        assert_eq!(option["schema_version"], 2);
        assert!(
            option["kline_intervals"]
                .as_array()
                .unwrap()
                .iter()
                .any(|i| i == "1m")
        );
    }
    let query = "exchange=binance&market=spot&symbol=BTCUSDT&feed=kline&source=samples&from_ms=1746403200000&to_ms=1746489600000";
    client
        .call(
            Method::GET,
            &format!("/history/archives?{query}"),
            None,
            400,
        )
        .await;
    client
        .call(
            Method::GET,
            &format!("/history/download?{query}&kline_interval=7m"),
            None,
            400,
        )
        .await;
    let mut data = request("sequential");
    data["kline_interval"] = json!("5m");
    client.call(Method::POST, JOBS, Some(data), 400).await;
    assert_eq!(client.get(JOBS).await["jobs"], json!([]));
    client.close().await;
}

#[tokio::test]
#[ignore = "Pauses a real Binance Futures Kline export and resumes across a restart"]
async fn live_history_klines_cross_pages_and_survive_restart() {
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let start = MIDNIGHT + 1;
    let end = MIDNIGHT + 5_001 * 60_000;
    let data = json!({
        "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
        "feed":"kline", "source":"samples", "kline_interval":"1m",
        "from_ms":start, "to_ms":end, "priority":"low"
    });
    let job = json_body(client.call(Method::POST, JOBS, Some(data), 202).await).await;
    let path = format!("{JOBS}/{}", job["id"].as_str().unwrap());
    let next_ms = timeout(Duration::from_secs(120), async {
        loop {
            let job = client.get(&path).await;
            assert!(
                matches!(job["state"].as_str(), Some("running" | "queued")),
                "{job}"
            );
            if let Some(next) = job["checkpoint_next_ms"].as_u64() {
                break next;
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("Waiting for the first committed Kline member");
    client
        .call(Method::POST, &format!("{path}/pause"), None, 200)
        .await;
    client.close().await;
    let client = Client::open(dir.path()).await;
    let paused = client.get(&path).await;
    assert_eq!(paused["state"], "paused");
    assert_eq!(paused["checkpoint_next_ms"], next_ms);
    assert_eq!(paused["rows"], (next_ms - MIDNIGHT) / 60_000 - 1);
    assert!(paused["bytes"].as_u64().unwrap() > 0);
    client
        .call(Method::POST, &format!("{path}/resume"), None, 200)
        .await;
    let ready = timeout(Duration::from_secs(120), async {
        loop {
            let job = client.get(&path).await;
            match job["state"].as_str() {
                Some("ready") => break job,
                Some("running" | "queued") => sleep(Duration::from_millis(200)).await,
                _ => panic!("Kline export failed: {job}"),
            }
        }
    })
    .await
    .expect("Waiting for Binance Futures");
    assert_eq!(ready["kline_interval"], "1m");
    assert_eq!(ready["rows"], 5_000);
    assert!(ready.get("checkpoint_next_ms").is_none());
    assert_eq!(ready["missing_bars"], 0);
    assert!(ready["downloaded_bytes"].as_u64().unwrap() > 0);
    client.close().await;
    let client = Client::open(dir.path()).await;
    let saved = client.get(&path).await;
    for key in ["kline_interval", "rows", "missing_bars", "state", "bytes"] {
        assert_eq!(saved[key], ready[key]);
    }
    let response = client
        .call(Method::GET, &format!("{path}/download"), None, 200)
        .await;
    assert_eq!(response.headers()["x-history-missing"], "0");
    assert_eq!(response.headers()["x-history-rows"], "5000");
    let gz = bytes(response).await;
    let mut text = String::new();
    MultiGzDecoder::new(gz.as_ref())
        .read_to_string(&mut text)
        .unwrap();
    let times: Vec<_> = text
        .lines()
        .map(|s| {
            let row = serde_json::from_str::<Record>(s).unwrap();
            row.validate_history(Feed::Kline).unwrap();
            row.source_ms().unwrap()
        })
        .collect();
    assert_eq!(
        times,
        ((MIDNIGHT + 60_000)..end)
            .step_by(60_000)
            .collect::<Vec<_>>()
    );
    client.close().await;
}

#[tokio::test]
async fn archive_checks_require_compatible_sealed_data_and_explicit_valid_bounds() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([
            {"config":subscription(),"enabled":false},
            {"config":{"exchange":"bybit","market":"spot","symbol":"SOLUSDT","feed":"trades",
                "interval_minutes":15,"retention_hours":48},"enabled":false}
        ])
        .to_string(),
    )
    .unwrap();
    let client = Client::open(dir.path()).await;
    let path = format!("/subscriptions/{ID}/archive-check");
    let incompatible = "/subscriptions/bybit-spot-SOLUSDT-trades/archive-check";
    assert_eq!(client.get(&path).await["state"], "unchecked");
    assert_eq!(client.get(incompatible).await["state"], "unverifiable");
    client
        .call(Method::POST, incompatible, Some(json!({})), 409)
        .await;
    for body in [
        json!({"from_ms":MIDNIGHT}),
        json!({"to_ms":MIDNIGHT,"from_ms":MIDNIGHT}),
        json!({"from_ms":MIDNIGHT,"to_ms":MIDNIGHT+86_400_001}),
        json!({"unknown":true}),
    ] {
        client.call(Method::POST, &path, Some(body), 400).await;
    }
    client.call(Method::POST, &path, Some(json!({})), 409).await;
    assert_eq!(client.get(JOBS).await["jobs"], json!([]));
    client.close().await;
}

#[tokio::test]
async fn archive_check_support_follows_okx_feed_and_quote_restrictions() {
    let dir = tempdir().unwrap();
    let mut saved = Vec::new();
    let mut cases = Vec::new();
    for market in ["spot", "futures"] {
        for (symbol, feed, supported) in [
            ("BTCUSDT", "trades", true),
            ("BTCUSDT", "agg_trades", false),
            ("BTCUSDC", "trades", false),
        ] {
            let mut config = subscription();
            config["exchange"] = json!("okx");
            config["market"] = json!(market);
            config["symbol"] = json!(symbol);
            config["feed"] = json!(feed);
            saved.push(json!({"config":config,"enabled":false}));
            cases.push((
                format!("/subscriptions/okx-{market}-{symbol}-{feed}/archive-check"),
                supported,
            ));
        }
    }
    fs::write(
        dir.path().join("subscriptions.json"),
        serde_json::to_vec(&saved).unwrap(),
    )
    .unwrap();
    let client = Client::open(dir.path()).await;
    for (path, supported) in cases {
        let report = client.get(&path).await;
        assert_eq!(report["supported"], supported, "{path}");
        if supported {
            assert_eq!(report["state"], "unchecked");
        } else {
            assert_eq!(report["state"], "unverifiable");
            client.call(Method::POST, &path, Some(json!({})), 409).await;
        }
    }
    assert_eq!(client.get(JOBS).await["jobs"], json!([]));
    client.close().await;
}

#[tokio::test]
#[ignore = "Downloads public Binance Vision trades and compares them with sealed receipt files"]
async fn live_archive_check_detects_an_omitted_trade_and_invalidates_after_clear() {
    use crate::{
        model::{IdPolicy, Trade},
        storage::Store,
    };
    let dir = tempdir().unwrap();
    let client = Client::open(dir.path()).await;
    let range = json!({"from_ms":MIDNIGHT,"to_ms":MIDNIGHT+60_000});
    let mut query = request("sequential");
    query["from_ms"] = json!(MIDNIGHT);
    query["feed"] = json!("trades");
    let job = json_body(client.call(Method::POST, JOBS, Some(query), 202).await).await;
    let path = format!("{JOBS}/{}", job["id"].as_str().unwrap());
    timeout(Duration::from_secs(120), async {
        loop {
            let state = client.get(&path).await;
            match state["state"].as_str() {
                Some("ready") => break,
                Some("running" | "queued") => sleep(Duration::from_millis(200)).await,
                _ => panic!("History failed {state}"),
            }
        }
    })
    .await
    .unwrap();
    let compressed = bytes(
        client
            .call(Method::GET, &format!("{path}/download"), None, 200)
            .await,
    )
    .await;
    let mut raw = String::new();
    MultiGzDecoder::new(&compressed[..])
        .read_to_string(&mut raw)
        .unwrap();
    let trades: Vec<Trade> = raw
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(trades.len() >= 3);
    client.close().await;
    let cfg: Subscription = serde_json::from_value(subscription()).unwrap();
    let base = trades[0].received_ms / cfg.interval_ms() * cfg.interval_ms();
    let root = dir.path().join("streams").join(ID);
    fs::create_dir_all(&root).unwrap();
    let mut store = Store::open(&root, &cfg, base, IdPolicy::Sequential).unwrap();
    for (i, row) in trades.iter().enumerate() {
        if i != 1 {
            assert!(store.append(row).unwrap())
        }
    }
    store
        .tick(trades.last().unwrap().received_ms + cfg.interval_ms())
        .unwrap();
    drop(store);
    fs::write(
        dir.path().join("subscriptions.json"),
        json!([{"config":cfg,"enabled":false}]).to_string(),
    )
    .unwrap();
    let client = Client::open(dir.path()).await;
    let endpoint = format!("/subscriptions/{ID}/archive-check");
    let check = json_body(client.call(Method::POST, &endpoint, Some(range), 202).await).await;
    assert_eq!(check["job_id"], job["id"]);
    let result = timeout(Duration::from_secs(15), async {
        loop {
            let r = client.get(&endpoint).await;
            if !matches!(r["state"].as_str(), Some("queued" | "checking")) {
                break r;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(result["state"], "incomplete", "{result}");
    assert_eq!(result["counts"]["missing"], 1);
    assert_eq!(result["counts"]["matched"], trades.len() - 1);
    client
        .call(Method::DELETE, &format!("/cache/{ID}"), None, 204)
        .await;
    assert_eq!(client.get(&endpoint).await["state"], "stale");
    client.close().await;
}

#[tokio::test]
async fn saved_quality_is_separate_from_download_status_and_never_trusts_changed_bytes() {
    let dir = tempdir().unwrap();
    let captures: Value =
        serde_json::from_str(include_str!("../../../web/history-schemas.json")).unwrap();
    let capture = &captures["binance.futures.kline.samples"]["example"];
    let bar: Value = serde_json::from_str(capture["row"].as_str().unwrap()).unwrap();
    let start = bar["open_ms"].as_u64().unwrap();
    let end = bar["close_ms"].as_u64().unwrap() + 1;
    let key = format!(
        "binance-futures-{}-kline-1m-samples-{start}-{end}-v2",
        capture["symbol"].as_str().unwrap()
    );
    let series = dir.path().join("exports").join(&key);
    save_inventory_row(&series, start, end, &bar, 2);
    let path = format!("/history/series/{key}/quality");
    let mut client = Client::open(dir.path()).await;
    assert_eq!(client.get(&path).await["status"], "unchecked");
    let report = json_body(client.call(Method::POST, &path, None, 200).await).await;
    assert_eq!(report["status"], "complete");
    assert_eq!(report["available"], 1);
    assert_eq!(report["gaps"], json!([]));
    let reader = client.issue("/reader-token").await;
    let admin = std::mem::replace(&mut client.token, reader);
    assert_eq!(client.get(&path).await, report);
    client.call(Method::POST, &path, None, 403).await;
    client.token = admin;
    client.close().await;
    let client = Client::open(dir.path()).await;
    assert_eq!(client.get(&path).await, report);
    let body = series.join(start.to_string()).join("data.ndjson.gz");
    let mut bytes = fs::read(&body).unwrap();
    bytes[4] ^= 1; // gzip header timestamp, same length and decoded rows
    let replacement = body.with_extension("new");
    fs::write(&replacement, &bytes).unwrap();
    fs::rename(replacement, &body).unwrap();
    assert_eq!(client.get(&path).await["status"], "unchecked");
    let corrupt = json_body(client.call(Method::POST, &path, None, 200).await).await;
    assert_eq!(corrupt["status"], "corrupted");
    let listed = client.get("/history/series").await;
    assert_eq!(listed["series"][0]["complete"], true);
    assert_eq!(listed["series"][0]["quality"]["status"], "corrupted");
    assert_eq!(fs::read(&body).unwrap(), bytes);
    client.close().await;
}

#[tokio::test]
async fn saved_quality_does_not_attribute_unfinished_downloads_to_the_exchange() {
    let dir = tempdir().unwrap();
    let captures: Value =
        serde_json::from_str(include_str!("../../../web/history-schemas.json")).unwrap();
    let capture = &captures["binance.futures.open_interest.archive"]["example"];
    let row: Value = serde_json::from_str(capture["row"].as_str().unwrap()).unwrap();
    let start = row["source_ms"].as_u64().unwrap();
    let end = start + 600_000;
    let key = format!(
        "binance-futures-{}-open_interest-archive-{start}-{end}-v2",
        capture["symbol"].as_str().unwrap()
    );
    let series = dir.path().join("exports").join(&key);
    save_inventory_row(&series, start, start + 300_000, &row, 2);
    let client = Client::open(dir.path()).await;
    let path = format!("/history/series/{key}/quality");
    let report = json_body(client.call(Method::POST, &path, None, 200).await).await;
    assert_eq!(report["status"], "unchecked");
    assert_eq!(report["expected"], 2);
    assert_eq!(report["coverage_percent"], 50.0);
    assert_eq!(report["source_missing"], 0);
    assert_eq!(report["unverified"], 1);
    assert_eq!(
        report["gaps"],
        json!([{"reason":"not_downloaded","from_ms":start+300_000,"to_ms":end,"missing":1}])
    );
    assert!(
        client.get(JOBS).await["jobs"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    client.close().await;
}
