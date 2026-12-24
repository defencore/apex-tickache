//! Opt in to an actual UTC rollover with an isolated Binance recorder.
use super::*;
use std::io::Read;

const STREAM: &str = "subscriptions/binance-futures-SOLUSDT-kline-1m";
const MINUTE: u64 = 60_000;

fn clock_ms() -> Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as u64)
}

async fn rows(s: &Service, path: &str, gzip: bool) -> Result<Vec<Value>> {
    let response = s
        .client
        .get(format!("{}/api/v1/{path}", s.address))
        .bearer_auth(s.token())
        .send()
        .await?;
    if !gzip && response.status() == StatusCode::NO_CONTENT {
        return Ok(Vec::new());
    }
    let bytes = response.error_for_status()?.bytes().await?;
    let mut text = String::new();
    if gzip {
        flate2::read::GzDecoder::new(&bytes[..]).read_to_string(&mut text)?;
    } else {
        text.push_str(std::str::from_utf8(&bytes)?);
    }
    Ok(text
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?)
}

#[tokio::test]
#[ignore = "Restarts a private recorder across a real Binance candle close and checks the final OHLCV against History"]
async fn live_kline_restart_at_close() -> Result<()> {
    let mut s = Service::configured(
        "",
        0,
        0,
        &[
            ("TICKACHE_JOURNAL_CODEC", "gzip"),
            ("TICKACHE_COMPACT_SNAPSHOTS", "1"),
        ],
    )
    .await?;
    s.post("subscriptions")
        .json(&json!({
            "exchange":"binance","market":"futures","symbol":"SOLUSDT",
            "feed":"kline","kline_interval":"1m","retention_hours":12
        }))
        .send()
        .await?
        .error_for_status()?;
    let open = format!("{STREAM}/open");
    let deadline = Instant::now() + Duration::from_secs(85);
    let start = loop {
        ensure!(
            Instant::now() < deadline,
            "No provisional candle before rollover"
        );
        let now = clock_ms()?;
        let active = now / MINUTE * MINUTE;
        if now - active < MINUTE - 8_000
            && rows(&s, &open, false)
                .await?
                .iter()
                .any(|r| r["open_ms"] == active && r["closed"] == false)
        {
            break active;
        }
        sleep(Duration::from_secs(1)).await;
    };
    let end = start + MINUTE;
    s.stop().await?;
    let now = clock_ms()?;
    ensure!(now < end, "Missed the intended stop boundary");
    sleep(Duration::from_millis(end + 1000 - now)).await;
    s.process = s.command.spawn()?;
    s.ready().await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let is_final = |r: &&Value| r["open_ms"] == start && r["closed"] == true;
    let final_row = loop {
        ensure!(
            Instant::now() < deadline,
            "No post-restart close for {start}"
        );
        let latest = rows(&s, &open, false).await?;
        if let Some(row) = latest.iter().find(is_final) {
            break row.clone();
        }
        sleep(Duration::from_secs(1)).await;
    };
    let path = format!(
        "history/download?exchange=binance&market=futures&symbol=SOLUSDT&source=samples&feed=kline&kline_interval=1m&from_ms={start}&to_ms={end}"
    );
    let history = rows(&s, &path, true).await?;
    assert_eq!(history.len(), 1);
    for field in [
        "open_ms",
        "close_ms",
        "closed",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "volume_unit",
        "quote_volume",
        "trade_count",
    ] {
        assert_eq!(final_row[field], history[0][field], "{field}");
    }
    s.restart().await?;
    sleep(Duration::from_secs(7)).await;
    assert_eq!(
        rows(&s, &open, false)
            .await?
            .iter()
            .filter(is_final)
            .count(),
        1
    );
    let status = s.get("status").await?;
    let coverage = &status["subscriptions"][0]["kline_coverage"];
    assert_eq!(coverage["missing_intervals"], 0);
    assert_eq!(coverage["last_finalized_open_ms"], start);
    s.stop().await
}
