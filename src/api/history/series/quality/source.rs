//! A gap is attributed to a venue only after checking that venue again.
//! Never satisfy a probe from a cached archive or an existing export.
use crate::{
    api::{
        ApiError, App,
        history::{Client, client, queue::Permit},
    },
    exchange::{
        PageInput,
        archives::{DAY, Kind, Priority, Request},
        kline::History,
        vision,
    },
    model::{Feed, Market, candle_ms, now_ms},
};
use anyhow::{Context, Result, anyhow, ensure};
use sha2::{Digest, Sha256};
use std::io::{Cursor, Read};

const FIVE_MINUTES: u64 = 300_000;

fn unavailable(error: ApiError) -> anyhow::Error {
    anyhow!("{}", error.1)
}

pub(super) async fn probe(app: &App, request: &Request, start: u64, end: u64) -> Result<Vec<u64>> {
    let now = now_ms();
    ensure!(
        start < end && end <= now && end - start <= DAY,
        "Invalid source check range"
    );
    let mut q = request.clone();
    q.priority = Priority::Low;
    q.from_ms = start;
    q.to_ms = Some(end);
    let limits = app.history.ranges.get();
    let candle = match (q.feed, q.source) {
        (Feed::OpenInterest, Some(Kind::Archive))
            if q.exchange == "binance" && q.market == Market::Futures =>
        {
            None
        }
        (Feed::Kline, Some(Kind::Samples)) => {
            let step = candle_ms(q.kline_interval.as_deref().context("Missing interval")?)?;
            ensure!(
                start.is_multiple_of(step) && end.is_multiple_of(step),
                "Unaligned gap"
            );
            // A sparse REST response can also mean a listing boundary,
            // retention cut or truncated page. Ask for both adjacent bars.
            if end - start + 2 * step <= limits.kline_days * DAY {
                q.from_ms = start.saturating_sub(step).max(1_483_228_800_000);
                q.to_ms = Some((end + step).min(now / step * step));
            }
            Some(step)
        }
        _ => anyhow::bail!("No independent source check for this stream"),
    };
    let plan = q.plan_with_limits(now, limits)?;
    // A direct permit participates in normal preemption, input pacing and
    // live pressure control. Its lease removes the entry even on timeout.
    let slot = app.history.submit(&plan, true).map_err(unavailable)?;
    let job = &slot.job;
    let _guard = job.cancel.clone().drop_guard();
    slot.wait(app, &app.stop).await.map_err(unavailable)?;
    let run = async {
        if let Some(step) = candle {
            return candles(app, &slot, start, end, step).await;
        }
        let [file] = plan.archives.as_slice() else {
            anyhow::bail!("Expected one metrics day");
        };
        ensure!(file.end_ms <= now, "Unfinished metrics day");
        let client = client(&app.history).map_err(unavailable)?;
        let check = file
            .checksum_url
            .as_deref()
            .context("Missing checksum URL")?;
        let checksum = fetch(&client, &slot, check, 1024).await?;
        let zip = fetch(&client, &slot, &file.url, 256 << 10).await?;
        let filename = file
            .url
            .rsplit('/')
            .next()
            .context("Missing metrics filename")?
            .to_owned();
        let date = file.start_ms;
        let symbol = plan.instrument;
        let mut cpu = job.cpu_budget_with_cancel(app.stop.clone());
        tokio::task::spawn_blocking(move || {
            let mut samples = metrics(&zip, &checksum, &filename, &symbol, date)?;
            samples.retain(|t| (start..end).contains(t));
            cpu.pace();
            Ok(samples)
        })
        .await?
    };
    tokio::select! {
        biased;
        _ = app.stop.cancelled() => anyhow::bail!("Service stopping"),
        _ = job.cancel.cancelled() => anyhow::bail!("Source check cancelled"),
        result = run => result,
    }
}

async fn candles(app: &App, slot: &Permit, start: u64, end: u64, step: u64) -> Result<Vec<u64>> {
    let q = &slot.job.request;
    let mut history = History::new(
        app.engine
            .history_adapter(&q.exchange)
            .context("Unknown venue")?,
        slot,
        &q.exchange,
        q.market,
        &q.symbol,
        q.kline_interval.as_deref().context("Missing interval")?,
        q.window(),
    )
    .await?;
    ensure!(history.remaining() == q.window(), "Changed candle range");
    let mut found = Vec::new();
    while let Some(page) = history.next().await? {
        ensure!(!page.is_empty(), "Empty candle page is inconclusive");
        for row in page {
            let time = row.source_ms.context("Missing candle time")?;
            ensure!(
                found.last().is_none_or(|&prev| prev < time),
                "Unordered candle page"
            );
            found.push(time);
        }
    }
    confirmed(found, start, end, step)
}

fn confirmed(mut found: Vec<u64>, start: u64, end: u64, step: u64) -> Result<Vec<u64>> {
    // Positive matches stand alone. Treat absence as evidence only if
    // real candles bracket every missing opening on both sides.
    let before = found.first().is_some_and(|&t| t < start);
    let after = found.last().is_some_and(|&t| t >= end);
    found.retain(|t| (start..end).contains(t));
    ensure!(
        found.len() as u64 == (end - start) / step || (before && after),
        "No candles bracketing gap"
    );
    Ok(found)
}

async fn fetch(client: &Client, slot: &Permit, url: &str, max: usize) -> Result<Vec<u8>> {
    let _host = client.acquire(url, &slot.job).await.map_err(unavailable)?;
    let mut response = client
        .http
        .get(url)
        .header(reqwest::header::ACCEPT_ENCODING, "identity")
        .send()
        .await?;
    client
        .limits
        .observe(&response)
        .await
        .map_err(unavailable)?;
    ensure!(
        response.status() == reqwest::StatusCode::OK,
        "Metrics source unavailable"
    );
    ensure!(
        response.content_length().is_none_or(|n| n <= max as u64),
        "Metrics file too large"
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(chunk.len() <= max - bytes.len(), "Metrics file too large");
        slot.job.charge(chunk.len() as u64).await;
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn metrics(
    zip: &[u8],
    checksum: &[u8],
    filename: &str,
    symbol: &str,
    date: u64,
) -> Result<Vec<u64>> {
    let mut fields = std::str::from_utf8(checksum)?.split_ascii_whitespace();
    ensure!(
        fields
            .next()
            .is_some_and(|v| v.eq_ignore_ascii_case(&format!("{:x}", Sha256::digest(zip))))
            && fields
                .next()
                .is_some_and(|v| v.trim_start_matches('*') == filename)
            && fields.next().is_none(),
        "Metrics archive checksum mismatch"
    );
    let mut archive = zip::ZipArchive::new(Cursor::new(zip))?;
    ensure!(archive.len() == 1, "Expected one metrics CSV");
    let csv = archive.by_index(0)?;
    const MAX_CSV: u64 = 512 << 10;
    let size = csv.size();
    ensure!(
        csv.is_file() && csv.name().ends_with(".csv") && size <= MAX_CSV,
        "Invalid metrics member"
    );
    let mut text = String::new();
    // Read through EOF for the ZIP CRC check; also bound dishonest lengths.
    csv.take(MAX_CSV + 1).read_to_string(&mut text)?;
    ensure!(text.len() as u64 == size, "Truncated metrics CSV");
    let mut times = Vec::new();
    let now = now_ms();
    for (i, line) in text.lines().enumerate() {
        ensure!(i < 289 && line.len() <= 4096, "Unexpected metrics cadence");
        if let Some(row) = vision::parse(line, i == 0, Feed::OpenInterest, symbol, now)? {
            let time = row.source_ms.context("Missing metrics timestamp")?;
            ensure!(
                (date..date + DAY).contains(&time) && time.is_multiple_of(FIVE_MINUTES),
                "Unexpected metrics timestamp"
            );
            times.push(time);
        }
    }
    // The Binance daily archive is not necessarily ordered.
    times.sort_unstable();
    ensure!(
        !times.is_empty() && times.windows(2).all(|p| p[0] != p[1]),
        "Empty or duplicate metrics timestamps"
    );
    Ok(times)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn reject_truncated_or_unbracketed_candle_evidence() -> Result<()> {
        // UTC openings around the 29 August 2025 SOLUSDT pause.
        let start = 1_756_448_400_000;
        let step = FIVE_MINUTES;
        let before = start - step;
        let end = start + 3 * step;
        let check = |t| confirmed(t, start, end, step);
        assert!(check(vec![]).is_err());
        assert!(check(vec![before, start]).is_err());
        assert!(check(vec![start + step, end]).is_err());
        assert!(check(vec![before, end])?.is_empty());
        assert_eq!(check(vec![before, start + step, end])?, [start + step]);
        assert_eq!(check(vec![start, start + step, start + 2 * step])?.len(), 3);
        Ok(())
    }

    #[test]
    fn verify_vision_digest_member_symbol_and_timestamp() -> Result<()> {
        let catalog: serde_json::Value =
            serde_json::from_slice(include_bytes!("../../../../../web/history-schemas.json"))?;
        let example = &catalog["binance.futures.open_interest.archive"]["example"];
        let raw = example["original"].as_str().unwrap();
        let row: serde_json::Value = serde_json::from_str(example["row"].as_str().unwrap())?;
        let ts = row["source_ms"].as_u64().unwrap();
        let date = ts - ts % DAY;
        let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
        archive.start_file("metrics.csv", zip::write::SimpleFileOptions::default())?;
        writeln!(archive, "{raw}")?;
        let zip = archive.finish()?.into_inner();
        let sha = format!("{:x}  metrics.zip\n", Sha256::digest(&zip));
        let check = |bytes, name, symbol, date| metrics(bytes, sha.as_bytes(), name, symbol, date);
        assert_eq!(check(&zip, "metrics.zip", "SOLUSDT", date)?, [ts]);
        assert!(check(&zip, "other.zip", "SOLUSDT", date).is_err());
        assert!(check(&zip, "metrics.zip", "BTCUSDT", date).is_err());
        assert!(check(&zip, "metrics.zip", "SOLUSDT", date + DAY).is_err());
        assert!(check(&zip[..zip.len() - 1], "metrics.zip", "SOLUSDT", date).is_err());
        Ok(())
    }
}
