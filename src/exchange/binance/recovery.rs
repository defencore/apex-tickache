//! One keyless REST request per page. Missing IDs stay missing when the
//! selected endpoint cannot return them. Aggregates never stand in for fills.
use super::{Binance, check_trade_amount, deserialize_ms, recent, validate_page};
use crate::model::{Feed, Market, Subscription, Trade, TradeId, normalize_symbol, now_ms};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::time::{Duration, Instant};

const SPOT_HISTORY: &str = "https://api.binance.com/api/v3/historicalTrades";
const SPOT_RECENT: &str = "https://data-api.binance.vision/api/v3/trades";
const SPOT_AGG: &str = "https://data-api.binance.vision/api/v3/aggTrades";
const FUTURES_AGG: &str = "https://fapi.binance.com/fapi/v1/aggTrades";

// Across all recovery jobs, reserve at most 3750 Spot and 600 USD-M
// weight/minute. Live USD-M polling retains its separate 1500 budget.
fn spacing(market: Market) -> Duration {
    match market {
        Market::Spot => Duration::from_millis(400),
        Market::Futures => Duration::from_secs(2),
    }
}

// A stalled WebSocket can still answer pings. Ask for one fully validated
// native trade, without enqueueing it or taking a place in the recovery FIFO.
pub(super) async fn head(
    client: &Binance,
    config: &Subscription,
) -> Result<Option<crate::model::TradeKey>> {
    let endpoint = match (config.market, config.feed) {
        (Market::Spot, Feed::Trades) => SPOT_RECENT,
        (Market::Spot, Feed::AggTrades) => SPOT_AGG,
        (Market::Futures, Feed::AggTrades) => FUTURES_AGG,
        _ => return Ok(None),
    };
    let symbol = &config.symbol;
    ensure!(
        normalize_symbol(symbol)? == *symbol,
        "Expected a canonical Binance symbol"
    );
    let budget = client.state(config.market);
    {
        let Ok(mut next) = budget.next_recovery.try_lock() else {
            return Ok(None);
        };
        let now = Instant::now();
        if *next > now || budget.cooldown.until().is_some() {
            return Ok(None);
        }
        *next = now + spacing(config.market);
    }
    let url = format!("{endpoint}?symbol={symbol}&limit=1");
    let body = client.get(config.market, &url, 4096).await?;
    let rows = if config.feed == Feed::Trades {
        recent::recover(&body, 1, 0, u64::MAX, now_ms())?
    } else {
        aggregates(&body, 1, 0, u64::MAX, now_ms())?
    };
    Ok(rows.first().map(Trade::key))
}

// USD-M historicalTrades requires credentials. Keep the complete, validated
// recent response so the worker can establish a real lower bound for retry.
pub(super) async fn tail(client: &Binance, config: &Subscription) -> Result<Vec<Trade>> {
    ensure!(
        config.market == Market::Futures
            && config.feed == Feed::Trades
            && normalize_symbol(&config.symbol)? == config.symbol,
        "Expected a canonical Binance USD-M individual trade stream"
    );
    let limit = recent::MAX_PAGE;
    let url = format!("{}?symbol={}&limit={limit}", recent::RECENT, config.symbol);
    let state = client.state(config.market);
    state
        .cooldown
        .pace(&state.next_recovery, spacing(config.market))
        .await?;
    let body = client.get(config.market, &url, 512 << 10).await?;
    let received_ms = now_ms();
    tokio::task::spawn_blocking(move || recent::recover(&body, limit, 0, u64::MAX, received_ms))
        .await?
}

pub(super) async fn page(
    client: &Binance,
    config: &Subscription,
    first: u64,
    last: u64,
) -> Result<Vec<Trade>> {
    ensure!(
        first <= last && last - first < recent::MAX_PAGE as u64,
        "A Binance recovery page must span 1 to 1000 IDs"
    );
    let symbol = &config.symbol;
    ensure!(
        normalize_symbol(symbol)? == *symbol,
        "Expected a canonical Binance symbol"
    );
    let market = config.market;
    let feed = config.feed;
    let endpoint = match (market, feed) {
        (Market::Spot, Feed::Trades) => SPOT_HISTORY,
        (Market::Spot, Feed::AggTrades) => SPOT_AGG,
        (Market::Futures, Feed::Trades) => {
            let mut rows = tail(client, config).await?;
            rows.retain(|row| {
                row.id
                    .number()
                    .is_some_and(|id| (first..=last).contains(&id))
            });
            return Ok(rows);
        }
        (Market::Futures, Feed::AggTrades) => FUTURES_AGG,
        _ => anyhow::bail!("Binance recovery requires a trade feed"),
    };
    let limit = (last - first + 1) as usize;
    let url = format!("{endpoint}?symbol={symbol}&fromId={first}&limit={limit}");

    let state = client.state(market);
    state
        .cooldown
        .pace(&state.next_recovery, spacing(market))
        .await?;
    let body = client.get(market, &url, 512 << 10).await?;
    let received_ms = now_ms();
    tokio::task::spawn_blocking(move || {
        if feed == Feed::Trades {
            recent::recover(&body, limit, first, last, received_ms)
        } else {
            aggregates(&body, limit, first, last, received_ms)
        }
    })
    .await?
}

#[derive(Deserialize)]
struct Aggregate {
    a: u64,
    f: u64,
    l: u64,
    p: String,
    q: String,
    m: bool,
    #[serde(rename = "T", deserialize_with = "deserialize_ms")]
    trade_ms: u64,
}

fn aggregates(
    body: &[u8],
    limit: usize,
    first: u64,
    last: u64,
    received_ms: u64,
) -> Result<Vec<Trade>> {
    let rows: Vec<Aggregate> =
        serde_json::from_slice(body).context("Invalid Binance aggregate history")?;
    validate_page(&rows, limit, |row| row.a)?;
    rows.into_iter()
        .filter(|row| (first..=last).contains(&row.a))
        .map(|row| {
            ensure!(row.f <= row.l, "Invalid Binance aggregate trade range");
            check_trade_amount(&row.p)?;
            check_trade_amount(&row.q)?;
            Ok(Trade {
                id: TradeId::Numeric(row.a),
                recovered: true,
                quantity_unit: None,
                trade_count: None,
                price: row.p,
                quantity: row.q,
                quote_quantity: None,
                is_rpi_trade: None,
                buyer_maker: row.m,
                trade_ms: row.trade_ms,
                event_ms: None,
                received_ms,
                first_id: Some(row.f),
                last_id: Some(row.l),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Exchange;

    fn config(market: Market, feed: Feed) -> Subscription {
        Subscription {
            exchange: "binance".into(),
            market,
            symbol: "SOLUSDT".into(),
            feed,
            kline_interval: None,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        }
    }

    #[tokio::test]
    async fn trade_watchdog_yields_to_recovery_and_skips_polling() -> Result<()> {
        let client = Binance::new()?;
        assert!(
            client
                .trade_head(&config(Market::Futures, Feed::Trades))
                .await?
                .is_none()
        );
        for market in [Market::Spot, Market::Futures] {
            let cfg = config(market, Feed::AggTrades);
            let mut next = client.state(market).next_recovery.lock().await;
            let busy =
                tokio::time::timeout(Duration::from_secs(1), client.trade_head(&cfg)).await??;
            assert!(busy.is_none());
            let reserved = Instant::now() + spacing(market);
            *next = reserved;
            drop(next);
            assert!(client.trade_head(&cfg).await?.is_none());
            assert_eq!(*client.state(market).next_recovery.lock().await, reserved);
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Queries public Binance trade heads and checks the native IDs"]
    async fn live_trade_watchdog_heads() -> Result<()> {
        let client = Binance::new()?;
        for (market, feed) in [
            (Market::Spot, Feed::Trades),
            (Market::Spot, Feed::AggTrades),
            (Market::Futures, Feed::AggTrades),
        ] {
            let cfg = config(market, feed);
            let next = *client.state(market).next_recovery.lock().await;
            tokio::time::sleep_until(next.into()).await;
            let head = client.trade_head(&cfg).await?.context("Empty trade head")?;
            let id = head.id.number().context("Expected a numeric trade ID")?;
            let page = client.backfill(&cfg, id, id).await?;
            ensure!(
                page.len() == 1 && page[0].key() == head,
                "Watchdog and recovery trade keys differ for {}",
                cfg.id()
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Queries live Binance USD-M SOLUSDT aggregates twice, including recovery by ID"]
    async fn live_aggregate_backfill_roundtrip() -> Result<()> {
        let client = Binance::new()?;
        let config = config(Market::Futures, Feed::AggTrades);
        let url = format!("{FUTURES_AGG}?symbol={}&limit=24", config.symbol);
        let body = client.get(config.market, &url, 512 << 10).await?;
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&body)?;
        ensure!(rows.len() >= 4, "Too few recent Binance aggregates");

        // Select interior IDs to check both inclusive bounds independently
        // of trades arriving between the two HTTP requests.
        let expected = &rows[1..rows.len() - 1];
        let first = expected[0]["a"]
            .as_u64()
            .context("Missing starting aggregate ID")?;
        let last = expected[expected.len() - 1]["a"]
            .as_u64()
            .context("Missing ending aggregate ID")?;
        let started_ms = now_ms();
        let recovered = client.backfill(&config, first, last).await?;
        let finished_ms = now_ms();
        ensure!(
            recovered.len() == expected.len(),
            "Recovery returned a different row count"
        );
        for (row, raw) in recovered.iter().zip(expected) {
            ensure!(
                row.id.number() == raw["a"].as_u64()
                    && row.first_id == raw["f"].as_u64()
                    && row.last_id == raw["l"].as_u64(),
                "Recovered aggregate or underlying trade IDs differ"
            );
            ensure!(
                Some(row.price.as_str()) == raw["p"].as_str()
                    && Some(row.quantity.as_str()) == raw["q"].as_str()
                    && Some(row.trade_ms) == raw["T"].as_u64()
                    && Some(row.buyer_maker) == raw["m"].as_bool(),
                "Recovered aggregate data differs"
            );
            ensure!(
                row.recovered
                    && row.event_ms.is_none()
                    && (started_ms..=finished_ms).contains(&row.received_ms),
                "Invalid recovery metadata"
            );
        }
        Ok(())
    }

    #[test]
    fn captured_futures_tail_is_filtered_by_inclusive_raw_id() {
        let pages: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/data/futures-trades.json")).unwrap();
        let page = &pages[0];
        let received_ms = page["received_ms"].as_u64().unwrap();
        let mut rows = page["data"].as_array().unwrap().clone();
        let first = rows[1]["id"].as_u64().unwrap();
        let last = rows[3]["id"].as_u64().unwrap();
        let decode =
            |body: &[u8]| recent::recover(body, recent::MAX_PAGE, first, last, received_ms);
        let trades = decode(&serde_json::to_vec(&rows).unwrap()).unwrap();
        assert_eq!(trades.len(), 3);
        for (trade, raw) in trades.iter().zip(&rows[1..=3]) {
            assert_eq!(trade.id.number(), raw["id"].as_u64());
            assert!(trade.recovered);
            assert_eq!(trade.received_ms, received_ms);
            assert_eq!(trade.trade_ms, raw["time"]);
            assert!(trade.event_ms.is_none());
        }
        rows.reverse();
        assert!(decode(&serde_json::to_vec(&rows).unwrap()).is_err());
    }
}
