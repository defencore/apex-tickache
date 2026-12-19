//! One keyless REST request per page. Missing IDs stay missing when the
//! selected endpoint cannot return them. Aggregates never stand in for fills.
use super::{Binance, check_amount, deserialize_ms, pace, recent, validate_page};
use crate::model::{Feed, Market, Subscription, Trade, TradeId, normalize_symbol, now_ms};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::time::Duration;

const SPOT_HISTORY: &str = "https://api.binance.com/api/v3/historicalTrades";
const SPOT_AGG: &str = "https://data-api.binance.vision/api/v3/aggTrades";
const FUTURES_AGG: &str = "https://fapi.binance.com/fapi/v1/aggTrades";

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
        (Market::Futures, Feed::Trades) => recent::RECENT,
        (Market::Futures, Feed::AggTrades) => FUTURES_AGG,
        _ => anyhow::bail!("Binance recovery requires a trade feed"),
    };
    // USD-M historicalTrades requires an API key. Only the tail of
    // recent trades is accessible without credentials.
    let (url, limit) = if market == Market::Futures && feed == Feed::Trades {
        let limit = recent::MAX_PAGE;
        (format!("{endpoint}?symbol={symbol}&limit={limit}"), limit)
    } else {
        let limit = (last - first + 1) as usize;
        (
            format!("{endpoint}?symbol={symbol}&fromId={first}&limit={limit}"),
            limit,
        )
    };

    // Across all recovery jobs, reserve at most 3750 Spot and 600 USD-M
    // weight/minute. Live USD-M polling retains its separate 1500 budget.
    let spacing = match market {
        Market::Spot => Duration::from_millis(400),
        Market::Futures => Duration::from_secs(2),
    };
    pace(&client.state(market).next_recovery, spacing).await;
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
            check_amount(&row.p)?;
            check_amount(&row.q)?;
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

    #[tokio::test]
    #[ignore = "Queries live Binance USD-M SOLUSDT aggregates twice, including recovery by ID"]
    async fn live_aggregate_backfill_roundtrip() -> Result<()> {
        use crate::model::Exchange;

        let client = Binance::new()?;
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::AggTrades,
            interval_minutes: 15,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        };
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
