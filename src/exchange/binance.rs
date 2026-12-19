//! Binance market data only. The REST client, discovery cache and connection
//! budgets are shared between all subscriptions using this adapter.
mod combined;
mod depth;
mod observations;
mod recent;
mod recovery;
#[cfg(test)]
pub(crate) use recent::recorded_trades;
mod socket;

use super::common::{
    CATALOG_TTL, check_amount, deserialize_ms, epoch_ms, fetch, http_client, pace,
};
use crate::engine::Sink;
use crate::model::{Exchange, Feed, Market, Subscription, Trade, normalize_symbol};
use anyhow::{Context, Result, ensure};
use reqwest::Client;
use serde::Deserialize;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Semaphore};

const SPOT_INFO: &str = "https://data-api.binance.vision/api/v3/exchangeInfo?permissions=SPOT&showPermissionSets=false&symbolStatus=TRADING";
const FUTURES_INFO: &str = "https://fapi.binance.com/fapi/v1/exchangeInfo";

struct MarketState {
    catalog: Mutex<Option<(Instant, Vec<String>)>>,
    blocked_until: Mutex<Option<Instant>>,
    next_recovery: Mutex<Instant>,
    depth_joins: Semaphore,
}

impl Default for MarketState {
    fn default() -> Self {
        Self {
            catalog: Mutex::default(),
            blocked_until: Mutex::default(),
            next_recovery: Mutex::new(Instant::now()),
            // One REST seed can be in flight while the next socket connects.
            // Trade backfills use the same pacing clock but need no join slot.
            depth_joins: Semaphore::new(2),
        }
    }
}

pub struct Binance {
    http: Client,
    spot: MarketState,
    futures: MarketState,
    next_poll: Mutex<Instant>,
    next_interest: Mutex<Instant>,
    next_socket: Arc<Mutex<Instant>>,
    combined: combined::Pool,
}

impl Binance {
    pub fn new() -> Result<Self> {
        Ok(Self {
            http: http_client()?,
            spot: MarketState::default(),
            futures: MarketState::default(),
            next_poll: Mutex::new(Instant::now()),
            next_interest: Mutex::new(Instant::now()),
            next_socket: Arc::new(Mutex::new(Instant::now())),
            combined: combined::Pool::default(),
        })
    }

    fn state(&self, market: Market) -> &MarketState {
        match market {
            Market::Spot => &self.spot,
            Market::Futures => &self.futures,
        }
    }

    async fn get(&self, market: Market, url: &str, max_bytes: usize) -> Result<Vec<u8>> {
        fetch(
            self.http.get(url),
            &self.state(market).blocked_until,
            max_bytes,
        )
        .await
    }
}

#[async_trait::async_trait]
impl Exchange for Binance {
    fn polls(&self, market: Market, feed: Feed) -> bool {
        market == Market::Futures && matches!(feed, Feed::Trades | Feed::OpenInterest)
    }

    fn feeds(&self) -> &'static [Feed] {
        &[
            Feed::Trades,
            Feed::AggTrades,
            Feed::OrderBook,
            Feed::Liquidations,
            Feed::OpenInterest,
            Feed::MarkPrice,
        ]
    }
    fn id_policy(&self) -> crate::model::IdPolicy {
        crate::model::IdPolicy::Sequential
    }

    fn stream_limit(&self, market: Market, feed: Feed) -> Option<usize> {
        match (market, feed) {
            // Leave one request per second of headroom for overlap recovery.
            (Market::Futures, Feed::Trades) => Some(4),
            (Market::Futures, Feed::OpenInterest) => Some(12),
            _ => None,
        }
    }

    async fn pairs(&self, market: Market) -> Result<Vec<String>> {
        let mut cache = self.state(market).catalog.lock().await;
        if let Some((updated, symbols)) = cache.as_ref()
            && updated.elapsed() < CATALOG_TTL
        {
            return Ok(symbols.clone());
        }
        let url = match market {
            Market::Spot => SPOT_INFO,
            Market::Futures => FUTURES_INFO,
        };
        let request = self
            .http
            .get(url)
            .header(reqwest::header::ACCEPT_ENCODING, "gzip")
            .timeout(Duration::from_secs(18));
        let body = fetch(request, &self.state(market).blocked_until, 16 << 20).await?;
        // Multi-megabyte catalogs must not stall the WebSocket read loop.
        let symbols = tokio::task::spawn_blocking(move || pairs_from_info(&body, market)).await??;
        *cache = Some((Instant::now(), symbols.clone()));
        Ok(symbols)
    }

    async fn stream(&self, config: &Subscription, sink: &mut Sink) -> Result<()> {
        ensure!(
            normalize_symbol(&config.symbol)? == config.symbol,
            "Expected a canonical Binance symbol"
        );
        match (config.market, config.feed) {
            (Market::Futures, Feed::Trades) => self.poll_trades(&config.symbol, sink).await,
            (Market::Futures, Feed::OpenInterest) => self.poll_interest(&config.symbol, sink).await,
            _ => self.socket(config, sink).await,
        }
    }

    async fn backfill(&self, config: &Subscription, first: u64, last: u64) -> Result<Vec<Trade>> {
        recovery::page(self, config, first, last).await
    }
}

fn validate_page<T>(rows: &[T], limit: usize, id: impl Fn(&T) -> u64) -> Result<()> {
    ensure!(rows.len() <= limit, "Oversized Binance trade page");
    ensure!(
        rows.windows(2).all(|w| id(&w[0]) < id(&w[1])),
        "Unordered Binance trade IDs"
    );
    Ok(())
}

fn pairs_from_info(bytes: &[u8], market: Market) -> Result<Vec<String>> {
    #[derive(Deserialize)]
    struct Info {
        symbols: Vec<Symbol>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Symbol {
        symbol: String,
        status: String,
        contract_type: Option<String>,
        is_spot_trading_allowed: Option<bool>,
    }

    let info: Info = serde_json::from_slice(bytes).context("Invalid Binance exchangeInfo")?;
    let mut pairs: Vec<_> = info
        .symbols
        .into_iter()
        .filter(|s| s.status == "TRADING")
        .filter(|s| match market {
            Market::Spot => s.is_spot_trading_allowed != Some(false),
            Market::Futures => s.contract_type.as_deref() == Some("PERPETUAL"),
        })
        // Binance wire symbols are already canonical. Never strip a delivery
        // suffix or separator and accidentally subscribe to a different asset.
        .filter(|s| normalize_symbol(&s.symbol).is_ok_and(|normalized| normalized == s.symbol))
        .map(|s| s.symbol)
        .collect();
    pairs.sort_unstable();
    pairs.dedup();
    ensure!(!pairs.is_empty(), "No active Binance pairs found");
    Ok(pairs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn amounts_are_bounded_decimal_strings() {
        assert!(check_amount("0.00000001").is_ok());
        for malformed in ["", "0.", ".1", "-1", "2.3.4", "NaN", &"1".repeat(65)] {
            assert!(check_amount(malformed).is_err());
        }
    }

    #[test]
    fn captured_catalogs_exclude_inactive_and_non_perpetual_symbols() {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/data/binance.json")).unwrap();
        for (key, market) in [
            ("spot_info", Market::Spot),
            ("futures_info", Market::Futures),
        ] {
            let bytes = serde_json::to_vec(&data[key]["data"]).unwrap();
            assert_eq!(
                pairs_from_info(&bytes, market).unwrap(),
                ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
            );
        }
    }
}
