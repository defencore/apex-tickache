pub(crate) mod archive_books;
pub(crate) mod archive_rows;
pub(crate) mod archives;
mod binance;
mod bingx;
mod bitget;
mod bybit;
mod common;
mod depth;
mod gate;
pub(crate) mod gate_files;
pub(crate) mod history_metrics;
pub(crate) mod history_trades;
mod htx;
mod hyperliquid;
pub(crate) mod kline;
mod kucoin;
mod mexc;
pub(crate) mod more_files;
mod okx;
pub(crate) mod rest;
mod shared;
pub(crate) use shared::shared_queue;
mod ticker;
pub(crate) mod vision;

use crate::engine::Adapters;
use anyhow::Result;
use std::sync::Arc;

pub fn adapters() -> Result<Adapters> {
    let mut adapters = Adapters::new();
    adapters.insert("binance".into(), Arc::new(binance::Binance::new()?));
    adapters.insert("bingx".into(), Arc::new(bingx::Bingx::new()?));
    adapters.insert("bitget".into(), Arc::new(bitget::Bitget::new()?));
    adapters.insert("bybit".into(), Arc::new(bybit::Bybit::new()?));
    adapters.insert("gate".into(), Arc::new(gate::Gate::new()?));
    adapters.insert("htx".into(), Arc::new(htx::Htx::new()?));
    adapters.insert(
        "hyperliquid".into(),
        Arc::new(hyperliquid::Hyperliquid::new()?),
    );
    adapters.insert("kucoin".into(), Arc::new(kucoin::Kucoin::new()?));
    adapters.insert("mexc".into(), Arc::new(mexc::Mexc::new()?));
    adapters.insert("okx".into(), Arc::new(okx::Okx::new()?));
    Ok(adapters)
}

#[cfg(test)]
pub(crate) use binance::recorded_trades;

pub(crate) use common::{PageControl, PageInput, PublicPages, RestThrottle};

// OKX and Bitget use a strictly exclusive decimal upper bound. Increment
// the request bound only, preserving the original key for exact matching.
// OKX accepts identifiers wider than u128.
fn inclusive_cursor(id: &crate::model::TradeId) -> Result<crate::model::TradeId> {
    use crate::model::TradeId;
    let TradeId::Text(value) = id else {
        anyhow::bail!("Expected a decimal cursor");
    };
    anyhow::ensure!(
        (1..=64).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_digit()),
        "Invalid decimal cursor"
    );
    let mut digits = value.as_bytes().to_vec();
    for digit in digits.iter_mut().rev() {
        if *digit != b'9' {
            *digit += 1;
            return Ok(TradeId::Text(String::from_utf8(digits)?));
        }
        *digit = b'0';
    }
    digits.insert(0, b'1');
    Ok(TradeId::Text(String::from_utf8(digits)?))
}
