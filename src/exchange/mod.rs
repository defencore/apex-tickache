mod binance;
mod bingx;
mod bitget;
mod bybit;
mod common;
mod gate;
mod htx;
mod hyperliquid;
mod kucoin;
mod mexc;
mod okx;
mod shared;
mod ticker;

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
