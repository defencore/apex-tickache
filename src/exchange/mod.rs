mod binance;
mod bybit;
mod common;
mod hyperliquid;
mod okx;

use crate::engine::Adapters;
use anyhow::Result;
use std::sync::Arc;

pub fn adapters() -> Result<Adapters> {
    let mut adapters = Adapters::new();
    adapters.insert("binance".into(), Arc::new(binance::Binance::new()?));
    adapters.insert("bybit".into(), Arc::new(bybit::Bybit::new()?));
    adapters.insert(
        "hyperliquid".into(),
        Arc::new(hyperliquid::Hyperliquid::new()?),
    );
    adapters.insert("okx".into(), Arc::new(okx::Okx::new()?));
    Ok(adapters)
}

#[cfg(test)]
pub(crate) use binance::recorded_trades;
