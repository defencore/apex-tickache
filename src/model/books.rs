//! The first value of each list is the default. Keep defaults stable: they
//! identify existing streams whose directory name has no depth/rate suffix.
use super::{Feed, Market, Subscription};
use anyhow::{Result, ensure};
use serde::Serialize;

/// Binance and MEXC use the same REST request limit and finite L2 boundary.
pub(crate) const REST_SEED_DEPTH: usize = 1_000;

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Mode {
    Snapshot,
    Incremental,
    SnapshotDiff,
    Native,
    Derived,
}

#[derive(Serialize)]
pub(crate) struct Options {
    pub depths: &'static [u16],
    pub update_ms: &'static [u32],
    pub mode: Mode,
    #[serde(skip_serializing_if = "<[u32]>::is_empty")]
    pub snapshot_diff_update_ms: &'static [u32],
}

pub(crate) fn options(exchange: &str, market: Market, feed: Feed) -> Option<Options> {
    use Market::*;
    let levels: &[u16] = match (exchange, market) {
        ("binance", _) | ("htx", Spot) | ("mexc", Spot) => &[5, 10, 20],
        ("hyperliquid", _) => &[5, 10, 20],
        ("bybit", _) => &[5, 10, 20, 50, 100, 200],
        ("bingx", _) | ("gate", Spot) => &[5, 10, 20, 50, 100],
        ("gate", Futures) => &[5, 1, 10, 20, 50, 100],
        ("htx", Futures) => &[5, 20, 150],
        ("kucoin", _) => &[5, 50],
        ("mexc", Futures) => &[5, 10, 20, 50, 200],
        ("okx" | "bitget", _) => &[5],
        _ => return None,
    };
    let speeds: &[u32] = match (exchange, market, feed) {
        ("binance", Spot, Feed::OrderBook) => &[1000, 100],
        ("binance", Futures, Feed::OrderBook) => &[500, 100, 250],
        ("binance", Spot, Feed::OrderBookL2) => &[100, 1000],
        ("binance", Futures, Feed::OrderBookL2) => &[100, 250, 500],
        ("gate", Spot, Feed::OrderBook | Feed::OrderBookL2) => &[100, 1000],
        _ => &[],
    };
    let native: &[u16] = match exchange {
        "binance" => &[5, 10, 20, 50, 100, 500],
        "bybit" | "bitget" => &[50, 200],
        "okx" => &[400],
        "gate" | "htx" | "hyperliquid" => levels,
        "bingx" if market == Spot => levels,
        "mexc" => &[5, 10, 20, 50, 100, 200, 500],
        "kucoin" => &[5, 50, 100, 200, 500],
        _ => &[],
    };
    let (depths, mode) = match feed {
        Feed::OrderBook => (levels, Mode::Snapshot),
        Feed::OrderBookL2 if native.is_empty() => (levels, Mode::SnapshotDiff),
        Feed::OrderBookL2 => (native, Mode::Incremental),
        Feed::BookTicker => (
            &[][..],
            if exchange == "mexc" && market == Futures {
                Mode::Derived
            } else {
                Mode::Native
            },
        ),
        _ => return None,
    };
    Some(Options {
        depths,
        update_ms: speeds,
        snapshot_diff_update_ms: match (exchange, market, feed) {
            ("gate", Spot, Feed::OrderBookL2) => &[1000],
            _ => &[],
        },
        mode,
    })
}

impl Subscription {
    pub(crate) fn book_options(&self) -> Option<Options> {
        let mut opts = options(&self.exchange, self.market, self.feed)?;
        if self
            .update_ms
            .is_some_and(|ms| opts.snapshot_diff_update_ms.contains(&ms))
        {
            opts.mode = Mode::SnapshotDiff;
        }
        Some(opts)
    }

    pub(super) fn normalize_book(&mut self) -> Result<()> {
        let Some(opts) = self.book_options() else {
            ensure!(
                self.depth.is_none() && self.update_ms.is_none(),
                "Book options require a supported order book"
            );
            return Ok(());
        };
        if let Some(depth) = self.depth {
            ensure!(
                opts.depths.contains(&depth),
                "Unsupported depth for this exchange, market and feed"
            );
        }
        if let Some(speed) = self.update_ms {
            ensure!(
                opts.update_ms.contains(&speed),
                "Unsupported update_ms for this exchange, market and feed"
            );
        }
        self.depth = self.depth.or_else(|| opts.depths.first().copied());
        self.update_ms = self.update_ms.or_else(|| opts.update_ms.first().copied());
        Ok(())
    }

    pub(crate) fn wire_feed(&self) -> Feed {
        match self.book_options().map(|o| o.mode) {
            Some(Mode::SnapshotDiff | Mode::Derived) => Feed::OrderBook,
            _ => self.feed,
        }
    }

    pub(super) fn book_suffix(&self, name: &mut String) {
        use std::fmt::Write;
        if let Some(opts) = self.book_options() {
            if let Some(d) = self.depth
                && Some(&d) != opts.depths.first()
            {
                write!(name, "-d{d}").unwrap();
            }
            if let Some(ms) = self.update_ms
                && Some(&ms) != opts.update_ms.first()
            {
                write!(name, "-u{ms}").unwrap();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn all_advertised_book_options_are_stable_distinct_streams() -> Result<()> {
        let mut ids = HashSet::new();
        for exchange in crate::exchange::adapters()?.keys() {
            for market in [Market::Spot, Market::Futures] {
                for feed in [Feed::OrderBook, Feed::OrderBookL2, Feed::BookTicker] {
                    let cfg = Subscription {
                        exchange: exchange.clone(),
                        market,
                        symbol: "BTCUSDT".into(),
                        feed,
                        kline_interval: None,
                        interval_minutes: 15,
                        retention_hours: 48,
                        depth: None,
                        update_ms: None,
                    };
                    let defaults = cfg.clone().normalized()?;
                    assert_eq!(cfg.id(), defaults.id());
                    let options = defaults.book_options().unwrap();
                    let mut depths = options.depths.iter().copied().map(Some).collect::<Vec<_>>();
                    let mut speeds = options
                        .update_ms
                        .iter()
                        .copied()
                        .map(Some)
                        .collect::<Vec<_>>();
                    if depths.is_empty() {
                        depths.push(None);
                    }
                    if speeds.is_empty() {
                        speeds.push(None);
                    }
                    for depth in depths {
                        for &update_ms in &speeds {
                            let chosen = Subscription {
                                depth,
                                update_ms,
                                ..cfg.clone()
                            }
                            .normalized()?;
                            let wire = match (exchange.as_str(), market, feed, update_ms) {
                                ("gate", Market::Spot, Feed::OrderBookL2, Some(1000))
                                | ("bingx", Market::Futures, Feed::OrderBookL2, _)
                                | ("mexc", Market::Futures, Feed::BookTicker, _) => Feed::OrderBook,
                                _ => feed,
                            };
                            assert_eq!(chosen.wire_feed(), wire, "{}", chosen.id());
                            assert!(ids.insert(chosen.id()), "Duplicate {}", chosen.id());
                            let reloaded: Subscription =
                                serde_json::from_slice(&serde_json::to_vec(&chosen)?)?;
                            assert_eq!(reloaded.normalized()?, chosen);
                        }
                    }
                }
            }
        }
        assert!(ids.contains("binance-futures-BTCUSDT-order_book"));
        assert!(ids.contains("binance-futures-BTCUSDT-order_book_l2-d100-u250"));
        Ok(())
    }
}
