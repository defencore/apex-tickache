//! Public exchange files have their own product coverage and calendar. Planning
//! never consults the live catalog, which would exclude delisted symbols.
mod catalog;
mod decode;
use super::{archive_books, gate_files, more_files, vision};
use crate::model::{Feed, Market, exchange_key, normalize_symbol};
use anyhow::{Context, Result, bail, ensure};
pub(crate) use catalog::{Kind, sources};
use catalog::{Offer, Period};
use chrono::{DateTime, Datelike, Months, NaiveDate};
pub(crate) use decode::Decoder;
use serde::{Deserialize, Serialize};

pub(crate) const MAX_DAYS: u64 = 31;
pub(crate) const DAY: u64 = 86_400_000;
const HOUR: u64 = 3_600_000;
pub(crate) const MAX_FILE: u64 = 512 << 20;
const START: u64 = 1_483_228_800_000;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Priority {
    Low,
    #[default]
    Normal,
    High,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Conversion {
    #[default]
    Sequential,
    AfterDownload,
    Parallel,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    #[serde(default, skip_serializing)]
    pub priority: Priority,
    #[serde(default, skip_serializing)]
    pub conversion: Conversion,
    pub source: Option<Kind>,
    pub exchange: String,
    pub market: Market,
    pub feed: Feed,
    pub symbol: String,
    pub from_ms: u64,
    pub to_ms: Option<u64>,
}

#[derive(Serialize, Clone, Copy, Eq, PartialEq, Debug)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Availability {
    Available,
    Missing,
    Unknown,
}

#[derive(Serialize, Clone)]
pub(crate) struct Archive {
    #[serde(skip)]
    pub alternatives: Vec<String>,
    pub date: String,
    pub start_ms: u64,
    pub end_ms: u64,
    pub url: String,
    pub checksum_url: Option<String>,
    pub bytes: Option<u64>,
    pub status: Availability,
}

#[derive(Serialize)]
pub(crate) struct Plan {
    #[serde(flatten)]
    pub request: Request,
    #[serde(skip)]
    pub instrument: String,
    pub schema_version: u8,
    pub archives: Vec<Archive>,
}

impl Request {
    // Only explicitly selected recent fills can use an open end. Keep the
    // 24-hour cap even while the exchange is handling the HTTP request.
    pub(crate) fn window(&self) -> std::ops::Range<u64> {
        self.from_ms
            ..self
                .to_ms
                .unwrap_or_else(|| self.from_ms.saturating_add(DAY))
    }

    pub(crate) fn plan(mut self, now: u64) -> Result<Plan> {
        self.exchange = exchange_key(&self.exchange);
        self.symbol = normalize_symbol(&self.symbol)?;
        ensure!(
            self.to_ms.is_some()
                || (self.source == Some(Kind::Recent) && self.feed == Feed::Trades),
            "Specify to_ms unless requesting recent individual trades"
        );
        let end = self.to_ms.unwrap_or(now);
        ensure!(
            self.from_ms >= START && self.from_ms < end && end <= now,
            "Use a past UTC interval with 2017-01-01 <= from_ms < to_ms <= now"
        );
        let option = catalog::options(&self.exchange, self.market)
            .into_iter()
            .find(|o| o.feed == self.feed && self.source.is_none_or(|kind| kind == o.source))
            .context("Unsupported historical source. Check /history/sources.")?;
        self.source = Some(option.source);
        let quote = option
            .quotes
            .iter()
            .copied()
            .find(|q| self.symbol.len() > q.len() && self.symbol.ends_with(q));
        ensure!(
            option.quotes.is_empty() || quote.is_some(),
            "This source requires a {} pair",
            option.quotes.join(" or ")
        );
        let schema_version = option.schema_version;
        if option.source != Kind::Archive {
            ensure!(
                self.conversion == Conversion::Sequential,
                "Conversion modes apply only to exchange files"
            );
            ensure!(
                end - self.from_ms <= DAY,
                "Public API history accepts intervals up to 24 hours"
            );
            return Ok(Plan {
                instrument: self.symbol.clone(),
                schema_version,
                request: self,
                archives: Vec::new(),
            });
        }
        let instrument = match self.exchange.as_str() {
            "okx" => {
                let base = self
                    .symbol
                    .strip_suffix("USDT")
                    .context("Expected USDT pair")?;
                let suffix = if self.market == Market::Futures {
                    "-SWAP"
                } else {
                    ""
                };
                format!("{base}-USDT{suffix}")
            }
            "gate" => {
                let quote = quote.context("Missing Gate quote")?;
                format!(
                    "{}_{}",
                    &self.symbol[..self.symbol.len() - quote.len()],
                    quote
                )
            }
            "bybit" if self.market == Market::Futures && quote == Some("USDC") => {
                format!("{}PERP", &self.symbol[..self.symbol.len() - 4])
            }
            _ => self.symbol.clone(),
        };
        let mut archives = Vec::new();
        let mut cursor = self.from_ms;
        while cursor < end {
            ensure!(
                archives.len() < option.max_files as usize,
                "Select at most {} archive periods",
                option.max_files
            );
            let (start_ms, end_ms, date) = dates(&option, cursor)?;
            let url = self.archive_url(&instrument, &date)?;
            let checksum_url = match self.exchange.as_str() {
                "binance" => Some(format!("{url}.CHECKSUM")),
                "htx" if url.contains("/historical_data/") => Some(format!("{url}.CHECKSUM")),
                "htx" => Some(format!("{}.CHECKSUM", url.trim_end_matches(".zip"))),
                _ => None,
            };
            let alternatives = if self.exchange == "bitget" {
                more_files::bitget_candidates(self.market, &instrument, &date)
                    .into_iter()
                    .skip(1)
                    .collect()
            } else if self.exchange == "okx" && !self.feed.is_trade() {
                vec![if url.contains("/orderbook/pro/") {
                    url.replace("/orderbook/pro/", "/orderbook/")
                } else {
                    url.replace("/orderbook/", "/orderbook/pro/")
                }]
            } else {
                Vec::new()
            };
            archives.push(Archive {
                date,
                start_ms,
                end_ms,
                url,
                checksum_url,
                alternatives,
                bytes: None,
                status: if end_ms > now {
                    Availability::Missing
                } else {
                    Availability::Unknown
                },
            });
            cursor = end_ms;
        }
        Ok(Plan {
            request: self,
            instrument,
            archives,
            schema_version,
        })
    }

    fn archive_url(&self, instrument: &str, date: &str) -> Result<String> {
        let exchange = self.exchange.as_str();
        let market = self.market;
        let feed = self.feed;
        match exchange {
            "gate" => gate_files::url(
                market,
                feed,
                instrument,
                &date
                    .chars()
                    .filter(char::is_ascii_digit)
                    .take(10)
                    .collect::<String>(),
            ),
            "htx" if feed == Feed::MarkPrice => more_files::htx_mark_url(instrument, date),
            "htx" if !feed.is_trade() => more_files::htx_book_url(market, instrument, date),
            "kucoin" | "bitget" | "htx" => more_files::url(exchange, market, instrument, date),
            "bybit" | "okx" if !feed.is_trade() => {
                archive_books::url(exchange, market, instrument, date)
            }
            "binance" if !feed.is_trade() => vision::url(feed, instrument, date),
            "binance" => {
                let root = if market == Market::Spot {
                    "spot"
                } else {
                    "futures/um"
                };
                let kind = if feed == Feed::Trades {
                    "trades"
                } else {
                    "aggTrades"
                };
                Ok(format!(
                    "https://data.binance.vision/data/{root}/daily/{kind}/{instrument}/{instrument}-{kind}-{date}.zip"
                ))
            }
            "bybit" => {
                let (root, sep) = if market == Market::Spot {
                    ("spot", "_")
                } else {
                    ("trading", "")
                };
                Ok(format!(
                    "https://public.bybit.com/{root}/{instrument}/{instrument}{sep}{date}.csv.gz"
                ))
            }
            "okx" => {
                let folder = date.replace('-', "");
                Ok(format!(
                    "https://static.okx.com/cdn/okex/traderecords/trades/daily/{folder}/{instrument}-trades-{date}.zip"
                ))
            }
            _ => bail!("No file archive for this exchange"),
        }
    }
}

// Iterate by the calendar used by this *feed*, including short months. An
// exclusive end exactly at the next boundary does not need that next file.
fn dates(option: &Offer, cursor: u64) -> Result<(u64, u64, String)> {
    let offset = u64::from(option.utc_offset_minutes) * 60_000;
    let stamp = cursor.checked_add(offset).context("Invalid archive date")?;
    let time =
        DateTime::from_timestamp_millis(stamp.try_into()?).context("Invalid archive date")?;
    match option.period {
        Period::Day => {
            let start = stamp / DAY * DAY - offset;
            Ok((start, start + DAY, time.date_naive().to_string()))
        }
        Period::Hour => {
            let start = stamp / HOUR * HOUR - offset;
            Ok((
                start,
                start + HOUR,
                time.format("%Y-%m-%dT%H:00Z").to_string(),
            ))
        }
        Period::Month => {
            let start = time.date_naive().with_day(1).context("Invalid month")?;
            let end = start
                .checked_add_months(Months::new(1))
                .context("Invalid month")?;
            let ms = |d: NaiveDate| {
                d.and_time(chrono::NaiveTime::MIN)
                    .and_utc()
                    .timestamp_millis() as u64
                    - offset
            };
            Ok((ms(start), ms(end), start.format("%Y-%m").to_string()))
        }
        Period::Range => bail!("Public API data has no file calendar"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn range(exchange: &str, from: &str, to: &str) -> Request {
        let ms = |iso: &str| {
            iso.parse::<DateTime<chrono::Utc>>()
                .unwrap()
                .timestamp_millis() as u64
        };
        Request {
            priority: Priority::default(),
            conversion: Conversion::default(),
            source: None,
            exchange: exchange.into(),
            market: Market::Futures,
            symbol: "sol/usdt".into(),
            feed: Feed::Trades,
            from_ms: ms(from),
            to_ms: Some(ms(to)),
        }
    }

    #[test]
    fn midnight_is_exclusive_and_venue_dates_are_local() -> Result<()> {
        let dates = |venue| {
            range(venue, "2024-02-29T00:00:00Z", "2024-03-01T00:00:00Z")
                .plan(crate::model::now_ms())
        };
        let futures = dates("Binance")?;
        assert_eq!(futures.archives.len(), 1);
        assert_eq!(
            futures.archives[0].url,
            "https://data.binance.vision/data/futures/um/daily/trades/SOLUSDT/SOLUSDT-trades-2024-02-29.zip"
        );
        let okx = dates("okx")?;
        assert_eq!(okx.archives.len(), 2);
        assert_eq!(okx.archives[0].end_ms, okx.request.from_ms + 16 * 3_600_000);
        assert!(
            okx.archives[1]
                .url
                .ends_with("/20240301/SOL-USDT-SWAP-trades-2024-03-01.zip")
        );
        Ok(())
    }

    #[test]
    fn bybit_perpetual_keeps_the_canonical_symbol() -> Result<()> {
        let mut q = range("bybit", "2025-05-05T00:00:00Z", "2025-05-05T00:01:00Z");
        q.symbol = "btc-usdc".into();
        let plan = q.plan(crate::model::now_ms())?;
        assert_eq!(plan.request.symbol, "BTCUSDC");
        assert_eq!(plan.instrument, "BTCPERP");
        assert!(
            plan.archives[0]
                .url
                .ends_with("/BTCPERP/BTCPERP2025-05-05.csv.gz")
        );
        Ok(())
    }

    #[test]
    fn per_feed_calendars_and_limits() -> Result<()> {
        let plan = |r: Request| r.plan(crate::model::now_ms());
        let month = || range("gate.io", "2024-02-29T23:59:59Z", "2024-05-01T00:00:00Z");
        let calendar = plan(month())?;
        assert_eq!(calendar.archives.len(), 3);
        let feb = &calendar.archives[0];
        assert_eq!(feb.end_ms - feb.start_ms, 29 * DAY);
        assert!(feb.url.ends_with("/202402/SOL_USDT-202402.csv.gz"));
        assert!(
            plan(Request {
                to_ms: Some(month().window().end + 1),
                ..month()
            })
            .is_err()
        );
        let hourly = || Request {
            feed: Feed::BookTicker,
            ..range("gate", "2024-02-29T23:00:00Z", "2024-03-01T23:00:00Z")
        };
        let windows = plan(hourly())?.archives;
        assert_eq!(windows.len(), 24);
        assert!(windows[0].url.ends_with("/202402/SOL_USDT-2024022923.gz"));
        assert_eq!(windows[0].end_ms, windows[1].start_ms);
        assert!(
            plan(Request {
                to_ms: Some(hourly().window().end + 1),
                ..hourly()
            })
            .is_err()
        );
        let okx = || range("okx", "2025-05-05T00:00:00Z", "2025-05-06T00:00:00Z");
        assert_eq!(
            plan(Request {
                feed: Feed::OrderBookL2,
                ..okx()
            })?
            .archives
            .len(),
            1
        );
        assert_eq!(plan(okx())?.archives.len(), 2);
        assert!(
            plan(Request {
                source: Some(Kind::Recent),
                ..okx()
            })?
            .archives
            .is_empty()
        );
        assert!(
            plan(Request {
                source: Some(Kind::Recent),
                to_ms: Some(okx().window().end + 1),
                ..okx()
            })
            .is_err()
        );
        assert!(
            plan(Request {
                source: Some(Kind::Samples),
                ..okx()
            })
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn latest_is_opt_in_and_bounded() -> Result<()> {
        let query = || Request {
            source: Some(Kind::Recent),
            to_ms: None,
            ..range(
                "hyperliquid",
                "2025-01-01T00:00:00Z",
                "2025-01-01T00:01:00Z",
            )
        };
        let now = query().from_ms + HOUR;
        let recent = query().plan(now)?;
        assert_eq!(recent.request.window().end, recent.request.from_ms + DAY);
        assert!(query().plan(now + DAY).is_err());
        assert!(
            Request {
                source: None,
                ..query()
            }
            .plan(now)
            .is_err()
        );
        assert!(
            Request {
                source: Some(Kind::Archive),
                exchange: "binance".into(),
                ..query()
            }
            .plan(now)
            .is_err()
        );
        assert!(
            Request {
                feed: Feed::AggTrades,
                exchange: "binance".into(),
                ..query()
            }
            .plan(now)
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn invalid_requests_never_reach_http() {
        let valid = || range("bybit", "2025-01-01T00:00:00Z", "2025-02-01T00:00:00Z");
        let plan = |r: Request| r.plan(crate::model::now_ms());
        assert_eq!(plan(valid()).unwrap().archives.len(), 31);
        assert!(
            plan(Request {
                to_ms: Some(valid().window().end + 1),
                ..valid()
            })
            .is_err()
        );
        assert!(
            plan(Request {
                exchange: "https://localhost".into(),
                ..valid()
            })
            .is_err()
        );
        assert!(
            plan(Request {
                symbol: "../fake".into(),
                ..valid()
            })
            .is_err()
        );
        assert!(
            plan(Request {
                to_ms: Some(u64::MAX),
                ..valid()
            })
            .is_err()
        );
        assert!(
            plan(Request {
                from_ms: valid().window().end,
                ..valid()
            })
            .is_err()
        );
        assert!(
            plan(Request {
                feed: Feed::AggTrades,
                ..valid()
            })
            .is_err()
        );
    }
}
