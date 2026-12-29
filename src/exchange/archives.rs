//! Public exchange files have their own product coverage and calendar. Planning
//! never consults the live catalog, which would exclude delisted symbols.
mod catalog;
mod decode;
use super::{archive_books, gate_files, kline, more_files, vision};
use crate::model::{Feed, Market, candle_ms, exchange_key, normalize_symbol};
use anyhow::{Context, Result, bail, ensure};
pub(crate) use catalog::{Kind, MergeStrategy, merge_strategy, sources_with_limits};
use catalog::{Offer, Period};
use chrono::{DateTime, Datelike, Months, NaiveDate};
pub(crate) use decode::Decoder;
use serde::{Deserialize, Serialize};

pub(crate) const DAY: u64 = 86_400_000;
const HOUR: u64 = 3_600_000;
pub(crate) const MAX_FILE: u64 = 512 << 20;
const START: u64 = 1_483_228_800_000;

/// Admission limits count nominal exchange periods. Multipart files and
/// neighboring OKX trade files are handled separately during execution.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RangeLimits {
    pub daily_files: u64,
    pub hourly_files: u64,
    pub monthly_files: u64,
    pub kline_days: u64,
}

impl Default for RangeLimits {
    fn default() -> Self {
        Self {
            daily_files: 31,
            hourly_files: 24,
            monthly_files: 3,
            kline_days: 31,
        }
    }
}

impl RangeLimits {
    // An unaligned leap year can intersect 367 trading days or 13 months.
    // Hourly books have a separate ceiling of 31 full days.
    pub(crate) const MAX: Self = Self {
        daily_files: 367,
        hourly_files: 744,
        monthly_files: 13,
        kline_days: 366,
    };

    pub(crate) fn validate(self) -> Result<()> {
        for (field, value, max) in [
            ("daily_files", self.daily_files, Self::MAX.daily_files),
            ("hourly_files", self.hourly_files, Self::MAX.hourly_files),
            ("monthly_files", self.monthly_files, Self::MAX.monthly_files),
            ("kline_days", self.kline_days, Self::MAX.kline_days),
        ] {
            ensure!(
                (1..=max).contains(&value),
                "{field} must be between 1 and {max}"
            );
        }
        Ok(())
    }
}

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_interval: Option<String>,
    pub symbol: String,
    pub from_ms: u64,
    pub to_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_id: Option<u64>,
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
    /// An explicit retry of an empty export must bypass both cache layers.
    #[serde(skip)]
    pub refresh: bool,
    /// Additional sources for OKX trade joins are internal to the export.
    #[serde(skip)]
    pub guard: bool,
    /// Resume rebuilds the preceding ID set without emitting committed rows.
    #[serde(skip)]
    pub replay: bool,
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

impl Plan {
    /// The last hour of an OKX trade file requires the next UTC+8
    /// day, which cannot be available until that next day closes.
    pub(crate) fn usable_end(&self, file: &Archive, now: u64) -> u64 {
        if self.request.exchange == "okx"
            && self.request.feed == Feed::Trades
            && file.end_ms + DAY > now
        {
            file.end_ms - HOUR
        } else {
            file.end_ms
        }
    }

    /// Expand only the execution plan. The public calendar and durable
    /// checkpoint numbers always refer to the requested nominal days.
    pub(crate) fn guard_okx(&mut self, now: u64, resumed: bool) -> Result<()> {
        if self.request.exchange != "okx"
            || self.request.feed != Feed::Trades
            || self.archives.is_empty()
        {
            return Ok(());
        }
        let first = self.archives[0].start_ms;
        let last = self.archives.last().unwrap().end_ms;
        let refresh = self.archives[0].refresh;
        let adjacent = |start: u64, replay: bool| -> Result<Archive> {
            let date = DateTime::from_timestamp_millis((start + 8 * HOUR).try_into()?)
                .context("Invalid OKX date")?
                .date_naive()
                .to_string();
            Ok(Archive {
                refresh,
                guard: true,
                replay,
                url: self.request.archive_url(&self.instrument, &date)?,
                date,
                start_ms: start,
                end_ms: start + DAY,
                checksum_url: None,
                alternatives: Vec::new(),
                bytes: None,
                status: if start + DAY > now {
                    Availability::Missing
                } else {
                    Availability::Unknown
                },
            })
        };
        if resumed || self.request.from_ms < first + HOUR {
            let before = adjacent(first - DAY, resumed)?;
            self.archives.insert(0, before);
        }
        if self.request.window().end > last - HOUR {
            self.archives.push(adjacent(last, false)?);
        }
        Ok(())
    }
}

#[derive(PartialEq)]
enum Planning {
    Single,
    SeriesPart,
    SeriesTail,
    Restore,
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

    pub(crate) fn plan(self, now: u64) -> Result<Plan> {
        self.plan_with_limits(now, RangeLimits::default())
    }

    pub(crate) fn plan_with_limits(self, now: u64, limits: RangeLimits) -> Result<Plan> {
        limits.validate()?;
        self.build_plan(now, Planning::Single, limits)
    }

    /// Pin the full range once before iterating. Candle bounds refer to opens
    /// and exclude the current bar even if it closes during a long export.
    pub(crate) fn series_window(&self, now: u64) -> Result<std::ops::Range<u64>> {
        ensure!(
            self.source == Some(Kind::Archive) && self.feed != Feed::Kline
                || self.source == Some(Kind::Samples) && self.feed == Feed::Kline,
            "Select an archive or Kline samples for a History series"
        );
        ensure!(
            self.conversion == Conversion::Sequential && self.after_id.is_none(),
            "A History series requires sequential conversion without after_id"
        );
        let end = self.to_ms.context("Specify to_ms for a History series")?;
        ensure!(
            self.from_ms >= START
                && self.from_ms < end
                && end <= now
                && i64::try_from(end)
                    .ok()
                    .and_then(DateTime::from_timestamp_millis)
                    .is_some(),
            "Use a past UTC interval with 2017-01-01 <= from_ms < to_ms <= now"
        );
        let window = self.from_ms..end;
        if self.feed != Feed::Kline {
            return Ok(window);
        }
        let step = candle_ms(self.kline_interval.as_deref().unwrap_or("1m"))?;
        let aligned = kline::aligned(window, now, step);
        ensure!(
            !aligned.is_empty(),
            "No completed candle opens in the selected interval"
        );
        Ok(aligned)
    }

    /// Plan just the next bounded job. The caller advances to the returned
    /// exclusive end only after committing the part. Smaller recorder limits
    /// remain effective, including limits lowered between parts.
    pub(crate) fn series_part(&self, now: u64, limits: RangeLimits) -> Result<Plan> {
        limits.validate()?;
        let window = self.series_window(now)?;
        let limits = RangeLimits {
            daily_files: limits.daily_files.min(31),
            hourly_files: limits.hourly_files.min(24),
            monthly_files: 1,
            kline_days: limits.kline_days.min(31),
        };
        let mut part = self.clone();
        part.from_ms = window.start;
        if part.feed == Feed::Kline {
            // All supported intervals divide a UTC day. Cutting only after
            // alignment avoids zero-bar parts for unaligned daily requests.
            part.to_ms = Some(window.end.min(window.start + limits.kline_days * DAY));
        }
        part.build_plan(now, Planning::SeriesPart, limits)
    }

    /// Publish the newest exchange file first. Move the remaining exclusive
    /// end to the returned start only once the part has been committed.
    pub(crate) fn series_tail(&self, now: u64, limits: RangeLimits) -> Result<Plan> {
        limits.validate()?;
        let window = self.series_window(now)?;
        let mut part = self.clone();
        if self.feed == Feed::Kline {
            // Every supported candle interval divides a UTC day. Keep the
            // newest closed opens aligned even for a partial first day.
            let span = limits.kline_days.min(31) * DAY;
            part.from_ms = window.start.max(window.end - span);
            part.to_ms = Some(window.end);
            if part.from_ms > window.start {
                // Check venue retention before fetching any newer candles.
                kline::validate_range(
                    &exchange_key(&self.exchange),
                    self.market,
                    self.kline_interval.as_deref().unwrap_or("1m"),
                    window.start..window.start + span,
                    now,
                )?;
            }
        }
        part.build_plan(now, Planning::SeriesTail, limits)
    }

    // Recovery reads local metadata. Rolling retention limits and the age
    // of an open-ended trade query are checked again before any execution.
    // Lowering admission limits must not invalidate a previously accepted job.
    pub(crate) fn restore_plan(self, now: u64) -> Result<Plan> {
        self.build_plan(now, Planning::Restore, RangeLimits::MAX)
    }

    fn build_plan(mut self, now: u64, mode: Planning, limits: RangeLimits) -> Result<Plan> {
        let check_retention = mode != Planning::Restore;
        self.exchange = exchange_key(&self.exchange);
        self.symbol = normalize_symbol(&self.symbol)?;
        ensure!(
            self.to_ms.is_some()
                || (self.source == Some(Kind::Recent) && self.feed == Feed::Trades),
            "Specify to_ms unless requesting recent individual trades"
        );
        // A completed recent export cannot grow after retrieval. Use the
        // original hard limit for restoration, even after 24 hours pass.
        let end = self.to_ms.unwrap_or_else(|| {
            if check_retention {
                now
            } else {
                now.min(self.window().end)
            }
        });
        ensure!(
            self.from_ms >= START && self.from_ms < end && end <= now,
            "Use a past UTC interval with 2017-01-01 <= from_ms < to_ms <= now"
        );
        let option = catalog::options(&self.exchange, self.market, limits)
            .into_iter()
            .find(|o| o.feed == self.feed && self.source.is_none_or(|kind| kind == o.source))
            .context("Unsupported historical source. Check /history/sources.")?;
        self.source = Some(option.source);
        if let Some(after_id) = self.after_id {
            ensure!(
                option.source == Kind::Recent
                    && super::history_trades::supports_after_id(&self.exchange, self.feed)
                    && after_id < u64::MAX,
                "after_id requires Binance recent agg_trades and an ID below u64::MAX"
            );
        }
        if self.feed == Feed::Kline {
            let interval = self.kline_interval.get_or_insert_with(|| "1m".to_owned());
            ensure!(
                option.kline_intervals.contains(&interval.as_str()),
                "Unsupported kline_interval. Check /history/sources."
            );
            ensure!(
                end - self.from_ms <= limits.kline_days * DAY,
                "Select up to {} days per Kline request",
                limits.kline_days
            );
            if check_retention {
                kline::validate_range(
                    &self.exchange,
                    self.market,
                    interval,
                    self.from_ms..end,
                    now,
                )?;
            }
        } else {
            ensure!(
                self.kline_interval.is_none(),
                "kline_interval requires feed=kline"
            );
        }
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
                self.feed == Feed::Kline || end - self.from_ms <= DAY,
                "Public API history accepts intervals up to 24 hours"
            );
            // Restore legacy ready jobs unchanged. Jobs that need a fresh
            // download validate today's venue limit again before execution.
            if check_retention && let Some(limits) = option.recent_limits {
                ensure!(
                    end - self.from_ms <= limits.max_request_ms,
                    "Select at most {} hour(s) per recent {} request",
                    limits.max_request_ms / HOUR,
                    self.exchange,
                );
            }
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
        if mode == Planning::SeriesTail {
            // The last included millisecond selects exactly one venue period,
            // including UTC offsets, leap days and short calendar months.
            self.from_ms = self.from_ms.max(dates(&option, end - 1)?.0);
        }
        let mut cursor = self.from_ms;
        while cursor < end {
            // The cursor is the next venue boundary computed by dates(),
            // including UTC offsets and months of different lengths.
            if mode == Planning::SeriesPart && archives.len() == option.max_files as usize {
                self.to_ms = Some(cursor);
                break;
            }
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
                refresh: false,
                guard: false,
                replay: false,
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
            kline_interval: None,
            from_ms: ms(from),
            to_ms: Some(ms(to)),
            after_id: None,
        }
    }

    #[test]
    fn range_limits_enforce_every_ceiling_before_planning() -> Result<()> {
        let mut limits = serde_json::to_value(RangeLimits::MAX)?;
        for name in ["daily_files", "monthly_files", "hourly_files", "kline_days"] {
            let max = limits[name].as_u64().unwrap();
            for value in [0, 1, max, max + 1, u64::MAX] {
                limits[name] = value.into();
                let candidate: RangeLimits = serde_json::from_value(limits.clone())?;
                assert_eq!(candidate.validate().is_ok(), (1..=max).contains(&value));
            }
            limits[name] = max.into();
        }
        limits["unknown"] = 1.into();
        assert!(serde_json::from_value::<RangeLimits>(limits).is_err());
        Ok(())
    }

    #[test]
    fn series_parts_cover_multi_year_and_leap_year_calendars_once() -> Result<()> {
        for (venue, feed, year, periods, cap) in [
            ("binance", Feed::Trades, 2017, 8 * 365 + 2, 31usize),
            ("okx", Feed::Trades, 2024, 367, 31),
            ("gate.io", Feed::OrderBook, 2024, 366 * 24, 24),
        ] {
            let mut q = range(
                venue,
                &format!("{year}-01-01T00:00:00Z"),
                "2025-01-01T00:00:00Z",
            );
            q.source = Some(Kind::Archive);
            q.feed = feed;
            let end = q.window().end;
            let now = end + 2 * DAY;
            let mut count = 0;
            let mut previous = None;
            while q.from_ms < end {
                let part = q.series_part(now, RangeLimits::MAX)?;
                let slice = part.request.window();
                assert_eq!(slice.start, q.from_ms);
                assert!(slice.start < slice.end && slice.end <= end);
                assert_eq!(part.archives.len(), cap.min(periods - count));
                for file in &part.archives {
                    if let Some(boundary) = previous {
                        assert_eq!(file.start_ms, boundary);
                    }
                    previous = Some(file.end_ms);
                    count += 1;
                }
                assert_eq!(slice.end, previous.unwrap().min(end));
                assert_eq!(
                    part.request.restore_plan(now)?.archives.len(),
                    part.archives.len()
                );
                q.from_ms = slice.end;
            }
            assert_eq!(count, periods);
        }
        Ok(())
    }

    #[test]
    fn series_parts_respect_local_boundaries_and_lower_limits() -> Result<()> {
        let mut q = range("okx", "2024-02-28T15:45:00Z", "2024-03-01T16:15:00Z");
        q.source = Some(Kind::Archive);
        let now = q.window().end + 3 * DAY;
        let limits = RangeLimits {
            daily_files: 1,
            ..RangeLimits::MAX
        };
        let first = q.series_part(now, limits)?;
        assert_eq!(first.request.window(), q.from_ms..q.from_ms + 15 * 60_000);
        q.from_ms = first.request.window().end;
        let next = q.series_part(now, limits)?;
        assert_eq!(next.archives[0].date, "2024-02-29");
        assert_eq!(next.request.window(), q.from_ms..q.from_ms + DAY);

        q = range("gate", "2024-01-31T08:00:00Z", "2024-03-01T00:00:00Z");
        q.source = Some(Kind::Archive);
        let jan = q.series_part(now, RangeLimits::MAX)?;
        assert_eq!(jan.request.window().end, q.from_ms + 16 * HOUR);
        q.from_ms = jan.request.window().end;
        let feb = q.series_part(now, RangeLimits::MAX)?;
        assert_eq!(feb.request.window(), q.from_ms..q.from_ms + 29 * DAY);
        assert_eq!(feb.request.to_ms, q.to_ms);
        Ok(())
    }

    #[test]
    fn series_tail_matches_each_venue_calendar_in_reverse() -> Result<()> {
        for (venue, feed, from, to) in [
            (
                "binance",
                Feed::Trades,
                "2024-02-27T10:00:00Z",
                "2024-03-01T00:00:00Z",
            ),
            (
                "okx",
                Feed::Trades,
                "2024-02-28T15:45:00Z",
                "2024-03-01T16:00:00.001Z",
            ),
            (
                "gate.io",
                Feed::Trades,
                "2024-01-31T08:00:00Z",
                "2024-03-01T00:00:00Z",
            ),
            (
                "gate",
                Feed::OrderBook,
                "2024-02-29T22:30:00Z",
                "2024-03-01T01:00:00Z",
            ),
        ] {
            let mut q = range(venue, from, to);
            q.source = Some(Kind::Archive);
            q.feed = feed;
            let now = q.window().end + 2 * DAY;
            let calendar = q.clone().plan(now)?;
            for file in calendar.archives.iter().rev() {
                let part = q.series_tail(now, RangeLimits::MAX)?;
                assert_eq!(part.archives.len(), 1);
                assert_eq!(part.archives[0].url, file.url);
                assert_eq!(
                    part.request.window(),
                    file.start_ms.max(q.from_ms)..q.window().end
                );
                q.to_ms = Some(part.request.from_ms);
            }
            assert_eq!(q.to_ms, Some(q.from_ms));
            assert!(q.series_tail(now, RangeLimits::MAX).is_err());
        }
        Ok(())
    }

    #[test]
    fn series_tail_bounds_closed_candles_even_when_limits_change() -> Result<()> {
        for interval in ["1m", "1d"] {
            let mut q = range(
                "binance",
                "2024-01-01T00:00:00.001Z",
                "2024-03-01T00:00:00.001Z",
            );
            q.feed = Feed::Kline;
            q.source = Some(Kind::Samples);
            q.kline_interval = Some(interval.into());
            let now = q.window().end;
            let start = q.from_ms - 1 + candle_ms(interval)?;
            let mut end = now - 1;
            for days in [1, 366, 31] {
                let limits = RangeLimits {
                    kline_days: days,
                    ..RangeLimits::MAX
                };
                let part = q.series_tail(now, limits)?;
                let from = start.max(end - days.min(31) * DAY);
                assert_eq!(part.request.window(), from..end);
                q.to_ms = Some(from);
                end = from;
            }
            assert_eq!(end, start);
            assert!(q.series_tail(now, RangeLimits::MAX).is_err());
        }
        Ok(())
    }

    #[test]
    fn series_candles_are_closed_aligned_and_never_repeated() -> Result<()> {
        for interval in ["1m", "1d"] {
            let mut q = range(
                "binance",
                "2023-12-31T00:00:00.001Z",
                "2025-01-01T00:00:00.001Z",
            );
            q.source = Some(Kind::Samples);
            q.feed = Feed::Kline;
            q.kline_interval = Some(interval.into());
            let now = q.window().end;
            let step = candle_ms(interval)?;
            let window = q.series_window(now)?;
            assert_eq!(window, q.from_ms - 1 + step..now - 1);
            let mut cursor = window.start;
            while cursor < window.end {
                let days = if cursor == window.start { 1 } else { 31 };
                let limits = RangeLimits {
                    kline_days: if days == 1 { 1 } else { 366 },
                    ..RangeLimits::MAX
                };
                let part = q.series_part(now, limits)?;
                assert_eq!(
                    part.request.window(),
                    cursor..(cursor + days * DAY).min(window.end)
                );
                cursor = part.request.window().end;
                q.from_ms = cursor;
            }
            assert_eq!(cursor, window.end);
            assert!(q.series_part(now, RangeLimits::MAX).is_err());
            // After the bar closes, a fresh request includes that last open.
            assert_eq!(q.series_window(now + step)?, cursor..cursor + step);
        }
        Ok(())
    }

    #[test]
    fn series_preserves_request_and_exchange_restrictions() {
        let mut q = range("binance", "2024-01-01T00:00:00Z", "2025-01-01T00:00:00Z");
        let now = q.window().end;
        let rejected = |q: &Request| {
            assert!(q.series_part(now, RangeLimits::MAX).is_err());
            assert!(q.series_tail(now, RangeLimits::MAX).is_err());
        };
        rejected(&q);
        q.source = Some(Kind::Recent);
        rejected(&q);
        q.source = Some(Kind::Samples);
        rejected(&q);
        q.exchange = "hyperliquid".into();
        q.feed = Feed::Kline;
        rejected(&q);
        // The newest 31 days fit the 5000-candle cap, but a full year does not.
        q.kline_interval = Some("1h".into());
        rejected(&q);
        q.kline_interval = None;
        q.exchange = "binance".into();
        q.feed = Feed::Trades;
        q.source = Some(Kind::Archive);
        rejected(&Request {
            to_ms: None,
            ..q.clone()
        });
        rejected(&Request {
            to_ms: Some(now + 1),
            ..q.clone()
        });
        rejected(&Request {
            from_ms: START - 1,
            ..q.clone()
        });
        rejected(&Request {
            after_id: Some(1),
            ..q.clone()
        });
        rejected(&Request {
            conversion: Conversion::Parallel,
            ..q.clone()
        });
        q.to_ms = Some(u64::MAX);
        assert!(q.series_window(u64::MAX).is_err());
    }

    #[test]
    fn nominal_period_limits_follow_venue_boundaries_even_in_a_leap_year() -> Result<()> {
        let mut q = range("binance", "2024-01-01T00:00:00Z", "2025-01-01T00:00:00Z");
        let now = q.window().end + 60 * DAY;
        let mut limits = RangeLimits {
            daily_files: 366,
            ..RangeLimits::default()
        };
        assert!(q.clone().plan(now).is_err());
        let calendar = q.clone().plan_with_limits(now, limits)?;
        assert_eq!(calendar.archives.len(), 366);
        assert_eq!(calendar.archives[59].date, "2024-02-29");
        assert_eq!(calendar.archives.last().unwrap().end_ms, q.window().end);
        // The same UTC request overlaps one extra UTC+8 trading day.
        q.exchange = "okx".into();
        assert!(q.clone().plan_with_limits(now, limits).is_err());
        let accepted = q.clone().plan_with_limits(now, RangeLimits::MAX)?;
        assert_eq!(accepted.archives.len(), 367);
        assert_eq!(accepted.request.restore_plan(now)?.archives.len(), 367);
        q.to_ms = Some(q.window().end + DAY);
        assert!(q.restore_plan(now).is_err());

        let mut gate = range("gate", "2024-01-15T00:00:00Z", "2025-01-15T00:00:00Z");
        limits.monthly_files = 12;
        assert!(gate.clone().plan_with_limits(now, limits).is_err());
        assert_eq!(
            gate.clone()
                .plan_with_limits(now, RangeLimits::MAX)?
                .archives
                .len(),
            13
        );
        gate.feed = Feed::OrderBook;
        gate.to_ms = Some(gate.from_ms + 31 * DAY);
        assert_eq!(
            gate.clone()
                .plan_with_limits(now, RangeLimits::MAX)?
                .archives
                .len(),
            744
        );
        gate.to_ms = Some(gate.window().end + 1);
        assert!(gate.plan_with_limits(now, RangeLimits::MAX).is_err());
        Ok(())
    }

    #[test]
    fn kline_limits_preserve_venue_retention_and_recent_trade_caps() -> Result<()> {
        let mut q = range("binance", "2024-01-01T00:00:00Z", "2025-01-01T00:00:00Z");
        let now = q.window().end + DAY;
        q.feed = Feed::Kline;
        assert!(q.clone().plan(now).is_err());
        let accepted = q.clone().plan_with_limits(now, RangeLimits::MAX)?;
        assert!(accepted.request.restore_plan(now).is_ok());
        q.to_ms = Some(q.window().end + 1);
        assert!(q.clone().plan_with_limits(now, RangeLimits::MAX).is_err());
        q.to_ms = Some(now - DAY);
        q.exchange = "hyperliquid".into();
        assert!(q.clone().plan_with_limits(now, RangeLimits::MAX).is_err());
        q.kline_interval = Some("1d".into());
        assert!(q.plan_with_limits(now, RangeLimits::MAX).is_ok());

        let mut short = range(
            "binance",
            "2024-01-01T00:00:00Z",
            "2024-01-02T00:00:00.001Z",
        );
        let lowered = RangeLimits {
            daily_files: 1,
            kline_days: 1,
            ..RangeLimits::default()
        };
        assert!(short.clone().plan(now).is_ok());
        assert!(short.clone().plan_with_limits(now, lowered).is_err());
        short.feed = Feed::Kline;
        assert!(short.clone().plan_with_limits(now, lowered).is_err());
        short.feed = Feed::Trades;
        short.source = Some(Kind::Recent);
        assert!(short.plan_with_limits(now, RangeLimits::MAX).is_err());
        Ok(())
    }

    #[test]
    fn mexc_aggregate_enforces_the_advertised_hour_before_fetching() -> Result<()> {
        let mut q = range("mexc", "2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z");
        q.market = Market::Spot;
        q.feed = Feed::AggTrades;
        q.source = Some(Kind::Recent);
        let now = q.window().end + DAY;
        assert_eq!(q.clone().plan(now)?.request.window(), q.window());
        for span in [HOUR + 1, 12 * HOUR] {
            q.to_ms = Some(q.from_ms + span);
            assert!(q.clone().plan(now).is_err());
            assert_eq!(q.clone().restore_plan(now)?.request.window(), q.window());
        }
        q.feed = Feed::Trades;
        assert!(q.plan(now).is_ok());
        Ok(())
    }

    #[test]
    fn kline_source_checks_interval_and_has_its_own_time_limit() -> Result<()> {
        let mut q = range("binance", "2025-01-01T00:00:00Z", "2025-02-01T00:00:00Z");
        q.feed = Feed::Kline;
        let now = q.window().end + DAY;
        let plan = q.clone().plan(now)?;
        assert_eq!(plan.schema_version, 2);
        assert_eq!(plan.request.source, Some(Kind::Samples));
        assert_eq!(plan.request.kline_interval.as_deref(), Some("1m"));
        assert!(plan.archives.is_empty());
        q.kline_interval = Some("15m".to_string());
        assert!(q.clone().plan(now).is_ok());
        for bad in [
            Request {
                kline_interval: Some("1M".into()),
                ..q.clone()
            },
            Request {
                to_ms: Some(now),
                ..q.clone()
            },
            Request {
                to_ms: None,
                ..q.clone()
            },
            Request {
                source: Some(Kind::Recent),
                ..q.clone()
            },
            Request {
                source: Some(Kind::Archive),
                ..q.clone()
            },
            Request {
                conversion: Conversion::Parallel,
                ..q.clone()
            },
            Request {
                feed: Feed::Trades,
                ..q
            },
        ] {
            assert!(bad.plan(now).is_err());
        }
        Ok(())
    }

    #[test]
    fn okx_calendar_guards_follow_the_actual_clip_and_nominal_checkpoints() -> Result<()> {
        let request = range("okx", "2024-02-28T16:00:00Z", "2024-02-29T16:00:00Z");
        let from = request.from_ms;
        let end = request.window().end;
        let mut plan = request.clone().plan(end)?;
        assert_eq!(plan.archives.len(), 1);
        plan.guard_okx(end, false)?;
        assert_eq!(plan.archives.len(), 3);
        assert_eq!(plan.archives[0].date, "2024-02-28");
        assert!(plan.archives[0].guard);
        assert!(!plan.archives[1].guard);
        assert_eq!(plan.archives[2].date, "2024-03-01");
        assert_eq!(plan.archives[2].status, Availability::Missing);

        for (a, b, n) in [(HOUR, HOUR, 1), (HOUR - 1, HOUR, 2), (HOUR, HOUR - 1, 2)] {
            let mut clipped = Request {
                from_ms: from + a,
                to_ms: Some(end - b),
                ..request.clone()
            }
            .plan(end + DAY)?;
            clipped.guard_okx(end + DAY, false)?;
            assert_eq!(clipped.archives.len(), n);
        }

        let long = Request {
            to_ms: Some(from + 31 * DAY),
            ..request
        };
        let now = from + 33 * DAY;
        let mut full = long.clone().plan(now)?;
        assert_eq!(full.archives.len(), 31);
        full.guard_okx(now, false)?;
        assert_eq!(full.archives.len(), 33);
        let mut resumed = long.plan(now)?;
        resumed.archives.drain(..25);
        resumed.guard_okx(now, true)?;
        assert_eq!(resumed.archives.len(), 8);
        assert!(resumed.archives[0].replay);
        assert_eq!(resumed.archives[0].url, full.archives[25].url);
        assert!(resumed.archives[1..].iter().all(|f| !f.replay));
        Ok(())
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
        let restored = query().restore_plan(now + DAY)?;
        assert_eq!(restored.request.window(), recent.request.window());
        assert!(restored.request.plan(now + DAY).is_err());
        assert!(
            Request {
                to_ms: Some(now + DAY),
                ..query()
            }
            .restore_plan(now + DAY)
            .is_err()
        );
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
