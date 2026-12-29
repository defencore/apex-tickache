//! Native, UTC-aligned candles. The interval belongs to the instrument stream,
//! independently of the recorder's receipt-window duration.
mod major;
mod other;
mod special;
mod transport;

use crate::model::candles::LOOKBACK;
use crate::{
    engine::Sink,
    exchange::{PageControl, PublicPages, archives::RangeLimits},
    model::{
        Exchange, Feed, Market, MarketData, Observation, Subscription, TradeId, candle_ms, now_ms,
    },
};
use anyhow::{Context, Result, ensure};
use std::{collections::BTreeSet, ops::Range, time::Duration};
pub(crate) use transport::RateLimited;
use transport::{Target, limited};

const DAY: u64 = 86_400_000;
// REST caches can report a different close for a few seconds after UTC
// rollover. Keep these updates pending without increasing the poll rate.
const SETTLE_MS: u64 = 6_000;
const RECHECK_MS: u64 = 2_000;
const SETTLED_MS: u64 = 15_000;

#[derive(Debug)]
pub(crate) struct Unsettled;
impl std::fmt::Display for Unsettled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The exchange has not confirmed all returned candles yet. Retry shortly.")
    }
}
impl std::error::Error for Unsettled {}

#[derive(Debug)]
pub(crate) struct HistoryRange(String);

impl std::fmt::Display for HistoryRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for HistoryRange {}

// Allow the newest closed interval to settle even if the third request
// returned a changed value. One final recheck can confirm that new value.
// Keep the number of requests bounded even when the host clock moves.
fn recheck_at(end: u64, requested: u64, attempt: usize, pending: bool) -> Result<Option<u64>> {
    if !pending && requested >= end + SETTLED_MS {
        return Ok(None);
    }
    if attempt >= 4 {
        return Err(Unsettled.into());
    }
    let age = if attempt < 2 { SETTLE_MS } else { SETTLED_MS };
    Ok(Some((end + age).max(requested + RECHECK_MS)))
}
const ALL: &[&str] = &["1m", "5m", "15m", "30m", "1h", "4h", "1d"];
const INTRADAY: &[&str] = &["1m", "5m", "15m", "30m", "1h", "4h"];

pub(crate) fn intervals(exchange: &str, _market: Market) -> &'static [&'static str] {
    match exchange {
        "htx" => INTRADAY,
        "binance" | "bitget" | "bingx" | "bybit" | "okx" | "hyperliquid" | "kucoin" | "gate"
        | "mexc" => ALL,
        _ => &[],
    }
}

pub(crate) fn stream_limit(exchange: &str) -> usize {
    match exchange {
        "hyperliquid" | "bingx" => 3,
        _ => 10,
    }
}

pub(crate) fn note(exchange: &str, market: Market) -> &'static str {
    match (exchange, market) {
        ("htx", Market::Spot) => {
            "Closed candles from the latest 2,000 bars, including the forming bar in the limit. HTX daily bars are not UTC aligned."
        }
        ("htx", Market::Futures) => {
            "Closed candles from HTX linear swaps. HTX daily bars are not UTC aligned."
        }
        ("hyperliquid", _) => {
            "Closed candles from the latest 5,000 bars, including the forming bar in the limit."
        }
        ("gate", _) => {
            "Closed candles from the latest 10,000 intervals. Contract volume is preserved where supplied."
        }
        ("bingx", Market::Spot) => {
            "BingX uses a separate intraday archive for older bars. Precision and availability can differ. Daily history is limited to 365 days."
        }
        ("bingx", Market::Futures) => {
            "BingX limits 5m candles to 30 days and 15m candles to 90 days. Other intervals also have venue lookback limits."
        }
        _ => {
            "Closed UTC candles selected by open time. Missing intervals are counted and never filled. Availability depends on listing and venue retention."
        }
    }
}

pub(super) fn aligned(range: Range<u64>, now: u64, step: u64) -> Range<u64> {
    let start = range.start.div_ceil(step) * step;
    let end = (range.end.div_ceil(step) * step).min(now / step * step);
    start..end
}

pub(crate) fn validate_range(
    exchange: &str,
    market: Market,
    interval: &str,
    range: Range<u64>,
    now: u64,
) -> Result<Range<u64>> {
    ensure!(
        intervals(exchange, market).contains(&interval),
        "Unsupported kline_interval"
    );
    ensure!(
        range.start >= 1_483_228_800_000
            && range.start < range.end
            && range.end <= now
            && range.end - range.start <= RangeLimits::MAX.kline_days * DAY,
        "Select a past Kline range of up to {} days",
        RangeLimits::MAX.kline_days
    );
    let step = candle_ms(interval)?;
    let aligned = aligned(range, now, step);
    ensure!(
        !aligned.is_empty(),
        "No completed candle opens in the selected interval"
    );
    let limit = match (exchange, market) {
        ("htx", Market::Spot) => Some(2000u64),
        ("hyperliquid", _) => Some(5000),
        ("gate", _) => Some(10_000),
        _ => None,
    };
    if let Some(count) = limit {
        let first = (now / step).saturating_sub(count - 1) * step;
        ensure!(
            aligned.start >= first,
            "The exchange only serves the latest {count} candles for {interval}. Choose a later start or a longer interval."
        );
    }
    if exchange == "bingx" {
        let days = match (market, interval) {
            (Market::Spot, "1d") => Some(365),
            (Market::Futures, "1m") => Some(360),
            (Market::Futures, "5m") => Some(30),
            (Market::Futures, "15m") => Some(90),
            (Market::Futures, "30m") => Some(365),
            (Market::Futures, "1h") => Some(730),
            (Market::Futures, "4h") => Some(1095),
            _ => None,
        };
        if let Some(days) = days {
            ensure!(
                now - aligned.start <= days * DAY,
                "BingX restricts {interval} candles to the latest {days} days"
            );
        }
    }
    Ok(aligned)
}

#[derive(Clone)]
struct Series {
    exchange: String,
    market: Market,
    wire: String,
    interval: String,
    step: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Candle {
    open_ms: u64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    volume_unit: &'static str,
    quote_volume: Option<String>,
    trade_count: Option<u64>,
    confirmed: Option<bool>,
}

impl Series {
    // A queued job can outlive a rolling lookback during discovery,
    // pressure or a retry. Only the still-unfetched page must fit.
    fn check_history_page(&self, range: &Range<u64>, now: u64) -> Result<()> {
        let checked = validate_range(
            &self.exchange,
            self.market,
            &self.interval,
            range.clone(),
            now,
        )
        .map_err(|error| HistoryRange(error.to_string()))?;
        ensure!(&checked == range, "Kline page changed its pinned range");
        Ok(())
    }

    async fn new(adapter: &dyn Exchange, config: &Subscription) -> Result<Self> {
        let interval = config
            .kline_interval
            .as_ref()
            .context("Missing kline_interval")?;
        Ok(Self {
            exchange: config.exchange.clone(),
            market: config.market,
            interval: interval.clone(),
            step: candle_ms(interval)?,
            wire: adapter.kline_symbol(config).await?,
        })
    }

    fn limit(&self) -> u64 {
        match self.exchange.as_str() {
            "gate" | "mexc" | "kucoin" => other::limit(self),
            "htx" | "hyperliquid" => special::limit(self),
            _ => major::limit(self),
        }
    }

    fn live_range(&self, start: u64, active: u64) -> Range<u64> {
        // The latest-N endpoints count from the venue's current candle.
        // An expanded poll can spend the last part of the interval waiting
        // for admission. Reserve one rollover slot so its oldest outstanding
        // opening is still returned. Explicit start-time routes already pin it.
        let pinned = matches!(
            (self.exchange.as_str(), self.market),
            ("hyperliquid" | "kucoin", _) | ("mexc", Market::Futures)
        );
        let rollover = !pinned && start < active.saturating_sub(2 * self.step);
        start..active + (1 + u64::from(rollover)) * self.step
    }

    fn observation(&self, bar: Candle, received_ms: u64, closed: bool) -> Observation {
        Observation {
            id: TradeId::Numeric(bar.open_ms),
            source_ms: Some(bar.open_ms),
            event_ms: None,
            received_ms,
            data: MarketData::Kline {
                interval: self.interval.clone(),
                open_ms: bar.open_ms,
                close_ms: bar.open_ms + self.step - 1,
                open: bar.open,
                high: bar.high,
                low: bar.low,
                close: bar.close,
                volume: bar.volume,
                volume_unit: bar.volume_unit.into(),
                quote_volume: bar.quote_volume,
                trade_count: bar.trade_count,
                closed,
            },
        }
    }
}

/// A fixed cut. Even a slow download that crosses a UTC boundary cannot add
/// the current candle to its last page.
pub(crate) struct History<'a> {
    adapter: &'a dyn Exchange,
    control: &'a dyn PageControl,
    series: Series,
    remaining: Range<u64>,
    expected: u64,
}
impl<'a> History<'a> {
    pub(crate) async fn new(
        adapter: &'a dyn Exchange,
        control: &'a dyn PageControl,
        exchange: &str,
        market: Market,
        symbol: &str,
        interval: &str,
        range: Range<u64>,
    ) -> Result<Self> {
        let remaining = validate_range(exchange, market, interval, range, now_ms())
            .map_err(|error| HistoryRange(error.to_string()))?;
        let config = Subscription {
            exchange: exchange.into(),
            market,
            symbol: symbol.into(),
            feed: Feed::Kline,
            kline_interval: Some(interval.to_string()),
            interval_minutes: 1,
            retention_hours: 1,
            depth: None,
            update_ms: None,
        }
        .normalized()?;
        // A cold catalog lookup also consumes the job's input budget.
        let (series, _) = PublicPages::new(Some(control))
            .run(Series::new(adapter, &config))
            .await?;
        let expected = (remaining.end - remaining.start) / series.step;
        Ok(Self {
            adapter,
            control,
            series,
            remaining,
            expected,
        })
    }

    pub(crate) fn expected(&self) -> u64 {
        self.expected
    }

    pub(crate) fn remaining(&self) -> Range<u64> {
        self.remaining.clone()
    }

    pub(crate) async fn next(&mut self) -> Result<Option<Vec<Observation>>> {
        if self.remaining.is_empty() {
            return Ok(None);
        }
        let s = &self.series;
        let start = self.remaining.start;
        let end = self.remaining.end.min(start + s.limit() * s.step);
        let mut result = Vec::new();
        let mut page_state = PageFinality::default();
        // All transport retries and settlement rechecks for this logical
        // page share an active-transfer timeout. Each request is admitted
        // and charged separately, including discarded or malformed pages.
        let mut budget = PublicPages::new(Some(self.control));
        let mut range = start..end;
        for attempt in 0.. {
            let page = s
                .page(self.adapter, range, Target::History(&mut budget))
                .await?;
            let requested = page.requested_ms.min(page.received_ms);
            if attempt == 0 {
                result.reserve(page.rows.len());
            }
            let prior = result.len();
            for bar in page.rows {
                if page_state.accept(&bar, s.step, end, requested, &result[..prior]) {
                    result.push(s.observation(bar, page.received_ms, true));
                }
            }
            if prior > 0 && result.len() > prior {
                // Keep the completed prefix searchable across sparse retries.
                // The decoder already orders and deduplicates each response.
                result.sort_unstable_by_key(|row| row.source_ms);
            }
            let Some((span, retry)) = page_state.retry(s.step, end, requested, attempt)? else {
                break;
            };
            range = span;
            let wait = retry.saturating_sub(now_ms()).min(SETTLED_MS);
            tokio::time::sleep(Duration::from_millis(wait)).await;
        }
        // Advance by the requested span even when no trades occurred or the
        // venue returned fewer rows. The caller reports absent slots.
        self.remaining.start = end;
        Ok(Some(result))
    }
}

#[derive(Default)]
struct PageFinality {
    pending: BTreeSet<u64>,
    tail_confirmed: bool,
    finality: Finality,
}

impl PageFinality {
    fn accept(
        &mut self,
        bar: &Candle,
        step: u64,
        end: u64,
        requested: u64,
        accepted: &[Observation],
    ) -> bool {
        let close = bar.open_ms + step;
        // A retry spanning provisional openings can also supply a candle
        // missing from the first page. Skip only already confirmed openings.
        if !accepted.is_empty()
            && accepted
                .binary_search_by_key(&Some(bar.open_ms), |row| row.source_ms)
                .is_ok()
        {
            return false;
        }
        if self.finality.confirmed(bar, close, requested) {
            self.pending.remove(&bar.open_ms);
            self.tail_confirmed |= close == end;
            true
        } else {
            self.pending.insert(bar.open_ms);
            false
        }
    }

    // All unresolved openings share one bounded retry budget. A later close
    // or a sparse retry must never hide a known provisional candle.
    fn retry(
        &self,
        step: u64,
        end: u64,
        requested: u64,
        attempt: usize,
    ) -> Result<Option<(Range<u64>, u64)>> {
        if self.tail_confirmed && self.pending.is_empty() {
            return Ok(None);
        }
        // An absent final slot can also need extra time to appear. Narrow
        // the next request to just the unresolved span once the tail settles.
        let to = match self.pending.last() {
            Some(&last) if self.tail_confirmed || requested >= end + SETTLED_MS => last + step,
            _ => end,
        };
        let from = self.pending.first().copied().unwrap_or(to - step);
        Ok(recheck_at(to, requested, attempt, !self.pending.is_empty())?.map(|ms| (from..to, ms)))
    }
}

#[derive(Default)]
struct Finality {
    settling: Option<(Candle, u64)>,
}

impl Finality {
    fn confirmed(&mut self, bar: &Candle, end: u64, requested: u64) -> bool {
        let Some(age) = requested.checked_sub(end) else {
            return false;
        };
        if let Some(finality) = bar.confirmed {
            return finality;
        }
        // At most one interval can be settling (minimum step is one minute).
        // Older recovered bars do not need a second network request.
        if age >= SETTLED_MS
            && self
                .settling
                .as_ref()
                .is_none_or(|(b, _)| b.open_ms != bar.open_ms)
        {
            return true;
        }
        if let Some((previous, since)) = &self.settling
            && previous == bar
        {
            if age >= SETTLE_MS && requested.saturating_sub(*since) >= RECHECK_MS {
                self.settling = None;
                return true;
            }
        } else {
            self.settling = Some((bar.clone(), requested));
        }
        false
    }
}

#[derive(Default)]
pub(crate) struct Live {
    // A later close does not prove that earlier openings were finalized.
    finalized: BTreeSet<u64>,
    first_open: Option<u64>,
    index_revision: Option<u64>,
    expanded_at: Option<u64>,
    finality: Finality,
    current: Option<Candle>,
}

impl Live {
    async fn refresh_tail(&mut self, sink: &Sink, now: u64) -> Result<()> {
        let revision = sink.candle_revision();
        // A failed first poll leaves no late rows to invalidate the cached
        // marker when the host clock is subsequently corrected.
        let rollback = self.first_open.is_some_and(|first| first > now);
        if self.index_revision != Some(revision) || rollback {
            self.restore_tail(revision, sink.candle_tail(now).await?);
            if rollback {
                self.expanded_at = None;
                self.finality = Finality::default();
            }
        }
        Ok(())
    }

    fn restore_tail(&mut self, revision: u64, (first, closed): (u64, BTreeSet<u64>)) {
        // Withdrawing the oldest (or only) archive must not move the
        // beginning of live coverage past the newly missing openings.
        self.first_open = Some(self.first_open.map_or(first, |old| old.min(first)));
        self.finalized = closed;
        self.current = None;
        self.index_revision = Some(revision);
    }

    fn poll_start(&mut self, active: u64, step: u64, retention: u64, now: u64) -> u64 {
        // Stay on the UTC grid. Even a legacy cache shorter than a candle
        // needs the previous opening to record its final update.
        let (oldest, ordinary) = crate::model::candles::poll_bounds(active, step, retention);
        self.finalized.retain(|t| *t >= oldest);
        // Extend a normal poll, without extra HTTP requests. Bound the cost
        // of retrying slots that a sparse market may never publish.
        if self
            .expanded_at
            .is_none_or(|ms| now.saturating_sub(ms) >= 60_000)
        {
            let start = self.first_open.unwrap_or(active).max(oldest);
            if let Some(missing) = (start..ordinary)
                .step_by(step as usize)
                .find(|t| !self.finalized.contains(t))
            {
                return missing;
            }
        }
        ordinary
    }

    fn poll_succeeded(&mut self, start: u64, active: u64, step: u64, received_ms: u64) {
        if start < active.saturating_sub(2 * step) {
            self.expanded_at = Some(received_ms);
        }
    }

    pub(crate) async fn run(
        &mut self,
        adapter: &dyn Exchange,
        cfg: &Subscription,
        sink: &mut Sink,
    ) -> Result<()> {
        // Persist the opening before discovery or throttling can delay
        // the first poll past a candle boundary.
        self.refresh_tail(sink, now_ms()).await?;
        transport::wait_live(&cfg.exchange, cfg.market).await?;
        let s = Series::new(adapter, cfg).await?;
        let cadence = match s.exchange.as_str() {
            "hyperliquid" | "bingx" => 6,
            _ => 3,
        };
        let mut first = true;
        loop {
            let now = now_ms();
            self.refresh_tail(sink, now).await?;
            let active = now / s.step * s.step;
            let next = tokio::time::Instant::now() + Duration::from_secs(cadence);
            let start = self.poll_start(active, s.step, cfg.retention_ms(), now);
            let page = s
                .page(adapter, s.live_range(start, active), Target::Live(sink))
                .await?;
            let current_open = page.received_ms / s.step * s.step;
            if first {
                sink.connected();
                first = false;
            }
            for bar in page.rows {
                let end = bar.open_ms + s.step;
                if self.first_open.is_some_and(|first| bar.open_ms < first)
                    || self.finalized.contains(&bar.open_ms)
                    || bar.open_ms > page.received_ms
                    || page.received_ms.saturating_sub(bar.open_ms) >= (LOOKBACK + 2) * s.step
                {
                    continue;
                }
                // Never finalize an in-flight response fetched before rollover.
                // A venue's explicit pending flag takes precedence over wall time.
                let closed =
                    self.finality
                        .confirmed(&bar, end, page.requested_ms.min(page.received_ms));
                if !closed && end <= page.received_ms {
                    continue;
                }
                if !closed && self.current.as_ref() == Some(&bar) && bar.open_ms == current_open {
                    sink.candle_poll(page.received_ms);
                    continue;
                }
                if !closed && bar.open_ms != current_open {
                    continue;
                }
                let open_ms = bar.open_ms;
                let forming = (!closed).then(|| bar.clone());
                sink.observe(s.observation(bar, page.received_ms, closed), page.received)
                    .await?;
                if closed {
                    self.finalized.insert(open_ms);
                    if self
                        .current
                        .as_ref()
                        .is_some_and(|old| old.open_ms <= open_ms)
                    {
                        self.current = None;
                    }
                } else {
                    self.current = forming;
                    sink.candle_poll(page.received_ms);
                }
            }
            self.poll_succeeded(start, active, s.step, page.received_ms);
            tokio::time::sleep_until(next).await;
        }
    }
}

#[cfg(test)]
pub(crate) fn captured_final() -> Result<(String, Observation)> {
    let catalog: serde_json::Value = serde_json::from_str(include_str!("../../web/schemas.json"))?;
    let sample = &catalog["binance"]["futures.kline"]["example"];
    let at = sample["received_ms"].as_u64().unwrap();
    let series = Series {
        exchange: "binance".into(),
        market: Market::Futures,
        wire: sample["symbol"].as_str().unwrap().into(),
        interval: "1m".into(),
        step: 60_000,
    };
    let raw = sample["original"].as_str().unwrap();
    let bar = series
        .decode(raw.as_bytes(), true)?
        .into_iter()
        .find(|bar| bar.open_ms + series.step + SETTLED_MS <= at)
        .context("Missing settled candle in capture")?;
    Ok((series.wire.clone(), series.observation(bar, at, true)))
}

#[cfg(test)]
mod tests;
