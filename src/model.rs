use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// Validate decimal strings before they consume space in a bounded queue.
pub(crate) fn check_amount(value: &str) -> Result<()> {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    ensure!(
        value.len() <= 64
            && match value.split_once('.') {
                Some((whole, fraction)) => digits(whole) && digits(fraction),
                None => digits(value),
            },
        "Invalid decimal amount"
    );
    Ok(())
}

/// Compare validated, non-negative decimals without rounding.
pub(crate) fn price(value: &str) -> (usize, &str, &str) {
    let (integer, fraction) = value.split_once('.').unwrap_or((value, ""));
    let integer = integer.trim_start_matches('0');
    (integer.len(), integer, fraction.trim_end_matches('0'))
}

pub fn normalize_symbol(input: &str) -> Result<String> {
    let mut symbol = String::with_capacity(input.len().min(40));
    for b in input.trim().bytes() {
        match b {
            b'-' | b'/' | b'_' | b' ' => (),
            _ if b.is_ascii_alphanumeric() => symbol.push(b.to_ascii_uppercase() as char),
            _ => anyhow::bail!("Invalid character in symbol"),
        }
    }
    ensure!((2..=40).contains(&symbol.len()), "Invalid symbol length");
    Ok(symbol)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Market {
    Spot,
    Futures,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Feed {
    Trades,
    AggTrades,
    #[serde(alias = "orderbook")]
    OrderBook,
    OrderBookL2,
    BookTicker,
    Liquidations,
    OpenInterest,
    MarkPrice,
}

impl Feed {
    pub fn is_trade(self) -> bool {
        matches!(self, Self::Trades | Self::AggTrades)
    }

    pub fn available_on(self, market: Market) -> bool {
        market == Market::Futures
            || self.is_trade()
            || matches!(self, Self::OrderBook | Self::OrderBookL2 | Self::BookTicker)
    }

    pub fn policy(self, exchange: &dyn Exchange) -> IdPolicy {
        if self.is_trade() {
            exchange.id_policy()
        } else {
            IdPolicy::Observation
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Subscription {
    pub exchange: String,
    pub market: Market,
    pub symbol: String,
    pub feed: Feed,
    pub interval_minutes: u32,
    pub retention_hours: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depth: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_ms: Option<u32>,
}

/// Use one stream key for the display name, the domain and the API identifier.
pub fn exchange_key(input: &str) -> String {
    match input.to_ascii_lowercase() {
        name if matches!(name.as_str(), "gate.io" | "gateio") => "gate".into(),
        name => name,
    }
}

impl Subscription {
    pub fn normalized(mut self) -> Result<Self> {
        self.exchange = exchange_key(&self.exchange);
        ensure!(
            !self.exchange.is_empty()
                && self.exchange.len() <= 32
                && self.exchange.bytes().all(|b| b.is_ascii_alphanumeric()),
            "Invalid exchange"
        );
        self.symbol = normalize_symbol(&self.symbol)?;
        ensure!(
            self.interval_minutes > 0 && 1440u32.is_multiple_of(self.interval_minutes),
            "interval_minutes must be a positive divisor of 1440"
        );
        ensure!(
            (1..=720).contains(&self.retention_hours) && self.retention_ms() >= self.interval_ms(),
            "retention_hours must be 1 to 720 and cover at least one interval"
        );
        ensure!(
            self.retention_ms().div_ceil(self.interval_ms()) <= 10_000,
            "Use a larger interval or shorter retention (maximum 10000 snapshots)"
        );
        self.normalize_book()?;
        Ok(self)
    }
    pub fn id(&self) -> String {
        let market = match self.market {
            Market::Spot => "spot",
            Market::Futures => "futures",
        };
        let feed = match self.feed {
            Feed::Trades => "trades",
            Feed::AggTrades => "agg_trades",
            Feed::OrderBook => "order_book",
            Feed::OrderBookL2 => "order_book_l2",
            Feed::BookTicker => "book_ticker",
            Feed::Liquidations => "liquidations",
            Feed::OpenInterest => "open_interest",
            Feed::MarkPrice => "mark_price",
        };
        let mut name = format!("{}-{market}-{}-{feed}", self.exchange, self.symbol);
        self.book_suffix(&mut name);
        name
    }
    pub fn interval_ms(&self) -> u64 {
        self.interval_minutes as u64 * 60_000
    }
    pub fn retention_ms(&self) -> u64 {
        self.retention_hours as u64 * 3_600_000
    }
}

/// Preserve the native identifier in snapshots, including UUIDs and leading zeros.
#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TradeId {
    Numeric(u64),
    Text(String),
    /// Some public market feeds do not send an identifier.
    Absent,
}

impl TradeId {
    pub fn number(&self) -> Option<u64> {
        match self {
            Self::Numeric(n) => Some(*n),
            Self::Text(_) | Self::Absent => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum IdPolicy {
    Sequential,
    Opaque,
    /// Snapshot observations may repeat, and independent liquidation reports
    /// can have identical timestamps. Never infer gaps or coalesce these rows.
    Observation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryMode {
    None,
    Recent,
    Paged,
}

/// Native fill identity within a single stream. IDs need not be ordered
/// or globally unique, including for different millisecond timestamps.
#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct TradeKey {
    pub trade_ms: u64,
    pub id: TradeId,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct Interruption {
    pub before: TradeKey,
    pub after: TradeKey,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reconciliation {
    Verified,
    Recovered,
    Partial,
    Unrecoverable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trade {
    pub id: TradeId,
    /// A REST recovery retains its true fetch time even in an earlier window.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recovered: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantity_unit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trade_count: Option<u64>,
    pub price: String,
    pub quantity: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_quantity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_rpi_trade: Option<bool>,
    pub buyer_maker: bool,
    pub trade_ms: u64,
    pub event_ms: Option<u64>,
    pub received_ms: u64,
    pub first_id: Option<u64>,
    pub last_id: Option<u64>,
}

pub(crate) mod books;
mod observations;
pub use observations::{BookKind, BookReason, MarketData, Observation, Record};

impl Trade {
    pub fn key(&self) -> TradeKey {
        TradeKey {
            trade_ms: self.trade_ms,
            id: self.id.clone(),
        }
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TimeBasis {
    #[default]
    ReceivedMs,
    SourceMs,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    /// Archive layout is private. API lengths and digests cover only gzip.
    #[serde(skip)]
    pub(crate) packed: bool,
    pub start_ms: u64,
    pub end_ms: u64,
    pub rows: u64,
    pub bytes: u64,
    /// Lowercase digest of this exact gzip member. Older archives omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Inclusive extrema of trade_ms or source_ms, including recovered rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_min_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_max_ms: Option<u64>,
    /// Zero means no row has a source time. None means unindexed legacy data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_rows: Option<u64>,
    pub first_id: TradeId,
    pub last_id: TradeId,
    pub partial: bool,
    pub gaps: u64,
    #[serde(default)]
    pub recovered: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_trade_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interruptions: Vec<Interruption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation: Option<Reconciliation>,
}

/// A bulk download pins the selected revisions. It does not need to retain
/// digests, IDs or interruption histories for the lifetime of the response.
#[derive(Clone, Copy)]
pub(crate) struct ArchiveMember {
    pub start_ms: u64,
    pub end_ms: u64,
    pub bytes: u64,
    pub recovered: u64,
    pub packed: bool,
}

impl ArchiveMember {
    pub fn valid_archive_size(&self, length: u64) -> bool {
        self.bytes != 0
            && if self.packed {
                length > self.bytes
            } else {
                length == self.bytes
            }
    }
}

impl Snapshot {
    pub(crate) fn member(&self) -> ArchiveMember {
        ArchiveMember {
            start_ms: self.start_ms,
            end_ms: self.end_ms,
            bytes: self.bytes,
            recovered: self.recovered,
            packed: self.packed,
        }
    }

    pub(crate) fn valid_archive_size(&self, length: u64) -> bool {
        self.member().valid_archive_size(length)
    }

    pub(crate) fn source_overlap(&self, from: u64, to: u64) -> bool {
        // A partial index gives no information about untimestamped rows. Return
        // the entire window if we cannot rule out an intersection.
        match (self.source_rows, self.source_min_ms, self.source_max_ms) {
            (Some(rows), Some(first), Some(last)) if rows == self.rows => {
                first < to && last >= from
            }
            _ => true,
        }
    }

    pub(crate) fn note_source(&mut self, ms: u64) {
        self.source_min_ms = Some(self.source_min_ms.map_or(ms, |prev| prev.min(ms)));
        self.source_max_ms = Some(self.source_max_ms.map_or(ms, |prev| prev.max(ms)));
        *self.source_rows.get_or_insert(0) += 1;
    }

    pub(crate) fn valid_index(&self) -> bool {
        let bounds = match (self.source_rows, self.source_min_ms, self.source_max_ms) {
            (None | Some(0), None, None) => true,
            (Some(count), Some(min), Some(max)) => count > 0 && count <= self.rows && min <= max,
            _ => false,
        };
        bounds
            && self.sha256.as_ref().is_none_or(|digest| {
                digest.len() == 64
                    && digest
                        .bytes()
                        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
    }

    pub fn note_recovery(&mut self, added: u64, complete: bool) {
        use Reconciliation::*;
        let result = match (complete, added) {
            (true, 0) => Verified,
            (true, _) => Recovered,
            (false, 0) => Unrecoverable,
            (false, _) => Partial,
        };
        self.reconciliation = self.reconciliation.max(Some(result));
    }
}

/// A transport owns decoding, pacing and heartbeat checks. The engine owns
/// supervision, bounded delivery, storage, statistics and the control plane.
#[async_trait::async_trait]
pub trait Exchange: Send + Sync {
    fn feeds(&self) -> &'static [Feed] {
        &[Feed::Trades]
    }

    fn id_policy(&self) -> IdPolicy {
        IdPolicy::Opaque
    }

    fn supports(&self, market: Market, feed: Feed) -> bool {
        feed.available_on(market)
            && self.feeds().contains(&match feed {
                Feed::OrderBookL2 | Feed::BookTicker => Feed::OrderBook,
                _ => feed,
            })
    }

    /// Polling is part of the observed data age, so it has a separate target.
    fn polls(&self, _market: Market, _feed: Feed) -> bool {
        false
    }

    /// Connection budget shared across all markets for this exchange.
    fn exchange_limit(&self) -> Option<usize> {
        None
    }

    /// Optional per-market, per-feed cap for upstream rate budgets.
    fn stream_limit(&self, _market: Market, _feed: Feed) -> Option<usize> {
        None
    }

    /// Fetch available native fills from an inclusive sequential ID range.
    async fn backfill(
        &self,
        _config: &Subscription,
        _first: u64,
        _last: u64,
    ) -> Result<Vec<Trade>> {
        anyhow::bail!("This exchange does not support trade recovery")
    }

    /// Public history can differ across markets of the same exchange.
    fn history_mode(&self, _market: Market, _feed: Feed) -> HistoryMode {
        HistoryMode::None
    }

    /// Native fills, newest first. Paged histories accept an exclusive cursor.
    async fn history(
        &self,
        _config: &Subscription,
        _before: Option<&TradeId>,
    ) -> Result<Vec<Trade>> {
        anyhow::bail!("This feed has no trade history")
    }

    async fn pairs(&self, market: Market) -> Result<Vec<String>>;
    async fn stream(&self, config: &Subscription, sink: &mut crate::engine::Sink) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_pairs() {
        for raw in ["btc-usdt", "btc/usdt", " BTC_USDT ", "BTCUSDT"] {
            assert_eq!(normalize_symbol(raw).unwrap(), "BTCUSDT");
        }
        for raw in ["../../foo", "///", "ŁTC", "x;drop", "ABC?"] {
            assert!(normalize_symbol(raw).is_err());
        }
    }
}
