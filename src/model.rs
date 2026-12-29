pub(crate) mod book_freshness;
pub(crate) mod candles;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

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

/// Executions must have positive price and size. Zero remains valid for a
/// book deletion, zero-volume candle or rounded quote notional.
pub(crate) fn check_trade_amount(value: &str) -> Result<()> {
    check_amount(value)?;
    ensure!(
        value.bytes().any(|c| matches!(c, b'1'..=b'9')),
        "Trade price and quantity must be greater than zero"
    );
    Ok(())
}

#[test]
fn positive_trade_amounts_preserve_decimal_precision() {
    for zero in ["0", "00", "0.0", "000.00000000"] {
        assert!(check_amount(zero).is_ok());
        assert!(check_trade_amount(zero).is_err());
    }
    for positive in ["1", "000.000000000000000001", "100.00000000"] {
        assert!(check_trade_amount(positive).is_ok());
    }
    for malformed in ["-1", "0.0.1", "1e-5", "NaN", ""] {
        assert!(check_trade_amount(malformed).is_err());
    }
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
    Kline,
}

pub(crate) fn candle_ms(interval: &str) -> Result<u64> {
    let minutes = match interval {
        "1m" => 1,
        "5m" => 5,
        "15m" => 15,
        "30m" => 30,
        "1h" => 60,
        "4h" => 240,
        "1d" => 1440,
        _ => anyhow::bail!("Unsupported candle interval"),
    };
    Ok(minutes * 60_000)
}

impl Feed {
    pub fn is_trade(self) -> bool {
        matches!(self, Self::Trades | Self::AggTrades)
    }

    pub fn available_on(self, market: Market) -> bool {
        market == Market::Futures
            || self.is_trade()
            || matches!(
                self,
                Self::OrderBook | Self::OrderBookL2 | Self::BookTicker | Self::Kline
            )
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline_interval: Option<String>,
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
    pub fn normalized(self) -> Result<Self> {
        let config = self.normalize_stream()?;
        config.validate_window()?;
        Ok(config)
    }

    pub(crate) fn normalize_stream(mut self) -> Result<Self> {
        self.exchange = exchange_key(&self.exchange);
        ensure!(
            !self.exchange.is_empty()
                && self.exchange.len() <= 32
                && self.exchange.bytes().all(|b| b.is_ascii_alphanumeric()),
            "Invalid exchange"
        );
        self.symbol = normalize_symbol(&self.symbol)?;
        if self.feed == Feed::Kline {
            let interval = self.kline_interval.get_or_insert_with(|| "1m".into());
            ensure!(
                crate::exchange::kline::intervals(&self.exchange, self.market)
                    .contains(&interval.as_str()),
                "Unsupported kline_interval for this exchange and market"
            );
        } else {
            ensure!(
                self.kline_interval.is_none(),
                "kline_interval requires the kline feed"
            );
        }
        self.normalize_book()?;
        Ok(self)
    }

    fn validate_window(&self) -> Result<()> {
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
        Ok(())
    }

    /// Apply candle alignment only to new windows. Restores, requests for
    /// the same stream and History's internal lookups keep their own sizes.
    pub(crate) fn resolve_window(&mut self, automatic: bool, saved: Option<u32>) -> Result<()> {
        if self.feed == Feed::Kline {
            let step = (candle_ms(self.kline_interval.as_deref().unwrap_or("1m"))? / 60_000) as u32;
            if automatic {
                // Keep complete UTC receipt days together. A shorter cache
                // must still be able to seal files within its retention.
                self.interval_minutes = saved.unwrap_or(if self.retention_hours >= 24 {
                    1440
                } else {
                    step
                });
            }
            if saved != Some(self.interval_minutes) {
                ensure!(
                    self.retention_ms() >= step as u64 * 60_000,
                    "retention_hours must cover at least one candle"
                );
                ensure!(
                    self.interval_minutes.is_multiple_of(step),
                    "Kline interval_minutes must be a whole multiple of the candle duration. Omit it for automatic sizing."
                );
            }
        }
        self.validate_window()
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
            Feed::Kline => "kline",
        };
        let mut name = format!("{}-{market}-{}-{feed}", self.exchange, self.symbol);
        if self.feed == Feed::Kline {
            name.push('-');
            name.push_str(self.kline_interval.as_deref().unwrap_or("1m"));
        }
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

/// A sealed revision is shared by the store, the API cache and in-flight
/// readers. Repairs and late markers detach only the affected revision.
#[derive(Debug, Clone, Deserialize)]
#[serde(from = "SnapshotData")]
pub struct Snapshot(Arc<SnapshotData>);

impl From<SnapshotData> for Snapshot {
    fn from(data: SnapshotData) -> Self {
        Self(Arc::new(data))
    }
}

impl Serialize for Snapshot {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.as_ref().serialize(serializer)
    }
}

impl Deref for Snapshot {
    type Target = SnapshotData;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for Snapshot {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.0)
    }
}

/// Active windows update this directly. Sharing begins only at publication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotData {
    /// Archive layout is private. API lengths and digests cover only gzip.
    #[serde(skip)]
    pub(crate) packed: bool,
    /// Read from the private sidecar. The store writes this field last,
    /// outside the public revision and only after hashing the exact bytes.
    #[serde(default, skip_serializing)]
    pub(crate) metadata_crc32: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) candle_index: Option<Box<candles::CandleIndex>>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) book_freshness: Option<Box<book_freshness::BookFreshness>>,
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

/// Pin the selected revision and binary digest without retaining trade IDs,
/// interruption histories or heap allocations for each download member.
#[derive(Clone, Copy)]
pub(crate) struct ArchiveMember {
    pub start_ms: u64,
    pub end_ms: u64,
    pub bytes: u64,
    pub recovered: u64,
    pub packed: bool,
    pub digest: MemberDigest,
}

#[derive(Clone, Copy)]
pub(crate) enum MemberDigest {
    Legacy,
    Expected([u8; 32]),
    Invalid,
}

impl MemberDigest {
    pub(crate) fn parse(text: Option<&str>) -> Self {
        let Some(text) = text else {
            return Self::Legacy;
        };
        if text.len() != 64 {
            return Self::Invalid;
        }
        let nibble = |c| match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            _ => None,
        };
        let mut bytes = [0; 32];
        let (pairs, _) = text.as_bytes().as_chunks::<2>();
        for (out, &[hi, lo]) in bytes.iter_mut().zip(pairs) {
            let (Some(high), Some(low)) = (nibble(hi), nibble(lo)) else {
                return Self::Invalid;
            };
            *out = high << 4 | low;
        }
        Self::Expected(bytes)
    }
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
    pub(crate) fn revision(&self) -> String {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, self).expect("serializable snapshot metadata");
        format!("{:x}", hash.finalize())
    }

    pub(crate) fn member(&self) -> ArchiveMember {
        ArchiveMember {
            start_ms: self.start_ms,
            end_ms: self.end_ms,
            bytes: self.bytes,
            recovered: self.recovered,
            packed: self.packed,
            digest: MemberDigest::parse(self.sha256.as_deref()),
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

    pub(crate) fn valid_index(&self) -> bool {
        let bounds = match (self.source_rows, self.source_min_ms, self.source_max_ms) {
            (None | Some(0), None, None) => true,
            (Some(count), Some(min), Some(max)) => count > 0 && count <= self.rows && min <= max,
            _ => false,
        };
        bounds
            && self
                .book_freshness
                .as_ref()
                .is_none_or(|book| book.valid(self.start_ms, self.end_ms))
            && self
                .candle_index
                .as_ref()
                .is_none_or(|idx| idx.valid(self.start_ms, self.end_ms))
            && !matches!(
                MemberDigest::parse(self.sha256.as_deref()),
                MemberDigest::Invalid
            )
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

impl SnapshotData {
    pub(crate) fn checked_metadata(&self) -> bool {
        self.packed || self.metadata_crc32.is_some()
    }

    pub(crate) fn note_source(&mut self, ms: u64) {
        self.source_min_ms = Some(self.source_min_ms.map_or(ms, |prev| prev.min(ms)));
        self.source_max_ms = Some(self.source_max_ms.map_or(ms, |prev| prev.max(ms)));
        *self.source_rows.get_or_insert(0) += 1;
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

    /// Fail early if a known market quota prevents sequential backfill.
    /// Adapters must still enforce their quota at request time.
    fn check_backfill(&self, _market: Market) -> Result<()> {
        Ok(())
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

    /// Unfiltered sequential fills, oldest first, for a rolling public tail.
    async fn recent_backfill(&self, _config: &Subscription) -> Result<Vec<Trade>> {
        anyhow::bail!("This exchange does not support recent trade recovery")
    }

    /// Best-effort liveness check for a quiet or delayed sequential socket.
    /// Preserve both the native ID and execution time. Yield to recovery.
    async fn trade_head(&self, _config: &Subscription) -> Result<Option<TradeKey>> {
        Ok(None)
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

    /// Request a page starting at the cursor, including the cursor itself.
    /// Reconciliation checks the complete native key before trusting the overlap.
    async fn history_with_anchor(
        &self,
        _config: &Subscription,
        _cursor: &TradeId,
    ) -> Result<Vec<Trade>> {
        anyhow::bail!("This feed does not support anchored trade history")
    }

    /// Reuse the adapter catalog for spot aliases and perpetual contract names.
    async fn kline_symbol(&self, config: &Subscription) -> Result<String>;
    /// Some exchanges charge candles and other public calls to a single pool.
    async fn reserve_kline(&self, _bars: u64) {}
    async fn pairs(&self, market: Market) -> Result<Vec<String>>;
    async fn stream(&self, config: &Subscription, sink: &mut crate::engine::Sink) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kline_windows_use_utc_days_without_resizing_existing_streams() -> Result<()> {
        let mut config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Kline,
            kline_interval: None,
            interval_minutes: 0,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        }
        .normalize_stream()?;
        assert_eq!(config.kline_interval.as_deref(), Some("1m"));
        for &interval in crate::exchange::kline::intervals("binance", Market::Futures) {
            config.kline_interval = Some(interval.to_owned());
            for hours in [24, 25, 48, 720] {
                config.retention_hours = hours;
                config.resolve_window(true, None)?;
                assert_eq!(config.interval_ms(), 86_400_000);
                assert_eq!(config.clone().normalized()?, config);
            }
            config.retention_hours = 23;
            if interval == "1d" {
                assert!(config.resolve_window(true, None).is_err());
            } else {
                config.resolve_window(true, None)?;
                assert_eq!(config.interval_ms(), candle_ms(interval)?);
            }
        }
        // Reopening a legacy stream must honor its actual file layout.
        config.kline_interval = Some("1d".into());
        config.retention_hours = 1;
        config.resolve_window(true, Some(15))?;
        assert_eq!(config.interval_minutes, 15);
        config.resolve_window(false, Some(15))?;
        assert!(config.resolve_window(false, None).is_err());
        config.kline_interval = Some("5m".into());
        config.resolve_window(false, None)?;
        assert_eq!(config.interval_minutes, 15);
        config.retention_hours = 48;
        config.resolve_window(true, Some(15))?;
        assert_eq!(config.interval_minutes, 15);
        Ok(())
    }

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
