//! Bounded public market discovery and WebSocket transport. Each adapter
//! controls its own wire mapping, acknowledgements, pacing and liveness.
use crate::model::{normalize_symbol, now_ms};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Deserializer, de::Error};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io::Read,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    net::TcpStream,
    sync::Mutex,
    time::{sleep_until, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config,
    tungstenite::{Message, Utf8Bytes, client::IntoClientRequest, protocol::WebSocketConfig},
};

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CATALOG: usize = 16 << 20;
const FRAME_LIMIT: usize = 1 << 20;
pub(super) const CATALOG_TTL: Duration = Duration::from_secs(300);

/// Only exchange timestamps use this conversion. IDs and durations have their
/// own units. Disjoint UTC ranges (2009–2099) reject malformed scales and
/// keep the common millisecond case cheap. Truncate sub-ms fractions.
#[inline]
pub(super) fn epoch_ms(value: u64) -> Result<u64> {
    const START: u64 = 1_230_768_000; // 2009-01-01 in Unix seconds
    const END: u64 = 4_102_444_800; // 2100-01-01
    if (START * 1_000..END * 1_000).contains(&value) {
        Ok(value)
    } else if (START * 1_000_000..END * 1_000_000).contains(&value) {
        Ok(value / 1_000)
    } else if (START..END).contains(&value) {
        Ok(value * 1_000)
    } else if (START * 1_000_000_000..END * 1_000_000_000).contains(&value) {
        Ok(value / 1_000_000)
    } else {
        bail!("Invalid exchange timestamp or precision: {value}")
    }
}

/// Normalize numeric fields before any filtering, replay checks or sorting.
pub(super) fn deserialize_ms<'de, D: Deserializer<'de>>(input: D) -> Result<u64, D::Error> {
    epoch_ms(u64::deserialize(input)?).map_err(D::Error::custom)
}

pub(super) type Instruments = BTreeMap<String, String>;

/// A canonical symbol must resolve to exactly one safe venue instrument.
/// Keep collisions excluded even if an instrument appears again on a later page.
#[derive(Default)]
pub(super) struct Pairs {
    names: Instruments,
    ambiguous: BTreeSet<String>,
}

impl Pairs {
    pub fn add(&mut self, base: &str, quote: &str, native: &str) {
        if base.is_empty()
            || quote.is_empty()
            || native.is_empty()
            || native.len() > 96
            || !native
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return;
        }
        let Ok(name) = normalize_symbol(&format!("{base}{quote}")) else {
            return;
        };
        if self.ambiguous.contains(&name) {
            return;
        }
        match self.names.entry(name) {
            std::collections::btree_map::Entry::Vacant(e) => {
                e.insert(native.to_owned());
            }
            std::collections::btree_map::Entry::Occupied(e) if e.get() != native => {
                self.ambiguous.insert(e.remove_entry().0);
            }
            _ => {}
        }
    }

    pub fn finish(self) -> Instruments {
        self.names
    }
}

/// Expand exchange decimals directly from the JSON lexeme. Routing prices,
/// contract sizes or funding rates through f64 can change the last digits.
pub(super) fn decimal(raw: &str) -> Result<String> {
    let raw = raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(raw);
    let unsigned = raw.strip_prefix('-').unwrap_or(raw);
    let Some((mantissa, exponent)) = unsigned.split_once(['e', 'E']) else {
        check_amount(unsigned)?;
        ensure!(raw.len() <= 64, "Oversized decimal");
        return Ok(raw.to_owned());
    };
    check_amount(mantissa)?;
    let exponent = exponent
        .parse::<i16>()
        .context("Invalid decimal exponent")?;
    ensure!((-64..=64).contains(&exponent), "Oversized decimal exponent");
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let point = whole.len() as i16 + exponent;
    let shifted = if point <= 0 {
        format!("0.{}{digits}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
        format!("{digits}{}", "0".repeat(point as usize - digits.len()))
    } else {
        let (a, b) = digits.split_at(point as usize);
        format!("{a}.{b}")
    };
    let trimmed = shifted.trim_start_matches('0');
    let mut result = String::with_capacity(shifted.len() + 1);
    if raw.starts_with('-') {
        result.push('-');
    }
    if trimmed.is_empty() || trimmed.starts_with('.') {
        result.push('0');
    }
    result.push_str(trimmed);
    ensure!(result.len() <= 64, "Oversized decimal");
    Ok(result)
}

#[derive(Default)]
pub(super) struct Catalog(Mutex<Option<(Instant, Arc<Instruments>)>>);

impl Catalog {
    pub async fn load(
        &self,
        fetch: impl Future<Output = Result<Instruments>>,
    ) -> Result<Arc<Instruments>> {
        let mut cache = self.0.lock().await;
        if let Some((at, instruments)) = cache.as_ref()
            && at.elapsed() < CATALOG_TTL
        {
            return Ok(instruments.clone());
        }
        let instruments = Arc::new(fetch.await?);
        ensure!(!instruments.is_empty(), "No active trading pairs");
        *cache = Some((Instant::now(), instruments.clone()));
        Ok(instruments)
    }
}

pub(super) struct Client {
    http: reqwest::Client,
    retry_at: Mutex<Option<Instant>>,
}

pub(super) fn http_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(12))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

impl Client {
    pub fn new() -> Result<Self> {
        Ok(Self {
            http: http_client()?,
            retry_at: Mutex::default(),
        })
    }
    pub async fn get(&self, url: &str) -> Result<Vec<u8>> {
        self.fetch(self.http.get(url)).await
    }
    // Some venues ignore gzip and transfer megabytes of instrument data.
    // Retry one interrupted transfer with the same pacing as history. HTTP
    // errors, rate limits, oversized responses and invalid data fail directly.
    pub async fn get_catalog(
        &self,
        url: &str,
        next: &Mutex<Instant>,
        spacing: Duration,
    ) -> Result<Vec<u8>> {
        let request = || {
            self.http
                .get(url)
                .header(reqwest::header::ACCEPT_ENCODING, "gzip")
                .timeout(Duration::from_secs(25))
        };
        pace(next, spacing).await;
        let result = self.fetch(request()).await;
        if let Err(error) = &result
            && let Some(cause) = error.downcast_ref::<reqwest::Error>()
            && (cause.is_timeout() || cause.is_connect())
        {
            pace(next, spacing).await;
            return self.fetch(request()).await;
        }
        result
    }
    pub async fn get_with_header(
        &self,
        url: &str,
        key: &'static str,
        value: &'static str,
    ) -> Result<Vec<u8>> {
        self.fetch(self.http.get(url).header(key, value)).await
    }
    pub async fn post(&self, url: &str, body: serde_json::Value) -> Result<Vec<u8>> {
        self.fetch(self.http.post(url).json(&body)).await
    }
    async fn fetch(&self, request: reqwest::RequestBuilder) -> Result<Vec<u8>> {
        fetch(request, &self.retry_at, MAX_CATALOG).await
    }
}

pub(super) async fn fetch(
    request: reqwest::RequestBuilder,
    blocked: &Mutex<Option<Instant>>,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    if let Some(deadline) = *blocked.lock().await
        && let Some(remaining) = deadline.checked_duration_since(Instant::now())
    {
        bail!(
            "Exchange rate limit cooldown ({}s remaining)",
            remaining.as_secs() + 1
        );
    }
    let mut response = request.send().await?;
    let status = response.status();
    if matches!(
        status,
        reqwest::StatusCode::TOO_MANY_REQUESTS | reqwest::StatusCode::IM_A_TEAPOT
    ) {
        let seconds = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
            .unwrap_or(if status == reqwest::StatusCode::IM_A_TEAPOT {
                600
            } else {
                60
            })
            .clamp(1, 259200);
        let mut until = blocked.lock().await;
        let deadline = Instant::now() + Duration::from_secs(seconds);
        *until = Some(until.map_or(deadline, |old| old.max(deadline)));
    }
    ensure!(status.is_success(), "Exchange returned HTTP {status}");
    let length = response.content_length().unwrap_or(0);
    ensure!(length <= max_bytes as u64, "Exchange response too large");
    let mut body = Vec::with_capacity(length as usize);
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            body.len() + chunk.len() <= max_bytes,
            "Exchange response too large"
        );
        body.extend_from_slice(&chunk);
    }
    if response
        .headers()
        .get(reqwest::header::CONTENT_ENCODING)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"gzip"))
    {
        // Catalogs can shrink by two orders of magnitude. Enforce both
        // transfer and decoded limits, away from the socket reader threads.
        return tokio::task::spawn_blocking(move || {
            let mut decoded = Vec::new();
            flate2::read::MultiGzDecoder::new(body.as_slice())
                .take(max_bytes as u64 + 1)
                .read_to_end(&mut decoded)?;
            ensure!(decoded.len() <= max_bytes, "Decoded response too large");
            Ok(decoded)
        })
        .await?;
    }
    Ok(body)
}

// A gateway can resolve to several addresses with only some reachable from
// this VPS. Stagger TCP attempts, then perform a single TLS handshake using
// the original hostname. Dropping the other futures cancels pending connects.
async fn connect_tcp(host: &str, port: u16) -> Result<TcpStream> {
    let mut attempts = futures_util::stream::FuturesUnordered::new();
    for (i, addr) in tokio::net::lookup_host((host, port))
        .await?
        .take(8)
        .enumerate()
    {
        attempts.push(async move {
            if i != 0 {
                tokio::time::sleep(Duration::from_millis(250 * i as u64)).await;
            }
            TcpStream::connect(addr).await
        });
    }
    while let Some(result) = attempts.next().await {
        match result {
            Ok(stream) => return Ok(stream),
            Err(e) if attempts.is_empty() => return Err(e.into()),
            Err(_) => continue,
        }
    }
    bail!("No WebSocket addresses for {host}")
}

pub(super) struct Socket(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Socket {
    pub async fn connect(url: &str) -> Result<Self> {
        Self::open(url, None).await
    }

    pub async fn connect_with_header(
        url: &str,
        key: &'static str,
        value: &'static str,
    ) -> Result<Self> {
        Self::open(url, Some((key, value))).await
    }

    async fn open(url: &str, header: Option<(&str, &str)>) -> Result<Self> {
        let mut request = url.into_client_request()?;
        if let Some((key, value)) = header {
            request.headers_mut().insert(
                axum::http::HeaderName::from_bytes(key.as_bytes())?,
                value.parse()?,
            );
        }
        let options = WebSocketConfig::default()
            .read_buffer_size(8192)
            .write_buffer_size(1024)
            .max_frame_size(Some(FRAME_LIMIT))
            .max_message_size(Some(FRAME_LIMIT));
        timeout(TIMEOUT, async {
            let uri = request.uri();
            ensure!(
                uri.scheme_str() == Some("wss"),
                "Expected a secure WebSocket URL"
            );
            let host = uri.host().context("Missing WebSocket host")?;
            let stream = connect_tcp(host, uri.port_u16().unwrap_or(443)).await?;
            stream.set_nodelay(true)?;
            let (socket, _) =
                client_async_tls_with_config(request, stream, Some(options), None).await?;
            Ok(Self(socket))
        })
        .await
        .context("WebSocket connection timed out")?
    }

    pub async fn send(&mut self, text: impl Into<String>) -> Result<()> {
        timeout(TIMEOUT, self.0.send(Message::Text(text.into().into())))
            .await
            .context("WebSocket send timed out")??;
        Ok(())
    }

    pub async fn receive_raw(&mut self) -> Result<(Message, Instant, u64)> {
        loop {
            let message = self.0.next().await.context("Exchange WebSocket ended")??;
            let received = Instant::now();
            match message {
                Message::Text(_) | Message::Binary(_) => {
                    return Ok((message, received, now_ms()));
                }
                Message::Ping(_) => timeout(TIMEOUT, self.0.flush())
                    .await
                    .context("WebSocket pong timed out")??,
                Message::Pong(_) => (),
                Message::Close(_) => bail!("Exchange closed the WebSocket"),
                _ => bail!("Unexpected raw WebSocket frame"),
            }
        }
    }

    pub async fn receive(&mut self) -> Result<(Utf8Bytes, Instant, u64)> {
        let (message, received, at) = self.receive_raw().await?;
        let Message::Text(text) = message else {
            bail!("Expected a text frame from the exchange")
        };
        Ok((text, received, at))
    }

    pub async fn receive_gzip(&mut self) -> Result<(Utf8Bytes, Instant, u64)> {
        let (message, received, at) = self.receive_raw().await?;
        let text = match message {
            Message::Text(text) => text,
            Message::Binary(bytes) => {
                let mut data = Vec::with_capacity((bytes.len() * 3).min(FRAME_LIMIT));
                flate2::read::MultiGzDecoder::new(bytes.as_ref())
                    .take(FRAME_LIMIT as u64 + 1)
                    .read_to_end(&mut data)?;
                ensure!(
                    data.len() <= FRAME_LIMIT,
                    "Oversized decompressed WebSocket frame"
                );
                String::from_utf8(data)?.into()
            }
            _ => unreachable!("receive_raw returns data frames only"),
        };
        Ok((text, received, at))
    }
}

// FIFO and cancellation-safe. Waiting clients never accumulate permits during
// downtime, avoiding a flood of catch-up requests on a weak or stalled server.
pub(super) async fn pace(next: &Mutex<Instant>, spacing: Duration) {
    let mut next = next.lock().await;
    if *next > Instant::now() {
        sleep_until((*next).into()).await;
    }
    *next = Instant::now() + spacing;
}

pub(super) use crate::model::check_amount;

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn expands_decimal_exponents_without_rounding() -> Result<()> {
        assert_eq!(
            decimal("1.234567890123456789e-3")?,
            "0.001234567890123456789"
        );
        assert_eq!(decimal(r#""-1.23E+1""#)?, "-12.3");
        assert_eq!(decimal("0.001e3")?, "1");
        assert_eq!(decimal("3e2")?, "300");
        assert_eq!(decimal("0e-2")?, "0.00");
        assert!(decimal("1e1000").is_err());
        assert!(decimal("1.0.0").is_err());
        Ok(())
    }

    #[test]
    fn excludes_ambiguous_instrument_routes() {
        let mut pairs = Pairs::default();
        pairs.add("BTC", "USDT", "BTC_USDT");
        pairs.add("BTC", "USDT", "BTC-USDT");
        pairs.add("BTC", "USDT", "BTC_USDT");
        assert!(pairs.finish().is_empty());
    }

    #[test]
    fn normalizes_one_clock_reading_at_each_supported_precision() -> Result<()> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
        let ms = now.as_millis() as u64;
        assert_eq!(epoch_ms(now.as_secs())?, ms / 1_000 * 1_000);
        assert_eq!(epoch_ms(ms)?, ms);
        assert_eq!(epoch_ms(now.as_micros() as u64)?, ms);
        assert_eq!(epoch_ms(now.as_nanos() as u64)?, ms);
        assert!(epoch_ms(ms / 10).is_err());
        assert!(epoch_ms(0).is_err());
        assert!(epoch_ms(u64::MAX).is_err());
        Ok(())
    }
}
