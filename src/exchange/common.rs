//! Bounded public market discovery and WebSocket transport. Each adapter
//! controls its own wire mapping, acknowledgements, pacing and liveness.
use crate::model::now_ms;
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Deserializer, de::Error};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    net::TcpStream,
    sync::Mutex,
    time::{sleep_until, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, Utf8Bytes, protocol::WebSocketConfig},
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

type Instruments = BTreeMap<String, String>;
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
            use std::io::Read;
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

pub(super) struct Socket(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Socket {
    pub async fn connect(url: &str) -> Result<Self> {
        let options = WebSocketConfig::default()
            .read_buffer_size(8192)
            .write_buffer_size(1024)
            .max_frame_size(Some(FRAME_LIMIT))
            .max_message_size(Some(FRAME_LIMIT));
        let (socket, _) = timeout(TIMEOUT, connect_async_with_config(url, Some(options), true))
            .await
            .context("WebSocket connection timed out")??;
        Ok(Self(socket))
    }

    pub async fn send(&mut self, text: impl Into<String>) -> Result<()> {
        timeout(TIMEOUT, self.0.send(Message::Text(text.into().into())))
            .await
            .context("WebSocket send timed out")??;
        Ok(())
    }

    pub async fn receive(&mut self) -> Result<(Utf8Bytes, Instant, u64)> {
        loop {
            let message = self.0.next().await.context("Exchange WebSocket ended")??;
            let received = Instant::now();
            match message {
                Message::Text(text) => {
                    let at = now_ms();
                    return Ok((text, received, at));
                }
                Message::Ping(_) => timeout(TIMEOUT, self.0.flush())
                    .await
                    .context("WebSocket pong timed out")??,
                Message::Pong(_) => (),
                Message::Close(_) => bail!("Exchange closed the WebSocket"),
                _ => bail!("Expected a text frame from the exchange"),
            }
        }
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
