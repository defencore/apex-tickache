//! Bounded public market discovery and WebSocket transport. Each adapter
//! controls its own wire mapping, acknowledgements, pacing and liveness.
use crate::model::{normalize_symbol, now_ms};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Deserializer, de::Error};
use std::{
    cell::Cell,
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
pub(super) const MAX_CATALOG: usize = 16 << 20;
const FRAME_LIMIT: usize = 1 << 20;
const CATALOG_TTL: Duration = Duration::from_secs(300);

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

enum Discovery<T> {
    Ready(Arc<T>),
    Unavailable(String),
    Throttled,
}

#[derive(Default)]
pub(super) struct Catalog<T = Instruments>(Mutex<Option<(Instant, Discovery<T>)>>, Mutex<()>);

impl Catalog {
    pub async fn load(
        &self,
        fetch: impl Future<Output = Result<Instruments>>,
    ) -> Result<Arc<Instruments>> {
        self.load_checked(async {
            let instruments = fetch.await?;
            ensure!(!instruments.is_empty(), "No active trading pairs");
            Ok(instruments)
        })
        .await
    }
}

impl<T> Catalog<T> {
    pub async fn load_checked(&self, fetch: impl Future<Output = Result<T>>) -> Result<Arc<T>> {
        // History may pause between HTTP chunks for an arbitrary time.
        // Serialize cold lookups in that lane without blocking a live join.
        let throttled = PAGE_BUDGET.try_with(|b| b.input.is_some()).unwrap_or(false);
        let _history = if throttled {
            Some(self.1.lock().await)
        } else {
            None
        };
        let mut cache = self.0.lock().await;
        if let Some((until, outcome)) = cache.as_ref()
            && *until > Instant::now()
        {
            return match outcome {
                Discovery::Ready(instruments) => Ok(instruments.clone()),
                Discovery::Unavailable(message) => Err(anyhow::Error::msg(message.clone())),
                Discovery::Throttled => Err(RestThrottle(*until).into()),
            };
        }
        // Single-flight for failures too. An outage should not make every
        // waiter perform a full catalog request as soon as it gets the lock.
        let result = if throttled {
            drop(cache);
            let result = fetch.await.map(Arc::new);
            cache = self.0.lock().await;
            // A faster live lookup may already have published a newer
            // catalog. Keep that revision even if this request failed.
            if let Some((until, Discovery::Ready(shared))) = cache.as_ref()
                && *until > Instant::now()
            {
                return Ok(shared.clone());
            }
            result
        } else {
            fetch.await.map(Arc::new)
        };
        let now = Instant::now();
        *cache = Some(match &result {
            Ok(instruments) => (now + CATALOG_TTL, Discovery::Ready(instruments.clone())),
            Err(error) => match error.downcast_ref::<RestThrottle>() {
                Some(wait) => (wait.0, Discovery::Throttled),
                None => (
                    now + Duration::from_secs(2),
                    Discovery::Unavailable(format!("{error:#}")),
                ),
            },
        });
        result
    }
}

/// Clocks sampled when the body was fully read, before any CPU work.
pub(super) type TimedBody = (Vec<u8>, Instant, u64);

pub(super) struct Client {
    http: reqwest::Client,
    retry_at: Arc<Cooldown>,
}

pub(super) fn http_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

impl Client {
    pub fn new(quota: &str) -> Result<Self> {
        Self::with_cooldown(Arc::new(Cooldown::named(quota)))
    }

    pub(super) fn with_cooldown(retry_at: Arc<Cooldown>) -> Result<Self> {
        Ok(Self {
            http: http_client()?,
            retry_at,
        })
    }
    pub async fn get(&self, url: &str) -> Result<Vec<u8>> {
        self.fetch(self.http.get(url)).await
    }
    pub async fn get_timed(&self, url: &str, max_bytes: usize) -> Result<TimedBody> {
        fetch_timed(self.http.get(url), &self.retry_at, max_bytes).await
    }
    pub async fn sample(&self, url: &str, sink: &crate::engine::Sink) -> Result<TimedBody> {
        fetch_guarded(self.http.get(url), &self.retry_at, 64 << 10, Some(sink)).await
    }
    pub async fn get_catalog(
        &self,
        url: &str,
        next: &Mutex<Instant>,
        spacing: Duration,
    ) -> Result<Vec<u8>> {
        catalog_page(&self.http, &self.retry_at, url, || pace(next, spacing)).await
    }
    pub async fn get_header_timed(
        &self,
        url: &str,
        key: &'static str,
        value: &'static str,
        max_bytes: usize,
        sink: Option<&crate::engine::Sink>,
    ) -> Result<TimedBody> {
        fetch_guarded(
            self.http.get(url).header(key, value),
            &self.retry_at,
            max_bytes,
            sink,
        )
        .await
    }
    pub async fn post(
        &self,
        url: &str,
        body: serde_json::Value,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        fetch(self.http.post(url).json(&body), &self.retry_at, max_bytes).await
    }
    async fn fetch(&self, request: reqwest::RequestBuilder) -> Result<Vec<u8>> {
        fetch(request, &self.retry_at, MAX_CATALOG).await
    }
}

// Some venues ignore gzip and transfer megabytes of instrument data.
// Retry only the interrupted page, with the venue's regular REST pacing
// and cooldown. Do not retry HTTP errors, quota limits or invalid content.
pub(super) async fn catalog_page<F: Future<Output = ()>>(
    client: &reqwest::Client,
    cooldown: &Cooldown,
    url: &str,
    reserve: impl Fn() -> F,
) -> Result<Vec<u8>> {
    let request = || {
        client
            .get(url)
            .header(reqwest::header::ACCEPT_ENCODING, "gzip")
            .timeout(Duration::from_secs(25))
    };
    reserve().await;
    let result = fetch(request(), cooldown, MAX_CATALOG).await;
    if result.as_ref().is_err_and(interrupted) {
        reserve().await;
        return fetch(request(), cooldown, MAX_CATALOG).await;
    }
    result
}

/// Shared by all routes that draw from one REST quota. Never hold a lock
/// across a network request, a rate-limit wait or an exchange callback.
#[derive(Default)]
pub(super) struct Cooldown {
    deadline: super::rest::Deadline,
    forbidden_wait: Option<Duration>,
}

#[derive(Debug)]
pub(crate) struct RestThrottle(pub Instant);

impl RestThrottle {
    pub(crate) fn retry_after_secs(&self) -> u64 {
        let remaining = self.0.saturating_duration_since(Instant::now());
        (remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0)).max(1)
    }
}

impl std::fmt::Display for RestThrottle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Exchange rate limit cooldown ({}s remaining)",
            self.retry_after_secs()
        )
    }
}
impl std::error::Error for RestThrottle {}

// Public History shares adapters with live recovery. Charge only the active
// HTTP transfers within a page, including catalog lookups and failed attempts.
// The adapters issue their requests serially, after their local pacing waits.
struct PageBudget {
    input: Option<Arc<dyn PageInput>>,
    received: Cell<Option<(Instant, u64)>>,
    remaining: Cell<Duration>,
    attempt: Cell<Duration>,
}

tokio::task_local! {
    static PAGE_BUDGET: PageBudget;
}

// Charge before the next read, even on an oversized, interrupted or cancelled
// transfer. Keep the last chunk's receipt time across local pressure waits.
pub(super) async fn charge_chunk(bytes: usize) {
    if let Ok(Some(input)) = PAGE_BUDGET.try_with(|b| {
        b.received.set(Some((Instant::now(), now_ms())));
        b.input.clone()
    }) {
        input.charge(bytes as u64).await;
    }
}

pub(super) fn receipt() -> (Instant, u64) {
    PAGE_BUDGET
        .try_with(|b| b.received.get())
        .ok()
        .flatten()
        .unwrap_or_else(|| (Instant::now(), now_ms()))
}

// A reqwest request timeout runs through backpressure, including a local
// pause. For History keep the same deadline in active network time instead.
// Live reads retain their original end-to-end timeout.
pub(super) async fn send(
    request: reqwest::RequestBuilder,
    default: Duration,
) -> Result<reqwest::Response> {
    let (client, request) = request.build_split();
    let mut request = request?;
    let limit = *request.timeout_mut().get_or_insert(default);
    if PAGE_BUDGET
        .try_with(|b| {
            b.attempt.set(limit);
            b.received.set(None);
        })
        .is_ok()
    {
        *request.timeout_mut() = None;
    }
    transfer(client.execute(request)).await
}

pub(super) async fn transfer<T, E: Into<anyhow::Error>>(
    request: impl Future<Output = Result<T, E>>,
) -> Result<T> {
    let Ok((remaining, attempt)) = PAGE_BUDGET.try_with(|b| (b.remaining.get(), b.attempt.get()))
    else {
        return request.await.map_err(Into::into);
    };
    let start = Instant::now();
    let result = timeout(remaining.min(attempt), request).await;
    let elapsed = start.elapsed();
    PAGE_BUDGET.with(|b| {
        b.remaining.set(remaining.saturating_sub(elapsed));
        b.attempt.set(attempt.saturating_sub(elapsed));
    });
    result?.map_err(Into::into)
}

#[async_trait::async_trait]
pub(crate) trait PageInput: Send + Sync {
    async fn charge(&self, bytes: u64);
}

#[async_trait::async_trait]
pub(crate) trait PageControl: Sync {
    async fn before_page(&self);
    fn input(&self) -> Arc<dyn PageInput>;
}

pub(crate) struct PublicPages<'a> {
    control: Option<&'a dyn PageControl>,
    remaining: Duration,
    pub(crate) partial: bool,
    pub(crate) pagination: Option<super::history_trades::Pagination>,
}

impl<'a> PublicPages<'a> {
    pub(crate) fn new(control: Option<&'a dyn PageControl>) -> Self {
        Self {
            control,
            remaining: Duration::from_secs(120),
            partial: false,
            pagination: None,
        }
    }

    /// Preserve the total upstream timeout without counting time spent
    /// paused, preempted, or throttled by the local recorder.
    pub(super) async fn run<T>(
        &mut self,
        request: impl Future<Output = Result<T>>,
    ) -> Result<(T, u64)> {
        if let Some(control) = self.control {
            control.before_page().await;
        }
        let budget = PageBudget {
            input: self.control.map(PageControl::input),
            received: Cell::new(None),
            remaining: Cell::new(self.remaining),
            attempt: Cell::new(self.remaining),
        };
        let (result, remaining, received) = PAGE_BUDGET
            .scope(budget, async {
                let result = request.await;
                PAGE_BUDGET.with(|b| {
                    (
                        result,
                        b.remaining.get(),
                        b.received.get().map_or_else(now_ms, |(_, at)| at),
                    )
                })
            })
            .await;
        self.remaining = remaining;
        Ok((result?, received))
    }
}

impl Cooldown {
    pub fn named(quota: &str) -> Self {
        Self {
            deadline: super::rest::deadline(quota),
            forbidden_wait: None,
        }
    }

    pub fn with_forbidden_wait(mut self, wait: Duration) -> Self {
        self.forbidden_wait = Some(wait);
        self
    }

    pub fn rate_limit(
        &self,
        status: reqwest::StatusCode,
        wait: Option<Duration>,
    ) -> Option<Duration> {
        use reqwest::StatusCode;
        match status {
            StatusCode::FORBIDDEN => self
                .forbidden_wait
                .map(|min| min.max(wait.unwrap_or_default())),
            StatusCode::IM_A_TEAPOT => Some(
                wait.unwrap_or(Duration::from_secs(600))
                    .max(Duration::from_secs(60)),
            ),
            StatusCode::TOO_MANY_REQUESTS => Some(wait.unwrap_or(Duration::from_secs(60))),
            StatusCode::SERVICE_UNAVAILABLE => wait,
            _ => None,
        }
    }

    pub fn until(&self) -> Option<Instant> {
        self.deadline
            .lock()
            .unwrap()
            .filter(|at| *at > Instant::now())
    }

    pub fn check(&self) -> Result<()> {
        if let Some(until) = self.until() {
            return Err(RestThrottle(until).into());
        }
        Ok(())
    }

    // A rejected request must not push back the next permitted request.
    // The quota may change while this caller waits behind another stream.
    pub async fn pace(&self, next: &Mutex<Instant>, spacing: Duration) -> Result<()> {
        self.check()?;
        let mut slot = ready_slot(next).await;
        self.check()?;
        *slot = Instant::now() + spacing;
        Ok(())
    }

    pub fn extend(&self, wait: Duration) -> Instant {
        let mut blocked = self.deadline.lock().unwrap();
        let deadline = Instant::now() + wait;
        if let Some(old) = *blocked
            && old >= deadline
        {
            return old;
        }
        *blocked = Some(deadline);
        drop(blocked);
        super::rest::changed();
        deadline
    }
}

pub(super) fn interrupted(error: &anyhow::Error) -> bool {
    error.is::<tokio::time::error::Elapsed>()
        || error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|cause| cause.is_timeout() || cause.is_connect())
}

pub(super) fn retry_after(headers: &reqwest::header::HeaderMap, now: u64) -> Option<Duration> {
    let value = |key: &str| headers.get(key)?.to_str().ok().map(str::trim);
    let retry = value("retry-after").and_then(|text| {
        if let Ok(seconds) = text.parse::<u64>() {
            return Some(seconds.saturating_mul(1_000));
        }
        let date = chrono::DateTime::parse_from_rfc2822(text)
            .ok()?
            .timestamp_millis();
        Some(u64::try_from(date).ok()?.saturating_sub(now))
    });
    let reset = value("x-bapi-limit-status")
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|left| *left <= 3)
        .and_then(|_| value("x-bapi-limit-reset-timestamp")?.parse::<u64>().ok())
        .map(|stamp| stamp.saturating_sub(now));
    let mut ms = retry.max(reset);
    let number = |key: &str| value(key)?.parse::<u64>().ok();
    for (left, reset, scale, absolute) in [
        (
            "x-ratelimit-requests-remain",
            "x-ratelimit-requests-expire",
            1u64,
            false,
        ),
        ("gw-ratelimit-remaining", "gw-ratelimit-reset", 1u64, false),
        (
            "x-gate-ratelimit-requests-remain",
            "x-gate-ratelimit-reset-timestamp",
            1000,
            true,
        ),
    ] {
        if number(left).is_some_and(|n| n <= 3)
            && let Some(value) = number(reset)
        {
            let delta = value
                .saturating_mul(scale)
                .saturating_sub(if absolute { now } else { 0 });
            ms = Some(ms.unwrap_or(0).max(delta));
        }
    }
    ms.map(|n| Duration::from_millis(n.clamp(1000, 259_200_000)))
}

// A BingX route may be limited while the wider account still has
// capacity. Use its advertised reset on a throttling response.
pub(super) fn route_reset(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get("x-ratelimit-requests-expire")
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .map(|n| Duration::from_millis(n.clamp(1_000, 259_200_000)))
}

pub(super) async fn fetch(
    request: reqwest::RequestBuilder,
    blocked: &Cooldown,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    Ok(fetch_timed(request, blocked, max_bytes).await?.0)
}

/// As with WebSocket frames, record receipt before decompression and parsing.
pub(super) async fn fetch_timed(
    request: reqwest::RequestBuilder,
    blocked: &Cooldown,
    max_bytes: usize,
) -> Result<TimedBody> {
    fetch_guarded(request, blocked, max_bytes, None).await
}

pub(super) async fn fetch_guarded(
    request: reqwest::RequestBuilder,
    blocked: &Cooldown,
    max_bytes: usize,
    sink: Option<&crate::engine::Sink>,
) -> Result<TimedBody> {
    blocked.check()?;
    let (body, gzip) = read_response(request, blocked, max_bytes).await?;
    let _decode = sink.map(crate::engine::Sink::protect_decode);
    decode_body(body, gzip, max_bytes).await
}

async fn decode_body(body: Vec<u8>, gzip: bool, max_bytes: usize) -> Result<TimedBody> {
    let (received, at) = receipt();
    // A page can also fetch the catalog. Its final transfer is the data
    // response. Preserve that receipt across decompression and local work.
    let _ = PAGE_BUDGET.try_with(|b| b.received.set(Some((received, at))));
    if !gzip {
        return Ok((body, received, at));
    }
    // Decompression is local CPU work outside the upstream timeout.
    tokio::task::spawn_blocking(move || {
        let mut decoded = Vec::new();
        flate2::read::MultiGzDecoder::new(body.as_slice())
            .take(max_bytes as u64 + 1)
            .read_to_end(&mut decoded)?;
        ensure!(decoded.len() <= max_bytes, "Decoded response too large");
        Ok((decoded, received, at))
    })
    .await?
}

async fn read_response(
    request: reqwest::RequestBuilder,
    blocked: &Cooldown,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool)> {
    let mut response = send(request, Duration::from_secs(12)).await?;
    let status = response.status();
    let delay = retry_after(response.headers(), now_ms());
    let reset = route_reset(response.headers());
    if let Some(wait) = blocked.rate_limit(status, delay.max(reset)) {
        return Err(RestThrottle(blocked.extend(wait)).into());
    }
    if let Some(wait) = delay {
        blocked.extend(wait);
    }
    ensure!(status.is_success(), "Exchange returned HTTP {status}");
    let length = response.content_length().unwrap_or(0);
    ensure!(length <= max_bytes as u64, "Exchange response too large");
    let mut body = Vec::with_capacity(length as usize);
    while let Some(chunk) = transfer(response.chunk()).await? {
        charge_chunk(chunk.len()).await;
        ensure!(
            body.len() + chunk.len() <= max_bytes,
            "Exchange response too large"
        );
        body.extend_from_slice(&chunk);
    }
    let gzip = response
        .headers()
        .get(reqwest::header::CONTENT_ENCODING)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"gzip"));
    Ok((body, gzip))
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

pub(super) struct Socket(WebSocketStream<MaybeTlsStream<TcpStream>>, FrameBuffer);

#[derive(Default)]
struct FrameBuffer {
    plain: Option<Utf8Bytes>,
    data: Vec<u8>,
}

impl FrameBuffer {
    fn decode(&mut self, message: Message) -> Result<(&str, Option<Instant>)> {
        // Keep small buffers between frames, but do not let a single large
        // snapshot permanently pin a full frame per subscription.
        self.plain = None;
        if self.data.capacity() > 128 << 10 {
            self.data = Vec::new();
        }
        match message {
            Message::Text(text) => Ok((self.plain.insert(text).as_str(), None)),
            Message::Binary(bytes) => {
                self.data.clear();
                self.data.reserve((bytes.len() * 3).min(FRAME_LIMIT));
                // The compressed message is already buffered. Validate all
                // gzip members, including checksums, before lending the data.
                flate2::bufread::MultiGzDecoder::new(bytes.as_ref())
                    .take(FRAME_LIMIT as u64 + 1)
                    .read_to_end(&mut self.data)?;
                ensure!(
                    self.data.len() <= FRAME_LIMIT,
                    "Oversized decompressed WebSocket frame"
                );
                Ok((std::str::from_utf8(&self.data)?, Some(Instant::now())))
            }
            _ => unreachable!("receive_raw returns data frames only"),
        }
    }
}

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
            Ok(Self(socket, FrameBuffer::default()))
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

    pub async fn receive_gzip(&mut self) -> Result<(&str, Instant, u64, Option<Instant>)> {
        let (message, received, at) = self.receive_raw().await?;
        let (text, inflated) = self.1.decode(message)?;
        Ok((text, received, at, inflated))
    }
}

// FIFO and cancellation-safe. Waiting clients never accumulate permits during
// downtime, avoiding a flood of catch-up requests on a weak or stalled server.
async fn ready_slot(next: &Mutex<Instant>) -> tokio::sync::MutexGuard<'_, Instant> {
    let slot = next.lock().await;
    if *slot > Instant::now() {
        sleep_until((*slot).into()).await;
    }
    slot
}

pub(super) async fn pace(next: &Mutex<Instant>, spacing: Duration) {
    let mut slot = ready_slot(next).await;
    *slot = Instant::now() + spacing;
}

pub(super) use crate::model::{check_amount, check_trade_amount};

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn gzip_reuses_frame_storage_and_rejects_corruption_and_oversize() -> Result<()> {
        use flate2::{Compression, write::GzEncoder};
        use std::io::Write;
        let captures: serde_json::Value =
            serde_json::from_str(include_str!("../../web/schemas.json"))?;
        let raw = captures["htx"]["futures.order_book_l2"]["example"]["original"]
            .as_str()
            .unwrap();
        let compress = |count| -> Result<Vec<u8>> {
            let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
            for _ in 0..count {
                writer.write_all(raw.as_bytes())?;
            }
            Ok(writer.finish()?)
        };
        let mut frame = FrameBuffer::default();
        let mut packet = compress(1)?;
        let message = Message::Binary(packet.clone().into());
        let (text, at) = frame.decode(message.clone())?;
        assert_eq!(text, raw);
        assert!(at.is_some());
        let ptr = text.as_ptr();
        assert_eq!(frame.decode(message)?.0.as_ptr(), ptr);
        assert_eq!(
            frame.decode(Message::Text(raw.to_owned().into()))?,
            (raw, None)
        );
        let crc = packet.len() - 8;
        packet[crc] ^= 1;
        assert!(frame.decode(Message::Binary(packet.into())).is_err());
        let oversized = compress(FRAME_LIMIT / raw.len() + 1)?;
        assert!(frame.decode(Message::Binary(oversized.into())).is_err());
        assert!(
            frame
                .decode(Message::Binary(compress(1)?.into()))?
                .1
                .is_some()
        );
        assert!(frame.data.capacity() <= 128 << 10);
        Ok(())
    }

    #[tokio::test]
    async fn public_pages_charge_http_time_only_after_local_admission() -> Result<()> {
        let mut pages = PublicPages::new(None);
        let budget = Duration::from_millis(5);
        pages.remaining = budget;
        let next = Mutex::new(Instant::now());
        let guard = next.lock().await;
        let admission = pages.run(async {
            pace(&next, Duration::from_secs(5)).await;
            Ok(())
        });
        let hold = async {
            tokio::time::sleep(budget * 2).await;
            drop(guard);
        };
        let (result, _) = tokio::join!(admission, hold);
        result?;
        assert_eq!(pages.remaining, budget);
        // A request that stalls while sending or reading is still cancelled.
        let stalled = transfer(std::future::pending::<Result<()>>());
        let error = pages.run(stalled).await.unwrap_err();
        assert!(error.is::<tokio::time::error::Elapsed>());
        assert!(pages.remaining.is_zero());
        assert!(PAGE_BUDGET.try_with(|_| ()).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_http_prefix_is_charged_without_timing_local_waits() -> Result<()> {
        use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
        use tokio::sync::Semaphore;

        struct Meter {
            input: AtomicU64,
            ready: Semaphore,
        }
        #[async_trait::async_trait]
        impl PageInput for Meter {
            async fn charge(&self, bytes: u64) {
                self.input.fetch_add(bytes, Relaxed);
                self.ready.acquire().await.unwrap().forget();
            }
        }
        #[async_trait::async_trait]
        impl PageControl for Arc<Meter> {
            async fn before_page(&self) {}
            fn input(&self) -> Arc<dyn PageInput> {
                self.clone()
            }
        }

        let meter = Arc::new(Meter {
            input: AtomicU64::default(),
            ready: Semaphore::new(0),
        });
        let mut pages = PublicPages::new(Some(&meter));
        let limit = Duration::from_millis(5);
        pages.remaining = limit;
        let data = include_bytes!("../../tests/data/futures-trades.json");
        let catalog = Catalog::<&[u8]>::default();
        let read = catalog.load_checked(async {
            charge_chunk(data.len()).await;
            Ok(data.as_slice())
        });
        {
            let mut cancelled = std::pin::pin!(pages.run(read));
            assert!(futures_util::poll!(&mut cancelled).is_pending());
            // A waiting History transfer cannot hold the catalog lock.
            let mut live = std::pin::pin!(catalog.load_checked(async { Ok(data.as_slice()) }));
            assert!(matches!(
                futures_util::poll!(&mut live),
                std::task::Poll::Ready(Ok(_))
            ));
            assert_eq!(meter.input.load(Relaxed), data.len() as u64);
        }
        assert!(PAGE_BUDGET.try_with(|_| ()).is_err());
        {
            let mut resumed = std::pin::pin!(pages.run(async {
                charge_chunk(data.len()).await;
                Ok(receipt())
            }));
            assert!(futures_util::poll!(&mut resumed).is_pending());
            tokio::time::sleep(limit * 2).await;
            meter.ready.add_permits(1);
            let ((received, at), reported) = resumed.await?;
            assert!(received.elapsed() >= limit);
            assert_eq!(at, reported);
            assert_eq!(meter.input.load(Relaxed), (data.len() * 2) as u64);
        }
        assert_eq!(pages.remaining, limit);
        Ok(())
    }

    #[tokio::test]
    async fn discovery_shares_failure_and_recovers_after_cooldown() -> Result<()> {
        let catalog = Catalog::default();
        let attempts = Cell::new(0);
        let fetch = || async {
            attempts.set(attempts.get() + 1);
            tokio::task::yield_now().await;
            Ok(Instruments::new())
        };
        let (one, two) = tokio::join!(catalog.load(fetch()), catalog.load(fetch()));
        assert_eq!(one.unwrap_err().to_string(), two.unwrap_err().to_string());
        assert_eq!(attempts.get(), 1);
        catalog.0.lock().await.as_mut().unwrap().0 = Instant::now();
        let until = Instant::now() + Duration::from_secs(60);
        let _ = catalog
            .load(async { Err(RestThrottle(until).into()) })
            .await
            .unwrap_err();
        let cached = catalog.load(fetch()).await.unwrap_err();
        assert_eq!(cached.downcast_ref::<RestThrottle>().unwrap().0, until);
        assert_eq!(attempts.get(), 1);
        catalog.0.lock().await.as_mut().unwrap().0 = Instant::now();
        let instruments = catalog
            .load(async {
                let mut pairs = Pairs::default();
                pairs.add("BTC", "USDT", "BTC-USDT");
                Ok(pairs.finish())
            })
            .await?;
        assert!(Arc::ptr_eq(&instruments, &catalog.load(fetch()).await?));
        assert_eq!(attempts.get(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn bounded_gzip_keeps_capture_time_through_local_work() -> Result<()> {
        use std::io::Write;
        let schema: serde_json::Value =
            serde_json::from_str(include_str!("../../web/schemas.json"))?;
        let payload = schema["htx"]["futures.open_interest"]["example"]["original"]
            .as_str()
            .unwrap()
            .as_bytes();
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(payload)?;
        let encoded = gzip.finish()?;
        let error = decode_body(encoded.clone(), true, payload.len() - 1)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Decoded response too large"));
        let mut pages = PublicPages::new(None);
        let ((recorded, body), reported) = pages
            .run(async {
                let (body, _, at) = decode_body(encoded, true, payload.len()).await?;
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok((at, body))
            })
            .await?;
        assert_eq!(body, payload);
        assert_eq!(recorded, reported);
        Ok(())
    }

    #[tokio::test]
    async fn blocked_rest_requests_leave_shared_pacing_unchanged() -> Result<()> {
        let budget = Cooldown::default();
        let spacing = Duration::from_secs(2);
        let initial = Instant::now();
        let next = Mutex::new(initial);
        let guard = next.lock().await;
        let queued = budget.pace(&next, spacing);
        tokio::pin!(queued);
        assert!(futures_util::poll!(&mut queued).is_pending());

        let until = budget.extend(Duration::from_secs(60));
        // A new request must fail before waiting for the queue lock.
        let blocked = budget.pace(&next, spacing);
        tokio::pin!(blocked);
        let std::task::Poll::Ready(Err(error)) = futures_util::poll!(&mut blocked) else {
            anyhow::bail!("Blocked request entered the queue");
        };
        assert_eq!(error.downcast_ref::<RestThrottle>().unwrap().0, until);
        drop(guard);
        let error = queued.await.unwrap_err();
        assert_eq!(error.downcast_ref::<RestThrottle>().unwrap().0, until);
        assert_eq!(*next.lock().await, initial);
        // An independent market may still claim the slot normally.
        Cooldown::default().pace(&next, spacing).await?;
        assert!(*next.lock().await >= initial + spacing);
        Ok(())
    }

    #[test]
    fn rest_cooldowns_accept_dates_seconds_and_out_of_order_resets() {
        use reqwest::{
            StatusCode,
            header::{HeaderMap, RETRY_AFTER},
        };
        let mut headers = HeaderMap::new();
        let now = 1_746_403_200_000;
        let wait = Duration::from_secs(7);
        let clock = Cooldown::default();
        for value in ["Mon, 05 May 2025 00:00:07 GMT", "7"] {
            headers.insert(RETRY_AFTER, value.parse().unwrap());
            let delay = retry_after(&headers, now);
            assert_eq!(delay, Some(wait));
            assert_eq!(
                clock.rate_limit(StatusCode::TOO_MANY_REQUESTS, delay),
                Some(wait)
            );
            assert_eq!(
                clock.rate_limit(StatusCode::SERVICE_UNAVAILABLE, delay),
                Some(wait)
            );
            assert_eq!(clock.rate_limit(StatusCode::OK, delay), None);
        }
        assert!(clock.until().is_none());
        let ban = clock.rate_limit(StatusCode::IM_A_TEAPOT, None).unwrap();
        let deadline = clock.extend(ban);
        assert_eq!(clock.extend(wait), deadline);
        assert_eq!(clock.until(), Some(deadline));
    }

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
