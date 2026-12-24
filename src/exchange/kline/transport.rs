//! Per-exchange Kline pacing. Live and History share cooldowns and admission
//! deadlines but a slow history response cannot occupy a live request slot.
use super::{Candle, Series, major, other, special};
use crate::{
    engine::Sink,
    exchange::common::{
        Cooldown, PublicPages, charge_chunk, receipt, retry_after as delay, route_reset, send,
        transfer,
    },
    model::{Exchange, Market, now_ms},
};
use anyhow::{Result, bail, ensure};
use reqwest::{Client, RequestBuilder, header};
use std::{
    collections::BTreeMap,
    fmt,
    io::Read,
    ops::Range,
    sync::{LazyLock, Mutex, OnceLock},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex as AsyncMutex, Semaphore, SemaphorePermit},
    time::{sleep, sleep_until},
};

const BODY_LIMIT: usize = 2 << 20;
const INLINE_LIMIT: usize = 8192;

// The decoder owns the wire bytes so the blocking pool can continue after
// a bounded inline read, including across concatenated gzip members.
struct Inflation {
    decoder: flate2::read::MultiGzDecoder<std::io::Cursor<Vec<u8>>>,
    bytes: Vec<u8>,
}

impl Inflation {
    fn new(data: Vec<u8>, limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity((data.len() * 3).min(limit + 1)),
            decoder: flate2::read::MultiGzDecoder::new(std::io::Cursor::new(data)),
        }
    }

    fn expand(&mut self, limit: usize) -> Result<bool> {
        let remaining = (limit + 1).saturating_sub(self.bytes.len());
        self.decoder
            .by_ref()
            .take(remaining as u64)
            .read_to_end(&mut self.bytes)?;
        Ok(self.bytes.len() <= limit)
    }
}

impl Series {
    async fn decode_body(&self, mut data: Vec<u8>, gzip: bool, live: bool) -> Result<Vec<Candle>> {
        let mut partial = None;
        if live && data.len() <= INLINE_LIMIT {
            if !gzip {
                return self.decode(&data, true);
            }
            let mut stream = Inflation::new(std::mem::take(&mut data), INLINE_LIMIT);
            if stream.expand(INLINE_LIMIT)? {
                return self.decode(&stream.bytes, true);
            }
            partial = Some(stream);
        }
        let series = self.clone();
        tokio::task::spawn_blocking(move || {
            let data = if gzip {
                let mut stream = partial.unwrap_or_else(|| Inflation::new(data, BODY_LIMIT));
                ensure!(
                    stream.expand(BODY_LIMIT)?,
                    "Oversized expanded candle response"
                );
                stream.bytes
            } else {
                data
            };
            series.decode(&data, live)
        })
        .await?
    }
}

const ATTEMPTS: u32 = 3;

#[derive(Debug)]
pub(crate) struct RateLimited;
impl std::error::Error for RateLimited {}
impl fmt::Display for RateLimited {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Exchange Kline request budget exhausted. Wait before retrying.")
    }
}
pub(super) fn limited() -> anyhow::Error {
    RateLimited.into()
}

pub(super) struct Page {
    pub rows: Vec<Candle>,
    pub requested_ms: u64,
    pub received_ms: u64,
    pub received: Instant,
}

pub(super) enum Target<'a, 'b> {
    Live(&'a Sink),
    History(&'a mut PublicPages<'b>),
}

impl Target<'_, '_> {
    async fn attempt<T>(&mut self, request: impl Future<Output = Result<T>>) -> Result<T> {
        match self {
            Self::Live(_) => request.await,
            Self::History(budget) => budget.run(request).await.map(|(page, _)| page),
        }
    }
}

struct Body {
    data: Vec<u8>,
    status: reqwest::StatusCode,
    gzip: bool,
    retry: Option<Duration>,
}

async fn append_chunk(data: &mut Vec<u8>, chunk: &[u8]) -> Result<()> {
    // Account for bytes actually transferred, including the chunk that
    // exceeded the bound or a prefix of a later interrupted response.
    charge_chunk(chunk.len()).await;
    ensure!(
        data.len() + chunk.len() <= BODY_LIMIT,
        "Oversized candle response"
    );
    data.extend_from_slice(chunk);
    Ok(())
}

struct Budget {
    next: Instant,
    slow_until: Instant,
    waiting_live: usize,
    waiting_history: bool,
    burst: usize,
}

enum Clocks {
    Binance,
    Bybit,
    Kucoin,
    Hyperliquid,
    Gate { spot: Cooldown },
    Bingx,
    Shared(Cooldown),
}

struct Lane {
    clocks: Clocks,
    budget: Mutex<Budget>,
    admission: AsyncMutex<()>,
    live: Semaphore,
    history: Semaphore,
    spacing: Duration,
    burst_limit: usize,
}

// A cancelled poll or export must not retain priority over other requests.
struct Waiting<'a> {
    lane: &'a Lane,
    live: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut budget = self.lane.budget.lock().unwrap();
        if self.live {
            budget.waiting_live -= 1;
        } else {
            budget.waiting_history = false;
            budget.burst = 0;
        }
    }
}

impl Lane {
    fn new(exchange: &str) -> Self {
        let now = Instant::now();
        Self {
            clocks: match exchange {
                "binance" => Clocks::Binance,
                "bybit" => Clocks::Bybit,
                "kucoin" => Clocks::Kucoin,
                "hyperliquid" => Clocks::Hyperliquid,
                "gate" => Clocks::Gate {
                    spot: Cooldown::named("gate-spot"),
                },
                "bingx" => Clocks::Bingx,
                _ => Clocks::Shared(Cooldown::named(exchange)),
            },
            budget: Mutex::new(Budget {
                next: now,
                slow_until: now,
                waiting_live: 0,
                waiting_history: false,
                burst: 0,
            }),
            admission: AsyncMutex::new(()),
            live: Semaphore::new(2),
            history: Semaphore::new(1),
            spacing: Duration::from_millis(match exchange {
                "bingx" => 2200,
                "hyperliquid" => 1600,
                _ => 300,
            }),
            burst_limit: super::stream_limit(exchange),
        }
    }

    fn cooldown(&self, market: Market) -> &Cooldown {
        match &self.clocks {
            Clocks::Binance => crate::exchange::binance::cooldown(market),
            Clocks::Bybit => crate::exchange::bybit::cooldown(),
            Clocks::Kucoin => crate::exchange::kucoin::cooldown(),
            Clocks::Hyperliquid => crate::exchange::hyperliquid::cooldown(),
            // Gate mark prices and USD-M candles use the same endpoint.
            Clocks::Gate { spot } => match market {
                Market::Spot => spot,
                Market::Futures => crate::exchange::history_metrics::cooldown("gate"),
            },
            Clocks::Bingx => crate::exchange::history_metrics::cooldown("bingx"),
            Clocks::Shared(clock) => clock,
        }
    }

    fn block(&self, market: Market, duration: Duration, throttled: bool) -> Instant {
        let until = self.cooldown(market).extend(duration);
        if throttled {
            let mut budget = self.budget.lock().unwrap();
            budget.slow_until = budget.slow_until.max(until + Duration::from_secs(120));
        }
        until
    }

    fn wait(&self, live: bool) -> Waiting<'_> {
        let mut budget = self.budget.lock().unwrap();
        if live {
            budget.waiting_live += 1;
        } else {
            budget.waiting_history = true;
        }
        Waiting { lane: self, live }
    }

    fn priority(&self, live: bool) -> bool {
        let budget = self.budget.lock().unwrap();
        // Offer History a turn after one complete round of live streams.
        !budget.waiting_history
            || budget.waiting_live == 0
            || live == (budget.burst < self.burst_limit)
    }

    async fn admit(
        &self,
        adapter: &dyn Exchange,
        market: Market,
        bars: u64,
        live: bool,
    ) -> Result<SemaphorePermit<'_>> {
        let slots = if live { &self.live } else { &self.history };
        let clock = self.cooldown(market);
        loop {
            // A cooldown for one market must not hold the shared venue
            // admission lock, priority marker or slot for the other market.
            if let Some(deadline) = clock.until() {
                if deadline.saturating_duration_since(Instant::now()) > Duration::from_secs(12) {
                    return Err(limited().context(crate::exchange::RestThrottle(deadline)));
                }
                sleep_until(deadline.into()).await;
                continue;
            }
            let permit = slots.acquire().await?;
            let _waiting = self.wait(live);
            loop {
                let turn = self.admission.lock().await;
                let next = self.budget.lock().unwrap().next;
                if next > Instant::now() {
                    sleep_until(next.into()).await;
                }
                if !self.priority(live) {
                    drop(turn);
                    tokio::task::yield_now().await;
                    continue;
                }
                if clock.until().is_some() {
                    break;
                }
                adapter.reserve_kline(bars).await;
                let mut budget = self.budget.lock().unwrap();
                let now = Instant::now();
                if clock.until().is_some() {
                    break;
                }
                budget.next = now
                    + if now < budget.slow_until {
                        self.spacing * 2
                    } else {
                        self.spacing
                    };
                if live && budget.waiting_history {
                    budget.burst += 1;
                }
                return Ok(permit);
            }
        }
    }
}

fn lane(exchange: &str) -> Result<&'static Lane> {
    static LANES: LazyLock<BTreeMap<&str, Lane>> = LazyLock::new(|| {
        [
            "binance",
            "bitget",
            "bingx",
            "bybit",
            "okx",
            "gate",
            "htx",
            "hyperliquid",
            "kucoin",
            "mexc",
        ]
        .into_iter()
        .map(|name| (name, Lane::new(name)))
        .collect()
    });
    LANES
        .get(exchange)
        .ok_or_else(|| anyhow::anyhow!("Unsupported candle venue"))
}

// Reconnecting must not rediscover the instrument repeatedly while a venue
// still has a long cooldown. Release the lock before sleeping.
pub(super) async fn wait_live(exchange: &str, market: Market) -> Result<()> {
    let clock = lane(exchange)?.cooldown(market);
    while let Some(until) = clock.until() {
        sleep_until(until.into()).await;
    }
    Ok(())
}

fn client() -> Result<&'static Client> {
    static HTTP: OnceLock<Client> = OnceLock::new();
    if let Some(c) = HTTP.get() {
        return Ok(c);
    }
    let c = Client::builder()
        .https_only(true)
        .pool_max_idle_per_host(1)
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .build()?;
    Ok(HTTP.get_or_init(|| c))
}

impl Series {
    fn request(&self, range: &Range<u64>, live: bool) -> Result<RequestBuilder> {
        let build = match self.exchange.as_str() {
            "htx" | "hyperliquid" => special::request,
            "kucoin" | "gate" | "mexc" => other::request,
            _ => major::request,
        };
        Ok(build(client()?, self, range.start, range.end, live)?
            .header(header::ACCEPT_ENCODING, "gzip"))
    }
    pub(super) fn decode(&self, bytes: &[u8], live: bool) -> Result<Vec<Candle>> {
        let decode = match self.exchange.as_str() {
            "htx" | "hyperliquid" => special::decode,
            "kucoin" | "gate" | "mexc" => other::decode,
            _ => major::decode,
        };
        let mut rows = decode(self, bytes, live)?;
        ensure!(
            rows.len() <= self.limit() as usize + 1,
            "Exchange exceeded its candle page limit"
        );
        rows.sort_unstable_by_key(|row| row.open_ms);
        ensure!(
            rows.iter().all(|row| row.open_ms.is_multiple_of(self.step)),
            "Kline is not UTC aligned"
        );
        rows.dedup();
        ensure!(
            rows.windows(2).all(|p| p[0].open_ms < p[1].open_ms),
            "Conflicting candles for the same opening"
        );
        Ok(rows)
    }

    async fn download(&self, lane: &Lane, request: RequestBuilder) -> Result<Body> {
        let mut response = send(request, Duration::from_secs(15)).await?;
        let status = response.status();
        let wait = delay(response.headers(), now_ms());
        let reset = route_reset(response.headers());
        if let Some(duration) = lane
            .cooldown(self.market)
            .rate_limit(status, wait.max(reset))
        {
            let until = lane.block(self.market, duration, true);
            return Err(limited().context(crate::exchange::RestThrottle(until)));
        }
        if let Some(duration) = wait {
            lane.block(self.market, duration, false);
        }
        if status.is_server_error() {
            response.error_for_status_ref()?;
        }
        let len = response.content_length().unwrap_or(0);
        ensure!(len <= BODY_LIMIT as u64, "Oversized candle response");
        let gzip = response
            .headers()
            .get(header::CONTENT_ENCODING)
            .is_some_and(|h| h.as_bytes().eq_ignore_ascii_case(b"gzip"));
        let mut data = Vec::with_capacity(len as usize);
        while let Some(chunk) = transfer(response.chunk()).await? {
            append_chunk(&mut data, &chunk).await?;
        }
        Ok(Body {
            data,
            status,
            gzip,
            retry: wait.max(reset),
        })
    }

    async fn send(&self, lane: &Lane, range: &Range<u64>, sink: Option<&Sink>) -> Result<Page> {
        let live = sink.is_some();
        let request = self.request(range, live)?;
        let requested_ms = now_ms();
        if !live {
            // All local and venue admission waits have completed. Check
            // every attempt, including narrower settlement retries.
            self.check_history_page(range, requested_ms)?;
        }
        let Body {
            data,
            status,
            gzip,
            retry,
        } = self.download(lane, request).await?;
        // The enclosing poll guard is released while spawn_blocking runs.
        // Fence this specific receipt until the producer can enqueue its rows.
        let _decode = sink.map(Sink::protect_decode);
        let (received, received_ms) = receipt();
        let decoded = self.decode_body(data, gzip, live).await;
        if decoded.as_ref().is_err_and(|e| e.is::<RateLimited>()) {
            let until = lane.block(self.market, retry.unwrap_or(Duration::from_secs(60)), true);
            return Err(limited().context(crate::exchange::RestThrottle(until)));
        }
        ensure!(status.is_success(), "Kline request returned HTTP {status}");
        let mut rows = decoded?;
        rows.retain(|r| range.contains(&r.open_ms));
        if !live && rows.first().is_none_or(|r| r.open_ms != range.start) {
            // A latest-N endpoint can roll between admission and response.
            // Never checkpoint an expired prefix as ordinary missing bars.
            self.check_history_page(range, received_ms)?;
        }
        Ok(Page {
            rows,
            requested_ms,
            received,
            received_ms,
        })
    }

    pub(super) async fn page(
        &self,
        adapter: &dyn Exchange,
        range: Range<u64>,
        mut target: Target<'_, '_>,
    ) -> Result<Page> {
        let shared = lane(&self.exchange)?;
        let bars = (range.end - range.start) / self.step;
        let sink = match &target {
            Target::Live(sink) => Some(*sink),
            Target::History(_) => None,
        };
        for attempt in 0..ATTEMPTS {
            // Wait for local pressure and higher-priority jobs before taking
            // a venue permit. Only the History slot waits for its input rate.
            let result = target
                .attempt(async {
                    let _permit = shared
                        .admit(adapter, self.market, bars, sink.is_some())
                        .await?;
                    Ok(self.send(shared, &range, sink).await)
                })
                .await?;
            let error = match result {
                Ok(page) => return Ok(page),
                Err(e) => e,
            };
            let retry = error.is::<RateLimited>()
                || error.is::<tokio::time::error::Elapsed>()
                || error.downcast_ref::<reqwest::Error>().is_some_and(|e| {
                    e.is_timeout()
                        || e.is_connect()
                        || e.is_body()
                        || e.status().is_some_and(|s| s.is_server_error())
                });
            if !retry || attempt + 1 == ATTEMPTS {
                return Err(error);
            }
            sleep(Duration::from_millis(
                (500 << attempt) + rand::random_range(0..250),
            ))
            .await;
        }
        bail!("Candle retry limit reached")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::binance::Binance;
    use futures_util::poll;
    use std::pin::pin;

    #[test]
    fn binance_rest_deadlines_are_shared_per_market() -> Result<()> {
        use crate::exchange::binance::cooldown;
        let route = lane("binance")?;
        for market in [Market::Spot, Market::Futures] {
            assert!(std::ptr::eq(route.cooldown(market), cooldown(market)));
            assert!(!std::ptr::eq(
                route.cooldown(market),
                lane("bybit")?.cooldown(market)
            ));
        }
        assert!(!std::ptr::eq(
            route.cooldown(Market::Spot),
            route.cooldown(Market::Futures)
        ));
        Ok(())
    }

    #[test]
    fn kucoin_candles_and_metrics_share_the_live_deadline() -> Result<()> {
        let clock = crate::exchange::kucoin::cooldown();
        assert!(std::ptr::eq(
            clock,
            crate::exchange::history_metrics::cooldown("kucoin")
        ));
        for market in [Market::Spot, Market::Futures] {
            assert!(std::ptr::eq(lane("kucoin")?.cooldown(market), clock));
            assert!(!std::ptr::eq(lane("bybit")?.cooldown(market), clock));
        }
        Ok(())
    }

    #[test]
    fn gate_and_bingx_history_share_the_candle_deadline() -> Result<()> {
        use crate::exchange::history_metrics::cooldown;
        let gate = lane("gate")?;
        assert!(std::ptr::eq(
            gate.cooldown(Market::Futures),
            cooldown("gate")
        ));
        assert!(!std::ptr::eq(gate.cooldown(Market::Spot), cooldown("gate")));
        for market in [Market::Spot, Market::Futures] {
            assert!(std::ptr::eq(
                lane("bingx")?.cooldown(market),
                cooldown("bingx")
            ));
        }
        Ok(())
    }

    #[test]
    fn hyperliquid_info_requests_share_one_deadline() -> Result<()> {
        let info = crate::exchange::hyperliquid::cooldown();
        for market in [Market::Spot, Market::Futures] {
            assert!(std::ptr::eq(lane("hyperliquid")?.cooldown(market), info));
        }
        Ok(())
    }

    #[tokio::test]
    async fn unsettled_and_failed_history_reads_each_consume_their_own_budget() -> Result<()> {
        use crate::exchange::{
            PageControl, PageInput,
            kline::{PageFinality, Unsettled},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Relaxed},
        };
        struct Meter {
            permits: Semaphore,
            charged: AtomicU64,
        }
        #[async_trait::async_trait]
        impl PageControl for Arc<Meter> {
            async fn before_page(&self) {
                self.permits.acquire().await.unwrap().forget();
            }
            fn input(&self) -> Arc<dyn PageInput> {
                self.clone()
            }
        }
        #[async_trait::async_trait]
        impl PageInput for Meter {
            async fn charge(&self, bytes: u64) {
                self.charged.fetch_add(bytes, Relaxed);
            }
        }
        let meter = Arc::new(Meter {
            permits: Semaphore::new(1),
            charged: AtomicU64::new(0),
        });
        let mut budget = PublicPages::new(Some(&meter));
        let mut target = Target::History(&mut budget);
        let captures: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        let raw = captures["okx"]["spot.kline"]["example"]["original"]
            .as_str()
            .unwrap()
            .as_bytes();
        let s = Series {
            exchange: "okx".into(),
            market: Market::Spot,
            wire: "SOL-USDT".into(),
            step: 60_000,
            interval: "1m".into(),
        };
        let mut state = PageFinality::default();
        // Replay the same exchange response with its provisional flag intact.
        for i in 0..5 {
            let mut read = pin!(target.attempt(async {
                let mut data = Vec::new();
                for chunk in raw.chunks(64) {
                    append_chunk(&mut data, chunk).await?;
                }
                s.decode(&data, false)
            }));
            if i > 0 {
                assert!(poll!(&mut read).is_pending());
                assert_eq!(meter.charged.load(Relaxed), i as u64 * raw.len() as u64);
                meter.permits.add_permits(1);
            }
            let bars = read.await?;
            let tail = bars
                .iter()
                .find(|bar| bar.confirmed == Some(false))
                .unwrap();
            let end = tail.open_ms + s.step;
            assert!(!state.accept(tail, s.step, end, end, &[]));
            let wait = state.retry(s.step, end, end, i);
            if i < 4 {
                assert!(wait?.is_some());
            } else {
                assert!(wait.unwrap_err().is::<Unsettled>());
            }
        }
        meter.permits.add_permits(1);
        let truncated = &raw[..raw.len() / 2];
        let result = target
            .attempt(async {
                let mut data = Vec::new();
                append_chunk(&mut data, truncated).await?;
                s.decode(&data, false)
            })
            .await;
        assert!(result.is_err());
        assert_eq!(
            meter.charged.load(Relaxed),
            (raw.len() * 5 + truncated.len()) as u64
        );
        Ok(())
    }

    #[test]
    fn expanded_live_request_survives_utc_rollover_during_admission() -> Result<()> {
        let captures: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        for (venue, key, market, wire) in [
            ("binance", "limit", Market::Futures, "SOLUSDT"),
            ("gate", "limit", Market::Spot, "SOL_USDT"),
            ("htx", "size", Market::Spot, "btcusdt"),
            ("htx", "size", Market::Futures, "BTC-USDT"),
            ("mexc", "limit", Market::Spot, "SOLUSDT"),
        ] {
            let s = Series {
                exchange: venue.into(),
                market,
                wire: wire.into(),
                interval: "1m".into(),
                step: 60_000,
            };
            let feed = match market {
                Market::Futures => "futures.kline",
                Market::Spot => "spot.kline",
            };
            let at = captures[venue][feed]["example"]["received_ms"]
                .as_u64()
                .unwrap();
            let after = at / s.step * s.step;
            let active = after - s.step;
            let oldest = active - crate::model::candles::LOOKBACK * s.step;
            let range = s.live_range(oldest, active);
            let request = s.request(&range, true)?.build()?;
            let n: u64 = request
                .url()
                .query_pairs()
                .find(|(k, _)| k == key)
                .unwrap()
                .1
                .parse()?;
            assert_eq!(after - (n - 1) * s.step, oldest, "{venue}");
            assert!(range.contains(&oldest) && range.contains(&after));
            assert!(n <= s.limit());
            // Ordinary three-bar polls keep their original transfer size.
            assert_eq!(s.live_range(active - 2 * s.step, active).end, after);
        }
        Ok(())
    }

    #[test]
    fn bybit_rest_deadline_covers_both_markets_and_history() -> Result<()> {
        use crate::exchange::{bybit, history_metrics};
        let forbidden = reqwest::StatusCode::FORBIDDEN;

        let host = bybit::cooldown();
        for market in [Market::Spot, Market::Futures] {
            assert!(std::ptr::eq(lane("bybit")?.cooldown(market), host));
        }
        assert!(std::ptr::eq(history_metrics::cooldown("bybit"), host));
        assert_eq!(
            host.rate_limit(forbidden, None),
            Some(Duration::from_secs(600))
        );
        let longer = Some(Duration::from_secs(720));
        assert_eq!(host.rate_limit(forbidden, longer), longer);
        assert_eq!(
            history_metrics::cooldown("okx").rate_limit(forbidden, None),
            None
        );
        Ok(())
    }

    #[test]
    fn small_live_gzip_checks_integrity_and_bounds_expansion() -> Result<()> {
        use std::io::Write;
        let examples: serde_json::Value =
            serde_json::from_str(include_str!("../../../web/schemas.json"))?;
        let raw = examples["binance"]["futures.kline"]["example"]["original"]
            .as_str()
            .unwrap()
            .as_bytes();
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(raw)?;
        let mut bytes = encoder.finish()?;
        let mut small = Inflation::new(bytes.clone(), INLINE_LIMIT);
        assert!(small.expand(INLINE_LIMIT)?);
        assert_eq!(small.bytes, raw);
        let mut stream = Inflation::new(bytes.repeat(2), 64);
        assert!(!stream.expand(64)?);
        assert_eq!(stream.bytes.len(), 65);
        assert!(!stream.expand(raw.len())?);
        assert_eq!(stream.bytes.len(), raw.len() + 1);
        assert!(stream.expand(raw.len() * 2)?);
        assert_eq!(stream.bytes, raw.repeat(2));
        bytes.pop();
        let mut truncated = Inflation::new(bytes, 64);
        assert!(!truncated.expand(64)?);
        assert!(truncated.expand(BODY_LIMIT).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn an_export_cannot_hold_the_live_slot_or_skip_shared_spacing() -> Result<()> {
        let venue = Binance::new()?;
        let mut lane = Lane::new("binance");
        lane.spacing = Duration::from_millis(5);
        let turn = lane.admission.lock().await;
        let mut history = pin!(lane.admit(&venue, Market::Futures, 499, false));
        let mut live = pin!(lane.admit(&venue, Market::Futures, 3, true));
        assert!(poll!(&mut history).is_pending());
        assert!(poll!(&mut live).is_pending());
        drop(turn);
        let first = tokio::select! {
            result = &mut live => result?,
            _ = &mut history => panic!("History overtook a waiting live poll"),
        };
        let deadline = lane.budget.lock().unwrap().next;
        let export = history.await?;
        assert!(Instant::now() >= deadline);
        let second = lane.admit(&venue, Market::Futures, 3, true).await?;
        assert!(poll!(pin!(lane.admit(&venue, Market::Futures, 3, true))).is_pending());
        assert!(poll!(pin!(lane.admit(&venue, Market::Futures, 499, false))).is_pending());
        drop((first, second, export));
        assert_eq!(lane.live.available_permits(), 2);
        assert_eq!(lane.history.available_permits(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn history_gets_a_turn_and_cancellation_releases_priority() -> Result<()> {
        let venue = Binance::new()?;
        let mut lane = Lane::new("binance");
        lane.spacing = Duration::ZERO;
        let turn = lane.admission.lock().await;
        {
            let mut cancelled = pin!(lane.admit(&venue, Market::Futures, 3, true));
            assert!(poll!(&mut cancelled).is_pending());
        }
        assert_eq!(lane.budget.lock().unwrap().waiting_live, 0);
        drop(turn);
        let history = lane.wait(false);
        for _ in 0..lane.burst_limit {
            drop(lane.admit(&venue, Market::Futures, 3, true).await?);
        }
        let live = lane.wait(true);
        assert!(lane.priority(false));
        assert!(!lane.priority(true));
        drop(history);
        assert!(lane.priority(true));
        drop(live);
        Ok(())
    }

    #[tokio::test]
    async fn an_out_of_order_response_cannot_reduce_a_shared_cooldown() -> Result<()> {
        let venue = Binance::new()?;
        // Exercise a private clock so this test cannot block real requests.
        let lane = Lane::new("okx");
        lane.block(Market::Futures, Duration::from_secs(600), true);
        let deadline = lane.cooldown(Market::Futures).until();
        lane.block(Market::Futures, Duration::from_secs(1), false);
        assert_eq!(lane.cooldown(Market::Futures).until(), deadline);
        for live in [true, false] {
            let err = lane
                .admit(&venue, Market::Futures, 3, live)
                .await
                .unwrap_err();
            assert!(err.is::<RateLimited>());
            let blocked = err.downcast_ref::<crate::exchange::RestThrottle>().unwrap();
            assert_eq!(Some(blocked.0), deadline);
        }
        Ok(())
    }

    #[test]
    fn retry_deadlines_respect_seconds_http_dates_and_exchange_resets() {
        let now = 1_797_795_300_000_u64;
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-gate-ratelimit-requests-remain", "0".parse().unwrap());
        headers.insert(
            "x-gate-ratelimit-reset-timestamp",
            (now / 1000 + 2).to_string().parse().unwrap(),
        );
        assert_eq!(delay(&headers, now), Some(Duration::from_secs(2)));
        headers.clear();
        headers.insert("x-ratelimit-requests-expire", "2000".parse().unwrap());
        assert_eq!(route_reset(&headers), Some(Duration::from_secs(2)));
        assert_eq!(delay(&headers, now), None);
        headers.insert("gw-ratelimit-remaining", "3".parse().unwrap());
        headers.insert("gw-ratelimit-reset", "2300".parse().unwrap());
        assert_eq!(delay(&headers, now), Some(Duration::from_millis(2300)));
        headers.insert("retry-after", "7".parse().unwrap());
        assert_eq!(delay(&headers, now), Some(Duration::from_secs(7)));
        headers.insert("x-bapi-limit-status", "0".parse().unwrap());
        headers.insert(
            "x-bapi-limit-reset-timestamp",
            (now + 12_000).to_string().parse().unwrap(),
        );
        assert_eq!(delay(&headers, now), Some(Duration::from_secs(12)));
        let date = chrono::DateTime::from_timestamp_millis(now as i64 + 30_000).unwrap();
        headers.insert(
            "retry-after",
            date.format("%a, %d %b %Y %H:%M:%S GMT")
                .to_string()
                .parse()
                .unwrap(),
        );
        assert_eq!(delay(&headers, now), Some(Duration::from_secs(30)));
    }
}
