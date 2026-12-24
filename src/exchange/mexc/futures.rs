//! USDT linear contracts. The native deal ID is shared by push.deal and
//! /contract/deals, but IDs can jump even in a complete capture.
use super::super::ticker::Tick;
use super::{
    Feed, Instant, Instruments, Market, MarketData, Observation, Output, Pairs, Print, Result,
    Subscription, Trade, TradeId, decimal, epoch_ms,
};
use crate::exchange::depth::Seed;
use crate::model::books::REST_SEED_DEPTH;
use anyhow::{Context, ensure};
use serde::{Deserialize, de::IgnoredAny};
use serde_json::value::RawValue;

#[derive(Deserialize)]
struct Response<T> {
    success: bool,
    code: u32,
    data: T,
}

fn response<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T> {
    let r: Response<T> = serde_json::from_slice(body)?;
    ensure!(
        r.success && r.code == 0,
        "MEXC perpetual market request failed"
    );
    Ok(r.data)
}

pub(super) fn pairs(body: &[u8]) -> Result<Instruments> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Contract {
        symbol: String,
        base_coin: String,
        quote_coin: String,
        settle_coin: String,
        future_type: u8,
        state: u8,
        is_hidden: bool,
        api_allowed: bool,
    }
    let mut pairs = Pairs::default();
    for c in response::<Vec<Contract>>(body)? {
        if c.future_type == 1
            && c.state == 0
            && !c.is_hidden
            && c.api_allowed
            && c.quote_coin == "USDT"
            && c.settle_coin == "USDT"
        {
            pairs.add(&c.base_coin, &c.quote_coin, &c.symbol);
        }
    }
    Ok(pairs.finish())
}

#[derive(Deserialize)]
struct Deal<'a> {
    i: String,
    #[serde(borrow)]
    p: &'a RawValue,
    v: &'a RawValue,
    #[serde(rename = "T")]
    side: i32,
    t: u64,
}

impl Deal<'_> {
    fn trade(self, received_ms: u64, sent: Option<u64>) -> Result<Trade> {
        let raw = Print {
            id: self.i,
            price: decimal(self.p.get())?,
            quantity: decimal(self.v.get())?,
            side: self.side,
            time: self.t,
        };
        raw.trade(Market::Futures, received_ms, sent, sent.is_none())
    }
}

pub(super) fn history(body: &[u8], received_ms: u64) -> Result<Vec<Trade>> {
    ensure!(body.len() <= 128 << 10, "Oversized MEXC trade history");
    let rows = response::<Vec<Deal<'_>>>(body)?;
    ensure!(
        rows.len() <= 100 && rows.windows(2).all(|w| w[0].t >= w[1].t),
        "Invalid MEXC recent trade page"
    );
    rows.into_iter()
        .map(|d| d.trade(received_ms, None))
        .collect()
}

#[derive(Deserialize)]
pub(super) struct Frame<'a> {
    pub channel: &'a str,
    symbol: Option<&'a str>,
    ts: u64,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

type Level<'a> = (&'a RawValue, &'a RawValue, IgnoredAny);
#[derive(Deserialize)]
struct Book<'a> {
    #[serde(borrow)]
    bids: Vec<Level<'a>>,
    asks: Vec<Level<'a>>,
    version: u64,
    cts: Option<u64>,
    begin: Option<u64>,
    end: Option<u64>,
}

fn levels(rows: Vec<Level<'_>>, depth: usize) -> Result<Vec<[String; 2]>> {
    ensure!(rows.len() <= depth, "Oversized MEXC perpetual order book");
    rows.into_iter()
        .map(|(price, quantity, _)| Ok([decimal(price.get())?, decimal(quantity.get())?]))
        .collect()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ticker<'a> {
    symbol: &'a str,
    timestamp: u64,
    #[serde(borrow)]
    hold_vol: &'a RawValue,
    fair_price: &'a RawValue,
    index_price: Option<&'a RawValue>,
    funding_rate: Option<&'a RawValue>,
}

pub(super) fn seed(body: &[u8]) -> Result<Seed> {
    let book: Book<'_> = response(body)?;
    Ok(Seed {
        version: book.version,
        bids: levels(book.bids, REST_SEED_DEPTH)?,
        asks: levels(book.asks, REST_SEED_DEPTH)?,
    })
}

impl Frame<'_> {
    pub(super) fn diff(&self, wire: &str) -> Result<super::depth::Diff> {
        ensure!(
            self.channel == "push.depth" && self.symbol == Some(wire),
            "Unexpected MEXC perpetual depth channel"
        );
        let book: Book<'_> =
            serde_json::from_str(self.data.context("Missing MEXC perpetual depth")?.get())?;
        let first = book.begin.context("Missing MEXC start version")?;
        ensure!(
            book.end == Some(book.version),
            crate::engine::BookFault::Sequence
        );
        Ok(super::depth::Diff {
            first,
            last: book.version,
            source: book.cts.filter(|t| *t != 0).map(epoch_ms).transpose()?,
            sent: epoch_ms(self.ts)?,
            bids: levels(book.bids, 10_000)?,
            asks: levels(book.asks, 10_000)?,
        })
    }

    pub fn confirmed(&self) -> bool {
        self.data.is_some_and(|data| data.get() == r#""success""#)
    }

    pub async fn publish(
        self,
        wire: &str,
        config: &Subscription,
        received: Instant,
        received_ms: u64,
        output: &mut Output<'_>,
    ) -> Result<()> {
        ensure!(
            self.symbol == Some(wire),
            "Unexpected MEXC perpetual symbol"
        );
        let sent = epoch_ms(self.ts)?;
        let data = self.data.context("Missing MEXC perpetual data")?.get();
        let sink = match output {
            Output::Direct(sink) => sink,
            Output::Ticker(publisher) => {
                let ticker: Ticker<'_> = serde_json::from_str(data)?;
                ensure!(ticker.symbol == wire, "Unexpected MEXC ticker symbol");
                publisher.publish(Tick {
                    received,
                    received_ms,
                    source_ms: Some(epoch_ms(ticker.timestamp)?),
                    event_ms: Some(sent),
                    open_interest: MarketData::OpenInterest {
                        open_interest: decimal(ticker.hold_vol.get())?,
                        quantity_unit: "contracts".into(),
                    },
                    mark_price: MarketData::MarkPrice {
                        mark_price: decimal(ticker.fair_price.get())?,
                        index_price: ticker.index_price.map(|v| decimal(v.get())).transpose()?,
                        funding_rate: ticker.funding_rate.map(|v| decimal(v.get())).transpose()?,
                        next_funding_ms: None,
                    },
                });
                return Ok(());
            }
        };
        if config.feed == Feed::Trades {
            let rows: Vec<Deal<'_>> = serde_json::from_str(data)?;
            // The socket and REST both return each batch newest first.
            for row in rows.into_iter().rev() {
                sink.push(row.trade(received_ms, Some(sent))?, received)
                    .await?;
            }
            return Ok(());
        }
        let book: Book<'_> = serde_json::from_str(data)?;
        let depth = usize::from(config.depth.unwrap_or(5));
        let source = book.cts.filter(|t| *t != 0).map(epoch_ms).transpose()?;
        sink.observe(
            Observation {
                id: TradeId::Text(book.version.to_string()),
                source_ms: Some(source.unwrap_or(sent)),
                event_ms: source.map(|_| sent),
                received_ms,
                data: MarketData::OrderBook {
                    bids: levels(book.bids, depth)?,
                    asks: levels(book.asks, depth)?,
                    quantity_unit: "contracts".into(),
                },
            },
            received,
        )
        .await
    }
}
