//! A decoder is scoped to a single verified file. Never carry book state
//! across a missing period or from one instrument into another.
use super::Plan;
use crate::exchange::{archive_books, archive_rows, gate_files, more_files, vision};
use crate::model::Record;
use anyhow::Result;

pub(crate) struct Decoder<'a> {
    plan: &'a Plan,
    book: archive_books::Book,
    received_ms: u64,
}

impl<'a> Decoder<'a> {
    pub(crate) fn new(plan: &'a Plan, received_ms: u64) -> Self {
        Self {
            plan,
            book: archive_books::Book::for_exchange(&plan.request.exchange),
            received_ms,
        }
    }

    pub(crate) fn parse(&mut self, line: &str, first: bool) -> Result<Option<Record>> {
        let q = &self.plan.request;
        let exchange = q.exchange.as_str();
        let symbol = self.plan.instrument.as_str();
        let received = self.received_ms;
        let feed = q.feed;
        let market = q.market;
        let result = match exchange {
            "gate" => gate_files::parse(line, first, market, feed, symbol, received)?,
            "binance" if !feed.is_trade() => {
                vision::parse(line, first, feed, symbol, received)?.map(Record::Observation)
            }
            "htx" if feed == crate::model::Feed::MarkPrice => {
                more_files::htx_mark(line, first, symbol, received)?.map(Record::Observation)
            }
            "bybit" | "okx" | "htx" if !feed.is_trade() => self
                .book
                .parse(line, market, feed, symbol, received, &q.window())?
                .map(Record::Observation),
            "bitget" | "kucoin" | "htx" => {
                more_files::parse(line, first, exchange, market, symbol, received)?
                    .map(Record::Trade)
            }
            _ => archive_rows::parse(line, first, exchange, market, feed, symbol, received)?
                .map(Record::Trade),
        };
        Ok(result)
    }
}
