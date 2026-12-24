//! Binance USD-M exposes individual public fills through /trades. The
//! @aggTrade WebSocket cannot reproduce those fills or their quantities.
use super::{Binance, check_amount, check_trade_amount, deserialize_ms, validate_page};
use crate::engine::Sink;
use crate::model::{Market, Trade, now_ms};
use anyhow::{Context, Result};
use serde::Deserialize;
use std::time::{Duration, Instant};
use tokio::time::sleep_until;

pub(super) const RECENT: &str = "https://fapi.binance.com/fapi/v1/trades";
pub(super) const MAX_PAGE: usize = 1000;
const INTERVAL: Duration = Duration::from_secs(1);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fill<'a> {
    id: u64,
    price: &'a str,
    qty: &'a str,
    quote_qty: Option<&'a str>,
    #[serde(alias = "isRPITrade")]
    is_rpi_trade: Option<bool>,
    #[serde(deserialize_with = "deserialize_ms")]
    time: u64,
    is_buyer_maker: bool,
}

impl Fill<'_> {
    fn trade(&self, received_ms: u64) -> Result<Trade> {
        check_trade_amount(self.price)?;
        check_trade_amount(self.qty)?;
        if let Some(quote) = self.quote_qty {
            check_amount(quote)?;
        }
        Ok(Trade {
            id: crate::model::TradeId::Numeric(self.id),
            recovered: false,
            quantity_unit: None,
            trade_count: None,
            price: self.price.into(),
            quantity: self.qty.into(),
            quote_quantity: self.quote_qty.map(str::to_owned),
            is_rpi_trade: self.is_rpi_trade,
            buyer_maker: self.is_buyer_maker,
            trade_ms: self.time,
            event_ms: None,
            received_ms,
            first_id: None,
            last_id: None,
        })
    }
}

pub(super) fn recover(
    body: &[u8],
    limit: usize,
    first: u64,
    last: u64,
    received_ms: u64,
) -> Result<Vec<Trade>> {
    let rows: Vec<Fill<'_>> =
        serde_json::from_slice(body).context("Invalid Binance trade history")?;
    validate_page(&rows, limit, |row| row.id)?;
    rows.iter()
        .filter(|row| (first..=last).contains(&row.id))
        .map(|row| {
            let mut trade = row.trade(received_ms)?;
            trade.recovered = true;
            Ok(trade)
        })
        .collect()
}

// None means that the entire page may be new. Retry once at Binance's
// maximum page size before allowing the sink to record an ID discontinuity.
fn new_fills<'rows, 'body>(
    rows: &'rows [Fill<'body>],
    limit: usize,
    cursor: Option<u64>,
    started_ms: u64,
) -> Result<Option<&'rows [Fill<'body>]>> {
    validate_page(rows, limit, |row| row.id)?;
    let index = match cursor {
        Some(id) => rows.partition_point(|row| row.id <= id),
        None => rows
            .iter()
            .position(|row| row.time >= started_ms)
            .unwrap_or(rows.len()),
    };
    if limit < MAX_PAGE
        && rows.len() == limit
        && index == 0
        && cursor.is_none_or(|id| rows[0].id > id.saturating_add(1))
    {
        return Ok(None);
    }
    Ok(Some(&rows[index..]))
}

type Delivery = (Trade, Instant);

fn eligible(row: &Fill<'_>, cursor: Option<u64>, started_ms: u64) -> bool {
    cursor.map_or(row.time >= started_ms, |id| row.id > id)
}

fn stage(
    rows: &[Fill<'_>],
    cursor: Option<u64>,
    started_ms: u64,
    received: Instant,
    received_ms: u64,
) -> Result<Vec<Delivery>> {
    rows.iter()
        .filter(|row| eligible(row, cursor, started_ms))
        .map(|row| Ok((row.trade(received_ms)?, received)))
        .collect()
}

fn merge_retry(
    mut staged: Vec<Delivery>,
    retry: Result<Vec<Delivery>>,
) -> (Vec<Delivery>, Result<()>) {
    let other = match retry {
        Ok(other) => other,
        Err(error) => return (staged, Err(error)),
    };
    staged.extend(other);
    // At most one smaller page and one 1,000-row retry. Keep the earliest
    // receipt on overlap. If the retry introduced older IDs, the ordered
    // batch was only available at that later receipt. Never move a writer
    // back to an earlier UTC window. Retain each original monotonic sample.
    staged.sort_unstable_by_key(|(row, at)| (row.id.number(), *at));
    staged.dedup_by_key(|(row, _)| row.id.number());
    let mut receipt = 0;
    for (row, _) in &mut staged {
        receipt = receipt.max(row.received_ms);
        row.received_ms = receipt;
    }
    (staged, Ok(()))
}

impl Binance {
    async fn recent_trades(&self, symbol: &str, limit: usize) -> Result<(Instant, Vec<u8>)> {
        // Each call, including the expansion, consumes the shared budget.
        self.state(Market::Futures)
            .cooldown
            .pace(&self.next_poll, Duration::from_millis(200))
            .await?;
        let url = format!("{RECENT}?symbol={symbol}&limit={limit}");
        let next = Instant::now() + INTERVAL;
        Ok((next, self.get(Market::Futures, &url, 512 << 10).await?))
    }

    pub(super) async fn poll_trades(&self, symbol: &str, sink: &mut Sink) -> Result<()> {
        let mut limit = if sink.last_id().is_some() {
            MAX_PAGE
        } else {
            64
        };
        let mut connected = false;
        loop {
            let (mut next, body) = self.recent_trades(symbol, limit).await?;
            let received = Instant::now();
            let received_ms = now_ms();
            let rows: Vec<Fill<'_>> =
                serde_json::from_slice(&body).context("Invalid Binance recent trades")?;
            let cursor = sink.last_id();
            let started = sink.started_ms();
            let fills = new_fills(&rows, limit, cursor, started)?;
            if !connected {
                sink.connected();
                connected = true;
            }
            let mut added: usize = 0;
            if let Some(fills) = fills {
                // Validate the start cutoff on each row, even if exchange
                // timestamps regress while native IDs increase.
                for row in fills.iter().filter(|row| eligible(row, cursor, started)) {
                    sink.push(row.trade(received_ms)?, received).await?;
                    added += 1;
                }
            } else {
                let (deliveries, result) = {
                    let _fence = sink.protect_decode();
                    let first = stage(&rows, cursor, started, received, received_ms)?;
                    let retry = async {
                        let (deadline, larger) = self.recent_trades(symbol, MAX_PAGE).await?;
                        next = deadline;
                        let at = Instant::now();
                        let at_ms = now_ms();
                        let rows: Vec<Fill<'_>> = serde_json::from_slice(&larger)
                            .context("Invalid Binance recent trades retry")?;
                        validate_page(&rows, MAX_PAGE, |row| row.id)?;
                        stage(&rows, cursor, started, at, at_ms)
                    }
                    .await;
                    merge_retry(first, retry)
                };
                added = deliveries.len();
                for (row, at) in deliveries {
                    sink.push(row, at).await?;
                }
                result?;
            }
            // Avoid repeatedly transferring 1000 rows for quiet symbols.
            limit = (added * 2).next_power_of_two().clamp(64, MAX_PAGE);
            sleep_until(next.into()).await;
        }
    }
}

#[cfg(test)]
#[derive(Deserialize)]
struct Page<'a> {
    received_ms: u64,
    #[serde(borrow)]
    data: Vec<Fill<'a>>,
}

#[cfg(test)]
fn pages() -> Vec<Page<'static>> {
    serde_json::from_str(include_str!("../../../tests/data/futures-trades.json")).unwrap()
}

#[cfg(test)]
pub(crate) fn recorded_trades() -> Vec<Trade> {
    pages()
        .into_iter()
        .flat_map(|page| {
            page.data
                .into_iter()
                .map(move |fill| fill.trade(page.received_ms).unwrap())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pre_subscription_fills_and_poll_overlap_are_excluded() {
        let page = pages().remove(0);
        let rows = &page.data;
        let start = rows.last().unwrap().time;
        let fresh = new_fills(rows, MAX_PAGE, None, start).unwrap().unwrap();
        assert!(fresh.iter().all(|r| r.time >= start));
        assert_eq!(fresh.len(), rows.iter().filter(|r| r.time >= start).count());
        let tail = new_fills(rows, MAX_PAGE, Some(rows[1].id), start)
            .unwrap()
            .unwrap();
        assert_eq!(tail[0].id, rows[2].id);
        assert!(
            new_fills(rows, MAX_PAGE, Some(rows.last().unwrap().id), start)
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn retries_a_truncated_page_before_reporting_gaps() {
        let page = pages().remove(0);
        let cursor = Some(page.data[0].id);
        let rows = &page.data[2..];
        assert!(new_fills(rows, rows.len(), cursor, 0).unwrap().is_none());
        assert!(
            new_fills(rows, rows.len(), None, rows[0].time)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            new_fills(rows, MAX_PAGE, cursor, 0).unwrap().unwrap().len(),
            rows.len()
        );
        assert!(new_fills(rows, rows.len() - 1, cursor, 0).is_err());
    }

    #[test]
    fn expansion_preserves_the_moving_tail_and_delivers_before_propagating_errors() -> Result<()> {
        let pages = pages();
        let page = &pages[0];
        let first_at = Instant::now();
        let second_at = first_at + Duration::from_millis(200);
        let first = || stage(&page.data[2..12], None, 0, first_at, page.received_ms);
        let key = |d: &Delivery| d.0.id.number().unwrap();
        let (kept, error) = merge_retry(first()?, Err(anyhow::anyhow!("Interrupted retry")));
        assert!(error.is_err());
        assert_eq!(
            kept.iter().map(key).collect::<Vec<_>>(),
            page.data[2..12].iter().map(|r| r.id).collect::<Vec<_>>()
        );
        let (moving, result) = merge_retry(
            first()?,
            stage(&page.data[8..], None, 0, second_at, page.received_ms),
        );
        result?;
        assert_eq!(
            moving.iter().map(key).collect::<Vec<_>>(),
            page.data[2..].iter().map(|r| r.id).collect::<Vec<_>>()
        );
        assert!(moving[..10].iter().all(|(_, at)| *at == first_at));
        let (rolled, result) = merge_retry(
            first()?,
            stage(&pages[1].data, None, 0, second_at, pages[1].received_ms),
        );
        result?;
        assert_eq!(rolled.len(), 10 + pages[1].data.len());
        assert!(
            rolled
                .windows(2)
                .all(|p| key(&p[0]) < key(&p[1]) && p[0].0.received_ms <= p[1].0.received_ms)
        );
        let (expanded, result) = merge_retry(
            first()?,
            stage(&page.data, None, 0, second_at, page.received_ms),
        );
        result?;
        assert_eq!(expanded.len(), page.data.len());
        assert_eq!(key(&expanded[0]), page.data[0].id);
        assert_eq!(expanded[2].1, first_at);
        Ok(())
    }

    #[test]
    fn captured_pages_retain_ids_timestamps_and_decimal_strings() {
        let data: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/data/futures-trades.json")).unwrap();
        let trades = recorded_trades();
        assert!(
            trades
                .windows(2)
                .all(|w| w[0].id.number() < w[1].id.number())
        );
        let first = &data[0]["data"][0];
        let row = &trades[0];
        assert_eq!(row.id.number().unwrap(), first["id"]);
        assert_eq!(row.trade_ms, first["time"]);
        assert_eq!(row.price, first["price"]);
        assert_eq!(row.quantity, first["qty"]);
        assert_eq!(row.quote_quantity.as_deref(), first["quoteQty"].as_str());
        assert_eq!(row.is_rpi_trade, first["isRPITrade"].as_bool());
        assert_eq!(row.received_ms, data[0]["received_ms"]);
    }
}
