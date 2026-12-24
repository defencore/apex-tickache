//! Keep individual liquidation reports. Multiple orders can legitimately
//! share the same exchange timestamp, price and quantity.
use super::{
    Client, Liquidations, MINUTE, MarketData, Object, Observation, PublicPages, Range, Series,
    decimal, field, observation, request, timestamp,
};
use anyhow::{Result, bail, ensure};
use serde_json::value::RawValue;

const MAX_PAGES: usize = 48;
const MAX_ROWS: usize = 8192;

pub(super) async fn load(
    client: &Client,
    series: &Series,
    interval: Range<u64>,
    budget: &mut PublicPages<'_>,
) -> Result<Vec<Observation>> {
    if series.exchange == "bitget" {
        return bitget(client, &series.wire, interval, budget).await;
    }
    let gate = series.exchange == "gate";
    let interval = if gate {
        gate_window(interval)
    } else {
        interval
    };
    let wire = &series.wire;
    let mut out = Vec::new();
    let mut pages = 0;
    let mut a = interval.start;
    while a < interval.end {
        let mut b = interval
            .end
            .min(a + if gate { 60 * MINUTE } else { 120 * MINUTE });
        let mut cursor = 0;
        loop {
            pages += 1;
            ensure!(
                pages <= MAX_PAGES,
                "Too many liquidation pages. Select a shorter period."
            );
            let url = if gate {
                format!(
                    "https://api.gateio.ws/api/v4/futures/usdt/liq_orders?contract={wire}&from={}&to={}&limit=1000",
                    a / 1000,
                    (b - 1) / 1000
                )
            } else {
                let mut url = format!(
                    "https://api.hbdm.com/linear-swap-api/v3/swap_liquidation_orders?trade_type=0&contract={wire}&start_time={a}&end_time={}&direct=next",
                    b - 1
                );
                if cursor != 0 {
                    url.push_str(&format!("&from_id={cursor}"))
                }
                url
            };
            let (body, received) = request(client, series.exchange, url, budget).await?;
            let parser = series.clone();
            let (records, action) = tokio::task::spawn_blocking(move || -> Result<_> {
                let action = decode(&parser, a..b, cursor, &body, received, &mut out)?;
                Ok((out, action))
            })
            .await??;
            out = records;
            match action {
                Page::Done => break,
                Page::Split(middle) => b = middle,
                Page::Next(next) => cursor = next,
            }
        }
        a = b;
    }
    Ok(tokio::task::spawn_blocking(move || {
        out.sort_by_key(|row| row.source_ms);
        out
    })
    .await?)
}

// Gate timestamps are whole seconds. For [from, to) the eligible seconds
// are [ceil(from), ceil(to)). A subsecond range may contain no timestamp.
fn gate_window(interval: Range<u64>) -> Range<u64> {
    interval.start.div_ceil(1_000) * 1_000..interval.end.div_ceil(1_000) * 1_000
}

fn split_second(interval: Range<u64>) -> Result<u64> {
    let seconds = (interval.end - interval.start) / 1_000;
    ensure!(
        seconds > 1,
        "Gate liquidation data exceeded the per-second cap"
    );
    Ok(interval.start + (seconds / 2) * 1_000)
}

enum Page {
    Done,
    Split(u64),
    Next(u64),
}

fn decode(
    series: &Series,
    interval: Range<u64>,
    cursor: u64,
    body: &[u8],
    received: u64,
    out: &mut Vec<Observation>,
) -> Result<Page> {
    let Range { start: a, end: b } = interval;
    let gate = series.exchange == "gate";
    let wire = &series.wire;
    let raw = std::str::from_utf8(body)?;
    let rows: Vec<&RawValue> = if gate {
        serde_json::from_str(raw)?
    } else {
        let reply: Object = serde_json::from_str(raw)?;
        ensure!(
            field(&reply, "code")? == "200",
            "HTX rejected liquidation history query"
        );
        serde_json::from_str(field(&reply, "data")?)?
    };
    if rows.is_empty() {
        return Ok(Page::Done);
    }
    if gate && rows.len() >= 1000 {
        // The API has no reliable offset. Retry the left half and let the
        // next iteration request the remainder with an exclusive upper bound.
        return Ok(Page::Split(split_second(a..b)?));
    }
    let mut next = cursor;
    for raw in rows {
        let item: Object = serde_json::from_str(raw.get())?;
        let (ms, side, quantity, price, price_type) = if gate {
            ensure!(
                field(&item, "contract")?.trim_matches('"') == wire,
                "Unexpected Gate contract"
            );
            // order_size is the closing order. size describes the
            // liquidated position and has the opposite sign.
            let size = decimal(field(&item, "order_size")?)?;
            let side = if size.starts_with('-') { "sell" } else { "buy" };
            (
                timestamp(field(&item, "time")?)?,
                side,
                size.trim_start_matches('-').to_owned(),
                decimal(field(&item, "order_price")?)?,
                "order",
            )
        } else {
            ensure!(
                field(&item, "contract_code")?.trim_matches('"') == wire,
                "Unexpected HTX instrument"
            );
            let query_id = field(&item, "query_id")?.parse::<u64>()?;
            ensure!(query_id > cursor, "HTX liquidation cursor did not advance");
            next = next.max(query_id);
            (
                timestamp(field(&item, "created_at")?)?,
                field(&item, "direction")?.trim_matches('"'),
                decimal(field(&item, "volume")?)?,
                decimal(field(&item, "price")?)?,
                "bankruptcy",
            )
        };
        if !(a..b).contains(&ms) {
            continue;
        }
        let record = observation(
            ms,
            received,
            MarketData::Liquidations {
                side: side.into(),
                quantity,
                price,
                price_type: price_type.into(),
                quantity_unit: "contracts".into(),
                average_price: None,
                filled_quantity: None,
            },
        );
        record.validate(Liquidations)?;
        ensure!(
            out.len() < MAX_ROWS,
            "Too many liquidations. Select a shorter period."
        );
        out.push(record);
    }
    Ok(if gate { Page::Done } else { Page::Next(next) })
}

// Bitget v3 exposes the last three days in descending cursor order.
// Its REST amount is in base currency, unlike the quote amount on WebSocket.
async fn bitget(
    client: &Client,
    wire: &str,
    interval: Range<u64>,
    budget: &mut PublicPages<'_>,
) -> Result<Vec<Observation>> {
    let base = format!(
        "https://api.bitget.com/api/v3/market/liquidations?category=USDT-FUTURES&symbol={wire}&limit=100"
    );
    let mut url = base.clone();
    let mut cursor = u64::MAX;
    let mut out = Vec::new();
    for _ in 0..MAX_PAGES {
        let (body, received) = request(client, "bitget", url, budget).await?;
        let symbol = wire.to_owned();
        let range = interval.clone();
        let (records, next) = tokio::task::spawn_blocking(move || -> Result<_> {
            let next = bitget_page(&symbol, range, cursor, &body, received, &mut out)?;
            Ok((out, next))
        })
        .await??;
        out = records;
        let Some(next) = next else { return Ok(out) };
        cursor = next;
        url = format!("{base}&cursor={cursor}");
    }
    bail!("Too many Bitget liquidation pages. Select a more recent interval.")
}

fn bitget_page(
    wire: &str,
    interval: Range<u64>,
    cursor: u64,
    body: &[u8],
    received: u64,
    out: &mut Vec<Observation>,
) -> Result<Option<u64>> {
    let reply: Object = serde_json::from_slice(body)?;
    ensure!(
        field(&reply, "code")? == "\"00000\"",
        "Bitget rejected liquidation history query"
    );
    let data: Object = serde_json::from_str(field(&reply, "data")?)?;
    let rows: Vec<&RawValue> = serde_json::from_str(field(&data, "list")?)?;
    ensure!(rows.len() <= 100, "Oversized Bitget liquidation page");
    let mut done = rows.len() < 100;
    for row in rows {
        let item: Object = serde_json::from_str(row.get())?;
        ensure!(
            field(&item, "symbol")?.trim_matches('"') == wire,
            "Unexpected Bitget instrument"
        );
        let ms = timestamp(field(&item, "ts")?)?;
        done |= ms < interval.start;
        if !interval.contains(&ms) {
            continue;
        }
        // The API reports the position side. The unified schema records
        // the opposite closing order side.
        let side = match field(&item, "side")? {
            "\"buy\"" => "sell",
            "\"sell\"" => "buy",
            _ => bail!("Invalid Bitget position side"),
        };
        let record = observation(
            ms,
            received,
            MarketData::Liquidations {
                side: side.into(),
                price: decimal(field(&item, "price")?)?,
                price_type: "liquidation".into(),
                quantity: decimal(field(&item, "amount")?)?,
                quantity_unit: "base".into(),
                average_price: None,
                filled_quantity: None,
            },
        );
        record.validate(Liquidations)?;
        out.push(record);
    }
    if done {
        out.sort_by_key(|row| row.source_ms);
        return Ok(None);
    }
    let next = field(&data, "cursor")?.trim_matches('"').parse::<u64>()?;
    ensure!(
        next < cursor && next != 0,
        "Bitget liquidation cursor did not advance"
    );
    Ok(Some(next))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn gate_splits_only_eligible_seconds() {
        let t = 1_797_760_812_000;
        let one = gate_window(t + 100..t + 1_100);
        assert_eq!(one, t + 1_000..t + 2_000);
        assert!(split_second(one).is_err());
        assert!(gate_window(t + 1..t + 1_000).is_empty());
        assert_eq!(gate_window(t..t + 1_000), t..t + 1_000);
        let two = gate_window(t + 100..t + 2_100);
        assert_eq!(split_second(two).unwrap(), t + 2_000);
    }

    #[test]
    fn liquidation_pages_preserve_captured_records_and_boundaries() -> Result<()> {
        let captures: Value =
            serde_json::from_str(include_str!("../../../web/history-schemas.json"))?;
        for exchange in ["htx", "gate", "bitget"] {
            let example = &captures[format!("{exchange}.futures.liquidations.samples")]["example"];
            let received = example["received_ms"].as_u64().unwrap();
            let row: Value = serde_json::from_str(example["row"].as_str().unwrap())?;
            let ms = row["source_ms"].as_u64().unwrap();
            let payload = example["original"].as_str().unwrap();
            let wire = super::super::instrument(exchange, example["symbol"].as_str().unwrap())?;
            let series = Series {
                exchange,
                wire,
                feed: Liquidations,
            };
            let body = match exchange {
                "gate" => format!("[{payload}]"),
                "htx" => format!(r#"{{"code":200,"data":[{payload}]}}"#),
                _ => format!(r#"{{"code":"00000","data":{{"list":[{payload}]}}}}"#),
            };
            let mut out = Vec::new();
            for span in [ms - 1..ms, ms..ms + 1] {
                if exchange == "bitget" {
                    assert!(
                        bitget_page(
                            &series.wire,
                            span,
                            u64::MAX,
                            body.as_bytes(),
                            received,
                            &mut out
                        )?
                        .is_none()
                    );
                } else {
                    let action = decode(&series, span, 0, body.as_bytes(), received, &mut out)?;
                    assert!(matches!(
                        (exchange, action),
                        ("htx", Page::Next(_)) | ("gate", Page::Done)
                    ));
                }
            }
            assert_eq!(out.len(), 1);
            assert_eq!(serde_json::to_value(&out[0])?, row);
        }
        Ok(())
    }
}
