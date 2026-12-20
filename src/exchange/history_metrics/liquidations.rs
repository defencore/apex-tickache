//! Keep individual liquidation reports. Multiple orders can legitimately
//! share the same exchange timestamp, price and quantity.
use super::{
    Client, Liquidations, MINUTE, MarketData, Object, Observation, Range, Series, decimal, field,
    now_ms, observation, request, timestamp,
};
use anyhow::{Result, bail, ensure};
use serde_json::value::RawValue;

const MAX_PAGES: usize = 48;
const MAX_ROWS: usize = 8192;

pub(super) async fn load(
    client: &Client,
    series: &Series,
    interval: Range<u64>,
) -> Result<Vec<Observation>> {
    if series.exchange == "bitget" {
        return bitget(client, &series.wire, interval).await;
    }
    let gate = series.exchange == "gate";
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
            let body = request(client, series.exchange, url).await?;
            let received = now_ms();
            let raw = std::str::from_utf8(&body)?;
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
                break;
            }
            if gate && rows.len() >= 1000 {
                // Offset is not a reliable cursor. Bisect the time window
                // instead of silently accepting a potentially capped page.
                let middle = ((a + b) / 2000) * 1000;
                ensure!(
                    middle > a && middle < b,
                    "Gate liquidation data exceeded the per-second cap"
                );
                b = middle;
                continue;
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
            if gate {
                break;
            }
            cursor = next;
        }
        a = b;
    }
    out.sort_by_key(|row| row.source_ms);
    Ok(out)
}

// Bitget v3 exposes the last three days in descending cursor order.
// Its REST amount is in base currency, unlike the quote amount on WebSocket.
async fn bitget(client: &Client, wire: &str, interval: Range<u64>) -> Result<Vec<Observation>> {
    let base = format!(
        "https://api.bitget.com/api/v3/market/liquidations?category=USDT-FUTURES&symbol={wire}&limit=100"
    );
    let mut url = base.clone();
    let mut cursor = u64::MAX;
    let mut out = Vec::new();
    for _ in 0..MAX_PAGES {
        let body = request(client, "bitget", url).await?;
        let received = now_ms();
        let reply: Object = serde_json::from_slice(&body)?;
        ensure!(
            field(&reply, "code")? == "\"00000\"",
            "Bitget rejected liquidation history query"
        );
        let data: Object = serde_json::from_str(field(&reply, "data")?)?;
        let rows: Vec<&RawValue> = serde_json::from_str(field(&data, "list")?)?;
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
            return Ok(out);
        }
        let next = field(&data, "cursor")?.trim_matches('"').parse::<u64>()?;
        ensure!(
            next < cursor && next != 0,
            "Bitget liquidation cursor did not advance"
        );
        cursor = next;
        url = format!("{base}&cursor={cursor}");
    }
    bail!("Too many Bitget liquidation pages. Select a more recent interval.")
}
