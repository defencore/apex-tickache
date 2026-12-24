//! Account for queued storage, without serializing a record on the socket path.
//! String and vector capacities include spare allocation. Allocator metadata,
//! upstream decode buffers and retained order books are outside this budget.
use super::{Command, Latency, Record, Trade};
use crate::metrics::quality::QUEUE_TARGET_MS;
use crate::model::{MarketData, TradeId};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub(super) struct Arrival {
    pub received: Instant,
    pub queued: Instant,
}

// Raw stage boundaries stay on the producer. A single packet may
// generate several admissions. Never associate timings across packets.
#[derive(Clone, Copy)]
pub(super) enum InputStage {
    Shared {
        received: Instant,
        dispatched: Instant,
    },
    Gzip {
        received: Instant,
        inflated: Instant,
    },
}

// Keep the stages of the same slow row together. Independent p99.9
// histograms can peak on different rows. No identifiers or payloads are kept.
#[derive(Clone, Copy, serde::Serialize)]
struct Outlier {
    received_ms: u64,
    total_ms: f64,
    input_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    shared_dispatch_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inflate_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    decode_ms: Option<f64>,
    normalize_ms: f64,
    admission_ms: f64,
    publish_ms: f64,
    enqueue_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    fill_position: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    frame_fills: Option<usize>,
}

#[derive(Default, Clone, Copy)]
struct Outliers {
    rows_total: u64,
    worst: Option<Outlier>,
    latest: Option<Outlier>,
}

#[derive(Default)]
pub(super) struct Timing {
    outliers: std::sync::Mutex<Outliers>,
    pub receive_windows: crate::metrics::rolling::Rolling,
    pub receive_to_admitted: Latency,
    pub seal: Latency,
    pub disk: crate::metrics::barrier::Timing,
    pub shared_dispatch: Latency,
    pub max_batch: std::sync::atomic::AtomicU64,
    pub multifill: Latency,
    pub refill: Latency,
    pub depth_busy: Latency,
    pub input: Latency,
    pub normalize: Latency,
    pub prepare: Latency,
    pub barrier_append: Latency,
    pub admission: Latency,
    pub queue: Latency,
    pub append: Latency,
    pub receive_to_append: Latency,
    pub receive_to_live: Latency,
    pub oldest_to_sync: Latency,
}

impl Timing {
    #[inline]
    pub(super) fn observe_receive(
        &self,
        received_ms: u64,
        elapsed: Duration,
        stages: [Instant; 5],
        fill: Option<(usize, usize)>,
        frame: Option<InputStage>,
    ) {
        if elapsed >= Duration::from_millis(QUEUE_TARGET_MS) {
            self.record_outlier(received_ms, elapsed, stages, fill, frame);
        }
    }

    #[cold]
    fn record_outlier(
        &self,
        received_ms: u64,
        elapsed: Duration,
        [received, input, prepared, reserved, queued]: [Instant; 5],
        fill: Option<(usize, usize)>,
        frame: Option<InputStage>,
    ) {
        // Quantize the boundaries once so the stages still sum to the total
        // when exported with the same precision as other local timings.
        let stages_input = input;
        let [input, prepared, reserved, queued] = [input, prepared, reserved, queued]
            .map(|at| at.saturating_duration_since(received).as_micros());
        let total = elapsed.as_micros();
        let ms = |us: u128| us as f64 / 1000.0;
        let split = |at: Instant| at.saturating_duration_since(received).as_micros();
        let (dispatch, inflate) = match frame {
            Some(InputStage::Shared {
                received: start,
                dispatched,
            }) if start == received && dispatched <= stages_input => {
                (Some(split(dispatched)), None)
            }
            Some(InputStage::Gzip {
                received: start,
                inflated,
            }) if start == received && inflated <= stages_input => (None, Some(split(inflated))),
            _ => (None, None),
        };
        let row = Outlier {
            received_ms,
            total_ms: ms(total),
            input_ms: ms(input),
            shared_dispatch_ms: dispatch.map(ms),
            inflate_ms: inflate.map(ms),
            decode_ms: dispatch.or(inflate).map(|n| ms(input.saturating_sub(n))),
            normalize_ms: ms(prepared.saturating_sub(input)),
            admission_ms: ms(reserved.saturating_sub(prepared)),
            publish_ms: ms(queued.saturating_sub(reserved)),
            enqueue_ms: ms(total.saturating_sub(queued)),
            fill_position: fill.map(|(position, _)| position),
            frame_fills: fill.map(|(_, count)| count),
        };
        let mut samples = self.outliers.lock().unwrap();
        samples.rows_total = samples.rows_total.saturating_add(1);
        samples.latest = Some(row);
        if samples
            .worst
            .is_none_or(|prior| prior.total_ms < row.total_ms)
        {
            samples.worst = Some(row);
        }
    }

    pub(super) fn report(&self) -> serde_json::Value {
        let outliers = *self.outliers.lock().unwrap();
        let (admitted_samples, admitted) = self.receive_to_admitted.snapshot();
        let (batches, multifill) = self.multifill.snapshot();
        let (refills, refill) = self.refill.snapshot();
        let (shared_frames, dispatch) = self.shared_dispatch.snapshot();
        let (barrier_samples, barrier) = self.barrier_append.snapshot();
        let (append_samples, append) = self.append.snapshot();
        let (disk_wait_samples, disk_wait) = self.disk.wait.snapshot();
        let (writes, write) = self.disk.write.snapshot();
        let (encodes, encode) = self.disk.encode.snapshot();
        let (syncs, disk_sync) = self.disk.sync.snapshot();
        let (seal_samples, seal) = self.seal.snapshot();
        let (live_samples, live) = self.receive_to_live.snapshot();
        let (sync_samples, sync) = self.oldest_to_sync.snapshot();
        serde_json::json!({
            "receive_outliers": {
                "threshold_ms": QUEUE_TARGET_MS,
                "rows_total": outliers.rows_total,
                "worst": outliers.worst,
                "latest": outliers.latest,
            },
            "prepare_p999_ms": self.prepare.p999_ms(),
            "admission_p999_ms": self.admission.p999_ms(),
            "queue_p999_ms": self.queue.p999_ms(),
            "shared_dispatch_p999_ms": dispatch,
            "shared_frames": shared_frames,
            "max_trade_batch": self.max_batch.load(std::sync::atomic::Ordering::Relaxed),
            "multifill_frames": batches,
            "multifill_p999_ms": multifill,
            "refill_attempts": refills,
            "refill_p999_ms": refill,
            "depth_busy_p999_ms": self.depth_busy.p999_ms(),
            "input_p999_ms": self.input.p999_ms(),
            "normalize_p999_ms": self.normalize.p999_ms(),
            "append_p999_ms": append,
            "append_samples": append_samples,
            "barrier_append_p999_ms": barrier,
            "barrier_append_samples": barrier_samples,
            "receive_to_append_p999_ms": self.receive_to_append.p999_ms(),
            "receive_to_live_p999_ms": live,
            "live_samples": live_samples,
            "receive_to_admitted_p999_ms": admitted,
            "admitted_samples": admitted_samples,
            "disk_wait_p999_ms": disk_wait,
            "disk_wait_samples": disk_wait_samples,
            "disk_permit_p999_ms": self.disk.permit.p999_ms(),
            "disk_dispatch_p999_ms": self.disk.dispatch.p999_ms(),
            "disk_work_p999_ms": self.disk.work.p999_ms(),
            "disk_write_samples": writes,
            "disk_write_p999_ms": write,
            "disk_encode_samples": encodes,
            "disk_encode_p999_ms": encode,
            "disk_sync_samples": syncs,
            "disk_sync_p999_ms": disk_sync,
            "disk_rotations": self.disk.rotations(),
            "seal_p999_ms": seal,
            "seal_samples": seal_samples,
            "oldest_to_sync_p999_ms": sync,
            "sync_samples": sync_samples,
        })
    }
}

fn id_bytes(id: &TradeId) -> usize {
    match id {
        TradeId::Text(s) => s.capacity(),
        _ => 0,
    }
}

fn optional(s: &Option<String>) -> usize {
    s.as_ref().map_or(0, String::capacity)
}

fn trade_bytes(t: &Trade) -> usize {
    id_bytes(&t.id)
        + t.price.capacity()
        + t.quantity.capacity()
        + optional(&t.quantity_unit)
        + optional(&t.quote_quantity)
}

pub(super) fn replay_bytes(rows: &Vec<Trade>) -> usize {
    size_of::<Command>()
        + rows.capacity() * size_of::<Trade>()
        + rows.iter().map(trade_bytes).sum::<usize>()
}

fn levels(side: &Vec<[String; 2]>) -> usize {
    side.capacity() * size_of::<[String; 2]>()
        + side
            .iter()
            .map(|[p, q]| p.capacity() + q.capacity())
            .sum::<usize>()
}

pub(super) fn row_bytes(row: &Record) -> usize {
    size_of::<Command>()
        + match row {
            Record::Trade(t) => trade_bytes(t),
            Record::Observation(o) => o.heap_bytes(),
        }
}

impl crate::model::Observation {
    // Shared liquidation channels retain decoded rows before writer admission.
    pub(crate) fn heap_bytes(&self) -> usize {
        id_bytes(&self.id)
            + match &self.data {
                MarketData::OrderBook {
                    bids,
                    asks,
                    quantity_unit,
                } => levels(bids) + levels(asks) + quantity_unit.capacity(),
                MarketData::OrderBookL2 {
                    bids,
                    asks,
                    best_bid,
                    best_ask,
                    best_bid_qty,
                    best_ask_qty,
                    quantity_unit,
                    ..
                } => {
                    levels(bids)
                        + levels(asks)
                        + best_bid.capacity()
                        + best_ask.capacity()
                        + best_bid_qty.capacity()
                        + best_ask_qty.capacity()
                        + quantity_unit.capacity()
                }
                MarketData::BookTicker {
                    best_bid,
                    best_ask,
                    best_bid_qty,
                    best_ask_qty,
                    quantity_unit,
                } => {
                    best_bid.capacity()
                        + best_ask.capacity()
                        + best_bid_qty.capacity()
                        + best_ask_qty.capacity()
                        + quantity_unit.capacity()
                }
                MarketData::Liquidations {
                    side,
                    price,
                    price_type,
                    quantity,
                    quantity_unit,
                    average_price,
                    filled_quantity,
                } => {
                    side.capacity()
                        + price.capacity()
                        + price_type.capacity()
                        + quantity.capacity()
                        + quantity_unit.capacity()
                        + optional(average_price)
                        + optional(filled_quantity)
                }
                MarketData::OpenInterest {
                    open_interest,
                    quantity_unit,
                } => open_interest.capacity() + quantity_unit.capacity(),
                MarketData::Kline {
                    interval,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    volume_unit,
                    quote_volume,
                    ..
                } => {
                    interval.capacity()
                        + open.capacity()
                        + high.capacity()
                        + low.capacity()
                        + close.capacity()
                        + volume.capacity()
                        + volume_unit.capacity()
                        + optional(quote_volume)
                }
                MarketData::MarkPrice {
                    mark_price,
                    index_price,
                    funding_rate,
                    ..
                } => mark_price.capacity() + optional(index_price) + optional(funding_rate),
            }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_receive_samples_keep_stage_and_frame_context_together() {
        let timing = Timing::default();
        let received = Instant::now();
        let at = crate::model::now_ms();
        let stage = |us| received + Duration::from_micros(us) + Duration::from_nanos(999);
        let stages = [received, stage(900), stage(1200), stage(1500), stage(1700)];
        timing.observe_receive(at, Duration::from_micros(1999), stages, None, None);
        assert_eq!(timing.report()["receive_outliers"]["rows_total"], 0);
        timing.observe_receive(
            at,
            Duration::from_millis(3),
            stages,
            Some((2, 3)),
            Some(InputStage::Shared {
                received,
                dispatched: stage(510),
            }),
        );
        timing.observe_receive(
            at,
            Duration::from_millis(2),
            stages,
            None,
            Some(InputStage::Gzip {
                received,
                inflated: stage(300),
            }),
        );
        let report = timing.report();
        let samples = &report["receive_outliers"];
        assert_eq!(samples["rows_total"], 2);
        assert_eq!(samples["worst"]["received_ms"], at);
        assert_eq!(samples["worst"]["fill_position"], 2);
        assert_eq!(samples["worst"]["frame_fills"], 3);
        assert!(samples["latest"].get("frame_fills").is_none());
        assert_eq!(samples["latest"]["total_ms"], 2.0);
        assert_eq!(samples["latest"]["input_ms"], 0.9);
        assert_eq!(samples["latest"]["enqueue_ms"], 0.3);
        assert_eq!(samples["worst"]["total_ms"], 3.0);
        assert_eq!(samples["worst"]["shared_dispatch_ms"], 0.51);
        assert_eq!(samples["worst"]["decode_ms"], 0.39);
        assert!(samples["worst"].get("inflate_ms").is_none());
        assert_eq!(samples["latest"]["inflate_ms"], 0.3);
        assert_eq!(samples["latest"]["decode_ms"], 0.6);
        assert!(samples["latest"].get("shared_dispatch_ms").is_none());
        timing.observe_receive(
            at,
            Duration::from_millis(2),
            stages,
            None,
            Some(InputStage::Shared {
                received: stage(1),
                dispatched: stage(500),
            }),
        );
        let report = timing.report();
        assert!(
            report["receive_outliers"]["latest"]
                .get("decode_ms")
                .is_none()
        );
        for row in [&samples["worst"], &samples["latest"]] {
            let sum: f64 = [
                "input_ms",
                "normalize_ms",
                "admission_ms",
                "publish_ms",
                "enqueue_ms",
            ]
            .iter()
            .map(|key| row[*key].as_f64().unwrap())
            .sum();
            assert!((sum - row["total_ms"].as_f64().unwrap()).abs() < 1e-9);
        }
    }
}
