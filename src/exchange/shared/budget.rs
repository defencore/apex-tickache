//! Process-wide payload budget for the queues between socket routing and
//! writer admission. A slow listener must never stall a multiplexed socket.
use super::{Bytes, Event};
use std::{
    ops::Deref,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    time::Instant,
};
use tokio::sync::mpsc;

pub(super) static QUEUE: Budget = Budget::new(8 << 20);

pub(crate) fn shared_queue() -> serde_json::Value {
    serde_json::json!({
        "used_bytes": QUEUE.used.load(Relaxed),
        "limit_bytes": QUEUE.limit,
        "rejected_payloads": QUEUE.rejected.load(Relaxed),
        "full_readers": QUEUE.full.load(Relaxed),
    })
}

pub(super) struct Budget {
    limit: usize,
    used: AtomicUsize,
    rejected: AtomicU64,
    full: AtomicU64,
}

pub(in crate::exchange) struct Claim(&'static Budget, usize);
impl Drop for Claim {
    fn drop(&mut self) {
        self.0.used.fetch_sub(self.1, Relaxed);
    }
}

// Keep the permit through decoding, including any writer admission wait.
// Only frames with multiple owners require an extra allocation.
pub(in crate::exchange) struct FrameData {
    bytes: Bytes,
    _claim: Claim,
}

pub(in crate::exchange) enum Payload {
    Single(FrameData),
    Shared(Arc<FrameData>),
}

impl Deref for Payload {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Single(frame) => &frame.bytes,
            Self::Shared(frame) => &frame.bytes,
        }
    }
}

impl Budget {
    const fn new(limit: usize) -> Self {
        Self {
            limit,
            used: AtomicUsize::new(0),
            rejected: AtomicU64::new(0),
            full: AtomicU64::new(0),
        }
    }

    pub(super) fn claim(&'static self, bytes: usize) -> Option<Claim> {
        let mut used = self.used.load(Relaxed);
        loop {
            let Some(next) = used.checked_add(bytes).filter(|&n| n <= self.limit) else {
                self.rejected.fetch_add(1, Relaxed);
                return None;
            };
            match self
                .used
                .compare_exchange_weak(used, next, Relaxed, Relaxed)
            {
                Ok(_) => return Some(Claim(self, bytes)),
                Err(current) => used = current,
            }
        }
    }

    pub(super) fn send<T>(&self, tx: &mpsc::Sender<Event<T>>, event: Event<T>) -> bool {
        match tx.try_send(event) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Closed(_)) => false,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.full.fetch_add(1, Relaxed);
                false
            }
        }
    }

    pub(super) fn dispatch(
        &'static self,
        topic: &str,
        targets: &mut Vec<mpsc::Sender<Event>>,
        raw: &Bytes,
        body: Option<&[u8]>,
        received: Instant,
        at: u64,
    ) {
        if targets.is_empty() {
            return;
        }
        // A slice keeps its whole socket message alive.
        let Some(frame) = FrameData::new(raw, body, self) else {
            targets.clear();
            tracing::warn!(topic, "Shared WebSocket payload budget exhausted");
            return;
        };
        let deliver = |tx: &mpsc::Sender<Event>, payload| {
            let sent = self.send(tx, Some((payload, received, at)));
            if !sent && !tx.is_closed() {
                tracing::warn!(topic, "Shared WebSocket reader fell behind");
            }
            sent
        };
        if let [only] = targets.as_slice() {
            if !deliver(only, Payload::Single(frame)) {
                targets.clear();
            }
        } else {
            let frame = Arc::new(frame);
            targets.retain(|tx| deliver(tx, Payload::Shared(Arc::clone(&frame))));
        }
    }
}

impl FrameData {
    fn new(raw: &Bytes, body: Option<&[u8]>, budget: &'static Budget) -> Option<Self> {
        let claim = budget.claim(raw.len())?;
        Some(Self {
            bytes: body.map_or_else(|| raw.clone(), |data| raw.slice_ref(data)),
            _claim: claim,
        })
    }
}

impl Payload {
    pub(in crate::exchange) fn enqueue(
        tx: &mpsc::Sender<Event>,
        raw: &Bytes,
        body: &[u8],
        received: Instant,
        at: u64,
    ) -> bool {
        FrameData::new(raw, Some(body), &QUEUE)
            .is_some_and(|frame| QUEUE.send(tx, Some((Self::Single(frame), received, at))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_slices_hold_one_wire_charge_until_the_last_reader_drops() {
        const RAW: &[u8] = include_bytes!("../../../tests/data/binance.json");
        static LOCAL: Budget = Budget::new(RAW.len());
        let raw = Bytes::from_static(RAW);
        let sample: std::collections::HashMap<&str, &serde_json::value::RawValue> =
            serde_json::from_slice(&raw).unwrap();
        let body = sample["aggregate"].get().as_bytes();
        let arrived = Instant::now();
        let at = serde_json::from_slice::<serde_json::Value>(body).unwrap()["received_ms"]
            .as_u64()
            .unwrap();
        let (a, mut first) = mpsc::channel(1);
        let (b, second) = mpsc::channel(1);
        let mut readers = vec![a, b];
        LOCAL.dispatch("aggregate", &mut readers, &raw, Some(body), arrived, at);
        assert_eq!(LOCAL.used.load(Relaxed), RAW.len());
        let (held, _, _) = first.try_recv().unwrap().unwrap();
        assert_eq!(&*held, body);
        drop(second);
        assert_eq!(LOCAL.used.load(Relaxed), RAW.len());
        LOCAL.dispatch("aggregate", &mut readers, &raw, Some(body), arrived, at);
        assert_eq!(LOCAL.rejected.load(Relaxed), 1);
        assert!(readers.is_empty() && first.is_closed());
        drop(held);
        assert_eq!(LOCAL.used.load(Relaxed), 0);
        let (tx, rx) = mpsc::channel(1);
        let mut single = vec![tx];
        LOCAL.dispatch("aggregate", &mut single, &raw, Some(body), arrived, at);
        assert_eq!(rx.len(), 1);
        assert!(LOCAL.claim(usize::MAX).is_none());
        drop(rx);
        assert_eq!(LOCAL.used.load(Relaxed), 0);
    }

    #[test]
    fn full_queues_and_closed_readers_release_failed_offers() {
        const RAW: &[u8] = include_bytes!("../../../tests/data/binance.json");
        static LOCAL: Budget = Budget::new(2 * RAW.len());
        let (tx, mut rx) = mpsc::channel(1);
        let raw = Bytes::from_static(RAW);
        let mut targets = vec![tx];
        for _ in 0..2 {
            LOCAL.dispatch("recording", &mut targets, &raw, None, Instant::now(), 0);
        }
        assert_eq!(LOCAL.full.load(Relaxed), 1);
        assert_eq!(LOCAL.used.load(Relaxed), RAW.len());
        assert!(targets.is_empty() && rx.is_closed());
        drop(rx.try_recv().unwrap());
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        LOCAL.dispatch("recording", &mut vec![tx], &raw, None, Instant::now(), 0);
        assert_eq!(LOCAL.full.load(Relaxed), 1);
        assert_eq!(LOCAL.used.load(Relaxed), 0);
    }
}
