//! Bounded fan-out for a single writer. Readers clone shared bytes and
//! release the lock before doing network I/O.
use super::Error;
use crate::storage::Store;
use axum::body::Bytes;
use std::{
    collections::VecDeque,
    fmt,
    io::Write,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::watch;

const MAX_EVENTS: usize = 512;
const MAX_BYTES: usize = 256 * 1024;

#[derive(Clone, Copy)]
pub(crate) struct Cursor {
    generation: u128,
    position: u64,
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}:{}", self.generation, self.position)
    }
}

impl Cursor {
    pub(crate) fn parse(value: &str) -> Result<Self, Error> {
        let invalid = || Error::Invalid("Expected an unmodified live cursor".into());
        let (generation, position) = value.split_once(':').ok_or_else(invalid)?;
        if generation.len() != 32 || position.len() > 20 {
            return Err(invalid());
        }
        let cursor = Self {
            generation: u128::from_str_radix(generation, 16).map_err(|_| invalid())?,
            position: position.parse().map_err(|_| invalid())?,
        };
        if cursor.to_string() != value {
            return Err(invalid());
        }
        Ok(cursor)
    }
}

#[derive(Clone)]
pub(crate) struct Frame {
    pub bytes: Bytes,
    kind: Kind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Control,
    Record,
    Delta,
}

impl Frame {
    pub(crate) fn is_record(&self) -> bool {
        self.kind != Kind::Control
    }
}

struct Ring {
    head: Cursor,
    entries: VecDeque<Frame>,
    bytes: usize,
    closed: bool,
}

impl Ring {
    fn new() -> Self {
        Self {
            head: Cursor {
                generation: rand::random(),
                position: 0,
            },
            entries: VecDeque::new(),
            bytes: 0,
            closed: false,
        }
    }

    // The cursor acknowledges a position. The first retained event can
    // therefore be read with the position immediately before it.
    fn offset(&self, cursor: Cursor) -> Result<usize, &'static str> {
        if cursor.generation != self.head.generation {
            return Err("cleared");
        }
        let first = self.head.position - self.entries.len() as u64;
        if !(first..=self.head.position).contains(&cursor.position) {
            return Err("lagged");
        }
        Ok((cursor.position - first) as usize)
    }
}

struct Bus {
    ring: Arc<Mutex<Ring>>,
    changed: watch::Sender<()>,
}

// No per-row allocations until a reader requests this stream.
#[derive(Default)]
pub(super) struct Hub(OnceLock<Bus>);

impl Hub {
    pub fn subscribe(&self, after: Option<Cursor>) -> Result<Reader, Error> {
        let bus = self.0.get_or_init(|| Bus {
            ring: Arc::new(Mutex::new(Ring::new())),
            changed: watch::channel(()).0,
        });
        let ring = bus.ring.lock().unwrap();
        if ring.closed {
            return Err(Error::Conflict("Writer unavailable"));
        }
        let cursor = after.unwrap_or(ring.head);
        ring.offset(cursor).map_err(|_| {
            Error::Conflict(
                "Cursor unavailable. Reconnect without after and reconcile retained snapshots.",
            )
        })?;
        Ok(Reader {
            waiting_for_base: after.is_none(),
            cursor,
            ring: bus.ring.clone(),
            changed: bus.changed.subscribe(),
        })
    }

    fn send(&self, size: usize, kind: Kind, encode: impl FnOnce(&mut Vec<u8>, Cursor)) {
        let Some(bus) = self.0.get() else { return };
        let mut ring = bus.ring.lock().unwrap();
        ring.head.position += 1;
        let mut bytes = Vec::with_capacity(size + 144);
        encode(&mut bytes, ring.head);
        bytes.push(b'\n');
        // Evict before publishing. A missed position is always detectable.
        while !ring.entries.is_empty()
            && (ring.bytes + bytes.len() > MAX_BYTES || ring.entries.len() >= MAX_EVENTS)
        {
            let removed = ring.entries.pop_front().unwrap();
            ring.bytes -= removed.bytes.len();
        }
        if bytes.len() <= MAX_BYTES {
            ring.bytes += bytes.len();
            ring.entries.push_back(Frame {
                bytes: bytes.into(),
                kind,
            });
        }
        drop(ring);
        bus.changed.send_replace(());
    }

    pub fn record(&self, store: &Store, delta: bool) {
        if self.0.get().is_none() {
            return;
        }
        // Reuse the accepted row's exact JSON bytes, preserving numeric IDs.
        let start = store
            .current_start_ms()
            .expect("accepted row has an open window");
        let line = store.last_line();
        self.send(
            line.len(),
            if delta { Kind::Delta } else { Kind::Record },
            |out, cursor| {
                write!(
                    out,
                    r#"{{"type":"record","cursor":"{cursor}","window_start_ms":{start},"data":"#
                )
                .unwrap();
                out.extend_from_slice(&line[..line.len() - 1]);
                out.push(b'}');
            },
        );
    }

    pub fn snapshot(&self, start: u64, revised: bool) {
        let change = if revised { "revised" } else { "sealed" };
        self.send(0, Kind::Control, |out, cursor| {
            write!(out, r#"{{"type":"snapshot","cursor":"{cursor}","start_ms":{start},"change":"{change}"}}"#).unwrap();
        });
    }

    pub fn interrupted(&self) {
        self.send(0, Kind::Control, |out, cursor| {
            write!(out, r#"{{"type":"interrupted","cursor":"{cursor}"}}"#).unwrap();
        });
    }

    pub fn clear(&self) {
        if let Some(bus) = self.0.get() {
            *bus.ring.lock().unwrap() = Ring::new();
            bus.changed.send_replace(());
        }
    }

    pub fn close(&self) {
        if let Some(bus) = self.0.get() {
            bus.ring.lock().unwrap().closed = true;
            bus.changed.send_replace(());
        }
    }
}

pub(crate) struct Reader {
    waiting_for_base: bool,
    pub cursor: Cursor,
    ring: Arc<Mutex<Ring>>,
    changed: watch::Receiver<()>,
}

impl Reader {
    pub async fn next(&mut self) -> Result<Option<Frame>, &'static str> {
        loop {
            {
                let ring = self.ring.lock().unwrap();
                let offset = ring.offset(self.cursor)?;
                if let Some(frame) = ring.entries.get(offset) {
                    self.cursor.position += 1;
                    // A fresh L2 consumer has no baseline. Resume cursors, in
                    // contrast, acknowledge previously applied book state.
                    if self.waiting_for_base && frame.kind == Kind::Delta {
                        continue;
                    }
                    if frame.is_record() {
                        self.waiting_for_base = false;
                    }
                    return Ok(Some(frame.clone()));
                }
                if ring.closed {
                    return Ok(None);
                }
            }
            // watch remembers notifications between checking the ring and
            // registering the waiter. No per-client event queue is needed.
            if self.changed.changed().await.is_err() {
                return Ok(None);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn replay_is_exclusive_bounded_and_generation_scoped() {
        let hub = Hub::default();
        hub.interrupted();
        assert!(hub.0.get().is_none());
        let mut slow = hub.subscribe(None).unwrap();
        let original = slow.cursor;
        let mut future = original;
        future.position += 1;
        assert!(matches!(
            hub.subscribe(Some(future)),
            Err(Error::Conflict(_))
        ));
        assert!(Cursor::parse(&format!("{original}0")).is_err());
        for _ in 0..=MAX_EVENTS {
            hub.interrupted();
        }
        assert!(matches!(slow.next().await, Err("lagged")));
        assert!(matches!(
            hub.subscribe(Some(original)),
            Err(Error::Conflict(_))
        ));
        // Position one is gone, but the next event is still available.
        let oldest = Cursor::parse(&future.to_string()).unwrap();
        let mut resumed = hub.subscribe(Some(oldest)).unwrap();
        assert!(resumed.next().await.unwrap().is_some());
        assert_eq!(resumed.cursor.position, 2);
        hub.clear();
        assert!(matches!(resumed.next().await, Err("cleared")));
        assert!(matches!(
            hub.subscribe(Some(oldest)),
            Err(Error::Conflict(_))
        ));
        let mut fresh = hub.subscribe(None).unwrap();
        hub.interrupted();
        hub.close();
        assert!(fresh.next().await.unwrap().is_some());
        assert!(fresh.next().await.unwrap().is_none());
        assert!(matches!(hub.subscribe(None), Err(Error::Conflict(_))));
    }

    #[tokio::test]
    async fn byte_budget_can_expire_a_cursor_before_the_event_limit() {
        let hub = Hub::default();
        let mut reader = hub.subscribe(None).unwrap();
        let bytes = include_bytes!("../../tests/data/market-records.json");
        for _ in 0..=MAX_BYTES / bytes.len() {
            hub.send(bytes.len(), Kind::Record, |out, _| {
                out.extend_from_slice(bytes)
            });
        }
        assert!(matches!(reader.next().await, Err("lagged")));
        let ring = reader.ring.lock().unwrap();
        assert!(ring.bytes <= MAX_BYTES);
        assert_eq!(ring.entries.len(), MAX_BYTES / (bytes.len() + 1));
    }
}
