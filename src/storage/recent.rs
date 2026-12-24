//! Disposable restart index for opaque trade IDs. Store the two generations
//! separately so the next rotation retains the same keys as a live writer.
use super::{Snapshot, Store, TradeId, TradeKey};
use anyhow::{Result, ensure};
use std::{
    collections::HashMap,
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::Path,
};

const NAME: &str = ".recent-trades.lz4";
const TEMP: &str = ".recent-trades.tmp";
const MAX_BYTES: usize = 2 << 20;
const GENERATION: usize = 2048;

// Track the receipt window that actually owns each key. A withdrawal can
// then remove exactly its keys, including when another journal is active.
#[derive(Default)]
pub(super) struct Recent {
    older: HashMap<TradeKey, u64>,
    newer: HashMap<TradeKey, u64>,
}

impl Recent {
    pub(super) fn contains(&self, key: &TradeKey) -> bool {
        self.older.contains_key(key) || self.newer.contains_key(key)
    }

    pub(super) fn insert(&mut self, key: TradeKey, start: u64) -> bool {
        if self.older.contains_key(&key) {
            return false;
        }
        if self.newer.len() >= GENERATION {
            if self.newer.contains_key(&key) {
                return false;
            }
            self.older.clear();
            std::mem::swap(&mut self.older, &mut self.newer);
        }
        if let std::collections::hash_map::Entry::Vacant(entry) = self.newer.entry(key) {
            entry.insert(start);
            return true;
        }
        false
    }

    pub(super) fn retain(&mut self, keep: impl Fn(u64) -> bool) {
        self.older.retain(|_, owner| keep(*owner));
        self.newer.retain(|_, owner| keep(*owner));
    }
}

// A repair can be published while a newer journal is open. Never put
// unsealed keys into a replay cache tied to the last closed archive.
struct Sealed<'a>(&'a HashMap<TradeKey, u64>, u64);

impl serde::Serialize for Sealed<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().filter(|(_, owner)| **owner <= self.1))
    }
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
struct Identity<'a> {
    stream: &'a str,
    start_ms: u64,
    end_ms: u64,
    sha256: &'a str,
    rows: u64,
}

impl<'a> Identity<'a> {
    fn new(stream: &'a str, snapshot: &'a Snapshot) -> Option<Self> {
        Some(Self {
            stream,
            start_ms: snapshot.start_ms,
            end_ms: snapshot.end_ms,
            sha256: snapshot.sha256.as_deref()?,
            rows: snapshot.rows,
        })
    }
}

pub(super) fn load(dir: &Path, stream: &str, snapshot: &Snapshot) -> Option<Recent> {
    let expected = Identity::new(stream, snapshot)?;
    let path = dir.join(NAME);
    let max = lz4_flex::block::get_maximum_output_size(MAX_BYTES) + 8;
    let metadata = fs::symlink_metadata(&path).ok()?;
    if !metadata.is_file() || metadata.len() > max as u64 {
        return None;
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    File::open(path)
        .ok()?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if !(9..=max).contains(&bytes.len()) {
        return None;
    }
    let (block, crc) = bytes.split_at(bytes.len() - 4);
    let size = u32::from_le_bytes(block[..4].try_into().ok()?) as usize;
    if !(1..=MAX_BYTES).contains(&size) {
        return None;
    }
    let raw = lz4_flex::block::decompress(&block[4..], size).ok()?;
    if raw.len() != size || crc32fast::hash(&raw).to_le_bytes() != crc {
        return None;
    }
    type Keys = Vec<(TradeKey, u64)>;
    let (key, older, newer): (Identity<'_>, Keys, Keys) = serde_json::from_slice(&raw).ok()?;
    if key != expected || older.len() > GENERATION || newer.len() > GENERATION {
        return None;
    }
    let mut recent = Recent::default();
    let mut tail = false;
    for (rows, target) in [(older, &mut recent.older), (newer, &mut recent.newer)] {
        for (t, owner) in rows {
            if t.id == TradeId::Absent || owner > snapshot.start_ms {
                return None;
            }
            tail |= owner == snapshot.start_ms
                && t.id == snapshot.last_id
                && snapshot.last_trade_ms.is_none_or(|ms| ms == t.trade_ms);
            if target.insert(t, owner).is_some() {
                return None;
            }
        }
    }
    (tail && recent.older.keys().all(|t| !recent.newer.contains_key(t))).then_some(recent)
}

fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        result => Ok(result?),
    }
}

pub(super) fn clear(dir: &Path) -> Result<()> {
    remove(&dir.join(TEMP))?;
    remove(&dir.join(NAME))
}

pub(super) fn discard(dir: &Path) {
    if let Err(error) = clear(dir) {
        tracing::warn!(%error, "Cannot discard stale recent trade identities");
    }
}

impl Recent {
    fn save(&self, dir: &Path, key: Identity<'_>) -> Result<()> {
        let raw = serde_json::to_vec(&(
            &key,
            Sealed(&self.older, key.start_ms),
            Sealed(&self.newer, key.start_ms),
        ))?;
        ensure!(raw.len() <= MAX_BYTES, "Oversized trade key cache");
        let mut bytes = lz4_flex::block::compress_prepend_size(&raw);
        bytes.extend_from_slice(&crc32fast::hash(&raw).to_le_bytes());
        // Regenerable from the sealed member. A crash before this unsynced
        // rename leaves either a cache miss or an older, rejected identity.
        let temp = dir.join(TEMP);
        remove(&temp)?;
        File::create_new(&temp)?.write_all(&bytes)?;
        fs::rename(temp, dir.join(NAME))?;
        Ok(())
    }

    pub(super) fn cache(&self, dir: &Path, stream: &str, snapshot: &Snapshot) {
        if let Some(key) = Identity::new(stream, snapshot)
            && let Err(error) = self.save(dir, key)
        {
            tracing::warn!(%stream, %error, "Cannot cache recent trade identities");
        }
    }
}

impl Store {
    pub(super) fn retire_keys(&mut self, through: u64) {
        self.recovery_watch = None;
        if let Some(recent) = &mut self.recent {
            recent.retain(|start| start > through);
        }
    }

    pub(super) fn seed_recent(&mut self) -> Result<()> {
        if self.recent.is_some() {
            self.recent = Some(Recent::default());
            if self
                .snapshots
                .last()
                .is_some_and(|s| s.end_ms > self.opened_ms.saturating_sub(self.retention))
            {
                self.restore_opaque_tail()?;
            }
            if self.snapshots.is_empty() {
                discard(&self.dir);
            }
        }
        Ok(())
    }
}
