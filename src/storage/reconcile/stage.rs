//! Bounded, checksummed history pages carried from the journal into a sealed window.
use crate::model::{Interruption, Trade, TradeId, check_amount, check_trade_amount};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::value::{RawValue, to_raw_value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs,
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
};

// Version 1 hashes the two keys in stream order. Integers are big endian,
// and text IDs are length-prefixed UTF-8, distinct from numeric IDs. Neither
// Rust's Hash implementation nor changes to the JSON schema affect the name.
fn filename(gap: &Interruption) -> String {
    let mut hash = Sha256::new();
    for key in [&gap.before, &gap.after] {
        hash.update(key.trade_ms.to_be_bytes());
        match &key.id {
            TradeId::Absent => hash.update([0]),
            TradeId::Numeric(n) => {
                hash.update([1]);
                hash.update(n.to_be_bytes());
            }
            TradeId::Text(id) => {
                hash.update([2]);
                hash.update((id.len() as u64).to_be_bytes());
                hash.update(id.as_bytes());
            }
        }
    }
    format!(".history-v1-{:x}.json", hash.finalize())
}

pub(crate) fn stage_path(folder: &Path, gap: &Interruption) -> PathBuf {
    folder.join(filename(gap))
}

// Collect filenames before renaming anything in the directory. Preserve
// diagnostics, unknown files and stages written by later versions.
#[derive(Default)]
pub(in crate::storage) struct Files {
    legacy: Vec<String>,
    current: Vec<String>,
    temporary: Vec<String>,
}

impl Files {
    pub(in crate::storage) fn collect(&mut self, name: &str) {
        let Some((id, extension)) = name
            .strip_prefix(".history-")
            .and_then(|n| n.split_once('.'))
        else {
            return;
        };
        let (id, len, list) = match id.strip_prefix("v1-") {
            Some(id) => (id, 64, &mut self.current),
            None => (id, 16, &mut self.legacy),
        };
        if id.len() != len
            || !id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return;
        }
        match extension {
            "tmp" => self.temporary.push(name.to_owned()),
            "json" => list.push(name.to_owned()),
            _ => (),
        }
    }

    pub(in crate::storage) fn restore(
        self,
        folder: &Path,
        stream: &str,
        start: u64,
        pending: &[Interruption],
    ) -> Result<()> {
        // The old name used DefaultHasher and can change with the toolchain.
        // Resolve it from the validated contents before removing any orphans.
        for name in self.legacy {
            let path = folder.join(name);
            if !pending.is_empty() {
                let Some(history) = read_stage(&path, stream, start, None)? else {
                    continue;
                };
                if pending.contains(&history.gap) {
                    let target = stage_path(folder, &history.gap);
                    // A valid newer stage wins. Keep a legacy duplicate until
                    // the interruption disappears from the published manifest.
                    if load_stage(&target, stream, start, &history.gap)?.is_none() {
                        fs::rename(&path, &target)?;
                        crate::files::sync_parent(&target)?;
                    }
                    continue;
                }
            }
            fs::remove_file(path)?;
        }
        if !self.current.is_empty() {
            let keep: HashSet<_> = pending.iter().map(filename).collect();
            for name in self.current {
                if !keep.contains(&name) {
                    fs::remove_file(folder.join(name))?;
                }
            }
        }
        for name in self.temporary {
            fs::remove_file(folder.join(name))?;
        }
        Ok(())
    }
}

pub(crate) const MAX_FILLS: usize = 4_000;
pub(crate) const MAX_BYTES: usize = MAX_FILLS * 1024;
// A successful recent-trades response can trail the WebSocket. Schedule
// checks per interruption so one slow tail cannot block other repairs.
pub(crate) const LAG_RETRIES_MS: [u64; 7] = [200, 500, 1000, 2000, 4000, 8000, 15000];

#[derive(Serialize, Deserialize)]
struct Stage<'a> {
    stream: &'a str,
    start_ms: u64,
    #[serde(borrow)]
    payload: &'a RawValue,
    crc32: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct History {
    pub(crate) gap: Interruption,
    pub(crate) rows: Vec<Trade>,
    pub(crate) complete: bool,
    // Legacy paged checks excluded the upper cursor. Recheck their proof
    // on upgrade while retaining any rows they managed to collect.
    #[serde(default)]
    pub(crate) anchored: bool,
    // An incomplete page awaiting another look is not a terminal outcome.
    // Persist the retry index and the usable fills across rotation/restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) retry: Option<usize>,
}

impl History {
    pub(crate) fn new(gap: &Interruption) -> Self {
        Self {
            gap: gap.clone(),
            rows: Vec::new(),
            complete: false,
            anchored: false,
            retry: None,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(self.rows.len() <= MAX_FILLS, "Oversized recovery page");
        ensure!(
            self.retry
                .is_none_or(|n| !self.complete && n < LAG_RETRIES_MS.len()),
            "Invalid recovery retry"
        );
        let span = self.gap.before.trade_ms..=self.gap.after.trade_ms;
        for row in &self.rows {
            ensure!(
                row.recovered
                    && row.id != TradeId::Absent
                    && !matches!(&row.id, TradeId::Text(id) if id.is_empty() || id.len() > 256)
                    && row.received_ms > 0
                    && row.trade_ms > 0
                    && span.contains(&row.trade_ms)
                    && row.event_ms.is_none()
                    && row.first_id.is_none()
                    && row.last_id.is_none()
                    && row.trade_count.is_none()
                    && matches!(row.quantity_unit.as_deref(), None | Some("contracts")),
                "Invalid exchange recovery record"
            );
            check_trade_amount(&row.price)?;
            check_trade_amount(&row.quantity)?;
            if let Some(quote) = &row.quote_quantity {
                check_amount(quote)?;
            }
        }
        Ok(())
    }

    pub(crate) fn encode(&self, stream: &str, start_ms: u64) -> Result<Vec<u8>> {
        let payload = to_raw_value(self)?;
        let bytes = serde_json::to_vec(&Stage {
            stream,
            start_ms,
            payload: &payload,
            crc32: crc32fast::hash(payload.get().as_bytes()),
        })?;
        ensure!(bytes.len() <= MAX_BYTES, "Oversized recovery file");
        Ok(bytes)
    }

    pub(crate) fn decode(
        bytes: &[u8],
        stream: &str,
        start_ms: u64,
        gap: Option<&Interruption>,
    ) -> Result<Self> {
        let history: Self = if let Ok(stage) = serde_json::from_slice::<Stage<'_>>(bytes) {
            let payload = stage.payload.get().as_bytes();
            ensure!(
                stage.stream == stream
                    && stage.start_ms == start_ms
                    && stage.crc32 == crc32fast::hash(payload),
                "Stale or damaged exchange history"
            );
            serde_json::from_slice(payload)?
        } else {
            // Pre-checksum files contain just the history object.
            serde_json::from_slice(bytes)?
        };
        ensure!(
            gap.is_none_or(|gap| history.gap == *gap),
            "Stale recovery page"
        );
        history.validate()?;
        Ok(history)
    }

    // History is newest first. Equal-time trades keep their native order.
    pub(crate) fn finish(mut self) -> Result<Self> {
        if !self.complete {
            // Without an exact lower bound there is no safe way to place
            // same-millisecond prints relative to that missing boundary.
            self.rows.retain(|t| t.trade_ms > self.gap.before.trade_ms);
        }
        self.rows.reverse();
        self.validate()?;
        Ok(self)
    }
}

// A damaged temporary response must never block fetching the original
// history again. Preserve one bad copy for inspection until window expiry.
fn read_stage(
    path: &Path,
    stream: &str,
    start: u64,
    gap: Option<&Interruption>,
) -> Result<Option<History>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let read = || -> Result<History> {
        ensure!(
            meta.is_file() && meta.len() <= MAX_BYTES as u64,
            "Invalid recovery file"
        );
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        fs::File::open(path)?
            .take(MAX_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= MAX_BYTES, "Oversized recovery file");
        History::decode(&bytes, stream, start, gap)
    };
    match read() {
        Ok(history) => Ok(Some(history)),
        Err(error) => {
            if let Some(e) = error.downcast_ref::<std::io::Error>() {
                return if e.kind() == ErrorKind::NotFound {
                    Ok(None)
                } else {
                    Err(error)
                };
            }
            tracing::warn!(stream, start, %error, "Ignoring invalid staged exchange history");
            if let Err(e) = fs::rename(path, path.with_extension("invalid"))
                && e.kind() != ErrorKind::NotFound
            {
                tracing::warn!(stream, start, %e, "Cannot isolate damaged history file");
            }
            Ok(None)
        }
    }
}

pub(crate) fn load_stage(
    path: &Path,
    stream: &str,
    start: u64,
    gap: &Interruption,
) -> Result<Option<History>> {
    read_stage(path, stream, start, Some(gap))
}
