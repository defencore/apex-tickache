//! Protect short-lived sequential history until the receive window is sealed.
//! The writer owns file publication and rotation. Compression, checksums and
//! decoding run off the writer thread and live rows never include this data.
use super::{CURRENT, IdPolicy, SnapshotData, Store};
use crate::model::{Feed, Subscription, Trade, check_amount, check_trade_amount};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
};

pub(crate) const MAX_FILLS: usize = 4_000;
const MAX_BYTES: usize = MAX_FILLS * 1024;
pub(super) const NAME: &str = ".numeric-stage.lz4";

#[derive(Serialize, Deserialize)]
struct Batch {
    stream: String,
    start_ms: u64,
    interval_ms: u64,
    rows: Vec<Trade>,
}

impl Batch {
    fn validate(&self, config: &Subscription, start_ms: u64) -> Result<()> {
        ensure!(
            self.stream == config.id()
                && self.start_ms == start_ms
                && self.interval_ms == config.interval_ms()
                && (1..=MAX_FILLS).contains(&self.rows.len()),
            "Incorrect numeric recovery window"
        );
        let mut previous = None;
        for row in &self.rows {
            let id = row.id.number().context("Expected numeric recovery ID")?;
            ensure!(
                row.recovered
                    && row.received_ms > 0
                    && row.trade_ms > 0
                    && previous.is_none_or(|p| p < id)
                    && match config.feed {
                        Feed::Trades => row.first_id.is_none() && row.last_id.is_none(),
                        Feed::AggTrades =>
                            row.first_id.zip(row.last_id).is_some_and(|(a, b)| a <= b),
                        _ => false,
                    },
                "Invalid numeric recovery row"
            );
            check_trade_amount(&row.price)?;
            check_trade_amount(&row.quantity)?;
            if let Some(value) = &row.quote_quantity {
                check_amount(value)?;
            }
            previous = Some(id);
        }
        Ok(())
    }
}

pub(crate) struct Encoded {
    // The volatile generation fences in-flight replies after a clear.
    // Persisted batches are scoped by their owning folder across restarts.
    generation: u64,
    pub start_ms: u64,
    stream: String,
    interval_ms: u64,
    ids: Vec<u64>,
    bytes: Vec<u8>,
}

impl Encoded {
    pub(crate) fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
}

pub(crate) fn encode(
    config: &Subscription,
    generation: u64,
    start_ms: u64,
    rows: Vec<Trade>,
) -> Result<(Encoded, Vec<Trade>)> {
    let batch = Batch {
        stream: config.id(),
        start_ms,
        interval_ms: config.interval_ms(),
        rows,
    };
    batch.validate(config, start_ms)?;
    let raw = serde_json::to_vec(&batch)?;
    ensure!(raw.len() <= MAX_BYTES, "Oversized staged trades");
    let mut bytes = lz4_flex::block::compress_prepend_size(&raw);
    bytes.extend_from_slice(&crc32fast::hash(&raw).to_le_bytes());
    let ids = batch.rows.iter().map(|r| r.id.number().unwrap()).collect();
    Ok((
        Encoded {
            generation,
            start_ms,
            stream: batch.stream,
            interval_ms: batch.interval_ms,
            ids,
            bytes,
        },
        batch.rows,
    ))
}

// These bounds include leading gaps against the previous receive window.
// Older holes may have rolled off the writer's 64-range index. The archive
// scan in repair::prepare rechecks exact membership before inserting any row.
fn check_ids(snapshot: &SnapshotData, ids: &[u64]) -> Result<()> {
    let last = snapshot
        .last_id
        .number()
        .context("Expected sequential ID")?;
    let lower =
        super::integrity::lower_bound(snapshot).context("Invalid numeric recovery bounds")?;
    ensure!(
        ids.len() as u64 <= snapshot.gaps
            && ids
                .iter()
                .all(|id| (lower..last).contains(id) && Some(*id) != snapshot.first_id.number()),
        "Staged IDs outside window"
    );
    Ok(())
}

pub(crate) type Load = (u64, Option<Source>);
pub(crate) type Index = (u64, std::collections::BTreeSet<u64>);

pub(crate) struct Source {
    file: File,
    snapshot: SnapshotData,
}

impl Source {
    pub fn read(self, config: &Subscription) -> Result<Vec<Trade>> {
        let max = lz4_flex::block::get_maximum_output_size(MAX_BYTES) + 8;
        let mut bytes = Vec::new();
        self.file.take(max as u64 + 1).read_to_end(&mut bytes)?;
        let decoded = (|| -> Result<Vec<Trade>> {
            ensure!((9..=max).contains(&bytes.len()), "Invalid stage length");
            let (data, crc) = bytes.split_at(bytes.len() - 4);
            let size = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
            ensure!((1..=MAX_BYTES).contains(&size), "Oversized stage payload");
            let raw = lz4_flex::block::decompress(&data[4..], size)?;
            ensure!(
                raw.len() == size && crc == crc32fast::hash(&raw).to_le_bytes(),
                "Damaged stage payload"
            );
            let batch: Batch = serde_json::from_slice(&raw)?;
            batch.validate(config, self.snapshot.start_ms)?;
            let ids: Vec<_> = batch.rows.iter().map(|r| r.id.number().unwrap()).collect();
            check_ids(&self.snapshot, &ids)?;
            Ok(batch.rows)
        })();
        // A corrupt sidecar must never hide the original holes or prevent
        // the worker from falling back to the venue's public history.
        match decoded {
            Ok(rows) => Ok(rows),
            Err(error) => {
                tracing::warn!(stream=%config.id(), start=self.snapshot.start_ms, %error, "Ignoring invalid staged trades");
                Ok(Vec::new())
            }
        }
    }
}

impl Store {
    fn numeric_target(&self, start: u64) -> Option<(PathBuf, &SnapshotData)> {
        if self.policy != IdPolicy::Sequential {
            return None;
        }
        let (folder, snapshot) =
            if let Some(w) = self.active.as_ref().filter(|w| w.stats.start_ms == start) {
                (self.dir.join(CURRENT), &w.stats)
            } else {
                let index = self
                    .snapshots
                    .binary_search_by_key(&start, |s| s.start_ms)
                    .ok()?;
                (self.dir.join(start.to_string()), &*self.snapshots[index])
            };
        (snapshot.gaps > 0 && snapshot.recovered == 0).then_some((folder.join(NAME), snapshot))
    }

    // Pin the inode before returning to the recovery task. A concurrent seal
    // can rename the directory without making a stage appear to be absent.
    pub(crate) fn load_numeric_stage(&self, start: u64) -> Result<Load> {
        Ok((self.integrity.generation, self.open_numeric_stage(start)?))
    }

    fn open_numeric_stage(&self, start: u64) -> Result<Option<Source>> {
        let Some((path, snapshot)) = self.numeric_target(start) else {
            return Ok(None);
        };
        match File::open(path) {
            Ok(file) => Ok(Some(Source {
                file,
                snapshot: snapshot.clone(),
            })),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub(crate) fn numeric_stage_index(&self) -> Index {
        (self.integrity.generation, self.numeric_stages.clone())
    }

    pub(crate) fn stage_numeric(&mut self, batch: Encoded) -> Result<()> {
        ensure!(
            batch.generation == self.integrity.generation,
            "Discarded recovery reply after cache clear"
        );
        let Some((path, snapshot)) = self.numeric_target(batch.start_ms) else {
            return Ok(());
        };
        ensure!(
            batch.stream == self.stream && batch.interval_ms == self.interval,
            "Stale numeric recovery stream"
        );
        check_ids(snapshot, &batch.ids)?;
        if let Some((start, gaps)) = self.active_gaps()
            && start == batch.start_ms
        {
            for id in batch.ids {
                let index = gaps.partition_point(|&(_, end)| end < id);
                ensure!(
                    gaps.get(index).is_some_and(|(first, _)| id >= *first)
                        || (gaps.len() == super::ACTIVE_RANGES && id < gaps[0].0),
                    "Staged ID was not missing"
                );
            }
        }
        // A late directory sync error may follow a visible rename. A
        // conservative extra lookup is safer than hiding durable fills.
        self.numeric_stages.insert(batch.start_ms);
        crate::files::replace(&path, &batch.bytes)
    }
}

pub(super) fn obsolete(name: &str, recovered: u64) -> bool {
    name == ".numeric-stage.tmp" || (recovered > 0 && name == NAME)
}

pub(super) fn remove(folder: &Path) {
    if let Err(error) = fs::remove_file(folder.join(NAME))
        && error.kind() != ErrorKind::NotFound
    {
        tracing::warn!(%error, "Cannot reclaim staged trades");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{exchange::recorded_trades, model::Market};

    #[test]
    fn invalid_rows_corruption_and_expired_replies_do_not_close_gaps() -> Result<()> {
        let root = tempfile::tempdir()?;
        let cfg = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 1,
            depth: None,
            update_ms: None,
        };
        let rows = recorded_trades();
        let now = rows[0].received_ms;
        let mut store = Store::open(root.path(), &cfg, now, IdPolicy::Sequential)?;
        for i in [0, 2, 4] {
            store.append(&rows[i])?;
        }
        let start = store.current_start_ms().unwrap();
        let (generation, source) = store.load_numeric_stage(start)?;
        assert!(source.is_none());
        let page = |i: usize| -> Result<Encoded> {
            let mut row = rows[i].clone();
            row.recovered = true;
            Ok(encode(&cfg, generation, start, vec![row])?.0)
        };
        assert!(encode(&cfg, generation, start, vec![rows[1].clone()]).is_err());
        assert!(store.stage_numeric(page(2)?).is_err());
        assert!(store.stage_numeric(page(5)?).is_err());
        let mut wrong_stream = page(1)?;
        wrong_stream.stream.clear();
        assert!(store.stage_numeric(wrong_stream).is_err());
        store.stage_numeric(page(1)?)?;
        assert!(store.numeric_stage_index().1.contains(&start));
        let mut other = cfg.clone();
        other.market = Market::Spot;
        assert!(
            store
                .open_numeric_stage(start)?
                .unwrap()
                .read(&other)?
                .is_empty()
        );
        let mut corrupt = page(1)?;
        *corrupt.bytes.last_mut().unwrap() ^= 1;
        store.stage_numeric(corrupt)?;
        assert!(
            store
                .open_numeric_stage(start)?
                .unwrap()
                .read(&cfg)?
                .is_empty()
        );
        let mut oversized = page(1)?;
        oversized.bytes[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        store.stage_numeric(oversized)?;
        assert!(
            store
                .open_numeric_stage(start)?
                .unwrap()
                .read(&cfg)?
                .is_empty()
        );
        assert_eq!(store.current_gaps(), 2);

        // A late HTTP response can race the rotation and expiry of its window.
        store.tick(start + cfg.interval_ms())?;
        store.stage_numeric(page(3)?)?;
        assert_eq!(
            store.open_numeric_stage(start)?.unwrap().read(&cfg)?[0].id,
            rows[3].id
        );
        store.tick(start + cfg.interval_ms() + cfg.retention_ms())?;
        store.stage_numeric(page(3)?)?;
        assert!(!root.path().join(start.to_string()).exists());
        assert!(store.numeric_stage_index().1.is_empty());
        assert!(store.open_numeric_stage(start)?.is_none());

        // Even when a clear is followed by the same window and IDs, a stale
        // response from the old producer cannot enter the new cache.
        store.clear(now)?;
        assert!(store.numeric_stage_index().1.is_empty());
        for i in [0, 2, 4] {
            store.append(&rows[i])?;
        }
        assert!(store.stage_numeric(page(1)?).is_err());
        assert!(store.open_numeric_stage(start)?.is_none());
        Ok(())
    }
}
