//! Bounded continuations for /replay. The writer hands out a generation
//! token and fixed file prefixes. All scans and validation stay on readers.
mod verified;
use super::{Cursor, OpenWindow, public_line};
use crate::storage::journal::Corrupt;
use anyhow::{Result, ensure};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use verified::Verified;

#[derive(Default)]
struct Checkpoint {
    journal: Verified,
    archive: Verified,
    checked: Cursor,
    rows: u64,
    page: Page,
}

impl Checkpoint {
    fn verify(
        &mut self,
        cut: &OpenWindow,
        blocks: bool,
        cancelled: &impl Fn() -> bool,
    ) -> Result<()> {
        let archive = cut.indexed.as_ref().map(|(file, _)| file);
        // Two simultaneous requests can finish in reverse order. Never
        // apply a newer cursor to a shorter cut.
        if self.journal.size > cut.journal.limit() + cut.tail().len() as u64
            || archive.is_some_and(|file| self.archive.size > file.limit())
        {
            *self = Self::default();
        }
        self.journal
            .verify(&cut.journal, cut.tail(), blocks, cancelled)?;
        if let Some(file) = archive {
            self.archive.verify(file, &[], blocks, cancelled)?;
        }
        // New blocks must decode completely even when the page ends earlier.
        // The independent page cursor never advances this validation scan.
        let count = |batch: &[u8]| -> Result<u64> {
            ensure!(!cancelled(), "Trade replay cancelled");
            let mut n = 0;
            for line in batch.split_inclusive(|&b| b == b'\n') {
                public_line(line)?;
                n += 1;
            }
            Ok(n)
        };
        self.checked.scan(cut, |batch| {
            self.rows += count(batch)?;
            Ok(true)
        })?;
        ensure!(
            self.rows + count(&cut.pending)? == cut.rows,
            Corrupt("Wrong open row count")
        );
        Ok(())
    }

    // The caller only publishes a page after this function succeeds. When
    // using the opt-in incremental path, check the blocks actually visited,
    // including the compressed frame behind any buffered decoded suffix.
    fn read(
        &mut self,
        cut: &OpenWindow,
        after: Option<u64>,
        cancelled: &impl Fn() -> bool,
        visit: impl FnMut(&[u8]) -> Result<Option<u64>>,
    ) -> Result<bool> {
        let cursor = &self.page.cursor;
        let start = |offset: u64| {
            if after.is_none() || self.page.after != after {
                0
            } else if self.page.unread.is_empty() {
                offset
            } else {
                // An indexed gzip frame is at most twice MAX_BLOCK. This
                // bound also covers a journal header and its stored payload.
                offset.saturating_sub(2 * crate::storage::journal::MAX_BLOCK as u64)
            }
        };
        let journal = start(cursor.offset);
        let archive = start(cursor.archive_position());
        let more = self.page.read(cut, after, visit)?;
        self.journal.check_read(
            &cut.journal,
            cut.tail(),
            journal..self.page.cursor.offset,
            cancelled,
        )?;
        if let Some((file, _)) = cut.indexed.as_ref() {
            self.archive.check_read(
                file,
                &[],
                archive..self.page.cursor.archive_position(),
                cancelled,
            )?;
        }
        Ok(more)
    }
}

#[derive(Default)]
struct Page {
    cursor: Cursor,
    after: Option<u64>,
    consumed: u64,
    // Only the unread suffix of the last decoded block. Keep no files,
    // full pages or borrowed slices after completing a request.
    unread: Vec<u8>,
}

impl Page {
    fn read(
        &mut self,
        cut: &OpenWindow,
        after: Option<u64>,
        mut visit: impl FnMut(&[u8]) -> Result<Option<u64>>,
    ) -> Result<bool> {
        if after.is_none() || self.after != after {
            *self = Self::default();
        }
        let mut consumed = self.consumed;
        let mut read = |batch: &[u8], consumed: &mut u64| -> Result<Option<(u64, usize)>> {
            let mut offset = 0;
            for line in batch.split_inclusive(|&b| b == b'\n') {
                offset += line.len();
                *consumed += 1;
                if let Some(id) = visit(public_line(line)?)? {
                    return Ok(Some((id, offset)));
                }
            }
            Ok(None)
        };
        self.after = None;
        if let Some((id, offset)) = read(&self.unread, &mut consumed)? {
            self.unread.drain(..offset);
            self.after = Some(id);
        } else {
            self.unread.clear();
            self.cursor.scan(cut, |batch| {
                if let Some((id, offset)) = read(batch, &mut consumed)? {
                    self.unread.extend_from_slice(&batch[offset..]);
                    self.after = Some(id);
                    return Ok(false);
                }
                Ok(true)
            })?;
        }
        if self.after.is_none() {
            // Pending rows can migrate into a newly compressed block.
            // Resume at that block and skip already emitted IDs normally.
            let at_pending = consumed;
            let last = cut.last_id;
            self.after = read(&cut.pending, &mut consumed)?
                .map(|(id, _)| id)
                .or(last);
            self.consumed = at_pending;
        } else {
            self.consumed = consumed;
        }
        Ok(consumed < cut.rows)
    }
}

type Entries = VecDeque<(Arc<()>, Checkpoint)>;
static CACHE: Mutex<Entries> = Mutex::new(VecDeque::new());

impl OpenWindow {
    /// Pass the prior cursor only when no sealed rows precede this scan.
    /// The callback returns the final ID once the requested page is full.
    pub(crate) fn replay_page(
        self,
        after: Option<u64>,
        blocks: bool,
        cancelled: &impl Fn() -> bool,
        visit: impl FnMut(&[u8]) -> Result<Option<u64>>,
    ) -> Result<bool> {
        let same =
            |(generation, _): &(Arc<()>, Checkpoint)| Arc::ptr_eq(generation, &self.generation);
        let mut checkpoint = {
            let mut entries = CACHE.lock().unwrap();
            entries
                .iter()
                .position(same)
                .and_then(|i| entries.remove(i))
                .map(|(_, cp)| cp)
                .unwrap_or_default()
        };
        checkpoint.verify(&self, blocks, cancelled)?;
        let more = checkpoint.read(&self, after, cancelled, visit)?;
        ensure!(!cancelled(), "Trade replay cancelled");
        let mut entries = CACHE.lock().unwrap();
        if let Some(i) = entries.iter().position(same) {
            entries.remove(i);
        } else if entries.len() == 2 {
            entries.pop_front();
        }
        entries.push_back((self.generation, checkpoint));
        Ok(more)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exchange::recorded_trades,
        model::{Feed, IdPolicy, Market, Subscription, Trade},
        storage::{CURRENT, Codec, JOURNAL, Store},
    };

    fn cfg() -> Subscription {
        Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: "SOLUSDT".into(),
            feed: Feed::Trades,
            kline_interval: None,
            interval_minutes: 1,
            retention_hours: 48,
            depth: None,
            update_ms: None,
        }
    }

    #[test]
    fn continuation_visits_each_trade_once_across_blocks_and_appends() -> Result<()> {
        let rows = recorded_trades();
        for blocks in [false, true] {
            for codec in [Codec::Lz4, Codec::Zstd, Codec::Gzip] {
                let dir = tempfile::tempdir()?;
                let mut store = Store::open(
                    dir.path(),
                    &cfg(),
                    rows[0].received_ms,
                    IdPolicy::Sequential,
                )?;
                store.settings.codec = codec;
                let mut cp = Checkpoint::default();
                let mut cursor = rows[0].id.number().unwrap() - 1;
                let mut visited = 0;
                for (i, batch) in rows[..30].chunks(5).enumerate() {
                    for trade in batch {
                        assert!(store.append(trade)?);
                    }
                    store.active.as_mut().unwrap().flush_batch()?;
                    // Include both memory-resident and synced index entries.
                    if i % 2 == 1 {
                        store.shutdown()?;
                    }
                    if i == 0 {
                        continue;
                    }
                    let cut = store.open_window()?.unwrap();
                    cp.verify(&cut, blocks, &|| false)?;
                    let before = cp.checked.offset;
                    cp.verify(&cut, blocks, &|| false)?;
                    assert_eq!(before, cp.checked.offset);
                    assert_eq!(cp.rows, cut.rows);
                    loop {
                        let mut emitted = 0;
                        let more = cp.read(&cut, Some(cursor), &|| false, |line| {
                            let row: Trade = serde_json::from_slice(line)?;
                            assert_eq!(row.id, rows[visited].id);
                            visited += 1;
                            emitted += 1;
                            cursor = row.id.number().unwrap();
                            Ok((emitted == 3).then_some(cursor))
                        })?;
                        assert_eq!(more, visited < (i + 1) * 5);
                        if !more {
                            break;
                        }
                    }
                }
                assert_eq!(visited, 30);
                assert_eq!(cp.page.cursor.offset, cp.checked.offset);
                let window = store.active.as_ref().unwrap();
                let path = dir.path().join(CURRENT).join(if codec == Codec::Gzip {
                    window.archive_name
                } else {
                    JOURNAL
                });
                let mut damaged = std::fs::read(&path)?;
                *damaged.last_mut().unwrap() ^= 1;
                std::fs::write(path, damaged)?;
                let cut = store.open_window()?.unwrap();
                assert!(cp.verify(&cut, false, &|| false).is_err());
            }
        }
        Ok(())
    }

    #[test]
    fn pending_rows_move_into_a_block_and_reopened_writers_have_distinct_generations() -> Result<()>
    {
        let rows = recorded_trades();
        let at = rows[0].received_ms;
        for codec in [Codec::Lz4, Codec::Zstd, Codec::Gzip] {
            let dir = tempfile::tempdir()?;
            let mut store = Store::open(dir.path(), &cfg(), at, IdPolicy::Sequential)?;
            store.settings.codec = codec;
            for trade in &rows[..6] {
                assert!(store.append(trade)?);
            }
            let early = store.open_window()?.unwrap();
            let mut cp = Checkpoint::default();
            cp.verify(&early, false, &|| false)?;
            let first = rows[0].id.number().unwrap();
            assert!(cp.page.read(&early, Some(first - 1), |_| Ok(Some(first)))?);
            store.shutdown()?;
            let later = store.open_window()?.unwrap();
            cp.verify(&later, false, &|| false)?;
            let mut ids = Vec::new();
            assert!(!cp.page.read(&later, Some(first), |line| {
                let id = serde_json::from_slice::<Trade>(line)?.id.number().unwrap();
                if id > first {
                    ids.push(id);
                }
                Ok(None)
            })?);
            assert_eq!(ids, (first + 1..first + 6).collect::<Vec<_>>());
            // A request can finish after a more recent request on the same stream.
            cp.verify(&early, false, &|| false)?;
            assert_eq!(cp.rows, 0);
            drop(store);
            let restored = Store::open(dir.path(), &cfg(), at, IdPolicy::Sequential)?;
            let current = restored.open_window()?.unwrap();
            assert!(!Arc::ptr_eq(&later.generation, &current.generation));
            assert!(
                current
                    .replay_page(Some(first), true, &|| true, |_| panic!("cancelled"))
                    .is_err()
            );
        }
        Ok(())
    }
}
