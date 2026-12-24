//! Independently decodable journal blocks. Each header protects its lengths
//! so a damaged length cannot look like a short final write.

mod index;
mod open;

pub(crate) use open::OpenWindow;

use super::{JOURNAL, LEGACY_JOURNAL, MAX_ROW, activity::timed_sync};
use anyhow::{Context, Result, ensure};
use lz4_flex::block::{compress_into, decompress_into, get_maximum_output_size};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

// ATJ1 | raw size | stored size | CRC32 of rows | CRC32 of preceding header bytes
// The four integers are little-endian u32. Equal sizes indicate raw data.
const MAGIC: &[u8; 4] = b"ATJ1";
// The codec is per block so a restart can change it without rewriting
// an open journal. ATJ1 is LZ4, ATJ2 is a bounded Zstandard frame.
const ZSTD: &[u8; 4] = b"ATJ2";
const HEADER: usize = 20;
// An interruption marker can wrap one full-size row.
const MAX_BLOCK: usize = MAX_ROW + 1024;

/// Only a proven content error can move a journal out of service. Filesystem
/// and replay writer failures must leave the authoritative journal in place.
#[derive(Debug)]
pub(super) struct Corrupt(pub &'static str);

impl std::fmt::Display for Corrupt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Corrupt {}

fn name(dir: &Path) -> Result<&'static str> {
    let exists = |file| -> Result<bool> {
        match fs::symlink_metadata(dir.join(file)) {
            Ok(meta) => {
                ensure!(meta.is_file(), "Invalid active journal path");
                Ok(true)
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    };
    let binary = exists(JOURNAL)?;
    if exists(LEGACY_JOURNAL)? {
        ensure!(!binary, "conflicting active journals");
        Ok(LEGACY_JOURNAL)
    } else {
        Ok(JOURNAL)
    }
}

pub(super) struct Writer {
    file: File,
    generation: std::sync::Arc<()>,
    archive: Option<File>,
    pub name: &'static str,
    pub written: u64,
    pub recovered: u64,
    frame: Vec<u8>,
    compressor: Option<zstd::bulk::Compressor<'static>>,
    unsynced_dir: Option<PathBuf>,
    pub(super) synced: u64,
    last_sync: Instant,
    pub(super) sync_time: Duration,
}

impl Writer {
    pub fn open(dir: &Path, zstd: bool) -> Result<Self> {
        let name = name(dir)?;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(name))?;
        Self::from_file(file, dir, name, zstd)
    }

    pub fn resume(&mut self, dir: &Path, valid: u64) -> Result<()> {
        // The first replayed row opens a window while the old ATJ3 index
        // still owns the journal path. Append only to the committed file.
        let file = OpenOptions::new().append(true).open(dir.join(self.name))?;
        ensure!(
            file.metadata()?.len() == valid,
            "Recovered journal size changed"
        );
        self.file = file;
        self.recovered = valid;
        Ok(())
    }

    fn from_file(file: File, dir: &Path, name: &'static str, zstd: bool) -> Result<Self> {
        Ok(Self {
            file,
            generation: Default::default(),
            archive: None,
            name,
            written: 0,
            recovered: 0,
            frame: Vec::new(),
            compressor: if name == JOURNAL && zstd {
                Some(zstd::bulk::Compressor::new(1)?)
            } else {
                None
            },
            unsynced_dir: Some(dir.to_owned()),
            synced: 0,
            last_sync: Instant::now(),
            sync_time: Duration::ZERO,
        })
    }

    pub fn indexed(&self) -> bool {
        self.archive.is_some()
    }

    pub fn pending_index(&self) -> usize {
        if self.indexed() { self.frame.len() } else { 0 }
    }

    pub fn format(&self) -> &'static str {
        if self.indexed() {
            "gzip"
        } else if self.name == LEGACY_JOURNAL {
            "legacy"
        } else if self.compressor.is_some() {
            "zstd"
        } else {
            "lz4"
        }
    }

    pub fn append(&mut self, rows: &[u8]) -> Result<()> {
        debug_assert!(!self.indexed());
        ensure!(
            rows.len() <= MAX_BLOCK && rows.ends_with(b"\n"),
            "invalid journal batch"
        );
        let bytes = if self.name == LEGACY_JOURNAL {
            rows
        } else {
            let capacity = HEADER
                + if self.compressor.is_some() {
                    zstd::zstd_safe::compress_bound(rows.len())
                } else {
                    get_maximum_output_size(rows.len())
                };
            if self.frame.len() < capacity {
                self.frame.resize(capacity, 0);
            }
            let (header, payload) = self.frame.split_at_mut(HEADER);
            let (magic, compressed) = if let Some(codec) = &mut self.compressor {
                (
                    ZSTD,
                    crate::metrics::barrier::encode(|| codec.compress_to_buffer(rows, payload))?,
                )
            } else {
                (
                    MAGIC,
                    crate::metrics::barrier::encode(|| compress_into(rows, payload))
                        .context("compress journal block")?,
                )
            };
            let stored = compressed.min(rows.len());
            if compressed >= rows.len() {
                payload[..stored].copy_from_slice(rows);
            }
            header[..4].copy_from_slice(magic);
            header[4..8].copy_from_slice(&(rows.len() as u32).to_le_bytes());
            header[8..12].copy_from_slice(&(stored as u32).to_le_bytes());
            header[12..16].copy_from_slice(&crc32fast::hash(rows).to_le_bytes());
            let checksum = crc32fast::hash(&header[..16]);
            header[16..].copy_from_slice(&checksum.to_le_bytes());
            &self.frame[..HEADER + stored]
        };
        crate::metrics::barrier::write(|| self.file.write_all(bytes))?;
        self.written += bytes.len() as u64;
        Ok(())
    }

    #[cfg(test)]
    fn sync_due(&self, interval_ms: u64, stream: &str) -> bool {
        self.periodic_deadline(interval_ms, stream, Instant::now())
            .is_some()
    }

    // Plan from a monotonic deadline, before the blocking queue and fsync.
    // A small allowance keeps a slightly early 1 s tick from losing a full
    // second. Re-anchor after a prolonged stall instead of catching up.
    pub(super) fn periodic_deadline(
        &self,
        interval_ms: u64,
        stream: &str,
        now: Instant,
    ) -> Option<Instant> {
        if interval_ms == 0 {
            return None;
        }
        let initial = self.unsynced_dir.is_some();
        let delay = if initial && interval_ms >= 2000 {
            u64::from(crc32fast::hash(stream.as_bytes())) % (interval_ms / 1000) * 1000
        } else {
            interval_ms
        };
        let deadline = self.last_sync + Duration::from_millis(delay);
        (now + Duration::from_millis(25) >= deadline).then(|| {
            if initial || now.saturating_duration_since(deadline) >= Duration::from_millis(1000) {
                now
            } else {
                deadline
            }
        })
    }

    pub(super) fn anchor_periodic_sync(&mut self, scheduled: Instant) {
        self.last_sync = scheduled;
    }

    pub fn sync(&mut self) -> Result<()> {
        self.sync_inner(false)
    }

    // Only the final seal uses this path, after Archive::publish has
    // persisted the complete gzip file (including its trailer and index).
    pub(super) fn sync_after_archive(&mut self) -> Result<()> {
        debug_assert!(self.indexed());
        self.sync_inner(true)
    }

    // Reopened journals need the first directory sync even when replay
    // restored every row and the writer has not appended anything yet.
    pub(super) fn clean(&self) -> bool {
        self.written == self.synced && self.unsynced_dir.is_none() && self.pending_index() == 0
    }

    fn sync_inner(&mut self, archive_synced: bool) -> Result<()> {
        if self.clean() {
            return Ok(());
        }
        if let Some(archive) = &self.archive {
            // Sync data and names before writing *any* reference to them.
            // A crash may leave a newer unreferenced gzip suffix.
            if !archive_synced {
                self.sync_time += timed_sync(archive, sync_file)?;
            }
            self.sync_names()?;
            while !self.frame.is_empty() {
                match crate::metrics::barrier::write(|| self.file.write(&self.frame)) {
                    Ok(0) => return Err(std::io::Error::from(ErrorKind::WriteZero).into()),
                    Ok(n) => {
                        self.written += n as u64;
                        self.frame.drain(..n);
                    }
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
        }
        self.sync_time += timed_sync(&self.file, sync_file)?;
        self.sync_names()?;
        self.synced = self.written;
        self.last_sync = Instant::now();
        Ok(())
    }

    fn sync_names(&mut self) -> Result<()> {
        if let Some(dir) = &self.unsynced_dir {
            #[cfg(unix)]
            {
                self.sync_time += timed_sync(&File::open(dir)?, File::sync_all)?;
                let parent = dir.parent().context("Missing stream folder")?;
                self.sync_time += timed_sync(&File::open(parent)?, File::sync_all)?;
            }
            self.unsynced_dir = None;
        }
        Ok(())
    }
}

// Linux fdatasync persists appended data and lengths without requiring
// unrelated inode timestamps to reach disk. Names still use directory fsync.
fn sync_file(file: &File) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        file.sync_data()
    }
    #[cfg(not(target_os = "linux"))]
    {
        file.sync_all()
    }
}

fn check_row(line: &[u8]) -> Result<()> {
    ensure!(
        line.len() <= MAX_ROW || line.starts_with(br#"{"resume_after":"#),
        Corrupt("oversized journal record")
    );
    Ok(())
}

// A crash can leave an empty directory, a zero-length journal or just
// part of its first checkpoint. Gzip bytes without any trusted checkpoint
// cannot seed recovery. Preserve them in quarantine before another append
// can discard the payload or an empty stream can be forgotten.
fn check_empty_window(dir: &Path) -> Result<()> {
    for file in [
        super::ARCHIVE,
        super::packed::FILE,
        super::META,
        super::REPLAY_ARCHIVE,
    ] {
        match fs::symlink_metadata(dir.join(file)) {
            Ok(meta) => ensure!(
                meta.is_file() && meta.len() == 0,
                Corrupt("active payload without a committed journal record")
            ),
            Err(e) if e.kind() == ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

// The caller validates every row, including expired intervals. A false
// return suppresses writes for the entire window, never the remaining checks.
pub(super) fn recover(dir: &Path, mut accept: impl FnMut(&[u8]) -> Result<bool>) -> Result<u64> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => ensure!(meta.is_dir(), "Invalid active directory"),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    }
    let name = name(dir)?;
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join(name))
    {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => {
            check_empty_window(dir)?;
            return Ok(0);
        }
        Err(e) => return Err(e.into()),
    };
    let mut reader = BufReader::new(file);
    if name == JOURNAL && reader.fill_buf()?.starts_with(index::MAGIC) {
        return index::restore(dir, reader, &mut accept);
    }
    let len = reader.get_ref().metadata()?.len();
    let mut retain = true;
    let valid = read_blocks(&mut reader, name, len, |batch| {
        for line in batch.split_inclusive(|b| *b == b'\n') {
            retain = accept(line)?;
        }
        Ok(true)
    })?;
    if valid == 0 {
        check_empty_window(dir)?;
    }
    if retain && valid < len {
        // All validation and callback errors return before this point.
        reader.get_ref().set_len(valid)?;
    }
    Ok(valid)
}

// Stop only after a complete, validated block. The returned offset is a
// valid continuation point even when the callback ends the scan early.
fn read_blocks(
    mut reader: impl BufRead,
    name: &str,
    len: u64,
    mut accept: impl FnMut(&[u8]) -> Result<bool>,
) -> Result<u64> {
    let mut valid = 0;
    let mut payload = Vec::new();
    let mut decoded = Vec::new();
    let mut decoder = None;
    while valid < len {
        if name == LEGACY_JOURNAL {
            payload.clear();
            let size = reader
                .by_ref()
                .take(MAX_BLOCK as u64 + 1)
                .read_until(b'\n', &mut payload)?;
            ensure!(size <= MAX_BLOCK, Corrupt("oversized journal record"));
            check_row(&payload)?;
            if !payload.ends_with(b"\n") {
                break;
            }
            valid += size as u64;
            if !accept(&payload)? {
                break;
            }
            continue;
        }

        let mut header = [0; HEADER];
        let available = (len - valid).min(HEADER as u64) as usize;
        reader.read_exact(&mut header[..available])?;
        let prefix = available.min(MAGIC.len());
        ensure!(
            header[..prefix] == MAGIC[..prefix]
                || header[..prefix] == ZSTD[..prefix]
                || (available < 4 && header[..prefix] == index::MAGIC[..prefix]),
            Corrupt("unknown journal format")
        );
        if available < HEADER {
            break;
        }
        let field = |i: usize| u32::from_le_bytes(header[i..i + 4].try_into().unwrap());
        ensure!(
            field(16) == crc32fast::hash(&header[..16]),
            Corrupt("invalid journal header")
        );
        let raw = field(4) as usize;
        let stored = field(8) as usize;
        ensure!(
            stored > 0 && stored <= raw && raw <= MAX_BLOCK,
            Corrupt("invalid journal block lengths")
        );
        let size = (HEADER + stored) as u64;
        if size > len - valid {
            break;
        }
        if payload.len() < stored {
            payload.resize(stored, 0);
        }
        reader.read_exact(&mut payload[..stored])?;
        let rows = if raw == stored {
            &payload[..stored]
        } else {
            if decoded.len() < raw {
                decoded.resize(raw, 0);
            }
            let count = if &header[..4] == ZSTD {
                if decoder.is_none() {
                    decoder = Some(zstd::bulk::Decompressor::new()?);
                }
                decoder
                    .as_mut()
                    .unwrap()
                    .decompress_to_buffer(&payload[..stored], &mut decoded[..raw])
                    .context(Corrupt("invalid Zstandard journal block"))?
            } else {
                decompress_into(&payload[..stored], &mut decoded[..raw])
                    .context(Corrupt("invalid LZ4 journal block"))?
            };
            ensure!(count == raw, Corrupt("invalid journal decoded size"));
            &decoded[..raw]
        };
        ensure!(
            crc32fast::hash(rows) == field(12) && rows.ends_with(b"\n"),
            Corrupt("invalid journal block checksum or boundary")
        );
        for line in rows.split_inclusive(|b| *b == b'\n') {
            check_row(line)?;
        }
        valid += size;
        if !accept(rows)? {
            break;
        }
    }
    Ok(valid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::recorded_trades;
    use std::fs;

    #[test]
    fn sync_cadence_ignores_dispatch_and_disk_latency() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut writer = Writer::open(dir.path(), true)?;
        let mut line = serde_json::to_vec(&recorded_trades()[0])?;
        line.push(b'\n');
        writer.append(&line)?;
        writer.sync()?;
        let start = writer.last_sync;
        let deadline = |ms| start + Duration::from_millis(ms);
        let anchor = writer
            .periodic_deadline(5000, "SOLUSDT", deadline(5080))
            .unwrap();
        assert_eq!(anchor, deadline(5000));
        writer.anchor_periodic_sync(anchor);
        assert!(
            writer
                .periodic_deadline(5000, "SOLUSDT", deadline(9000))
                .is_none()
        );
        assert_eq!(
            writer.periodic_deadline(5000, "SOLUSDT", deadline(9999)),
            Some(deadline(10000))
        );
        assert_eq!(
            writer.periodic_deadline(5000, "SOLUSDT", deadline(22000)),
            Some(deadline(22000))
        );
        Ok(())
    }

    #[test]
    fn only_the_initial_periodic_sync_is_staggered() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut writer = Writer::open(dir.path(), true)?;
        let mut line = vec![];
        let stream = "binance-futures-SOLUSDT-trades";
        // This stream maps to slot zero in the five-second period.
        for row in &recorded_trades()[..2] {
            line.clear();
            serde_json::to_writer(&mut line, row)?;
            line.push(b'\n');
            writer.append(&line)?;
            if writer.sync_due(5000, stream) {
                writer.sync()?;
            }
            assert!(writer.unsynced_dir.is_none());
        }
        assert!(writer.synced > 0 && writer.synced < writer.written);
        writer.last_sync -= Duration::from_secs(5);
        if writer.sync_due(5000, stream) {
            writer.sync()?;
        }
        assert_eq!(writer.synced, writer.written);
        let barrier = writer.last_sync;
        writer.sync()?;
        assert_eq!(writer.last_sync, barrier);
        // A reopened journal has a fresh file descriptor and must sync its
        // names and any recovered bytes on the first explicit barrier.
        drop(writer);
        let mut reopened = Writer::open(dir.path(), true)?;
        assert!(reopened.unsynced_dir.is_some());
        assert!(!reopened.clean());
        reopened.sync()?;
        assert!(reopened.unsynced_dir.is_none());
        assert!(reopened.clean());
        Ok(())
    }

    #[test]
    fn mixed_codecs_recover_without_rewriting_earlier_blocks() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(JOURNAL);
        let rows = recorded_trades();
        let mut expected = Vec::new();
        for (index, group) in rows.chunks(16).enumerate() {
            let zstd = index % 2 == 0;
            let mut writer = Writer::open(dir.path(), zstd)?;
            let start = expected.len();
            for row in group {
                serde_json::to_writer(&mut expected, row)?;
                expected.push(b'\n');
            }
            let offset = fs::metadata(&path)?.len() as usize;
            writer.append(&expected[start..])?;
            writer.last_sync -= Duration::from_secs(1);
            assert!(!writer.sync_due(0, "binance-futures-SOLUSDT-trades"));
            assert_eq!(writer.synced, 0);
            assert!(writer.sync_due(1000, "binance-futures-SOLUSDT-trades"));
            writer.sync()?;
            assert_eq!(writer.synced, writer.written);
            assert!(writer.synced > 0);
            let data = fs::read(&path)?;
            assert_eq!(&data[offset..offset + 4], if zstd { ZSTD } else { MAGIC });
            let mut decoded = vec![];
            assert_eq!(
                recover(dir.path(), |line| {
                    decoded.extend_from_slice(line);
                    Ok(true)
                })?,
                data.len() as u64
            );
            assert_eq!(decoded, expected);
        }
        // A torn final header can be discarded. A damaged complete block cannot.
        let len = fs::metadata(&path)?.len();
        let mut file = OpenOptions::new().append(true).open(&path)?;
        file.write_all(&ZSTD[..3])?;
        assert_eq!(recover(dir.path(), |_| Ok(true))?, len);
        assert_eq!(fs::metadata(&path)?.len(), len);
        let mut bytes = fs::read(&path)?;
        bytes[HEADER] ^= 1;
        fs::write(&path, &bytes)?;
        assert!(recover(dir.path(), |_| Ok(true)).is_err());
        assert_eq!(fs::read(path)?, bytes);
        Ok(())
    }
}
