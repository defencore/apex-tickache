//! ATJ3 uses the unfinished public gzip member as the journal payload.
//! Every sync-flushed DEFLATE range ends at a byte boundary. The small
//! index checks lengths as well as compressed and decoded bytes.
use super::{Corrupt, JOURNAL, MAX_BLOCK, Writer, check_row};
use crate::{
    model::TradeKey,
    storage::{ARCHIVE, MAX_BATCH, MAX_ROW, activity::Archive, packed},
};
use anyhow::{Context, Result, ensure};
use flate2::{Decompress, FlushDecompress, write::GzEncoder};
use std::{
    fs::{self, File},
    io::{BufReader, Read, Write},
    path::Path,
};

pub(super) const MAGIC: &[u8; 4] = b"ATJ3";
const HEADER: usize = 32;
const INDEX_LIMIT: usize = 8 * 1024;
const MAX_KEY: usize = 1024;
const MAX_COMPRESSED: usize = MAX_BLOCK * 2;
const REBUILD: &str = ".restoring.atj";

impl Writer {
    // One append may first flush the previous batch, then write a large
    // row or a resume marker in a separate frame. The shared writer must
    // hand off before either checkpoint can force a synchronous commit.
    pub fn index_barrier_due(&self, resume: bool) -> bool {
        self.indexed()
            && self.frame.len() + 2 * HEADER + if resume { MAX_KEY } else { 0 } >= INDEX_LIMIT
    }

    pub fn index_archive(&mut self, archive: &File) -> Result<()> {
        ensure!(self.file.metadata()?.len() == 0, "Expected an empty index");
        self.archive = Some(archive.try_clone()?);
        Ok(())
    }

    pub fn checkpoint(
        &mut self,
        gzip: &mut GzEncoder<Archive>,
        rows: &[u8],
        resume: Option<&TradeKey>,
    ) -> Result<()> {
        ensure!(
            rows.len() <= MAX_ROW && rows.ends_with(b"\n"),
            "Invalid gzip batch"
        );
        let before = gzip.get_ref().bytes;
        crate::metrics::barrier::encode(|| {
            gzip.write_all(rows)?;
            gzip.flush()
        })?;
        let size = gzip.get_ref().bytes - before;
        ensure!(
            (1..=MAX_COMPRESSED as u64).contains(&size),
            "Invalid gzip range"
        );
        // Lengths and CRC32 values are little-endian. A resume key belongs
        // to the first trade after a disconnect and never enters the gzip.
        let start = self.frame.len();
        self.frame.extend_from_slice(MAGIC);
        self.frame
            .extend_from_slice(&(rows.len() as u32).to_le_bytes());
        self.frame.extend_from_slice(&(size as u32).to_le_bytes());
        self.frame
            .extend_from_slice(&crc32fast::hash(rows).to_le_bytes());
        self.frame
            .extend_from_slice(&gzip.get_mut().block_checksum().to_le_bytes());
        self.frame.resize(start + HEADER, 0);
        if let Some(key) = resume {
            serde_json::to_writer(&mut self.frame, key)?;
        }
        let frame = &mut self.frame[start..];
        let key_len = frame.len() - HEADER;
        ensure!(key_len <= MAX_KEY, "Oversized trade key");
        frame[20..24].copy_from_slice(&(key_len as u32).to_le_bytes());
        let key_crc = crc32fast::hash(&frame[HEADER..]);
        frame[24..28].copy_from_slice(&key_crc.to_le_bytes());
        let header_crc = crc32fast::hash(&frame[..28]);
        frame[28..32].copy_from_slice(&header_crc.to_le_bytes());
        // Never expose a pointer to gzip bytes that the filesystem could
        // lose on power failure. Bound memory even with periodic sync off.
        if self.frame.len() >= INDEX_LIMIT {
            self.sync()?;
        }
        Ok(())
    }
}

// Rebuild the standalone journal and the writer state from the same decoded
// bytes. The original index and gzip remain authoritative until commit.
pub(super) fn restore(
    dir: &Path,
    index: BufReader<File>,
    accept: &mut impl FnMut(&[u8]) -> Result<bool>,
) -> Result<u64> {
    let temp = dir.join(REBUILD);
    if temp.try_exists()? {
        fs::remove_file(&temp)?;
    }
    let result = (|| {
        let create = || Writer::from_file(File::create_new(&temp)?, dir, JOURNAL, true);
        let mut writer = None;
        let mut retain = true;
        let len = index.get_ref().metadata()?.len();
        let mut pending = Vec::with_capacity(MAX_BATCH);
        decode(
            &mut Decompress::new(false),
            index,
            len,
            payload(dir)?,
            |batch| {
                for line in batch.split_inclusive(|&b| b == b'\n') {
                    check_row(line)?;
                    retain = accept(line)?;
                }
                // Expired windows still pass every range, row and checksum
                // check. They need neither a new journal nor a scratch archive.
                if !retain {
                    return Ok(true);
                }
                let writer = match writer.as_mut() {
                    Some(w) => w,
                    None => writer.insert(create()?),
                };
                // Small checkpoints share a Zstd block. Never split a row or
                // copy a large book checkpoint into a second batch buffer.
                if !pending.is_empty() && pending.len() + batch.len() > MAX_BATCH {
                    writer.append(&pending)?;
                    pending.clear();
                }
                if batch.len() >= MAX_BATCH {
                    writer.append(batch)?;
                } else {
                    pending.extend_from_slice(batch);
                }
                Ok(true)
            },
        )?;
        if !retain {
            return Ok(0);
        }
        let mut writer = match writer {
            Some(w) => w,
            None => {
                // A short first checkpoint is not a committed prefix.
                super::check_empty_window(dir)?;
                create()?
            }
        };
        if !pending.is_empty() {
            writer.append(&pending)?;
        }
        writer.sync()?;
        fs::rename(&temp, dir.join(JOURNAL))?;
        File::open(dir)?.sync_all()?;
        Ok(writer.written)
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result
}

fn payload(dir: &Path) -> Result<BufReader<File>> {
    // A mutable compact window can be renamed just before publication.
    let mut found = None;
    for name in [packed::FILE, ARCHIVE] {
        let path = dir.join(name);
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                ensure!(
                    meta.is_file() && found.is_none(),
                    Corrupt("Ambiguous gzip payload")
                );
                found = Some(BufReader::new(File::open(path)?));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
    }
    found.context(Corrupt("Missing gzip payload"))
}

// Sync-flushed ranges have explicit boundaries but share a DEFLATE
// dictionary. A resumed scan must keep the inflater as well as its offsets.
pub(super) fn decode(
    deflate: &mut Decompress,
    mut index: impl Read,
    mut remaining: u64,
    mut archive: impl Read,
    mut accept_batch: impl FnMut(&[u8]) -> Result<bool>,
) -> Result<u64> {
    let mut compressed = Vec::new();
    let mut decoded = Vec::new();
    let mut key = Vec::new();
    let mut wrapped = Vec::new();
    let mut header = [0; HEADER];
    while remaining >= HEADER as u64 {
        index.read_exact(&mut header)?;
        remaining -= HEADER as u64;
        let field = |i: usize| u32::from_le_bytes(header[i..i + 4].try_into().unwrap());
        ensure!(
            &header[..4] == MAGIC && field(28) == crc32fast::hash(&header[..28]),
            Corrupt("Invalid gzip index header")
        );
        let raw = field(4) as usize;
        let stored = field(8) as usize;
        let extra = field(20) as usize;
        ensure!(
            (1..=MAX_ROW).contains(&raw)
                && (1..=MAX_COMPRESSED).contains(&stored)
                && extra <= MAX_KEY,
            Corrupt("Invalid gzip index lengths")
        );
        if remaining < extra as u64 {
            remaining += HEADER as u64;
            break;
        }
        remaining -= extra as u64;
        key.resize(extra, 0);
        index.read_exact(&mut key)?;
        ensure!(
            crc32fast::hash(&key) == field(24),
            Corrupt("Invalid resume key")
        );
        compressed.resize(stored, 0);
        if let Err(e) = archive.read_exact(&mut compressed) {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                return Err(Corrupt("Truncated indexed gzip payload").into());
            }
            return Err(e.into());
        }
        ensure!(
            crc32fast::hash(&compressed) == field(16),
            Corrupt("Invalid indexed gzip bytes")
        );
        let before = (deflate.total_in(), deflate.total_out());
        let input = if before.0 == 0 {
            // GzEncoder::new emits a ten-byte header without optional fields.
            ensure!(
                compressed.len() > 10 && compressed.starts_with(&[31, 139, 8, 0]),
                Corrupt("Invalid gzip header")
            );
            &compressed[10..]
        } else {
            &compressed[..]
        };
        decoded.resize(raw + 1, 0);
        let status = deflate
            .decompress(input, &mut decoded, FlushDecompress::Sync)
            .context(Corrupt("Invalid DEFLATE checkpoint"))?;
        let rows = &decoded[..raw];
        ensure!(
            status == flate2::Status::Ok
                && deflate.total_in() - before.0 == input.len() as u64
                && deflate.total_out() - before.1 == raw as u64
                && crc32fast::hash(rows) == field(12)
                && rows.ends_with(b"\n"),
            Corrupt("Invalid decoded gzip checkpoint")
        );
        let batch = if key.is_empty() {
            rows
        } else {
            let _: TradeKey =
                serde_json::from_slice(&key).context(Corrupt("Invalid resume key"))?;
            ensure!(
                !rows[..raw - 1].contains(&b'\n'),
                Corrupt("Invalid resumed trade")
            );
            wrapped.clear();
            wrapped.extend_from_slice(br#"{"resume_after":"#);
            wrapped.extend_from_slice(&key);
            wrapped.extend_from_slice(br#","trade":"#);
            wrapped.extend_from_slice(&rows[..raw - 1]);
            wrapped.extend_from_slice(b"}\n");
            ensure!(
                wrapped.len() <= MAX_BLOCK,
                Corrupt("Oversized resumed trade")
            );
            wrapped.as_slice()
        };
        if !accept_batch(batch)? {
            break;
        }
    }
    // A short final index entry or gzip data without a corresponding entry
    // belongs to a batch whose append never completed.
    Ok(remaining)
}
