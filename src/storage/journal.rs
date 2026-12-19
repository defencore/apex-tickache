//! Independently decodable journal blocks. Each header protects its lengths
//! so a damaged length cannot look like a short final write.

use super::{JOURNAL, LEGACY_JOURNAL, MAX_ROW};
use anyhow::{Context, Result, ensure};
use lz4_flex::block::{compress_into, decompress_into, get_maximum_output_size};
use std::{
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    path::Path,
};

// ATJ1 | raw size | stored size | CRC32 of rows | CRC32 of preceding header bytes
// The four integers are little-endian u32. Equal sizes indicate raw data.
const MAGIC: &[u8; 4] = b"ATJ1";
const HEADER: usize = 20;
// An interruption marker can wrap one full-size row.
const MAX_BLOCK: usize = MAX_ROW + 1024;

fn name(dir: &Path) -> Result<&'static str> {
    if dir.join(LEGACY_JOURNAL).try_exists()? {
        ensure!(
            !dir.join(JOURNAL).try_exists()?,
            "conflicting active journals"
        );
        Ok(LEGACY_JOURNAL)
    } else {
        Ok(JOURNAL)
    }
}

pub(super) struct Writer {
    file: File,
    pub name: &'static str,
    pub written: u64,
    pub recovered: u64,
    frame: Vec<u8>,
}

impl Writer {
    pub fn open(dir: &Path) -> Result<Self> {
        let name = name(dir)?;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(name))?;
        Ok(Self {
            file,
            name,
            written: 0,
            recovered: 0,
            frame: Vec::new(),
        })
    }

    pub fn append(&mut self, rows: &[u8]) -> Result<()> {
        ensure!(
            rows.len() <= MAX_BLOCK && rows.ends_with(b"\n"),
            "invalid journal batch"
        );
        let bytes = if self.name == LEGACY_JOURNAL {
            rows
        } else {
            let capacity = HEADER + get_maximum_output_size(rows.len());
            if self.frame.len() < capacity {
                self.frame.resize(capacity, 0);
            }
            let (header, payload) = self.frame.split_at_mut(HEADER);
            let compressed = compress_into(rows, payload).context("compress journal block")?;
            let stored = compressed.min(rows.len());
            if compressed >= rows.len() {
                payload[..stored].copy_from_slice(rows);
            }
            header[..4].copy_from_slice(MAGIC);
            header[4..8].copy_from_slice(&(rows.len() as u32).to_le_bytes());
            header[8..12].copy_from_slice(&(stored as u32).to_le_bytes());
            header[12..16].copy_from_slice(&crc32fast::hash(rows).to_le_bytes());
            let checksum = crc32fast::hash(&header[..16]);
            header[16..].copy_from_slice(&checksum.to_le_bytes());
            &self.frame[..HEADER + stored]
        };
        self.file.write_all(bytes)?;
        self.written += bytes.len() as u64;
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.file.sync_all()?;
        Ok(())
    }
}

fn check_row(line: &[u8]) -> Result<()> {
    ensure!(
        line.len() <= MAX_ROW || line.starts_with(br#"{"resume_after":"#),
        "oversized journal record"
    );
    Ok(())
}

pub(super) fn recover(dir: &Path, mut accept: impl FnMut(&[u8]) -> Result<()>) -> Result<u64> {
    let name = name(dir)?;
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join(name))
    {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let len = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let mut valid = 0;
    let mut payload = Vec::new();
    let mut decoded = Vec::new();
    while valid < len {
        if name == LEGACY_JOURNAL {
            payload.clear();
            let size = reader
                .by_ref()
                .take(MAX_BLOCK as u64 + 1)
                .read_until(b'\n', &mut payload)?;
            ensure!(size <= MAX_BLOCK, "oversized journal record");
            check_row(&payload)?;
            if !payload.ends_with(b"\n") {
                break;
            }
            accept(&payload)?;
            valid += size as u64;
            continue;
        }

        let mut header = [0; HEADER];
        let available = (len - valid).min(HEADER as u64) as usize;
        reader.read_exact(&mut header[..available])?;
        let prefix = available.min(MAGIC.len());
        ensure!(
            header[..prefix] == MAGIC[..prefix],
            "unknown journal format at byte {valid}"
        );
        if available < HEADER {
            break;
        }
        let field = |i: usize| u32::from_le_bytes(header[i..i + 4].try_into().unwrap());
        ensure!(
            field(16) == crc32fast::hash(&header[..16]),
            "invalid journal header at byte {valid}"
        );
        let raw = field(4) as usize;
        let stored = field(8) as usize;
        ensure!(
            stored > 0 && stored <= raw && raw <= MAX_BLOCK,
            "invalid journal block lengths at byte {valid}"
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
            ensure!(
                decompress_into(&payload[..stored], &mut decoded[..raw])? == raw,
                "invalid decoded size at byte {valid}"
            );
            &decoded[..raw]
        };
        ensure!(
            crc32fast::hash(rows) == field(12) && rows.ends_with(b"\n"),
            "invalid journal block at byte {valid}"
        );
        for line in rows.split_inclusive(|b| *b == b'\n') {
            check_row(line)?;
            accept(line)?;
        }
        valid += size;
    }
    if valid < len {
        // All validation and callback errors return before this point.
        reader.get_ref().set_len(valid)?;
    }
    Ok(valid)
}
