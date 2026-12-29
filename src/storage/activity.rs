//! Per-writer counters. Only the writer touches these on the ingestion path.
use super::Store;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufWriter, Write},
    time::{Duration, Instant},
};

// Measure only the durability syscall. Directory opens, compression,
// hashing and waiting for a blocking worker are separate work.
pub(super) fn timed_sync(file: &File, op: fn(&File) -> io::Result<()>) -> io::Result<Duration> {
    let start = Instant::now();
    op(file)?;
    let elapsed = start.elapsed();
    crate::metrics::barrier::sync(elapsed);
    Ok(elapsed)
}

// Count bytes submitted to the buffered file without a metadata query per tick.
pub(super) struct Archive {
    out: BufWriter<File>,
    pub bytes: u64,
    digest: Sha256,
    block_crc: Option<crc32fast::Hasher>,
}

impl Archive {
    pub fn new(file: File) -> Self {
        Self::for_window(file, false)
    }

    pub fn for_window(file: File, indexed: bool) -> Self {
        Self {
            block_crc: indexed.then(crc32fast::Hasher::new),
            out: BufWriter::new(file),
            bytes: 0,
            digest: Sha256::new(),
        }
    }

    pub(super) fn submitted_bytes(&self) -> u64 {
        self.bytes - self.out.buffer().len() as u64
    }

    pub fn block_checksum(&mut self) -> u32 {
        let crc = self.block_crc.as_mut().expect("indexed archive");
        std::mem::take(crc).finalize()
    }

    pub fn publish(
        mut self,
        snapshot: &mut super::SnapshotData,
        scratch: &mut Vec<u8>,
    ) -> anyhow::Result<Duration> {
        snapshot.bytes = self.bytes;
        snapshot.sha256 = Some(format!("{:x}", self.digest.finalize()));
        if snapshot.packed {
            super::packed::append(&mut self.out, snapshot, scratch)?;
        }
        crate::metrics::barrier::write(|| self.out.flush())?;
        Ok(timed_sync(self.out.get_ref(), File::sync_all)?)
    }

    pub fn finish(mut self) -> io::Result<(u64, String)> {
        self.flush()?;
        self.out.get_ref().sync_all()?;
        Ok((self.bytes, format!("{:x}", self.digest.finalize())))
    }
}

impl Write for Archive {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let written = crate::metrics::barrier::write(|| self.out.write(data))?;
        self.digest.update(&data[..written]);
        if let Some(crc) = &mut self.block_crc {
            crc.update(&data[..written]);
        }
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        crate::metrics::barrier::write(|| self.out.flush())
    }
}

#[derive(Default)]
pub(super) struct Totals {
    pub input: u64,
    pub journal: u64,
    pub archive: u64,
    pub sealed_raw: u64,
    pub sealed_gzip: u64,
    pub last_flush_ms: Option<f64>,
    pub last_seal_ms: Option<f64>,
    pub peak_seal_ms: Option<f64>,
    pub last_seal_sync_ms: Option<f64>,
    pub peak_seal_sync_ms: Option<f64>,
    pub last_publication_lag_ms: Option<u64>,
    pub peak_publication_lag_ms: Option<u64>,
}

#[derive(Clone, Copy, Default, serde::Serialize)]
pub(crate) struct Activity {
    pub input_bytes: u64,
    pub journal_bytes: u64,
    pub archive_bytes: u64,
    pub compression_ratio: Option<f64>,
    pub last_seal_ms: Option<f64>,
    pub peak_seal_ms: Option<f64>,
    pub last_seal_sync_ms: Option<f64>,
    pub peak_seal_sync_ms: Option<f64>,
    pub last_publication_lag_ms: Option<u64>,
    pub peak_publication_lag_ms: Option<u64>,
    pub last_flush_ms: Option<f64>,
    pub journal_sync_ms: u64,
    pub journal_synced_bytes: u64,
    pub compact_snapshots: bool,
    pub journal_codec: &'static str,
    pub batch_bytes: usize,
    pub adaptive_batching: bool,
    pub journal_format: Option<&'static str>,
    pub peak_queue_depth: usize,
    pub write_bytes_per_second: u64,
}

impl Store {
    pub(crate) fn activity(&self) -> Activity {
        let totals = &self.totals;
        let mut result = Activity {
            journal_sync_ms: self.settings.sync_ms,
            compact_snapshots: self.settings.compact,
            journal_codec: self.settings.codec.name(),
            batch_bytes: self.settings.batch_bytes.max(super::BATCH),
            adaptive_batching: self.settings.batch_bytes == 0,
            input_bytes: totals.input,
            journal_bytes: totals.journal,
            archive_bytes: totals.archive,
            compression_ratio: if totals.sealed_gzip == 0 {
                None
            } else {
                Some(totals.sealed_raw as f64 / totals.sealed_gzip as f64)
            },
            last_seal_ms: totals.last_seal_ms,
            peak_seal_ms: totals.peak_seal_ms,
            last_seal_sync_ms: totals.last_seal_sync_ms,
            peak_seal_sync_ms: totals.peak_seal_sync_ms,
            last_publication_lag_ms: totals.last_publication_lag_ms,
            peak_publication_lag_ms: totals.peak_publication_lag_ms,
            last_flush_ms: totals.last_flush_ms,
            ..Activity::default()
        };
        if let Some(window) = &self.active {
            result.journal_synced_bytes = window.journal.synced;
            result.journal_bytes += window.journal.written;
            result.archive_bytes += window.encoder.get_ref().bytes;
            result.last_flush_ms = window.last_flush_ms.or(result.last_flush_ms);
            result.journal_format = Some(window.journal.format());
            result.batch_bytes = window.batch_bytes;
        }
        result
    }
}
