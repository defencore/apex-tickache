//! Per-writer counters. Only the writer touches these on the ingestion path.
use super::{JOURNAL, Store};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufWriter, Write},
};

// Count bytes submitted to the buffered file without a metadata query per tick.
pub(super) struct Archive {
    out: BufWriter<File>,
    pub bytes: u64,
    digest: Sha256,
}

impl Archive {
    pub fn new(file: File) -> Self {
        Self {
            out: BufWriter::new(file),
            bytes: 0,
            digest: Sha256::new(),
        }
    }

    pub fn publish(
        mut self,
        snapshot: &mut super::Snapshot,
        scratch: &mut Vec<u8>,
    ) -> anyhow::Result<()> {
        snapshot.bytes = self.bytes;
        snapshot.sha256 = Some(format!("{:x}", self.digest.finalize()));
        if snapshot.packed {
            super::packed::append(&mut self.out, snapshot, scratch)?;
        }
        self.out.flush()?;
        self.out.get_ref().sync_all()?;
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<(u64, String)> {
        self.flush()?;
        self.out.get_ref().sync_all()?;
        Ok((self.bytes, format!("{:x}", self.digest.finalize())))
    }
}

impl Write for Archive {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let written = self.out.write(data)?;
        self.digest.update(&data[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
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
    pub last_publication_lag_ms: Option<u64>,
    pub peak_publication_lag_ms: Option<u64>,
}

#[derive(Default, serde::Serialize)]
pub(crate) struct Activity {
    pub input_bytes: u64,
    pub journal_bytes: u64,
    pub archive_bytes: u64,
    pub compression_ratio: Option<f64>,
    pub last_seal_ms: Option<f64>,
    pub peak_seal_ms: Option<f64>,
    pub last_publication_lag_ms: Option<u64>,
    pub peak_publication_lag_ms: Option<u64>,
    pub last_flush_ms: Option<f64>,
    pub journal_sync_ms: u64,
    pub journal_synced_bytes: u64,
    pub compact_snapshots: bool,
    pub journal_codec: &'static str,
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
            journal_codec: if self.settings.zstd { "zstd" } else { "lz4" },
            input_bytes: totals.input,
            journal_bytes: totals.journal,
            archive_bytes: totals.archive,
            compression_ratio: (totals.sealed_gzip > 0)
                .then(|| totals.sealed_raw as f64 / totals.sealed_gzip as f64),
            last_seal_ms: totals.last_seal_ms,
            peak_seal_ms: totals.peak_seal_ms,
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
            result.journal_format = Some(if window.journal.name == JOURNAL {
                result.journal_codec
            } else {
                "legacy"
            });
        }
        result
    }
}
