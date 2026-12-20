//! Fixed read-only cut of the active window. Opening fresh handles gives the
//! reader independent offsets and pins the files across sealing and eviction.
use super::{Corrupt, index, read_blocks};
use crate::storage::{CURRENT, Store};
use anyhow::{Context, Result, ensure};
use std::{
    fs::File,
    io::{BufReader, Read, Take},
    path::Path,
};

pub(crate) struct OpenTrades {
    pub(crate) start_ms: u64,
    pub(crate) rows: u64,
    pub(crate) last_id: Option<u64>,
    name: &'static str,
    journal: Take<File>,
    indexed: Option<(Take<File>, Vec<u8>)>,
    pending: Vec<u8>,
}

fn prefix(path: &Path, writer: &File, len: u64) -> Result<Take<File>> {
    let file = File::open(path)?;
    let meta = file.metadata()?;
    ensure!(meta.is_file() && meta.len() == len, "Open window changed");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let active = writer.metadata()?;
        ensure!(
            (meta.dev(), meta.ino()) == (active.dev(), active.ino()),
            "Open window replaced"
        );
    }
    Ok(file.take(len))
}

impl Store {
    // Called in FIFO order on the writer. Copy only the unflushed batch and
    // any uncommitted gzip index entries. Neither file needs a sync barrier.
    pub(crate) fn open_trades(&self) -> Result<Option<OpenTrades>> {
        ensure!(self.feed.is_trade(), "Expected a trade feed");
        let Some(window) = &self.active else {
            return Ok(None);
        };
        let dir = self.dir.join(CURRENT);
        let writer = &window.journal;
        let journal = prefix(
            &dir.join(writer.name),
            &writer.file,
            writer.recovered + writer.written,
        )?;
        let indexed = if let Some(archive) = &writer.archive {
            let data = prefix(
                &dir.join(window.archive_name),
                archive,
                window.encoder.get_ref().bytes,
            )?;
            Some((data, writer.frame.clone()))
        } else {
            None
        };
        Ok(Some(OpenTrades {
            start_ms: window.stats.start_ms,
            rows: window.stats.rows,
            last_id: window.stats.last_id.number(),
            name: writer.name,
            journal,
            indexed,
            pending: window.pending.clone(),
        }))
    }
}

impl OpenTrades {
    /// Blocking. Each callback receives one public JSON record without LF.
    pub(crate) fn replay(self, mut accept: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let mut count = 0;
        let mut row = |line: &[u8]| -> Result<()> {
            ensure!(count < self.rows, Corrupt("Unexpected open trade"));
            let line = line
                .strip_suffix(b"\n")
                .context(Corrupt("Truncated open trade"))?;
            if line.starts_with(br#"{"resume_after":"#) {
                #[derive(serde::Deserialize)]
                struct Resume<'a> {
                    #[serde(borrow)]
                    trade: &'a serde_json::value::RawValue,
                }
                let marker: Resume<'_> = serde_json::from_slice(line)?;
                accept(marker.trade.get().as_bytes())?;
            } else {
                accept(line)?;
            }
            count += 1;
            Ok(())
        };
        let len = self.journal.limit();
        if let Some((archive, tail)) = self.indexed {
            let remaining = index::decode(
                BufReader::new(self.journal.chain(tail.as_slice())),
                len + tail.len() as u64,
                BufReader::new(archive),
                |batch| {
                    batch
                        .split_inclusive(|&b| b == b'\n')
                        .try_for_each(&mut row)
                },
            )?;
            ensure!(remaining == 0, Corrupt("Truncated open index"));
        } else {
            let valid = read_blocks(BufReader::new(self.journal), self.name, len, &mut row)?;
            ensure!(valid == len, Corrupt("Truncated open journal"));
        }
        self.pending
            .split_inclusive(|&b| b == b'\n')
            .try_for_each(row)?;
        ensure!(count == self.rows, Corrupt("Missing open trades"));
        Ok(())
    }
}
