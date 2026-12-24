//! Fixed read-only cut of the active window. Opening fresh handles gives the
//! reader independent offsets and pins the files across sealing and eviction.
mod page;

use super::{Corrupt, index, read_blocks};
use crate::{
    model::Feed,
    storage::{CURRENT, Store},
};
use anyhow::{Context, Result, ensure};
use std::{
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom, Take},
    path::Path,
    sync::Arc,
};

pub(crate) struct OpenWindow {
    pub(crate) start_ms: u64,
    pub(crate) rows: u64,
    pub(crate) last_id: Option<u64>,
    name: &'static str,
    generation: Arc<()>,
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
    pub(crate) fn open_window(&self) -> Result<Option<OpenWindow>> {
        ensure!(
            OpenWindow::supports(self.feed),
            "Unsupported open window feed"
        );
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
        Ok(Some(OpenWindow {
            start_ms: window.stats.start_ms,
            rows: window.stats.rows,
            last_id: window.stats.last_id.number(),
            name: writer.name,
            generation: writer.generation.clone(),
            journal,
            indexed,
            pending: window.pending.clone(),
        }))
    }
}

impl OpenWindow {
    pub(crate) fn supports(feed: Feed) -> bool {
        feed.is_trade() || feed == Feed::Kline
    }

    /// Blocking. Each callback receives one public JSON record without LF.
    pub(crate) fn replay(self, mut accept: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let mut count = 0;
        let mut read = |batch: &[u8]| {
            for line in batch.split_inclusive(|&b| b == b'\n') {
                ensure!(count < self.rows, Corrupt("Unexpected open record"));
                accept(public_line(line)?)?;
                count += 1;
            }
            Ok(true)
        };
        Cursor::default().scan(&self, &mut read)?;
        read(&self.pending)?;
        ensure!(count == self.rows, Corrupt("Missing open records"));
        Ok(())
    }

    fn tail(&self) -> &[u8] {
        self.indexed.as_ref().map_or(&[], |(_, tail)| tail)
    }
}

fn public_line(line: &[u8]) -> Result<&[u8]> {
    let line = line
        .strip_suffix(b"\n")
        .context(Corrupt("Truncated open record"))?;
    if line.starts_with(br#"{"resume_after":"#) {
        #[derive(serde::Deserialize)]
        struct Resume<'a> {
            #[serde(borrow)]
            trade: &'a serde_json::value::RawValue,
        }
        let marker: Resume<'_> = serde_json::from_slice(line)?;
        Ok(marker.trade.get().as_bytes())
    } else {
        Ok(line)
    }
}

// Each cut has private file descriptions. Reposition only those, never a
// writer handle, and keep the original length limit across multiple passes.
fn suffix<'a>(file: &'a Take<File>, tail: &'a [u8], offset: u64) -> Result<impl Read + 'a> {
    let disk = file.limit().min(offset);
    let mut handle = file.get_ref();
    handle.seek(SeekFrom::Start(disk))?;
    let memory = tail
        .get((offset - disk) as usize..)
        .context(Corrupt("Invalid journal offset"))?;
    Ok(handle.take(file.limit() - disk).chain(memory))
}

#[derive(Default)]
struct Cursor {
    offset: u64,
    inflater: Option<flate2::Decompress>,
}

impl Cursor {
    fn archive_position(&self) -> u64 {
        // ATJ3 stores one gzip header, followed by a continuous stream.
        self.inflater.as_ref().map_or(0, |d| 10 + d.total_in())
    }

    /// A callback can stop only at a complete block boundary.
    fn scan(
        &mut self,
        cut: &OpenWindow,
        mut visit: impl FnMut(&[u8]) -> Result<bool>,
    ) -> Result<()> {
        let len = cut.journal.limit() + cut.tail().len() as u64;
        if self.offset == len {
            return Ok(());
        }
        let reader = BufReader::new(suffix(&cut.journal, cut.tail(), self.offset)?);
        let mut stopped = false;
        let mut batch = |bytes: &[u8]| {
            stopped = !visit(bytes)?;
            Ok(!stopped)
        };
        if let Some((archive, _)) = &cut.indexed {
            let payload = self.archive_position();
            let decoder = self
                .inflater
                .get_or_insert_with(|| flate2::Decompress::new(false));
            let remaining = index::decode(
                decoder,
                reader,
                len - self.offset,
                BufReader::new(suffix(archive, &[], payload)?),
                &mut batch,
            )?;
            self.offset = len - remaining;
        } else {
            self.offset += read_blocks(reader, cut.name, len - self.offset, &mut batch)?;
        }
        ensure!(
            stopped || self.offset == len,
            Corrupt("Truncated open journal")
        );
        Ok(())
    }
}
