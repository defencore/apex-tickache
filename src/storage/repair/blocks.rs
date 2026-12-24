//! Optional replay index. Digest blocks are derived from exactly the bytes
//! used for the full gzip verification, never from a separate pass.
use super::MemberReader;
use crate::model::Snapshot;
use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Take},
    ops::Range,
    path::Path,
    sync::Arc,
};

#[cfg(not(test))]
pub(super) const BLOCK: usize = 64 * 1024;
// Cover many block boundaries using the small real exchange captures.
#[cfg(test)]
pub(super) const BLOCK: usize = 128;

const MAX_BLOCKS: u64 = 4096;

type Stamp = (u64, u64, i64, i64, i64, i64);

#[cfg(unix)]
fn stamp(file: &File) -> io::Result<Option<Stamp>> {
    use std::os::unix::fs::MetadataExt;
    let m = file.metadata()?;
    Ok(Some((
        m.dev(),
        m.ino(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
    )))
}

#[cfg(not(unix))]
fn stamp(_: &File) -> io::Result<Option<Stamp>> {
    Ok(None)
}

pub(crate) struct BlockIndex {
    stamp: Stamp,
    hashes: Vec<[u8; 32]>,
}

impl BlockIndex {
    pub(crate) fn eligible(snapshot: &Snapshot) -> bool {
        cfg!(unix)
            && snapshot.sha256.is_some()
            && (2..=MAX_BLOCKS).contains(&snapshot.bytes.div_ceil(BLOCK as u64))
    }

    pub(crate) fn check_buffer(
        self: &Arc<Self>,
        dir: &Path,
        snapshot: &Snapshot,
        blocks: Range<usize>,
        cancelled: &impl Fn() -> bool,
    ) -> Result<()> {
        ensure!(!blocks.is_empty(), "Missing replay block range");
        Checked::open(dir, snapshot, self, blocks, cancelled)?;
        Ok(())
    }
}

pub(super) struct Scan {
    pub member: MemberReader,
    pub index: Option<BlockIndex>,
}

impl Scan {
    pub fn new(member: MemberReader, snapshot: &Snapshot, enabled: bool) -> Result<Self> {
        let index = if enabled && BlockIndex::eligible(snapshot) {
            stamp(member.file.get_ref())?.map(|stamp| BlockIndex {
                stamp,
                hashes: Vec::with_capacity(snapshot.bytes.div_ceil(BLOCK as u64) as usize),
            })
        } else {
            None
        };
        Ok(Self { member, index })
    }

    pub fn position(&self) -> usize {
        self.index.as_ref().map_or(0, |i| i.hashes.len())
    }

    pub fn finish(self, snapshot: &Snapshot) -> Result<(String, Option<BlockIndex>)> {
        if let Some(i) = &self.index {
            ensure!(
                stamp(self.member.file.get_ref())? == Some(i.stamp),
                "Archive changed during replay"
            );
        }
        Ok((self.member.finish(snapshot)?, self.index))
    }
}

impl Read for Scan {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let Some(index) = &mut self.index else {
            return self.member.read(out);
        };
        let size = self.member.file.limit().min(BLOCK as u64) as usize;
        if size == 0 {
            return Ok(0);
        }
        // The compressed BufReader is consumed through fill_buf only.
        let block = out
            .get_mut(..size)
            .ok_or_else(|| io::Error::other("Short index buffer"))?;
        self.member.read_exact(block)?;
        index.hashes.push(Sha256::digest(block).into());
        Ok(size)
    }
}

// Keep at least the last two input blocks for DEFLATE lookahead and
// previously decoded rows still held in the cursor's output buffer.
pub(super) fn guard(start: usize, end: usize) -> Range<usize> {
    start.saturating_sub(2)..end
}

pub(super) struct Checked {
    file: Take<File>,
    index: Arc<BlockIndex>,
    next: usize,
}

impl Checked {
    pub fn open(
        dir: &Path,
        snapshot: &Snapshot,
        index: &Arc<BlockIndex>,
        blocks: Range<usize>,
        cancelled: &impl Fn() -> bool,
    ) -> Result<Self> {
        let mut file = MemberReader::open(dir, snapshot)?.file;
        ensure!(
            stamp(file.get_ref())? == Some(index.stamp),
            "Archive changed after indexing"
        );
        ensure!(
            blocks.start <= blocks.end && blocks.end <= index.hashes.len(),
            "Invalid replay blocks"
        );
        let offset = blocks.start as u64 * BLOCK as u64;
        ensure!(offset <= snapshot.bytes, "Invalid replay offset");
        file.get_mut().seek(SeekFrom::Start(offset))?;
        file.set_limit(snapshot.bytes - offset);
        let mut source = Self {
            file,
            index: index.clone(),
            next: blocks.start,
        };
        if !blocks.is_empty() {
            let mut buffer = vec![0; BLOCK];
            for _ in blocks {
                ensure!(!cancelled(), "Trade replay cancelled");
                ensure!(source.read(&mut buffer)? > 0, "Truncated replay block");
            }
        }
        Ok(source)
    }

    pub fn remaining(&self) -> u64 {
        self.file.limit()
    }
}

impl Read for Checked {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let size = self.file.limit().min(BLOCK as u64) as usize;
        if size == 0 {
            return Ok(0);
        }
        let block = out
            .get_mut(..size)
            .ok_or_else(|| io::Error::other("Short replay buffer"))?;
        self.file.read_exact(block)?;
        let digest: [u8; 32] = Sha256::digest(block).into();
        if self.index.hashes.get(self.next) != Some(&digest) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Replay block SHA-256 mismatch",
            ));
        }
        self.next += 1;
        Ok(size)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::super::{scan_replay, tests::sealed};
    use super::*;
    use crate::exchange::recorded_trades;

    #[test]
    fn checked_blocks_are_selective_and_detect_digest_mismatch() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        let store = sealed(dir, &recorded_trades(), &(0..32).collect::<Vec<_>>())?;
        let snapshot = &store.snapshots()[0];
        let (_, result) = scan_replay(dir, snapshot, true, |_, _, _, _| Ok(()))?;
        let mut index = result.unwrap();
        assert!(index.hashes.len() > 2);
        // A cold scan validated every byte. Force a mismatch in one
        // expected digest without changing the inode or timestamps.
        index.hashes[1][0] ^= 1;
        let index = Arc::new(index);
        let first = Checked::open(dir, snapshot, &index, 0..1, &|| false)?;
        assert_eq!(first.remaining(), snapshot.bytes - BLOCK as u64);
        assert!(index.check_buffer(dir, snapshot, 1..2, &|| false).is_err());
        let count = index.hashes.len();
        let last = Checked::open(dir, snapshot, &index, count - 1..count, &|| false)?;
        assert_eq!(last.remaining(), 0);
        assert!(index.check_buffer(dir, snapshot, 0..1, &|| true).is_err());
        Ok(())
    }
}
