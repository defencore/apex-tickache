//! Verification state for a single pinned writer generation. A journal's
//! logical bytes include the index entries still buffered by the writer.
use super::super::suffix;
use crate::storage::journal::Corrupt;
use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Take},
    ops::Range,
};

#[cfg(not(test))]
const BLOCK: u64 = 64 * 1024;
#[cfg(test)]
const BLOCK: u64 = 128;
const MAX_BLOCKS: u64 = 4096;

type Stamp = (i64, i64, i64, i64);

#[derive(Default)]
pub(super) struct Verified {
    pub(super) size: u64,
    digest: Sha256,
    stamp: Option<Stamp>,
    hashes: Vec<[u8; 32]>,
    selective: bool,
    #[cfg(test)]
    scanned: u64,
}

#[cfg(unix)]
fn stamp(file: &Take<File>) -> Result<Option<Stamp>> {
    use std::os::unix::fs::MetadataExt;
    let m = file.get_ref().metadata()?;
    // The cut already checked the writer's device and inode. Never trust
    // coarse clocks or a file already beyond the pinned cut for reuse.
    Ok(
        (m.len() == file.limit() && m.mtime_nsec() != 0 && m.ctime_nsec() != 0).then_some((
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )),
    )
}

#[cfg(not(unix))]
fn stamp(_: &Take<File>) -> Result<Option<Stamp>> {
    Ok(None)
}

impl Verified {
    // During growth recheck the previous final block and hash all appended
    // bytes. Keep the original running digest so switching to full mode
    // still detects changes elsewhere, even after many incremental reads.
    pub(super) fn verify(
        &mut self,
        file: &Take<File>,
        tail: &[u8],
        blocks: bool,
        cancelled: &impl Fn() -> bool,
    ) -> Result<()> {
        let size = file.limit() + tail.len() as u64;
        let current = stamp(file)?;
        let index = cfg!(unix) && blocks && size.div_ceil(BLOCK) <= MAX_BLOCKS;
        if self.size == size
            && current.is_some()
            && current == self.stamp
            && (!self.selective || index)
            && (!index || !self.hashes.is_empty() || size == 0)
        {
            return Ok(());
        }
        ensure!(size >= self.size, Corrupt("Open journal shrank"));
        let selective = index && !self.hashes.is_empty() && size > self.size;
        let mut digest = Sha256::new();
        let mut offset = 0;
        let mut boundary = None;
        if selective {
            digest = self.digest.clone();
            boundary = self.hashes.pop();
            offset = self.hashes.len() as u64 * BLOCK;
        } else {
            self.hashes = Vec::new();
        }
        let mut input = suffix(file, tail, offset)?;
        let mut buf = vec![0; BLOCK.min(size - offset) as usize];
        while offset < size {
            ensure!(!cancelled(), "Trade replay cancelled");
            let n = BLOCK.min(size - offset) as usize;
            let block = &mut buf[..n];
            input.read_exact(block)?;
            let old = self.size.saturating_sub(offset).min(n as u64) as usize;
            if let Some(expected) = boundary.take() {
                ensure!(
                    Sha256::digest(&block[..old])[..] == expected,
                    Corrupt("Open journal boundary changed")
                );
            } else if old != 0 {
                digest.update(&block[..old]);
                if offset + old as u64 == self.size {
                    ensure!(
                        digest.clone().finalize() == self.digest.clone().finalize(),
                        Corrupt("Open journal prefix changed")
                    );
                }
            }
            digest.update(&block[old..]);
            if index {
                self.hashes.push(Sha256::digest(block).into());
            }
            offset += n as u64;
            #[cfg(test)]
            {
                self.scanned += n as u64;
            }
        }
        self.digest = digest;
        self.size = size;
        self.stamp = current;
        self.selective = selective;
        Ok(())
    }

    pub(super) fn check_read(
        &self,
        file: &Take<File>,
        tail: &[u8],
        range: Range<u64>,
        cancelled: &impl Fn() -> bool,
    ) -> Result<()> {
        if !self.selective || range.is_empty() {
            return Ok(());
        }
        ensure!(range.end <= self.size, Corrupt("Invalid open replay range"));
        let first = range.start / BLOCK;
        let mut input = suffix(file, tail, first * BLOCK)?;
        let mut buf = vec![0; BLOCK.min(self.size - first * BLOCK) as usize];
        for i in first..range.end.div_ceil(BLOCK) {
            ensure!(!cancelled(), "Trade replay cancelled");
            let n = BLOCK.min(self.size - i * BLOCK) as usize;
            input.read_exact(&mut buf[..n])?;
            let digest: [u8; 32] = Sha256::digest(&buf[..n]).into();
            ensure!(
                self.hashes.get(i as usize) == Some(&digest),
                Corrupt("Open journal block changed")
            );
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::exchange::recorded_trades;
    use std::io::{Seek, SeekFrom, Write};

    #[test]
    fn growing_cut_only_rehashes_the_suffix_and_boundary_until_full_verification() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("journal");
        let rows = recorded_trades();
        let mut writer = File::create(&path)?;
        let take = || -> Result<Take<File>> {
            let file = File::open(&path)?;
            let len = file.metadata()?.len();
            Ok(file.take(len))
        };
        let mut verified = Verified::default();
        for (i, row) in rows.iter().take(12).enumerate() {
            let old = verified.size;
            let before = verified.scanned;
            serde_json::to_writer(&mut writer, row)?;
            writer.write_all(b"\n")?;
            let cut = take()?;
            verified.verify(&cut, &[], true, &|| false)?;
            verified.check_read(&cut, &[], old..verified.size, &|| false)?;
            assert!(verified.scanned - before <= verified.size - old + BLOCK);
            assert_eq!(verified.selective, i > 0);
        }
        let old = verified.size;
        writer.seek(SeekFrom::Start(0))?;
        writer.write_all(b" ")?;
        writer.seek(SeekFrom::End(0))?;
        serde_json::to_writer(&mut writer, &rows[12])?;
        writer.write_all(b"\n")?;
        let cut = take()?;
        verified.verify(&cut, &[], true, &|| false)?;
        verified.check_read(&cut, &[], old..verified.size, &|| false)?;
        assert!(verified.check_read(&cut, &[], 0..1, &|| false).is_err());
        assert!(verified.verify(&cut, &[], false, &|| false).is_err());
        Ok(())
    }

    #[test]
    fn extending_a_changed_boundary_block_is_rejected() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("journal");
        let rows = recorded_trades();
        let mut writer = File::create(&path)?;
        serde_json::to_writer(&mut writer, &rows[0])?;
        writer.write_all(b"\n")?;
        let mut verified = Verified::default();
        let cut = File::open(&path)?.take(writer.stream_position()?);
        verified.verify(&cut, &[], true, &|| false)?;
        writer.seek(SeekFrom::End(-1))?;
        writer.write_all(b" ")?;
        serde_json::to_writer(&mut writer, &rows[1])?;
        let cut = File::open(&path)?.take(writer.stream_position()?);
        assert!(verified.verify(&cut, &[], true, &|| false).is_err());
        Ok(())
    }
}
