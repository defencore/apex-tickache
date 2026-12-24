//! Immutable windows can fit in a single file. The public member starts at
//! byte zero. A bounded, checksummed index follows it and never goes on wire.
use super::{Snapshot, SnapshotData};
use anyhow::{Result, ensure};
use std::{
    fs::{self, File},
    io::{ErrorKind, Read, Seek, SeekFrom, Write},
    path::Path,
};

pub(super) const FILE: &str = "snapshot.atc";
const MAGIC: &[u8; 4] = b"ATC1";
const TRAILER: usize = 12;
const MAX_META: usize = 16 * 1024;

pub(super) fn eligible(s: &SnapshotData) -> bool {
    s.gaps == 0 && s.interruptions.is_empty() && s.recovered == 0
}

pub(super) fn append(out: &mut impl Write, s: &SnapshotData, metadata: &mut Vec<u8>) -> Result<()> {
    ensure!(
        eligible(s) && s.sha256.is_some(),
        "Cannot pack a mutable window"
    );
    // At seal the journal batch buffer is empty and can hold the entire
    // bounded index. Keep this write outside the public gzip digest.
    metadata.clear();
    serde_json::to_writer(&mut *metadata, s)?;
    ensure!(metadata.len() <= MAX_META, "Oversized snapshot metadata");
    let len = metadata.len() as u32;
    metadata.extend_from_slice(&crc32fast::hash(metadata).to_le_bytes());
    metadata.extend_from_slice(&len.to_le_bytes());
    metadata.extend_from_slice(MAGIC);
    out.write_all(metadata)?;
    Ok(())
}

pub(super) fn load(folder: &Path) -> Result<Option<Snapshot>> {
    let path = folder.join(FILE);
    let size = match fs::symlink_metadata(&path) {
        Ok(info) => {
            ensure!(info.is_file(), "Invalid packed snapshot");
            info.len()
        }
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    ensure!(size > TRAILER as u64, "Missing packed index");
    let mut file = File::open(path)?;
    let mut trailer = [0; TRAILER];
    file.seek(SeekFrom::End(-(TRAILER as i64)))?;
    file.read_exact(&mut trailer)?;
    ensure!(&trailer[8..] == MAGIC, "Unknown packed format");
    let len = u32::from_le_bytes(trailer[4..8].try_into().unwrap()) as usize;
    let suffix = (len + TRAILER) as u64;
    ensure!(
        (1..=MAX_META).contains(&len) && suffix < size,
        "Invalid packed index size"
    );
    file.seek(SeekFrom::Start(size - suffix))?;
    let mut metadata = vec![0; len];
    file.read_exact(&mut metadata)?;
    ensure!(
        crc32fast::hash(&metadata).to_le_bytes() == trailer[..4],
        "Invalid packed index CRC"
    );
    let mut s: Snapshot = serde_json::from_slice(&metadata)?;
    ensure!(
        s.bytes == size - suffix && s.sha256.is_some() && eligible(&s),
        "Invalid packed snapshot metadata"
    );
    s.packed = true;
    Ok(Some(s))
}
