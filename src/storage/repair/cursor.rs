//! Resume decompression only after a full scan proved the exact revision
//! contains contiguous IDs. Default replay still rehashes every byte.
use super::{
    MemberReader,
    blocks::{self, BlockIndex, Checked},
    read_line,
};
use crate::model::{Snapshot, Trade};
use anyhow::{Context, Result, ensure};
use flate2::bufread::GzDecoder;
use std::{
    io::{self, BufReader, Read},
    ops::Range,
    path::Path,
    sync::Arc,
};

// Keep the inflater and both read buffers, but never pin an expired file.
enum Input {
    Full(MemberReader),
    Blocks(Checked),
}
struct Source(Option<Input>);

impl Read for Source {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        match &mut self.0 {
            Some(Input::Full(member)) => member.read(out),
            Some(Input::Blocks(reader)) => reader.read(out),
            None => Err(io::Error::other("Detached replay reader")),
        }
    }
}

pub(crate) struct TradeCursor {
    reader: BufReader<GzDecoder<BufReader<Source>>>,
    next: u64,
    remaining: u64,
}

impl TradeCursor {
    fn source(&mut self) -> &mut Option<Input> {
        &mut self.reader.get_mut().get_mut().get_mut().0
    }

    pub(crate) fn page(
        saved: Option<Box<Self>>,
        dir: &Path,
        snapshot: &Snapshot,
        rows: Range<u64>,
        index: Option<&Arc<BlockIndex>>,
        cancelled: &impl Fn() -> bool,
        mut visit: impl FnMut(Trade) -> Result<()>,
    ) -> Result<Option<Box<Self>>> {
        ensure!(snapshot.sha256.is_some(), "Unhashed archive member");
        ensure!(
            !rows.is_empty() && rows.end <= snapshot.rows,
            "Invalid replay range"
        );
        let saved = saved.filter(|c| c.next <= rows.start);
        // Restore the physical offset, including any compressed bytes
        // still held in the inner BufReader.
        let remaining = saved.as_ref().map_or(snapshot.bytes, |c| c.remaining);
        let input = if let Some(index) = index {
            let position = (snapshot.bytes - remaining).div_ceil(blocks::BLOCK as u64) as usize;
            let checked = Checked::open(
                dir,
                snapshot,
                index,
                blocks::guard(position, position),
                cancelled,
            )?;
            ensure!(checked.remaining() == remaining, "Unaligned replay cursor");
            Input::Blocks(checked)
        } else {
            let mut member = MemberReader::open(dir, snapshot)?;
            member.hash_until(remaining, cancelled)?;
            Input::Full(member)
        };
        let mut cursor = if let Some(mut saved) = saved {
            *saved.source() = Some(input);
            saved
        } else {
            let source = Source(Some(input));
            let input = if index.is_some() {
                BufReader::with_capacity(blocks::BLOCK, source)
            } else {
                BufReader::new(source)
            };
            Box::new(Self {
                reader: BufReader::new(GzDecoder::new(input)),
                next: 0,
                remaining: 0,
            })
        };

        let mut line = Vec::with_capacity(256);
        while cursor.next < rows.end {
            ensure!(!cancelled(), "Trade replay cancelled");
            ensure!(
                read_line(&mut cursor.reader, &mut line)?,
                "Missing replay row"
            );
            if cursor.next >= rows.start {
                visit(serde_json::from_slice(&line)?)?;
            }
            cursor.next += 1;
        }
        cursor.remaining = match cursor.source().take().context("Missing replay reader")? {
            Input::Full(mut member) => {
                let remaining = member.file.limit();
                member.hash_until(0, cancelled)?;
                member.finish(snapshot)?;
                remaining
            }
            Input::Blocks(checked) => checked.remaining(),
        };
        Ok((cursor.next < snapshot.rows).then_some(cursor))
    }
}
