//! Stream each gzip member once and hash the same bytes we decode. Only
//! missing runs survive the pass, never a full year of candles in memory.
use super::{ApiError, Gaps, Reason, Request, storage};
use crate::{
    api::history::queue,
    model::{MarketData, Observation},
    storage::MAX_ROW,
};
use flate2::read::MultiGzDecoder;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read},
    path::Path,
};

struct DigestReader(File, Sha256);
impl Read for DigestReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(buf)?;
        self.1.update(&buf[..n]);
        Ok(n)
    }
}

struct Timeline {
    gaps: Gaps,
    step: u64,
    next: u64,
}
impl Timeline {
    fn advance(&mut self, ms: u64, reason: Reason) -> Result<(), ApiError> {
        let end = ms.next_multiple_of(self.step);
        self.gaps.push(self.next, end, self.step, reason)?;
        self.next = end;
        Ok(())
    }
    fn part(
        &mut self,
        q: &Request,
        path: &Path,
        part: &storage::Receipt,
        mut proceed: impl FnMut() -> bool,
    ) -> Result<bool, ApiError> {
        self.advance(part.from_ms, Reason::NotDownloaded)?;
        let input = DigestReader(
            File::open(path).map_err(anyhow::Error::from)?,
            Sha256::new(),
        );
        let mut reader = BufReader::with_capacity(64 << 10, MultiGzDecoder::new(input));
        let mut line = Vec::with_capacity(512);
        let mut rows = 0;
        loop {
            if rows % 128 == 0 && !proceed() {
                return Err(queue::cancelled());
            }
            line.clear();
            match reader
                .by_ref()
                .take(MAX_ROW as u64 + 1)
                .read_until(b'\n', &mut line)
            {
                Ok(0) => break,
                Ok(n) if n <= MAX_ROW && line.last() == Some(&b'\n') => (),
                _ => return Ok(false),
            }
            let Ok(row) = serde_json::from_slice::<Observation>(&line) else {
                return Ok(false);
            };
            let Some(ts) = row.source_ms else {
                return Ok(false);
            };
            if ts < self.next
                || ts >= part.to_ms
                || !ts.is_multiple_of(self.step)
                || row.validate(q.feed).is_err()
                || rows >= part.rows
            {
                return Ok(false);
            }
            if let MarketData::Kline {
                interval, closed, ..
            } = row.data
                && (!closed || q.kline_interval.as_ref() != Some(&interval))
            {
                return Ok(false);
            }
            self.advance(ts, Reason::Unverified)?;
            self.next += self.step;
            rows += 1;
        }
        self.advance(part.to_ms, Reason::Unverified)?;
        let digest = reader.into_inner().into_inner().1.finalize();
        let count_ok = q.kline_interval.is_none()
            || ((part.to_ms - part.from_ms) / self.step).checked_sub(rows)
                == Some(part.missing_bars);
        Ok(count_ok && rows == part.rows && format!("{digest:x}") == part.sha256)
    }
}

pub(super) fn inspect(
    q: &Request,
    step: u64,
    dir: &Path,
    parts: &[storage::Receipt],
    budget: &mut queue::CpuBudget,
    cancelled: impl Fn() -> bool,
) -> Result<(Gaps, Option<u64>), ApiError> {
    let window = q.window();
    let mut timeline = Timeline {
        gaps: Gaps::default(),
        step,
        next: window.start.next_multiple_of(step),
    };
    for part in parts {
        let file = dir.join(part.from_ms.to_string()).join(storage::DATA);
        if !timeline.part(q, &file, part, || {
            budget.pace();
            !cancelled()
        })? {
            return Ok((Gaps::default(), Some(part.from_ms)));
        }
    }
    timeline.advance(window.end, Reason::NotDownloaded)?;
    Ok((timeline.gaps, None))
}
