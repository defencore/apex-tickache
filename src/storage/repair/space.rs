//! Recovery shares the recorder's free-space sample and outstanding byte
//! claims with History. Temporary revisions coexist with the original file.
use super::Archive;
use crate::metrics::{HistoryWrite, Host};
use std::{
    io::{self, Write},
    sync::{Arc, OnceLock},
};
use tokio::sync::watch;
use tokio_util::sync::{CancellationToken, DropGuard};

// The host probe starts after journal replay. A recovery task launched before
// that probe has a reading must defer, even with the recorder guard disabled.
#[derive(Clone, Default)]
pub(crate) struct Budget(Arc<OnceLock<(watch::Receiver<Host>, u64)>>);

impl Budget {
    pub(crate) fn bind(&self, host: watch::Receiver<Host>, floor: u64) {
        assert!(self.0.set((host, floor)).is_ok());
    }

    pub(crate) fn session(self) -> (Space, DropGuard) {
        let stop = CancellationToken::new();
        let guard = stop.clone().drop_guard();
        (Space { budget: self, stop }, guard)
    }
}

#[derive(Clone)]
pub(crate) struct Space {
    budget: Budget,
    stop: CancellationToken,
}

impl Space {
    pub(in crate::storage) fn check(&self) -> io::Result<()> {
        if self.stop.is_cancelled() {
            return Err(io::Error::other("Recovery stopped"));
        }
        Ok(())
    }

    pub(crate) fn preflight(&self, bytes: u64) -> io::Result<()> {
        self.check()?;
        self.budget
            .0
            .get()
            .and_then(|(host, floor)| {
                (host.borrow().history_free()? > floor.checked_add(bytes)?).then_some(())
            })
            .ok_or_else(|| io::Error::other("Insufficient or unconfirmed free space for recovery"))
    }

    pub(crate) fn claim(&self, bytes: u64) -> io::Result<HistoryWrite> {
        self.check()?;
        self.budget
            .0
            .get()
            .and_then(|(host, floor)| host.borrow().history_write(*floor, bytes))
            .ok_or_else(|| io::Error::other("Insufficient or unconfirmed free space for recovery"))
    }

    #[cfg(test)]
    pub(crate) fn testing() -> Self {
        let budget = Budget::default();
        budget.bind(watch::channel(Host::test_disk(u64::MAX)).1, 0);
        Self {
            budget,
            stop: CancellationToken::new(),
        }
    }
}

// Reserve the size of the original compressed member before creating a copy.
// Only retire bytes passed to the OS, so a probe neither double-charges the
// already written prefix nor releases space for still-buffered output.
pub(in crate::storage) struct Output {
    pub(super) archive: Archive,
    space: Space,
    claim: HistoryWrite,
    limit: u64,
    completed: u64,
}

impl Output {
    pub(super) fn new(archive: Archive, space: &Space, claim: HistoryWrite, limit: u64) -> Self {
        Self {
            archive,
            space: space.clone(),
            claim,
            limit,
            completed: 0,
        }
    }

    fn retire(&mut self) {
        let completed = self.archive.submitted_bytes();
        self.claim.complete(completed - self.completed);
        self.completed = completed;
    }
}

impl Write for Output {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.space.check()?;
        let required = self
            .archive
            .bytes
            .checked_add(buf.len() as u64)
            .ok_or_else(|| io::Error::other("Recovery output size overflow"))?;
        if required > self.limit {
            // The new compressed file can grow. Acquire the difference
            // before the write, including any final gzip trailer.
            self.claim.extend(self.space.claim(required - self.limit)?);
            self.limit = required;
        }
        let n = self.archive.write(buf)?;
        self.retire();
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.archive.flush()?;
        self.retire();
        Ok(())
    }
}
