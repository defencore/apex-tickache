//! Protect the data volume while replay is rebuilding temporary files.
//! No sampling or budget accounting runs on the live append path.
use anyhow::Result;
use std::{
    fs,
    io::ErrorKind,
    path::Path,
    sync::{Mutex, MutexGuard},
};

const SAMPLE_BYTES: usize = 1 << 20;
// Each decoded byte can go to both a new journal and a new archive. Also
// allow a full final block, compressor buffers, and publication metadata.
const HEADROOM: u64 = 4 << 20;

#[derive(Debug)]
struct Reserve;

impl std::fmt::Display for Reserve {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Cannot confirm disk reserve and 4 MiB of journal replay space")
    }
}

impl std::error::Error for Reserve {}

pub(crate) fn waiting_for_space(error: &anyhow::Error) -> bool {
    error.is::<Reserve>()
        || error.chain().any(|source| {
            let kind = source
                .downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind)
                .or_else(|| source.downcast_ref::<serde_json::Error>()?.io_error_kind());
            matches!(
                kind,
                Some(ErrorKind::StorageFull | ErrorKind::QuotaExceeded)
            )
        })
}

// The worker cannot safely expose a manifest before replay completes, but
// the existing files still have to count towards the shared cache limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Accounting {
    #[default]
    Manifest,
    Estimated,
    Incomplete,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PendingBytes(pub(crate) u64, pub(crate) Accounting);

impl std::fmt::Display for PendingBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} bytes accounted for on disk", self.0)
    }
}

impl PendingBytes {
    pub(super) fn capture(store: &super::Store) -> Self {
        let mut usage = Self(
            store
                .snapshots
                .iter()
                .map(|s| s.bytes)
                .fold(0, u64::saturating_add),
            Accounting::Estimated,
        );
        let current = store.dir.join(super::CURRENT);
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.is_dir() => usage.window(&current),
            Err(e) if e.kind() == ErrorKind::NotFound => (),
            _ => usage.1 = Accounting::Incomplete,
        }
        usage
    }

    // When even the manifest cannot be read, count payload lengths without
    // parsing them. Include old revisions and packed indexes conservatively.
    // Ignore quarantine, retirement and unrelated files. Never follow links.
    pub(crate) fn estimate(dir: &Path) -> Self {
        let mut usage = Self(0, Accounting::Estimated);
        if !fs::symlink_metadata(dir).is_ok_and(|meta| meta.is_dir()) {
            return Self(0, Accounting::Incomplete);
        }
        let Ok(entries) = fs::read_dir(dir) else {
            return Self(0, Accounting::Incomplete);
        };
        for entry in entries {
            let Ok(entry) = entry else {
                usage.1 = Accounting::Incomplete;
                continue;
            };
            let name = entry.file_name();
            if name != super::CURRENT && name.to_str().is_none_or(|s| s.parse::<u64>().is_err()) {
                continue;
            }
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                usage.window(&entry.path());
                crate::watchdog::restore_progress();
            } else {
                usage.1 = Accounting::Incomplete;
            }
        }
        usage
    }

    fn window(&mut self, path: &Path) {
        let Ok(files) = fs::read_dir(path) else {
            self.1 = Accounting::Incomplete;
            return;
        };
        for entry in files {
            let Ok(file) = entry else {
                self.1 = Accounting::Incomplete;
                continue;
            };
            let name = file.file_name();
            let Some(name) = name.to_str() else { continue };
            if !matches!(
                name,
                super::JOURNAL | super::LEGACY_JOURNAL | super::ARCHIVE | super::packed::FILE
            ) && name
                .strip_prefix("trades.")
                .and_then(|s| s.strip_suffix(".jsonl.gz"))
                .is_none_or(|s| s.parse::<u64>().is_err())
            {
                continue;
            }
            match file.metadata() {
                Ok(meta) if meta.is_file() => self.0 = self.0.saturating_add(meta.len()),
                _ => self.1 = Accounting::Incomplete,
            }
        }
    }
}

pub(super) struct Budget {
    reserve: u64,
    gate: Option<MutexGuard<'static, ()>>,
    remaining: usize,
}

impl Budget {
    pub(super) fn new(reserve: u64) -> Self {
        Self {
            reserve,
            gate: None,
            remaining: 0,
        }
    }

    pub(super) fn admit(&mut self, path: &Path, bytes: usize) -> Result<()> {
        if self.reserve == 0 {
            return Ok(());
        }
        if self.remaining < bytes {
            // Parallel startup can scan two independent manifests but
            // must not let two replay writers spend the same headroom.
            static REPLAY: Mutex<()> = Mutex::new(());
            self.gate
                .get_or_insert_with(|| REPLAY.lock().unwrap_or_else(|e| e.into_inner()));
            let enough = crate::metrics::available_space(path)
                .is_some_and(|free| free.saturating_sub(self.reserve) >= HEADROOM);
            anyhow::ensure!(enough, Reserve);
            self.remaining = SAMPLE_BYTES;
        }
        self.remaining = self.remaining.saturating_sub(bytes);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_space_errors_defer_recovery() {
        for kind in [ErrorKind::StorageFull, ErrorKind::QuotaExceeded] {
            let error = anyhow::Error::new(std::io::Error::from(kind)).context("Sync journal");
            assert!(waiting_for_space(&error));
            let metadata = serde_json::Error::io(std::io::Error::from(kind));
            assert!(waiting_for_space(&metadata.into()));
        }
        assert!(!waiting_for_space(
            &std::io::Error::from(ErrorKind::PermissionDenied).into()
        ));
        assert!(!waiting_for_space(
            &crate::storage::journal::Corrupt("invalid row").into()
        ));
    }

    #[test]
    fn another_space_check_is_required_before_the_next_decoded_block() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut budget = Budget::new(u64::MAX);
        budget.remaining = SAMPLE_BYTES;
        budget.admit(dir.path(), SAMPLE_BYTES - 1)?;
        assert!(waiting_for_space(&budget.admit(dir.path(), 2).unwrap_err()));
        Ok(())
    }
}
