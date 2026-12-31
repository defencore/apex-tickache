//! Publish data and its receipt in one rename. Only directories named by
//! their start timestamp are committed. An interrupted writer can never
//! expose a truncated gzip stream under that name.
use super::{ApiError, StatusCode, queue::DownloadSummary};
use crate::{files, model::MemberDigest};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Read},
    ops::Range,
    path::{Path, PathBuf},
};

pub(super) const DATA: &str = "data.ndjson.gz";
pub(super) const META: &str = "part.json";

#[derive(Deserialize, Serialize)]
pub(in crate::api) struct Receipt {
    pub(super) from_ms: u64,
    pub to_ms: u64,
    pub rows: u64,
    pub bytes: u64,
    pub missing_bars: u64,
    pub sha256: String,
    // First-generation manifests stored the version only in the key.
    #[serde(default)]
    pub schema_version: u8,
}

impl Receipt {
    pub(super) fn new(
        range: Range<u64>,
        bytes: u64,
        summary: DownloadSummary,
        digest: [u8; 32],
        schema_version: u8,
    ) -> Self {
        Self {
            from_ms: range.start,
            to_ms: range.end,
            bytes,
            schema_version,
            rows: summary.rows,
            missing_bars: summary.missing_bars.unwrap_or(0),
            sha256: digest.iter().fold(String::with_capacity(64), |mut hex, b| {
                write!(hex, "{b:02x}").unwrap();
                hex
            }),
        }
    }

    pub(super) fn digest(&self) -> Result<[u8; 32]> {
        match MemberDigest::parse(Some(&self.sha256)) {
            MemberDigest::Expected(bytes) => Ok(bytes),
            _ => anyhow::bail!("Invalid SHA-256"),
        }
    }
}

pub(super) enum Part {
    Complete(Receipt),
    Pending(Stage, File),
}

pub(super) struct Stage {
    temp: Option<tempfile::TempDir>,
    path: PathBuf,
}

pub(super) fn directory(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => files::sync_parent(path)?,
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            ensure!(
                fs::symlink_metadata(path)?.is_dir(),
                "Expected private export directory"
            );
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

fn initialize(dir: &Path, first: bool) -> Result<()> {
    let root = dir.parent().context("Missing export root")?;
    directory(root)?;
    directory(dir)?;
    // The recorder's disk sample and write reservations protect this
    // filesystem only. Do not silently admit writes onto another mount.
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let base = root.parent().context("Missing History data directory")?;
        let base = if base.as_os_str().is_empty() {
            Path::new(".")
        } else {
            base
        };
        ensure!(
            fs::metadata(dir)?.dev() == fs::metadata(base)?.dev(),
            "Server exports must be on the recorder data filesystem"
        );
    }
    if first {
        // A crash can leave a large, unpublished part. A run has sole
        // ownership of its directory. Never prune committed parts.
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            if entry.file_name().to_string_lossy().starts_with(".writing-")
                && entry.file_type()?.is_dir()
            {
                for file in [DATA, META, "part.tmp"] {
                    match fs::remove_file(entry.path().join(file)) {
                        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e.into()),
                        _ => {}
                    }
                }
                fs::remove_dir(entry.path())?;
            }
        }
    }
    Ok(())
}

pub(super) fn metadata(path: &Path, start: u64, end: u64, version: u8) -> Result<Receipt> {
    Ok(inspect(path, start, end, version)?.0)
}

pub(super) fn inspect(
    path: &Path,
    start: u64,
    end: u64,
    version: u8,
) -> Result<(Receipt, fs::Metadata)> {
    let meta = path.join(META);
    let data = path.join(DATA);
    let m = fs::symlink_metadata(&meta)?;
    ensure!(m.is_file() && m.len() <= 4096, "Invalid part manifest");
    let mut receipt: Receipt = serde_json::from_slice(&fs::read(meta)?)?;
    if receipt.schema_version == 0 {
        receipt.schema_version = version;
    }
    let m = fs::symlink_metadata(&data)?;
    ensure!(
        receipt.from_ms == start
            && receipt.schema_version == version
            && start < receipt.to_ms
            && receipt.to_ms <= end
            && receipt.rows > 0
            && receipt.bytes > 0
            && m.is_file()
            && m.len() == receipt.bytes,
        "Invalid part bounds or length"
    );
    receipt.digest()?;
    Ok((receipt, m))
}

fn load(path: &Path, start: u64, end: u64, version: u8) -> Result<(Receipt, File)> {
    let receipt = metadata(path, start, end, version)?;
    Ok((receipt, File::open(path.join(DATA))?))
}

pub(super) fn open_saved(
    root: &Path,
    key: &str,
    start: u64,
    version: u8,
) -> Result<(Receipt, File), ApiError> {
    let dir = root.join(key);
    let path = dir.join(start.to_string());
    let conflict = || ApiError::new(StatusCode::CONFLICT, "Invalid server export part.");
    for d in [root, &dir, &path] {
        match fs::symlink_metadata(d) {
            Ok(m) if m.is_dir() => (),
            Err(e) if e.kind() == ErrorKind::NotFound => {
                return Err(ApiError::new(
                    StatusCode::NOT_FOUND,
                    "Export part not found.",
                ));
            }
            _ => return Err(conflict()),
        }
    }
    load(&path, start, u64::MAX, version).map_err(|_| conflict())
}

pub(super) fn verify(
    path: &Path,
    start: u64,
    end: u64,
    version: u8,
    mut keep_going: impl FnMut() -> bool,
) -> Result<(Receipt, File)> {
    let (receipt, mut f) = load(path, start, end, version)?;
    let mut hash = Sha256::new();
    let mut buffer = vec![0; 256 << 10];
    loop {
        ensure!(keep_going(), "Verification stopped");
        let n = f.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    ensure!(
        format!("{:x}", hash.finalize()) == receipt.sha256,
        "Part checksum mismatch"
    );
    Ok((receipt, f))
}

pub(super) fn prepare(
    dir: &Path,
    first: bool,
    start: u64,
    end: u64,
    version: u8,
    keep_going: impl FnMut() -> bool,
) -> Result<Part, ApiError> {
    initialize(dir, first)?;
    let path = dir.join(start.to_string());
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_dir() => {
            return verify(&path, start, end, version, keep_going).map(|(r, _)| Part::Complete(r)).map_err(|e| {
                tracing::warn!(%e, start, "Server export verification failed");
                ApiError::new(StatusCode::CONFLICT, format!("Saved part {start} failed verification. Inspect it on the server before retrying."))
            });
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        _ => {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "Invalid server export directory.",
            ));
        }
    }
    let temp = tempfile::Builder::new()
        .prefix(".writing-")
        .tempdir_in(dir)
        .map_err(|_| super::jobs::space())?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(temp.path().join(DATA))
        .map_err(|_| super::jobs::space())?;
    Ok(Part::Pending(
        Stage {
            temp: Some(temp),
            path,
        },
        file,
    ))
}

impl Stage {
    pub(super) fn link(&self, source: &Path, verified: &File) -> Result<()> {
        let output = self
            .temp
            .as_ref()
            .context("Already published")?
            .path()
            .join(DATA);
        fs::remove_file(&output)?;
        fs::hard_link(source.join(DATA), &output)?;
        let linked = fs::symlink_metadata(output)?;
        let original = verified.metadata()?;
        ensure!(
            linked.is_file() && linked.len() == original.len(),
            "Invalid saved file"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            ensure!(
                linked.dev() == original.dev() && linked.ino() == original.ino(),
                "Saved file changed during verification"
            );
        }
        Ok(())
    }

    pub(super) async fn publish(&mut self, receipt: &Receipt) -> Result<(), ApiError> {
        let temp = self.temp.take().context("Already published")?;
        let path = self.path.clone();
        let bytes = receipt.bytes;
        let metadata = serde_json::to_vec(receipt).map_err(anyhow::Error::from)?;
        tokio::task::spawn_blocking(move || -> Result<()> {
            ensure!(
                bytes > 0 && fs::metadata(temp.path().join(DATA))?.len() == bytes,
                "Server export length mismatch"
            );
            files::replace(&temp.path().join(META), &metadata)?;
            ensure!(!path.try_exists()?, "Part already published");
            fs::rename(temp.path(), &path)?;
            let _ = temp.keep();
            files::sync_parent(&path)
        })
        .await
        .map_err(anyhow::Error::from)??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};
    use std::io::{Seek, Write};

    #[tokio::test]
    async fn resume_only_reuses_verified_atomic_parts() -> Result<()> {
        let base = tempfile::tempdir()?;
        let dir = base.path().join("exports/solusdt");
        let start = 1_746_403_200_000;
        let end = start + 86_400_000;
        let part = |first| prepare(&dir, first, start, end, 1, || true);
        let Part::Pending(mut stage, file) = part(true).unwrap() else {
            unreachable!()
        };
        let mut gzip = GzEncoder::new(file, Compression::fast());
        let capture = include_bytes!("../../../../tests/data/futures-trades.json");
        gzip.write_all(capture)?;
        let file = gzip.finish()?;
        file.sync_all()?;
        let path = dir.join(start.to_string());
        assert!(!path.exists());
        drop(file);
        let data = fs::read(stage.temp.as_ref().unwrap().path().join(DATA))?;
        let receipt = Receipt::new(
            start..end,
            data.len() as u64,
            DownloadSummary {
                rows: capture
                    .split(|c| *c == b'\n')
                    .filter(|r| !r.is_empty())
                    .count() as u64,
                missing_bars: None,
                pagination: None,
            },
            Sha256::digest(&data).into(),
            1,
        );
        stage.publish(&receipt).await.unwrap();
        assert!(
            matches!(part(true), Ok(Part::Complete(r)) if r.to_ms==end && r.bytes==receipt.bytes)
        );
        let mut damage = OpenOptions::new().write(true).open(path.join(DATA))?;
        damage.rewind()?;
        damage.write_all(&[data[0] ^ 1])?;
        assert!(matches!(
            part(false),
            Err(ApiError(StatusCode::CONFLICT, _, _))
        ));
        assert!(path.join(DATA).exists());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn refuses_redirected_output_and_cleans_only_unpublished_files() -> Result<()> {
        let base = tempfile::tempdir()?;
        let other = tempfile::tempdir()?;
        let dir = base.path().join("exports/test");
        std::os::unix::fs::symlink(other.path(), dir.parent().unwrap())?;
        assert!(prepare(&dir, true, 1, 2, 1, || true).is_err());
        assert_eq!(fs::read_dir(other.path())?.count(), 0);
        fs::remove_file(dir.parent().unwrap())?;
        let Part::Pending(stage, file) = prepare(&dir, true, 1, 2, 1, || true).unwrap() else {
            unreachable!()
        };
        drop(file);
        let pending = stage.temp.unwrap().keep();
        assert!(pending.join(DATA).exists());
        drop(prepare(&dir, true, 1, 2, 1, || true).unwrap());
        assert!(!pending.exists());
        assert_eq!(fs::read_dir(&dir)?.count(), 0);
        Ok(())
    }
}
