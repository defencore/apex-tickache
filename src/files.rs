//! Durable configuration and bearer credentials. The service is the sole
//! writer for a data directory, enforced across processes by a file lock.
use anyhow::{Context, Result, ensure};
use rand::{TryRngCore, rngs::OsRng};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{Mutex, RwLock},
};
use subtle::ConstantTimeEq;
use tokio_util::sync::CancellationToken;

pub fn lock(dir: &Path) -> Result<File> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("service.lock"))?;
    lock.try_lock()
        .context("Could not lock data directory. Is another instance running?")?;
    Ok(lock)
}

pub fn replace(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    if tmp.try_exists()? {
        fs::remove_file(&tmp)?;
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut f = options.open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(tmp, path)?;
    #[cfg(unix)]
    File::open(path.parent().context("Missing data directory")?)?.sync_all()?;
    Ok(())
}

pub struct Token {
    path: PathBuf,
    value: RwLock<(String, CancellationToken)>,
    rotation: Mutex<()>,
}

impl Token {
    pub fn load(dir: &Path) -> Result<Self> {
        let path = dir.join("token");
        let value = if path.try_exists()? {
            ensure!(
                fs::symlink_metadata(&path)?.is_file(),
                "Token must be a regular file"
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
            }
            let s = fs::read_to_string(&path)?.trim().to_owned();
            ensure!(
                s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()),
                "Invalid token file. Expected 64 hex characters"
            );
            s
        } else {
            Self::generate(&path)?
        };
        Ok(Self {
            path,
            value: RwLock::new((value, CancellationToken::new())),
            rotation: Mutex::new(()),
        })
    }
    fn generate(path: &Path) -> Result<String> {
        let mut bytes = [0u8; 32];
        OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|e| anyhow::anyhow!("OS randomness unavailable: {e}"))?;
        let token = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        replace(path, format!("{token}\n").as_bytes())?;
        Ok(token)
    }
    pub fn rotate(&self) -> Result<String> {
        // Keep the lock seen by request handlers out of the fsync path.
        let _guard = self.rotation.lock().unwrap();
        let token = Self::generate(&self.path)?;
        let mut current = self.value.write().unwrap();
        current.1.cancel();
        *current = (token.clone(), CancellationToken::new());
        Ok(token)
    }
    // Bind long-lived readers to the exact token they authenticated with.
    pub fn authorize(&self, supplied: &str) -> Option<CancellationToken> {
        let current = self.value.read().unwrap();
        bool::from(current.0.as_bytes().ct_eq(supplied.as_bytes())).then(|| current.1.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn single_owner_and_private_token() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("state");
        let guard = lock(&dir)?;
        assert!(lock(&dir).is_err());
        let token = Token::load(&dir)?;
        let secret = token.rotate()?;
        let session = token.authorize(&secret).unwrap();
        assert!(Token::load(&dir)?.authorize(&secret).is_some());
        token.rotate()?;
        assert!(session.is_cancelled());
        assert!(token.authorize(&secret).is_none());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(dir.join("token"))?.permissions().mode() & 0o777,
                0o600
            );
        }
        drop(guard);
        assert!(lock(&dir).is_ok());
        Ok(())
    }
}
