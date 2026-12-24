//! Durable configuration and bearer credentials. The service is the sole
//! writer for a data directory, enforced across processes by a file lock.
use anyhow::{Context, Result, ensure};
use rand::{TryRngCore, rngs::OsRng};
use serde::Serialize;
use std::{
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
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
    publish(path, bytes)?.confirm()
}

// A successful rename makes the new file visible even when the following
// directory sync fails. Owners of a live copy must adopt that revision
// before reporting the sync error, and keep any prior payload for recovery.
#[must_use = "Apply the published change and check its durability"]
pub(crate) struct Published(Result<()>);

impl Published {
    pub(crate) fn is_synced(&self) -> bool {
        self.0.is_ok()
    }

    pub(crate) fn confirm(self) -> Result<()> {
        self.0
    }
}

pub(crate) fn publish(path: &Path, bytes: &[u8]) -> Result<Published> {
    replace_file(path, bytes)?;
    let sync = sync_parent(path);
    if let Err(error) = &sync {
        tracing::error!(%error, path = %path.display(), "File replaced but directory sync failed");
    }
    Ok(Published(
        sync.context("File replaced but directory sync failed"),
    ))
}

fn replace_file(path: &Path, bytes: &[u8]) -> Result<()> {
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
    Ok(())
}

#[cfg(test)]
static FAIL_SYNC: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn fail_next_parent_sync(path: PathBuf) {
    FAIL_SYNC.lock().unwrap().push(path);
}

pub(crate) fn sync_parent(path: &Path) -> Result<()> {
    #[cfg(test)]
    {
        let mut failures = FAIL_SYNC.lock().unwrap();
        if let Some(index) = failures.iter().position(|p| p == path) {
            failures.swap_remove(index);
            anyhow::bail!("Injected parent directory sync failure");
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    #[cfg(unix)]
    File::open(path.parent().context("Missing data directory")?)?.sync_all()?;
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Admin,
    Reader,
}

impl Role {
    fn file_name(self) -> &'static str {
        match self {
            Self::Admin => "token",
            Self::Reader => "reader-token",
        }
    }
}

struct Credential {
    secret: String,
    revoked: CancellationToken,
}

impl Credential {
    fn new(secret: String) -> Self {
        Self {
            secret,
            revoked: CancellationToken::new(),
        }
    }

    fn read(path: &Path) -> Result<Option<Self>> {
        let metadata = match fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        ensure!(metadata.is_file(), "Token must be a regular file");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        }
        let secret = fs::read_to_string(path)?.trim().to_owned();
        ensure!(
            secret.len() == 64 && secret.bytes().all(|b| b.is_ascii_hexdigit()),
            "Invalid token file. Expected 64 hex characters"
        );
        Ok(Some(Self::new(secret)))
    }

    fn generate() -> Result<String> {
        let mut bytes = [0u8; 32];
        OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|e| anyhow::anyhow!("OS randomness unavailable: {e}"))?;
        Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
    }

    fn matches(&self, supplied: &str) -> bool {
        self.secret.as_bytes().ct_eq(supplied.as_bytes()).into()
    }
}

struct Credentials {
    admin: Credential,
    reader: Option<Credential>,
}

pub struct Tokens {
    dir: PathBuf,
    credentials: RwLock<Credentials>,
    rotation: Mutex<()>,
}

impl Tokens {
    pub fn load(dir: &Path) -> Result<Self> {
        let path = dir.join(Role::Admin.file_name());
        let admin = match Credential::read(&path)? {
            Some(existing) => existing,
            None => {
                let secret = Credential::generate()?;
                replace(&path, format!("{secret}\n").as_bytes())?;
                Credential::new(secret)
            }
        };
        let reader = Credential::read(&dir.join(Role::Reader.file_name()))?;
        ensure!(
            reader.as_ref().is_none_or(|c| !c.matches(&admin.secret)),
            "Admin and reader tokens must be distinct"
        );
        Ok(Self {
            dir: dir.to_owned(),
            credentials: RwLock::new(Credentials { admin, reader }),
            rotation: Mutex::new(()),
        })
    }

    pub fn rotate(&self, role: Role) -> Result<String> {
        let _guard = self.rotation.lock().unwrap();
        let path = self.dir.join(role.file_name());
        let secret = Credential::generate()?;
        replace_file(&path, format!("{secret}\n").as_bytes())?;
        // Match the visible file before syncing the directory. A late fsync
        // failure must never leave the previous credential active in memory.
        let credential = Credential::new(secret.clone());
        let old = {
            let mut current = self.credentials.write().unwrap();
            match role {
                Role::Admin => Some(std::mem::replace(&mut current.admin, credential)),
                Role::Reader => current.reader.replace(credential),
            }
        };
        if let Some(old) = old {
            old.revoked.cancel();
        }
        sync_parent(&path)?;
        Ok(secret)
    }

    pub fn revoke_reader(&self) -> Result<()> {
        let _guard = self.rotation.lock().unwrap();
        let path = self.dir.join(Role::Reader.file_name());
        if let Err(error) = fs::remove_file(&path)
            && error.kind() != ErrorKind::NotFound
        {
            return Err(error.into());
        }
        let old = self.credentials.write().unwrap().reader.take();
        if let Some(old) = old {
            old.revoked.cancel();
        }
        sync_parent(&path)
    }

    pub(crate) fn admin_session(&self) -> CancellationToken {
        self.credentials.read().unwrap().admin.revoked.clone()
    }

    pub fn reader_enabled(&self) -> bool {
        self.credentials.read().unwrap().reader.is_some()
    }

    // Bind long-lived readers to the exact credential they authenticated with.
    pub fn authorize(&self, supplied: &str) -> Option<(Role, CancellationToken)> {
        let current = self.credentials.read().unwrap();
        if current.admin.matches(supplied) {
            return Some((Role::Admin, current.admin.revoked.clone()));
        }
        let reader = current.reader.as_ref()?;
        reader
            .matches(supplied)
            .then(|| (Role::Reader, reader.revoked.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reader_mode_and_credential_separation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let tokens = Tokens::load(dir.path())?;
        let secret = tokens.rotate(Role::Reader)?;
        let (role, session) = tokens.authorize(&secret).unwrap();
        assert_eq!(role, Role::Reader);
        tokens.rotate(Role::Admin)?;
        assert!(!session.is_cancelled());
        let reader = dir.path().join("reader-token");
        let admin = dir.path().join("token");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{PermissionsExt, symlink};
            assert_eq!(fs::metadata(&reader)?.permissions().mode() & 0o777, 0o600);
            fs::set_permissions(&reader, fs::Permissions::from_mode(0o644))?;
            assert!(Tokens::load(dir.path())?.reader_enabled());
            assert_eq!(fs::metadata(&reader)?.permissions().mode() & 0o777, 0o600);
            fs::remove_file(&reader)?;
            symlink(&admin, &reader)?;
            assert!(Tokens::load(dir.path()).is_err());
            fs::remove_file(&reader)?;
        }
        fs::copy(&admin, &reader)?;
        assert!(Tokens::load(dir.path()).is_err());
        Ok(())
    }

    #[test]
    fn single_owner_and_private_token() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("state");
        let guard = lock(&dir)?;
        assert!(lock(&dir).is_err());
        let token = Tokens::load(&dir)?;
        let secret = token.rotate(Role::Admin)?;
        let (role, session) = token.authorize(&secret).unwrap();
        assert_eq!(role, Role::Admin);
        assert!(Tokens::load(&dir)?.authorize(&secret).is_some());
        token.rotate(Role::Admin)?;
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
