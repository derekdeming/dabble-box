use dabblebox_runtime::{Result, RuntimeError};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    },
    path::Path,
};

/// The lock remains open until every VM and worker has shut down.
pub struct HostOwnership {
    _lock: File,
    pub generation: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Generation {
    version: u32,
    value: u64,
}
impl HostOwnership {
    pub fn acquire(root: &Path) -> Result<Self> {
        if !root.is_absolute() || root.components().count() < 3 {
            return Err(RuntimeError::Configuration(
                "use a dedicated absolute host directory".into(),
            ));
        }
        if !root.exists() {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(root)?;
        }
        let metadata = std::fs::symlink_metadata(root)?;
        if !metadata.is_dir()
            || metadata.uid() != unsafe { libc::geteuid() }
            || metadata.permissions().mode() & 0o077 != 0
            || root.canonicalize()? != root
        {
            return Err(RuntimeError::Configuration("host directory must be private, owned by the daemon, and contain no symlink components".into()));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(root.join("host.lock"))?;
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(RuntimeError::Configuration(
                "host directory is already in use".into(),
            ));
        }
        let path = root.join("generation.json");
        let value = if path.exists() {
            if std::fs::symlink_metadata(&path)?.len() > 1024 {
                return Err(RuntimeError::Configuration(
                    "invalid host generation".into(),
                ));
            }
            let saved: Generation = serde_json::from_slice(&std::fs::read(&path)?)?;
            if saved.version != 1 {
                return Err(RuntimeError::Configuration(
                    "unsupported host generation format".into(),
                ));
            }
            saved.value.checked_add(1).ok_or(RuntimeError::Worker)?
        } else {
            1
        };
        let temporary = root.join(format!("generation.{}.partial", uuid::Uuid::new_v4()));
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)?;
        use std::io::Write;
        file.write_all(&serde_json::to_vec(&Generation { version: 1, value })?)?;
        file.sync_all()?;
        std::fs::rename(temporary, path)?;
        File::open(root)?.sync_all()?;
        Ok(Self {
            _lock: lock,
            generation: value,
        })
    }
}
