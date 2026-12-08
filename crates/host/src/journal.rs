use dabblebox_core::{
    SandboxId,
    protocol::{CreateSandbox, SandboxView},
};
use dabblebox_runtime::{Result, RuntimeError, config::VmConfig, vmm::Firecracker};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::AsyncWriteExt;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub version: u32,
    pub request: CreateSandbox,
    pub view: SandboxView,
    pub uid: u32,
    pub seed_image: Option<String>,
}
pub struct Journal {
    root: PathBuf,
}
impl Journal {
    pub async fn open(root: &Path) -> Result<Self> {
        let root = root.join("records");
        tokio::fs::create_dir_all(&root).await?;
        Ok(Self { root })
    }
    pub async fn write(&self, record: &Record) -> Result<()> {
        let target = self.root.join(format!("{}.json", record.view.id));
        save_value(&target, record).await
    }
    pub async fn read_all(&self, maximum: usize) -> Result<Vec<Record>> {
        let mut directory = tokio::fs::read_dir(&self.root).await?;
        let mut records = Vec::new();
        while let Some(entry) = directory.next_entry().await? {
            if !entry.file_type().await?.is_file() {
                return Err(RuntimeError::Configuration(
                    "journal entries must be regular files".into(),
                ));
            }
            let path = entry.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "partial")
            {
                tokio::fs::remove_file(path).await?;
                continue;
            }
            if path.extension().is_none_or(|extension| extension != "json") {
                return Err(RuntimeError::Configuration(
                    "unexpected journal entry".into(),
                ));
            }
            if records.len() >= maximum || entry.metadata().await?.len() > 64 * 1024 {
                return Err(RuntimeError::Configuration(
                    "journal exceeds configured bounds".into(),
                ));
            }
            let record: Record = serde_json::from_slice(&tokio::fs::read(&path).await?)?;
            let id: SandboxId = path
                .file_stem()
                .and_then(|name| name.to_str())
                .ok_or(RuntimeError::Worker)?
                .parse()
                .map_err(|_| {
                    RuntimeError::Configuration("journal filename is not a sandbox identity".into())
                })?;
            if record.version != 1 || record.view.id != id || record.request.id != id {
                return Err(RuntimeError::Configuration(
                    "journal identity or format mismatch".into(),
                ));
            }
            records.push(record);
        }
        Ok(records)
    }
}

pub async fn discard_uncertain(config: &VmConfig, record: &Record) -> Result<()> {
    dabblebox_core::policy::relative_path(&config.cgroup_parent)?;
    let group = Path::new("/sys/fs/cgroup")
        .join(&config.cgroup_parent)
        .join(record.view.id.to_string());
    if tokio::fs::try_exists(&group).await? {
        tokio::fs::write(group.join("cgroup.kill"), "1").await?;
        let until = tokio::time::Instant::now() + Duration::from_millis(config.shutdown_timeout_ms);
        loop {
            let events = tokio::fs::read_to_string(group.join("cgroup.events")).await?;
            if events.lines().any(|line| line == "populated 0") {
                break;
            }
            if tokio::time::Instant::now() >= until {
                return Err(RuntimeError::Deadline);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::fs::remove_dir(&group).await?;
    }
    let jail = Firecracker::jail_root(
        &config.root.join("jails"),
        &config.firecracker,
        record.view.id,
    )?;
    let mounts = tokio::fs::read_to_string("/proc/self/mountinfo").await?;
    let mut owned = mounts
        .lines()
        .filter_map(|line| line.split_whitespace().nth(4))
        .map(|path| {
            path.replace("\\040", " ")
                .replace("\\011", "\t")
                .replace("\\012", "\n")
                .replace("\\134", "\\")
        })
        .map(PathBuf::from)
        .filter(|path| path.starts_with(&jail))
        .collect::<Vec<_>>();
    owned.sort_by_key(|path| std::cmp::Reverse(path.components().count()));
    for path in owned {
        tokio::task::spawn_blocking(move || dabblebox_runtime::linux::filesystem::unmount(&path))
            .await
            .map_err(|_| RuntimeError::Worker)??;
    }
    if tokio::fs::try_exists(&jail).await? {
        tokio::fs::remove_dir_all(jail.parent().ok_or(RuntimeError::Worker)?).await?;
    }
    Ok(())
}

/// Atomic replacement, including directory durability, shared by records and snapshot jobs.
pub async fn save_value(path: &Path, value: &impl Serialize) -> Result<()> {
    let root = path.parent().ok_or(RuntimeError::Worker)?;
    let temporary = root.join(format!("{}.partial", uuid::Uuid::new_v4()));
    let data = serde_json::to_vec(value)?;
    let mut file = tokio::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .await?;
    file.write_all(&data).await?;
    file.sync_all().await?;
    drop(file);
    tokio::fs::rename(&temporary, path).await?;
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || std::fs::File::open(root)?.sync_all())
        .await
        .map_err(|_| RuntimeError::Worker)??;
    Ok(())
}
