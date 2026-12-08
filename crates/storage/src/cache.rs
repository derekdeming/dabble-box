use crate::{Result, StorageError, crypto::ENVELOPE_OVERHEAD};
use bytes::Bytes;
use dabblebox_core::{CHUNK_BYTES, ChunkId, TenantId, placement::CacheSketch};
use moka::future::Cache;
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ChunkKey {
    pub tenant: TenantId,
    pub id: ChunkId,
}

#[derive(Clone)]
struct CachedFile {
    path: PathBuf,
    weight: u32,
}

pub struct DiskCache {
    root: PathBuf,
    entries: Cache<ChunkKey, CachedFile>,
    healthy: Arc<AtomicBool>,
    minimum_weight: u32,
    writes: tokio::sync::Semaphore,
}

impl DiskCache {
    pub async fn new(root: PathBuf, capacity_bytes: u64, maximum_entries: u32) -> Result<Self> {
        if capacity_bytes < (CHUNK_BYTES + ENVELOPE_OVERHEAD) as u64 || maximum_entries == 0 {
            return Err(StorageError::Configuration(
                "disk cache must fit a chunk and have a positive entry limit".into(),
            ));
        }
        let minimum_weight = u32::try_from(capacity_bytes.div_ceil(u64::from(maximum_entries)))
            .map_err(|_| {
                StorageError::Configuration("disk cache entry budget is too large".into())
            })?;
        tokio::fs::create_dir_all(&root).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).await?;
        }
        let healthy = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&healthy);
        let entries = Cache::builder()
            .max_capacity(capacity_bytes)
            .weigher(|_: &ChunkKey, value: &CachedFile| value.weight)
            .async_eviction_listener(move |_: Arc<ChunkKey>, value: CachedFile, _| {
                let flag = Arc::clone(&flag);
                Box::pin(async move {
                    if let Err(error) = tokio::fs::remove_file(&value.path).await {
                        if error.kind() != std::io::ErrorKind::NotFound {
                            flag.store(false, Ordering::Release);
                            tracing::warn!("disk cache eviction failed; cache writes disabled");
                        }
                    }
                })
            })
            .build();
        let cache = Self {
            root,
            entries,
            healthy,
            minimum_weight,
            writes: tokio::sync::Semaphore::new(4),
        };
        cache.restore_index(maximum_entries).await?;
        Ok(cache)
    }

    async fn restore_index(&self, maximum_entries: u32) -> Result<()> {
        let mut tenants = tokio::fs::read_dir(&self.root).await?;
        let mut count = 0_u32;
        while let Some(directory) = tenants.next_entry().await? {
            if !directory.file_type().await?.is_dir() {
                return Err(StorageError::Integrity("unexpected disk cache entry"));
            }
            let tenant: TenantId = directory.file_name().to_string_lossy().parse()?;
            let mut files = tokio::fs::read_dir(directory.path()).await?;
            while let Some(file) = files.next_entry().await? {
                count = count
                    .checked_add(1)
                    .ok_or(StorageError::Integrity("cache entry count"))?;
                if count > maximum_entries.saturating_add(16) {
                    return Err(StorageError::Configuration(
                        "disk cache contains more entries than configured".into(),
                    ));
                }
                if !file.file_type().await?.is_file() {
                    return Err(StorageError::Integrity(
                        "cache entry must be a regular file",
                    ));
                }
                let name = file.file_name().to_string_lossy().into_owned();
                let Some((id, suffix)) = name.split_once('.') else {
                    return Err(StorageError::Integrity("cache filename"));
                };
                let id: ChunkId = id.parse()?;
                if suffix.ends_with(".partial") {
                    tokio::fs::remove_file(file.path()).await?;
                    continue;
                }
                let Some(uuid) = suffix.strip_suffix(".chunk") else {
                    return Err(StorageError::Integrity("cache filename"));
                };
                Uuid::parse_str(uuid)
                    .map_err(|_| StorageError::Integrity("cache file generation"))?;
                let size = file.metadata().await?.len();
                if size > (CHUNK_BYTES + ENVELOPE_OVERHEAD) as u64 {
                    return Err(StorageError::Integrity("cache file size"));
                }
                let entry = CachedFile {
                    path: file.path(),
                    weight: (size as u32).max(self.minimum_weight),
                };
                self.entries
                    .insert(
                        ChunkKey {
                            tenant: tenant.clone(),
                            id,
                        },
                        entry,
                    )
                    .await;
                self.entries.run_pending_tasks().await;
            }
        }
        Ok(())
    }

    pub async fn read(&self, key: &ChunkKey) -> Result<Option<Bytes>> {
        let Some(entry) = self.entries.get(key).await else {
            return Ok(None);
        };
        // Eviction may unlink before open. That is an ordinary cache miss.
        let file = match tokio::fs::File::open(&entry.path).await {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let max = CHUNK_BYTES + ENVELOPE_OVERHEAD;
        if file.metadata().await?.len() > max as u64 {
            return Err(StorageError::Integrity("cache file size"));
        }
        use tokio::io::AsyncReadExt;
        let mut data = Vec::new();
        file.take(max as u64 + 1).read_to_end(&mut data).await?;
        if data.len() > max {
            return Err(StorageError::Integrity("cache file size"));
        }
        Ok(Some(Bytes::from(data)))
    }

    pub async fn insert(&self, key: ChunkKey, data: Bytes) -> Result<()> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(StorageError::Configuration(
                "disk cache eviction is unhealthy".into(),
            ));
        }
        if data.len() > CHUNK_BYTES + ENVELOPE_OVERHEAD {
            return Err(StorageError::Integrity("cache write size"));
        }
        let _permit = self
            .writes
            .acquire()
            .await
            .map_err(|_| StorageError::Worker)?;
        if self.entries.contains_key(&key) {
            return Ok(());
        }
        let directory = self.root.join(key.tenant.as_str());
        tokio::fs::create_dir_all(&directory).await?;
        let stem = format!("{}.{}", key.id, Uuid::new_v4());
        let temporary = directory.join(format!("{stem}.partial"));
        let path = directory.join(format!("{stem}.chunk"));
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .await?;
        file.write_all(&data).await?;
        file.flush().await?;
        drop(file);
        tokio::fs::rename(&temporary, &path).await?;
        self.entries
            .insert(
                key,
                CachedFile {
                    path,
                    weight: (data.len() as u32).max(self.minimum_weight),
                },
            )
            .await;
        self.entries.run_pending_tasks().await;
        Ok(())
    }
    pub fn sketch(&self, bytes: usize) -> Result<CacheSketch> {
        let mut sketch = CacheSketch::new(bytes)?;
        for (key, _) in self.entries.iter() {
            sketch.insert(key.id);
        }
        Ok(sketch)
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
}
