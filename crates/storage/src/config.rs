use crate::{
    Result, SnapshotRepository, StorageError,
    backend::{Backend, BackendConfig},
    cache::DiskCache,
    crypto::RootKey,
    resolver::{ChunkResolver, PeerConfig, ResolverOptions},
};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, sync::Arc, time::Duration};
use zeroize::Zeroize;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    pub durable: BackendConfig,
    pub express: Option<BackendConfig>,
    pub root_key_file: PathBuf,
    pub cache_directory: PathBuf,
    pub memory_cache_bytes: u64,
    pub disk_cache_bytes: u64,
    pub disk_cache_entries: u32,
    pub manifest_cache_entries: u64,
    pub concurrent_fetches: usize,
    pub timeout_ms: u64,
    pub peers: Vec<PeerConfig>,
}
impl StorageConfig {
    pub async fn open(&self) -> Result<SnapshotRepository> {
        if self.timeout_ms == 0 || self.timeout_ms > 300_000 {
            return Err(StorageError::Configuration(
                "storage timeout must be within 1..=300000 ms".into(),
            ));
        }
        let metadata = tokio::fs::metadata(&self.root_key_file).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(StorageError::Configuration(
                    "root key file must not be accessible to group or other users".into(),
                ));
            }
        }
        if metadata.len() > 128 {
            return Err(StorageError::Configuration(
                "root key file is too large".into(),
            ));
        }
        let mut encoded = tokio::fs::read_to_string(&self.root_key_file).await?;
        let parsed = RootKey::from_hex(&encoded);
        encoded.zeroize();
        let keys = Arc::new(parsed?);
        let timeout = Duration::from_millis(self.timeout_ms);
        let durable = Backend::from_config(&self.durable, timeout).await?;
        let express = match &self.express {
            Some(config) => Some(Backend::from_config(config, timeout).await?),
            None => None,
        };
        let disk = Arc::new(
            DiskCache::new(
                self.cache_directory.clone(),
                self.disk_cache_bytes,
                self.disk_cache_entries,
            )
            .await?,
        );
        let resolver = Arc::new(
            ChunkResolver::new(
                durable,
                keys,
                disk,
                ResolverOptions {
                    memory_bytes: self.memory_cache_bytes,
                    concurrent_fetches: self.concurrent_fetches,
                    deadline: timeout,
                    peers: self.peers.clone(),
                    express,
                },
            )
            .await?,
        );
        SnapshotRepository::new(resolver, self.manifest_cache_entries)
    }
}
