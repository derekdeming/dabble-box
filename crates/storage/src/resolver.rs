use crate::{
    Result, StorageError,
    backend::Backend,
    cache::{ChunkKey, DiskCache},
    crypto::{ENVELOPE_OVERHEAD, RootKey},
};
use bytes::Bytes;
use dabblebox_core::{CHUNK_BYTES, ChunkId, TenantId, manifest::Artifact};
use futures::StreamExt;
use moka::future::Cache;
use serde::{Deserialize, Serialize};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Semaphore,
};
use tokio_util::task::TaskTracker;

pub const CHUNK_KIND: u8 = 1;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerConfig {
    pub endpoint: String,
    pub token_file: std::path::PathBuf,
}

struct Peer {
    endpoint: String,
    token: String,
}

pub struct ChunkResolver {
    pub durable: Backend,
    pub keys: Arc<RootKey>,
    express: Option<Backend>,
    memory: Cache<ChunkKey, Bytes>,
    disk: Arc<DiskCache>,
    peers: Vec<Peer>,
    http: reqwest::Client,
    requests: Arc<Semaphore>,
    cpu: Arc<Semaphore>,
    jobs: TaskTracker,
    closed: AtomicBool,
    deadline: Duration,
}

pub struct ResolverOptions {
    pub memory_bytes: u64,
    pub concurrent_fetches: usize,
    pub deadline: Duration,
    pub peers: Vec<PeerConfig>,
    pub express: Option<Backend>,
}

impl ChunkResolver {
    pub async fn new(
        durable: Backend,
        keys: Arc<RootKey>,
        disk: Arc<DiskCache>,
        options: ResolverOptions,
    ) -> Result<Self> {
        if options.memory_bytes < CHUNK_BYTES as u64
            || options.concurrent_fetches == 0
            || options.concurrent_fetches > 1024
            || options.deadline.is_zero()
            || options.peers.len() > 8
        {
            return Err(StorageError::Configuration(
                "invalid cache, concurrency, peer, or deadline limits".into(),
            ));
        }
        let mut peers = Vec::new();
        for peer in options.peers {
            validate_endpoint(&peer.endpoint)?;
            let token = tokio::fs::read_to_string(&peer.token_file).await?;
            if token.trim().len() < 32 {
                return Err(StorageError::Configuration(
                    "peer tokens must have at least 32 characters".into(),
                ));
            }
            peers.push(Peer {
                endpoint: peer.endpoint.trim_end_matches('/').into(),
                token: token.trim().into(),
            });
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(options.deadline)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(StorageError::Peer)?;
        Ok(Self {
            durable,
            keys,
            express: options.express,
            memory: Cache::builder()
                .max_capacity(options.memory_bytes)
                .weigher(|_: &ChunkKey, bytes: &Bytes| bytes.len().max(4096) as u32)
                .build(),
            disk,
            peers,
            http,
            requests: Arc::new(Semaphore::new(options.concurrent_fetches)),
            cpu: Arc::new(Semaphore::new(4)),
            jobs: TaskTracker::new(),
            closed: AtomicBool::new(false),
            deadline: options.deadline,
        })
    }

    pub async fn blocking<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        if self.closed.load(Ordering::Acquire) {
            return Err(StorageError::Worker);
        }
        let permit = self
            .cpu
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| StorageError::Worker)?;
        self.jobs
            .spawn_blocking(move || {
                let _permit = permit;
                operation()
            })
            .await
            .map_err(|_| StorageError::Worker)?
    }

    pub fn chunk_path(tenant: &TenantId, id: ChunkId) -> String {
        format!("v1/{tenant}/chunks/{id}")
    }

    pub async fn put_chunk(
        &self,
        tenant: &TenantId,
        plaintext: Bytes,
    ) -> Result<dabblebox_core::manifest::Chunk> {
        if self.closed.load(Ordering::Acquire) {
            return Err(StorageError::Worker);
        }
        tokio::time::timeout(self.deadline, async {
            let _permit = self
                .requests
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| StorageError::Worker)?;
            let count = plaintext.len();
            let key = self.keys.tenant(tenant)?;
            let (id, encoded) = self
                .blocking(move || key.seal(CHUNK_KIND, &plaintext, CHUNK_BYTES))
                .await?;
            let encoded = Bytes::from(encoded);
            self.durable
                .put_immutable(&Self::chunk_path(tenant, id), encoded.clone())
                .await?;
            self.verify_durable(tenant, id, count as u32).await?;
            self.disk
                .insert(
                    ChunkKey {
                        tenant: tenant.clone(),
                        id,
                    },
                    encoded,
                )
                .await?;
            Ok(dabblebox_core::manifest::Chunk {
                id,
                bytes: count as u32,
            })
        })
        .await
        .map_err(|_| StorageError::Deadline)?
    }

    pub async fn verify_durable(
        &self,
        tenant: &TenantId,
        id: ChunkId,
        expected: u32,
    ) -> Result<()> {
        let encoded = self
            .durable
            .read(
                &Self::chunk_path(tenant, id),
                CHUNK_BYTES + ENVELOPE_OVERHEAD,
            )
            .await?
            .ok_or(StorageError::NotFound)?;
        let plaintext = self.decode(tenant, id, encoded).await?;
        if plaintext.len() != expected as usize {
            return Err(StorageError::Integrity("manifest chunk length"));
        }
        Ok(())
    }

    async fn decode(&self, tenant: &TenantId, id: ChunkId, encoded: Bytes) -> Result<Bytes> {
        let key = self.keys.tenant(tenant)?;
        self.blocking(move || {
            key.open(CHUNK_KIND, id, &encoded, CHUNK_BYTES)
                .map(Bytes::from)
        })
        .await
    }

    pub async fn get_chunk(&self, tenant: &TenantId, id: ChunkId) -> Result<Bytes> {
        if self.closed.load(Ordering::Acquire) {
            return Err(StorageError::Worker);
        }
        let key = ChunkKey {
            tenant: tenant.clone(),
            id,
        };
        tokio::time::timeout(
            self.deadline,
            self.memory.try_get_with(key.clone(), async {
                let _permit = self
                    .requests
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| StorageError::Worker)?;
                let (encoded, source) = self.fetch_encoded(&key).await?;
                let plaintext = self.decode(tenant, id, encoded.clone()).await?;
                if source != "disk" {
                    self.disk.insert(key.clone(), encoded.clone()).await?;
                }
                if source == "durable"
                    && let Some(express) = &self.express
                {
                    express
                        .put_immutable(&Self::chunk_path(tenant, id), encoded)
                        .await?;
                }
                tracing::debug!(cache_tier = source, chunk = %id, "verified chunk loaded");
                Ok::<_, StorageError>(plaintext)
            }),
        )
        .await
        .map_err(|_| StorageError::Deadline)?
        .map_err(StorageError::Shared)
    }

    async fn fetch_encoded(&self, key: &ChunkKey) -> Result<(Bytes, &'static str)> {
        if let Some(data) = self.disk.read(key).await? {
            return Ok((data, "disk"));
        }
        for peer in &self.peers {
            let response = self
                .http
                .get(format!(
                    "{}/v1/cache/{}/{}",
                    peer.endpoint, key.tenant, key.id
                ))
                .bearer_auth(&peer.token)
                .send()
                .await
                .map_err(StorageError::Peer)?;
            if response.status() == reqwest::StatusCode::NOT_FOUND {
                continue;
            }
            if !response.status().is_success() {
                return Err(StorageError::PeerStatus(response.status().as_u16()));
            }
            let mut stream = response.bytes_stream();
            let mut data = Vec::new();
            while let Some(part) = stream.next().await {
                let part = part.map_err(StorageError::Peer)?;
                if part.len() > (CHUNK_BYTES + ENVELOPE_OVERHEAD).saturating_sub(data.len()) {
                    return Err(StorageError::Integrity("peer chunk size"));
                }
                data.extend_from_slice(&part);
            }
            return Ok((Bytes::from(data), "peer"));
        }
        let path = Self::chunk_path(&key.tenant, key.id);
        if let Some(express) = &self.express
            && let Some(data) = express.read(&path, CHUNK_BYTES + ENVELOPE_OVERHEAD).await?
        {
            return Ok((data, "express"));
        }
        let data = self
            .durable
            .read(&path, CHUNK_BYTES + ENVELOPE_OVERHEAD)
            .await?
            .ok_or(StorageError::NotFound)?;
        Ok((data, "durable"))
    }

    /// Peer serving never recursively asks another peer or the durable store.
    pub async fn cached_encoded(&self, tenant: &TenantId, id: ChunkId) -> Result<Option<Bytes>> {
        let Some(data) = self
            .disk
            .read(&ChunkKey {
                tenant: tenant.clone(),
                id,
            })
            .await?
        else {
            return Ok(None);
        };
        self.decode(tenant, id, data.clone()).await?;
        Ok(Some(data))
    }
    pub fn cache_sketch(&self) -> Result<dabblebox_core::placement::CacheSketch> {
        self.disk.sketch(512 * 1024)
    }
    pub async fn ingest_file(&self, tenant: &TenantId, path: &std::path::Path) -> Result<Artifact> {
        let mut file = tokio::fs::File::open(path).await?;
        let expected = file.metadata().await?.len();
        if expected == 0 {
            return Err(StorageError::Integrity("empty artifact"));
        }
        let mut chunks = Vec::new();
        let mut total = 0_u64;
        while total < expected {
            let count = (expected - total).min(CHUNK_BYTES as u64) as usize;
            let mut data = vec![0; count];
            file.read_exact(&mut data).await?;
            chunks.push(self.put_chunk(tenant, Bytes::from(data)).await?);
            total += count as u64;
        }
        let mut extra = [0];
        if file.read(&mut extra).await? != 0 {
            return Err(StorageError::Integrity("artifact changed during capture"));
        }
        Ok(Artifact {
            bytes: total,
            chunks,
        })
    }
    pub async fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        self.jobs.close();
        self.jobs.wait().await;
    }
}

pub fn validate_endpoint(endpoint: &str) -> Result<()> {
    let url = reqwest::Url::parse(endpoint)
        .map_err(|_| StorageError::Configuration("invalid endpoint URL".into()))?;
    let local = matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "::1"));
    if url.username() != ""
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (url.scheme() != "https" && !(url.scheme() == "http" && local))
    {
        return Err(StorageError::Configuration(
            "remote endpoints require HTTPS, without embedded credentials".into(),
        ));
    }
    Ok(())
}

#[derive(Clone)]
pub struct ArtifactReader {
    pub tenant: TenantId,
    pub artifact: Arc<Artifact>,
    pub resolver: Arc<ChunkResolver>,
}
impl ArtifactReader {
    pub fn new(tenant: TenantId, artifact: Artifact, resolver: Arc<ChunkResolver>) -> Result<Self> {
        artifact.validate()?;
        Ok(Self {
            tenant,
            artifact: Arc::new(artifact),
            resolver,
        })
    }
    pub async fn read(&self, offset: u64, count: usize) -> Result<Vec<u8>> {
        let end = offset
            .checked_add(count as u64)
            .ok_or(StorageError::Integrity("range overflow"))?;
        if end > self.artifact.bytes || count > CHUNK_BYTES {
            return Err(StorageError::Integrity(
                "read outside artifact or request limit",
            ));
        }
        let mut output = Vec::with_capacity(count);
        let mut position = offset;
        while position < end {
            let index = (position / CHUNK_BYTES as u64) as usize;
            let chunk = self
                .artifact
                .chunks
                .get(index)
                .ok_or(StorageError::Integrity("missing manifest range"))?;
            let data = self.resolver.get_chunk(&self.tenant, chunk.id).await?;
            if data.len() != chunk.bytes as usize {
                return Err(StorageError::Integrity(
                    "chunk length differs from manifest",
                ));
            }
            let start = (position % CHUNK_BYTES as u64) as usize;
            let length = ((end - position) as usize).min(data.len().saturating_sub(start));
            if length == 0 {
                return Err(StorageError::Integrity("empty range inside artifact"));
            }
            output.extend_from_slice(&data[start..start + length]);
            position += length as u64;
        }
        Ok(output)
    }
    pub async fn materialize(&self, path: &std::path::Path) -> Result<()> {
        let mut file = tokio::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .await?;
        let mut offset = 0;
        while offset < self.artifact.bytes {
            let count = (self.artifact.bytes - offset).min(CHUNK_BYTES as u64) as usize;
            file.write_all(&self.read(offset, count).await?).await?;
            offset += count as u64;
        }
        file.sync_all().await?;
        Ok(())
    }
}
