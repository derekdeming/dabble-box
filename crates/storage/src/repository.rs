use crate::{Result, StorageError, crypto::ENVELOPE_OVERHEAD, resolver::ChunkResolver};
use bytes::Bytes;
use dabblebox_core::{
    ChunkId, MAX_MANIFEST_BYTES, SnapshotId, TenantId,
    manifest::{MANIFEST_VERSION, SnapshotManifest},
};
use futures::{StreamExt, TryStreamExt};
use moka::future::Cache;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const MANIFEST_KIND: u8 = 2;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadyBody {
    version: u32,
    tenant: TenantId,
    snapshot: SnapshotId,
    manifest: ChunkId,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadyRecord {
    body: ReadyBody,
    #[serde(with = "dabblebox_core::protocol::base64_bytes")]
    tag: Vec<u8>,
}

#[derive(Clone)]
pub struct SnapshotRepository {
    pub chunks: Arc<ChunkResolver>,
    manifests: Cache<(TenantId, SnapshotId), Arc<SnapshotManifest>>,
}
impl SnapshotRepository {
    pub fn new(chunks: Arc<ChunkResolver>, maximum_manifests: u64) -> Result<Self> {
        if maximum_manifests == 0 || maximum_manifests > 100_000 {
            return Err(StorageError::Configuration(
                "manifest cache count must be within 1..=100000".into(),
            ));
        }
        Ok(Self {
            chunks,
            manifests: Cache::new(maximum_manifests),
        })
    }
    pub fn prefix(tenant: &TenantId, id: SnapshotId) -> String {
        format!("v1/{tenant}/snapshots/{id}")
    }

    /// All referenced durable chunks are verified before either publication record is written.
    pub async fn publish(&self, manifest: SnapshotManifest) -> Result<()> {
        manifest.validate()?;
        let bytes = serde_json::to_vec(&manifest)?;
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(StorageError::Integrity("manifest size"));
        }
        let mut chunks = std::collections::BTreeMap::new();
        for artifact in manifest.artifacts() {
            for chunk in &artifact.chunks {
                if let Some(previous) = chunks.insert(chunk.id, chunk.bytes) {
                    if previous != chunk.bytes {
                        return Err(StorageError::Integrity("conflicting chunk lengths"));
                    }
                }
            }
        }
        futures::stream::iter(chunks)
            .map(|(id, bytes)| self.chunks.verify_durable(&manifest.tenant, id, bytes))
            .buffer_unordered(4)
            .try_collect::<Vec<_>>()
            .await?;
        let key = self.chunks.keys.tenant(&manifest.tenant)?;
        let (manifest_id, encrypted) = self
            .chunks
            .blocking(move || key.seal(MANIFEST_KIND, &bytes, MAX_MANIFEST_BYTES))
            .await?;
        let prefix = Self::prefix(&manifest.tenant, manifest.id);
        self.chunks
            .durable
            .put_immutable(&format!("{prefix}/manifest"), Bytes::from(encrypted))
            .await?;
        let body = ReadyBody {
            version: MANIFEST_VERSION,
            tenant: manifest.tenant.clone(),
            snapshot: manifest.id,
            manifest: manifest_id,
        };
        let tag = self
            .chunks
            .keys
            .tenant(&manifest.tenant)?
            .sign(&serde_json::to_vec(&body)?)?;
        self.chunks
            .durable
            .put_immutable(
                &format!("{prefix}/READY"),
                Bytes::from(serde_json::to_vec(&ReadyRecord { body, tag })?),
            )
            .await?;
        self.manifests
            .insert((manifest.tenant.clone(), manifest.id), Arc::new(manifest))
            .await;
        Ok(())
    }

    pub async fn load(&self, tenant: &TenantId, id: SnapshotId) -> Result<Arc<SnapshotManifest>> {
        self.manifests
            .try_get_with((tenant.clone(), id), async {
                let prefix = Self::prefix(tenant, id);
                let bytes = self
                    .chunks
                    .durable
                    .read(&format!("{prefix}/READY"), 4096)
                    .await?
                    .ok_or(StorageError::NotFound)?;
                let ready: ReadyRecord = serde_json::from_slice(&bytes)?;
                if ready.body.version != MANIFEST_VERSION
                    || ready.body.tenant != *tenant
                    || ready.body.snapshot != id
                {
                    return Err(StorageError::Integrity("READY identity"));
                }
                let key = self.chunks.keys.tenant(tenant)?;
                key.verify(&serde_json::to_vec(&ready.body)?, &ready.tag)?;
                let encoded = self
                    .chunks
                    .durable
                    .read(
                        &format!("{prefix}/manifest"),
                        MAX_MANIFEST_BYTES + ENVELOPE_OVERHEAD,
                    )
                    .await?
                    .ok_or(StorageError::NotFound)?;
                let plaintext = self
                    .chunks
                    .blocking(move || {
                        key.open(
                            MANIFEST_KIND,
                            ready.body.manifest,
                            &encoded,
                            MAX_MANIFEST_BYTES,
                        )
                    })
                    .await?;
                let manifest: SnapshotManifest = serde_json::from_slice(&plaintext)?;
                manifest.validate()?;
                if manifest.tenant != *tenant || manifest.id != id {
                    return Err(StorageError::Integrity("manifest identity"));
                }
                Ok::<_, StorageError>(Arc::new(manifest))
            })
            .await
            .map_err(StorageError::Shared)
    }
}
