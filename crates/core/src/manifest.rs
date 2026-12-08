use crate::{CHUNK_BYTES, ChunkId, ContractError, SnapshotId, TenantId, invalid};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const MANIFEST_VERSION: u32 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Platform {
    pub architecture: String,
    pub firecracker_version: String,
    pub cpu_fingerprint: String,
    pub cpu_template: Option<String>,
    pub kernel_sha256: String,
    pub guest_protocol: u32,
}

impl Platform {
    pub fn validate(&self) -> Result<(), ContractError> {
        if !matches!(self.architecture.as_str(), "x86_64" | "aarch64") {
            return Err(invalid("architecture", "expected x86_64 or aarch64"));
        }
        if self.firecracker_version.is_empty() {
            return Err(invalid("platform", "VMM version is required"));
        }
        let _: ChunkId = self.cpu_fingerprint.parse()?;
        let _: ChunkId = self.kernel_sha256.parse()?;
        if self.guest_protocol != crate::API_VERSION {
            return Err(ContractError::Version {
                kind: "guest",
                version: self.guest_protocol,
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Chunk {
    pub id: ChunkId,
    pub bytes: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub bytes: u64,
    pub chunks: Vec<Chunk>,
}

impl Artifact {
    pub fn validate(&self) -> Result<(), ContractError> {
        if self.bytes == 0 || self.chunks.is_empty() {
            return Err(invalid(
                "artifact",
                "empty artifacts are not valid VM state",
            ));
        }
        let expected = self.bytes.div_ceil(CHUNK_BYTES as u64);
        if expected != self.chunks.len() as u64 {
            return Err(invalid(
                "artifact",
                "chunk count does not cover its exact length",
            ));
        }
        for (index, chunk) in self.chunks.iter().enumerate() {
            let offset = (index as u64)
                .checked_mul(CHUNK_BYTES as u64)
                .ok_or_else(|| invalid("artifact", "offset overflow"))?;
            let bytes = (self.bytes - offset).min(CHUNK_BYTES as u64);
            if u64::from(chunk.bytes) != bytes {
                return Err(invalid("artifact", "invalid chunk length"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Layer {
    pub name: String,
    pub artifact: Artifact,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRange {
    pub offset: u64,
    pub bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotManifest {
    pub version: u32,
    pub id: SnapshotId,
    pub tenant: TenantId,
    pub created_unix_ms: u64,
    pub platform: Platform,
    pub memory: Artifact,
    pub disk: Artifact,
    pub state: Artifact,
    pub layers: Vec<Layer>,
    pub hot_memory: Vec<MemoryRange>,
    pub parent: Option<SnapshotId>,
    pub vcpus: u8,
    pub memory_mib: u32,
}

impl SnapshotManifest {
    pub fn validate(&self) -> Result<(), ContractError> {
        if self.version != MANIFEST_VERSION {
            return Err(ContractError::Version {
                kind: "manifest",
                version: self.version,
            });
        }
        self.platform.validate()?;
        for artifact in self.artifacts() {
            artifact.validate()?;
        }
        if self.vcpus == 0
            || self.memory_mib == 0
            || self.memory.bytes != u64::from(self.memory_mib) * 1024 * 1024
        {
            return Err(invalid(
                "snapshot",
                "memory length must match its VM configuration",
            ));
        }
        if !self.layers.is_empty() && self.layers.len() != 4 {
            return Err(invalid(
                "layers",
                "layered images have exactly four immutable layers",
            ));
        }
        let mut names = BTreeSet::new();
        for layer in &self.layers {
            if layer.name.is_empty()
                || layer.name.len() > 64
                || !layer
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                || !names.insert(&layer.name)
            {
                return Err(invalid(
                    "layer name",
                    "names must be safe, nonempty, and unique",
                ));
            }
        }
        if self.parent == Some(self.id) {
            return Err(invalid("snapshot", "cannot be its own parent"));
        }
        let mut end = 0;
        for range in &self.hot_memory {
            let next = range
                .offset
                .checked_add(range.bytes)
                .ok_or_else(|| invalid("hot memory", "range overflow"))?;
            if range.bytes == 0 || range.offset < end || next > self.memory.bytes {
                return Err(invalid(
                    "hot memory",
                    "ranges must be ordered, disjoint, and inside memory",
                ));
            }
            end = next;
        }
        Ok(())
    }

    pub fn artifacts(&self) -> impl Iterator<Item = &Artifact> {
        [&self.memory, &self.disk, &self.state]
            .into_iter()
            .chain(self.layers.iter().map(|l| &l.artifact))
    }

    pub fn unique_chunks(&self) -> BTreeSet<ChunkId> {
        self.artifacts()
            .flat_map(|a| a.chunks.iter().map(|c| c.id))
            .collect()
    }
}
