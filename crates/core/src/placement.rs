use crate::{
    ChunkId, ContractError, HostId, invalid,
    manifest::{Platform, SnapshotManifest},
    policy::Resources,
};
use serde::{Deserialize, Serialize};

/// A bounded cache inventory. False positives affect placement estimates, never data correctness.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheSketch {
    #[serde(with = "crate::protocol::base64_bytes")]
    pub bits: Vec<u8>,
}
impl CacheSketch {
    pub fn new(bytes: usize) -> Result<Self, ContractError> {
        if !(1024..=1024 * 1024).contains(&bytes) {
            return Err(invalid(
                "cache sketch",
                "size must be between 1 KiB and 1 MiB",
            ));
        }
        Ok(Self {
            bits: vec![0; bytes],
        })
    }
    pub fn validate(&self) -> Result<(), ContractError> {
        if !(1024..=1024 * 1024).contains(&self.bits.len()) {
            return Err(invalid("cache sketch", "invalid size"));
        }
        Ok(())
    }
    fn indexes(&self, id: ChunkId) -> impl Iterator<Item = usize> + use<> {
        let mut left = [0; 8];
        let mut right = [0; 8];
        left.copy_from_slice(&id.0[..8]);
        right.copy_from_slice(&id.0[8..16]);
        let a = u64::from_le_bytes(left);
        let b = u64::from_le_bytes(right) | 1;
        let count = (self.bits.len() * 8) as u64;
        (0..7_u64).map(move |i| (a.wrapping_add(i.wrapping_mul(b)) % count.max(1)) as usize)
    }
    pub fn insert(&mut self, id: ChunkId) {
        if self.bits.is_empty() {
            return;
        }
        for bit in self.indexes(id) {
            self.bits[bit / 8] |= 1 << (bit % 8);
        }
    }
    pub fn contains(&self, id: ChunkId) -> bool {
        !self.bits.is_empty()
            && self
                .indexes(id)
                .all(|bit| self.bits[bit / 8] & (1 << (bit % 8)) != 0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capacity {
    pub vcpus: u32,
    pub memory_mib: u64,
    pub scratch_bytes: u64,
}
impl Capacity {
    pub fn fits(&self, wanted: Resources) -> bool {
        self.vcpus >= u32::from(wanted.vcpus)
            && self.memory_mib >= u64::from(wanted.memory_mib)
            && self.scratch_bytes >= wanted.scratch_bytes
    }
    pub fn reserve(&mut self, wanted: Resources) -> Result<(), ContractError> {
        wanted.validate()?;
        if !self.fits(wanted) {
            return Err(ContractError::Capacity("host resources"));
        }
        self.vcpus -= u32::from(wanted.vcpus);
        self.memory_mib -= u64::from(wanted.memory_mib);
        self.scratch_bytes -= wanted.scratch_bytes;
        Ok(())
    }
    pub fn release(&mut self, released: Resources) -> Result<(), ContractError> {
        let vcpus = self
            .vcpus
            .checked_add(u32::from(released.vcpus))
            .ok_or_else(|| invalid("capacity", "CPU overflow"))?;
        let memory_mib = self
            .memory_mib
            .checked_add(u64::from(released.memory_mib))
            .ok_or_else(|| invalid("capacity", "memory overflow"))?;
        let scratch_bytes = self
            .scratch_bytes
            .checked_add(released.scratch_bytes)
            .ok_or_else(|| invalid("capacity", "disk overflow"))?;
        *self = Self {
            vcpus,
            memory_mib,
            scratch_bytes,
        };
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostReport {
    pub id: HostId,
    pub endpoint: String,
    pub platform: Platform,
    pub available: Capacity,
    pub cache: CacheSketch,
    pub fetch_bytes_per_second: u64,
    pub busy_penalty_ms: u64,
    pub draining: bool,
    pub allocations: Vec<crate::SandboxId>,
    pub boot_id: uuid::Uuid,
    pub boot_generation: u64,
    pub sequence: u64,
}
pub struct PlacementCandidate<'a> {
    pub host: &'a HostReport,
    pub available: Capacity,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Placement {
    pub host: HostId,
    pub estimated_ms: u64,
    pub missing_bytes: u64,
}

pub fn choose_host<'a>(
    hosts: impl IntoIterator<Item = PlacementCandidate<'a>>,
    snapshot: &SnapshotManifest,
    wanted: Resources,
) -> Result<Placement, ContractError> {
    snapshot.validate()?;
    wanted.validate()?;
    let mut chunks = std::collections::BTreeMap::new();
    for artifact in snapshot.artifacts() {
        for chunk in &artifact.chunks {
            chunks.insert(chunk.id, chunk.bytes);
        }
    }
    let mut best = None;
    for candidate in hosts {
        let host = candidate.host;
        host.cache.validate()?;
        if host.draining
            || !candidate.available.fits(wanted)
            || host.platform != snapshot.platform
            || host.fetch_bytes_per_second == 0
        {
            continue;
        }
        let missing = chunks
            .iter()
            .filter(|(id, _)| !host.cache.contains(**id))
            .map(|(_, bytes)| u64::from(*bytes))
            .sum::<u64>();
        let transfer =
            (u128::from(missing) * 1000).div_ceil(u128::from(host.fetch_bytes_per_second));
        let score = u64::try_from(transfer + u128::from(host.busy_penalty_ms))
            .map_err(|_| invalid("placement", "cost overflow"))?;
        let candidate = Placement {
            host: host.id,
            estimated_ms: score,
            missing_bytes: missing,
        };
        if best.is_none_or(|current: Placement| {
            (candidate.estimated_ms, candidate.host) < (current.estimated_ms, current.host)
        }) {
            best = Some(candidate);
        }
    }
    best.ok_or(ContractError::Capacity(
        "no healthy compatible host has room",
    ))
}
