//! Versioned contracts shared by the control plane, hosts, guests, and storage.
pub mod identity;
pub mod manifest;
pub mod placement;
pub mod policy;
pub mod protocol;
pub mod state;

pub use identity::{ChunkId, HostId, SandboxId, SnapshotId, TenantId};

pub const API_VERSION: u32 = 1;
pub const CHUNK_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum ContractError {
    #[error("invalid {field}: {reason}")]
    Invalid { field: &'static str, reason: String },
    #[error("unsupported {kind} version {version}")]
    Version { kind: &'static str, version: u32 },
    #[error("operation {operation} is not allowed in state {state}")]
    State {
        operation: &'static str,
        state: String,
    },
    #[error("capacity exhausted: {0}")]
    Capacity(&'static str),
}

pub fn invalid(field: &'static str, reason: impl Into<String>) -> ContractError {
    ContractError::Invalid {
        field,
        reason: reason.into(),
    }
}
