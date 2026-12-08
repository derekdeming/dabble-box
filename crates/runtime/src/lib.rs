//! Shared I/O framing and Linux-specific execution adapters.
#[cfg(feature = "host")]
pub mod config;
pub mod framing;
#[cfg(feature = "host")]
pub mod guest_client;
pub mod process;
#[cfg(feature = "host")]
pub mod vmm;

#[cfg(all(target_os = "linux", feature = "host"))]
pub mod linux;

pub type Result<T> = std::result::Result<T, RuntimeError>;
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error(transparent)]
    Contract(#[from] dabblebox_core::ContractError),
    #[cfg(feature = "host")]
    #[error(transparent)]
    Storage(#[from] dabblebox_storage::StorageError),
    #[error("runtime I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid runtime protocol: {0}")]
    Protocol(String),
    #[error("runtime operation exceeded its deadline")]
    Deadline,
    #[error("runtime request cancelled")]
    Cancelled,
    #[error("Firecracker returned HTTP {0}")]
    Vmm(u16),
    #[cfg(feature = "host")]
    #[error("Firecracker transport failed")]
    Http(#[source] reqwest::Error),
    #[error("child process failed: {0}")]
    Child(String),
    #[error("invalid runtime configuration: {0}")]
    Configuration(String),
    #[error("Linux kernel feature is unavailable: {0}")]
    Unsupported(&'static str),
    #[error("runtime worker stopped")]
    Worker,
    #[error("invalid serialized runtime data")]
    Encoding(#[from] serde_json::Error),
}

pub fn unix_ms() -> Result<u64> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| RuntimeError::Configuration("system clock is before the Unix epoch".into()))?;
    u64::try_from(elapsed.as_millis())
        .map_err(|_| RuntimeError::Configuration("system clock overflow".into()))
}
