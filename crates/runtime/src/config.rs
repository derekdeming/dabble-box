use crate::{Result, RuntimeError};
use dabblebox_core::{HostId, manifest::Platform, placement::Capacity};
use dabblebox_storage::config::StorageConfig;
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, path::PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    pub host_id: HostId,
    pub listen: SocketAddr,
    pub advertised_url: String,
    pub api_token_file: PathBuf,
    pub peer_token_file: PathBuf,
    pub tls: Option<TlsConfig>,
    pub storage: StorageConfig,
    pub runtime: VmConfig,
    pub capacity: Capacity,
    pub maximum_sandboxes: usize,
    pub maximum_requests: usize,
    pub maximum_records: usize,
    pub maximum_snapshot_jobs: usize,
    pub maximum_snapshot_bytes: u64,
    pub fetch_bytes_per_second: u64,
    pub busy_penalty_per_vcpu_ms: u64,
    pub request_timeout_ms: u64,
    pub snapshot_timeout_ms: u64,
    pub control_plane: Option<ControlConnection>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlConnection {
    pub endpoint: String,
    pub token_file: PathBuf,
    pub heartbeat_seconds: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VmConfig {
    pub root: PathBuf,
    pub firecracker: PathBuf,
    pub jailer: PathBuf,
    pub kernel: PathBuf,
    pub platform: Platform,
    pub cgroup_parent: String,
    pub uid_start: u32,
    pub startup_timeout_ms: u64,
    pub shutdown_timeout_ms: u64,
    pub proxy_connections: usize,
    pub proxy_timeout_ms: u64,
}
impl HostConfig {
    pub fn validate(&self) -> Result<()> {
        if !self.listen.ip().is_loopback() && self.tls.is_none() {
            return Err(RuntimeError::Configuration(
                "non-loopback listeners require TLS".into(),
            ));
        }
        dabblebox_storage::resolver::validate_endpoint(&self.advertised_url)?;
        self.runtime.platform.validate()?;
        if self.maximum_sandboxes == 0
            || self.maximum_sandboxes > 65536
            || self.maximum_requests == 0
            || self.maximum_requests > 65536
            || self.request_timeout_ms == 0
            || self.snapshot_timeout_ms == 0
            || self.runtime.startup_timeout_ms == 0
            || self.runtime.shutdown_timeout_ms == 0
            || self.request_timeout_ms > 7_200_000
            || self.snapshot_timeout_ms > 7_200_000
            || self.runtime.startup_timeout_ms > 300_000
            || self.runtime.shutdown_timeout_ms > 60_000
            || self.maximum_sandboxes > 8192
            || self.maximum_snapshot_bytes == 0
        {
            return Err(RuntimeError::Configuration(
                "host limits and deadlines must be positive and bounded".into(),
            ));
        }
        if !self.runtime.root.is_absolute()
            || self.runtime.uid_start < 10000
            || self
                .runtime
                .uid_start
                .checked_add(self.maximum_sandboxes as u32)
                .is_none()
        {
            return Err(RuntimeError::Configuration(
                "use an absolute state root and a dedicated UID range".into(),
            ));
        }
        if let Some(control) = &self.control_plane {
            dabblebox_storage::resolver::validate_endpoint(&control.endpoint)?;
            if !(1..=60).contains(&control.heartbeat_seconds) {
                return Err(RuntimeError::Configuration(
                    "heartbeat must be within 1..=60 seconds".into(),
                ));
            }
        }
        Ok(())
    }
}
