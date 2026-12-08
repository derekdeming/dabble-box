use crate::{
    API_VERSION, ContractError, HostId, SandboxId, SnapshotId, TenantId, invalid,
    policy::{EgressPolicy, Resources, relative_path},
    state::SandboxState,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

pub const GUEST_PORT: u32 = 5200;
pub const PROXY_PORT: u32 = 5201;
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

pub mod base64_bytes {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        STANDARD
            .decode(String::deserialize(deserializer)?)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecRequest {
    pub argv: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub directory: String,
    pub timeout_ms: u64,
    pub output_bytes: usize,
}
impl ExecRequest {
    pub fn validate(&self) -> Result<(), ContractError> {
        if self.argv.is_empty()
            || self.argv.len() > 256
            || self
                .argv
                .iter()
                .any(|v| v.is_empty() || v.len() > 32 * 1024 || v.as_bytes().contains(&0))
        {
            return Err(invalid("argv", "invalid or oversized arguments"));
        }
        if self.env.len() > 128
            || self.env.iter().any(|(k, v)| {
                k.is_empty()
                    || k.len() > 256
                    || !k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    || v.len() > 32 * 1024
                    || v.as_bytes().contains(&0)
            })
        {
            return Err(invalid("environment", "invalid or oversized environment"));
        }
        relative_path(&self.directory)?;
        if self.timeout_ms == 0
            || self.timeout_ms > 60 * 60 * 1000
            || self.output_bytes == 0
            || self.output_bytes > 2 * 1024 * 1024
        {
            return Err(invalid(
                "execution limits",
                "timeout must be within one hour and output within 2 MiB",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecResult {
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub output_limited: bool,
    #[serde(with = "base64_bytes")]
    pub stdout: Vec<u8>,
    #[serde(with = "base64_bytes")]
    pub stderr: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub sandbox: SandboxId,
    pub generation: u64,
    pub machine_id: Uuid,
    pub unix_ms: u64,
    #[serde(with = "base64_bytes")]
    pub entropy: Vec<u8>,
}
impl Identity {
    pub fn validate(&self) -> Result<(), ContractError> {
        if self.generation == 0 || self.unix_ms == 0 || self.entropy.len() != 32 {
            return Err(invalid(
                "restore identity",
                "positive generation/time and exactly 32 entropy bytes required",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestOperation {
    Reidentify {
        identity: Identity,
    },
    Execute {
        request: ExecRequest,
    },
    ReadFile {
        path: String,
        max_bytes: usize,
    },
    WriteFile {
        path: String,
        #[serde(with = "base64_bytes")]
        data: Vec<u8>,
    },
    Quiesce {
        operation_id: Uuid,
    },
    ContinueOriginal {
        operation_id: Uuid,
    },
    Release {
        sandbox: SandboxId,
        generation: u64,
    },
    Status,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestRequest {
    pub version: u32,
    pub request_id: Uuid,
    pub operation: GuestOperation,
}
impl GuestRequest {
    pub fn new(operation: GuestOperation) -> Self {
        Self {
            version: API_VERSION,
            request_id: Uuid::new_v4(),
            operation,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestReply {
    Acknowledged,
    Execution {
        output: ExecResult,
    },
    File {
        #[serde(with = "base64_bytes")]
        data: Vec<u8>,
    },
    Status {
        ready: bool,
        active_commands: usize,
    },
    Error {
        code: String,
        message: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestResponse {
    pub version: u32,
    pub request_id: Uuid,
    pub reply: GuestReply,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSandbox {
    pub id: SandboxId,
    pub tenant: TenantId,
    pub snapshot: SnapshotId,
    pub resources: Resources,
    pub egress: EgressPolicy,
    pub lifetime_seconds: u64,
}
impl CreateSandbox {
    pub fn validate(&self) -> Result<(), ContractError> {
        self.resources.validate()?;
        self.egress.validate()?;
        if self.lifetime_seconds == 0 || self.lifetime_seconds > 7 * 24 * 3600 {
            return Err(invalid(
                "lifetime",
                "must be positive and at most seven days",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxView {
    pub id: SandboxId,
    pub host: HostId,
    pub tenant: TenantId,
    pub snapshot: SnapshotId,
    pub state: SandboxState,
    pub generation: u64,
    pub expires_unix_ms: u64,
    pub revision: u64,
    pub failure: Option<String>,
    pub resources_released: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotKind {
    Full,
    Differential,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureSnapshot {
    pub id: SnapshotId,
    pub kind: SnapshotKind,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeedSnapshot {
    pub sandbox: SandboxId,
    pub snapshot: SnapshotId,
    pub tenant: TenantId,
    pub image: String,
    pub resources: Resources,
    pub egress: EgressPolicy,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotStatus {
    Capturing,
    Publishing,
    Ready,
    Failed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotJob {
    pub version: u32,
    pub reserved_bytes: u64,
    pub id: SnapshotId,
    pub tenant: TenantId,
    pub sandbox: SandboxId,
    pub kind: SnapshotKind,
    pub status: SnapshotStatus,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileWrite {
    pub path: String,
    #[serde(with = "base64_bytes")]
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRead {
    pub path: String,
    pub max_bytes: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileData {
    #[serde(with = "base64_bytes")]
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Acknowledged {
    pub acknowledged: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxPage {
    pub items: Vec<SandboxView>,
    pub next: Option<SandboxId>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyTarget {
    pub host: String,
    pub port: u16,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyReply {
    pub accepted: bool,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    pub request_id: String,
}
