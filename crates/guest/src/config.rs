use dabblebox_core::protocol::ExecRequest;
use dabblebox_runtime::{Result, RuntimeError};
use serde::Deserialize;
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestConfig {
    pub layered: bool,
    pub maximum_commands: usize,
    pub maximum_connections: usize,
    pub maximum_processes: u32,
    pub maximum_command_history: usize,
    pub workspace: String,
    pub workload_uid: u32,
    pub workload_gid: u32,
    pub lifecycle_timeout_ms: u64,
    pub services: Vec<Service>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Service {
    pub name: String,
    pub argv: Vec<String>,
    pub directory: String,
    pub env: BTreeMap<String, String>,
    pub ready: Vec<String>,
    pub cloning: CloneContract,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CloneContract {
    Audited {
        reason: String,
    },
    Cooperative {
        prepare: Vec<String>,
        restore: Vec<String>,
        resume_original: Vec<String>,
    },
}
impl GuestConfig {
    pub fn validate(&self) -> Result<()> {
        dabblebox_core::policy::relative_path(&self.workspace)?;
        if self.maximum_commands == 0
            || self.maximum_commands > 256
            || self.maximum_connections < self.maximum_commands
            || self.maximum_connections > 512
            || self.maximum_processes == 0
            || self.maximum_command_history == 0
            || self.maximum_command_history > 100_000
            || self.workload_uid == 0
            || self.workload_gid == 0
            || self.lifecycle_timeout_ms == 0
            || self.lifecycle_timeout_ms > 300_000
            || self.services.len() > 32
        {
            return Err(RuntimeError::Configuration(
                "invalid guest resource limits".into(),
            ));
        }
        let mut names = std::collections::BTreeSet::new();
        for service in &self.services {
            if service.name.is_empty()
                || service.name.len() > 64
                || !service
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                || !names.insert(&service.name)
            {
                return Err(RuntimeError::Configuration(
                    "service names must be safe and unique".into(),
                ));
            }
            ExecRequest {
                argv: service.argv.clone(),
                env: service.env.clone(),
                directory: service.directory.clone(),
                timeout_ms: self.lifecycle_timeout_ms,
                output_bytes: 64 * 1024,
            }
            .validate()?;
            if service.ready.is_empty() {
                return Err(RuntimeError::Configuration(
                    "every service needs a readiness command".into(),
                ));
            }
            match &service.cloning {
                CloneContract::Audited { reason } if reason.trim().is_empty() => {
                    return Err(RuntimeError::Configuration(
                        "audited services need a clone-safety explanation".into(),
                    ));
                }
                CloneContract::Cooperative {
                    prepare,
                    restore,
                    resume_original,
                } if prepare.is_empty() || restore.is_empty() || resume_original.is_empty() => {
                    return Err(RuntimeError::Configuration(
                        "cooperative services require all lifecycle hooks".into(),
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    }
    pub fn command_root(&self) -> PathBuf {
        if self.layered {
            "/run/dabblebox/root".into()
        } else {
            "/".into()
        }
    }
}
