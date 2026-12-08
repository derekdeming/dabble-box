use crate::{ContractError, SandboxId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxState {
    Reserved,
    Starting,
    Restoring,
    Ready,
    Quiescing,
    Paused,
    Stopping,
    Stopped,
    Failed,
}

impl SandboxState {
    pub fn transition(self, next: Self) -> Result<Self, ContractError> {
        use SandboxState::*;
        let valid = matches!(
            (self, next),
            (Reserved, Starting | Restoring | Stopping | Failed)
                | (Starting | Restoring, Ready | Stopping | Failed)
                | (Ready, Quiescing | Stopping | Failed)
                | (Quiescing, Paused | Ready | Stopping | Failed)
                | (Paused, Ready | Stopping | Failed)
                | (Stopping, Stopped | Failed)
                | (Failed, Stopping)
        );
        if valid {
            Ok(next)
        } else {
            Err(ContractError::State {
                operation: "transition",
                state: format!("{self:?} -> {next:?}"),
            })
        }
    }
}

/// A new restore generation cannot inherit admission from the saved machine.
#[derive(Debug, Default)]
pub struct RestoreGate {
    identity: Option<(SandboxId, u64)>,
    ready: bool,
}
impl RestoreGate {
    pub fn begin(&mut self, sandbox: SandboxId, generation: u64) {
        self.identity = Some((sandbox, generation));
        self.ready = false;
    }
    pub fn release(&mut self, sandbox: SandboxId, generation: u64) -> Result<(), ContractError> {
        if self.identity != Some((sandbox, generation)) {
            return Err(ContractError::State {
                operation: "release restore gate",
                state: "stale restore identity".into(),
            });
        }
        self.ready = true;
        Ok(())
    }
    pub fn close(&mut self) {
        self.ready = false;
    }
    pub fn is_ready(&self) -> bool {
        self.ready
    }
}
