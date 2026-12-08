use clap::{Args, Parser, Subcommand, ValueEnum};
use dabblebox_core::{SandboxId, SnapshotId, TenantId};
use std::path::PathBuf;

#[derive(Parser)]
#[command(version, about = "Manage dabbleBox sandboxes and snapshot experiments")]
pub struct Arguments {
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,
    #[command(subcommand)]
    pub action: Action,
}
#[derive(Subcommand)]
pub enum Action {
    /// Create private random credentials. Refuses to overwrite any existing file.
    Keygen {
        directory: PathBuf,
    },
    Host,
    List {
        #[arg(long)]
        after: Option<SandboxId>,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    Inspect {
        sandbox: SandboxId,
    },
    Create(Create),
    Delete {
        sandbox: SandboxId,
    },
    /// Boot a host-installed image and publish its golden snapshot. Use a host endpoint.
    Seed {
        #[arg(long)]
        request: PathBuf,
        #[arg(long, default_value_t = 600)]
        wait_seconds: u64,
    },
    Exec {
        sandbox: SandboxId,
        #[arg(long, default_value = "workspace")]
        directory: String,
        #[arg(long, default_value_t = 30_000)]
        timeout_ms: u64,
        #[arg(long, default_value_t = 1_048_576)]
        output_bytes: usize,
        #[arg(long = "env", value_parser = environment)]
        environment: Vec<(String, String)>,
        #[arg(last = true, required = true)]
        argv: Vec<String>,
    },
    Put {
        sandbox: SandboxId,
        local: PathBuf,
        remote: String,
    },
    Get {
        sandbox: SandboxId,
        remote: String,
        local: PathBuf,
        #[arg(long, default_value_t = 2_097_152)]
        maximum_bytes: usize,
    },
    Snapshot {
        sandbox: SandboxId,
        #[arg(long)]
        id: Option<SnapshotId>,
        #[arg(long, value_enum, default_value_t = Kind::Full)]
        kind: Kind,
        #[arg(long, default_value_t = 600)]
        wait_seconds: u64,
    },
    SnapshotInfo {
        tenant: TenantId,
        snapshot: SnapshotId,
    },
    /// Capture once, then restore independent children. Results include each child's identity.
    Fork {
        sandbox: SandboxId,
        #[arg(long, default_value_t = 2)]
        copies: usize,
        #[arg(long, default_value_t = 8)]
        concurrency: usize,
        #[arg(long, default_value_t = 600)]
        wait_seconds: u64,
    },
    /// Record API-to-ready and API-to-first-command latency for a simultaneous create burst.
    Benchmark {
        #[command(flatten)]
        create: Create,
        #[arg(long, default_value_t = 100)]
        count: usize,
        #[arg(long, default_value_t = 100)]
        concurrency: usize,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        label: String,
        /// Command to run and verify in each guest.
        #[arg(long, value_enum, default_value_t = Workload::Noop)]
        workload: Workload,
    },
}
#[derive(Clone, Copy, ValueEnum)]
pub enum Workload {
    Noop,
    NodeVersion,
}
#[derive(Clone, Args)]
pub struct Create {
    #[arg(long)]
    pub tenant: TenantId,
    #[arg(long)]
    pub snapshot: SnapshotId,
    #[arg(long)]
    pub id: Option<SandboxId>,
    #[arg(long, default_value_t = 300)]
    pub lifetime_seconds: u64,
    /// Exact DNS name and port, e.g. pypi.org:443. Repeat for each allowed destination.
    #[arg(long = "allow")]
    pub allow: Vec<String>,
}
#[derive(Clone, Copy, ValueEnum)]
pub enum Kind {
    Full,
    Differential,
}
impl From<Kind> for dabblebox_core::protocol::SnapshotKind {
    fn from(value: Kind) -> Self {
        match value {
            Kind::Full => Self::Full,
            Kind::Differential => Self::Differential,
        }
    }
}
fn environment(value: &str) -> Result<(String, String), String> {
    value
        .split_once('=')
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .ok_or_else(|| "use NAME=value".into())
}
