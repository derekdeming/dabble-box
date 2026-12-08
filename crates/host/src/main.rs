use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[cfg(target_os = "linux")]
mod actor;
#[cfg(target_os = "linux")]
mod http;
#[cfg(target_os = "linux")]
mod journal;
#[cfg(target_os = "linux")]
mod manager;
#[cfg(target_os = "linux")]
mod ownership;

#[derive(Parser)]
#[command(version, about = "dabbleBox Linux host daemon")]
struct Arguments {
    #[command(subcommand)]
    command: Action,
}
#[derive(Subcommand)]
enum Action {
    Serve {
        #[arg(long)]
        config: PathBuf,
    },
    Doctor {
        #[arg(long)]
        kernel: PathBuf,
    },
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .json()
        .init();
    #[cfg(target_os = "linux")]
    {
        match arguments.command {
            Action::Serve { config } => {
                let config: dabblebox_runtime::config::HostConfig =
                    toml::from_str(&tokio::fs::read_to_string(config).await?)?;
                manager::run(config).await?;
            }
            Action::Doctor { kernel } => {
                use sha2::{Digest, Sha256};
                let bytes = tokio::fs::read(kernel).await?;
                let platform = dabblebox_core::manifest::Platform {
                    architecture: std::env::consts::ARCH.into(),
                    firecracker_version: "1.18.0".into(),
                    cpu_fingerprint: dabblebox_runtime::linux::vm::cpu_fingerprint().await?,
                    cpu_template: None,
                    kernel_sha256: hex::encode(Sha256::digest(bytes)),
                    guest_protocol: 1,
                };
                println!("{}", serde_json::to_string_pretty(&platform)?);
                dabblebox_runtime::linux::filesystem::require_host_features()?;
            }
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = arguments;
        Err(
            "dabblebox-host requires a Linux host with KVM, userfaultfd, ublk, FUSE, and cgroup v2"
                .into(),
        )
    }
}
