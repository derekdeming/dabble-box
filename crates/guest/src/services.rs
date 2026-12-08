use crate::{
    config::{CloneContract, GuestConfig, Service},
    workloads::{self, ProcessGroup},
};
use dabblebox_core::protocol::ExecRequest;
use dabblebox_runtime::{Result, RuntimeError, process::run_limited};
use std::{process::Stdio, time::Duration};
use tokio::process::Child;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct Services {
    children: Vec<(Child, ProcessGroup)>,
    started: bool,
}
impl Services {
    pub fn new() -> Self {
        Self {
            children: vec![],
            started: false,
        }
    }
    pub async fn release(&mut self, config: &GuestConfig) -> Result<()> {
        if !self.started {
            for service in &config.services {
                let group = ProcessGroup::create(Uuid::new_v4(), config.maximum_processes).await?;
                let request = request(service, service.argv.clone(), config);
                let mut command = workloads::command(&request, config, Some(&group)).await?;
                command
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .kill_on_drop(true);
                let child = command.spawn()?;
                self.children.push((child, group));
                hook(service, &service.ready, config).await?;
            }
            self.started = true;
        } else {
            workloads::freeze(false, Duration::from_millis(config.lifecycle_timeout_ms)).await?;
            for service in &config.services {
                if let CloneContract::Cooperative { restore, .. } = &service.cloning {
                    hook(service, restore, config).await?;
                }
            }
        }
        self.health()
    }
    pub async fn prepare(&mut self, config: &GuestConfig) -> Result<()> {
        self.health()?;
        for service in &config.services {
            if let CloneContract::Cooperative { prepare, .. } = &service.cloning {
                hook(service, prepare, config).await?;
            }
        }
        Ok(())
    }
    pub async fn continue_original(&mut self, config: &GuestConfig) -> Result<()> {
        workloads::freeze(false, Duration::from_millis(config.lifecycle_timeout_ms)).await?;
        for service in &config.services {
            if let CloneContract::Cooperative {
                resume_original, ..
            } = &service.cloning
            {
                hook(service, resume_original, config).await?;
            }
        }
        self.health()
    }
    pub fn health(&mut self) -> Result<()> {
        for (child, _) in &mut self.children {
            if child.try_wait()?.is_some() {
                return Err(RuntimeError::Child("a required warm service exited".into()));
            }
        }
        Ok(())
    }
    pub async fn shutdown(&mut self) -> Result<()> {
        for (mut child, group) in self.children.drain(..) {
            group.cleanup().await?;
            child.wait().await?;
        }
        Ok(())
    }
}
fn request(service: &Service, argv: Vec<String>, config: &GuestConfig) -> ExecRequest {
    ExecRequest {
        argv,
        env: service.env.clone(),
        directory: service.directory.clone(),
        timeout_ms: config.lifecycle_timeout_ms,
        output_bytes: 64 * 1024,
    }
}
async fn hook(service: &Service, argv: &[String], config: &GuestConfig) -> Result<()> {
    let request = request(service, argv.to_vec(), config);
    let group = ProcessGroup::create(Uuid::new_v4(), config.maximum_processes).await?;
    let outcome = async {
        let command = workloads::command(&request, config, Some(&group)).await?;
        run_limited(
            command,
            64 * 1024,
            Duration::from_millis(config.lifecycle_timeout_ms),
            CancellationToken::new(),
        )
        .await
    }
    .await;
    group.cleanup().await?;
    let result = outcome?;
    if result.exit_code != Some(0) || result.timed_out || result.output_limited {
        return Err(RuntimeError::Child(format!(
            "service {} lifecycle hook failed",
            service.name
        )));
    }
    Ok(())
}
