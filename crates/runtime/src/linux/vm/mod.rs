mod capture;
mod platform;
mod startup;
use crate::{
    Result, RuntimeError,
    config::VmConfig,
    guest_client::GuestClient,
    linux::{
        filesystem::{bind_mount, unmount},
        layers::{LayerCatalog, LayerLease},
        memory::MemoryPager,
        overlay::OverlayDisk,
        proxy::ProxyService,
        ublk::BlockDevice,
    },
    vmm::Firecracker,
};
pub use capture::{CapturedArtifact, CapturedSnapshot};
use dabblebox_core::{
    SandboxId, TenantId,
    manifest::{Layer, SnapshotManifest},
    policy::{EgressPolicy, Resources},
};
use dabblebox_storage::SnapshotRepository;
pub use platform::{cpu_fingerprint, verify_platform};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{process::Child, sync::Semaphore};

#[derive(Clone)]
pub struct BootImage {
    pub disk: PathBuf,
    pub layers: Vec<Layer>,
}
pub enum VmSource {
    Boot(BootImage),
    Restore {
        manifest: Arc<SnapshotManifest>,
        local_disk: Option<PathBuf>,
    },
}
pub struct VirtualMachine {
    pub id: SandboxId,
    pub tenant: TenantId,
    pub generation: u64,
    pub resources: Resources,
    uid: u32,
    capture_pending: bool,
    config: VmConfig,
    jail: PathBuf,
    vmm: Firecracker,
    pub guest: GuestClient,
    process: Option<Child>,
    console: Option<super::console::Console>,
    proxy: Option<ProxyService>,
    pager: Option<MemoryPager>,
    device: Option<BlockDevice>,
    overlay: Option<Arc<OverlayDisk>>,
    layer_leases: Vec<LayerLease>,
    mounts: Vec<PathBuf>,
    layers: Vec<Layer>,
    parent: Option<Arc<SnapshotManifest>>,
    repository: SnapshotRepository,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

impl VirtualMachine {
    #[allow(clippy::too_many_arguments)]
    pub async fn start(
        id: SandboxId,
        tenant: TenantId,
        resources: Resources,
        source: VmSource,
        policy: EgressPolicy,
        uid: u32,
        config: VmConfig,
        repository: SnapshotRepository,
        catalog: Arc<LayerCatalog>,
        slots: Arc<Semaphore>,
    ) -> Result<Self> {
        resources.validate()?;
        policy.validate()?;
        let slot = slots
            .try_acquire_owned()
            .map_err(|_| RuntimeError::Configuration("VM limit reached".into()))?;
        if let VmSource::Restore { manifest, .. } = &source {
            manifest.validate()?;
            if manifest.tenant != tenant
                || manifest.platform != config.platform
                || manifest.vcpus != resources.vcpus
                || manifest.memory_mib != resources.memory_mib
                || resources.scratch_bytes < manifest.disk.bytes
            {
                return Err(RuntimeError::Configuration(
                    "snapshot is incompatible with the requested VM or host".into(),
                ));
            }
        }
        let jail = Firecracker::jail_root(&config.root.join("jails"), &config.firecracker, id)?;
        let vmm = Firecracker::new(
            jail.join("api.socket"),
            Duration::from_millis(config.startup_timeout_ms),
        )?;
        let guest = GuestClient::new(jail.join("vsock"));
        let mut vm = Self {
            id,
            tenant,
            generation: 1,
            resources,
            uid,
            capture_pending: false,
            config,
            jail,
            vmm,
            guest,
            process: None,
            console: None,
            proxy: None,
            pager: None,
            device: None,
            overlay: None,
            layer_leases: vec![],
            mounts: vec![],
            layers: vec![],
            parent: None,
            repository,
            _slot: slot,
        };
        if let Err(error) = vm.prepare(source, policy, uid, catalog).await {
            if let Err(cleanup) = vm.shutdown().await {
                tracing::warn!(error=%cleanup,sandbox=%id,"failed VM cleanup requires operator attention");
            }
            return Err(error);
        }
        Ok(vm)
    }

    async fn mount(&mut self, source: PathBuf, target: PathBuf, read_only: bool) -> Result<()> {
        tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&target)
            .await?;
        let destination = target.clone();
        tokio::task::spawn_blocking(move || bind_mount(&source, &destination, read_only))
            .await
            .map_err(|_| RuntimeError::Worker)??;
        self.mounts.push(target);
        Ok(())
    }
    pub fn check_health(&mut self) -> Result<()> {
        if self
            .process
            .as_mut()
            .ok_or(RuntimeError::Worker)?
            .try_wait()?
            .is_some()
        {
            return Err(RuntimeError::Child("Firecracker exited".into()));
        }
        if self
            .pager
            .as_ref()
            .is_some_and(|pager| pager.worker.is_finished())
            || self.device.as_ref().is_some_and(BlockDevice::is_finished)
        {
            return Err(RuntimeError::Worker);
        }
        Ok(())
    }
    pub async fn shutdown(&mut self) -> Result<()> {
        let mut problem = None;
        if let Some(proxy) = self.proxy.take() {
            if let Err(error) = proxy.stop().await {
                problem = Some(error);
            }
        }
        if let Some(mut process) = self.process.take() {
            let stopped = async {
                if process.try_wait()?.is_none() {
                    process.kill().await?;
                }
                process.wait().await?;
                Ok::<_, RuntimeError>(())
            }
            .await;
            if let Err(error) = stopped {
                problem = Some(error);
            }
        }
        if let Some(console) = self.console.take() {
            if let Err(error) = console
                .finish(Duration::from_millis(self.config.shutdown_timeout_ms))
                .await
            {
                problem = Some(error);
            }
        }
        if let Some(pager) = self.pager.take() {
            if let Err(error) = pager.stop().await {
                problem = Some(error);
            }
        }
        for path in self.mounts.drain(..).rev() {
            let result = tokio::task::spawn_blocking(move || unmount(&path))
                .await
                .map_err(|_| RuntimeError::Worker)
                .and_then(|result| result);
            if let Err(error) = result {
                problem = Some(error);
            }
        }
        if let Some(device) = self.device.take() {
            if let Err(error) = device.stop().await {
                problem = Some(error);
            }
        }
        self.layer_leases.clear();
        // A failed unmount must never turn recursive cleanup into deletion through a live mount.
        if let Some(error) = problem {
            return Err(error);
        }
        if tokio::fs::try_exists(&self.jail).await? {
            tokio::fs::remove_dir_all(self.jail.parent().ok_or(RuntimeError::Worker)?).await?;
        }
        let group = Path::new("/sys/fs/cgroup")
            .join(&self.config.cgroup_parent)
            .join(self.id.to_string());
        if tokio::fs::try_exists(&group).await? {
            tokio::fs::remove_dir(group).await?;
        }
        Ok(())
    }
    pub fn commit_snapshot(&mut self, manifest: SnapshotManifest) {
        self.parent = Some(Arc::new(manifest));
        self.capture_pending = false;
    }
    pub fn invalidate_snapshot_base(&mut self) {
        self.parent = None;
        self.capture_pending = false;
    }
}
