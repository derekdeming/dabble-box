use crate::{
    Result, RuntimeError,
    config::VmConfig,
    guest_client::GuestClient,
    linux::{
        filesystem::{bind_mount, reflink, set_owner, unmount},
        layers::{LayerCatalog, LayerLease},
        memory::MemoryPager,
        overlay::{FrozenDisk, OverlayDisk},
        proxy::ProxyService,
        ublk::BlockDevice,
    },
    unix_ms,
    vmm::Firecracker,
};
use dabblebox_core::{
    API_VERSION, SandboxId, SnapshotId, TenantId,
    manifest::{Layer, MANIFEST_VERSION, SnapshotManifest},
    policy::{EgressPolicy, Resources},
    protocol::{CaptureSnapshot, GuestOperation, GuestReply, Identity, SnapshotKind},
};
use dabblebox_storage::{SnapshotRepository, resolver::ArtifactReader};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::Semaphore,
};
use uuid::Uuid;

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
pub enum CapturedArtifact {
    File(PathBuf),
    Changed(FrozenDisk),
}
pub struct CapturedSnapshot {
    pub id: SnapshotId,
    pub tenant: TenantId,
    pub parent: Option<SnapshotId>,
    pub resources: Resources,
    pub platform: dabblebox_core::manifest::Platform,
    pub state: PathBuf,
    pub memory: CapturedArtifact,
    pub disk: CapturedArtifact,
    pub layers: Vec<Layer>,
    pub hot: Vec<dabblebox_core::manifest::MemoryRange>,
    pub directory: PathBuf,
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

    async fn prepare(
        &mut self,
        source: VmSource,
        policy: EgressPolicy,
        uid: u32,
        catalog: Arc<LayerCatalog>,
    ) -> Result<()> {
        tokio::fs::create_dir_all(
            self.jail
                .parent()
                .ok_or_else(|| RuntimeError::Configuration("invalid jail path".into()))?,
        )
        .await?;
        tokio::fs::create_dir(&self.jail).await?;
        tokio::fs::create_dir(self.jail.join("layers")).await?;
        self.mount(self.config.kernel.clone(), self.jail.join("kernel"), true)
            .await?;
        let deadline = Duration::from_millis(self.config.startup_timeout_ms);
        let restoring = matches!(&source, VmSource::Restore { .. });
        let mut lazy_memory = false;
        match source {
            VmSource::Boot(image) => {
                self.layers = image.layers;
                let original = image.disk;
                let copy = self.jail.join("disk");
                tokio::task::spawn_blocking(move || reflink(&original, &copy))
                    .await
                    .map_err(|_| RuntimeError::Worker)??;
                if tokio::fs::metadata(self.jail.join("disk")).await?.len()
                    > self.resources.scratch_bytes
                {
                    return Err(RuntimeError::Configuration(
                        "image exceeds scratch allocation".into(),
                    ));
                }
            }
            VmSource::Restore {
                manifest,
                local_disk,
            } => {
                self.layers = manifest.layers.clone();
                ArtifactReader::new(
                    self.tenant.clone(),
                    manifest.state.clone(),
                    self.repository.chunks.clone(),
                )?
                .materialize(&self.jail.join("state.snapshot"))
                .await?;
                if let Some(original) = local_disk {
                    let copy = self.jail.join("disk");
                    tokio::task::spawn_blocking(move || reflink(&original, &copy))
                        .await
                        .map_err(|_| RuntimeError::Worker)??;
                    // The local disk is a verified captured image. A shared logical memory file
                    // supplies authenticated pages and preserves MAP_PRIVATE sharing between children.
                    let lease = catalog.acquire(
                        self.tenant.clone(),
                        manifest.memory.clone(),
                        self.repository.chunks.clone(),
                    )?;
                    self.mount(lease.path.clone(), self.jail.join("memory"), true)
                        .await?;
                    self.layer_leases.push(lease);
                } else {
                    let reader = ArtifactReader::new(
                        self.tenant.clone(),
                        manifest.disk.clone(),
                        self.repository.chunks.clone(),
                    )?;
                    let overlay_path = self.jail.join("disk.overlay");
                    let overlay = Arc::new(
                        tokio::task::spawn_blocking(move || {
                            OverlayDisk::create(reader, overlay_path)
                        })
                        .await
                        .map_err(|_| RuntimeError::Worker)??,
                    );
                    let device = BlockDevice::start(overlay.clone(), deadline).await?;
                    let path = device.path.clone();
                    tokio::task::spawn_blocking(move || set_owner(&path, uid, uid))
                        .await
                        .map_err(|_| RuntimeError::Worker)??;
                    self.mount(device.path.clone(), self.jail.join("disk"), false)
                        .await?;
                    self.device = Some(device);
                    self.overlay = Some(overlay);
                    let memory = ArtifactReader::new(
                        self.tenant.clone(),
                        manifest.memory.clone(),
                        self.repository.chunks.clone(),
                    )?;
                    let mut prefetched = 0;
                    for range in &manifest.hot_memory {
                        if prefetched >= 4 {
                            break;
                        }
                        let index = (range.offset / dabblebox_core::CHUNK_BYTES as u64) as usize;
                        if let Some(chunk) = manifest.memory.chunks.get(index) {
                            self.repository
                                .chunks
                                .get_chunk(&self.tenant, chunk.id)
                                .await?;
                            prefetched += 1;
                        }
                    }
                    self.pager = Some(MemoryPager::start(
                        &self.jail.join("uffd"),
                        memory,
                        uid,
                        deadline,
                    )?);
                    lazy_memory = true;
                }
                self.parent = Some(manifest);
            }
        }
        let layers = self.layers.clone();
        for (index, layer) in layers.iter().enumerate() {
            let lease = catalog.acquire(
                self.tenant.clone(),
                layer.artifact.clone(),
                self.repository.chunks.clone(),
            )?;
            self.mount(
                lease.path.clone(),
                self.jail.join(format!("layers/{index}.erofs")),
                true,
            )
            .await?;
            self.layer_leases.push(lease);
        }
        if self.device.is_none() {
            let disk = self.jail.join("disk");
            tokio::task::spawn_blocking(move || set_owner(&disk, uid, uid))
                .await
                .map_err(|_| RuntimeError::Worker)??;
        }
        self.proxy = Some(ProxyService::start(
            &self.jail.join("vsock_5201"),
            uid,
            policy,
            self.config.proxy_connections,
            Duration::from_millis(self.config.proxy_timeout_ms),
        )?);
        let mut command = Command::new(&self.config.jailer);
        let memory_limit = (u64::from(self.resources.memory_mib) + 128) * 1024 * 1024;
        command.args([
            "--id",
            &self.id.to_string(),
            "--exec-file",
            self.config
                .firecracker
                .to_str()
                .ok_or_else(|| RuntimeError::Configuration("non-UTF8 Firecracker path".into()))?,
            "--uid",
            &uid.to_string(),
            "--gid",
            &uid.to_string(),
            "--chroot-base-dir",
            self.config
                .root
                .join("jails")
                .to_str()
                .ok_or_else(|| RuntimeError::Configuration("non-UTF8 state path".into()))?,
            "--cgroup-version",
            "2",
            "--parent-cgroup",
            &self.config.cgroup_parent,
            "--cgroup",
            &format!("memory.max={memory_limit}"),
            "--cgroup",
            "memory.oom.group=1",
            "--cgroup",
            &format!("pids.max={}", u32::from(self.resources.vcpus) + 32),
            "--cgroup",
            &format!(
                "cpu.max={} 100000",
                u32::from(self.resources.vcpus) * 100000
            ),
            "--resource-limit",
            "no-file=1024",
            "--",
            "--api-sock",
            "/api.socket",
        ]);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // No guest NIC is configured; the VMM also receives a private host network namespace.
        unsafe {
            command.pre_exec(|| {
                if libc::unshare(libc::CLONE_NEWNET) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut process = command.spawn()?;
        let stdout = process.stdout.take().ok_or(RuntimeError::Worker)?;
        let stderr = process.stderr.take().ok_or(RuntimeError::Worker)?;
        self.console = Some(super::console::Console::start(
            stdout,
            stderr,
            self.config
                .root
                .join("diagnostics")
                .join(format!("{}.log", self.id)),
        ));
        self.process = Some(process);
        let until = tokio::time::Instant::now() + deadline;
        while !tokio::fs::try_exists(self.jail.join("api.socket")).await? {
            if self
                .process
                .as_mut()
                .ok_or(RuntimeError::Worker)?
                .try_wait()?
                .is_some()
            {
                return Err(RuntimeError::Child(
                    "jailer exited before the API was ready".into(),
                ));
            }
            if tokio::time::Instant::now() >= until {
                return Err(RuntimeError::Deadline);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let version = self.vmm.version().await?;
        if version.trim_start_matches('v')
            != self
                .config
                .platform
                .firecracker_version
                .trim_start_matches('v')
        {
            return Err(RuntimeError::Configuration(
                "Firecracker version does not match the pinned platform".into(),
            ));
        }
        if restoring {
            self.vmm
                .restore(
                    "/state.snapshot",
                    if lazy_memory { "/uffd" } else { "/memory" },
                    lazy_memory,
                )
                .await?;
            self.vmm.resume().await?;
        } else {
            let paths = (0..self.layers.len())
                .map(|index| format!("/layers/{index}.erofs"))
                .collect::<Vec<_>>();
            self.vmm
                .configure(
                    self.resources.vcpus,
                    self.resources.memory_mib,
                    self.config.platform.cpu_template.clone(),
                    &paths,
                )
                .await?;
            self.vmm.start().await?;
        }
        let mut entropy = vec![0; 32];
        getrandom::fill(&mut entropy)
            .map_err(|_| RuntimeError::Configuration("host entropy unavailable".into()))?;
        let mut identity = Identity {
            sandbox: self.id,
            generation: self.generation,
            machine_id: Uuid::new_v4(),
            unix_ms: unix_ms()?,
            entropy,
        };
        loop {
            identity.unix_ms = unix_ms()?;
            match self
                .guest
                .request(
                    GuestOperation::Reidentify {
                        identity: identity.clone(),
                    },
                    Duration::from_secs(2),
                )
                .await
            {
                Ok(GuestReply::Acknowledged) => break,
                Ok(_) => {
                    return Err(RuntimeError::Protocol(
                        "unexpected restore handshake reply".into(),
                    ));
                }
                Err(RuntimeError::Io(error))
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionRefused
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::NotFound
                            | std::io::ErrorKind::BrokenPipe
                    ) => {}
                Err(RuntimeError::Protocol(message))
                    if message == "vsock connection was not accepted" => {}
                Err(error) => return Err(error),
            }
            if tokio::time::Instant::now() >= until {
                return Err(RuntimeError::Deadline);
            }
            self.check_health()?;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.guest
            .request(
                GuestOperation::Release {
                    sandbox: self.id,
                    generation: self.generation,
                },
                deadline,
            )
            .await?;
        self.proxy.as_ref().ok_or(RuntimeError::Worker)?.open();
        Ok(())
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
    pub fn validate_capture(&self, request: &CaptureSnapshot) -> Result<()> {
        if self.capture_pending {
            return Err(RuntimeError::Configuration(
                "a snapshot is still being published".into(),
            ));
        }
        if request.kind == SnapshotKind::Differential && self.parent.is_none() {
            return Err(RuntimeError::Configuration(
                "a differential snapshot requires a base snapshot".into(),
            ));
        }
        Ok(())
    }
    pub async fn capture(&mut self, request: CaptureSnapshot) -> Result<CapturedSnapshot> {
        self.validate_capture(&request)?;
        self.check_health()?;
        let operation_id = Uuid::new_v4();
        self.capture_pending = true;
        let timeout = Duration::from_millis(self.config.startup_timeout_ms);
        self.proxy.as_ref().ok_or(RuntimeError::Worker)?.close();
        self.guest
            .request(GuestOperation::Quiesce { operation_id }, timeout)
            .await?;
        self.vmm.pause().await?;
        let name = format!("capture-{}", request.id);
        let inside = self.jail.join(&name);
        tokio::fs::create_dir(&inside).await?;
        let directory = inside.clone();
        let uid = self.uid;
        tokio::task::spawn_blocking(move || set_owner(&directory, uid, uid))
            .await
            .map_err(|_| RuntimeError::Worker)??;
        self.vmm
            .capture(
                request.kind,
                &format!("/{name}/state.snapshot"),
                &format!("/{name}/memory.snapshot"),
            )
            .await?;
        let disk = if let Some(overlay) = &self.overlay {
            let overlay = overlay.clone();
            let path = inside.join("disk.overlay");
            CapturedArtifact::Changed(
                tokio::task::spawn_blocking(move || overlay.freeze(&path))
                    .await
                    .map_err(|_| RuntimeError::Worker)??,
            )
        } else {
            let source = self.jail.join("disk");
            let path = inside.join("disk.ext4");
            let target = path.clone();
            tokio::task::spawn_blocking(move || reflink(&source, &target))
                .await
                .map_err(|_| RuntimeError::Worker)??;
            CapturedArtifact::File(path)
        };
        self.vmm.resume().await?;
        self.guest
            .request(GuestOperation::ContinueOriginal { operation_id }, timeout)
            .await?;
        self.proxy.as_ref().ok_or(RuntimeError::Worker)?.open();
        let destination = self
            .config
            .root
            .join("snapshots")
            .join(self.tenant.as_str())
            .join(request.id.to_string());
        tokio::fs::create_dir_all(destination.parent().ok_or(RuntimeError::Worker)?).await?;
        tokio::fs::rename(&inside, &destination).await?;
        let disk = match disk {
            CapturedArtifact::File(_) => CapturedArtifact::File(destination.join("disk.ext4")),
            other => other,
        };
        let memory = match request.kind {
            SnapshotKind::Full => CapturedArtifact::File(destination.join("memory.snapshot")),
            SnapshotKind::Differential => {
                let parent = self.parent.as_ref().ok_or(RuntimeError::Worker)?;
                let base = ArtifactReader::new(
                    self.tenant.clone(),
                    parent.memory.clone(),
                    self.repository.chunks.clone(),
                )?;
                let path = destination.join("memory.snapshot");
                CapturedArtifact::Changed(
                    tokio::task::spawn_blocking(move || FrozenDisk::from_sparse(base, &path))
                        .await
                        .map_err(|_| RuntimeError::Worker)??,
                )
            }
        };
        let hot = match &self.pager {
            Some(pager) => pager.hot_ranges()?,
            None => vec![],
        };
        Ok(CapturedSnapshot {
            id: request.id,
            tenant: self.tenant.clone(),
            parent: self.parent.as_ref().map(|parent| parent.id),
            resources: self.resources,
            platform: self.config.platform.clone(),
            state: destination.join("state.snapshot"),
            memory,
            disk,
            layers: self.layers.clone(),
            hot,
            directory: destination,
        })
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

impl CapturedSnapshot {
    pub async fn publish(self, repository: &SnapshotRepository) -> Result<SnapshotManifest> {
        let memory = match self.memory {
            CapturedArtifact::File(path) => {
                repository.chunks.ingest_file(&self.tenant, &path).await?
            }
            CapturedArtifact::Changed(changed) => changed.publish().await?,
        };
        let disk = match self.disk {
            CapturedArtifact::File(path) => {
                repository.chunks.ingest_file(&self.tenant, &path).await?
            }
            CapturedArtifact::Changed(changed) => changed.publish().await?,
        };
        let state = repository
            .chunks
            .ingest_file(&self.tenant, &self.state)
            .await?;
        let manifest = SnapshotManifest {
            version: MANIFEST_VERSION,
            id: self.id,
            tenant: self.tenant,
            created_unix_ms: unix_ms()?,
            platform: self.platform,
            memory,
            disk,
            state,
            layers: self.layers,
            hot_memory: self.hot,
            parent: self.parent,
            vcpus: self.resources.vcpus,
            memory_mib: self.resources.memory_mib,
        };
        repository.publish(manifest.clone()).await?;
        let bytes = serde_json::to_vec(&manifest)?;
        tokio::fs::write(self.directory.join("manifest.json"), bytes).await?;
        Ok(manifest)
    }
}

pub async fn verify_platform(config: &VmConfig) -> Result<()> {
    config.platform.validate()?;
    if config.platform.guest_protocol != API_VERSION
        || config.platform.architecture != std::env::consts::ARCH
    {
        return Err(RuntimeError::Configuration(
            "configured architecture does not match the host".into(),
        ));
    }
    let kernel = config.kernel.clone();
    let expected = config.platform.kernel_sha256.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        use sha2::{Digest, Sha256};
        use std::io::Read;
        let mut file = std::fs::File::open(kernel)?;
        let mut hash = Sha256::new();
        let mut buffer = [0; 64 * 1024];
        loop {
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            hash.update(&buffer[..count]);
        }
        if hex::encode(hash.finalize()) != expected {
            return Err(RuntimeError::Configuration(
                "kernel checksum mismatch".into(),
            ));
        }
        Ok(())
    })
    .await
    .map_err(|_| RuntimeError::Worker)??;
    let actual = cpu_fingerprint().await?;
    if actual != config.platform.cpu_fingerprint {
        return Err(RuntimeError::Configuration(
            "CPU fingerprint mismatch".into(),
        ));
    }
    Ok(())
}
pub async fn cpu_fingerprint() -> Result<String> {
    use sha2::{Digest, Sha256};
    let cpu = tokio::fs::read_to_string("/proc/cpuinfo").await?;
    let mut fields = std::collections::BTreeSet::new();
    for line in cpu.lines() {
        if let Some((key, value)) = line.split_once(':') {
            if [
                "vendor_id",
                "cpu family",
                "model",
                "stepping",
                "flags",
                "Features",
                "CPU implementer",
                "CPU architecture",
                "CPU variant",
                "CPU part",
                "CPU revision",
            ]
            .contains(&key.trim())
            {
                fields.insert(format!("{}:{}", key.trim(), value.trim()));
            }
        }
    }
    if fields.is_empty() {
        return Err(RuntimeError::Configuration(
            "CPU feature inventory unavailable".into(),
        ));
    }
    Ok(hex::encode(Sha256::digest(
        fields.into_iter().collect::<Vec<_>>().join("\n").as_bytes(),
    )))
}
