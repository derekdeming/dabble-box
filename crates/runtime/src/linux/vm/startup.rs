use super::{VirtualMachine, VmSource};
use crate::{
    Result, RuntimeError,
    linux::{
        filesystem::{reflink, set_owner},
        layers::LayerCatalog,
        memory::MemoryPager,
        overlay::OverlayDisk,
        proxy::ProxyService,
        ublk::BlockDevice,
    },
    unix_ms,
};
use dabblebox_core::{
    policy::EgressPolicy,
    protocol::{GuestOperation, GuestReply, Identity},
};
use dabblebox_storage::resolver::ArtifactReader;
use std::{process::Stdio, sync::Arc, time::Duration};
use tokio::process::Command;
use uuid::Uuid;
impl VirtualMachine {
    pub(super) async fn prepare(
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
        self.console = Some(crate::linux::console::Console::start(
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
            let restore = self.vmm.restore(
                "/state.snapshot",
                if lazy_memory { "/uffd" } else { "/memory" },
                lazy_memory,
            );
            if let Some(pager) = &self.pager {
                tokio::select! { result = restore => result?, error = pager.failed() => return Err(error) }
            } else {
                restore.await?;
            }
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
}
