use super::VirtualMachine;
use crate::{
    Result, RuntimeError,
    linux::{
        filesystem::{reflink, set_owner},
        overlay::FrozenDisk,
    },
    unix_ms,
};
use dabblebox_core::{
    SnapshotId, TenantId,
    manifest::{Layer, MANIFEST_VERSION, SnapshotManifest},
    policy::Resources,
    protocol::{CaptureSnapshot, GuestOperation, SnapshotKind},
};
use dabblebox_storage::{SnapshotRepository, resolver::ArtifactReader};
use std::{path::PathBuf, time::Duration};
use uuid::Uuid;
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
impl VirtualMachine {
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
