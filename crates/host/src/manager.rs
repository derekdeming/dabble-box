use crate::{
    actor::{self, Handle, VmCommand},
    journal::{Journal, Record, discard_uncertain},
};
use dabblebox_core::{
    SandboxId, SnapshotId, TenantId,
    manifest::Layer,
    placement::{Capacity, HostReport},
    protocol::{
        CaptureSnapshot, CreateSandbox, SandboxPage, SandboxView, SeedSnapshot, SnapshotJob,
        SnapshotStatus,
    },
    state::SandboxState,
};
use dabblebox_runtime::{
    Result, RuntimeError,
    config::HostConfig,
    linux::{
        filesystem::require_host_features,
        layers::{LayerCatalog, LayerMount},
        vm::{BootImage, VmSource, verify_platform},
    },
    unix_ms,
};
use dabblebox_storage::SnapshotRepository;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

pub struct Manager {
    pub config: Arc<HostConfig>,
    pub repository: SnapshotRepository,
    pub catalog: Arc<LayerCatalog>,
    pub slots: Arc<Semaphore>,
    pub stop: CancellationToken,
    pub tasks: TaskTracker,
    pub journal: Journal,
    state: Mutex<State>,
    jobs: Mutex<BTreeMap<(TenantId, SnapshotId), SnapshotJob>>,
    warm: Mutex<BTreeMap<(TenantId, SnapshotId), PathBuf>>,
    boot_id: Uuid,
    sequence: AtomicU64,
}
struct State {
    records: BTreeMap<SandboxId, Record>,
    active: BTreeMap<SandboxId, Handle>,
    available: Capacity,
    uids: BTreeSet<u32>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    version: u32,
    rootfs: String,
    layers: Vec<ImageLayer>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImageLayer {
    name: String,
    file: String,
}

impl Manager {
    async fn new(
        config: HostConfig,
        repository: SnapshotRepository,
        catalog: Arc<LayerCatalog>,
        stop: CancellationToken,
    ) -> Result<Arc<Self>> {
        if config.maximum_records < config.maximum_sandboxes
            || config.maximum_records > 1_000_000
            || config.maximum_snapshot_jobs == 0
            || config.maximum_snapshot_jobs > 100_000
            || config.fetch_bytes_per_second == 0
        {
            return Err(RuntimeError::Configuration(
                "invalid host record or snapshot limits".into(),
            ));
        }
        let journal = Journal::open(&config.runtime.root).await?;
        let mut records = BTreeMap::new();
        for mut record in journal.read_all(config.maximum_records).await? {
            if !record.resources_released {
                discard_uncertain(&config.runtime, &record).await?;
                record.resources_released = true;
                record.view.state = SandboxState::Failed;
                record.view.failure = Some("host restarted; uncertain VM discarded".into());
                journal.write(&record).await?;
            }
            records.insert(record.view.id, record);
        }
        tokio::fs::create_dir_all(config.runtime.root.join("jobs")).await?;
        let uids = (config.runtime.uid_start
            ..config.runtime.uid_start + config.maximum_sandboxes as u32)
            .collect();
        let available = config.capacity;
        let slots = Arc::new(Semaphore::new(config.maximum_sandboxes));
        Ok(Arc::new(Self {
            config: Arc::new(config),
            repository,
            catalog,
            slots,
            stop,
            tasks: TaskTracker::new(),
            journal,
            state: Mutex::new(State {
                records,
                active: BTreeMap::new(),
                available,
                uids,
            }),
            jobs: Mutex::new(BTreeMap::new()),
            warm: Mutex::new(BTreeMap::new()),
            boot_id: Uuid::new_v4(),
            sequence: AtomicU64::new(0),
        }))
    }
    pub async fn create(self: &Arc<Self>, request: CreateSandbox) -> Result<SandboxView> {
        request.validate()?;
        if let Some(view) = self.existing(&request, None)? {
            return self.wait_existing(request.id, view).await;
        }
        let manifest = self
            .repository
            .load(&request.tenant, request.snapshot)
            .await?;
        let local_disk = self
            .warm
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .get(&(request.tenant.clone(), request.snapshot))
            .cloned();
        self.launch(
            request,
            None,
            VmSource::Restore {
                manifest,
                local_disk,
            },
        )
        .await
    }
    pub async fn seed(self: &Arc<Self>, request: SeedSnapshot) -> Result<SnapshotJob> {
        if request.image.is_empty()
            || request.image.len() > 64
            || !request
                .image
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(RuntimeError::Configuration("invalid image name".into()));
        }
        let launch = CreateSandbox {
            id: request.sandbox,
            tenant: request.tenant.clone(),
            snapshot: request.snapshot,
            resources: request.resources,
            egress: request.egress,
            lifetime_seconds: 3600,
        };
        launch.validate()?;
        if self.existing(&launch, Some(&request.image))?.is_none() {
            let image = self.image(&request.tenant, &request.image).await?;
            self.launch(launch, Some(request.image), VmSource::Boot(image))
                .await?;
        }
        self.capture(
            request.sandbox,
            CaptureSnapshot {
                id: request.snapshot,
                kind: dabblebox_core::protocol::SnapshotKind::Full,
            },
        )
        .await
    }
    async fn image(&self, tenant: &TenantId, name: &str) -> Result<BootImage> {
        let directory = self.config.runtime.root.join("images").join(name);
        let descriptor = directory.join("image.json");
        if tokio::fs::metadata(&descriptor).await?.len() > 64 * 1024 {
            return Err(RuntimeError::Configuration(
                "image descriptor too large".into(),
            ));
        }
        let image: Image = serde_json::from_slice(&tokio::fs::read(descriptor).await?)?;
        if image.version != 1 || (!image.layers.is_empty() && image.layers.len() != 4) {
            return Err(RuntimeError::Configuration(
                "unsupported image layout".into(),
            ));
        }
        dabblebox_core::policy::relative_path(&image.rootfs)?;
        let mut layers = Vec::new();
        for layer in image.layers {
            dabblebox_core::policy::relative_path(&layer.file)?;
            let artifact = self
                .repository
                .chunks
                .ingest_file(tenant, &directory.join(layer.file))
                .await?;
            layers.push(Layer {
                name: layer.name,
                artifact,
            });
        }
        Ok(BootImage {
            disk: directory.join(image.rootfs),
            layers,
        })
    }
    fn existing(&self, request: &CreateSandbox, seed: Option<&str>) -> Result<Option<SandboxView>> {
        let state = self.state.lock().map_err(|_| RuntimeError::Worker)?;
        if let Some(record) = state.records.get(&request.id) {
            if record.request != *request || record.seed_image.as_deref() != seed {
                return Err(RuntimeError::Configuration(
                    "sandbox identity is already bound to another request".into(),
                ));
            }
            return Ok(Some(record.view.clone()));
        }
        Ok(None)
    }
    async fn wait_existing(&self, id: SandboxId, view: SandboxView) -> Result<SandboxView> {
        if let Some(handle) = self.handle(id)? {
            handle
                .wait_ready(Duration::from_millis(
                    self.config.runtime.startup_timeout_ms + 5000,
                ))
                .await
        } else {
            Ok(view)
        }
    }
    async fn launch(
        self: &Arc<Self>,
        request: CreateSandbox,
        seed_image: Option<String>,
        source: VmSource,
    ) -> Result<SandboxView> {
        let view = SandboxView {
            id: request.id,
            host: self.config.host_id,
            tenant: request.tenant.clone(),
            snapshot: request.snapshot,
            state: if seed_image.is_some() {
                SandboxState::Starting
            } else {
                SandboxState::Restoring
            },
            generation: 1,
            expires_unix_ms: unix_ms()?
                .checked_add(request.lifetime_seconds * 1000)
                .ok_or(RuntimeError::Worker)?,
            failure: None,
        };
        let (sender, receiver) = mpsc::channel(32);
        let (views, current) = watch::channel(view.clone());
        let handle = Handle { sender, current };
        let record = {
            let mut state = self.state.lock().map_err(|_| RuntimeError::Worker)?;
            if let Some(record) = state.records.get(&request.id) {
                if record.request != request || record.seed_image != seed_image {
                    return Err(RuntimeError::Configuration(
                        "sandbox identity conflict".into(),
                    ));
                }
                let existing = record.view.clone();
                drop(state);
                return self.wait_existing(request.id, existing).await;
            }
            if state.records.len() >= self.config.maximum_records || state.uids.is_empty() {
                return Err(RuntimeError::Configuration(
                    "host identity capacity reached".into(),
                ));
            }
            state.available.reserve(request.resources)?;
            let uid = state.uids.pop_first().ok_or(RuntimeError::Worker)?;
            let record = Record {
                version: 1,
                request: request.clone(),
                view,
                uid,
                resources_released: false,
                seed_image,
            };
            state.records.insert(request.id, record.clone());
            state.active.insert(request.id, handle.clone());
            record
        };
        if let Err(error) = self.journal.write(&record).await {
            let mut state = self.state.lock().map_err(|_| RuntimeError::Worker)?;
            state.available.release(request.resources)?;
            state.uids.insert(record.uid);
            state.active.remove(&request.id);
            state.records.remove(&request.id);
            return Err(error);
        }
        let manager = self.clone();
        self.tasks.spawn(async move {
            actor::run(manager, record, source, receiver, views).await;
        });
        handle
            .wait_ready(Duration::from_millis(
                self.config.runtime.startup_timeout_ms + 5000,
            ))
            .await
    }
    pub fn handle(&self, id: SandboxId) -> Result<Option<Handle>> {
        Ok(self
            .state
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .active
            .get(&id)
            .cloned())
    }
    pub fn get(&self, id: SandboxId) -> Result<Option<SandboxView>> {
        Ok(self
            .state
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .records
            .get(&id)
            .map(|record| record.view.clone()))
    }
    pub fn list(&self, after: Option<SandboxId>, limit: usize) -> Result<SandboxPage> {
        if limit == 0 || limit > 1000 {
            return Err(RuntimeError::Configuration(
                "page size must be within 1..=1000".into(),
            ));
        }
        let state = self.state.lock().map_err(|_| RuntimeError::Worker)?;
        let mut items = state
            .records
            .iter()
            .filter(|(id, _)| after.is_none_or(|after| **id > after))
            .take(limit + 1)
            .map(|(_, record)| record.view.clone())
            .collect::<Vec<_>>();
        let next = if items.len() > limit {
            items.truncate(limit);
            items.last().map(|view| view.id)
        } else {
            None
        };
        Ok(SandboxPage { items, next })
    }
    pub async fn update(&self, record: &Record) -> Result<()> {
        self.journal.write(record).await?;
        self.state
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .records
            .insert(record.view.id, record.clone());
        Ok(())
    }
    pub async fn finished(&self, mut record: Record, cleanup: bool) -> Result<()> {
        record.resources_released = cleanup;
        self.journal.write(&record).await?;
        let mut state = self.state.lock().map_err(|_| RuntimeError::Worker)?;
        if cleanup {
            state.available.release(record.request.resources)?;
            state.uids.insert(record.uid);
            state.active.remove(&record.view.id);
        }
        state.records.insert(record.view.id, record);
        Ok(())
    }
    pub async fn delete(&self, id: SandboxId) -> Result<SandboxView> {
        if let Some(handle) = self.handle(id)? {
            let (sender, receiver) = oneshot::channel();
            if handle.sender.send(VmCommand::Stop(sender)).await.is_ok() {
                return receiver.await.map_err(|_| RuntimeError::Worker)?;
            }
        }
        let record = self
            .state
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .records
            .get(&id)
            .cloned()
            .ok_or_else(|| RuntimeError::Configuration("sandbox not found".into()))?;
        if record.resources_released {
            return Ok(record.view);
        }
        discard_uncertain(&self.config.runtime, &record).await?;
        let mut record = record;
        record.view.state = SandboxState::Stopped;
        record.view.failure = None;
        let view = record.view.clone();
        self.finished(record, true).await?;
        Ok(view)
    }
    pub async fn capture(
        self: &Arc<Self>,
        sandbox: SandboxId,
        request: CaptureSnapshot,
    ) -> Result<SnapshotJob> {
        let view = self
            .get(sandbox)?
            .ok_or_else(|| RuntimeError::Configuration("sandbox not found".into()))?;
        let key = (view.tenant.clone(), request.id);
        let handle = self
            .handle(sandbox)?
            .ok_or_else(|| RuntimeError::Configuration("sandbox is not active".into()))?;
        let job = {
            let mut jobs = self.jobs.lock().map_err(|_| RuntimeError::Worker)?;
            if let Some(job) = jobs.get(&key) {
                if job.sandbox != sandbox {
                    return Err(RuntimeError::Configuration(
                        "snapshot identity conflict".into(),
                    ));
                }
                return Ok(job.clone());
            }
            if jobs.len() >= self.config.maximum_snapshot_jobs {
                return Err(RuntimeError::Configuration(
                    "snapshot job capacity reached".into(),
                ));
            }
            let job = SnapshotJob {
                id: request.id,
                tenant: view.tenant,
                sandbox,
                status: SnapshotStatus::Capturing,
                error: None,
            };
            jobs.insert(key.clone(), job.clone());
            job
        };
        let (accepted, acknowledgment) = oneshot::channel();
        let manager = self.clone();
        self.tasks.spawn(async move {
            if let Err(error)=manager.save_job(job.clone()).await{let _=accepted.send(Err(error));return;}
            let _=accepted.send(Ok(job.clone()));
            let (sender,receiver)=oneshot::channel();
            let capture=async{handle.sender.send(VmCommand::Capture(request,sender)).await.map_err(|_|RuntimeError::Worker)?;receiver.await.map_err(|_|RuntimeError::Worker)?}.await;
            let captured=match capture{Ok(captured)=>captured,Err(error)=>{if let Err(save)=manager.job_failed(key,error.to_string()).await{tracing::error!(error=%save,"snapshot failure journal update failed");}return;}};
            let directory=captured.directory.clone();let mut publishing=job;publishing.status=SnapshotStatus::Publishing;
            if let Err(error)=manager.save_job(publishing.clone()).await{let _=handle.sender.send(VmCommand::PublicationFailed).await;tracing::error!(error=%error,"snapshot publication journal failed");return;}
            let outcome=tokio::select! {_=manager.stop.cancelled()=>Err(RuntimeError::Cancelled),result=tokio::time::timeout(Duration::from_millis(manager.config.snapshot_timeout_ms),captured.publish(&manager.repository))=>result.map_err(|_|RuntimeError::Deadline).and_then(|result|result)};
            match outcome {
                Ok(manifest)=>{
                    match tokio::fs::try_exists(directory.join("disk.ext4")).await{Ok(true)=>{if let Ok(mut warm)=manager.warm.lock(){warm.insert(key.clone(),directory.join("disk.ext4"));}},Ok(false)=>{},Err(error)=>tracing::warn!(error=%error,"local snapshot cache unavailable")}
                    let _=handle.sender.send(VmCommand::Published(manifest)).await;
                    let mut ready=publishing;ready.status=SnapshotStatus::Ready;if let Err(error)=manager.save_job(ready).await{tracing::error!(error=%error,"snapshot job journal update failed");}
                }
                Err(error)=>{let _=handle.sender.send(VmCommand::PublicationFailed).await;if let Err(save)=manager.job_failed(key,error.to_string()).await{tracing::error!(error=%save,"snapshot failure journal update failed");}}
            }
        });
        acknowledgment.await.map_err(|_| RuntimeError::Worker)?
    }
    async fn save_job(&self, job: SnapshotJob) -> Result<()> {
        let path = self
            .config
            .runtime
            .root
            .join("jobs")
            .join(format!("{}-{}.json", job.tenant, job.id));
        let temporary = path.with_extension("partial");
        tokio::fs::write(&temporary, serde_json::to_vec(&job)?).await?;
        tokio::fs::rename(temporary, path).await?;
        self.jobs
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .insert((job.tenant.clone(), job.id), job);
        Ok(())
    }
    async fn job_failed(&self, key: (TenantId, SnapshotId), error: String) -> Result<()> {
        let mut job = self
            .jobs
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .get(&key)
            .cloned()
            .ok_or(RuntimeError::Worker)?;
        job.status = SnapshotStatus::Failed;
        job.error = Some(error);
        self.save_job(job).await
    }
    pub fn job(&self, tenant: &TenantId, id: SnapshotId) -> Result<Option<SnapshotJob>> {
        Ok(self
            .jobs
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .get(&(tenant.clone(), id))
            .cloned())
    }
    pub fn report(&self) -> Result<HostReport> {
        let state = self.state.lock().map_err(|_| RuntimeError::Worker)?;
        let occupied = self
            .config
            .capacity
            .vcpus
            .saturating_sub(state.available.vcpus);
        Ok(HostReport {
            id: self.config.host_id,
            endpoint: self.config.advertised_url.clone(),
            platform: self.config.runtime.platform.clone(),
            available: state.available,
            cache: self.repository.chunks.cache_sketch()?,
            fetch_bytes_per_second: self.config.fetch_bytes_per_second,
            busy_penalty_ms: u64::from(occupied)
                .saturating_mul(self.config.busy_penalty_per_vcpu_ms),
            draining: self.stop.is_cancelled(),
            allocations: state.active.keys().copied().collect(),
            boot_id: self.boot_id,
            sequence: self.sequence.fetch_add(1, Ordering::Relaxed),
        })
    }
}

pub async fn run(config: HostConfig) -> Result<()> {
    config.validate()?;
    require_host_features()?;
    verify_platform(&config.runtime).await?;
    tokio::fs::create_dir_all(&config.runtime.root).await?;
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&config.runtime.root, std::fs::Permissions::from_mode(0o700))
            .await?;
    }
    let repository = config.storage.open().await?;
    let layers = LayerMount::start(
        config.runtime.root.join("layers"),
        config.maximum_sandboxes * 8,
    )
    .await?;
    let stop = CancellationToken::new();
    let manager = Manager::new(config, repository, layers.catalog.clone(), stop.clone()).await?;
    let mut heartbeat = if let Some(connection) = &manager.config.control_plane {
        let token = dabblebox_api::Token::load(&connection.token_file)
            .await
            .map_err(|error| RuntimeError::Configuration(error.to_string()))?;
        let client =
            dabblebox_api::ApiClient::new(&connection.endpoint, token, Duration::from_secs(5))
                .map_err(|error| RuntimeError::Configuration(error.to_string()))?;
        let seconds = connection.heartbeat_seconds;
        let manager = manager.clone();
        let stopped = stop.clone();
        Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(seconds));
            loop {
                tokio::select! {_=stopped.cancelled()=>break,_=interval.tick()=>{match manager.report(){Ok(report)=>{let result=client.request::<_,dabblebox_core::protocol::Acknowledged>(reqwest::Method::PUT,"/v1/hosts",Some(&report),Uuid::new_v4()).await;if let Err(error)=result{tracing::warn!(error=%error,"host heartbeat failed");}},Err(error)=>tracing::error!(error=%error,"host inventory failed")}}}
            }
        }))
    } else {
        None
    };
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let outcome = tokio::select! {result=crate::http::serve(manager.clone(),stop.clone())=>result,_=tokio::signal::ctrl_c()=>Ok(()),_=terminate.recv()=>Ok(()),_=async{loop{tokio::time::sleep(Duration::from_secs(1)).await;if layers.is_finished(){break;}}}=>Err(RuntimeError::Worker)};
    stop.cancel();
    manager.tasks.close();
    manager.tasks.wait().await;
    if let Some(task) = heartbeat.take() {
        task.await.map_err(|_| RuntimeError::Worker)?;
    }
    layers.stop().await?;
    manager.repository.chunks.shutdown().await;
    outcome
}
