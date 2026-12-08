use dabblebox_core::{
    HostId, SandboxId,
    manifest::SnapshotManifest,
    placement::{Capacity, HostReport, PlacementCandidate, choose_host},
    protocol::{CreateSandbox, SandboxPage, SandboxView},
    state::SandboxState,
};
use serde::{Deserialize, Serialize};
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, RwLock},
    time::Duration,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("state database operation failed")]
    Database(#[from] sqlx::Error),
    #[error("invalid saved state")]
    Encoding(#[from] serde_json::Error),
    #[error(transparent)]
    Contract(#[from] dabblebox_core::ContractError),
    #[error("state conflict: {0}")]
    Conflict(String),
    #[error("resource not found")]
    NotFound,
    #[error("state capacity exhausted")]
    Capacity,
    #[error("state worker failed")]
    Worker,
}
type Result<T> = std::result::Result<T, Error>;
pub struct Database {
    pool: SqlitePool,
    hosts: RwLock<BTreeMap<HostId, Arc<HostReport>>>,
    maximum_hosts: usize,
    maximum_records: usize,
    lease_ms: u64,
    workers: Arc<tokio::sync::Semaphore>,
    tasks: tokio_util::task::TaskTracker,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Assignment {
    pub request: CreateSandbox,
    pub view: SandboxView,
    pub endpoint: String,
}

impl Database {
    pub async fn open(
        path: &Path,
        maximum_hosts: usize,
        maximum_records: usize,
        lease_seconds: u64,
    ) -> Result<Self> {
        if maximum_hosts == 0
            || maximum_hosts > 4096
            || maximum_records == 0
            || maximum_records > 1_000_000
            || !(5..=300).contains(&lease_seconds)
        {
            return Err(Error::Conflict("invalid control-plane limits".into()));
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(2));
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await?;
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS schema_version(version INTEGER NOT NULL); INSERT INTO schema_version(version) SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM schema_version);").execute(&pool).await?;
        let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await?;
        if version != 1 {
            return Err(Error::Conflict("unsupported state schema version".into()));
        }
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS hosts(id TEXT PRIMARY KEY, endpoint TEXT NOT NULL, report TEXT NOT NULL, last_seen INTEGER NOT NULL, boot_id TEXT NOT NULL, sequence INTEGER NOT NULL, boot_generation INTEGER NOT NULL, cpu INTEGER NOT NULL, memory INTEGER NOT NULL, disk INTEGER NOT NULL, reserved_cpu INTEGER NOT NULL DEFAULT 0, reserved_memory INTEGER NOT NULL DEFAULT 0, reserved_disk INTEGER NOT NULL DEFAULT 0, draining INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS sandboxes(id TEXT PRIMARY KEY, tenant TEXT NOT NULL, host_id TEXT NOT NULL REFERENCES hosts(id), request TEXT NOT NULL, view TEXT NOT NULL, cpu INTEGER NOT NULL, memory INTEGER NOT NULL, disk INTEGER NOT NULL, released INTEGER NOT NULL DEFAULT 0); CREATE INDEX IF NOT EXISTS sandbox_host ON sandboxes(host_id,released); CREATE INDEX IF NOT EXISTS host_liveness ON hosts(last_seen,draining);").execute(&pool).await?;
        let rows = sqlx::query("SELECT report FROM hosts LIMIT ?")
            .bind(integer(maximum_hosts as u64 + 1)?)
            .fetch_all(&pool)
            .await?;
        if rows.len() > maximum_hosts {
            return Err(Error::Capacity);
        }
        let mut hosts = BTreeMap::new();
        for row in rows {
            let report: HostReport = serde_json::from_str(row.try_get("report")?)?;
            hosts.insert(report.id, Arc::new(report));
        }
        Ok(Self {
            pool,
            hosts: RwLock::new(hosts),
            maximum_hosts,
            maximum_records,
            lease_ms: lease_seconds * 1000,
            workers: Arc::new(tokio::sync::Semaphore::new(4)),
            tasks: tokio_util::task::TaskTracker::new(),
        })
    }
    pub async fn shutdown(&self) {
        self.workers.close();
        self.tasks.close();
        self.tasks.wait().await;
        self.pool.close().await;
    }
    pub async fn register(&self, report: HostReport, now: u64) -> Result<()> {
        report.platform.validate()?;
        report.cache.validate()?;
        if report.allocations.len() > 65536
            || report.allocations.iter().collect::<BTreeSet<_>>().len() != report.allocations.len()
            || report.fetch_bytes_per_second == 0
        {
            return Err(Error::Conflict("invalid host report".into()));
        }
        if report.boot_generation == 0 {
            return Err(Error::Conflict(
                "host boot generation must be positive".into(),
            ));
        }
        let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let existing = sqlx::query("SELECT boot_id,sequence,boot_generation FROM hosts WHERE id=?")
            .bind(report.id.to_string())
            .fetch_optional(&mut *transaction)
            .await?;
        if let Some(existing) = existing {
            let generation: i64 = existing.try_get("boot_generation")?;
            if generation > integer(report.boot_generation)? {
                return Err(Error::Conflict("stale host generation".into()));
            }
            if generation == integer(report.boot_generation)? {
                if existing.try_get::<String, _>("boot_id")? != report.boot_id.to_string() {
                    return Err(Error::Conflict(
                        "host generation is already owned by another process".into(),
                    ));
                }
                if existing.try_get::<i64, _>("sequence")? >= integer(report.sequence)? {
                    return Ok(());
                }
            }
        } else {
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM hosts")
                .fetch_one(&mut *transaction)
                .await?;
            if count >= self.maximum_hosts as i64 {
                return Err(Error::Capacity);
            }
        }
        let allocations = serde_json::to_string(&report.allocations)?;
        let managed=sqlx::query("SELECT COALESCE(SUM(cpu),0) cpu,COALESCE(SUM(memory),0) memory,COALESCE(SUM(disk),0) disk FROM sandboxes WHERE host_id=? AND id IN (SELECT value FROM json_each(?))").bind(report.id.to_string()).bind(allocations).fetch_one(&mut *transaction).await?;
        let cpu = integer(u64::from(report.available.vcpus))?
            .checked_add(managed.try_get("cpu")?)
            .ok_or(Error::Capacity)?;
        let memory = integer(report.available.memory_mib)?
            .checked_add(managed.try_get("memory")?)
            .ok_or(Error::Capacity)?;
        let disk = integer(report.available.scratch_bytes)?
            .checked_add(managed.try_get("disk")?)
            .ok_or(Error::Capacity)?;
        sqlx::query("INSERT INTO hosts(id,endpoint,report,last_seen,boot_id,sequence,boot_generation,cpu,memory,disk,draining) VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET endpoint=excluded.endpoint,report=excluded.report,last_seen=excluded.last_seen,boot_id=excluded.boot_id,sequence=excluded.sequence,boot_generation=excluded.boot_generation,cpu=excluded.cpu,memory=excluded.memory,disk=excluded.disk,draining=excluded.draining")
            .bind(report.id.to_string()).bind(&report.endpoint).bind(serde_json::to_string(&report)?).bind(integer(now)?).bind(report.boot_id.to_string()).bind(integer(report.sequence)?).bind(integer(report.boot_generation)?).bind(cpu).bind(memory).bind(disk).bind(report.draining).execute(&mut *transaction).await?;
        transaction.commit().await?;
        let mut hosts = self.hosts.write().map_err(|_| Error::Worker)?;
        let newer = hosts.get(&report.id).is_none_or(|current| {
            (report.boot_generation, report.sequence) > (current.boot_generation, current.sequence)
        });
        if newer {
            hosts.insert(report.id, Arc::new(report));
        }
        Ok(())
    }
    pub async fn assignment(&self, id: SandboxId) -> Result<Assignment> {
        let row=sqlx::query("SELECT sandboxes.request,sandboxes.view,hosts.endpoint FROM sandboxes JOIN hosts ON hosts.id=sandboxes.host_id WHERE sandboxes.id=?").bind(id.to_string()).fetch_optional(&self.pool).await?.ok_or(Error::NotFound)?;
        Ok(Assignment {
            request: serde_json::from_str(row.try_get("request")?)?,
            view: serde_json::from_str(row.try_get("view")?)?,
            endpoint: row.try_get("endpoint")?,
        })
    }
    pub async fn reserve(
        &self,
        request: CreateSandbox,
        snapshot: Arc<SnapshotManifest>,
        now: u64,
    ) -> Result<Assignment> {
        request.validate()?;
        snapshot.validate()?;
        if snapshot.tenant != request.tenant
            || snapshot.id != request.snapshot
            || snapshot.vcpus != request.resources.vcpus
            || snapshot.memory_mib != request.resources.memory_mib
            || snapshot.disk.bytes > request.resources.scratch_bytes
        {
            return Err(Error::Conflict(
                "requested resources do not match the snapshot".into(),
            ));
        }
        match self.assignment(request.id).await {
            Ok(existing) => return same_request(existing, &request),
            Err(Error::NotFound) => {}
            Err(error) => return Err(error),
        }
        let rows=sqlx::query("SELECT id,cpu-reserved_cpu cpu,memory-reserved_memory memory,disk-reserved_disk disk FROM hosts WHERE draining=0 AND last_seen>=?").bind(integer(now.saturating_sub(self.lease_ms))?).fetch_all(&self.pool).await?;
        let candidates = {
            let cache = self.hosts.read().map_err(|_| Error::Worker)?;
            let mut candidates = Vec::new();
            for row in rows {
                let id: HostId = row
                    .try_get::<String, _>("id")?
                    .parse()
                    .map_err(|_| Error::Worker)?;
                if let Some(report) = cache.get(&id) {
                    let available = Capacity {
                        vcpus: u32::try_from(row.try_get::<i64, _>("cpu")?.max(0))
                            .map_err(|_| Error::Worker)?,
                        memory_mib: row.try_get::<i64, _>("memory")?.max(0) as u64,
                        scratch_bytes: row.try_get::<i64, _>("disk")?.max(0) as u64,
                    };
                    candidates.push((report.clone(), available));
                }
            }
            candidates
        };
        let mut candidates = candidates;
        while !candidates.is_empty() {
            let data = candidates;
            let manifest = snapshot.clone();
            let wanted = request.resources;
            let permit = self
                .workers
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Error::Capacity)?;
            let (placement, remaining) = self
                .tasks
                .spawn_blocking(move || {
                    let _permit = permit;
                    let placement = choose_host(
                        data.iter().map(|(host, available)| PlacementCandidate {
                            host,
                            available: *available,
                        }),
                        &manifest,
                        wanted,
                    );
                    (placement, data)
                })
                .await
                .map_err(|_| Error::Worker)?;
            candidates = remaining;
            let placement = match placement {
                Ok(placement) => placement,
                Err(dabblebox_core::ContractError::Capacity(_)) => break,
                Err(error) => return Err(error.into()),
            };
            let report = candidates
                .iter()
                .find(|(report, _)| report.id == placement.host)
                .map(|(report, _)| report)
                .ok_or(Error::Worker)?;
            let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
            let existing: Option<String> =
                sqlx::query_scalar("SELECT request FROM sandboxes WHERE id=?")
                    .bind(request.id.to_string())
                    .fetch_optional(&mut *transaction)
                    .await?;
            if existing.is_some() {
                transaction.rollback().await?;
                return same_request(self.assignment(request.id).await?, &request);
            }
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sandboxes")
                .fetch_one(&mut *transaction)
                .await?;
            if count >= self.maximum_records as i64 {
                return Err(Error::Capacity);
            }
            let changed=sqlx::query("UPDATE hosts SET reserved_cpu=reserved_cpu+?,reserved_memory=reserved_memory+?,reserved_disk=reserved_disk+? WHERE id=? AND boot_id=? AND draining=0 AND last_seen>=? AND cpu-reserved_cpu>=? AND memory-reserved_memory>=? AND disk-reserved_disk>=?")
                .bind(i64::from(wanted.vcpus)).bind(i64::from(wanted.memory_mib)).bind(integer(wanted.scratch_bytes)?).bind(report.id.to_string()).bind(report.boot_id.to_string()).bind(integer(now.saturating_sub(self.lease_ms))?).bind(i64::from(wanted.vcpus)).bind(i64::from(wanted.memory_mib)).bind(integer(wanted.scratch_bytes)?).execute(&mut *transaction).await?;
            if changed.rows_affected() == 0 {
                transaction.rollback().await?;
                candidates.retain(|(report, _)| report.id != placement.host);
                continue;
            }
            let view = SandboxView {
                id: request.id,
                host: report.id,
                tenant: request.tenant.clone(),
                snapshot: request.snapshot,
                state: SandboxState::Reserved,
                generation: 1,
                revision: 0,
                expires_unix_ms: now
                    .checked_add(request.lifetime_seconds * 1000)
                    .ok_or(Error::Capacity)?,
                failure: None,
                resources_released: false,
            };
            sqlx::query("INSERT INTO sandboxes(id,tenant,host_id,request,view,cpu,memory,disk) VALUES(?,?,?,?,?,?,?,?)").bind(request.id.to_string()).bind(request.tenant.to_string()).bind(report.id.to_string()).bind(serde_json::to_string(&request)?).bind(serde_json::to_string(&view)?).bind(i64::from(wanted.vcpus)).bind(i64::from(wanted.memory_mib)).bind(integer(wanted.scratch_bytes)?).execute(&mut *transaction).await?;
            transaction.commit().await?;
            return Ok(Assignment {
                request,
                view,
                endpoint: report.endpoint.clone(),
            });
        }
        // Another create can claim the last slot for this same ID after our first lookup.
        match self.assignment(request.id).await {
            Ok(existing) => same_request(existing, &request),
            Err(Error::NotFound) => Err(Error::Capacity),
            Err(error) => Err(error),
        }
    }
    pub async fn update(&self, view: &SandboxView) -> Result<()> {
        let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let row = sqlx::query("SELECT request,view,released FROM sandboxes WHERE id=?")
            .bind(view.id.to_string())
            .fetch_optional(&mut *transaction)
            .await?
            .ok_or(Error::NotFound)?;
        let request: CreateSandbox = serde_json::from_str(row.try_get("request")?)?;
        let host: String = sqlx::query_scalar("SELECT host_id FROM sandboxes WHERE id=?")
            .bind(view.id.to_string())
            .fetch_one(&mut *transaction)
            .await?;
        if request.tenant != view.tenant
            || request.snapshot != view.snapshot
            || host != view.host.to_string()
        {
            return Err(Error::Conflict(
                "host response changed the sandbox identity".into(),
            ));
        }
        let previous: SandboxView = serde_json::from_str(row.try_get("view")?)?;
        if view.revision <= previous.revision {
            return Ok(());
        }
        if view.resources_released
            && !matches!(view.state, SandboxState::Stopped | SandboxState::Failed)
        {
            return Err(Error::Conflict(
                "active sandbox cannot release its resources".into(),
            ));
        }
        let released: bool = row.try_get("released")?;
        if released && !view.resources_released {
            return Err(Error::Conflict(
                "released sandbox cannot become active again".into(),
            ));
        }
        if view.resources_released && !released {
            sqlx::query("UPDATE hosts SET reserved_cpu=reserved_cpu-?,reserved_memory=reserved_memory-?,reserved_disk=reserved_disk-? WHERE id=?").bind(i64::from(request.resources.vcpus)).bind(i64::from(request.resources.memory_mib)).bind(integer(request.resources.scratch_bytes)?).bind(host).execute(&mut *transaction).await?;
        }
        sqlx::query("UPDATE sandboxes SET view=?,released=? WHERE id=?")
            .bind(serde_json::to_string(view)?)
            .bind(view.resources_released)
            .bind(view.id.to_string())
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(())
    }
    pub async fn list(&self, after: Option<SandboxId>, limit: usize) -> Result<SandboxPage> {
        if limit == 0 || limit > 1000 {
            return Err(Error::Conflict("invalid page size".into()));
        }
        let rows = sqlx::query("SELECT view FROM sandboxes WHERE id>? ORDER BY id LIMIT ?")
            .bind(after.map(|id| id.to_string()).unwrap_or_default())
            .bind((limit + 1) as i64)
            .fetch_all(&self.pool)
            .await?;
        let mut items = rows
            .into_iter()
            .map(|row| Ok(serde_json::from_str::<SandboxView>(row.try_get("view")?)?))
            .collect::<Result<Vec<_>>>()?;
        let next = if items.len() > limit {
            items.truncate(limit);
            items.last().map(|view| view.id)
        } else {
            None
        };
        Ok(SandboxPage { items, next })
    }
    pub async fn active(&self, after: Option<SandboxId>, limit: usize) -> Result<Vec<Assignment>> {
        let rows=sqlx::query("SELECT sandboxes.request,sandboxes.view,hosts.endpoint FROM sandboxes JOIN hosts ON hosts.id=sandboxes.host_id WHERE released=0 AND sandboxes.id>? ORDER BY sandboxes.id LIMIT ?").bind(after.map(|id| id.to_string()).unwrap_or_default()).bind(limit.min(128) as i64).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(Assignment {
                    request: serde_json::from_str(row.try_get("request")?)?,
                    view: serde_json::from_str(row.try_get("view")?)?,
                    endpoint: row.try_get("endpoint")?,
                })
            })
            .collect()
    }
}
fn integer(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::Conflict("integer exceeds database bounds".into()))
}
fn same_request(existing: Assignment, request: &CreateSandbox) -> Result<Assignment> {
    if existing.request != *request {
        return Err(Error::Conflict(
            "sandbox identity belongs to a different request".into(),
        ));
    }
    Ok(existing)
}
