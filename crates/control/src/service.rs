use crate::{
    config::Config,
    database::{Assignment, Database, Error},
};
use axum::{
    Extension, Json, Router,
    extract::{Path, Query, State},
    routing::{get, post, put},
};
use dabblebox_api::{ApiClient, ApiFailure, ApiTransport, Auth, Token};
use dabblebox_core::{
    SandboxId, SnapshotId, TenantId,
    placement::HostReport,
    protocol::{
        Acknowledged, CaptureSnapshot, CreateSandbox, ExecRequest, ExecResult, FileData, FileRead,
        FileWrite, SandboxPage, SandboxView, SnapshotJob,
    },
};
use dabblebox_storage::SnapshotRepository;
use serde::Deserialize;
use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct Control {
    database: Database,
    repository: SnapshotRepository,
    host_transport: ApiTransport,
    deadline: Duration,
}
impl Control {
    fn client(&self, assignment: &Assignment) -> Result<ApiClient, ApiFailure> {
        self.host_transport
            .for_endpoint(&assignment.endpoint, self.deadline)
            .map_err(ApiFailure::internal)
    }
    async fn observe(&self, id: SandboxId) -> Result<SandboxView, ApiFailure> {
        let assignment = self.database.assignment(id).await.map_err(database_error)?;
        let view: SandboxView = self
            .client(&assignment)?
            .get(&format!("/v1/sandboxes/{id}"))
            .await
            .map_err(upstream_error)?;
        self.database.update(&view).await.map_err(database_error)?;
        Ok(view)
    }
}

pub async fn run(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    if config.request_timeout_ms == 0 || config.request_timeout_ms > 7_200_000 {
        return Err("invalid control-plane request deadline".into());
    }
    if let Some(parent) = config.database.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let database = Database::open(
        &config.database,
        config.maximum_hosts,
        config.maximum_records,
        config.lease_seconds,
    )
    .await?;
    let repository = config.storage.open().await?;
    let host_transport = ApiTransport::new(Token::load(&config.host_token_file).await?)?;
    let deadline = Duration::from_millis(config.request_timeout_ms);
    let control = Arc::new(Control {
        database,
        repository,
        host_transport,
        deadline,
    });
    let api = Auth::new(
        Token::load(&config.api_token_file).await?,
        config.maximum_requests,
        deadline,
    )?;
    let registration = Auth::new(
        Token::load(&config.registration_token_file).await?,
        config.maximum_requests,
        deadline,
    )?;
    let public = Router::new()
        .route("/v1/sandboxes", post(create).get(list))
        .route("/v1/sandboxes/{id}", get(inspect).delete(delete))
        .route("/v1/sandboxes/{id}/exec", post(execute))
        .route("/v1/sandboxes/{id}/files", get(read_file).put(write_file))
        .route("/v1/sandboxes/{id}/snapshots", post(capture))
        .route(
            "/v1/sandboxes/{id}/snapshot-jobs/{snapshot}",
            get(snapshot_job),
        )
        .route("/v1/snapshots/{tenant}/{id}", get(snapshot))
        .with_state(control.clone());
    let hosts = Router::new()
        .route("/v1/hosts", put(register))
        .with_state(control.clone());
    let router = api.protect(public).merge(registration.protect(hosts));
    let stop = CancellationToken::new();
    let cancelled = stop.clone();
    let owner = control.clone();
    let reconcile = tokio::spawn(async move {
        use futures::{StreamExt, stream};
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut after = None;
        loop {
            tokio::select! { _ = cancelled.cancelled() => break, _ = interval.tick() => {} }
            let active = match owner.database.active(after, 128).await {
                Ok(active) => active,
                Err(error) => {
                    tracing::error!(error=%error, "control-plane reconciliation failed");
                    continue;
                }
            };
            after = if active.len() == 128 {
                active.last().map(|item| item.view.id)
            } else {
                None
            };
            let observations = stream::iter(active).map(|assignment| {
                let owner = &owner;
                async move {
                    let result = async {
                        let client = owner.host_transport.for_endpoint(&assignment.endpoint, Duration::from_secs(5))?;
                        if now().is_ok_and(|now| now >= assignment.view.expires_unix_ms) {
                            client.request::<(), SandboxView>(reqwest::Method::DELETE, &format!("/v1/sandboxes/{}", assignment.view.id), None, Uuid::new_v4()).await
                        } else { client.get(&format!("/v1/sandboxes/{}", assignment.view.id)).await }
                    }.await;
                    match result {
                        Ok(view) => { if let Err(error) = owner.database.update(&view).await { tracing::error!(error=%error, "sandbox observation could not be persisted"); } }
                        Err(error) => tracing::warn!(sandbox=%assignment.view.id, error=%error, "sandbox state remains uncertain; reservation retained"),
                    }
                }
            }).buffer_unordered(8).collect::<Vec<_>>();
            tokio::select! { _ = cancelled.cancelled() => break, _ = observations => {} }
        }
    });
    let server = dabblebox_api::server::serve(
        router,
        config.listen,
        config.tls,
        config.maximum_requests,
        stop.clone(),
    );
    tokio::pin!(server);
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let signal = async {
        #[cfg(unix)]
        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}};
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    };
    let result = tokio::select! {result=&mut server=>result,_=signal=>{stop.cancel();server.await}};
    stop.cancel();
    reconcile.await?;
    control.database.shutdown().await;
    control.repository.chunks.shutdown().await;
    result?;
    Ok(())
}

fn now() -> Result<u64, ApiFailure> {
    let value = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(ApiFailure::internal)?
        .as_millis();
    u64::try_from(value).map_err(ApiFailure::internal)
}
fn database_error(error: Error) -> ApiFailure {
    match error {
        Error::NotFound => ApiFailure::missing(),
        Error::Conflict(message) => ApiFailure::conflict(message),
        Error::Capacity => ApiFailure::unavailable("no compatible capacity is currently available"),
        Error::Contract(error) => ApiFailure::invalid(error.to_string()),
        other => ApiFailure::internal(other),
    }
}
fn upstream_error(error: dabblebox_api::client::ClientError) -> ApiFailure {
    tracing::warn!(error=%error,"host operation failed");
    ApiFailure::unavailable(
        "host result is uncertain; retry creation with the same sandbox identity or inspect its state",
    )
}
async fn register(
    State(control): State<Arc<Control>>,
    Json(report): Json<HostReport>,
) -> Result<Json<Acknowledged>, ApiFailure> {
    // Registration is privileged; origins are still validated before persisting routing metadata.
    control
        .host_transport
        .for_endpoint(&report.endpoint, control.deadline)
        .map_err(|_| ApiFailure::invalid("invalid host endpoint"))?;
    control
        .database
        .register(report, now()?)
        .await
        .map_err(database_error)?;
    Ok(Json(Acknowledged { acknowledged: true }))
}
async fn create(
    State(control): State<Arc<Control>>,
    Extension(request_id): Extension<Uuid>,
    Json(request): Json<CreateSandbox>,
) -> Result<Json<SandboxView>, ApiFailure> {
    let start = Instant::now();
    let manifest = control
        .repository
        .load(&request.tenant, request.snapshot)
        .await
        .map_err(ApiFailure::internal)?;
    let loaded = Instant::now();
    let assignment = control
        .database
        .reserve(request, manifest, now()?)
        .await
        .map_err(database_error)?;
    let reserved = Instant::now();
    let view = control
        .client(&assignment)?
        .request(
            reqwest::Method::POST,
            "/v1/sandboxes",
            Some(&assignment.request),
            request_id,
        )
        .await
        .map_err(upstream_error)?;
    let host_ready = Instant::now();
    control
        .database
        .update(&view)
        .await
        .map_err(database_error)?;
    tracing::debug!(
        sandbox = %view.id,
        host = %view.host,
        manifest_us = (loaded - start).as_micros(),
        reservation_us = (reserved - loaded).as_micros(),
        host_create_us = (host_ready - reserved).as_micros(),
        record_ready_us = host_ready.elapsed().as_micros(),
        "sandbox create timings"
    );
    Ok(Json(view))
}
async fn inspect(
    State(control): State<Arc<Control>>,
    Path(id): Path<SandboxId>,
) -> Result<Json<SandboxView>, ApiFailure> {
    Ok(Json(control.observe(id).await?))
}
async fn delete(
    State(control): State<Arc<Control>>,
    Path(id): Path<SandboxId>,
    Extension(request_id): Extension<Uuid>,
) -> Result<Json<SandboxView>, ApiFailure> {
    let assignment = control
        .database
        .assignment(id)
        .await
        .map_err(database_error)?;
    let view = control
        .client(&assignment)?
        .request::<(), SandboxView>(
            reqwest::Method::DELETE,
            &format!("/v1/sandboxes/{id}"),
            None,
            request_id,
        )
        .await
        .map_err(upstream_error)?;
    control
        .database
        .update(&view)
        .await
        .map_err(database_error)?;
    Ok(Json(view))
}
#[derive(Deserialize)]
struct PageQuery {
    after: Option<SandboxId>,
    limit: Option<usize>,
}
async fn list(
    State(control): State<Arc<Control>>,
    Query(page): Query<PageQuery>,
) -> Result<Json<SandboxPage>, ApiFailure> {
    Ok(Json(
        control
            .database
            .list(page.after, page.limit.unwrap_or(100))
            .await
            .map_err(database_error)?,
    ))
}
async fn execute(
    State(control): State<Arc<Control>>,
    Path(id): Path<SandboxId>,
    Extension(request_id): Extension<Uuid>,
    Json(request): Json<ExecRequest>,
) -> Result<Json<ExecResult>, ApiFailure> {
    request
        .validate()
        .map_err(|error| ApiFailure::invalid(error.to_string()))?;
    let start = Instant::now();
    let assignment = control
        .database
        .assignment(id)
        .await
        .map_err(database_error)?;
    let routed = Instant::now();
    let result = control
        .client(&assignment)?
        .request(
            reqwest::Method::POST,
            &format!("/v1/sandboxes/{id}/exec"),
            Some(&request),
            request_id,
        )
        .await
        .map_err(upstream_error)?;
    tracing::debug!(
        sandbox = %id,
        host = %assignment.view.host,
        assignment_us = (routed - start).as_micros(),
        host_exec_us = routed.elapsed().as_micros(),
        "sandbox command timings"
    );
    Ok(Json(result))
}
async fn write_file(
    State(control): State<Arc<Control>>,
    Path(id): Path<SandboxId>,
    Extension(request_id): Extension<Uuid>,
    Json(request): Json<FileWrite>,
) -> Result<Json<Acknowledged>, ApiFailure> {
    let assignment = control
        .database
        .assignment(id)
        .await
        .map_err(database_error)?;
    Ok(Json(
        control
            .client(&assignment)?
            .request(
                reqwest::Method::PUT,
                &format!("/v1/sandboxes/{id}/files"),
                Some(&request),
                request_id,
            )
            .await
            .map_err(upstream_error)?,
    ))
}
async fn read_file(
    State(control): State<Arc<Control>>,
    Path(id): Path<SandboxId>,
    Query(request): Query<FileRead>,
) -> Result<Json<FileData>, ApiFailure> {
    dabblebox_core::policy::relative_path(&request.path)
        .map_err(|error| ApiFailure::invalid(error.to_string()))?;
    let assignment = control
        .database
        .assignment(id)
        .await
        .map_err(database_error)?;
    let mut url = reqwest::Url::parse("http://localhost").map_err(ApiFailure::internal)?;
    url.set_path(&format!("/v1/sandboxes/{id}/files"));
    url.query_pairs_mut()
        .append_pair("path", &request.path)
        .append_pair("max_bytes", &request.max_bytes.to_string());
    Ok(Json(
        control
            .client(&assignment)?
            .get(&format!(
                "{}?{}",
                url.path(),
                url.query()
                    .ok_or_else(|| ApiFailure::internal("query missing"))?
            ))
            .await
            .map_err(upstream_error)?,
    ))
}
async fn capture(
    State(control): State<Arc<Control>>,
    Path(id): Path<SandboxId>,
    Extension(request_id): Extension<Uuid>,
    Json(request): Json<CaptureSnapshot>,
) -> Result<Json<SnapshotJob>, ApiFailure> {
    let assignment = control
        .database
        .assignment(id)
        .await
        .map_err(database_error)?;
    Ok(Json(
        control
            .client(&assignment)?
            .request(
                reqwest::Method::POST,
                &format!("/v1/sandboxes/{id}/snapshots"),
                Some(&request),
                request_id,
            )
            .await
            .map_err(upstream_error)?,
    ))
}
async fn snapshot(
    State(control): State<Arc<Control>>,
    Path((tenant, id)): Path<(TenantId, SnapshotId)>,
) -> Result<Json<dabblebox_core::manifest::SnapshotManifest>, ApiFailure> {
    Ok(Json(
        (*control
            .repository
            .load(&tenant, id)
            .await
            .map_err(ApiFailure::internal)?)
        .clone(),
    ))
}

async fn snapshot_job(
    State(control): State<Arc<Control>>,
    Path((id, snapshot)): Path<(SandboxId, SnapshotId)>,
) -> Result<Json<SnapshotJob>, ApiFailure> {
    let assignment = control
        .database
        .assignment(id)
        .await
        .map_err(database_error)?;
    Ok(Json(
        control
            .client(&assignment)?
            .get(&format!(
                "/v1/snapshot-jobs/{}/{snapshot}",
                assignment.request.tenant
            ))
            .await
            .map_err(upstream_error)?,
    ))
}
