use crate::manager::Manager;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    routing::{get, post},
};
use dabblebox_api::{ApiFailure, Auth, Token};
use dabblebox_core::{
    ChunkId, SandboxId, SnapshotId, TenantId,
    placement::HostReport,
    protocol::{
        Acknowledged, CaptureSnapshot, CreateSandbox, ExecRequest, ExecResult, FileData, FileRead,
        FileWrite, GuestOperation, GuestReply, SandboxPage, SandboxView, SeedSnapshot, SnapshotJob,
    },
};
use dabblebox_runtime::{Result, RuntimeError};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub async fn serve(manager: Arc<Manager>, stop: CancellationToken) -> Result<()> {
    let config = &manager.config;
    let deadline = Duration::from_millis(config.request_timeout_ms);
    let token = Token::load(&config.api_token_file)
        .await
        .map_err(|error| RuntimeError::Configuration(error.to_string()))?;
    let peer = Token::load(&config.peer_token_file)
        .await
        .map_err(|error| RuntimeError::Configuration(error.to_string()))?;
    let protected = Router::new()
        .route("/v1/host", get(report))
        .route("/v1/sandboxes", post(create).get(list))
        .route("/v1/sandboxes/{id}", get(inspect).delete(delete))
        .route("/v1/sandboxes/{id}/exec", post(execute))
        .route("/v1/sandboxes/{id}/files", get(read_file).put(write_file))
        .route("/v1/sandboxes/{id}/snapshots", post(capture))
        .route(
            "/v1/sandboxes/{id}/snapshot-jobs/{snapshot}",
            get(sandbox_job),
        )
        .route("/v1/seeds", post(seed))
        .route("/v1/snapshots/{tenant}/{id}", get(snapshot))
        .route("/v1/snapshot-jobs/{tenant}/{id}", get(job))
        .with_state(manager.clone());
    let caches = Router::new()
        .route("/v1/cache/{tenant}/{id}", get(cache))
        .with_state(manager.clone());
    let auth = Auth::new(token, config.maximum_requests, deadline)
        .map_err(|error| RuntimeError::Configuration(error.to_string()))?;
    let peer_auth = Auth::new(
        peer,
        config.storage.concurrent_fetches,
        Duration::from_millis(config.storage.timeout_ms),
    )
    .map_err(|error| RuntimeError::Configuration(error.to_string()))?;
    let router = auth.protect(protected).merge(peer_auth.protect(caches));
    let tls = config.tls.clone().map(|tls| dabblebox_api::TlsConfig {
        certificate: tls.certificate,
        private_key: tls.private_key,
    });
    dabblebox_api::server::serve(router, config.listen, tls, config.maximum_requests, stop)
        .await
        .map_err(|error| RuntimeError::Configuration(error.to_string()))
}
fn failure(error: RuntimeError) -> ApiFailure {
    match error {
        RuntimeError::Configuration(message) => ApiFailure::conflict(message),
        RuntimeError::Contract(error) => ApiFailure::invalid(error.to_string()),
        RuntimeError::Deadline => {
            ApiFailure::unavailable("operation timed out; inspect its identity before retrying")
        }
        other => ApiFailure::internal(other),
    }
}
fn active(
    manager: &Manager,
    id: SandboxId,
) -> std::result::Result<crate::actor::Handle, ApiFailure> {
    manager
        .handle(id)
        .map_err(failure)?
        .ok_or_else(ApiFailure::missing)
}
async fn create(
    State(manager): State<Arc<Manager>>,
    Json(request): Json<CreateSandbox>,
) -> std::result::Result<Json<SandboxView>, ApiFailure> {
    Ok(Json(manager.create(request).await.map_err(failure)?))
}
async fn inspect(
    State(manager): State<Arc<Manager>>,
    Path(id): Path<SandboxId>,
) -> std::result::Result<Json<SandboxView>, ApiFailure> {
    Ok(Json(
        manager
            .get(id)
            .map_err(failure)?
            .ok_or_else(ApiFailure::missing)?,
    ))
}
async fn delete(
    State(manager): State<Arc<Manager>>,
    Path(id): Path<SandboxId>,
) -> std::result::Result<Json<SandboxView>, ApiFailure> {
    Ok(Json(manager.delete(id).await.map_err(failure)?))
}
#[derive(Deserialize)]
struct PageQuery {
    after: Option<SandboxId>,
    limit: Option<usize>,
}
async fn list(
    State(manager): State<Arc<Manager>>,
    Query(page): Query<PageQuery>,
) -> std::result::Result<Json<SandboxPage>, ApiFailure> {
    Ok(Json(
        manager
            .list(page.after, page.limit.unwrap_or(100))
            .map_err(failure)?,
    ))
}
async fn report(
    State(manager): State<Arc<Manager>>,
) -> std::result::Result<Json<HostReport>, ApiFailure> {
    Ok(Json(manager.report().map_err(failure)?))
}
async fn execute(
    State(manager): State<Arc<Manager>>,
    Path(id): Path<SandboxId>,
    Json(request): Json<ExecRequest>,
) -> std::result::Result<Json<ExecResult>, ApiFailure> {
    request
        .validate()
        .map_err(|error| ApiFailure::invalid(error.to_string()))?;
    if request.timeout_ms + 2000 > manager.config.request_timeout_ms {
        return Err(ApiFailure::invalid(
            "command timeout exceeds the host request deadline",
        ));
    }
    let timeout = Duration::from_millis(request.timeout_ms + 1000);
    match active(&manager, id)?
        .request(GuestOperation::Execute { request }, timeout)
        .await
        .map_err(failure)?
    {
        GuestReply::Execution { output } => Ok(Json(output)),
        _ => Err(ApiFailure::internal("unexpected execution reply")),
    }
}
async fn read_file(
    State(manager): State<Arc<Manager>>,
    Path(id): Path<SandboxId>,
    Query(request): Query<FileRead>,
) -> std::result::Result<Json<FileData>, ApiFailure> {
    let timeout = Duration::from_millis(manager.config.request_timeout_ms);
    match active(&manager, id)?
        .request(
            GuestOperation::ReadFile {
                path: request.path,
                max_bytes: request.max_bytes,
            },
            timeout,
        )
        .await
        .map_err(failure)?
    {
        GuestReply::File { data } => Ok(Json(FileData { data })),
        _ => Err(ApiFailure::internal("unexpected file reply")),
    }
}
async fn write_file(
    State(manager): State<Arc<Manager>>,
    Path(id): Path<SandboxId>,
    Json(request): Json<FileWrite>,
) -> std::result::Result<Json<Acknowledged>, ApiFailure> {
    let timeout = Duration::from_millis(manager.config.request_timeout_ms);
    match active(&manager, id)?
        .request(
            GuestOperation::WriteFile {
                path: request.path,
                data: request.data,
            },
            timeout,
        )
        .await
        .map_err(failure)?
    {
        GuestReply::Acknowledged => Ok(Json(Acknowledged { acknowledged: true })),
        _ => Err(ApiFailure::internal("unexpected file reply")),
    }
}
async fn capture(
    State(manager): State<Arc<Manager>>,
    Path(id): Path<SandboxId>,
    Json(request): Json<CaptureSnapshot>,
) -> std::result::Result<Json<SnapshotJob>, ApiFailure> {
    Ok(Json(manager.capture(id, request).await.map_err(failure)?))
}
async fn seed(
    State(manager): State<Arc<Manager>>,
    Json(request): Json<SeedSnapshot>,
) -> std::result::Result<Json<SnapshotJob>, ApiFailure> {
    Ok(Json(manager.seed(request).await.map_err(failure)?))
}
async fn snapshot(
    State(manager): State<Arc<Manager>>,
    Path((tenant, id)): Path<(TenantId, SnapshotId)>,
) -> std::result::Result<Json<dabblebox_core::manifest::SnapshotManifest>, ApiFailure> {
    let manifest = manager
        .repository
        .load(&tenant, id)
        .await
        .map_err(ApiFailure::internal)?;
    Ok(Json((*manifest).clone()))
}
async fn job(
    State(manager): State<Arc<Manager>>,
    Path((tenant, id)): Path<(TenantId, SnapshotId)>,
) -> std::result::Result<Json<SnapshotJob>, ApiFailure> {
    Ok(Json(
        manager
            .job(&tenant, id)
            .map_err(failure)?
            .ok_or_else(ApiFailure::missing)?,
    ))
}
async fn cache(
    State(manager): State<Arc<Manager>>,
    Path((tenant, id)): Path<(TenantId, ChunkId)>,
) -> std::result::Result<axum::response::Response, ApiFailure> {
    let data = manager
        .repository
        .chunks
        .cached_encoded(&tenant, id)
        .await
        .map_err(ApiFailure::internal)?
        .ok_or_else(ApiFailure::missing)?;
    Ok(dabblebox_api::server::binary(data))
}

async fn sandbox_job(
    State(manager): State<Arc<Manager>>,
    Path((id, snapshot)): Path<(SandboxId, SnapshotId)>,
) -> std::result::Result<Json<SnapshotJob>, ApiFailure> {
    let view = manager
        .get(id)
        .map_err(failure)?
        .ok_or_else(ApiFailure::missing)?;
    let job = manager
        .job(&view.tenant, snapshot)
        .map_err(failure)?
        .ok_or_else(ApiFailure::missing)?;
    if job.sandbox != id {
        return Err(ApiFailure::missing());
    }
    Ok(Json(job))
}
