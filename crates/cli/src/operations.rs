use crate::{Error, Result, arguments::Create};
use dabblebox_api::ApiClient;
use dabblebox_core::{
    SandboxId, SnapshotId,
    manifest::SnapshotManifest,
    policy::{EgressPolicy, EgressRule, Resources},
    protocol::{
        CaptureSnapshot, CreateSandbox, SandboxView, SnapshotJob, SnapshotKind, SnapshotStatus,
    },
};
use futures::{StreamExt, stream};
use serde::{Serialize, de::DeserializeOwned};
use std::{path::Path, time::Duration};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

pub async fn json_file<T: DeserializeOwned>(path: &Path, maximum: u64) -> Result<T> {
    if tokio::fs::metadata(path).await?.len() > maximum {
        return Err("input file exceeds its size limit".into());
    }
    Ok(serde_json::from_slice(&tokio::fs::read(path).await?)?)
}
pub fn print<T: Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}
pub async fn save_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut options = tokio::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(path).await?;
    file.write_all(bytes).await?;
    file.sync_all().await?;
    Ok(())
}
pub async fn create_request(client: &ApiClient, args: Create) -> Result<CreateSandbox> {
    let snapshot: SnapshotManifest = client
        .get(&format!("/v1/snapshots/{}/{}", args.tenant, args.snapshot))
        .await?;
    snapshot.validate()?;
    if snapshot.id != args.snapshot || snapshot.tenant != args.tenant {
        return Err("snapshot response identity mismatch".into());
    }
    let mut allow = Vec::new();
    for rule in args.allow {
        let (host, port) = rule
            .rsplit_once(':')
            .ok_or("egress rules must use DNS:port")?;
        allow.push(EgressRule {
            host: host.to_owned(),
            ports: vec![port.parse()?],
        });
    }
    let request = CreateSandbox {
        id: args.id.unwrap_or_default(),
        tenant: args.tenant,
        snapshot: args.snapshot,
        resources: Resources {
            vcpus: snapshot.vcpus,
            memory_mib: snapshot.memory_mib,
            scratch_bytes: snapshot.disk.bytes,
        },
        lifetime_seconds: args.lifetime_seconds,
        egress: EgressPolicy { allow },
    };
    request.validate()?;
    Ok(request)
}
pub async fn create(client: &ApiClient, request: &CreateSandbox) -> Result<SandboxView> {
    eprintln!("sandbox_id={}", request.id);
    let view: SandboxView = client
        .request(
            reqwest::Method::POST,
            "/v1/sandboxes",
            Some(request),
            Uuid::new_v4(),
        )
        .await?;
    if view.id != request.id || view.tenant != request.tenant || view.snapshot != request.snapshot {
        return Err("sandbox response identity mismatch".into());
    }
    Ok(view)
}
pub async fn wait_snapshot(
    client: &ApiClient,
    mut job: SnapshotJob,
    seconds: u64,
) -> Result<SnapshotJob> {
    if !(1..=7200).contains(&seconds) {
        return Err("snapshot wait must be within 1..=7200 seconds".into());
    }
    let expected = (job.id, job.sandbox, job.tenant.clone(), job.kind);
    tokio::time::timeout(Duration::from_secs(seconds), async {
        loop {
            if (job.id, job.sandbox, job.tenant.clone(), job.kind) != expected || job.version != 1 {
                return Err::<_, Error>("snapshot job identity or format mismatch".into());
            }
            match job.status {
                SnapshotStatus::Ready => return Ok(job),
                SnapshotStatus::Failed => {
                    return Err(format!(
                        "snapshot {} failed: {}",
                        job.id,
                        job.error.as_deref().unwrap_or("no diagnostic supplied")
                    )
                    .into());
                }
                _ => tokio::time::sleep(Duration::from_millis(250)).await,
            }
            job = client
                .get(&format!(
                    "/v1/sandboxes/{}/snapshot-jobs/{}",
                    job.sandbox, job.id
                ))
                .await?;
        }
    })
    .await
    .map_err(
        |_| "snapshot wait deadline exceeded; the published job identity can still be inspected",
    )?
}
pub async fn capture(
    client: &ApiClient,
    sandbox: SandboxId,
    id: SnapshotId,
    kind: SnapshotKind,
    seconds: u64,
) -> Result<SnapshotJob> {
    eprintln!("snapshot_id={id}");
    let job = client
        .request(
            reqwest::Method::POST,
            &format!("/v1/sandboxes/{sandbox}/snapshots"),
            Some(&CaptureSnapshot { id, kind }),
            Uuid::new_v4(),
        )
        .await?;
    wait_snapshot(client, job, seconds).await
}
#[derive(Serialize)]
pub struct Creation {
    pub id: SandboxId,
    pub sandbox: Option<SandboxView>,
    pub error: Option<String>,
}
pub fn burst_limits(count: usize, concurrency: usize) -> Result<()> {
    if count == 0 || count > 1000 || concurrency == 0 || concurrency > 128 {
        return Err("count must be within 1..=1000 and concurrency within 1..=128".into());
    }
    Ok(())
}
pub async fn create_many(
    client: &ApiClient,
    request: CreateSandbox,
    count: usize,
    concurrency: usize,
) -> Result<Vec<Creation>> {
    burst_limits(count, concurrency)?;
    Ok(stream::iter(0..count)
        .map(|_| {
            let mut request = request.clone();
            request.id = SandboxId::new();
            async move {
                match create(client, &request).await {
                    Ok(sandbox) => Creation {
                        id: request.id,
                        sandbox: Some(sandbox),
                        error: None,
                    },
                    Err(error) => Creation {
                        id: request.id,
                        sandbox: None,
                        error: Some(error.to_string()),
                    },
                }
            }
        })
        .buffer_unordered(concurrency)
        .collect()
        .await)
}
