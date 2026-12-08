use crate::{Result, operations};
use dabblebox_api::ApiClient;
use dabblebox_core::{
    SandboxId,
    protocol::{CreateSandbox, ExecRequest, ExecResult, SandboxView},
};
use futures::{StreamExt, stream};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    path::Path,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

#[derive(Serialize)]
struct Sample {
    sandbox: SandboxId,
    started_ms: f64,
    ready_ms: Option<f64>,
    interactive_ms: Option<f64>,
    error: Option<String>,
    cleanup_error: Option<String>,
}
#[derive(Serialize)]
struct Report {
    version: u32,
    label: String,
    started_unix_ms: u128,
    request: CreateSandbox,
    concurrency: usize,
    samples: Vec<Sample>,
}
pub async fn run(
    client: &ApiClient,
    request: CreateSandbox,
    count: usize,
    concurrency: usize,
    output: &Path,
    label: String,
) -> Result<()> {
    operations::burst_limits(count, concurrency)?;
    // Reserve the output before starting any VM; never overwrite previous measurements.
    operations::save_new(output, b"").await?;
    let started_unix_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let burst = Instant::now();
    let samples = stream::iter(0..count)
        .map(|_| {
            let mut request = request.clone();
            request.id = SandboxId::new();
            async move {
                let start = Instant::now();
                let mut sample = Sample {
                    sandbox: request.id,
                    started_ms: burst.elapsed().as_secs_f64() * 1000.0,
                    ready_ms: None,
                    interactive_ms: None,
                    error: None,
                    cleanup_error: None,
                };
                let result = async {
                    operations::create(client, &request).await?;
                    sample.ready_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
                    let command = ExecRequest {
                        argv: vec!["/bin/true".into()],
                        env: BTreeMap::new(),
                        directory: "workspace".into(),
                        timeout_ms: 10_000,
                        output_bytes: 1024,
                    };
                    let executed: ExecResult = client
                        .request(
                            reqwest::Method::POST,
                            &format!("/v1/sandboxes/{}/exec", request.id),
                            Some(&command),
                            Uuid::new_v4(),
                        )
                        .await?;
                    if executed.exit_code != Some(0)
                        || executed.timed_out
                        || executed.output_limited
                    {
                        return Err::<(), crate::Error>("first guest command failed".into());
                    }
                    sample.interactive_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
                    Ok(())
                }
                .await;
                if let Err(error) = result {
                    sample.error = Some(error.to_string());
                }
                sample
            }
        })
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;
    // Keep the entire burst allocated until every attempt is interactive or has
    // failed. Earlier cleanup would change the capacity seen by later requests.
    let samples = stream::iter(samples)
        .map(|mut sample| async move {
            if let Err(error) = client
                .request::<(), SandboxView>(
                    reqwest::Method::DELETE,
                    &format!("/v1/sandboxes/{}", sample.sandbox),
                    None,
                    Uuid::new_v4(),
                )
                .await
            {
                sample.cleanup_error = Some(error.to_string());
            }
            sample
        })
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;
    let failed = samples
        .iter()
        .any(|sample| sample.error.is_some() || sample.cleanup_error.is_some());
    let report = Report {
        version: 1,
        label,
        started_unix_ms,
        request,
        concurrency,
        samples,
    };
    tokio::fs::write(output, serde_json::to_vec_pretty(&report)?).await?;
    operations::print(&report)?;
    if failed {
        return Err("benchmark recorded failures; inspect the complete raw report".into());
    }
    Ok(())
}
