use crate::{Result, arguments::Workload, operations};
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
struct Summary {
    attempted: usize,
    succeeded: usize,
    cleanup_failures: usize,
    tti_p50_ms: Option<f64>,
    tti_p95_ms: Option<f64>,
    tti_p99_ms: Option<f64>,
    all_interactive_ms: Option<f64>,
}

impl Summary {
    fn from_samples(samples: &[Sample]) -> Self {
        let mut times: Vec<_> = samples.iter().filter_map(|s| s.interactive_ms).collect();
        times.sort_by(f64::total_cmp);
        let n = times.len();
        let nearest_rank = |percent: usize| (n > 0).then(|| times[(n * percent).div_ceil(100) - 1]);
        let all_interactive_ms = if n == samples.len() {
            samples
                .iter()
                .filter_map(|s| s.interactive_ms.map(|t| s.started_ms + t))
                .reduce(f64::max)
        } else {
            None
        };
        Self {
            attempted: samples.len(),
            succeeded: n,
            cleanup_failures: samples.iter().filter(|s| s.cleanup_error.is_some()).count(),
            tti_p50_ms: (n > 0).then(|| (times[(n - 1) / 2] + times[n / 2]) / 2.0),
            tti_p95_ms: nearest_rank(95),
            tti_p99_ms: nearest_rank(99),
            all_interactive_ms,
        }
    }
}

impl Workload {
    fn argv(self) -> &'static [&'static str] {
        match self {
            Self::Noop => &["/bin/true"],
            Self::NodeVersion => &["node", "-v"],
        }
    }

    fn verify(self, result: &ExecResult) -> Result<()> {
        if result.exit_code != Some(0) || result.timed_out || result.output_limited {
            return Err("first guest command failed".into());
        }
        if matches!(self, Self::NodeVersion) {
            let raw = std::str::from_utf8(&result.stdout)?.trim();
            let version = raw.strip_prefix('v').ok_or("expected a Node version")?;
            if version.split('.').count() != 3
                || !version
                    .split('.')
                    .all(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            {
                return Err("expected a Node version".into());
            }
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct Report {
    version: u32,
    label: String,
    started_unix_ms: u128,
    request: CreateSandbox,
    concurrency: usize,
    first_command: &'static [&'static str],
    summary: Summary,
    samples: Vec<Sample>,
}
pub async fn run(
    client: &ApiClient,
    request: CreateSandbox,
    count: usize,
    concurrency: usize,
    output: &Path,
    label: String,
    workload: Workload,
) -> Result<()> {
    operations::burst_limits(count, concurrency)?;
    // Reserve the output before starting any VM; never overwrite previous measurements.
    operations::save_new(output, b"").await?;
    let command = ExecRequest {
        argv: workload.argv().iter().map(|s| (*s).to_owned()).collect(),
        env: BTreeMap::new(),
        directory: "workspace".into(),
        timeout_ms: 10_000,
        output_bytes: 1024,
    };
    let started_unix_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let burst = Instant::now();
    let samples = stream::iter(0..count)
        .map(|_| {
            let mut request = request.clone();
            request.id = SandboxId::new();
            let command = &command;
            async move {
                let start = Instant::now();
                let mut sample = Sample {
                    sandbox: request.id,
                    started_ms: start.duration_since(burst).as_secs_f64() * 1000.0,
                    ready_ms: None,
                    interactive_ms: None,
                    error: None,
                    cleanup_error: None,
                };
                let result = async {
                    let created = operations::create(client, &request).await?;
                    if created.state != dabblebox_core::state::SandboxState::Ready {
                        return Err::<(), crate::Error>(
                            "create did not return a ready sandbox".into(),
                        );
                    }
                    sample.ready_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
                    let executed: ExecResult = client
                        .request(
                            reqwest::Method::POST,
                            &format!("/v1/sandboxes/{}/exec", request.id),
                            Some(command),
                            Uuid::new_v4(),
                        )
                        .await?;
                    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
                    workload.verify(&executed)?;
                    sample.interactive_ms = Some(elapsed_ms);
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
    let summary = Summary::from_samples(&samples);
    let failed = summary.succeeded != summary.attempted || summary.cleanup_failures > 0;
    let report = Report {
        version: 1,
        label,
        started_unix_ms,
        request,
        concurrency,
        first_command: workload.argv(),
        summary,
        samples,
    };
    tokio::fs::write(output, serde_json::to_vec_pretty(&report)?).await?;
    operations::print(&report)?;
    if failed {
        return Err("benchmark recorded failures; inspect the complete raw report".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_successes_and_requires_every_guest_for_the_burst_time() {
        let sample = |start, time| Sample {
            sandbox: SandboxId::new(),
            started_ms: start,
            ready_ms: None,
            interactive_ms: time,
            error: None,
            cleanup_error: None,
        };
        let mut samples = vec![sample(6.0, Some(10.0)), sample(0.0, Some(14.0))];
        let complete = Summary::from_samples(&samples);
        assert_eq!(complete.tti_p50_ms, Some(12.0));
        assert_eq!(complete.tti_p95_ms, Some(14.0));
        assert_eq!(complete.all_interactive_ms, Some(16.0));
        samples.push(sample(1.0, None));
        samples[0].cleanup_error = Some("delete failed".into());
        let partial = Summary::from_samples(&samples);
        assert_eq!(
            (
                partial.attempted,
                partial.succeeded,
                partial.cleanup_failures
            ),
            (3, 2, 1)
        );
        assert_eq!(partial.tti_p50_ms, Some(12.0));
        assert_eq!(partial.all_interactive_ms, None);
        let failed = Summary::from_samples(&samples[2..]);
        assert_eq!(
            (
                failed.tti_p50_ms,
                failed.tti_p95_ms,
                failed.all_interactive_ms
            ),
            (None, None, None)
        );
    }

    #[test]
    fn node_workload_requires_a_successful_version_response() {
        let mut result = ExecResult {
            exit_code: Some(0),
            timed_out: false,
            output_limited: false,
            stdout: b"v22.13.0\n".to_vec(),
            stderr: vec![],
        };
        assert!(Workload::NodeVersion.verify(&result).is_ok());
        result.timed_out = true;
        assert!(Workload::NodeVersion.verify(&result).is_err());
        result.timed_out = false;
        for invalid in ["", "node", "v1..3", "v1.2", "v1.2.3.4", "v1.2.x"] {
            result.stdout = invalid.as_bytes().to_vec();
            assert!(Workload::NodeVersion.verify(&result).is_err());
        }
        assert!(Workload::Noop.verify(&result).is_ok());
    }
}
