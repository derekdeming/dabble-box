mod arguments;
mod benchmark;
mod operations;
use arguments::{Action, Arguments};
use clap::Parser;
use dabblebox_api::{ApiClient, Token};
use dabblebox_core::{
    SnapshotId,
    placement::HostReport,
    protocol::{
        Acknowledged, ExecRequest, ExecResult, FileData, FileWrite, SandboxPage, SandboxView,
        SeedSnapshot, SnapshotJob, SnapshotKind,
    },
};
use operations::{print, save_new};
use serde::Deserialize;
use std::{path::PathBuf, time::Duration};
use uuid::Uuid;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    endpoint: String,
    token_file: PathBuf,
    timeout_ms: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Arguments::parse();
    if let Action::Keygen { directory } = &args.action {
        tokio::fs::create_dir(directory).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).await?;
        }
        for name in [
            "root.key",
            "api.token",
            "host.token",
            "registration.token",
            "peer.token",
        ] {
            let mut bytes = zeroize::Zeroizing::new([0_u8; 32]);
            getrandom::fill(bytes.as_mut())
                .map_err(|error| format!("system entropy unavailable: {error}"))?;
            let encoded = zeroize::Zeroizing::new(hex::encode(*bytes));
            save_new(&directory.join(name), encoded.as_bytes()).await?;
        }
        println!("Created private credentials in {}", directory.display());
        return Ok(());
    }
    let config_path = args
        .config
        .ok_or("--config is required for service commands")?;
    if tokio::fs::metadata(&config_path).await?.len() > 64 * 1024 {
        return Err("client configuration too large".into());
    }
    let config: Config = toml::from_str(&tokio::fs::read_to_string(config_path).await?)?;
    let client = ApiClient::new(
        &config.endpoint,
        Token::load(&config.token_file).await?,
        Duration::from_millis(config.timeout_ms),
    )?;
    match args.action {
        Action::Keygen { .. } => {
            return Err("credentials command was dispatched incorrectly".into());
        }
        Action::Host => print(&client.get::<HostReport>("/v1/host").await?)?,
        Action::List { after, limit } => print(
            &client
                .get::<SandboxPage>(&format!(
                    "/v1/sandboxes?limit={limit}{}",
                    after.map(|id| format!("&after={id}")).unwrap_or_default()
                ))
                .await?,
        )?,
        Action::Inspect { sandbox } => print(
            &client
                .get::<SandboxView>(&format!("/v1/sandboxes/{sandbox}"))
                .await?,
        )?,
        Action::Create(args) => {
            let request = operations::create_request(&client, args).await?;
            print(&operations::create(&client, &request).await?)?;
        }
        Action::Delete { sandbox } => print(
            &client
                .request::<(), SandboxView>(
                    reqwest::Method::DELETE,
                    &format!("/v1/sandboxes/{sandbox}"),
                    None,
                    Uuid::new_v4(),
                )
                .await?,
        )?,
        Action::Seed {
            request,
            wait_seconds,
        } => {
            let request: SeedSnapshot = operations::json_file(&request, 64 * 1024).await?;
            eprintln!(
                "sandbox_id={} snapshot_id={}",
                request.sandbox, request.snapshot
            );
            let job: SnapshotJob = client
                .request(
                    reqwest::Method::POST,
                    "/v1/seeds",
                    Some(&request),
                    Uuid::new_v4(),
                )
                .await?;
            print(&operations::wait_snapshot(&client, job, wait_seconds).await?)?;
        }
        Action::Exec {
            sandbox,
            directory,
            timeout_ms,
            output_bytes,
            environment,
            argv,
        } => {
            let request = ExecRequest {
                argv,
                env: environment.into_iter().collect(),
                directory,
                timeout_ms,
                output_bytes,
            };
            request.validate()?;
            let result: ExecResult = client
                .request(
                    reqwest::Method::POST,
                    &format!("/v1/sandboxes/{sandbox}/exec"),
                    Some(&request),
                    Uuid::new_v4(),
                )
                .await?;
            print(&result)?;
            if result.exit_code != Some(0) || result.timed_out || result.output_limited {
                return Err("guest command did not complete successfully".into());
            }
        }
        Action::Put {
            sandbox,
            local,
            remote,
        } => {
            if tokio::fs::metadata(&local).await?.len() > 2 * 1024 * 1024 {
                return Err("file transfers are limited to 2 MiB".into());
            }
            let request = FileWrite {
                path: remote,
                data: tokio::fs::read(local).await?,
            };
            print(
                &client
                    .request::<_, Acknowledged>(
                        reqwest::Method::PUT,
                        &format!("/v1/sandboxes/{sandbox}/files"),
                        Some(&request),
                        Uuid::new_v4(),
                    )
                    .await?,
            )?;
        }
        Action::Get {
            sandbox,
            remote,
            local,
            maximum_bytes,
        } => {
            dabblebox_core::policy::relative_path(&remote)?;
            if maximum_bytes == 0 || maximum_bytes > 2 * 1024 * 1024 {
                return Err("file transfer limit must be within 1..=2097152 bytes".into());
            }
            let mut url = reqwest::Url::parse("http://localhost/")?;
            url.query_pairs_mut()
                .append_pair("path", &remote)
                .append_pair("max_bytes", &maximum_bytes.to_string());
            let query = url.query().ok_or("file query missing")?;
            let file: FileData = client
                .get(&format!("/v1/sandboxes/{sandbox}/files?{query}"))
                .await?;
            save_new(&local, &file.data).await?;
        }
        Action::Snapshot {
            sandbox,
            id,
            kind,
            wait_seconds,
        } => print(
            &operations::capture(
                &client,
                sandbox,
                id.unwrap_or_default(),
                kind.into(),
                wait_seconds,
            )
            .await?,
        )?,
        Action::SnapshotInfo { tenant, snapshot } => print(
            &client
                .get::<dabblebox_core::manifest::SnapshotManifest>(&format!(
                    "/v1/snapshots/{tenant}/{snapshot}"
                ))
                .await?,
        )?,
        Action::Fork {
            sandbox,
            copies,
            concurrency,
            wait_seconds,
        } => {
            operations::burst_limits(copies, concurrency)?;
            let parent: SandboxView = client.get(&format!("/v1/sandboxes/{sandbox}")).await?;
            let captured = operations::capture(
                &client,
                sandbox,
                SnapshotId::new(),
                SnapshotKind::Full,
                wait_seconds,
            )
            .await?;
            let request = operations::create_request(
                &client,
                arguments::Create {
                    tenant: parent.tenant,
                    snapshot: captured.id,
                    id: None,
                    lifetime_seconds: 300,
                    allow: vec![],
                },
            )
            .await?;
            let created = operations::create_many(&client, request, copies, concurrency).await?;
            print(&created)?;
            if created.iter().any(|item| item.error.is_some()) {
                return Err(
                    "one or more forks failed; successful children remain available".into(),
                );
            }
        }
        Action::Benchmark {
            create,
            count,
            concurrency,
            output,
            label,
            workload,
        } => {
            let request = operations::create_request(&client, create).await?;
            benchmark::run(
                &client,
                request,
                count,
                concurrency,
                &output,
                label,
                workload,
            )
            .await?;
        }
    }
    Ok(())
}
