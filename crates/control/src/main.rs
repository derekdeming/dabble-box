use clap::Parser;
use dabblebox_control::config::Config;
use std::path::PathBuf;

#[derive(Parser)]
#[command(version, about = "dabbleBox placement and lifecycle control plane")]
struct Arguments {
    #[arg(long)]
    config: PathBuf,
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .json()
        .init();
    let config: Config = toml::from_str(&tokio::fs::read_to_string(arguments.config).await?)?;
    dabblebox_control::service::run(config).await?;
    Ok(())
}
