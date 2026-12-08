use clap::Parser;
use dabblebox_guest::config::GuestConfig;
use std::path::PathBuf;

#[derive(Parser)]
#[command(version, about = "dabbleBox guest management agent")]
struct Arguments {
    #[arg(long, default_value = "/etc/dabblebox/guest.toml")]
    config: PathBuf,
    #[arg(long)]
    check_config: bool,
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    let config: GuestConfig = toml::from_str(&std::fs::read_to_string(arguments.config)?)?;
    config.validate()?;
    if arguments.check_config {
        println!("guest configuration is valid");
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        dabblebox_guest::init::initialize(&config)?;
        tracing_subscriber::fmt().with_target(false).json().init();
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(dabblebox_guest::server::run(config))?;
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err("the guest agent requires Linux and must be PID 1 inside a microVM".into())
    }
}
