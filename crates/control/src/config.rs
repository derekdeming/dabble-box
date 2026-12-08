use dabblebox_api::TlsConfig;
use dabblebox_storage::config::StorageConfig;
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub tls: Option<TlsConfig>,
    pub api_token_file: PathBuf,
    pub host_token_file: PathBuf,
    pub registration_token_file: PathBuf,
    pub database: PathBuf,
    pub maximum_hosts: usize,
    pub maximum_records: usize,
    pub maximum_requests: usize,
    pub lease_seconds: u64,
    pub request_timeout_ms: u64,
    pub storage: StorageConfig,
}
