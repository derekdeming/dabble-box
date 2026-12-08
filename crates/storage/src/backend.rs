use crate::{Result, StorageError};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{
    ClientOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, RetryConfig,
    aws::{AmazonS3Builder, AmazonS3ConfigKey},
    local::LocalFileSystem,
    path::Path,
};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, sync::Arc, time::Duration};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BackendConfig {
    S3 {
        bucket: String,
        region: String,
        express: bool,
        endpoint: Option<String>,
    },
    Directory {
        path: PathBuf,
    },
}

#[derive(Clone)]
pub struct Backend {
    store: Arc<dyn ObjectStore>,
    timeout: Duration,
}
impl Backend {
    pub fn new(store: Arc<dyn ObjectStore>, timeout: Duration) -> Self {
        Self { store, timeout }
    }
    pub async fn from_config(config: &BackendConfig, timeout: Duration) -> Result<Self> {
        if timeout.is_zero() {
            return Err(StorageError::Configuration(
                "storage timeout cannot be zero".into(),
            ));
        }
        let store: Arc<dyn ObjectStore> = match config {
            BackendConfig::Directory { path } => {
                tokio::fs::create_dir_all(path).await?;
                Arc::new(
                    LocalFileSystem::new_with_prefix(path)
                        .map_err(|e| StorageError::object("setup", e))?,
                )
            }
            BackendConfig::S3 {
                bucket,
                region,
                express,
                endpoint,
            } => {
                if bucket.is_empty() || region.is_empty() {
                    return Err(StorageError::Configuration(
                        "S3 bucket and region are required".into(),
                    ));
                }
                let mut builder = AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_region(region)
                    .with_config(AmazonS3ConfigKey::S3Express, express.to_string())
                    .with_client_options(
                        ClientOptions::new()
                            .with_timeout(timeout)
                            .with_connect_timeout(Duration::from_secs(5)),
                    )
                    .with_retry(RetryConfig {
                        max_retries: 2,
                        retry_timeout: timeout,
                        ..Default::default()
                    });
                if let Some(endpoint) = endpoint {
                    if !endpoint.starts_with("https://") {
                        return Err(StorageError::Configuration(
                            "S3 endpoints must use HTTPS".into(),
                        ));
                    }
                    builder = builder.with_endpoint(endpoint);
                }
                Arc::new(
                    builder
                        .build()
                        .map_err(|e| StorageError::object("setup", e))?,
                )
            }
        };
        Ok(Self { store, timeout })
    }
    pub async fn read(&self, path: &str, limit: usize) -> Result<Option<Bytes>> {
        tokio::time::timeout(self.timeout, async {
            let result = match self.store.get(&Path::from(path)).await {
                Ok(result) => result,
                Err(object_store::Error::NotFound { .. }) => return Ok(None),
                Err(error) => return Err(StorageError::object("GET", error)),
            };
            if result.meta.size > limit as u64 {
                return Err(StorageError::Integrity("object exceeds its size limit"));
            }
            let mut stream = result.into_stream();
            let mut bytes = Vec::new();
            while let Some(part) = stream
                .try_next()
                .await
                .map_err(|e| StorageError::object("GET body", e))?
            {
                if part.len() > limit.saturating_sub(bytes.len()) {
                    return Err(StorageError::Integrity(
                        "object stream exceeds its size limit",
                    ));
                }
                bytes.extend_from_slice(&part);
            }
            Ok(Some(Bytes::from(bytes)))
        })
        .await
        .map_err(|_| StorageError::Deadline)?
    }
    pub async fn put_immutable(&self, path: &str, bytes: Bytes) -> Result<()> {
        tokio::time::timeout(self.timeout, async {
            let options = PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            };
            match self
                .store
                .put_opts(&Path::from(path), bytes.clone().into(), options)
                .await
            {
                Ok(_) => Ok(()),
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. },
                ) => {
                    let existing = self
                        .read(path, bytes.len())
                        .await?
                        .ok_or(StorageError::NotFound)?;
                    if existing == bytes {
                        Ok(())
                    } else {
                        Err(StorageError::Conflict)
                    }
                }
                Err(error) => Err(StorageError::object("conditional PUT", error)),
            }
        })
        .await
        .map_err(|_| StorageError::Deadline)?
    }
}
