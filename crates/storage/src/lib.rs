//! Authenticated tenant-scoped chunks, bounded caches, and atomic snapshot publication.
pub mod backend;
pub mod cache;
pub mod config;
pub mod crypto;
pub mod repository;
pub mod resolver;

pub use repository::SnapshotRepository;
pub use resolver::ChunkResolver;

pub type Result<T> = std::result::Result<T, StorageError>;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error(transparent)]
    Contract(#[from] dabblebox_core::ContractError),
    #[error("local storage I/O failed")]
    Io(#[from] std::io::Error),
    #[error("object store {operation} failed ({reason})")]
    Object {
        operation: &'static str,
        reason: String,
        #[source]
        source: object_store::Error,
    },
    #[error("peer request failed")]
    Peer(#[source] reqwest::Error),
    #[error("peer returned HTTP {0}")]
    PeerStatus(u16),
    #[error("artifact integrity check failed: {0}")]
    Integrity(&'static str),
    #[error("artifact not found")]
    NotFound,
    #[error("immutable artifact already exists with different contents")]
    Conflict,
    #[error("storage operation exceeded its deadline")]
    Deadline,
    #[error("storage worker stopped")]
    Worker,
    #[error("invalid storage configuration: {0}")]
    Configuration(String),
    #[error("invalid serialized artifact")]
    Encoding(#[from] serde_json::Error),
    #[error("storage operation failed: {0}")]
    Shared(std::sync::Arc<StorageError>),
}

impl StorageError {
    fn object(operation: &'static str, source: object_store::Error) -> Self {
        use object_store::Error;
        use std::error::Error as _;
        // Job errors are visible to callers. Only expose typed categories from the store.
        let reason = match &source {
            Error::PermissionDenied { .. } => "permission denied",
            Error::Unauthenticated { .. } => "unauthenticated",
            Error::AlreadyExists { .. } => "already exists",
            Error::NotFound { .. } => "not found",
            Error::Precondition { .. } => "precondition failed",
            Error::NotModified { .. } => "not modified",
            Error::InvalidPath { .. } => "invalid path",
            Error::NotSupported { .. } | Error::NotImplemented { .. } => "unsupported operation",
            Error::UnknownConfigurationKey { .. } => "invalid configuration",
            Error::JoinError { .. } => "worker failed",
            _ => "backend error",
        };
        let mut reason = reason.to_owned();
        let mut cause = source.source();
        while let Some(error) = cause {
            if let Some(http) = error.downcast_ref::<object_store::client::HttpError>() {
                reason = format!("{reason}, transport {:?}", http.kind());
                break;
            }
            if let Some(io) = error.downcast_ref::<std::io::Error>() {
                reason = format!("{reason}, I/O {:?}", io.kind());
                break;
            }
            cause = error.source();
        }
        Self::Object {
            operation,
            reason,
            source,
        }
    }

    pub fn is_not_found(&self) -> bool {
        match self {
            Self::NotFound => true,
            Self::Shared(error) => error.is_not_found(),
            _ => false,
        }
    }
}
