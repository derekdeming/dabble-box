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
    #[error("object store operation failed")]
    Object(#[source] object_store::Error),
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
    #[error("storage concurrency limit reached")]
    Busy,
    #[error("storage worker stopped")]
    Worker,
    #[error("invalid storage configuration: {0}")]
    Configuration(String),
    #[error("invalid serialized artifact")]
    Encoding(#[from] serde_json::Error),
    #[error("storage operation failed: {0}")]
    Shared(std::sync::Arc<StorageError>),
}

impl From<object_store::Error> for StorageError {
    fn from(error: object_store::Error) -> Self {
        Self::Object(error)
    }
}

impl StorageError {
    pub fn is_not_found(&self) -> bool {
        match self {
            Self::NotFound => true,
            Self::Shared(error) => error.is_not_found(),
            _ => false,
        }
    }
}
