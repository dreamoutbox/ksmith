use std::path::PathBuf;

use thiserror::Error;

/// Errors returned by `ksmith-backup` storage, metadata, and backup operations.
///
/// # Example
/// ```
/// use ksmith_backup::BackupError;
///
/// let err = BackupError::InvalidName("bad/name".to_string());
/// assert!(err.to_string().contains("bad/name"));
/// ```
#[derive(Debug, Error)]
pub enum BackupError {
    /// Backup storage or scope configuration is invalid or incomplete.
    #[error("invalid backup configuration: {0}")]
    InvalidConfig(String),

    /// Backup bundle name is empty or contains unsafe path characters.
    #[error("invalid backup name '{0}': must be non-empty and cannot contain path separators")]
    InvalidName(String),

    /// Requested backup bundle was not found in the configured storage backend.
    #[error("backup bundle '{0}' was not found")]
    NotFound(String),

    /// A backup bundle with the same name already exists in storage.
    #[error("backup bundle '{0}' already exists")]
    AlreadyExists(String),

    /// Target topic already exists during restore when `--skip-existing` is not set.
    #[error("topic '{0}' already exists (pass --skip-existing to skip existing topics)")]
    TopicAlreadyExists(String),

    /// Base64 decoding of a stored key, payload, or header failed.
    #[error("invalid base64 data in backup record: {0}")]
    Base64(#[from] base64::DecodeError),

    /// Cluster configuration loading, validation, or serialization failed.
    #[error("config error: {0}")]
    Config(#[from] ksmith_config::ConfigError),

    /// Kafka topic or partition administrative query failed.
    #[error("admin error: {0}")]
    Admin(#[from] ksmith_admin::AdminError),

    /// SASL/TLS client configuration or SCRAM user query failed.
    #[error("auth error: {0}")]
    Auth(#[from] ksmith_auth::AuthError),

    /// Consuming partition records via `kafka-tail` failed.
    #[error("tail error: {0}")]
    Tail(#[from] kafka_tail::TailError),

    /// Underlying `rdkafka` client or group-offset operation failed.
    #[error("kafka error: {0}")]
    Kafka(#[from] rdkafka::error::KafkaError),

    /// OpenDAL storage read, write, list, or initialization failed.
    #[error("storage error: {0}")]
    Storage(#[from] opendal::Error),

    /// JSON serialization or deserialization failed.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Local filesystem I/O error.
    #[error("I/O error at {path}: {source}")]
    Io {
        /// Path associated with the I/O failure.
        path: PathBuf,
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
    },

    /// Blocking background task panicked or was cancelled.
    #[error("background task failed: {0}")]
    Join(String),
}
