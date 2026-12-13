use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::BackupBackend;

/// Backup destination and optional schedule settings.
///
/// # Example
/// ```
/// use ksmith_config::{BackupBackend, BackupConfig};
///
/// let backup = BackupConfig::default();
/// assert_eq!(backup.backend, BackupBackend::Fs);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BackupConfig {
    /// Target storage backend for backup bundles.
    pub backend: BackupBackend,
    /// Root directory for backups when `backend` is `BackupBackend::Fs`.
    pub fs_root: Option<PathBuf>,
    /// Endpoint URL for S3-compatible object storage when `backend` is `BackupBackend::S3`.
    pub s3_endpoint: Option<String>,
    /// Bucket name when `backend` is `BackupBackend::S3`.
    pub s3_bucket: Option<String>,
    /// Region name when `backend` is `BackupBackend::S3`.
    pub s3_region: Option<String>,
    /// Optional object key prefix within the S3 bucket.
    pub s3_prefix: Option<String>,
    /// Optional S3 access key ID.
    pub s3_access_key: Option<String>,
    /// Optional S3 secret access key.
    pub s3_secret_key: Option<String>,
    /// Optional cron expression for scheduled unattended backups.
    pub schedule: Option<String>,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            backend: BackupBackend::Fs,
            fs_root: Some(PathBuf::from("./backups")),
            s3_endpoint: None,
            s3_bucket: None,
            s3_region: None,
            s3_prefix: None,
            s3_access_key: None,
            s3_secret_key: None,
            schedule: None,
        }
    }
}
