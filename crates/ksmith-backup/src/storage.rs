use std::path::Path;

use ksmith_config::{BackupBackend, BackupConfig};
use opendal::Operator;
use opendal::services::{Fs, S3};

use crate::BackupError;

/// Default local filesystem root directory when `BackupConfig::fs_root` is `None`.
pub const DEFAULT_FS_BACKUP_ROOT: &str = "./backups";

/// Default S3 signing region used for S3-compatible endpoints when `s3_region` is omitted.
pub const DEFAULT_S3_REGION: &str = "us-east-1";

/// Builds an OpenDAL [`Operator`] configured for the selected [`BackupConfig`] backend.
///
/// For [`BackupBackend::Fs`], ensures the root directory exists (defaulting to `./backups`) and
/// returns an `Fs` operator. For [`BackupBackend::S3`], validates that `s3_bucket` and
/// `s3_endpoint` are present and non-empty before constructing an `S3` operator.
///
/// - `config`: backup storage configuration loaded from `ksmith.toml`.
///
/// # Example
/// ```no_run
/// use ksmith_backup::build_operator;
/// use ksmith_config::BackupConfig;
///
/// let config = BackupConfig::default();
/// let op = build_operator(&config).unwrap();
/// assert_eq!(op.info().scheme().to_string(), "fs");
/// ```
pub fn build_operator(config: &BackupConfig) -> Result<Operator, BackupError> {
    match config.backend {
        BackupBackend::Fs => build_fs_operator(config),
        BackupBackend::S3 => build_s3_operator(config),
    }
}

fn build_fs_operator(config: &BackupConfig) -> Result<Operator, BackupError> {
    let root = config
        .fs_root
        .as_deref()
        .unwrap_or_else(|| Path::new(DEFAULT_FS_BACKUP_ROOT));

    if root.as_os_str().is_empty() {
        return Err(BackupError::InvalidConfig(
            "backup.fs_root must not be empty".to_string(),
        ));
    }

    std::fs::create_dir_all(root).map_err(|source| BackupError::Io {
        path: root.to_path_buf(),
        source,
    })?;

    let root_str = root.to_string_lossy();
    let builder = Fs::default().root(&root_str);
    Ok(Operator::new(builder)?.finish())
}

fn build_s3_operator(config: &BackupConfig) -> Result<Operator, BackupError> {
    let bucket = require_non_empty(config.s3_bucket.as_deref(), "backup.s3_bucket")?;
    let endpoint = require_non_empty(config.s3_endpoint.as_deref(), "backup.s3_endpoint")?;
    let region = optional_non_empty(config.s3_region.as_deref()).unwrap_or(DEFAULT_S3_REGION);

    let mut builder = S3::default()
        .bucket(bucket)
        .endpoint(endpoint)
        .region(region);

    if let Some(prefix) = optional_non_empty(config.s3_prefix.as_deref()) {
        builder = builder.root(prefix);
    }
    if let Some(access_key) = optional_non_empty(config.s3_access_key.as_deref()) {
        builder = builder.access_key_id(access_key);
    }
    if let Some(secret_key) = optional_non_empty(config.s3_secret_key.as_deref()) {
        builder = builder.secret_access_key(secret_key);
    }

    Ok(Operator::new(builder)?.finish())
}

fn require_non_empty<'a>(value: Option<&'a str>, field: &str) -> Result<&'a str, BackupError> {
    optional_non_empty(value).ok_or_else(|| {
        BackupError::InvalidConfig(format!("{field} must be set and non-empty for S3 backups"))
    })
}

fn optional_non_empty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|text| !text.is_empty())
}
