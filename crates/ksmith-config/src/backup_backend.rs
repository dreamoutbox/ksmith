use std::fmt;

use serde::{Deserialize, Serialize};

/// Storage backend used by `ksmith-backup` via OpenDAL.
///
/// # Example
/// ```
/// use ksmith_config::BackupBackend;
///
/// assert_eq!(BackupBackend::Fs.to_string(), "fs");
/// assert_eq!(BackupBackend::S3.to_string(), "s3");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupBackend {
    /// Store backup bundles on the local filesystem.
    #[default]
    Fs,
    /// Store backup bundles in an S3-compatible object store.
    S3,
}

impl fmt::Display for BackupBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Fs => "fs",
            Self::S3 => "s3",
        };
        f.write_str(label)
    }
}
