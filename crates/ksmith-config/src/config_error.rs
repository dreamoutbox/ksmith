use std::path::PathBuf;

use thiserror::Error;

/// Errors returned when loading, validating, or persisting a cluster configuration.
///
/// # Example
/// ```
/// use std::path::PathBuf;
/// use ksmith_config::ConfigError;
///
/// let err = ConfigError::AlreadyExists {
///     path: PathBuf::from("ksmith.toml"),
/// };
/// assert!(err.to_string().contains("ksmith.toml"));
/// ```
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Filesystem I/O failure while reading or writing a config file.
    #[error("I/O error accessing {path}: {source}")]
    Io {
        /// Path that was being accessed when the I/O error occurred.
        path: PathBuf,
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
    },

    /// Failed to parse TOML into a `ClusterConfig`.
    #[error("failed to parse TOML config: {0}")]
    Parse(#[from] toml::de::Error),

    /// Failed to serialize a `ClusterConfig` to TOML.
    #[error("failed to serialize TOML config: {0}")]
    Serialize(#[from] toml::ser::Error),

    /// Target config path already exists and overwriting was not requested.
    #[error("config file already exists at {path}; pass --force to overwrite")]
    AlreadyExists {
        /// Existing config file path that prevented writing.
        path: PathBuf,
    },

    /// Configuration failed semantic or topology validation.
    #[error("invalid cluster config: {0}")]
    Validation(String),
}
