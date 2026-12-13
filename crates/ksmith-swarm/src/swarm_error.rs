use std::path::PathBuf;

use thiserror::Error;

/// Errors returned during Docker Swarm orchestration, stack generation, and KRaft quorum operations.
///
/// # Example
/// ```
/// use ksmith_swarm::SwarmError;
///
/// let err = SwarmError::NodeNotFound("vps-4".to_string());
/// assert!(err.to_string().contains("vps-4"));
/// ```
#[derive(Debug, Error)]
pub enum SwarmError {
    /// Filesystem I/O failure while reading or writing stack artifacts.
    #[error("I/O error accessing {path}: {source}")]
    Io {
        /// Path accessed when the I/O failure occurred.
        path: PathBuf,
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
    },

    /// Spawning an external CLI process (such as `docker` or `ssh`) failed.
    #[error("failed to execute '{program}': {source}")]
    CommandSpawn {
        /// Program name that failed to start.
        program: String,
        /// Underlying process spawn error.
        #[source]
        source: std::io::Error,
    },

    /// External command exited with a non-zero exit code.
    #[error("command '{command}' failed with exit code {status}: {stderr}")]
    CommandFailed {
        /// Formatted command line that failed.
        command: String,
        /// Process exit code (or `-1` if terminated by signal).
        status: i32,
        /// Captured standard error output.
        stderr: String,
    },

    /// `docker info` returned an unrecognized or non-ready Swarm state.
    #[error("unexpected Docker Swarm state: {0}")]
    InvalidSwarmState(String),

    /// Cluster configuration failed validation or persistence.
    #[error("configuration error: {0}")]
    Config(#[from] ksmith_config::ConfigError),

    /// Serializing generated compose configuration to YAML failed.
    #[error("failed to serialize stack YAML: {0}")]
    Yaml(#[from] serde_yaml::Error),

    /// Cluster topology cannot produce a valid KRaft stack.
    #[error("invalid cluster topology: {0}")]
    InvalidTopology(String),

    /// Operation would violate KRaft controller quorum or minimum node guarantees.
    #[error("quorum safety guard refused operation: {0}")]
    QuorumGuard(String),

    /// Requested node host does not exist in the cluster configuration.
    #[error("node '{0}' not found in cluster configuration")]
    NodeNotFound(String),

    /// Node host already exists in the cluster configuration.
    #[error("node '{0}' already exists in cluster configuration")]
    NodeAlreadyExists(String),

    /// Node role is not supported for the requested operation.
    #[error("unsupported node role for operation: {0}")]
    InvalidRole(String),

    /// Expected broker services did not become healthy before timeout.
    #[error("timed out waiting for brokers in stack '{stack_name}': {ready}/{expected} ready")]
    HealthCheckTimeout {
        /// Name of the deployed Docker stack.
        stack_name: String,
        /// Number of brokers expected to be ready.
        expected: usize,
        /// Number of brokers observed as ready when checks stopped.
        ready: usize,
    },
}
