use std::path::PathBuf;

use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaErrorCode;
use thiserror::Error;

/// Errors returned by `ksmith-auth` certificate, SCRAM credential, and client config operations.
///
/// # Example
/// ```
/// use ksmith_auth::AuthError;
///
/// let err = AuthError::InvalidInput("username must not be empty".to_string());
/// assert!(err.to_string().contains("username"));
/// ```
#[derive(Debug, Error)]
pub enum AuthError {
    /// Provided input parameters failed validation.
    #[error("invalid auth input: {0}")]
    InvalidInput(String),

    /// Filesystem read/write failure for certificate or key files.
    #[error("I/O error at {path}: {source}")]
    Io {
        /// Path that caused the I/O failure.
        path: PathBuf,
        /// Underlying OS error.
        #[source]
        source: std::io::Error,
    },

    /// X.509 certificate or private key generation failed.
    #[error("certificate generation failed: {0}")]
    CertGeneration(String),

    /// SASL_SSL is enabled on the cluster but no password was supplied via CLI or `KSMITH_SASL_PASSWORD`.
    #[error("SASL password required for user '{username}' (pass --password or set KSMITH_SASL_PASSWORD)")]
    MissingPassword {
        /// Username whose SASL password could not be resolved.
        username: String,
    },

    /// Underlying librdkafka client error.
    #[error("kafka client error: {0}")]
    Kafka(#[from] KafkaError),

    /// Broker rejected a SCRAM credential alteration or description request.
    #[error("broker SCRAM error for user '{user}' ({code:?}): {message}")]
    BrokerError {
        /// Target SASL username.
        user: String,
        /// librdkafka response error code.
        code: RDKafkaErrorCode,
        /// Broker-provided diagnostic message.
        message: String,
    },

    /// Blocking FFI task failed to join.
    #[error("internal task error: {0}")]
    Join(String),
}
