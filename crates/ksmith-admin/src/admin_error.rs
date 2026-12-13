use rdkafka::types::RDKafkaErrorCode;
use thiserror::Error;

/// Errors produced by Kafka topic and partition administrative operations.
///
/// # Example
/// ```
/// use ksmith_admin::AdminError;
///
/// let err = AdminError::TopicNotFound("orders".to_string());
/// assert!(err.to_string().contains("orders"));
/// ```
#[derive(Debug, Error)]
pub enum AdminError {
    /// Input specification or client configuration failed validation.
    #[error("invalid admin configuration: {0}")]
    InvalidConfig(String),

    /// Target topic does not exist on the cluster.
    #[error("topic not found: {0}")]
    TopicNotFound(String),

    /// Topic already exists when attempting creation.
    #[error("topic already exists: {0}")]
    TopicAlreadyExists(String),

    /// Underlying `rdkafka` client or protocol failure.
    #[error("kafka client error: {0}")]
    Kafka(#[from] rdkafka::error::KafkaError),

    /// Broker rejected an operation for a specific topic with an error code.
    #[error("broker error for topic '{topic}': {code}")]
    BrokerError {
        /// Topic associated with the broker rejection.
        topic: String,
        /// Protocol or client error code returned by `rdkafka`.
        code: RDKafkaErrorCode,
    },

    /// Admin or metadata request exceeded its timeout.
    #[error("timed out waiting for kafka admin operation")]
    Timeout,

    /// Blocking metadata or watermark task failed to join.
    #[error("background admin task failed: {0}")]
    Join(String),
}
