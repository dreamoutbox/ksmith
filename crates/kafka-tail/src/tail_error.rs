use thiserror::Error;

/// Errors produced while validating, connecting, or consuming from Kafka.
#[derive(Debug, Error)]
pub enum TailError {
    /// Configuration validation failed before constructing a Kafka client.
    #[error("invalid tail configuration: {0}")]
    InvalidConfig(String),

    /// Underlying `rdkafka` client or consumer failure.
    #[error("kafka client error: {0}")]
    Kafka(#[from] rdkafka::error::KafkaError),

    /// Target topic was not found in cluster metadata.
    #[error("topic not found: {0}")]
    TopicNotFound(String),

    /// Target topic or requested partition has no assignable partitions.
    #[error("no assignable partitions for topic: {0}")]
    NoPartitions(String),

    /// Waiting for the next message exceeded the configured timeout duration.
    #[error("timed out waiting for kafka message")]
    Timeout,

    /// Blocking metadata or partition-assignment task failed to join.
    #[error("background task failed: {0}")]
    Join(String),
}
