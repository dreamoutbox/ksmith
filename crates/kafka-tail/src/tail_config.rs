use crate::start_offset::StartOffset;
use crate::tail_error::TailError;
use crate::tail_options::TailOptions;

/// Complete configuration for building and running a Kafka consumer stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TailConfig {
    /// Comma-separated list of Kafka broker `host:port` endpoints.
    pub bootstrap_servers: String,
    /// Target Kafka topic name.
    pub topic: String,
    /// Starting offset strategy for the consumer.
    pub start_offset: StartOffset,
    /// Stream limits, timeouts, commit flags, and raw client properties.
    pub options: TailOptions,
}

impl TailConfig {
    /// Validates configuration invariants before creating a Kafka consumer.
    ///
    /// Returns [`TailError::InvalidConfig`] when `bootstrap_servers` or `topic` is blank,
    /// when a specific partition or offset is negative, or when `group_id` is blank in
    /// [`StartOffset::Committed`] mode.
    ///
    /// # Examples
    ///
    /// ```
    /// use kafka_tail::{StartOffset, TailConfig, TailOptions};
    ///
    /// let cfg = TailConfig {
    ///     bootstrap_servers: "localhost:9092".to_string(),
    ///     topic: "orders".to_string(),
    ///     start_offset: StartOffset::Beginning,
    ///     options: TailOptions::default(),
    /// };
    ///
    /// assert!(cfg.validate().is_ok());
    /// ```
    pub fn validate(&self) -> Result<(), TailError> {
        if self.bootstrap_servers.trim().is_empty() {
            return Err(TailError::InvalidConfig(
                "bootstrap_servers must not be empty".to_string(),
            ));
        }

        if self.topic.trim().is_empty() {
            return Err(TailError::InvalidConfig(
                "topic must not be empty".to_string(),
            ));
        }

        match &self.start_offset {
            StartOffset::Offset { partition, offset } => {
                if *partition < 0 {
                    return Err(TailError::InvalidConfig(
                        "partition must be non-negative".to_string(),
                    ));
                }
                if *offset < 0 {
                    return Err(TailError::InvalidConfig(
                        "offset must be non-negative".to_string(),
                    ));
                }
                Ok(())
            }
            StartOffset::Committed { group_id } => {
                if group_id.trim().is_empty() {
                    return Err(TailError::InvalidConfig(
                        "group_id must not be empty".to_string(),
                    ));
                }
                Ok(())
            }
            StartOffset::Beginning | StartOffset::Latest => Ok(()),
        }
    }
}
