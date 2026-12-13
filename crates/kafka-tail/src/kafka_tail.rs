use std::time::Duration;

use futures::StreamExt;

use crate::kafka_source::KafkaSource;
use crate::message_source::{TailStream, stream_from_source};
use crate::start_offset::StartOffset;
use crate::tail_config::TailConfig;
use crate::tail_error::TailError;
use crate::tail_message::TailMessage;
use crate::tail_options::TailOptions;

/// Fluent entry point for building and running an async Kafka consumer stream.
///
/// Supports four starting modes:
/// - [`KafkaTail::from_beginning`]: non-committing read from the earliest offset of every partition.
/// - [`KafkaTail::from_offset`]: non-committing read from an explicit `(partition, offset)`.
/// - [`KafkaTail::from_committed`]: consumer-group subscription resuming from committed offsets.
/// - [`KafkaTail::latest`]: non-committing read starting at the current end of every partition.
///
/// # Examples
///
/// ```no_run
/// use std::time::Duration;
/// use futures::StreamExt;
/// use kafka_tail::KafkaTail;
///
/// # async fn example() -> Result<(), kafka_tail::TailError> {
/// let mut stream = KafkaTail::from_beginning("localhost:9092", "events")
///     .max_messages(10)
///     .timeout(Duration::from_secs(5))
///     .stream()
///     .await?;
///
/// while let Some(record) = stream.next().await {
///     let msg = record?;
///     println!("offset {}: {:?}", msg.offset, msg.payload_utf8());
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaTail {
    config: TailConfig,
}

impl KafkaTail {
    /// Creates a non-committing consumer reading from the earliest offset on all partitions.
    ///
    /// - `bootstrap_servers`: Comma-separated broker `host:port` list.
    /// - `topic`: Target Kafka topic name.
    pub fn from_beginning(
        bootstrap_servers: impl Into<String>,
        topic: impl Into<String>,
    ) -> Self {
        Self::new(bootstrap_servers, topic, StartOffset::Beginning)
    }

    /// Creates a non-committing consumer reading from a specific `partition` and `offset`.
    ///
    /// - `bootstrap_servers`: Comma-separated broker `host:port` list.
    /// - `topic`: Target Kafka topic name.
    /// - `partition`: Zero-based partition index.
    /// - `offset`: Zero-based offset to start reading from.
    pub fn from_offset(
        bootstrap_servers: impl Into<String>,
        topic: impl Into<String>,
        partition: i32,
        offset: i64,
    ) -> Self {
        Self::new(
            bootstrap_servers,
            topic,
            StartOffset::Offset { partition, offset },
        )
    }

    /// Creates a consumer group subscriber resuming from committed offsets for `group_id`.
    ///
    /// - `bootstrap_servers`: Comma-separated broker `host:port` list.
    /// - `topic`: Target Kafka topic name.
    /// - `group_id`: Consumer group identifier.
    pub fn from_committed(
        bootstrap_servers: impl Into<String>,
        topic: impl Into<String>,
        group_id: impl Into<String>,
    ) -> Self {
        Self::new(
            bootstrap_servers,
            topic,
            StartOffset::Committed {
                group_id: group_id.into(),
            },
        )
    }

    /// Creates a non-committing consumer reading only messages produced after attachment.
    ///
    /// - `bootstrap_servers`: Comma-separated broker `host:port` list.
    /// - `topic`: Target Kafka topic name.
    pub fn latest(bootstrap_servers: impl Into<String>, topic: impl Into<String>) -> Self {
        Self::new(bootstrap_servers, topic, StartOffset::Latest)
    }

    fn new(
        bootstrap_servers: impl Into<String>,
        topic: impl Into<String>,
        start_offset: StartOffset,
    ) -> Self {
        Self {
            config: TailConfig {
                bootstrap_servers: bootstrap_servers.into(),
                topic: topic.into(),
                start_offset,
                options: TailOptions::default(),
            },
        }
    }

    /// Stops the stream cleanly after yielding at most `max_messages` records.
    pub fn max_messages(mut self, max_messages: usize) -> Self {
        self.config.options.max_messages = Some(max_messages);
        self
    }

    /// Sets the idle wait timeout applied when waiting for the next record.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.config.options.timeout = Some(timeout);
        self
    }

    /// Disables automatic offset commits (`enable.auto.commit = false`), even in group mode.
    pub fn no_commit(mut self) -> Self {
        self.config.options.auto_commit = false;
        self
    }

    /// Adds or overrides a single raw `librdkafka` client property.
    pub fn with_client_property(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.config.options.extra_config.insert(key.into(), value.into());
        self
    }

    /// Adds or overrides multiple raw `librdkafka` client properties.
    pub fn with_client_properties<I, K, V>(mut self, properties: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        for (key, value) in properties {
            self.config.options.extra_config.insert(key.into(), value.into());
        }
        self
    }

    /// Returns the underlying [`TailConfig`] for inspection.
    pub fn config(&self) -> &TailConfig {
        &self.config
    }

    /// Validates configuration, connects to Kafka, and returns an async [`TailStream`].
    pub async fn stream(&self) -> Result<TailStream, TailError> {
        self.config.validate()?;
        let source = KafkaSource::connect(&self.config).await?;
        Ok(stream_from_source(
            source,
            self.config.options.max_messages,
            self.config.options.timeout,
        ))
    }

    /// Consumes all records yielded by [`KafkaTail::stream`] into a `Vec<TailMessage>`.
    pub async fn collect(&self) -> Result<Vec<TailMessage>, TailError> {
        let mut stream = self.stream().await?;
        let mut messages = Vec::new();
        while let Some(item) = stream.next().await {
            messages.push(item?);
        }
        Ok(messages)
    }
}
