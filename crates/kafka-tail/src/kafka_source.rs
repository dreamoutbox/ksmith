use std::time::Duration;

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::types::RDKafkaRespErr;
use tracing::debug;

use crate::message_source::MessageSource;
use crate::start_offset::StartOffset;
use crate::tail_config::TailConfig;
use crate::tail_error::TailError;
use crate::tail_message::TailMessage;

const BOOTSTRAP_SERVERS_KEY: &str = "bootstrap.servers";
const GROUP_ID_KEY: &str = "group.id";
const ENABLE_AUTO_COMMIT_KEY: &str = "enable.auto.commit";
const ENABLE_AUTO_OFFSET_STORE_KEY: &str = "enable.auto.offset.store";
const BOOL_TRUE: &str = "true";
const BOOL_FALSE: &str = "false";
// BaseConsumer only redirects main events onto the consumer queue when group.id is set,
// so non-committing assign() modes supply an ephemeral id with auto-commit disabled.
const EPHEMERAL_GROUP_ID: &str = "kafka-tail-ephemeral";
const DEFAULT_METADATA_TIMEOUT: Duration = Duration::from_secs(10);

/// Live Kafka consumer source backed by `rdkafka::consumer::StreamConsumer`.
pub struct KafkaSource {
    consumer: StreamConsumer,
}

impl KafkaSource {
    /// Creates and positions a `StreamConsumer` according to `config`.
    ///
    /// Non-committing modes (`Beginning`, `Offset`, `Latest`) resolve partitions via
    /// metadata lookup and attach with `assign()`, never calling `subscribe()` or `commit()`.
    pub async fn connect(config: &TailConfig) -> Result<Self, TailError> {
        let client_config = build_client_config(config);
        let consumer: StreamConsumer = client_config.create()?;

        match &config.start_offset {
            StartOffset::Committed { .. } => {
                consumer.subscribe(&[&config.topic])?;
                debug!(topic = %config.topic, "subscribed consumer to group offsets");
                Ok(Self { consumer })
            }
            StartOffset::Beginning | StartOffset::Offset { .. } | StartOffset::Latest => {
                let topic = config.topic.clone();
                let start_offset = config.start_offset.clone();
                let metadata_timeout = config.options.timeout.unwrap_or(DEFAULT_METADATA_TIMEOUT);

                // Metadata fetch and static partition assignment are synchronous C calls.
                let consumer = tokio::task::spawn_blocking(move || {
                    assign_partitions(&consumer, &topic, &start_offset, metadata_timeout)?;
                    Ok::<_, TailError>(consumer)
                })
                .await
                .map_err(|err| TailError::Join(err.to_string()))??;

                Ok(Self { consumer })
            }
        }
    }
}

impl MessageSource for KafkaSource {
    async fn next_message(&mut self) -> Result<Option<TailMessage>, TailError> {
        loop {
            match self.consumer.recv().await {
                Ok(borrowed) => return Ok(Some(borrowed_to_tail_message(&borrowed))),
                Err(KafkaError::PartitionEOF(_)) => continue,
                Err(err) => return Err(TailError::Kafka(err)),
            }
        }
    }
}

fn build_client_config(config: &TailConfig) -> ClientConfig {
    let mut client_config = ClientConfig::new();
    for (key, value) in &config.options.extra_config {
        client_config.set(key, value);
    }

    client_config.set(BOOTSTRAP_SERVERS_KEY, &config.bootstrap_servers);

    match &config.start_offset {
        StartOffset::Committed { group_id } => {
            client_config.set(GROUP_ID_KEY, group_id);
            let auto_commit = if config.options.auto_commit {
                BOOL_TRUE
            } else {
                BOOL_FALSE
            };
            client_config.set(ENABLE_AUTO_COMMIT_KEY, auto_commit);
        }
        StartOffset::Beginning | StartOffset::Offset { .. } | StartOffset::Latest => {
            client_config.set(GROUP_ID_KEY, EPHEMERAL_GROUP_ID);
            client_config.set(ENABLE_AUTO_COMMIT_KEY, BOOL_FALSE);
            client_config.set(ENABLE_AUTO_OFFSET_STORE_KEY, BOOL_FALSE);
        }
    }

    client_config
}

fn assign_partitions(
    consumer: &StreamConsumer,
    topic: &str,
    start_offset: &StartOffset,
    metadata_timeout: Duration,
) -> Result<(), TailError> {
    let metadata = consumer.fetch_metadata(Some(topic), metadata_timeout)?;
    let Some(topic_meta) = metadata.topics().iter().find(|entry| entry.name() == topic) else {
        return Err(TailError::TopicNotFound(topic.to_string()));
    };

    if let Some(err) = topic_meta.error() {
        if err == RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART {
            return Err(TailError::TopicNotFound(topic.to_string()));
        }
        return Err(TailError::Kafka(KafkaError::MetadataFetch(err.into())));
    }

    let partitions = topic_meta.partitions();
    if partitions.is_empty() {
        return Err(TailError::NoPartitions(topic.to_string()));
    }

    let mut tpl = TopicPartitionList::new();
    match start_offset {
        StartOffset::Beginning => {
            for partition in partitions {
                tpl.add_partition_offset(topic, partition.id(), Offset::Beginning)?;
            }
        }
        StartOffset::Latest => {
            for partition in partitions {
                tpl.add_partition_offset(topic, partition.id(), Offset::End)?;
            }
        }
        StartOffset::Offset { partition, offset } => {
            let exists = partitions.iter().any(|entry| entry.id() == *partition);
            if !exists {
                return Err(TailError::NoPartitions(format!(
                    "{topic} (partition {partition})"
                )));
            }
            tpl.add_partition_offset(topic, *partition, Offset::Offset(*offset))?;
        }
        StartOffset::Committed { .. } => {}
    }

    consumer.assign(&tpl)?;
    debug!(topic = %topic, partition_count = tpl.count(), "assigned partitions directly");
    Ok(())
}

fn borrowed_to_tail_message(borrowed: &BorrowedMessage<'_>) -> TailMessage {
    let headers = match borrowed.headers() {
        Some(hdrs) => hdrs
            .iter()
            .map(|header| {
                (
                    header.key.to_string(),
                    header.value.map(|bytes| bytes.to_vec()),
                )
            })
            .collect(),
        None => Vec::new(),
    };

    TailMessage {
        topic: borrowed.topic().to_string(),
        partition: borrowed.partition(),
        offset: borrowed.offset(),
        timestamp_ms: borrowed.timestamp().to_millis(),
        key: borrowed.key().map(|bytes| bytes.to_vec()),
        payload: borrowed.payload().map(|bytes| bytes.to_vec()),
        headers,
    }
}
