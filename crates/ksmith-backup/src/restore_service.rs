use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ksmith_admin::{AdminError, KafkaAdmin, TopicSpec};
use ksmith_auth::build_rdkafka_client_config;
use ksmith_config::ClusterConfig;
use opendal::Operator;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::message::OwnedHeaders;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tracing::debug;

use crate::{
    BackupError, GroupOffsetMeta, PartitionRecord, RestoreOptions, RestoreReport, TopicBackupMeta,
    get_backup,
};

const REPLAY_TIMEOUT: Duration = Duration::from_secs(10);

/// Boxed future returned by restore backend trait methods.
pub type RestoreFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Decoded Kafka record ready to be replayed into a restored topic partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayMessage {
    /// Destination Kafka topic name.
    pub topic: String,
    /// Target partition index matching the backed-up partition.
    pub partition: i32,
    /// Original record timestamp in milliseconds since Unix epoch, if recorded.
    pub timestamp_ms: Option<i64>,
    /// Raw record key bytes, if present.
    pub key: Option<Vec<u8>>,
    /// Raw record payload bytes, if present.
    pub payload: Option<Vec<u8>>,
    /// Ordered record headers with optional raw value bytes.
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

/// Trait abstracting topic creation during restore for testability.
pub trait TopicRestorer: Send + Sync {
    /// Recreates a topic with its backed-up partitions, replication factor, and configs.
    fn create_topic(&self, spec: TopicSpec) -> RestoreFuture<'_, Result<(), BackupError>>;
}

/// Trait abstracting message replay during restore for testability.
pub trait MessageReplayer: Send + Sync {
    /// Produces a single [`ReplayMessage`] preserving partition, key, payload, headers, and timestamp.
    fn send_message(&self, message: ReplayMessage) -> RestoreFuture<'_, Result<(), BackupError>>;
}

/// Trait abstracting opt-in consumer-group offset restoration for testability.
pub trait OffsetRestorer: Send + Sync {
    /// Commits consumer-group partition offsets and returns the number of partition entries committed.
    fn commit_offsets<'a>(
        &'a self,
        offsets: &'a [GroupOffsetMeta],
    ) -> RestoreFuture<'a, Result<usize, BackupError>>;
}

/// Live Kafka restore backend backed by `KafkaAdmin`, `FutureProducer`, and `BaseConsumer`.
pub struct KafkaRestoreBackend {
    admin: KafkaAdmin,
    producer: FutureProducer,
    client_config: ClientConfig,
}

impl KafkaRestoreBackend {
    /// Constructs a live [`KafkaRestoreBackend`] from a configured `rdkafka::ClientConfig`.
    ///
    /// - `client_config`: `ClientConfig` with `bootstrap.servers` and optional SASL_SSL settings.
    pub fn from_client_config(client_config: ClientConfig) -> Result<Self, BackupError> {
        let admin = KafkaAdmin::from_client_config(client_config.clone())?;
        let producer: FutureProducer = client_config.create()?;
        Ok(Self {
            admin,
            producer,
            client_config,
        })
    }
}

impl TopicRestorer for KafkaRestoreBackend {
    fn create_topic(&self, spec: TopicSpec) -> RestoreFuture<'_, Result<(), BackupError>> {
        Box::pin(async move {
            match self.admin.create_topic(&spec).await {
                Ok(()) => Ok(()),
                Err(AdminError::TopicAlreadyExists(topic)) => {
                    Err(BackupError::TopicAlreadyExists(topic))
                }
                Err(err) => Err(BackupError::Admin(err)),
            }
        })
    }
}

impl MessageReplayer for KafkaRestoreBackend {
    fn send_message(&self, message: ReplayMessage) -> RestoreFuture<'_, Result<(), BackupError>> {
        Box::pin(async move {
            let mut record = FutureRecord::to(&message.topic).partition(message.partition);
            if let Some(key) = message.key.as_deref() {
                record = record.key(key);
            }
            if let Some(payload) = message.payload.as_deref() {
                record = record.payload(payload);
            }
            if let Some(ts) = message.timestamp_ms {
                record = record.timestamp(ts);
            }
            if !message.headers.is_empty() {
                let mut owned = OwnedHeaders::new_with_capacity(message.headers.len());
                for (name, val) in &message.headers {
                    owned = owned.insert(rdkafka::message::Header {
                        key: name.as_str(),
                        value: val.as_deref(),
                    });
                }
                record = record.headers(owned);
            }

            self.producer
                .send(record, REPLAY_TIMEOUT)
                .await
                .map_err(|(err, _)| BackupError::Kafka(err))?;
            Ok(())
        })
    }
}

impl OffsetRestorer for KafkaRestoreBackend {
    fn commit_offsets<'a>(
        &'a self,
        offsets: &'a [GroupOffsetMeta],
    ) -> RestoreFuture<'a, Result<usize, BackupError>> {
        Box::pin(async move {
            let mut by_group: BTreeMap<String, Vec<GroupOffsetMeta>> = BTreeMap::new();
            for entry in offsets {
                by_group
                    .entry(entry.group_id.clone())
                    .or_default()
                    .push(entry.clone());
            }

            let base_config = self.client_config.clone();
            tokio::task::spawn_blocking(move || commit_grouped_offsets(&base_config, by_group))
                .await
                .map_err(|err| BackupError::Join(err.to_string()))?
        })
    }
}

fn commit_grouped_offsets(
    base_config: &ClientConfig,
    by_group: BTreeMap<String, Vec<GroupOffsetMeta>>,
) -> Result<usize, BackupError> {
    let mut committed = 0usize;

    for (group_id, entries) in by_group {
        let mut group_cfg = base_config.clone();
        group_cfg
            .set("group.id", &group_id)
            .set("enable.auto.commit", "false");
        let consumer: BaseConsumer = group_cfg.create()?;

        let mut tpl = TopicPartitionList::new();
        for entry in &entries {
            tpl.add_partition_offset(&entry.topic, entry.partition, Offset::Offset(entry.offset))?;
        }

        consumer.commit(&tpl, CommitMode::Sync)?;
        committed = committed.saturating_add(entries.len());
    }

    Ok(committed)
}

/// Restores topics, partition messages, and (when opted in) consumer-group offsets from a backup bundle.
///
/// - `cluster`: target cluster configuration (used for bootstrap servers and SASL_SSL settings).
/// - `op`: OpenDAL operator reading the backup bundle.
/// - `options`: restore options controlling bundle name, optional topic filter, `--skip-existing`, and `--restore-offsets`.
/// - `username`: optional SASL username override.
/// - `password`: optional SASL password override (falls back to `KSMITH_SASL_PASSWORD`).
///
/// # Example
/// ```no_run
/// # async fn example() -> Result<(), ksmith_backup::BackupError> {
/// use ksmith_backup::{RestoreOptions, build_operator, restore_backup};
/// use ksmith_config::ClusterConfig;
///
/// let cluster = ClusterConfig::default_single_node("demo");
/// let op = build_operator(&cluster.backup)?;
/// let opts = RestoreOptions::new("20261213T092300Z-full");
/// let report = restore_backup(&cluster, &op, &opts, None, None).await?;
/// assert_eq!(report.offsets_restored, 0);
/// # Ok(())
/// # }
/// ```
pub async fn restore_backup(
    cluster: &ClusterConfig,
    op: &Operator,
    options: &RestoreOptions,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<RestoreReport, BackupError> {
    let client_cfg = build_rdkafka_client_config(cluster, username, password)?;
    let backend = KafkaRestoreBackend::from_client_config(client_cfg)?;
    restore_with_backends(op, options, &backend, &backend, &backend).await
}

/// Executes backup restore against injected backend traits, enabling deterministic testing.
///
/// - `op`: OpenDAL operator holding the backup bundle.
/// - `options`: restore settings (bundle name, topic filter, `skip_existing`, `restore_offsets`).
/// - `topic_restorer`: backend creating topics.
/// - `message_replayer`: backend replaying partition messages.
/// - `offset_restorer`: backend committing opt-in consumer-group offsets.
pub async fn restore_with_backends(
    op: &Operator,
    options: &RestoreOptions,
    topic_restorer: &dyn TopicRestorer,
    message_replayer: &dyn MessageReplayer,
    offset_restorer: &dyn OffsetRestorer,
) -> Result<RestoreReport, BackupError> {
    let details = get_backup(op, &options.backup_name).await?;
    let selected_topics = select_topics(&details.metadata.topics, options.topic_filter.as_deref())?;

    let mut topics_created = Vec::new();
    let mut topics_skipped = Vec::new();
    let mut messages_replayed: u64 = 0;

    for topic in selected_topics {
        let spec = TopicSpec {
            name: topic.name.clone(),
            partitions: topic.partitions,
            replication_factor: topic.replication_factor,
            configs: topic.configs.clone(),
        };

        match topic_restorer.create_topic(spec).await {
            Ok(()) => {
                debug!(topic = %topic.name, "recreated topic from backup");
                topics_created.push(topic.name.clone());
            }
            Err(BackupError::TopicAlreadyExists(_)) if options.skip_existing => {
                debug!(topic = %topic.name, "skipping already-existing topic");
                topics_skipped.push(topic.name.clone());
                continue;
            }
            Err(err) => return Err(err),
        }

        let replayed =
            replay_topic_partitions(op, &details.metadata.name, topic, message_replayer).await?;
        messages_replayed = messages_replayed.saturating_add(replayed);
    }

    let offsets_restored = if options.restore_offsets {
        restore_matching_offsets(
            details.metadata.consumer_group_offsets.as_deref(),
            &topics_created,
            offset_restorer,
        )
        .await?
    } else {
        0
    };

    Ok(RestoreReport {
        backup_name: details.metadata.name,
        topics_created,
        topics_skipped,
        messages_replayed,
        offsets_restored,
    })
}

fn select_topics<'a>(
    topics: &'a [TopicBackupMeta],
    topic_filter: Option<&str>,
) -> Result<Vec<&'a TopicBackupMeta>, BackupError> {
    let Some(filter) = topic_filter else {
        return Ok(topics.iter().collect());
    };

    let trimmed = filter.trim();
    if trimmed.is_empty() {
        return Err(BackupError::InvalidConfig(
            "topic filter must not be empty".to_string(),
        ));
    }

    let matched: Vec<&TopicBackupMeta> = topics.iter().filter(|t| t.name == trimmed).collect();
    if matched.is_empty() {
        return Err(BackupError::InvalidConfig(format!(
            "topic '{trimmed}' was not found in the backup bundle"
        )));
    }

    Ok(matched)
}

async fn replay_topic_partitions(
    op: &Operator,
    bundle_name: &str,
    topic: &TopicBackupMeta,
    message_replayer: &dyn MessageReplayer,
) -> Result<u64, BackupError> {
    let mut replayed: u64 = 0;

    for file_meta in &topic.partition_files {
        let full_path = format!("{bundle_name}/{}", file_meta.path);
        let raw = op.read(&full_path).await?;
        let text = String::from_utf8(raw.to_vec()).map_err(|err| {
            BackupError::InvalidConfig(format!("partition file '{full_path}' is not UTF-8: {err}"))
        })?;

        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let record: PartitionRecord = serde_json::from_str(line)?;
            let message = decode_record(&topic.name, file_meta.partition, &record)?;
            message_replayer.send_message(message).await?;
            replayed = replayed.saturating_add(1);
        }
    }

    Ok(replayed)
}

fn decode_record(
    topic: &str,
    partition: i32,
    record: &PartitionRecord,
) -> Result<ReplayMessage, BackupError> {
    let key = record
        .key_b64
        .as_deref()
        .map(|s| STANDARD.decode(s))
        .transpose()?;
    let payload = record
        .payload_b64
        .as_deref()
        .map(|s| STANDARD.decode(s))
        .transpose()?;

    let mut headers = Vec::with_capacity(record.headers.len());
    for (name, val_b64) in &record.headers {
        let decoded = val_b64
            .as_deref()
            .map(|s| STANDARD.decode(s))
            .transpose()?;
        headers.push((name.clone(), decoded));
    }

    Ok(ReplayMessage {
        topic: topic.to_string(),
        partition,
        timestamp_ms: record.timestamp_ms,
        key,
        payload,
        headers,
    })
}

async fn restore_matching_offsets(
    offsets: Option<&[GroupOffsetMeta]>,
    restored_topics: &[String],
    offset_restorer: &dyn OffsetRestorer,
) -> Result<usize, BackupError> {
    let Some(all_offsets) = offsets else {
        return Ok(0);
    };

    let filtered: Vec<GroupOffsetMeta> = all_offsets
        .iter()
        .filter(|entry| restored_topics.contains(&entry.topic))
        .cloned()
        .collect();

    if filtered.is_empty() {
        return Ok(0);
    }

    offset_restorer.commit_offsets(&filtered).await
}
