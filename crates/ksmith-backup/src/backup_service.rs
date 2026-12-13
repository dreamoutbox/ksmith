use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use kafka_tail::{KafkaTail, TailError};
use ksmith_admin::{KafkaAdmin, PartitionInfo};
use ksmith_auth::{build_rdkafka_client_config, build_tail_properties, list_scram_users};
use ksmith_config::ClusterConfig;
use opendal::{EntryMode, ErrorKind, Operator};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tracing::debug;

use crate::{
    BACKUP_SCHEMA_VERSION, BackupDetails, BackupError, BackupMetadata, BackupScope, BackupSummary,
    GroupOffsetMeta, PartitionFileMeta, PartitionRecord, TopicBackupMeta, sanitize_config_snapshot,
};

const METADATA_FILENAME: &str = "metadata.json";
const TOPICS_DIR: &str = "topics";
const FALLBACK_SEGMENT: &str = "topic";
const AUTO_OFFSET_RESET_KEY: &str = "auto.offset.reset";
const EARLIEST_RESET: &str = "earliest";
const GROUP_ID_KEY: &str = "group.id";
const EPHEMERAL_TAIL_GROUP: &str = "kafka-tail-ephemeral";
const DEFAULT_TAIL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);
const KAFKA_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Generates a deterministic, path-safe default backup bundle name from `scope` and `now`.
///
/// Format: `<YYYYMMDDTHHMMSSZ>-full` for [`BackupScope::Full`] or
/// `<YYYYMMDDTHHMMSSZ>-topic-<sanitized_topic>` for [`BackupScope::Topic`].
///
/// - `scope`: backup scope (`Full` or `Topic`).
/// - `now`: UTC timestamp encoded in the bundle name prefix.
///
/// # Example
/// ```
/// use chrono::{TimeZone, Utc};
/// use ksmith_backup::{BackupScope, default_backup_name};
///
/// let ts = Utc.with_ymd_and_hms(2026, 12, 13, 9, 23, 0).unwrap();
/// assert_eq!(default_backup_name(&BackupScope::Full, ts), "20261213T092300Z-full");
/// assert_eq!(
///     default_backup_name(&BackupScope::Topic("orders/v1".to_string()), ts),
///     "20261213T092300Z-topic-orders_v1"
/// );
/// ```
pub fn default_backup_name(scope: &BackupScope, now: DateTime<Utc>) -> String {
    let timestamp = now.format("%Y%m%dT%H%M%SZ");
    match scope {
        BackupScope::Full => format!("{timestamp}-full"),
        BackupScope::Topic(topic) => {
            format!("{timestamp}-topic-{}", sanitize_path_segment(topic))
        }
    }
}

/// Writes a backup bundle (`<name>/topics/<topic>/partition-<id>.jsonl` and
/// `<name>/metadata.json`) through `op` and returns its summary.
///
/// Clones `metadata` and updates each topic's `partition_files` list with the exact paths,
/// message counts, and byte sizes written. Rejects duplicate bundle names.
///
/// - `op`: OpenDAL operator pointing to the target local filesystem or S3 storage.
/// - `metadata`: bundle manifest metadata (`name` must be valid and unused).
/// - `partition_data`: records keyed by `(topic_name, partition_id)`.
///
/// # Example
/// ```no_run
/// # async fn example() -> Result<(), ksmith_backup::BackupError> {
/// use std::collections::BTreeMap;
/// use chrono::Utc;
/// use ksmith_backup::{
///     BACKUP_SCHEMA_VERSION, BackupMetadata, BackupScope, build_operator, write_bundle,
/// };
/// use ksmith_config::BackupConfig;
///
/// let op = build_operator(&BackupConfig::default())?;
/// let meta = BackupMetadata {
///     schema_version: BACKUP_SCHEMA_VERSION,
///     name: "demo-backup".to_string(),
///     created_at: Utc::now(),
///     scope: BackupScope::Full,
///     cluster_id: "cluster-1".to_string(),
///     broker_count: 1,
///     nodes: Vec::new(),
///     ksmith_toml_snapshot: String::new(),
///     topics: Vec::new(),
///     scram_users: Vec::new(),
///     consumer_group_offsets: None,
/// };
/// let summary = write_bundle(&op, &meta, &BTreeMap::new()).await?;
/// assert_eq!(summary.name, "demo-backup");
/// # Ok(())
/// # }
/// ```
pub async fn write_bundle(
    op: &Operator,
    metadata: &BackupMetadata,
    partition_data: &BTreeMap<(String, i32), Vec<PartitionRecord>>,
) -> Result<BackupSummary, BackupError> {
    let name = validate_backup_name(&metadata.name)?;
    let meta_path = metadata_path(name);
    if op.exists(&meta_path).await? {
        return Err(BackupError::AlreadyExists(name.to_string()));
    }

    let mut final_meta = metadata.clone();
    let mut total_messages: u64 = 0;
    let mut partition_bytes: u64 = 0;

    for topic in &mut final_meta.topics {
        let written = write_topic_partitions(op, name, topic, partition_data).await?;
        for file_meta in &written {
            total_messages = total_messages.saturating_add(file_meta.message_count);
            partition_bytes = partition_bytes.saturating_add(file_meta.bytes);
        }
        topic.partition_files = written;
    }

    let encoded_meta = serde_json::to_vec_pretty(&final_meta)?;
    let meta_len = encoded_meta.len() as u64;
    op.write(&meta_path, encoded_meta).await?;

    let total_bytes = meta_len.saturating_add(partition_bytes);
    debug!(
        backup = %final_meta.name,
        topics = final_meta.topics.len(),
        total_messages,
        total_bytes,
        "wrote backup bundle"
    );

    Ok(BackupSummary {
        name: final_meta.name,
        created_at: final_meta.created_at,
        scope: final_meta.scope,
        topic_count: final_meta.topics.len(),
        total_messages,
        total_bytes,
    })
}

/// Creates a full-cluster or single-topic backup bundle from a live Kafka cluster.
///
/// Queries `KafkaAdmin` for topic descriptions and configurations, reads SCRAM usernames
/// (never secrets) via `ksmith_auth::list_scram_users` when auth is enabled, tails every
/// partition non-committingly from offset `0` via `KafkaTail::from_offset`, optionally
/// captures committed consumer-group offsets, sanitizes `ksmith.toml`, and writes the
/// bundle to OpenDAL storage via [`write_bundle`].
///
/// - `cluster`: loaded `ksmith.toml` cluster configuration.
/// - `op`: OpenDAL operator built via [`crate::build_operator`].
/// - `name`: optional explicit bundle name (auto-generated via [`default_backup_name`] if `None`).
/// - `scope`: full-cluster or single-topic backup scope.
/// - `username`: optional SASL username override when auth is enabled.
/// - `password`: optional SASL password override (falls back to `KSMITH_SASL_PASSWORD`).
/// - `include_offsets`: when `true`, captures committed consumer-group offsets for backed-up topics.
///
/// # Example
/// ```no_run
/// # async fn example() -> Result<(), ksmith_backup::BackupError> {
/// use ksmith_backup::{BackupScope, build_operator, create_backup};
/// use ksmith_config::ClusterConfig;
///
/// let cluster = ClusterConfig::default_single_node("demo");
/// let op = build_operator(&cluster.backup)?;
/// let summary = create_backup(&cluster, &op, None, BackupScope::Full, None, None, false).await?;
/// println!("Created backup {}", summary.name);
/// # Ok(())
/// # }
/// ```
pub async fn create_backup(
    cluster: &ClusterConfig,
    op: &Operator,
    name: Option<&str>,
    scope: BackupScope,
    username: Option<&str>,
    password: Option<&str>,
    include_offsets: bool,
) -> Result<BackupSummary, BackupError> {
    let now = Utc::now();
    let backup_name = match name {
        Some(explicit) => validate_backup_name(explicit)?.to_string(),
        None => default_backup_name(&scope, now),
    };

    if op.exists(&metadata_path(&backup_name)).await? {
        return Err(BackupError::AlreadyExists(backup_name));
    }

    let client_cfg = build_rdkafka_client_config(cluster, username, password)?;
    let tail_props = build_tail_properties(cluster, username, password)?;
    let bootstrap = cluster.bootstrap_servers();
    let admin = KafkaAdmin::from_client_config(client_cfg.clone())?;

    let topic_names = resolve_target_topics(&admin, &scope).await?;
    let mut topic_metas = Vec::with_capacity(topic_names.len());
    let mut partition_data = BTreeMap::new();

    for topic_name in topic_names {
        let desc = admin.describe_topic(&topic_name).await?;
        let replication_factor = desc
            .partitions
            .first()
            .map(|part| part.replicas.len() as i32)
            .unwrap_or(0);

        for part in &desc.partitions {
            let records = tail_partition(&bootstrap, &tail_props, &topic_name, part).await?;
            partition_data.insert((topic_name.clone(), part.id), records);
        }

        topic_metas.push(TopicBackupMeta {
            name: topic_name,
            partitions: desc.partitions.len() as i32,
            replication_factor,
            configs: desc.configs,
            acls: Vec::new(),
            partition_files: Vec::new(),
        });
    }

    let scram_users = if cluster.auth.enabled {
        list_scram_users(&client_cfg).await?
    } else {
        Vec::new()
    };

    let consumer_group_offsets = if include_offsets {
        Some(fetch_group_offsets(&client_cfg, &topic_metas).await?)
    } else {
        None
    };

    let ksmith_toml_snapshot = sanitize_config_snapshot(cluster)?;
    let metadata = BackupMetadata {
        schema_version: BACKUP_SCHEMA_VERSION,
        name: backup_name,
        created_at: now,
        scope,
        cluster_id: cluster.cluster_id.clone(),
        broker_count: cluster.broker_nodes().len(),
        nodes: cluster.nodes.clone(),
        ksmith_toml_snapshot,
        topics: topic_metas,
        scram_users,
        consumer_group_offsets,
    };

    write_bundle(op, &metadata, &partition_data).await
}

/// Lists all backup bundles present at the root of `op`, sorted newest-first.
///
/// Inspects top-level directory entries, loads each `<dir>/metadata.json`, computes message
/// and byte totals, and skips directories that do not contain a `metadata.json` manifest.
///
/// - `op`: OpenDAL operator pointing to the backup storage root.
///
/// # Example
/// ```no_run
/// # async fn example() -> Result<(), ksmith_backup::BackupError> {
/// use ksmith_backup::{build_operator, list_backups};
/// use ksmith_config::BackupConfig;
///
/// let op = build_operator(&BackupConfig::default())?;
/// let backups = list_backups(&op).await?;
/// println!("Found {} backups", backups.len());
/// # Ok(())
/// # }
/// ```
pub async fn list_backups(op: &Operator) -> Result<Vec<BackupSummary>, BackupError> {
    let entries = op.list("/").await?;
    let mut bundle_names = BTreeSet::new();
    for entry in entries {
        if entry.metadata().mode() != EntryMode::DIR {
            continue;
        }
        let trimmed = entry.path().trim_matches('/');
        if trimmed.is_empty() || trimmed.contains('/') {
            continue;
        }
        bundle_names.insert(trimmed.to_string());
    }

    let mut summaries = Vec::with_capacity(bundle_names.len());
    for name in bundle_names {
        let Some((metadata, meta_bytes)) = read_metadata_if_present(op, &name).await? else {
            continue;
        };
        let (total_messages, total_bytes) = compute_totals(&metadata, meta_bytes);
        summaries.push(BackupSummary {
            name: metadata.name,
            created_at: metadata.created_at,
            scope: metadata.scope,
            topic_count: metadata.topics.len(),
            total_messages,
            total_bytes,
        });
    }

    summaries.sort_by(|left, right| {
        right
            .created_at
            .cmp(&left.created_at)
            .then_with(|| right.name.cmp(&left.name))
    });

    Ok(summaries)
}

/// Loads full metadata and computed totals for a named backup bundle.
///
/// - `op`: OpenDAL operator pointing to the backup storage root.
/// - `name`: backup bundle name to load.
///
/// # Example
/// ```no_run
/// # async fn example() -> Result<(), ksmith_backup::BackupError> {
/// use ksmith_backup::{build_operator, get_backup};
/// use ksmith_config::BackupConfig;
///
/// let op = build_operator(&BackupConfig::default())?;
/// let details = get_backup(&op, "20261213T092300Z-full").await?;
/// println!("Cluster: {}", details.metadata.cluster_id);
/// # Ok(())
/// # }
/// ```
pub async fn get_backup(op: &Operator, name: &str) -> Result<BackupDetails, BackupError> {
    let valid_name = validate_backup_name(name)?;
    let (metadata, meta_bytes) = read_metadata_required(op, valid_name).await?;
    let (total_messages, total_bytes) = compute_totals(&metadata, meta_bytes);

    Ok(BackupDetails {
        metadata,
        total_messages,
        total_bytes,
    })
}

async fn write_topic_partitions(
    op: &Operator,
    backup_name: &str,
    topic: &TopicBackupMeta,
    partition_data: &BTreeMap<(String, i32), Vec<PartitionRecord>>,
) -> Result<Vec<PartitionFileMeta>, BackupError> {
    let mut partition_ids = BTreeSet::new();
    for id in 0..topic.partitions.max(0) {
        partition_ids.insert(id);
    }
    for (topic_name, partition_id) in partition_data.keys() {
        if topic_name == &topic.name {
            partition_ids.insert(*partition_id);
        }
    }

    let topic_dir = sanitize_path_segment(&topic.name);
    let mut files = Vec::with_capacity(partition_ids.len());

    for partition_id in partition_ids {
        let records = partition_data
            .get(&(topic.name.clone(), partition_id))
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        let jsonl = encode_partition_jsonl(records)?;
        let byte_len = jsonl.len() as u64;
        let rel_path = format!("{TOPICS_DIR}/{topic_dir}/partition-{partition_id}.jsonl");
        let full_path = format!("{backup_name}/{rel_path}");

        op.write(&full_path, jsonl).await?;
        files.push(PartitionFileMeta {
            partition: partition_id,
            path: rel_path,
            message_count: records.len() as u64,
            bytes: byte_len,
        });
    }

    Ok(files)
}

fn encode_partition_jsonl(records: &[PartitionRecord]) -> Result<Vec<u8>, BackupError> {
    let mut buffer = Vec::new();
    for record in records {
        serde_json::to_writer(&mut buffer, record)?;
        buffer.push(b'\n');
    }
    Ok(buffer)
}

async fn resolve_target_topics(
    admin: &KafkaAdmin,
    scope: &BackupScope,
) -> Result<Vec<String>, BackupError> {
    match scope {
        BackupScope::Full => Ok(admin.list_topics().await?),
        BackupScope::Topic(topic) => {
            if topic.trim().is_empty() {
                return Err(BackupError::InvalidConfig(
                    "topic name must not be empty for topic backup".to_string(),
                ));
            }
            Ok(vec![topic.clone()])
        }
    }
}

async fn tail_partition(
    bootstrap_servers: &str,
    tail_props: &BTreeMap<String, String>,
    topic: &str,
    partition: &PartitionInfo,
) -> Result<Vec<PartitionRecord>, BackupError> {
    if partition.message_count() == 0 {
        return Ok(Vec::new());
    }

    let mut stream = KafkaTail::from_offset(bootstrap_servers, topic, partition.id, 0)
        .with_client_properties(tail_props.clone())
        .with_client_property(AUTO_OFFSET_RESET_KEY, EARLIEST_RESET)
        .no_commit()
        .timeout(DEFAULT_TAIL_IDLE_TIMEOUT)
        .stream()
        .await?;

    let mut records = Vec::new();
    while let Some(item) = stream.next().await {
        match item {
            Ok(message) => {
                let offset = message.offset;
                records.push(PartitionRecord::from_tail_message(&message));
                if offset.saturating_add(1) >= partition.high_watermark {
                    break;
                }
            }
            Err(TailError::Timeout) => break,
            Err(err) => return Err(BackupError::Tail(err)),
        }
    }

    Ok(records)
}

async fn fetch_group_offsets(
    client_config: &ClientConfig,
    topics: &[TopicBackupMeta],
) -> Result<Vec<GroupOffsetMeta>, BackupError> {
    if topics.is_empty() {
        return Ok(Vec::new());
    }

    let cfg = client_config.clone();
    let targets: Vec<(String, i32)> = topics
        .iter()
        .flat_map(|topic| (0..topic.partitions.max(0)).map(move |part| (topic.name.clone(), part)))
        .collect();

    tokio::task::spawn_blocking(move || fetch_group_offsets_blocking(&cfg, &targets))
        .await
        .map_err(|err| BackupError::Join(err.to_string()))?
}

fn fetch_group_offsets_blocking(
    client_config: &ClientConfig,
    targets: &[(String, i32)],
) -> Result<Vec<GroupOffsetMeta>, BackupError> {
    if targets.is_empty() {
        return Ok(Vec::new());
    }

    let inspector: BaseConsumer = client_config.create()?;
    let group_list = inspector.fetch_group_list(None, KAFKA_QUERY_TIMEOUT)?;

    let mut offsets = Vec::new();
    for group in group_list.groups() {
        let group_id = group.name();
        if group_id.is_empty() || group_id == EPHEMERAL_TAIL_GROUP {
            continue;
        }

        let mut group_cfg = client_config.clone();
        group_cfg.set(GROUP_ID_KEY, group_id);
        let group_consumer: BaseConsumer = group_cfg.create()?;

        let mut tpl = TopicPartitionList::new();
        for (topic, partition) in targets {
            tpl.add_partition(topic, *partition);
        }

        let committed = group_consumer.committed_offsets(tpl, KAFKA_QUERY_TIMEOUT)?;
        for elem in committed.elements() {
            if let Offset::Offset(offset) = elem.offset()
                && offset >= 0
            {
                offsets.push(GroupOffsetMeta {
                    group_id: group_id.to_string(),
                    topic: elem.topic().to_string(),
                    partition: elem.partition(),
                    offset,
                });
            }
        }
    }

    Ok(offsets)
}

async fn read_metadata_if_present(
    op: &Operator,
    name: &str,
) -> Result<Option<(BackupMetadata, u64)>, BackupError> {
    let path = metadata_path(name);
    match op.read(&path).await {
        Ok(buffer) => {
            let bytes = buffer.to_vec();
            let byte_len = bytes.len() as u64;
            let metadata: BackupMetadata = serde_json::from_slice(&bytes)?;
            Ok(Some((metadata, byte_len)))
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(BackupError::Storage(err)),
    }
}

async fn read_metadata_required(
    op: &Operator,
    name: &str,
) -> Result<(BackupMetadata, u64), BackupError> {
    read_metadata_if_present(op, name)
        .await?
        .ok_or_else(|| BackupError::NotFound(name.to_string()))
}

fn compute_totals(metadata: &BackupMetadata, meta_bytes: u64) -> (u64, u64) {
    let mut total_messages: u64 = 0;
    let mut partition_bytes: u64 = 0;

    for topic in &metadata.topics {
        for file_meta in &topic.partition_files {
            total_messages = total_messages.saturating_add(file_meta.message_count);
            partition_bytes = partition_bytes.saturating_add(file_meta.bytes);
        }
    }

    (total_messages, meta_bytes.saturating_add(partition_bytes))
}

fn metadata_path(name: &str) -> String {
    format!("{name}/{METADATA_FILENAME}")
}

fn validate_backup_name(name: &str) -> Result<&str, BackupError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed != name
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
    {
        return Err(BackupError::InvalidName(name.to_string()));
    }
    Ok(trimmed)
}

fn sanitize_path_segment(segment: &str) -> String {
    let sanitized: String = segment
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
                ch
            } else {
                '_'
            }
        })
        .collect();

    if sanitized.is_empty() || sanitized == "." || sanitized == ".." {
        return FALLBACK_SEGMENT.to_string();
    }
    sanitized
}
