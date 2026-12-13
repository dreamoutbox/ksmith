use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use ksmith_config::{ClusterConfig, NodeConfig};
use serde::{Deserialize, Serialize};

use crate::{BackupError, BackupScope};

/// Current on-disk/object-store schema version for `metadata.json`.
pub const BACKUP_SCHEMA_VERSION: u32 = 1;

const REDACTED_SECRET_PLACEHOLDER: &str = "<redacted>";
static SNAPSHOT_TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Complete manifest stored as `<backup_name>/metadata.json` in a backup bundle.
///
/// # Example
/// ```
/// use chrono::Utc;
/// use ksmith_backup::{BACKUP_SCHEMA_VERSION, BackupMetadata, BackupScope};
///
/// let meta = BackupMetadata {
///     schema_version: BACKUP_SCHEMA_VERSION,
///     name: "20261213T092300Z-full".to_string(),
///     created_at: Utc::now(),
///     scope: BackupScope::Full,
///     cluster_id: "cluster-123".to_string(),
///     broker_count: 1,
///     nodes: Vec::new(),
///     ksmith_toml_snapshot: String::new(),
///     topics: Vec::new(),
///     scram_users: Vec::new(),
///     consumer_group_offsets: None,
/// };
/// assert_eq!(meta.schema_version, 1);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupMetadata {
    /// Backup bundle format version.
    pub schema_version: u32,
    /// Unique name of this backup bundle directory/prefix.
    pub name: String,
    /// UTC timestamp when the backup was created.
    pub created_at: DateTime<Utc>,
    /// Whether this bundle captures the full cluster or a single topic.
    pub scope: BackupScope,
    /// KRaft cluster identifier from `ksmith.toml`.
    pub cluster_id: String,
    /// Number of broker/combined nodes serving client traffic at backup time.
    pub broker_count: usize,
    /// Cluster node definitions captured at backup time.
    pub nodes: Vec<NodeConfig>,
    /// Sanitized TOML snapshot of `ksmith.toml` with S3 secrets redacted.
    pub ksmith_toml_snapshot: String,
    /// Per-topic configuration, ACL, and partition log file metadata.
    pub topics: Vec<TopicBackupMeta>,
    /// SCRAM usernames provisioned on the cluster (usernames only, never secrets).
    pub scram_users: Vec<String>,
    /// Optional committed consumer-group offsets captured when `--include-offsets` is set.
    pub consumer_group_offsets: Option<Vec<GroupOffsetMeta>>,
}

/// Topic-level configuration, ACLs, and partition files recorded in a backup bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicBackupMeta {
    /// Kafka topic name.
    pub name: String,
    /// Number of partitions configured for the topic.
    pub partitions: i32,
    /// Replication factor observed on topic partitions.
    pub replication_factor: i32,
    /// Effective Kafka topic configuration entries.
    pub configs: BTreeMap<String, String>,
    /// Kafka ACL entries associated with this topic, if any.
    pub acls: Vec<AclMeta>,
    /// Relative paths and sizes of JSONL message files written per partition.
    pub partition_files: Vec<PartitionFileMeta>,
}

/// Metadata describing a single per-partition JSONL record file inside a backup bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionFileMeta {
    /// Zero-based Kafka partition index.
    pub partition: i32,
    /// Bundle-relative path to the partition JSONL file (for example `topics/orders/partition-0.jsonl`).
    pub path: String,
    /// Number of records stored in the partition JSONL file.
    pub message_count: u64,
    /// Exact byte size of the partition JSONL file.
    pub bytes: u64,
}

/// Kafka ACL entry captured in backup metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclMeta {
    /// Principal string (for example `User:alice`).
    pub principal: String,
    /// ACL resource type (for example `Topic`).
    pub resource_type: String,
    /// Target resource name or pattern.
    pub resource_name: String,
    /// Permitted or denied operation (for example `Read`, `Write`).
    pub operation: String,
    /// Permission type (`Allow` or `Deny`).
    pub permission: String,
}

/// Committed consumer-group offset entry for a single topic partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupOffsetMeta {
    /// Consumer group identifier.
    pub group_id: String,
    /// Kafka topic name.
    pub topic: String,
    /// Zero-based partition index.
    pub partition: i32,
    /// Committed next offset to consume.
    pub offset: i64,
}

/// Clones `cluster`, redacts `backup.s3_access_key` and `backup.s3_secret_key` if present,
/// and serializes the sanitized configuration as pretty-formatted TOML.
///
/// Ensures S3 credentials never appear in `metadata.json`.
///
/// - `cluster`: cluster configuration to snapshot.
///
/// # Example
/// ```
/// use ksmith_backup::sanitize_config_snapshot;
/// use ksmith_config::{BackupBackend, ClusterConfig};
///
/// let mut cluster = ClusterConfig::default_single_node("demo");
/// cluster.backup.backend = BackupBackend::S3;
/// cluster.backup.s3_bucket = Some("backups".to_string());
/// cluster.backup.s3_endpoint = Some("http://localhost:9000".to_string());
/// cluster.backup.s3_secret_key = Some("super-secret".to_string());
///
/// let snapshot = sanitize_config_snapshot(&cluster).unwrap();
/// assert!(!snapshot.contains("super-secret"));
/// ```
pub fn sanitize_config_snapshot(cluster: &ClusterConfig) -> Result<String, BackupError> {
    let mut sanitized = cluster.clone();
    if sanitized.backup.s3_access_key.is_some() {
        sanitized.backup.s3_access_key = Some(REDACTED_SECRET_PLACEHOLDER.to_string());
    }
    if sanitized.backup.s3_secret_key.is_some() {
        sanitized.backup.s3_secret_key = Some(REDACTED_SECRET_PLACEHOLDER.to_string());
    }

    let seq = SNAPSHOT_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = std::env::temp_dir().join(format!(
        "ksmith-snapshot-{}-{seq}.toml",
        std::process::id()
    ));

    let save_result = sanitized.save(&tmp_path);
    if let Err(err) = save_result {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(BackupError::Config(err));
    }

    let read_result = std::fs::read_to_string(&tmp_path);
    let _ = std::fs::remove_file(&tmp_path);
    read_result.map_err(|source| BackupError::Io {
        path: tmp_path,
        source,
    })
}
