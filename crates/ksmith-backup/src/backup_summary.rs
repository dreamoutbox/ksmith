use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{BackupMetadata, BackupScope};

/// Compact overview of a backup bundle returned by `create` and `list`.
///
/// # Example
/// ```
/// use chrono::Utc;
/// use ksmith_backup::{BackupScope, BackupSummary};
///
/// let summary = BackupSummary {
///     name: "20261213T092300Z-full".to_string(),
///     created_at: Utc::now(),
///     scope: BackupScope::Full,
///     topic_count: 2,
///     total_messages: 100,
///     total_bytes: 4096,
/// };
/// assert_eq!(summary.topic_count, 2);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupSummary {
    /// Backup bundle name.
    pub name: String,
    /// UTC timestamp when the backup was created.
    pub created_at: DateTime<Utc>,
    /// Backup scope (`Full` or `Topic`).
    pub scope: BackupScope,
    /// Number of topics included in the bundle.
    pub topic_count: usize,
    /// Total number of messages across all backed-up partitions.
    pub total_messages: u64,
    /// Total byte size of `metadata.json` and all partition JSONL files in the bundle.
    pub total_bytes: u64,
}

/// Full metadata and computed totals for a single backup bundle returned by `get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupDetails {
    /// Parsed `metadata.json` manifest for the bundle.
    pub metadata: BackupMetadata,
    /// Total number of messages across all backed-up partitions.
    pub total_messages: u64,
    /// Total byte size of `metadata.json` and all partition JSONL files in the bundle.
    pub total_bytes: u64,
}
