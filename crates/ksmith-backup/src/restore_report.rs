use serde::{Deserialize, Serialize};

/// Summary returned after restoring topics, messages, and optional offsets from a backup bundle.
///
/// # Example
/// ```
/// use ksmith_backup::RestoreReport;
///
/// let report = RestoreReport {
///     backup_name: "20261213T092300Z-full".to_string(),
///     topics_created: vec!["orders".to_string()],
///     topics_skipped: Vec::new(),
///     messages_replayed: 42,
///     offsets_restored: 0,
/// };
/// assert_eq!(report.messages_replayed, 42);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreReport {
    /// Backup bundle name that was restored.
    pub backup_name: String,
    /// Topics recreated and replayed during this restore run.
    pub topics_created: Vec<String>,
    /// Topics already present on the cluster that were skipped (`--skip-existing`).
    pub topics_skipped: Vec<String>,
    /// Total number of Kafka records replayed across restored partitions.
    pub messages_replayed: u64,
    /// Number of consumer-group partition offsets committed (0 unless opted in).
    pub offsets_restored: usize,
}
