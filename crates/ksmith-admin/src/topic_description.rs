use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::PartitionInfo;

/// Full metadata and configuration description of a Kafka topic.
///
/// # Example
/// ```
/// use std::collections::BTreeMap;
/// use ksmith_admin::TopicDescription;
///
/// let desc = TopicDescription {
///     name: "events".to_string(),
///     partitions: Vec::new(),
///     configs: BTreeMap::new(),
/// };
/// assert_eq!(desc.name, "events");
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TopicDescription {
    /// Name of the described topic.
    pub name: String,
    /// Per-partition leader, replica, ISR, and watermark details.
    pub partitions: Vec<PartitionInfo>,
    /// Effective topic configuration entries keyed by parameter name.
    pub configs: BTreeMap<String, String>,
}
