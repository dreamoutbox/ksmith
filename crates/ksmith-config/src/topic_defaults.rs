use serde::{Deserialize, Serialize};

/// Default partition count applied when creating new topics without explicit flags.
pub const DEFAULT_PARTITIONS: i32 = 1;

/// Default replication factor applied when creating new topics without explicit flags.
pub const DEFAULT_REPLICATION_FACTOR: i32 = 1;

fn default_partitions() -> i32 {
    DEFAULT_PARTITIONS
}

fn default_replication_factor() -> i32 {
    DEFAULT_REPLICATION_FACTOR
}

/// Cluster-wide default settings applied when creating topics.
///
/// # Example
/// ```
/// use ksmith_config::TopicDefaults;
///
/// let defaults = TopicDefaults {
///     partitions: 3,
///     replication_factor: 3,
/// };
/// assert_eq!(defaults.partitions, 3);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicDefaults {
    /// Default number of partitions for newly created topics (must be >= 1).
    #[serde(default = "default_partitions")]
    pub partitions: i32,
    /// Default replication factor for newly created topics (must be >= 1 and <= broker count).
    #[serde(default = "default_replication_factor")]
    pub replication_factor: i32,
}

impl Default for TopicDefaults {
    fn default() -> Self {
        Self {
            partitions: DEFAULT_PARTITIONS,
            replication_factor: DEFAULT_REPLICATION_FACTOR,
        }
    }
}
