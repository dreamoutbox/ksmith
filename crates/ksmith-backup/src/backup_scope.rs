use std::fmt;

use serde::{Deserialize, Serialize};

/// Scope of a Kafka backup bundle.
///
/// # Example
/// ```
/// use ksmith_backup::BackupScope;
///
/// let full = BackupScope::Full;
/// let single = BackupScope::Topic("orders".to_string());
/// assert_eq!(full.to_string(), "full");
/// assert_eq!(single.to_string(), "topic:orders");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupScope {
    /// Back up all user topics, cluster config snapshot, and SCRAM user list.
    Full,
    /// Back up a single named topic along with cluster config snapshot and SCRAM user list.
    Topic(String),
}

impl fmt::Display for BackupScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full => f.write_str("full"),
            Self::Topic(topic) => write!(f, "topic:{topic}"),
        }
    }
}
