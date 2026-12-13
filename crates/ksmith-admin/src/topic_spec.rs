use std::collections::BTreeMap;

use ksmith_config::ClusterConfig;
use serde::{Deserialize, Serialize};

use crate::AdminError;

const MIN_PARTITIONS: i32 = 1;
const MIN_REPLICATION_FACTOR: i32 = 1;
const SINGLE_BROKER_FALLBACK_PARTITIONS: i32 = 1;
const SINGLE_BROKER_FALLBACK_RF: i32 = 1;

/// Specification for creating a Kafka topic via `KafkaAdmin`.
///
/// # Example
/// ```
/// use std::collections::BTreeMap;
/// use ksmith_admin::TopicSpec;
///
/// let spec = TopicSpec {
///     name: "events".to_string(),
///     partitions: 3,
///     replication_factor: 1,
///     configs: BTreeMap::new(),
/// };
/// assert_eq!(spec.partitions, 3);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicSpec {
    /// Name of the Kafka topic to create.
    pub name: String,
    /// Number of partitions for the topic (must be >= 1).
    pub partitions: i32,
    /// Replication factor for each partition (must be >= 1).
    pub replication_factor: i32,
    /// Additional topic-level Kafka configuration entries (for example `retention.ms`).
    #[serde(default)]
    pub configs: BTreeMap<String, String>,
}

/// Resolves topic partition count and replication factor from `config` defaults and CLI overrides.
///
/// Uses `config.defaults.partitions` and `config.defaults.replication_factor`, falling back to
/// `(1, 1)` on a single-broker cluster when configured defaults exceed the available broker count.
/// Explicit `Some(...)` overrides always take precedence over defaults.
///
/// - `config`: cluster configuration providing topology and topic defaults.
/// - `partitions`: optional explicit partition count override.
/// - `replication_factor`: optional explicit replication factor override.
///
/// # Example
/// ```
/// use ksmith_admin::resolve_topic_defaults;
/// use ksmith_config::ClusterConfig;
///
/// let config = ClusterConfig::default_single_node("demo");
/// assert_eq!(resolve_topic_defaults(&config, None, None), (1, 1));
/// assert_eq!(resolve_topic_defaults(&config, Some(6), None), (6, 1));
/// ```
pub fn resolve_topic_defaults(
    config: &ClusterConfig,
    partitions: Option<i32>,
    replication_factor: Option<i32>,
) -> (i32, i32) {
    let broker_count = config.broker_nodes().len();
    let single_broker_exceeded =
        broker_count <= 1 && (config.defaults.replication_factor as usize) > broker_count;

    let (default_partitions, default_rf) = if single_broker_exceeded {
        (SINGLE_BROKER_FALLBACK_PARTITIONS, SINGLE_BROKER_FALLBACK_RF)
    } else {
        (config.defaults.partitions, config.defaults.replication_factor)
    };

    (
        partitions.unwrap_or(default_partitions),
        replication_factor.unwrap_or(default_rf),
    )
}

/// Validates a `TopicSpec` before sending a create-topic request to Kafka.
///
/// Ensures `name` is non-empty, `partitions >= 1`, and `replication_factor >= 1`.
///
/// - `spec`: topic specification to validate.
///
/// # Example
/// ```
/// use std::collections::BTreeMap;
/// use ksmith_admin::{TopicSpec, validate_topic_spec};
///
/// let spec = TopicSpec {
///     name: "orders".to_string(),
///     partitions: 3,
///     replication_factor: 1,
///     configs: BTreeMap::new(),
/// };
/// assert!(validate_topic_spec(&spec).is_ok());
/// ```
pub fn validate_topic_spec(spec: &TopicSpec) -> Result<(), AdminError> {
    if spec.name.trim().is_empty() {
        return Err(AdminError::InvalidConfig(
            "topic name must not be empty".to_string(),
        ));
    }

    if spec.partitions < MIN_PARTITIONS {
        return Err(AdminError::InvalidConfig(format!(
            "partitions must be >= {MIN_PARTITIONS}, got {}",
            spec.partitions
        )));
    }

    if spec.replication_factor < MIN_REPLICATION_FACTOR {
        return Err(AdminError::InvalidConfig(format!(
            "replication_factor must be >= {MIN_REPLICATION_FACTOR}, got {}",
            spec.replication_factor
        )));
    }

    Ok(())
}
