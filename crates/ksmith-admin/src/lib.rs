//! Kafka topic and partition administrative operations via `rdkafka`.

mod admin_error;
mod kafka_admin;
mod partition_info;
mod topic_description;
mod topic_spec;

pub use admin_error::AdminError;
pub use kafka_admin::KafkaAdmin;
pub use partition_info::{PartitionInfo, format_partitions_table};
pub use topic_description::TopicDescription;
pub use topic_spec::{TopicSpec, resolve_topic_defaults, validate_topic_spec};
