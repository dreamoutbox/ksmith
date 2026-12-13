//! Shared environment configuration helpers for `ksmith` dev examples.

mod kafka_env_config;

pub use kafka_env_config::{
    DEFAULT_BOOTSTRAP_SERVERS, DEFAULT_KAFKA_TOPIC, KafkaEnvConfig, env_or_default,
    parse_env_or_default,
};
