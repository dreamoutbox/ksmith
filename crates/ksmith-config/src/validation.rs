use std::collections::HashSet;

use crate::{BackupBackend, BackupConfig, ClusterConfig, ConfigError, NodeConfig, NodeRole, TopicDefaults};

const MIN_MULTI_NODE_CONTROLLERS: usize = 3;

fn require_non_empty(value: &str, field_name: &str) -> Result<(), ConfigError> {
    if value.trim().is_empty() {
        return Err(ConfigError::Validation(format!(
            "{field_name} must not be empty"
        )));
    }
    Ok(())
}

fn require_non_empty_option(value: Option<&str>, field_name: &str) -> Result<(), ConfigError> {
    match value {
        Some(text) if !text.trim().is_empty() => Ok(()),
        _ => Err(ConfigError::Validation(format!(
            "{field_name} must be set and non-empty"
        ))),
    }
}

fn validate_nodes(nodes: &[NodeConfig]) -> Result<(), ConfigError> {
    if nodes.is_empty() {
        return Err(ConfigError::Validation(
            "nodes must contain at least one node".to_string(),
        ));
    }

    let mut seen_ids = HashSet::with_capacity(nodes.len());
    let mut seen_hosts = HashSet::with_capacity(nodes.len());
    let mut seen_external_endpoints = HashSet::new();

    for node in nodes {
        if !seen_ids.insert(node.id) {
            return Err(ConfigError::Validation(format!(
                "duplicate node id {}",
                node.id
            )));
        }

        let host = node.host.trim();
        if host.is_empty() {
            return Err(ConfigError::Validation(format!(
                "node {} host must not be empty",
                node.id
            )));
        }

        if !seen_hosts.insert(host) {
            return Err(ConfigError::Validation(format!(
                "duplicate node host '{host}'"
            )));
        }

        validate_node_external_endpoint(node, &mut seen_external_endpoints)?;
    }

    Ok(())
}

fn validate_node_external_endpoint(
    node: &NodeConfig,
    seen_external_endpoints: &mut HashSet<String>,
) -> Result<(), ConfigError> {
    match (&node.external_host, node.external_port) {
        (None, None) => Ok(()),
        (Some(_), None) | (None, Some(_)) => Err(ConfigError::Validation(format!(
            "node {} must set both external_host and external_port together",
            node.id
        ))),
        (Some(ext_host), Some(ext_port)) => {
            let trimmed = ext_host.trim();
            if trimmed.is_empty() {
                return Err(ConfigError::Validation(format!(
                    "node {} external_host must not be empty",
                    node.id
                )));
            }
            if ext_port == 0 {
                return Err(ConfigError::Validation(format!(
                    "node {} external_port must be > 0",
                    node.id
                )));
            }
            if ext_port == node.broker_port || ext_port == node.controller_port {
                return Err(ConfigError::Validation(format!(
                    "node {} external_port ({ext_port}) must differ from broker_port ({}) and controller_port ({})",
                    node.id, node.broker_port, node.controller_port
                )));
            }
            let endpoint = format!("{trimmed}:{ext_port}");
            if !seen_external_endpoints.insert(endpoint.clone()) {
                return Err(ConfigError::Validation(format!(
                    "duplicate external endpoint '{endpoint}'"
                )));
            }
            Ok(())
        }
    }
}

fn validate_topology(nodes: &[NodeConfig]) -> Result<usize, ConfigError> {
    if nodes.len() == 1 {
        if nodes[0].role != NodeRole::Combined {
            return Err(ConfigError::Validation(
                "single-node cluster must use role 'combined'".to_string(),
            ));
        }
        return Ok(1);
    }

    let controller_count = nodes.iter().filter(|n| n.role.is_controller()).count();
    let broker_count = nodes.iter().filter(|n| n.role.is_broker()).count();

    if controller_count < MIN_MULTI_NODE_CONTROLLERS || controller_count % 2 == 0 {
        return Err(ConfigError::Validation(format!(
            "multi-node cluster requires an odd number of controllers >= {MIN_MULTI_NODE_CONTROLLERS}, got {controller_count}"
        )));
    }

    if broker_count < 1 {
        return Err(ConfigError::Validation(
            "cluster must contain at least one broker or combined node".to_string(),
        ));
    }

    Ok(broker_count)
}

fn validate_topic_defaults(defaults: &TopicDefaults, broker_count: usize) -> Result<(), ConfigError> {
    if defaults.partitions < 1 {
        return Err(ConfigError::Validation(format!(
            "defaults.partitions must be >= 1, got {}",
            defaults.partitions
        )));
    }

    if defaults.replication_factor < 1 {
        return Err(ConfigError::Validation(format!(
            "defaults.replication_factor must be >= 1, got {}",
            defaults.replication_factor
        )));
    }

    if defaults.replication_factor as usize > broker_count {
        return Err(ConfigError::Validation(format!(
            "defaults.replication_factor ({}) cannot exceed broker count ({broker_count})",
            defaults.replication_factor
        )));
    }

    Ok(())
}

fn validate_backup(backup: &BackupConfig) -> Result<(), ConfigError> {
    if backup.backend != BackupBackend::S3 {
        return Ok(());
    }

    require_non_empty_option(backup.s3_bucket.as_deref(), "backup.s3_bucket")?;
    require_non_empty_option(backup.s3_endpoint.as_deref(), "backup.s3_endpoint")?;
    Ok(())
}

/// Validates semantic and KRaft topology invariants for a `ClusterConfig`.
///
/// - `config`: cluster configuration to validate.
///
/// # Example
/// ```
/// use ksmith_config::{validate_cluster_config, ClusterConfig};
///
/// let config = ClusterConfig::default_single_node("demo");
/// assert!(validate_cluster_config(&config).is_ok());
/// ```
pub fn validate_cluster_config(config: &ClusterConfig) -> Result<(), ConfigError> {
    require_non_empty(&config.cluster_name, "cluster_name")?;
    require_non_empty(&config.cluster_id, "cluster_id")?;
    require_non_empty(&config.kafka_image, "kafka_image")?;

    validate_nodes(&config.nodes)?;
    let broker_count = validate_topology(&config.nodes)?;
    validate_topic_defaults(&config.defaults, broker_count)?;
    validate_backup(&config.backup)?;

    Ok(())
}
