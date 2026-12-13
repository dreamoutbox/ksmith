use std::fs;
use std::path::Path;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    AuthConfig, BackupConfig, ConfigError, NodeConfig, NodeRole, TopicDefaults,
    validate_cluster_config,
};

/// Default Apache Kafka container image used for cluster deployments.
pub const DEFAULT_KAFKA_IMAGE: &str = "apache/kafka:4.4.0";

/// Default JVM heap flags applied to Kafka controller and broker containers.
pub const DEFAULT_KAFKA_HEAP_OPTS: &str = "-Xmx256m -Xms256m";

fn default_kafka_heap_opts() -> String {
    DEFAULT_KAFKA_HEAP_OPTS.to_string()
}

const MULTI_NODE_CONTROLLER_QUORUM_SIZE: usize = 3;
const MULTI_NODE_DEFAULT_PARTITIONS: i32 = 3;
const MULTI_NODE_DEFAULT_RF: i32 = 3;

/// Generates a 22-character base64url (no padding) KRaft cluster ID from a random UUID v4.
///
/// # Example
/// ```
/// use ksmith_config::generate_cluster_id;
///
/// let id = generate_cluster_id();
/// assert_eq!(id.len(), 22);
/// ```
pub fn generate_cluster_id() -> String {
    let uuid = Uuid::new_v4();
    URL_SAFE_NO_PAD.encode(uuid.as_bytes())
}

/// Top-level `ksmith.toml` configuration for a KRaft-mode Kafka cluster.
///
/// # Example
/// ```
/// use ksmith_config::ClusterConfig;
///
/// let config = ClusterConfig::default_single_node("local-dev");
/// assert_eq!(config.cluster_name, "local-dev");
/// assert_eq!(config.nodes.len(), 1);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConfig {
    /// Human-readable name for the Kafka cluster and Docker stack.
    pub cluster_name: String,
    /// KRaft cluster ID (22-character base64url UUID) generated at initialization.
    pub cluster_id: String,
    /// Container image tag used for Kafka controller and broker services.
    pub kafka_image: String,
    /// JVM heap options passed as `KAFKA_HEAP_OPTS` to Kafka containers.
    #[serde(default = "default_kafka_heap_opts")]
    pub kafka_heap_opts: String,
    /// Ordered list of nodes participating in the cluster.
    pub nodes: Vec<NodeConfig>,
    /// Default partition and replication factor settings for new topics.
    #[serde(default)]
    pub defaults: TopicDefaults,
    /// Client SASL_SSL authentication and certificate settings.
    #[serde(default)]
    pub auth: AuthConfig,
    /// Backup storage backend and optional schedule settings.
    #[serde(default)]
    pub backup: BackupConfig,
}

impl ClusterConfig {
    /// Builds a validated default single-node configuration using `NodeRole::Combined`.
    ///
    /// - `cluster_name`: name assigned to the cluster.
    ///
    /// # Example
    /// ```
    /// use ksmith_config::{ClusterConfig, NodeRole};
    ///
    /// let config = ClusterConfig::default_single_node("ksmith-cluster");
    /// assert_eq!(config.nodes[0].role, NodeRole::Combined);
    /// assert_eq!(config.bootstrap_servers(), "localhost:9092");
    /// ```
    pub fn default_single_node(cluster_name: impl Into<String>) -> Self {
        Self {
            cluster_name: cluster_name.into(),
            cluster_id: generate_cluster_id(),
            kafka_image: DEFAULT_KAFKA_IMAGE.to_string(),
            kafka_heap_opts: default_kafka_heap_opts(),
            nodes: vec![NodeConfig::default()],
            defaults: TopicDefaults::default(),
            auth: AuthConfig::default(),
            backup: BackupConfig::default(),
        }
    }

    /// Builds a validated multi-node configuration from the supplied host list.
    ///
    /// When three or more hosts are provided, the first three nodes take `NodeRole::Combined`
    /// to form a minimal odd KRaft controller quorum and any remaining nodes take
    /// `NodeRole::Broker`. Invalid topologies (for example 0 or 2 hosts) return
    /// `ConfigError::Validation`.
    ///
    /// - `cluster_name`: name assigned to the cluster.
    /// - `hosts`: ordered slice of hostnames or IP addresses for the cluster nodes.
    ///
    /// # Example
    /// ```
    /// use ksmith_config::ClusterConfig;
    ///
    /// let hosts = vec!["vps-1".into(), "vps-2".into(), "vps-3".into()];
    /// let config = ClusterConfig::default_multi_node("prod", &hosts).unwrap();
    /// assert_eq!(config.controller_nodes().len(), 3);
    /// assert_eq!(config.broker_nodes().len(), 3);
    /// ```
    pub fn default_multi_node(
        cluster_name: impl Into<String>,
        hosts: &[String],
    ) -> Result<Self, ConfigError> {
        let nodes = hosts
            .iter()
            .enumerate()
            .map(|(index, host)| {
                let role = if index < MULTI_NODE_CONTROLLER_QUORUM_SIZE {
                    NodeRole::Combined
                } else {
                    NodeRole::Broker
                };
                // KRaft node IDs conventionally start at 1.
                NodeConfig::new((index as u32) + 1, host.as_str(), role)
            })
            .collect::<Vec<_>>();

        let defaults = if nodes.len() >= MULTI_NODE_CONTROLLER_QUORUM_SIZE {
            TopicDefaults {
                partitions: MULTI_NODE_DEFAULT_PARTITIONS,
                replication_factor: MULTI_NODE_DEFAULT_RF,
            }
        } else {
            TopicDefaults::default()
        };

        let config = Self {
            cluster_name: cluster_name.into(),
            cluster_id: generate_cluster_id(),
            kafka_image: DEFAULT_KAFKA_IMAGE.to_string(),
            kafka_heap_opts: default_kafka_heap_opts(),
            nodes,
            defaults,
            auth: AuthConfig::default(),
            backup: BackupConfig::default(),
        };

        validate_cluster_config(&config)?;
        Ok(config)
    }

    /// Loads, parses, and validates a `ClusterConfig` from a TOML file on disk.
    ///
    /// - `path`: filesystem path to the `ksmith.toml` file.
    ///
    /// # Example
    /// ```no_run
    /// use std::path::Path;
    /// use ksmith_config::ClusterConfig;
    ///
    /// let config = ClusterConfig::load(Path::new("./ksmith.toml")).unwrap();
    /// println!("Loaded {}", config.cluster_name);
    /// ```
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let raw = fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;

        let config: Self = toml::from_str(&raw)?;
        validate_cluster_config(&config)?;
        Ok(config)
    }

    /// Validates and writes this configuration as pretty-formatted TOML to `path`.
    ///
    /// - `path`: destination file path.
    ///
    /// # Example
    /// ```no_run
    /// use std::path::Path;
    /// use ksmith_config::ClusterConfig;
    ///
    /// let config = ClusterConfig::default_single_node("demo");
    /// config.save(Path::new("./ksmith.toml")).unwrap();
    /// ```
    pub fn save(&self, path: &Path) -> Result<(), ConfigError> {
        validate_cluster_config(self)?;
        let encoded = toml::to_string_pretty(self)?;

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|source| ConfigError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }

        fs::write(path, encoded).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;

        Ok(())
    }

    /// Saves the configuration only if `path` does not exist or `force` is `true`.
    ///
    /// - `path`: destination file path.
    /// - `force`: when `true`, overwrites an existing file; when `false`, returns
    ///   `ConfigError::AlreadyExists` if `path` already exists.
    ///
    /// # Example
    /// ```no_run
    /// use std::path::Path;
    /// use ksmith_config::ClusterConfig;
    ///
    /// let config = ClusterConfig::default_single_node("demo");
    /// config.save_if_absent(Path::new("./ksmith.toml"), false).unwrap();
    /// ```
    pub fn save_if_absent(&self, path: &Path, force: bool) -> Result<(), ConfigError> {
        if !force && path.exists() {
            return Err(ConfigError::AlreadyExists {
                path: path.to_path_buf(),
            });
        }
        self.save(path)
    }

    /// Returns comma-separated client `host:port` addresses for all broker and combined nodes.
    ///
    /// Uses `external_host:external_port` on nodes where an external listener is configured,
    /// otherwise `host:broker_port`.
    ///
    /// # Example
    /// ```
    /// use ksmith_config::ClusterConfig;
    ///
    /// let config = ClusterConfig::default_single_node("demo");
    /// assert_eq!(config.bootstrap_servers(), "localhost:9092");
    /// ```
    pub fn bootstrap_servers(&self) -> String {
        self.broker_nodes()
            .into_iter()
            .map(NodeConfig::client_endpoint)
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Returns references to all nodes that act as KRaft controllers (`Controller` or `Combined`).
    ///
    /// # Example
    /// ```
    /// use ksmith_config::ClusterConfig;
    ///
    /// let config = ClusterConfig::default_single_node("demo");
    /// assert_eq!(config.controller_nodes().len(), 1);
    /// ```
    pub fn controller_nodes(&self) -> Vec<&NodeConfig> {
        self.nodes
            .iter()
            .filter(|node| node.role.is_controller())
            .collect()
    }

    /// Returns references to all nodes that serve Kafka broker traffic (`Broker` or `Combined`).
    ///
    /// # Example
    /// ```
    /// use ksmith_config::ClusterConfig;
    ///
    /// let config = ClusterConfig::default_single_node("demo");
    /// assert_eq!(config.broker_nodes().len(), 1);
    /// ```
    pub fn broker_nodes(&self) -> Vec<&NodeConfig> {
        self.nodes
            .iter()
            .filter(|node| node.role.is_broker())
            .collect()
    }
}
