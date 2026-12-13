use serde::{Deserialize, Serialize};

use crate::NodeRole;

/// Default port used for Kafka client broker connections.
pub const DEFAULT_BROKER_PORT: u16 = 9092;

/// Default port used for KRaft controller quorum communication.
pub const DEFAULT_CONTROLLER_PORT: u16 = 9093;

fn default_broker_port() -> u16 {
    DEFAULT_BROKER_PORT
}

fn default_controller_port() -> u16 {
    DEFAULT_CONTROLLER_PORT
}

/// Configuration for a single Kafka node in the cluster.
///
/// # Example
/// ```
/// use ksmith_config::{NodeConfig, NodeRole};
///
/// let node = NodeConfig::new(1, "10.0.0.1", NodeRole::Combined);
/// assert_eq!(node.broker_port, 9092);
/// assert_eq!(node.controller_port, 9093);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeConfig {
    /// Unique KRaft `node.id` for this node within the cluster.
    pub id: u32,
    /// Hostname or IP address reachable by peers and clients.
    pub host: String,
    /// Cluster role assigned to this node.
    pub role: NodeRole,
    /// TCP port exposed for client broker traffic.
    #[serde(default = "default_broker_port")]
    pub broker_port: u16,
    /// TCP port exposed for KRaft controller quorum traffic.
    #[serde(default = "default_controller_port")]
    pub controller_port: u16,
    /// Optional external hostname or IP advertised to clients outside the cluster network.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_host: Option<String>,
    /// Optional external TCP port exposed for client traffic when `external_host` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_port: Option<u16>,
}

impl NodeConfig {
    /// Creates a `NodeConfig` with default broker and controller ports.
    ///
    /// - `id`: unique KRaft node identifier.
    /// - `host`: hostname or IP address for the node.
    /// - `role`: cluster role assigned to the node.
    ///
    /// # Example
    /// ```
    /// use ksmith_config::{NodeConfig, NodeRole};
    ///
    /// let node = NodeConfig::new(2, "kafka-2.internal", NodeRole::Broker);
    /// assert_eq!(node.id, 2);
    /// assert_eq!(node.host, "kafka-2.internal");
    /// ```
    pub fn new(id: u32, host: impl Into<String>, role: NodeRole) -> Self {
        Self {
            id,
            host: host.into(),
            role,
            broker_port: DEFAULT_BROKER_PORT,
            controller_port: DEFAULT_CONTROLLER_PORT,
            external_host: None,
            external_port: None,
        }
    }

    /// Returns the client-facing `host:port` endpoint for this node.
    ///
    /// Uses `external_host:external_port` when configured, falling back to `host:broker_port`.
    ///
    /// # Example
    /// ```
    /// use ksmith_config::{NodeConfig, NodeRole};
    ///
    /// let mut node = NodeConfig::new(1, "10.0.0.1", NodeRole::Combined);
    /// assert_eq!(node.client_endpoint(), "10.0.0.1:9092");
    /// node.external_host = Some("localhost".to_string());
    /// node.external_port = Some(19092);
    /// assert_eq!(node.client_endpoint(), "localhost:19092");
    /// ```
    pub fn client_endpoint(&self) -> String {
        if let (Some(ext_host), Some(ext_port)) = (&self.external_host, self.external_port) {
            return format!("{ext_host}:{ext_port}");
        }
        format!("{}:{}", self.host, self.broker_port)
    }
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self::new(1, "localhost", NodeRole::Combined)
    }
}
