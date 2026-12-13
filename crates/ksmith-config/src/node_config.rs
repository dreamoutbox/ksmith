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
        }
    }
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self::new(1, "localhost", NodeRole::Combined)
    }
}
