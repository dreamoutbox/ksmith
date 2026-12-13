use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::ConfigError;

/// Role assigned to a Kafka node in a KRaft cluster.
///
/// # Example
/// ```
/// use std::str::FromStr;
/// use ksmith_config::NodeRole;
///
/// let role = NodeRole::from_str("combined").unwrap();
/// assert_eq!(role, NodeRole::Combined);
/// assert_eq!(role.to_string(), "combined");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    /// Node acts as both KRaft controller and Kafka broker (required for single-node clusters).
    Combined,
    /// Node acts exclusively as a KRaft quorum controller.
    Controller,
    /// Node acts exclusively as a Kafka broker.
    Broker,
}

impl NodeRole {
    /// Returns `true` when this node participates in the KRaft controller quorum.
    ///
    /// # Example
    /// ```
    /// use ksmith_config::NodeRole;
    ///
    /// assert!(NodeRole::Combined.is_controller());
    /// assert!(NodeRole::Controller.is_controller());
    /// assert!(!NodeRole::Broker.is_controller());
    /// ```
    pub fn is_controller(self) -> bool {
        matches!(self, Self::Combined | Self::Controller)
    }

    /// Returns `true` when this node serves Kafka client broker traffic.
    ///
    /// # Example
    /// ```
    /// use ksmith_config::NodeRole;
    ///
    /// assert!(NodeRole::Combined.is_broker());
    /// assert!(NodeRole::Broker.is_broker());
    /// assert!(!NodeRole::Controller.is_broker());
    /// ```
    pub fn is_broker(self) -> bool {
        matches!(self, Self::Combined | Self::Broker)
    }
}

impl fmt::Display for NodeRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Combined => "combined",
            Self::Controller => "controller",
            Self::Broker => "broker",
        };
        f.write_str(label)
    }
}

impl FromStr for NodeRole {
    type Err = ConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "combined" => Ok(Self::Combined),
            "controller" => Ok(Self::Controller),
            "broker" => Ok(Self::Broker),
            other => Err(ConfigError::Validation(format!(
                "unknown node role '{other}'; expected one of: combined, controller, broker"
            ))),
        }
    }
}
