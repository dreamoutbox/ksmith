/// Identity and network address of an active Docker Swarm node.
///
/// # Example
/// ```
/// use ksmith_swarm::SwarmNodeInfo;
///
/// let node = SwarmNodeInfo {
///     id: "node-1".to_string(),
///     hostname: "swarm-manager".to_string(),
///     addr: "10.0.0.1".to_string(),
/// };
/// assert!(node.matches_host("swarm-manager"));
/// assert!(node.matches_host("10.0.0.1"));
/// assert!(!node.matches_host("10.0.0.2"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwarmNodeInfo {
    /// Docker Swarm node ID.
    pub id: String,
    /// Docker Swarm node hostname (`.Description.Hostname`).
    pub hostname: String,
    /// Docker Swarm node advertise/status IP address (`.Status.Addr`).
    pub addr: String,
}

impl SwarmNodeInfo {
    /// Returns `true` when `host` matches this node's Swarm hostname or IP address.
    ///
    /// - `host`: configured cluster node host (hostname or IP address).
    pub fn matches_host(&self, host: &str) -> bool {
        let trimmed = host.trim();
        !trimmed.is_empty() && (self.hostname == trimmed || self.addr == trimmed)
    }
}
