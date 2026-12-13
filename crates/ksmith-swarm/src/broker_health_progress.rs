/// Snapshot of Docker Swarm Kafka service readiness during a health check poll.
///
/// # Example
/// ```
/// use ksmith_swarm::BrokerHealthProgress;
///
/// let progress = BrokerHealthProgress {
///     attempt: 2,
///     max_attempts: 60,
///     ready_brokers: 3,
///     expected_brokers: 3,
///     ready_controllers: 3,
///     total_controllers: 3,
/// };
/// assert!(progress.is_ready());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BrokerHealthProgress {
    /// 1-based polling attempt number.
    pub attempt: usize,
    /// Maximum polling attempts before timing out.
    pub max_attempts: usize,
    /// Number of broker (or combined) services with all desired replicas running.
    pub ready_brokers: usize,
    /// Minimum number of ready brokers required for the health check to succeed.
    pub expected_brokers: usize,
    /// Number of dedicated controller services with all desired replicas running.
    pub ready_controllers: usize,
    /// Total number of dedicated controller services reported by Docker Swarm.
    pub total_controllers: usize,
}

impl BrokerHealthProgress {
    /// Returns `true` when at least `expected_brokers` broker services are ready.
    pub fn is_ready(&self) -> bool {
        self.ready_brokers >= self.expected_brokers
    }
}
