use std::collections::BTreeMap;
use std::time::Duration;

/// Behavioral options controlling stream limits, timeouts, committing, and client properties.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use kafka_tail::TailOptions;
///
/// let options = TailOptions::default()
///     .with_max_messages(10)
///     .with_timeout(Duration::from_secs(5))
///     .with_auto_commit(false)
///     .with_property("security.protocol", "PLAINTEXT");
///
/// assert_eq!(options.max_messages, Some(10));
/// assert_eq!(options.timeout, Some(Duration::from_secs(5)));
/// assert!(!options.auto_commit);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TailOptions {
    /// Maximum number of messages to yield before ending the stream (`None` for unbounded).
    pub max_messages: Option<usize>,
    /// Idle receive timeout before yielding [`crate::TailError::Timeout`].
    pub timeout: Option<Duration>,
    /// Whether [`crate::StartOffset::Committed`] enables `enable.auto.commit`.
    pub auto_commit: bool,
    /// Additional raw `librdkafka` client properties (such as SASL or TLS configuration).
    pub extra_config: BTreeMap<String, String>,
}

impl Default for TailOptions {
    fn default() -> Self {
        Self {
            max_messages: None,
            timeout: None,
            auto_commit: true,
            extra_config: BTreeMap::new(),
        }
    }
}

impl TailOptions {
    /// Creates default tail options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Limits the stream to at most `max_messages` records.
    pub fn with_max_messages(mut self, max_messages: usize) -> Self {
        self.max_messages = Some(max_messages);
        self
    }

    /// Sets the idle wait timeout applied when awaiting the next record.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Controls `enable.auto.commit` when running in [`crate::StartOffset::Committed`] mode.
    pub fn with_auto_commit(mut self, auto_commit: bool) -> Self {
        self.auto_commit = auto_commit;
        self
    }

    /// Inserts or overrides a raw `librdkafka` client configuration property.
    pub fn with_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_config.insert(key.into(), value.into());
        self
    }

    /// Inserts or overrides multiple raw `librdkafka` client configuration properties.
    pub fn with_properties<I, K, V>(mut self, properties: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        for (key, value) in properties {
            self.extra_config.insert(key.into(), value.into());
        }
        self
    }
}
