use std::env;

use anyhow::{Context, Result, bail};

/// Default Kafka bootstrap servers used when `BOOTSTRAP_SERVERS` is unset.
pub const DEFAULT_BOOTSTRAP_SERVERS: &str = "localhost:9092";

/// Default Kafka topic used when `KAFKA_TOPIC` is unset.
pub const DEFAULT_KAFKA_TOPIC: &str = "dev-events";

/// Shared environment configuration for the dev producer and consumer examples.
///
/// # Example
/// ```
/// use ksmith_dev_examples::KafkaEnvConfig;
///
/// let config = KafkaEnvConfig::from_lookup(|_| None).unwrap();
/// assert_eq!(config.bootstrap_servers, "localhost:9092");
/// assert_eq!(config.topic, "dev-events");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaEnvConfig {
    /// Comma-separated Kafka broker addresses (`BOOTSTRAP_SERVERS`).
    pub bootstrap_servers: String,
    /// Target Kafka topic (`KAFKA_TOPIC`).
    pub topic: String,
    /// Optional PEM CA certificate path (`KAFKA_CA_CERT`).
    pub ca_cert: Option<String>,
    /// Optional SCRAM-SHA-512 username (`KAFKA_SASL_USERNAME`).
    pub sasl_username: Option<String>,
    /// Optional SCRAM-SHA-512 password (`KAFKA_SASL_PASSWORD`).
    pub sasl_password: Option<String>,
}

impl KafkaEnvConfig {
    /// Loads Kafka connection and optional SASL_SSL settings from process environment variables.
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|name| env::var(name).ok())
    }

    /// Loads Kafka connection settings using a caller-provided variable lookup function.
    ///
    /// - `lookup`: function returning `Some(value)` when a variable name is defined.
    ///
    /// # Example
    /// ```
    /// use ksmith_dev_examples::KafkaEnvConfig;
    ///
    /// let config = KafkaEnvConfig::from_lookup(|key| match key {
    ///     "KAFKA_TOPIC" => Some("orders".to_string()),
    ///     _ => None,
    /// }).unwrap();
    /// assert_eq!(config.topic, "orders");
    /// ```
    pub fn from_lookup<F>(lookup: F) -> Result<Self>
    where
        F: Fn(&str) -> Option<String>,
    {
        let bootstrap_servers = non_empty(lookup("BOOTSTRAP_SERVERS"))
            .unwrap_or_else(|| DEFAULT_BOOTSTRAP_SERVERS.to_string());
        let topic =
            non_empty(lookup("KAFKA_TOPIC")).unwrap_or_else(|| DEFAULT_KAFKA_TOPIC.to_string());
        let ca_cert = non_empty(lookup("KAFKA_CA_CERT"));
        let sasl_username = non_empty(lookup("KAFKA_SASL_USERNAME"));
        let sasl_password = non_empty(lookup("KAFKA_SASL_PASSWORD"));

        if sasl_username.is_some() ^ sasl_password.is_some() {
            bail!(
                "both KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD must be set when configuring SASL_SSL"
            );
        }

        Ok(Self {
            bootstrap_servers,
            topic,
            ca_cert,
            sasl_username,
            sasl_password,
        })
    }

    /// Builds `librdkafka` properties (`bootstrap.servers` plus optional SSL/SASL_SSL settings).
    ///
    /// # Example
    /// ```
    /// use ksmith_dev_examples::KafkaEnvConfig;
    ///
    /// let config = KafkaEnvConfig::from_lookup(|_| None).unwrap();
    /// let props = config.rdkafka_properties();
    /// assert_eq!(props, vec![("bootstrap.servers", "localhost:9092".to_string())]);
    /// ```
    pub fn rdkafka_properties(&self) -> Vec<(&'static str, String)> {
        let mut props = vec![("bootstrap.servers", self.bootstrap_servers.clone())];
        props.extend(self.security_properties());
        props
    }

    /// Builds only the optional TLS/SASL `librdkafka` properties configured on this struct.
    ///
    /// Returns an empty list when neither SASL credentials nor a CA certificate are configured.
    ///
    /// # Example
    /// ```
    /// use ksmith_dev_examples::KafkaEnvConfig;
    ///
    /// let config = KafkaEnvConfig::from_lookup(|_| None).unwrap();
    /// assert!(config.security_properties().is_empty());
    /// ```
    pub fn security_properties(&self) -> Vec<(&'static str, String)> {
        let mut props = Vec::new();
        let has_sasl = match (&self.sasl_username, &self.sasl_password) {
            (Some(username), Some(password)) => {
                props.push(("security.protocol", "SASL_SSL".to_string()));
                props.push(("sasl.mechanisms", "SCRAM-SHA-512".to_string()));
                props.push(("sasl.username", username.clone()));
                props.push(("sasl.password", password.clone()));
                true
            }
            _ => false,
        };

        if let Some(ca_cert) = &self.ca_cert {
            if !has_sasl {
                props.push(("security.protocol", "SSL".to_string()));
            }
            props.push(("ssl.ca.location", ca_cert.clone()));
        }

        props
    }
}

/// Reads an optional non-empty environment variable, falling back to `default` when unset.
///
/// - `name`: environment variable name to inspect.
/// - `default`: fallback value returned when the variable is unset or empty.
///
/// # Example
/// ```
/// use ksmith_dev_examples::env_or_default;
///
/// let value = env_or_default("KSMITH_UNLIKELY_TEST_VAR", "fallback");
/// assert_eq!(value, "fallback");
/// ```
pub fn env_or_default(name: &str, default: &str) -> String {
    non_empty(env::var(name).ok()).unwrap_or_else(|| default.to_string())
}

/// Parses an integer environment variable or returns `default` when unset or empty.
///
/// - `name`: environment variable name to parse.
/// - `default`: fallback value returned when the variable is unset or empty.
///
/// # Example
/// ```
/// use ksmith_dev_examples::parse_env_or_default;
///
/// let count: usize = parse_env_or_default("KSMITH_UNLIKELY_NUM_VAR", 5).unwrap();
/// assert_eq!(count, 5);
/// ```
pub fn parse_env_or_default<T>(name: &str, default: T) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    let Some(raw) = non_empty(env::var(name).ok()) else {
        return Ok(default);
    };
    raw.parse::<T>()
        .with_context(|| format!("invalid integer value for {name}: '{raw}'"))
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.and_then(|v| {
        let trimmed = v.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}
