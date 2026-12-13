use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rdkafka::admin::{
    AdminClient, AdminOptions, ConfigResourceResult, NewTopic, ResourceSpecifier, TopicReplication,
    TopicResult,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::types::{RDKafkaErrorCode, RDKafkaRespErr};
use tracing::debug;

use crate::{AdminError, PartitionInfo, TopicDescription, TopicSpec, validate_topic_spec};

const BOOTSTRAP_SERVERS_KEY: &str = "bootstrap.servers";
const INTERNAL_TOPIC_PREFIX: &str = "__";
const DEFAULT_ADMIN_TIMEOUT: Duration = Duration::from_secs(10);
const WATERMARK_TIMEOUT: Duration = Duration::from_secs(5);

/// Asynchronous Kafka administrative client for topic CRUD and partition inspection.
///
/// Wraps `rdkafka::admin::AdminClient` for topic/config mutations and `BaseConsumer`
/// for synchronous metadata and watermark lookups executed on Tokio's blocking pool.
///
/// # Example
/// ```no_run
/// # async fn example() -> Result<(), ksmith_admin::AdminError> {
/// use ksmith_admin::KafkaAdmin;
///
/// let admin = KafkaAdmin::from_bootstrap_servers("localhost:9092")?;
/// let topics = admin.list_topics().await?;
/// println!("Topics: {topics:?}");
/// # Ok(())
/// # }
/// ```
pub struct KafkaAdmin {
    admin: AdminClient<DefaultClientContext>,
    consumer: Arc<BaseConsumer>,
}

impl KafkaAdmin {
    /// Constructs a `KafkaAdmin` from a pre-configured `rdkafka::config::ClientConfig`.
    ///
    /// Accepts any configured `ClientConfig` (including SASL_SSL settings) and creates
    /// both the underlying `AdminClient` and metadata `BaseConsumer`.
    ///
    /// - `client_config`: `rdkafka` client configuration containing broker and auth settings.
    ///
    /// # Example
    /// ```no_run
    /// use rdkafka::config::ClientConfig;
    /// use ksmith_admin::KafkaAdmin;
    ///
    /// let mut config = ClientConfig::new();
    /// config.set("bootstrap.servers", "localhost:9092");
    /// let admin = KafkaAdmin::from_client_config(config).unwrap();
    /// ```
    pub fn from_client_config(client_config: ClientConfig) -> Result<Self, AdminError> {
        let admin: AdminClient<DefaultClientContext> = client_config.create()?;
        let consumer: BaseConsumer = client_config.create()?;
        Ok(Self {
            admin,
            consumer: Arc::new(consumer),
        })
    }

    /// Constructs a plaintext `KafkaAdmin` targeting comma-separated `bootstrap_servers`.
    ///
    /// - `bootstrap_servers`: comma-separated `host:port` broker addresses.
    ///
    /// # Example
    /// ```no_run
    /// use ksmith_admin::KafkaAdmin;
    ///
    /// let admin = KafkaAdmin::from_bootstrap_servers("localhost:9092").unwrap();
    /// ```
    pub fn from_bootstrap_servers(bootstrap_servers: &str) -> Result<Self, AdminError> {
        if bootstrap_servers.trim().is_empty() {
            return Err(AdminError::InvalidConfig(
                "bootstrap_servers must not be empty".to_string(),
            ));
        }

        let mut config = ClientConfig::new();
        config.set(BOOTSTRAP_SERVERS_KEY, bootstrap_servers);
        Self::from_client_config(config)
    }

    /// Creates a Kafka topic according to `spec` after validating its fields.
    ///
    /// - `spec`: topic name, partition count, replication factor, and topic config entries.
    ///
    /// # Example
    /// ```no_run
    /// # async fn example() -> Result<(), ksmith_admin::AdminError> {
    /// use std::collections::BTreeMap;
    /// use ksmith_admin::{KafkaAdmin, TopicSpec};
    ///
    /// let admin = KafkaAdmin::from_bootstrap_servers("localhost:9092")?;
    /// let spec = TopicSpec {
    ///     name: "events".to_string(),
    ///     partitions: 3,
    ///     replication_factor: 1,
    ///     configs: BTreeMap::new(),
    /// };
    /// admin.create_topic(&spec).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_topic(&self, spec: &TopicSpec) -> Result<(), AdminError> {
        validate_topic_spec(spec)?;

        let mut new_topic = NewTopic::new(
            &spec.name,
            spec.partitions,
            TopicReplication::Fixed(spec.replication_factor),
        );
        for (key, value) in &spec.configs {
            new_topic = new_topic.set(key, value);
        }

        let opts = default_admin_options();
        let results = self
            .admin
            .create_topics([&new_topic], &opts)
            .await
            .map_err(map_kafka_error)?;

        for result in results {
            map_topic_result(result, true)?;
        }

        debug!(
            topic = %spec.name,
            partitions = spec.partitions,
            replication_factor = spec.replication_factor,
            "created kafka topic"
        );
        Ok(())
    }

    /// Lists all user-created topics on the cluster, excluding internal `__*` topics.
    ///
    /// # Example
    /// ```no_run
    /// # async fn example() -> Result<(), ksmith_admin::AdminError> {
    /// use ksmith_admin::KafkaAdmin;
    ///
    /// let admin = KafkaAdmin::from_bootstrap_servers("localhost:9092")?;
    /// let topics = admin.list_topics().await?;
    /// println!("{topics:?}");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_topics(&self) -> Result<Vec<String>, AdminError> {
        let consumer = Arc::clone(&self.consumer);
        tokio::task::spawn_blocking(move || fetch_topic_names_blocking(&consumer))
            .await
            .map_err(|err| AdminError::Join(err.to_string()))?
    }

    /// Fetches partition metadata, watermarks, and topic configuration entries for `name`.
    ///
    /// - `name`: target topic name.
    ///
    /// # Example
    /// ```no_run
    /// # async fn example() -> Result<(), ksmith_admin::AdminError> {
    /// use ksmith_admin::KafkaAdmin;
    ///
    /// let admin = KafkaAdmin::from_bootstrap_servers("localhost:9092")?;
    /// let desc = admin.describe_topic("events").await?;
    /// println!("{} has {} partitions", desc.name, desc.partitions.len());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn describe_topic(&self, name: &str) -> Result<TopicDescription, AdminError> {
        let partitions = self.get_partitions(name).await?;
        let configs = self.fetch_topic_configs(name).await?;

        Ok(TopicDescription {
            name: name.to_string(),
            partitions,
            configs,
        })
    }

    /// Deletes the named topic from the Kafka cluster.
    ///
    /// - `name`: target topic name to delete.
    ///
    /// # Example
    /// ```no_run
    /// # async fn example() -> Result<(), ksmith_admin::AdminError> {
    /// use ksmith_admin::KafkaAdmin;
    ///
    /// let admin = KafkaAdmin::from_bootstrap_servers("localhost:9092")?;
    /// admin.delete_topic("events").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn delete_topic(&self, name: &str) -> Result<(), AdminError> {
        require_topic_name(name)?;

        let opts = default_admin_options();
        let results = self
            .admin
            .delete_topics(&[name], &opts)
            .await
            .map_err(map_kafka_error)?;

        for result in results {
            map_topic_result(result, false)?;
        }

        debug!(topic = %name, "deleted kafka topic");
        Ok(())
    }

    /// Fetches leader, replica, ISR, and watermark offsets for every partition of `name`.
    ///
    /// - `name`: target topic name.
    ///
    /// # Example
    /// ```no_run
    /// # async fn example() -> Result<(), ksmith_admin::AdminError> {
    /// use ksmith_admin::KafkaAdmin;
    ///
    /// let admin = KafkaAdmin::from_bootstrap_servers("localhost:9092")?;
    /// let partitions = admin.get_partitions("events").await?;
    /// println!("Partition count: {}", partitions.len());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_partitions(&self, name: &str) -> Result<Vec<PartitionInfo>, AdminError> {
        require_topic_name(name)?;

        let consumer = Arc::clone(&self.consumer);
        let topic = name.to_string();
        tokio::task::spawn_blocking(move || fetch_partitions_blocking(&consumer, &topic))
            .await
            .map_err(|err| AdminError::Join(err.to_string()))?
    }

    async fn fetch_topic_configs(&self, name: &str) -> Result<BTreeMap<String, String>, AdminError> {
        let opts = default_admin_options();
        let resource = ResourceSpecifier::Topic(name);
        let results = self
            .admin
            .describe_configs([&resource], &opts)
            .await
            .map_err(map_kafka_error)?;

        let Some(first) = results.into_iter().next() else {
            return Err(AdminError::TopicNotFound(name.to_string()));
        };

        extract_config_map(name, first)
    }
}

fn default_admin_options() -> AdminOptions {
    AdminOptions::new()
        .operation_timeout(Some(DEFAULT_ADMIN_TIMEOUT))
        .request_timeout(Some(DEFAULT_ADMIN_TIMEOUT))
}

fn require_topic_name(name: &str) -> Result<(), AdminError> {
    if name.trim().is_empty() {
        return Err(AdminError::InvalidConfig(
            "topic name must not be empty".to_string(),
        ));
    }
    Ok(())
}

fn is_timeout_code(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::OperationTimedOut | RDKafkaErrorCode::RequestTimedOut
    )
}

fn is_not_found_code(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::UnknownTopicOrPartition | RDKafkaErrorCode::UnknownTopic
    )
}

fn map_kafka_error(err: KafkaError) -> AdminError {
    match err {
        KafkaError::AdminOp(code) | KafkaError::MetadataFetch(code) if is_timeout_code(code) => {
            AdminError::Timeout
        }
        other => AdminError::Kafka(other),
    }
}

fn map_topic_result(result: TopicResult, map_already_exists: bool) -> Result<(), AdminError> {
    let Err((topic, code)) = result else {
        return Ok(());
    };

    if map_already_exists && code == RDKafkaErrorCode::TopicAlreadyExists {
        return Err(AdminError::TopicAlreadyExists(topic));
    }
    if is_not_found_code(code) {
        return Err(AdminError::TopicNotFound(topic));
    }
    if is_timeout_code(code) {
        return Err(AdminError::Timeout);
    }

    Err(AdminError::BrokerError { topic, code })
}

fn extract_config_map(
    topic: &str,
    result: ConfigResourceResult,
) -> Result<BTreeMap<String, String>, AdminError> {
    let resource = match result {
        Ok(res) => res,
        Err(code) if is_not_found_code(code) => {
            return Err(AdminError::TopicNotFound(topic.to_string()));
        }
        Err(code) if is_timeout_code(code) => return Err(AdminError::Timeout),
        Err(code) => {
            return Err(AdminError::BrokerError {
                topic: topic.to_string(),
                code,
            });
        }
    };

    let mut configs = BTreeMap::new();
    for entry in resource.entries {
        if let Some(value) = entry.value {
            configs.insert(entry.name, value);
        }
    }
    Ok(configs)
}

fn fetch_topic_names_blocking(consumer: &BaseConsumer) -> Result<Vec<String>, AdminError> {
    let metadata = consumer
        .fetch_metadata(None, DEFAULT_ADMIN_TIMEOUT)
        .map_err(map_kafka_error)?;

    let mut names: Vec<String> = metadata
        .topics()
        .iter()
        .filter(|topic| !topic.name().starts_with(INTERNAL_TOPIC_PREFIX))
        .map(|topic| topic.name().to_string())
        .collect();
    names.sort();
    Ok(names)
}

fn fetch_partitions_blocking(
    consumer: &BaseConsumer,
    name: &str,
) -> Result<Vec<PartitionInfo>, AdminError> {
    let metadata = consumer
        .fetch_metadata(Some(name), DEFAULT_ADMIN_TIMEOUT)
        .map_err(map_kafka_error)?;

    let Some(topic_meta) = metadata.topics().iter().find(|entry| entry.name() == name) else {
        return Err(AdminError::TopicNotFound(name.to_string()));
    };

    if let Some(err) = topic_meta.error() {
        if matches!(
            err,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART
                | RDKafkaRespErr::RD_KAFKA_RESP_ERR__UNKNOWN_TOPIC
        ) {
            return Err(AdminError::TopicNotFound(name.to_string()));
        }
        return Err(AdminError::BrokerError {
            topic: name.to_string(),
            code: err.into(),
        });
    }

    let mut partitions = Vec::with_capacity(topic_meta.partitions().len());
    for partition in topic_meta.partitions() {
        let (low_watermark, high_watermark) = consumer
            .fetch_watermarks(name, partition.id(), WATERMARK_TIMEOUT)
            .map_err(map_kafka_error)?;

        partitions.push(PartitionInfo {
            id: partition.id(),
            leader: partition.leader(),
            replicas: partition.replicas().to_vec(),
            isr: partition.isr().to_vec(),
            low_watermark,
            high_watermark,
        });
    }

    partitions.sort_by_key(|partition| partition.id);
    Ok(partitions)
}
