use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use clap::Parser;
use ksmith_dev_examples::{DEFAULT_KAFKA_TOPIC, KafkaEnvConfig};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;

const DEFAULT_MESSAGE: &str = "hello from ksmith dev producer";
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// CLI arguments for the dev producer example.
#[derive(Debug, Parser)]
struct ProducerArgs {
    /// Target Kafka topic name.
    #[arg(long, env = "KAFKA_TOPIC", default_value = DEFAULT_KAFKA_TOPIC)]
    topic: String,

    /// Message payload to produce.
    #[arg(env = "KAFKA_MESSAGE", default_value = DEFAULT_MESSAGE)]
    message: String,
}

/// Builds an `rdkafka::producer::FutureProducer` from the resolved environment config.
///
/// - `config`: Kafka bootstrap and optional SASL_SSL settings.
///
/// # Example
/// ```no_run
/// use ksmith_dev_examples::KafkaEnvConfig;
///
/// # fn example() -> anyhow::Result<()> {
/// let config = KafkaEnvConfig::from_env()?;
/// // Pass `config` into `build_producer(&config)` to construct a FutureProducer.
/// # let _ = config;
/// # Ok(())
/// # }
/// ```
fn build_producer(config: &KafkaEnvConfig) -> Result<FutureProducer> {
    let mut client_config = ClientConfig::new();
    for (key, value) in config.rdkafka_properties() {
        client_config.set(key, value);
    }
    client_config
        .create()
        .context("failed to create Kafka FutureProducer")
}

/// Sends a single UTF-8 payload to `topic` and returns the broker-assigned `(partition, offset)`.
///
/// - `producer`: active `FutureProducer` connected to the target cluster.
/// - `topic`: destination Kafka topic name.
/// - `payload`: message body bytes as UTF-8 text.
///
/// # Example
/// ```no_run
/// # async fn example(producer: &rdkafka::producer::FutureProducer) -> anyhow::Result<()> {
/// // send_message(producer, "dev-events", "hello").await?;
/// # Ok(())
/// # }
/// ```
async fn send_message(
    producer: &FutureProducer,
    topic: &str,
    payload: &str,
) -> Result<(i32, i64)> {
    let record = FutureRecord::<(), str>::to(topic).payload(payload);
    let (partition, offset) = producer
        .send(record, Timeout::After(DELIVERY_TIMEOUT))
        .await
        .map_err(|(err, _)| anyhow!("failed to deliver message to topic '{topic}': {err}"))?;
    Ok((partition, offset))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = ProducerArgs::parse();
    let config = KafkaEnvConfig::from_env()?;
    let producer = build_producer(&config)?;
    let (partition, offset) = send_message(&producer, &args.topic, &args.message).await?;

    println!(
        "Produced message to topic={} partition={} offset={}",
        args.topic, partition, offset
    );
    Ok(())
}
