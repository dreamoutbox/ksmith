use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use futures::StreamExt;
use kafka_tail::KafkaTail;
use ksmith_dev_examples::{DEFAULT_KAFKA_TOPIC, KafkaEnvConfig};

const DEFAULT_MAX_MESSAGES: usize = 1;
const DEFAULT_TIMEOUT_SECS: u64 = 10;

/// CLI arguments for the dev consumer example.
#[derive(Debug, Parser)]
struct ConsumerArgs {
    /// Target Kafka topic name.
    #[arg(long, env = "KAFKA_TOPIC", default_value = DEFAULT_KAFKA_TOPIC)]
    topic: String,

    /// Maximum number of messages to consume before exiting.
    #[arg(long, env = "KAFKA_MAX_MESSAGES", default_value_t = DEFAULT_MAX_MESSAGES)]
    max_messages: usize,

    /// Idle receive timeout in seconds.
    #[arg(long, env = "KAFKA_TIMEOUT_SECS", default_value_t = DEFAULT_TIMEOUT_SECS)]
    timeout_secs: u64,
}

/// Builds a `KafkaTail` consumer starting from the beginning of the configured topic.
///
/// - `config`: Kafka bootstrap and optional SASL_SSL settings.
/// - `max_messages`: maximum number of records to consume before stopping.
/// - `timeout_secs`: idle receive timeout in seconds.
///
/// # Example
/// ```no_run
/// use ksmith_dev_examples::KafkaEnvConfig;
///
/// # fn example() -> anyhow::Result<()> {
/// let config = KafkaEnvConfig::from_env()?;
/// // build_tail(&config, 1, 10);
/// # Ok(())
/// # }
/// ```
fn build_tail(
    config: &KafkaEnvConfig,
    topic: &str,
    max_messages: usize,
    timeout_secs: u64,
) -> KafkaTail {
    KafkaTail::from_beginning(&config.bootstrap_servers, topic)
        .max_messages(max_messages)
        .timeout(Duration::from_secs(timeout_secs))
        .with_client_properties(config.security_properties())
}

/// Streams records from `tail` to stdout and returns the number of messages received.
///
/// - `tail`: configured `KafkaTail` builder ready to open a consumer stream.
///
/// # Example
/// ```no_run
/// # async fn example(tail: &kafka_tail::KafkaTail) -> anyhow::Result<()> {
/// // let received = consume_messages(tail).await?;
/// # Ok(())
/// # }
/// ```
async fn consume_messages(tail: &KafkaTail) -> Result<usize> {
    let mut stream = tail
        .stream()
        .await
        .context("failed to open KafkaTail consumer stream")?;
    let mut count = 0usize;

    while let Some(item) = stream.next().await {
        let message = item.context("error reading message from KafkaTail stream")?;
        let payload = message.payload_utf8();
        println!(
            "topic={} partition={} offset={} payload={}",
            message.topic,
            message.partition,
            message.offset,
            payload.as_deref().unwrap_or("<empty>")
        );
        count += 1;
    }

    Ok(count)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = ConsumerArgs::parse();
    let config = KafkaEnvConfig::from_env()?;

    let tail = build_tail(&config, &args.topic, args.max_messages, args.timeout_secs);
    let count = consume_messages(&tail).await?;
    println!("Consumed {count} message(s) from topic={}", args.topic);
    Ok(())
}
