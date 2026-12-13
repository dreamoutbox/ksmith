//! Demonstrates all four `kafka-tail` offset modes against a Kafka broker.
//!
//! Environment variables:
//! - `BOOTSTRAP_SERVERS`: broker list (default: `localhost:9092`)
//! - `KAFKA_TOPIC`: topic name to tail (default: `kafka-tail-demo`)
//! - `KAFKA_GROUP_ID`: consumer group for `from_committed` (default: `kafka-tail-example-group`)

use std::env;
use std::time::Duration;

use futures::StreamExt;
use kafka_tail::{KafkaTail, TailError};

const DEFAULT_BOOTSTRAP_SERVERS: &str = "localhost:9092";
const DEFAULT_TOPIC: &str = "kafka-tail-demo";
const DEFAULT_GROUP_ID: &str = "kafka-tail-example-group";
const EXAMPLE_PARTITION: i32 = 0;
const EXAMPLE_OFFSET: i64 = 0;
const EXAMPLE_MAX_MESSAGES: usize = 5;
const EXAMPLE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy)]
enum TailMode {
    Beginning,
    Offset,
    Committed,
    Latest,
}

impl TailMode {
    fn label(self) -> &'static str {
        match self {
            Self::Beginning => "from_beginning",
            Self::Offset => "from_offset",
            Self::Committed => "from_committed",
            Self::Latest => "latest",
        }
    }

    fn build_tail(self, brokers: &str, topic: &str, group_id: &str) -> KafkaTail {
        let tail = match self {
            Self::Beginning => KafkaTail::from_beginning(brokers, topic),
            Self::Offset => KafkaTail::from_offset(brokers, topic, EXAMPLE_PARTITION, EXAMPLE_OFFSET),
            Self::Committed => KafkaTail::from_committed(brokers, topic, group_id),
            Self::Latest => KafkaTail::latest(brokers, topic),
        };
        tail.max_messages(EXAMPLE_MAX_MESSAGES)
            .timeout(EXAMPLE_TIMEOUT)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let brokers = env::var("BOOTSTRAP_SERVERS")
        .unwrap_or_else(|_| DEFAULT_BOOTSTRAP_SERVERS.to_string());
    let topic = env::var("KAFKA_TOPIC").unwrap_or_else(|_| DEFAULT_TOPIC.to_string());
    let group_id = env::var("KAFKA_GROUP_ID").unwrap_or_else(|_| DEFAULT_GROUP_ID.to_string());

    println!("Using BOOTSTRAP_SERVERS={brokers} KAFKA_TOPIC={topic} KAFKA_GROUP_ID={group_id}");

    let modes = [
        TailMode::Beginning,
        TailMode::Offset,
        TailMode::Committed,
        TailMode::Latest,
    ];

    for mode in modes {
        run_mode(mode, &brokers, &topic, &group_id).await;
    }

    Ok(())
}

async fn run_mode(mode: TailMode, brokers: &str, topic: &str, group_id: &str) {
    println!("--- mode: {} ---", mode.label());
    let tail = mode.build_tail(brokers, topic, group_id);

    let mut stream = match tail.stream().await {
        Ok(stream) => stream,
        Err(err) => {
            eprintln!("failed to open stream for {}: {err}", mode.label());
            return;
        }
    };

    while let Some(item) = stream.next().await {
        match item {
            Ok(msg) => {
                println!(
                    "partition={} offset={} key={:?} payload={:?} headers={}",
                    msg.partition,
                    msg.offset,
                    msg.key_utf8(),
                    msg.payload_utf8(),
                    msg.headers.len()
                );
            }
            Err(TailError::Timeout) => {
                println!("no more messages arrived within {:?}", EXAMPLE_TIMEOUT);
                break;
            }
            Err(err) => {
                eprintln!("stream error in {}: {err}", mode.label());
                break;
            }
        }
    }
}
