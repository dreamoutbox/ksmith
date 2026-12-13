//! Standalone reusable async Kafka consumer stream library built on `rdkafka`.
//!
//! `kafka-tail` provides a fluent builder ([`KafkaTail`]) around `rdkafka::consumer::StreamConsumer`
//! with four distinct starting-offset strategies ([`StartOffset`]):
//!
//! - [`KafkaTail::from_beginning`] — non-committing static partition assignment from offset `0`.
//! - [`KafkaTail::from_offset`] — non-committing static assignment for a single `(partition, offset)`.
//! - [`KafkaTail::from_committed`] — consumer-group `subscribe()` resuming from committed offsets.
//! - [`KafkaTail::latest`] — non-committing static assignment at the current end of all partitions.
//!
//! Non-committing modes never call `subscribe()` or `commit()` and explicitly disable
//! `enable.auto.commit`, making them safe for ad-hoc inspection and backups without disturbing
//! consumer-group offsets.
//!
//! # Quick Start
//!
//! ```no_run
//! use std::time::Duration;
//! use futures::StreamExt;
//! use kafka_tail::KafkaTail;
//!
//! # async fn run() -> Result<(), kafka_tail::TailError> {
//! let mut stream = KafkaTail::from_beginning("localhost:9092", "my-topic")
//!     .max_messages(25)
//!     .timeout(Duration::from_secs(5))
//!     .stream()
//!     .await?;
//!
//! while let Some(result) = stream.next().await {
//!     let message = result?;
//!     println!(
//!         "partition={} offset={} payload={:?}",
//!         message.partition,
//!         message.offset,
//!         message.payload_utf8()
//!     );
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Testing Stream Behavior Without a Broker
//!
//! Stream limiting and timeout behavior are factored into [`MessageSource`] and
//! [`stream_from_source`], allowing deterministic unit tests with an in-memory source.

mod kafka_source;
mod kafka_tail;
mod message_source;
mod start_offset;
mod tail_config;
mod tail_error;
mod tail_message;
mod tail_options;

pub use kafka_tail::KafkaTail;
pub use message_source::{MessageSource, TailStream, stream_from_source};
pub use start_offset::StartOffset;
pub use tail_config::TailConfig;
pub use tail_error::TailError;
pub use tail_message::TailMessage;
pub use tail_options::TailOptions;
