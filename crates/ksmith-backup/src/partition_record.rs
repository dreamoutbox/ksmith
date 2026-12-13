use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use kafka_tail::TailMessage;
use serde::{Deserialize, Serialize};

/// JSON-serializable representation of a single Kafka record stored in a partition `.jsonl` file.
///
/// Binary keys, payloads, and header values are encoded with standard base64 so arbitrary bytes
/// round-trip losslessly through JSON Lines.
///
/// # Example
/// ```
/// use kafka_tail::TailMessage;
/// use ksmith_backup::PartitionRecord;
///
/// let tail = TailMessage {
///     topic: "orders".to_string(),
///     partition: 0,
///     offset: 7,
///     timestamp_ms: Some(1_700_000_000_000),
///     key: Some(b"k1".to_vec()),
///     payload: Some(b"hello".to_vec()),
///     headers: vec![("h1".to_string(), Some(b"v1".to_vec()))],
/// };
/// let record = PartitionRecord::from_tail_message(&tail);
/// assert_eq!(record.offset, 7);
/// assert_eq!(record.payload_b64.as_deref(), Some("aGVsbG8="));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRecord {
    /// Original Kafka offset within the partition.
    pub offset: i64,
    /// Record timestamp in milliseconds since Unix epoch, if present.
    pub timestamp_ms: Option<i64>,
    /// Base64-encoded record key bytes, if present.
    pub key_b64: Option<String>,
    /// Base64-encoded record payload bytes, if present.
    pub payload_b64: Option<String>,
    /// Ordered record headers with optional base64-encoded value bytes.
    pub headers: Vec<(String, Option<String>)>,
}

impl PartitionRecord {
    /// Converts a consumed [`TailMessage`] into a base64-encoded [`PartitionRecord`].
    ///
    /// - `message`: consumed Kafka record yielded by `kafka-tail`.
    ///
    /// # Example
    /// ```
    /// use kafka_tail::TailMessage;
    /// use ksmith_backup::PartitionRecord;
    ///
    /// let msg = TailMessage {
    ///     topic: "events".to_string(),
    ///     partition: 0,
    ///     offset: 0,
    ///     timestamp_ms: None,
    ///     key: None,
    ///     payload: None,
    ///     headers: Vec::new(),
    /// };
    /// let record = PartitionRecord::from_tail_message(&msg);
    /// assert!(record.key_b64.is_none());
    /// assert!(record.payload_b64.is_none());
    /// ```
    pub fn from_tail_message(message: &TailMessage) -> Self {
        let key_b64 = message.key.as_deref().map(encode_b64);
        let payload_b64 = message.payload.as_deref().map(encode_b64);
        let headers = message
            .headers
            .iter()
            .map(|(key, value)| (key.clone(), value.as_deref().map(encode_b64)))
            .collect();

        Self {
            offset: message.offset,
            timestamp_ms: message.timestamp_ms,
            key_b64,
            payload_b64,
            headers,
        }
    }
}

fn encode_b64(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}
