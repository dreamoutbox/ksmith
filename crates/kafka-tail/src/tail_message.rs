use std::borrow::Cow;

/// Owned representation of a single consumed Kafka record.
///
/// # Examples
///
/// ```
/// use kafka_tail::TailMessage;
///
/// let msg = TailMessage {
///     topic: "events".to_string(),
///     partition: 0,
///     offset: 42,
///     timestamp_ms: Some(1_700_000_000_000),
///     key: Some(b"user-1".to_vec()),
///     payload: Some(b"hello".to_vec()),
///     headers: vec![("trace-id".to_string(), Some(b"abc".to_vec()))],
/// };
///
/// assert_eq!(msg.key_utf8().as_deref(), Some("user-1"));
/// assert_eq!(msg.payload_utf8().as_deref(), Some("hello"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TailMessage {
    /// Topic name the record was read from.
    pub topic: String,
    /// Zero-based partition index containing this record.
    pub partition: i32,
    /// Offset of the record within `partition`.
    pub offset: i64,
    /// Record timestamp in milliseconds since the Unix epoch, if available.
    pub timestamp_ms: Option<i64>,
    /// Raw record key bytes, if present.
    pub key: Option<Vec<u8>>,
    /// Raw record payload bytes, if present.
    pub payload: Option<Vec<u8>>,
    /// Ordered Kafka headers as `(key, optional_value_bytes)` pairs.
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

impl TailMessage {
    /// Decodes the record key as lossy UTF-8 if present.
    pub fn key_utf8(&self) -> Option<Cow<'_, str>> {
        self.key.as_deref().map(String::from_utf8_lossy)
    }

    /// Decodes the record payload as lossy UTF-8 if present.
    pub fn payload_utf8(&self) -> Option<Cow<'_, str>> {
        self.payload.as_deref().map(String::from_utf8_lossy)
    }
}
