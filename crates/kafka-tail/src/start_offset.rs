/// Strategy determining where a consumer starts reading a Kafka topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartOffset {
    /// Start at the earliest available offset across all partitions without committing offsets.
    Beginning,
    /// Start at a specific `offset` on a single `partition` without committing offsets.
    Offset {
        /// Zero-based partition index to consume from.
        partition: i32,
        /// Zero-based offset within `partition` to start reading at.
        offset: i64,
    },
    /// Join a consumer group and resume from its committed offsets.
    Committed {
        /// Consumer group identifier used for group coordination and offset tracking.
        group_id: String,
    },
    /// Start at the end of all partitions to consume only newly produced messages without committing.
    Latest,
}

impl StartOffset {
    /// Returns `true` when this mode participates in consumer-group offset commits.
    pub fn is_committed(&self) -> bool {
        matches!(self, Self::Committed { .. })
    }
}
