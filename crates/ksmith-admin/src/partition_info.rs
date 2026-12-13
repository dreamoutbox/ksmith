use serde::{Deserialize, Serialize};

const COLUMN_COUNT: usize = 7;
const COLUMN_GAP: &str = "  ";
const EMPTY_ID_LIST: &str = "-";
const HEADERS: [&str; COLUMN_COUNT] = [
    "PARTITION",
    "LEADER",
    "REPLICAS",
    "ISR",
    "LOW",
    "HIGH",
    "MESSAGES",
];

/// Metadata and watermark offsets for a single Kafka topic partition.
///
/// # Example
/// ```
/// use ksmith_admin::PartitionInfo;
///
/// let info = PartitionInfo {
///     id: 0,
///     leader: 1,
///     replicas: vec![1, 2],
///     isr: vec![1, 2],
///     low_watermark: 10,
///     high_watermark: 25,
/// };
/// assert_eq!(info.message_count(), 15);
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionInfo {
    /// Zero-based partition identifier.
    pub id: i32,
    /// Broker node ID currently elected as leader for this partition (`-1` if none).
    pub leader: i32,
    /// Ordered list of broker node IDs assigned as replicas.
    pub replicas: Vec<i32>,
    /// Broker node IDs currently in the in-sync replica (ISR) set.
    pub isr: Vec<i32>,
    /// Earliest available offset in this partition.
    pub low_watermark: i64,
    /// End offset (next offset to be written) in this partition.
    pub high_watermark: i64,
}

impl PartitionInfo {
    /// Returns the number of available messages between `low_watermark` and `high_watermark`.
    ///
    /// Clamps negative differences to `0` when a partition is uninitialized or empty.
    ///
    /// # Example
    /// ```
    /// use ksmith_admin::PartitionInfo;
    ///
    /// let info = PartitionInfo {
    ///     id: 0,
    ///     leader: 1,
    ///     replicas: vec![1],
    ///     isr: vec![1],
    ///     low_watermark: 5,
    ///     high_watermark: 12,
    /// };
    /// assert_eq!(info.message_count(), 7);
    /// ```
    pub fn message_count(&self) -> i64 {
        self.high_watermark.saturating_sub(self.low_watermark).max(0)
    }
}

fn format_broker_ids(ids: &[i32]) -> String {
    if ids.is_empty() {
        return EMPTY_ID_LIST.to_string();
    }
    ids.iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn partition_row_cells(partition: &PartitionInfo) -> [String; COLUMN_COUNT] {
    [
        partition.id.to_string(),
        partition.leader.to_string(),
        format_broker_ids(&partition.replicas),
        format_broker_ids(&partition.isr),
        partition.low_watermark.to_string(),
        partition.high_watermark.to_string(),
        partition.message_count().to_string(),
    ]
}

fn format_table_line(cells: &[String; COLUMN_COUNT], widths: &[usize; COLUMN_COUNT]) -> String {
    let mut parts = Vec::with_capacity(COLUMN_COUNT);
    for (index, cell) in cells.iter().enumerate() {
        if index + 1 == COLUMN_COUNT {
            parts.push(cell.clone());
        } else {
            parts.push(format!("{cell:<width$}", width = widths[index]));
        }
    }
    parts.join(COLUMN_GAP)
}

/// Formats partition metadata and watermarks for `topic` as an aligned plain-text table.
///
/// - `topic`: name of the topic shown in the table header.
/// - `partitions`: slice of partition entries to render.
///
/// # Example
/// ```
/// use ksmith_admin::{PartitionInfo, format_partitions_table};
///
/// let table = format_partitions_table(
///     "events",
///     &[PartitionInfo {
///         id: 0,
///         leader: 1,
///         replicas: vec![1],
///         isr: vec![1],
///         low_watermark: 0,
///         high_watermark: 42,
///     }],
/// );
/// assert!(table.contains("Topic: events"));
/// assert!(table.contains("42"));
/// ```
pub fn format_partitions_table(topic: &str, partitions: &[PartitionInfo]) -> String {
    let mut lines = vec![format!("Topic: {topic}")];
    if partitions.is_empty() {
        lines.push("(no partitions)".to_string());
        return lines.join("\n");
    }

    let header_cells: [String; COLUMN_COUNT] = HEADERS.map(str::to_string);
    let mut widths: [usize; COLUMN_COUNT] = header_cells.each_ref().map(String::len);
    let rows: Vec<[String; COLUMN_COUNT]> = partitions.iter().map(partition_row_cells).collect();

    for row in &rows {
        for (index, cell) in row.iter().enumerate() {
            widths[index] = widths[index].max(cell.len());
        }
    }

    lines.push(format_table_line(&header_cells, &widths));
    for row in &rows {
        lines.push(format_table_line(row, &widths));
    }

    lines.join("\n")
}
