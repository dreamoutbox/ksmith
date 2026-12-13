use std::fmt::Write as _;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::bail;
use chrono::DateTime;
use clap::Args;
use futures::StreamExt;
use kafka_tail::{KafkaTail, TailError, TailMessage};
use ksmith_auth::build_tail_properties;
use ksmith_config::ClusterConfig;
use serde::Serialize;

use crate::command_echo::CommandEcho;
use crate::prompt::InteractivePrompter;

const DEFAULT_CONFIG_PATH: &str = "./ksmith.toml";
const DEFAULT_TIMEOUT_SECS: u64 = 5;
const DEFAULT_PARTITION: i32 = 0;
const DEFAULT_OFFSET: i64 = 0;
const NONE_LABEL: &str = "none";

/// Output rendering mode for inspected Kafka messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputFormat {
    /// Human-readable multi-line block showing metadata, key, headers, and payload.
    Pretty,
    /// Single-line JSON object per message suitable for scripting.
    Json,
}

impl OutputFormat {
    /// Selects [`OutputFormat::Json`] when `json` is `true`, otherwise [`OutputFormat::Pretty`].
    pub fn from_json_flag(json: bool) -> Self {
        if json {
            Self::Json
        } else {
            Self::Pretty
        }
    }
}

/// Arguments for `ksmith messages`.
#[derive(Debug, Args)]
pub struct MessagesArgs {
    /// Name of the topic to inspect (prompted when omitted in a TTY).
    pub topic: Option<String>,

    /// Optional partition index (defaults to 0 when `--from-offset` is specified).
    pub partition: Option<i32>,

    /// Starting offset within the partition (defaults to 0 when partition is specified).
    #[arg(long)]
    pub from_offset: Option<i64>,

    /// Maximum number of messages to print before exiting.
    #[arg(long)]
    pub limit: Option<usize>,

    /// Idle receive timeout in seconds before ending inspection.
    #[arg(long, default_value_t = DEFAULT_TIMEOUT_SECS)]
    pub timeout_secs: u64,

    /// Emit each message as a single-line JSON object.
    #[arg(long, default_value_t = false)]
    pub json: bool,

    /// SASL username (used when cluster auth is enabled; defaults to configured admin_user).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,

    /// Path to the cluster configuration file.
    #[arg(long, default_value = DEFAULT_CONFIG_PATH)]
    pub config: PathBuf,
}

#[derive(Debug, Serialize)]
struct JsonHeader<'a> {
    key: &'a str,
    value: Option<String>,
}

#[derive(Debug, Serialize)]
struct JsonMessage<'a> {
    topic: &'a str,
    partition: i32,
    offset: i64,
    timestamp_ms: Option<i64>,
    key: Option<String>,
    headers: Vec<JsonHeader<'a>>,
    payload: Option<String>,
}

/// Execute `ksmith messages` to inspect topic records without committing consumer offsets.
///
/// - `args`: parsed CLI arguments specifying topic, optional partition/offset, limit, timeout, and output format.
pub async fn run(args: MessagesArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let topic = prompter.require_text(args.topic.as_deref(), "topic name")?;

    let mut resolved_args = args;
    resolved_args.topic = Some(topic.clone());

    let cluster = ClusterConfig::load(&resolved_args.config)?;
    let tail = build_messages_tail(&cluster, &resolved_args)?;
    let format = OutputFormat::from_json_flag(resolved_args.json);
    let mut stream = tail.stream().await?;

    while let Some(item) = stream.next().await {
        match item {
            Ok(msg) => print_message(&msg, format)?,
            Err(TailError::Timeout) => break,
            Err(err) => return Err(err.into()),
        }
    }

    format_messages_echo(&resolved_args, &topic)
        .print_if_interactive(prompter.is_interactive() && !resolved_args.json);
    Ok(())
}

/// Builds the fully-flagged equivalent `ksmith messages` command with applied defaults.
pub fn format_messages_echo(args: &MessagesArgs, topic: &str) -> CommandEcho {
    let mut echo = CommandEcho::new(&["messages"]).arg(topic);
    if args.partition.is_some() || args.from_offset.is_some() {
        let partition = args.partition.unwrap_or(DEFAULT_PARTITION);
        let offset = args.from_offset.unwrap_or(DEFAULT_OFFSET);
        echo = echo.arg(partition).flag("--from-offset", offset);
    }

    echo.optional_flag("--limit", args.limit)
        .flag("--timeout-secs", args.timeout_secs)
        .bool_flag("--json", args.json)
        .optional_flag("--username", args.username.as_deref())
        .path_flag("--config", &args.config)
}

/// Builds a strictly non-committing [`KafkaTail`] configured from cluster settings and CLI args.
///
/// Uses [`KafkaTail::from_offset`] when either `partition` or `from_offset` is provided
/// (defaulting the omitted coordinate to `0`), or [`KafkaTail::from_beginning`] across all
/// partitions otherwise. Always disables auto-commit and never sets `group.id`.
///
/// - `cluster`: loaded cluster configuration providing bootstrap servers and auth settings.
/// - `args`: parsed `ksmith messages` CLI arguments.
///
/// # Example
/// ```ignore
/// let tail = build_messages_tail(&cluster, &args)?;
/// assert!(!tail.config().options.auto_commit);
/// ```
pub fn build_messages_tail(
    cluster: &ClusterConfig,
    args: &MessagesArgs,
) -> anyhow::Result<KafkaTail> {
    let topic = args.topic.as_deref().unwrap_or("").trim();
    if topic.is_empty() {
        bail!("topic name must not be empty");
    }
    if let Some(partition) = args.partition
        && partition < 0
    {
        bail!("partition must be non-negative, got {partition}");
    }
    if let Some(offset) = args.from_offset
        && offset < 0
    {
        bail!("from-offset must be non-negative, got {offset}");
    }

    let client_props = build_tail_properties(
        cluster,
        args.username.as_deref(),
        args.password.as_deref(),
    )?;
    let bootstrap = cluster.bootstrap_servers();

    let mut tail = if args.partition.is_some() || args.from_offset.is_some() {
        let partition = args.partition.unwrap_or(DEFAULT_PARTITION);
        let offset = args.from_offset.unwrap_or(DEFAULT_OFFSET);
        KafkaTail::from_offset(bootstrap, topic, partition, offset)
    } else {
        KafkaTail::from_beginning(bootstrap, topic)
    };

    tail = tail
        .no_commit()
        .timeout(Duration::from_secs(args.timeout_secs))
        .with_client_properties(client_props);

    if let Some(limit) = args.limit {
        tail = tail.max_messages(limit);
    }

    Ok(tail)
}

/// Formats a [`TailMessage`] as a human-readable multi-line string.
///
/// Displays partition, offset, ISO-8601 timestamp (or `"none"`), key, headers, and payload,
/// falling back to `0x`-prefixed lowercase hex for non-UTF-8 binary fields.
///
/// - `msg`: Kafka record to format.
///
/// # Example
/// ```ignore
/// let rendered = format_message_pretty(&msg);
/// assert!(rendered.contains("offset="));
/// ```
pub fn format_message_pretty(msg: &TailMessage) -> String {
    let timestamp = format_timestamp_iso(msg.timestamp_ms);
    let key = decode_optional_bytes(msg.key.as_deref()).unwrap_or_else(|| NONE_LABEL.to_string());
    let headers = format_headers_pretty(&msg.headers);
    let payload =
        decode_optional_bytes(msg.payload.as_deref()).unwrap_or_else(|| NONE_LABEL.to_string());

    format!(
        "[partition={} offset={} timestamp={}]\n  key: {}\n  headers: {}\n  payload: {}",
        msg.partition, msg.offset, timestamp, key, headers, payload
    )
}

/// Formats a [`TailMessage`] as a compact single-line JSON string.
///
/// Emits `topic`, `partition`, `offset`, `timestamp_ms`, `key`, `headers`, and `payload`,
/// encoding non-UTF-8 byte slices as `0x`-prefixed lowercase hex strings.
///
/// - `msg`: Kafka record to serialize.
pub fn format_message_json(msg: &TailMessage) -> anyhow::Result<String> {
    let headers = msg
        .headers
        .iter()
        .map(|(key, value)| JsonHeader {
            key,
            value: decode_optional_bytes(value.as_deref()),
        })
        .collect();

    let json_record = JsonMessage {
        topic: &msg.topic,
        partition: msg.partition,
        offset: msg.offset,
        timestamp_ms: msg.timestamp_ms,
        key: decode_optional_bytes(msg.key.as_deref()),
        headers,
        payload: decode_optional_bytes(msg.payload.as_deref()),
    };

    Ok(serde_json::to_string(&json_record)?)
}

fn print_message(msg: &TailMessage, format: OutputFormat) -> anyhow::Result<()> {
    match format {
        OutputFormat::Pretty => println!("{}", format_message_pretty(msg)),
        OutputFormat::Json => println!("{}", format_message_json(msg)?),
    }
    Ok(())
}

fn format_timestamp_iso(timestamp_ms: Option<i64>) -> String {
    timestamp_ms
        .and_then(DateTime::from_timestamp_millis)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(|| NONE_LABEL.to_string())
}

fn format_headers_pretty(headers: &[(String, Option<Vec<u8>>)]) -> String {
    if headers.is_empty() {
        return NONE_LABEL.to_string();
    }

    let rendered: Vec<String> = headers
        .iter()
        .map(|(key, value)| {
            let formatted_value =
                decode_optional_bytes(value.as_deref()).unwrap_or_else(|| NONE_LABEL.to_string());
            format!("{key}={formatted_value}")
        })
        .collect();

    rendered.join(", ")
}

fn decode_optional_bytes(bytes: Option<&[u8]>) -> Option<String> {
    bytes.map(decode_bytes)
}

fn decode_bytes(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => text.to_string(),
        Err(_) => {
            let mut hex = String::with_capacity(2 + bytes.len() * 2);
            hex.push_str("0x");
            for byte in bytes {
                let _ = write!(&mut hex, "{byte:02x}");
            }
            hex
        }
    }
}
