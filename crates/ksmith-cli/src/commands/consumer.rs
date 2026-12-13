use std::io::{self, IsTerminal};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::bail;
use clap::Args;
use dialoguer::{Input, Select};
use futures::StreamExt;
use kafka_tail::{KafkaTail, TailError, TailMessage};
use ksmith_auth::build_tail_properties;
use ksmith_config::ClusterConfig;

const DEFAULT_START_PARTITION: i32 = 0;

/// Starting offset strategy resolved for `ksmith consumer`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsumerStartMode {
    /// Read from the earliest offset across all partitions without committing offsets.
    Beginning,
    /// Read from an explicit `(partition, offset)` pair without committing offsets.
    Offset {
        /// Zero-based partition index.
        partition: i32,
        /// Zero-based starting offset.
        offset: i64,
    },
    /// Subscribe as a consumer group and resume from committed offsets.
    Resume {
        /// Consumer group identifier.
        group: String,
    },
    /// Read only new messages produced after attachment without committing offsets.
    Latest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConsumerModeChoice {
    Latest,
    Beginning,
    Offset,
    Resume,
}

/// Arguments for `ksmith consumer`.
#[derive(Debug, Args)]
pub struct ConsumerArgs {
    /// Target Kafka topic name (prompted interactively when omitted in a TTY).
    pub topic: Option<String>,

    /// Consumer group ID (required when `--resume` is set).
    #[arg(long)]
    pub group: Option<String>,

    /// Start consuming from the earliest available offset on all partitions.
    #[arg(long, default_value_t = false)]
    pub from_beginning: bool,

    /// Start consuming from a specific offset (defaults `--partition` to 0).
    #[arg(long)]
    pub from_offset: Option<i64>,

    /// Target partition used alongside `--from-offset`.
    #[arg(long)]
    pub partition: Option<i32>,

    /// Resume from committed consumer-group offsets (requires `--group`).
    #[arg(long, default_value_t = false)]
    pub resume: bool,

    /// Maximum number of messages to consume before exiting.
    #[arg(long)]
    pub limit: Option<usize>,

    /// Idle wait timeout in seconds before stopping the stream.
    #[arg(long)]
    pub timeout_secs: Option<u64>,

    /// SASL username (used when cluster auth is enabled; defaults to configured `admin_user`).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,

    /// Path to the cluster configuration file.
    #[arg(long, default_value = "./ksmith.toml")]
    pub config: PathBuf,
}

/// Validates consumer flags and resolves the [`ConsumerStartMode`].
///
/// Rejects mutually exclusive start flags (`--from-beginning`, `--from-offset`, `--resume`),
/// requires `--group` for `--resume`, rejects `--partition` without `--from-offset`, and
/// defaults `--partition` to `0` when `--from-offset` is set.
///
/// - `args`: parsed CLI arguments for the consumer subcommand.
///
/// # Example
/// ```ignore
/// let mode = resolve_consumer_mode(&args)?;
/// ```
pub fn resolve_consumer_mode(args: &ConsumerArgs) -> anyhow::Result<ConsumerStartMode> {
    let selected_modes = usize::from(args.from_beginning)
        + usize::from(args.from_offset.is_some())
        + usize::from(args.resume);

    if selected_modes > 1 {
        bail!("--from-beginning, --from-offset, and --resume are mutually exclusive");
    }

    if let Some(partition) = args.partition
        && partition < 0
    {
        bail!("--partition must be non-negative");
    }

    if args.partition.is_some() && args.from_offset.is_none() {
        bail!("--partition requires --from-offset");
    }

    if args.resume {
        let Some(group) = args.group.as_deref().map(str::trim).filter(|g| !g.is_empty()) else {
            bail!("--resume requires --group <group>");
        };
        return Ok(ConsumerStartMode::Resume {
            group: group.to_string(),
        });
    }

    if args.group.is_some() {
        bail!("--group can only be used with --resume");
    }

    if let Some(offset) = args.from_offset {
        if offset < 0 {
            bail!("--from-offset must be non-negative");
        }
        let partition = args.partition.unwrap_or(DEFAULT_START_PARTITION);
        return Ok(ConsumerStartMode::Offset { partition, offset });
    }

    if args.from_beginning {
        return Ok(ConsumerStartMode::Beginning);
    }

    Ok(ConsumerStartMode::Latest)
}

/// Formats a reusable `ksmith consumer` CLI invocation without leaking `--password`.
///
/// - `args`: parsed consumer arguments supplying optional limits, auth, and config path.
/// - `topic`: resolved target topic name.
/// - `mode`: resolved starting offset mode.
///
/// # Example
/// ```ignore
/// let cmd = format_consumer_equivalent_command(&args, "events", &ConsumerStartMode::Beginning);
/// assert!(!cmd.contains("--password"));
/// ```
pub fn format_consumer_equivalent_command(
    args: &ConsumerArgs,
    topic: &str,
    mode: &ConsumerStartMode,
) -> String {
    let mut parts = vec![
        "ksmith consumer".to_string(),
        format_cli_token(topic),
    ];

    match mode {
        ConsumerStartMode::Beginning => parts.push("--from-beginning".to_string()),
        ConsumerStartMode::Offset { partition, offset } => {
            parts.push(format!("--from-offset {offset}"));
            parts.push(format!("--partition {partition}"));
        }
        ConsumerStartMode::Resume { group } => {
            parts.push("--resume".to_string());
            parts.push(format!("--group {}", format_cli_token(group)));
        }
        ConsumerStartMode::Latest => {}
    }

    if let Some(limit) = args.limit {
        parts.push(format!("--limit {limit}"));
    }
    if let Some(timeout_secs) = args.timeout_secs {
        parts.push(format!("--timeout-secs {timeout_secs}"));
    }
    if let Some(username) = &args.username {
        parts.push(format!("--username {}", format_cli_token(username)));
    }
    parts.push(format!(
        "--config {}",
        format_cli_token(&args.config.display().to_string())
    ));

    parts.join(" ")
}

/// Execute `ksmith consumer` to stream and print records from a Kafka topic.
///
/// - `args`: parsed CLI arguments for the consumer subcommand.
pub async fn run(args: ConsumerArgs) -> anyhow::Result<()> {
    let interactive_tty = io::stdin().is_terminal() && io::stdout().is_terminal();
    let prompted_topic = args.topic.is_none();
    let topic = resolve_topic(args.topic.as_deref(), interactive_tty)?;
    let mode = resolve_or_prompt_mode(&args, prompted_topic)?;

    if prompted_topic {
        println!(
            "Equivalent command: {}",
            format_consumer_equivalent_command(&args, &topic, &mode)
        );
    }

    let cluster = ClusterConfig::load(&args.config)?;
    let props = build_tail_properties(
        &cluster,
        args.username.as_deref(),
        args.password.as_deref(),
    )?;

    let bootstrap = cluster.bootstrap_servers();
    let mut tail = build_kafka_tail(&bootstrap, &topic, &mode).with_client_properties(props);

    if let Some(limit) = args.limit {
        tail = tail.max_messages(limit);
    }
    if let Some(timeout_secs) = args.timeout_secs {
        tail = tail.timeout(Duration::from_secs(timeout_secs));
    }

    let mut stream = tail.stream().await?;
    while let Some(item) = stream.next().await {
        match item {
            Ok(message) => println!("{}", format_tail_message(&message)),
            Err(TailError::Timeout) => break,
            Err(err) => return Err(err.into()),
        }
    }

    Ok(())
}

fn resolve_topic(topic: Option<&str>, interactive_tty: bool) -> anyhow::Result<String> {
    if let Some(raw) = topic {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            bail!("topic must not be empty");
        }
        return Ok(trimmed.to_string());
    }

    if !interactive_tty {
        bail!("topic is required in non-interactive mode");
    }

    let entered: String = Input::new().with_prompt("Topic").interact_text()?;
    let trimmed = entered.trim();
    if trimmed.is_empty() {
        bail!("topic must not be empty");
    }
    Ok(trimmed.to_string())
}

fn resolve_or_prompt_mode(
    args: &ConsumerArgs,
    prompted_topic: bool,
) -> anyhow::Result<ConsumerStartMode> {
    let has_mode_flags = args.from_beginning
        || args.from_offset.is_some()
        || args.resume
        || args.group.is_some()
        || args.partition.is_some();

    if prompted_topic && !has_mode_flags {
        return prompt_consumer_mode();
    }
    resolve_consumer_mode(args)
}

fn prompt_consumer_mode() -> anyhow::Result<ConsumerStartMode> {
    let choices = [
        (ConsumerModeChoice::Latest, "Latest (only new messages)"),
        (
            ConsumerModeChoice::Beginning,
            "Beginning (from earliest offset)",
        ),
        (
            ConsumerModeChoice::Offset,
            "Offset (specific partition and offset)",
        ),
        (
            ConsumerModeChoice::Resume,
            "Resume (from consumer group committed offsets)",
        ),
    ];
    let labels: Vec<&str> = choices.iter().map(|(_, label)| *label).collect();

    let selection = Select::new()
        .with_prompt("Start offset mode")
        .items(&labels)
        .default(0)
        .interact()?;

    match choices[selection].0 {
        ConsumerModeChoice::Latest => Ok(ConsumerStartMode::Latest),
        ConsumerModeChoice::Beginning => Ok(ConsumerStartMode::Beginning),
        ConsumerModeChoice::Offset => prompt_offset_mode(),
        ConsumerModeChoice::Resume => prompt_resume_mode(),
    }
}

fn prompt_offset_mode() -> anyhow::Result<ConsumerStartMode> {
    let partition: i32 = Input::new()
        .with_prompt("Partition")
        .default(DEFAULT_START_PARTITION)
        .interact_text()?;
    if partition < 0 {
        bail!("partition must be non-negative");
    }

    let offset: i64 = Input::new()
        .with_prompt("Starting offset")
        .default(0)
        .interact_text()?;
    if offset < 0 {
        bail!("offset must be non-negative");
    }

    Ok(ConsumerStartMode::Offset { partition, offset })
}

fn prompt_resume_mode() -> anyhow::Result<ConsumerStartMode> {
    let group: String = Input::new()
        .with_prompt("Consumer group")
        .interact_text()?;
    let trimmed = group.trim();
    if trimmed.is_empty() {
        bail!("consumer group must not be empty");
    }
    Ok(ConsumerStartMode::Resume {
        group: trimmed.to_string(),
    })
}

fn build_kafka_tail(bootstrap: &str, topic: &str, mode: &ConsumerStartMode) -> KafkaTail {
    match mode {
        ConsumerStartMode::Beginning => KafkaTail::from_beginning(bootstrap, topic),
        ConsumerStartMode::Offset { partition, offset } => {
            KafkaTail::from_offset(bootstrap, topic, *partition, *offset)
        }
        ConsumerStartMode::Resume { group } => KafkaTail::from_committed(bootstrap, topic, group),
        ConsumerStartMode::Latest => KafkaTail::latest(bootstrap, topic),
    }
}

fn format_tail_message(message: &TailMessage) -> String {
    let payload = message
        .payload_utf8()
        .map(|text| text.into_owned())
        .unwrap_or_else(|| "<null>".to_string());

    match message.key_utf8() {
        Some(key) => format!(
            "[partition={} offset={} key={}] {}",
            message.partition, message.offset, key, payload
        ),
        None => format!(
            "[partition={} offset={}] {}",
            message.partition, message.offset, payload
        ),
    }
}

fn format_cli_token(value: &str) -> String {
    if !value.is_empty()
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || "-_./:=@,".contains(ch))
    {
        return value.to_string();
    }
    let escaped = value.replace('\'', "'\\''");
    format!("'{escaped}'")
}
