use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, bail};
use clap::Args;
use ksmith_auth::build_rdkafka_client_config;
use ksmith_config::ClusterConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;

use crate::command_echo::CommandEcho;
use crate::prompt::InteractivePrompter;

const DEFAULT_PRODUCE_TIMEOUT: Duration = Duration::from_secs(30);

/// Input source mode resolved for `ksmith producer`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProducerInputMode {
    /// Produce a single message passed via `--message`.
    OneShot(String),
    /// Read newline-delimited messages from non-interactive stdin.
    StdinPipe,
    /// Prompt interactively for lines in a terminal until `:quit` or Ctrl-D.
    Repl,
}

/// Arguments for `ksmith producer`.
#[derive(Debug, Args)]
pub struct ProducerArgs {
    /// Target Kafka topic name (prompted interactively when omitted in a TTY).
    pub topic: Option<String>,

    /// Single message payload to produce in one-shot mode.
    #[arg(long)]
    pub message: Option<String>,

    /// Optional message key attached to produced records.
    #[arg(long)]
    pub key: Option<String>,

    /// Optional explicit target partition index.
    #[arg(long)]
    pub partition: Option<i32>,

    /// SASL username (used when cluster auth is enabled; defaults to configured `admin_user`).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,

    /// Path to the cluster configuration file.
    #[arg(skip = PathBuf::from(crate::cli::DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,
}

/// Resolves how `ksmith producer` should acquire message payloads.
///
/// - `message`: optional `--message` CLI payload override.
/// - `stdin_is_tty`: whether standard input is connected to an interactive terminal.
///
/// # Example
/// ```ignore
/// let mode = resolve_input_mode(Some("hello"), true);
/// assert_eq!(mode, ProducerInputMode::OneShot("hello".to_string()));
/// ```
pub fn resolve_input_mode(message: Option<&str>, stdin_is_tty: bool) -> ProducerInputMode {
    if let Some(payload) = message {
        return ProducerInputMode::OneShot(payload.to_string());
    }
    if !stdin_is_tty {
        return ProducerInputMode::StdinPipe;
    }
    ProducerInputMode::Repl
}

/// Formats a reusable `ksmith producer` CLI invocation without leaking `--password`.
///
/// - `args`: parsed producer arguments supplying optional flags and config path.
/// - `topic`: resolved target topic name.
///
/// # Example
/// ```ignore
/// let cmd = format_producer_equivalent_command(&args, "events");
/// assert!(!cmd.contains("--password"));
/// ```
pub fn format_producer_equivalent_command(args: &ProducerArgs, topic: &str) -> String {
    CommandEcho::new(&["producer"])
        .arg(topic)
        .path_flag("--config", &args.config)
        .optional_flag("--message", args.message.as_deref())
        .optional_flag("--key", args.key.as_deref())
        .optional_flag("--partition", args.partition)
        .optional_flag("--username", args.username.as_deref())
        .render()
}

/// Execute `ksmith producer` to send messages in one-shot, stdin-pipe, or REPL mode.
///
/// - `args`: parsed CLI arguments for the producer subcommand.
pub async fn run(args: ProducerArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let topic = prompter.require_text(args.topic.as_deref(), "topic")?;

    if let Some(partition) = args.partition
        && partition < 0
    {
        bail!("--partition must be non-negative");
    }

    let cluster = ClusterConfig::load(&args.config)?;
    let client_config = build_rdkafka_client_config(
        &cluster,
        args.username.as_deref(),
        args.password.as_deref(),
    )?;
    let producer: FutureProducer = client_config
        .create()
        .context("failed to create Kafka producer")?;

    let mode = resolve_input_mode(args.message.as_deref(), prompter.is_interactive());
    match mode {
        ProducerInputMode::OneShot(payload) => {
            send_message(
                &producer,
                &topic,
                args.key.as_deref(),
                args.partition,
                &payload,
            )
            .await?;
        }
        ProducerInputMode::StdinPipe => {
            run_stdin_pipe(&producer, &topic, args.key.as_deref(), args.partition).await?;
        }
        ProducerInputMode::Repl => {
            run_repl(&producer, &topic, args.key.as_deref(), args.partition).await?;
        }
    }

    println!(
        "Equivalent command: {}",
        format_producer_equivalent_command(&args, &topic)
    );
    Ok(())
}

async fn run_stdin_pipe(
    producer: &FutureProducer,
    topic: &str,
    key: Option<&str>,
    partition: Option<i32>,
) -> anyhow::Result<()> {
    let stdin = io::stdin();
    for line_result in stdin.lock().lines() {
        let line = line_result.context("failed reading message line from stdin")?;
        if line.trim().is_empty() {
            continue;
        }
        send_message(producer, topic, key, partition, &line).await?;
    }
    Ok(())
}

async fn run_repl(
    producer: &FutureProducer,
    topic: &str,
    key: Option<&str>,
    partition: Option<i32>,
) -> anyhow::Result<()> {
    println!("Producing to '{topic}' (type message lines, ':quit' or Ctrl-D to exit)");
    let stdin = io::stdin();
    let mut line = String::new();

    loop {
        print!("> ");
        io::stdout().flush()?;
        line.clear();

        let bytes = stdin
            .read_line(&mut line)
            .context("failed reading message line from terminal")?;
        if bytes == 0 {
            println!();
            break;
        }

        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed == ":quit" {
            break;
        }
        if trimmed.trim().is_empty() {
            continue;
        }

        send_message(producer, topic, key, partition, trimmed).await?;
    }

    Ok(())
}

async fn send_message(
    producer: &FutureProducer,
    topic: &str,
    key: Option<&str>,
    partition: Option<i32>,
    payload: &str,
) -> anyhow::Result<()> {
    let mut record = FutureRecord::to(topic).payload(payload);
    if let Some(record_key) = key {
        record = record.key(record_key);
    }
    if let Some(target_partition) = partition {
        record = record.partition(target_partition);
    }

    let (delivered_partition, delivered_offset) = producer
        .send(record, Timeout::After(DEFAULT_PRODUCE_TIMEOUT))
        .await
        .map_err(|(err, _)| anyhow::anyhow!("failed to produce message to '{topic}': {err}"))?;

    println!(
        "Delivered to topic='{topic}' partition={delivered_partition} offset={delivered_offset}"
    );
    Ok(())
}
