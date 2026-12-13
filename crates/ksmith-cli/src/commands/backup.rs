use std::path::PathBuf;

use anyhow::bail;
use clap::{Args, Subcommand, ValueEnum};
use ksmith_backup::{
    BackupDetails, BackupScope, BackupSummary, RestoreOptions, RestoreReport, build_operator,
    create_backup, get_backup, list_backups, restore_backup,
};
use ksmith_config::ClusterConfig;

use crate::cli::DEFAULT_CONFIG_PATH;
use crate::command_echo::CommandEcho;
use crate::prompt::InteractivePrompter;

const LIST_COLUMN_COUNT: usize = 6;
const LIST_COLUMN_GAP: &str = "  ";
const LIST_HEADERS: [&str; LIST_COLUMN_COUNT] = [
    "NAME",
    "CREATED_AT",
    "SCOPE",
    "TOPICS",
    "MESSAGES",
    "BYTES",
];

/// Backup scope selector for `ksmith backup create --scope`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BackupScopeArg {
    /// Back up all user topics and cluster configuration.
    Full,
    /// Back up a single named topic and cluster configuration.
    Topic,
}

/// Arguments for `ksmith backup`.
#[derive(Debug, Args)]
pub struct BackupArgs {
    /// Backup operation to perform.
    #[command(subcommand)]
    pub command: BackupCommand,
}

/// Backup and restore subcommands.
#[derive(Debug, Subcommand)]
pub enum BackupCommand {
    /// Create a full or per-topic backup bundle.
    Create(CreateBackupArgs),
    /// List available backup bundles.
    List(ListBackupsArgs),
    /// Show metadata and size of a backup bundle.
    Get(GetBackupArgs),
    /// Restore topics and messages from a backup bundle.
    Restore(RestoreBackupArgs),
}

/// Arguments for `ksmith backup create`.
#[derive(Debug, Args)]
pub struct CreateBackupArgs {
    /// Optional backup bundle name (defaults to `<timestamp>-<scope>`).
    pub name: Option<String>,

    /// Backup scope (`full` or `topic`).
    #[arg(long, value_enum)]
    pub scope: Option<BackupScopeArg>,

    /// Topic name to back up when `--scope topic` is used.
    #[arg(long)]
    pub topic: Option<String>,

    /// Also capture committed consumer-group offsets for backed-up topics.
    #[arg(long, default_value_t = false)]
    pub include_offsets: bool,

    /// Disable interactive prompts (suitable for cron/automation).
    #[arg(long, default_value_t = false)]
    pub non_interactive: bool,

    /// SASL username (used when cluster auth is enabled; defaults to configured admin_user).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,

    /// Path to the cluster configuration file.
    #[arg(skip = PathBuf::from(DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,
}

/// Arguments for `ksmith backup list`.
#[derive(Debug, Args)]
pub struct ListBackupsArgs {
    /// Emit backup summaries as pretty-printed JSON.
    #[arg(long, default_value_t = false)]
    pub json: bool,

    /// Path to the cluster configuration file.
    #[arg(skip = PathBuf::from(DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,
}

/// Arguments for `ksmith backup get`.
#[derive(Debug, Args)]
pub struct GetBackupArgs {
    /// Backup bundle name to inspect (prompted when omitted in a TTY).
    pub name: Option<String>,

    /// Emit full backup details as pretty-printed JSON.
    #[arg(long, default_value_t = false)]
    pub json: bool,

    /// Path to the cluster configuration file.
    #[arg(skip = PathBuf::from(DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,
}

/// Arguments for `ksmith backup restore`.
#[derive(Debug, Args)]
pub struct RestoreBackupArgs {
    /// Backup bundle name to restore (prompted when omitted in a TTY).
    pub name: Option<String>,

    /// Restore only the specified topic from the bundle.
    #[arg(long)]
    pub topic: Option<String>,

    /// Skip topics that already exist on the cluster instead of failing.
    #[arg(long, default_value_t = false)]
    pub skip_existing: bool,

    /// Opt in to restoring recorded consumer-group offsets (disabled by default).
    #[arg(long, default_value_t = false)]
    pub restore_offsets: bool,

    /// Emit the restore summary as pretty-printed JSON.
    #[arg(long, default_value_t = false)]
    pub json: bool,

    /// SASL username (used when cluster auth is enabled; defaults to configured admin_user).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,

    /// Path to the cluster configuration file.
    #[arg(skip = PathBuf::from(DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,
}

/// Execute `ksmith backup` by dispatching `create`, `list`, `get`, or `restore`.
///
/// - `args`: parsed CLI arguments for the backup subcommand.
///
/// # Example
/// ```no_run
/// # async fn example() -> anyhow::Result<()> {
/// use std::path::PathBuf;
/// use ksmith_cli::commands::backup::{BackupArgs, BackupCommand, ListBackupsArgs, run};
///
/// run(BackupArgs {
///     command: BackupCommand::List(ListBackupsArgs {
///         json: false,
///         config: PathBuf::from("./ksmith.toml"),
///     }),
/// }).await?;
/// # Ok(())
/// # }
/// ```
pub async fn run(args: BackupArgs) -> anyhow::Result<()> {
    match args.command {
        BackupCommand::Create(create_args) => run_create(create_args).await,
        BackupCommand::List(list_args) => run_list(list_args).await,
        BackupCommand::Get(get_args) => run_get(get_args).await,
        BackupCommand::Restore(restore_args) => run_restore(restore_args).await,
    }
}

async fn run_create(args: CreateBackupArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::with_interactive(
        !args.non_interactive && crate::prompt::is_interactive_tty(),
    );

    let (scope, _) = resolve_scope(args.scope, args.topic.as_deref(), &prompter)?;
    let cluster = ClusterConfig::load(&args.config)?;
    let op = build_operator(&cluster.backup)?;

    let summary = create_backup(
        &cluster,
        &op,
        args.name.as_deref(),
        scope.clone(),
        args.username.as_deref(),
        args.password.as_deref(),
        args.include_offsets,
    )
    .await?;

    println!(
        "Created backup '{}' (scope={}, topics={}, messages={}, bytes={})",
        summary.name,
        summary.scope,
        summary.topic_count,
        summary.total_messages,
        summary.total_bytes
    );

    format_create_echo(&args, &scope, &summary.name)
        .print_if_interactive(prompter.is_interactive());

    Ok(())
}

async fn run_list(args: ListBackupsArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let cluster = ClusterConfig::load(&args.config)?;
    let op = build_operator(&cluster.backup)?;
    let summaries = list_backups(&op).await?;

    if args.json {
        println!("{}", serde_json::to_string_pretty(&summaries)?);
        return Ok(());
    }

    if summaries.is_empty() {
        println!("No backups found");
    } else {
        println!("{}", format_summaries_table(&summaries));
    }

    format_list_echo(&args).print_if_interactive(prompter.is_interactive());
    Ok(())
}

async fn run_get(args: GetBackupArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let name = prompter.require_text(args.name.as_deref(), "backup name")?;
    let cluster = ClusterConfig::load(&args.config)?;
    let op = build_operator(&cluster.backup)?;
    let details = get_backup(&op, &name).await?;

    if args.json {
        println!("{}", serde_json::to_string_pretty(&details)?);
        return Ok(());
    }

    println!("{}", format_backup_details(&details));
    format_get_echo(&args, &name).print_if_interactive(prompter.is_interactive());
    Ok(())
}

async fn run_restore(args: RestoreBackupArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let prechecked_name = if args.name.is_some() || !prompter.is_interactive() {
        Some(prompter.require_text(args.name.as_deref(), "backup name")?)
    } else {
        None
    };
    let cluster = ClusterConfig::load(&args.config)?;
    let op = build_operator(&cluster.backup)?;
    let name = match prechecked_name {
        Some(name) => name,
        None => {
            let summaries = list_backups(&op).await?;
            prompt_restore_backup_name(&summaries, &prompter)?
        }
    };
    let options = RestoreOptions {
        backup_name: name.clone(),
        topic_filter: args.topic.clone(),
        skip_existing: args.skip_existing,
        restore_offsets: args.restore_offsets,
    };

    let report = restore_backup(
        &cluster,
        &op,
        &options,
        args.username.as_deref(),
        args.password.as_deref(),
    )
    .await?;

    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    println!("{}", format_restore_report(&report));
    format_restore_echo(&args, &name).print_if_interactive(prompter.is_interactive());
    Ok(())
}

fn format_restore_report(report: &RestoreReport) -> String {
    let created = if report.topics_created.is_empty() {
        "(none)".to_string()
    } else {
        report.topics_created.join(", ")
    };
    let skipped = if report.topics_skipped.is_empty() {
        "(none)".to_string()
    } else {
        report.topics_skipped.join(", ")
    };

    [
        format!("Restored backup: {}", report.backup_name),
        format!("Topics created: {created}"),
        format!("Topics skipped: {skipped}"),
        format!("Messages replayed: {}", report.messages_replayed),
        format!("Offsets restored: {}", report.offsets_restored),
    ]
    .join("\n")
}

fn resolve_scope(
    scope_arg: Option<BackupScopeArg>,
    topic_arg: Option<&str>,
    prompter: &InteractivePrompter,
) -> anyhow::Result<(BackupScope, bool)> {
    match (scope_arg, topic_arg) {
        (Some(BackupScopeArg::Full), Some(_)) => {
            bail!("--topic cannot be used with --scope full");
        }
        (Some(BackupScopeArg::Full), None) => Ok((BackupScope::Full, false)),
        (Some(BackupScopeArg::Topic), Some(topic)) => {
            Ok((BackupScope::Topic(require_topic(topic)?), false))
        }
        (Some(BackupScopeArg::Topic), None) => {
            let topic = prompter.require_text(None, "Topic name to back up")?;
            Ok((BackupScope::Topic(topic), true))
        }
        (None, Some(topic)) => Ok((BackupScope::Topic(require_topic(topic)?), false)),
        (None, None) => {
            if !prompter.is_interactive() {
                return Ok((BackupScope::Full, false));
            }
            prompt_scope_interactive(prompter)
        }
    }
}

const CUSTOM_BACKUP_OPTION: &str = "Enter custom backup name...";

/// Formats newest-first backup summaries for interactive selection, appending a custom-name entry.
///
/// - `summaries`: backup summaries ordered newest first.
///
/// # Example
/// ```
/// use chrono::{TimeZone, Utc};
/// use ksmith_backup::{BackupScope, BackupSummary};
/// use ksmith_cli::commands::backup::format_backup_selection_items;
///
/// let items = format_backup_selection_items(&[BackupSummary {
///     name: "20261213T040402Z-full".to_string(),
///     created_at: Utc.with_ymd_and_hms(2026, 12, 13, 4, 4, 2).unwrap(),
///     scope: BackupScope::Full,
///     topic_count: 1,
///     total_messages: 5,
///     total_bytes: 128,
/// }]);
/// assert_eq!(items.len(), 2);
/// assert!(items[0].starts_with("20261213T040402Z-full  2026-12-13T04:04:02"));
/// ```
pub fn format_backup_selection_items(summaries: &[BackupSummary]) -> Vec<String> {
    let mut items: Vec<String> = summaries
        .iter()
        .map(|summary| format!("{}  {}", summary.name, summary.created_at.to_rfc3339()))
        .collect();
    items.push(CUSTOM_BACKUP_OPTION.to_string());
    items
}

fn prompt_restore_backup_name(
    summaries: &[BackupSummary],
    prompter: &InteractivePrompter,
) -> anyhow::Result<String> {
    if summaries.is_empty() {
        return prompter.require_text(None, "backup name");
    }

    let items = format_backup_selection_items(summaries);
    let item_refs: Vec<&str> = items.iter().map(String::as_str).collect();
    let selection = prompter.select_index("backup name", &item_refs, 0)?;

    if selection < summaries.len() {
        return Ok(summaries[selection].name.clone());
    }

    prompter.require_text(None, "backup name")
}

fn require_topic(topic: &str) -> anyhow::Result<String> {
    if topic.trim().is_empty() {
        bail!("--topic must not be empty");
    }
    Ok(topic.to_string())
}

fn prompt_scope_interactive(prompter: &InteractivePrompter) -> anyhow::Result<(BackupScope, bool)> {
    let choices = ["full (all user topics)", "topic (single topic)"];
    let selection = prompter.select_index("Select backup scope", &choices, 0)?;

    if selection == 0 {
        return Ok((BackupScope::Full, true));
    }

    let topic = prompter.require_text(None, "Topic name to back up")?;
    Ok((BackupScope::Topic(topic), true))
}

/// Builds the fully-flagged equivalent `ksmith backup create` command.
pub fn format_create_echo(
    args: &CreateBackupArgs,
    scope: &BackupScope,
    created_name: &str,
) -> CommandEcho {
    let mut echo = CommandEcho::new(&["backup", "create"]);
    if args.name.is_some() {
        echo = echo.arg(created_name);
    }

    match scope {
        BackupScope::Full => echo = echo.flag("--scope", "full"),
        BackupScope::Topic(topic) => {
            echo = echo.flag("--scope", "topic").flag("--topic", topic);
        }
    }

    echo.bool_flag("--include-offsets", args.include_offsets)
        .optional_flag("--username", args.username.as_deref())
        .bool_flag("--non-interactive", true)
        .path_flag("--config", &args.config)
}

/// Builds the fully-flagged equivalent `ksmith backup list` command.
pub fn format_list_echo(args: &ListBackupsArgs) -> CommandEcho {
    CommandEcho::new(&["backup", "list"])
        .bool_flag("--json", args.json)
        .path_flag("--config", &args.config)
}

/// Builds the fully-flagged equivalent `ksmith backup get` command.
pub fn format_get_echo(args: &GetBackupArgs, name: &str) -> CommandEcho {
    CommandEcho::new(&["backup", "get"])
        .arg(name)
        .bool_flag("--json", args.json)
        .path_flag("--config", &args.config)
}

/// Builds the fully-flagged equivalent `ksmith backup restore` command.
pub fn format_restore_echo(args: &RestoreBackupArgs, name: &str) -> CommandEcho {
    CommandEcho::new(&["backup", "restore"])
        .arg(name)
        .optional_flag("--topic", args.topic.as_deref())
        .bool_flag("--skip-existing", args.skip_existing)
        .bool_flag("--restore-offsets", args.restore_offsets)
        .bool_flag("--json", args.json)
        .optional_flag("--username", args.username.as_deref())
        .path_flag("--config", &args.config)
}

fn format_summaries_table(summaries: &[BackupSummary]) -> String {
    let header_cells: [String; LIST_COLUMN_COUNT] = LIST_HEADERS.map(str::to_string);
    let mut widths: [usize; LIST_COLUMN_COUNT] = header_cells.each_ref().map(String::len);
    let rows: Vec<[String; LIST_COLUMN_COUNT]> = summaries.iter().map(summary_row_cells).collect();

    for row in &rows {
        for (index, cell) in row.iter().enumerate() {
            widths[index] = widths[index].max(cell.len());
        }
    }

    let mut lines = Vec::with_capacity(rows.len() + 1);
    lines.push(format_table_line(&header_cells, &widths));
    for row in &rows {
        lines.push(format_table_line(row, &widths));
    }
    lines.join("\n")
}

fn summary_row_cells(summary: &BackupSummary) -> [String; LIST_COLUMN_COUNT] {
    [
        summary.name.clone(),
        summary.created_at.to_rfc3339(),
        summary.scope.to_string(),
        summary.topic_count.to_string(),
        summary.total_messages.to_string(),
        summary.total_bytes.to_string(),
    ]
}

fn format_table_line(
    cells: &[String; LIST_COLUMN_COUNT],
    widths: &[usize; LIST_COLUMN_COUNT],
) -> String {
    let mut parts = Vec::with_capacity(LIST_COLUMN_COUNT);
    for (index, cell) in cells.iter().enumerate() {
        if index + 1 == LIST_COLUMN_COUNT {
            parts.push(cell.clone());
        } else {
            parts.push(format!("{cell:<width$}", width = widths[index]));
        }
    }
    parts.join(LIST_COLUMN_GAP)
}

fn format_backup_details(details: &BackupDetails) -> String {
    let meta = &details.metadata;
    let users = if meta.scram_users.is_empty() {
        "(none)".to_string()
    } else {
        meta.scram_users.join(", ")
    };
    let offsets = match &meta.consumer_group_offsets {
        Some(entries) => entries.len().to_string(),
        None => "not captured".to_string(),
    };

    let mut lines = vec![
        format!("Backup: {}", meta.name),
        format!("Schema: {}", meta.schema_version),
        format!("Created: {}", meta.created_at.to_rfc3339()),
        format!("Scope: {}", meta.scope),
        format!("Cluster ID: {}", meta.cluster_id),
        format!("Brokers: {}", meta.broker_count),
        format!("Messages: {}", details.total_messages),
        format!("Bytes: {}", details.total_bytes),
        format!("SCRAM users: {users}"),
        format!("Consumer group offsets: {offsets}"),
    ];

    if meta.topics.is_empty() {
        lines.push("Topics: (none)".to_string());
        return lines.join("\n");
    }

    lines.push("Topics:".to_string());
    for topic in &meta.topics {
        let topic_messages: u64 = topic
            .partition_files
            .iter()
            .map(|file| file.message_count)
            .sum();
        let topic_bytes: u64 = topic.partition_files.iter().map(|file| file.bytes).sum();
        lines.push(format!(
            "  - {} (partitions={}, rf={}, messages={}, bytes={})",
            topic.name, topic.partitions, topic.replication_factor, topic_messages, topic_bytes
        ));
    }

    lines.join("\n")
}
