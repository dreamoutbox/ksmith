use std::path::PathBuf;

use clap::{Args, Subcommand};
use ksmith_admin::{KafkaAdmin, format_partitions_table};
use ksmith_auth::build_rdkafka_client_config;
use ksmith_config::ClusterConfig;

use crate::command_echo::CommandEcho;
use crate::prompt::InteractivePrompter;

/// Arguments for `ksmith partitions`.
#[derive(Debug, Args)]
pub struct PartitionsArgs {
    /// Partition operation to perform.
    #[command(subcommand)]
    pub command: PartitionsCommand,
}

/// Partition inspection subcommands.
#[derive(Debug, Subcommand)]
pub enum PartitionsCommand {
    /// Show partition leaders, replicas, ISR, and watermarks.
    Get(GetPartitionsArgs),
}

/// Arguments for `ksmith partitions get`.
#[derive(Debug, Args)]
pub struct GetPartitionsArgs {
    /// Name of the topic whose partitions to inspect (prompted when omitted in a TTY).
    pub name: Option<String>,

    /// Emit partition details as pretty-printed JSON.
    #[arg(long, default_value_t = false)]
    pub json: bool,

    /// Path to the cluster configuration file.
    #[arg(skip = PathBuf::from(crate::cli::DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,

    /// SASL username (used when cluster auth is enabled; defaults to configured admin_user).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,
}

/// Execute `ksmith partitions` by inspecting partition metadata and watermarks.
///
/// - `args`: parsed CLI arguments for the partitions subcommand.
///
/// # Example
/// ```no_run
/// # async fn example() -> anyhow::Result<()> {
/// use std::path::PathBuf;
/// use ksmith_cli::commands::partitions::{
///     GetPartitionsArgs, PartitionsArgs, PartitionsCommand, run,
/// };
///
/// run(PartitionsArgs {
///     command: PartitionsCommand::Get(GetPartitionsArgs {
///         name: Some("events".to_string()),
///         json: false,
///         config: PathBuf::from("./ksmith.toml"),
///         username: None,
///         password: None,
///     }),
/// }).await?;
/// # Ok(())
/// # }
/// ```
pub async fn run(args: PartitionsArgs) -> anyhow::Result<()> {
    match args.command {
        PartitionsCommand::Get(get_args) => run_get(get_args).await,
    }
}

async fn run_get(args: GetPartitionsArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let name = prompter.require_text(args.name.as_deref(), "topic name")?;

    let cluster = ClusterConfig::load(&args.config)?;
    let client_cfg = build_rdkafka_client_config(
        &cluster,
        args.username.as_deref(),
        args.password.as_deref(),
    )?;
    let admin = KafkaAdmin::from_client_config(client_cfg)?;
    let partitions = admin.get_partitions(&name).await?;

    if args.json {
        println!("{}", serde_json::to_string_pretty(&partitions)?);
    } else {
        println!("{}", format_partitions_table(&name, &partitions));
    }

    format_partitions_get_echo(&args, &name)
        .print_if_interactive(prompter.is_interactive() && !args.json);
    Ok(())
}

/// Builds the fully-flagged equivalent `ksmith partitions get` command.
pub fn format_partitions_get_echo(args: &GetPartitionsArgs, name: &str) -> CommandEcho {
    CommandEcho::new(&["partitions", "get"])
        .arg(name)
        .bool_flag("--json", args.json)
        .optional_flag("--username", args.username.as_deref())
        .path_flag("--config", &args.config)
}
