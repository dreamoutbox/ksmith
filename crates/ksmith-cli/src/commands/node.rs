use std::path::PathBuf;

use clap::{Args, Subcommand, ValueEnum};
use ksmith_config::{ClusterConfig, NodeRole};
use ksmith_swarm::{ShellCommandRunner, add_node, remove_node};

use crate::command_echo::CommandEcho;
use crate::prompt::InteractivePrompter;

const DEFAULT_STACK_DIR: &str = "./ksmith-stack";

/// Node roles valid when scaling a running cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum NodeRoleArg {
    /// Add a dedicated Kafka broker node.
    Broker,
    /// Add a dedicated KRaft quorum controller node.
    Controller,
}

impl From<NodeRoleArg> for NodeRole {
    fn from(value: NodeRoleArg) -> Self {
        match value {
            NodeRoleArg::Broker => Self::Broker,
            NodeRoleArg::Controller => Self::Controller,
        }
    }
}

/// Arguments for `ksmith node`.
#[derive(Debug, Args)]
pub struct NodeArgs {
    /// Node operation to perform.
    #[command(subcommand)]
    pub command: NodeCommand,
}

/// Node management subcommands.
#[derive(Debug, Subcommand)]
pub enum NodeCommand {
    /// Add a broker or controller node to the cluster.
    Add(NodeAddArgs),
    /// Remove a broker or controller node from the cluster.
    Remove(NodeRemoveArgs),
}

/// Arguments for `ksmith node add`.
#[derive(Debug, Args)]
pub struct NodeAddArgs {
    /// Hostname or IP address of the node to join (prompted when omitted in a TTY).
    pub host: Option<String>,

    /// Cluster role assigned to the new node (defaults to `broker`).
    #[arg(long, value_enum)]
    pub role: Option<NodeRoleArg>,

    /// Path to `ksmith.toml`.
    #[arg(skip = PathBuf::from(crate::cli::DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,

    /// Directory containing generated Docker Swarm stack files.
    #[arg(long, default_value = DEFAULT_STACK_DIR)]
    pub stack_dir: PathBuf,

    /// Validate topology without running Swarm or KRaft commands.
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,
}

/// Arguments for `ksmith node remove`.
#[derive(Debug, Args)]
pub struct NodeRemoveArgs {
    /// Hostname or IP address of the node to remove (prompted when omitted in a TTY).
    pub host: Option<String>,

    /// Allow removing a controller even if quorum drops below 3 or becomes even.
    #[arg(long, default_value_t = false)]
    pub force: bool,

    /// Path to `ksmith.toml`.
    #[arg(skip = PathBuf::from(crate::cli::DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,

    /// Directory containing generated Docker Swarm stack files.
    #[arg(long, default_value = DEFAULT_STACK_DIR)]
    pub stack_dir: PathBuf,

    /// Validate topology without running Swarm or KRaft commands.
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,
}

/// Execute `ksmith node` add/remove operations against the cluster config and Swarm.
///
/// - `args`: parsed node subcommand (`add` or `remove`) and flags.
///
/// # Example
/// ```no_run
/// # async fn example() -> anyhow::Result<()> {
/// use std::path::PathBuf;
/// use ksmith_cli::commands::node::{NodeAddArgs, NodeArgs, NodeCommand, NodeRoleArg, run};
///
/// run(NodeArgs {
///     command: NodeCommand::Add(NodeAddArgs {
///         host: Some("vps-4".to_string()),
///         role: Some(NodeRoleArg::Broker),
///         config: PathBuf::from("./ksmith.toml"),
///         stack_dir: PathBuf::from("./ksmith-stack"),
///         dry_run: true,
///     }),
/// }).await?;
/// # Ok(())
/// # }
/// ```
pub async fn run(args: NodeArgs) -> anyhow::Result<()> {
    match args.command {
        NodeCommand::Add(add_args) => run_add(add_args).await,
        NodeCommand::Remove(remove_args) => run_remove(remove_args).await,
    }
}

async fn run_add(args: NodeAddArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let host = prompter.require_text(args.host.as_deref(), "node host")?;
    let role_arg = match args.role {
        Some(role) => role,
        None => match prompter.select_index("Node role", &["broker", "controller"], 0)? {
            0 => NodeRoleArg::Broker,
            _ => NodeRoleArg::Controller,
        },
    };
    let role: NodeRole = role_arg.into();

    let mut config = ClusterConfig::load(&args.config)?;
    let runner = ShellCommandRunner;

    add_node(
        &mut config,
        &runner,
        &args.stack_dir,
        &host,
        role,
        args.dry_run,
    )
    .await?;

    if !args.dry_run {
        config.save(&args.config)?;
    }

    println!(
        "{} node '{}' as {}",
        if args.dry_run { "Validated addition of" } else { "Added" },
        host,
        role
    );
    format_node_add_echo(&args, &host, role).print_if_interactive(prompter.is_interactive());
    Ok(())
}

async fn run_remove(args: NodeRemoveArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let host = prompter.require_text(args.host.as_deref(), "node host")?;

    let mut config = ClusterConfig::load(&args.config)?;
    let runner = ShellCommandRunner;

    remove_node(
        &mut config,
        &runner,
        &args.stack_dir,
        &host,
        args.force,
        args.dry_run,
    )
    .await?;

    if !args.dry_run {
        config.save(&args.config)?;
    }

    println!(
        "{} node '{}'",
        if args.dry_run { "Validated removal of" } else { "Removed" },
        host
    );
    format_node_remove_echo(&args, &host).print_if_interactive(prompter.is_interactive());
    Ok(())
}

/// Builds the fully-flagged equivalent `ksmith node add` command.
pub fn format_node_add_echo(args: &NodeAddArgs, host: &str, role: NodeRole) -> CommandEcho {
    CommandEcho::new(&["node", "add"])
        .arg(host)
        .flag("--role", role)
        .path_flag("--config", &args.config)
        .path_flag("--stack-dir", &args.stack_dir)
        .bool_flag("--dry-run", args.dry_run)
}

/// Builds the fully-flagged equivalent `ksmith node remove` command.
pub fn format_node_remove_echo(args: &NodeRemoveArgs, host: &str) -> CommandEcho {
    CommandEcho::new(&["node", "remove"])
        .arg(host)
        .bool_flag("--force", args.force)
        .path_flag("--config", &args.config)
        .path_flag("--stack-dir", &args.stack_dir)
        .bool_flag("--dry-run", args.dry_run)
}
