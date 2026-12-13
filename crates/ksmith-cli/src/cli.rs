use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::commands::{
    auth::{AuthArgs, AuthCommand},
    autocomplete::AutocompleteArgs,
    backup::{BackupArgs, BackupCommand},
    consumer::ConsumerArgs,
    init::InitArgs,
    messages::MessagesArgs,
    node::{NodeArgs, NodeCommand},
    partitions::{PartitionsArgs, PartitionsCommand},
    producer::ProducerArgs,
    topic::{TopicArgs, TopicCommand},
};

/// Default path to the cluster configuration file.
pub const DEFAULT_CONFIG_PATH: &str = "./ksmith.toml";

/// Top-level CLI parser for ksmith.
///
/// Accepts `--config <path>` before or after any subcommand so shell aliases can pin a cluster
/// configuration file (similar to `docker compose -f <file> <subcommand>`).
///
/// # Example
/// ```
/// use clap::Parser;
/// use ksmith_cli::cli::Cli;
///
/// let parsed = Cli::parse_from([
///     "ksmith",
///     "--config",
///     "./dev/workspace/ksmith.toml",
///     "backup",
///     "list",
/// ]);
/// assert_eq!(parsed.config.to_string_lossy(), "./dev/workspace/ksmith.toml");
/// ```
#[derive(Debug, Parser)]
#[command(
    name = "ksmith",
    version,
    about = "Deploy and manage KRaft-mode Kafka clusters on Docker Swarm"
)]
pub struct Cli {
    /// Path to the cluster configuration file.
    #[arg(
        long,
        global = true,
        env = "KSMITH_CONFIG_PATH",
        default_value = DEFAULT_CONFIG_PATH,
        overrides_with = "config"
    )]
    pub config: PathBuf,

    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: RootCommand,
}

impl Cli {
    /// Consumes the parsed CLI and propagates the resolved global `--config` path into the target subcommand.
    ///
    /// # Example
    /// ```
    /// use clap::Parser;
    /// use ksmith_cli::cli::{Cli, RootCommand};
    /// use ksmith_cli::commands::backup::BackupCommand;
    ///
    /// let parsed = Cli::parse_from([
    ///     "ksmith",
    ///     "--config",
    ///     "./custom.toml",
    ///     "backup",
    ///     "list",
    /// ]);
    /// let RootCommand::Backup(backup) = parsed.into_command() else {
    ///     panic!("expected backup command");
    /// };
    /// let BackupCommand::List(list) = backup.command else {
    ///     panic!("expected backup list");
    /// };
    /// assert_eq!(list.config.to_string_lossy(), "./custom.toml");
    /// ```
    pub fn into_command(mut self) -> RootCommand {
        apply_config_to_command(&mut self.command, self.config);
        self.command
    }
}

fn apply_config_to_command(command: &mut RootCommand, config: PathBuf) {
    match command {
        RootCommand::Init(args) => args.config = config,
        RootCommand::Node(args) => match &mut args.command {
            NodeCommand::Add(inner) => inner.config = config,
            NodeCommand::Remove(inner) => inner.config = config,
        },
        RootCommand::Topic(args) => match &mut args.command {
            TopicCommand::Create(inner) => inner.config = config,
            TopicCommand::List(inner) => inner.config = config,
            TopicCommand::Get(inner) => inner.config = config,
            TopicCommand::Delete(inner) => inner.config = config,
        },
        RootCommand::Partitions(args) => match &mut args.command {
            PartitionsCommand::Get(inner) => inner.config = config,
        },
        RootCommand::Auth(args) => match &mut args.command {
            AuthCommand::AddUser(inner) | AuthCommand::RotateUser(inner) => inner.config = config,
            AuthCommand::ListUsers(inner) => inner.config = config,
        },
        RootCommand::Producer(args) => args.config = config,
        RootCommand::Consumer(args) => args.config = config,
        RootCommand::Messages(args) => args.config = config,
        RootCommand::Backup(args) => match &mut args.command {
            BackupCommand::Create(inner) => inner.config = config,
            BackupCommand::List(inner) => inner.config = config,
            BackupCommand::Get(inner) => inner.config = config,
            BackupCommand::Restore(inner) => inner.config = config,
        },
        RootCommand::Autocomplete(_) => {}
    }
}

/// Top-level subcommands supported by ksmith.
#[derive(Debug, Subcommand)]
pub enum RootCommand {
    /// Initialize cluster configuration and deploy Kafka onto Docker Swarm.
    Init(InitArgs),
    /// Add or remove cluster nodes.
    Node(NodeArgs),
    /// Manage Kafka topics.
    Topic(TopicArgs),
    /// Inspect topic partitions.
    Partitions(PartitionsArgs),
    /// Manage SASL_SSL SCRAM users and certificates.
    Auth(AuthArgs),
    /// Produce messages to a Kafka topic.
    Producer(ProducerArgs),
    /// Consume messages from a Kafka topic.
    Consumer(ConsumerArgs),
    /// Inspect messages in a topic without committing offsets.
    Messages(MessagesArgs),
    /// Create, list, inspect, and restore cluster/topic backups.
    Backup(BackupArgs),
    /// Generate shell completion scripts for ksmith.
    Autocomplete(AutocompleteArgs),
}
