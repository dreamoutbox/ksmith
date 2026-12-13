use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::bail;
use clap::{Args, Subcommand};
use ksmith_admin::{
    KafkaAdmin, TopicDescription, TopicSpec, format_partitions_table, resolve_topic_defaults,
};
use ksmith_auth::build_rdkafka_client_config;
use ksmith_config::ClusterConfig;

/// Arguments for `ksmith topic`.
#[derive(Debug, Args)]
pub struct TopicArgs {
    /// Topic operation to perform.
    #[command(subcommand)]
    pub command: TopicCommand,
}

/// Topic management subcommands.
#[derive(Debug, Subcommand)]
pub enum TopicCommand {
    /// Create a topic.
    Create(CreateTopicArgs),
    /// Describe a topic.
    Get(GetTopicArgs),
    /// Delete a topic.
    Delete(DeleteTopicArgs),
}

/// Arguments for `ksmith topic create`.
#[derive(Debug, Args)]
pub struct CreateTopicArgs {
    /// Name of the topic to create.
    pub name: String,

    /// Number of partitions (defaults to cluster config or 1 on single-broker clusters).
    #[arg(long)]
    pub partitions: Option<i32>,

    /// Replication factor (defaults to cluster config or 1 on single-broker clusters).
    #[arg(long)]
    pub replication_factor: Option<i32>,

    /// Topic configuration override in `KEY=VALUE` format (repeatable).
    #[arg(long = "config-entry", value_name = "K=V")]
    pub config_entries: Vec<String>,

    /// Path to the cluster configuration file.
    #[arg(long, default_value = "./ksmith.toml")]
    pub config: PathBuf,

    /// SASL username (used when cluster auth is enabled; defaults to configured admin_user).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,
}

/// Arguments for `ksmith topic get`.
#[derive(Debug, Args)]
pub struct GetTopicArgs {
    /// Name of the topic to describe.
    pub name: String,

    /// Emit topic description as pretty-printed JSON.
    #[arg(long, default_value_t = false)]
    pub json: bool,

    /// Path to the cluster configuration file.
    #[arg(long, default_value = "./ksmith.toml")]
    pub config: PathBuf,

    /// SASL username (used when cluster auth is enabled; defaults to configured admin_user).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,
}

/// Arguments for `ksmith topic delete`.
#[derive(Debug, Args)]
pub struct DeleteTopicArgs {
    /// Name of the topic to delete.
    pub name: String,

    /// Path to the cluster configuration file.
    #[arg(long, default_value = "./ksmith.toml")]
    pub config: PathBuf,

    /// SASL username (used when cluster auth is enabled; defaults to configured admin_user).
    #[arg(long)]
    pub username: Option<String>,

    /// SASL password (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub password: Option<String>,
}

/// Execute `ksmith topic` by dispatching the requested topic subcommand.
///
/// - `args`: parsed CLI arguments for the topic subcommand.
///
/// # Example
/// ```no_run
/// # async fn example() -> anyhow::Result<()> {
/// use std::path::PathBuf;
/// use ksmith_cli::commands::topic::{DeleteTopicArgs, TopicArgs, TopicCommand, run};
///
/// run(TopicArgs {
///     command: TopicCommand::Delete(DeleteTopicArgs {
///         name: "events".to_string(),
///         config: PathBuf::from("./ksmith.toml"),
///         username: None,
///         password: None,
///     }),
/// }).await?;
/// # Ok(())
/// # }
/// ```
pub async fn run(args: TopicArgs) -> anyhow::Result<()> {
    match args.command {
        TopicCommand::Create(create_args) => run_create(create_args).await,
        TopicCommand::Get(get_args) => run_get(get_args).await,
        TopicCommand::Delete(delete_args) => run_delete(delete_args).await,
    }
}

fn load_cluster_and_admin(
    config_path: &Path,
    username: Option<&str>,
    password: Option<&str>,
) -> anyhow::Result<(ClusterConfig, KafkaAdmin)> {
    let cluster = ClusterConfig::load(config_path)?;
    let client_cfg = build_rdkafka_client_config(&cluster, username, password)?;
    let admin = KafkaAdmin::from_client_config(client_cfg)?;
    Ok((cluster, admin))
}

fn parse_config_entries(entries: &[String]) -> anyhow::Result<BTreeMap<String, String>> {
    let mut configs = BTreeMap::new();
    for entry in entries {
        let Some((key, value)) = entry.split_once('=') else {
            bail!("invalid config entry '{entry}'; expected KEY=VALUE");
        };
        if key.trim().is_empty() {
            bail!("invalid config entry '{entry}'; key must not be empty");
        }
        configs.insert(key.to_string(), value.to_string());
    }
    Ok(configs)
}

fn format_topic_description(desc: &TopicDescription) -> String {
    let mut output = format_partitions_table(&desc.name, &desc.partitions);
    if desc.configs.is_empty() {
        return output;
    }

    output.push_str("\n\nConfigs:");
    for (key, value) in &desc.configs {
        output.push_str(&format!("\n  {key} = {value}"));
    }
    output
}

async fn run_create(args: CreateTopicArgs) -> anyhow::Result<()> {
    let (cluster, admin) = load_cluster_and_admin(
        &args.config,
        args.username.as_deref(),
        args.password.as_deref(),
    )?;
    let configs = parse_config_entries(&args.config_entries)?;
    let (partitions, replication_factor) =
        resolve_topic_defaults(&cluster, args.partitions, args.replication_factor);

    let spec = TopicSpec {
        name: args.name,
        partitions,
        replication_factor,
        configs,
    };

    admin.create_topic(&spec).await?;
    println!(
        "Created topic '{}' (partitions={}, replication_factor={})",
        spec.name, spec.partitions, spec.replication_factor
    );
    Ok(())
}

async fn run_get(args: GetTopicArgs) -> anyhow::Result<()> {
    let (_, admin) = load_cluster_and_admin(
        &args.config,
        args.username.as_deref(),
        args.password.as_deref(),
    )?;
    let description = admin.describe_topic(&args.name).await?;

    if args.json {
        println!("{}", serde_json::to_string_pretty(&description)?);
        return Ok(());
    }

    println!("{}", format_topic_description(&description));
    Ok(())
}

async fn run_delete(args: DeleteTopicArgs) -> anyhow::Result<()> {
    let (_, admin) = load_cluster_and_admin(
        &args.config,
        args.username.as_deref(),
        args.password.as_deref(),
    )?;
    admin.delete_topic(&args.name).await?;
    println!("Deleted topic '{}'", args.name);
    Ok(())
}
