use std::path::PathBuf;

use anyhow::bail;
use clap::{Args, Subcommand};
use ksmith_auth::{
    DEFAULT_SCRAM_ITERATIONS, build_rdkafka_client_config, generate_password, list_scram_users,
    upsert_scram_user,
};
use ksmith_config::ClusterConfig;

/// Arguments for `ksmith auth`.
#[derive(Debug, Args)]
pub struct AuthArgs {
    /// Auth operation to perform.
    #[command(subcommand)]
    pub command: AuthCommand,
}

/// Authentication management subcommands.
#[derive(Debug, Subcommand)]
pub enum AuthCommand {
    /// Create a SCRAM-SHA-512 user.
    AddUser(UpsertUserArgs),
    /// Rotate password for an existing SCRAM-SHA-512 user.
    RotateUser(UpsertUserArgs),
    /// List configured SASL users.
    ListUsers(ListUsersArgs),
}

/// Arguments for `ksmith auth add-user` and `ksmith auth rotate-user`.
#[derive(Debug, Args)]
pub struct UpsertUserArgs {
    /// SASL username to create or rotate.
    pub username: String,

    /// Password for the target user (random password generated if omitted).
    #[arg(long)]
    pub password: Option<String>,

    /// Admin username used to authenticate the AdminClient request.
    #[arg(long)]
    pub admin_user: Option<String>,

    /// Admin password used to authenticate (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub admin_password: Option<String>,

    /// Path to the cluster configuration file.
    #[arg(long, default_value = "./ksmith.toml")]
    pub config: PathBuf,
}

/// Arguments for `ksmith auth list-users`.
#[derive(Debug, Args)]
pub struct ListUsersArgs {
    /// Admin username used to authenticate the AdminClient request.
    #[arg(long)]
    pub admin_user: Option<String>,

    /// Admin password used to authenticate (falls back to `KSMITH_SASL_PASSWORD`).
    #[arg(long)]
    pub admin_password: Option<String>,

    /// Path to the cluster configuration file.
    #[arg(long, default_value = "./ksmith.toml")]
    pub config: PathBuf,
}

/// Execute `ksmith auth` to manage SCRAM-SHA-512 users.
///
/// - `args`: parsed CLI arguments for the auth subcommand.
///
/// # Example
/// ```no_run
/// # async fn example() -> anyhow::Result<()> {
/// use std::path::PathBuf;
/// use ksmith_cli::commands::auth::{AuthArgs, AuthCommand, ListUsersArgs, run};
///
/// run(AuthArgs {
///     command: AuthCommand::ListUsers(ListUsersArgs {
///         admin_user: None,
///         admin_password: None,
///         config: PathBuf::from("./ksmith.toml"),
///     }),
/// }).await?;
/// # Ok(())
/// # }
/// ```
pub async fn run(args: AuthArgs) -> anyhow::Result<()> {
    match args.command {
        AuthCommand::AddUser(user_args) => run_upsert(user_args, false).await,
        AuthCommand::RotateUser(user_args) => run_upsert(user_args, true).await,
        AuthCommand::ListUsers(list_args) => run_list(list_args).await,
    }
}

async fn run_upsert(args: UpsertUserArgs, rotate: bool) -> anyhow::Result<()> {
    let mut cluster = ClusterConfig::load(&args.config)?;
    if !cluster.auth.enabled {
        bail!("cluster auth is disabled in {}; re-init with --enable-auth first", args.config.display());
    }

    let (password, generated) = match args.password {
        Some(pw) => (pw, false),
        None => (generate_password(24), true),
    };

    let client_cfg = build_rdkafka_client_config(
        &cluster,
        args.admin_user.as_deref(),
        args.admin_password.as_deref(),
    )?;

    upsert_scram_user(&client_cfg, &args.username, &password, DEFAULT_SCRAM_ITERATIONS).await?;

    if !cluster.auth.users.contains(&args.username) && args.username != cluster.auth.admin_user {
        cluster.auth.users.push(args.username.clone());
        cluster.save(&args.config)?;
    }

    let action = if rotate { "Rotated" } else { "Provisioned" };
    println!("{action} SCRAM-SHA-512 user '{}'", args.username);
    if generated {
        println!("Generated password: {password}");
    }
    Ok(())
}

async fn run_list(args: ListUsersArgs) -> anyhow::Result<()> {
    let cluster = ClusterConfig::load(&args.config)?;
    if !cluster.auth.enabled {
        println!("Auth is disabled in {}", args.config.display());
        return Ok(());
    }

    let client_cfg = build_rdkafka_client_config(
        &cluster,
        args.admin_user.as_deref(),
        args.admin_password.as_deref(),
    )?;
    let users = list_scram_users(&client_cfg).await?;
    if users.is_empty() {
        println!("No SCRAM users found");
        return Ok(());
    }

    for user in users {
        println!("{user}");
    }
    Ok(())
}
