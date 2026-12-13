use std::path::PathBuf;

use clap::Args;
use ksmith_config::ClusterConfig;

const DEFAULT_CLUSTER_NAME: &str = "ksmith-cluster";

/// Arguments for `ksmith init`.
#[derive(Debug, Args)]
pub struct InitArgs {
    /// Path to write the cluster configuration file.
    #[arg(long, default_value = "./ksmith.toml")]
    pub config: PathBuf,

    /// Overwrite an existing configuration file if present.
    #[arg(long, default_value_t = false)]
    pub force: bool,
}

/// Execute `ksmith init` by writing a default single-node `ksmith.toml`.
///
/// - `args`: parsed CLI flags specifying output config path and overwrite behavior.
///
/// # Example
/// ```no_run
/// # async fn example() -> anyhow::Result<()> {
/// use std::path::PathBuf;
/// use ksmith_cli::commands::init::{InitArgs, run};
///
/// run(InitArgs {
///     config: PathBuf::from("./ksmith.toml"),
///     force: false,
/// }).await?;
/// # Ok(())
/// # }
/// ```
pub async fn run(args: InitArgs) -> anyhow::Result<()> {
    let config = ClusterConfig::default_single_node(DEFAULT_CLUSTER_NAME);
    config.save_if_absent(&args.config, args.force)?;
    println!("Initialized cluster config at {}", args.config.display());
    Ok(())
}
