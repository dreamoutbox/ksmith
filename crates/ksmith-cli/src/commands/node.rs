use anyhow::bail;
use clap::{Args, Subcommand};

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
    Add,
    /// Remove a broker or controller node from the cluster.
    Remove,
}

/// Execute `ksmith node` (stub in Phase 0).
pub async fn run(_args: NodeArgs) -> anyhow::Result<()> {
    bail!("`ksmith node` is not implemented yet")
}
