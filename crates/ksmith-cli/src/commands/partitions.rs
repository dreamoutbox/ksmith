use anyhow::bail;
use clap::{Args, Subcommand};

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
    Get,
}

/// Execute `ksmith partitions` (stub in Phase 0).
pub async fn run(_args: PartitionsArgs) -> anyhow::Result<()> {
    bail!("`ksmith partitions` is not implemented yet")
}
