use anyhow::bail;
use clap::{Args, Subcommand};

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
    Create,
    /// List available backup bundles.
    List,
    /// Show metadata and size of a backup bundle.
    Get,
    /// Restore topics and messages from a backup bundle.
    Restore,
}

/// Execute `ksmith backup` (stub in Phase 0).
pub async fn run(_args: BackupArgs) -> anyhow::Result<()> {
    bail!("`ksmith backup` is not implemented yet")
}
