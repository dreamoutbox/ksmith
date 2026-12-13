use anyhow::bail;
use clap::{Args, Subcommand};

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
    Create,
    /// Describe a topic.
    Get,
    /// Delete a topic.
    Delete,
}

/// Execute `ksmith topic` (stub in Phase 0).
pub async fn run(_args: TopicArgs) -> anyhow::Result<()> {
    bail!("`ksmith topic` is not implemented yet")
}
