use anyhow::bail;
use clap::{Args, Subcommand};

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
    AddUser,
    /// Rotate password for an existing SCRAM-SHA-512 user.
    RotateUser,
    /// List configured SASL users.
    ListUsers,
}

/// Execute `ksmith auth` (stub in Phase 0).
pub async fn run(_args: AuthArgs) -> anyhow::Result<()> {
    bail!("`ksmith auth` is not implemented yet")
}
