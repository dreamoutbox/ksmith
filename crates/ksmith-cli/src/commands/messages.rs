use anyhow::bail;
use clap::Args;

/// Arguments for `ksmith messages`.
#[derive(Debug, Args)]
pub struct MessagesArgs {}

/// Execute `ksmith messages` (stub in Phase 0).
pub async fn run(_args: MessagesArgs) -> anyhow::Result<()> {
    bail!("`ksmith messages` is not implemented yet")
}
