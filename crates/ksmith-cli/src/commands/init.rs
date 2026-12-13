use anyhow::bail;
use clap::Args;

/// Arguments for `ksmith init`.
#[derive(Debug, Args)]
pub struct InitArgs {}

/// Execute `ksmith init` (stub in Phase 0).
pub async fn run(_args: InitArgs) -> anyhow::Result<()> {
    bail!("`ksmith init` is not implemented yet")
}
