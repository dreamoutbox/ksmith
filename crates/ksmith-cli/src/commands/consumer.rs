use anyhow::bail;
use clap::Args;

/// Arguments for `ksmith consumer`.
#[derive(Debug, Args)]
pub struct ConsumerArgs {}

/// Execute `ksmith consumer` (stub in Phase 0).
pub async fn run(_args: ConsumerArgs) -> anyhow::Result<()> {
    bail!("`ksmith consumer` is not implemented yet")
}
