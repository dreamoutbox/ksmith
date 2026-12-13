use anyhow::bail;
use clap::Args;

/// Arguments for `ksmith producer`.
#[derive(Debug, Args)]
pub struct ProducerArgs {}

/// Execute `ksmith producer` (stub in Phase 0).
pub async fn run(_args: ProducerArgs) -> anyhow::Result<()> {
    bail!("`ksmith producer` is not implemented yet")
}
