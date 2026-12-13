use std::io::{self, Write};

use anyhow::bail;
use clap::{Args, CommandFactory};
use clap_complete::{Shell, generate};

use crate::cli::Cli;

/// Arguments for `ksmith autocomplete`.
#[derive(Debug, Args)]
pub struct AutocompleteArgs {
    /// Target shell for completion script generation (defaults to `$SHELL` detection).
    #[arg(value_enum)]
    pub shell: Option<Shell>,
}

/// Generates shell completion scripts to stdout for `ksmith`.
///
/// - `args`: parsed CLI arguments specifying the target shell.
///
/// # Example
/// ```no_run
/// use clap_complete::Shell;
/// use ksmith_cli::commands::autocomplete::{AutocompleteArgs, run};
///
/// run(AutocompleteArgs {
///     shell: Some(Shell::Bash),
/// }).unwrap();
/// ```
pub fn run(args: AutocompleteArgs) -> anyhow::Result<()> {
    let shell = resolve_shell(args.shell)?;
    let mut stdout = io::stdout();
    generate_completions(shell, &mut stdout)
}

/// Writes completion script bytes for `shell` into `writer`.
///
/// - `shell`: target shell dialect (`bash`, `zsh`, `fish`, `powershell`, `elvish`).
/// - `writer`: destination output stream.
///
/// # Example
/// ```
/// use clap_complete::Shell;
/// use ksmith_cli::commands::autocomplete::generate_completions;
///
/// let mut buf = Vec::new();
/// generate_completions(Shell::Bash, &mut buf).unwrap();
/// assert!(!buf.is_empty());
/// ```
pub fn generate_completions<W: Write>(shell: Shell, writer: &mut W) -> anyhow::Result<()> {
    let mut cmd = Cli::command();
    let bin_name = cmd.get_name().to_string();
    generate(shell, &mut cmd, bin_name, writer);
    Ok(())
}

fn resolve_shell(explicit: Option<Shell>) -> anyhow::Result<Shell> {
    if let Some(shell) = explicit {
        return Ok(shell);
    }
    if let Some(detected) = Shell::from_env() {
        return Ok(detected);
    }
    bail!("could not detect shell from $SHELL; specify one explicitly (bash, zsh, fish, powershell, elvish)")
}
