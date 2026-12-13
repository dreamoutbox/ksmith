use std::io::{self, IsTerminal};

use anyhow::bail;
use dialoguer::{Input, Select};

/// Returns `true` when both stdin and stdout are connected to an interactive terminal.
///
/// # Example
/// ```
/// use ksmith_cli::prompt::is_interactive_tty;
///
/// let _ = is_interactive_tty();
/// ```
pub fn is_interactive_tty() -> bool {
    io::stdin().is_terminal() && io::stdout().is_terminal()
}

/// Shared terminal prompting helper with clean non-TTY fallback errors.
///
/// # Example
/// ```
/// use ksmith_cli::prompt::InteractivePrompter;
///
/// let prompter = InteractivePrompter::with_interactive(false);
/// let val = prompter.require_text(Some("orders"), "topic").unwrap();
/// assert_eq!(val, "orders");
/// assert!(prompter.require_text(None, "topic").is_err());
/// ```
#[derive(Debug, Clone, Copy)]
pub struct InteractivePrompter {
    interactive: bool,
}

impl InteractivePrompter {
    /// Creates an [`InteractivePrompter`] detecting TTY attachment from stdio.
    pub fn from_stdio() -> Self {
        Self {
            interactive: is_interactive_tty(),
        }
    }

    /// Creates an [`InteractivePrompter`] with an explicit interactive mode override.
    ///
    /// - `interactive`: `true` to prompt interactively, `false` to error on missing values.
    pub fn with_interactive(interactive: bool) -> Self {
        Self { interactive }
    }

    /// Returns whether this prompter can interact with a terminal user.
    pub fn is_interactive(&self) -> bool {
        self.interactive
    }

    /// Returns `provided` if non-empty, otherwise prompts in TTY or fails cleanly in non-TTY.
    ///
    /// - `provided`: optional CLI argument value.
    /// - `label`: human-readable parameter label shown in prompts and errors.
    pub fn require_text(&self, provided: Option<&str>, label: &str) -> anyhow::Result<String> {
        if let Some(raw) = provided {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                bail!("{label} must not be empty");
            }
            return Ok(trimmed.to_string());
        }

        if !self.interactive {
            bail!(
                "{label} is required in non-interactive mode (pass it as an argument or run in a terminal)"
            );
        }

        let value: String = Input::new()
            .with_prompt(label)
            .validate_with(|input: &String| -> Result<(), &str> {
                if input.trim().is_empty() {
                    Err("Value must not be empty")
                } else {
                    Ok(())
                }
            })
            .interact_text()?;
        Ok(value.trim().to_string())
    }

    /// Prompts for a text value with a default when `provided` is `None` in an interactive TTY.
    ///
    /// - `provided`: optional CLI value.
    /// - `label`: prompt label.
    /// - `default`: default value applied when non-interactive or accepted at prompt.
    pub fn text_with_default(
        &self,
        provided: Option<&str>,
        label: &str,
        default: &str,
    ) -> anyhow::Result<String> {
        if let Some(raw) = provided {
            return Ok(raw.trim().to_string());
        }

        if !self.interactive {
            return Ok(default.to_string());
        }

        let value: String = Input::new()
            .with_prompt(label)
            .default(default.to_string())
            .interact_text()?;
        Ok(value.trim().to_string())
    }

    /// Prompts the user to pick one option from `items` when interactive, or returns `default_idx`.
    ///
    /// - `label`: prompt heading.
    /// - `items`: display labels for the choices.
    /// - `default_idx`: index selected by default.
    pub fn select_index(
        &self,
        label: &str,
        items: &[&str],
        default_idx: usize,
    ) -> anyhow::Result<usize> {
        if !self.interactive {
            return Ok(default_idx);
        }

        let choice = Select::new()
            .with_prompt(label)
            .items(items)
            .default(default_idx)
            .interact()?;
        Ok(choice)
    }
}
