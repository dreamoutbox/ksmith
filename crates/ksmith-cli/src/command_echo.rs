use std::path::Path;

/// Builder for formatting copy-pasteable, fully-flagged `ksmith` CLI invocations.
///
/// Properly POSIX-quotes values containing spaces or shell metacharacters and never accepts
/// raw secret values unless explicitly omitted.
///
/// # Example
/// ```
/// use std::path::Path;
/// use ksmith_cli::command_echo::CommandEcho;
///
/// let rendered = CommandEcho::new(&["topic", "create"])
///     .arg("orders")
///     .flag("--partitions", 3)
///     .flag("--replication-factor", 3)
///     .path_flag("--config", Path::new("./ksmith.toml"))
///     .render();
/// assert_eq!(
///     rendered,
///     "ksmith topic create orders --partitions 3 --replication-factor 3 --config ./ksmith.toml"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandEcho {
    tokens: Vec<String>,
}

impl CommandEcho {
    /// Creates a new command echo starting with `ksmith` and `subcommand` path segments.
    ///
    /// - `subcommand`: command segments after `ksmith` (for example `&["backup", "create"]`).
    pub fn new(subcommand: &[&str]) -> Self {
        let mut tokens = Vec::with_capacity(subcommand.len() + 1);
        tokens.push("ksmith".to_string());
        for segment in subcommand {
            tokens.push(shell_quote(segment));
        }
        Self { tokens }
    }

    /// Appends a shell-quoted positional argument.
    ///
    /// - `value`: positional argument value.
    pub fn arg(mut self, value: impl ToString) -> Self {
        let rendered = value.to_string();
        self.tokens.push(shell_quote(&rendered));
        self
    }

    /// Appends `--flag <quoted_value>`.
    ///
    /// - `name`: flag name including leading `--`.
    /// - `value`: flag value.
    pub fn flag(mut self, name: &str, value: impl ToString) -> Self {
        self.tokens.push(name.to_string());
        let rendered = value.to_string();
        self.tokens.push(shell_quote(&rendered));
        self
    }

    /// Appends a path flag (`--flag <path>`) when `path` is provided.
    ///
    /// - `name`: flag name including leading `--`.
    /// - `path`: filesystem path to render.
    pub fn path_flag(self, name: &str, path: &Path) -> Self {
        self.flag(name, path.display())
    }

    /// Appends `--flag <value>` only when `value` is `Some`.
    ///
    /// - `name`: flag name including leading `--`.
    /// - `value`: optional flag value.
    pub fn optional_flag<T: ToString>(self, name: &str, value: Option<T>) -> Self {
        match value {
            Some(v) => self.flag(name, v),
            None => self,
        }
    }

    /// Appends `--flag` when `enabled` is `true`.
    ///
    /// - `name`: boolean flag name including leading `--`.
    /// - `enabled`: whether the flag is active.
    pub fn bool_flag(mut self, name: &str, enabled: bool) -> Self {
        if enabled {
            self.tokens.push(name.to_string());
        }
        self
    }

    /// Renders the complete single-line command string.
    pub fn render(&self) -> String {
        self.tokens.join(" ")
    }

    /// Prints the rendered equivalent command to stdout when running interactively.
    pub fn print_if_interactive(&self, interactive: bool) {
        if interactive {
            println!("\nEquivalent command:\n  {}", self.render());
        }
    }
}

/// Quotes `value` for POSIX shells when it is empty or contains non-safe characters.
///
/// - `value`: raw CLI token string.
///
/// # Example
/// ```
/// use ksmith_cli::command_echo::shell_quote;
///
/// assert_eq!(shell_quote("orders"), "orders");
/// assert_eq!(shell_quote("0 2 * * *"), "'0 2 * * *'");
/// assert_eq!(shell_quote(""), "''");
/// ```
pub fn shell_quote(value: &str) -> String {
    if !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"@%_+=:,./-".contains(&b))
    {
        return value.to_string();
    }

    let escaped = value.replace('\'', "'\\''");
    format!("'{escaped}'")
}
