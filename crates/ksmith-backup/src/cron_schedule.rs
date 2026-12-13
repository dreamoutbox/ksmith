//! Crontab-based unattended backup schedule generation and installation.
//!
//! `ScheduleBackend::Crontab` is chosen over systemd timers because standard `crontab` is
//! universally available across Linux VPS distributions (including hosts without systemd) and
//! natively accepts standard 5-field cron expressions (`--backup-schedule <cron-expr>`).

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use crate::BackupError;

const CRON_FIELD_COUNT: usize = 5;
const MARKER_PREFIX: &str = "# ksmith-backup:";

struct FieldBounds {
    name: &'static str,
    min: u32,
    max: u32,
}

const CRON_FIELDS: [FieldBounds; CRON_FIELD_COUNT] = [
    FieldBounds {
        name: "minute",
        min: 0,
        max: 59,
    },
    FieldBounds {
        name: "hour",
        min: 0,
        max: 23,
    },
    FieldBounds {
        name: "day-of-month",
        min: 1,
        max: 31,
    },
    FieldBounds {
        name: "month",
        min: 1,
        max: 12,
    },
    FieldBounds {
        name: "day-of-week",
        min: 0,
        max: 7,
    },
];

/// Abstraction over reading and writing the system crontab for safe unit testing.
pub trait CrontabRunner: Send + Sync {
    /// Returns the caller's current crontab text (empty string if none exists yet).
    fn read_crontab(&self) -> Result<String, BackupError>;

    /// Replaces the caller's crontab with `contents`.
    fn write_crontab(&self, contents: &str) -> Result<(), BackupError>;
}

/// Live [`CrontabRunner`] invoking the host `crontab` binary (`crontab -l` / `crontab -`).
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemCrontabRunner;

impl CrontabRunner for SystemCrontabRunner {
    fn read_crontab(&self) -> Result<String, BackupError> {
        let output = Command::new("crontab")
            .arg("-l")
            .output()
            .map_err(|source| BackupError::Io {
                path: "crontab".into(),
                source,
            })?;

        if output.status.success() {
            return String::from_utf8(output.stdout).map_err(|err| {
                BackupError::InvalidConfig(format!("crontab output is not UTF-8: {err}"))
            });
        }

        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr.to_ascii_lowercase().contains("no crontab for") {
            return Ok(String::new());
        }

        Err(BackupError::InvalidConfig(format!(
            "crontab -l failed: {}",
            stderr.trim()
        )))
    }

    fn write_crontab(&self, contents: &str) -> Result<(), BackupError> {
        let mut child = Command::new("crontab")
            .arg("-")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|source| BackupError::Io {
                path: "crontab".into(),
                source,
            })?;

        if let Some(stdin) = child.stdin.as_mut() {
            stdin
                .write_all(contents.as_bytes())
                .map_err(|source| BackupError::Io {
                    path: "crontab".into(),
                    source,
                })?;
        }

        let output = child.wait_with_output().map_err(|source| BackupError::Io {
            path: "crontab".into(),
            source,
        })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(BackupError::InvalidConfig(format!(
                "crontab installation failed: {}",
                stderr.trim()
            )));
        }

        Ok(())
    }
}

/// Validates a standard 5-field cron expression (`minute hour day-of-month month day-of-week`).
///
/// - `expr`: cron expression string to validate.
///
/// # Example
/// ```
/// use ksmith_backup::validate_cron_expression;
///
/// assert!(validate_cron_expression("0 2 * * *").is_ok());
/// assert!(validate_cron_expression("*/15 * * * 1-5").is_ok());
/// assert!(validate_cron_expression("invalid").is_err());
/// ```
pub fn validate_cron_expression(expr: &str) -> Result<(), BackupError> {
    if expr.contains('\n') || expr.contains('\r') {
        return Err(BackupError::InvalidConfig(
            "cron expression must not contain newlines".to_string(),
        ));
    }

    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != CRON_FIELD_COUNT {
        return Err(BackupError::InvalidConfig(format!(
            "cron expression '{expr}' must have 5 whitespace-separated fields, found {}",
            fields.len()
        )));
    }

    for (field, bounds) in fields.iter().zip(CRON_FIELDS.iter()) {
        validate_cron_field(field, bounds)?;
    }

    Ok(())
}

fn validate_cron_field(field: &str, bounds: &FieldBounds) -> Result<(), BackupError> {
    for part in field.split(',') {
        if part.is_empty() {
            return Err(BackupError::InvalidConfig(format!(
                "empty list element in cron {} field '{field}'",
                bounds.name
            )));
        }
        validate_cron_part(part, bounds)?;
    }
    Ok(())
}

fn validate_cron_part(part: &str, bounds: &FieldBounds) -> Result<(), BackupError> {
    let (range_expr, step_opt) = match part.split_once('/') {
        Some((range, step)) => (range, Some(step)),
        None => (part, None),
    };

    if let Some(step_raw) = step_opt {
        let step: u32 = step_raw.parse().map_err(|_| {
            BackupError::InvalidConfig(format!(
                "invalid step '{step_raw}' in cron {} field",
                bounds.name
            ))
        })?;
        if step == 0 {
            return Err(BackupError::InvalidConfig(format!(
                "step must be >= 1 in cron {} field",
                bounds.name
            )));
        }
    }

    if range_expr == "*" {
        return Ok(());
    }

    if let Some((start_raw, end_raw)) = range_expr.split_once('-') {
        let start = parse_bounded_value(start_raw, bounds)?;
        let end = parse_bounded_value(end_raw, bounds)?;
        if start > end {
            return Err(BackupError::InvalidConfig(format!(
                "range start {start} exceeds end {end} in cron {} field",
                bounds.name
            )));
        }
        return Ok(());
    }

    parse_bounded_value(range_expr, bounds)?;
    Ok(())
}

fn parse_bounded_value(raw: &str, bounds: &FieldBounds) -> Result<u32, BackupError> {
    let value: u32 = raw.parse().map_err(|_| {
        BackupError::InvalidConfig(format!(
            "invalid numeric value '{raw}' in cron {} field",
            bounds.name
        ))
    })?;

    if value < bounds.min || value > bounds.max {
        return Err(BackupError::InvalidConfig(format!(
            "cron {} value {value} out of range ({}..={})",
            bounds.name, bounds.min, bounds.max
        )));
    }

    Ok(value)
}

/// Renders a single-line crontab entry invoking `ksmith backup create --scope full --non-interactive`.
///
/// - `cluster_name`: cluster identifier appended in a `# ksmith-backup:<cluster>` marker comment.
/// - `cron_expr`: validated 5-field cron expression.
/// - `ksmith_bin`: path to the `ksmith` executable.
/// - `config_path`: path to `ksmith.toml`.
///
/// # Example
/// ```
/// use std::path::Path;
/// use ksmith_backup::render_crontab_entry;
///
/// let line = render_crontab_entry("prod", "0 2 * * *", Path::new("ksmith"), Path::new("./ksmith.toml")).unwrap();
/// assert!(line.contains("backup create --scope full --non-interactive"));
/// assert!(line.ends_with("# ksmith-backup:prod"));
/// ```
pub fn render_crontab_entry(
    cluster_name: &str,
    cron_expr: &str,
    ksmith_bin: &Path,
    config_path: &Path,
) -> Result<String, BackupError> {
    let cluster = cluster_name.trim();
    if cluster.is_empty() || cluster.contains('\n') || cluster.contains('\r') {
        return Err(BackupError::InvalidConfig(
            "cluster_name for cron marker must be non-empty single-line text".to_string(),
        ));
    }

    validate_cron_expression(cron_expr)?;
    let normalized_expr = cron_expr.split_whitespace().collect::<Vec<_>>().join(" ");
    let bin_quoted = shell_quote(&ksmith_bin.to_string_lossy());
    let cfg_quoted = shell_quote(&config_path.to_string_lossy());
    let marker = cluster_marker(cluster);

    Ok(format!(
        "{normalized_expr} {bin_quoted} backup create --scope full --non-interactive --config {cfg_quoted} {marker}"
    ))
}

/// Idempotently merges `new_entry` for `cluster_name` into an existing crontab body.
///
/// Any prior lines tagged with `# ksmith-backup:<cluster_name>` are replaced while unrelated
/// crontab entries and other clusters' schedules are preserved verbatim.
///
/// - `existing`: current crontab contents.
/// - `cluster_name`: cluster identifier whose marker line should be replaced/inserted.
/// - `new_entry`: rendered crontab line from [`render_crontab_entry`].
///
/// # Example
/// ```
/// use ksmith_backup::merge_crontab;
///
/// let merged = merge_crontab("0 1 * * * /bin/true\n", "prod", "0 2 * * * ksmith backup create --scope full --non-interactive --config ./ksmith.toml # ksmith-backup:prod");
/// assert!(merged.contains("/bin/true"));
/// assert!(merged.contains("# ksmith-backup:prod"));
/// ```
pub fn merge_crontab(existing: &str, cluster_name: &str, new_entry: &str) -> String {
    let marker = cluster_marker(cluster_name.trim());
    let mut lines: Vec<String> = existing
        .lines()
        .filter(|line| !line.trim_end().ends_with(&marker))
        .map(str::to_string)
        .collect();

    lines.push(new_entry.to_string());
    let mut result = lines.join("\n");
    result.push('\n');
    result
}

/// Validates, renders, and idempotently installs the unattended backup crontab entry via `runner`.
///
/// Returns the rendered crontab entry line.
///
/// - `runner`: crontab read/write runner (real [`SystemCrontabRunner`] or test mock).
/// - `cluster_name`: cluster name used in the marker comment.
/// - `cron_expr`: 5-field cron schedule expression.
/// - `ksmith_bin`: path to the `ksmith` executable.
/// - `config_path`: path to `ksmith.toml`.
pub fn install_crontab_entry(
    runner: &dyn CrontabRunner,
    cluster_name: &str,
    cron_expr: &str,
    ksmith_bin: &Path,
    config_path: &Path,
) -> Result<String, BackupError> {
    let entry = render_crontab_entry(cluster_name, cron_expr, ksmith_bin, config_path)?;
    let existing = runner.read_crontab()?;
    let merged = merge_crontab(&existing, cluster_name, &entry);
    runner.write_crontab(&merged)?;
    Ok(entry)
}

fn cluster_marker(cluster_name: &str) -> String {
    format!("{MARKER_PREFIX}{cluster_name}")
}

fn shell_quote(value: &str) -> String {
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
