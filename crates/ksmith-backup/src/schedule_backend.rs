use std::fmt;

/// Scheduler backend used for unattended recurring backups.
///
/// `Crontab` is chosen over systemd timer units because standard Vixie/cronie `crontab` is
/// available across Linux VPS distributions (including minimal or container-based hosts without
/// systemd) and directly consumes standard 5-field cron expressions without lossy translation.
///
/// # Example
/// ```
/// use ksmith_backup::ScheduleBackend;
///
/// let backend = ScheduleBackend::Crontab;
/// assert_eq!(backend.to_string(), "crontab");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScheduleBackend {
    /// Standard user crontab (`crontab -l` / `crontab -`).
    #[default]
    Crontab,
}

impl ScheduleBackend {
    /// Returns the canonical lowercase identifier for this schedule backend.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Crontab => "crontab",
        }
    }
}

impl fmt::Display for ScheduleBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
