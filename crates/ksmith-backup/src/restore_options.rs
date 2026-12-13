/// Options controlling how a backup bundle is restored to a Kafka cluster.
///
/// Consumer-group offset restoration (`restore_offsets`) is opt-in and defaults to `false`
/// so active consumer groups are never silently rewound or fast-forwarded.
///
/// # Example
/// ```
/// use ksmith_backup::RestoreOptions;
///
/// let opts = RestoreOptions::new("20261213T092300Z-full");
/// assert!(!opts.skip_existing);
/// assert!(!opts.restore_offsets);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreOptions {
    /// Name of the backup bundle to restore.
    pub backup_name: String,
    /// Optional single topic name to restore from the bundle.
    pub topic_filter: Option<String>,
    /// Skip topics that already exist instead of failing.
    pub skip_existing: bool,
    /// Explicitly opt in to restoring recorded consumer-group offsets.
    pub restore_offsets: bool,
}

impl RestoreOptions {
    /// Creates default [`RestoreOptions`] for `backup_name` (`skip_existing = false`,
    /// `restore_offsets = false`).
    ///
    /// - `backup_name`: bundle name stored in the OpenDAL backend.
    pub fn new(backup_name: impl Into<String>) -> Self {
        Self {
            backup_name: backup_name.into(),
            topic_filter: None,
            skip_existing: false,
            restore_offsets: false,
        }
    }
}
