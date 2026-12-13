//! OpenDAL-backed cluster and topic backup and restore.

mod backup_error;
mod backup_metadata;
mod backup_scope;
mod backup_service;
mod backup_summary;
mod partition_record;
mod restore_options;
mod restore_report;
mod restore_service;
mod storage;

pub use backup_error::BackupError;
pub use backup_metadata::{
    AclMeta, BACKUP_SCHEMA_VERSION, BackupMetadata, GroupOffsetMeta, PartitionFileMeta,
    TopicBackupMeta, sanitize_config_snapshot,
};
pub use backup_scope::BackupScope;
pub use backup_service::{
    create_backup, default_backup_name, get_backup, list_backups, write_bundle,
};
pub use backup_summary::{BackupDetails, BackupSummary};
pub use partition_record::PartitionRecord;
pub use restore_options::RestoreOptions;
pub use restore_report::RestoreReport;
pub use restore_service::{
    KafkaRestoreBackend, MessageReplayer, OffsetRestorer, ReplayMessage, RestoreFuture,
    TopicRestorer, restore_backup, restore_with_backends,
};
pub use storage::{DEFAULT_FS_BACKUP_ROOT, DEFAULT_S3_REGION, build_operator};
