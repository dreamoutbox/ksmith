use chrono::{TimeZone, Utc};
use ksmith_backup::{BackupScope, BackupSummary};
use ksmith_cli::commands::backup::format_backup_selection_items;

#[test]
fn format_backup_selection_items_preserves_order_and_appends_custom_option() {
    let newest = BackupSummary {
        name: "20261213T040402Z-full".to_string(),
        created_at: Utc
            .with_ymd_and_hms(2026, 12, 13, 4, 4, 2)
            .single()
            .expect("valid timestamp")
            + chrono::Duration::nanoseconds(57_164_933),
        scope: BackupScope::Full,
        topic_count: 1,
        total_messages: 10,
        total_bytes: 512,
    };
    let older = BackupSummary {
        name: "20261213T040012Z-full".to_string(),
        created_at: Utc
            .with_ymd_and_hms(2026, 12, 13, 4, 0, 1)
            .single()
            .expect("valid timestamp")
            + chrono::Duration::nanoseconds(57_164_933),
        scope: BackupScope::Full,
        topic_count: 1,
        total_messages: 5,
        total_bytes: 256,
    };

    let items = format_backup_selection_items(&[newest, older]);
    assert_eq!(
        items,
        vec![
            "20261213T040402Z-full  2026-12-13T04:04:02.057164933+00:00",
            "20261213T040012Z-full  2026-12-13T04:00:01.057164933+00:00",
            "Enter custom backup name...",
        ]
    );
}
