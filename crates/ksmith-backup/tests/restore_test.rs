use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::Utc;
use ksmith_admin::TopicSpec;
use ksmith_backup::{
    BACKUP_SCHEMA_VERSION, BackupError, BackupMetadata, BackupScope, GroupOffsetMeta,
    MessageReplayer, OffsetRestorer, PartitionRecord, ReplayMessage, RestoreFuture, RestoreOptions,
    TopicBackupMeta, TopicRestorer, build_operator, restore_with_backends, write_bundle,
};
use ksmith_config::{BackupBackend, BackupConfig};
use tempfile::TempDir;

struct MockRestoreBackend {
    existing_topics: Mutex<BTreeSet<String>>,
    created_specs: Mutex<Vec<TopicSpec>>,
    replayed_messages: Mutex<Vec<ReplayMessage>>,
    committed_offsets: Mutex<Vec<GroupOffsetMeta>>,
}

impl MockRestoreBackend {
    fn new(existing: &[&str]) -> Self {
        let existing_topics = existing.iter().map(|s| (*s).to_string()).collect();
        Self {
            existing_topics: Mutex::new(existing_topics),
            created_specs: Mutex::new(Vec::new()),
            replayed_messages: Mutex::new(Vec::new()),
            committed_offsets: Mutex::new(Vec::new()),
        }
    }
}

impl TopicRestorer for MockRestoreBackend {
    fn create_topic(&self, spec: TopicSpec) -> RestoreFuture<'_, Result<(), BackupError>> {
        let mut existing = self.existing_topics.lock().expect("lock existing");
        if existing.contains(&spec.name) {
            let name = spec.name.clone();
            return Box::pin(async move { Err(BackupError::TopicAlreadyExists(name)) });
        }
        existing.insert(spec.name.clone());
        self.created_specs.lock().expect("lock specs").push(spec);
        Box::pin(async { Ok(()) })
    }
}

impl MessageReplayer for MockRestoreBackend {
    fn send_message(&self, message: ReplayMessage) -> RestoreFuture<'_, Result<(), BackupError>> {
        self.replayed_messages
            .lock()
            .expect("lock replayed")
            .push(message);
        Box::pin(async { Ok(()) })
    }
}

impl OffsetRestorer for MockRestoreBackend {
    fn commit_offsets<'a>(
        &'a self,
        offsets: &'a [GroupOffsetMeta],
    ) -> RestoreFuture<'a, Result<usize, BackupError>> {
        self.committed_offsets
            .lock()
            .expect("lock offsets")
            .extend(offsets.iter().cloned());
        let count = offsets.len();
        Box::pin(async move { Ok(count) })
    }
}

fn sample_metadata_and_records()
-> (BackupMetadata, BTreeMap<(String, i32), Vec<PartitionRecord>>) {
    let mut orders_cfg = BTreeMap::new();
    orders_cfg.insert("retention.ms".to_string(), "604800000".to_string());

    let mut audit_cfg = BTreeMap::new();
    audit_cfg.insert("cleanup.policy".to_string(), "compact".to_string());

    let metadata = BackupMetadata {
        schema_version: BACKUP_SCHEMA_VERSION,
        name: "20261213T100000Z-full".to_string(),
        created_at: Utc::now(),
        scope: BackupScope::Full,
        cluster_id: "cluster-xyz".to_string(),
        broker_count: 3,
        nodes: Vec::new(),
        ksmith_toml_snapshot: String::new(),
        topics: vec![
            TopicBackupMeta {
                name: "orders".to_string(),
                partitions: 2,
                replication_factor: 3,
                configs: orders_cfg,
                acls: Vec::new(),
                partition_files: Vec::new(),
            },
            TopicBackupMeta {
                name: "audit".to_string(),
                partitions: 1,
                replication_factor: 3,
                configs: audit_cfg,
                acls: Vec::new(),
                partition_files: Vec::new(),
            },
        ],
        scram_users: vec!["admin".to_string()],
        consumer_group_offsets: Some(vec![
            GroupOffsetMeta {
                group_id: "orders-workers".to_string(),
                topic: "orders".to_string(),
                partition: 0,
                offset: 12,
            },
            GroupOffsetMeta {
                group_id: "audit-reader".to_string(),
                topic: "audit".to_string(),
                partition: 0,
                offset: 4,
            },
        ]),
    };

    let mut partition_data = BTreeMap::new();
    partition_data.insert(
        ("orders".to_string(), 0),
        vec![PartitionRecord {
            offset: 0,
            timestamp_ms: Some(1_700_000_000_123),
            key_b64: Some(STANDARD.encode(b"order-1")),
            payload_b64: Some(STANDARD.encode(b"{\"total\":42}")),
            headers: vec![("trace-id".to_string(), Some(STANDARD.encode(b"abc-99")))],
        }],
    );
    partition_data.insert(
        ("orders".to_string(), 1),
        vec![PartitionRecord {
            offset: 5,
            timestamp_ms: Some(1_700_000_000_456),
            key_b64: None,
            payload_b64: Some(STANDARD.encode([0xff, 0x00, 0x7f])),
            headers: vec![("empty-header".to_string(), None)],
        }],
    );
    partition_data.insert(
        ("audit".to_string(), 0),
        vec![PartitionRecord {
            offset: 0,
            timestamp_ms: None,
            key_b64: Some(STANDARD.encode(b"k-audit")),
            payload_b64: Some(STANDARD.encode(b"login")),
            headers: Vec::new(),
        }],
    );

    (metadata, partition_data)
}

fn fs_operator(dir: &TempDir) -> opendal::Operator {
    let cfg = BackupConfig {
        backend: BackupBackend::Fs,
        fs_root: Some(dir.path().to_path_buf()),
        ..BackupConfig::default()
    };
    build_operator(&cfg).expect("build fs operator")
}

#[tokio::test]
async fn full_restore_recreates_topics_and_replays_messages_without_offsets_by_default() {
    let dir = TempDir::new().expect("temp dir");
    let op = fs_operator(&dir);
    let (meta, data) = sample_metadata_and_records();
    write_bundle(&op, &meta, &data)
        .await
        .expect("write bundle");

    let backend = MockRestoreBackend::new(&[]);
    let options = RestoreOptions::new(&meta.name);
    let report = restore_with_backends(&op, &options, &backend, &backend, &backend)
        .await
        .expect("restore succeeds");

    assert_eq!(report.topics_created, vec!["orders", "audit"]);
    assert!(report.topics_skipped.is_empty());
    assert_eq!(report.messages_replayed, 3);
    assert_eq!(report.offsets_restored, 0);
    assert!(backend.committed_offsets.lock().expect("lock").is_empty());

    let specs = backend.created_specs.lock().expect("lock specs");
    assert_eq!(specs[0].partitions, 2);
    assert_eq!(specs[0].replication_factor, 3);
    assert_eq!(
        specs[0].configs.get("retention.ms").map(String::as_str),
        Some("604800000")
    );

    let replayed = backend.replayed_messages.lock().expect("lock msgs");
    assert_eq!(replayed.len(), 3);
    assert_eq!(replayed[0].topic, "orders");
    assert_eq!(replayed[0].partition, 0);
    assert_eq!(replayed[0].timestamp_ms, Some(1_700_000_000_123));
    assert_eq!(replayed[0].key.as_deref(), Some(b"order-1".as_slice()));
    assert_eq!(
        replayed[0].payload.as_deref(),
        Some(b"{\"total\":42}".as_slice())
    );
    assert_eq!(
        replayed[0].headers,
        vec![("trace-id".to_string(), Some(b"abc-99".to_vec()))]
    );
    assert_eq!(replayed[1].partition, 1);
    assert_eq!(replayed[1].payload.as_deref(), Some([0xff, 0x00, 0x7f].as_slice()));
}

#[tokio::test]
async fn restore_fails_on_existing_topic_unless_skip_existing_is_enabled() {
    let dir = TempDir::new().expect("temp dir");
    let op = fs_operator(&dir);
    let (meta, data) = sample_metadata_and_records();
    write_bundle(&op, &meta, &data)
        .await
        .expect("write bundle");

    let failing_backend = MockRestoreBackend::new(&["orders"]);
    let err = restore_with_backends(
        &op,
        &RestoreOptions::new(&meta.name),
        &failing_backend,
        &failing_backend,
        &failing_backend,
    )
    .await
    .expect_err("existing topic must fail when skip_existing is false");
    assert!(matches!(err, BackupError::TopicAlreadyExists(t) if t == "orders"));

    let skipping_backend = MockRestoreBackend::new(&["orders"]);
    let mut skip_opts = RestoreOptions::new(&meta.name);
    skip_opts.skip_existing = true;
    let report = restore_with_backends(
        &op,
        &skip_opts,
        &skipping_backend,
        &skipping_backend,
        &skipping_backend,
    )
    .await
    .expect("skip_existing should skip orders and restore audit");

    assert_eq!(report.topics_skipped, vec!["orders"]);
    assert_eq!(report.topics_created, vec!["audit"]);
    assert_eq!(report.messages_replayed, 1);
}

#[tokio::test]
async fn restore_topic_filter_and_opt_in_offsets() {
    let dir = TempDir::new().expect("temp dir");
    let op = fs_operator(&dir);
    let (meta, data) = sample_metadata_and_records();
    write_bundle(&op, &meta, &data)
        .await
        .expect("write bundle");

    let backend = MockRestoreBackend::new(&[]);
    let mut opts = RestoreOptions::new(&meta.name);
    opts.topic_filter = Some("orders".to_string());
    opts.restore_offsets = true;

    let report = restore_with_backends(&op, &opts, &backend, &backend, &backend)
        .await
        .expect("filtered restore with offsets should succeed");

    assert_eq!(report.topics_created, vec!["orders"]);
    assert_eq!(report.messages_replayed, 2);
    assert_eq!(report.offsets_restored, 1);

    {
        let committed = backend.committed_offsets.lock().expect("lock offsets");
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].group_id, "orders-workers");
        assert_eq!(committed[0].topic, "orders");
        assert_eq!(committed[0].offset, 12);
    }

    let mut missing_opts = RestoreOptions::new(&meta.name);
    missing_opts.topic_filter = Some("does-not-exist".to_string());
    let missing_err = restore_with_backends(&op, &missing_opts, &backend, &backend, &backend)
        .await
        .expect_err("unknown topic filter must error");
    assert!(matches!(missing_err, BackupError::InvalidConfig(_)));
}
