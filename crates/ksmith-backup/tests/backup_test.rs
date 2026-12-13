use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::{Duration, TimeZone, Utc};
use kafka_tail::TailMessage;
use ksmith_backup::{
    AclMeta, BACKUP_SCHEMA_VERSION, BackupError, BackupMetadata, BackupScope, GroupOffsetMeta,
    PartitionRecord, TopicBackupMeta, build_operator, default_backup_name, get_backup,
    list_backups, sanitize_config_snapshot, write_bundle,
};
use ksmith_config::{BackupBackend, BackupConfig, ClusterConfig};
use tempfile::TempDir;

#[test]
fn default_backup_name_formats_full_and_sanitizes_topic() {
    let ts = Utc.with_ymd_and_hms(2026, 12, 13, 9, 23, 0).unwrap();

    assert_eq!(
        default_backup_name(&BackupScope::Full, ts),
        "20261213T092300Z-full"
    );
    assert_eq!(
        default_backup_name(&BackupScope::Topic("orders".to_string()), ts),
        "20261213T092300Z-topic-orders"
    );
    assert_eq!(
        default_backup_name(&BackupScope::Topic("team/orders:v1".to_string()), ts),
        "20261213T092300Z-topic-team_orders_v1"
    );
    assert_eq!(
        default_backup_name(&BackupScope::Topic("..".to_string()), ts),
        "20261213T092300Z-topic-topic"
    );
}

#[test]
fn partition_record_encodes_binary_fields_as_base64() {
    let msg = TailMessage {
        topic: "events".to_string(),
        partition: 1,
        offset: 42,
        timestamp_ms: Some(1_700_000_000_123),
        key: Some(vec![0x00, 0xff, 0x10]),
        payload: Some(b"hello-kafka".to_vec()),
        headers: vec![
            ("trace-id".to_string(), Some(b"abc-123".to_vec())),
            ("empty-val".to_string(), None),
        ],
    };

    let record = PartitionRecord::from_tail_message(&msg);
    assert_eq!(record.offset, 42);
    assert_eq!(record.timestamp_ms, Some(1_700_000_000_123));
    assert_eq!(
        record.key_b64.as_deref(),
        Some(STANDARD.encode([0x00, 0xff, 0x10]).as_str())
    );
    assert_eq!(
        record.payload_b64.as_deref(),
        Some(STANDARD.encode(b"hello-kafka").as_str())
    );
    assert_eq!(
        record.headers,
        vec![
            (
                "trace-id".to_string(),
                Some(STANDARD.encode(b"abc-123"))
            ),
            ("empty-val".to_string(), None),
        ]
    );
}

#[test]
fn sanitize_config_snapshot_redacts_s3_credentials() {
    let mut cluster = ClusterConfig::default_single_node("secure-cluster");
    cluster.backup = BackupConfig {
        backend: BackupBackend::S3,
        fs_root: None,
        s3_endpoint: Some("http://127.0.0.1:9000".to_string()),
        s3_bucket: Some("ksmith-backups".to_string()),
        s3_region: Some("us-east-1".to_string()),
        s3_prefix: Some("prod".to_string()),
        s3_access_key: Some("AKIA_MY_ACCESS_KEY".to_string()),
        s3_secret_key: Some("VERY_SECRET_VALUE_123".to_string()),
        schedule: None,
    };

    let snapshot = sanitize_config_snapshot(&cluster).unwrap();
    assert!(!snapshot.contains("AKIA_MY_ACCESS_KEY"));
    assert!(!snapshot.contains("VERY_SECRET_VALUE_123"));
    assert!(snapshot.contains("<redacted>"));
    assert!(snapshot.contains("ksmith-backups"));
}

#[tokio::test]
async fn fs_backend_round_trip_full_and_topic_bundles() {
    let tmp = TempDir::new().unwrap();
    let backup_root = tmp.path().join("backups");

    // Pre-create an unrelated non-bundle directory to verify list_backups skips it cleanly.
    std::fs::create_dir_all(backup_root.join("unrelated-dir")).unwrap();

    let mut cluster = ClusterConfig::default_single_node("demo-cluster");
    cluster.auth.enabled = true;
    cluster.auth.users = vec!["alice".to_string()];
    cluster.backup = BackupConfig {
        backend: BackupBackend::Fs,
        fs_root: Some(backup_root.clone()),
        s3_endpoint: Some("http://127.0.0.1:9000".to_string()),
        s3_bucket: Some("bucket".to_string()),
        s3_region: Some("us-east-1".to_string()),
        s3_prefix: None,
        s3_access_key: Some("secret-ak".to_string()),
        s3_secret_key: Some("secret-sk-never-store".to_string()),
        schedule: None,
    };

    let op = build_operator(&cluster.backup).unwrap();
    let snapshot = sanitize_config_snapshot(&cluster).unwrap();

    let t_older = Utc.with_ymd_and_hms(2026, 12, 13, 8, 0, 0).unwrap();
    let t_newer = t_older + Duration::hours(1);

    let full_name = default_backup_name(&BackupScope::Full, t_older);
    let full_meta = BackupMetadata {
        schema_version: BACKUP_SCHEMA_VERSION,
        name: full_name.clone(),
        created_at: t_older,
        scope: BackupScope::Full,
        cluster_id: cluster.cluster_id.clone(),
        broker_count: 1,
        nodes: cluster.nodes.clone(),
        ksmith_toml_snapshot: snapshot.clone(),
        topics: vec![
            TopicBackupMeta {
                name: "orders".to_string(),
                partitions: 2,
                replication_factor: 1,
                configs: BTreeMap::from([("retention.ms".to_string(), "86400000".to_string())]),
                acls: vec![AclMeta {
                    principal: "User:alice".to_string(),
                    resource_type: "Topic".to_string(),
                    resource_name: "orders".to_string(),
                    operation: "Read".to_string(),
                    permission: "Allow".to_string(),
                }],
                partition_files: Vec::new(),
            },
            TopicBackupMeta {
                name: "payments".to_string(),
                partitions: 1,
                replication_factor: 1,
                configs: BTreeMap::new(),
                acls: Vec::new(),
                partition_files: Vec::new(),
            },
        ],
        scram_users: vec!["admin".to_string(), "alice".to_string()],
        consumer_group_offsets: Some(vec![GroupOffsetMeta {
            group_id: "billing".to_string(),
            topic: "orders".to_string(),
            partition: 0,
            offset: 2,
        }]),
    };

    let rec0 = PartitionRecord::from_tail_message(&TailMessage {
        topic: "orders".to_string(),
        partition: 0,
        offset: 0,
        timestamp_ms: Some(1_700_000_000_000),
        key: Some(b"ord-1".to_vec()),
        payload: Some(br#"{"amount":10}"#.to_vec()),
        headers: vec![("source".to_string(), Some(b"web".to_vec()))],
    });
    let rec1 = PartitionRecord::from_tail_message(&TailMessage {
        topic: "orders".to_string(),
        partition: 0,
        offset: 1,
        timestamp_ms: Some(1_700_000_000_500),
        key: None,
        payload: Some(br#"{"amount":20}"#.to_vec()),
        headers: Vec::new(),
    });
    let rec_pay = PartitionRecord::from_tail_message(&TailMessage {
        topic: "payments".to_string(),
        partition: 0,
        offset: 0,
        timestamp_ms: None,
        key: Some(b"pay-1".to_vec()),
        payload: Some(b"ok".to_vec()),
        headers: Vec::new(),
    });

    let mut full_data = BTreeMap::new();
    full_data.insert(("orders".to_string(), 0), vec![rec0.clone(), rec1.clone()]);
    full_data.insert(("payments".to_string(), 0), vec![rec_pay.clone()]);

    let full_summary = write_bundle(&op, &full_meta, &full_data).await.unwrap();
    assert_eq!(full_summary.name, full_name);
    assert_eq!(full_summary.topic_count, 2);
    assert_eq!(full_summary.total_messages, 3);
    assert!(full_summary.total_bytes > 0);

    // Duplicate bundle name must fail cleanly.
    let dup_err = write_bundle(&op, &full_meta, &full_data).await.unwrap_err();
    assert!(matches!(dup_err, BackupError::AlreadyExists(_)));

    // Write a newer single-topic backup.
    let topic_scope = BackupScope::Topic("orders".to_string());
    let topic_name = default_backup_name(&topic_scope, t_newer);
    let topic_meta = BackupMetadata {
        schema_version: BACKUP_SCHEMA_VERSION,
        name: topic_name.clone(),
        created_at: t_newer,
        scope: topic_scope.clone(),
        cluster_id: cluster.cluster_id.clone(),
        broker_count: 1,
        nodes: cluster.nodes.clone(),
        ksmith_toml_snapshot: snapshot,
        topics: vec![TopicBackupMeta {
            name: "orders".to_string(),
            partitions: 1,
            replication_factor: 1,
            configs: BTreeMap::new(),
            acls: Vec::new(),
            partition_files: Vec::new(),
        }],
        scram_users: vec!["admin".to_string()],
        consumer_group_offsets: None,
    };
    let mut topic_data = BTreeMap::new();
    topic_data.insert(("orders".to_string(), 0), vec![rec0.clone()]);

    let topic_summary = write_bundle(&op, &topic_meta, &topic_data).await.unwrap();
    assert_eq!(topic_summary.topic_count, 1);
    assert_eq!(topic_summary.total_messages, 1);

    // List backups: newest-first.
    let listed = list_backups(&op).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].name, topic_name);
    assert_eq!(listed[1].name, full_name);
    assert_eq!(listed[1].total_bytes, full_summary.total_bytes);
    assert_eq!(listed[1].total_messages, 3);

    // Get backup details and verify schema + secret redaction + JSONL partition files.
    let details = get_backup(&op, &full_name).await.unwrap();
    assert_eq!(details.total_messages, 3);
    assert_eq!(details.total_bytes, full_summary.total_bytes);
    assert_eq!(details.metadata.schema_version, BACKUP_SCHEMA_VERSION);
    assert_eq!(details.metadata.scram_users, vec!["admin", "alice"]);
    assert_eq!(details.metadata.topics[0].partition_files.len(), 2);

    let raw_meta = std::fs::read_to_string(backup_root.join(&full_name).join("metadata.json")).unwrap();
    assert!(!raw_meta.contains("secret-ak"));
    assert!(!raw_meta.contains("secret-sk-never-store"));

    let jsonl_path = backup_root
        .join(&full_name)
        .join("topics/orders/partition-0.jsonl");
    let jsonl_text = std::fs::read_to_string(jsonl_path).unwrap();
    let parsed_records: Vec<PartitionRecord> = jsonl_text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(parsed_records, vec![rec0, rec1]);

    // Empty partition file must still exist with 0 bytes.
    let empty_jsonl = backup_root
        .join(&full_name)
        .join("topics/orders/partition-1.jsonl");
    assert_eq!(std::fs::metadata(empty_jsonl).unwrap().len(), 0);

    // Missing backup returns NotFound.
    let missing = get_backup(&op, "does-not-exist").await.unwrap_err();
    assert!(matches!(missing, BackupError::NotFound(_)));
}

#[test]
fn build_operator_s3_validates_required_fields_and_succeeds_when_complete() {
    let missing_bucket = BackupConfig {
        backend: BackupBackend::S3,
        fs_root: None,
        s3_endpoint: Some("http://127.0.0.1:9000".to_string()),
        s3_bucket: None,
        s3_region: Some("us-east-1".to_string()),
        s3_prefix: None,
        s3_access_key: Some("rustfs".to_string()),
        s3_secret_key: Some("rustfs".to_string()),
        schedule: None,
    };
    let err_bucket = build_operator(&missing_bucket).unwrap_err();
    assert!(matches!(err_bucket, BackupError::InvalidConfig(_)));

    let missing_endpoint = BackupConfig {
        backend: BackupBackend::S3,
        fs_root: None,
        s3_endpoint: Some("   ".to_string()),
        s3_bucket: Some("backups".to_string()),
        s3_region: Some("us-east-1".to_string()),
        s3_prefix: None,
        s3_access_key: Some("rustfs".to_string()),
        s3_secret_key: Some("rustfs".to_string()),
        schedule: None,
    };
    let err_endpoint = build_operator(&missing_endpoint).unwrap_err();
    assert!(matches!(err_endpoint, BackupError::InvalidConfig(_)));

    let complete = BackupConfig {
        backend: BackupBackend::S3,
        fs_root: None,
        s3_endpoint: Some("http://127.0.0.1:9000".to_string()),
        s3_bucket: Some("ksmith-backups".to_string()),
        s3_region: Some("us-east-1".to_string()),
        s3_prefix: Some("clusters/dev".to_string()),
        s3_access_key: Some("rustfs".to_string()),
        s3_secret_key: Some("rustfs".to_string()),
        schedule: None,
    };
    let op = build_operator(&complete).unwrap();
    assert_eq!(op.info().scheme().to_string(), "s3");
}

#[tokio::test]
#[ignore = "requires S3/rustfs endpoint configured via KSMITH_TEST_S3_ENDPOINT"]
async fn s3_backend_round_trip_when_endpoint_configured() {
    let endpoint = std::env::var("KSMITH_TEST_S3_ENDPOINT")
        .expect("KSMITH_TEST_S3_ENDPOINT must be set for ignored S3 test");
    let bucket = std::env::var("KSMITH_TEST_S3_BUCKET").unwrap_or_else(|_| "ksmith-test".to_string());
    let region = std::env::var("KSMITH_TEST_S3_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    let access_key = std::env::var("KSMITH_TEST_S3_ACCESS_KEY").unwrap_or_else(|_| "rustfs".to_string());
    let secret_key = std::env::var("KSMITH_TEST_S3_SECRET_KEY").unwrap_or_else(|_| "rustfs".to_string());

    let mut cluster = ClusterConfig::default_single_node("s3-test");
    cluster.backup = BackupConfig {
        backend: BackupBackend::S3,
        fs_root: None,
        s3_endpoint: Some(endpoint),
        s3_bucket: Some(bucket),
        s3_region: Some(region),
        s3_prefix: Some(format!("test-run-{}", Utc::now().timestamp_millis())),
        s3_access_key: Some(access_key),
        s3_secret_key: Some(secret_key),
        schedule: None,
    };

    let op = build_operator(&cluster.backup).unwrap();
    let now = Utc::now();
    let name = default_backup_name(&BackupScope::Full, now);
    let snapshot = sanitize_config_snapshot(&cluster).unwrap();

    let meta = BackupMetadata {
        schema_version: BACKUP_SCHEMA_VERSION,
        name: name.clone(),
        created_at: now,
        scope: BackupScope::Full,
        cluster_id: cluster.cluster_id.clone(),
        broker_count: 1,
        nodes: cluster.nodes.clone(),
        ksmith_toml_snapshot: snapshot,
        topics: vec![TopicBackupMeta {
            name: "s3-topic".to_string(),
            partitions: 1,
            replication_factor: 1,
            configs: BTreeMap::new(),
            acls: Vec::new(),
            partition_files: Vec::new(),
        }],
        scram_users: Vec::new(),
        consumer_group_offsets: None,
    };
    let mut data = BTreeMap::new();
    data.insert(
        ("s3-topic".to_string(), 0),
        vec![PartitionRecord::from_tail_message(&TailMessage {
            topic: "s3-topic".to_string(),
            partition: 0,
            offset: 0,
            timestamp_ms: Some(1_700_000_000_000),
            key: Some(b"k".to_vec()),
            payload: Some(b"v".to_vec()),
            headers: Vec::new(),
        })],
    );

    let summary = write_bundle(&op, &meta, &data).await.unwrap();
    assert_eq!(summary.total_messages, 1);

    let listed = list_backups(&op).await.unwrap();
    assert!(listed.iter().any(|item| item.name == name));

    let details = get_backup(&op, &name).await.unwrap();
    assert_eq!(details.total_messages, 1);
    assert_eq!(details.total_bytes, summary.total_bytes);
}
