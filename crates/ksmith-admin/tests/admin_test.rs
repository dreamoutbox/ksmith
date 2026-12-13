use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use ksmith_admin::{
    AdminError, KafkaAdmin, PartitionInfo, TopicSpec, format_partitions_table,
    resolve_topic_defaults, validate_topic_spec,
};
use ksmith_config::{ClusterConfig, TopicDefaults};

fn multi_node_cluster() -> ClusterConfig {
    let hosts = vec![
        "broker-1".to_string(),
        "broker-2".to_string(),
        "broker-3".to_string(),
    ];
    ClusterConfig::default_multi_node("prod", &hosts).expect("valid 3-node cluster")
}

fn sample_spec(name: &str, partitions: i32, replication_factor: i32) -> TopicSpec {
    TopicSpec {
        name: name.to_string(),
        partitions,
        replication_factor,
        configs: BTreeMap::new(),
    }
}

#[test]
fn resolve_topic_defaults_single_node_uses_one_by_one() {
    let single = ClusterConfig::default_single_node("local");
    assert_eq!(resolve_topic_defaults(&single, None, None), (1, 1));
}

#[test]
fn resolve_topic_defaults_single_node_falls_back_when_defaults_exceed_brokers() {
    let mut single = ClusterConfig::default_single_node("local");
    single.defaults = TopicDefaults {
        partitions: 3,
        replication_factor: 3,
    };
    assert_eq!(resolve_topic_defaults(&single, None, None), (1, 1));
}

#[test]
fn resolve_topic_defaults_three_node_uses_three_by_three() {
    let multi = multi_node_cluster();
    assert_eq!(resolve_topic_defaults(&multi, None, None), (3, 3));
}

#[test]
fn resolve_topic_defaults_respects_cli_overrides() {
    let single = ClusterConfig::default_single_node("local");
    assert_eq!(resolve_topic_defaults(&single, Some(6), None), (6, 1));
    assert_eq!(resolve_topic_defaults(&single, Some(4), Some(1)), (4, 1));

    let multi = multi_node_cluster();
    assert_eq!(resolve_topic_defaults(&multi, Some(12), None), (12, 3));
    assert_eq!(resolve_topic_defaults(&multi, None, Some(2)), (3, 2));
    assert_eq!(resolve_topic_defaults(&multi, Some(9), Some(2)), (9, 2));
}

#[test]
fn validate_topic_spec_accepts_valid_spec() {
    let spec = sample_spec("orders", 3, 1);
    assert!(validate_topic_spec(&spec).is_ok());
}

#[test]
fn validate_topic_spec_rejects_empty_name() {
    let empty = sample_spec("", 1, 1);
    assert!(matches!(
        validate_topic_spec(&empty),
        Err(AdminError::InvalidConfig(_))
    ));

    let whitespace = sample_spec("   ", 1, 1);
    assert!(matches!(
        validate_topic_spec(&whitespace),
        Err(AdminError::InvalidConfig(_))
    ));
}

#[test]
fn validate_topic_spec_rejects_non_positive_partitions_or_rf() {
    let zero_partitions = sample_spec("events", 0, 1);
    assert!(matches!(
        validate_topic_spec(&zero_partitions),
        Err(AdminError::InvalidConfig(_))
    ));

    let negative_partitions = sample_spec("events", -2, 1);
    assert!(matches!(
        validate_topic_spec(&negative_partitions),
        Err(AdminError::InvalidConfig(_))
    ));

    let zero_rf = sample_spec("events", 1, 0);
    assert!(matches!(
        validate_topic_spec(&zero_rf),
        Err(AdminError::InvalidConfig(_))
    ));

    let negative_rf = sample_spec("events", 1, -1);
    assert!(matches!(
        validate_topic_spec(&negative_rf),
        Err(AdminError::InvalidConfig(_))
    ));
}

#[test]
fn partition_info_message_count_computes_non_negative_delta() {
    let populated = PartitionInfo {
        id: 0,
        leader: 1,
        replicas: vec![1, 2, 3],
        isr: vec![1, 2],
        low_watermark: 10,
        high_watermark: 42,
    };
    assert_eq!(populated.message_count(), 32);

    let empty = PartitionInfo {
        id: 1,
        leader: 2,
        replicas: vec![2],
        isr: vec![2],
        low_watermark: 5,
        high_watermark: 5,
    };
    assert_eq!(empty.message_count(), 0);

    let uninitialized = PartitionInfo {
        id: 2,
        leader: -1,
        replicas: vec![],
        isr: vec![],
        low_watermark: 5,
        high_watermark: 2,
    };
    assert_eq!(uninitialized.message_count(), 0);
}

#[test]
fn format_partitions_table_renders_headers_and_rows() {
    let partitions = vec![
        PartitionInfo {
            id: 0,
            leader: 1,
            replicas: vec![1, 2, 3],
            isr: vec![1, 2, 3],
            low_watermark: 0,
            high_watermark: 125,
        },
        PartitionInfo {
            id: 1,
            leader: 2,
            replicas: vec![2, 3, 1],
            isr: vec![2, 3],
            low_watermark: 10,
            high_watermark: 40,
        },
    ];

    let rendered = format_partitions_table("payments", &partitions);
    let lines: Vec<&str> = rendered.lines().collect();
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[0], "Topic: payments");
    assert!(lines[1].contains("PARTITION"));
    assert!(lines[1].contains("LEADER"));
    assert!(lines[1].contains("REPLICAS"));
    assert!(lines[1].contains("ISR"));
    assert!(lines[1].contains("LOW"));
    assert!(lines[1].contains("HIGH"));
    assert!(lines[1].contains("MESSAGES"));
    assert!(lines[2].contains("1,2,3"));
    assert!(lines[2].contains("125"));
    assert!(lines[3].contains("2,3"));
    assert!(lines[3].contains("30"));
}

#[test]
fn format_partitions_table_handles_empty_partition_slice() {
    let rendered = format_partitions_table("empty-topic", &[]);
    assert_eq!(rendered, "Topic: empty-topic\n(no partitions)");
}

#[tokio::test]
#[ignore = "requires a live Kafka broker configured via KSMITH_TEST_BROKERS"]
async fn live_broker_topic_and_partition_lifecycle() {
    let brokers = std::env::var("KSMITH_TEST_BROKERS")
        .expect("KSMITH_TEST_BROKERS must be set when running ignored live broker test");
    let admin = KafkaAdmin::from_bootstrap_servers(&brokers).expect("create KafkaAdmin");

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos();
    let topic_name = format!("ksmith-admin-test-{nanos}");

    let mut configs = BTreeMap::new();
    configs.insert("retention.ms".to_string(), "60000".to_string());

    let spec = TopicSpec {
        name: topic_name.clone(),
        partitions: 2,
        replication_factor: 1,
        configs,
    };

    admin.create_topic(&spec).await.expect("create topic");

    let duplicate_err = admin
        .create_topic(&spec)
        .await
        .expect_err("creating duplicate topic must fail");
    assert!(matches!(duplicate_err, AdminError::TopicAlreadyExists(_)));

    let topics = admin.list_topics().await.expect("list topics");
    assert!(topics.contains(&topic_name));
    assert!(!topics.iter().any(|name| name.starts_with("__")));

    let description = admin
        .describe_topic(&topic_name)
        .await
        .expect("describe topic");
    assert_eq!(description.name, topic_name);
    assert_eq!(description.partitions.len(), 2);
    assert_eq!(
        description.configs.get("retention.ms").map(String::as_str),
        Some("60000")
    );

    let partitions = admin
        .get_partitions(&topic_name)
        .await
        .expect("get partitions");
    assert_eq!(partitions.len(), 2);
    assert_eq!(partitions[0].id, 0);
    assert_eq!(partitions[1].id, 1);

    admin.delete_topic(&topic_name).await.expect("delete topic");
}
