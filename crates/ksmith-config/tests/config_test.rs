use std::str::FromStr;

use ksmith_config::{
    AuthMechanism, BackupBackend, ClusterConfig, ConfigError, DEFAULT_BROKER_PORT,
    DEFAULT_CONTROLLER_PORT, DEFAULT_KAFKA_IMAGE, NodeConfig, NodeRole, TopicDefaults,
    generate_cluster_id, validate_cluster_config,
};
use tempfile::TempDir;

#[test]
fn generate_cluster_id_is_22_char_base64url() {
    let id_one = generate_cluster_id();
    let id_two = generate_cluster_id();

    assert_eq!(id_one.len(), 22);
    assert_eq!(id_two.len(), 22);
    assert_ne!(id_one, id_two);
    assert!(
        id_one
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
    );
}

#[test]
fn node_role_display_and_from_str_round_trip() {
    for (raw, expected) in [
        ("combined", NodeRole::Combined),
        ("controller", NodeRole::Controller),
        ("broker", NodeRole::Broker),
        (" COMBINED ", NodeRole::Combined),
    ] {
        let parsed = NodeRole::from_str(raw).expect("role should parse");
        assert_eq!(parsed, expected);
    }

    assert_eq!(NodeRole::Combined.to_string(), "combined");
    assert_eq!(NodeRole::Controller.to_string(), "controller");
    assert_eq!(NodeRole::Broker.to_string(), "broker");
    assert!(matches!(
        NodeRole::from_str("observer"),
        Err(ConfigError::Validation(_))
    ));
}

#[test]
fn toml_round_trip_single_node_and_defaults() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("nested").join("ksmith.toml");

    let original = ClusterConfig::default_single_node("round-trip");
    assert_eq!(original.kafka_image, DEFAULT_KAFKA_IMAGE);
    assert_eq!(original.nodes[0].broker_port, DEFAULT_BROKER_PORT);
    assert_eq!(original.nodes[0].controller_port, DEFAULT_CONTROLLER_PORT);
    assert_eq!(original.auth.mechanism, AuthMechanism::ScramSha512);
    assert_eq!(original.backup.backend, BackupBackend::Fs);
    assert_eq!(original.bootstrap_servers(), "localhost:9092");

    original.save(&path).expect("save should succeed");
    let loaded = ClusterConfig::load(&path).expect("load should succeed");

    assert_eq!(loaded, original);
}

#[test]
fn save_if_absent_respects_force_flag() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("ksmith.toml");

    let first = ClusterConfig::default_single_node("first-cluster");
    first
        .save_if_absent(&path, false)
        .expect("initial write should succeed");

    let second = ClusterConfig::default_single_node("second-cluster");
    let err = second
        .save_if_absent(&path, false)
        .expect_err("second write without force must fail");
    assert!(matches!(err, ConfigError::AlreadyExists { .. }));

    let still_first = ClusterConfig::load(&path).expect("original file should be intact");
    assert_eq!(still_first.cluster_name, "first-cluster");

    second
        .save_if_absent(&path, true)
        .expect("write with force=true should overwrite");
    let overwritten = ClusterConfig::load(&path).expect("overwritten file should load");
    assert_eq!(overwritten.cluster_name, "second-cluster");
}

#[test]
fn validation_single_node_combined_ok_and_broker_only_fails() {
    let valid = ClusterConfig::default_single_node("single-ok");
    assert!(validate_cluster_config(&valid).is_ok());

    let mut invalid = valid.clone();
    invalid.nodes[0].role = NodeRole::Broker;
    let err = validate_cluster_config(&invalid).expect_err("single broker-only node must fail");
    assert!(matches!(err, ConfigError::Validation(_)));

    let mut controller_only = valid;
    controller_only.nodes[0].role = NodeRole::Controller;
    let err = validate_cluster_config(&controller_only)
        .expect_err("single controller-only node must fail");
    assert!(matches!(err, ConfigError::Validation(_)));
}

#[test]
fn validation_multi_node_controller_and_broker_topologies() {
    let mut two_controllers = ClusterConfig::default_single_node("two-ctrl");
    two_controllers.nodes = vec![
        NodeConfig::new(1, "node-1", NodeRole::Controller),
        NodeConfig::new(2, "node-2", NodeRole::Controller),
        NodeConfig::new(3, "node-3", NodeRole::Broker),
    ];
    let err = validate_cluster_config(&two_controllers).expect_err("2 controllers must fail");
    assert!(matches!(err, ConfigError::Validation(_)));

    let mut four_controllers = ClusterConfig::default_single_node("four-ctrl");
    four_controllers.nodes = vec![
        NodeConfig::new(1, "node-1", NodeRole::Controller),
        NodeConfig::new(2, "node-2", NodeRole::Controller),
        NodeConfig::new(3, "node-3", NodeRole::Controller),
        NodeConfig::new(4, "node-4", NodeRole::Controller),
        NodeConfig::new(5, "node-5", NodeRole::Broker),
    ];
    let err = validate_cluster_config(&four_controllers).expect_err("4 controllers must fail");
    assert!(matches!(err, ConfigError::Validation(_)));

    let mut three_ctrl_three_broker = ClusterConfig::default_single_node("six-node");
    three_ctrl_three_broker.nodes = vec![
        NodeConfig::new(1, "ctrl-1", NodeRole::Controller),
        NodeConfig::new(2, "ctrl-2", NodeRole::Controller),
        NodeConfig::new(3, "ctrl-3", NodeRole::Controller),
        NodeConfig::new(4, "broker-1", NodeRole::Broker),
        NodeConfig::new(5, "broker-2", NodeRole::Broker),
        NodeConfig::new(6, "broker-3", NodeRole::Broker),
    ];
    three_ctrl_three_broker.defaults = TopicDefaults {
        partitions: 3,
        replication_factor: 3,
    };
    assert!(validate_cluster_config(&three_ctrl_three_broker).is_ok());
    assert_eq!(three_ctrl_three_broker.controller_nodes().len(), 3);
    assert_eq!(three_ctrl_three_broker.broker_nodes().len(), 3);
    assert_eq!(
        three_ctrl_three_broker.bootstrap_servers(),
        "broker-1:9092,broker-2:9092,broker-3:9092"
    );
}

#[test]
fn validation_rejects_duplicate_node_id_and_host() {
    let hosts = vec![
        "vps-1".to_string(),
        "vps-2".to_string(),
        "vps-3".to_string(),
    ];
    let base = ClusterConfig::default_multi_node("multi", &hosts).expect("3 hosts valid");

    let mut dup_id = base.clone();
    dup_id.nodes[1].id = dup_id.nodes[0].id;
    assert!(matches!(
        validate_cluster_config(&dup_id),
        Err(ConfigError::Validation(_))
    ));

    let mut dup_host = base.clone();
    dup_host.nodes[2].host = "vps-1".to_string();
    assert!(matches!(
        validate_cluster_config(&dup_host),
        Err(ConfigError::Validation(_))
    ));

    let mut empty_host = base;
    empty_host.nodes[1].host = "   ".to_string();
    assert!(matches!(
        validate_cluster_config(&empty_host),
        Err(ConfigError::Validation(_))
    ));
}

#[test]
fn validation_rejects_rf_greater_than_broker_count_and_invalid_defaults() {
    let mut cfg = ClusterConfig::default_single_node("rf-check");
    cfg.defaults.replication_factor = 2;
    assert!(matches!(
        validate_cluster_config(&cfg),
        Err(ConfigError::Validation(_))
    ));

    cfg.defaults.replication_factor = 1;
    cfg.defaults.partitions = 0;
    assert!(matches!(
        validate_cluster_config(&cfg),
        Err(ConfigError::Validation(_))
    ));
}

#[test]
fn validation_s3_requires_bucket_and_endpoint() {
    let mut missing_bucket = ClusterConfig::default_single_node("s3-check");
    missing_bucket.backup.backend = BackupBackend::S3;
    missing_bucket.backup.s3_endpoint = Some("http://localhost:9000".to_string());
    assert!(matches!(
        validate_cluster_config(&missing_bucket),
        Err(ConfigError::Validation(_))
    ));

    let mut missing_endpoint = ClusterConfig::default_single_node("s3-check");
    missing_endpoint.backup.backend = BackupBackend::S3;
    missing_endpoint.backup.s3_bucket = Some("kafka-backups".to_string());
    assert!(matches!(
        validate_cluster_config(&missing_endpoint),
        Err(ConfigError::Validation(_))
    ));

    let mut valid_s3 = missing_endpoint;
    valid_s3.backup.s3_endpoint = Some("http://localhost:9000".to_string());
    assert!(validate_cluster_config(&valid_s3).is_ok());
}

#[test]
fn default_multi_node_rejects_two_hosts() {
    let hosts = vec!["vps-1".to_string(), "vps-2".to_string()];
    let err = ClusterConfig::default_multi_node("two-hosts", &hosts)
        .expect_err("two hosts cannot form a valid quorum");
    assert!(matches!(err, ConfigError::Validation(_)));
}

#[test]
fn external_listener_uses_external_bootstrap_and_validates_invariants() {
    let hosts = vec![
        "10.0.0.1".to_string(),
        "10.0.0.2".to_string(),
        "10.0.0.3".to_string(),
    ];
    let mut cfg = ClusterConfig::default_multi_node("dind", &hosts).expect("valid 3-node");
    for (idx, node) in cfg.nodes.iter_mut().enumerate() {
        node.external_host = Some("localhost".to_string());
        node.external_port = Some(19092 + idx as u16);
    }

    assert!(validate_cluster_config(&cfg).is_ok());
    assert_eq!(
        cfg.bootstrap_servers(),
        "localhost:19092,localhost:19093,localhost:19094"
    );

    let mut missing_port = cfg.clone();
    missing_port.nodes[0].external_port = None;
    assert!(matches!(
        validate_cluster_config(&missing_port),
        Err(ConfigError::Validation(_))
    ));

    let mut port_clash = cfg.clone();
    port_clash.nodes[0].external_port = Some(9092);
    assert!(matches!(
        validate_cluster_config(&port_clash),
        Err(ConfigError::Validation(_))
    ));

    let mut dup_external = cfg;
    dup_external.nodes[1].external_port = Some(19092);
    assert!(matches!(
        validate_cluster_config(&dup_external),
        Err(ConfigError::Validation(_))
    ));
}

#[test]
fn kafka_heap_opts_defaults_to_small_value_and_parses_overrides() {
    let single = ClusterConfig::default_single_node("local");
    assert_eq!(single.kafka_heap_opts, ksmith_config::DEFAULT_KAFKA_HEAP_OPTS);

    let legacy_toml = r#"
cluster_name = "legacy"
cluster_id = "abcdefghijklmnopqrstuv"
kafka_image = "apache/kafka:4.4.0"

[[nodes]]
id = 1
host = "localhost"
role = "combined"
"#;
    let parsed: ClusterConfig = toml::from_str(legacy_toml).expect("legacy toml should deserialize");
    assert_eq!(parsed.kafka_heap_opts, ksmith_config::DEFAULT_KAFKA_HEAP_OPTS);

    let custom_toml = format!(
        "{legacy_toml}\n",
    );
    let mut custom: ClusterConfig = toml::from_str(&custom_toml).unwrap();
    custom.kafka_heap_opts = "-Xmx1g -Xms1g".to_string();
    let encoded = toml::to_string_pretty(&custom).unwrap();
    assert!(encoded.contains("kafka_heap_opts = \"-Xmx1g -Xms1g\""));
}
