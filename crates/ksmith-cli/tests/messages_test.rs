use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use kafka_tail::{StartOffset, TailMessage};
use ksmith_config::ClusterConfig;
use serde_json::Value;

#[allow(dead_code)]
#[path = "../src/commands/messages.rs"]
mod messages;

use messages::{
    MessagesArgs, OutputFormat, build_messages_tail, format_message_json, format_message_pretty,
};

fn default_args(topic: &str) -> MessagesArgs {
    MessagesArgs {
        topic: topic.to_string(),
        partition: None,
        from_offset: None,
        limit: None,
        timeout_secs: 5,
        json: false,
        username: None,
        password: None,
        config: PathBuf::from("./ksmith.toml"),
    }
}

#[test]
fn build_messages_tail_defaults_to_non_committing_beginning() {
    let cluster = ClusterConfig::default_single_node("test-cluster");
    let args = default_args("events");

    let tail = build_messages_tail(&cluster, &args).expect("build tail");
    let cfg = tail.config();

    assert_eq!(cfg.topic, "events");
    assert_eq!(cfg.start_offset, StartOffset::Beginning);
    assert!(!cfg.start_offset.is_committed());
    assert!(!cfg.options.auto_commit);
    assert_eq!(cfg.options.timeout, Some(Duration::from_secs(5)));
    assert_eq!(cfg.options.max_messages, None);
    assert!(!cfg.options.extra_config.contains_key("group.id"));
}

#[test]
fn build_messages_tail_uses_from_offset_when_partition_or_offset_specified() {
    let cluster = ClusterConfig::default_single_node("test-cluster");

    let mut partition_only = default_args("events");
    partition_only.partition = Some(2);
    let tail_p = build_messages_tail(&cluster, &partition_only).expect("partition only");
    assert_eq!(
        tail_p.config().start_offset,
        StartOffset::Offset {
            partition: 2,
            offset: 0
        }
    );
    assert!(!tail_p.config().start_offset.is_committed());
    assert!(!tail_p.config().options.auto_commit);
    assert!(!tail_p.config().options.extra_config.contains_key("group.id"));

    let mut offset_only = default_args("events");
    offset_only.from_offset = Some(42);
    let tail_o = build_messages_tail(&cluster, &offset_only).expect("offset only");
    assert_eq!(
        tail_o.config().start_offset,
        StartOffset::Offset {
            partition: 0,
            offset: 42
        }
    );
    assert!(!tail_o.config().options.auto_commit);

    let mut both = default_args("events");
    both.partition = Some(3);
    both.from_offset = Some(99);
    both.limit = Some(15);
    both.timeout_secs = 12;
    let tail_both = build_messages_tail(&cluster, &both).expect("both partition and offset");
    assert_eq!(
        tail_both.config().start_offset,
        StartOffset::Offset {
            partition: 3,
            offset: 99
        }
    );
    assert_eq!(tail_both.config().options.max_messages, Some(15));
    assert_eq!(
        tail_both.config().options.timeout,
        Some(Duration::from_secs(12))
    );
    assert!(!tail_both.config().options.auto_commit);
    assert!(!tail_both.config().options.extra_config.contains_key("group.id"));
}

#[test]
fn build_messages_tail_rejects_invalid_inputs() {
    let cluster = ClusterConfig::default_single_node("test-cluster");

    let blank_topic = default_args("   ");
    assert!(build_messages_tail(&cluster, &blank_topic).is_err());

    let mut neg_partition = default_args("events");
    neg_partition.partition = Some(-1);
    assert!(build_messages_tail(&cluster, &neg_partition).is_err());

    let mut neg_offset = default_args("events");
    neg_offset.from_offset = Some(-5);
    assert!(build_messages_tail(&cluster, &neg_offset).is_err());
}

#[test]
fn output_format_maps_json_flag() {
    assert_eq!(OutputFormat::from_json_flag(false), OutputFormat::Pretty);
    assert_eq!(OutputFormat::from_json_flag(true), OutputFormat::Json);
}

#[test]
fn format_message_pretty_renders_utf8_and_iso_timestamp() {
    let msg = TailMessage {
        topic: "orders".to_string(),
        partition: 1,
        offset: 42,
        timestamp_ms: Some(1_700_000_000_000),
        key: Some(b"user-1".to_vec()),
        payload: Some(b"hello world".to_vec()),
        headers: vec![
            ("trace-id".to_string(), Some(b"abc".to_vec())),
            ("empty-hdr".to_string(), None),
        ],
    };

    let rendered = format_message_pretty(&msg);
    assert!(rendered.contains("partition=1"));
    assert!(rendered.contains("offset=42"));
    assert!(rendered.contains("timestamp=2023-11-14T22:13:20+00:00"));
    assert!(rendered.contains("key: user-1"));
    assert!(rendered.contains("headers: trace-id=abc, empty-hdr=none"));
    assert!(rendered.contains("payload: hello world"));
}

#[test]
fn format_message_pretty_handles_binary_fallback_and_absent_fields() {
    let binary_msg = TailMessage {
        topic: "bin".to_string(),
        partition: 0,
        offset: 7,
        timestamp_ms: None,
        key: Some(vec![0xff, 0x00, 0xab]),
        payload: Some(vec![0xbe, 0xef]),
        headers: vec![("sig".to_string(), Some(vec![0x80, 0xff]))],
    };

    let rendered = format_message_pretty(&binary_msg);
    assert!(rendered.contains("timestamp=none"));
    assert!(rendered.contains("key: 0xff00ab"));
    assert!(rendered.contains("headers: sig=0x80ff"));
    assert!(rendered.contains("payload: 0xbeef"));

    let empty_msg = TailMessage {
        topic: "bin".to_string(),
        partition: 0,
        offset: 8,
        timestamp_ms: None,
        key: None,
        payload: None,
        headers: Vec::new(),
    };

    let rendered_empty = format_message_pretty(&empty_msg);
    assert!(rendered_empty.contains("key: none"));
    assert!(rendered_empty.contains("headers: none"));
    assert!(rendered_empty.contains("payload: none"));
}

#[test]
fn format_message_json_produces_valid_single_line_json() {
    let msg = TailMessage {
        topic: "events".to_string(),
        partition: 2,
        offset: 10,
        timestamp_ms: Some(1_700_000_000_123),
        key: Some(b"k1".to_vec()),
        payload: Some(b"{\"ok\":true}".to_vec()),
        headers: vec![
            ("h1".to_string(), Some(b"v1".to_vec())),
            ("h2".to_string(), Some(vec![0xff, 0x10])),
            ("h3".to_string(), None),
        ],
    };

    let line = format_message_json(&msg).expect("serialize json");
    assert!(!line.contains('\n'), "json output must be single-line");
    assert!(!line.contains('\r'), "json output must be single-line");

    let parsed: Value = serde_json::from_str(&line).expect("valid json");
    assert_eq!(parsed["topic"], "events");
    assert_eq!(parsed["partition"], 2);
    assert_eq!(parsed["offset"], 10);
    assert_eq!(parsed["timestamp_ms"], 1_700_000_000_123_i64);
    assert_eq!(parsed["key"], "k1");
    assert_eq!(parsed["payload"], "{\"ok\":true}");
    assert_eq!(parsed["headers"][0]["key"], "h1");
    assert_eq!(parsed["headers"][0]["value"], "v1");
    assert_eq!(parsed["headers"][1]["key"], "h2");
    assert_eq!(parsed["headers"][1]["value"], "0xff10");
    assert_eq!(parsed["headers"][2]["key"], "h3");
    assert!(parsed["headers"][2]["value"].is_null());
}

#[test]
fn ksmith_messages_help_displays_expected_flags() {
    let binary = env!("CARGO_BIN_EXE_ksmith");
    let output = Command::new(binary)
        .args(["messages", "--help"])
        .output()
        .expect("failed to execute ksmith messages --help");

    assert!(
        output.status.success(),
        "messages --help failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("<TOPIC>"), "help should list topic arg: {stdout}");
    assert!(
        stdout.contains("[PARTITION]"),
        "help should list optional partition arg: {stdout}"
    );
    assert!(stdout.contains("--from-offset"), "help: {stdout}");
    assert!(stdout.contains("--limit"), "help: {stdout}");
    assert!(stdout.contains("--timeout-secs"), "help: {stdout}");
    assert!(stdout.contains("--json"), "help: {stdout}");
    assert!(stdout.contains("--username"), "help: {stdout}");
    assert!(stdout.contains("--password"), "help: {stdout}");
    assert!(stdout.contains("--config"), "help: {stdout}");
}
