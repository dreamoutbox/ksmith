use std::path::PathBuf;
use std::process::{Command, Stdio};

#[allow(dead_code)]
#[path = "../src/commands/consumer.rs"]
mod consumer;

#[allow(dead_code)]
#[path = "../src/commands/producer.rs"]
mod producer;

use consumer::{
    ConsumerArgs, ConsumerStartMode, format_consumer_equivalent_command, resolve_consumer_mode,
};
use producer::{
    ProducerArgs, ProducerInputMode, format_producer_equivalent_command, resolve_input_mode,
};

fn default_producer_args() -> ProducerArgs {
    ProducerArgs {
        topic: Some("events".to_string()),
        message: None,
        key: None,
        partition: None,
        username: None,
        password: None,
        config: PathBuf::from("./ksmith.toml"),
    }
}

fn default_consumer_args() -> ConsumerArgs {
    ConsumerArgs {
        topic: Some("events".to_string()),
        group: None,
        from_beginning: false,
        from_offset: None,
        partition: None,
        resume: false,
        limit: None,
        timeout_secs: None,
        username: None,
        password: None,
        config: PathBuf::from("./ksmith.toml"),
    }
}

#[test]
fn resolve_input_mode_handles_oneshot_pipe_and_repl() {
    assert_eq!(
        resolve_input_mode(Some("hello world"), true),
        ProducerInputMode::OneShot("hello world".to_string())
    );
    assert_eq!(
        resolve_input_mode(Some("hello"), false),
        ProducerInputMode::OneShot("hello".to_string())
    );
    assert_eq!(resolve_input_mode(None, false), ProducerInputMode::StdinPipe);
    assert_eq!(resolve_input_mode(None, true), ProducerInputMode::Repl);
}

#[test]
fn resolve_consumer_mode_handles_all_four_valid_modes() {
    let latest = resolve_consumer_mode(&default_consumer_args()).expect("default should be Latest");
    assert_eq!(latest, ConsumerStartMode::Latest);

    let mut beginning_args = default_consumer_args();
    beginning_args.from_beginning = true;
    assert_eq!(
        resolve_consumer_mode(&beginning_args).expect("from_beginning"),
        ConsumerStartMode::Beginning
    );

    let mut offset_default_partition = default_consumer_args();
    offset_default_partition.from_offset = Some(42);
    assert_eq!(
        resolve_consumer_mode(&offset_default_partition).expect("from_offset defaults partition"),
        ConsumerStartMode::Offset {
            partition: 0,
            offset: 42,
        }
    );

    let mut offset_explicit_partition = default_consumer_args();
    offset_explicit_partition.from_offset = Some(7);
    offset_explicit_partition.partition = Some(3);
    assert_eq!(
        resolve_consumer_mode(&offset_explicit_partition).expect("from_offset with partition"),
        ConsumerStartMode::Offset {
            partition: 3,
            offset: 7,
        }
    );

    let mut resume_args = default_consumer_args();
    resume_args.resume = true;
    resume_args.group = Some("analytics".to_string());
    assert_eq!(
        resolve_consumer_mode(&resume_args).expect("resume with group"),
        ConsumerStartMode::Resume {
            group: "analytics".to_string(),
        }
    );
}

#[test]
fn resolve_consumer_mode_rejects_conflicting_and_incomplete_flags() {
    let mut beginning_and_offset = default_consumer_args();
    beginning_and_offset.from_beginning = true;
    beginning_and_offset.from_offset = Some(10);
    assert!(resolve_consumer_mode(&beginning_and_offset).is_err());

    let mut beginning_and_resume = default_consumer_args();
    beginning_and_resume.from_beginning = true;
    beginning_and_resume.resume = true;
    beginning_and_resume.group = Some("g1".to_string());
    assert!(resolve_consumer_mode(&beginning_and_resume).is_err());

    let mut offset_and_resume = default_consumer_args();
    offset_and_resume.from_offset = Some(5);
    offset_and_resume.resume = true;
    offset_and_resume.group = Some("g1".to_string());
    assert!(resolve_consumer_mode(&offset_and_resume).is_err());

    let mut resume_without_group = default_consumer_args();
    resume_without_group.resume = true;
    let err = resolve_consumer_mode(&resume_without_group).expect_err("resume requires group");
    assert!(err.to_string().contains("--group"));

    let mut partition_without_offset = default_consumer_args();
    partition_without_offset.partition = Some(1);
    assert!(resolve_consumer_mode(&partition_without_offset).is_err());

    let mut negative_offset = default_consumer_args();
    negative_offset.from_offset = Some(-1);
    assert!(resolve_consumer_mode(&negative_offset).is_err());

    let mut group_without_resume = default_consumer_args();
    group_without_resume.group = Some("g1".to_string());
    assert!(resolve_consumer_mode(&group_without_resume).is_err());
}

#[test]
fn format_producer_equivalent_command_includes_flags_and_omits_password() {
    let mut args = default_producer_args();
    args.message = Some("hello world".to_string());
    args.key = Some("user-1".to_string());
    args.partition = Some(2);
    args.username = Some("alice".to_string());
    args.password = Some("super-secret-password".to_string());
    args.config = PathBuf::from("./custom.toml");

    let cmd = format_producer_equivalent_command(&args, "orders");
    assert!(cmd.starts_with("ksmith producer orders"));
    assert!(cmd.contains("--config ./custom.toml"));
    assert!(cmd.contains("--message 'hello world'"));
    assert!(cmd.contains("--key user-1"));
    assert!(cmd.contains("--partition 2"));
    assert!(cmd.contains("--username alice"));
    assert!(!cmd.contains("--password"));
    assert!(!cmd.contains("super-secret-password"));
}

#[test]
fn format_consumer_equivalent_command_includes_flags_and_omits_password() {
    let mut args = default_consumer_args();
    args.limit = Some(25);
    args.timeout_secs = Some(10);
    args.username = Some("bob".to_string());
    args.password = Some("top-secret-pw".to_string());
    args.config = PathBuf::from("./cluster.toml");

    let offset_cmd = format_consumer_equivalent_command(
        &args,
        "orders",
        &ConsumerStartMode::Offset {
            partition: 2,
            offset: 99,
        },
    );
    assert!(offset_cmd.starts_with("ksmith consumer orders"));
    assert!(offset_cmd.contains("--from-offset 99"));
    assert!(offset_cmd.contains("--partition 2"));
    assert!(offset_cmd.contains("--limit 25"));
    assert!(offset_cmd.contains("--timeout-secs 10"));
    assert!(offset_cmd.contains("--username bob"));
    assert!(offset_cmd.contains("--config ./cluster.toml"));
    assert!(!offset_cmd.contains("--password"));
    assert!(!offset_cmd.contains("top-secret-pw"));

    let resume_cmd = format_consumer_equivalent_command(
        &args,
        "orders",
        &ConsumerStartMode::Resume {
            group: "billing".to_string(),
        },
    );
    assert!(resume_cmd.contains("--resume"));
    assert!(resume_cmd.contains("--group billing"));
    assert!(!resume_cmd.contains("--password"));
    assert!(!resume_cmd.contains("top-secret-pw"));
}

#[test]
fn non_tty_missing_topic_exits_nonzero_cleanly_for_producer_and_consumer() {
    let binary = env!("CARGO_BIN_EXE_ksmith");

    for subcommand in ["producer", "consumer"] {
        let output = Command::new(binary)
            .arg(subcommand)
            .stdin(Stdio::null())
            .output()
            .expect("failed to execute ksmith");

        assert!(
            !output.status.success(),
            "ksmith {subcommand} without topic in non-TTY must exit non-zero"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("topic is required in non-interactive mode"),
            "unexpected stderr for ksmith {subcommand}: {stderr}"
        );
        assert!(
            !stderr.contains("panicked"),
            "ksmith {subcommand} should not panic: {stderr}"
        );
    }
}
