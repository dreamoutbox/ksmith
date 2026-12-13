use std::process::Command;

use ksmith_config::ClusterConfig;
use tempfile::TempDir;

#[test]
fn ksmith_init_writes_config_and_errors_cleanly_on_second_run_without_force() {
    let dir = TempDir::new().expect("temp dir");
    let config_path = dir.path().join("ksmith.toml");
    let stack_dir = dir.path().join("stack");
    let binary = env!("CARGO_BIN_EXE_ksmith");

    let first = Command::new(binary)
        .args(["init", "--dry-run", "--config"])
        .arg(&config_path)
        .arg("--stack-dir")
        .arg(&stack_dir)
        .output()
        .expect("failed to execute ksmith init");

    assert!(
        first.status.success(),
        "first init should succeed, stderr: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(config_path.exists(), "ksmith.toml should be created");
    assert!(
        stack_dir.join("kafka-stack.yml").exists(),
        "kafka-stack.yml should be created"
    );
    assert!(
        stack_dir.join("kafka-entrypoint.sh").exists(),
        "kafka-entrypoint.sh should be created"
    );

    let loaded = ClusterConfig::load(&config_path).expect("generated config should load cleanly");
    assert_eq!(loaded.cluster_name, "ksmith-cluster");

    let second = Command::new(binary)
        .args(["init", "--dry-run", "--config"])
        .arg(&config_path)
        .arg("--stack-dir")
        .arg(&stack_dir)
        .output()
        .expect("failed to execute second ksmith init");

    assert!(
        !second.status.success(),
        "second init without --force must exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        stderr.contains("already exists"),
        "stderr should clearly explain file already exists, got: {stderr}"
    );
    assert!(
        !stderr.contains("panicked"),
        "second init should fail cleanly without panicking, got: {stderr}"
    );

    let after_failed = ClusterConfig::load(&config_path).expect("original config should remain");
    assert_eq!(after_failed.cluster_id, loaded.cluster_id);

    let forced = Command::new(binary)
        .args(["init", "--dry-run", "--config"])
        .arg(&config_path)
        .arg("--stack-dir")
        .arg(&stack_dir)
        .arg("--force")
        .output()
        .expect("failed to execute ksmith init --force");

    assert!(
        forced.status.success(),
        "init --force should succeed, stderr: {}",
        String::from_utf8_lossy(&forced.stderr)
    );

    let reloaded = ClusterConfig::load(&config_path).expect("overwritten config should load");
    assert_eq!(reloaded.cluster_name, "ksmith-cluster");
}

#[test]
fn ksmith_init_enable_auth_generates_certs_and_sasl_ssl_stack_without_storing_password() {
    let dir = TempDir::new().expect("temp dir");
    let config_path = dir.path().join("ksmith.toml");
    let stack_dir = dir.path().join("stack");
    let cert_dir = dir.path().join("certs");
    let binary = env!("CARGO_BIN_EXE_ksmith");

    let output = Command::new(binary)
        .args([
            "init",
            "--dry-run",
            "--enable-auth",
            "--admin-user",
            "kadmin",
            "--config",
        ])
        .arg(&config_path)
        .arg("--stack-dir")
        .arg(&stack_dir)
        .arg("--cert-dir")
        .arg(&cert_dir)
        .output()
        .expect("failed to execute ksmith init --enable-auth");

    assert!(
        output.status.success(),
        "init --enable-auth failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    assert!(cert_dir.join("ca.crt").exists());
    assert!(cert_dir.join("broker.pem").exists());

    let loaded = ClusterConfig::load(&config_path).expect("load auth config");
    assert!(loaded.auth.enabled);
    assert_eq!(loaded.auth.admin_user, "kadmin");

    let raw_toml = std::fs::read_to_string(&config_path).expect("read toml");
    assert!(!raw_toml.contains("password"), "ksmith.toml must not store passwords");

    let compose = std::fs::read_to_string(stack_dir.join("kafka-stack.yml")).expect("read stack");
    assert!(compose.contains("SASL_SSL://0.0.0.0:9092"));

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Generating TLS certificates"),
        "stderr should report TLS cert generation, got: {stderr}"
    );
    assert!(
        stderr.contains("Writing cluster config"),
        "stderr should report writing cluster config, got: {stderr}"
    );
    assert!(
        stderr.contains("Generating stack files"),
        "stderr should report stack file generation, got: {stderr}"
    );
}

#[test]
fn ksmith_init_backup_schedule_persists_cron_and_rejects_invalid_expression() {
    let dir = TempDir::new().expect("temp dir");
    let config_path = dir.path().join("ksmith.toml");
    let stack_dir = dir.path().join("stack");
    let binary = env!("CARGO_BIN_EXE_ksmith");

    let bad = Command::new(binary)
        .args([
            "init",
            "--dry-run",
            "--backup-schedule",
            "not-a-cron",
            "--config",
        ])
        .arg(&config_path)
        .arg("--stack-dir")
        .arg(&stack_dir)
        .output()
        .expect("execute ksmith init bad cron");
    assert!(!bad.status.success(), "invalid cron must fail");
    assert!(!config_path.exists(), "invalid cron must not write config");

    let ok = Command::new(binary)
        .args([
            "init",
            "--dry-run",
            "--backup-schedule",
            "0 3 * * *",
            "--config",
        ])
        .arg(&config_path)
        .arg("--stack-dir")
        .arg(&stack_dir)
        .output()
        .expect("execute ksmith init valid cron");
    assert!(
        ok.status.success(),
        "valid cron should succeed: {}",
        String::from_utf8_lossy(&ok.stderr)
    );

    let loaded = ClusterConfig::load(&config_path).expect("load config");
    assert_eq!(loaded.backup.schedule.as_deref(), Some("0 3 * * *"));

    let stdout = String::from_utf8_lossy(&ok.stdout);
    assert!(stdout.contains("backup create --scope full --non-interactive"));
    assert!(stdout.contains("# ksmith-backup:ksmith-cluster"));
}

#[test]
fn ksmith_init_external_addrs_configures_external_listeners_and_bootstrap_servers() {
    let dir = TempDir::new().expect("temp dir");
    let config_path = dir.path().join("ksmith.toml");
    let stack_dir = dir.path().join("stack");
    let binary = env!("CARGO_BIN_EXE_ksmith");

    let output = Command::new(binary)
        .args([
            "init",
            "--dry-run",
            "--cluster-name",
            "dev-cluster",
            "--nodes",
            "10.0.0.1,10.0.0.2,10.0.0.3",
            "--external-addrs",
            "localhost:19092,localhost:19093,localhost:19094",
            "--config",
        ])
        .arg(&config_path)
        .arg("--stack-dir")
        .arg(&stack_dir)
        .output()
        .expect("execute ksmith init --external-addrs");

    assert!(
        output.status.success(),
        "init --external-addrs failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let loaded = ClusterConfig::load(&config_path).expect("load config");
    assert_eq!(
        loaded.bootstrap_servers(),
        "localhost:19092,localhost:19093,localhost:19094"
    );

    let compose = std::fs::read_to_string(stack_dir.join("kafka-stack.yml")).expect("read stack");
    assert!(compose.contains("EXTERNAL://localhost:19092"));
    assert!(compose.contains("EXTERNAL://localhost:19093"));
    assert!(compose.contains("EXTERNAL://localhost:19094"));
}

#[test]
fn global_config_flag_works_before_between_and_after_subcommands_and_allows_override() {
    use clap::Parser;
    use ksmith_cli::cli::{Cli, RootCommand};
    use ksmith_cli::commands::backup::BackupCommand;

    let before = Cli::try_parse_from([
        "ksmith",
        "--config",
        "./dev/workspace/ksmith.toml",
        "backup",
        "list",
    ])
    .expect("parse --config before subcommand");
    let RootCommand::Backup(backup_before) = before.into_command() else {
        panic!("expected backup command");
    };
    let BackupCommand::List(list_before) = backup_before.command else {
        panic!("expected backup list");
    };
    assert_eq!(
        list_before.config.to_string_lossy(),
        "./dev/workspace/ksmith.toml"
    );

    let between = Cli::try_parse_from([
        "ksmith",
        "backup",
        "--config",
        "./mid.toml",
        "list",
    ])
    .expect("parse --config between subcommands");
    let RootCommand::Backup(backup_between) = between.into_command() else {
        panic!("expected backup command");
    };
    let BackupCommand::List(list_between) = backup_between.command else {
        panic!("expected backup list");
    };
    assert_eq!(list_between.config.to_string_lossy(), "./mid.toml");

    let after = Cli::try_parse_from(["ksmith", "backup", "list", "--config", "./after.toml"])
        .expect("parse --config after subcommand");
    let RootCommand::Backup(backup_after) = after.into_command() else {
        panic!("expected backup command");
    };
    let BackupCommand::List(list_after) = backup_after.command else {
        panic!("expected backup list");
    };
    assert_eq!(list_after.config.to_string_lossy(), "./after.toml");

    let overridden = Cli::try_parse_from([
        "ksmith",
        "--config",
        "./alias.toml",
        "backup",
        "list",
        "--config",
        "./override.toml",
    ])
    .expect("parse overridden --config");
    let RootCommand::Backup(backup_overridden) = overridden.into_command() else {
        panic!("expected backup command");
    };
    let BackupCommand::List(list_overridden) = backup_overridden.command else {
        panic!("expected backup list");
    };
    assert_eq!(list_overridden.config.to_string_lossy(), "./override.toml");

    let dir = TempDir::new().expect("temp dir");
    let config_path = dir.path().join("before.toml");
    let stack_dir = dir.path().join("stack");
    let binary = env!("CARGO_BIN_EXE_ksmith");

    let output = Command::new(binary)
        .arg("--config")
        .arg(&config_path)
        .args(["init", "--dry-run", "--stack-dir"])
        .arg(&stack_dir)
        .output()
        .expect("execute ksmith --config <path> init --dry-run");
    assert!(
        output.status.success(),
        "ksmith --config before init failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(config_path.exists(), "config written to global --config path");

    let topic_list = Cli::try_parse_from([
        "ksmith",
        "--config",
        "./dev/workspace/ksmith.toml",
        "topic",
        "list",
        "--json",
    ])
    .expect("parse topic list with global --config");
    let RootCommand::Topic(topic_args) = topic_list.into_command() else {
        panic!("expected topic command");
    };
    let ksmith_cli::commands::topic::TopicCommand::List(list_args) = topic_args.command else {
        panic!("expected topic list");
    };
    assert_eq!(list_args.config.to_string_lossy(), "./dev/workspace/ksmith.toml");
    assert!(list_args.json);

    let env_config_path = dir.path().join("from_env.toml");
    let env_stack_dir = dir.path().join("env-stack");
    let env_output = Command::new(binary)
        .env("KSMITH_CONFIG_PATH", &env_config_path)
        .args(["init", "--dry-run", "--stack-dir"])
        .arg(&env_stack_dir)
        .output()
        .expect("execute ksmith init --dry-run with KSMITH_CONFIG_PATH");
    assert!(
        env_output.status.success(),
        "ksmith with KSMITH_CONFIG_PATH failed: {}",
        String::from_utf8_lossy(&env_output.stderr)
    );
    assert!(
        env_config_path.exists(),
        "config written to KSMITH_CONFIG_PATH"
    );
}
