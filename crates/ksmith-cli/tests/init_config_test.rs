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
