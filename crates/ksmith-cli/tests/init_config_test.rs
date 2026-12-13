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
