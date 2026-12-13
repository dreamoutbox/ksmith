use std::path::Path;
use std::sync::Mutex;

use ksmith_backup::{
    BackupError, CrontabRunner, ScheduleBackend, install_crontab_entry, merge_crontab,
    render_crontab_entry, validate_cron_expression,
};

struct MockCrontabRunner {
    contents: Mutex<String>,
}

impl MockCrontabRunner {
    fn with_existing(initial: &str) -> Self {
        Self {
            contents: Mutex::new(initial.to_string()),
        }
    }

    fn current(&self) -> String {
        self.contents.lock().expect("lock crontab").clone()
    }
}

impl CrontabRunner for MockCrontabRunner {
    fn read_crontab(&self) -> Result<String, BackupError> {
        Ok(self.current())
    }

    fn write_crontab(&self, contents: &str) -> Result<(), BackupError> {
        *self.contents.lock().expect("lock crontab") = contents.to_string();
        Ok(())
    }
}

#[test]
fn schedule_backend_displays_crontab() {
    assert_eq!(ScheduleBackend::default().to_string(), "crontab");
}

#[test]
fn cron_validation_accepts_valid_and_rejects_invalid_expressions() {
    for valid in [
        "0 2 * * *",
        "*/15 * * * 1-5",
        "30 4 1,15 * 0",
        "0 0 1 1 7",
        "5-55/10 8-18 * 1-6 1,3,5",
    ] {
        assert!(
            validate_cron_expression(valid).is_ok(),
            "expected valid cron '{valid}'"
        );
    }

    for invalid in [
        "",
        "* * * *",
        "* * * * * *",
        "60 * * * *",
        "* 24 * * *",
        "* * 0 * *",
        "* * * 13 *",
        "* * * * 8",
        "*/0 * * * *",
        "10-5 * * * *",
        "0 2 * * *\n* * * * *",
        "daily",
    ] {
        assert!(
            validate_cron_expression(invalid).is_err(),
            "expected invalid cron '{invalid}'"
        );
    }
}

#[test]
fn render_and_merge_crontab_are_idempotent_and_preserve_unrelated_entries() {
    let entry_v1 = render_crontab_entry(
        "prod",
        "0 2 * * *",
        Path::new("ksmith"),
        Path::new("./ksmith.toml"),
    )
    .expect("render v1");
    assert!(entry_v1.contains("backup create --scope full --non-interactive --config ./ksmith.toml"));
    assert!(entry_v1.ends_with("# ksmith-backup:prod"));

    let existing = "0 1 * * * /usr/local/bin/other-job\n0 3 * * * ksmith backup create --scope full --non-interactive --config ./staging.toml # ksmith-backup:staging\n";
    let once = merge_crontab(existing, "prod", &entry_v1);
    assert!(once.contains("/usr/local/bin/other-job"));
    assert!(once.contains("# ksmith-backup:staging"));
    assert_eq!(once.matches("# ksmith-backup:prod").count(), 1);

    let entry_v2 = render_crontab_entry(
        "prod",
        "30 4 * * *",
        Path::new("ksmith"),
        Path::new("./ksmith.toml"),
    )
    .expect("render v2");
    let twice = merge_crontab(&once, "prod", &entry_v2);
    assert!(twice.contains("/usr/local/bin/other-job"));
    assert!(twice.contains("# ksmith-backup:staging"));
    assert_eq!(twice.matches("# ksmith-backup:prod").count(), 1);
    assert!(twice.contains("30 4 * * *"));
    assert!(!twice.contains("0 2 * * *"));
}

#[test]
fn install_crontab_entry_updates_mock_runner() {
    let runner = MockCrontabRunner::with_existing("15 * * * * /bin/echo hi\n");
    let installed = install_crontab_entry(
        &runner,
        "demo",
        "0 */6 * * *",
        Path::new("./target/debug/ksmith"),
        Path::new("./my cluster/ksmith.toml"),
    )
    .expect("install crontab");

    assert!(installed.contains("'./my cluster/ksmith.toml'"));
    let body = runner.current();
    assert!(body.contains("/bin/echo hi"));
    assert!(body.contains("# ksmith-backup:demo"));
    assert!(body.ends_with('\n'));
}
