use std::path::PathBuf;
use std::process::{Command, Stdio};

use ksmith_backup::BackupScope;
use ksmith_cli::command_echo::{CommandEcho, shell_quote};
use ksmith_cli::commands::auth::{
    ListUsersArgs, UpsertUserArgs, format_auth_list_echo, format_auth_upsert_echo,
};
use ksmith_cli::commands::backup::{
    BackupScopeArg, CreateBackupArgs, GetBackupArgs, ListBackupsArgs, RestoreBackupArgs,
    format_create_echo, format_get_echo, format_list_echo, format_restore_echo,
};
use ksmith_cli::commands::messages::{MessagesArgs, format_messages_echo};
use ksmith_cli::commands::node::{
    NodeAddArgs, NodeRemoveArgs, NodeRoleArg, format_node_add_echo, format_node_remove_echo,
};
use ksmith_cli::commands::partitions::{GetPartitionsArgs, format_partitions_get_echo};
use ksmith_cli::commands::topic::{
    CreateTopicArgs, DeleteTopicArgs, GetTopicArgs, ListTopicsArgs, format_topic_create_echo,
    format_topic_delete_echo, format_topic_get_echo, format_topic_list_echo,
};
use ksmith_cli::prompt::InteractivePrompter;
use ksmith_config::NodeRole;

#[test]
fn command_echo_and_shell_quote_handle_special_characters() {
    assert_eq!(shell_quote("orders"), "orders");
    assert_eq!(shell_quote("./ksmith.toml"), "./ksmith.toml");
    assert_eq!(shell_quote("0 2 * * *"), "'0 2 * * *'");
    assert_eq!(shell_quote("a'b"), "'a'\\''b'");
    assert_eq!(shell_quote(""), "''");

    let cmd = CommandEcho::new(&["topic", "create"])
        .arg("my topic")
        .flag("--partitions", 3)
        .bool_flag("--dry-run", false)
        .bool_flag("--force", true)
        .render();
    assert_eq!(
        cmd,
        "ksmith topic create 'my topic' --partitions 3 --force"
    );
}

#[test]
fn interactive_prompter_handles_non_tty_defaults_and_missing_required() {
    let prompter = InteractivePrompter::with_interactive(false);
    assert!(!prompter.is_interactive());

    assert_eq!(
        prompter
            .require_text(Some("  events  "), "topic")
            .expect("provided text"),
        "events"
    );
    assert!(prompter.require_text(None, "topic").is_err());
    assert!(prompter.require_text(Some("   "), "topic").is_err());

    assert_eq!(
        prompter
            .text_with_default(None, "Cluster name", "ksmith-cluster")
            .expect("default text"),
        "ksmith-cluster"
    );
    assert_eq!(
        prompter
            .select_index("Role", &["broker", "controller"], 1)
            .expect("default selection"),
        1
    );
}

#[test]
fn all_subcommand_echo_helpers_include_defaults_and_omit_secrets() {
    let cfg = PathBuf::from("./ksmith.toml");
    let stack = PathBuf::from("./ksmith-stack");

    let node_add = format_node_add_echo(
        &NodeAddArgs {
            host: None,
            role: Some(NodeRoleArg::Controller),
            config: cfg.clone(),
            stack_dir: stack.clone(),
            dry_run: true,
        },
        "vps-4",
        NodeRole::Controller,
    )
    .render();
    assert_eq!(
        node_add,
        "ksmith node add vps-4 --role controller --config ./ksmith.toml --stack-dir ./ksmith-stack --dry-run"
    );

    let node_rm = format_node_remove_echo(
        &NodeRemoveArgs {
            host: None,
            force: true,
            config: cfg.clone(),
            stack_dir: stack,
            dry_run: false,
        },
        "vps-4",
    )
    .render();
    assert_eq!(
        node_rm,
        "ksmith node remove vps-4 --force --config ./ksmith.toml --stack-dir ./ksmith-stack"
    );

    let topic_create = format_topic_create_echo(
        &CreateTopicArgs {
            name: None,
            partitions: None,
            replication_factor: None,
            config_entries: vec!["retention.ms=60000".to_string()],
            config: cfg.clone(),
            username: Some("alice".to_string()),
            password: Some("super-secret".to_string()),
        },
        "orders",
        3,
        3,
    )
    .render();
    assert!(!topic_create.contains("super-secret"));
    assert_eq!(
        topic_create,
        "ksmith topic create orders --partitions 3 --replication-factor 3 --config-entry retention.ms=60000 --username alice --config ./ksmith.toml"
    );

    let topic_get = format_topic_get_echo(
        &GetTopicArgs {
            name: None,
            json: true,
            config: cfg.clone(),
            username: None,
            password: None,
        },
        "orders",
    )
    .render();
    assert_eq!(
        topic_get,
        "ksmith topic get orders --json --config ./ksmith.toml"
    );

    let topic_del = format_topic_delete_echo(
        &DeleteTopicArgs {
            name: None,
            config: cfg.clone(),
            username: None,
            password: None,
        },
        "orders",
    )
    .render();
    assert_eq!(
        topic_del,
        "ksmith topic delete orders --config ./ksmith.toml"
    );

    let topic_list = format_topic_list_echo(&ListTopicsArgs {
        json: true,
        config: cfg.clone(),
        username: Some("alice".to_string()),
        password: Some("secret".to_string()),
    })
    .render();
    assert!(!topic_list.contains("secret"));
    assert_eq!(
        topic_list,
        "ksmith topic list --json --username alice --config ./ksmith.toml"
    );

    let parts_get = format_partitions_get_echo(
        &GetPartitionsArgs {
            name: None,
            json: false,
            config: cfg.clone(),
            username: None,
            password: None,
        },
        "orders",
    )
    .render();
    assert_eq!(
        parts_get,
        "ksmith partitions get orders --config ./ksmith.toml"
    );

    let auth_add = format_auth_upsert_echo(
        &UpsertUserArgs {
            username: None,
            password: Some("secret-pw".to_string()),
            admin_user: None,
            admin_password: Some("admin-secret".to_string()),
            config: cfg.clone(),
        },
        "bob",
        "admin",
        false,
    )
    .render();
    assert!(!auth_add.contains("secret"));
    assert_eq!(
        auth_add,
        "ksmith auth add-user bob --admin-user admin --config ./ksmith.toml"
    );

    let auth_list = format_auth_list_echo(
        &ListUsersArgs {
            admin_user: None,
            admin_password: Some("admin-secret".to_string()),
            config: cfg.clone(),
        },
        "admin",
    )
    .render();
    assert!(!auth_list.contains("admin-secret"));
    assert_eq!(
        auth_list,
        "ksmith auth list-users --admin-user admin --config ./ksmith.toml"
    );

    let msgs = format_messages_echo(
        &MessagesArgs {
            topic: None,
            partition: Some(1),
            from_offset: None,
            limit: Some(10),
            timeout_secs: 5,
            json: false,
            username: None,
            password: None,
            config: cfg.clone(),
        },
        "orders",
    )
    .render();
    assert_eq!(
        msgs,
        "ksmith messages orders 1 --from-offset 0 --limit 10 --timeout-secs 5 --config ./ksmith.toml"
    );

    let bkp_create = format_create_echo(
        &CreateBackupArgs {
            name: None,
            scope: Some(BackupScopeArg::Topic),
            topic: Some("orders".to_string()),
            include_offsets: true,
            non_interactive: false,
            username: None,
            password: None,
            config: cfg.clone(),
        },
        &BackupScope::Topic("orders".to_string()),
        "20261213T100000Z-topic-orders",
    )
    .render();
    assert_eq!(
        bkp_create,
        "ksmith backup create --scope topic --topic orders --include-offsets --non-interactive --config ./ksmith.toml"
    );

    let bkp_list = format_list_echo(&ListBackupsArgs {
        json: false,
        config: cfg.clone(),
    })
    .render();
    assert_eq!(bkp_list, "ksmith backup list --config ./ksmith.toml");

    let bkp_get = format_get_echo(
        &GetBackupArgs {
            name: None,
            json: false,
            config: cfg.clone(),
        },
        "snap-1",
    )
    .render();
    assert_eq!(
        bkp_get,
        "ksmith backup get snap-1 --config ./ksmith.toml"
    );

    let bkp_restore = format_restore_echo(
        &RestoreBackupArgs {
            name: None,
            topic: Some("orders".to_string()),
            skip_existing: true,
            restore_offsets: false,
            json: false,
            username: None,
            password: Some("pw".to_string()),
            config: cfg,
        },
        "snap-1",
    )
    .render();
    assert!(!bkp_restore.contains("pw"));
    assert_eq!(
        bkp_restore,
        "ksmith backup restore snap-1 --topic orders --skip-existing --config ./ksmith.toml"
    );
}

#[test]
fn bare_subcommands_fail_cleanly_in_non_tty_without_hanging() {
    let binary = env!("CARGO_BIN_EXE_ksmith");
    let cases: [&[&str]; 13] = [
        &["node", "add"],
        &["node", "remove"],
        &["topic", "create"],
        &["topic", "get"],
        &["topic", "delete"],
        &["partitions", "get"],
        &["auth", "add-user"],
        &["auth", "rotate-user"],
        &["producer"],
        &["consumer"],
        &["messages"],
        &["backup", "get"],
        &["backup", "restore"],
    ];

    for args in cases {
        let output = Command::new(binary)
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("run ksmith bare subcommand");
        assert!(
            !output.status.success(),
            "expected non-zero exit for `{}` in non-TTY",
            args.join(" ")
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("non-interactive mode"),
            "expected actionable non-interactive error for `{}`, got: {stderr}",
            args.join(" ")
        );
    }
}
