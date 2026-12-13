use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use std::path::Path;

use ksmith_config::{ClusterConfig, NodeConfig, NodeRole};
use ksmith_swarm::{
    BrokerHealthProgress, CommandFuture, CommandOutput, CommandRunner, ENTRYPOINT_SCRIPT_FILENAME,
    NODE_HOST_LABEL_KEY, STACK_COMPOSE_FILENAME, SwarmError, SwarmState, add_node,
    controller_directory_id, detect_swarm_state, generate_stack, generate_stack_for_dir,
    health_check_brokers_with_retries, health_check_brokers_with_retries_and_progress, init_swarm,
    label_swarm_node, list_swarm_nodes, remove_node, write_stack_files,
};
use serde_yaml::Value;
use tempfile::TempDir;

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedCommand {
    program: String,
    args: Vec<String>,
}

impl RecordedCommand {
    fn as_line(&self) -> String {
        if self.args.is_empty() {
            self.program.clone()
        } else {
            format!("{} {}", self.program, self.args.join(" "))
        }
    }
}

type ResponseRule = Box<dyn Fn(&str, &[&str]) -> Option<CommandOutput> + Send + Sync>;

struct MockCommandRunner {
    recorded: Mutex<Vec<RecordedCommand>>,
    queued: Mutex<VecDeque<CommandOutput>>,
    rules: Vec<ResponseRule>,
}

impl MockCommandRunner {
    fn new() -> Self {
        Self {
            recorded: Mutex::new(Vec::new()),
            queued: Mutex::new(VecDeque::new()),
            rules: Vec::new(),
        }
    }

    fn with_rule<F>(mut self, rule: F) -> Self
    where
        F: Fn(&str, &[&str]) -> Option<CommandOutput> + Send + Sync + 'static,
    {
        self.rules.push(Box::new(rule));
        self
    }

    fn with_queued_responses(self, responses: Vec<CommandOutput>) -> Self {
        self.queued
            .lock()
            .expect("lock queued")
            .extend(responses);
        self
    }

    fn commands(&self) -> Vec<RecordedCommand> {
        self.recorded.lock().expect("lock recorded").clone()
    }
}

impl CommandRunner for MockCommandRunner {
    fn run<'a>(&'a self, program: &'a str, args: &'a [&'a str]) -> CommandFuture<'a> {
        self.recorded
            .lock()
            .expect("lock recorded")
            .push(RecordedCommand {
                program: program.to_string(),
                args: args.iter().map(|s| (*s).to_string()).collect(),
            });

        let matched = self.rules.iter().find_map(|rule| rule(program, args));
        let output = matched.unwrap_or_else(|| {
            self.queued
                .lock()
                .expect("lock queued")
                .pop_front()
                .unwrap_or(CommandOutput {
                    status: 0,
                    stdout: String::new(),
                    stderr: String::new(),
                })
        });

        Box::pin(async move { Ok(output) })
    }
}

fn ok_out(stdout: &str) -> CommandOutput {
    CommandOutput {
        status: 0,
        stdout: stdout.to_string(),
        stderr: String::new(),
    }
}

#[test]
fn single_node_stack_uses_standalone_and_omits_quorum_voters() {
    let config = ClusterConfig::default_single_node("single-demo");
    let generated = generate_stack(&config).expect("generate single-node stack");

    assert!(
        !generated
            .compose_yaml
            .contains("KAFKA_CONTROLLER_QUORUM_VOTERS"),
        "compose YAML must omit KAFKA_CONTROLLER_QUORUM_VOTERS"
    );
    assert!(
        !generated
            .entrypoint_script
            .contains("controller.quorum.voters"),
        "entrypoint script must omit controller.quorum.voters"
    );
    assert!(
        generated
            .compose_yaml
            .contains("KAFKA_PROCESS_ROLES: broker,controller"),
        "single-node must run broker,controller"
    );
    assert!(
        generated
            .compose_yaml
            .contains("KSMITH_FORMAT_MODE: standalone"),
        "single-node must select standalone format mode"
    );
    assert!(
        generated
            .compose_yaml
            .contains("KAFKA_CONTROLLER_QUORUM_BOOTSTRAP_SERVERS: localhost:9093"),
        "single-node must set bootstrap servers"
    );
    assert!(
        generated.entrypoint_script.contains(
            "kafka-storage.sh format --standalone -t \"$KAFKA_CLUSTER_ID\" -c \"$CONF_FILE\" --ignore-formatted"
        ),
        "entrypoint script must format with --standalone"
    );

    let parsed: Value = serde_yaml::from_str(&generated.compose_yaml).expect("valid compose YAML");
    let services = parsed["services"].as_mapping().expect("services map");
    assert_eq!(services.len(), 1);
    let entrypoint = services
        .values()
        .next()
        .expect("one service")["entrypoint"]
        .as_sequence()
        .expect("entrypoint sequence");
    assert_eq!(
        entrypoint,
        &vec![Value::String(
            "/usr/local/bin/kafka-entrypoint.sh".to_string()
        )]
    );
}

#[test]
fn multi_node_stack_separates_controllers_and_brokers_with_initial_controllers() {
    let hosts = vec![
        "vps-1".to_string(),
        "vps-2".to_string(),
        "vps-3".to_string(),
    ];
    let config = ClusterConfig::default_multi_node("prod", &hosts).expect("3-node config");
    let generated = generate_stack(&config).expect("generate 3-node stack");

    assert!(
        !generated
            .compose_yaml
            .contains("KAFKA_CONTROLLER_QUORUM_VOTERS"),
        "multi-node compose YAML must omit KAFKA_CONTROLLER_QUORUM_VOTERS"
    );
    assert_eq!(generated.controller_dir_ids.len(), 3);
    assert!(
        generated
            .compose_yaml
            .contains("KAFKA_CONTROLLER_QUORUM_BOOTSTRAP_SERVERS: vps-1:9093,vps-2:9093,vps-3:9093"),
        "must set comma-separated controller bootstrap servers"
    );
    assert!(
        generated
            .compose_yaml
            .contains("KSMITH_FORMAT_MODE: initial-controllers")
    );
    assert!(
        generated
            .entrypoint_script
            .contains("--initial-controllers \"$KSMITH_INITIAL_CONTROLLERS\"")
    );

    let parsed: Value = serde_yaml::from_str(&generated.compose_yaml).expect("valid YAML");
    let services = parsed["services"].as_mapping().expect("services map");
    assert_eq!(services.len(), 6, "3 combined nodes -> 3 controllers + 3 brokers");

    for id in 1..=3u32 {
        let ctrl_key = Value::String(format!("controller-{id}"));
        let broker_key = Value::String(format!("broker-{id}"));
        assert!(services.contains_key(&ctrl_key), "missing controller-{id}");
        assert!(services.contains_key(&broker_key), "missing broker-{id}");

        let ctrl_env = &services[&ctrl_key]["environment"];
        assert_eq!(
            ctrl_env["KAFKA_PROCESS_ROLES"],
            Value::String("controller".to_string())
        );
        let broker_env = &services[&broker_key]["environment"];
        assert_eq!(
            broker_env["KAFKA_PROCESS_ROLES"],
            Value::String("broker".to_string())
        );

        let expected_dir = controller_directory_id(&config.cluster_id, id);
        let initial_str = ctrl_env["KSMITH_INITIAL_CONTROLLERS"]
            .as_str()
            .expect("KSMITH_INITIAL_CONTROLLERS string");
        assert!(initial_str.contains(&format!("{id}@vps-{id}:9093:{expected_dir}")));
    }

    let tmp = TempDir::new().expect("temp dir");
    write_stack_files(tmp.path(), &generated).expect("write stack files");
    assert!(tmp.path().join(STACK_COMPOSE_FILENAME).exists());
    let script_path = tmp.path().join(ENTRYPOINT_SCRIPT_FILENAME);
    assert!(script_path.exists());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&script_path)
            .expect("metadata")
            .permissions()
            .mode();
        assert_ne!(mode & 0o111, 0, "kafka-entrypoint.sh must be executable");
    }
}

#[tokio::test]
async fn init_swarm_is_idempotent_when_already_active() {
    let active_runner = MockCommandRunner::new().with_rule(|program, args| {
        if program == "docker" && args == ["info", "--format", "{{.Swarm.LocalNodeState}}"] {
            return Some(ok_out("active\n"));
        }
        None
    });

    assert_eq!(
        detect_swarm_state(&active_runner).await.expect("detect"),
        SwarmState::Active
    );
    init_swarm(&active_runner, Some("10.0.0.1"))
        .await
        .expect("init_swarm should succeed when active");

    let lines: Vec<String> = active_runner
        .commands()
        .into_iter()
        .map(|cmd| cmd.as_line())
        .collect();
    assert!(
        !lines.iter().any(|line| line.contains("swarm init")),
        "docker swarm init must NOT run when already active, ran: {lines:?}"
    );

    let inactive_runner = MockCommandRunner::new().with_rule(|program, args| {
        if program == "docker" && args == ["info", "--format", "{{.Swarm.LocalNodeState}}"] {
            return Some(ok_out("inactive\n"));
        }
        None
    });

    init_swarm(&inactive_runner, Some("10.0.0.1"))
        .await
        .expect("init_swarm should run when inactive");
    let inactive_lines: Vec<String> = inactive_runner
        .commands()
        .into_iter()
        .map(|cmd| cmd.as_line())
        .collect();
    assert!(
        inactive_lines
            .iter()
            .any(|line| line == "docker swarm init --advertise-addr 10.0.0.1"),
        "expected docker swarm init, got: {inactive_lines:?}"
    );
}

#[tokio::test]
async fn add_node_with_controller_invokes_add_controller() {
    let hosts = vec![
        "vps-1".to_string(),
        "vps-2".to_string(),
        "vps-3".to_string(),
    ];
    let mut config = ClusterConfig::default_multi_node("prod", &hosts).expect("3-node config");
    let stack_dir = TempDir::new().expect("temp dir");

    let runner = MockCommandRunner::new().with_rule(|program, args| {
        if program == "docker" && args == ["swarm", "join-token", "-q", "manager"] {
            return Some(ok_out("SWMTKN-1-mgr\n"));
        }
        None
    });

    add_node(
        &mut config,
        &runner,
        stack_dir.path(),
        "vps-4",
        NodeRole::Controller,
        false,
    )
    .await
    .expect("add_node controller should succeed");

    assert_eq!(config.nodes.len(), 4);
    assert_eq!(config.nodes[3].host, "vps-4");
    assert_eq!(config.nodes[3].role, NodeRole::Controller);

    let lines: Vec<String> = runner
        .commands()
        .into_iter()
        .map(|cmd| cmd.as_line())
        .collect();

    assert!(lines.iter().any(|l| l.contains("swarm join-token -q manager")));
    assert!(lines.iter().any(|l| l.contains("swarm join --token SWMTKN-1-mgr 10") || l.contains("swarm join --token SWMTKN-1-mgr vps-1:2377")));
    assert!(lines.iter().any(|l| l.contains("stack deploy -c")));
    assert!(
        lines.iter().any(|l| {
            l.contains("kafka-metadata-quorum.sh")
                && l.contains("--bootstrap-controller vps-1:9093")
                && l.contains("add-controller")
        }),
        "expected add-controller invocation, got: {lines:?}"
    );
}

#[tokio::test]
async fn remove_node_broker_reassigns_partitions_before_drain_and_rm() {
    let mut config = ClusterConfig::default_multi_node(
        "prod",
        &["vps-1".into(), "vps-2".into(), "vps-3".into()],
    )
    .expect("3-node config");
    config
        .nodes
        .push(NodeConfig::new(4, "vps-4", NodeRole::Broker));
    let stack_dir = TempDir::new().expect("temp dir");

    let runner = MockCommandRunner::new().with_rule(|program, args| {
        if program == "docker" && args.contains(&"--list") {
            return Some(ok_out("orders\n"));
        }
        if program == "docker" && args.contains(&"--generate") {
            return Some(ok_out(
                "Current partition replica assignment\n{\"version\":1,\"partitions\":[]}\nProposed partition reassignment configuration\n{\"version\":1,\"partitions\":[{\"topic\":\"orders\",\"partition\":0,\"replicas\":[1001,1002],\"log_dirs\":[\"any\",\"any\"]}]}\n",
            ));
        }
        None
    });

    remove_node(&mut config, &runner, stack_dir.path(), "vps-4", false, false)
        .await
        .expect("remove broker should succeed");

    assert_eq!(config.nodes.len(), 3);
    assert!(!config.nodes.iter().any(|n| n.host == "vps-4"));

    let lines: Vec<String> = runner
        .commands()
        .into_iter()
        .map(|cmd| cmd.as_line())
        .collect();

    let execute_pos = lines
        .iter()
        .position(|l| l.contains("kafka-reassign-partitions.sh") && l.contains("--execute"))
        .expect("missing --execute");
    let verify_pos = lines
        .iter()
        .position(|l| l.contains("kafka-reassign-partitions.sh") && l.contains("--verify"))
        .expect("missing --verify");
    let drain_pos = lines
        .iter()
        .position(|l| l.contains("docker node update --availability drain vps-4"))
        .expect("missing drain");
    let rm_pos = lines
        .iter()
        .position(|l| l.contains("docker node rm --force vps-4"))
        .expect("missing node rm");

    assert!(execute_pos < verify_pos, "execute must precede verify");
    assert!(verify_pos < drain_pos, "reassign must precede drain");
    assert!(drain_pos < rm_pos, "drain must precede rm");
}

#[tokio::test]
async fn remove_node_controller_guards_quorum_unless_forced() {
    let mut config = ClusterConfig::default_multi_node(
        "prod",
        &["vps-1".into(), "vps-2".into(), "vps-3".into()],
    )
    .expect("3-node config");
    let stack_dir = TempDir::new().expect("temp dir");
    let runner = MockCommandRunner::new();

    let err = remove_node(&mut config, &runner, stack_dir.path(), "vps-3", false, false)
        .await
        .expect_err("must refuse dropping below 3 controllers without --force");
    assert!(matches!(err, SwarmError::QuorumGuard(_)));
    assert_eq!(config.nodes.len(), 3);
    assert!(runner.commands().is_empty());

    // With --force, removes controller from quorum before draining/removing node.
    let expected_dir_id = controller_directory_id(&config.cluster_id, 3);
    remove_node(&mut config, &runner, stack_dir.path(), "vps-3", true, false)
        .await
        .expect("remove controller with --force should succeed");

    assert_eq!(config.nodes.len(), 2);
    let lines: Vec<String> = runner
        .commands()
        .into_iter()
        .map(|cmd| cmd.as_line())
        .collect();

    let remove_ctrl_pos = lines
        .iter()
        .position(|l| {
            l.contains("kafka-metadata-quorum.sh")
                && l.contains("remove-controller")
                && l.contains("--controller-id 3")
                && l.contains(&format!("--controller-directory-id {expected_dir_id}"))
        })
        .expect("missing remove-controller invocation");
    let drain_pos = lines
        .iter()
        .position(|l| l.contains("docker node update --availability drain vps-3"))
        .expect("missing drain");

    assert!(
        remove_ctrl_pos < drain_pos,
        "remove-controller must precede drain/rm"
    );
}

#[tokio::test]
async fn remove_node_controller_allows_scaling_five_to_three_step_or_five_with_odd_remaining() {
    let mut config = ClusterConfig::default_multi_node(
        "prod",
        &["vps-1".into(), "vps-2".into(), "vps-3".into()],
    )
    .expect("3-node config");
    // Simulate a 4-controller intermediate state scaling down to 3 (odd >= 3).
    config
        .nodes
        .push(NodeConfig::new(4, "vps-4", NodeRole::Controller));
    let stack_dir = TempDir::new().expect("temp dir");
    let runner = MockCommandRunner::new();

    remove_node(&mut config, &runner, stack_dir.path(), "vps-4", false, false)
        .await
        .expect("removing 4th controller down to 3 odd controllers should succeed without --force");

    assert_eq!(config.nodes.len(), 3);
    let lines: Vec<String> = runner
        .commands()
        .into_iter()
        .map(|cmd| cmd.as_line())
        .collect();
    assert!(lines.iter().any(|l| l.contains("remove-controller --controller-id 4")));
}

#[tokio::test]
async fn health_check_brokers_checks_ready_replicas() {
    let ok_runner = MockCommandRunner::new().with_rule(|program, args| {
        if program == "docker" && args.contains(&"services") {
            return Some(ok_out(
                "prod_controller-1 1/1\nprod_broker-1 1/1\nprod_broker-2 1/1\n",
            ));
        }
        None
    });

    health_check_brokers_with_retries(&ok_runner, "prod", 2, 1, Duration::ZERO)
        .await
        .expect("two brokers ready should pass");

    let pending_runner = MockCommandRunner::new().with_rule(|program, args| {
        if program == "docker" && args.contains(&"services") {
            return Some(ok_out("prod_broker-1 1/1\nprod_broker-2 0/1\n"));
        }
        None
    });

    let err = health_check_brokers_with_retries(&pending_runner, "prod", 2, 1, Duration::ZERO)
        .await
        .expect_err("unready broker should timeout");
    assert!(matches!(
        err,
        SwarmError::HealthCheckTimeout {
            expected: 2,
            ready: 1,
            ..
        }
    ));
}

#[test]
fn sasl_ssl_stack_configures_pem_certs_scram_and_mounts() {
    let mut config = ClusterConfig::default_single_node("secure-cluster");
    config.auth.enabled = true;
    config.auth.admin_user = "kadmin".to_string();
    config.auth.cert_dir = "./certs".into();

    let generated = generate_stack(&config).expect("generate sasl_ssl stack");
    let yaml: Value = serde_yaml::from_str(&generated.compose_yaml).expect("valid yaml");
    let svc = &yaml["services"]["kafka-1"];
    let env = &svc["environment"];

    assert_eq!(
        env["KAFKA_LISTENERS"].as_str(),
        Some("SASL_SSL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093")
    );
    assert_eq!(
        env["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"].as_str(),
        Some("CONTROLLER:PLAINTEXT,SASL_SSL:SASL_SSL")
    );
    assert_eq!(
        env["KAFKA_INTER_BROKER_LISTENER_NAME"].as_str(),
        Some("SASL_SSL")
    );
    assert_eq!(
        env["KAFKA_SASL_ENABLED_MECHANISMS"].as_str(),
        Some("SCRAM-SHA-512")
    );
    assert_eq!(
        env["KAFKA_SSL_KEYSTORE_LOCATION"].as_str(),
        Some("/etc/kafka/certs/broker.pem")
    );
    assert_eq!(env["KSMITH_ADMIN_USER"].as_str(), Some("kadmin"));
    assert_eq!(
        env["KSMITH_ADMIN_PASSWORD"].as_str(),
        Some("${KSMITH_SASL_PASSWORD:-}")
    );

    let configs = svc["configs"].as_sequence().expect("service configs");
    assert!(
        configs.iter().any(|entry| {
            entry["source"].as_str() == Some("kafka_entrypoint")
                && entry["target"].as_str() == Some("/usr/local/bin/kafka-entrypoint.sh")
        }),
        "service must mount kafka_entrypoint via Swarm config"
    );
    assert!(
        configs.iter().any(|entry| {
            entry["source"].as_str() == Some("kafka_ca_cert")
                && entry["target"].as_str() == Some("/etc/kafka/certs/ca.crt")
        }),
        "service must mount kafka_ca_cert via Swarm config"
    );

    let secrets = svc["secrets"].as_sequence().expect("service secrets");
    assert!(
        secrets.iter().any(|entry| {
            entry["source"].as_str() == Some("kafka_broker_pem")
                && entry["target"].as_str() == Some("/etc/kafka/certs/broker.pem")
        }),
        "service must mount kafka_broker_pem via Swarm secret"
    );

    assert_eq!(
        yaml["configs"]["kafka_ca_cert"]["file"].as_str(),
        Some("./certs/ca.crt")
    );
    assert_eq!(
        yaml["secrets"]["kafka_broker_pem"]["file"].as_str(),
        Some("./certs/broker.pem")
    );

    let volumes = svc["volumes"].as_sequence().expect("volumes");
    assert_eq!(volumes.len(), 1, "only named data volume should be mounted");
    assert!(generated.entrypoint_script.contains("--add-scram"));
    assert!(
        generated
            .entrypoint_script
            .contains("listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config")
    );
}

#[test]
fn generate_stack_for_dir_computes_relative_cert_paths_and_host_placement() {
    let hosts = vec![
        "10.0.0.1".to_string(),
        "10.0.0.2".to_string(),
        "10.0.0.3".to_string(),
    ];
    let mut config = ClusterConfig::default_multi_node("dev-cluster", &hosts).expect("3-node");
    config.auth.enabled = true;
    config.auth.cert_dir = Path::new("./dev/workspace/ksmith-certs").to_path_buf();

    let generated =
        generate_stack_for_dir(&config, Path::new("./dev/workspace/ksmith-stack")).expect("stack");
    let yaml: Value = serde_yaml::from_str(&generated.compose_yaml).expect("valid yaml");

    assert_eq!(
        yaml["configs"]["kafka_ca_cert"]["file"].as_str(),
        Some("../ksmith-certs/ca.crt")
    );
    assert_eq!(
        yaml["secrets"]["kafka_broker_pem"]["file"].as_str(),
        Some("../ksmith-certs/broker.pem")
    );

    let broker_1 = &yaml["services"]["broker-1"];
    assert_eq!(
        broker_1["ports"][0]["mode"].as_str(),
        Some("host"),
        "multi-node broker must publish port in host mode to avoid ingress collisions"
    );
    assert_eq!(
        broker_1["deploy"]["placement"]["constraints"][0].as_str(),
        Some("node.labels.ksmith.host == 10.0.0.1")
    );
}

#[tokio::test]
async fn list_swarm_nodes_and_label_swarm_node_parse_and_update() {
    let runner = MockCommandRunner::new().with_rule(|program, args| {
        if program == "docker" && args == ["node", "ls", "-q"] {
            return Some(ok_out("id-1\nid-2\nid-3\n"));
        }
        if program == "docker" && args.first() == Some(&"node") && args.get(1) == Some(&"inspect") {
            return Some(ok_out(
                "id-1 swarm-manager 10.0.0.1\nid-2 swarm-worker-1 10.0.0.2\nid-3 swarm-worker-2 10.0.0.3\n",
            ));
        }
        None
    });

    let nodes = list_swarm_nodes(&runner).await.expect("list swarm nodes");
    assert_eq!(nodes.len(), 3);
    assert!(nodes[0].matches_host("swarm-manager"));
    assert!(nodes[0].matches_host("10.0.0.1"));
    assert!(nodes[1].matches_host("10.0.0.2"));
    assert!(!nodes[1].matches_host("10.0.0.3"));

    label_swarm_node(&runner, "id-2", NODE_HOST_LABEL_KEY, "10.0.0.2")
        .await
        .expect("label node");

    let lines: Vec<String> = runner
        .commands()
        .into_iter()
        .map(|cmd| cmd.as_line())
        .collect();
    assert!(
        lines
            .iter()
            .any(|l| l == "docker node update --label-add ksmith.host=10.0.0.2 id-2"),
        "expected node label update, got: {lines:?}"
    );
}

#[tokio::test]
async fn health_check_brokers_reports_controller_and_broker_progress_across_attempts() {
    let runner = MockCommandRunner::new().with_queued_responses(vec![
        ok_out(
            "prod_controller-1 0/1\nprod_controller-2 1/1\nprod_broker-1 0/1\nprod_broker-2 0/1\n",
        ),
        ok_out(
            "prod_controller-1 1/1\nprod_controller-2 1/1\nprod_broker-1 1/1\nprod_broker-2 1/1\n",
        ),
    ]);

    let mut snapshots = Vec::new();
    health_check_brokers_with_retries_and_progress(
        &runner,
        "prod",
        2,
        5,
        Duration::ZERO,
        |progress| snapshots.push(*progress),
    )
    .await
    .expect("brokers should become ready on second attempt");

    assert_eq!(
        snapshots,
        vec![
            BrokerHealthProgress {
                attempt: 1,
                max_attempts: 5,
                ready_brokers: 0,
                expected_brokers: 2,
                ready_controllers: 1,
                total_controllers: 2,
            },
            BrokerHealthProgress {
                attempt: 2,
                max_attempts: 5,
                ready_brokers: 2,
                expected_brokers: 2,
                ready_controllers: 2,
                total_controllers: 2,
            },
        ]
    );
}

#[test]
fn multi_node_external_listener_exposes_external_ports_and_sasl_jaas() {
    let mut config = ClusterConfig::default_multi_node(
        "dind",
        &["10.0.0.1".into(), "10.0.0.2".into(), "10.0.0.3".into()],
    )
    .expect("valid 3-node config");
    config.auth.enabled = true;
    for (idx, node) in config.nodes.iter_mut().enumerate() {
        node.external_host = Some("localhost".to_string());
        node.external_port = Some(19092 + idx as u16);
    }

    let stack = generate_stack(&config).expect("generate stack with external listeners");
    let yaml: serde_yaml::Value =
        serde_yaml::from_str(&stack.compose_yaml).expect("valid compose yaml");

    let broker_1 = &yaml["services"]["broker-1"];
    let env_1 = &broker_1["environment"];
    assert_eq!(
        env_1["KAFKA_LISTENERS"].as_str(),
        Some("SASL_SSL://0.0.0.0:9092,EXTERNAL://0.0.0.0:19092")
    );
    assert_eq!(
        env_1["KAFKA_ADVERTISED_LISTENERS"].as_str(),
        Some("SASL_SSL://10.0.0.1:9092,EXTERNAL://localhost:19092")
    );
    assert_eq!(
        env_1["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"].as_str(),
        Some("CONTROLLER:PLAINTEXT,SASL_SSL:SASL_SSL,EXTERNAL:SASL_SSL")
    );
    assert_eq!(
        env_1["KSMITH_EXTERNAL_LISTENER_ENABLED"].as_str(),
        Some("true")
    );

    let ports_1 = broker_1["ports"]
        .as_sequence()
        .expect("broker-1 ports sequence");
    assert!(ports_1.iter().any(|p| p["published"].as_u64() == Some(19092)));
    assert!(
        stack
            .entrypoint_script
            .contains("listener.name.external.scram-sha-512.sasl.jaas.config=${JAAS_LINE}")
    );
}

#[test]
fn stack_sets_configured_kafka_heap_opts_and_omits_when_empty() {
    let mut single = ClusterConfig::default_single_node("heap-test");
    let single_stack = generate_stack(&single).expect("single-node stack generation");
    let single_yaml: serde_yaml::Value = serde_yaml::from_str(&single_stack.compose_yaml).unwrap();
    assert_eq!(
        single_yaml["services"]["kafka-1"]["environment"]["KAFKA_HEAP_OPTS"].as_str(),
        Some(ksmith_config::DEFAULT_KAFKA_HEAP_OPTS)
    );

    let hosts = vec![
        "10.0.0.1".to_string(),
        "10.0.0.2".to_string(),
        "10.0.0.3".to_string(),
    ];
    let mut multi = ClusterConfig::default_multi_node("heap-multi", &hosts).unwrap();
    multi.kafka_heap_opts = "-Xmx512m -Xms512m".to_string();
    let custom_stack = generate_stack(&multi).expect("custom heap stack");
    let custom_yaml: serde_yaml::Value = serde_yaml::from_str(&custom_stack.compose_yaml).unwrap();
    assert_eq!(
        custom_yaml["services"]["controller-1"]["environment"]["KAFKA_HEAP_OPTS"].as_str(),
        Some("-Xmx512m -Xms512m")
    );
    assert_eq!(
        custom_yaml["services"]["broker-1"]["environment"]["KAFKA_HEAP_OPTS"].as_str(),
        Some("-Xmx512m -Xms512m")
    );

    single.kafka_heap_opts = "   ".to_string();
    let empty_stack = generate_stack(&single).expect("empty heap stack");
    let empty_yaml: serde_yaml::Value = serde_yaml::from_str(&empty_stack.compose_yaml).unwrap();
    assert!(
        empty_yaml["services"]["kafka-1"]["environment"]
            .get("KAFKA_HEAP_OPTS")
            .is_none()
    );
}
