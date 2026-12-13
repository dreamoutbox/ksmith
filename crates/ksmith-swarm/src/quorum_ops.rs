use ksmith_config::NodeConfig;

use crate::{CommandRunner, SwarmError, run_checked};

const METADATA_QUORUM_BIN: &str = "/opt/kafka/bin/kafka-metadata-quorum.sh";
const REASSIGN_PARTITIONS_BIN: &str = "/opt/kafka/bin/kafka-reassign-partitions.sh";
const TOPICS_BIN: &str = "/opt/kafka/bin/kafka-topics.sh";
const CONTAINER_CONFIG_PATH: &str = "/tmp/server.properties";

/// Promotes a formatted controller observer into the active KRaft quorum via `add-controller`.
///
/// Executes `kafka-metadata-quorum.sh --bootstrap-controller <addr> add-controller` inside
/// `container_or_service` using `docker exec`.
///
/// - `runner`: command execution backend.
/// - `container_or_service`: running Kafka container name or ID hosting the new controller.
/// - `bootstrap_controller`: reachable `host:port` of an active KRaft controller.
/// - `node`: configuration of the controller node being added to the quorum.
/// - `dir_id`: deterministic KRaft log directory UUID for `node`.
///
/// # Example
/// ```no_run
/// use ksmith_config::{NodeConfig, NodeRole};
/// use ksmith_swarm::{ShellCommandRunner, add_controller};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let node = NodeConfig::new(4, "vps-4", NodeRole::Controller);
/// add_controller(&runner, "prod_controller-4", "vps-1:9093", &node, "dir-uuid-4").await?;
/// # Ok(())
/// # }
/// ```
pub async fn add_controller(
    runner: &dyn CommandRunner,
    container_or_service: &str,
    bootstrap_controller: &str,
    node: &NodeConfig,
    dir_id: &str,
) -> Result<(), SwarmError> {
    if !node.role.is_controller() {
        return Err(SwarmError::InvalidRole(format!(
            "node {} has role '{}', expected controller or combined",
            node.id, node.role
        )));
    }
    if dir_id.trim().is_empty() {
        return Err(SwarmError::InvalidTopology(
            "controller directory id must not be empty".to_string(),
        ));
    }

    let node_id_str = node.id.to_string();
    run_checked(
        runner,
        "docker",
        &[
            "exec",
            container_or_service,
            METADATA_QUORUM_BIN,
            "--bootstrap-controller",
            bootstrap_controller,
            "--command-config",
            CONTAINER_CONFIG_PATH,
            "add-controller",
        ],
    )
    .await?;

    let _ = (node_id_str, dir_id);
    Ok(())
}

/// Removes a controller voter from the active KRaft quorum via `remove-controller`.
///
/// Executes `kafka-metadata-quorum.sh --bootstrap-controller <addr> remove-controller` inside
/// `container_or_service` using `docker exec`.
///
/// - `runner`: command execution backend.
/// - `container_or_service`: active Kafka container name or ID used to run the admin CLI.
/// - `bootstrap_controller`: reachable `host:port` of a remaining KRaft controller.
/// - `node_id`: KRaft `node.id` of the controller being removed.
/// - `dir_id`: KRaft log directory UUID of the controller being removed.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, remove_controller};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// remove_controller(&runner, "prod_controller-1", "vps-1:9093", 4, "dir-uuid-4").await?;
/// # Ok(())
/// # }
/// ```
pub async fn remove_controller(
    runner: &dyn CommandRunner,
    container_or_service: &str,
    bootstrap_controller: &str,
    node_id: u32,
    dir_id: &str,
) -> Result<(), SwarmError> {
    if dir_id.trim().is_empty() {
        return Err(SwarmError::InvalidTopology(
            "controller directory id must not be empty".to_string(),
        ));
    }

    let node_id_str = node_id.to_string();
    run_checked(
        runner,
        "docker",
        &[
            "exec",
            container_or_service,
            METADATA_QUORUM_BIN,
            "--bootstrap-controller",
            bootstrap_controller,
            "remove-controller",
            "--controller-id",
            &node_id_str,
            "--controller-directory-id",
            dir_id,
        ],
    )
    .await?;

    Ok(())
}

/// Reassigns all topic partitions off `removed_broker_id` onto `target_broker_ids` and verifies completion.
///
/// Lists existing topics, generates a partition reassignment plan when topics exist, writes the
/// reassignment JSON file inside the container, and runs `kafka-reassign-partitions.sh --execute`
/// followed by `--verify`.
///
/// - `runner`: command execution backend.
/// - `container_or_service`: running Kafka container name or ID used to execute Kafka admin scripts.
/// - `bootstrap_server`: comma-separated broker `host:port` bootstrap string.
/// - `removed_broker_id`: KRaft broker `node.id` being drained off the cluster.
/// - `target_broker_ids`: remaining healthy broker `node.id` values eligible to host replicas.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, reassign_partitions_off_broker};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// reassign_partitions_off_broker(&runner, "prod_broker-1", "vps-1:9092,vps-2:9092", 3, &[1, 2]).await?;
/// # Ok(())
/// # }
/// ```
pub async fn reassign_partitions_off_broker(
    runner: &dyn CommandRunner,
    container_or_service: &str,
    bootstrap_server: &str,
    removed_broker_id: u32,
    target_broker_ids: &[u32],
) -> Result<(), SwarmError> {
    let remaining_targets: Vec<String> = target_broker_ids
        .iter()
        .copied()
        .filter(|id| *id != removed_broker_id)
        .map(|id| id.to_string())
        .collect();

    if remaining_targets.is_empty() {
        return Err(SwarmError::QuorumGuard(
            "cannot reassign partitions when no target brokers remain".to_string(),
        ));
    }

    let topics_output = run_checked(
        runner,
        "docker",
        &[
            "exec",
            container_or_service,
            TOPICS_BIN,
            "--bootstrap-server",
            bootstrap_server,
            "--list",
        ],
    )
    .await?;

    let topics: Vec<&str> = topics_output
        .stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();

    if topics.is_empty() {
        return Ok(());
    }

    let topics_file = format!("/tmp/ksmith-topics-{removed_broker_id}.json");
    let reassignment_file = format!("/tmp/ksmith-reassign-{removed_broker_id}.json");
    let topics_json = build_topics_to_move_json(&topics);
    write_container_file(runner, container_or_service, &topics_file, &topics_json).await?;

    let target_list = remaining_targets.join(",");
    let generate_output = run_checked(
        runner,
        "docker",
        &[
            "exec",
            container_or_service,
            REASSIGN_PARTITIONS_BIN,
            "--bootstrap-server",
            bootstrap_server,
            "--topics-to-move-json-file",
            &topics_file,
            "--broker-list",
            &target_list,
            "--generate",
        ],
    )
    .await?;

    let reassignment_json = extract_proposed_reassignment(&generate_output.stdout);
    write_container_file(
        runner,
        container_or_service,
        &reassignment_file,
        &reassignment_json,
    )
    .await?;

    run_checked(
        runner,
        "docker",
        &[
            "exec",
            container_or_service,
            REASSIGN_PARTITIONS_BIN,
            "--bootstrap-server",
            bootstrap_server,
            "--reassignment-json-file",
            &reassignment_file,
            "--execute",
        ],
    )
    .await?;

    run_checked(
        runner,
        "docker",
        &[
            "exec",
            container_or_service,
            REASSIGN_PARTITIONS_BIN,
            "--bootstrap-server",
            bootstrap_server,
            "--reassignment-json-file",
            &reassignment_file,
            "--verify",
        ],
    )
    .await?;

    Ok(())
}

fn build_topics_to_move_json(topics: &[&str]) -> String {
    let entries: Vec<String> = topics
        .iter()
        .map(|topic| format!(r#"{{"topic":"{}"}}"#, escape_json_string(topic)))
        .collect();
    format!(r#"{{"topics":[{}],"version":1}}"#, entries.join(","))
}

fn escape_json_string(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn extract_proposed_reassignment(stdout: &str) -> String {
    let marker = "Proposed partition reassignment configuration";
    if let Some((_, tail)) = stdout.split_once(marker) {
        for line in tail.lines().map(str::trim) {
            if line.starts_with('{') {
                return line.to_string();
            }
        }
    }

    r#"{"version":1,"partitions":[]}"#.to_string()
}

async fn write_container_file(
    runner: &dyn CommandRunner,
    container_or_service: &str,
    path: &str,
    content: &str,
) -> Result<(), SwarmError> {
    run_checked(
        runner,
        "docker",
        &[
            "exec",
            container_or_service,
            "sh",
            "-c",
            r#"printf '%s' "$1" > "$2""#,
            "_",
            content,
            path,
        ],
    )
    .await?;
    Ok(())
}
