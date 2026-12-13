use std::path::Path;

use ksmith_config::{ClusterConfig, NodeConfig, NodeRole, validate_cluster_config};

use crate::{
    CommandRunner, STACK_COMPOSE_FILENAME, SwarmError, add_controller, broker_process_node_id,
    controller_directory_id, deploy_stack, drain_and_remove_node, fetch_join_token,
    generate_stack_for_dir, join_swarm, reassign_partitions_off_broker, remove_controller,
    write_stack_files,
};

const SWARM_MANAGER_PORT: u16 = 2377;
const MIN_QUORUM_CONTROLLERS: usize = 3;

/// Adds a broker or controller node to the cluster configuration, Swarm, and Kafka stack.
///
/// Validates that `role` is `Broker` or `Controller` and that `host` is unique, appends the
/// new [`NodeConfig`], validates the updated config, and (unless `dry_run` is `true`) joins the
/// node to Docker Swarm, regenerates and deploys the stack, and promotes the new controller via
/// [`add_controller`] when `role` is `NodeRole::Controller`.
///
/// - `config`: mutable cluster configuration updated in-place on success.
/// - `runner`: command execution backend.
/// - `stack_dir`: directory where `kafka-stack.yml` and `kafka-entrypoint.sh` are stored.
/// - `host`: hostname or IP address of the node to add.
/// - `role`: role assigned to the new node (`Broker` or `Controller`).
/// - `dry_run`: when `true`, skips Swarm, stack-file, and KRaft CLI side effects.
///
/// # Example
/// ```
/// use std::path::Path;
/// use ksmith_config::{ClusterConfig, NodeRole};
/// use ksmith_swarm::{ShellCommandRunner, add_node};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let hosts = vec!["vps-1".into(), "vps-2".into(), "vps-3".into()];
/// let mut config = ClusterConfig::default_multi_node("prod", &hosts).unwrap();
/// let runner = ShellCommandRunner;
/// add_node(&mut config, &runner, Path::new("./ksmith-stack"), "vps-4", NodeRole::Broker, true).await?;
/// assert_eq!(config.nodes.len(), 4);
/// # Ok(())
/// # }
/// ```
pub async fn add_node(
    config: &mut ClusterConfig,
    runner: &dyn CommandRunner,
    stack_dir: &Path,
    host: &str,
    role: NodeRole,
    dry_run: bool,
) -> Result<(), SwarmError> {
    if !matches!(role, NodeRole::Broker | NodeRole::Controller) {
        return Err(SwarmError::InvalidRole(format!(
            "cannot add node with role '{role}'; expected 'broker' or 'controller'"
        )));
    }

    let trimmed_host = host.trim();
    if trimmed_host.is_empty() {
        return Err(SwarmError::InvalidTopology(
            "node host must not be empty".to_string(),
        ));
    }

    if config.nodes.iter().any(|node| node.host == trimmed_host) {
        return Err(SwarmError::NodeAlreadyExists(trimmed_host.to_string()));
    }

    let next_id = config.nodes.iter().map(|node| node.id).max().unwrap_or(0) + 1;
    let new_node = NodeConfig::new(next_id, trimmed_host, role);

    let mut candidate = config.clone();
    candidate.nodes.push(new_node.clone());

    // Adding a broker preserves controller quorum invariants, so full validation applies.
    // Adding a single controller may temporarily yield an even count while scaling 3 -> 5.
    if role == NodeRole::Broker {
        validate_cluster_config(&candidate)?;
    }

    let generated = generate_stack_for_dir(&candidate, stack_dir)?;

    if !dry_run {
        let manager_node = config
            .controller_nodes()
            .into_iter()
            .next()
            .ok_or_else(|| {
                SwarmError::InvalidTopology("no existing controller node found".to_string())
            })?;
        let manager_addr = format!("{}:{SWARM_MANAGER_PORT}", manager_node.host);
        let bootstrap_controller =
            format!("{}:{}", manager_node.host, manager_node.controller_port);

        let token = fetch_join_token(runner, role).await?;
        join_swarm(runner, trimmed_host, &manager_addr, &token).await?;
        write_stack_files(stack_dir, &generated)?;
        deploy_stack(
            runner,
            &candidate.cluster_name,
            &stack_dir.join(STACK_COMPOSE_FILENAME),
        )
        .await?;

        if role == NodeRole::Controller {
            let service_name = format!("{}_controller-{}", candidate.cluster_name, new_node.id);
            let dir_id = generated
                .controller_dir_ids
                .get(&new_node.id)
                .cloned()
                .unwrap_or_else(|| controller_directory_id(&candidate.cluster_id, new_node.id));
            add_controller(
                runner,
                &service_name,
                &bootstrap_controller,
                &new_node,
                &dir_id,
            )
            .await?;
        }
    }

    *config = candidate;
    Ok(())
}

/// Removes a node from the KRaft cluster and Docker Swarm.
///
/// Refuses removing the last remaining node or last broker, and refuses dropping the controller
/// quorum below 3 or to an even controller count unless `force` is `true`. When removing a
/// broker, reassigns partitions off it before draining/removing from Swarm. When removing a
/// controller, invokes `remove-controller` before draining/removing from Swarm.
///
/// - `config`: mutable cluster configuration updated in-place on success.
/// - `runner`: command execution backend.
/// - `stack_dir`: directory containing `kafka-stack.yml` and `kafka-entrypoint.sh`.
/// - `host`: hostname or IP address of the node to remove.
/// - `force`: bypasses controller quorum size/parity checks when `true`.
/// - `dry_run`: when `true`, skips Swarm, stack-file, and KRaft CLI side effects.
///
/// # Example
/// ```
/// use std::path::Path;
/// use ksmith_config::{ClusterConfig, NodeConfig, NodeRole};
/// use ksmith_swarm::{ShellCommandRunner, remove_node};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let hosts = vec!["vps-1".into(), "vps-2".into(), "vps-3".into()];
/// let mut config = ClusterConfig::default_multi_node("prod", &hosts).unwrap();
/// config.nodes.push(NodeConfig::new(4, "vps-4", NodeRole::Broker));
/// let runner = ShellCommandRunner;
/// remove_node(&mut config, &runner, Path::new("./ksmith-stack"), "vps-4", false, true).await?;
/// assert_eq!(config.nodes.len(), 3);
/// # Ok(())
/// # }
/// ```
pub async fn remove_node(
    config: &mut ClusterConfig,
    runner: &dyn CommandRunner,
    stack_dir: &Path,
    host: &str,
    force: bool,
    dry_run: bool,
) -> Result<(), SwarmError> {
    let trimmed_host = host.trim();
    let target_index = config
        .nodes
        .iter()
        .position(|node| node.host == trimmed_host)
        .ok_or_else(|| SwarmError::NodeNotFound(trimmed_host.to_string()))?;

    if config.nodes.len() <= 1 {
        return Err(SwarmError::QuorumGuard(
            "cannot remove the last remaining node from the cluster".to_string(),
        ));
    }

    let target = config.nodes[target_index].clone();
    let mut candidate = config.clone();
    candidate.nodes.remove(target_index);

    let remaining_brokers = candidate.broker_nodes().len();
    if remaining_brokers == 0 {
        return Err(SwarmError::QuorumGuard(
            "cannot remove the last broker from the cluster".to_string(),
        ));
    }

    let remaining_controllers = candidate.controller_nodes().len();
    if target.role.is_controller()
        && !force
        && (remaining_controllers < MIN_QUORUM_CONTROLLERS || remaining_controllers % 2 == 0)
    {
        return Err(SwarmError::QuorumGuard(format!(
            "removing controller '{}' would leave {remaining_controllers} controller(s); pass --force to override",
            target.host
        )));
    }

    let generated = generate_stack_for_dir(&candidate, stack_dir)?;

    if !dry_run {
        if target.role.is_broker() {
            reassign_before_broker_removal(config, &candidate, &target, runner).await?;
        }

        if target.role.is_controller() {
            remove_controller_before_drain(config, &candidate, &target, runner).await?;
        }

        drain_and_remove_node(runner, &target.host).await?;
        write_stack_files(stack_dir, &generated)?;
        deploy_stack(
            runner,
            &candidate.cluster_name,
            &stack_dir.join(STACK_COMPOSE_FILENAME),
        )
        .await?;
    }

    *config = candidate;
    Ok(())
}

async fn reassign_before_broker_removal(
    original: &ClusterConfig,
    remaining: &ClusterConfig,
    target: &NodeConfig,
    runner: &dyn CommandRunner,
) -> Result<(), SwarmError> {
    let removed_broker_id = broker_process_node_id(original, target);
    let target_broker_ids: Vec<u32> = remaining
        .broker_nodes()
        .into_iter()
        .map(|node| broker_process_node_id(original, node))
        .collect();

    let exec_broker = remaining
        .broker_nodes()
        .into_iter()
        .next()
        .ok_or_else(|| SwarmError::QuorumGuard("no remaining broker available".to_string()))?;

    let container_name = format!("{}_broker-{}", remaining.cluster_name, exec_broker.id);
    let bootstrap_server = remaining.bootstrap_servers();

    reassign_partitions_off_broker(
        runner,
        &container_name,
        &bootstrap_server,
        removed_broker_id,
        &target_broker_ids,
    )
    .await
}

async fn remove_controller_before_drain(
    original: &ClusterConfig,
    remaining: &ClusterConfig,
    target: &NodeConfig,
    runner: &dyn CommandRunner,
) -> Result<(), SwarmError> {
    let exec_controller = remaining
        .controller_nodes()
        .into_iter()
        .next()
        .ok_or_else(|| {
            SwarmError::QuorumGuard("no remaining controller available".to_string())
        })?;

    let container_name = format!(
        "{}_controller-{}",
        remaining.cluster_name, exec_controller.id
    );
    let bootstrap_controller = format!(
        "{}:{}",
        exec_controller.host, exec_controller.controller_port
    );
    let dir_id = controller_directory_id(&original.cluster_id, target.id);

    remove_controller(
        runner,
        &container_name,
        &bootstrap_controller,
        target.id,
        &dir_id,
    )
    .await
}
