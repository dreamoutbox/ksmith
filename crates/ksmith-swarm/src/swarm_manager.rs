use std::path::Path;
use std::time::Duration;

use ksmith_config::NodeRole;
use tokio::time::sleep;
use tracing::info;

use crate::{
    BrokerHealthProgress, CommandRunner, SwarmError, SwarmNodeInfo, SwarmState,
    detect_swarm_state, run_checked, run_checked_with_env,
};

const DEFAULT_HEALTH_MAX_ATTEMPTS: usize = 60;
const DEFAULT_HEALTH_POLL_INTERVAL: Duration = Duration::from_secs(3);

/// Swarm node label key used to pin multi-node Kafka services to their configured host.
pub const NODE_HOST_LABEL_KEY: &str = "ksmith.host";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SwarmJoinRole {
    Manager,
    Worker,
}

impl SwarmJoinRole {
    fn from_node_role(role: NodeRole) -> Self {
        match role {
            NodeRole::Combined | NodeRole::Controller => Self::Manager,
            NodeRole::Broker => Self::Worker,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Manager => "manager",
            Self::Worker => "worker",
        }
    }
}

fn is_local_host(host: &str) -> bool {
    matches!(host.trim(), "localhost" | "127.0.0.1" | "::1")
}

/// Initializes a Docker Swarm on the local node if it is not already active.
///
/// Checks [`detect_swarm_state`] first so calling this function on an already-initialized
/// Swarm manager is a safe no-op.
///
/// - `runner`: command execution backend.
/// - `advertise_addr`: optional IP or interface passed as `--advertise-addr` to `docker swarm init`.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, init_swarm};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// init_swarm(&runner, Some("10.0.0.1")).await?;
/// # Ok(())
/// # }
/// ```
pub async fn init_swarm(
    runner: &dyn CommandRunner,
    advertise_addr: Option<&str>,
) -> Result<(), SwarmError> {
    let state = detect_swarm_state(runner).await?;
    match state {
        SwarmState::Active => {
            info!("Docker Swarm is already active; skipping initialization");
            return Ok(());
        }
        SwarmState::Pending | SwarmState::Error => {
            return Err(SwarmError::InvalidSwarmState(format!(
                "cannot initialize Docker Swarm while local node state is '{state}'"
            )));
        }
        SwarmState::Inactive => {}
    }

    let mut args = vec!["swarm", "init"];
    if let Some(addr) = advertise_addr.filter(|value| !value.trim().is_empty()) {
        args.push("--advertise-addr");
        args.push(addr);
    }

    info!("Initializing Docker Swarm");
    run_checked(runner, "docker", &args).await?;
    Ok(())
}

/// Joins a node into an existing Docker Swarm as a manager or worker.
///
/// Loopback hosts (`localhost`, `127.0.0.1`, `::1`) run `docker swarm join` locally;
/// remote hosts execute `docker swarm join` over `ssh`.
///
/// - `runner`: command execution backend.
/// - `host`: target node hostname or IP address.
/// - `manager_addr`: reachable Swarm manager `host:port` endpoint (for example `10.0.0.1:2377`).
/// - `join_token`: Swarm manager or worker join token from [`fetch_join_token`].
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, join_swarm};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// join_swarm(&runner, "10.0.0.2", "10.0.0.1:2377", "SWMTKN-1-example").await?;
/// # Ok(())
/// # }
/// ```
pub async fn join_swarm(
    runner: &dyn CommandRunner,
    host: &str,
    manager_addr: &str,
    join_token: &str,
) -> Result<(), SwarmError> {
    info!(host, manager_addr, "Joining node to Docker Swarm");
    if is_local_host(host) {
        run_checked(
            runner,
            "docker",
            &["swarm", "join", "--token", join_token, manager_addr],
        )
        .await?;
        return Ok(());
    }

    run_checked(
        runner,
        "ssh",
        &[
            host,
            "docker",
            "swarm",
            "join",
            "--token",
            join_token,
            manager_addr,
        ],
    )
    .await?;
    Ok(())
}

/// Retrieves the Swarm join token (`manager` or `worker`) matching `role`.
///
/// - `runner`: command execution backend run on an active Swarm manager.
/// - `role`: node role determining whether a manager or worker token is fetched.
///
/// # Example
/// ```no_run
/// use ksmith_config::NodeRole;
/// use ksmith_swarm::{ShellCommandRunner, fetch_join_token};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let token = fetch_join_token(&runner, NodeRole::Broker).await?;
/// assert!(!token.is_empty());
/// # Ok(())
/// # }
/// ```
pub async fn fetch_join_token(
    runner: &dyn CommandRunner,
    role: NodeRole,
) -> Result<String, SwarmError> {
    let swarm_role = SwarmJoinRole::from_node_role(role);
    let output = run_checked(
        runner,
        "docker",
        &["swarm", "join-token", "-q", swarm_role.as_str()],
    )
    .await?;

    Ok(output.stdout.trim().to_string())
}

/// Lists all Docker Swarm nodes with their node ID, hostname, and status IP address.
///
/// - `runner`: command execution backend run against a Swarm manager.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, list_swarm_nodes};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let nodes = list_swarm_nodes(&runner).await?;
/// println!("{} nodes in swarm", nodes.len());
/// # Ok(())
/// # }
/// ```
pub async fn list_swarm_nodes(runner: &dyn CommandRunner) -> Result<Vec<SwarmNodeInfo>, SwarmError> {
    let ids_output = run_checked(runner, "docker", &["node", "ls", "-q"]).await?;
    let node_ids: Vec<&str> = ids_output
        .stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();

    if node_ids.is_empty() {
        return Ok(Vec::new());
    }

    let mut inspect_args = vec![
        "node",
        "inspect",
        "--format",
        "{{.ID}} {{.Description.Hostname}} {{.Status.Addr}}",
    ];
    inspect_args.extend(node_ids);

    let inspect_output = run_checked(runner, "docker", &inspect_args).await?;
    let mut nodes = Vec::new();
    for line in inspect_output.stdout.lines() {
        let mut parts = line.split_whitespace();
        let (Some(id), Some(hostname), Some(addr)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        nodes.push(SwarmNodeInfo {
            id: id.to_string(),
            hostname: hostname.to_string(),
            addr: addr.to_string(),
        });
    }

    Ok(nodes)
}

/// Applies a Swarm node label (`key=value`) to `node_id` for service placement constraints.
///
/// - `runner`: command execution backend run against a Swarm manager.
/// - `node_id`: Docker Swarm node ID or hostname.
/// - `key`: label key to add or update.
/// - `value`: label value to assign.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{NODE_HOST_LABEL_KEY, ShellCommandRunner, label_swarm_node};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// label_swarm_node(&runner, "swarm-manager", NODE_HOST_LABEL_KEY, "10.0.0.1").await?;
/// # Ok(())
/// # }
/// ```
pub async fn label_swarm_node(
    runner: &dyn CommandRunner,
    node_id: &str,
    key: &str,
    value: &str,
) -> Result<(), SwarmError> {
    let label_arg = format!("{key}={value}");
    info!(node_id, label = %label_arg, "Labeling Docker Swarm node");
    run_checked(
        runner,
        "docker",
        &["node", "update", "--label-add", &label_arg, node_id],
    )
    .await?;
    Ok(())
}

/// Deploys or updates a Docker Swarm stack from `compose_path`.
///
/// - `runner`: command execution backend.
/// - `stack_name`: Swarm stack namespace (typically `ClusterConfig::cluster_name`).
/// - `compose_path`: path to the generated `kafka-stack.yml` file.
///
/// # Example
/// ```no_run
/// use std::path::Path;
/// use ksmith_swarm::{ShellCommandRunner, deploy_stack};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// deploy_stack(&runner, "ksmith-cluster", Path::new("./ksmith-stack/kafka-stack.yml")).await?;
/// # Ok(())
/// # }
/// ```
pub async fn deploy_stack(
    runner: &dyn CommandRunner,
    stack_name: &str,
    compose_path: &Path,
) -> Result<(), SwarmError> {
    deploy_stack_with_env(runner, stack_name, compose_path, &[]).await
}

/// Deploys or updates a Docker Swarm stack with extra environment variables for Compose interpolation.
///
/// - `runner`: command execution backend.
/// - `stack_name`: Swarm stack namespace (typically `ClusterConfig::cluster_name`).
/// - `compose_path`: path to the generated `kafka-stack.yml` file.
/// - `envs`: extra key-value environment variables injected into `docker stack deploy`.
///
/// # Example
/// ```no_run
/// use std::path::Path;
/// use ksmith_swarm::{ShellCommandRunner, deploy_stack_with_env};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// deploy_stack_with_env(
///     &runner,
///     "ksmith-cluster",
///     Path::new("./ksmith-stack/kafka-stack.yml"),
///     &[("KSMITH_SASL_PASSWORD", "secret")],
/// )
/// .await?;
/// # Ok(())
/// # }
/// ```
pub async fn deploy_stack_with_env(
    runner: &dyn CommandRunner,
    stack_name: &str,
    compose_path: &Path,
    envs: &[(&str, &str)],
) -> Result<(), SwarmError> {
    let compose_str = compose_path.to_string_lossy();
    info!(stack_name, compose_path = %compose_str, "Deploying Docker Swarm stack");
    run_checked_with_env(
        runner,
        "docker",
        &["stack", "deploy", "-c", compose_str.as_ref(), stack_name],
        envs,
    )
    .await?;
    Ok(())
}

/// Lists all Swarm service names currently belonging to `stack_name`.
///
/// - `runner`: command execution backend.
/// - `stack_name`: Swarm stack namespace to inspect.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, list_services};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let services = list_services(&runner, "ksmith-cluster").await?;
/// println!("{services:?}");
/// # Ok(())
/// # }
/// ```
pub async fn list_services(
    runner: &dyn CommandRunner,
    stack_name: &str,
) -> Result<Vec<String>, SwarmError> {
    let output = run_checked(
        runner,
        "docker",
        &["stack", "services", "--format", "{{.Name}}", stack_name],
    )
    .await?;

    Ok(output
        .stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

/// Polls Docker Swarm until at least `expected_count` broker services report healthy replicas.
///
/// - `runner`: command execution backend.
/// - `stack_name`: deployed Swarm stack name.
/// - `expected_count`: number of broker or combined services expected to be ready.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, health_check_brokers};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// health_check_brokers(&runner, "ksmith-cluster", 3).await?;
/// # Ok(())
/// # }
/// ```
pub async fn health_check_brokers(
    runner: &dyn CommandRunner,
    stack_name: &str,
    expected_count: usize,
) -> Result<(), SwarmError> {
    health_check_brokers_with_progress(runner, stack_name, expected_count, |_| {}).await
}

/// Polls Docker Swarm until at least `expected_count` broker services report healthy replicas,
/// invoking `on_progress` after each poll.
///
/// - `runner`: command execution backend.
/// - `stack_name`: deployed Swarm stack name.
/// - `expected_count`: number of broker or combined services expected to be ready.
/// - `on_progress`: callback receiving a [`BrokerHealthProgress`] snapshot on each poll.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, health_check_brokers_with_progress};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// health_check_brokers_with_progress(&runner, "ksmith-cluster", 3, |progress| {
///     eprintln!("brokers {}/{}", progress.ready_brokers, progress.expected_brokers);
/// })
/// .await?;
/// # Ok(())
/// # }
/// ```
pub async fn health_check_brokers_with_progress<F>(
    runner: &dyn CommandRunner,
    stack_name: &str,
    expected_count: usize,
    on_progress: F,
) -> Result<(), SwarmError>
where
    F: FnMut(&BrokerHealthProgress),
{
    health_check_brokers_with_retries_and_progress(
        runner,
        stack_name,
        expected_count,
        DEFAULT_HEALTH_MAX_ATTEMPTS,
        DEFAULT_HEALTH_POLL_INTERVAL,
        on_progress,
    )
    .await
}

/// Polls Docker Swarm broker service replicas with caller-configured retry count and delay.
///
/// - `runner`: command execution backend.
/// - `stack_name`: deployed Swarm stack name.
/// - `expected_count`: minimum number of ready broker services required.
/// - `max_attempts`: maximum polling iterations before returning [`SwarmError::HealthCheckTimeout`].
/// - `interval`: delay between consecutive polling attempts.
///
/// # Example
/// ```no_run
/// use std::time::Duration;
/// use ksmith_swarm::{ShellCommandRunner, health_check_brokers_with_retries};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// health_check_brokers_with_retries(&runner, "ksmith-cluster", 1, 3, Duration::from_secs(1)).await?;
/// # Ok(())
/// # }
/// ```
pub async fn health_check_brokers_with_retries(
    runner: &dyn CommandRunner,
    stack_name: &str,
    expected_count: usize,
    max_attempts: usize,
    interval: Duration,
) -> Result<(), SwarmError> {
    health_check_brokers_with_retries_and_progress(
        runner,
        stack_name,
        expected_count,
        max_attempts,
        interval,
        |_| {},
    )
    .await
}

/// Polls Docker Swarm broker service replicas with caller-configured retry count, delay,
/// and progress callback.
///
/// - `runner`: command execution backend.
/// - `stack_name`: deployed Swarm stack name.
/// - `expected_count`: minimum number of ready broker services required.
/// - `max_attempts`: maximum polling iterations before returning [`SwarmError::HealthCheckTimeout`].
/// - `interval`: delay between consecutive polling attempts.
/// - `on_progress`: callback invoked with a [`BrokerHealthProgress`] snapshot on each poll.
///
/// # Example
/// ```no_run
/// use std::time::Duration;
/// use ksmith_swarm::{ShellCommandRunner, health_check_brokers_with_retries_and_progress};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// health_check_brokers_with_retries_and_progress(
///     &runner,
///     "ksmith-cluster",
///     1,
///     3,
///     Duration::from_secs(1),
///     |progress| {
///         eprintln!("attempt {}/{}", progress.attempt, progress.max_attempts);
///     },
/// )
/// .await?;
/// # Ok(())
/// # }
/// ```
pub async fn health_check_brokers_with_retries_and_progress<F>(
    runner: &dyn CommandRunner,
    stack_name: &str,
    expected_count: usize,
    max_attempts: usize,
    interval: Duration,
    mut on_progress: F,
) -> Result<(), SwarmError>
where
    F: FnMut(&BrokerHealthProgress),
{
    let attempts = max_attempts.max(1);
    let mut last_ready = 0usize;

    for attempt in 0..attempts {
        let output = run_checked(
            runner,
            "docker",
            &[
                "stack",
                "services",
                "--format",
                "{{.Name}} {{.Replicas}}",
                stack_name,
            ],
        )
        .await?;

        let progress =
            build_health_progress(&output.stdout, attempt + 1, attempts, expected_count);
        last_ready = progress.ready_brokers;

        info!(
            stack_name,
            attempt = progress.attempt,
            max_attempts = progress.max_attempts,
            ready_brokers = progress.ready_brokers,
            expected_brokers = progress.expected_brokers,
            ready_controllers = progress.ready_controllers,
            total_controllers = progress.total_controllers,
            "Polled Kafka stack service readiness"
        );
        on_progress(&progress);

        if progress.is_ready() {
            return Ok(());
        }

        if attempt + 1 < attempts && !interval.is_zero() {
            sleep(interval).await;
        }
    }

    Err(SwarmError::HealthCheckTimeout {
        stack_name: stack_name.to_string(),
        expected: expected_count,
        ready: last_ready,
    })
}

fn build_health_progress(
    stdout: &str,
    attempt: usize,
    max_attempts: usize,
    expected_brokers: usize,
) -> BrokerHealthProgress {
    let entries: Vec<(&str, bool)> = stdout
        .lines()
        .filter_map(parse_service_readiness)
        .collect();

    let has_named_brokers = entries
        .iter()
        .any(|(name, _)| name.contains("broker-") || name.contains("kafka-"));

    let ready_brokers = entries
        .iter()
        .filter(|(name, ready)| {
            if !*ready {
                return false;
            }
            if has_named_brokers {
                return name.contains("broker-") || name.contains("kafka-");
            }
            !name.contains("controller-")
        })
        .count();

    let total_controllers = entries
        .iter()
        .filter(|(name, _)| name.contains("controller-"))
        .count();
    let ready_controllers = entries
        .iter()
        .filter(|(name, ready)| *ready && name.contains("controller-"))
        .count();

    BrokerHealthProgress {
        attempt,
        max_attempts,
        ready_brokers,
        expected_brokers,
        ready_controllers,
        total_controllers,
    }
}

fn parse_service_readiness(line: &str) -> Option<(&str, bool)> {
    let mut parts = line.split_whitespace();
    let name = parts.next()?;
    let replicas = parts.next()?;
    let (running_raw, desired_raw) = replicas.split_once('/')?;
    let running: u32 = running_raw.parse().ok()?;
    let desired: u32 = desired_raw.parse().ok()?;
    Some((name, desired > 0 && running >= desired))
}

/// Drains scheduled Swarm tasks from `host` and forcefully removes the node from the Swarm.
///
/// - `runner`: command execution backend.
/// - `host`: Docker Swarm node hostname or node ID to drain and remove.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, drain_and_remove_node};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// drain_and_remove_node(&runner, "vps-4").await?;
/// # Ok(())
/// # }
/// ```
pub async fn drain_and_remove_node(
    runner: &dyn CommandRunner,
    host: &str,
) -> Result<(), SwarmError> {
    run_checked(
        runner,
        "docker",
        &["node", "update", "--availability", "drain", host],
    )
    .await?;

    run_checked(runner, "docker", &["node", "rm", "--force", host]).await?;
    Ok(())
}
