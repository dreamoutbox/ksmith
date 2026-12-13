use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::Path;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ksmith_config::{ClusterConfig, NodeConfig, NodeRole};
use serde::Serialize;

use crate::SwarmError;

/// Default filename for the generated Docker Swarm stack compose file.
pub const STACK_COMPOSE_FILENAME: &str = "kafka-stack.yml";

/// Default filename for the mounted container bootstrap script.
pub const ENTRYPOINT_SCRIPT_FILENAME: &str = "kafka-entrypoint.sh";

const CONTAINER_ENTRYPOINT_PATH: &str = "/usr/local/bin/kafka-entrypoint.sh";
const KAFKA_DATA_DIR: &str = "/var/lib/kafka/data";
const STACK_NETWORK_NAME: &str = "ksmith-net";
const COMBINED_BROKER_ID_OFFSET: u32 = 1000;
const FNV_OFFSET_BASIS_HIGH: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_OFFSET_BASIS_LOW: u64 = 0x8422_2325_cbf2_9ce4;
const FNV_PRIME: u64 = 0x0100_0000_01b3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FormatMode {
    Standalone,
    InitialControllers,
    NoInitialControllers,
}

impl FormatMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::InitialControllers => "initial-controllers",
            Self::NoInitialControllers => "no-initial-controllers",
        }
    }
}

/// Generated Docker Swarm stack YAML, entrypoint script, and deterministic controller directory IDs.
///
/// # Example
/// ```
/// use ksmith_config::ClusterConfig;
/// use ksmith_swarm::generate_stack;
///
/// let config = ClusterConfig::default_single_node("demo");
/// let stack = generate_stack(&config).unwrap();
/// assert!(stack.entrypoint_script.contains("--standalone"));
/// assert!(!stack.compose_yaml.contains("KAFKA_CONTROLLER_QUORUM_VOTERS"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratedStack {
    /// Docker Swarm stack compose YAML (`kafka-stack.yml`).
    pub compose_yaml: String,
    /// Executable shell bootstrap script (`kafka-entrypoint.sh`).
    pub entrypoint_script: String,
    /// Deterministic KRaft directory UUIDs keyed by controller `node.id`.
    pub controller_dir_ids: BTreeMap<u32, String>,
}

#[derive(Debug, Serialize)]
struct ComposeStack {
    services: BTreeMap<String, ComposeService>,
    volumes: BTreeMap<String, ComposeVolume>,
    networks: BTreeMap<String, ComposeNetwork>,
}

#[derive(Debug, Serialize)]
struct ComposeService {
    image: String,
    hostname: String,
    entrypoint: Vec<String>,
    environment: BTreeMap<String, String>,
    ports: Vec<String>,
    volumes: Vec<String>,
    networks: Vec<String>,
    healthcheck: ComposeHealthcheck,
    deploy: ComposeDeploy,
}

#[derive(Debug, Serialize)]
struct ComposeHealthcheck {
    test: Vec<String>,
    interval: String,
    timeout: String,
    retries: u32,
    start_period: String,
}

#[derive(Debug, Serialize)]
struct ComposeDeploy {
    replicas: u32,
    restart_policy: ComposeRestartPolicy,
}

#[derive(Debug, Serialize)]
struct ComposeRestartPolicy {
    condition: String,
}

#[derive(Debug, Default, Serialize)]
struct ComposeVolume {}

#[derive(Debug, Serialize)]
struct ComposeNetwork {
    driver: String,
    attachable: bool,
}

/// Computes a deterministic 22-character base64url KRaft directory UUID from `(cluster_id, node_id)`.
///
/// - `cluster_id`: cluster identifier string from `ClusterConfig::cluster_id`.
/// - `node_id`: KRaft `node.id` for the controller node.
///
/// # Example
/// ```
/// use ksmith_swarm::controller_directory_id;
///
/// let id_a = controller_directory_id("cluster-123", 1);
/// let id_b = controller_directory_id("cluster-123", 1);
/// let id_c = controller_directory_id("cluster-123", 2);
/// assert_eq!(id_a, id_b);
/// assert_ne!(id_a, id_c);
/// assert_eq!(id_a.len(), 22);
/// assert!(!id_a.starts_with('-'));
/// ```
pub fn controller_directory_id(cluster_id: &str, node_id: u32) -> String {
    let mut high = FNV_OFFSET_BASIS_HIGH;
    let mut low = FNV_OFFSET_BASIS_LOW;

    for byte in cluster_id.as_bytes() {
        high ^= u64::from(*byte);
        high = high.wrapping_mul(FNV_PRIME);
        low ^= u64::from(byte.rotate_left(3));
        low = low.wrapping_mul(FNV_PRIME);
    }

    for byte in node_id.to_le_bytes() {
        high ^= u64::from(byte);
        high = high.wrapping_mul(FNV_PRIME);
        low ^= u64::from(byte.wrapping_add(0x5a));
        low = low.wrapping_mul(FNV_PRIME);
    }

    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&high.to_be_bytes());
    bytes[8..].copy_from_slice(&low.to_be_bytes());

    // Keep the leading base64url character non-hyphen so Kafka CLI flags never misparse it.
    bytes[0] &= 0x7f;
    // Stamp RFC 4122 version 5 and variant bits for structural UUID compatibility.
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;

    URL_SAFE_NO_PAD.encode(bytes)
}

/// Computes the KRaft `node.id` assigned to the broker process for a configured node.
///
/// When a `NodeRole::Combined` node runs in a multi-node cluster, its controller and broker
/// run as separate services and require distinct KRaft node IDs.
///
/// - `config`: cluster configuration containing all nodes.
/// - `node`: target node whose broker process `node.id` is requested.
///
/// # Example
/// ```
/// use ksmith_config::ClusterConfig;
/// use ksmith_swarm::broker_process_node_id;
///
/// let config = ClusterConfig::default_single_node("demo");
/// assert_eq!(broker_process_node_id(&config, &config.nodes[0]), 1);
/// ```
pub fn broker_process_node_id(config: &ClusterConfig, node: &NodeConfig) -> u32 {
    if config.nodes.len() == 1 || node.role == NodeRole::Broker {
        return node.id;
    }

    let mut used: HashSet<u32> = config.nodes.iter().map(|n| n.id).collect();
    for existing in &config.nodes {
        if existing.role != NodeRole::Combined {
            continue;
        }
        let candidate = pick_next_unused_id(&used, COMBINED_BROKER_ID_OFFSET + existing.id);
        if existing.id == node.id {
            return candidate;
        }
        used.insert(candidate);
    }

    pick_next_unused_id(&used, COMBINED_BROKER_ID_OFFSET + node.id)
}

fn pick_next_unused_id(used: &HashSet<u32>, start: u32) -> u32 {
    let mut candidate = start;
    while used.contains(&candidate) {
        candidate = candidate.saturating_add(1);
    }
    candidate
}

fn validate_stack_inputs(config: &ClusterConfig) -> Result<(), SwarmError> {
    if config.cluster_name.trim().is_empty() {
        return Err(SwarmError::InvalidTopology(
            "cluster_name must not be empty".to_string(),
        ));
    }
    if config.cluster_id.trim().is_empty() {
        return Err(SwarmError::InvalidTopology(
            "cluster_id must not be empty".to_string(),
        ));
    }
    if config.kafka_image.trim().is_empty() {
        return Err(SwarmError::InvalidTopology(
            "kafka_image must not be empty".to_string(),
        ));
    }
    if config.nodes.is_empty() {
        return Err(SwarmError::InvalidTopology(
            "cluster must contain at least one node".to_string(),
        ));
    }

    let mut ids = HashSet::with_capacity(config.nodes.len());
    let mut hosts = HashSet::with_capacity(config.nodes.len());
    for node in &config.nodes {
        if !ids.insert(node.id) {
            return Err(SwarmError::InvalidTopology(format!(
                "duplicate node id {}",
                node.id
            )));
        }
        let host = node.host.trim();
        if host.is_empty() || !hosts.insert(host) {
            return Err(SwarmError::InvalidTopology(format!(
                "invalid or duplicate node host '{}'",
                node.host
            )));
        }
    }

    if config.nodes.len() == 1 && config.nodes[0].role != NodeRole::Combined {
        return Err(SwarmError::InvalidTopology(
            "single-node cluster must use role 'combined'".to_string(),
        ));
    }
    if config.controller_nodes().is_empty() {
        return Err(SwarmError::InvalidTopology(
            "cluster must contain at least one controller".to_string(),
        ));
    }
    if config.broker_nodes().is_empty() {
        return Err(SwarmError::InvalidTopology(
            "cluster must contain at least one broker".to_string(),
        ));
    }

    Ok(())
}

/// Generates a Kafka 4.4 KIP-853 Docker Swarm stack YAML and `kafka-entrypoint.sh` script.
///
/// Single-node configurations produce one combined service formatted with `--standalone`;
/// multi-node configurations produce dedicated controller services formatted with
/// `--initial-controllers` alongside dedicated broker services. `KAFKA_CONTROLLER_QUORUM_VOTERS`
/// is always omitted in favor of `KAFKA_CONTROLLER_QUORUM_BOOTSTRAP_SERVERS`.
///
/// - `config`: cluster configuration describing nodes, ports, image, and defaults.
///
/// # Example
/// ```
/// use ksmith_config::ClusterConfig;
/// use ksmith_swarm::generate_stack;
///
/// let hosts = vec!["vps-1".into(), "vps-2".into(), "vps-3".into()];
/// let config = ClusterConfig::default_multi_node("prod", &hosts).unwrap();
/// let stack = generate_stack(&config).unwrap();
/// assert_eq!(stack.controller_dir_ids.len(), 3);
/// assert!(stack.compose_yaml.contains("KAFKA_CONTROLLER_QUORUM_BOOTSTRAP_SERVERS"));
/// ```
pub fn generate_stack(config: &ClusterConfig) -> Result<GeneratedStack, SwarmError> {
    validate_stack_inputs(config)?;

    let mut services = BTreeMap::new();
    let mut volumes = BTreeMap::new();
    let mut controller_dir_ids = BTreeMap::new();

    if config.nodes.len() == 1 {
        let node = &config.nodes[0];
        let service_name = format!("kafka-{}", node.id);
        let volume_name = format!("{service_name}-data");
        let service = build_single_node_service(config, node, &volume_name);
        services.insert(service_name, service);
        volumes.insert(volume_name, ComposeVolume::default());
    } else {
        build_multi_node_services(
            config,
            &mut services,
            &mut volumes,
            &mut controller_dir_ids,
        );
    }

    let mut networks = BTreeMap::new();
    networks.insert(
        STACK_NETWORK_NAME.to_string(),
        ComposeNetwork {
            driver: "overlay".to_string(),
            attachable: true,
        },
    );

    let stack = ComposeStack {
        services,
        volumes,
        networks,
    };

    let compose_yaml = serde_yaml::to_string(&stack)?;
    let entrypoint_script = build_entrypoint_script();

    Ok(GeneratedStack {
        compose_yaml,
        entrypoint_script,
        controller_dir_ids,
    })
}

fn build_multi_node_services(
    config: &ClusterConfig,
    services: &mut BTreeMap<String, ComposeService>,
    volumes: &mut BTreeMap<String, ComposeVolume>,
    controller_dir_ids: &mut BTreeMap<u32, String>,
) {
    let controllers = config.controller_nodes();
    let mut bootstrap_endpoints = Vec::with_capacity(controllers.len());
    let mut initial_controller_entries = Vec::with_capacity(controllers.len());

    for controller in &controllers {
        let dir_id = controller_directory_id(&config.cluster_id, controller.id);
        bootstrap_endpoints.push(format!("{}:{}", controller.host, controller.controller_port));
        initial_controller_entries.push(format!(
            "{}@{}:{}:{}",
            controller.id, controller.host, controller.controller_port, dir_id
        ));
        controller_dir_ids.insert(controller.id, dir_id);
    }

    let bootstrap_servers = bootstrap_endpoints.join(",");
    let initial_controllers = initial_controller_entries.join(",");

    for controller in controllers {
        let service_name = format!("controller-{}", controller.id);
        let volume_name = format!("{service_name}-data");
        let service = build_controller_service(
            config,
            controller,
            &volume_name,
            &bootstrap_servers,
            &initial_controllers,
        );
        services.insert(service_name, service);
        volumes.insert(volume_name, ComposeVolume::default());
    }

    for broker in config.broker_nodes() {
        let service_name = format!("broker-{}", broker.id);
        let volume_name = format!("{service_name}-data");
        let process_node_id = broker_process_node_id(config, broker);
        let service =
            build_broker_service(config, broker, process_node_id, &volume_name, &bootstrap_servers);
        services.insert(service_name, service);
        volumes.insert(volume_name, ComposeVolume::default());
    }
}

fn build_single_node_service(
    config: &ClusterConfig,
    node: &NodeConfig,
    volume_name: &str,
) -> ComposeService {
    let mut env = base_environment(
        config,
        node.id,
        "broker,controller",
        &format!("{}:{}", node.host, node.controller_port),
        FormatMode::Standalone,
    );
    env.insert(
        "KAFKA_LISTENERS".to_string(),
        format!(
            "PLAINTEXT://0.0.0.0:{},CONTROLLER://0.0.0.0:{}",
            node.broker_port, node.controller_port
        ),
    );
    env.insert(
        "KAFKA_ADVERTISED_LISTENERS".to_string(),
        format!(
            "PLAINTEXT://{}:{},CONTROLLER://{}:{}",
            node.host, node.broker_port, node.host, node.controller_port
        ),
    );
    env.insert(
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP".to_string(),
        "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT".to_string(),
    );
    insert_broker_defaults(&mut env, config);

    compose_service(
        config,
        &node.host,
        env,
        vec![
            format!("{0}:{0}", node.broker_port),
            format!("{0}:{0}", node.controller_port),
        ],
        volume_name,
        broker_healthcheck(node.broker_port),
    )
}

fn build_controller_service(
    config: &ClusterConfig,
    node: &NodeConfig,
    volume_name: &str,
    bootstrap_servers: &str,
    initial_controllers: &str,
) -> ComposeService {
    let mut env = base_environment(
        config,
        node.id,
        "controller",
        bootstrap_servers,
        FormatMode::InitialControllers,
    );
    env.insert(
        "KSMITH_INITIAL_CONTROLLERS".to_string(),
        initial_controllers.to_string(),
    );
    env.insert(
        "KAFKA_LISTENERS".to_string(),
        format!("CONTROLLER://0.0.0.0:{}", node.controller_port),
    );
    env.insert(
        "KAFKA_ADVERTISED_LISTENERS".to_string(),
        format!("CONTROLLER://{}:{}", node.host, node.controller_port),
    );
    env.insert(
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP".to_string(),
        "CONTROLLER:PLAINTEXT".to_string(),
    );

    compose_service(
        config,
        &node.host,
        env,
        vec![format!("{0}:{0}", node.controller_port)],
        volume_name,
        controller_healthcheck(node.controller_port),
    )
}

fn build_broker_service(
    config: &ClusterConfig,
    node: &NodeConfig,
    process_node_id: u32,
    volume_name: &str,
    bootstrap_servers: &str,
) -> ComposeService {
    let mut env = base_environment(
        config,
        process_node_id,
        "broker",
        bootstrap_servers,
        FormatMode::NoInitialControllers,
    );
    env.insert(
        "KAFKA_LISTENERS".to_string(),
        format!("PLAINTEXT://0.0.0.0:{}", node.broker_port),
    );
    env.insert(
        "KAFKA_ADVERTISED_LISTENERS".to_string(),
        format!("PLAINTEXT://{}:{}", node.host, node.broker_port),
    );
    env.insert(
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP".to_string(),
        "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT".to_string(),
    );
    insert_broker_defaults(&mut env, config);

    compose_service(
        config,
        &node.host,
        env,
        vec![format!("{0}:{0}", node.broker_port)],
        volume_name,
        broker_healthcheck(node.broker_port),
    )
}

fn base_environment(
    config: &ClusterConfig,
    node_id: u32,
    process_roles: &str,
    bootstrap_servers: &str,
    format_mode: FormatMode,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert("KAFKA_CLUSTER_ID".to_string(), config.cluster_id.clone());
    env.insert("KAFKA_NODE_ID".to_string(), node_id.to_string());
    env.insert(
        "KAFKA_PROCESS_ROLES".to_string(),
        process_roles.to_string(),
    );
    env.insert(
        "KAFKA_CONTROLLER_LISTENER_NAMES".to_string(),
        "CONTROLLER".to_string(),
    );
    env.insert(
        "KAFKA_CONTROLLER_QUORUM_BOOTSTRAP_SERVERS".to_string(),
        bootstrap_servers.to_string(),
    );
    env.insert("KAFKA_LOG_DIRS".to_string(), KAFKA_DATA_DIR.to_string());
    env.insert(
        "KSMITH_FORMAT_MODE".to_string(),
        format_mode.as_str().to_string(),
    );
    env
}

fn insert_broker_defaults(env: &mut BTreeMap<String, String>, config: &ClusterConfig) {
    let rf = config.defaults.replication_factor.to_string();
    let min_isr = config.defaults.replication_factor.min(2).to_string();

    env.insert(
        "KAFKA_INTER_BROKER_LISTENER_NAME".to_string(),
        "PLAINTEXT".to_string(),
    );
    env.insert("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR".to_string(), rf.clone());
    env.insert(
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR".to_string(),
        rf.clone(),
    );
    env.insert("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR".to_string(), min_isr);
    env.insert("KAFKA_DEFAULT_REPLICATION_FACTOR".to_string(), rf);
    env.insert(
        "KAFKA_NUM_PARTITIONS".to_string(),
        config.defaults.partitions.to_string(),
    );
}

fn compose_service(
    config: &ClusterConfig,
    hostname: &str,
    environment: BTreeMap<String, String>,
    ports: Vec<String>,
    volume_name: &str,
    healthcheck: ComposeHealthcheck,
) -> ComposeService {
    ComposeService {
        image: config.kafka_image.clone(),
        hostname: hostname.to_string(),
        entrypoint: vec![CONTAINER_ENTRYPOINT_PATH.to_string()],
        environment,
        ports,
        volumes: vec![
            format!("./{ENTRYPOINT_SCRIPT_FILENAME}:{CONTAINER_ENTRYPOINT_PATH}:ro"),
            format!("{volume_name}:{KAFKA_DATA_DIR}"),
        ],
        networks: vec![STACK_NETWORK_NAME.to_string()],
        healthcheck,
        deploy: ComposeDeploy {
            replicas: 1,
            restart_policy: ComposeRestartPolicy {
                condition: "on-failure".to_string(),
            },
        },
    }
}

fn broker_healthcheck(broker_port: u16) -> ComposeHealthcheck {
    ComposeHealthcheck {
        test: vec![
            "CMD".to_string(),
            "/opt/kafka/bin/kafka-broker-api-versions.sh".to_string(),
            "--bootstrap-server".to_string(),
            format!("localhost:{broker_port}"),
        ],
        interval: "10s".to_string(),
        timeout: "5s".to_string(),
        retries: 10,
        start_period: "20s".to_string(),
    }
}

fn controller_healthcheck(controller_port: u16) -> ComposeHealthcheck {
    ComposeHealthcheck {
        test: vec![
            "CMD".to_string(),
            "/opt/kafka/bin/kafka-metadata-quorum.sh".to_string(),
            "--bootstrap-controller".to_string(),
            format!("localhost:{controller_port}"),
            "describe".to_string(),
            "--status".to_string(),
        ],
        interval: "10s".to_string(),
        timeout: "5s".to_string(),
        retries: 10,
        start_period: "20s".to_string(),
    }
}

fn build_entrypoint_script() -> String {
    r#"#!/bin/sh
set -eu

CONF_FILE="/tmp/server.properties"

cat <<EOF > "$CONF_FILE"
node.id=${KAFKA_NODE_ID}
process.roles=${KAFKA_PROCESS_ROLES}
listeners=${KAFKA_LISTENERS}
advertised.listeners=${KAFKA_ADVERTISED_LISTENERS}
listener.security.protocol.map=${KAFKA_LISTENER_SECURITY_PROTOCOL_MAP}
controller.listener.names=${KAFKA_CONTROLLER_LISTENER_NAMES}
controller.quorum.bootstrap.servers=${KAFKA_CONTROLLER_QUORUM_BOOTSTRAP_SERVERS}
log.dirs=${KAFKA_LOG_DIRS}
EOF

if [ -n "${KAFKA_INTER_BROKER_LISTENER_NAME:-}" ]; then
  cat <<EOF >> "$CONF_FILE"
inter.broker.listener.name=${KAFKA_INTER_BROKER_LISTENER_NAME}
offsets.topic.replication.factor=${KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR:-1}
transaction.state.log.replication.factor=${KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR:-1}
transaction.state.log.min.isr=${KAFKA_TRANSACTION_STATE_LOG_MIN_ISR:-1}
default.replication.factor=${KAFKA_DEFAULT_REPLICATION_FACTOR:-1}
num.partitions=${KAFKA_NUM_PARTITIONS:-1}
EOF
fi

case "${KSMITH_FORMAT_MODE}" in
  standalone)
    /opt/kafka/bin/kafka-storage.sh format --standalone -t "$KAFKA_CLUSTER_ID" -c "$CONF_FILE" --ignore-formatted
    ;;
  initial-controllers)
    /opt/kafka/bin/kafka-storage.sh format --initial-controllers "$KSMITH_INITIAL_CONTROLLERS" -t "$KAFKA_CLUSTER_ID" -c "$CONF_FILE" --ignore-formatted
    ;;
  no-initial-controllers)
    /opt/kafka/bin/kafka-storage.sh format --no-initial-controllers -t "$KAFKA_CLUSTER_ID" -c "$CONF_FILE" --ignore-formatted
    ;;
  *)
    echo "Unsupported KSMITH_FORMAT_MODE: ${KSMITH_FORMAT_MODE}" >&2
    exit 1
    ;;
esac

exec /opt/kafka/bin/kafka-server-start.sh "$CONF_FILE"
"#
    .to_string()
}

/// Writes `kafka-stack.yml` and executable `kafka-entrypoint.sh` into `stack_dir`.
///
/// - `stack_dir`: directory where stack artifacts should be written (created if missing).
/// - `generated`: generated stack files from [`generate_stack`].
///
/// # Example
/// ```no_run
/// use std::path::Path;
/// use ksmith_config::ClusterConfig;
/// use ksmith_swarm::{generate_stack, write_stack_files};
///
/// let config = ClusterConfig::default_single_node("demo");
/// let generated = generate_stack(&config).unwrap();
/// write_stack_files(Path::new("./ksmith-stack"), &generated).unwrap();
/// ```
pub fn write_stack_files(stack_dir: &Path, generated: &GeneratedStack) -> Result<(), SwarmError> {
    fs::create_dir_all(stack_dir).map_err(|source| SwarmError::Io {
        path: stack_dir.to_path_buf(),
        source,
    })?;

    let compose_path = stack_dir.join(STACK_COMPOSE_FILENAME);
    fs::write(&compose_path, &generated.compose_yaml).map_err(|source| SwarmError::Io {
        path: compose_path,
        source,
    })?;

    let entrypoint_path = stack_dir.join(ENTRYPOINT_SCRIPT_FILENAME);
    fs::write(&entrypoint_path, &generated.entrypoint_script).map_err(|source| SwarmError::Io {
        path: entrypoint_path.clone(),
        source,
    })?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let perms = fs::Permissions::from_mode(0o755);
        fs::set_permissions(&entrypoint_path, perms).map_err(|source| SwarmError::Io {
            path: entrypoint_path,
            source,
        })?;
    }

    Ok(())
}
