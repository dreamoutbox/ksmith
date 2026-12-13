//! Docker Swarm orchestration and Kafka 4.4 KRaft stack generation.

mod broker_health_progress;
mod command_runner;
mod node_ops;
mod quorum_ops;
mod stack_generator;
mod swarm_error;
mod swarm_manager;
mod swarm_node_info;
mod swarm_state;

pub use broker_health_progress::BrokerHealthProgress;
pub use command_runner::{
    CommandFuture, CommandOutput, CommandRunner, ShellCommandRunner, run_checked,
    run_checked_with_env,
};
pub use node_ops::{add_node, remove_node};
pub use quorum_ops::{add_controller, reassign_partitions_off_broker, remove_controller};
pub use stack_generator::{
    ENTRYPOINT_SCRIPT_FILENAME, GeneratedStack, STACK_COMPOSE_FILENAME, broker_process_node_id,
    controller_directory_id, generate_stack, generate_stack_for_dir, write_stack_files,
};
pub use swarm_error::SwarmError;
pub use swarm_manager::{
    NODE_HOST_LABEL_KEY, deploy_stack, deploy_stack_with_env, drain_and_remove_node,
    fetch_join_token, health_check_brokers, health_check_brokers_with_progress,
    health_check_brokers_with_retries, health_check_brokers_with_retries_and_progress, init_swarm,
    join_swarm, label_swarm_node, list_services, list_swarm_nodes,
};
pub use swarm_node_info::SwarmNodeInfo;
pub use swarm_state::{SwarmState, detect_swarm_state};
