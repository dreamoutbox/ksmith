//! Docker Swarm orchestration and Kafka 4.4 KRaft stack generation.

mod command_runner;
mod node_ops;
mod quorum_ops;
mod stack_generator;
mod swarm_error;
mod swarm_manager;
mod swarm_state;

pub use command_runner::{CommandFuture, CommandOutput, CommandRunner, ShellCommandRunner, run_checked};
pub use node_ops::{add_node, remove_node};
pub use quorum_ops::{add_controller, reassign_partitions_off_broker, remove_controller};
pub use stack_generator::{
    ENTRYPOINT_SCRIPT_FILENAME, GeneratedStack, STACK_COMPOSE_FILENAME, broker_process_node_id,
    controller_directory_id, generate_stack, write_stack_files,
};
pub use swarm_error::SwarmError;
pub use swarm_manager::{
    deploy_stack, drain_and_remove_node, fetch_join_token, health_check_brokers,
    health_check_brokers_with_retries, init_swarm, join_swarm, list_services,
};
pub use swarm_state::{SwarmState, detect_swarm_state};
