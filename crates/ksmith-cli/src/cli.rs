use clap::{Parser, Subcommand};

use crate::commands::{
    auth::AuthArgs, backup::BackupArgs, consumer::ConsumerArgs, init::InitArgs,
    messages::MessagesArgs, node::NodeArgs, partitions::PartitionsArgs, producer::ProducerArgs,
    topic::TopicArgs,
};

/// Top-level CLI parser for ksmith.
#[derive(Debug, Parser)]
#[command(
    name = "ksmith",
    version,
    about = "Deploy and manage KRaft-mode Kafka clusters on Docker Swarm"
)]
pub struct Cli {
    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: RootCommand,
}

/// Top-level subcommands supported by ksmith.
#[derive(Debug, Subcommand)]
pub enum RootCommand {
    /// Initialize cluster configuration and deploy Kafka onto Docker Swarm.
    Init(InitArgs),
    /// Add or remove cluster nodes.
    Node(NodeArgs),
    /// Manage Kafka topics.
    Topic(TopicArgs),
    /// Inspect topic partitions.
    Partitions(PartitionsArgs),
    /// Manage SASL_SSL SCRAM users and certificates.
    Auth(AuthArgs),
    /// Produce messages to a Kafka topic.
    Producer(ProducerArgs),
    /// Consume messages from a Kafka topic.
    Consumer(ConsumerArgs),
    /// Inspect messages in a topic without committing offsets.
    Messages(MessagesArgs),
    /// Create, list, inspect, and restore cluster/topic backups.
    Backup(BackupArgs),
}
