pub mod auth;
pub mod autocomplete;
pub mod backup;
pub mod consumer;
pub mod init;
pub mod messages;
pub mod node;
pub mod partitions;
pub mod producer;
pub mod topic;

use crate::cli::RootCommand;

/// Dispatch a parsed top-level CLI subcommand to its handler.
pub async fn dispatch(command: RootCommand) -> anyhow::Result<()> {
    match command {
        RootCommand::Init(args) => init::run(args).await,
        RootCommand::Node(args) => node::run(args).await,
        RootCommand::Topic(args) => topic::run(args).await,
        RootCommand::Partitions(args) => partitions::run(args).await,
        RootCommand::Auth(args) => auth::run(args).await,
        RootCommand::Producer(args) => producer::run(args).await,
        RootCommand::Consumer(args) => consumer::run(args).await,
        RootCommand::Messages(args) => messages::run(args).await,
        RootCommand::Backup(args) => backup::run(args).await,
        RootCommand::Autocomplete(args) => autocomplete::run(args),
    }
}
