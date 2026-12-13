use std::future::Future;
use std::pin::Pin;

use tokio::process::Command;

use crate::SwarmError;

/// Boxed future returned by [`CommandRunner::run`].
pub type CommandFuture<'a> =
    Pin<Box<dyn Future<Output = Result<CommandOutput, SwarmError>> + Send + 'a>>;

/// Captured result of running an external command.
///
/// # Example
/// ```
/// use ksmith_swarm::CommandOutput;
///
/// let out = CommandOutput {
///     status: 0,
///     stdout: "active\n".to_string(),
///     stderr: String::new(),
/// };
/// assert!(out.is_success());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutput {
    /// Exit code returned by the child process, or `-1` if terminated by a signal.
    pub status: i32,
    /// Captured standard output decoded as lossy UTF-8.
    pub stdout: String,
    /// Captured standard error decoded as lossy UTF-8.
    pub stderr: String,
}

impl CommandOutput {
    /// Returns `true` when the command exited with status code `0`.
    ///
    /// # Example
    /// ```
    /// use ksmith_swarm::CommandOutput;
    ///
    /// let ok = CommandOutput { status: 0, stdout: String::new(), stderr: String::new() };
    /// let err = CommandOutput { status: 1, stdout: String::new(), stderr: "boom".into() };
    /// assert!(ok.is_success());
    /// assert!(!err.is_success());
    /// ```
    pub fn is_success(&self) -> bool {
        self.status == 0
    }
}

/// Abstraction over process execution so Swarm and Kafka CLI operations can be tested without Docker.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{CommandRunner, ShellCommandRunner};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let output = runner.run("docker", &["--version"]).await?;
/// assert!(output.is_success());
/// # Ok(())
/// # }
/// ```
pub trait CommandRunner: Send + Sync {
    /// Executes `program` with `args` and returns its captured output.
    ///
    /// - `program`: executable name or path to invoke.
    /// - `args`: argument slice passed verbatim to the child process.
    fn run<'a>(&'a self, program: &'a str, args: &'a [&'a str]) -> CommandFuture<'a>;

    /// Executes `program` with `args` and extra `envs` injected into the child process.
    ///
    /// - `program`: executable name or path to invoke.
    /// - `args`: argument slice passed verbatim to the child process.
    /// - `envs`: key-value environment variable pairs to add to the child process.
    fn run_with_env<'a>(
        &'a self,
        program: &'a str,
        args: &'a [&'a str],
        _envs: &'a [(&'a str, &'a str)],
    ) -> CommandFuture<'a> {
        self.run(program, args)
    }
}

/// Production [`CommandRunner`] backed by `tokio::process::Command`.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{CommandRunner, ShellCommandRunner};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let out = runner.run("echo", &["hello"]).await?;
/// assert_eq!(out.stdout.trim(), "hello");
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Default, Clone, Copy)]
pub struct ShellCommandRunner;

impl CommandRunner for ShellCommandRunner {
    fn run<'a>(&'a self, program: &'a str, args: &'a [&'a str]) -> CommandFuture<'a> {
        self.run_with_env(program, args, &[])
    }

    fn run_with_env<'a>(
        &'a self,
        program: &'a str,
        args: &'a [&'a str],
        envs: &'a [(&'a str, &'a str)],
    ) -> CommandFuture<'a> {
        let program_owned = program.to_string();
        let args_owned: Vec<String> = args.iter().map(|arg| (*arg).to_string()).collect();
        let envs_owned: Vec<(String, String)> = envs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();

        Box::pin(async move {
            let output = Command::new(&program_owned)
                .args(&args_owned)
                .envs(envs_owned)
                .output()
                .await
                .map_err(|source| SwarmError::CommandSpawn {
                    program: program_owned,
                    source,
                })?;

            Ok(CommandOutput {
                status: output.status.code().unwrap_or(-1),
                stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
                stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            })
        })
    }
}

/// Executes a command via `runner` and returns [`SwarmError::CommandFailed`] if exit status is non-zero.
///
/// - `runner`: command execution backend.
/// - `program`: executable name to invoke.
/// - `args`: command-line arguments passed to `program`.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, run_checked};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let out = run_checked(&runner, "docker", &["--version"]).await?;
/// println!("{}", out.stdout);
/// # Ok(())
/// # }
/// ```
pub async fn run_checked(
    runner: &dyn CommandRunner,
    program: &str,
    args: &[&str],
) -> Result<CommandOutput, SwarmError> {
    run_checked_with_env(runner, program, args, &[]).await
}

/// Executes a command with extra environment variables and returns [`SwarmError::CommandFailed`] on non-zero exit.
///
/// - `runner`: command execution backend.
/// - `program`: executable name to invoke.
/// - `args`: command-line arguments passed to `program`.
/// - `envs`: extra key-value environment variables injected into the child process.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, run_checked_with_env};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let out = run_checked_with_env(&runner, "env", &[], &[("FOO", "bar")]).await?;
/// assert!(out.stdout.contains("FOO=bar"));
/// # Ok(())
/// # }
/// ```
pub async fn run_checked_with_env(
    runner: &dyn CommandRunner,
    program: &str,
    args: &[&str],
    envs: &[(&str, &str)],
) -> Result<CommandOutput, SwarmError> {
    let output = runner.run_with_env(program, args, envs).await?;
    if output.is_success() {
        return Ok(output);
    }

    let command = if args.is_empty() {
        program.to_string()
    } else {
        format!("{program} {}", args.join(" "))
    };

    Err(SwarmError::CommandFailed {
        command,
        status: output.status,
        stderr: output.stderr.trim().to_string(),
    })
}
