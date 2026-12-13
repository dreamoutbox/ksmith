use std::fmt;
use std::str::FromStr;

use crate::{CommandRunner, SwarmError, run_checked};

/// Local Docker node Swarm participation state reported by `docker info`.
///
/// # Example
/// ```
/// use std::str::FromStr;
/// use ksmith_swarm::SwarmState;
///
/// assert_eq!(SwarmState::from_str("active").unwrap(), SwarmState::Active);
/// assert_eq!(SwarmState::Inactive.to_string(), "inactive");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SwarmState {
    /// Node is part of an active Docker Swarm.
    Active,
    /// Node has not joined or initialized a Docker Swarm.
    Inactive,
    /// Node is currently joining or initializing a Swarm.
    Pending,
    /// Swarm engine reported an error or locked state.
    Error,
}

impl fmt::Display for SwarmState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Active => "active",
            Self::Inactive => "inactive",
            Self::Pending => "pending",
            Self::Error => "error",
        };
        f.write_str(label)
    }
}

impl FromStr for SwarmState {
    type Err = SwarmError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "active" => Ok(Self::Active),
            "inactive" => Ok(Self::Inactive),
            "pending" => Ok(Self::Pending),
            "error" | "locked" => Ok(Self::Error),
            other => Err(SwarmError::InvalidSwarmState(format!(
                "unrecognized LocalNodeState '{other}'"
            ))),
        }
    }
}

/// Detects the current Docker Swarm state of the local daemon via `docker info`.
///
/// - `runner`: command runner used to execute `docker info --format {{.Swarm.LocalNodeState}}`.
///
/// # Example
/// ```no_run
/// use ksmith_swarm::{ShellCommandRunner, SwarmState, detect_swarm_state};
///
/// # async fn example() -> Result<(), ksmith_swarm::SwarmError> {
/// let runner = ShellCommandRunner;
/// let state = detect_swarm_state(&runner).await?;
/// assert_eq!(state, SwarmState::Active);
/// # Ok(())
/// # }
/// ```
pub async fn detect_swarm_state(runner: &dyn CommandRunner) -> Result<SwarmState, SwarmError> {
    let output = run_checked(
        runner,
        "docker",
        &["info", "--format", "{{.Swarm.LocalNodeState}}"],
    )
    .await?;

    SwarmState::from_str(&output.stdout)
}
