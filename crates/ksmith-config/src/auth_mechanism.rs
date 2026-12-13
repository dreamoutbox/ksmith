use std::fmt;

use serde::{Deserialize, Serialize};

/// Supported SASL authentication mechanisms for client connections.
///
/// # Example
/// ```
/// use ksmith_config::AuthMechanism;
///
/// let mechanism = AuthMechanism::default();
/// assert_eq!(mechanism.to_string(), "scram_sha512");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMechanism {
    /// Salted Challenge Response Authentication Mechanism using SHA-512 over SASL_SSL.
    #[default]
    ScramSha512,
}

impl fmt::Display for AuthMechanism {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ScramSha512 => f.write_str("scram_sha512"),
        }
    }
}
