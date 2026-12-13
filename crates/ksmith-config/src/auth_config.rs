use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::AuthMechanism;

/// Client authentication and TLS settings for the cluster.
///
/// # Example
/// ```
/// use ksmith_config::{AuthConfig, AuthMechanism};
///
/// let auth = AuthConfig::default();
/// assert!(!auth.enabled);
/// assert_eq!(auth.mechanism, AuthMechanism::ScramSha512);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    /// Whether SASL_SSL authentication is enforced for client connections.
    pub enabled: bool,
    /// SASL mechanism used for client credential verification.
    pub mechanism: AuthMechanism,
    /// Directory containing generated CA and broker TLS certificates.
    pub cert_dir: PathBuf,
    /// Username provisioned as the cluster administrator.
    pub admin_user: String,
    /// Additional non-admin client usernames tracked by configuration.
    pub users: Vec<String>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            mechanism: AuthMechanism::ScramSha512,
            cert_dir: PathBuf::from("./certs"),
            admin_user: "admin".to_string(),
            users: Vec::new(),
        }
    }
}
