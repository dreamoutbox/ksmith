use std::collections::BTreeMap;

use ksmith_config::ClusterConfig;
use rdkafka::ClientConfig;

use crate::{AuthError, CertBundle};

/// Environment variable consulted when SASL_SSL is enabled and no `--password` is supplied.
pub const SASL_PASSWORD_ENV: &str = "KSMITH_SASL_PASSWORD";

/// Resolves the SASL password from an explicit override or the `KSMITH_SASL_PASSWORD` env var.
///
/// - `password`: optional explicit password passed by the caller.
/// - `username`: username used in diagnostic errors if no password is found.
///
/// # Example
/// ```
/// use ksmith_auth::resolve_sasl_password;
///
/// let pw = resolve_sasl_password(Some("secret"), "admin").unwrap();
/// assert_eq!(pw, "secret");
/// ```
pub fn resolve_sasl_password(
    password: Option<&str>,
    username: &str,
) -> Result<String, AuthError> {
    if let Some(explicit) = password {
        if explicit.is_empty() {
            return Err(AuthError::InvalidInput(
                "SASL password must not be empty".to_string(),
            ));
        }
        return Ok(explicit.to_string());
    }

    if let Ok(from_env) = std::env::var(SASL_PASSWORD_ENV)
        && !from_env.is_empty()
    {
        return Ok(from_env);
    }

    Err(AuthError::MissingPassword {
        username: username.to_string(),
    })
}

/// Builds librdkafka client properties (`bootstrap.servers` plus SASL_SSL settings when auth is enabled).
///
/// Suitable for passing directly into `kafka_tail::KafkaTail::with_client_properties`.
///
/// - `config`: cluster configuration containing broker endpoints and auth settings.
/// - `username`: optional SASL username override (defaults to `config.auth.admin_user`).
/// - `password`: optional SASL password override (falls back to `KSMITH_SASL_PASSWORD`).
///
/// # Example
/// ```
/// use ksmith_auth::build_tail_properties;
/// use ksmith_config::ClusterConfig;
///
/// let config = ClusterConfig::default_single_node("demo");
/// let props = build_tail_properties(&config, None, None).unwrap();
/// assert_eq!(props.get("bootstrap.servers").map(String::as_str), Some("localhost:9092"));
/// assert!(!props.contains_key("security.protocol"));
/// ```
pub fn build_tail_properties(
    config: &ClusterConfig,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<BTreeMap<String, String>, AuthError> {
    let mut props = BTreeMap::new();
    let bootstrap = config.bootstrap_servers();
    if bootstrap.trim().is_empty() {
        return Err(AuthError::InvalidInput(
            "cluster configuration has no broker bootstrap servers".to_string(),
        ));
    }
    props.insert("bootstrap.servers".to_string(), bootstrap);

    if !config.auth.enabled {
        return Ok(props);
    }

    let user = username
        .filter(|value| !value.trim().is_empty())
        .unwrap_or(config.auth.admin_user.as_str());
    if user.trim().is_empty() {
        return Err(AuthError::InvalidInput(
            "SASL username must not be empty when auth is enabled".to_string(),
        ));
    }

    let resolved_pw = resolve_sasl_password(password, user)?;
    let ca_path = CertBundle::ca_cert_path(&config.auth.cert_dir);

    props.insert("security.protocol".to_string(), "SASL_SSL".to_string());
    props.insert("sasl.mechanisms".to_string(), "SCRAM-SHA-512".to_string());
    props.insert("sasl.username".to_string(), user.to_string());
    props.insert("sasl.password".to_string(), resolved_pw);
    props.insert(
        "ssl.ca.location".to_string(),
        ca_path.to_string_lossy().to_string(),
    );

    Ok(props)
}

/// Builds an `rdkafka::ClientConfig` configured for plaintext or SASL_SSL SCRAM-SHA-512.
///
/// - `config`: cluster configuration containing broker endpoints and auth settings.
/// - `username`: optional SASL username override (defaults to `config.auth.admin_user`).
/// - `password`: optional SASL password override (falls back to `KSMITH_SASL_PASSWORD`).
///
/// # Example
/// ```
/// use ksmith_auth::build_rdkafka_client_config;
/// use ksmith_config::ClusterConfig;
///
/// let config = ClusterConfig::default_single_node("demo");
/// let client_cfg = build_rdkafka_client_config(&config, None, None).unwrap();
/// assert_eq!(client_cfg.get("bootstrap.servers"), Some("localhost:9092"));
/// ```
pub fn build_rdkafka_client_config(
    config: &ClusterConfig,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<ClientConfig, AuthError> {
    let props = build_tail_properties(config, username, password)?;
    let mut client_config = ClientConfig::new();

    for (key, value) in props {
        client_config.set(key, value);
    }

    Ok(client_config)
}
