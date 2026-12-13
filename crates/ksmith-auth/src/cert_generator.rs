use std::collections::BTreeSet;

use ksmith_config::ClusterConfig;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};

use crate::{AuthError, CertBundle};

/// Generates a self-signed cluster CA and a CA-signed broker certificate with SANs for all cluster hosts.
///
/// Subject Alternative Names include `localhost`, `127.0.0.1`, every configured `node.host`,
/// and internal Swarm service names (`kafka-<id>`, `broker-<id>`).
///
/// - `config`: cluster configuration providing cluster name and node hosts.
///
/// # Example
/// ```
/// use ksmith_auth::generate_cluster_certs;
/// use ksmith_config::ClusterConfig;
///
/// let config = ClusterConfig::default_single_node("demo");
/// let bundle = generate_cluster_certs(&config).unwrap();
/// assert!(bundle.ca_cert_pem.contains("BEGIN CERTIFICATE"));
/// assert!(bundle.broker_cert_pem.contains("BEGIN CERTIFICATE"));
/// ```
pub fn generate_cluster_certs(config: &ClusterConfig) -> Result<CertBundle, AuthError> {
    if config.cluster_name.trim().is_empty() {
        return Err(AuthError::InvalidInput(
            "cluster_name must not be empty when generating certificates".to_string(),
        ));
    }

    let ca_key = KeyPair::generate().map_err(|err| AuthError::CertGeneration(err.to_string()))?;
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params.distinguished_name = build_dn(&format!("{}-ca", config.cluster_name));

    let ca_cert = ca_params
        .self_signed(&ca_key)
        .map_err(|err| AuthError::CertGeneration(err.to_string()))?;

    let sans = collect_broker_sans(config);
    let broker_key =
        KeyPair::generate().map_err(|err| AuthError::CertGeneration(err.to_string()))?;
    let mut broker_params =
        CertificateParams::new(sans).map_err(|err| AuthError::CertGeneration(err.to_string()))?;
    broker_params.is_ca = IsCa::NoCa;
    broker_params.distinguished_name = build_dn(&format!("{}-broker", config.cluster_name));
    broker_params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    broker_params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];

    let broker_cert = broker_params
        .signed_by(&broker_key, &ca_cert, &ca_key)
        .map_err(|err| AuthError::CertGeneration(err.to_string()))?;

    Ok(CertBundle {
        ca_cert_pem: ca_cert.pem(),
        ca_key_pem: ca_key.serialize_pem(),
        broker_cert_pem: broker_cert.pem(),
        broker_key_pem: broker_key.serialize_pem(),
    })
}

fn build_dn(common_name: &str) -> DistinguishedName {
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, common_name);
    dn
}

fn collect_broker_sans(config: &ClusterConfig) -> Vec<String> {
    let mut sans = BTreeSet::new();
    sans.insert("localhost".to_string());
    sans.insert("127.0.0.1".to_string());

    for node in &config.nodes {
        let host = node.host.trim();
        if !host.is_empty() {
            sans.insert(host.to_string());
        }
        if let Some(ext_host) = &node.external_host {
            let trimmed = ext_host.trim();
            if !trimmed.is_empty() {
                sans.insert(trimmed.to_string());
            }
        }
        sans.insert(format!("kafka-{}", node.id));
        sans.insert(format!("broker-{}", node.id));
    }

    sans.into_iter().collect()
}
