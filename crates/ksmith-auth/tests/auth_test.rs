use std::sync::Mutex;

use ksmith_auth::{
    AuthError, BROKER_CERT_FILENAME, BROKER_KEY_FILENAME, BROKER_PEM_FILENAME, CA_CERT_FILENAME,
    CA_KEY_FILENAME, CertBundle, DEFAULT_SCRAM_ITERATIONS, SASL_PASSWORD_ENV, ScramCredential,
    build_rdkafka_client_config, build_tail_properties, generate_cluster_certs, generate_password,
};
use ksmith_config::ClusterConfig;
use tempfile::TempDir;

static ENV_MUTEX: Mutex<()> = Mutex::new(());

#[test]
fn cert_generation_writes_valid_pem_files_with_restricted_key_permissions() {
    let mut config = ClusterConfig::default_single_node("secure-demo");
    config.nodes[0].host = "kafka-1.example.internal".to_string();

    let bundle = generate_cluster_certs(&config).expect("generate certs");
    assert!(bundle.ca_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.ca_key_pem.contains("BEGIN PRIVATE KEY"));
    assert!(bundle.broker_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.broker_key_pem.contains("BEGIN PRIVATE KEY"));

    let dir = TempDir::new().expect("temp dir");
    bundle.write_to_dir(dir.path()).expect("write certs");

    for file in [
        CA_CERT_FILENAME,
        CA_KEY_FILENAME,
        BROKER_CERT_FILENAME,
        BROKER_KEY_FILENAME,
        BROKER_PEM_FILENAME,
    ] {
        assert!(dir.path().join(file).exists(), "missing {file}");
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for key_file in [CA_KEY_FILENAME, BROKER_KEY_FILENAME, BROKER_PEM_FILENAME] {
            let mode = std::fs::metadata(dir.path().join(key_file))
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "{key_file} must have 0600 permissions");
        }
    }
}

#[test]
fn client_config_builder_handles_plaintext_and_sasl_ssl_modes() {
    let _guard = ENV_MUTEX.lock().expect("env lock");
    unsafe { std::env::remove_var(SASL_PASSWORD_ENV) };

    let mut config = ClusterConfig::default_single_node("demo");
    let plaintext_props =
        build_tail_properties(&config, None, None).expect("plaintext props should build");
    assert_eq!(
        plaintext_props.get("bootstrap.servers").map(String::as_str),
        Some("localhost:9092")
    );
    assert!(!plaintext_props.contains_key("security.protocol"));

    config.auth.enabled = true;
    config.auth.admin_user = "kadmin".to_string();
    config.auth.cert_dir = "./test-certs".into();

    let missing = build_rdkafka_client_config(&config, None, None);
    assert!(matches!(missing, Err(AuthError::MissingPassword { .. })));

    let explicit =
        build_rdkafka_client_config(&config, Some("alice"), Some("alice-secret")).expect("config");
    assert_eq!(explicit.get("security.protocol"), Some("SASL_SSL"));
    assert_eq!(explicit.get("sasl.mechanisms"), Some("SCRAM-SHA-512"));
    assert_eq!(explicit.get("sasl.username"), Some("alice"));
    assert_eq!(explicit.get("sasl.password"), Some("alice-secret"));
    assert_eq!(
        explicit.get("ssl.ca.location"),
        Some(
            CertBundle::ca_cert_path(&config.auth.cert_dir)
                .to_string_lossy()
                .as_ref()
        )
    );

    unsafe { std::env::set_var(SASL_PASSWORD_ENV, "env-admin-secret") };
    let from_env = build_rdkafka_client_config(&config, None, None).expect("env fallback");
    assert_eq!(from_env.get("sasl.username"), Some("kadmin"));
    assert_eq!(from_env.get("sasl.password"), Some("env-admin-secret"));
    unsafe { std::env::remove_var(SASL_PASSWORD_ENV) };
}

#[test]
fn scram_credential_validation_and_password_generation() {
    let pw = generate_password(24);
    assert_eq!(pw.len(), 24);

    let cred = ScramCredential::new("bob", &pw, DEFAULT_SCRAM_ITERATIONS).expect("valid cred");
    assert_eq!(
        cred.format_storage_scram_arg(),
        format!("SCRAM-SHA-512=[name=bob,password={pw}]")
    );

    assert!(ScramCredential::new("", "pw", DEFAULT_SCRAM_ITERATIONS).is_err());
    assert!(ScramCredential::new("bob", "", DEFAULT_SCRAM_ITERATIONS).is_err());
    assert!(ScramCredential::new("bob", "pw", 100).is_err());
}
