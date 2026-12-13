use ksmith_dev_examples::KafkaEnvConfig;

#[test]
fn defaults_without_env_vars() {
    let config = KafkaEnvConfig::from_lookup(|_| None).expect("default config should succeed");
    assert_eq!(config.bootstrap_servers, "localhost:9092");
    assert_eq!(config.topic, "dev-events");
    assert!(config.security_properties().is_empty());
    assert_eq!(
        config.rdkafka_properties(),
        vec![("bootstrap.servers", "localhost:9092".to_string())]
    );
}

#[test]
fn sasl_ssl_properties_when_configured() {
    let config = KafkaEnvConfig::from_lookup(|key| match key {
        "BOOTSTRAP_SERVERS" => Some("broker:9092".to_string()),
        "KAFKA_TOPIC" => Some("audit".to_string()),
        "KAFKA_CA_CERT" => Some("./certs/ca.crt".to_string()),
        "KAFKA_SASL_USERNAME" => Some("alice".to_string()),
        "KAFKA_SASL_PASSWORD" => Some("secret".to_string()),
        _ => None,
    })
    .expect("complete SASL_SSL config should succeed");

    assert_eq!(
        config.rdkafka_properties(),
        vec![
            ("bootstrap.servers", "broker:9092".to_string()),
            ("security.protocol", "SASL_SSL".to_string()),
            ("sasl.mechanisms", "SCRAM-SHA-512".to_string()),
            ("sasl.username", "alice".to_string()),
            ("sasl.password", "secret".to_string()),
            ("ssl.ca.location", "./certs/ca.crt".to_string()),
        ]
    );
}

#[test]
fn partial_sasl_credentials_are_rejected() {
    let err = KafkaEnvConfig::from_lookup(|key| match key {
        "KAFKA_SASL_USERNAME" => Some("alice".to_string()),
        _ => None,
    })
    .expect_err("username without password must fail");

    assert!(err.to_string().contains("KAFKA_SASL_USERNAME"));
}
