//! SASL_SSL TLS certificate generation and SCRAM-SHA-512 credential provisioning.

mod auth_error;
mod cert_bundle;
mod cert_generator;
mod client_config_builder;
mod scram_admin;
mod scram_credential;

pub use auth_error::AuthError;
pub use cert_bundle::{
    BROKER_CERT_FILENAME, BROKER_KEY_FILENAME, BROKER_PEM_FILENAME, CA_CERT_FILENAME,
    CA_KEY_FILENAME, CertBundle,
};
pub use cert_generator::generate_cluster_certs;
pub use client_config_builder::{
    SASL_PASSWORD_ENV, build_rdkafka_client_config, build_tail_properties, resolve_sasl_password,
};
pub use scram_admin::{delete_scram_user, list_scram_users, upsert_scram_user};
pub use scram_credential::{
    DEFAULT_SCRAM_ITERATIONS, SCRAM_SALT_LEN, ScramCredential, generate_password, generate_salt,
};
