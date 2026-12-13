use std::fs;
use std::path::{Path, PathBuf};

use crate::AuthError;

/// Filename of the PEM-encoded CA certificate.
pub const CA_CERT_FILENAME: &str = "ca.crt";
/// Filename of the PEM-encoded CA private key.
pub const CA_KEY_FILENAME: &str = "ca.key";
/// Filename of the PEM-encoded broker certificate chain.
pub const BROKER_CERT_FILENAME: &str = "broker.crt";
/// Filename of the PEM-encoded broker private key.
pub const BROKER_KEY_FILENAME: &str = "broker.key";
/// Filename of the combined PEM keystore (`broker.crt` + `broker.key`) for Kafka PEM SSL.
pub const BROKER_PEM_FILENAME: &str = "broker.pem";

/// Generated CA and broker X.509 PEM certificates and private keys for SASL_SSL.
///
/// # Example
/// ```
/// use std::path::Path;
/// use ksmith_auth::CertBundle;
///
/// assert!(CertBundle::ca_cert_path(Path::new("./certs")).ends_with("ca.crt"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertBundle {
    /// PEM-encoded cluster CA certificate.
    pub ca_cert_pem: String,
    /// PEM-encoded cluster CA private key.
    pub ca_key_pem: String,
    /// PEM-encoded broker leaf certificate.
    pub broker_cert_pem: String,
    /// PEM-encoded broker private key.
    pub broker_key_pem: String,
}

impl CertBundle {
    /// Returns the expected CA certificate file path inside `cert_dir`.
    ///
    /// - `cert_dir`: directory containing generated TLS artifacts.
    pub fn ca_cert_path(cert_dir: &Path) -> PathBuf {
        cert_dir.join(CA_CERT_FILENAME)
    }

    /// Returns the expected broker certificate file path inside `cert_dir`.
    ///
    /// - `cert_dir`: directory containing generated TLS artifacts.
    pub fn broker_cert_path(cert_dir: &Path) -> PathBuf {
        cert_dir.join(BROKER_CERT_FILENAME)
    }

    /// Returns the expected broker private key file path inside `cert_dir`.
    ///
    /// - `cert_dir`: directory containing generated TLS artifacts.
    pub fn broker_key_path(cert_dir: &Path) -> PathBuf {
        cert_dir.join(BROKER_KEY_FILENAME)
    }

    /// Returns the expected combined PEM keystore path (`broker.pem`) inside `cert_dir`.
    ///
    /// - `cert_dir`: directory containing generated TLS artifacts.
    pub fn broker_pem_path(cert_dir: &Path) -> PathBuf {
        cert_dir.join(BROKER_PEM_FILENAME)
    }

    /// Writes CA and broker certificates and keys to `cert_dir`, restricting private key permissions to `0600`.
    ///
    /// - `cert_dir`: target directory (created if missing).
    ///
    /// # Example
    /// ```no_run
    /// use std::path::Path;
    /// use ksmith_auth::generate_cluster_certs;
    /// use ksmith_config::ClusterConfig;
    ///
    /// let config = ClusterConfig::default_single_node("demo");
    /// let bundle = generate_cluster_certs(&config).unwrap();
    /// bundle.write_to_dir(Path::new("./certs")).unwrap();
    /// ```
    pub fn write_to_dir(&self, cert_dir: &Path) -> Result<(), AuthError> {
        fs::create_dir_all(cert_dir).map_err(|source| AuthError::Io {
            path: cert_dir.to_path_buf(),
            source,
        })?;

        write_file_with_mode(&Self::ca_cert_path(cert_dir), &self.ca_cert_pem, 0o644)?;
        write_file_with_mode(&cert_dir.join(CA_KEY_FILENAME), &self.ca_key_pem, 0o600)?;
        write_file_with_mode(&Self::broker_cert_path(cert_dir), &self.broker_cert_pem, 0o644)?;
        write_file_with_mode(&Self::broker_key_path(cert_dir), &self.broker_key_pem, 0o600)?;

        let combined_pem = format!("{}{}", self.broker_key_pem, self.broker_cert_pem);
        write_file_with_mode(&Self::broker_pem_path(cert_dir), &combined_pem, 0o600)?;

        Ok(())
    }
}

fn write_file_with_mode(path: &Path, contents: &str, mode: u32) -> Result<(), AuthError> {
    fs::write(path, contents).map_err(|source| AuthError::Io {
        path: path.to_path_buf(),
        source,
    })?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let perms = fs::Permissions::from_mode(mode);
        fs::set_permissions(path, perms).map_err(|source| AuthError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    }

    #[cfg(not(unix))]
    let _ = mode;

    Ok(())
}
