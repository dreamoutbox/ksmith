use rand::Rng;

use crate::AuthError;

/// Default PBKDF2 iteration count for SCRAM-SHA-512 credentials.
pub const DEFAULT_SCRAM_ITERATIONS: i32 = 4096;

/// Default byte length of generated SCRAM salts.
pub const SCRAM_SALT_LEN: usize = 32;

const PASSWORD_ALPHABET: &[u8] =
    b"ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789-_";

/// SASL/SCRAM-SHA-512 credential payload for Kafka user provisioning.
///
/// # Example
/// ```
/// use ksmith_auth::{DEFAULT_SCRAM_ITERATIONS, ScramCredential};
///
/// let cred = ScramCredential::new("alice", "s3cret", DEFAULT_SCRAM_ITERATIONS).unwrap();
/// assert_eq!(
///     cred.format_storage_scram_arg(),
///     "SCRAM-SHA-512=[name=alice,password=s3cret]"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScramCredential {
    /// SASL username.
    pub username: String,
    /// Raw SASL password (never persisted to `ksmith.toml`).
    pub password: String,
    /// SCRAM iteration count (minimum 4096 recommended by RFC 7677).
    pub iterations: i32,
}

impl ScramCredential {
    /// Validates and constructs a [`ScramCredential`].
    ///
    /// - `username`: non-empty SASL username.
    /// - `password`: non-empty password string.
    /// - `iterations`: positive PBKDF2 iteration count.
    pub fn new(
        username: impl Into<String>,
        password: impl Into<String>,
        iterations: i32,
    ) -> Result<Self, AuthError> {
        let username = username.into();
        let password = password.into();

        if username.trim().is_empty() {
            return Err(AuthError::InvalidInput(
                "SCRAM username must not be empty".to_string(),
            ));
        }
        if password.is_empty() {
            return Err(AuthError::InvalidInput(
                "SCRAM password must not be empty".to_string(),
            ));
        }
        if iterations < DEFAULT_SCRAM_ITERATIONS {
            return Err(AuthError::InvalidInput(format!(
                "SCRAM iterations must be at least {DEFAULT_SCRAM_ITERATIONS}, got {iterations}"
            )));
        }

        Ok(Self {
            username,
            password,
            iterations,
        })
    }

    /// Formats this credential as a `kafka-storage.sh format --add-scram` argument value.
    pub fn format_storage_scram_arg(&self) -> String {
        format!(
            "SCRAM-SHA-512=[name={},password={}]",
            self.username, self.password
        )
    }
}

/// Generates a random URL-safe alphanumeric password of `length` characters.
///
/// - `length`: desired character length (clamped to at least 16 characters if smaller).
///
/// # Example
/// ```
/// use ksmith_auth::generate_password;
///
/// let pw = generate_password(24);
/// assert_eq!(pw.len(), 24);
/// ```
pub fn generate_password(length: usize) -> String {
    let target_len = length.max(16);
    let mut rng = rand::rng();
    let mut out = String::with_capacity(target_len);

    for _ in 0..target_len {
        let idx = rng.random_range(0..PASSWORD_ALPHABET.len());
        out.push(PASSWORD_ALPHABET[idx] as char);
    }

    out
}

/// Generates a cryptographically random 32-byte SCRAM salt.
pub fn generate_salt() -> [u8; SCRAM_SALT_LEN] {
    let mut salt = [0u8; SCRAM_SALT_LEN];
    rand::rng().fill(&mut salt);
    salt
}
