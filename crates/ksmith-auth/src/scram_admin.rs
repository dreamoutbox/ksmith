use std::collections::BTreeSet;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::ptr;
use std::time::Duration;

use rdkafka::ClientConfig;
use rdkafka::admin::AdminClient;
use rdkafka::bindings;
use rdkafka::client::DefaultClientContext;
use rdkafka::types::RDKafkaErrorCode;

use crate::{AuthError, ScramCredential, generate_salt};

const ADMIN_TIMEOUT_MS: c_int = 10_000;
const POLL_TIMEOUT_MS: c_int = 15_000;

struct NativeQueue(*mut bindings::rd_kafka_queue_t);

impl NativeQueue {
    fn new(rk: *mut bindings::rd_kafka_t) -> Result<Self, AuthError> {
        let ptr = unsafe { bindings::rd_kafka_queue_new(rk) };
        if ptr.is_null() {
            return Err(AuthError::InvalidInput(
                "failed to allocate librdkafka admin queue".to_string(),
            ));
        }
        Ok(Self(ptr))
    }

    fn poll_event(&self, timeout_ms: c_int) -> Result<NativeEvent, AuthError> {
        let event_ptr = unsafe { bindings::rd_kafka_queue_poll(self.0, timeout_ms) };
        if event_ptr.is_null() {
            return Err(AuthError::BrokerError {
                user: String::new(),
                code: RDKafkaErrorCode::OperationTimedOut,
                message: "timed out waiting for SCRAM admin response".to_string(),
            });
        }
        Ok(NativeEvent(event_ptr))
    }
}

impl Drop for NativeQueue {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { bindings::rd_kafka_queue_destroy(self.0) };
        }
    }
}

struct NativeAdminOptions(*mut bindings::rd_kafka_AdminOptions_t);

impl NativeAdminOptions {
    fn new(
        rk: *mut bindings::rd_kafka_t,
        op: bindings::rd_kafka_admin_op_t,
    ) -> Result<Self, AuthError> {
        let ptr = unsafe { bindings::rd_kafka_AdminOptions_new(rk, op) };
        if ptr.is_null() {
            return Err(AuthError::InvalidInput(
                "failed to allocate librdkafka AdminOptions".to_string(),
            ));
        }
        let options = Self(ptr);
        let mut errstr = [0 as c_char; 256];
        let err = unsafe {
            bindings::rd_kafka_AdminOptions_set_request_timeout(
                options.0,
                ADMIN_TIMEOUT_MS,
                errstr.as_mut_ptr(),
                errstr.len(),
            )
        };
        if err != bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
            let msg = unsafe { CStr::from_ptr(errstr.as_ptr()) }
                .to_string_lossy()
                .into_owned();
            return Err(AuthError::InvalidInput(format!(
                "failed to set admin request timeout: {msg}"
            )));
        }
        Ok(options)
    }
}

impl Drop for NativeAdminOptions {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { bindings::rd_kafka_AdminOptions_destroy(self.0) };
        }
    }
}

struct NativeEvent(*mut bindings::rd_kafka_event_t);

impl Drop for NativeEvent {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { bindings::rd_kafka_event_destroy(self.0) };
        }
    }
}

struct NativeScramAlteration(*mut bindings::rd_kafka_UserScramCredentialAlteration_t);

impl Drop for NativeScramAlteration {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { bindings::rd_kafka_UserScramCredentialAlteration_destroy(self.0) };
        }
    }
}

/// Provisions or rotates a `SCRAM-SHA-512` credential on the Kafka cluster via `AdminClient`.
///
/// Uses librdkafka's `rd_kafka_AlterUserScramCredentials` with a random 32-byte salt.
///
/// - `client_config`: pre-configured `rdkafka::ClientConfig` pointing at the cluster.
/// - `username`: target SASL username to create or rotate.
/// - `password`: plaintext password (sent hashed/salted inside SCRAM upsertion).
/// - `iterations`: PBKDF2 iteration count (at least 4096).
///
/// # Example
/// ```no_run
/// # async fn example() -> Result<(), ksmith_auth::AuthError> {
/// use ksmith_auth::{DEFAULT_SCRAM_ITERATIONS, build_rdkafka_client_config, upsert_scram_user};
/// use ksmith_config::ClusterConfig;
///
/// let cluster = ClusterConfig::default_single_node("demo");
/// let cfg = build_rdkafka_client_config(&cluster, None, None)?;
/// upsert_scram_user(&cfg, "alice", "s3cret-password", DEFAULT_SCRAM_ITERATIONS).await?;
/// # Ok(())
/// # }
/// ```
pub async fn upsert_scram_user(
    client_config: &ClientConfig,
    username: &str,
    password: &str,
    iterations: i32,
) -> Result<(), AuthError> {
    let cred = ScramCredential::new(username, password, iterations)?;
    let cfg = client_config.clone();

    tokio::task::spawn_blocking(move || upsert_scram_user_sync(&cfg, &cred))
        .await
        .map_err(|err| AuthError::Join(err.to_string()))?
}

/// Deletes a `SCRAM-SHA-512` credential for `username` on the Kafka cluster.
///
/// - `client_config`: pre-configured `rdkafka::ClientConfig` pointing at the cluster.
/// - `username`: SASL username whose SCRAM-SHA-512 credential should be removed.
pub async fn delete_scram_user(client_config: &ClientConfig, username: &str) -> Result<(), AuthError> {
    if username.trim().is_empty() {
        return Err(AuthError::InvalidInput(
            "SCRAM username must not be empty".to_string(),
        ));
    }

    let user = username.to_string();
    let cfg = client_config.clone();

    tokio::task::spawn_blocking(move || delete_scram_user_sync(&cfg, &user))
        .await
        .map_err(|err| AuthError::Join(err.to_string()))?
}

/// Lists all usernames with configured SCRAM credentials on the Kafka cluster.
///
/// Only usernames are returned; secrets and salted keys are never exposed.
///
/// - `client_config`: pre-configured `rdkafka::ClientConfig` pointing at the cluster.
pub async fn list_scram_users(client_config: &ClientConfig) -> Result<Vec<String>, AuthError> {
    let cfg = client_config.clone();

    tokio::task::spawn_blocking(move || list_scram_users_sync(&cfg))
        .await
        .map_err(|err| AuthError::Join(err.to_string()))?
}

fn create_admin_client(
    client_config: &ClientConfig,
) -> Result<AdminClient<DefaultClientContext>, AuthError> {
    let admin: AdminClient<DefaultClientContext> = client_config.create()?;
    Ok(admin)
}

fn upsert_scram_user_sync(
    client_config: &ClientConfig,
    cred: &ScramCredential,
) -> Result<(), AuthError> {
    let admin = create_admin_client(client_config)?;
    let rk = admin.inner().native_ptr();
    let user_c = CString::new(cred.username.as_str())
        .map_err(|_| AuthError::InvalidInput("username contains interior NUL".to_string()))?;
    let salt = generate_salt();
    let password_bytes = cred.password.as_bytes();

    let alteration_ptr = unsafe {
        bindings::rd_kafka_UserScramCredentialUpsertion_new(
            user_c.as_ptr(),
            bindings::rd_kafka_ScramMechanism_t::RD_KAFKA_SCRAM_MECHANISM_SHA_512,
            cred.iterations,
            password_bytes.as_ptr(),
            password_bytes.len(),
            salt.as_ptr(),
            salt.len(),
        )
    };
    if alteration_ptr.is_null() {
        return Err(AuthError::InvalidInput(
            "failed to create librdkafka SCRAM upsertion".to_string(),
        ));
    }

    tracing::debug!(user = %cred.username, "upserting SCRAM-SHA-512 credential");
    let alteration = NativeScramAlteration(alteration_ptr);
    execute_alter_scram(rk, &alteration, &cred.username)
}

fn delete_scram_user_sync(client_config: &ClientConfig, username: &str) -> Result<(), AuthError> {
    let admin = create_admin_client(client_config)?;
    let rk = admin.inner().native_ptr();
    let user_c = CString::new(username)
        .map_err(|_| AuthError::InvalidInput("username contains interior NUL".to_string()))?;

    let alteration_ptr = unsafe {
        bindings::rd_kafka_UserScramCredentialDeletion_new(
            user_c.as_ptr(),
            bindings::rd_kafka_ScramMechanism_t::RD_KAFKA_SCRAM_MECHANISM_SHA_512,
        )
    };
    if alteration_ptr.is_null() {
        return Err(AuthError::InvalidInput(
            "failed to create librdkafka SCRAM deletion".to_string(),
        ));
    }

    let alteration = NativeScramAlteration(alteration_ptr);
    execute_alter_scram(rk, &alteration, username)
}

fn execute_alter_scram(
    rk: *mut bindings::rd_kafka_t,
    alteration: &NativeScramAlteration,
    username: &str,
) -> Result<(), AuthError> {
    let queue = NativeQueue::new(rk)?;
    let options = NativeAdminOptions::new(
        rk,
        bindings::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_ALTERUSERSCRAMCREDENTIALS,
    )?;

    let mut ptrs = [alteration.0];
    unsafe {
        bindings::rd_kafka_AlterUserScramCredentials(
            rk,
            ptrs.as_mut_ptr(),
            ptrs.len(),
            options.0,
            queue.0,
        );
    }

    let event = queue.poll_event(POLL_TIMEOUT_MS)?;
    check_event_error(&event, username)?;

    let result = unsafe { bindings::rd_kafka_event_AlterUserScramCredentials_result(event.0) };
    if result.is_null() {
        return Err(AuthError::BrokerError {
            user: username.to_string(),
            code: RDKafkaErrorCode::Unknown,
            message: "empty AlterUserScramCredentials result".to_string(),
        });
    }

    let mut count: usize = 0;
    let responses = unsafe {
        bindings::rd_kafka_AlterUserScramCredentials_result_responses(result, &mut count)
    };
    if responses.is_null() || count == 0 {
        return Ok(());
    }

    let slice = unsafe { std::slice::from_raw_parts(responses, count) };
    for &response in slice {
        if response.is_null() {
            continue;
        }
        let err =
            unsafe { bindings::rd_kafka_AlterUserScramCredentials_result_response_error(response) };
        if let Some((code, message)) = read_rd_error(err) {
            let resp_user = unsafe {
                read_cstr_opt(bindings::rd_kafka_AlterUserScramCredentials_result_response_user(
                    response,
                ))
            }
            .unwrap_or_else(|| username.to_string());
            return Err(AuthError::BrokerError {
                user: resp_user,
                code,
                message,
            });
        }
    }

    Ok(())
}

fn list_scram_users_sync(client_config: &ClientConfig) -> Result<Vec<String>, AuthError> {
    let admin = create_admin_client(client_config)?;
    let rk = admin.inner().native_ptr();
    let queue = NativeQueue::new(rk)?;
    let options = NativeAdminOptions::new(
        rk,
        bindings::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBEUSERSCRAMCREDENTIALS,
    )?;

    unsafe {
        bindings::rd_kafka_DescribeUserScramCredentials(
            rk,
            ptr::null_mut(),
            0,
            options.0,
            queue.0,
        );
    }

    let event = queue.poll_event(POLL_TIMEOUT_MS)?;
    check_event_error(&event, "*")?;

    let result =
        unsafe { bindings::rd_kafka_event_DescribeUserScramCredentials_result(event.0) };
    if result.is_null() {
        return Err(AuthError::BrokerError {
            user: "*".to_string(),
            code: RDKafkaErrorCode::Unknown,
            message: "empty DescribeUserScramCredentials result".to_string(),
        });
    }

    let mut count: usize = 0;
    let descriptions = unsafe {
        bindings::rd_kafka_DescribeUserScramCredentials_result_descriptions(result, &mut count)
    };
    if descriptions.is_null() || count == 0 {
        return Ok(Vec::new());
    }

    let slice = unsafe { std::slice::from_raw_parts(descriptions, count) };
    let mut users = BTreeSet::new();
    for &desc in slice {
        if desc.is_null() {
            continue;
        }
        let user = unsafe {
            read_cstr_opt(bindings::rd_kafka_UserScramCredentialsDescription_user(desc))
        };
        let err = unsafe { bindings::rd_kafka_UserScramCredentialsDescription_error(desc) };
        if let Some((code, message)) = read_rd_error(err) {
            return Err(AuthError::BrokerError {
                user: user.unwrap_or_else(|| "*".to_string()),
                code,
                message,
            });
        }
        if let Some(name) = user {
            users.insert(name);
        }
    }

    let _keep_alive = Duration::from_millis(0);
    Ok(users.into_iter().collect())
}

fn check_event_error(event: &NativeEvent, username: &str) -> Result<(), AuthError> {
    let err_code = unsafe { bindings::rd_kafka_event_error(event.0) };
    if err_code == bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
        return Ok(());
    }

    let msg = unsafe { read_cstr_opt(bindings::rd_kafka_event_error_string(event.0)) }
        .unwrap_or_else(|| "librdkafka admin request failed".to_string());
    Err(AuthError::BrokerError {
        user: username.to_string(),
        code: RDKafkaErrorCode::from(err_code),
        message: msg,
    })
}

fn read_rd_error(err: *const bindings::rd_kafka_error_t) -> Option<(RDKafkaErrorCode, String)> {
    if err.is_null() {
        return None;
    }

    let raw_code = unsafe { bindings::rd_kafka_error_code(err) };
    if raw_code == bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
        return None;
    }

    let message = unsafe { read_cstr_opt(bindings::rd_kafka_error_string(err)) }
        .unwrap_or_else(|| "unknown broker SCRAM error".to_string());
    Some((RDKafkaErrorCode::from(raw_code), message))
}

unsafe fn read_cstr_opt(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    Some(unsafe { CStr::from_ptr(ptr) }.to_string_lossy().into_owned())
}
