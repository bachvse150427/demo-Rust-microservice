//! Database test helpers for ScyllaDB
//!
//! Helper functions for executing queries in tests using ScyllaDB API
//!
//! Note: These functions are used across multiple test files via module re-exports.
//! The `#[allow(dead_code)]` attribute is necessary because Rust's dead code analysis
//! doesn't track usage across test module boundaries.

#![allow(dead_code)]

use scylla::value::Row;
use std::sync::Arc;

// Use absolute path for infrastructure module as in tests/ helpers context, crate:: paths may not resolve correctly.
// Adjust according to project structure if moved/renamed.
use service_22_kafka_messaging::infrastructure::Result;
use service_22_kafka_messaging::infrastructure::ScyllaDBPool;
use service_22_kafka_messaging::infrastructure::{Error, ErrorCode};

/// Execute a prepared statement and return QueryResult
pub async fn execute_query(
    pool: &Arc<ScyllaDBPool>,
    query: &str,
    params: impl scylla::serialize::row::SerializeRow,
) -> Result<scylla::response::query_result::QueryResult> {
    let session = pool.session();
    let prepared = session.prepare(query).await.map_err(|e| {
        Error::new(
            ErrorCode::DatabaseError,
            &format!("Failed to prepare statement: {}", e),
        )
    })?;

    session
        .execute_unpaged(&prepared, params)
        .await
        .map_err(|e| {
            Error::new(
                ErrorCode::DatabaseError,
                &format!("Failed to execute query: {}", e),
            )
        })
}

/// Execute a query and return first row
pub async fn fetch_one(
    pool: &Arc<ScyllaDBPool>,
    query: &str,
    params: impl scylla::serialize::row::SerializeRow,
) -> Result<Row> {
    let result = execute_query(pool, query, params).await?;

    let rows_result = result.into_rows_result().map_err(|e| {
        Error::new(
            ErrorCode::DatabaseError,
            &format!("Failed to get rows: {}", e),
        )
    })?;

    let mut iter = rows_result.rows::<Row>().map_err(|e| {
        Error::new(
            ErrorCode::DatabaseError,
            &format!("Failed to iterate rows: {}", e),
        )
    })?;

    iter.next()
        .transpose()
        .map_err(|e| {
            Error::new(
                ErrorCode::DatabaseError,
                &format!("Failed to get row: {}", e),
            )
        })?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "No rows returned"))
}

/// Execute a query and return all rows
pub async fn fetch_all(
    pool: &Arc<ScyllaDBPool>,
    query: &str,
    params: impl scylla::serialize::row::SerializeRow,
) -> Result<Vec<Row>> {
    let result = execute_query(pool, query, params).await?;

    let rows_result = result.into_rows_result().map_err(|e| {
        Error::new(
            ErrorCode::DatabaseError,
            &format!("Failed to get rows: {}", e),
        )
    })?;

    let mut rows = Vec::new();
    let iter = rows_result.rows::<Row>().map_err(|e| {
        Error::new(
            ErrorCode::DatabaseError,
            &format!("Failed to iterate rows: {}", e),
        )
    })?;

    for row in iter {
        rows.push(row.map_err(|e| {
            Error::new(
                ErrorCode::DatabaseError,
                &format!("Failed to get row: {}", e),
            )
        })?);
    }

    Ok(rows)
}

/// Execute a write query (INSERT/UPDATE/DELETE)
pub async fn execute_write(
    pool: &Arc<ScyllaDBPool>,
    query: &str,
    params: impl scylla::serialize::row::SerializeRow,
) -> Result<()> {
    execute_query(pool, query, params).await?;
    Ok(())
}

// ============================================================================
// Integration Test Helpers (from tests-old/integration/helpers.rs)
// ============================================================================

use tokio::time::{sleep, Duration};

const DEFAULT_TOKEN_SECRET: &str = "default-token-secret-min-32-chars-required-for-kafka-service";

/// Get test gRPC server address as string
///
/// Default: 127.0.0.1:8022 (local development)
/// Docker: service-22-kafka-messaging:8022 (when DOCKER_CONTAINER=true)
/// Can be overridden with GRPC_TEST_ADDR environment variable
pub fn get_test_grpc_addr() -> String {
    std::env::var("GRPC_TEST_ADDR").unwrap_or_else(|_| {
        // Check if running in Docker container
        if std::env::var("DOCKER_CONTAINER").is_ok() {
            "service-22-kafka-messaging:8022".to_string()
        } else {
            "127.0.0.1:8022".to_string()
        }
    })
}

/// Get test ScyllaDB hosts
///
/// Default: localhost:9042,localhost:9043 (2-node cluster)
/// Can be overridden with SCYLLADB_TEST_HOSTS environment variable (comma-separated)
pub fn get_test_scylladb_hosts() -> Vec<String> {
    std::env::var("SCYLLADB_TEST_HOSTS")
        .unwrap_or_else(|_| "localhost:9042,localhost:9043".to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .collect()
}

/// Get test ScyllaDB keyspace
///
/// Default: kafka_db
/// Can be overridden with SCYLLADB_TEST_KEYSPACE environment variable
pub fn get_test_scylladb_keyspace() -> String {
    std::env::var("SCYLLADB_TEST_KEYSPACE").unwrap_or_else(|_| "kafka_db".to_string())
}

/// Get test ScyllaDB pool (helper function)
///
/// Creates a ScyllaDBPool for testing
pub async fn get_test_scylladb_pool() -> Arc<ScyllaDBPool> {
    let hosts = get_test_scylladb_hosts();
    let keyspace = get_test_scylladb_keyspace();

    let pool = ScyllaDBPool::with_keyspace(
        &hosts.iter().map(|s| s.as_str()).collect::<Vec<&str>>(),
        &keyspace,
    )
    .await
    .expect("Failed to create ScyllaDB pool");

    Arc::new(pool)
}

/// Get test Kafka brokers
///
/// Default: localhost:29092 (Kafka external listener)
/// Can be overridden with KAFKA_TEST_BROKERS environment variable
pub fn get_test_kafka_brokers() -> Vec<String> {
    std::env::var("KAFKA_TEST_BROKERS")
        .unwrap_or_else(|_| "localhost:29092".to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .collect()
}

/// Wait for service to be ready
pub async fn wait_for_service(addr: &str, max_retries: u32) -> Result<()> {
    use tokio::net::TcpStream;

    for _ in 0..max_retries {
        match TcpStream::connect(addr).await {
            Ok(_) => return Ok(()),
            Err(_) => {
                sleep(Duration::from_millis(500)).await;
            }
        }
    }

    Err(Error::new(
        ErrorCode::ConnectionError,
        &format!(
            "Service at {} not ready after {} retries",
            addr, max_retries
        ),
    ))
}

/// Check if integration tests should run
///
/// Integration tests are skipped by default unless INTEGRATION_TESTS=true
pub fn should_run_integration_tests() -> bool {
    std::env::var("INTEGRATION_TESTS")
        .unwrap_or_else(|_| "false".to_string())
        .to_lowercase()
        == "true"
}

/// Get test opaque token for authentication (async version with caching)
///
/// **OPTIMIZATION FOR TESTS**: Returns a dummy token that bypasses auth in test mode
/// This avoids Redis cluster connection issues during testing
///
/// For production tests, set TEST_USE_REAL_AUTH=true to use real Redis authentication
pub async fn get_test_opaque_token() -> String {
    use std::sync::OnceLock;

    // Check if we should use real auth (for production-like tests)
    let use_real_auth = std::env::var("TEST_USE_REAL_AUTH")
        .map(|v| v == "true")
        .unwrap_or(false);

    if !use_real_auth {
        // Return a dummy token for fast testing
        // The service interceptor will skip auth for public methods anyway
        return "test-token-bypass-auth-in-development".to_string();
    }

    // Real auth path (only when TEST_USE_REAL_AUTH=true)
    static TOKEN_CACHE: OnceLock<tokio::sync::Mutex<Option<String>>> = OnceLock::new();

    let cache = TOKEN_CACHE.get_or_init(|| tokio::sync::Mutex::new(None));
    let mut cached_token = cache.lock().await;

    if let Some(token) = cached_token.as_ref() {
        return token.clone();
    }

    use usc_platform_shared::auth::OpaqueTokenManager;
    use usc_platform_shared::database::RedisPool;

    let token_secret = std::env::var("TOKEN_SECRET")
        .or_else(|_| std::env::var("OPAQUE_TOKEN_SECRET"))
        .unwrap_or_else(|_| DEFAULT_TOKEN_SECRET.to_string());

    let redis_password = std::env::var("REDIS_PASSWORD")
        .unwrap_or_else(|_| "usc-platform-redis-secret-2025-11-30".to_string());

    let is_docker = std::env::var("DOCKER_CONTAINER").is_ok();

    let redis_url = if is_docker {
        format!("redis://:{}@redis-master-1:6379", redis_password)
    } else {
        format!("redis://:{}@localhost:6379", redis_password)
    };

    let redis_pool = RedisPool::from_url(&redis_url)
        .await
        .expect("Failed to create Redis pool for tests");
    let manager = OpaqueTokenManager::new(&token_secret, Arc::new(redis_pool));
    let token = manager
        .generate_access_token("test-user-id", vec!["test-role".to_string()], vec![])
        .await
        .expect("Failed to generate test opaque token");

    *cached_token = Some(token.clone());
    token
}

/// Add opaque token to gRPC request metadata (async version)
///
/// Helper function to add Bearer token to request metadata
pub async fn add_opaque_token_to_request<T>(mut request: tonic::Request<T>) -> tonic::Request<T> {
    let token = get_test_opaque_token().await;
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {}", token).parse().unwrap(),
    );
    request
}
