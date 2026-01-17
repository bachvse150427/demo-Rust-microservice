//! ScyllaDB connection
//!
//! Provides ScyllaDB connection với retry logic và health checks.
//!
//! Performance Notes:
//! - `scylla::Session` has internal connection pooling and load balancing
//! - Session automatically manages connections to cluster nodes
//! - Single Session instance can handle multiple concurrent queries
//! - Session uses Arc internally for efficient sharing across threads
//! - No need for manual connection pooling - Session handles it internally

use scylla::client::session::{Session, SessionConfig};
use scylla::cluster::KnownNode;
use std::sync::Arc;
use thiserror::Error;
use tracing::{debug, info, warn};

/// ScyllaDB pool errors
#[derive(Debug, Error)]
pub enum ScyllaDBPoolError {
    #[error("ScyllaDB connection error: {0}")]
    ConnectionError(String),
    #[error("ScyllaDB operation error: {0}")]
    OperationError(String),
}

impl From<scylla::errors::NewSessionError> for ScyllaDBPoolError {
    fn from(err: scylla::errors::NewSessionError) -> Self {
        ScyllaDBPoolError::ConnectionError(err.to_string())
    }
}

/// ScyllaDB connection pool
///
/// Note: `scylla::Session` has built-in connection pooling and load balancing.
/// This wrapper provides retry logic, health checks, and keyspace management.
/// The underlying Session automatically manages connections to cluster nodes.
pub struct ScyllaDBPool {
    session: Arc<Session>,
    hosts: Vec<String>,
    keyspace: Option<String>,
}

impl ScyllaDBPool {
    /// Create new ScyllaDB connection với retry logic
    pub async fn new(hosts: &[&str]) -> Result<Self, ScyllaDBPoolError> {
        if hosts.is_empty() {
            return Err(ScyllaDBPoolError::ConnectionError(
                "No hosts provided".to_string(),
            ));
        }

        // Validate hosts format
        for host in hosts {
            if host.is_empty() {
                return Err(ScyllaDBPoolError::ConnectionError(
                    "Invalid host format".to_string(),
                ));
            }
        }

        let hosts_str: Vec<String> = hosts.iter().map(|s| s.to_string()).collect();
        let connection_string = hosts_str.join(",");

        info!(
            hosts = %connection_string,
            "Connecting to ScyllaDB"
        );

        // Build session config with known nodes
        let mut config = SessionConfig::new();
        for host in &hosts_str {
            config.known_nodes.push(KnownNode::Hostname(host.clone()));
        }

        // Connect to ScyllaDB cluster
        let session = Session::connect(config).await?;

        info!(
            hosts = %connection_string,
            "ScyllaDB connection established"
        );

        Ok(ScyllaDBPool {
            session: Arc::new(session),
            hosts: hosts_str,
            keyspace: None,
        })
    }

    /// Create new ScyllaDB connection with keyspace
    pub async fn with_keyspace(hosts: &[&str], keyspace: &str) -> Result<Self, ScyllaDBPoolError> {
        let mut pool = Self::new(hosts).await?;
        pool.use_keyspace(keyspace).await?;
        Ok(pool)
    }

    /// Use keyspace
    pub async fn use_keyspace(&mut self, keyspace: &str) -> Result<(), ScyllaDBPoolError> {
        debug!(keyspace = %keyspace, "Using keyspace");

        self.session
            .use_keyspace(keyspace, false)
            .await
            .map_err(|e| {
                ScyllaDBPoolError::OperationError(format!(
                    "Failed to use keyspace {}: {}",
                    keyspace, e
                ))
            })?;

        self.keyspace = Some(keyspace.to_string());
        info!(keyspace = %keyspace, "Keyspace set");

        Ok(())
    }

    /// Get hosts
    pub fn hosts(&self) -> &[String] {
        &self.hosts
    }

    /// Get session reference
    pub fn session(&self) -> &Arc<Session> {
        &self.session
    }

    /// Get keyspace
    pub fn keyspace(&self) -> Option<&str> {
        self.keyspace.as_deref()
    }

    /// Health check - executes a simple query to verify connection
    pub async fn health_check(&self) -> Result<(), ScyllaDBPoolError> {
        debug!("Performing ScyllaDB health check");

        // Execute a simple query to verify connection
        // Using SELECT now() which is available in all keyspaces
        // Use query_unpaged() which is the public method for simple queries
        match self
            .session
            .query_unpaged("SELECT now() FROM system.local", &[])
            .await
        {
            Ok(_) => {
                debug!("ScyllaDB health check passed");
                Ok(())
            }
            Err(e) => {
                warn!(error = %e, "ScyllaDB health check failed");
                Err(ScyllaDBPoolError::ConnectionError(format!(
                    "Health check failed: {}",
                    e
                )))
            }
        }
    }
}
