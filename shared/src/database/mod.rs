//! Database connection management
//!
//! Provides connection pools và utilities for all database types.

mod grpc_pool;

pub mod bigquery;
pub mod clickhouse;
pub mod influxdb;
pub mod qdrant;
pub mod quickwit;
pub mod redis;
pub mod scylladb;

// Re-export commonly used types (wildcard per submodule)
pub use bigquery::*;
pub use clickhouse::*;
pub use influxdb::*;
pub use qdrant::*;
pub use quickwit::*;
pub use redis::*;
pub use scylladb::*;

use std::sync::Arc;

/// Database wrapper combining multiple database connections
///
/// This is the main database type used by all services.
/// It provides access to ScyllaDB and Redis pools.
pub struct Database {
    scylladb: Arc<ScyllaDBPool>,
    redis: Option<Arc<RedisPool>>,
}

impl Database {
    /// Create new Database instance với ScyllaDB
    ///
    /// # Arguments
    /// * `nodes` - ScyllaDB nodes (format: "node1:9042,node2:9042")
    /// * `keyspace` - ScyllaDB keyspace name
    ///
    /// # Example
    /// ```no_run
    /// use usc_platform_shared::database::Database;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let db = Database::new("scylladb:9042", "usc_keyspace").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn new(
        nodes: &str,
        keyspace: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let hosts: Vec<&str> = nodes.split(',').map(|s| s.trim()).collect();
        let scylladb = Arc::new(ScyllaDBPool::with_keyspace(&hosts, keyspace).await?);

        Ok(Database {
            scylladb,
            redis: None,
        })
    }

    /// Create new Database instance với ScyllaDB và Redis
    ///
    /// # Arguments
    /// * `nodes` - ScyllaDB nodes (format: "node1:9042,node2:9042")
    /// * `keyspace` - ScyllaDB keyspace name
    /// * `redis_url` - Redis connection URL (format: "redis://host:port" or "redis://:password@host:port")
    ///
    /// # Example
    /// ```no_run
    /// use usc_platform_shared::database::Database;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let db = Database::with_redis(
    ///     "scylladb:9042",
    ///     "usc_keyspace",
    ///     "redis://localhost:6379"
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn with_redis(
        nodes: &str,
        keyspace: &str,
        redis_url: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let hosts: Vec<&str> = nodes.split(',').map(|s| s.trim()).collect();
        let scylladb = Arc::new(ScyllaDBPool::with_keyspace(&hosts, keyspace).await?);

        // Create Redis pool from URL
        let redis = match RedisPool::from_url(redis_url).await {
            Ok(pool) => Some(Arc::new(pool)),
            Err(e) => {
                tracing::warn!("Failed to connect to Redis: {}", e);
                None
            }
        };

        Ok(Database { scylladb, redis })
    }

    /// Get ScyllaDB pool reference
    pub fn scylladb(&self) -> &Arc<ScyllaDBPool> {
        &self.scylladb
    }

    /// Get Redis pool reference (if available)
    pub fn redis(&self) -> Option<&Arc<RedisPool>> {
        self.redis.as_ref()
    }

    /// Health check for all databases
    pub async fn health_check(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Check ScyllaDB
        self.scylladb.health_check().await?;

        // Check Redis if available
        if let Some(redis) = &self.redis {
            redis.health_check().await?;
        }

        Ok(())
    }
}
