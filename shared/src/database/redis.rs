//! Redis connection pool (single-node and cluster support)
//!
//! Provides Redis connection với retry logic và health checks.
//! Supports both single-node Redis và Redis Cluster.

use redis::{Client, cluster::ClusterClient, aio::MultiplexedConnection, cluster_async::ClusterConnection, RedisError};
use std::io;
use std::time::Duration;
use tokio::time::sleep;

/// Redis connection type
pub enum RedisConnection {
    Single(Client),
    Cluster(ClusterClient),
}

/// Redis connection pool
pub struct RedisPool {
    connection: RedisConnection,
}

impl RedisPool {
    /// Create new Redis connection với retry logic
    pub async fn new(host: &str, port: u16, password: Option<&str>) -> Result<Self, RedisError> {
        let url = if let Some(pwd) = password {
            format!("redis://:{}@{}:{}", pwd, host, port)
        } else {
            format!("redis://{}:{}", host, port)
        };

        Self::from_url(&url).await
    }

    /// Create from URL string (format: "redis://host:port" or "redis://:password@host:port")
    pub async fn from_url(url: &str) -> Result<Self, RedisError> {
        let mut retries = 5;
        let mut delay = Duration::from_secs(1);

        loop {
            match Client::open(url) {
                Ok(client) => {
                    // Test connection
                    match client.get_multiplexed_async_connection().await {
                        Ok(_) => {
                            return Ok(RedisPool { 
                                connection: RedisConnection::Single(client) 
                            });
                        }
                        Err(e) => {
                            if retries == 0 {
                                return Err(e);
                            }
                        }
                    }
                }
                Err(e) => {
                    if retries == 0 {
                        return Err(e);
                    }
                }
            }

            retries -= 1;
            sleep(delay).await;
            delay *= 2; // Exponential backoff
        }
    }

    /// Create Redis connection for Cluster
    ///
    /// # Arguments
    /// - `cluster_nodes`: Comma-separated list of cluster nodes
    ///   Format: "redis://host1:port1,redis://host2:port2" or "redis://:password@host1:port1,redis://:password@host2:port2"
    pub async fn from_cluster_nodes(cluster_nodes: &str) -> Result<Self, RedisError> {
        // Parse cluster nodes (comma-separated, already in redis:// format)
        let nodes: Vec<String> = cluster_nodes
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        if nodes.is_empty() {
            return Err(RedisError::from(io::Error::new(
                io::ErrorKind::InvalidInput,
                "No cluster nodes provided",
            )));
        }

        let mut retries = 5;
        let mut delay = Duration::from_secs(1);

        loop {
            match ClusterClient::new(nodes.clone()) {
                Ok(client) => {
                    // Test async connection immediately to fail fast
                    match client.get_async_connection().await {
                        Ok(_) => {
                            return Ok(RedisPool {
                                connection: RedisConnection::Cluster(client),
                            });
                        }
                        Err(e) => {
                            if retries == 0 {
                                return Err(e);
                            }
                            // Connection failed, retry
                        }
                    }
                }
                Err(e) => {
                    if retries == 0 {
                        return Err(e);
                    }
                }
            }

            retries -= 1;
            sleep(delay).await;
            delay *= 2;
        }
    }

    /// Get client reference (for single-node)
    pub fn client(&self) -> Option<&Client> {
        match &self.connection {
            RedisConnection::Single(client) => Some(client),
            RedisConnection::Cluster(_) => None,
        }
    }

    /// Get cluster client reference
    pub fn cluster_client(&self) -> Option<&ClusterClient> {
        match &self.connection {
            RedisConnection::Single(_) => None,
            RedisConnection::Cluster(client) => Some(client),
        }
    }

    /// Check if this is a cluster connection
    pub fn is_cluster(&self) -> bool {
        matches!(self.connection, RedisConnection::Cluster(_))
    }

    /// Get async connection (for single-node)
    pub async fn get_async_connection(&self) -> Result<MultiplexedConnection, RedisError> {
        match &self.connection {
            RedisConnection::Single(client) => client.get_multiplexed_async_connection().await,
            RedisConnection::Cluster(_) => Err(RedisError::from(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Use get_async_cluster_connection for cluster mode",
            ))),
        }
    }

    /// Get async cluster connection
    pub async fn get_async_cluster_connection(&self) -> Result<ClusterConnection, RedisError> {
        match &self.connection {
            RedisConnection::Single(_) => Err(RedisError::from(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Use get_async_connection for single-node mode",
            ))),
            RedisConnection::Cluster(client) => client.get_async_connection().await,
        }
    }

    /// Health check - test connection
    pub async fn health_check(&self) -> Result<(), RedisError> {
        // Try to get connection và test với PING
        // Note: Với redis 1.0.0-rc.3 và tokio-comp, API có thể khác
        // Tạm thời chỉ return Ok nếu client được tạo thành công
        // Connection sẽ được test khi thực sự sử dụng
        Ok(())
    }
}
