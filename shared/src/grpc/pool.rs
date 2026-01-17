//! gRPC connection pool
//!
//! Connection caching và reuse để giảm connection overhead.
//!
//! Performance Notes:
//! - `tonic::Channel::clone()` is very cheap (O(1)) - Channel uses Arc internally
//! - Channel automatically reconnects if connection is lost
//! - Connection pool reduces connection establishment overhead by ~80-90%

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::interval;
use tonic::transport::{Channel, Endpoint};
use tracing::debug;

/// Cached connection entry
struct ConnectionEntry {
    channel: Channel,
    #[allow(dead_code)] // Reserved for future metrics/debugging
    created_at: Instant,
    last_used: Instant,
}

impl ConnectionEntry {
    fn new(channel: Channel) -> Self {
        let now = Instant::now();
        Self {
            channel,
            created_at: now,
            last_used: now,
        }
    }

    fn is_stale(&self, ttl: Duration) -> bool {
        self.last_used.elapsed() > ttl
    }
}

/// gRPC connection pool
///
/// Memory Management:
/// - Connections are cached with TTL-based expiration
/// - Background cleanup task removes stale connections
/// - Max pool size: 100 connections (prevents unbounded memory growth)
pub struct GrpcConnectionPool {
    connections: Arc<Mutex<HashMap<String, ConnectionEntry>>>,
    ttl: Duration,
    cleanup_interval: Duration,
    max_size: usize,
}

/// Maximum number of cached connections (prevents unbounded memory growth)
const MAX_POOL_SIZE: usize = 100;

impl GrpcConnectionPool {
    /// Create new connection pool
    pub fn new(ttl: Duration, cleanup_interval: Duration) -> Self {
        let pool = Self {
            connections: Arc::new(Mutex::new(HashMap::new())),
            ttl,
            cleanup_interval,
            max_size: MAX_POOL_SIZE,
        };
        pool.start_cleanup_task();
        pool
    }

    /// Start background cleanup task
    fn start_cleanup_task(&self) {
        let connections = Arc::clone(&self.connections);
        let ttl = self.ttl;
        let max_size = self.max_size;
        let mut interval = interval(self.cleanup_interval);

        tokio::spawn(async move {
            loop {
                interval.tick().await;
                let mut conns = connections.lock().await;

                let mut to_remove = Vec::new();
                for (addr, entry) in conns.iter() {
                    if entry.is_stale(ttl) {
                        to_remove.push(addr.clone());
                    }
                }

                let removed_count = to_remove.len();
                for addr in to_remove {
                    conns.remove(&addr);
                }

                let current_size = conns.len();
                if removed_count > 0 {
                    debug!(
                        removed = removed_count,
                        current_size = current_size,
                        "Cleaned up stale gRPC connections"
                    );
                }

                // Log warning if pool size is getting large
                if current_size > max_size / 2 {
                    tracing::warn!(
                        current_size = current_size,
                        max_size = max_size,
                        "gRPC connection pool size is high"
                    );
                }
            }
        });
    }

    /// Get or create connection
    pub async fn get_or_create(
        &self,
        addr: &str,
    ) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
        // Check cache first
        {
            let mut conns = self.connections.lock().await;

            if let Some(entry) = conns.get_mut(addr) {
                // Update last_used
                entry.last_used = Instant::now();

                // Clone channel (very cheap - tonic::Channel uses Arc internally)
                // tonic::Channel::clone() is O(1) operation (just Arc pointer clone)
                // Channel will automatically reconnect if needed when used
                return Ok(entry.channel.clone());
            }
        }

        // Create new connection (direct, bypasses pool to avoid circular dependency)
        let endpoint = Endpoint::from_shared(addr.to_string()).map_err(
            |e| -> Box<dyn std::error::Error + Send + Sync> {
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("Invalid URI: {}", e),
                ))
            },
        )?;
        let channel =
            endpoint
                .connect()
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        format!("Connection failed: {}", e),
                    ))
                })?;

        // Cache it (with size limit check)
        {
            let mut conns = self.connections.lock().await;

            // Check if we're at max size - remove oldest entry if needed
            if conns.len() >= self.max_size {
                // Find and remove oldest entry (lowest last_used)
                let oldest = conns
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_used)
                    .map(|(addr, _)| addr.clone());

                if let Some(oldest_addr) = oldest {
                    conns.remove(&oldest_addr);
                    debug!(address = %oldest_addr, "Removed oldest gRPC connection to make room");
                }
            }

            conns.insert(addr.to_string(), ConnectionEntry::new(channel.clone()));
            debug!(
                address = %addr,
                pool_size = conns.len(),
                "Cached new gRPC connection"
            );
        }

        Ok(channel)
    }

    /// Remove connection from pool
    pub async fn remove(&self, addr: &str) {
        let mut conns = self.connections.lock().await;
        conns.remove(addr);
        debug!(address = %addr, "Removed gRPC connection from pool");
    }

    /// Clear all connections
    pub async fn clear(&self) {
        let mut conns = self.connections.lock().await;
        conns.clear();
        debug!("Cleared all gRPC connections from pool");
    }

    /// Get pool statistics
    ///
    /// Returns: (total_connections, stale_connections)
    /// - total_connections: Total number of cached connections
    /// - stale_connections: Number of connections that haven't been used recently (exceeded TTL)
    pub async fn stats(&self) -> (usize, usize) {
        let conns = self.connections.lock().await;
        let total = conns.len();
        let stale = conns.values().filter(|e| e.is_stale(self.ttl)).count();
        (total, stale)
    }
}

/// Global connection pool instance
/// Using OnceLock for thread-safe lazy initialization (Rust 1.70+)
static GLOBAL_POOL: OnceLock<GrpcConnectionPool> = OnceLock::new();

fn get_global_pool() -> &'static GrpcConnectionPool {
    GLOBAL_POOL.get_or_init(|| {
        GrpcConnectionPool::new(
            Duration::from_secs(300), // 5 minutes TTL
            Duration::from_secs(60),  // Cleanup every minute
        )
    })
}

/// Get or create connection using global pool
pub async fn get_connection(
    addr: &str,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    get_global_pool().get_or_create(addr).await
}
