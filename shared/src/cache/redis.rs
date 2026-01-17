//! Redis cache implementation
//!
//! Redis connection, operations, and cluster support.
//!
//! Optimized with connection pooling to reduce connection overhead.

use redis::{Client as RedisClient, Commands, Connection};
use std::sync::{Arc, Mutex};
use thiserror::Error;

/// Redis cache errors
#[derive(Debug, Error)]
pub enum RedisCacheError {
    #[error("Redis connection error: {0}")]
    ConnectionError(String),
    #[error("Redis operation error: {0}")]
    OperationError(String),
}

/// Redis cache manager with connection pooling
pub struct RedisCache {
    client: Arc<RedisClient>,
    // Cached connection for reuse (wrapped in Mutex for thread safety)
    // Note: Connection is not Send+Sync, so we use Mutex to ensure single-threaded access
    cached_connection: Arc<Mutex<Option<Connection>>>,
}

impl RedisCache {
    /// Create new Redis cache
    pub fn new(redis_url: &str) -> Result<Self, RedisCacheError> {
        let client = RedisClient::open(redis_url)
            .map_err(|e| RedisCacheError::ConnectionError(e.to_string()))?;
        Ok(RedisCache {
            client: Arc::new(client),
            cached_connection: Arc::new(Mutex::new(None)),
        })
    }

    /// Get or create connection with pooling
    /// Reuses cached connection if available, otherwise creates new one
    fn get_or_create_connection(&self) -> Result<Connection, RedisCacheError> {
        // Try to get cached connection
        let mut cached = self
            .cached_connection
            .lock()
            .map_err(|e| RedisCacheError::ConnectionError(format!("Lock error: {}", e)))?;

        if let Some(conn) = cached.take() {
            // Return cached connection
            // If connection is stale, operation will fail and we'll create new one next time
            return Ok(conn);
        }

        // Create new connection
        let conn = self
            .client
            .get_connection()
            .map_err(|e| RedisCacheError::ConnectionError(e.to_string()))?;

        Ok(conn)
    }

    /// Return connection to pool (for future reuse)
    fn return_connection(&self, conn: Connection) {
        // Cache connection for reuse
        // If lock fails, connection is dropped (acceptable)
        if let Ok(mut cached) = self.cached_connection.lock() {
            *cached = Some(conn);
        }
    }

    /// Get connection (deprecated - use get_or_create_connection instead)
    #[deprecated(note = "Use get_or_create_connection for better performance")]
    pub fn get_connection(&self) -> Result<Connection, RedisCacheError> {
        self.get_or_create_connection()
    }

    /// Get value by key
    pub fn get(&self, key: &str) -> Result<Option<String>, RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.get(key) {
            Ok(result) => {
                self.return_connection(conn);
                Ok(result)
            }
            Err(e) => {
                // Connection might be stale, don't return to pool
                Err(RedisCacheError::OperationError(e.to_string()))
            }
        }
    }

    /// Set value with TTL
    pub fn set(&self, key: &str, value: &str, ttl_seconds: usize) -> Result<(), RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.set_ex::<_, _, ()>(key, value, ttl_seconds as u64) {
            Ok(_) => {
                self.return_connection(conn);
                Ok(())
            }
            Err(e) => Err(RedisCacheError::OperationError(e.to_string())),
        }
    }

    /// Add member to set
    pub fn sadd(&self, key: &str, member: &str) -> Result<(), RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.sadd::<_, _, ()>(key, member) {
            Ok(_) => {
                self.return_connection(conn);
                Ok(())
            }
            Err(e) => Err(RedisCacheError::OperationError(e.to_string())),
        }
    }

    /// Remove member from set
    pub fn srem(&self, key: &str, member: &str) -> Result<(), RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.srem::<_, _, ()>(key, member) {
            Ok(_) => {
                self.return_connection(conn);
                Ok(())
            }
            Err(e) => Err(RedisCacheError::OperationError(e.to_string())),
        }
    }

    /// Get all members of set
    pub fn smembers(&self, key: &str) -> Result<Vec<String>, RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.smembers::<_, Vec<String>>(key) {
            Ok(members) => {
                self.return_connection(conn);
                Ok(members)
            }
            Err(e) => Err(RedisCacheError::OperationError(e.to_string())),
        }
    }

    /// Set key expiration
    pub fn expire(&self, key: &str, seconds: usize) -> Result<(), RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        // Redis expire accepts usize directly, but we need to ensure it fits in i64 range
        let seconds_i64 = seconds.min(i64::MAX as usize) as i64;
        match conn.expire::<_, ()>(key, seconds_i64) {
            Ok(_) => {
                self.return_connection(conn);
                Ok(())
            }
            Err(e) => Err(RedisCacheError::OperationError(e.to_string())),
        }
    }

    /// Delete key
    pub fn delete(&self, key: &str) -> Result<(), RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.del::<_, ()>(key) {
            Ok(_) => {
                self.return_connection(conn);
                Ok(())
            }
            Err(e) => {
                // Connection might be stale, don't return to pool
                Err(RedisCacheError::OperationError(e.to_string()))
            }
        }
    }

    /// Increment value
    pub fn incr(&self, key: &str, delta: i64) -> Result<i64, RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.incr::<_, _, i64>(key, delta) {
            Ok(val) => {
                self.return_connection(conn);
                Ok(val)
            }
            Err(e) => Err(RedisCacheError::OperationError(e.to_string())),
        }
    }

    /// Check if key exists
    pub fn exists(&self, key: &str) -> Result<bool, RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.exists(key) {
            Ok(result) => {
                self.return_connection(conn);
                Ok(result)
            }
            Err(e) => {
                // Connection might be stale, don't return to pool
                Err(RedisCacheError::OperationError(e.to_string()))
            }
        }
    }

    /// Get TTL for a key (in seconds)
    /// Returns -2 if key doesn't exist, -1 if key has no expiration, or TTL in seconds
    pub fn get_ttl(&self, key: &str) -> Result<i64, RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        match conn.ttl(key) {
            Ok(ttl) => {
                self.return_connection(conn);
                Ok(ttl)
            }
            Err(e) => {
                // Connection might be stale, don't return to pool
                Err(RedisCacheError::OperationError(e.to_string()))
            }
        }
    }

    /// Scan for keys matching pattern
    pub fn scan_match(&self, pattern: &str) -> Result<Vec<String>, RedisCacheError> {
        let mut conn = self.get_or_create_connection()?;
        let iter: redis::Iter<String> = conn
            .scan_match(pattern)
            .map_err(|e| RedisCacheError::OperationError(e.to_string()))?;

        let mut keys = Vec::new();
        for key_result in iter {
            let key = key_result.map_err(|e| RedisCacheError::OperationError(e.to_string()))?;
            keys.push(key);
        }
        self.return_connection(conn);
        Ok(keys)
    }
}
