//! Distributed Lock via Redis
//!
//! Redis-based distributed locking for cross-service coordination.

use std::time::Duration;
use thiserror::Error;

/// Distributed lock errors
#[derive(Debug, Error)]
pub enum LockError {
    #[error("Lock acquisition failed: {0}")]
    AcquisitionFailed(String),
    #[error("Lock release failed: {0}")]
    ReleaseFailed(String),
    #[error("Lock expired")]
    Expired,
    #[error("Redis error: {0}")]
    RedisError(String),
}

/// Distributed lock configuration
#[derive(Debug, Clone)]
pub struct LockConfig {
    /// Lock key prefix
    pub prefix: String,
    /// Default TTL for locks
    pub default_ttl: Duration,
    /// Retry attempts for lock acquisition
    pub retry_attempts: u32,
    /// Delay between retry attempts
    pub retry_delay: Duration,
}

impl Default for LockConfig {
    fn default() -> Self {
        Self {
            prefix: "lock:".to_string(),
            default_ttl: Duration::from_secs(30),
            retry_attempts: 3,
            retry_delay: Duration::from_millis(100),
        }
    }
}

/// Distributed lock manager
#[derive(Clone)]
pub struct DistributedLock {
    config: LockConfig,
    node_id: String,
}

impl DistributedLock {
    /// Create new distributed lock manager
    pub fn new(config: LockConfig, node_id: String) -> Self {
        Self { config, node_id }
    }

    /// Create with default config
    pub fn with_node_id(node_id: String) -> Self {
        Self::new(LockConfig::default(), node_id)
    }

    /// Get lock key
    fn lock_key(&self, resource: &str) -> String {
        format!("{}{}", self.config.prefix, resource)
    }

    /// Try to acquire lock (single attempt)
    ///
    /// Returns lock token if successful
    pub async fn try_acquire(
        &self,
        redis: &redis::aio::MultiplexedConnection,
        resource: &str,
        ttl: Option<Duration>,
    ) -> Result<String, LockError> {
        let key = self.lock_key(resource);
        let token = format!("{}:{}", self.node_id, uuid::Uuid::now_v7());
        let ttl_ms = ttl.unwrap_or(self.config.default_ttl).as_millis() as u64;

        // SET key token NX PX ttl_ms
        let result: Option<String> = redis::cmd("SET")
            .arg(&key)
            .arg(&token)
            .arg("NX")
            .arg("PX")
            .arg(ttl_ms)
            .query_async(&mut redis.clone())
            .await
            .map_err(|e| LockError::RedisError(e.to_string()))?;

        match result {
            Some(_) => {
                tracing::debug!(resource = resource, token = %token, "Lock acquired");
                Ok(token)
            }
            None => Err(LockError::AcquisitionFailed(format!(
                "Resource {} is already locked",
                resource
            ))),
        }
    }

    /// Acquire lock with retries
    pub async fn acquire(
        &self,
        redis: &redis::aio::MultiplexedConnection,
        resource: &str,
        ttl: Option<Duration>,
    ) -> Result<String, LockError> {
        for attempt in 0..self.config.retry_attempts {
            match self.try_acquire(redis, resource, ttl).await {
                Ok(token) => return Ok(token),
                Err(LockError::AcquisitionFailed(_))
                    if attempt < self.config.retry_attempts - 1 =>
                {
                    tokio::time::sleep(self.config.retry_delay).await;
                }
                Err(e) => return Err(e),
            }
        }

        Err(LockError::AcquisitionFailed(format!(
            "Failed to acquire lock for {} after {} attempts",
            resource, self.config.retry_attempts
        )))
    }

    /// Release lock (only if we own it)
    pub async fn release(
        &self,
        redis: &redis::aio::MultiplexedConnection,
        resource: &str,
        token: &str,
    ) -> Result<bool, LockError> {
        let key = self.lock_key(resource);

        // Lua script for atomic check-and-delete
        let script = r#"
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                return redis.call("DEL", KEYS[1])
            else
                return 0
            end
        "#;

        let result: i32 = redis::Script::new(script)
            .key(&key)
            .arg(token)
            .invoke_async(&mut redis.clone())
            .await
            .map_err(|e| LockError::RedisError(e.to_string()))?;

        if result == 1 {
            tracing::debug!(resource = resource, "Lock released");
            Ok(true)
        } else {
            tracing::warn!(resource = resource, "Lock not owned or already released");
            Ok(false)
        }
    }

    /// Extend lock TTL (only if we own it)
    pub async fn extend(
        &self,
        redis: &redis::aio::MultiplexedConnection,
        resource: &str,
        token: &str,
        ttl: Duration,
    ) -> Result<bool, LockError> {
        let key = self.lock_key(resource);
        let ttl_ms = ttl.as_millis() as u64;

        // Lua script for atomic check-and-extend
        let script = r#"
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                return redis.call("PEXPIRE", KEYS[1], ARGV[2])
            else
                return 0
            end
        "#;

        let result: i32 = redis::Script::new(script)
            .key(&key)
            .arg(token)
            .arg(ttl_ms)
            .invoke_async(&mut redis.clone())
            .await
            .map_err(|e| LockError::RedisError(e.to_string()))?;

        Ok(result == 1)
    }

    /// Check if resource is locked
    pub async fn is_locked(
        &self,
        redis: &redis::aio::MultiplexedConnection,
        resource: &str,
    ) -> Result<bool, LockError> {
        let key = self.lock_key(resource);

        let exists: bool = redis::cmd("EXISTS")
            .arg(&key)
            .query_async(&mut redis.clone())
            .await
            .map_err(|e| LockError::RedisError(e.to_string()))?;

        Ok(exists)
    }

    /// Get lock owner token
    pub async fn get_owner(
        &self,
        redis: &redis::aio::MultiplexedConnection,
        resource: &str,
    ) -> Result<Option<String>, LockError> {
        let key = self.lock_key(resource);

        let token: Option<String> = redis::cmd("GET")
            .arg(&key)
            .query_async(&mut redis.clone())
            .await
            .map_err(|e| LockError::RedisError(e.to_string()))?;

        Ok(token)
    }
}

/// RAII lock guard for automatic release
pub struct LockGuard<'a> {
    lock: &'a DistributedLock,
    redis: redis::aio::MultiplexedConnection,
    resource: String,
    token: String,
    released: bool,
}

impl<'a> LockGuard<'a> {
    /// Create new lock guard
    pub fn new(
        lock: &'a DistributedLock,
        redis: redis::aio::MultiplexedConnection,
        resource: String,
        token: String,
    ) -> Self {
        Self {
            lock,
            redis,
            resource,
            token,
            released: false,
        }
    }

    /// Get the lock token
    pub fn token(&self) -> &str {
        &self.token
    }

    /// Manually release the lock
    pub async fn release(mut self) -> Result<bool, LockError> {
        self.released = true;
        self.lock
            .release(&self.redis, &self.resource, &self.token)
            .await
    }

    /// Extend the lock TTL
    pub async fn extend(&self, ttl: Duration) -> Result<bool, LockError> {
        self.lock
            .extend(&self.redis, &self.resource, &self.token, ttl)
            .await
    }
}

impl Drop for LockGuard<'_> {
    fn drop(&mut self) {
        if !self.released {
            // Best effort release - can't await in drop
            tracing::warn!(
                resource = %self.resource,
                "LockGuard dropped without explicit release"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lock_config_default() {
        let config = LockConfig::default();
        assert_eq!(config.prefix, "lock:");
        assert_eq!(config.default_ttl, Duration::from_secs(30));
        assert_eq!(config.retry_attempts, 3);
    }

    #[test]
    fn test_lock_key_generation() {
        let lock = DistributedLock::with_node_id("node1".to_string());
        assert_eq!(lock.lock_key("resource1"), "lock:resource1");
    }
}
