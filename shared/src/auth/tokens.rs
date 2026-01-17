//! Token management utilities
//!
//! Token blacklisting, refresh token management.

use redis::Client as RedisClient;
use std::sync::Arc;
use thiserror::Error;

/// Token manager errors
#[derive(Debug, Error)]
pub enum TokenManagerError {
    #[error("Redis error: {0}")]
    RedisError(String),
    #[error("Token not found")]
    TokenNotFound,
}

/// Token manager for blacklisting
pub struct TokenManager {
    redis: Arc<RedisClient>,
}

impl TokenManager {
    /// Create new token manager
    pub fn new(redis_url: &str) -> Result<Self, TokenManagerError> {
        let client = RedisClient::open(redis_url)
            .map_err(|e| TokenManagerError::RedisError(e.to_string()))?;
        Ok(TokenManager {
            redis: Arc::new(client),
        })
    }

    /// Blacklist token
    pub async fn blacklist_token(
        &self,
        token: &str,
        ttl_seconds: usize,
    ) -> Result<(), TokenManagerError> {
        let mut conn = self
            .redis
            .get_connection()
            .map_err(|e| TokenManagerError::RedisError(e.to_string()))?;
        let _: () = redis::cmd("SETEX")
            .arg(format!("blacklist:{}", token))
            .arg(ttl_seconds)
            .arg("1")
            .query(&mut conn)
            .map_err(|e| TokenManagerError::RedisError(e.to_string()))?;
        Ok(())
    }

    /// Check if token is blacklisted
    pub async fn is_blacklisted(&self, token: &str) -> Result<bool, TokenManagerError> {
        let mut conn = self
            .redis
            .get_connection()
            .map_err(|e| TokenManagerError::RedisError(e.to_string()))?;
        let result: Option<String> = redis::cmd("GET")
            .arg(format!("blacklist:{}", token))
            .query(&mut conn)
            .map_err(|e| TokenManagerError::RedisError(e.to_string()))?;
        Ok(result.is_some())
    }
}
