//! Opaque Token Manager with HMAC-SHA256
//!
//! Replaces Opaque Token with opaque tokens stored in Redis Cluster.
//! Provides token generation, validation, and revocation.

use crate::database::RedisPool;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

/// Token claims structure (same as Opaque Token for compatibility)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenClaims {
    pub sub: String,              // Subject (user_id)
    pub exp: u64,                 // Expiration time (Unix timestamp)
    pub iat: u64,                 // Issued at (Unix timestamp)
    pub roles: Vec<String>,       // User roles
    pub permissions: Vec<String>, // User permissions
}

/// Opaque token error types
#[derive(Debug, Error)]
pub enum OpaqueTokenError {
    #[error("Invalid token")]
    InvalidToken,
    #[error("Expired token")]
    ExpiredToken,
    #[error("Token not found")]
    TokenNotFound,
    #[error("Redis error: {0}")]
    RedisError(String),
    #[error("Serialization error: {0}")]
    SerializationError(String),
    #[error("HMAC verification failed")]
    HmacVerificationFailed,
}

/// Token metadata stored in Redis
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenMetadata {
    pub user_id: String,
    pub claims: TokenClaims,
    pub signature: String, // HMAC-SHA256 signature
    pub created_at: u64,
}

/// Opaque Token Manager
///
/// Manages opaque tokens with HMAC-SHA256 signatures stored in Redis Cluster.
/// Replaces Opaque Token-based authentication with opaque tokens for better security.
pub struct OpaqueTokenManager {
    token_secret: String,
    redis_pool: Arc<RedisPool>,
}

impl OpaqueTokenManager {
    /// Create new opaque token manager
    ///
    /// # Arguments
    /// - `token_secret`: Secret for HMAC-SHA256 signing (≥32 chars)
    /// - `redis_pool`: Redis connection pool
    pub fn new(token_secret: &str, redis_pool: Arc<RedisPool>) -> Self {
        Self {
            token_secret: token_secret.to_string(),
            redis_pool,
        }
    }

    /// Generate new opaque access token
    ///
    /// Creates a random opaque token, signs it with HMAC-SHA256, and stores in Redis.
    /// TTL: 15 minutes (900 seconds)
    pub async fn generate_access_token(
        &self,
        user_id: &str,
        roles: Vec<String>,
        permissions: Vec<String>,
    ) -> Result<String, OpaqueTokenError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| OpaqueTokenError::SerializationError("System time error".into()))?
            .as_secs();

        let exp = now + 900; // 15 minutes

        let claims = TokenClaims {
            sub: user_id.to_string(),
            exp,
            iat: now,
            roles,
            permissions,
        };

        self.generate_token_internal(user_id, claims, 900).await
    }

    /// Generate new opaque refresh token
    ///
    /// Creates a random opaque token for refreshing access tokens.
    /// TTL: 7 days (604800 seconds)
    pub async fn generate_refresh_token(
        &self,
        user_id: &str,
        roles: Vec<String>,
    ) -> Result<String, OpaqueTokenError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| OpaqueTokenError::SerializationError("System time error".into()))?
            .as_secs();

        let exp = now + 604800; // 7 days

        let claims = TokenClaims {
            sub: user_id.to_string(),
            exp,
            iat: now,
            roles,
            permissions: vec!["refresh".to_string()],
        };

        self.generate_token_internal(user_id, claims, 604800).await
    }

    /// Internal token generation with HMAC signature
    async fn generate_token_internal(
        &self,
        user_id: &str,
        claims: TokenClaims,
        ttl_seconds: u64,
    ) -> Result<String, OpaqueTokenError> {
        // Generate random opaque token (UUID)
        let token = Uuid::new_v4().to_string();

        // Create HMAC-SHA256 signature
        let signature = self.sign_token(&token)?;

        // Create metadata
        let metadata = TokenMetadata {
            user_id: user_id.to_string(),
            claims: claims.clone(),
            signature,
            created_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| OpaqueTokenError::SerializationError("System time error".into()))?
                .as_secs(),
        };

        // Store in Redis Cluster with TTL
        self.store_token_in_redis(&token, &metadata, ttl_seconds)
            .await?;

        Ok(token)
    }

    /// Validate opaque token and return claims
    ///
    /// Fetches token metadata from Redis, verifies HMAC signature, and checks expiry.
    pub async fn validate_token(&self, token: &str) -> Result<TokenClaims, OpaqueTokenError> {
        // Fetch from Redis
        let metadata = self.get_token_from_redis(token).await?;

        // Verify HMAC signature
        let expected_signature = self.sign_token(token)?;
        if metadata.signature != expected_signature {
            return Err(OpaqueTokenError::HmacVerificationFailed);
        }

        // Check expiry
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| OpaqueTokenError::SerializationError("System time error".into()))?
            .as_secs();

        if now > metadata.claims.exp {
            return Err(OpaqueTokenError::ExpiredToken);
        }

        Ok(metadata.claims)
    }

    /// Revoke token (delete from Redis)
    pub async fn revoke_token(&self, token: &str) -> Result<(), OpaqueTokenError> {
        use redis::AsyncCommands;
        
        let redis_key = format!("token:{}", token);

        // Handle both single and cluster modes
        if self.redis_pool.is_cluster() {
            let mut connection = self
                .redis_pool
                .get_async_cluster_connection()
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;

            connection
                .del::<_, ()>(&redis_key)
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;
        } else {
            let mut connection = self
                .redis_pool
                .get_async_connection()
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;

            connection
                .del::<_, ()>(&redis_key)
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;
        }

        tracing::debug!("Token revoked: {}", redis_key);
        Ok(())
    }

    /// Check if token exists in Redis
    pub async fn token_exists(&self, token: &str) -> Result<bool, OpaqueTokenError> {
        use redis::AsyncCommands;
        
        let redis_key = format!("token:{}", token);

        let exists: bool = if self.redis_pool.is_cluster() {
            let mut connection = self
                .redis_pool
                .get_async_cluster_connection()
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;

            connection
                .exists::<_, bool>(&redis_key)
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?
        } else {
            let mut connection = self
                .redis_pool
                .get_async_connection()
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;

            connection
                .exists::<_, bool>(&redis_key)
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?
        };

        Ok(exists)
    }

    // ============= PRIVATE HELPERS =============

    /// Sign token with HMAC-SHA256
    fn sign_token(&self, token: &str) -> Result<String, OpaqueTokenError> {
        let mut mac = HmacSha256::new_from_slice(self.token_secret.as_bytes())
            .map_err(|_| OpaqueTokenError::SerializationError("Invalid secret key".into()))?;

        mac.update(token.as_bytes());
        let result = mac.finalize();
        let code_bytes = result.into_bytes();

        Ok(hex::encode(code_bytes))
    }

    /// Store token metadata in Redis with TTL
    async fn store_token_in_redis(
        &self,
        token: &str,
        metadata: &TokenMetadata,
        ttl_seconds: u64,
    ) -> Result<(), OpaqueTokenError> {
        use redis::AsyncCommands;
        
        let redis_key = format!("token:{}", token);

        // Serialize metadata to JSON
        let metadata_json = serde_json::to_string(metadata)
            .map_err(|e| OpaqueTokenError::SerializationError(e.to_string()))?;

        if self.redis_pool.is_cluster() {
            let mut connection = self
                .redis_pool
                .get_async_cluster_connection()
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;

            // Use SETEX to set with TTL
            connection
                .set_ex::<_, _, ()>(&redis_key, &metadata_json, ttl_seconds)
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;
        } else {
            let mut connection = self
                .redis_pool
                .get_async_connection()
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;

            // Use SETEX to set with TTL
            connection
                .set_ex::<_, _, ()>(&redis_key, &metadata_json, ttl_seconds)
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;
        }

        tracing::debug!(
            "Token stored in Redis: {} (TTL: {}s)",
            redis_key,
            ttl_seconds
        );
        Ok(())
    }

    /// Fetch token metadata from Redis
    async fn get_token_from_redis(&self, token: &str) -> Result<TokenMetadata, OpaqueTokenError> {
        use redis::AsyncCommands;
        
        let redis_key = format!("token:{}", token);

        let metadata_json: Option<String> = if self.redis_pool.is_cluster() {
            let mut connection = self
                .redis_pool
                .get_async_cluster_connection()
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;

            connection
                .get::<_, Option<String>>(&redis_key)
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?
        } else {
            let mut connection = self
                .redis_pool
                .get_async_connection()
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?;

            connection
                .get::<_, Option<String>>(&redis_key)
                .await
                .map_err(|e| OpaqueTokenError::RedisError(e.to_string()))?
        };

        let metadata_json = metadata_json.ok_or(OpaqueTokenError::TokenNotFound)?;

        let metadata = serde_json::from_str(&metadata_json)
            .map_err(|e| OpaqueTokenError::SerializationError(e.to_string()))?;

        Ok(metadata)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_hmac_signing() {
        // Create a Redis pool for testing (must be running)
        let redis_pool = RedisPool::from_url("redis://localhost:6379").await.unwrap();

        let manager =
            OpaqueTokenManager::new("test-secret-at-least-32-chars-long", Arc::new(redis_pool));

        let token = "test-token-uuid";
        let signature = manager.sign_token(token).unwrap();

        // Same token should produce same signature
        let signature2 = manager.sign_token(token).unwrap();
        assert_eq!(signature, signature2);

        // Different token should produce different signature
        let signature3 = manager.sign_token("different-token").unwrap();
        assert_ne!(signature, signature3);
    }
}
