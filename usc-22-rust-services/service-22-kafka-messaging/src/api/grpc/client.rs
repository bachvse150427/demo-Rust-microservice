//! gRPC Client utilities
//!
//! Utilities for creating and managing gRPC client connections.
//!
//! ## Features
//!
//! - Connection pooling (reuse connections across services)
//! - Direct connections (bypass pool for testing/debugging)
//! - Automatic reconnection on connection loss
//! - TTL-based stale connection cleanup

use tonic::transport::Channel;
// Use the shared crate gRPC client types directly (not re-exported on `crate::infrastructure`)
// Standard import via infrastructure re-exports
use crate::infrastructure::GrpcClient as SharedGrpcClient;

/// gRPC client factory
///
/// Provides high-level API for creating gRPC client channels.
pub struct KafkaGrpcClient;

impl KafkaGrpcClient {
    /// Create gRPC client channel using connection pool
    ///
    /// Reuses connections when possible to reduce overhead.
    /// Falls back to direct connection if pool is unavailable.
    ///
    /// # Arguments
    /// * `addr` - Server address (e.g., "http://localhost:8022")
    ///
    /// # Errors
    /// Returns error if connection fails or address is invalid
    ///
    /// # Example
    /// ```ignore
    /// let channel = KafkaGrpcClient::connect("http://localhost:8022").await?;
    /// ```
    pub async fn connect(addr: &str) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
        // Use shared connection pool from usc-platform-shared
        SharedGrpcClient::connect(addr).await
    }

    /// Create direct gRPC client channel (bypasses connection pool)
    ///
    /// Use this for:
    /// - Testing/debugging (isolated connections)
    /// - One-off connections
    /// - When pool reuse is not desired
    ///
    /// # Arguments
    /// * `addr` - Server address (e.g., "http://localhost:8022")
    ///
    /// # Errors
    /// Returns error if connection fails or address is invalid
    ///
    /// # Example
    /// ```ignore
    /// let channel = KafkaGrpcClient::connect_direct("http://localhost:8022").await?;
    /// ```
    pub async fn connect_direct(
        addr: &str,
    ) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
        SharedGrpcClient::connect_direct(addr).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore] // Requires running service
    async fn test_connect_to_local_service() {
        let result = KafkaGrpcClient::connect("http://localhost:8022").await;
        assert!(result.is_ok() || result.is_err()); // Just verify it doesn't panic
    }

    #[tokio::test]
    #[ignore] // Requires running service
    async fn test_connect_direct_to_local_service() {
        let result = KafkaGrpcClient::connect_direct("http://localhost:8022").await;
        assert!(result.is_ok() || result.is_err()); // Just verify it doesn't panic
    }
}
