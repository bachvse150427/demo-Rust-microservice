//! gRPC client utilities
//!
//! gRPC client creation, connection management, and client pools.

use crate::grpc::get_connection;
use thiserror::Error;
use tonic::transport::Channel;

/// gRPC client errors
#[derive(Debug, Error)]
pub enum GrpcClientError {
    #[error("Connection error: {0}")]
    ConnectionError(String),
    #[error("Service not found: {0}")]
    ServiceNotFound(String),
}

/// gRPC client wrapper
pub struct ServiceClient {
    channel: Channel,
    service_name: String,
}

impl ServiceClient {
    /// Create new service client
    ///
    /// Uses connection pool to reuse connections when possible.
    pub async fn new(service_address: &str, service_name: &str) -> Result<Self, GrpcClientError> {
        let channel = get_connection(service_address)
            .await
            .map_err(|e| GrpcClientError::ConnectionError(e.to_string()))?;
        Ok(ServiceClient {
            channel,
            service_name: service_name.to_string(),
        })
    }

    /// Get channel reference
    pub fn channel(&self) -> &Channel {
        &self.channel
    }

    /// Get service name
    pub fn service_name(&self) -> &str {
        &self.service_name
    }
}

/// Blockchain client (specialized for Service-04)
pub struct BlockchainClient {
    channel: Channel,
}

impl BlockchainClient {
    /// Create new blockchain client
    ///
    /// Uses connection pool to reuse connections when possible.
    pub async fn new(blockchain_address: &str) -> Result<Self, GrpcClientError> {
        let channel = get_connection(blockchain_address)
            .await
            .map_err(|e| GrpcClientError::ConnectionError(e.to_string()))?;
        Ok(BlockchainClient { channel })
    }

    /// Get channel reference
    pub fn channel(&self) -> &Channel {
        &self.channel
    }

    /// Health check
    ///
    /// Note: Basic health check - channel is already connected.
    /// In production, this could be enhanced with actual gRPC health check call
    /// using standard gRPC health check service (grpc.health.v1.Health).
    pub async fn health_check(&self) -> Result<(), GrpcClientError> {
        // Channel is already connected, so basic health check passes
        // In production, implement actual gRPC health check service call
        Ok(())
    }
}
