//! Quickwit connection via gRPC
//!
//! Quickwit integration through Service-16 Search Service gRPC API.
//! Service-16 Search acts as a gRPC wrapper for Quickwit operations.

use super::grpc_pool::{create_grpc_channel, health_check_channel};
use std::time::Duration;
use tonic::transport::Channel;

/// Quickwit connection via Service-16 Search gRPC
///
/// Quickwit operations are accessed through Service-16 Search Service
/// which provides gRPC API for all search operations.
pub struct QuickwitPool {
    channel: Channel,
}

impl QuickwitPool {
    /// Create new Quickwit connection via Service-16 Search gRPC
    pub async fn new(
        service_16_address: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let channel = create_grpc_channel(service_16_address, 5, Duration::from_secs(1)).await?;
        Ok(QuickwitPool { channel })
    }

    /// Get gRPC channel reference
    pub fn channel(&self) -> &Channel {
        &self.channel
    }

    /// Health check via Service-16 Search gRPC
    pub async fn health_check(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        health_check_channel(&self.channel).await
    }
}
