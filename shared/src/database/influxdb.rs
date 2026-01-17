//! InfluxDB connection via gRPC
//!
//! InfluxDB integration through Service-17 Analytics Service gRPC API.
//! Service-17 Analytics acts as a gRPC wrapper for InfluxDB operations.

use super::grpc_pool::{create_grpc_channel, health_check_channel};
use std::time::Duration;
use tonic::transport::Channel;

/// InfluxDB connection via Service-17 Analytics gRPC
///
/// InfluxDB operations are accessed through Service-17 Analytics Service
/// which provides gRPC API for all time-series metrics operations.
pub struct InfluxDBPool {
    channel: Channel,
}

impl InfluxDBPool {
    /// Create new InfluxDB connection via Service-17 Analytics gRPC
    pub async fn new(
        service_17_address: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let channel = create_grpc_channel(service_17_address, 5, Duration::from_secs(1)).await?;
        Ok(InfluxDBPool { channel })
    }

    /// Get gRPC channel reference
    pub fn channel(&self) -> &Channel {
        &self.channel
    }

    /// Health check via Service-17 Analytics gRPC
    pub async fn health_check(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        health_check_channel(&self.channel).await
    }
}
