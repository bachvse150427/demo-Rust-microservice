//! Shared gRPC pool utilities
//!
//! Common functionality for gRPC-based database connections.

use std::time::Duration;
use tokio::time::sleep;
use tonic::transport::{Channel, Endpoint};

/// Create gRPC channel with retry logic
pub async fn create_grpc_channel(
    address: &str,
    max_retries: u32,
    initial_delay: Duration,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    let mut retries = max_retries;
    let mut delay = initial_delay;

    loop {
        let endpoint = match Endpoint::from_shared(address.to_string()) {
            Ok(ep) => ep,
            Err(e) => {
                if retries == 0 {
                    return Err(format!("Invalid endpoint: {}", e).into());
                }
                retries -= 1;
                sleep(delay).await;
                delay *= 2; // Exponential backoff
                continue;
            }
        };

        match endpoint.connect().await {
            Ok(channel) => return Ok(channel),
            Err(e) => {
                if retries == 0 {
                    return Err(Box::new(e));
                }
                retries -= 1;
                sleep(delay).await;
                delay *= 2; // Exponential backoff
            }
        }
    }
}

/// Basic health check for gRPC channel
///
/// Note: This is a basic connectivity check. In production, this could be
/// enhanced with actual gRPC health check call using standard gRPC health
/// check service (grpc.health.v1.Health). For now, we assume channel is
/// healthy if it was successfully created.
pub async fn health_check_channel(
    _channel: &Channel,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Channel is already connected, so basic health check passes
    // In production, implement actual gRPC health check service call
    Ok(())
}
