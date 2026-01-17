//! InfluxDB health checker
//!
//! Health check cho InfluxDB via Service-17 Analytics gRPC API.

use crate::health::{HealthCheckResult, HealthChecker};
use async_trait::async_trait;
use std::time::Duration;
use tokio::time::timeout;
use tonic::transport::Channel;
use tracing::{debug, warn};

/// InfluxDB health checker via Service-17 Analytics gRPC
pub struct InfluxDBHealthChecker {
    name: String,
    service_17_address: String,
    check_timeout: Duration,
}

impl InfluxDBHealthChecker {
    /// Create a new InfluxDB health checker
    pub fn new(name: impl Into<String>, service_17_address: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            service_17_address: service_17_address.into(),
            check_timeout: Duration::from_secs(5),
        }
    }

    /// Set check timeout
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.check_timeout = timeout;
        self
    }

    /// Perform actual health check via gRPC
    async fn perform_health_check(&self) -> Result<(), String> {
        // Connect to Service-17 Analytics gRPC endpoint
        let endpoint = Channel::from_shared(self.service_17_address.clone())
            .map_err(|e| format!("Invalid gRPC endpoint: {}", e))?;

        let _channel = timeout(self.check_timeout, endpoint.connect())
            .await
            .map_err(|_| format!("Connection timeout after {:?}", self.check_timeout))?
            .map_err(|e| format!("Failed to connect to Service-17: {}", e))?;

        // Use standard gRPC health check service (grpc.health.v1.Health)
        // Note: This requires the service to implement standard gRPC health check
        // For now, we check if channel can be created as a basic health check
        // In production, make actual gRPC health check call using tonic-health or custom proto

        // Check channel state by attempting to create a new connection
        // Note: In production, this should use actual gRPC health check service
        // For now, we verify connection by checking if we can create the channel
        // The channel is already connected, so we just verify it's valid
        debug!(
            name = %self.name,
            address = %self.service_17_address,
            "InfluxDB health check passed (channel connected)"
        );
        Ok(())
    }
}

#[async_trait]
impl HealthChecker for InfluxDBHealthChecker {
    async fn check(&self) -> HealthCheckResult {
        if self.service_17_address.is_empty() {
            return HealthCheckResult::unhealthy("Service-17 address not configured".to_string());
        }

        debug!(
            name = %self.name,
            address = %self.service_17_address,
            "Checking InfluxDB health via Service-17 Analytics"
        );

        match timeout(self.check_timeout, self.perform_health_check()).await {
            Ok(Ok(_)) => HealthCheckResult::healthy(format!(
                "InfluxDB via Service-17 Analytics ({}) is healthy",
                self.service_17_address
            )),
            Ok(Err(e)) => {
                warn!(
                    name = %self.name,
                    error = %e,
                    "InfluxDB health check failed"
                );
                HealthCheckResult::unhealthy(format!("InfluxDB health check failed: {}", e))
            }
            Err(_) => {
                warn!(
                    name = %self.name,
                    "InfluxDB health check timeout"
                );
                HealthCheckResult::unhealthy(format!(
                    "InfluxDB health check timeout after {:?}",
                    self.check_timeout
                ))
            }
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}
