//! Health status types
//!
//! Health status definitions and enums.

use serde::{Deserialize, Serialize};

/// Health status
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HealthStatus {
    Healthy,
    Unhealthy,
    Degraded,
}

/// Health check result
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthCheckResult {
    pub status: HealthStatus,
    pub message: String,
    pub timestamp: u64,
}

impl HealthCheckResult {
    /// Create healthy result
    pub fn healthy(message: impl Into<String>) -> Self {
        // Use current time or 0 as fallback if system time is invalid
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        HealthCheckResult {
            status: HealthStatus::Healthy,
            message: message.into(),
            timestamp,
        }
    }

    /// Create unhealthy result
    pub fn unhealthy(message: impl Into<String>) -> Self {
        // Use current time or 0 as fallback if system time is invalid
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        HealthCheckResult {
            status: HealthStatus::Unhealthy,
            message: message.into(),
            timestamp,
        }
    }

    /// Check if result is healthy
    pub fn is_healthy(&self) -> bool {
        matches!(self.status, HealthStatus::Healthy)
    }
}
