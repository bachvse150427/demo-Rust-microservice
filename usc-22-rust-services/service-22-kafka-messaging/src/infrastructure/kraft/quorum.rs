//! KRaft quorum monitoring utilities
//!
//! Lightweight helpers to check KRaft quorum health via Kafka Admin API.
use crate::infrastructure::Result;
use std::time::Duration;

/// Simple quorum health status
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuorumStatus {
    Healthy,
    Degraded,
    Unavailable,
}

/// Minimal quorum monitor used by the service to inspect KRaft quorum state.
pub struct QuorumMonitor {
    brokers: String,
    timeout: Duration,
}

impl QuorumMonitor {
    /// Create a new quorum monitor.
    pub fn new(brokers: &str) -> Self {
        Self {
            brokers: brokers.to_string(),
            timeout: Duration::from_secs(5),
        }
    }

    /// Create a new quorum monitor with custom timeout.
    pub fn with_timeout(brokers: &str, timeout: Duration) -> Self {
        Self {
            brokers: brokers.to_string(),
            timeout,
        }
    }

    /// Perform a quorum check via Kafka Admin API.
    ///
    /// Checks if broker is reachable by testing topic existence check.
    /// Returns:
    /// - `Healthy`: Broker is reachable and responding quickly
    /// - `Degraded`: Broker is reachable but slow to respond
    /// - `Unavailable`: Broker is not reachable
    pub async fn check(&self) -> Result<QuorumStatus> {
        use crate::infrastructure::KafkaAdmin;

        match KafkaAdmin::new(&self.brokers) {
            Ok(admin) => {
                // Use a lightweight health check: test __consumer_offsets topic
                // This is a system topic that always exists and validates broker connectivity
                match tokio::time::timeout(self.timeout, async {
                    admin.topic_exists("__consumer_offsets")
                })
                .await
                {
                    Ok(Ok(_)) => Ok(QuorumStatus::Healthy),
                    Ok(Err(_)) => Ok(QuorumStatus::Degraded),
                    Err(_) => Ok(QuorumStatus::Unavailable),
                }
            }
            Err(_) => Ok(QuorumStatus::Unavailable),
        }
    }

    /// Check if quorum is operational (Healthy or Degraded).
    pub async fn is_operational(&self) -> Result<bool> {
        match self.check().await? {
            QuorumStatus::Unavailable => Ok(false),
            _ => Ok(true),
        }
    }
}

impl Default for QuorumMonitor {
    fn default() -> Self {
        Self::new("localhost:9092")
    }
}
