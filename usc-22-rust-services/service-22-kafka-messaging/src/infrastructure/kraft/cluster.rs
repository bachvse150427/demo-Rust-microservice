//! KRaft cluster management helpers
//!
//! Testable abstractions for cluster lifecycle management.
use crate::infrastructure::Result;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Minimal cluster manager for KRaft lifecycle operations.
pub struct ClusterManager {
    running: Arc<AtomicBool>,
    brokers: String,
}

impl ClusterManager {
    /// Create a new cluster manager (not started).
    pub fn new(brokers: &str) -> Self {
        Self {
            running: Arc::new(AtomicBool::new(false)),
            brokers: brokers.to_string(),
        }
    }
}

impl Default for ClusterManager {
    fn default() -> Self {
        Self::new("localhost:9092")
    }
}

impl ClusterManager {
    /// Start the cluster manager (initialize broker connections).
    pub async fn start(&self) -> Result<()> {
        use crate::infrastructure::KafkaAdmin;

        // Try to connect to Kafka broker
        match KafkaAdmin::new(&self.brokers) {
            Ok(_) => {
                self.running.store(true, Ordering::SeqCst);
                Ok(())
            }
            Err(e) => Err(crate::infrastructure::Error::Internal(format!(
                "Failed to connect to Kafka broker: {}",
                e
            ))),
        }
    }

    /// Stop the cluster manager (close broker connections).
    pub async fn stop(&self) -> Result<()> {
        self.running.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Return whether manager is running.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// Get current leader/broker info (simple check).
    pub async fn leader(&self) -> Result<Option<String>> {
        if !self.is_running() {
            return Ok(None);
        }
        // Return broker identity string for monitoring
        Ok(Some(format!("kafka-cluster:{}", self.brokers)))
    }

    /// Check if cluster is healthy
    pub async fn is_healthy(&self) -> Result<bool> {
        use crate::infrastructure::KafkaAdmin;

        if !self.is_running() {
            return Ok(false);
        }

        match KafkaAdmin::new(&self.brokers) {
            Ok(admin) => {
                // Test health by checking system topic existence
                match admin.topic_exists("__consumer_offsets") {
                    Ok(_) => Ok(true),
                    Err(_) => Ok(false),
                }
            }
            Err(_) => Ok(false),
        }
    }
}
