//! Health registry
//!
//! Health check registration and aggregation.

use crate::health::checker::HealthChecker;
use crate::health::status::{HealthCheckResult, HealthStatus};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Health registry
pub struct HealthRegistry {
    checkers: Arc<RwLock<HashMap<String, Arc<dyn HealthChecker>>>>,
}

impl HealthRegistry {
    /// Create new health registry
    pub fn new() -> Self {
        HealthRegistry {
            checkers: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Register health checker
    pub async fn register(&self, name: impl Into<String>, checker: Arc<dyn HealthChecker>) {
        let mut checkers = self.checkers.write().await;
        checkers.insert(name.into(), checker);
    }

    /// Run all health checks
    pub async fn check_all(&self) -> HashMap<String, HealthCheckResult> {
        let checkers = self.checkers.read().await;
        let mut results = HashMap::new();
        for (name, checker) in checkers.iter() {
            let result = checker.check().await;
            results.insert(name.clone(), result);
        }
        results
    }

    /// Get overall health status
    pub async fn overall_status(&self) -> HealthStatus {
        let results = self.check_all().await;
        let mut has_unhealthy = false;
        let mut has_degraded = false;
        for result in results.values() {
            match result.status {
                HealthStatus::Unhealthy => has_unhealthy = true,
                HealthStatus::Degraded => has_degraded = true,
                HealthStatus::Healthy => {}
            }
        }
        if has_unhealthy {
            HealthStatus::Unhealthy
        } else if has_degraded {
            HealthStatus::Degraded
        } else {
            HealthStatus::Healthy
        }
    }
}

impl Default for HealthRegistry {
    fn default() -> Self {
        Self::new()
    }
}
