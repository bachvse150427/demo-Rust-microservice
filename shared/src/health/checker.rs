//! Health checker
//!
//! Individual health check implementations.

use crate::health::status::HealthCheckResult;
use async_trait::async_trait;

/// Health check trait
#[async_trait]
pub trait HealthChecker: Send + Sync {
    /// Check health
    async fn check(&self) -> HealthCheckResult;

    /// Check name
    fn name(&self) -> &str;
}

/// Database health checker
pub struct DatabaseHealthChecker {
    name: String,
    check_fn: Box<dyn Fn() -> Result<(), String> + Send + Sync>,
}

impl DatabaseHealthChecker {
    /// Create new database health checker
    pub fn new<F>(name: impl Into<String>, check_fn: F) -> Self
    where
        F: Fn() -> Result<(), String> + Send + Sync + 'static,
    {
        DatabaseHealthChecker {
            name: name.into(),
            check_fn: Box::new(check_fn),
        }
    }
}

#[async_trait]
impl HealthChecker for DatabaseHealthChecker {
    async fn check(&self) -> HealthCheckResult {
        match (self.check_fn)() {
            Ok(_) => HealthCheckResult::healthy(format!("{} is healthy", self.name)),
            Err(e) => HealthCheckResult::unhealthy(format!("{} error: {}", self.name, e)),
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// Simple health checker (always healthy)
pub struct SimpleHealthChecker {
    name: String,
}

impl SimpleHealthChecker {
    /// Create new simple health checker
    pub fn new(name: impl Into<String>) -> Self {
        SimpleHealthChecker { name: name.into() }
    }
}

#[async_trait]
impl HealthChecker for SimpleHealthChecker {
    async fn check(&self) -> HealthCheckResult {
        HealthCheckResult::healthy(format!("{} is healthy", self.name))
    }

    fn name(&self) -> &str {
        &self.name
    }
}
