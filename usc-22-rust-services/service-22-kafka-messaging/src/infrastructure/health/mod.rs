//! Health Checks
//!
//! Service health checks, readiness/liveness probes, health registry.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Health Registry
//! - [ ] Use `usc_platform_shared::health::registry::HealthRegistry` directly
//! - [ ] Register health checks:
//!   - Kafka cluster health check (KRaft mode, broker connectivity, metadata)
//!   - Database health check (ScyllaDB connectivity, query performance)
//!   - Redis health check (connectivity, key-value operations)
//!   - Schema Registry health check (connectivity, schema accessibility)
//! - [ ] Expose health endpoint on port 8080 (from shared library)
//!
//! **Note**: Kafka Messaging service uses shared library health components.
//! Custom health checks registered in container for Kafka/ScyllaDB/Redis.

// Re-export specific health symbols from shared library
pub use usc_platform_shared::health::checker::{
    DatabaseHealthChecker, HealthChecker, SimpleHealthChecker,
};
pub use usc_platform_shared::health::kafka::KafkaConnectionChecker;
pub use usc_platform_shared::health::registry::HealthRegistry;
pub use usc_platform_shared::health::status::{HealthCheckResult, HealthStatus};
