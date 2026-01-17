//! Metrics & Observability
//!
//! Prometheus metrics for Kafka Messaging service.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Metrics Registry
//! - [ ] Use `usc_platform_shared::metrics::registry::MetricsRegistry` directly
//! - [ ] Record metrics for:
//!   - Message operations (produce, consume, process)
//!   - Topic operations (create, update, delete)
//!   - Schema operations (register, validate)
//!   - Dead letter queue operations
//!   - Stream processing operations
//!
//! ### 2. Kafka-Specific Metrics
//! - [ ] `kafka_messages_produced_total{topic="..."}` - Message production count by topic
//! - [ ] `kafka_messages_consumed_total{topic="..."}` - Message consumption count by topic
//! - [ ] `kafka_message_latency_seconds{topic="..."}` - Message latency by topic
//! - [ ] `kafka_throughput_messages_per_second` - Message throughput
//! - [ ] `kafka_dlq_messages_total` - Dead letter queue message count
//! - [ ] `kafka_kraft_quorum_status` - KRaft quorum status
//! - [ ] `kafka_schema_registry_operations_total` - Schema Registry operation count
//!
//! **Note**: Kafka Messaging service uses shared library metrics registry.

// Re-export specific metrics symbols from shared library
// Note: registry, http, kafka, performance modules are private; re-export public symbols here
pub use usc_platform_shared::metrics::{
    DatabaseQueryMonitor, HTTPMetrics, HTTPMetricsMiddleware, HTTPServerMetrics, KafkaMetrics,
    MetricsRegistry, PerformanceMetrics, PerformanceMonitor, RequestMonitor,
};
// TODO: Uncomment when available
// pub use usc_platform_shared::metrics::counters::Counter;
// pub use usc_platform_shared::metrics::gauges::Gauge;
// pub use usc_platform_shared::metrics::histograms::Histogram;
