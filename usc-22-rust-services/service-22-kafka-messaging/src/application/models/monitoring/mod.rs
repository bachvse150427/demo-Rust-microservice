//! Monitoring Models
//!
//! Domain models for monitoring operations.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Cluster Health Models (`models.rs`)
//! - [ ] Define `GetClusterHealthRequest/Response`:
//!   - cluster_status (healthy, degraded, critical)
//!   - broker_count (total, online, offline)
//!   - under_replicated_partitions
//!   - offline_partitions
//!   - controller_id (active controller broker)
//! - [ ] Define `BrokerHealth`:
//!   - broker_id, host, port, rack
//!   - status (online, offline, degraded)
//!   - cpu_usage, memory_usage, disk_usage
//!   - network_in_rate, network_out_rate
//!
//! ### 2. Topic Metrics Models (`models.rs`)
//! - [ ] Define `GetTopicMetricsRequest/Response`:
//!   - topic_name, time_range
//!   - message_in_rate (messages/sec)
//!   - bytes_in_rate (bytes/sec)
//!   - bytes_out_rate (bytes/sec)
//!   - replication_lag (per partition)
//!   - partition_count, replica_count
//!
//! ### 3. Consumer Metrics Models (`models.rs`)
//! - [ ] Define `GetConsumerMetricsRequest/Response`:
//!   - consumer_group, topics
//!   - lag (per topic + partition)
//!   - consumption_rate (messages/sec)
//!   - commit_rate (commits/sec)
//!   - last_commit_timestamp
//!
//! ### 4. Producer Metrics Models (`models.rs`)
//! - [ ] Define `ProducerMetrics`:
//!   - producer_id, topics
//!   - production_rate (messages/sec)
//!   - error_rate (errors/sec)
//!   - average_latency_ms
//!   - buffer_utilization_percent
//!
//! ### 5. Alert Models (`models.rs`)
//! - [ ] Define `KafkaAlert`:
//!   - alert_type (LAG, REPLICATION, BROKER_DOWN, DISK_FULL)
//!   - severity (INFO, WARNING, CRITICAL)
//!   - resource (broker, topic, consumer_group)
//!   - message, threshold, current_value
//!   - created_at
//!
//! ### 6. Proto Conversions (`conversions.rs`)
//! - [ ] Implement health/metrics conversions
//! - [ ] Handle rate conversions (per second)
//! - [ ] Convert alert severity levels

pub mod models;
// Conversions module - not re-exported to avoid ambiguous glob re-exports
// Conversions work via From/Into traits automatically
#[allow(dead_code)]
mod conversions;

pub use models::*;
