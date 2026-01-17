//! Monitoring Domain Models
//!
//! Domain models matching generated proto types EXACTLY.
//! NO custom types, NO logic in conversions (00-CORE.md).

use prost_types::Timestamp;

use crate::infrastructure::{validate_topic_name, Error, ErrorCode, Result};

// Re-export shared types from other modules (avoid duplication - YAGNI principle)
pub use crate::application::models::consumer_group_management::models::ConsumerGroupMetrics;
pub use crate::application::models::topic_management::models::TopicMetrics;

// ============================================================================
// Request Types
// ============================================================================

/// Get metrics request
#[derive(Debug, Clone, PartialEq)]
pub struct GetMetricsRequest {
    pub correlation_id: Vec<u8>,
    pub metric_type: i32,
    pub time_range: String,
    pub include_details: bool,
    pub broker_ids: Vec<String>,
}

/// Get consumer lag request
#[derive(Debug, Clone, PartialEq)]
pub struct GetConsumerLagRequest {
    pub correlation_id: Vec<u8>,
    pub consumer_group: String,
    pub topic: String,
    pub include_partitions: bool,
    pub time_range: String,
}

/// Get topic metrics request
#[derive(Debug, Clone, PartialEq)]
pub struct GetTopicMetricsRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub time_range: String,
    pub include_partitions: bool,
    pub include_consumers: bool,
}

// ============================================================================
// Request Validation Methods
// ============================================================================

impl GetMetricsRequest {
    pub fn validate(&self) -> Result<()> {
        if self.time_range.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "time_range is required",
            ));
        }
        Ok(())
    }
}

impl GetConsumerLagRequest {
    pub fn validate(&self) -> Result<()> {
        if self.consumer_group.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "consumer_group is required",
            ));
        }
        validate_topic_name(&self.topic)?;
        Ok(())
    }
}

impl GetTopicMetricsRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;

        if self.time_range.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "time_range is required",
            ));
        }

        Ok(())
    }
}

// ============================================================================
// Request/Response Data Types
// ============================================================================

/// Data returned by get_metrics service method
#[derive(Debug, Clone, PartialEq)]
pub struct GetMetricsData {
    pub cluster_metrics: Option<ClusterMetrics>,
    pub broker_metrics: Vec<BrokerMetrics>,
    pub topic_metrics: Vec<TopicMetrics>,
    pub consumer_group_metrics: Vec<ConsumerGroupMetrics>,
    pub collected_at: Option<Timestamp>,
}

/// Get consumer lag response data
#[derive(Debug, Clone, PartialEq)]
pub struct GetConsumerLagData {
    pub consumer_group: String,
    pub total_lag: i64,
    pub partition_lags: Vec<PartitionLag>,
    pub measured_at: Option<Timestamp>,
    pub status: Option<LagStatus>,
}

/// Get topic metrics response data
#[derive(Debug, Clone, PartialEq)]
pub struct GetTopicMetricsData {
    pub topic: String,
    pub topic_metrics: Option<TopicMetrics>,
    pub partition_metrics: Vec<PartitionMetrics>,
    pub consumer_group_metrics: Vec<ConsumerGroupMetrics>,
    pub measured_at: Option<Timestamp>,
}

// ============================================================================
// Nested Types
// ============================================================================

/// Cluster metrics
#[derive(Debug, Clone, PartialEq)]
pub struct ClusterMetrics {
    pub broker_count: i32,
    pub topic_count: i32,
    pub partition_count: i32,
    pub consumer_group_count: i32,
    pub messages_per_second: f64,
    pub bytes_per_second: f64,
    pub total_messages: i64,
    pub total_bytes: i64,
    pub cpu_usage: f64,
    pub memory_usage: f64,
    pub disk_usage: f64,
    pub cluster_status: i32,
    pub last_updated: Option<Timestamp>,
}

/// Broker metrics
#[derive(Debug, Clone, PartialEq)]
pub struct BrokerMetrics {
    pub broker_id: i32,
    pub host: String,
    pub port: i32,
    pub status: i32,
    pub cpu_usage: f64,
    pub memory_usage: f64,
    pub disk_usage: f64,
    pub messages_per_second: i64,
    pub bytes_per_second: i64,
    pub partition_count: i32,
    pub leader_count: i32,
    pub follower_count: i32,
    pub last_updated: Option<Timestamp>,
}

/// Partition lag
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionLag {
    pub topic: String,
    pub partition: i32,
    pub lag: i64,
    pub high_watermark: i64,
    pub consumer_offset: i64,
    pub status: i32,
}

/// Lag status
#[derive(Debug, Clone, PartialEq)]
pub struct LagStatus {
    pub status: i32,
    pub message: String,
    pub threshold: i64,
    pub alert_enabled: bool,
}

/// Partition metrics
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionMetrics {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub high_watermark: i64,
    pub low_watermark: i64,
    pub leader: String,
    pub replicas: Vec<String>,
    pub in_sync_replicas: Vec<String>,
    pub messages_per_second: i64,
    pub bytes_per_second: i64,
    pub last_updated: Option<Timestamp>,
}
