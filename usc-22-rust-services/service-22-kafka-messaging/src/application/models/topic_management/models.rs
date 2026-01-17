use prost_types::Timestamp;
use std::collections::HashMap;

use crate::infrastructure::{
    validate_partition_count, validate_replication_factor, validate_topic_name, Error, ErrorCode,
    Result,
};

// ============================================================================
// Request Types - Match Generated Proto EXACTLY
// ============================================================================

/// Create topic request
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTopicRequest {
    pub correlation_id: Vec<u8>,
    pub topic_name: String,
    pub partitions: i32,
    pub replication_factor: i32,
    pub configs: HashMap<String, String>,
    pub description: Option<String>,
    pub owner_service: Option<String>,
    pub enable_compression: bool,
    pub retention_ms: i64,
    pub cleanup_policy: i32,
    pub topic_id: Vec<u8>,
    pub user_id: Vec<u8>,
}

/// Delete topic request
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteTopicRequest {
    pub correlation_id: Vec<u8>,
    pub topic_name: String,
    pub force: bool,
    pub reason: Option<String>,
    pub user_id: Vec<u8>,
}

/// List topics request
#[derive(Debug, Clone, PartialEq)]
pub struct ListTopicsRequest {
    pub correlation_id: Vec<u8>,
    pub pattern: Option<String>,
    pub include_internal: bool,
    pub owner_service: Option<String>,
    pub page_size: i32,
    pub page_token: String,
}

/// Get topic info request
#[derive(Debug, Clone, PartialEq)]
pub struct GetTopicInfoRequest {
    pub correlation_id: Vec<u8>,
    pub topic_name: String,
    pub include_configs: bool,
    pub include_metrics: bool,
}

/// Update topic config request
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateTopicConfigRequest {
    pub correlation_id: Vec<u8>,
    pub topic_name: String,
    pub configs: HashMap<String, String>,
    pub reason: Option<String>,
    pub user_id: Vec<u8>,
}

// ============================================================================
// Domain Models - Match Generated Proto EXACTLY
// ============================================================================

/// Topic information
#[derive(Debug, Clone, PartialEq)]
pub struct TopicInfo {
    pub topic_id: Vec<u8>,                // ✅ Match proto: Vec<u8> (NOT String)
    pub topic_name: String,               // ✅ Match proto: String
    pub partitions: i32,                  // ✅ Match proto: i32
    pub replication_factor: i32,          // ✅ Match proto: i32
    pub configs: HashMap<String, String>, // ✅ Match proto: HashMap
    pub description: Option<String>,      // ✅ Match proto: Option<String>
    pub owner_service: Option<String>,    // ✅ Match proto: Option<String>
    pub status: i32,                      // ✅ Match proto: i32 (NOT TopicStatusType enum)
    pub created_at: Option<Timestamp>,    // ✅ Match proto: Option<Timestamp> (NOT DateTime<Utc>)
    pub updated_at: Option<Timestamp>,    // ✅ Match proto: Option<Timestamp>
}

/// Topic partition (matches proto TopicPartition exactly)
#[derive(Debug, Clone, PartialEq)]
pub struct TopicPartition {
    pub partition_id: i32,
    pub offset: i64,
    pub high_watermark: i64,
    pub low_watermark: i64,
    pub leader: String,
    pub replicas: Vec<String>,
    pub in_sync_replicas: Vec<String>,
}

/// Topic configs (matches proto TopicConfigs exactly)
#[derive(Debug, Clone, PartialEq)]
pub struct TopicConfigs {
    pub configs: HashMap<String, String>,
}

/// Topic metrics
#[derive(Debug, Clone, PartialEq)]
pub struct TopicMetrics {
    pub topic_name: String,              // ✅ Match proto: String
    pub partition_count: i32,            // ✅ Match proto: i32
    pub replication_factor: i32,         // ✅ Match proto: i32
    pub messages_per_second: i64,        // ✅ Match proto: i64
    pub bytes_per_second: i64,           // ✅ Match proto: i64
    pub total_messages: i64,             // ✅ Match proto: i64
    pub total_bytes: i64,                // ✅ Match proto: i64
    pub retention_bytes: i64,            // ✅ Match proto: i64
    pub retention_ms: i64,               // ✅ Match proto: i64
    pub compression_ratio: f64,          // ✅ Match proto: f64
    pub status: i32,                     // ✅ Match proto: i32
    pub last_updated: Option<Timestamp>, // ✅ Match proto: Option<Timestamp>
}

// ============================================================================
// Request/Response Data Types (NOT proto Response, just Data)
// ============================================================================

/// Data returned by create_topic service method
#[derive(Debug, Clone)]
pub struct CreateTopicData {
    pub topic_name: String,
    pub topic_id: Vec<u8>,
    pub created_at: Option<Timestamp>,
    pub topic_info: Option<TopicInfo>,
}

/// Data returned by list_topics service method
#[derive(Debug, Clone)]
pub struct ListTopicsData {
    pub topics: Vec<TopicInfo>,
    pub total_count: i32,
    pub next_page_token: String,
}

/// Data returned by get_topic_info service method
#[derive(Debug, Clone)]
pub struct GetTopicInfoData {
    pub topic_info: Option<TopicInfo>,
    pub metrics: Option<TopicMetrics>,
    pub partitions: Vec<TopicPartition>,
}

/// Data returned by update_topic_config service method
#[derive(Debug, Clone)]
pub struct UpdateTopicConfigData {
    pub success: bool,
    pub updated_at: Option<Timestamp>,
}

/// Data returned by delete_topic service method
#[derive(Debug, Clone)]
pub struct DeleteTopicData {
    pub success: bool,
    pub deleted_at: Option<Timestamp>,
}

// ============================================================================
// Request Validation Methods
// ============================================================================

impl CreateTopicRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic_name)?;
        validate_partition_count(self.partitions)?;
        validate_replication_factor(self.replication_factor)?;
        Ok(())
    }
}

impl DeleteTopicRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic_name)?;
        Ok(())
    }
}

impl GetTopicInfoRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic_name)?;
        Ok(())
    }
}

impl UpdateTopicConfigRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic_name)?;

        if self.configs.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "configs cannot be empty",
            ));
        }

        Ok(())
    }
}
