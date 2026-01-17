//! Consumer Group Management Domain Models
//!
//! Domain models matching generated proto types EXACTLY.
//! NO custom types, NO logic in conversions (00-CORE.md).

// External crates
use prost_types::Timestamp;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// Crate modules
use crate::infrastructure::{
    millis_to_timestamp, prost_timestamp_to_millis, validate_topic_name, Error, ErrorCode, Result,
};

// ============================================================================
// Request Types
// ============================================================================

/// Create consumer group request
#[derive(Debug, Clone)]
pub struct CreateConsumerGroupRequest {
    pub correlation_id: Vec<u8>,
    pub group_id: Vec<u8>,
    pub description: Option<String>,
    pub owner_service: Option<String>,
    pub topics: Vec<String>,
    pub configs: HashMap<String, String>,
    pub coordinator: Option<String>,
    pub max_members: i32,
    pub protocol_type: String,
    pub user_id: Vec<u8>,
}

/// Delete consumer group request
#[derive(Debug, Clone)]
pub struct DeleteConsumerGroupRequest {
    pub correlation_id: Vec<u8>,
    pub group_id: Vec<u8>,
    pub force: bool,
    pub reason: Option<String>,
    pub user_id: Vec<u8>,
}

/// List consumer groups request
#[derive(Debug, Clone)]
pub struct ListConsumerGroupsRequest {
    pub correlation_id: Vec<u8>,
    pub pattern: Option<String>,
    pub owner_service: Option<String>,
    pub include_internal: bool,
    pub page_size: i32,
    pub page_token: String,
}

/// Get consumer group info request
#[derive(Debug, Clone)]
pub struct GetConsumerGroupInfoRequest {
    pub correlation_id: Vec<u8>,
    pub group_id: Vec<u8>,
    pub include_members: bool,
    pub include_offsets: bool,
    pub include_metrics: bool,
}

/// Reset consumer group offset request
#[derive(Debug, Clone)]
pub struct ResetConsumerGroupOffsetRequest {
    pub correlation_id: Vec<u8>,
    pub group_id: Vec<u8>,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub strategy: i32,
    pub timestamp: Option<Timestamp>,
    pub reason: Option<String>,
    pub user_id: Vec<u8>,
}

// ============================================================================
// Domain Models
// ============================================================================

// ============================================================================
// Domain Models
// ============================================================================

/// Consumer group information
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerGroupInfo {
    pub group_id: Vec<u8>,
    pub state: i32,
    pub protocol_type: String,
    pub protocol: String,
    pub members: Vec<Vec<u8>>,
    pub coordinator: Option<String>,
    pub description: Option<String>,
    pub owner_service: Option<String>,
    pub created_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
}

/// Consumer group member information
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerGroupMemberInfo {
    pub member_id: Vec<u8>,
    pub client_id: Vec<u8>,
    pub host: String,
    pub topic_partitions: Vec<String>,
    pub last_heartbeat: Option<Timestamp>,
    pub status: i32,
}

/// Consumer group members (for consumer_groups.members field)
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerGroupMembers {
    pub members: Vec<ConsumerGroupMember>,
}

/// Consumer group member details (storage version)
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerGroupMember {
    pub member_id: Vec<u8>,
    pub client_id: Vec<u8>,
    pub client_host: String,
    pub assignments: Vec<MemberAssignment>,
}

/// Member partition assignment
#[derive(Debug, Clone, PartialEq)]
pub struct MemberAssignment {
    pub topic: String,
    pub partitions: Vec<i32>,
}

/// Consumer group offset information
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerGroupOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub lag: i64,
    pub metadata: String,
    pub committed_at: Option<Timestamp>,
}

/// Consumer group metrics
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ConsumerGroupMetrics {
    pub member_count: i32,
    pub partition_count: i32,
    pub total_lag: i64,
    pub messages_per_second: f64,
    pub bytes_per_second: f64,
    pub last_activity: Option<Timestamp>,
}

// Custom Serialize/Deserialize for ConsumerGroupMetrics
// (needed by monitoring module, converts Timestamp to/from i64)
impl Serialize for ConsumerGroupMetrics {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("ConsumerGroupMetrics", 7)?;
        state.serialize_field("member_count", &self.member_count)?;
        state.serialize_field("partition_count", &self.partition_count)?;
        state.serialize_field("total_lag", &self.total_lag)?;
        state.serialize_field("messages_per_second", &self.messages_per_second)?;
        state.serialize_field("bytes_per_second", &self.bytes_per_second)?;
        let last_activity_millis = self.last_activity.as_ref().map(prost_timestamp_to_millis);
        state.serialize_field("last_activity", &last_activity_millis)?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for ConsumerGroupMetrics {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Helper {
            member_count: i32,
            partition_count: i32,
            total_lag: i64,
            messages_per_second: f64,
            bytes_per_second: f64,
            last_activity: Option<i64>,
        }

        let helper = Helper::deserialize(deserializer)?;
        Ok(ConsumerGroupMetrics {
            member_count: helper.member_count,
            partition_count: helper.partition_count,
            total_lag: helper.total_lag,
            messages_per_second: helper.messages_per_second,
            bytes_per_second: helper.bytes_per_second,
            last_activity: helper.last_activity.map(millis_to_timestamp),
        })
    }
}

// ============================================================================
// Request/Response Data Types
// ============================================================================

// ============================================================================
// Request/Response Data Types
// ============================================================================

/// Data returned by create_consumer_group service method
#[derive(Debug, Clone, PartialEq)]
pub struct CreateConsumerGroupData {
    pub group_id: Vec<u8>,
    pub group_info: Option<ConsumerGroupInfo>,
    pub created_at: Option<Timestamp>,
}

/// Data returned by list_consumer_groups service method
#[derive(Debug, Clone, PartialEq)]
pub struct ListConsumerGroupsData {
    pub groups: Vec<ConsumerGroupInfo>,
    pub total_count: i32,
    pub next_page_token: String,
}

/// Data returned by get_consumer_group_info service method
#[derive(Debug, Clone, PartialEq)]
pub struct GetConsumerGroupInfoData {
    pub group_info: Option<ConsumerGroupInfo>,
    pub members: Vec<ConsumerGroupMemberInfo>,
    pub offsets: Vec<ConsumerGroupOffset>,
    pub metrics: Option<ConsumerGroupMetrics>,
}

/// Data returned by delete_consumer_group service method
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DeleteConsumerGroupData {
    pub success: bool,
    pub deleted_at: Option<Timestamp>,
}

/// Data returned by reset_consumer_group_offset service method
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ResetConsumerGroupOffsetData {
    pub success: bool,
    pub new_offset: i64,
    pub reset_at: Option<Timestamp>,
}

// ============================================================================
// Request Validation Methods
// ============================================================================

impl CreateConsumerGroupRequest {
    pub fn validate(&self) -> Result<()> {
        if self.group_id.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "group_id is required"));
        }
        Ok(())
    }
}

impl DeleteConsumerGroupRequest {
    pub fn validate(&self) -> Result<()> {
        if self.group_id.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "group_id is required"));
        }
        Ok(())
    }
}

impl GetConsumerGroupInfoRequest {
    pub fn validate(&self) -> Result<()> {
        if self.group_id.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "group_id is required"));
        }
        Ok(())
    }
}

impl ResetConsumerGroupOffsetRequest {
    pub fn validate(&self) -> Result<()> {
        if self.group_id.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "group_id is required"));
        }
        validate_topic_name(&self.topic)?;
        Ok(())
    }
}
