//! Message Consumption Domain Models
//!
//! Domain models matching generated proto types EXACTLY.
//! NO custom types, NO logic in conversions (00-CORE.md).

// External crates
use prost_types::Timestamp;
use std::collections::HashMap;

// Crate modules
use crate::infrastructure::{validate_topic_name, Error, ErrorCode, Result};

// ============================================================================
// Request Types
// ============================================================================

/// Subscribe request
#[derive(Debug, Clone)]
pub struct SubscribeRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub consumer_group: String,
    pub consumer_id: Vec<u8>,
    pub auto_commit: bool,
    pub max_messages: i32,
    pub timeout_ms: i64,
    pub source_service: Option<String>,
    pub event_types: Vec<String>,
}

/// Subscribe with offset request
#[derive(Debug, Clone)]
pub struct SubscribeWithOffsetRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub consumer_group: String,
    pub consumer_id: Vec<u8>,
    pub offset: i64,
    pub auto_commit: bool,
    pub max_messages: i32,
    pub timeout_ms: i64,
    pub source_service: Option<String>,
}

/// Subscribe to partition request
#[derive(Debug, Clone)]
pub struct SubscribeToPartitionRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub partition: i32,
    pub consumer_group: String,
    pub consumer_id: Vec<u8>,
    pub offset: i64,
    pub auto_commit: bool,
    pub max_messages: i32,
    pub timeout_ms: i64,
    pub source_service: Option<String>,
}

/// Commit offset request
#[derive(Debug, Clone)]
pub struct CommitOffsetRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub consumer_group: String,
    pub consumer_id: Vec<u8>,
    pub timestamp: Option<Timestamp>,
}

/// Handle failed message request
#[derive(Debug, Clone)]
pub struct HandleFailedMessageRequest {
    pub correlation_id: Vec<u8>,
    pub original_topic: String,
    pub original_partition: i32,
    pub original_offset: i64,
    pub message_key: Option<String>,
    pub message_payload: Vec<u8>,
    pub error_reason: String,
    pub error_code: Option<String>,
    pub source_service: Option<String>,
}

/// Retry message request
#[derive(Debug, Clone)]
pub struct RetryMessageRequest {
    pub correlation_id: Vec<u8>,
    pub dlq_message_id: Vec<u8>,
}

/// List DLQ messages request
#[derive(Debug, Clone)]
pub struct ListDlqMessagesRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub page_size: i32,
    pub page_token: String,
}

// ============================================================================
// Domain Models
// ============================================================================

/// Consumed message
#[derive(Debug, Clone)]
pub struct ConsumedMessage {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<String>,
    pub value: Vec<u8>,
    pub headers: HashMap<String, String>,
    pub timestamp: Option<Timestamp>,
    pub correlation_id: Vec<u8>,
    pub source_service: Option<String>,
    pub event_type: Option<String>,
    pub event_version: Option<String>,
    pub schema_id: Option<Vec<u8>>,
    pub is_redelivery: bool,
    pub delivery_attempt: i32,
}

/// Dead Letter Queue message entry
#[derive(Debug, Clone)]
pub struct DeadLetterQueueMessage {
    pub dlq_message_id: Vec<u8>,
    pub original_topic: String,
    pub original_partition: i32,
    pub original_offset: i64,
    pub message_key: Option<String>,
    pub message_payload: Vec<u8>,
    pub error_reason: String,
    pub error_code: Option<String>,
    pub source_service: Option<String>,
    pub correlation_id: Vec<u8>,
    pub retry_count: i32,
    pub next_retry_at: Option<Timestamp>,
    pub created_at: Option<Timestamp>,
    pub last_attempt_at: Option<Timestamp>,
    pub status: i32,
}

// ============================================================================
// Request/Response Data Types
// ============================================================================

/// Data returned by commit_offset service method
#[derive(Debug, Clone)]
pub struct CommitOffsetData {
    pub committed_offset: i64,
    pub committed_at: Option<Timestamp>,
}

/// Data returned by handle_failed_message service method
#[derive(Debug, Clone)]
pub struct HandleFailedMessageData {
    pub dlq_message_id: Vec<u8>,
    pub dlq_topic: String,
    pub dlq_entry: Option<DeadLetterQueueMessage>,
}

/// Data returned by retry_message service method
#[derive(Debug, Clone)]
pub struct RetryMessageData {
    pub dlq_message_id: Vec<u8>,
    pub new_retry_count: i32,
    pub next_retry_at: Option<Timestamp>,
}

/// Data returned by list_dlq_messages service method
#[derive(Debug, Clone)]
pub struct ListDlqMessagesData {
    pub messages: Vec<DeadLetterQueueMessage>,
    pub total_count: i32,
    pub page_size: i32,
    pub next_page_token: String,
}

// ============================================================================
// Request Validation Methods
// ============================================================================

impl SubscribeRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;

        if self.consumer_group.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "consumer_group is required",
            ));
        }

        Ok(())
    }
}

impl SubscribeWithOffsetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;

        if self.consumer_group.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "consumer_group is required",
            ));
        }
        if self.offset < 0 {
            return Err(Error::new(ErrorCode::InvalidInput, "offset must be >= 0"));
        }

        Ok(())
    }
}

impl SubscribeToPartitionRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;

        if self.consumer_group.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "consumer_group is required",
            ));
        }
        if self.partition < 0 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "partition must be >= 0",
            ));
        }
        if self.offset < 0 {
            return Err(Error::new(ErrorCode::InvalidInput, "offset must be >= 0"));
        }

        Ok(())
    }
}

impl CommitOffsetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;

        if self.consumer_group.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "consumer_group is required",
            ));
        }
        if self.offset < 0 {
            return Err(Error::new(ErrorCode::InvalidInput, "offset must be >= 0"));
        }

        Ok(())
    }
}

impl HandleFailedMessageRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.original_topic)?;

        if self.original_partition < 0 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "original_partition must be >= 0",
            ));
        }
        if self.original_offset < 0 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "original_offset must be >= 0",
            ));
        }
        if self.error_reason.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "error_reason is required",
            ));
        }

        Ok(())
    }
}

impl RetryMessageRequest {
    pub fn validate(&self) -> Result<()> {
        if self.dlq_message_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "dlq_message_id is required",
            ));
        }
        Ok(())
    }
}

impl ListDlqMessagesRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;

        if self.page_size <= 0 {
            return Err(Error::new(ErrorCode::InvalidInput, "page_size must be > 0"));
        }

        Ok(())
    }
}
