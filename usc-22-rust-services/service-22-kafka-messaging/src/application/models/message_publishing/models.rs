//! Message Publishing Domain Models
//!
//! Domain models matching generated proto types EXACTLY.
//! NO custom types, NO logic in conversions (00-CORE.md).

// External crates
use prost_types::Timestamp;
use std::collections::HashMap;

// Crate modules
use crate::infrastructure::{
    validate_message_payload, validate_topic_name, Error, ErrorCode, Result,
};

// ============================================================================
// Request Types
// ============================================================================

/// Publish message request
#[derive(Debug, Clone)]
pub struct PublishMessageRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub key: Option<String>,
    pub value: Vec<u8>,
    pub headers: HashMap<String, String>,
    pub partition: Option<i32>,
    pub timestamp: Option<Timestamp>,
    pub source_service: Option<String>,
    pub user_id: Vec<u8>,
}

/// Publish batch request
#[derive(Debug, Clone)]
pub struct PublishBatchRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub messages: Vec<BatchMessage>,
    pub ordered: bool,
    pub batch_size: i32,
    pub source_service: Option<String>,
    pub user_id: Vec<u8>,
}

/// Publish JSON message request
#[derive(Debug, Clone)]
pub struct PublishJsonMessageRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub key: Option<String>,
    pub json_data: String,
    pub headers: HashMap<String, String>,
    pub partition: Option<i32>,
    pub timestamp: Option<Timestamp>,
    pub source_service: Option<String>,
    pub user_id: Vec<u8>,
}

/// Publish with headers request
#[derive(Debug, Clone)]
pub struct PublishWithHeadersRequest {
    pub correlation_id: Vec<u8>,
    pub topic: String,
    pub key: Option<String>,
    pub value: Vec<u8>,
    pub headers: HashMap<String, String>,
    pub partition: Option<i32>,
    pub timestamp: Option<Timestamp>,
    pub source_service: Option<String>,
    pub event_type: Option<String>,
    pub event_version: Option<String>,
    pub schema_id: Option<Vec<u8>>,
    pub user_id: Vec<u8>,
}

// ============================================================================
// Domain Models
// ============================================================================

/// Batch message
#[derive(Debug, Clone)]
pub struct BatchMessage {
    pub key: Option<String>,
    pub value: Vec<u8>,
    pub headers: HashMap<String, String>,
    pub partition: Option<i32>,
    pub timestamp: Option<Timestamp>,
    pub correlation_id: Vec<u8>,
}

/// Batch result
#[derive(Debug, Clone)]
pub struct BatchResult {
    pub message_id: Vec<u8>,
    pub success: bool,
    pub offset: i64,
    pub partition: i32,
    pub error_message: Option<String>,
}

// ============================================================================
// Request/Response Data Types
// ============================================================================

/// Data returned by publish_message service method
#[derive(Debug, Clone)]
pub struct PublishMessageData {
    pub message_id: Vec<u8>,
    pub offset: i64,
    pub partition: i32,
    pub published_at: Option<Timestamp>,
}

/// Data returned by publish_batch service method
#[derive(Debug, Clone)]
pub struct PublishBatchData {
    pub batch_id: Vec<u8>,
    pub published_count: i32,
    pub failed_count: i32,
    pub results: Vec<BatchResult>,
    pub published_at: Option<Timestamp>,
    pub status: i32,
}

// ============================================================================
// Request Validation Methods
// ============================================================================

impl PublishMessageRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;
        validate_message_payload(&self.value)?;
        Ok(())
    }
}

impl PublishBatchRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;

        if self.messages.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "messages cannot be empty",
            ));
        }

        Ok(())
    }
}

impl PublishJsonMessageRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;

        if self.json_data.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "json_data is required"));
        }

        Ok(())
    }
}

impl PublishWithHeadersRequest {
    pub fn validate(&self) -> Result<()> {
        validate_topic_name(&self.topic)?;
        validate_message_payload(&self.value)?;
        Ok(())
    }
}
