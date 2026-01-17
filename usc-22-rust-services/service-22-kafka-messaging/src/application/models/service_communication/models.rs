//! Service Communication Domain Models
//!
//! Domain entities for inter-service messaging operations.
//! Types match generated proto EXACTLY (00-CORE.md rule).

use prost_types::Timestamp;
use std::collections::HashMap;

use crate::infrastructure::{
    validate_message_payload, validate_service_name, validate_target_service, Error, Result,
};

// ============================================================================
// Domain Models - Match Generated Proto EXACTLY
// ============================================================================

/// Send message data (returned by service layer)
#[derive(Debug, Clone, PartialEq)]
pub struct SendMessageData {
    pub message_id: Vec<u8>,        // ✅ Match proto: Vec<u8>
    pub status: i32,                // ✅ Match proto: i32 (NOT enum)
    pub sent_at: Option<Timestamp>, // ✅ Match proto: Option<Timestamp>
}

/// Send batch messages data (returned by service layer)
#[derive(Debug, Clone, PartialEq)]
pub struct SendBatchMessagesData {
    pub batch_id: Vec<u8>,                // ✅ Match proto: Vec<u8>
    pub sent_count: i32,                  // ✅ Match proto: i32
    pub failed_count: i32,                // ✅ Match proto: i32
    pub results: Vec<BatchMessageResult>, // ✅ Match proto: Vec<BatchMessageResult>
    pub sent_at: Option<Timestamp>,       // ✅ Match proto: Option<Timestamp>
}

/// Batch message result
#[derive(Debug, Clone, PartialEq)]
pub struct BatchMessageResult {
    pub message_id: Vec<u8>,   // ✅ Match proto: Vec<u8>
    pub success: bool,         // ✅ Match proto: bool
    pub status: i32,           // ✅ Match proto: i32 (NOT enum)
    pub error_message: String, // ✅ Match proto: String
}

/// Request-Reply data (returned by service layer)
#[derive(Debug, Clone, PartialEq)]
pub struct RequestReplyData {
    pub request_id: Vec<u8>,                       // ✅ Match proto: Vec<u8>
    pub response_payload: Vec<u8>,                 // ✅ Match proto: Vec<u8>
    pub response_headers: HashMap<String, String>, // ✅ Match proto: HashMap
    pub responded_at: Option<Timestamp>,           // ✅ Match proto: Option<Timestamp>
    pub latency_ms: i64,                           // ✅ Match proto: i64
}

/// Broadcast message data (returned by service layer)
#[derive(Debug, Clone, PartialEq)]
pub struct BroadcastMessageData {
    pub broadcast_id: Vec<u8>,           // ✅ Match proto: Vec<u8>
    pub recipients_count: i32,           // ✅ Match proto: i32
    pub recipient_services: Vec<String>, // ✅ Match proto: Vec<String>
    pub broadcast_at: Option<Timestamp>, // ✅ Match proto: Option<Timestamp>
}

/// Get message status data (returned by service layer)
#[derive(Debug, Clone, PartialEq)]
pub struct GetMessageStatusData {
    pub found: bool,                     // ✅ Match proto: bool
    pub message_id: Vec<u8>,             // ✅ Match proto: Vec<u8>
    pub status: i32,                     // ✅ Match proto: i32 (NOT enum)
    pub created_at: Option<Timestamp>,   // ✅ Match proto: Option<Timestamp>
    pub delivered_at: Option<Timestamp>, // ✅ Match proto: Option<Timestamp>
    pub retry_count: i32,                // ✅ Match proto: i32
    pub error_message: String,           // ✅ Match proto: String
}

// ============================================================================
// Request Types (for service layer input)
// ============================================================================

/// Send message request
#[derive(Debug, Clone)]
pub struct SendMessageRequest {
    pub correlation_id: Vec<u8>,          // ✅ Match proto: Vec<u8>
    pub target_service: String,           // ✅ Match proto: String
    pub message_type: String,             // ✅ Match proto: String
    pub payload: Vec<u8>,                 // ✅ Match proto: Vec<u8>
    pub headers: HashMap<String, String>, // ✅ Match proto: HashMap
    pub source_service: String,           // ✅ Match proto: String
    pub priority: i32,                    // ✅ Match proto: i32 (NOT enum)
    pub ttl_ms: i64,                      // ✅ Match proto: i64
    pub require_ack: bool,                // ✅ Match proto: bool
}

/// Send batch messages request
#[derive(Debug, Clone)]
pub struct SendBatchMessagesRequest {
    pub correlation_id: Vec<u8>,           // ✅ Match proto: Vec<u8>
    pub messages: Vec<SendMessageRequest>, // ✅ Match proto: Vec<SendMessageRequest>
    pub source_service: String,            // ✅ Match proto: String
    pub ordered: bool,                     // ✅ Match proto: bool
}

/// Request-Reply request
#[derive(Debug, Clone)]
pub struct RequestReplyRequest {
    pub correlation_id: Vec<u8>,          // ✅ Match proto: Vec<u8>
    pub target_service: String,           // ✅ Match proto: String
    pub request_type: String,             // ✅ Match proto: String
    pub request_payload: Vec<u8>,         // ✅ Match proto: Vec<u8>
    pub headers: HashMap<String, String>, // ✅ Match proto: HashMap
    pub source_service: String,           // ✅ Match proto: String
    pub timeout_ms: i64,                  // ✅ Match proto: i64
}

/// Broadcast message request
#[derive(Debug, Clone)]
pub struct BroadcastMessageRequest {
    pub correlation_id: Vec<u8>,          // ✅ Match proto: Vec<u8>
    pub target_services: Vec<String>,     // ✅ Match proto: Vec<String>
    pub message_type: String,             // ✅ Match proto: String
    pub payload: Vec<u8>,                 // ✅ Match proto: Vec<u8>
    pub headers: HashMap<String, String>, // ✅ Match proto: HashMap
    pub source_service: String,           // ✅ Match proto: String
    pub exclude_self: bool,               // ✅ Match proto: bool
}

/// Get message status request
#[derive(Debug, Clone)]
pub struct GetMessageStatusRequest {
    pub correlation_id: Vec<u8>, // ✅ Match proto: Vec<u8>
    pub message_id: Vec<u8>,     // ✅ Match proto: Vec<u8>
}

/// Subscribe to service request
#[derive(Debug, Clone)]
pub struct SubscribeToServiceRequest {
    pub correlation_id: Vec<u8>,           // ✅ Match proto: Vec<u8>
    pub service_name: String,              // ✅ Match proto: String
    pub message_types: Vec<String>,        // ✅ Match proto: Vec<String>
    pub consumer_id: Vec<u8>,              // ✅ Match proto: Vec<u8>
    pub from_timestamp: Option<Timestamp>, // ✅ Match proto: Option<Timestamp>
}

// ============================================================================
// Internal Types (for repository/business logic)
// ============================================================================

/// Service message (for streaming)
#[derive(Debug, Clone)]
pub struct ServiceMessage {
    pub message_id: Vec<u8>,              // ✅ Vec<u8>
    pub source_service: String,           // ✅ String
    pub target_service: String,           // ✅ String
    pub message_type: String,             // ✅ String
    pub payload: Vec<u8>,                 // ✅ Vec<u8>
    pub headers: HashMap<String, String>, // ✅ HashMap
    pub correlation_id: Vec<u8>,          // ✅ Vec<u8>
    pub priority: i32,                    // ✅ i32 (NOT enum)
    pub sent_at: Option<Timestamp>,       // ✅ Option<Timestamp>
    pub received_at: Option<Timestamp>,   // ✅ Option<Timestamp>
}

/// Internal message record for ScyllaDB persistence
#[derive(Debug, Clone)]
pub struct MessageRecord {
    pub message_id: Vec<u8>,              // ✅ Vec<u8>
    pub source_service: String,           // ✅ String
    pub target_service: String,           // ✅ String
    pub message_type: String,             // ✅ String
    pub payload: Vec<u8>,                 // ✅ Vec<u8>
    pub headers: HashMap<String, String>, // ✅ HashMap
    pub correlation_id: Vec<u8>,          // ✅ Vec<u8>
    pub priority: i32,                    // ✅ i32 (NOT enum)
    pub ttl_ms: i64,                      // ✅ i64
    pub require_ack: bool,                // ✅ bool
    pub status: i32,                      // ✅ i32 (NOT enum)
    pub retry_count: i32,                 // ✅ i32
    pub created_at: Option<Timestamp>,    // ✅ Option<Timestamp>
    pub sent_at: Option<Timestamp>,       // ✅ Option<Timestamp>
    pub delivered_at: Option<Timestamp>,  // ✅ Option<Timestamp>
    pub error_message: String,            // ✅ String
}

// ============================================================================
// Validation Methods (for business logic)
// ============================================================================

impl SendMessageRequest {
    pub fn validate(&self) -> Result<()> {
        validate_target_service(&self.target_service)?;
        validate_message_payload(&self.payload)?;

        if self.message_type.is_empty() {
            return Err(Error::InvalidInput("message_type required".to_string()));
        }

        Ok(())
    }
}

impl SendBatchMessagesRequest {
    pub fn validate(&self) -> Result<()> {
        if self.messages.is_empty() {
            return Err(Error::InvalidInput(
                "at least one message is required".to_string(),
            ));
        }
        for msg in &self.messages {
            msg.validate()?;
        }
        Ok(())
    }
}

impl RequestReplyRequest {
    pub fn validate(&self) -> Result<()> {
        validate_target_service(&self.target_service)?;

        if self.request_type.is_empty() {
            return Err(Error::InvalidInput("request_type required".to_string()));
        }
        if self.timeout_ms <= 0 {
            return Err(Error::InvalidInput(
                "timeout_ms must be positive".to_string(),
            ));
        }

        Ok(())
    }
}

impl BroadcastMessageRequest {
    pub fn validate(&self) -> Result<()> {
        if self.target_services.is_empty() {
            return Err(Error::InvalidInput(
                "at least one target_service is required".to_string(),
            ));
        }

        if self.message_type.is_empty() {
            return Err(Error::InvalidInput("message_type required".to_string()));
        }

        Ok(())
    }
}

impl GetMessageStatusRequest {
    pub fn validate(&self) -> Result<()> {
        if self.message_id.is_empty() {
            return Err(Error::InvalidInput("message_id required".to_string()));
        }
        Ok(())
    }
}

impl SubscribeToServiceRequest {
    pub fn validate(&self) -> Result<()> {
        validate_service_name(&self.service_name)?;

        if self.consumer_id.is_empty() {
            return Err(Error::InvalidInput("consumer_id required".to_string()));
        }

        Ok(())
    }
}

// ============================================================================
// Constants for Status and Priority (match proto enum values)
// ============================================================================

/// Message status constants (match proto MessageStatus enum)
pub mod message_status {
    pub const UNSPECIFIED: i32 = 0;
    pub const PENDING: i32 = 1;
    pub const SENT: i32 = 2;
    pub const DELIVERED: i32 = 3;
    pub const FAILED: i32 = 4;
    pub const EXPIRED: i32 = 5;
}

/// Message priority constants (match proto MessagePriority enum)
pub mod message_priority {
    pub const NORMAL: i32 = 0;
    pub const HIGH: i32 = 1;
    pub const URGENT: i32 = 2;
}
