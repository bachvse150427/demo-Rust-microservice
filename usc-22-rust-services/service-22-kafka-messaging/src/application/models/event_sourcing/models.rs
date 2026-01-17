//! Event Sourcing Domain Models
//!
//! Domain models matching generated proto types EXACTLY.
//! NO custom types, NO logic in conversions (00-CORE.md).

// External crates
use prost_types::Timestamp;
use std::collections::HashMap;

// Crate modules
use crate::infrastructure::{Error, ErrorCode, Result};

// ============================================================================
// Request Types
// ============================================================================

/// Store event request
#[derive(Debug, Clone)]
pub struct StoreEventRequest {
    pub correlation_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub event_type: String,
    pub event_data: Vec<u8>,
    pub metadata: HashMap<String, String>,
    pub expected_version: i64,
    pub causation_id: Option<Vec<u8>>,
    pub source_service: Option<String>,
}

/// Store batch events request
#[derive(Debug, Clone)]
pub struct StoreBatchEventsRequest {
    pub correlation_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub events: Vec<BatchEventData>,
    pub expected_version: i64,
    pub source_service: Option<String>,
}

/// Get events request
#[derive(Debug, Clone)]
pub struct GetEventsRequest {
    pub correlation_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub from_sequence: i64,
    pub to_sequence: i64,
    pub max_count: i32,
}

/// Get events by type request
#[derive(Debug, Clone)]
pub struct GetEventsByTypeRequest {
    pub correlation_id: Vec<u8>,
    pub event_type: String,
    pub from_timestamp: Option<Timestamp>,
    pub to_timestamp: Option<Timestamp>,
    pub page_size: i32,
    pub page_token: String,
}

/// Reconstruct state request
#[derive(Debug, Clone)]
pub struct ReconstructStateRequest {
    pub correlation_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub up_to_sequence: i64,
    pub use_snapshot: bool,
}

/// Get snapshot request
#[derive(Debug, Clone)]
pub struct GetSnapshotRequest {
    pub correlation_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
}

/// Create snapshot request
#[derive(Debug, Clone)]
pub struct CreateSnapshotRequest {
    pub correlation_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub state_data: Vec<u8>,
    pub version: i64,
    pub source_service: Option<String>,
}

/// Subscribe to events request
#[derive(Debug, Clone)]
pub struct SubscribeToEventsRequest {
    pub correlation_id: Vec<u8>,
    pub aggregate_types: Vec<String>,
    pub event_types: Vec<String>,
    pub from_global_position: i64,
    pub consumer_group: Option<String>,
    pub consumer_id: Vec<u8>,
}

// ============================================================================
// Data Types
// ============================================================================

/// Store event data
#[derive(Debug, Clone, PartialEq)]
pub struct StoreEventData {
    pub event_id: Vec<u8>,
    pub sequence_number: i64,
    pub global_position: i64,
    pub stored_at: Option<Timestamp>,
}

/// Store batch events data
#[derive(Debug, Clone, PartialEq)]
pub struct StoreBatchEventsData {
    pub event_ids: Vec<Vec<u8>>,
    pub first_sequence_number: i64,
    pub last_sequence_number: i64,
    pub stored_at: Option<Timestamp>,
}

/// Get events data
#[derive(Debug, Clone, PartialEq)]
pub struct GetEventsData {
    pub events: Vec<StoredEvent>,
    pub total_count: i32,
    pub next_page_token: String,
}

/// Reconstruct state data
#[derive(Debug, Clone, PartialEq)]
pub struct ReconstructStateData {
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub state_data: Vec<u8>,
    pub current_version: i64,
    pub events_applied: i32,
    pub last_event_at: Option<Timestamp>,
    pub from_snapshot: bool,
}

/// Get snapshot data
#[derive(Debug, Clone, PartialEq)]
pub struct GetSnapshotData {
    pub found: bool,
    pub snapshot: Option<AggregateSnapshot>,
}

/// Create snapshot data
#[derive(Debug, Clone, PartialEq)]
pub struct CreateSnapshotData {
    pub snapshot_id: Vec<u8>,
    pub created_at: Option<Timestamp>,
}

// ============================================================================
// Core Domain Types
// ============================================================================

/// Stored event
#[derive(Debug, Clone, PartialEq)]
pub struct StoredEvent {
    pub event_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub event_type: String,
    pub event_data: Vec<u8>,
    pub metadata: HashMap<String, String>,
    pub sequence_number: i64,
    pub global_position: i64,
    pub correlation_id: Vec<u8>,
    pub causation_id: Option<Vec<u8>>,
    pub source_service: Option<String>,
    pub created_at: Option<Timestamp>,
}

/// Aggregate snapshot
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateSnapshot {
    pub snapshot_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub state_data: Vec<u8>,
    pub version: i64,
    pub created_at: Option<Timestamp>,
    pub source_service: Option<String>,
}

/// Batch event data
#[derive(Debug, Clone, PartialEq)]
pub struct BatchEventData {
    pub event_type: String,
    pub event_data: Vec<u8>,
    pub metadata: HashMap<String, String>,
    pub causation_id: Option<Vec<u8>>,
}

/// Event notification
#[derive(Debug, Clone, PartialEq)]
pub struct EventNotification {
    pub event: Option<StoredEvent>,
    pub global_position: i64,
    pub received_at: Option<Timestamp>,
}

// ============================================================================
// Storage Types
// ============================================================================

/// Stored event storage
#[derive(Debug, Clone, PartialEq)]
pub struct StoredEventStorage {
    pub event_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub event_type: String,
    pub event_data: Vec<u8>,
    pub metadata_blob: Vec<u8>,
    pub sequence_number: i64,
    pub global_position: i64,
    pub correlation_id: Vec<u8>,
    pub causation_id: Option<Vec<u8>>,
    pub source_service: Option<String>,
    pub created_at: Option<Timestamp>,
}

/// Aggregate snapshot storage
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateSnapshotStorage {
    pub snapshot_id: Vec<u8>,
    pub aggregate_id: Vec<u8>,
    pub aggregate_type: String,
    pub state_data: Vec<u8>,
    pub version: i64,
    pub created_at: Option<Timestamp>,
    pub source_service: Option<String>,
}

// ============================================================================
// Request Validation Methods
// ============================================================================

impl StoreEventRequest {
    pub fn validate(&self) -> Result<()> {
        if self.aggregate_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if self.aggregate_type.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }
        if self.event_type.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "event_type is required",
            ));
        }
        Ok(())
    }
}

impl StoreBatchEventsRequest {
    pub fn validate(&self) -> Result<()> {
        if self.aggregate_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if self.aggregate_type.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }
        if self.events.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "events is required"));
        }
        Ok(())
    }
}

impl GetEventsRequest {
    pub fn validate(&self) -> Result<()> {
        if self.aggregate_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if self.aggregate_type.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }
        if self.from_sequence < 0 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "from_sequence must be >= 0",
            ));
        }
        if self.to_sequence < 0 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "to_sequence must be >= 0",
            ));
        }
        Ok(())
    }
}

impl GetEventsByTypeRequest {
    pub fn validate(&self) -> Result<()> {
        if self.event_type.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "event_type is required",
            ));
        }
        if self.page_size <= 0 {
            return Err(Error::new(ErrorCode::InvalidInput, "page_size must be > 0"));
        }
        Ok(())
    }
}

impl ReconstructStateRequest {
    pub fn validate(&self) -> Result<()> {
        if self.aggregate_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if self.aggregate_type.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }
        Ok(())
    }
}

impl GetSnapshotRequest {
    pub fn validate(&self) -> Result<()> {
        if self.aggregate_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if self.aggregate_type.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }
        Ok(())
    }
}

impl CreateSnapshotRequest {
    pub fn validate(&self) -> Result<()> {
        if self.aggregate_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_id is required",
            ));
        }
        if self.aggregate_type.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "aggregate_type is required",
            ));
        }
        if self.state_data.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "state_data is required",
            ));
        }
        Ok(())
    }
}

impl SubscribeToEventsRequest {
    pub fn validate(&self) -> Result<()> {
        if self.consumer_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "consumer_id is required",
            ));
        }
        if self.from_global_position < 0 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "from_global_position must be >= 0",
            ));
        }
        Ok(())
    }
}
