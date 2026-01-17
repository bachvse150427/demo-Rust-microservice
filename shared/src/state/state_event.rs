//! State Change Events
//!
//! Event types for distributed state synchronization via Kafka.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::VersionVector;

/// State change event for Kafka
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateChangeEvent {
    /// Unique event ID (UUID v7)
    pub event_id: Uuid,
    /// Correlation ID for tracing (UUID v7)
    pub correlation_id: Option<Uuid>,
    /// Source service ID
    pub source_service: String,
    /// Source node ID
    pub source_node: String,
    /// Entity type (e.g., "user", "wallet", "order")
    pub entity_type: String,
    /// Entity ID (UUID v7)
    pub entity_id: Uuid,
    /// Change type
    pub change_type: ChangeType,
    /// Version vector for causality tracking
    pub version: VersionVector,
    /// Timestamp
    pub timestamp: DateTime<Utc>,
    /// Payload (JSON serialized)
    pub payload: serde_json::Value,
    /// Metadata
    pub metadata: EventMetadata,
}

impl StateChangeEvent {
    /// Create new state change event
    pub fn new(
        source_service: impl Into<String>,
        source_node: impl Into<String>,
        entity_type: impl Into<String>,
        entity_id: Uuid,
        change_type: ChangeType,
        payload: serde_json::Value,
    ) -> Self {
        Self {
            event_id: Uuid::now_v7(),
            correlation_id: None,
            source_service: source_service.into(),
            source_node: source_node.into(),
            entity_type: entity_type.into(),
            entity_id,
            change_type,
            version: VersionVector::new(),
            timestamp: Utc::now(),
            payload,
            metadata: EventMetadata::default(),
        }
    }

    /// Set correlation ID
    pub fn with_correlation_id(mut self, id: Uuid) -> Self {
        self.correlation_id = Some(id);
        self
    }

    /// Set version vector
    pub fn with_version(mut self, version: VersionVector) -> Self {
        self.version = version;
        self
    }

    /// Set metadata
    pub fn with_metadata(mut self, metadata: EventMetadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Get Kafka topic for this event
    pub fn topic(&self) -> String {
        format!("usc.state.{}", self.entity_type)
    }

    /// Get Kafka key for partitioning
    pub fn key(&self) -> String {
        self.entity_id.to_string()
    }

    /// Serialize to bytes
    pub fn to_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    /// Deserialize from bytes
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

/// Change type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeType {
    /// Entity created
    Created,
    /// Entity updated
    Updated,
    /// Entity deleted
    Deleted,
    /// Entity state transition
    StateTransition,
}

/// Event metadata
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EventMetadata {
    /// Schema version
    pub schema_version: u32,
    /// Retry count
    pub retry_count: u32,
    /// Original timestamp (for retries)
    pub original_timestamp: Option<DateTime<Utc>>,
    /// Custom attributes
    #[serde(default)]
    pub attributes: std::collections::HashMap<String, String>,
}

impl EventMetadata {
    /// Create new metadata
    pub fn new(schema_version: u32) -> Self {
        Self {
            schema_version,
            ..Default::default()
        }
    }

    /// Add attribute
    pub fn with_attribute(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.attributes.insert(key.into(), value.into());
        self
    }

    /// Increment retry count
    pub fn increment_retry(&mut self) {
        if self.retry_count == 0 {
            self.original_timestamp = Some(Utc::now());
        }
        self.retry_count += 1;
    }
}

/// State sync acknowledgment
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateAckEvent {
    /// Original event ID
    pub event_id: Uuid,
    /// Acknowledging service
    pub ack_service: String,
    /// Acknowledging node
    pub ack_node: String,
    /// Acknowledgment status
    pub status: AckStatus,
    /// Timestamp
    pub timestamp: DateTime<Utc>,
    /// Error message (if failed)
    pub error: Option<String>,
}

impl StateAckEvent {
    /// Create success acknowledgment
    pub fn success(event_id: Uuid, service: impl Into<String>, node: impl Into<String>) -> Self {
        Self {
            event_id,
            ack_service: service.into(),
            ack_node: node.into(),
            status: AckStatus::Success,
            timestamp: Utc::now(),
            error: None,
        }
    }

    /// Create failure acknowledgment
    pub fn failure(
        event_id: Uuid,
        service: impl Into<String>,
        node: impl Into<String>,
        error: impl Into<String>,
    ) -> Self {
        Self {
            event_id,
            ack_service: service.into(),
            ack_node: node.into(),
            status: AckStatus::Failed,
            timestamp: Utc::now(),
            error: Some(error.into()),
        }
    }

    /// Serialize to bytes
    pub fn to_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    /// Deserialize from bytes
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

/// Acknowledgment status
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckStatus {
    /// Successfully processed
    Success,
    /// Processing failed
    Failed,
    /// Skipped (duplicate or outdated)
    Skipped,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_state_change_event_creation() {
        let entity_id = Uuid::now_v7();
        let event = StateChangeEvent::new(
            "service-05-wallet",
            "node-1",
            "balance",
            entity_id,
            ChangeType::Updated,
            serde_json::json!({"amount": 100}),
        );

        assert_eq!(event.source_service, "service-05-wallet");
        assert_eq!(event.entity_type, "balance");
        assert_eq!(event.entity_id, entity_id);
        assert_eq!(event.change_type, ChangeType::Updated);
    }

    #[test]
    fn test_event_topic_and_key() {
        let entity_id = Uuid::now_v7();
        let event = StateChangeEvent::new(
            "service-05-wallet",
            "node-1",
            "balance",
            entity_id,
            ChangeType::Updated,
            serde_json::json!({}),
        );

        assert_eq!(event.topic(), "usc.state.balance");
        assert_eq!(event.key(), entity_id.to_string());
    }

    #[test]
    fn test_event_serialization() {
        let entity_id = Uuid::now_v7();
        let event = StateChangeEvent::new(
            "service-05-wallet",
            "node-1",
            "balance",
            entity_id,
            ChangeType::Created,
            serde_json::json!({"amount": 0}),
        );

        let bytes = event.to_bytes().unwrap();
        let restored = StateChangeEvent::from_bytes(&bytes).unwrap();

        assert_eq!(event.event_id, restored.event_id);
        assert_eq!(event.entity_id, restored.entity_id);
    }

    #[test]
    fn test_ack_event() {
        let event_id = Uuid::now_v7();
        let ack = StateAckEvent::success(event_id, "service-04-blockchain", "node-2");

        assert_eq!(ack.event_id, event_id);
        assert_eq!(ack.status, AckStatus::Success);
        assert!(ack.error.is_none());
    }

    #[test]
    fn test_metadata_retry() {
        let mut metadata = EventMetadata::new(1);
        assert_eq!(metadata.retry_count, 0);
        assert!(metadata.original_timestamp.is_none());

        metadata.increment_retry();
        assert_eq!(metadata.retry_count, 1);
        assert!(metadata.original_timestamp.is_some());

        metadata.increment_retry();
        assert_eq!(metadata.retry_count, 2);
    }
}
