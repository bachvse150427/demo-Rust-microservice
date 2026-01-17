//! Error Types
//!
//! Service-specific error types.
//!
//! ## Kafka-Specific Error Codes
//!
//! - `TopicNotFound` - Topic not found
//! - `SchemaNotFound` - Schema not found
//! - `MessagePublishFailed` - Message publish failed
//! - `MessageConsumeFailed` - Message consume failed
//! - `KafkaClusterError` - Kafka cluster error
//! - `SchemaRegistryError` - Schema Registry error
//! - `KRaftQuorumError` - KRaft quorum error
//! - `DLQError` - Dead letter queue error

use std::fmt;

// Re-export specific error symbols from shared library
pub use usc_platform_shared::errors::{Error, ErrorCode, Result};

/// Kafka-specific error codes (extend shared ErrorCode)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaErrorCode {
    TopicNotFound,
    SchemaNotFound,
    MessagePublishFailed,
    MessageConsumeFailed,
    KafkaClusterError,
    SchemaRegistryError,
    KRaftQuorumError,
    DLQError,
}

impl fmt::Display for KafkaErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KafkaErrorCode::TopicNotFound => write!(f, "TopicNotFound"),
            KafkaErrorCode::SchemaNotFound => write!(f, "SchemaNotFound"),
            KafkaErrorCode::MessagePublishFailed => write!(f, "MessagePublishFailed"),
            KafkaErrorCode::MessageConsumeFailed => write!(f, "MessageConsumeFailed"),
            KafkaErrorCode::KafkaClusterError => write!(f, "KafkaClusterError"),
            KafkaErrorCode::SchemaRegistryError => write!(f, "SchemaRegistryError"),
            KafkaErrorCode::KRaftQuorumError => write!(f, "KRaftQuorumError"),
            KafkaErrorCode::DLQError => write!(f, "DLQError"),
        }
    }
}

impl From<KafkaErrorCode> for ErrorCode {
    fn from(code: KafkaErrorCode) -> Self {
        match code {
            KafkaErrorCode::TopicNotFound => ErrorCode::NotFound,
            KafkaErrorCode::SchemaNotFound => ErrorCode::NotFound,
            KafkaErrorCode::MessagePublishFailed => ErrorCode::InternalError,
            KafkaErrorCode::MessageConsumeFailed => ErrorCode::InternalError,
            KafkaErrorCode::KafkaClusterError => ErrorCode::InternalError,
            KafkaErrorCode::SchemaRegistryError => ErrorCode::InternalError,
            KafkaErrorCode::KRaftQuorumError => ErrorCode::InternalError,
            KafkaErrorCode::DLQError => ErrorCode::InternalError,
        }
    }
}

/// Domain-specific error helper functions for consistent error handling
///
/// These helpers provide:
/// - Consistent error format across services
/// - Better debugging with correlation_id
/// - Structured logging context
/// - Clear error messages
///
/// Kafka publish failed error
pub fn kafka_publish_failed(
    topic: &str,
    correlation_id: &[u8],
    source: impl std::fmt::Display,
) -> Error {
    Error::new(
        ErrorCode::InternalError,
        &format!(
            "Failed to publish to topic '{}' (correlation_id: {:?}): {}",
            topic, correlation_id, source
        ),
    )
}

/// Kafka consume failed error
pub fn kafka_consume_failed(
    topic: &str,
    correlation_id: &[u8],
    source: impl std::fmt::Display,
) -> Error {
    Error::new(
        ErrorCode::InternalError,
        &format!(
            "Failed to consume from topic '{}' (correlation_id: {:?}): {}",
            topic, correlation_id, source
        ),
    )
}

/// Topic not found error
pub fn topic_not_found(topic: &str, correlation_id: &[u8]) -> Error {
    Error::new(
        ErrorCode::NotFound,
        &format!(
            "Topic '{}' not found (correlation_id: {:?})",
            topic, correlation_id
        ),
    )
}

/// Schema validation failed error
pub fn schema_validation_failed(schema_id: &[u8], correlation_id: &[u8], reason: &str) -> Error {
    Error::new(
        ErrorCode::ValidationError,
        &format!(
            "Schema validation failed for schema_id {:?} (correlation_id: {:?}): {}",
            schema_id, correlation_id, reason
        ),
    )
}

/// Consumer group error
pub fn consumer_group_error(
    group_id: &str,
    correlation_id: &[u8],
    source: impl std::fmt::Display,
) -> Error {
    Error::new(
        ErrorCode::InternalError,
        &format!(
            "Consumer group '{}' error (correlation_id: {:?}): {}",
            group_id, correlation_id, source
        ),
    )
}

/// Service communication error
pub fn service_communication_error(
    target_service: &str,
    correlation_id: &[u8],
    source: impl std::fmt::Display,
) -> Error {
    Error::new(
        ErrorCode::InternalError,
        &format!(
            "Service communication to '{}' failed (correlation_id: {:?}): {}",
            target_service, correlation_id, source
        ),
    )
}

/// Event sourcing error
pub fn event_sourcing_error(
    aggregate_id: &[u8],
    correlation_id: &[u8],
    source: impl std::fmt::Display,
) -> Error {
    Error::new(
        ErrorCode::InternalError,
        &format!(
            "Event sourcing error for aggregate {:?} (correlation_id: {:?}): {}",
            aggregate_id, correlation_id, source
        ),
    )
}

/// Stream processing error
pub fn stream_processing_error(
    stream_id: &str,
    correlation_id: &[u8],
    source: impl std::fmt::Display,
) -> Error {
    Error::new(
        ErrorCode::InternalError,
        &format!(
            "Stream processing error for stream '{}' (correlation_id: {:?}): {}",
            stream_id, correlation_id, source
        ),
    )
}
