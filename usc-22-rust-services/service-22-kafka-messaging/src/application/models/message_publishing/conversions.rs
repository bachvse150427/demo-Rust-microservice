// Proto ↔ Domain Conversions for Message Publishing
// CRITICAL: Direct assignment ONLY (NO logic, NO if/else, NO .unwrap())

use super::models::*;
use crate::usc::kafka::v1 as proto;

// ============================================================================
// PublishMessageRequest Conversions
// ============================================================================

impl From<proto::PublishMessageRequest> for PublishMessageRequest {
    fn from(proto: proto::PublishMessageRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            key: proto.key,
            value: proto.value,
            headers: proto.headers,
            partition: proto.partition,
            timestamp: proto.timestamp,
            source_service: proto.source_service,
            user_id: proto.user_id,
        }
    }
}

impl From<PublishMessageRequest> for proto::PublishMessageRequest {
    fn from(domain: PublishMessageRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            key: domain.key,
            value: domain.value,
            headers: domain.headers,
            partition: domain.partition,
            timestamp: domain.timestamp,
            source_service: domain.source_service,
            user_id: domain.user_id,
        }
    }
}

// ============================================================================
// PublishMessageData Conversions
// ============================================================================

impl From<proto::PublishMessageData> for PublishMessageData {
    fn from(proto: proto::PublishMessageData) -> Self {
        Self {
            message_id: proto.message_id,
            offset: proto.offset,
            partition: proto.partition,
            published_at: proto.published_at,
        }
    }
}

impl From<PublishMessageData> for proto::PublishMessageData {
    fn from(domain: PublishMessageData) -> Self {
        Self {
            message_id: domain.message_id,
            offset: domain.offset,
            partition: domain.partition,
            published_at: domain.published_at,
        }
    }
}

// ============================================================================
// PublishBatchRequest Conversions
// ============================================================================

impl From<proto::PublishBatchRequest> for PublishBatchRequest {
    fn from(proto: proto::PublishBatchRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            messages: proto.messages.into_iter().map(|m| m.into()).collect(),
            ordered: proto.ordered,
            batch_size: proto.batch_size,
            source_service: proto.source_service,
            user_id: proto.user_id,
        }
    }
}

impl From<PublishBatchRequest> for proto::PublishBatchRequest {
    fn from(domain: PublishBatchRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            messages: domain.messages.into_iter().map(|m| m.into()).collect(),
            ordered: domain.ordered,
            batch_size: domain.batch_size,
            source_service: domain.source_service,
            user_id: domain.user_id,
        }
    }
}

// ============================================================================
// BatchMessage Conversions
// ============================================================================

impl From<proto::BatchMessage> for BatchMessage {
    fn from(proto: proto::BatchMessage) -> Self {
        Self {
            key: proto.key,
            value: proto.value,
            headers: proto.headers,
            partition: proto.partition,
            timestamp: proto.timestamp,
            correlation_id: proto.correlation_id,
        }
    }
}

impl From<BatchMessage> for proto::BatchMessage {
    fn from(domain: BatchMessage) -> Self {
        Self {
            key: domain.key,
            value: domain.value,
            headers: domain.headers,
            partition: domain.partition,
            timestamp: domain.timestamp,
            correlation_id: domain.correlation_id,
        }
    }
}

// ============================================================================
// PublishBatchData Conversions
// ============================================================================

impl From<proto::PublishBatchData> for PublishBatchData {
    fn from(proto: proto::PublishBatchData) -> Self {
        Self {
            batch_id: proto.batch_id,
            published_count: proto.published_count,
            failed_count: proto.failed_count,
            results: proto.results.into_iter().map(|r| r.into()).collect(),
            published_at: proto.published_at,
            status: proto.status,
        }
    }
}

impl From<PublishBatchData> for proto::PublishBatchData {
    fn from(domain: PublishBatchData) -> Self {
        Self {
            batch_id: domain.batch_id,
            published_count: domain.published_count,
            failed_count: domain.failed_count,
            results: domain.results.into_iter().map(|r| r.into()).collect(),
            published_at: domain.published_at,
            status: domain.status,
        }
    }
}

// ============================================================================
// BatchResult Conversions
// ============================================================================

impl From<proto::BatchResult> for BatchResult {
    fn from(proto: proto::BatchResult) -> Self {
        Self {
            message_id: proto.message_id,
            success: proto.success,
            offset: proto.offset,
            partition: proto.partition,
            error_message: proto.error_message,
        }
    }
}

impl From<BatchResult> for proto::BatchResult {
    fn from(domain: BatchResult) -> Self {
        Self {
            message_id: domain.message_id,
            success: domain.success,
            offset: domain.offset,
            partition: domain.partition,
            error_message: domain.error_message,
        }
    }
}

// ============================================================================
// PublishJsonMessageRequest Conversions
// ============================================================================

impl From<proto::PublishJsonMessageRequest> for PublishJsonMessageRequest {
    fn from(proto: proto::PublishJsonMessageRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            key: proto.key,
            json_data: proto.json_data,
            headers: proto.headers,
            partition: proto.partition,
            timestamp: proto.timestamp,
            source_service: proto.source_service,
            user_id: proto.user_id,
        }
    }
}

impl From<PublishJsonMessageRequest> for proto::PublishJsonMessageRequest {
    fn from(domain: PublishJsonMessageRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            key: domain.key,
            json_data: domain.json_data,
            headers: domain.headers,
            partition: domain.partition,
            timestamp: domain.timestamp,
            source_service: domain.source_service,
            user_id: domain.user_id,
        }
    }
}

// ============================================================================
// PublishWithHeadersRequest Conversions
// ============================================================================

impl From<proto::PublishWithHeadersRequest> for PublishWithHeadersRequest {
    fn from(proto: proto::PublishWithHeadersRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            key: proto.key,
            value: proto.value,
            headers: proto.headers,
            partition: proto.partition,
            timestamp: proto.timestamp,
            source_service: proto.source_service,
            event_type: proto.event_type,
            event_version: proto.event_version,
            schema_id: proto.schema_id,
            user_id: proto.user_id,
        }
    }
}

impl From<PublishWithHeadersRequest> for proto::PublishWithHeadersRequest {
    fn from(domain: PublishWithHeadersRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            key: domain.key,
            value: domain.value,
            headers: domain.headers,
            partition: domain.partition,
            timestamp: domain.timestamp,
            source_service: domain.source_service,
            event_type: domain.event_type,
            event_version: domain.event_version,
            schema_id: domain.schema_id,
            user_id: domain.user_id,
        }
    }
}
