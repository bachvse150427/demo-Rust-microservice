// Proto ↔ Domain Conversions for Message Consumption
// CRITICAL: Direct assignment ONLY (NO logic, NO if/else, NO .unwrap())

use super::models::*;
use crate::generated::usc::kafka::v1 as proto;

// ============================================================================
// SubscribeRequest Conversions
// ============================================================================

impl From<proto::SubscribeRequest> for SubscribeRequest {
    fn from(proto: proto::SubscribeRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            consumer_group: proto.consumer_group,
            consumer_id: proto.consumer_id,
            auto_commit: proto.auto_commit,
            max_messages: proto.max_messages,
            timeout_ms: proto.timeout_ms,
            source_service: proto.source_service,
            event_types: proto.event_types,
        }
    }
}

impl From<SubscribeRequest> for proto::SubscribeRequest {
    fn from(domain: SubscribeRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            consumer_group: domain.consumer_group,
            consumer_id: domain.consumer_id,
            auto_commit: domain.auto_commit,
            max_messages: domain.max_messages,
            timeout_ms: domain.timeout_ms,
            source_service: domain.source_service,
            event_types: domain.event_types,
        }
    }
}

// ============================================================================
// SubscribeWithOffsetRequest Conversions
// ============================================================================

impl From<proto::SubscribeWithOffsetRequest> for SubscribeWithOffsetRequest {
    fn from(proto: proto::SubscribeWithOffsetRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            consumer_group: proto.consumer_group,
            consumer_id: proto.consumer_id,
            offset: proto.offset,
            auto_commit: proto.auto_commit,
            max_messages: proto.max_messages,
            timeout_ms: proto.timeout_ms,
            source_service: proto.source_service,
        }
    }
}

impl From<SubscribeWithOffsetRequest> for proto::SubscribeWithOffsetRequest {
    fn from(domain: SubscribeWithOffsetRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            consumer_group: domain.consumer_group,
            consumer_id: domain.consumer_id,
            offset: domain.offset,
            auto_commit: domain.auto_commit,
            max_messages: domain.max_messages,
            timeout_ms: domain.timeout_ms,
            source_service: domain.source_service,
        }
    }
}

// ============================================================================
// SubscribeToPartitionRequest Conversions
// ============================================================================

impl From<proto::SubscribeToPartitionRequest> for SubscribeToPartitionRequest {
    fn from(proto: proto::SubscribeToPartitionRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            partition: proto.partition,
            consumer_group: proto.consumer_group,
            consumer_id: proto.consumer_id,
            offset: proto.offset,
            auto_commit: proto.auto_commit,
            max_messages: proto.max_messages,
            timeout_ms: proto.timeout_ms,
            source_service: proto.source_service,
        }
    }
}

impl From<SubscribeToPartitionRequest> for proto::SubscribeToPartitionRequest {
    fn from(domain: SubscribeToPartitionRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            partition: domain.partition,
            consumer_group: domain.consumer_group,
            consumer_id: domain.consumer_id,
            offset: domain.offset,
            auto_commit: domain.auto_commit,
            max_messages: domain.max_messages,
            timeout_ms: domain.timeout_ms,
            source_service: domain.source_service,
        }
    }
}

// ============================================================================
// ConsumedMessage Conversions
// ============================================================================

impl From<proto::ConsumedMessage> for ConsumedMessage {
    fn from(proto: proto::ConsumedMessage) -> Self {
        Self {
            topic: proto.topic,
            partition: proto.partition,
            offset: proto.offset,
            key: proto.key,
            value: proto.value,
            headers: proto.headers,
            timestamp: proto.timestamp,
            correlation_id: proto.correlation_id,
            source_service: proto.source_service,
            event_type: proto.event_type,
            event_version: proto.event_version,
            schema_id: proto.schema_id,
            is_redelivery: proto.is_redelivery,
            delivery_attempt: proto.delivery_attempt,
        }
    }
}

impl From<ConsumedMessage> for proto::ConsumedMessage {
    fn from(domain: ConsumedMessage) -> Self {
        Self {
            topic: domain.topic,
            partition: domain.partition,
            offset: domain.offset,
            key: domain.key,
            value: domain.value,
            headers: domain.headers,
            timestamp: domain.timestamp,
            correlation_id: domain.correlation_id,
            source_service: domain.source_service,
            event_type: domain.event_type,
            event_version: domain.event_version,
            schema_id: domain.schema_id,
            is_redelivery: domain.is_redelivery,
            delivery_attempt: domain.delivery_attempt,
        }
    }
}

// ============================================================================
// CommitOffsetRequest Conversions
// ============================================================================

impl From<proto::CommitOffsetRequest> for CommitOffsetRequest {
    fn from(proto: proto::CommitOffsetRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            partition: proto.partition,
            offset: proto.offset,
            consumer_group: proto.consumer_group,
            consumer_id: proto.consumer_id,
            timestamp: proto.timestamp,
        }
    }
}

impl From<CommitOffsetRequest> for proto::CommitOffsetRequest {
    fn from(domain: CommitOffsetRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            partition: domain.partition,
            offset: domain.offset,
            consumer_group: domain.consumer_group,
            consumer_id: domain.consumer_id,
            timestamp: domain.timestamp,
        }
    }
}

// ============================================================================
// CommitOffsetData Conversions
// ============================================================================

impl From<proto::CommitOffsetData> for CommitOffsetData {
    fn from(proto: proto::CommitOffsetData) -> Self {
        Self {
            committed_offset: proto.committed_offset,
            committed_at: proto.committed_at,
        }
    }
}

impl From<CommitOffsetData> for proto::CommitOffsetData {
    fn from(domain: CommitOffsetData) -> Self {
        Self {
            committed_offset: domain.committed_offset,
            committed_at: domain.committed_at,
        }
    }
}

// ============================================================================
// DeadLetterQueueMessage Conversions
// ============================================================================

impl From<proto::DeadLetterQueueMessage> for DeadLetterQueueMessage {
    fn from(proto: proto::DeadLetterQueueMessage) -> Self {
        Self {
            dlq_message_id: proto.dlq_message_id,
            original_topic: proto.original_topic,
            original_partition: proto.original_partition,
            original_offset: proto.original_offset,
            message_key: proto.message_key,
            message_payload: proto.message_payload,
            error_reason: proto.error_reason,
            error_code: proto.error_code,
            source_service: proto.source_service,
            correlation_id: proto.correlation_id,
            retry_count: proto.retry_count,
            next_retry_at: proto.next_retry_at,
            created_at: proto.created_at,
            last_attempt_at: proto.last_attempt_at,
            status: proto.status,
        }
    }
}

impl From<DeadLetterQueueMessage> for proto::DeadLetterQueueMessage {
    fn from(domain: DeadLetterQueueMessage) -> Self {
        Self {
            dlq_message_id: domain.dlq_message_id,
            original_topic: domain.original_topic,
            original_partition: domain.original_partition,
            original_offset: domain.original_offset,
            message_key: domain.message_key,
            message_payload: domain.message_payload,
            error_reason: domain.error_reason,
            error_code: domain.error_code,
            source_service: domain.source_service,
            correlation_id: domain.correlation_id,
            retry_count: domain.retry_count,
            next_retry_at: domain.next_retry_at,
            created_at: domain.created_at,
            last_attempt_at: domain.last_attempt_at,
            status: domain.status,
        }
    }
}

// ============================================================================
// HandleFailedMessageRequest Conversions
// ============================================================================

impl From<proto::HandleFailedMessageRequest> for HandleFailedMessageRequest {
    fn from(proto: proto::HandleFailedMessageRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            original_topic: proto.original_topic,
            original_partition: proto.original_partition,
            original_offset: proto.original_offset,
            message_key: proto.message_key,
            message_payload: proto.message_payload,
            error_reason: proto.error_reason,
            error_code: proto.error_code,
            source_service: proto.source_service,
        }
    }
}

impl From<HandleFailedMessageRequest> for proto::HandleFailedMessageRequest {
    fn from(domain: HandleFailedMessageRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            original_topic: domain.original_topic,
            original_partition: domain.original_partition,
            original_offset: domain.original_offset,
            message_key: domain.message_key,
            message_payload: domain.message_payload,
            error_reason: domain.error_reason,
            error_code: domain.error_code,
            source_service: domain.source_service,
        }
    }
}

// ============================================================================
// HandleFailedMessageData Conversions
// ============================================================================

impl From<proto::HandleFailedMessageData> for HandleFailedMessageData {
    fn from(proto: proto::HandleFailedMessageData) -> Self {
        Self {
            dlq_message_id: proto.dlq_message_id,
            dlq_topic: proto.dlq_topic,
            dlq_entry: proto.dlq_entry.map(|e| e.into()),
        }
    }
}

impl From<HandleFailedMessageData> for proto::HandleFailedMessageData {
    fn from(domain: HandleFailedMessageData) -> Self {
        Self {
            dlq_message_id: domain.dlq_message_id,
            dlq_topic: domain.dlq_topic,
            dlq_entry: domain.dlq_entry.map(|e| e.into()),
        }
    }
}

// ============================================================================
// RetryMessageRequest Conversions
// ============================================================================

impl From<proto::RetryMessageRequest> for RetryMessageRequest {
    fn from(proto: proto::RetryMessageRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            dlq_message_id: proto.dlq_message_id,
        }
    }
}

impl From<RetryMessageRequest> for proto::RetryMessageRequest {
    fn from(domain: RetryMessageRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            dlq_message_id: domain.dlq_message_id,
        }
    }
}

// ============================================================================
// RetryMessageData Conversions
// ============================================================================

impl From<proto::RetryMessageData> for RetryMessageData {
    fn from(proto: proto::RetryMessageData) -> Self {
        Self {
            dlq_message_id: proto.dlq_message_id,
            new_retry_count: proto.new_retry_count,
            next_retry_at: proto.next_retry_at,
        }
    }
}

impl From<RetryMessageData> for proto::RetryMessageData {
    fn from(domain: RetryMessageData) -> Self {
        Self {
            dlq_message_id: domain.dlq_message_id,
            new_retry_count: domain.new_retry_count,
            next_retry_at: domain.next_retry_at,
        }
    }
}

// ============================================================================
// ListDlqMessagesRequest Conversions
// ============================================================================

impl From<proto::ListDlqMessagesRequest> for ListDlqMessagesRequest {
    fn from(proto: proto::ListDlqMessagesRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            page_size: proto.page_size,
            page_token: proto.page_token,
        }
    }
}

impl From<ListDlqMessagesRequest> for proto::ListDlqMessagesRequest {
    fn from(domain: ListDlqMessagesRequest) -> Self {
        Self {
            correlation_id: domain.correlation_id,
            topic: domain.topic,
            page_size: domain.page_size,
            page_token: domain.page_token,
        }
    }
}

// ============================================================================
// ListDlqMessagesData Conversions
// ============================================================================

impl From<proto::ListDlqMessagesData> for ListDlqMessagesData {
    fn from(proto: proto::ListDlqMessagesData) -> Self {
        Self {
            messages: proto.messages.into_iter().map(|m| m.into()).collect(),
            total_count: proto.total_count,
            page_size: proto.page_size,
            next_page_token: proto.next_page_token,
        }
    }
}

impl From<ListDlqMessagesData> for proto::ListDlqMessagesData {
    fn from(domain: ListDlqMessagesData) -> Self {
        Self {
            messages: domain.messages.into_iter().map(|m| m.into()).collect(),
            total_count: domain.total_count,
            page_size: domain.page_size,
            next_page_token: domain.next_page_token,
        }
    }
}
