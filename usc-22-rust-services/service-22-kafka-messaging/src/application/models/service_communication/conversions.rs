//! Service Communication Conversions
//!
//! Proto ↔ Domain conversions using direct assignment ONLY (00-CORE.md rule).
//! NO logic, NO if/else, NO .unwrap(), NO type conversions.

use super::models::*;
use crate::generated::usc::kafka::v1 as proto;

// ============================================================================
// Data → Proto Conversions (for handler layer)
// ============================================================================

impl From<SendMessageData> for proto::SendMessageData {
    fn from(domain: SendMessageData) -> Self {
        Self {
            message_id: domain.message_id, // ✅ Direct
            status: domain.status,         // ✅ Direct
            sent_at: domain.sent_at,       // ✅ Direct
        }
    }
}

impl From<SendBatchMessagesData> for proto::SendBatchMessagesData {
    fn from(domain: SendBatchMessagesData) -> Self {
        Self {
            batch_id: domain.batch_id,                                     // ✅ Direct
            sent_count: domain.sent_count,                                 // ✅ Direct
            failed_count: domain.failed_count,                             // ✅ Direct
            results: domain.results.into_iter().map(Into::into).collect(), // ✅ Direct
            sent_at: domain.sent_at,                                       // ✅ Direct
        }
    }
}

impl From<BatchMessageResult> for proto::BatchMessageResult {
    fn from(domain: BatchMessageResult) -> Self {
        Self {
            message_id: domain.message_id,       // ✅ Direct
            success: domain.success,             // ✅ Direct
            status: domain.status,               // ✅ Direct
            error_message: domain.error_message, // ✅ Direct
        }
    }
}

impl From<RequestReplyData> for proto::RequestReplyData {
    fn from(domain: RequestReplyData) -> Self {
        Self {
            request_id: domain.request_id,             // ✅ Direct
            response_payload: domain.response_payload, // ✅ Direct
            response_headers: domain.response_headers, // ✅ Direct
            responded_at: domain.responded_at,         // ✅ Direct
            latency_ms: domain.latency_ms,             // ✅ Direct
        }
    }
}

impl From<BroadcastMessageData> for proto::BroadcastMessageData {
    fn from(domain: BroadcastMessageData) -> Self {
        Self {
            broadcast_id: domain.broadcast_id,             // ✅ Direct
            recipients_count: domain.recipients_count,     // ✅ Direct
            recipient_services: domain.recipient_services, // ✅ Direct
            broadcast_at: domain.broadcast_at,             // ✅ Direct
        }
    }
}

impl From<GetMessageStatusData> for proto::GetMessageStatusData {
    fn from(domain: GetMessageStatusData) -> Self {
        Self {
            found: domain.found,                 // ✅ Direct
            message_id: domain.message_id,       // ✅ Direct
            status: domain.status,               // ✅ Direct
            created_at: domain.created_at,       // ✅ Direct
            delivered_at: domain.delivered_at,   // ✅ Direct
            retry_count: domain.retry_count,     // ✅ Direct
            error_message: domain.error_message, // ✅ Direct
        }
    }
}

// ============================================================================
// Proto → Domain Conversions (for service layer input)
// ============================================================================

impl From<proto::SendMessageRequest> for SendMessageRequest {
    fn from(proto: proto::SendMessageRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id, // ✅ Direct
            target_service: proto.target_service, // ✅ Direct
            message_type: proto.message_type,     // ✅ Direct
            payload: proto.payload,               // ✅ Direct
            headers: proto.headers,               // ✅ Direct
            source_service: proto.source_service, // ✅ Direct
            priority: proto.priority,             // ✅ Direct
            ttl_ms: proto.ttl_ms,                 // ✅ Direct
            require_ack: proto.require_ack,       // ✅ Direct
        }
    }
}

impl From<proto::SendBatchMessagesRequest> for SendBatchMessagesRequest {
    fn from(proto: proto::SendBatchMessagesRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id, // ✅ Direct
            messages: proto.messages.into_iter().map(Into::into).collect(), // ✅ Direct
            source_service: proto.source_service, // ✅ Direct
            ordered: proto.ordered,               // ✅ Direct
        }
    }
}

impl From<proto::RequestReplyRequest> for RequestReplyRequest {
    fn from(proto: proto::RequestReplyRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,   // ✅ Direct
            target_service: proto.target_service,   // ✅ Direct
            request_type: proto.request_type,       // ✅ Direct
            request_payload: proto.request_payload, // ✅ Direct
            headers: proto.headers,                 // ✅ Direct
            source_service: proto.source_service,   // ✅ Direct
            timeout_ms: proto.timeout_ms,           // ✅ Direct
        }
    }
}

impl From<proto::BroadcastMessageRequest> for BroadcastMessageRequest {
    fn from(proto: proto::BroadcastMessageRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,   // ✅ Direct
            target_services: proto.target_services, // ✅ Direct
            message_type: proto.message_type,       // ✅ Direct
            payload: proto.payload,                 // ✅ Direct
            headers: proto.headers,                 // ✅ Direct
            source_service: proto.source_service,   // ✅ Direct
            exclude_self: proto.exclude_self,       // ✅ Direct
        }
    }
}

impl From<proto::GetMessageStatusRequest> for GetMessageStatusRequest {
    fn from(proto: proto::GetMessageStatusRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id, // ✅ Direct
            message_id: proto.message_id,         // ✅ Direct
        }
    }
}

impl From<proto::SubscribeToServiceRequest> for SubscribeToServiceRequest {
    fn from(proto: proto::SubscribeToServiceRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id, // ✅ Direct
            service_name: proto.service_name,     // ✅ Direct
            message_types: proto.message_types,   // ✅ Direct
            consumer_id: proto.consumer_id,       // ✅ Direct
            from_timestamp: proto.from_timestamp, // ✅ Direct
        }
    }
}

// ============================================================================
// ServiceMessage Conversions (for streaming)
// ============================================================================

impl From<ServiceMessage> for proto::ServiceMessage {
    fn from(domain: ServiceMessage) -> Self {
        Self {
            message_id: domain.message_id,         // ✅ Direct
            source_service: domain.source_service, // ✅ Direct
            target_service: domain.target_service, // ✅ Direct
            message_type: domain.message_type,     // ✅ Direct
            payload: domain.payload,               // ✅ Direct
            headers: domain.headers,               // ✅ Direct
            correlation_id: domain.correlation_id, // ✅ Direct
            priority: domain.priority,             // ✅ Direct
            sent_at: domain.sent_at,               // ✅ Direct
            received_at: domain.received_at,       // ✅ Direct
        }
    }
}

impl From<proto::ServiceMessage> for ServiceMessage {
    fn from(proto: proto::ServiceMessage) -> Self {
        Self {
            message_id: proto.message_id,         // ✅ Direct
            source_service: proto.source_service, // ✅ Direct
            target_service: proto.target_service, // ✅ Direct
            message_type: proto.message_type,     // ✅ Direct
            payload: proto.payload,               // ✅ Direct
            headers: proto.headers,               // ✅ Direct
            correlation_id: proto.correlation_id, // ✅ Direct
            priority: proto.priority,             // ✅ Direct
            sent_at: proto.sent_at,               // ✅ Direct
            received_at: proto.received_at,       // ✅ Direct
        }
    }
}
