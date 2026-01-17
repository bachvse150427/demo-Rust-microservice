//! Unit tests for ServiceCommunicationHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)

use service_22_kafka_messaging::application::models::service_communication::models;
use service_22_kafka_messaging::usc::kafka::v1 as proto;
use std::collections::HashMap;

fn test_uuid_bytes(seed: u8) -> Vec<u8> {
    vec![seed; 16]
}

#[test]
fn test_proto_to_domain_send_message_request() {
    let mut headers = HashMap::new();
    headers.insert("Content-Type".to_string(), "application/json".to_string());

    let proto_request = proto::SendMessageRequest {
        correlation_id: test_uuid_bytes(1),
        target_service: "user-service".to_string(),
        message_type: "UserCreated".to_string(),
        payload: vec![1, 2, 3, 4],
        headers: headers.clone(),
        source_service: "auth-service".to_string(),
        priority: 1, // High
        ttl_ms: 5000,
        require_ack: true,
        user_id: test_uuid_bytes(50),
    };

    let domain_request: models::SendMessageRequest = proto_request.into();

    assert_eq!(domain_request.target_service, "user-service");
    assert_eq!(domain_request.message_type, "UserCreated");
    assert_eq!(domain_request.payload, vec![1, 2, 3, 4]);
    assert_eq!(domain_request.headers.len(), 1);
    assert_eq!(domain_request.ttl_ms, 5000);
    assert!(domain_request.require_ack);
}

#[test]
fn test_proto_to_domain_send_message_request_empty_source() {
    let proto_request = proto::SendMessageRequest {
        correlation_id: vec![],
        target_service: "user-service".to_string(),
        message_type: "UserCreated".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "".to_string(),
        priority: 0, // Normal
        ttl_ms: 0,
        require_ack: false,
        user_id: vec![],
    };

    let domain_request: models::SendMessageRequest = proto_request.into();

    assert_eq!(domain_request.target_service, "user-service");
    assert_eq!(domain_request.priority, 0);
}

#[test]
fn test_proto_to_domain_broadcast_message_request() {
    let mut headers = HashMap::new();
    headers.insert("Broadcast".to_string(), "true".to_string());

    let proto_request = proto::BroadcastMessageRequest {
        correlation_id: test_uuid_bytes(5),
        target_services: vec!["service-1".to_string(), "service-2".to_string()],
        message_type: "SystemAlert".to_string(),
        payload: vec![5, 6, 7],
        headers: headers.clone(),
        source_service: "admin-service".to_string(),
        exclude_self: true,
        user_id: test_uuid_bytes(51),
    };

    let domain_request: models::BroadcastMessageRequest = proto_request.into();

    assert_eq!(domain_request.target_services.len(), 2);
    assert_eq!(domain_request.message_type, "SystemAlert");
    assert!(domain_request.exclude_self);
}

#[test]
fn test_proto_to_domain_request_reply_request() {
    let mut headers = HashMap::new();
    headers.insert("X-Request-ID".to_string(), "req-123".to_string());

    let proto_request = proto::RequestReplyRequest {
        correlation_id: test_uuid_bytes(10),
        target_service: "payment-service".to_string(),
        request_type: "ProcessPayment".to_string(),
        request_payload: vec![10, 11, 12],
        headers: headers.clone(),
        source_service: "order-service".to_string(),
        timeout_ms: 3000,
        user_id: test_uuid_bytes(52),
    };

    let domain_request: models::RequestReplyRequest = proto_request.into();

    assert_eq!(domain_request.target_service, "payment-service");
    assert_eq!(domain_request.request_type, "ProcessPayment");
    assert_eq!(domain_request.timeout_ms, 3000);
    assert_eq!(domain_request.headers.len(), 1);
}

#[test]
fn test_proto_to_domain_subscribe_to_service_request() {
    let proto_request = proto::SubscribeToServiceRequest {
        correlation_id: test_uuid_bytes(15),
        service_name: "notification-service".to_string(),
        message_types: vec!["EmailSent".to_string(), "SmsSent".to_string()],
        consumer_id: test_uuid_bytes(23),
        from_timestamp: None,
    };

    let domain_request: models::SubscribeToServiceRequest = proto_request.into();

    assert_eq!(domain_request.service_name, "notification-service");
    assert_eq!(domain_request.message_types.len(), 2);
    assert_eq!(domain_request.consumer_id, test_uuid_bytes(23));
}

#[test]
fn test_proto_to_domain_get_message_status_request() {
    let proto_request = proto::GetMessageStatusRequest {
        correlation_id: test_uuid_bytes(20),
        message_id: test_uuid_bytes(100),
    };

    let domain_request: models::GetMessageStatusRequest = proto_request.into();

    assert_eq!(domain_request.message_id, test_uuid_bytes(100));
}

#[test]
fn test_proto_to_domain_send_batch_messages_request() {
    let msg1 = proto::SendMessageRequest {
        correlation_id: test_uuid_bytes(4),
        target_service: "service1".to_string(),
        message_type: "Event1".to_string(),
        payload: vec![1, 2],
        headers: HashMap::new(),
        source_service: "source1".to_string(),
        priority: 0,
        ttl_ms: 1000,
        require_ack: false,
        user_id: test_uuid_bytes(51),
    };

    let msg2 = proto::SendMessageRequest {
        correlation_id: test_uuid_bytes(5),
        target_service: "service2".to_string(),
        message_type: "Event2".to_string(),
        payload: vec![3, 4],
        headers: HashMap::new(),
        source_service: "source2".to_string(),
        priority: 1,
        ttl_ms: 2000,
        require_ack: true,
        user_id: test_uuid_bytes(52),
    };

    let proto_request = proto::SendBatchMessagesRequest {
        correlation_id: test_uuid_bytes(25),
        messages: vec![msg1, msg2],
        source_service: "batch-service".to_string(),
        ordered: true,
    };

    let domain_request: models::SendBatchMessagesRequest = proto_request.into();

    assert_eq!(domain_request.messages.len(), 2);
    assert!(domain_request.ordered);
}

// ============================================================================
// Domain → Proto Conversions (Data/Response types)
// ============================================================================

#[test]
fn test_domain_to_proto_send_message_data() {
    let domain_data = models::SendMessageData {
        message_id: test_uuid_bytes(30),
        status: 1, // Sent
        sent_at: None,
    };

    let proto_data: proto::SendMessageData = domain_data.into();

    assert_eq!(proto_data.message_id, test_uuid_bytes(30));
    assert_eq!(proto_data.status, 1);
    assert_eq!(proto_data.sent_at, None);
}

#[test]
fn test_domain_to_proto_batch_message_result() {
    let domain_result = models::BatchMessageResult {
        message_id: test_uuid_bytes(40),
        success: true,
        status: 1, // Sent
        error_message: "".to_string(),
    };

    let proto_result: proto::BatchMessageResult = domain_result.into();

    assert_eq!(proto_result.message_id, test_uuid_bytes(40));
    assert!(proto_result.success);
    assert_eq!(proto_result.status, 1);
    assert_eq!(proto_result.error_message, "");
}

#[test]
fn test_domain_to_proto_send_batch_messages_data() {
    let result1 = models::BatchMessageResult {
        message_id: test_uuid_bytes(41),
        success: true,
        status: 1,
        error_message: "".to_string(),
    };

    let result2 = models::BatchMessageResult {
        message_id: test_uuid_bytes(42),
        success: false,
        status: 3, // Failed
        error_message: "Timeout".to_string(),
    };

    let domain_data = models::SendBatchMessagesData {
        batch_id: test_uuid_bytes(50),
        sent_count: 1,
        failed_count: 1,
        results: vec![result1, result2],
        sent_at: None,
    };

    let proto_data: proto::SendBatchMessagesData = domain_data.into();

    assert_eq!(proto_data.batch_id, test_uuid_bytes(50));
    assert_eq!(proto_data.sent_count, 1);
    assert_eq!(proto_data.failed_count, 1);
    assert_eq!(proto_data.results.len(), 2);
    assert_eq!(proto_data.sent_at, None);
}

#[test]
fn test_domain_to_proto_request_reply_data() {
    let mut response_headers = HashMap::new();
    response_headers.insert("X-Response-ID".to_string(), "resp-123".to_string());

    let domain_data = models::RequestReplyData {
        request_id: test_uuid_bytes(60),
        response_payload: vec![20, 21, 22],
        response_headers: response_headers.clone(),
        responded_at: None,
        latency_ms: 150,
    };

    let proto_data: proto::RequestReplyData = domain_data.into();

    assert_eq!(proto_data.request_id, test_uuid_bytes(60));
    assert_eq!(proto_data.response_payload, vec![20, 21, 22]);
    assert_eq!(proto_data.response_headers.len(), 1);
    assert_eq!(proto_data.latency_ms, 150);
}

#[test]
fn test_domain_to_proto_broadcast_message_data() {
    let domain_data = models::BroadcastMessageData {
        broadcast_id: test_uuid_bytes(70),
        recipients_count: 3,
        recipient_services: vec![
            "service-1".to_string(),
            "service-2".to_string(),
            "service-3".to_string(),
        ],
        broadcast_at: None,
    };

    let proto_data: proto::BroadcastMessageData = domain_data.into();

    assert_eq!(proto_data.broadcast_id, test_uuid_bytes(70));
    assert_eq!(proto_data.recipients_count, 3);
    assert_eq!(proto_data.recipient_services.len(), 3);
    assert_eq!(proto_data.broadcast_at, None);
}

#[test]
fn test_domain_to_proto_get_message_status_data() {
    let domain_data = models::GetMessageStatusData {
        found: true,
        message_id: test_uuid_bytes(80),
        status: 2, // Delivered
        created_at: None,
        delivered_at: None,
        retry_count: 0,
        error_message: "".to_string(),
    };

    let proto_data: proto::GetMessageStatusData = domain_data.into();

    assert!(proto_data.found);
    assert_eq!(proto_data.message_id, test_uuid_bytes(80));
    assert_eq!(proto_data.status, 2);
    assert_eq!(proto_data.retry_count, 0);
}

#[test]
fn test_proto_to_domain_service_message() {
    let mut headers = HashMap::new();
    headers.insert("X-Trace-ID".to_string(), "trace-123".to_string());

    let proto_message = proto::ServiceMessage {
        message_id: test_uuid_bytes(90),
        source_service: "service-a".to_string(),
        target_service: "service-b".to_string(),
        message_type: "DataSync".to_string(),
        payload: vec![30, 31, 32],
        headers: headers.clone(),
        correlation_id: test_uuid_bytes(91),
        priority: 2, // Urgent
        sent_at: None,
        received_at: None,
    };

    let domain_message: models::ServiceMessage = proto_message.into();

    assert_eq!(domain_message.message_id, test_uuid_bytes(90));
    assert_eq!(domain_message.source_service, "service-a");
    assert_eq!(domain_message.target_service, "service-b");
    assert_eq!(domain_message.message_type, "DataSync");
    assert_eq!(domain_message.priority, 2);
}

#[test]
fn test_domain_to_proto_service_message() {
    let mut headers = HashMap::new();
    headers.insert("X-Tenant-ID".to_string(), "tenant-456".to_string());

    let domain_message = models::ServiceMessage {
        message_id: test_uuid_bytes(95),
        source_service: "service-x".to_string(),
        target_service: "service-y".to_string(),
        message_type: "EventNotification".to_string(),
        payload: vec![40, 41, 42],
        headers: headers.clone(),
        correlation_id: test_uuid_bytes(96),
        priority: 1, // High
        sent_at: None,
        received_at: None,
    };

    let proto_message: proto::ServiceMessage = domain_message.into();

    assert_eq!(proto_message.message_id, test_uuid_bytes(95));
    assert_eq!(proto_message.source_service, "service-x");
    assert_eq!(proto_message.target_service, "service-y");
    assert_eq!(proto_message.message_type, "EventNotification");
    assert_eq!(proto_message.priority, 1);
}
