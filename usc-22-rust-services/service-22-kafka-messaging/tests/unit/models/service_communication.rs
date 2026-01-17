//! Unit tests for ServiceCommunication models
//!
//! Tests validation methods and edge cases following tests-old pattern.

use service_22_kafka_messaging::application::models::service_communication::models::*;
use std::collections::HashMap;

/// Helper to generate test UUID bytes from a name (consistent, deterministic)
fn test_uuid_bytes(name: &str) -> Vec<u8> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    let hash = hasher.finish();
    let mut bytes = vec![0u8; 16];
    bytes[0..8].copy_from_slice(&hash.to_be_bytes());
    bytes[8..16].copy_from_slice(&hash.to_le_bytes());
    bytes
}

// ============================================================================
// SendMessageRequest Tests
// ============================================================================

#[test]
fn test_send_message_request_validation_success() {
    let request = SendMessageRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        target_service: "service-02-auth".to_string(),
        message_type: "UserCreated".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-03-user".to_string(),
        priority: message_priority::NORMAL,
        ttl_ms: 30000,
        require_ack: false,
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_send_message_request_validation_empty_target_service() {
    let request = SendMessageRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        target_service: "".to_string(),
        message_type: "UserCreated".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-03-user".to_string(),
        priority: message_priority::NORMAL,
        ttl_ms: 0,
        require_ack: false,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("target_service"));
}

#[test]
fn test_send_message_request_validation_empty_message_type() {
    let request = SendMessageRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        target_service: "service-02-auth".to_string(),
        message_type: "".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-03-user".to_string(),
        priority: message_priority::NORMAL,
        ttl_ms: 0,
        require_ack: false,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("message_type"));
}

#[test]
fn test_send_message_request_validation_empty_payload() {
    let request = SendMessageRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        target_service: "service-02-auth".to_string(),
        message_type: "UserCreated".to_string(),
        payload: vec![],
        headers: HashMap::new(),
        source_service: "service-03-user".to_string(),
        priority: message_priority::NORMAL,
        ttl_ms: 0,
        require_ack: false,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("payload"));
}

#[test]
fn test_send_message_request_with_all_options() {
    let mut headers = HashMap::new();
    headers.insert("x-tenant-id".to_string(), "tenant-1".to_string());
    headers.insert("x-request-id".to_string(), "req-123".to_string());

    let request = SendMessageRequest {
        correlation_id: test_uuid_bytes("corr-456"),
        target_service: "service-02-auth".to_string(),
        message_type: "UserCreated".to_string(),
        payload: vec![1, 2, 3, 4, 5],
        headers: headers.clone(),
        source_service: "service-03-user".to_string(),
        priority: message_priority::URGENT,
        ttl_ms: 60000,
        require_ack: true,
    };
    assert!(request.validate().is_ok());
    assert_eq!(request.headers.len(), 2);
    assert_eq!(request.priority, message_priority::URGENT);
    assert!(request.require_ack);
}

// ============================================================================
// SendBatchMessagesRequest Tests
// ============================================================================

#[test]
fn test_send_batch_messages_request_validation_success() {
    let msg1 = SendMessageRequest {
        correlation_id: test_uuid_bytes("corr-1"),
        target_service: "service-02-auth".to_string(),
        message_type: "UserCreated".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-03-user".to_string(),
        priority: message_priority::NORMAL,
        ttl_ms: 0,
        require_ack: false,
    };
    let msg2 = SendMessageRequest {
        correlation_id: test_uuid_bytes("corr-2"),
        target_service: "service-03-user".to_string(),
        message_type: "UserUpdated".to_string(),
        payload: vec![4, 5, 6],
        headers: HashMap::new(),
        source_service: "service-02-auth".to_string(),
        priority: message_priority::HIGH,
        ttl_ms: 0,
        require_ack: false,
    };

    let request = SendBatchMessagesRequest {
        correlation_id: test_uuid_bytes("batch-123"),
        messages: vec![msg1, msg2],
        source_service: "service-01-gateway".to_string(),
        ordered: true,
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_send_batch_messages_request_validation_empty_messages() {
    let request = SendBatchMessagesRequest {
        correlation_id: test_uuid_bytes("batch-123"),
        messages: vec![],
        source_service: "service-01-gateway".to_string(),
        ordered: false,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("at least one message"));
}

#[test]
fn test_send_batch_messages_request_validation_invalid_nested_message() {
    let invalid_msg = SendMessageRequest {
        correlation_id: test_uuid_bytes("corr-1"),
        target_service: "".to_string(), // Invalid
        message_type: "UserCreated".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-03-user".to_string(),
        priority: message_priority::NORMAL,
        ttl_ms: 0,
        require_ack: false,
    };

    let request = SendBatchMessagesRequest {
        correlation_id: test_uuid_bytes("batch-123"),
        messages: vec![invalid_msg],
        source_service: "service-01-gateway".to_string(),
        ordered: false,
    };
    let result = request.validate();
    assert!(result.is_err());
}

// ============================================================================
// RequestReplyRequest Tests
// ============================================================================

#[test]
fn test_request_reply_request_validation_success() {
    let request = RequestReplyRequest {
        correlation_id: test_uuid_bytes("req-123"),
        target_service: "service-02-auth".to_string(),
        request_type: "ValidateToken".to_string(),
        request_payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-01-gateway".to_string(),
        timeout_ms: 5000,
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_request_reply_request_validation_empty_target_service() {
    let request = RequestReplyRequest {
        correlation_id: test_uuid_bytes("req-123"),
        target_service: "".to_string(),
        request_type: "ValidateToken".to_string(),
        request_payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-01-gateway".to_string(),
        timeout_ms: 5000,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("target_service"));
}

#[test]
fn test_request_reply_request_validation_empty_request_type() {
    let request = RequestReplyRequest {
        correlation_id: test_uuid_bytes("req-123"),
        target_service: "service-02-auth".to_string(),
        request_type: "".to_string(),
        request_payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-01-gateway".to_string(),
        timeout_ms: 5000,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("request_type"));
}

#[test]
fn test_request_reply_request_validation_zero_timeout() {
    let request = RequestReplyRequest {
        correlation_id: test_uuid_bytes("req-123"),
        target_service: "service-02-auth".to_string(),
        request_type: "ValidateToken".to_string(),
        request_payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-01-gateway".to_string(),
        timeout_ms: 0,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("timeout_ms"));
}

#[test]
fn test_request_reply_request_validation_negative_timeout() {
    let request = RequestReplyRequest {
        correlation_id: test_uuid_bytes("req-123"),
        target_service: "service-02-auth".to_string(),
        request_type: "ValidateToken".to_string(),
        request_payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-01-gateway".to_string(),
        timeout_ms: -1000,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("timeout_ms"));
}

// ============================================================================
// BroadcastMessageRequest Tests
// ============================================================================

#[test]
fn test_broadcast_message_request_validation_success() {
    let request = BroadcastMessageRequest {
        correlation_id: test_uuid_bytes("broadcast-123"),
        target_services: vec![
            "service-02-auth".to_string(),
            "service-03-user".to_string(),
            "service-09-social".to_string(),
        ],
        message_type: "CacheInvalidation".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-07-caching".to_string(),
        exclude_self: true,
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_broadcast_message_request_validation_empty_target_services() {
    let request = BroadcastMessageRequest {
        correlation_id: test_uuid_bytes("broadcast-123"),
        target_services: vec![],
        message_type: "CacheInvalidation".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-07-caching".to_string(),
        exclude_self: false,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("target_service"));
}

#[test]
fn test_broadcast_message_request_validation_empty_message_type() {
    let request = BroadcastMessageRequest {
        correlation_id: test_uuid_bytes("broadcast-123"),
        target_services: vec!["service-02-auth".to_string()],
        message_type: "".to_string(),
        payload: vec![1, 2, 3],
        headers: HashMap::new(),
        source_service: "service-07-caching".to_string(),
        exclude_self: false,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("message_type"));
}

// ============================================================================
// GetMessageStatusRequest Tests
// ============================================================================

#[test]
fn test_get_message_status_request_validation_success() {
    let request = GetMessageStatusRequest {
        correlation_id: test_uuid_bytes("corr-456"),
        message_id: test_uuid_bytes("msg-123"),
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_get_message_status_request_validation_empty_message_id() {
    let request = GetMessageStatusRequest {
        correlation_id: test_uuid_bytes("corr-456"),
        message_id: vec![],
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("message_id"));
}

// ============================================================================
// SubscribeToServiceRequest Tests
// ============================================================================

#[test]
fn test_subscribe_to_service_request_validation_success() {
    let request = SubscribeToServiceRequest {
        correlation_id: test_uuid_bytes("sub-123"),
        service_name: "service-02-auth".to_string(),
        message_types: vec!["UserCreated".to_string(), "UserUpdated".to_string()],
        consumer_id: test_uuid_bytes("consumer-1"),
        from_timestamp: None,
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_subscribe_to_service_request_validation_empty_service_name() {
    let request = SubscribeToServiceRequest {
        correlation_id: test_uuid_bytes("sub-123"),
        service_name: "".to_string(),
        message_types: vec![],
        consumer_id: test_uuid_bytes("consumer-1"),
        from_timestamp: None,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("service_name"));
}

#[test]
fn test_subscribe_to_service_request_validation_empty_consumer_id() {
    let request = SubscribeToServiceRequest {
        correlation_id: test_uuid_bytes("sub-123"),
        service_name: "service-02-auth".to_string(),
        message_types: vec![],
        consumer_id: vec![],
        from_timestamp: None,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("consumer_id"));
}
