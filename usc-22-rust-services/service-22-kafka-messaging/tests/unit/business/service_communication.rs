//! Unit tests for ServiceCommunication business logic
//!
//! Tests business logic for service communication operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::service_communication::{
        message_priority, BroadcastMessageRequest, GetMessageStatusRequest, RequestReplyRequest,
        SendBatchMessagesRequest, SendMessageRequest, ServiceMessage,
    };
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

    #[test]
    fn test_send_message_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let request = SendMessageRequest {
            correlation_id: correlation_id.clone(),
            target_service: "service-02".to_string(),
            message_type: "user.created".to_string(),
            payload: b"test payload".to_vec(),
            headers: HashMap::new(),
            source_service: "service-01".to_string(),
            priority: message_priority::NORMAL,
            ttl_ms: 30000,
            require_ack: true,
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.target_service, "service-02");
    }

    #[test]
    fn test_send_batch_messages_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let message1 = SendMessageRequest {
            correlation_id: test_uuid_bytes("msg-1"),
            target_service: "service-02".to_string(),
            message_type: "user.created".to_string(),
            payload: b"message 1".to_vec(),
            headers: HashMap::new(),
            source_service: "service-01".to_string(),
            priority: message_priority::NORMAL,
            ttl_ms: 30000,
            require_ack: true,
        };

        let message2 = SendMessageRequest {
            correlation_id: test_uuid_bytes("msg-2"),
            target_service: "service-03".to_string(),
            message_type: "user.updated".to_string(),
            payload: b"message 2".to_vec(),
            headers: HashMap::new(),
            source_service: "service-01".to_string(),
            priority: message_priority::HIGH,
            ttl_ms: 60000,
            require_ack: false,
        };

        let request = SendBatchMessagesRequest {
            correlation_id: correlation_id.clone(),
            messages: vec![message1, message2],
            source_service: "service-01".to_string(),
            ordered: true,
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.messages.len(), 2);
    }

    #[test]
    fn test_request_reply_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let request = RequestReplyRequest {
            correlation_id: correlation_id.clone(),
            target_service: "service-02".to_string(),
            request_type: "get.user".to_string(),
            request_payload: b"user id payload".to_vec(),
            headers: HashMap::new(),
            source_service: "service-01".to_string(),
            timeout_ms: 5000,
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.timeout_ms, 5000);
    }

    #[test]
    fn test_broadcast_message_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let request = BroadcastMessageRequest {
            correlation_id: correlation_id.clone(),
            target_services: vec!["service-02".to_string(), "service-03".to_string()],
            message_type: "system.notification".to_string(),
            payload: b"broadcast payload".to_vec(),
            headers: HashMap::new(),
            source_service: "service-01".to_string(),
            exclude_self: true,
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.target_services.len(), 2);
    }

    #[test]
    fn test_get_message_status_business_logic() {
        let message_id = test_uuid_bytes("msg-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = GetMessageStatusRequest {
            correlation_id: correlation_id.clone(),
            message_id: message_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.message_id, message_id);
    }

    #[test]
    fn test_service_message_structure() {
        let message_id = test_uuid_bytes("msg-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let message = ServiceMessage {
            message_id: message_id.clone(),
            source_service: "service-01".to_string(),
            target_service: "service-02".to_string(),
            message_type: "user.created".to_string(),
            payload: b"test payload".to_vec(),
            headers: HashMap::new(),
            correlation_id: correlation_id.clone(),
            priority: message_priority::HIGH,
            sent_at: None,
            received_at: None,
        };

        assert_eq!(message.message_id, message_id);
        assert_eq!(message.source_service, "service-01");
        assert_eq!(message.target_service, "service-02");
    }
}
