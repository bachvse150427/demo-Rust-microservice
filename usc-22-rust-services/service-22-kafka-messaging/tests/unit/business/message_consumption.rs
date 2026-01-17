//! Unit tests for MessageConsumption business logic
//!
//! Tests business logic for message consumption operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::message_consumption::{
        CommitOffsetRequest, SubscribeRequest, SubscribeWithOffsetRequest,
    };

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
    fn test_subscribe_request_business_logic() {
        let consumer_id = test_uuid_bytes("consumer-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = SubscribeRequest {
            correlation_id: correlation_id.clone(),
            topic: "test-topic".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: consumer_id.clone(),
            auto_commit: true,
            max_messages: 500,
            timeout_ms: 5000,
            source_service: Some("test-service".to_string()),
            event_types: vec!["event1".to_string()],
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.topic, "test-topic");
    }

    #[test]
    fn test_subscribe_with_offset_business_logic() {
        let consumer_id = test_uuid_bytes("consumer-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = SubscribeWithOffsetRequest {
            correlation_id: correlation_id.clone(),
            topic: "test-topic".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: consumer_id.clone(),
            offset: 100,
            auto_commit: true,
            max_messages: 500,
            timeout_ms: 5000,
            source_service: Some("test-service".to_string()),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.offset, 100);
    }

    #[test]
    fn test_commit_offset_business_logic() {
        let consumer_id = test_uuid_bytes("consumer-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = CommitOffsetRequest {
            correlation_id: correlation_id.clone(),
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 100,
            consumer_group: "test-group".to_string(),
            consumer_id: consumer_id.clone(),
            timestamp: None,
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.offset, 100);
    }
}
