//! Unit tests for MessagePublishing business logic
//!
//! Tests business logic for message publishing operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::message_publishing::{
        BatchMessage, PublishBatchRequest, PublishMessageRequest,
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
    fn test_publish_message_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");
        let user_id = test_uuid_bytes("user-1");

        let request = PublishMessageRequest {
            correlation_id: correlation_id.clone(),
            topic: "test-topic".to_string(),
            key: Some("test-key".to_string()),
            value: b"test-value".to_vec(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: Some("test-service".to_string()),
            user_id: user_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.topic, "test-topic");
    }

    #[test]
    fn test_publish_batch_business_logic() {
        let correlation_id = test_uuid_bytes("corr-batch");
        let user_id = test_uuid_bytes("user-1");

        let messages = vec![
            BatchMessage {
                key: Some("key1".to_string()),
                value: b"value1".to_vec(),
                headers: HashMap::new(),
                partition: None,
                timestamp: None,
                correlation_id: test_uuid_bytes("msg-1"),
            },
            BatchMessage {
                key: Some("key2".to_string()),
                value: b"value2".to_vec(),
                headers: HashMap::new(),
                partition: None,
                timestamp: None,
                correlation_id: test_uuid_bytes("msg-2"),
            },
        ];

        let request = PublishBatchRequest {
            correlation_id: correlation_id.clone(),
            topic: "test-topic".to_string(),
            messages,
            ordered: true,
            batch_size: 100,
            source_service: Some("test-service".to_string()),
            user_id: user_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.messages.len(), 2);
    }
}
