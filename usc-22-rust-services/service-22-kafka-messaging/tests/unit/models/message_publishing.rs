//! Unit tests for Message Publishing domain models
//!
//! Tests validation and edge cases following tests-old pattern

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::message_publishing::*;
    use std::collections::HashMap;

    /// Helper to generate test UUID bytes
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

    // ========================================
    // PublishMessageRequest Tests
    // ========================================

    #[test]
    fn test_publish_message_request_validation() {
        // Valid request
        let valid_request = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            topic: "test-topic".to_string(),
            key: None,
            value: b"test-value".to_vec(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-1"),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty topic
        let invalid_request = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-2"),
            topic: "".to_string(),
            key: None,
            value: b"test-value".to_vec(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-2"),
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty value
        let invalid_request2 = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-3"),
            topic: "test-topic".to_string(),
            key: None,
            value: vec![],
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-3"),
        };
        assert!(invalid_request2.validate().is_err());
    }

    #[test]
    fn test_publish_message_with_large_payload() {
        // Test with 1KB payload
        let payload_1kb = vec![b'A'; 1024];
        let request = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-1kb"),
            topic: "test-topic".to_string(),
            key: None,
            value: payload_1kb.clone(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-1kb"),
        };
        assert!(request.validate().is_ok());
        assert_eq!(request.value.len(), 1024);

        // Test with 100KB payload
        let payload_100kb = vec![b'B'; 102400];
        let request_large = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-100kb"),
            topic: "test-topic".to_string(),
            key: None,
            value: payload_100kb.clone(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-100kb"),
        };
        assert!(request_large.validate().is_ok());
        assert_eq!(request_large.value.len(), 102400);
    }

    #[test]
    fn test_publish_message_with_multiple_headers() {
        let mut headers = HashMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        headers.insert("event-type".to_string(), "user.created".to_string());
        headers.insert("event-version".to_string(), "v1".to_string());
        headers.insert("source-service".to_string(), "user-service".to_string());

        let request = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-headers"),
            topic: "events".to_string(),
            key: Some("user-123".to_string()),
            value: b"event-data".to_vec(),
            headers: headers.clone(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-headers"),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.headers.len(), 4);
        assert_eq!(
            request.headers.get("content-type"),
            Some(&"application/json".to_string())
        );
    }

    #[test]
    fn test_publish_message_with_partition_assignment() {
        // Test with specific partition
        let request_p0 = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-p0"),
            topic: "test-topic".to_string(),
            key: None,
            value: b"test".to_vec(),
            headers: HashMap::new(),
            partition: Some(0),
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-p0"),
        };
        assert_eq!(request_p0.partition, Some(0));

        // Test with different partition
        let request_p5 = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-p5"),
            topic: "test-topic".to_string(),
            key: None,
            value: b"test".to_vec(),
            headers: HashMap::new(),
            partition: Some(5),
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-p5"),
        };
        assert_eq!(request_p5.partition, Some(5));

        // Test without partition (None)
        let request_auto = PublishMessageRequest {
            correlation_id: test_uuid_bytes("corr-auto"),
            topic: "test-topic".to_string(),
            key: None,
            value: b"test".to_vec(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-auto"),
        };
        assert_eq!(request_auto.partition, None);
    }

    // ========================================
    // PublishBatchRequest Tests
    // ========================================

    #[test]
    fn test_publish_batch_request_validation() {
        // Valid request
        let valid_request = PublishBatchRequest {
            correlation_id: test_uuid_bytes("batch-corr-1"),
            topic: "test-topic".to_string(),
            messages: vec![BatchMessage {
                key: None,
                value: b"test".to_vec(),
                headers: HashMap::new(),
                partition: None,
                timestamp: None,
                correlation_id: test_uuid_bytes("msg-corr-1"),
            }],
            ordered: true,
            batch_size: 1,
            source_service: None,
            user_id: test_uuid_bytes("user-batch-1"),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty topic
        let invalid_request = PublishBatchRequest {
            correlation_id: test_uuid_bytes("batch-corr-2"),
            topic: "".to_string(),
            messages: vec![BatchMessage {
                key: None,
                value: b"test".to_vec(),
                headers: HashMap::new(),
                partition: None,
                timestamp: None,
                correlation_id: test_uuid_bytes("msg-corr-2"),
            }],
            ordered: false,
            batch_size: 1,
            source_service: None,
            user_id: test_uuid_bytes("user-batch-2"),
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty messages
        let invalid_request2 = PublishBatchRequest {
            correlation_id: test_uuid_bytes("batch-corr-3"),
            topic: "test-topic".to_string(),
            messages: vec![],
            ordered: false,
            batch_size: 0,
            source_service: None,
            user_id: test_uuid_bytes("user-batch-3"),
        };
        assert!(invalid_request2.validate().is_err());
    }

    #[test]
    fn test_batch_publish_ordered_vs_unordered() {
        // Test ordered batch
        let ordered_request = PublishBatchRequest {
            correlation_id: test_uuid_bytes("batch-ordered"),
            topic: "test-topic".to_string(),
            messages: vec![
                BatchMessage {
                    key: Some("key1".to_string()),
                    value: b"value1".to_vec(),
                    headers: HashMap::new(),
                    partition: Some(0),
                    timestamp: None,
                    correlation_id: test_uuid_bytes("msg-1"),
                },
                BatchMessage {
                    key: Some("key2".to_string()),
                    value: b"value2".to_vec(),
                    headers: HashMap::new(),
                    partition: Some(0),
                    timestamp: None,
                    correlation_id: test_uuid_bytes("msg-2"),
                },
            ],
            ordered: true,
            batch_size: 2,
            source_service: None,
            user_id: test_uuid_bytes("user-ordered"),
        };
        assert!(ordered_request.ordered);

        // Test unordered batch
        let unordered_request = PublishBatchRequest {
            correlation_id: test_uuid_bytes("batch-unordered"),
            topic: "test-topic".to_string(),
            messages: vec![BatchMessage {
                key: Some("key1".to_string()),
                value: b"value1".to_vec(),
                headers: HashMap::new(),
                partition: None,
                timestamp: None,
                correlation_id: test_uuid_bytes("msg-3"),
            }],
            ordered: false,
            batch_size: 1,
            source_service: None,
            user_id: test_uuid_bytes("user-unordered"),
        };
        assert!(!unordered_request.ordered);
    }

    #[test]
    fn test_batch_publish_with_batch_size_limit() {
        // Test with batch size limit
        let request_with_limit = PublishBatchRequest {
            correlation_id: test_uuid_bytes("batch-limit"),
            topic: "test-topic".to_string(),
            messages: vec![
                BatchMessage {
                    key: None,
                    value: b"msg1".to_vec(),
                    headers: HashMap::new(),
                    partition: None,
                    timestamp: None,
                    correlation_id: test_uuid_bytes("msg-limit-1"),
                },
                BatchMessage {
                    key: None,
                    value: b"msg2".to_vec(),
                    headers: HashMap::new(),
                    partition: None,
                    timestamp: None,
                    correlation_id: test_uuid_bytes("msg-limit-2"),
                },
            ],
            ordered: false,
            batch_size: 100,
            source_service: None,
            user_id: test_uuid_bytes("user-limit"),
        };
        assert_eq!(request_with_limit.batch_size, 100);
    }

    // ========================================
    // PublishJsonMessageRequest Tests
    // ========================================

    #[test]
    fn test_publish_json_message_request_validation() {
        // Valid request
        let valid_request = PublishJsonMessageRequest {
            correlation_id: test_uuid_bytes("json-corr-1"),
            topic: "test-topic".to_string(),
            key: None,
            json_data: r#"{"name":"test"}"#.to_string(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-json-1"),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty json_data
        let invalid_request = PublishJsonMessageRequest {
            correlation_id: test_uuid_bytes("json-corr-2"),
            topic: "test-topic".to_string(),
            key: None,
            json_data: "".to_string(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-json-2"),
        };
        assert!(invalid_request.validate().is_err());
    }

    #[test]
    fn test_json_message_with_complex_json() {
        // Test with nested JSON
        let complex_json = r#"{
            "user": {
                "id": "123",
                "name": "Test User",
                "email": "test@example.com",
                "metadata": {
                    "created_at": "2024-01-01T00:00:00Z",
                    "tags": ["tag1", "tag2"]
                }
            }
        }"#;

        let request = PublishJsonMessageRequest {
            correlation_id: test_uuid_bytes("json-complex"),
            topic: "user-events".to_string(),
            key: Some("user-123".to_string()),
            json_data: complex_json.to_string(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: Some("user-service".to_string()),
            user_id: test_uuid_bytes("user-complex"),
        };

        assert!(request.validate().is_ok());
        assert!(request.json_data.contains("user"));
        assert!(request.json_data.contains("metadata"));
    }

    // ========================================
    // PublishWithHeadersRequest Tests
    // ========================================

    #[test]
    fn test_publish_with_headers_request_validation() {
        // Valid request
        let valid_request = PublishWithHeadersRequest {
            correlation_id: test_uuid_bytes("headers-corr-1"),
            topic: "test-topic".to_string(),
            key: None,
            value: b"test-value".to_vec(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            event_type: None,
            event_version: None,
            schema_id: None,
            user_id: test_uuid_bytes("user-headers-1"),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty value
        let invalid_request = PublishWithHeadersRequest {
            correlation_id: test_uuid_bytes("headers-corr-2"),
            topic: "test-topic".to_string(),
            key: None,
            value: vec![],
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            event_type: None,
            event_version: None,
            schema_id: None,
            user_id: test_uuid_bytes("user-headers-2"),
        };
        assert!(invalid_request.validate().is_err());
    }

    #[test]
    fn test_publish_with_headers_event_metadata() {
        let mut headers = HashMap::new();
        headers.insert("custom-header".to_string(), "custom-value".to_string());

        let request = PublishWithHeadersRequest {
            correlation_id: test_uuid_bytes("headers-meta"),
            topic: "events".to_string(),
            key: Some("event-key".to_string()),
            value: b"event-data".to_vec(),
            headers: headers.clone(),
            partition: None,
            timestamp: None,
            source_service: Some("event-service".to_string()),
            event_type: Some("user.created".to_string()),
            event_version: Some("v1.0".to_string()),
            schema_id: Some(test_uuid_bytes("schema-123")),
            user_id: test_uuid_bytes("user-meta"),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.event_type, Some("user.created".to_string()));
        assert_eq!(request.event_version, Some("v1.0".to_string()));
        assert!(request.schema_id.is_some());
    }

    #[test]
    fn test_correlation_id_tracking() {
        let corr_id = test_uuid_bytes("tracking-123");

        // Test in PublishMessageRequest
        let request = PublishMessageRequest {
            correlation_id: corr_id.clone(),
            topic: "test".to_string(),
            key: None,
            value: b"test".to_vec(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            source_service: None,
            user_id: test_uuid_bytes("user-tracking"),
        };
        assert_eq!(request.correlation_id, corr_id);
    }
}
