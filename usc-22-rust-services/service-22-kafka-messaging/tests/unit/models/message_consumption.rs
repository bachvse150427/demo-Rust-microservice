//! Unit tests for Message Consumption domain models
//!
//! Tests validation and edge cases following tests-old pattern

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::message_consumption::*;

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
    // SubscribeRequest Tests
    // ========================================

    #[test]
    fn test_subscribe_request_validation() {
        // Valid request
        let valid_request = SubscribeRequest {
            correlation_id: test_uuid_bytes("sub-corr-1"),
            topic: "test-topic".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-1"),
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
            event_types: vec![],
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty topic
        let invalid_request = SubscribeRequest {
            correlation_id: test_uuid_bytes("sub-corr-2"),
            topic: "".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-2"),
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
            event_types: vec![],
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty consumer_group
        let invalid_request2 = SubscribeRequest {
            correlation_id: test_uuid_bytes("sub-corr-3"),
            topic: "test-topic".to_string(),
            consumer_group: "".to_string(),
            consumer_id: test_uuid_bytes("consumer-3"),
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
            event_types: vec![],
        };
        assert!(invalid_request2.validate().is_err());
    }

    // ========================================
    // SubscribeWithOffsetRequest Tests
    // ========================================

    #[test]
    fn test_subscribe_with_offset_request_validation() {
        // Valid request
        let valid_request = SubscribeWithOffsetRequest {
            correlation_id: test_uuid_bytes("offset-corr-1"),
            topic: "test-topic".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-offset-1"),
            offset: 100,
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty topic
        let invalid_request = SubscribeWithOffsetRequest {
            correlation_id: test_uuid_bytes("offset-corr-2"),
            topic: "".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-offset-2"),
            offset: 100,
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: negative offset
        let invalid_request2 = SubscribeWithOffsetRequest {
            correlation_id: test_uuid_bytes("offset-corr-3"),
            topic: "test-topic".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-offset-3"),
            offset: -1,
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
        };
        assert!(invalid_request2.validate().is_err());
    }

    // ========================================
    // SubscribeToPartitionRequest Tests
    // ========================================

    #[test]
    fn test_subscribe_to_partition_request_validation() {
        // Valid request
        let valid_request = SubscribeToPartitionRequest {
            correlation_id: test_uuid_bytes("part-corr-1"),
            topic: "test-topic".to_string(),
            partition: 0,
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-part-1"),
            offset: 0,
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty topic
        let invalid_request = SubscribeToPartitionRequest {
            correlation_id: test_uuid_bytes("part-corr-2"),
            topic: "".to_string(),
            partition: 0,
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-part-2"),
            offset: 0,
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: negative partition
        let invalid_request2 = SubscribeToPartitionRequest {
            correlation_id: test_uuid_bytes("part-corr-3"),
            topic: "test-topic".to_string(),
            partition: -1,
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-part-3"),
            offset: 0,
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: None,
        };
        assert!(invalid_request2.validate().is_err());
    }

    // ========================================
    // CommitOffsetRequest Tests
    // ========================================

    #[test]
    fn test_commit_offset_request_validation() {
        // Valid request
        let valid_request = CommitOffsetRequest {
            correlation_id: test_uuid_bytes("commit-corr-1"),
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 100,
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-commit-1"),
            timestamp: None,
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty topic
        let invalid_request = CommitOffsetRequest {
            correlation_id: test_uuid_bytes("commit-corr-2"),
            topic: "".to_string(),
            partition: 0,
            offset: 100,
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-commit-2"),
            timestamp: None,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: negative offset
        let invalid_request2 = CommitOffsetRequest {
            correlation_id: test_uuid_bytes("commit-corr-3"),
            topic: "test-topic".to_string(),
            partition: 0,
            offset: -1,
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid_bytes("consumer-commit-3"),
            timestamp: None,
        };
        assert!(invalid_request2.validate().is_err());
    }

    // ========================================
    // HandleFailedMessageRequest Tests
    // ========================================

    #[test]
    fn test_handle_failed_message_request_validation() {
        // Valid request
        let valid_request = HandleFailedMessageRequest {
            correlation_id: test_uuid_bytes("failed-corr-1"),
            original_topic: "test-topic".to_string(),
            original_partition: 0,
            original_offset: 100,
            message_key: None,
            message_payload: b"test-payload".to_vec(),
            error_reason: "Processing failed".to_string(),
            error_code: None,
            source_service: None,
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty original_topic
        let invalid_request = HandleFailedMessageRequest {
            correlation_id: test_uuid_bytes("failed-corr-2"),
            original_topic: "".to_string(),
            original_partition: 0,
            original_offset: 100,
            message_key: None,
            message_payload: b"test-payload".to_vec(),
            error_reason: "Processing failed".to_string(),
            error_code: None,
            source_service: None,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: negative partition
        let invalid_request2 = HandleFailedMessageRequest {
            correlation_id: test_uuid_bytes("failed-corr-3"),
            original_topic: "test-topic".to_string(),
            original_partition: -1,
            original_offset: 100,
            message_key: None,
            message_payload: b"test-payload".to_vec(),
            error_reason: "Processing failed".to_string(),
            error_code: None,
            source_service: None,
        };
        assert!(invalid_request2.validate().is_err());

        // Invalid: empty error_reason
        let invalid_request3 = HandleFailedMessageRequest {
            correlation_id: test_uuid_bytes("failed-corr-4"),
            original_topic: "test-topic".to_string(),
            original_partition: 0,
            original_offset: 100,
            message_key: None,
            message_payload: b"test-payload".to_vec(),
            error_reason: "".to_string(),
            error_code: None,
            source_service: None,
        };
        assert!(invalid_request3.validate().is_err());
    }

    // ========================================
    // RetryMessageRequest Tests
    // ========================================

    #[test]
    fn test_retry_message_request_validation() {
        // Valid request
        let valid_request = RetryMessageRequest {
            correlation_id: test_uuid_bytes("retry-corr-1"),
            dlq_message_id: test_uuid_bytes("dlq-msg-1"),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty dlq_message_id
        let invalid_request = RetryMessageRequest {
            correlation_id: test_uuid_bytes("retry-corr-2"),
            dlq_message_id: vec![],
        };
        assert!(invalid_request.validate().is_err());
    }

    // ========================================
    // ListDlqMessagesRequest Tests
    // ========================================

    #[test]
    fn test_list_dlq_messages_request_validation() {
        // Valid request
        let valid_request = ListDlqMessagesRequest {
            correlation_id: test_uuid_bytes("dlq-corr-1"),
            topic: "test-topic".to_string(),
            page_size: 100,
            page_token: "".to_string(),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty topic
        let invalid_request = ListDlqMessagesRequest {
            correlation_id: test_uuid_bytes("dlq-corr-2"),
            topic: "".to_string(),
            page_size: 100,
            page_token: "".to_string(),
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: page_size <= 0
        let invalid_request2 = ListDlqMessagesRequest {
            correlation_id: test_uuid_bytes("dlq-corr-3"),
            topic: "test-topic".to_string(),
            page_size: 0,
            page_token: "".to_string(),
        };
        assert!(invalid_request2.validate().is_err());
    }
}
