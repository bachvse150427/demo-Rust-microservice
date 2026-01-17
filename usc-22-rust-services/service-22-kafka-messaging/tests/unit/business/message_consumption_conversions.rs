//! Unit tests for MessageConsumption proto ↔ domain conversions

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::message_consumption::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    #[test]
    fn test_subscribe_request_bidirectional() {
        let proto = proto::SubscribeRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid(), // Vec<u8>, not String
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: Some("test-service".to_string()),
            event_types: vec!["user.created".to_string()],
        };

        let domain: SubscribeRequest = proto.clone().into();
        let back_to_proto: proto::SubscribeRequest = domain.into();

        assert_eq!(back_to_proto.topic, proto.topic);
        assert_eq!(back_to_proto.consumer_group, proto.consumer_group);
        assert!(back_to_proto.auto_commit);
    }

    #[test]
    fn test_subscribe_with_offset_request_bidirectional() {
        let proto = proto::SubscribeWithOffsetRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid(), // Vec<u8>, not String
            offset: 12345,
            auto_commit: false,
            max_messages: 50,
            timeout_ms: 3000,
            source_service: Some("test-service".to_string()),
        };

        let domain: SubscribeWithOffsetRequest = proto.clone().into();
        let back_to_proto: proto::SubscribeWithOffsetRequest = domain.into();

        assert_eq!(back_to_proto.offset, 12345);
        assert!(!back_to_proto.auto_commit);
    }

    #[test]
    fn test_subscribe_to_partition_request_bidirectional() {
        let proto = proto::SubscribeToPartitionRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            partition: 0,
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid(), // Vec<u8>, not String
            offset: 12345,            // i64, not Option<i64>
            auto_commit: true,
            max_messages: 100,
            timeout_ms: 5000,
            source_service: Some("test-service".to_string()),
        };

        let domain: SubscribeToPartitionRequest = proto.clone().into();
        let back_to_proto: proto::SubscribeToPartitionRequest = domain.into();

        assert_eq!(back_to_proto.partition, 0);
        assert_eq!(back_to_proto.offset, 12345); // Compare i64 with i64
    }

    #[test]
    fn test_consumed_message_bidirectional() {
        let mut headers = HashMap::new();
        headers.insert("event-type".to_string(), "user.created".to_string());

        let proto = proto::ConsumedMessage {
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 12345,
            key: Some("key1".to_string()),
            value: b"value1".to_vec(),
            headers: headers.clone(),
            timestamp: Some(prost_types::Timestamp {
                // Option<Timestamp>, not Option<i64>
                seconds: 1640000000,
                nanos: 0,
            }),
            correlation_id: test_uuid(),
            source_service: Some("test-service".to_string()),
            event_type: Some("user.created".to_string()),
            event_version: Some("v1".to_string()),
            schema_id: Some(test_uuid()), // Option<Vec<u8>>, not Option<i32>
            is_redelivery: false,
            delivery_attempt: 1,
        };

        let domain: ConsumedMessage = proto.clone().into();
        let back_to_proto: proto::ConsumedMessage = domain.into();

        assert_eq!(back_to_proto.topic, proto.topic);
        assert_eq!(back_to_proto.offset, 12345);
        assert!(!back_to_proto.is_redelivery);
    }

    #[test]
    fn test_commit_offset_request_bidirectional() {
        let proto = proto::CommitOffsetRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 12345,
            consumer_group: "test-group".to_string(),
            consumer_id: test_uuid(), // Vec<u8>, not String
            timestamp: Some(prost_types::Timestamp {
                // Option<Timestamp>, not Option<i64>
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: CommitOffsetRequest = proto.clone().into();
        let back_to_proto: proto::CommitOffsetRequest = domain.into();

        assert_eq!(back_to_proto.offset, 12345);
        assert_eq!(back_to_proto.consumer_group, proto.consumer_group);
    }

    #[test]
    fn test_commit_offset_data_bidirectional() {
        let proto = proto::CommitOffsetData {
            committed_offset: 12345,
            committed_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: CommitOffsetData = proto.into();
        let back_to_proto: proto::CommitOffsetData = domain.into();

        assert_eq!(back_to_proto.committed_offset, 12345);
    }

    #[test]
    fn test_dead_letter_queue_message_bidirectional() {
        let proto = proto::DeadLetterQueueMessage {
            dlq_message_id: test_uuid(),
            original_topic: "test-topic".to_string(),
            original_partition: 0,
            original_offset: 12345,
            message_key: Some("key1".to_string()),
            message_payload: b"payload".to_vec(),
            error_reason: "Processing failed".to_string(),
            error_code: Some("ERR_001".to_string()), // Option<String>, not String
            source_service: Some("test-service".to_string()),
            correlation_id: test_uuid(),
            retry_count: 3,
            next_retry_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            last_attempt_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            status: 1,
        };

        let domain: DeadLetterQueueMessage = proto.clone().into();
        let back_to_proto: proto::DeadLetterQueueMessage = domain.into();

        assert_eq!(back_to_proto.original_topic, proto.original_topic);
        assert_eq!(back_to_proto.retry_count, 3);
    }

    #[test]
    fn test_handle_failed_message_request_bidirectional() {
        let proto = proto::HandleFailedMessageRequest {
            correlation_id: test_uuid(),
            original_topic: "test-topic".to_string(),
            original_partition: 0,
            original_offset: 12345,
            message_key: Some("key1".to_string()),
            message_payload: b"payload".to_vec(),
            error_reason: "Processing failed".to_string(),
            error_code: Some("ERR_001".to_string()), // Option<String>, not String
            source_service: Some("test-service".to_string()),
        };

        let domain: HandleFailedMessageRequest = proto.clone().into();
        let back_to_proto: proto::HandleFailedMessageRequest = domain.into();

        assert_eq!(back_to_proto.error_reason, proto.error_reason);
    }

    #[test]
    fn test_handle_failed_message_data_bidirectional() {
        let proto = proto::HandleFailedMessageData {
            dlq_message_id: test_uuid(),
            dlq_topic: "dlq-topic".to_string(),
            dlq_entry: None,
        };

        let domain: HandleFailedMessageData = proto.clone().into();
        let back_to_proto: proto::HandleFailedMessageData = domain.into();

        assert_eq!(back_to_proto.dlq_topic, proto.dlq_topic);
    }

    #[test]
    fn test_retry_message_request_bidirectional() {
        let proto = proto::RetryMessageRequest {
            correlation_id: test_uuid(),
            dlq_message_id: test_uuid(),
        };

        let domain: RetryMessageRequest = proto.clone().into();
        let back_to_proto: proto::RetryMessageRequest = domain.into();

        assert_eq!(back_to_proto.dlq_message_id, proto.dlq_message_id);
    }

    #[test]
    fn test_retry_message_data_bidirectional() {
        let proto = proto::RetryMessageData {
            dlq_message_id: test_uuid(),
            new_retry_count: 4,
            next_retry_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: RetryMessageData = proto.clone().into();
        let back_to_proto: proto::RetryMessageData = domain.into();

        assert_eq!(back_to_proto.new_retry_count, 4);
    }

    #[test]
    fn test_list_dlq_messages_request_bidirectional() {
        let proto = proto::ListDlqMessagesRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(), // String, not Option<String>
            page_size: 50,
            page_token: "token123".to_string(),
        };

        let domain: ListDlqMessagesRequest = proto.clone().into();
        let back_to_proto: proto::ListDlqMessagesRequest = domain.into();

        assert_eq!(back_to_proto.page_size, 50);
    }

    #[test]
    fn test_list_dlq_messages_data_bidirectional() {
        let proto = proto::ListDlqMessagesData {
            messages: vec![],
            total_count: 0,
            page_size: 50,
            next_page_token: "".to_string(),
        };

        let domain: ListDlqMessagesData = proto.clone().into();
        let back_to_proto: proto::ListDlqMessagesData = domain.into();

        assert_eq!(back_to_proto.total_count, 0);
    }
}
