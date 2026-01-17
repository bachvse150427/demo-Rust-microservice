//! Unit tests for MessagePublishing proto ↔ domain conversions
//!
//! Tests that proto → domain and domain → proto conversions work correctly
//! using DIRECT ASSIGNMENT (no logic, no transformations).

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::message_publishing::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    // ========================================================================
    // Request Conversions: Proto ↔ Domain (Bidirectional)
    // ========================================================================

    #[test]
    fn test_publish_message_request_proto_to_domain() {
        let mut headers = HashMap::new();
        headers.insert("header1".to_string(), "value1".to_string());

        let proto = proto::PublishMessageRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            key: Some("test-key".to_string()),
            value: b"test-value".to_vec(),
            headers: headers.clone(),
            partition: Some(0),
            timestamp: Some(prost_types::Timestamp {
                // Option<Timestamp>, not Option<i64>
                seconds: 1640000000,
                nanos: 0,
            }),
            source_service: Some("test-service".to_string()),
            user_id: test_uuid(),
        };

        let domain: PublishMessageRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.topic, "test-topic");
        assert_eq!(domain.key, Some("test-key".to_string()));
        assert_eq!(domain.value, b"test-value".to_vec());
        assert_eq!(domain.headers, headers);
        assert_eq!(domain.partition, Some(0));
    }

    #[test]
    fn test_publish_message_request_domain_to_proto() {
        let mut headers = HashMap::new();
        headers.insert("header1".to_string(), "value1".to_string());

        let domain = PublishMessageRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            key: Some("test-key".to_string()),
            value: b"test-value".to_vec(),
            headers: headers.clone(),
            partition: Some(0),
            timestamp: Some(prost_types::Timestamp {
                // Option<Timestamp>, not Option<i64>
                seconds: 1640000000,
                nanos: 0,
            }),
            source_service: Some("test-service".to_string()),
            user_id: test_uuid(),
        };

        let proto: proto::PublishMessageRequest = domain.into();

        assert_eq!(proto.correlation_id, test_uuid());
        assert_eq!(proto.topic, "test-topic");
        assert_eq!(proto.headers, headers);
    }

    #[test]
    fn test_publish_message_data_bidirectional() {
        let proto = proto::PublishMessageData {
            message_id: test_uuid(),
            offset: 12345,
            partition: 0,
            published_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: PublishMessageData = proto.clone().into();
        let back_to_proto: proto::PublishMessageData = domain.into();

        assert_eq!(back_to_proto.message_id, proto.message_id);
        assert_eq!(back_to_proto.offset, proto.offset);
        assert_eq!(back_to_proto.partition, proto.partition);
    }

    // ========================================================================
    // Batch Message Conversions
    // ========================================================================

    #[test]
    fn test_batch_message_bidirectional() {
        let mut headers = HashMap::new();
        headers.insert("header1".to_string(), "value1".to_string());

        let proto = proto::BatchMessage {
            key: Some("key1".to_string()),
            value: b"value1".to_vec(),
            headers: headers.clone(),
            partition: Some(0),
            timestamp: Some(prost_types::Timestamp {
                // Option<Timestamp>, not Option<i64>
                seconds: 1640000000,
                nanos: 0,
            }),
            correlation_id: test_uuid(),
        };

        let domain: BatchMessage = proto.clone().into();
        let back_to_proto: proto::BatchMessage = domain.into();

        assert_eq!(back_to_proto.key, proto.key);
        assert_eq!(back_to_proto.value, proto.value);
        assert_eq!(back_to_proto.headers, headers);
    }

    #[test]
    fn test_publish_batch_request_bidirectional() {
        let messages = vec![proto::BatchMessage {
            key: Some("key1".to_string()),
            value: b"value1".to_vec(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            correlation_id: test_uuid(),
        }];

        let proto = proto::PublishBatchRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            messages: messages.clone(),
            ordered: true,
            batch_size: 100,
            source_service: Some("test-service".to_string()),
            user_id: test_uuid(),
        };

        let domain: PublishBatchRequest = proto.clone().into();
        let back_to_proto: proto::PublishBatchRequest = domain.into();

        assert_eq!(back_to_proto.topic, proto.topic);
        assert_eq!(back_to_proto.messages.len(), 1);
        assert!(back_to_proto.ordered);
    }

    #[test]
    fn test_batch_result_bidirectional() {
        let proto = proto::BatchResult {
            message_id: test_uuid(),
            success: true,
            offset: 12345, // i64, not Option<i64>
            partition: 0,  // i32, not Option<i32>
            error_message: None,
        };

        let domain: BatchResult = proto.clone().into();
        let back_to_proto: proto::BatchResult = domain.into();

        assert_eq!(back_to_proto.message_id, proto.message_id);
        assert!(back_to_proto.success);
        assert_eq!(back_to_proto.offset, 12345); // Compare i64 with i64
    }

    #[test]
    fn test_publish_batch_data_bidirectional() {
        let results = vec![proto::BatchResult {
            message_id: test_uuid(),
            success: true,
            offset: 12345, // i64, not Option<i64>
            partition: 0,  // i32, not Option<i32>
            error_message: None,
        }];

        let proto = proto::PublishBatchData {
            batch_id: test_uuid(),
            published_count: 1,
            failed_count: 0,
            results: results.clone(),
            published_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            status: 1,
        };

        let domain: PublishBatchData = proto.clone().into();
        let back_to_proto: proto::PublishBatchData = domain.into();

        assert_eq!(back_to_proto.batch_id, proto.batch_id);
        assert_eq!(back_to_proto.published_count, 1);
        assert_eq!(back_to_proto.failed_count, 0);
        assert_eq!(back_to_proto.results.len(), 1);
    }

    // ========================================================================
    // JSON Message Conversions
    // ========================================================================

    #[test]
    fn test_publish_json_message_request_bidirectional() {
        let mut headers = HashMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());

        let proto = proto::PublishJsonMessageRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            key: Some("test-key".to_string()),
            json_data: r#"{"field":"value"}"#.to_string(),
            headers: headers.clone(),
            partition: Some(0),
            timestamp: Some(prost_types::Timestamp {
                // Option<Timestamp>, not Option<i64>
                seconds: 1640000000,
                nanos: 0,
            }),
            source_service: Some("test-service".to_string()),
            user_id: test_uuid(),
        };

        let domain: PublishJsonMessageRequest = proto.clone().into();
        let back_to_proto: proto::PublishJsonMessageRequest = domain.into();

        assert_eq!(back_to_proto.topic, proto.topic);
        assert_eq!(back_to_proto.json_data, proto.json_data);
        assert_eq!(back_to_proto.headers, headers);
    }

    // ========================================================================
    // Headers Message Conversions
    // ========================================================================

    #[test]
    fn test_publish_with_headers_request_bidirectional() {
        let mut headers = HashMap::new();
        headers.insert("event-type".to_string(), "user.created".to_string());

        let proto = proto::PublishWithHeadersRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            key: Some("test-key".to_string()),
            value: b"test-value".to_vec(),
            headers: headers.clone(),
            partition: Some(0),
            timestamp: Some(prost_types::Timestamp {
                // Option<Timestamp>, not Option<i64>
                seconds: 1640000000,
                nanos: 0,
            }),
            source_service: Some("test-service".to_string()),
            event_type: Some("user.created".to_string()),
            event_version: Some("v1".to_string()),
            schema_id: Some(test_uuid()), // Option<Vec<u8>>, not Option<i32>
            user_id: test_uuid(),
        };

        let domain: PublishWithHeadersRequest = proto.clone().into();
        let back_to_proto: proto::PublishWithHeadersRequest = domain.into();

        assert_eq!(back_to_proto.topic, proto.topic);
        assert_eq!(back_to_proto.event_type, Some("user.created".to_string()));
        assert_eq!(back_to_proto.event_version, Some("v1".to_string()));
        assert_eq!(back_to_proto.schema_id, Some(test_uuid())); // Compare Vec<u8> with Vec<u8>
    }
}
