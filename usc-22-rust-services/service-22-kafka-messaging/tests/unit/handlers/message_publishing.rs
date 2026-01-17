//! Unit tests for MessagePublishingHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)

use service_22_kafka_messaging::application::models::message_publishing::models::{
    PublishBatchRequest, PublishMessageRequest,
};
use service_22_kafka_messaging::usc::kafka::v1::{
    BatchMessage as ProtoBatchMessage, PublishBatchRequest as ProtoPublishBatchRequest,
    PublishMessageRequest as ProtoPublishMessageRequest,
};
use std::collections::HashMap;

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
fn test_proto_to_domain_publish_message_request() {
    let mut headers = HashMap::new();
    headers.insert("header1".to_string(), "value1".to_string());

    let correlation_id = test_uuid_bytes("corr-publish");
    let user_id = test_uuid_bytes("user-publish");

    let proto_request = ProtoPublishMessageRequest {
        correlation_id: correlation_id.clone(),
        topic: "test-topic".to_string(),
        key: Some("test-key".to_string()),
        value: b"test-value".to_vec(),
        headers: headers.clone(),
        partition: Some(1),
        timestamp: Some(prost_types::Timestamp {
            seconds: 1000,
            nanos: 0,
        }),
        source_service: Some("test-service".to_string()),
        user_id: user_id.clone(),
    };

    let domain_request: PublishMessageRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.topic, "test-topic");
    assert_eq!(domain_request.key, Some("test-key".to_string()));
    assert_eq!(domain_request.value, b"test-value".to_vec());
    assert_eq!(domain_request.headers.len(), 1);
    assert_eq!(domain_request.partition, Some(1));
    assert_eq!(
        domain_request.source_service,
        Some("test-service".to_string())
    );
}

#[test]
fn test_proto_to_domain_publish_message_request_minimal() {
    let proto_request = ProtoPublishMessageRequest {
        correlation_id: Vec::new(),
        topic: "test-topic".to_string(),
        key: None,
        value: b"test-value".to_vec(),
        headers: HashMap::new(),
        partition: None,
        timestamp: None,
        source_service: None,
        user_id: Vec::new(),
    };

    let domain_request: PublishMessageRequest = proto_request.into();

    assert_eq!(domain_request.topic, "test-topic");
    assert!(domain_request.key.is_none());
    assert_eq!(domain_request.headers.len(), 0);
    assert!(domain_request.partition.is_none());
}

#[test]
fn test_proto_to_domain_publish_batch_request() {
    let batch_corr = test_uuid_bytes("batch-corr");
    let user_id = test_uuid_bytes("user-batch");

    let messages = vec![
        ProtoBatchMessage {
            key: Some("key1".to_string()),
            value: b"value1".to_vec(),
            headers: HashMap::new(),
            partition: None,
            timestamp: None,
            correlation_id: Vec::new(),
        },
        ProtoBatchMessage {
            key: Some("key2".to_string()),
            value: b"value2".to_vec(),
            headers: HashMap::new(),
            partition: Some(1),
            timestamp: None,
            correlation_id: test_uuid_bytes("msg-2"),
        },
    ];

    let proto_request = ProtoPublishBatchRequest {
        correlation_id: batch_corr.clone(),
        topic: "test-topic".to_string(),
        messages: messages.clone(),
        ordered: true,
        batch_size: 10,
        source_service: Some("test-service".to_string()),
        user_id: user_id.clone(),
    };

    let domain_request: PublishBatchRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, batch_corr);
    assert_eq!(domain_request.topic, "test-topic");
    assert_eq!(domain_request.messages.len(), 2);
    assert!(domain_request.ordered);
    assert_eq!(domain_request.batch_size, 10);
    assert_eq!(
        domain_request.source_service,
        Some("test-service".to_string())
    );
    assert_eq!(domain_request.messages[1].partition, Some(1));
}

#[test]
fn test_timestamp_conversion() {
    let proto_request = ProtoPublishMessageRequest {
        correlation_id: Vec::new(),
        topic: "test-topic".to_string(),
        key: None,
        value: b"test-value".to_vec(),
        headers: HashMap::new(),
        partition: None,
        timestamp: Some(prost_types::Timestamp {
            seconds: 1000,
            nanos: 500,
        }),
        source_service: None,
        user_id: Vec::new(),
    };

    let domain_request: PublishMessageRequest = proto_request.into();

    assert!(domain_request.timestamp.is_some());
    let ts = domain_request.timestamp.unwrap();
    assert_eq!(ts.seconds, 1000);
    assert_eq!(ts.nanos, 500);
}
