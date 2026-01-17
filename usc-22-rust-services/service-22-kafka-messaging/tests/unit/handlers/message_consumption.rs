//! Unit tests for MessageConsumptionHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)
//! CRITICAL: Read proto GENERATED code FIRST before writing tests

use service_22_kafka_messaging::application::models::message_consumption::models::{
    CommitOffsetRequest, SubscribeRequest, SubscribeWithOffsetRequest,
};
use service_22_kafka_messaging::usc::kafka::v1::{
    CommitOffsetRequest as ProtoCommitOffsetRequest, SubscribeRequest as ProtoSubscribeRequest,
    SubscribeWithOffsetRequest as ProtoSubscribeWithOffsetRequest,
};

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
// Group 1: SubscribeRequest conversions (proto → domain, domain → proto)
// ============================================================================

#[test]
fn test_proto_to_domain_subscribe_request() {
    let consumer_id = test_uuid_bytes("consumer-123");
    let correlation_id = test_uuid_bytes("corr-1");

    let proto_request = ProtoSubscribeRequest {
        correlation_id: correlation_id.clone(),
        topic: "test-topic".to_string(),
        consumer_group: "test-group".to_string(),
        consumer_id: consumer_id.clone(),
        auto_commit: true,
        max_messages: 100,
        timeout_ms: 5000,
        source_service: Some("test-service".to_string()),
        event_types: vec!["user.created".to_string()],
    };

    let domain_request: SubscribeRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.topic, "test-topic");
    assert_eq!(domain_request.consumer_group, "test-group");
    assert_eq!(domain_request.consumer_id, consumer_id);
    assert!(domain_request.auto_commit);
    assert_eq!(domain_request.max_messages, 100);
    assert_eq!(domain_request.event_types.len(), 1);
}

#[test]
fn test_domain_to_proto_subscribe_request() {
    let consumer_id = test_uuid_bytes("consumer-domain");
    let correlation_id = test_uuid_bytes("corr-domain");

    let domain_request = SubscribeRequest {
        correlation_id: correlation_id.clone(),
        topic: "domain-topic".to_string(),
        consumer_group: "domain-group".to_string(),
        consumer_id: consumer_id.clone(),
        auto_commit: true,
        max_messages: 200,
        timeout_ms: 3000,
        source_service: Some("domain-service".to_string()),
        event_types: vec!["order.placed".to_string()],
    };

    let proto_request: ProtoSubscribeRequest = domain_request.into();

    assert_eq!(proto_request.correlation_id, correlation_id);
    assert_eq!(proto_request.topic, "domain-topic");
    assert_eq!(proto_request.consumer_group, "domain-group");
    assert_eq!(proto_request.max_messages, 200);
}

// ============================================================================
// Group 2: SubscribeWithOffsetRequest conversions
// ============================================================================

#[test]
fn test_proto_to_domain_subscribe_with_offset_request() {
    let consumer_id = test_uuid_bytes("consumer-456");
    let correlation_id = test_uuid_bytes("corr-2");

    let proto_request = ProtoSubscribeWithOffsetRequest {
        correlation_id: correlation_id.clone(),
        topic: "test-topic".to_string(),
        consumer_group: "test-group".to_string(),
        consumer_id: consumer_id.clone(),
        offset: 100,
        auto_commit: false,
        max_messages: 50,
        timeout_ms: 10000,
        source_service: None,
    };

    let domain_request: SubscribeWithOffsetRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.topic, "test-topic");
    assert_eq!(domain_request.offset, 100);
    assert_eq!(domain_request.consumer_id, consumer_id);
    assert!(!domain_request.auto_commit);
}

#[test]
fn test_domain_to_proto_subscribe_with_offset_request() {
    let consumer_id = test_uuid_bytes("consumer-offset-domain");
    let correlation_id = test_uuid_bytes("corr-offset-domain");

    let domain_request = SubscribeWithOffsetRequest {
        correlation_id: correlation_id.clone(),
        topic: "offset-topic".to_string(),
        consumer_group: "offset-group".to_string(),
        consumer_id: consumer_id.clone(),
        offset: 250,
        auto_commit: false,
        max_messages: 75,
        timeout_ms: 8000,
        source_service: Some("offset-service".to_string()),
    };

    let proto_request: ProtoSubscribeWithOffsetRequest = domain_request.into();

    assert_eq!(proto_request.correlation_id, correlation_id);
    assert_eq!(proto_request.offset, 250);
    assert_eq!(proto_request.max_messages, 75);
}

// ============================================================================
// Group 3: CommitOffsetRequest conversions
// ============================================================================

#[test]
fn test_proto_to_domain_commit_offset_request() {
    let consumer_id = test_uuid_bytes("consumer-commit");
    let correlation_id = test_uuid_bytes("corr-commit");

    let proto_request = ProtoCommitOffsetRequest {
        correlation_id: correlation_id.clone(),
        topic: "test-topic".to_string(),
        partition: 3,
        offset: 500,
        consumer_group: "test-group".to_string(),
        consumer_id: consumer_id.clone(),
        timestamp: Some(prost_types::Timestamp {
            seconds: 1000,
            nanos: 0,
        }),
    };

    let domain_request: CommitOffsetRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.topic, "test-topic");
    assert_eq!(domain_request.partition, 3);
    assert_eq!(domain_request.offset, 500);
    assert_eq!(domain_request.consumer_group, "test-group");
    assert_eq!(domain_request.consumer_id, consumer_id);
}

#[test]
fn test_domain_to_proto_commit_offset_request() {
    let consumer_id = test_uuid_bytes("consumer-commit-domain");
    let correlation_id = test_uuid_bytes("corr-commit-domain");

    let domain_request = CommitOffsetRequest {
        correlation_id: correlation_id.clone(),
        topic: "commit-topic".to_string(),
        partition: 5,
        offset: 1000,
        consumer_group: "commit-group".to_string(),
        consumer_id: consumer_id.clone(),
        timestamp: Some(prost_types::Timestamp {
            seconds: 2000,
            nanos: 500,
        }),
    };

    let proto_request: ProtoCommitOffsetRequest = domain_request.into();

    assert_eq!(proto_request.correlation_id, correlation_id);
    assert_eq!(proto_request.partition, 5);
    assert_eq!(proto_request.offset, 1000);
}

// ============================================================================
// Group 4: SubscribeToPartitionRequest conversions
// ============================================================================

#[test]
fn test_proto_to_domain_subscribe_to_partition_request() {
    use service_22_kafka_messaging::application::models::message_consumption::models::SubscribeToPartitionRequest;
    use service_22_kafka_messaging::usc::kafka::v1::SubscribeToPartitionRequest as ProtoSubscribeToPartitionRequest;

    let consumer_id = test_uuid_bytes("consumer-partition");
    let correlation_id = test_uuid_bytes("corr-partition");

    let proto_request = ProtoSubscribeToPartitionRequest {
        correlation_id: correlation_id.clone(),
        topic: "partition-topic".to_string(),
        partition: 2,
        consumer_group: "partition-group".to_string(),
        consumer_id: consumer_id.clone(),
        offset: 150,
        auto_commit: true,
        max_messages: 50,
        timeout_ms: 4000,
        source_service: Some("partition-service".to_string()),
    };

    let domain_request: SubscribeToPartitionRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.partition, 2);
    assert_eq!(domain_request.offset, 150);
}

#[test]
fn test_domain_to_proto_subscribe_to_partition_request() {
    use service_22_kafka_messaging::application::models::message_consumption::models::SubscribeToPartitionRequest;
    use service_22_kafka_messaging::usc::kafka::v1::SubscribeToPartitionRequest as ProtoSubscribeToPartitionRequest;

    let consumer_id = test_uuid_bytes("consumer-partition-domain");
    let correlation_id = test_uuid_bytes("corr-partition-domain");

    let domain_request = SubscribeToPartitionRequest {
        correlation_id: correlation_id.clone(),
        topic: "partition-domain-topic".to_string(),
        partition: 4,
        consumer_group: "partition-domain-group".to_string(),
        consumer_id: consumer_id.clone(),
        offset: 300,
        auto_commit: false,
        max_messages: 100,
        timeout_ms: 6000,
        source_service: None,
    };

    let proto_request: ProtoSubscribeToPartitionRequest = domain_request.into();

    assert_eq!(proto_request.correlation_id, correlation_id);
    assert_eq!(proto_request.partition, 4);
    assert_eq!(proto_request.offset, 300);
}

// ============================================================================
// Group 5: ConsumedMessage conversions
// ============================================================================

#[test]
fn test_proto_to_domain_consumed_message() {
    use service_22_kafka_messaging::application::models::message_consumption::models::ConsumedMessage;
    use service_22_kafka_messaging::usc::kafka::v1::ConsumedMessage as ProtoConsumedMessage;

    let correlation_id = test_uuid_bytes("corr-consumed");
    let schema_id = test_uuid_bytes("schema-123");

    let proto_message = ProtoConsumedMessage {
        topic: "consumed-topic".to_string(),
        partition: 1,
        offset: 500,
        key: Some("key-123".to_string()),
        value: vec![4, 5, 6],
        headers: std::collections::HashMap::new(),
        timestamp: Some(prost_types::Timestamp {
            seconds: 1500,
            nanos: 0,
        }),
        correlation_id: correlation_id.clone(),
        source_service: Some("consumed-service".to_string()),
        event_type: Some("message.consumed".to_string()),
        event_version: Some("v1".to_string()),
        schema_id: Some(schema_id.clone()),
        is_redelivery: false,
        delivery_attempt: 1,
    };

    let domain_message: ConsumedMessage = proto_message.into();

    assert_eq!(domain_message.topic, "consumed-topic");
    assert_eq!(domain_message.partition, 1);
    assert_eq!(domain_message.offset, 500);
    assert_eq!(domain_message.delivery_attempt, 1);
}

#[test]
fn test_domain_to_proto_consumed_message() {
    use service_22_kafka_messaging::application::models::message_consumption::models::ConsumedMessage;
    use service_22_kafka_messaging::usc::kafka::v1::ConsumedMessage as ProtoConsumedMessage;

    let correlation_id = test_uuid_bytes("corr-consumed-domain");

    let domain_message = ConsumedMessage {
        topic: "consumed-domain-topic".to_string(),
        partition: 3,
        offset: 750,
        key: Some("key-456".to_string()),
        value: vec![10, 11, 12],
        headers: std::collections::HashMap::new(),
        timestamp: Some(prost_types::Timestamp {
            seconds: 2500,
            nanos: 100,
        }),
        correlation_id: correlation_id.clone(),
        source_service: Some("consumed-domain-service".to_string()),
        event_type: Some("message.processed".to_string()),
        event_version: Some("v2".to_string()),
        schema_id: None,
        is_redelivery: true,
        delivery_attempt: 3,
    };

    let proto_message: ProtoConsumedMessage = domain_message.into();

    assert_eq!(proto_message.topic, "consumed-domain-topic");
    assert_eq!(proto_message.partition, 3);
    assert_eq!(proto_message.offset, 750);
    assert_eq!(proto_message.delivery_attempt, 3);
    assert!(proto_message.is_redelivery);
}

// ============================================================================
// Group 6: CommitOffsetData conversions
// ============================================================================

#[test]
fn test_proto_to_domain_commit_offset_data() {
    use service_22_kafka_messaging::application::models::message_consumption::models::CommitOffsetData;
    use service_22_kafka_messaging::usc::kafka::v1::CommitOffsetData as ProtoCommitOffsetData;

    let proto_data = ProtoCommitOffsetData {
        committed_offset: 1000,
        committed_at: Some(prost_types::Timestamp {
            seconds: 3000,
            nanos: 0,
        }),
    };

    let domain_data: CommitOffsetData = proto_data.into();

    assert_eq!(domain_data.committed_offset, 1000);
    assert!(domain_data.committed_at.is_some());
}

#[test]
fn test_domain_to_proto_commit_offset_data() {
    use service_22_kafka_messaging::application::models::message_consumption::models::CommitOffsetData;
    use service_22_kafka_messaging::usc::kafka::v1::CommitOffsetData as ProtoCommitOffsetData;

    let domain_data = CommitOffsetData {
        committed_offset: 2000,
        committed_at: Some(prost_types::Timestamp {
            seconds: 4000,
            nanos: 500,
        }),
    };

    let proto_data: ProtoCommitOffsetData = domain_data.into();

    assert_eq!(proto_data.committed_offset, 2000);
    assert!(proto_data.committed_at.is_some());
}

// ============================================================================
// Group 7: DeadLetterQueueMessage conversions
// ============================================================================

#[test]
fn test_proto_to_domain_dead_letter_queue_message() {
    use service_22_kafka_messaging::application::models::message_consumption::models::DeadLetterQueueMessage;
    use service_22_kafka_messaging::usc::kafka::v1::DeadLetterQueueMessage as ProtoDeadLetterQueueMessage;

    let correlation_id = test_uuid_bytes("corr-dlq");
    let dlq_message_id = test_uuid_bytes("dlq-123");

    let proto_dlq = ProtoDeadLetterQueueMessage {
        dlq_message_id: dlq_message_id.clone(),
        original_topic: "original-topic".to_string(),
        original_partition: 2,
        original_offset: 500,
        message_key: Some("key-1".to_string()),
        message_payload: vec![3, 4],
        error_reason: "Processing failed".to_string(),
        error_code: Some("ERR_PROCESS".to_string()),
        source_service: Some("dlq-service".to_string()),
        correlation_id: correlation_id.clone(),
        retry_count: 3,
        next_retry_at: Some(prost_types::Timestamp {
            seconds: 5000,
            nanos: 0,
        }),
        created_at: Some(prost_types::Timestamp {
            seconds: 4000,
            nanos: 0,
        }),
        last_attempt_at: Some(prost_types::Timestamp {
            seconds: 4500,
            nanos: 0,
        }),
        status: 1, // i32
    };

    let domain_dlq: DeadLetterQueueMessage = proto_dlq.into();

    assert_eq!(domain_dlq.dlq_message_id, dlq_message_id);
    assert_eq!(domain_dlq.original_partition, 2);
    assert_eq!(domain_dlq.retry_count, 3);
    assert_eq!(domain_dlq.status, 1);
}

#[test]
fn test_domain_to_proto_dead_letter_queue_message() {
    use service_22_kafka_messaging::application::models::message_consumption::models::DeadLetterQueueMessage;
    use service_22_kafka_messaging::usc::kafka::v1::DeadLetterQueueMessage as ProtoDeadLetterQueueMessage;

    let correlation_id = test_uuid_bytes("corr-dlq-domain");
    let dlq_message_id = test_uuid_bytes("dlq-456");

    let domain_dlq = DeadLetterQueueMessage {
        dlq_message_id: dlq_message_id.clone(),
        original_topic: "original-domain-topic".to_string(),
        original_partition: 4,
        original_offset: 1000,
        message_key: Some("key-2".to_string()),
        message_payload: vec![7, 8],
        error_reason: "Validation failed".to_string(),
        error_code: Some("ERR_VALIDATE".to_string()),
        source_service: Some("dlq-domain-service".to_string()),
        correlation_id: correlation_id.clone(),
        retry_count: 5,
        next_retry_at: Some(prost_types::Timestamp {
            seconds: 6000,
            nanos: 0,
        }),
        created_at: Some(prost_types::Timestamp {
            seconds: 5000,
            nanos: 0,
        }),
        last_attempt_at: Some(prost_types::Timestamp {
            seconds: 5500,
            nanos: 0,
        }),
        status: 2,
    };

    let proto_dlq: ProtoDeadLetterQueueMessage = domain_dlq.into();

    assert_eq!(proto_dlq.dlq_message_id, dlq_message_id);
    assert_eq!(proto_dlq.original_partition, 4);
    assert_eq!(proto_dlq.retry_count, 5);
    assert_eq!(proto_dlq.status, 2);
}

// ============================================================================
// Group 8: HandleFailedMessageRequest conversions
// ============================================================================

#[test]
fn test_proto_to_domain_handle_failed_message_request() {
    use service_22_kafka_messaging::application::models::message_consumption::models::HandleFailedMessageRequest;
    use service_22_kafka_messaging::usc::kafka::v1::HandleFailedMessageRequest as ProtoHandleFailedMessageRequest;

    let correlation_id = test_uuid_bytes("corr-failed");

    let proto_request = ProtoHandleFailedMessageRequest {
        correlation_id: correlation_id.clone(),
        original_topic: "failed-topic".to_string(),
        original_partition: 1,
        original_offset: 200,
        message_key: Some("key-fail".to_string()),
        message_payload: vec![2],
        error_reason: "Timeout".to_string(),
        error_code: Some("ERR_TIMEOUT".to_string()),
        source_service: Some("failed-service".to_string()),
    };

    let domain_request: HandleFailedMessageRequest = proto_request.into();

    assert_eq!(domain_request.original_topic, "failed-topic");
    assert_eq!(domain_request.original_partition, 1);
    assert_eq!(domain_request.error_code, Some("ERR_TIMEOUT".to_string()));
}

#[test]
fn test_domain_to_proto_handle_failed_message_request() {
    use service_22_kafka_messaging::application::models::message_consumption::models::HandleFailedMessageRequest;
    use service_22_kafka_messaging::usc::kafka::v1::HandleFailedMessageRequest as ProtoHandleFailedMessageRequest;

    let correlation_id = test_uuid_bytes("corr-failed-domain");

    let domain_request = HandleFailedMessageRequest {
        correlation_id: correlation_id.clone(),
        original_topic: "failed-domain-topic".to_string(),
        original_partition: 3,
        original_offset: 400,
        message_key: None,
        message_payload: vec![4],
        error_reason: "Connection lost".to_string(),
        error_code: Some("ERR_CONNECTION".to_string()),
        source_service: Some("failed-domain-service".to_string()),
    };

    let proto_request: ProtoHandleFailedMessageRequest = domain_request.into();

    assert_eq!(proto_request.original_topic, "failed-domain-topic");
    assert_eq!(proto_request.original_partition, 3);
    assert_eq!(proto_request.error_code, Some("ERR_CONNECTION".to_string()));
}

// ============================================================================
// Group 9: HandleFailedMessageData conversions
// ============================================================================

#[test]
fn test_proto_to_domain_handle_failed_message_data() {
    use service_22_kafka_messaging::application::models::message_consumption::models::HandleFailedMessageData;
    use service_22_kafka_messaging::usc::kafka::v1::HandleFailedMessageData as ProtoHandleFailedMessageData;

    let dlq_message_id = test_uuid_bytes("dlq-data-123");

    let proto_data = ProtoHandleFailedMessageData {
        dlq_message_id: dlq_message_id.clone(),
        dlq_topic: "dlq-topic".to_string(),
        dlq_entry: None,
    };

    let domain_data: HandleFailedMessageData = proto_data.into();

    assert_eq!(domain_data.dlq_message_id, dlq_message_id);
    assert_eq!(domain_data.dlq_topic, "dlq-topic");
    assert!(domain_data.dlq_entry.is_none());
}

#[test]
fn test_domain_to_proto_handle_failed_message_data() {
    use service_22_kafka_messaging::application::models::message_consumption::models::HandleFailedMessageData;
    use service_22_kafka_messaging::usc::kafka::v1::HandleFailedMessageData as ProtoHandleFailedMessageData;

    let dlq_message_id = test_uuid_bytes("dlq-data-456");

    let domain_data = HandleFailedMessageData {
        dlq_message_id: dlq_message_id.clone(),
        dlq_topic: "dlq-domain-topic".to_string(),
        dlq_entry: None,
    };

    let proto_data: ProtoHandleFailedMessageData = domain_data.into();

    assert_eq!(proto_data.dlq_message_id, dlq_message_id);
    assert_eq!(proto_data.dlq_topic, "dlq-domain-topic");
    assert!(proto_data.dlq_entry.is_none());
}

// ============================================================================
// Group 10: RetryMessageRequest conversions
// ============================================================================

#[test]
fn test_proto_to_domain_retry_message_request() {
    use service_22_kafka_messaging::application::models::message_consumption::models::RetryMessageRequest;
    use service_22_kafka_messaging::usc::kafka::v1::RetryMessageRequest as ProtoRetryMessageRequest;

    let correlation_id = test_uuid_bytes("corr-retry");
    let dlq_message_id = test_uuid_bytes("retry-dlq-123");

    let proto_request = ProtoRetryMessageRequest {
        correlation_id: correlation_id.clone(),
        dlq_message_id: dlq_message_id.clone(),
    };

    let domain_request: RetryMessageRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.dlq_message_id, dlq_message_id);
}

#[test]
fn test_domain_to_proto_retry_message_request() {
    use service_22_kafka_messaging::application::models::message_consumption::models::RetryMessageRequest;
    use service_22_kafka_messaging::usc::kafka::v1::RetryMessageRequest as ProtoRetryMessageRequest;

    let correlation_id = test_uuid_bytes("corr-retry-domain");
    let dlq_message_id = test_uuid_bytes("retry-dlq-456");

    let domain_request = RetryMessageRequest {
        correlation_id: correlation_id.clone(),
        dlq_message_id: dlq_message_id.clone(),
    };

    let proto_request: ProtoRetryMessageRequest = domain_request.into();

    assert_eq!(proto_request.correlation_id, correlation_id);
    assert_eq!(proto_request.dlq_message_id, dlq_message_id);
}

// ============================================================================
// Group 11: RetryMessageData conversions
// ============================================================================

#[test]
fn test_proto_to_domain_retry_message_data() {
    use service_22_kafka_messaging::application::models::message_consumption::models::RetryMessageData;
    use service_22_kafka_messaging::usc::kafka::v1::RetryMessageData as ProtoRetryMessageData;

    let dlq_message_id = test_uuid_bytes("retry-data-123");

    let proto_data = ProtoRetryMessageData {
        dlq_message_id: dlq_message_id.clone(),
        new_retry_count: 4,
        next_retry_at: Some(prost_types::Timestamp {
            seconds: 7000,
            nanos: 0,
        }),
    };

    let domain_data: RetryMessageData = proto_data.into();

    assert_eq!(domain_data.dlq_message_id, dlq_message_id);
    assert_eq!(domain_data.new_retry_count, 4);
    assert!(domain_data.next_retry_at.is_some());
}

#[test]
fn test_domain_to_proto_retry_message_data() {
    use service_22_kafka_messaging::application::models::message_consumption::models::RetryMessageData;
    use service_22_kafka_messaging::usc::kafka::v1::RetryMessageData as ProtoRetryMessageData;

    let dlq_message_id = test_uuid_bytes("retry-data-456");

    let domain_data = RetryMessageData {
        dlq_message_id: dlq_message_id.clone(),
        new_retry_count: 6,
        next_retry_at: Some(prost_types::Timestamp {
            seconds: 8000,
            nanos: 0,
        }),
    };

    let proto_data: ProtoRetryMessageData = domain_data.into();

    assert_eq!(proto_data.dlq_message_id, dlq_message_id);
    assert_eq!(proto_data.new_retry_count, 6);
    assert!(proto_data.next_retry_at.is_some());
}

// ============================================================================
// Group 12: ListDlqMessagesRequest conversions
// ============================================================================

#[test]
fn test_proto_to_domain_list_dlq_messages_request() {
    use service_22_kafka_messaging::application::models::message_consumption::models::ListDlqMessagesRequest;
    use service_22_kafka_messaging::usc::kafka::v1::ListDlqMessagesRequest as ProtoListDlqMessagesRequest;

    let correlation_id = test_uuid_bytes("corr-list-dlq");

    let proto_request = ProtoListDlqMessagesRequest {
        correlation_id: correlation_id.clone(),
        topic: "list-dlq-topic".to_string(),
        page_size: 50,
        page_token: "token-123".to_string(),
    };

    let domain_request: ListDlqMessagesRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.page_size, 50);
    assert_eq!(domain_request.page_token, "token-123");
}

#[test]
fn test_domain_to_proto_list_dlq_messages_request() {
    use service_22_kafka_messaging::application::models::message_consumption::models::ListDlqMessagesRequest;
    use service_22_kafka_messaging::usc::kafka::v1::ListDlqMessagesRequest as ProtoListDlqMessagesRequest;

    let correlation_id = test_uuid_bytes("corr-list-dlq-domain");

    let domain_request = ListDlqMessagesRequest {
        correlation_id: correlation_id.clone(),
        topic: "list-dlq-domain-topic".to_string(),
        page_size: 100,
        page_token: String::new(),
    };

    let proto_request: ProtoListDlqMessagesRequest = domain_request.into();

    assert_eq!(proto_request.correlation_id, correlation_id);
    assert_eq!(proto_request.page_size, 100);
    assert_eq!(proto_request.page_token, "");
}

// ============================================================================
// Group 13: ListDlqMessagesData conversions
// ============================================================================

#[test]
fn test_proto_to_domain_list_dlq_messages_data() {
    use service_22_kafka_messaging::application::models::message_consumption::models::ListDlqMessagesData;
    use service_22_kafka_messaging::usc::kafka::v1::ListDlqMessagesData as ProtoListDlqMessagesData;

    let proto_data = ProtoListDlqMessagesData {
        messages: vec![],
        total_count: 0,
        page_size: 50,
        next_page_token: String::new(),
    };

    let domain_data: ListDlqMessagesData = proto_data.into();

    assert_eq!(domain_data.messages.len(), 0);
    assert_eq!(domain_data.total_count, 0);
    assert_eq!(domain_data.page_size, 50);
    assert_eq!(domain_data.next_page_token, "");
}

#[test]
fn test_domain_to_proto_list_dlq_messages_data() {
    use service_22_kafka_messaging::application::models::message_consumption::models::ListDlqMessagesData;
    use service_22_kafka_messaging::usc::kafka::v1::ListDlqMessagesData as ProtoListDlqMessagesData;

    let domain_data = ListDlqMessagesData {
        messages: vec![],
        total_count: 10,
        page_size: 100,
        next_page_token: "next-token".to_string(),
    };

    let proto_data: ProtoListDlqMessagesData = domain_data.into();

    assert_eq!(proto_data.messages.len(), 0);
    assert_eq!(proto_data.total_count, 10);
    assert_eq!(proto_data.page_size, 100);
    assert_eq!(proto_data.next_page_token, "next-token");
}
