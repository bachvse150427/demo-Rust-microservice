//! Unit tests for ConsumerGroupManagementHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)

use service_22_kafka_messaging::application::models::consumer_group_management::models::{
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest, GetConsumerGroupInfoRequest,
    ResetConsumerGroupOffsetRequest,
};
use service_22_kafka_messaging::usc::kafka::v1::{
    CreateConsumerGroupRequest as ProtoCreateConsumerGroupRequest,
    DeleteConsumerGroupRequest as ProtoDeleteConsumerGroupRequest,
    GetConsumerGroupInfoRequest as ProtoGetConsumerGroupInfoRequest,
    ResetConsumerGroupOffsetRequest as ProtoResetConsumerGroupOffsetRequest,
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
fn test_proto_to_domain_create_consumer_group_request() {
    let mut configs = HashMap::new();
    configs.insert("session.timeout.ms".to_string(), "30000".to_string());

    let group_id = test_uuid_bytes("group-1");
    let user_id = test_uuid_bytes("user-1");
    let correlation_id = test_uuid_bytes("corr-1");

    let proto_request = ProtoCreateConsumerGroupRequest {
        correlation_id: correlation_id.clone(),
        group_id: group_id.clone(),
        description: Some("Test group".to_string()),
        owner_service: Some("test-service".to_string()),
        topics: vec!["topic1".to_string(), "topic2".to_string()],
        configs: configs.clone(),
        coordinator: Some("broker-1".to_string()),
        max_members: 10,
        protocol_type: "consumer".to_string(),
        user_id: user_id.clone(),
    };

    let domain_request: CreateConsumerGroupRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.group_id, group_id);
    assert_eq!(domain_request.description, Some("Test group".to_string()));
    assert_eq!(domain_request.topics.len(), 2);
    assert_eq!(domain_request.configs.len(), 1);
    assert_eq!(domain_request.max_members, 10);
    assert_eq!(domain_request.user_id, user_id);
}

#[test]
fn test_proto_to_domain_create_consumer_group_request_empty_fields() {
    let group_id = test_uuid_bytes("group-empty");

    let proto_request = ProtoCreateConsumerGroupRequest {
        correlation_id: Vec::new(),
        group_id: group_id.clone(),
        description: None,
        owner_service: None,
        topics: vec![],
        configs: HashMap::new(),
        coordinator: None,
        max_members: 0,
        protocol_type: String::new(),
        user_id: Vec::new(),
    };

    let domain_request: CreateConsumerGroupRequest = proto_request.into();

    assert_eq!(domain_request.group_id, group_id);
    assert_eq!(domain_request.description, None);
    assert_eq!(domain_request.owner_service, None);
}

#[test]
fn test_proto_to_domain_get_consumer_group_info_request() {
    let group_id = test_uuid_bytes("group-info");
    let correlation_id = test_uuid_bytes("corr-info");

    let proto_request = ProtoGetConsumerGroupInfoRequest {
        correlation_id: correlation_id.clone(),
        group_id: group_id.clone(),
        include_members: true,
        include_offsets: true,
        include_metrics: true,
    };

    let domain_request: GetConsumerGroupInfoRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.group_id, group_id);
    assert!(domain_request.include_members);
    assert!(domain_request.include_offsets);
    assert!(domain_request.include_metrics);
}

#[test]
fn test_proto_to_domain_delete_consumer_group_request() {
    let group_id = test_uuid_bytes("group-del");
    let user_id = test_uuid_bytes("user-del");
    let correlation_id = test_uuid_bytes("corr-del");

    let proto_request = ProtoDeleteConsumerGroupRequest {
        correlation_id: correlation_id.clone(),
        group_id: group_id.clone(),
        force: true,
        reason: Some("Force deletion".to_string()),
        user_id: user_id.clone(),
    };

    let domain_request: DeleteConsumerGroupRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.group_id, group_id);
    assert!(domain_request.force);
    assert_eq!(domain_request.reason, Some("Force deletion".to_string()));
    assert_eq!(domain_request.user_id, user_id);
}

#[test]
fn test_proto_to_domain_delete_consumer_group_request_no_reason() {
    let group_id = test_uuid_bytes("group-del2");

    let proto_request = ProtoDeleteConsumerGroupRequest {
        correlation_id: Vec::new(),
        group_id: group_id.clone(),
        force: false,
        reason: None,
        user_id: Vec::new(),
    };

    let domain_request: DeleteConsumerGroupRequest = proto_request.into();

    assert!(!domain_request.force);
    assert_eq!(domain_request.reason, None);
}

#[test]
fn test_proto_to_domain_reset_offset_request() {
    let group_id = test_uuid_bytes("group-reset");
    let user_id = test_uuid_bytes("user-reset");
    let correlation_id = test_uuid_bytes("corr-reset");

    let proto_request = ProtoResetConsumerGroupOffsetRequest {
        correlation_id: correlation_id.clone(),
        group_id: group_id.clone(),
        topic: "test-topic".to_string(),
        partition: 0,
        offset: 1000,
        strategy: 1, // EARLIEST
        timestamp: None,
        reason: Some("Reset to beginning".to_string()),
        user_id: user_id.clone(),
    };

    let domain_request: ResetConsumerGroupOffsetRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.group_id, group_id);
    assert_eq!(domain_request.topic, "test-topic");
    assert_eq!(domain_request.partition, 0);
    assert_eq!(domain_request.offset, 1000);
    assert_eq!(domain_request.strategy, 1);
    assert_eq!(
        domain_request.reason,
        Some("Reset to beginning".to_string())
    );
    assert_eq!(domain_request.user_id, user_id);
}
