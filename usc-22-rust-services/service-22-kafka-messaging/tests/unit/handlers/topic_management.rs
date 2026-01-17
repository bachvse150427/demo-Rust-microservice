//! Unit tests for TopicManagementHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)

use service_22_kafka_messaging::application::models::topic_management::models::{
    CreateTopicRequest, DeleteTopicRequest, GetTopicInfoRequest, ListTopicsRequest, TopicInfo,
    UpdateTopicConfigRequest,
};
use service_22_kafka_messaging::usc::kafka::v1::{
    CreateTopicRequest as ProtoCreateTopicRequest, DeleteTopicRequest as ProtoDeleteTopicRequest,
    GetTopicInfoRequest as ProtoGetTopicInfoRequest, ListTopicsRequest as ProtoListTopicsRequest,
    UpdateTopicConfigRequest as ProtoUpdateTopicConfigRequest,
};
use std::collections::HashMap;

fn test_uuid_bytes(seed: u8) -> Vec<u8> {
    vec![seed; 16]
}

#[test]
fn test_proto_to_domain_create_topic_request() {
    let proto_request = ProtoCreateTopicRequest {
        correlation_id: test_uuid_bytes(3),
        topic_name: "test-topic".to_string(),
        partitions: 3,
        replication_factor: 1,
        configs: HashMap::new(),
        description: Some("Test topic".to_string()),
        owner_service: Some("test-service".to_string()),
        enable_compression: true,
        retention_ms: 86400000,
        cleanup_policy: 1, // DELETE
        topic_id: test_uuid_bytes(1),
        user_id: test_uuid_bytes(2),
    };

    let domain_request: CreateTopicRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, test_uuid_bytes(3));
    assert_eq!(domain_request.topic_name, "test-topic");
    assert_eq!(domain_request.partitions, 3);
    assert_eq!(domain_request.replication_factor, 1);
    assert!(domain_request.enable_compression);
    assert_eq!(domain_request.retention_ms, 86400000);
    assert_eq!(domain_request.description, Some("Test topic".to_string()));
    assert_eq!(
        domain_request.owner_service,
        Some("test-service".to_string())
    );
    assert_eq!(domain_request.cleanup_policy, 1);
}

#[test]
fn test_proto_to_domain_create_topic_request_empty_fields() {
    let proto_request = ProtoCreateTopicRequest {
        correlation_id: test_uuid_bytes(6),
        topic_name: "test-topic".to_string(),
        partitions: 3,
        replication_factor: 1,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 0,
        topic_id: test_uuid_bytes(4),
        user_id: test_uuid_bytes(5),
    };

    let domain_request: CreateTopicRequest = proto_request.into();

    assert_eq!(domain_request.description, None);
    assert_eq!(domain_request.owner_service, None);
    assert_eq!(domain_request.retention_ms, 0);
}

#[test]
fn test_proto_to_domain_delete_topic_request() {
    let proto_request = ProtoDeleteTopicRequest {
        correlation_id: test_uuid_bytes(8),
        topic_name: "test-topic".to_string(),
        force: true,
        reason: Some("Test deletion".to_string()),
        user_id: test_uuid_bytes(7),
    };

    let domain_request: DeleteTopicRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, test_uuid_bytes(8));
    assert_eq!(domain_request.topic_name, "test-topic");
    assert!(domain_request.force);
    assert_eq!(domain_request.reason, Some("Test deletion".to_string()));
}

#[test]
fn test_proto_to_domain_delete_topic_request_no_reason() {
    let proto_request = ProtoDeleteTopicRequest {
        correlation_id: test_uuid_bytes(10),
        topic_name: "test-topic".to_string(),
        force: false,
        reason: None,
        user_id: test_uuid_bytes(9),
    };

    let domain_request: DeleteTopicRequest = proto_request.into();

    assert!(!domain_request.force);
    assert_eq!(domain_request.reason, None);
}

#[test]
fn test_proto_to_domain_list_topics_request() {
    let proto_request = ProtoListTopicsRequest {
        correlation_id: test_uuid_bytes(11),
        pattern: Some("test-*".to_string()),
        include_internal: false,
        owner_service: Some("test-service".to_string()),
        page_size: 50,
        page_token: String::new(),
    };

    let domain_request: ListTopicsRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, test_uuid_bytes(11));
    assert_eq!(domain_request.pattern, Some("test-*".to_string()));
    assert!(!domain_request.include_internal);
    assert_eq!(
        domain_request.owner_service,
        Some("test-service".to_string())
    );
}

#[test]
fn test_proto_to_domain_list_topics_request_empty_pattern() {
    let proto_request = ProtoListTopicsRequest {
        correlation_id: test_uuid_bytes(12),
        pattern: None,
        include_internal: true,
        owner_service: None,
        page_size: 100,
        page_token: String::new(),
    };

    let domain_request: ListTopicsRequest = proto_request.into();

    assert_eq!(domain_request.pattern, None);
    assert!(domain_request.include_internal);
    assert_eq!(domain_request.owner_service, None);
}

#[test]
fn test_proto_to_domain_get_topic_info_request() {
    let proto_request = ProtoGetTopicInfoRequest {
        correlation_id: test_uuid_bytes(13),
        topic_name: "test-topic".to_string(),
        include_configs: true,
        include_metrics: true,
    };

    let domain_request: GetTopicInfoRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, test_uuid_bytes(13));
    assert_eq!(domain_request.topic_name, "test-topic");
    assert!(domain_request.include_configs);
    assert!(domain_request.include_metrics);
}

#[test]
fn test_proto_to_domain_get_topic_info_request_minimal() {
    let proto_request = ProtoGetTopicInfoRequest {
        correlation_id: test_uuid_bytes(14),
        topic_name: "test-topic".to_string(),
        include_configs: false,
        include_metrics: false,
    };

    let domain_request: GetTopicInfoRequest = proto_request.into();

    assert!(!domain_request.include_configs);
    assert!(!domain_request.include_metrics);
}

#[test]
fn test_proto_to_domain_update_topic_config_request() {
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "86400000".to_string());
    configs.insert("compression.type".to_string(), "gzip".to_string());

    let proto_request = ProtoUpdateTopicConfigRequest {
        correlation_id: test_uuid_bytes(16),
        topic_name: "test-topic".to_string(),
        configs: configs.clone(),
        reason: Some("Update retention".to_string()),
        user_id: test_uuid_bytes(15),
    };

    let domain_request: UpdateTopicConfigRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, test_uuid_bytes(16));
    assert_eq!(domain_request.topic_name, "test-topic");
    assert_eq!(domain_request.configs.len(), 2);
    assert_eq!(domain_request.reason, Some("Update retention".to_string()));
}

#[test]
fn test_proto_to_domain_update_topic_config_request_no_reason() {
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "86400000".to_string());

    let proto_request = ProtoUpdateTopicConfigRequest {
        correlation_id: test_uuid_bytes(18),
        topic_name: "test-topic".to_string(),
        configs: configs.clone(),
        reason: None,
        user_id: test_uuid_bytes(17),
    };

    let domain_request: UpdateTopicConfigRequest = proto_request.into();

    assert_eq!(domain_request.reason, None);
}

#[test]
fn test_topic_info_creation() {
    let topic_info = TopicInfo {
        topic_id: test_uuid_bytes(23),
        topic_name: "topic1".to_string(),
        partitions: 3,
        replication_factor: 1,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        status: 1, // ACTIVE
        created_at: None,
        updated_at: None,
    };

    assert_eq!(topic_info.topic_id, test_uuid_bytes(23));
    assert_eq!(topic_info.topic_name, "topic1");
    assert_eq!(topic_info.partitions, 3);
    assert_eq!(topic_info.replication_factor, 1);
    assert_eq!(topic_info.status, 1);
}
