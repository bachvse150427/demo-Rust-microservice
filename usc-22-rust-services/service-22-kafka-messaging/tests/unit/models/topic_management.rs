//! Unit tests for TopicManagement models
//!
//! Tests validation methods and edge cases following tests-old pattern.

use service_22_kafka_messaging::application::models::topic_management::*;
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

// ============================================================================
// CreateTopicRequest Tests
// ============================================================================

#[test]
fn test_create_topic_request_validation_success() {
    let request = CreateTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        partitions: 3,
        replication_factor: 2,
        configs: HashMap::new(),
        description: Some("Test topic".to_string()),
        owner_service: Some("service-22".to_string()),
        enable_compression: true,
        retention_ms: 604800000,
        cleanup_policy: 0,
        topic_id: test_uuid_bytes("topic-123"),
        user_id: test_uuid_bytes("user-123"),
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_create_topic_request_validation_empty_topic_name() {
    let request = CreateTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "".to_string(),
        partitions: 3,
        replication_factor: 2,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 0,
        topic_id: test_uuid_bytes("topic-123"),
        user_id: test_uuid_bytes("user-123"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("topic_name"));
}

#[test]
fn test_create_topic_request_validation_zero_partitions() {
    let request = CreateTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        partitions: 0,
        replication_factor: 2,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 0,
        topic_id: test_uuid_bytes("topic-123"),
        user_id: test_uuid_bytes("user-123"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("partitions"));
}

#[test]
fn test_create_topic_request_validation_negative_partitions() {
    let request = CreateTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        partitions: -1,
        replication_factor: 2,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 0,
        topic_id: test_uuid_bytes("topic-123"),
        user_id: test_uuid_bytes("user-123"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("partitions"));
}

#[test]
fn test_create_topic_request_validation_zero_replication_factor() {
    let request = CreateTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        partitions: 3,
        replication_factor: 0,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 0,
        topic_id: test_uuid_bytes("topic-123"),
        user_id: test_uuid_bytes("user-123"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("replication_factor"));
}

#[test]
fn test_create_topic_request_validation_negative_replication_factor() {
    let request = CreateTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        partitions: 3,
        replication_factor: -1,
        configs: HashMap::new(),
        description: None,
        owner_service: None,
        enable_compression: false,
        retention_ms: 0,
        cleanup_policy: 0,
        topic_id: test_uuid_bytes("topic-123"),
        user_id: test_uuid_bytes("user-123"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("replication_factor"));
}

#[test]
fn test_create_topic_request_with_all_options() {
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "604800000".to_string());
    configs.insert("compression.type".to_string(), "gzip".to_string());

    let request = CreateTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic-full".to_string(),
        partitions: 12,
        replication_factor: 3,
        configs,
        description: Some("Full test topic".to_string()),
        owner_service: Some("service-22".to_string()),
        enable_compression: true,
        retention_ms: 604800000,
        cleanup_policy: 1,
        topic_id: test_uuid_bytes("topic-456"),
        user_id: test_uuid_bytes("user-456"),
    };
    assert!(request.validate().is_ok());
    assert_eq!(request.partitions, 12);
    assert_eq!(request.replication_factor, 3);
    assert!(request.enable_compression);
}

// ============================================================================
// DeleteTopicRequest Tests
// ============================================================================

#[test]
fn test_delete_topic_request_validation_success() {
    let request = DeleteTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        force: true,
        reason: Some("Test deletion".to_string()),
        user_id: test_uuid_bytes("user-123"),
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_delete_topic_request_validation_empty_topic_name() {
    let request = DeleteTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "".to_string(),
        force: false,
        reason: None,
        user_id: test_uuid_bytes("user-123"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("topic_name"));
}

#[test]
fn test_delete_topic_request_with_force_flag() {
    let request = DeleteTopicRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        force: true,
        reason: Some("Force delete for testing".to_string()),
        user_id: test_uuid_bytes("user-123"),
    };
    assert!(request.validate().is_ok());
    assert!(request.force);
}

// ============================================================================
// GetTopicInfoRequest Tests
// ============================================================================

#[test]
fn test_get_topic_info_request_validation_success() {
    let request = GetTopicInfoRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        include_configs: true,
        include_metrics: true,
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_get_topic_info_request_validation_empty_topic_name() {
    let request = GetTopicInfoRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "".to_string(),
        include_configs: false,
        include_metrics: false,
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("topic_name"));
}

#[test]
fn test_get_topic_info_request_with_options() {
    let request = GetTopicInfoRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        include_configs: true,
        include_metrics: false,
    };
    assert!(request.validate().is_ok());
    assert!(request.include_configs);
    assert!(!request.include_metrics);
}

// ============================================================================
// UpdateTopicConfigRequest Tests
// ============================================================================

#[test]
fn test_update_topic_config_request_validation_success() {
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "604800000".to_string());

    let request = UpdateTopicConfigRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        configs,
        reason: Some("Update retention".to_string()),
        user_id: test_uuid_bytes("user-123"),
    };
    assert!(request.validate().is_ok());
}

#[test]
fn test_update_topic_config_request_validation_empty_topic_name() {
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "604800000".to_string());

    let request = UpdateTopicConfigRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "".to_string(),
        configs,
        reason: None,
        user_id: test_uuid_bytes("user-123"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("topic_name"));
}

#[test]
fn test_update_topic_config_request_validation_empty_configs() {
    let request = UpdateTopicConfigRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        configs: HashMap::new(),
        reason: None,
        user_id: test_uuid_bytes("user-123"),
    };
    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("configs"));
}

#[test]
fn test_update_topic_config_request_with_multiple_configs() {
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "604800000".to_string());
    configs.insert("compression.type".to_string(), "gzip".to_string());
    configs.insert("max.message.bytes".to_string(), "1048576".to_string());

    let request = UpdateTopicConfigRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        topic_name: "test-topic".to_string(),
        configs: configs.clone(),
        reason: Some("Update multiple configs".to_string()),
        user_id: test_uuid_bytes("user-123"),
    };
    assert!(request.validate().is_ok());
    assert_eq!(request.configs.len(), 3);
}

// ============================================================================
// ListTopicsRequest Tests
// ============================================================================

#[test]
fn test_list_topics_request_with_pattern() {
    let request = ListTopicsRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        pattern: Some("test-*".to_string()),
        include_internal: false,
        owner_service: Some("service-22".to_string()),
        page_size: 50,
        page_token: "".to_string(),
    };
    assert_eq!(request.pattern, Some("test-*".to_string()));
    assert!(!request.include_internal);
}

#[test]
fn test_list_topics_request_with_pagination() {
    let request = ListTopicsRequest {
        correlation_id: test_uuid_bytes("corr-123"),
        pattern: None,
        include_internal: false,
        owner_service: None,
        page_size: 100,
        page_token: "next-page-token".to_string(),
    };
    assert_eq!(request.page_size, 100);
    assert_eq!(request.page_token, "next-page-token");
}
