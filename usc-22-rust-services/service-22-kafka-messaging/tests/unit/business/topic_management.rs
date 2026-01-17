//! Unit tests for TopicManagement business logic
//!
//! Tests business logic for topic management operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::topic_management::{
        CreateTopicRequest, DeleteTopicRequest, GetTopicInfoRequest, UpdateTopicConfigRequest,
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
    fn test_create_topic_business_logic() {
        let mut configs = HashMap::new();
        configs.insert("retention.ms".to_string(), "604800000".to_string());

        let request = CreateTopicRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            topic_name: "test-topic".to_string(),
            partitions: 12,
            replication_factor: 3,
            configs: configs.clone(),
            description: Some("Test topic".to_string()),
            owner_service: Some("test-service".to_string()),
            enable_compression: true,
            retention_ms: 604800000,
            cleanup_policy: 0,
            topic_id: test_uuid_bytes("topic-1"),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.topic_name, "test-topic");
    }

    #[test]
    fn test_delete_topic_business_logic() {
        let request = DeleteTopicRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            topic_name: "test-topic".to_string(),
            force: true,
            reason: Some("Test deletion".to_string()),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_ok());
        assert!(request.force);
    }

    #[test]
    fn test_get_topic_info_business_logic() {
        let request = GetTopicInfoRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            topic_name: "test-topic".to_string(),
            include_configs: true,
            include_metrics: true,
        };

        assert!(request.validate().is_ok());
        assert!(request.include_configs);
    }

    #[test]
    fn test_update_topic_config_business_logic() {
        let mut configs = HashMap::new();
        configs.insert("retention.ms".to_string(), "86400000".to_string());

        let request = UpdateTopicConfigRequest {
            correlation_id: test_uuid_bytes("corr-1"),
            topic_name: "test-topic".to_string(),
            configs: configs.clone(),
            reason: Some("Update retention".to_string()),
            user_id: test_uuid_bytes("user-1"),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.configs.len(), 1);
    }
}
