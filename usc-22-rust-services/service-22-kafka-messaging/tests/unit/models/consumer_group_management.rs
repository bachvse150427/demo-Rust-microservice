//! Unit tests for ConsumerGroupManagement models
//!
//! Tests validation and edge cases following tests-old pattern

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::consumer_group_management::{
        CreateConsumerGroupRequest, DeleteConsumerGroupRequest, GetConsumerGroupInfoRequest,
        ResetConsumerGroupOffsetRequest,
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
    fn test_create_consumer_group_request_validation_success() {
        let group_id = test_uuid_bytes("test-group");
        let user_id = test_uuid_bytes("user-1");
        let correlation_id = test_uuid_bytes("corr-1");
        let mut configs = HashMap::new();
        configs.insert("session.timeout.ms".to_string(), "30000".to_string());

        let request = CreateConsumerGroupRequest {
            group_id: group_id.clone(),
            description: Some("Test group".to_string()),
            owner_service: Some("test-service".to_string()),
            topics: vec!["topic1".to_string(), "topic2".to_string()],
            configs: configs.clone(),
            coordinator: Some("broker-1".to_string()),
            max_members: 10,
            protocol_type: "consumer".to_string(),
            user_id: user_id.clone(),
            correlation_id: correlation_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.group_id, group_id);
        assert_eq!(request.topics.len(), 2);
        assert_eq!(request.configs.len(), 1);
    }

    #[test]
    fn test_create_consumer_group_request_validation_empty_group_id() {
        let request = CreateConsumerGroupRequest {
            group_id: vec![],
            description: None,
            owner_service: None,
            topics: vec![],
            configs: HashMap::new(),
            coordinator: None,
            max_members: 0,
            protocol_type: String::new(),
            user_id: vec![],
            correlation_id: vec![],
        };

        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("group_id"));
    }

    #[test]
    fn test_delete_consumer_group_request_validation_success() {
        let group_id = test_uuid_bytes("test-group");
        let user_id = test_uuid_bytes("user-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = DeleteConsumerGroupRequest {
            group_id: group_id.clone(),
            force: true,
            reason: Some("Force deletion".to_string()),
            user_id: user_id.clone(),
            correlation_id: correlation_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.group_id, group_id);
        assert!(request.force);
    }

    #[test]
    fn test_delete_consumer_group_request_validation_empty_group_id() {
        let request = DeleteConsumerGroupRequest {
            group_id: vec![],
            force: false,
            reason: None,
            user_id: vec![],
            correlation_id: vec![],
        };

        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("group_id"));
    }

    #[test]
    fn test_get_consumer_group_info_request_validation_success() {
        let group_id = test_uuid_bytes("test-group");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = GetConsumerGroupInfoRequest {
            group_id: group_id.clone(),
            include_members: true,
            include_offsets: true,
            include_metrics: true,
            correlation_id: correlation_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.group_id, group_id);
        assert!(request.include_members);
    }

    #[test]
    fn test_get_consumer_group_info_request_validation_empty_group_id() {
        let request = GetConsumerGroupInfoRequest {
            group_id: vec![],
            include_members: false,
            include_offsets: false,
            include_metrics: false,
            correlation_id: vec![],
        };

        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("group_id"));
    }

    #[test]
    fn test_reset_consumer_group_offset_request_validation_success() {
        let group_id = test_uuid_bytes("test-group");
        let user_id = test_uuid_bytes("user-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = ResetConsumerGroupOffsetRequest {
            group_id: group_id.clone(),
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 100,
            strategy: 0,
            timestamp: None,
            reason: Some("Reset offset".to_string()),
            user_id: user_id.clone(),
            correlation_id: correlation_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert_eq!(request.group_id, group_id);
        assert_eq!(request.offset, 100);
    }

    #[test]
    fn test_reset_consumer_group_offset_request_validation_empty_group_id() {
        let request = ResetConsumerGroupOffsetRequest {
            group_id: vec![],
            topic: String::new(),
            partition: 0,
            offset: 0,
            strategy: 0,
            timestamp: None,
            reason: None,
            user_id: vec![],
            correlation_id: vec![],
        };

        let result = request.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("group_id"));
    }
}
