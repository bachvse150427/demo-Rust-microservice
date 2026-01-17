//! Unit tests for ConsumerGroupManagement business logic
//!
//! Tests business logic for consumer group management operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::consumer_group_management::{
        CreateConsumerGroupRequest, DeleteConsumerGroupRequest, GetConsumerGroupInfoRequest,
        ListConsumerGroupsRequest,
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
    fn test_create_consumer_group_business_logic() {
        let group_id = test_uuid_bytes("test-group");
        let user_id = test_uuid_bytes("user-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let valid_request = CreateConsumerGroupRequest {
            correlation_id: correlation_id.clone(),
            group_id: group_id.clone(),
            description: Some("Test group".to_string()),
            owner_service: Some("test-service".to_string()),
            topics: vec!["topic1".to_string(), "topic2".to_string()],
            configs: HashMap::new(),
            coordinator: None,
            max_members: 10,
            protocol_type: "consumer".to_string(),
            user_id: user_id.clone(),
        };

        assert!(valid_request.validate().is_ok());
        assert_eq!(valid_request.group_id, group_id);
        assert_eq!(valid_request.topics.len(), 2);
    }

    #[test]
    fn test_get_consumer_group_info_business_logic() {
        let group_id = test_uuid_bytes("test-group");
        let correlation_id = test_uuid_bytes("corr-1");

        let valid_request = GetConsumerGroupInfoRequest {
            correlation_id: correlation_id.clone(),
            group_id: group_id.clone(),
            include_members: true,
            include_offsets: true,
            include_metrics: true,
        };

        assert!(valid_request.validate().is_ok());
        assert_eq!(valid_request.group_id, group_id);
        assert!(valid_request.include_members);
    }

    #[test]
    fn test_list_consumer_groups_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let request = ListConsumerGroupsRequest {
            correlation_id: correlation_id.clone(),
            pattern: Some("test-*".to_string()),
            owner_service: Some("test-service".to_string()),
            include_internal: false,
            page_size: 50,
            page_token: String::new(),
        };

        assert_eq!(request.pattern, Some("test-*".to_string()));
        assert!(!request.include_internal);
    }

    #[test]
    fn test_delete_consumer_group_business_logic() {
        let group_id = test_uuid_bytes("test-group");
        let user_id = test_uuid_bytes("user-1");
        let correlation_id = test_uuid_bytes("corr-1");

        let request = DeleteConsumerGroupRequest {
            correlation_id: correlation_id.clone(),
            group_id: group_id.clone(),
            force: true,
            reason: Some("Test deletion".to_string()),
            user_id: user_id.clone(),
        };

        assert!(request.validate().is_ok());
        assert!(request.force);
    }
}
