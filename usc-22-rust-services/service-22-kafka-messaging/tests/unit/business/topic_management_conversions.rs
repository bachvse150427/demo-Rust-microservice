//! Unit tests for TopicManagement proto ↔ domain conversions
//!
//! Tests that proto → domain and domain → proto conversions work correctly
//! using DIRECT ASSIGNMENT (no logic, no transformations).

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::topic_management::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    /// Helper to generate test UUID bytes
    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    // ========================================================================
    // Request Conversions: Proto → Domain
    // ========================================================================

    #[test]
    fn test_create_topic_request_proto_to_domain() {
        let mut configs = HashMap::new();
        configs.insert("retention.ms".to_string(), "604800000".to_string());

        let proto = proto::CreateTopicRequest {
            correlation_id: test_uuid(),
            topic_name: "test-topic".to_string(),
            partitions: 12,
            replication_factor: 3,
            configs: configs.clone(),
            description: Some("Test topic".to_string()),
            owner_service: Some("test-service".to_string()),
            enable_compression: true,
            retention_ms: 604800000,
            cleanup_policy: 0,
            topic_id: test_uuid(),
            user_id: test_uuid(),
        };

        let domain: CreateTopicRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.topic_name, "test-topic");
        assert_eq!(domain.partitions, 12);
        assert_eq!(domain.replication_factor, 3);
        assert_eq!(domain.configs, configs);
        assert_eq!(domain.description, Some("Test topic".to_string()));
        assert_eq!(domain.owner_service, Some("test-service".to_string()));
        assert!(domain.enable_compression);
        assert_eq!(domain.retention_ms, 604800000);
        assert_eq!(domain.cleanup_policy, 0);
    }

    #[test]
    fn test_delete_topic_request_proto_to_domain() {
        let proto = proto::DeleteTopicRequest {
            correlation_id: test_uuid(),
            topic_name: "test-topic".to_string(),
            force: true,
            reason: Some("Test deletion".to_string()),
            user_id: test_uuid(),
        };

        let domain: DeleteTopicRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.topic_name, "test-topic");
        assert!(domain.force);
        assert_eq!(domain.reason, Some("Test deletion".to_string()));
    }

    #[test]
    fn test_list_topics_request_proto_to_domain() {
        let proto = proto::ListTopicsRequest {
            correlation_id: test_uuid(),
            pattern: Some("test-*".to_string()),
            include_internal: false,
            owner_service: Some("test-service".to_string()),
            page_size: 50,
            page_token: "token123".to_string(),
        };

        let domain: ListTopicsRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.pattern, Some("test-*".to_string()));
        assert!(!domain.include_internal);
        assert_eq!(domain.owner_service, Some("test-service".to_string()));
        assert_eq!(domain.page_size, 50);
        assert_eq!(domain.page_token, "token123");
    }

    #[test]
    fn test_get_topic_info_request_proto_to_domain() {
        let proto = proto::GetTopicInfoRequest {
            correlation_id: test_uuid(),
            topic_name: "test-topic".to_string(),
            include_configs: true,
            include_metrics: true,
        };

        let domain: GetTopicInfoRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.topic_name, "test-topic");
        assert!(domain.include_configs);
        assert!(domain.include_metrics);
    }

    #[test]
    fn test_update_topic_config_request_proto_to_domain() {
        let mut configs = HashMap::new();
        configs.insert("retention.ms".to_string(), "86400000".to_string());

        let proto = proto::UpdateTopicConfigRequest {
            correlation_id: test_uuid(),
            topic_name: "test-topic".to_string(),
            configs: configs.clone(),
            reason: Some("Update retention".to_string()),
            user_id: test_uuid(),
        };

        let domain: UpdateTopicConfigRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.topic_name, "test-topic");
        assert_eq!(domain.configs, configs);
        assert_eq!(domain.reason, Some("Update retention".to_string()));
    }

    // ========================================================================
    // Domain Models: Proto ↔ Domain (Bidirectional)
    // ========================================================================

    #[test]
    fn test_topic_info_proto_to_domain() {
        let mut configs = HashMap::new();
        configs.insert("retention.ms".to_string(), "604800000".to_string());

        let proto = proto::TopicInfo {
            topic_id: test_uuid(),
            topic_name: "test-topic".to_string(),
            partitions: 12,
            replication_factor: 3,
            configs: configs.clone(),
            description: Some("Test topic".to_string()),
            owner_service: Some("test-service".to_string()),
            status: 1,
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            updated_at: Some(prost_types::Timestamp {
                seconds: 1640000100,
                nanos: 0,
            }),
        };

        let domain: TopicInfo = proto.into();

        assert_eq!(domain.topic_id, test_uuid());
        assert_eq!(domain.topic_name, "test-topic");
        assert_eq!(domain.partitions, 12);
        assert_eq!(domain.replication_factor, 3);
        assert_eq!(domain.configs, configs);
        assert_eq!(domain.status, 1);
    }

    #[test]
    fn test_topic_info_domain_to_proto() {
        let mut configs = HashMap::new();
        configs.insert("retention.ms".to_string(), "604800000".to_string());

        let domain = TopicInfo {
            topic_id: test_uuid(),
            topic_name: "test-topic".to_string(),
            partitions: 12,
            replication_factor: 3,
            configs: configs.clone(),
            description: Some("Test topic".to_string()),
            owner_service: Some("test-service".to_string()),
            status: 1,
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            updated_at: Some(prost_types::Timestamp {
                seconds: 1640000100,
                nanos: 0,
            }),
        };

        let proto: proto::TopicInfo = domain.into();

        assert_eq!(proto.topic_id, test_uuid());
        assert_eq!(proto.topic_name, "test-topic");
        assert_eq!(proto.partitions, 12);
        assert_eq!(proto.replication_factor, 3);
        assert_eq!(proto.configs, configs);
        assert_eq!(proto.status, 1);
    }

    #[test]
    fn test_topic_partition_bidirectional() {
        let proto = proto::TopicPartition {
            partition_id: 0,
            offset: 12345,
            high_watermark: 12350,
            low_watermark: 0,
            leader: "1".to_string(), // String, not i32
            replicas: vec!["1".to_string(), "2".to_string(), "3".to_string()], // Vec<String>, not Vec<i32>
            in_sync_replicas: vec!["1".to_string(), "2".to_string()], // Vec<String>, not Vec<i32>
        };

        let domain: TopicPartition = proto.clone().into();
        let back_to_proto: proto::TopicPartition = domain.into();

        assert_eq!(back_to_proto.partition_id, proto.partition_id);
        assert_eq!(back_to_proto.offset, proto.offset);
        assert_eq!(back_to_proto.high_watermark, proto.high_watermark);
        assert_eq!(back_to_proto.replicas, proto.replicas);
    }

    #[test]
    fn test_topic_configs_bidirectional() {
        let mut configs = HashMap::new();
        configs.insert("retention.ms".to_string(), "604800000".to_string());
        configs.insert("compression.type".to_string(), "gzip".to_string());

        let proto = proto::TopicConfigs {
            configs: configs.clone(),
        };

        let domain: TopicConfigs = proto.clone().into();
        let back_to_proto: proto::TopicConfigs = domain.into();

        assert_eq!(back_to_proto.configs, configs);
    }

    #[test]
    fn test_topic_metrics_bidirectional() {
        let proto = proto::TopicMetrics {
            topic_name: "test-topic".to_string(),
            partition_count: 12,
            replication_factor: 3,
            messages_per_second: 1000, // i64, not f64
            bytes_per_second: 1024000, // i64, not f64
            total_messages: 1000000,
            total_bytes: 1024000000,
            retention_bytes: 10240000000,
            retention_ms: 604800000,
            compression_ratio: 0.75,
            status: 1,
            last_updated: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: TopicMetrics = proto.clone().into();
        let back_to_proto: proto::TopicMetrics = domain.into();

        assert_eq!(back_to_proto.topic_name, proto.topic_name);
        assert_eq!(back_to_proto.partition_count, proto.partition_count);
        assert_eq!(back_to_proto.messages_per_second, proto.messages_per_second);
        assert_eq!(back_to_proto.total_messages, proto.total_messages);
    }

    // ========================================================================
    // Data Types: Domain → Proto
    // ========================================================================

    #[test]
    fn test_create_topic_data_domain_to_proto() {
        let domain = CreateTopicData {
            topic_name: "test-topic".to_string(),
            topic_id: test_uuid(),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            topic_info: None,
        };

        let proto: proto::CreateTopicData = domain.into();

        assert_eq!(proto.topic_name, "test-topic");
        assert_eq!(proto.topic_id, test_uuid());
        assert!(proto.topic_info.is_none());
    }

    #[test]
    fn test_list_topics_data_domain_to_proto() {
        let domain = ListTopicsData {
            topics: vec![],
            total_count: 0,
            next_page_token: "".to_string(),
        };

        let proto: proto::ListTopicsData = domain.into();

        assert_eq!(proto.topics.len(), 0);
        assert_eq!(proto.total_count, 0);
        assert_eq!(proto.next_page_token, "");
    }

    #[test]
    fn test_get_topic_info_data_domain_to_proto() {
        let domain = GetTopicInfoData {
            topic_info: None,
            metrics: None,
            partitions: vec![],
        };

        let proto: proto::GetTopicInfoData = domain.into();

        assert!(proto.topic_info.is_none());
        assert!(proto.metrics.is_none());
        assert_eq!(proto.partitions.len(), 0);
    }

    #[test]
    fn test_update_topic_config_data_domain_to_proto() {
        let domain = UpdateTopicConfigData {
            success: true,
            updated_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let proto: proto::UpdateTopicConfigData = domain.into();

        assert!(proto.success);
        assert!(proto.updated_at.is_some());
    }

    #[test]
    fn test_delete_topic_data_domain_to_proto() {
        let domain = DeleteTopicData {
            success: true,
            deleted_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let proto: proto::DeleteTopicData = domain.into();

        assert!(proto.success);
        assert!(proto.deleted_at.is_some());
    }
}
