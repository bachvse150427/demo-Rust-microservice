//! Unit tests for ConsumerGroupManagement proto ↔ domain conversions
//!
//! Tests that proto → domain and domain → proto conversions work correctly
//! using DIRECT ASSIGNMENT (no logic, no transformations).

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::consumer_group_management::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
    use std::collections::HashMap;

    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    // ========================================================================
    // Request Conversions: Proto → Domain
    // ========================================================================

    #[test]
    fn test_create_consumer_group_request_proto_to_domain() {
        let mut configs = HashMap::new();
        configs.insert("session.timeout.ms".to_string(), "10000".to_string());

        let proto = proto::CreateConsumerGroupRequest {
            correlation_id: test_uuid(),
            group_id: test_uuid(),
            description: Some("Test group".to_string()),
            owner_service: Some("test-service".to_string()),
            topics: vec!["topic1".to_string(), "topic2".to_string()],
            configs: configs.clone(),
            coordinator: Some("coordinator-1".to_string()),
            max_members: 10,
            protocol_type: "consumer".to_string(),
            user_id: test_uuid(),
        };

        let domain: CreateConsumerGroupRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.group_id, test_uuid());
        assert_eq!(domain.topics.len(), 2);
        assert_eq!(domain.max_members, 10);
        assert_eq!(domain.protocol_type, "consumer");
    }

    #[test]
    fn test_delete_consumer_group_request_proto_to_domain() {
        let proto = proto::DeleteConsumerGroupRequest {
            correlation_id: test_uuid(),
            group_id: test_uuid(),
            force: true,
            reason: Some("Test deletion".to_string()),
            user_id: test_uuid(),
        };

        let domain: DeleteConsumerGroupRequest = proto.into();

        assert_eq!(domain.correlation_id, test_uuid());
        assert_eq!(domain.group_id, test_uuid());
        assert!(domain.force);
    }

    #[test]
    fn test_list_consumer_groups_request_proto_to_domain() {
        let proto = proto::ListConsumerGroupsRequest {
            correlation_id: test_uuid(),
            pattern: Some("test-*".to_string()),
            owner_service: Some("test-service".to_string()),
            include_internal: false,
            page_size: 50,
            page_token: "token123".to_string(),
        };

        let domain: ListConsumerGroupsRequest = proto.into();

        assert_eq!(domain.pattern, Some("test-*".to_string()));
        assert!(!domain.include_internal);
        assert_eq!(domain.page_size, 50);
    }

    #[test]
    fn test_get_consumer_group_info_request_proto_to_domain() {
        let proto = proto::GetConsumerGroupInfoRequest {
            correlation_id: test_uuid(),
            group_id: test_uuid(),
            include_members: true,
            include_offsets: true,
            include_metrics: true,
        };

        let domain: GetConsumerGroupInfoRequest = proto.into();

        assert_eq!(domain.group_id, test_uuid());
        assert!(domain.include_members);
        assert!(domain.include_offsets);
        assert!(domain.include_metrics);
    }

    #[test]
    fn test_reset_consumer_group_offset_request_proto_to_domain() {
        let proto = proto::ResetConsumerGroupOffsetRequest {
            correlation_id: test_uuid(),
            group_id: test_uuid(),
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 12345,
            strategy: 0,
            timestamp: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            reason: Some("Reset for testing".to_string()),
            user_id: test_uuid(),
        };

        let domain: ResetConsumerGroupOffsetRequest = proto.into();

        assert_eq!(domain.topic, "test-topic");
        assert_eq!(domain.partition, 0);
        assert_eq!(domain.offset, 12345);
        assert_eq!(domain.strategy, 0);
    }

    // ========================================================================
    // Domain Models: Proto ↔ Domain (Bidirectional)
    // ========================================================================

    #[test]
    fn test_consumer_group_info_bidirectional() {
        let proto = proto::ConsumerGroupInfo {
            group_id: test_uuid(),
            state: 1, // i32 enum, not String
            protocol_type: "consumer".to_string(),
            protocol: "range".to_string(),
            members: vec![],
            coordinator: Some("coordinator-1".to_string()),
            description: Some("Test group".to_string()),
            owner_service: Some("test-service".to_string()),
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            updated_at: Some(prost_types::Timestamp {
                seconds: 1640000100,
                nanos: 0,
            }),
        };

        let domain: ConsumerGroupInfo = proto.clone().into();
        let back_to_proto: proto::ConsumerGroupInfo = domain.into();

        assert_eq!(back_to_proto.group_id, proto.group_id);
        assert_eq!(back_to_proto.state, proto.state);
        assert_eq!(back_to_proto.protocol_type, proto.protocol_type);
    }

    #[test]
    fn test_consumer_group_member_info_bidirectional() {
        let proto = proto::ConsumerGroupMemberInfo {
            member_id: test_uuid(), // Vec<u8>
            client_id: test_uuid(), // Vec<u8>
            host: "localhost".to_string(),
            topic_partitions: vec!["topic1:0".to_string(), "topic1:1".to_string()],
            last_heartbeat: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            status: 1,
        };

        let domain: ConsumerGroupMemberInfo = proto.clone().into();
        let back_to_proto: proto::ConsumerGroupMemberInfo = domain.into();

        assert_eq!(back_to_proto.member_id, proto.member_id);
        assert_eq!(back_to_proto.client_id, proto.client_id);
        assert_eq!(back_to_proto.topic_partitions.len(), 2);
    }

    #[test]
    fn test_consumer_group_offset_bidirectional() {
        let proto = proto::ConsumerGroupOffset {
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 12345,
            lag: 100,
            metadata: "metadata".to_string(), // String, not Option<String>
            committed_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: ConsumerGroupOffset = proto.clone().into();
        let back_to_proto: proto::ConsumerGroupOffset = domain.into();

        assert_eq!(back_to_proto.topic, proto.topic);
        assert_eq!(back_to_proto.partition, proto.partition);
        assert_eq!(back_to_proto.offset, proto.offset);
        assert_eq!(back_to_proto.lag, proto.lag);
    }

    #[test]
    fn test_consumer_group_metrics_bidirectional() {
        let proto = proto::ConsumerGroupMetrics {
            member_count: 5,
            partition_count: 10,
            total_lag: 500,
            messages_per_second: 1000.0,
            bytes_per_second: 1024000.0,
            last_activity: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: ConsumerGroupMetrics = proto.into();
        let back_to_proto: proto::ConsumerGroupMetrics = domain.into();

        assert_eq!(back_to_proto.member_count, proto.member_count);
        assert_eq!(back_to_proto.partition_count, proto.partition_count);
        assert_eq!(back_to_proto.total_lag, proto.total_lag);
    }

    #[test]
    fn test_consumer_group_member_bidirectional() {
        let assignments = vec![proto::MemberAssignment {
            topic: "test-topic".to_string(),
            partitions: vec![0, 1, 2],
        }];

        let proto = proto::ConsumerGroupMember {
            member_id: test_uuid(), // Vec<u8>, not String
            client_id: test_uuid(), // Vec<u8>, not String
            client_host: "localhost".to_string(),
            assignments: assignments.clone(),
        };

        let domain: ConsumerGroupMember = proto.clone().into();
        let back_to_proto: proto::ConsumerGroupMember = domain.into();

        assert_eq!(back_to_proto.member_id, proto.member_id);
        assert_eq!(back_to_proto.assignments.len(), 1);
    }

    #[test]
    fn test_member_assignment_bidirectional() {
        let proto = proto::MemberAssignment {
            topic: "test-topic".to_string(),
            partitions: vec![0, 1, 2],
        };

        let domain: MemberAssignment = proto.clone().into();
        let back_to_proto: proto::MemberAssignment = domain.into();

        assert_eq!(back_to_proto.topic, proto.topic);
        assert_eq!(back_to_proto.partitions, vec![0, 1, 2]);
    }

    #[test]
    fn test_consumer_group_members_bidirectional() {
        let members = vec![proto::ConsumerGroupMember {
            member_id: test_uuid(), // Vec<u8>, not String
            client_id: test_uuid(), // Vec<u8>, not String
            client_host: "localhost".to_string(),
            assignments: vec![],
        }];

        let proto = proto::ConsumerGroupMembers {
            members: members.clone(),
        };

        let domain: ConsumerGroupMembers = proto.clone().into();
        let back_to_proto: proto::ConsumerGroupMembers = domain.into();

        assert_eq!(back_to_proto.members.len(), 1);
    }

    // ========================================================================
    // Data Types: Proto ↔ Domain (Bidirectional)
    // ========================================================================

    #[test]
    fn test_create_consumer_group_data_bidirectional() {
        let proto = proto::CreateConsumerGroupData {
            group_id: test_uuid(),
            group_info: None,
            created_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: CreateConsumerGroupData = proto.clone().into();
        let back_to_proto: proto::CreateConsumerGroupData = domain.into();

        assert_eq!(back_to_proto.group_id, proto.group_id);
        assert!(back_to_proto.group_info.is_none());
    }

    #[test]
    fn test_list_consumer_groups_data_bidirectional() {
        let proto = proto::ListConsumerGroupsData {
            groups: vec![],
            total_count: 0,
            next_page_token: "".to_string(),
        };

        let domain: ListConsumerGroupsData = proto.clone().into();
        let back_to_proto: proto::ListConsumerGroupsData = domain.into();

        assert_eq!(back_to_proto.groups.len(), 0);
        assert_eq!(back_to_proto.total_count, 0);
    }

    #[test]
    fn test_get_consumer_group_info_data_bidirectional() {
        let proto = proto::GetConsumerGroupInfoData {
            group_info: None,
            members: vec![],
            offsets: vec![],
            metrics: None,
        };

        let domain: GetConsumerGroupInfoData = proto.clone().into();
        let back_to_proto: proto::GetConsumerGroupInfoData = domain.into();

        assert!(back_to_proto.group_info.is_none());
        assert_eq!(back_to_proto.members.len(), 0);
    }

    #[test]
    fn test_delete_consumer_group_data_bidirectional() {
        let proto = proto::DeleteConsumerGroupData {
            success: true,
            deleted_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: DeleteConsumerGroupData = proto.into();
        let back_to_proto: proto::DeleteConsumerGroupData = domain.into();

        assert!(back_to_proto.success);
        assert!(back_to_proto.deleted_at.is_some());
    }

    #[test]
    fn test_reset_consumer_group_offset_data_bidirectional() {
        let proto = proto::ResetConsumerGroupOffsetData {
            success: true,
            new_offset: 12345,
            reset_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: ResetConsumerGroupOffsetData = proto.into();
        let back_to_proto: proto::ResetConsumerGroupOffsetData = domain.into();

        assert!(back_to_proto.success);
        assert_eq!(back_to_proto.new_offset, 12345);
    }
}
