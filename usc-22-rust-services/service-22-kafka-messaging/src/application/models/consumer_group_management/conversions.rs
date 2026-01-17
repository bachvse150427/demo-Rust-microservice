//! Consumer Group Management Conversions
//!
//! Proto ↔ Domain conversions using DIRECT ASSIGNMENT ONLY.
//! NO logic, NO if/else, NO .unwrap(), NO type conversions.

use super::models::*;
use crate::generated::usc::kafka::v1 as proto;

// ============================================================================
// Proto → Domain Conversions (Direct Assignment ONLY)
// ============================================================================

impl From<proto::ConsumerGroupInfo> for ConsumerGroupInfo {
    fn from(proto: proto::ConsumerGroupInfo) -> Self {
        Self {
            group_id: proto.group_id,
            state: proto.state,
            protocol_type: proto.protocol_type,
            protocol: proto.protocol,
            members: proto.members,
            coordinator: proto.coordinator,
            description: proto.description,
            owner_service: proto.owner_service,
            created_at: proto.created_at,
            updated_at: proto.updated_at,
        }
    }
}

impl From<ConsumerGroupInfo> for proto::ConsumerGroupInfo {
    fn from(domain: ConsumerGroupInfo) -> Self {
        Self {
            group_id: domain.group_id,
            state: domain.state,
            protocol_type: domain.protocol_type,
            protocol: domain.protocol,
            members: domain.members,
            coordinator: domain.coordinator,
            description: domain.description,
            owner_service: domain.owner_service,
            created_at: domain.created_at,
            updated_at: domain.updated_at,
        }
    }
}

impl From<proto::ConsumerGroupMemberInfo> for ConsumerGroupMemberInfo {
    fn from(proto: proto::ConsumerGroupMemberInfo) -> Self {
        Self {
            member_id: proto.member_id,
            client_id: proto.client_id,
            host: proto.host,
            topic_partitions: proto.topic_partitions,
            last_heartbeat: proto.last_heartbeat,
            status: proto.status,
        }
    }
}

impl From<ConsumerGroupMemberInfo> for proto::ConsumerGroupMemberInfo {
    fn from(domain: ConsumerGroupMemberInfo) -> Self {
        Self {
            member_id: domain.member_id,
            client_id: domain.client_id,
            host: domain.host,
            topic_partitions: domain.topic_partitions,
            last_heartbeat: domain.last_heartbeat,
            status: domain.status,
        }
    }
}

impl From<proto::ConsumerGroupOffset> for ConsumerGroupOffset {
    fn from(proto: proto::ConsumerGroupOffset) -> Self {
        Self {
            topic: proto.topic,
            partition: proto.partition,
            offset: proto.offset,
            lag: proto.lag,
            metadata: proto.metadata,
            committed_at: proto.committed_at,
        }
    }
}

impl From<ConsumerGroupOffset> for proto::ConsumerGroupOffset {
    fn from(domain: ConsumerGroupOffset) -> Self {
        Self {
            topic: domain.topic,
            partition: domain.partition,
            offset: domain.offset,
            lag: domain.lag,
            metadata: domain.metadata,
            committed_at: domain.committed_at,
        }
    }
}

impl From<proto::ConsumerGroupMetrics> for ConsumerGroupMetrics {
    fn from(proto: proto::ConsumerGroupMetrics) -> Self {
        Self {
            member_count: proto.member_count,
            partition_count: proto.partition_count,
            total_lag: proto.total_lag,
            messages_per_second: proto.messages_per_second,
            bytes_per_second: proto.bytes_per_second,
            last_activity: proto.last_activity,
        }
    }
}

impl From<ConsumerGroupMetrics> for proto::ConsumerGroupMetrics {
    fn from(domain: ConsumerGroupMetrics) -> Self {
        Self {
            member_count: domain.member_count,
            partition_count: domain.partition_count,
            total_lag: domain.total_lag,
            messages_per_second: domain.messages_per_second,
            bytes_per_second: domain.bytes_per_second,
            last_activity: domain.last_activity,
        }
    }
}

// ============================================================================
// Data → Proto Conversions
// ============================================================================

impl From<CreateConsumerGroupData> for proto::CreateConsumerGroupData {
    fn from(domain: CreateConsumerGroupData) -> Self {
        Self {
            group_id: domain.group_id,
            group_info: domain.group_info.map(Into::into),
            created_at: domain.created_at,
        }
    }
}

impl From<proto::CreateConsumerGroupData> for CreateConsumerGroupData {
    fn from(proto: proto::CreateConsumerGroupData) -> Self {
        Self {
            group_id: proto.group_id,
            group_info: proto.group_info.map(Into::into),
            created_at: proto.created_at,
        }
    }
}

impl From<ListConsumerGroupsData> for proto::ListConsumerGroupsData {
    fn from(domain: ListConsumerGroupsData) -> Self {
        Self {
            groups: domain.groups.into_iter().map(Into::into).collect(),
            total_count: domain.total_count,
            next_page_token: domain.next_page_token,
        }
    }
}

impl From<proto::ListConsumerGroupsData> for ListConsumerGroupsData {
    fn from(proto: proto::ListConsumerGroupsData) -> Self {
        Self {
            groups: proto.groups.into_iter().map(Into::into).collect(),
            total_count: proto.total_count,
            next_page_token: proto.next_page_token,
        }
    }
}

impl From<GetConsumerGroupInfoData> for proto::GetConsumerGroupInfoData {
    fn from(domain: GetConsumerGroupInfoData) -> Self {
        Self {
            group_info: domain.group_info.map(Into::into),
            members: domain.members.into_iter().map(Into::into).collect(),
            offsets: domain.offsets.into_iter().map(Into::into).collect(),
            metrics: domain.metrics.map(Into::into),
        }
    }
}

impl From<proto::GetConsumerGroupInfoData> for GetConsumerGroupInfoData {
    fn from(proto: proto::GetConsumerGroupInfoData) -> Self {
        Self {
            group_info: proto.group_info.map(Into::into),
            members: proto.members.into_iter().map(Into::into).collect(),
            offsets: proto.offsets.into_iter().map(Into::into).collect(),
            metrics: proto.metrics.map(Into::into),
        }
    }
}

// ============================================================================
// Request Types Conversions (Proto → Domain, Direct Assignment ONLY)
// ============================================================================

impl From<proto::CreateConsumerGroupRequest> for CreateConsumerGroupRequest {
    fn from(proto: proto::CreateConsumerGroupRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            group_id: proto.group_id,
            description: proto.description,
            owner_service: proto.owner_service,
            topics: proto.topics,
            configs: proto.configs,
            coordinator: proto.coordinator,
            max_members: proto.max_members,
            protocol_type: proto.protocol_type,
            user_id: proto.user_id,
        }
    }
}

impl From<proto::DeleteConsumerGroupRequest> for DeleteConsumerGroupRequest {
    fn from(proto: proto::DeleteConsumerGroupRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            group_id: proto.group_id,
            force: proto.force,
            reason: proto.reason,
            user_id: proto.user_id,
        }
    }
}

impl From<proto::ListConsumerGroupsRequest> for ListConsumerGroupsRequest {
    fn from(proto: proto::ListConsumerGroupsRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            pattern: proto.pattern,
            owner_service: proto.owner_service,
            include_internal: proto.include_internal,
            page_size: proto.page_size,
            page_token: proto.page_token,
        }
    }
}

impl From<proto::GetConsumerGroupInfoRequest> for GetConsumerGroupInfoRequest {
    fn from(proto: proto::GetConsumerGroupInfoRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            group_id: proto.group_id,
            include_members: proto.include_members,
            include_offsets: proto.include_offsets,
            include_metrics: proto.include_metrics,
        }
    }
}

impl From<proto::ResetConsumerGroupOffsetRequest> for ResetConsumerGroupOffsetRequest {
    fn from(proto: proto::ResetConsumerGroupOffsetRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            group_id: proto.group_id,
            topic: proto.topic,
            partition: proto.partition,
            offset: proto.offset,
            strategy: proto.strategy,
            timestamp: proto.timestamp,
            reason: proto.reason,
            user_id: proto.user_id,
        }
    }
}

// ============================================================================
// New Types Conversions (Added for repository usage)
// ============================================================================

impl From<proto::ConsumerGroupMember> for ConsumerGroupMember {
    fn from(proto: proto::ConsumerGroupMember) -> Self {
        Self {
            member_id: proto.member_id,
            client_id: proto.client_id,
            client_host: proto.client_host,
            assignments: proto.assignments.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<ConsumerGroupMember> for proto::ConsumerGroupMember {
    fn from(domain: ConsumerGroupMember) -> Self {
        Self {
            member_id: domain.member_id,
            client_id: domain.client_id,
            client_host: domain.client_host,
            assignments: domain.assignments.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<proto::MemberAssignment> for MemberAssignment {
    fn from(proto: proto::MemberAssignment) -> Self {
        Self {
            topic: proto.topic,
            partitions: proto.partitions,
        }
    }
}

impl From<MemberAssignment> for proto::MemberAssignment {
    fn from(domain: MemberAssignment) -> Self {
        Self {
            topic: domain.topic,
            partitions: domain.partitions,
        }
    }
}

impl From<proto::ConsumerGroupMembers> for ConsumerGroupMembers {
    fn from(proto: proto::ConsumerGroupMembers) -> Self {
        Self {
            members: proto.members.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<ConsumerGroupMembers> for proto::ConsumerGroupMembers {
    fn from(domain: ConsumerGroupMembers) -> Self {
        Self {
            members: domain.members.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<proto::DeleteConsumerGroupData> for DeleteConsumerGroupData {
    fn from(proto: proto::DeleteConsumerGroupData) -> Self {
        Self {
            success: proto.success,
            deleted_at: proto.deleted_at,
        }
    }
}

impl From<DeleteConsumerGroupData> for proto::DeleteConsumerGroupData {
    fn from(domain: DeleteConsumerGroupData) -> Self {
        Self {
            success: domain.success,
            deleted_at: domain.deleted_at,
        }
    }
}

impl From<proto::ResetConsumerGroupOffsetData> for ResetConsumerGroupOffsetData {
    fn from(proto: proto::ResetConsumerGroupOffsetData) -> Self {
        Self {
            success: proto.success,
            new_offset: proto.new_offset,
            reset_at: proto.reset_at,
        }
    }
}

impl From<ResetConsumerGroupOffsetData> for proto::ResetConsumerGroupOffsetData {
    fn from(domain: ResetConsumerGroupOffsetData) -> Self {
        Self {
            success: domain.success,
            new_offset: domain.new_offset,
            reset_at: domain.reset_at,
        }
    }
}
