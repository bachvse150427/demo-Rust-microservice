use super::models::*;
use crate::generated::usc::kafka::v1 as proto;

// ============================================================================
// Request Proto → Domain Conversions (Direct Assignment ONLY)
// ============================================================================

impl From<proto::CreateTopicRequest> for CreateTopicRequest {
    fn from(proto: proto::CreateTopicRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic_name: proto.topic_name,
            partitions: proto.partitions,
            replication_factor: proto.replication_factor,
            configs: proto.configs,
            description: proto.description,
            owner_service: proto.owner_service,
            enable_compression: proto.enable_compression,
            retention_ms: proto.retention_ms,
            cleanup_policy: proto.cleanup_policy,
            topic_id: proto.topic_id,
            user_id: proto.user_id,
        }
    }
}

impl From<proto::DeleteTopicRequest> for DeleteTopicRequest {
    fn from(proto: proto::DeleteTopicRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic_name: proto.topic_name,
            force: proto.force,
            reason: proto.reason,
            user_id: proto.user_id,
        }
    }
}

impl From<proto::ListTopicsRequest> for ListTopicsRequest {
    fn from(proto: proto::ListTopicsRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            pattern: proto.pattern,
            include_internal: proto.include_internal,
            owner_service: proto.owner_service,
            page_size: proto.page_size,
            page_token: proto.page_token,
        }
    }
}

impl From<proto::GetTopicInfoRequest> for GetTopicInfoRequest {
    fn from(proto: proto::GetTopicInfoRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic_name: proto.topic_name,
            include_configs: proto.include_configs,
            include_metrics: proto.include_metrics,
        }
    }
}

impl From<proto::UpdateTopicConfigRequest> for UpdateTopicConfigRequest {
    fn from(proto: proto::UpdateTopicConfigRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic_name: proto.topic_name,
            configs: proto.configs,
            reason: proto.reason,
            user_id: proto.user_id,
        }
    }
}

// ============================================================================
// Proto → Domain Conversions (Direct Assignment ONLY)
// ============================================================================

impl From<proto::TopicInfo> for TopicInfo {
    fn from(proto: proto::TopicInfo) -> Self {
        Self {
            topic_id: proto.topic_id,                     // ✅ Direct
            topic_name: proto.topic_name,                 // ✅ Direct
            partitions: proto.partitions,                 // ✅ Direct
            replication_factor: proto.replication_factor, // ✅ Direct
            configs: proto.configs,                       // ✅ Direct
            description: proto.description,               // ✅ Direct
            owner_service: proto.owner_service,           // ✅ Direct
            status: proto.status,                         // ✅ Direct (NOT proto.status())
            created_at: proto.created_at,                 // ✅ Direct
            updated_at: proto.updated_at,                 // ✅ Direct
        }
    }
}

impl From<TopicInfo> for proto::TopicInfo {
    fn from(domain: TopicInfo) -> Self {
        Self {
            topic_id: domain.topic_id,
            topic_name: domain.topic_name,
            partitions: domain.partitions,
            replication_factor: domain.replication_factor,
            configs: domain.configs,
            description: domain.description,
            owner_service: domain.owner_service,
            status: domain.status,
            created_at: domain.created_at,
            updated_at: domain.updated_at,
        }
    }
}

impl From<proto::TopicPartition> for TopicPartition {
    fn from(proto: proto::TopicPartition) -> Self {
        Self {
            partition_id: proto.partition_id,
            offset: proto.offset,
            high_watermark: proto.high_watermark,
            low_watermark: proto.low_watermark,
            leader: proto.leader,
            replicas: proto.replicas,
            in_sync_replicas: proto.in_sync_replicas,
        }
    }
}

impl From<TopicPartition> for proto::TopicPartition {
    fn from(domain: TopicPartition) -> Self {
        Self {
            partition_id: domain.partition_id,
            offset: domain.offset,
            high_watermark: domain.high_watermark,
            low_watermark: domain.low_watermark,
            leader: domain.leader,
            replicas: domain.replicas,
            in_sync_replicas: domain.in_sync_replicas,
        }
    }
}

impl From<proto::TopicConfigs> for TopicConfigs {
    fn from(proto: proto::TopicConfigs) -> Self {
        Self {
            configs: proto.configs,
        }
    }
}

impl From<TopicConfigs> for proto::TopicConfigs {
    fn from(domain: TopicConfigs) -> Self {
        Self {
            configs: domain.configs,
        }
    }
}

impl From<proto::TopicMetrics> for TopicMetrics {
    fn from(proto: proto::TopicMetrics) -> Self {
        Self {
            topic_name: proto.topic_name,
            partition_count: proto.partition_count,
            replication_factor: proto.replication_factor,
            messages_per_second: proto.messages_per_second,
            bytes_per_second: proto.bytes_per_second,
            total_messages: proto.total_messages,
            total_bytes: proto.total_bytes,
            retention_bytes: proto.retention_bytes,
            retention_ms: proto.retention_ms,
            compression_ratio: proto.compression_ratio,
            status: proto.status,
            last_updated: proto.last_updated,
        }
    }
}

impl From<TopicMetrics> for proto::TopicMetrics {
    fn from(domain: TopicMetrics) -> Self {
        Self {
            topic_name: domain.topic_name,
            partition_count: domain.partition_count,
            replication_factor: domain.replication_factor,
            messages_per_second: domain.messages_per_second,
            bytes_per_second: domain.bytes_per_second,
            total_messages: domain.total_messages,
            total_bytes: domain.total_bytes,
            retention_bytes: domain.retention_bytes,
            retention_ms: domain.retention_ms,
            compression_ratio: domain.compression_ratio,
            status: domain.status,
            last_updated: domain.last_updated,
        }
    }
}

// ============================================================================
// Data → Proto Conversions
// ============================================================================

impl From<CreateTopicData> for proto::CreateTopicData {
    fn from(domain: CreateTopicData) -> Self {
        Self {
            topic_name: domain.topic_name,
            topic_id: domain.topic_id,
            created_at: domain.created_at,
            topic_info: domain.topic_info.map(Into::into),
        }
    }
}

impl From<ListTopicsData> for proto::ListTopicsData {
    fn from(domain: ListTopicsData) -> Self {
        Self {
            topics: domain.topics.into_iter().map(Into::into).collect(),
            total_count: domain.total_count,
            next_page_token: domain.next_page_token,
        }
    }
}

impl From<GetTopicInfoData> for proto::GetTopicInfoData {
    fn from(domain: GetTopicInfoData) -> Self {
        Self {
            topic_info: domain.topic_info.map(Into::into),
            metrics: domain.metrics.map(Into::into),
            partitions: domain.partitions.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<UpdateTopicConfigData> for proto::UpdateTopicConfigData {
    fn from(domain: UpdateTopicConfigData) -> Self {
        Self {
            success: domain.success,
            updated_at: domain.updated_at,
        }
    }
}

impl From<DeleteTopicData> for proto::DeleteTopicData {
    fn from(domain: DeleteTopicData) -> Self {
        Self {
            success: domain.success,
            deleted_at: domain.deleted_at,
        }
    }
}
