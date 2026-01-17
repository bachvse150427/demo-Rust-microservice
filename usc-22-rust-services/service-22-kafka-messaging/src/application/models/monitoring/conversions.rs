// Proto ↔ Domain conversions - DIRECT ASSIGNMENT ONLY (NO logic)
// Follow 00-CORE.md: Read generated code → Match type exactly → Direct assignment

use super::models::*;
use crate::generated::usc::kafka::v1 as proto;

// ============================================================================
// GetMetricsData conversions
// ============================================================================

impl From<proto::GetMetricsData> for GetMetricsData {
    fn from(proto: proto::GetMetricsData) -> Self {
        Self {
            cluster_metrics: proto.cluster_metrics.map(|m| m.into()),
            broker_metrics: proto.broker_metrics.into_iter().map(|m| m.into()).collect(),
            topic_metrics: proto.topic_metrics.into_iter().map(|m| m.into()).collect(),
            consumer_group_metrics: proto
                .consumer_group_metrics
                .into_iter()
                .map(|m| m.into())
                .collect(),
            collected_at: proto.collected_at,
        }
    }
}

impl From<GetMetricsData> for proto::GetMetricsData {
    fn from(domain: GetMetricsData) -> Self {
        Self {
            cluster_metrics: domain.cluster_metrics.map(|m| m.into()),
            broker_metrics: domain
                .broker_metrics
                .into_iter()
                .map(|m| m.into())
                .collect(),
            topic_metrics: domain.topic_metrics.into_iter().map(|m| m.into()).collect(),
            consumer_group_metrics: domain
                .consumer_group_metrics
                .into_iter()
                .map(|m| m.into())
                .collect(),
            collected_at: domain.collected_at,
        }
    }
}

// ============================================================================
// GetConsumerLagData conversions
// ============================================================================

impl From<proto::GetConsumerLagData> for GetConsumerLagData {
    fn from(proto: proto::GetConsumerLagData) -> Self {
        Self {
            consumer_group: proto.consumer_group,
            total_lag: proto.total_lag,
            partition_lags: proto.partition_lags.into_iter().map(|p| p.into()).collect(),
            measured_at: proto.measured_at,
            status: proto.status.map(|s| s.into()),
        }
    }
}

impl From<GetConsumerLagData> for proto::GetConsumerLagData {
    fn from(domain: GetConsumerLagData) -> Self {
        Self {
            consumer_group: domain.consumer_group,
            total_lag: domain.total_lag,
            partition_lags: domain
                .partition_lags
                .into_iter()
                .map(|p| p.into())
                .collect(),
            measured_at: domain.measured_at,
            status: domain.status.map(|s| s.into()),
        }
    }
}

// ============================================================================
// GetTopicMetricsData conversions
// ============================================================================

impl From<proto::GetTopicMetricsData> for GetTopicMetricsData {
    fn from(proto: proto::GetTopicMetricsData) -> Self {
        Self {
            topic: proto.topic,
            topic_metrics: proto.topic_metrics.map(|m| m.into()),
            partition_metrics: proto
                .partition_metrics
                .into_iter()
                .map(|m| m.into())
                .collect(),
            consumer_group_metrics: proto
                .consumer_group_metrics
                .into_iter()
                .map(|m| m.into())
                .collect(),
            measured_at: proto.measured_at,
        }
    }
}

impl From<GetTopicMetricsData> for proto::GetTopicMetricsData {
    fn from(domain: GetTopicMetricsData) -> Self {
        Self {
            topic: domain.topic,
            topic_metrics: domain.topic_metrics.map(|m| m.into()),
            partition_metrics: domain
                .partition_metrics
                .into_iter()
                .map(|m| m.into())
                .collect(),
            consumer_group_metrics: domain
                .consumer_group_metrics
                .into_iter()
                .map(|m| m.into())
                .collect(),
            measured_at: domain.measured_at,
        }
    }
}

// ============================================================================
// ClusterMetrics conversions
// ============================================================================

impl From<proto::ClusterMetrics> for ClusterMetrics {
    fn from(proto: proto::ClusterMetrics) -> Self {
        Self {
            broker_count: proto.broker_count,
            topic_count: proto.topic_count,
            partition_count: proto.partition_count,
            consumer_group_count: proto.consumer_group_count,
            messages_per_second: proto.messages_per_second,
            bytes_per_second: proto.bytes_per_second,
            total_messages: proto.total_messages,
            total_bytes: proto.total_bytes,
            cpu_usage: proto.cpu_usage,
            memory_usage: proto.memory_usage,
            disk_usage: proto.disk_usage,
            cluster_status: proto.cluster_status,
            last_updated: proto.last_updated,
        }
    }
}

impl From<ClusterMetrics> for proto::ClusterMetrics {
    fn from(domain: ClusterMetrics) -> Self {
        Self {
            broker_count: domain.broker_count,
            topic_count: domain.topic_count,
            partition_count: domain.partition_count,
            consumer_group_count: domain.consumer_group_count,
            messages_per_second: domain.messages_per_second,
            bytes_per_second: domain.bytes_per_second,
            total_messages: domain.total_messages,
            total_bytes: domain.total_bytes,
            cpu_usage: domain.cpu_usage,
            memory_usage: domain.memory_usage,
            disk_usage: domain.disk_usage,
            cluster_status: domain.cluster_status,
            last_updated: domain.last_updated,
        }
    }
}

// ============================================================================
// BrokerMetrics conversions
// ============================================================================

impl From<proto::BrokerMetrics> for BrokerMetrics {
    fn from(proto: proto::BrokerMetrics) -> Self {
        Self {
            broker_id: proto.broker_id,
            host: proto.host,
            port: proto.port,
            status: proto.status,
            cpu_usage: proto.cpu_usage,
            memory_usage: proto.memory_usage,
            disk_usage: proto.disk_usage,
            messages_per_second: proto.messages_per_second,
            bytes_per_second: proto.bytes_per_second,
            partition_count: proto.partition_count,
            leader_count: proto.leader_count,
            follower_count: proto.follower_count,
            last_updated: proto.last_updated,
        }
    }
}

impl From<BrokerMetrics> for proto::BrokerMetrics {
    fn from(domain: BrokerMetrics) -> Self {
        Self {
            broker_id: domain.broker_id,
            host: domain.host,
            port: domain.port,
            status: domain.status,
            cpu_usage: domain.cpu_usage,
            memory_usage: domain.memory_usage,
            disk_usage: domain.disk_usage,
            messages_per_second: domain.messages_per_second,
            bytes_per_second: domain.bytes_per_second,
            partition_count: domain.partition_count,
            leader_count: domain.leader_count,
            follower_count: domain.follower_count,
            last_updated: domain.last_updated,
        }
    }
}

// ============================================================================
// ============================================================================
// PartitionLag conversions
// ============================================================================

impl From<proto::PartitionLag> for PartitionLag {
    fn from(proto: proto::PartitionLag) -> Self {
        Self {
            topic: proto.topic,
            partition: proto.partition,
            lag: proto.lag,
            high_watermark: proto.high_watermark,
            consumer_offset: proto.consumer_offset,
            status: proto.status,
        }
    }
}

impl From<PartitionLag> for proto::PartitionLag {
    fn from(domain: PartitionLag) -> Self {
        Self {
            topic: domain.topic,
            partition: domain.partition,
            lag: domain.lag,
            high_watermark: domain.high_watermark,
            consumer_offset: domain.consumer_offset,
            status: domain.status,
        }
    }
}

// ============================================================================
// LagStatus conversions
// ============================================================================

impl From<proto::LagStatus> for LagStatus {
    fn from(proto: proto::LagStatus) -> Self {
        Self {
            status: proto.status,
            message: proto.message,
            threshold: proto.threshold,
            alert_enabled: proto.alert_enabled,
        }
    }
}

impl From<LagStatus> for proto::LagStatus {
    fn from(domain: LagStatus) -> Self {
        Self {
            status: domain.status,
            message: domain.message,
            threshold: domain.threshold,
            alert_enabled: domain.alert_enabled,
        }
    }
}

// ============================================================================
// PartitionMetrics conversions
// ============================================================================

impl From<proto::PartitionMetrics> for PartitionMetrics {
    fn from(proto: proto::PartitionMetrics) -> Self {
        Self {
            topic: proto.topic,
            partition: proto.partition,
            offset: proto.offset,
            high_watermark: proto.high_watermark,
            low_watermark: proto.low_watermark,
            leader: proto.leader,
            replicas: proto.replicas,
            in_sync_replicas: proto.in_sync_replicas,
            messages_per_second: proto.messages_per_second,
            bytes_per_second: proto.bytes_per_second,
            last_updated: proto.last_updated,
        }
    }
}

impl From<PartitionMetrics> for proto::PartitionMetrics {
    fn from(domain: PartitionMetrics) -> Self {
        Self {
            topic: domain.topic,
            partition: domain.partition,
            offset: domain.offset,
            high_watermark: domain.high_watermark,
            low_watermark: domain.low_watermark,
            leader: domain.leader,
            replicas: domain.replicas,
            in_sync_replicas: domain.in_sync_replicas,
            messages_per_second: domain.messages_per_second,
            bytes_per_second: domain.bytes_per_second,
            last_updated: domain.last_updated,
        }
    }
}
// ============================================================================
// Request conversions (proto → domain)
// ============================================================================

impl From<proto::GetMetricsRequest> for GetMetricsRequest {
    fn from(proto: proto::GetMetricsRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            metric_type: proto.metric_type,
            time_range: proto.time_range,
            include_details: proto.include_details,
            broker_ids: proto.broker_ids,
        }
    }
}

impl From<proto::GetConsumerLagRequest> for GetConsumerLagRequest {
    fn from(proto: proto::GetConsumerLagRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            consumer_group: proto.consumer_group,
            topic: proto.topic,
            include_partitions: proto.include_partitions,
            time_range: proto.time_range,
        }
    }
}

impl From<proto::GetTopicMetricsRequest> for GetTopicMetricsRequest {
    fn from(proto: proto::GetTopicMetricsRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            topic: proto.topic,
            include_partitions: proto.include_partitions,
            include_consumers: proto.include_consumers,
            time_range: proto.time_range,
        }
    }
}
