//! Unit tests for Monitoring proto ↔ domain conversions

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::monitoring::*;
    use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;

    fn test_uuid() -> Vec<u8> {
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    }

    #[test]
    fn test_get_metrics_request_proto_to_domain() {
        let proto = proto::GetMetricsRequest {
            correlation_id: test_uuid(),
            metric_type: 1,
            time_range: "1h".to_string(),
            include_details: true,
            broker_ids: vec!["1".to_string(), "2".to_string(), "3".to_string()],
        };

        let domain: GetMetricsRequest = proto.into();

        assert_eq!(domain.metric_type, 1);
        assert!(domain.include_details);
        assert_eq!(domain.broker_ids.len(), 3);
    }

    #[test]
    fn test_get_consumer_lag_request_proto_to_domain() {
        let proto = proto::GetConsumerLagRequest {
            correlation_id: test_uuid(),
            consumer_group: "test-group".to_string(),
            topic: "test-topic".to_string(),
            include_partitions: true,
            time_range: "1h".to_string(),
        };

        let domain: GetConsumerLagRequest = proto.into();

        assert_eq!(domain.consumer_group, "test-group");
        assert!(domain.include_partitions);
    }

    #[test]
    fn test_get_topic_metrics_request_proto_to_domain() {
        let proto = proto::GetTopicMetricsRequest {
            correlation_id: test_uuid(),
            topic: "test-topic".to_string(),
            time_range: "1h".to_string(),
            include_partitions: true,
            include_consumers: true,
        };

        let domain: GetTopicMetricsRequest = proto.into();

        assert_eq!(domain.topic, "test-topic");
        assert!(domain.include_partitions);
        assert!(domain.include_consumers);
    }

    #[test]
    fn test_cluster_metrics_bidirectional() {
        let proto = proto::ClusterMetrics {
            broker_count: 3,
            topic_count: 10,
            partition_count: 30,
            consumer_group_count: 5,
            messages_per_second: 1000.0,
            bytes_per_second: 1024000.0,
            total_messages: 1000000,
            total_bytes: 1024000000,
            cpu_usage: 45.5,
            memory_usage: 60.2,
            disk_usage: 70.8,
            cluster_status: 1,
            last_updated: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: ClusterMetrics = proto.into();
        let back_to_proto: proto::ClusterMetrics = domain.into();

        assert_eq!(back_to_proto.broker_count, 3);
        assert_eq!(back_to_proto.topic_count, 10);
        assert_eq!(back_to_proto.messages_per_second, 1000.0);
    }

    #[test]
    fn test_broker_metrics_bidirectional() {
        let proto = proto::BrokerMetrics {
            broker_id: 1,
            host: "localhost".to_string(),
            port: 9092,
            status: 1,
            cpu_usage: 45.5,
            memory_usage: 60.2,
            disk_usage: 70.8,
            messages_per_second: 500,
            bytes_per_second: 512000,
            partition_count: 10,
            leader_count: 5,
            follower_count: 5,
            last_updated: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: BrokerMetrics = proto.clone().into();
        let back_to_proto: proto::BrokerMetrics = domain.into();

        assert_eq!(back_to_proto.broker_id, 1);
        assert_eq!(back_to_proto.host, "localhost");
        assert_eq!(back_to_proto.partition_count, 10);
    }

    #[test]
    fn test_partition_lag_bidirectional() {
        let proto = proto::PartitionLag {
            topic: "test-topic".to_string(),
            partition: 0,
            lag: 100,
            high_watermark: 12345,
            consumer_offset: 12245,
            status: 1,
        };

        let domain: PartitionLag = proto.clone().into();
        let back_to_proto: proto::PartitionLag = domain.into();

        assert_eq!(back_to_proto.topic, "test-topic");
        assert_eq!(back_to_proto.lag, 100);
    }

    #[test]
    fn test_lag_status_bidirectional() {
        let proto = proto::LagStatus {
            status: 1,
            message: "Normal lag".to_string(),
            threshold: 1000,
            alert_enabled: true,
        };

        let domain: LagStatus = proto.clone().into();
        let back_to_proto: proto::LagStatus = domain.into();

        assert_eq!(back_to_proto.status, 1);
        assert!(back_to_proto.alert_enabled);
    }

    #[test]
    fn test_partition_metrics_bidirectional() {
        let proto = proto::PartitionMetrics {
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 12345,
            high_watermark: 12350,
            low_watermark: 0,
            leader: "1".to_string(),
            replicas: vec!["1".to_string(), "2".to_string(), "3".to_string()],
            in_sync_replicas: vec!["1".to_string(), "2".to_string()],
            messages_per_second: 100,
            bytes_per_second: 102400,
            last_updated: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: PartitionMetrics = proto.clone().into();
        let back_to_proto: proto::PartitionMetrics = domain.into();

        assert_eq!(back_to_proto.topic, "test-topic");
        assert_eq!(back_to_proto.offset, 12345);
    }

    #[test]
    fn test_get_metrics_data_bidirectional() {
        let proto = proto::GetMetricsData {
            cluster_metrics: None,
            broker_metrics: vec![],
            topic_metrics: vec![],
            consumer_group_metrics: vec![],
            collected_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: GetMetricsData = proto.clone().into();
        let back_to_proto: proto::GetMetricsData = domain.into();

        assert!(back_to_proto.cluster_metrics.is_none());
        assert_eq!(back_to_proto.broker_metrics.len(), 0);
    }

    #[test]
    fn test_get_consumer_lag_data_bidirectional() {
        let proto = proto::GetConsumerLagData {
            consumer_group: "test-group".to_string(),
            total_lag: 500,
            partition_lags: vec![],
            measured_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
            status: None,
        };

        let domain: GetConsumerLagData = proto.clone().into();
        let back_to_proto: proto::GetConsumerLagData = domain.into();

        assert_eq!(back_to_proto.consumer_group, "test-group");
        assert_eq!(back_to_proto.total_lag, 500);
    }

    #[test]
    fn test_get_topic_metrics_data_bidirectional() {
        let proto = proto::GetTopicMetricsData {
            topic: "test-topic".to_string(),
            topic_metrics: None,
            partition_metrics: vec![],
            consumer_group_metrics: vec![],
            measured_at: Some(prost_types::Timestamp {
                seconds: 1640000000,
                nanos: 0,
            }),
        };

        let domain: GetTopicMetricsData = proto.clone().into();
        let back_to_proto: proto::GetTopicMetricsData = domain.into();

        assert_eq!(back_to_proto.topic, "test-topic");
        assert!(back_to_proto.topic_metrics.is_none());
    }
}
