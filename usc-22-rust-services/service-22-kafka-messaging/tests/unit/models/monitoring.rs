//! Unit tests for Monitoring models
//!
//! Tests serialization following tests-old pattern

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::monitoring::{
        BrokerMetrics, ClusterMetrics, GetConsumerLagRequest, GetMetricsRequest,
        GetTopicMetricsRequest, LagStatus, PartitionLag, PartitionMetrics,
    };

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
    fn test_cluster_metrics_structure() {
        let metrics = ClusterMetrics {
            broker_count: 3,
            topic_count: 10,
            partition_count: 30,
            consumer_group_count: 5,
            messages_per_second: 1000.0,
            bytes_per_second: 1024.0 * 1024.0,
            total_messages: 1000000,
            total_bytes: 1024 * 1024 * 1024,
            cpu_usage: 50.5,
            memory_usage: 60.0,
            disk_usage: 70.0,
            cluster_status: 0,
            last_updated: None,
        };

        assert_eq!(metrics.broker_count, 3);
        assert_eq!(metrics.topic_count, 10);
        assert_eq!(metrics.messages_per_second, 1000.0);
    }

    #[test]
    fn test_broker_metrics_structure() {
        let metrics = BrokerMetrics {
            broker_id: 1,
            host: "localhost".to_string(),
            port: 9092,
            status: 0,
            cpu_usage: 40.0,
            memory_usage: 50.0,
            disk_usage: 60.0,
            messages_per_second: 500,
            bytes_per_second: 512 * 1024,
            partition_count: 10,
            leader_count: 5,
            follower_count: 5,
            last_updated: None,
        };

        assert_eq!(metrics.broker_id, 1);
        assert_eq!(metrics.host, "localhost");
        assert_eq!(metrics.port, 9092);
    }

    #[test]
    fn test_partition_lag_structure() {
        let lag = PartitionLag {
            topic: "test-topic".to_string(),
            partition: 0,
            lag: 100,
            high_watermark: 1000,
            consumer_offset: 900,
            status: 0,
        };

        assert_eq!(lag.topic, "test-topic");
        assert_eq!(lag.lag, 100);
        assert_eq!(lag.high_watermark, 1000);
    }

    #[test]
    fn test_lag_status_structure() {
        let status = LagStatus {
            status: 0,
            message: "Lag exceeds threshold".to_string(),
            threshold: 1000,
            alert_enabled: true,
        };

        assert_eq!(status.status, 0);
        assert_eq!(status.threshold, 1000);
        assert!(status.alert_enabled);
    }

    #[test]
    fn test_partition_metrics_structure() {
        let metrics = PartitionMetrics {
            topic: "test-topic".to_string(),
            partition: 0,
            offset: 1000,
            high_watermark: 1000,
            low_watermark: 0,
            leader: "broker-1".to_string(),
            replicas: vec!["broker-1".to_string(), "broker-2".to_string()],
            in_sync_replicas: vec!["broker-1".to_string()],
            messages_per_second: 100,
            bytes_per_second: 1024,
            last_updated: None,
        };

        assert_eq!(metrics.topic, "test-topic");
        assert_eq!(metrics.partition, 0);
        assert_eq!(metrics.replicas.len(), 2);
        assert_eq!(metrics.in_sync_replicas.len(), 1);
    }

    #[test]
    fn test_get_metrics_request_structure() {
        let correlation_id = test_uuid_bytes("corr-123");
        let request = GetMetricsRequest {
            correlation_id: correlation_id.clone(),
            metric_type: 0,
            time_range: "1h".to_string(),
            include_details: true,
            broker_ids: vec!["1".to_string(), "2".to_string()],
        };

        assert_eq!(request.correlation_id, correlation_id);
        assert_eq!(request.metric_type, 0);
        assert_eq!(request.time_range, "1h");
        assert!(request.include_details);
        assert_eq!(request.broker_ids.len(), 2);
    }

    #[test]
    fn test_get_consumer_lag_request_structure() {
        let correlation_id = test_uuid_bytes("corr-123");
        let request = GetConsumerLagRequest {
            correlation_id: correlation_id.clone(),
            consumer_group: "test-group".to_string(),
            topic: "test-topic".to_string(),
            include_partitions: true,
            time_range: "1h".to_string(),
        };

        assert_eq!(request.consumer_group, "test-group");
        assert_eq!(request.topic, "test-topic");
        assert!(request.include_partitions);
        assert_eq!(request.time_range, "1h");
    }

    #[test]
    fn test_get_topic_metrics_request_structure() {
        let correlation_id = test_uuid_bytes("corr-123");
        let request = GetTopicMetricsRequest {
            correlation_id: correlation_id.clone(),
            topic: "test-topic".to_string(), // String, not Vec<u8>
            time_range: "24h".to_string(),
            include_partitions: true,
            include_consumers: true,
        };

        assert_eq!(request.topic, "test-topic");
        assert_eq!(request.time_range, "24h");
        assert!(request.include_partitions);
        assert!(request.include_consumers);
    }

    // ========================================
    // GetMetricsRequest Validation Tests
    // ========================================

    #[test]
    fn test_get_metrics_request_validation() {
        // Valid request
        let valid_request = GetMetricsRequest {
            correlation_id: test_uuid_bytes("metrics-corr-1"),
            metric_type: 0,
            time_range: "1h".to_string(),
            include_details: true,
            broker_ids: vec!["1".to_string(), "2".to_string()],
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty time_range
        let invalid_request = GetMetricsRequest {
            correlation_id: test_uuid_bytes("metrics-corr-2"),
            metric_type: 0,
            time_range: "".to_string(),
            include_details: true,
            broker_ids: vec![],
        };
        assert!(invalid_request.validate().is_err());
    }

    // ========================================
    // GetConsumerLagRequest Validation Tests
    // ========================================

    #[test]
    fn test_get_consumer_lag_request_validation() {
        // Valid request
        let valid_request = GetConsumerLagRequest {
            correlation_id: test_uuid_bytes("lag-corr-1"),
            consumer_group: "test-group".to_string(),
            topic: "test-topic".to_string(),
            include_partitions: true,
            time_range: "1h".to_string(),
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty consumer_group
        let invalid_request = GetConsumerLagRequest {
            correlation_id: test_uuid_bytes("lag-corr-2"),
            consumer_group: "".to_string(),
            topic: "test-topic".to_string(),
            include_partitions: true,
            time_range: "1h".to_string(),
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty topic
        let invalid_request2 = GetConsumerLagRequest {
            correlation_id: test_uuid_bytes("lag-corr-3"),
            consumer_group: "test-group".to_string(),
            topic: "".to_string(),
            include_partitions: true,
            time_range: "1h".to_string(),
        };
        assert!(invalid_request2.validate().is_err());
    }

    // ========================================
    // GetTopicMetricsRequest Validation Tests
    // ========================================

    #[test]
    fn test_get_topic_metrics_request_validation() {
        // Valid request
        let valid_request = GetTopicMetricsRequest {
            correlation_id: test_uuid_bytes("topic-metrics-corr-1"),
            topic: "test-topic".to_string(),
            time_range: "24h".to_string(),
            include_partitions: true,
            include_consumers: true,
        };
        assert!(valid_request.validate().is_ok());

        // Invalid: empty topic
        let invalid_request = GetTopicMetricsRequest {
            correlation_id: test_uuid_bytes("topic-metrics-corr-2"),
            topic: "".to_string(),
            time_range: "24h".to_string(),
            include_partitions: true,
            include_consumers: true,
        };
        assert!(invalid_request.validate().is_err());

        // Invalid: empty time_range
        let invalid_request2 = GetTopicMetricsRequest {
            correlation_id: test_uuid_bytes("topic-metrics-corr-3"),
            topic: "test-topic".to_string(),
            time_range: "".to_string(),
            include_partitions: true,
            include_consumers: true,
        };
        assert!(invalid_request2.validate().is_err());
    }
}
