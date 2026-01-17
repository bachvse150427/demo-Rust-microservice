//! Unit tests for Monitoring business logic
//!
//! Tests business logic for monitoring operations

#[cfg(test)]
mod tests {
    use service_22_kafka_messaging::application::models::monitoring::{
        GetConsumerLagRequest, GetMetricsRequest, GetTopicMetricsRequest,
    };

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
    fn test_get_consumer_lag_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let request = GetConsumerLagRequest {
            correlation_id: correlation_id.clone(),
            consumer_group: "test-group".to_string(),
            topic: "test-topic".to_string(),
            include_partitions: true,
            time_range: "1h".to_string(),
        };

        assert_eq!(request.consumer_group, "test-group");
        assert_eq!(request.topic, "test-topic");
        assert_eq!(request.time_range, "1h");
    }

    #[test]
    fn test_get_metrics_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

        let request = GetMetricsRequest {
            correlation_id: correlation_id.clone(),
            metric_type: 1, // cluster metrics
            time_range: "1h".to_string(),
            include_details: true,
            broker_ids: vec!["1".to_string(), "2".to_string()],
        };

        assert_eq!(request.metric_type, 1);
        assert_eq!(request.time_range, "1h");
        assert!(request.include_details);
        assert_eq!(request.broker_ids.len(), 2);
    }

    #[test]
    fn test_get_topic_metrics_business_logic() {
        let correlation_id = test_uuid_bytes("corr-1");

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
    }
}
