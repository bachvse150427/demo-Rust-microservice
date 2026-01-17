//! Unit tests for MonitoringHandler
//!
//! Tests gRPC request/response conversions (Proto ↔ Domain)

use service_22_kafka_messaging::application::models::monitoring::models::{
    GetConsumerLagData, GetConsumerLagRequest, GetMetricsData, GetMetricsRequest,
    GetTopicMetricsData, GetTopicMetricsRequest, LagStatus, PartitionLag,
};
use service_22_kafka_messaging::usc::kafka::v1::{
    GetConsumerLagRequest as ProtoGetConsumerLagRequest,
    GetMetricsRequest as ProtoGetMetricsRequest,
    GetTopicMetricsRequest as ProtoGetTopicMetricsRequest,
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
fn test_proto_to_domain_get_metrics_request() {
    let correlation_id = test_uuid_bytes("metrics-corr");

    let proto_request = ProtoGetMetricsRequest {
        correlation_id: correlation_id.clone(),
        metric_type: 1, // ClusterMetrics
        time_range: "1h".to_string(),
        include_details: true,
        broker_ids: vec!["1".to_string(), "2".to_string()],
    };

    let domain_request: GetMetricsRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.metric_type, 1);
    assert_eq!(domain_request.time_range, "1h");
    assert!(domain_request.include_details);
    assert_eq!(domain_request.broker_ids.len(), 2);
}

#[test]
fn test_proto_to_domain_get_consumer_lag_request() {
    let correlation_id = test_uuid_bytes("lag-corr");

    let proto_request = ProtoGetConsumerLagRequest {
        correlation_id: correlation_id.clone(),
        consumer_group: "test-group".to_string(),
        topic: "test-topic".to_string(),
        include_partitions: true,
        time_range: "1h".to_string(),
    };

    let domain_request: GetConsumerLagRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.consumer_group, "test-group");
    assert_eq!(domain_request.topic, "test-topic");
    assert!(domain_request.include_partitions);
    assert_eq!(domain_request.time_range, "1h");
}

#[test]
fn test_proto_to_domain_get_topic_metrics_request() {
    let correlation_id = test_uuid_bytes("topic-metrics-corr");

    let proto_request = ProtoGetTopicMetricsRequest {
        correlation_id: correlation_id.clone(),
        topic: "test-topic".to_string(),
        time_range: "24h".to_string(),
        include_partitions: true,
        include_consumers: true,
    };

    let domain_request: GetTopicMetricsRequest = proto_request.into();

    assert_eq!(domain_request.correlation_id, correlation_id);
    assert_eq!(domain_request.topic, "test-topic");
    assert_eq!(domain_request.time_range, "24h");
    assert!(domain_request.include_partitions);
    assert!(domain_request.include_consumers);
}

#[test]
fn test_get_metrics_request_validation_success() {
    let request = GetMetricsRequest {
        correlation_id: test_uuid_bytes("test"),
        metric_type: 1,
        time_range: "1h".to_string(),
        include_details: true,
        broker_ids: vec![],
    };

    assert!(request.validate().is_ok());
}

#[test]
fn test_get_metrics_request_validation_empty_time_range() {
    let request = GetMetricsRequest {
        correlation_id: test_uuid_bytes("test"),
        metric_type: 1,
        time_range: String::new(),
        include_details: false,
        broker_ids: vec![],
    };

    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("time_range"));
}

#[test]
fn test_get_consumer_lag_request_validation_success() {
    let request = GetConsumerLagRequest {
        correlation_id: test_uuid_bytes("test"),
        consumer_group: "test-group".to_string(),
        topic: "test-topic".to_string(),
        include_partitions: true,
        time_range: "1h".to_string(),
    };

    assert!(request.validate().is_ok());
}

#[test]
fn test_get_consumer_lag_request_validation_empty_consumer_group() {
    let request = GetConsumerLagRequest {
        correlation_id: test_uuid_bytes("test"),
        consumer_group: String::new(),
        topic: "test-topic".to_string(),
        include_partitions: false,
        time_range: "1h".to_string(),
    };

    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("consumer_group"));
}

#[test]
fn test_get_topic_metrics_request_validation_success() {
    let request = GetTopicMetricsRequest {
        correlation_id: test_uuid_bytes("test"),
        topic: "test-topic".to_string(),
        time_range: "24h".to_string(),
        include_partitions: true,
        include_consumers: true,
    };

    assert!(request.validate().is_ok());
}

#[test]
fn test_get_topic_metrics_request_validation_empty_time_range() {
    let request = GetTopicMetricsRequest {
        correlation_id: test_uuid_bytes("test"),
        topic: "test-topic".to_string(),
        time_range: String::new(),
        include_partitions: false,
        include_consumers: false,
    };

    let result = request.validate();
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("time_range"));
}

#[test]
fn test_partition_lag_creation() {
    let partition_lag = PartitionLag {
        topic: "test-topic".to_string(),
        partition: 0,
        lag: 100,
        high_watermark: 1000,
        consumer_offset: 900,
        status: 1, // Warning
    };

    assert_eq!(partition_lag.topic, "test-topic");
    assert_eq!(partition_lag.partition, 0);
    assert_eq!(partition_lag.lag, 100);
    assert_eq!(partition_lag.high_watermark, 1000);
    assert_eq!(partition_lag.consumer_offset, 900);
    assert_eq!(partition_lag.status, 1);
}

#[test]
fn test_lag_status_creation() {
    let lag_status = LagStatus {
        status: 1, // Warning
        message: "Lag exceeds threshold".to_string(),
        threshold: 1000,
        alert_enabled: true,
    };

    assert_eq!(lag_status.status, 1);
    assert_eq!(lag_status.message, "Lag exceeds threshold");
    assert_eq!(lag_status.threshold, 1000);
    assert!(lag_status.alert_enabled);
}

#[test]
fn test_get_metrics_data_creation() {
    let data = GetMetricsData {
        cluster_metrics: None,
        broker_metrics: vec![],
        topic_metrics: vec![],
        consumer_group_metrics: vec![],
        collected_at: None,
    };

    assert!(data.cluster_metrics.is_none());
    assert_eq!(data.broker_metrics.len(), 0);
    assert_eq!(data.topic_metrics.len(), 0);
    assert_eq!(data.consumer_group_metrics.len(), 0);
    assert!(data.collected_at.is_none());
}

#[test]
fn test_get_consumer_lag_data_creation() {
    let data = GetConsumerLagData {
        consumer_group: "test-group".to_string(),
        total_lag: 100,
        partition_lags: vec![],
        measured_at: None,
        status: None,
    };

    assert_eq!(data.consumer_group, "test-group");
    assert_eq!(data.total_lag, 100);
    assert_eq!(data.partition_lags.len(), 0);
    assert!(data.measured_at.is_none());
    assert!(data.status.is_none());
}

#[test]
fn test_get_topic_metrics_data_creation() {
    let data = GetTopicMetricsData {
        topic: "test-topic".to_string(),
        topic_metrics: None,
        partition_metrics: vec![],
        consumer_group_metrics: vec![],
        measured_at: None,
    };

    assert_eq!(data.topic, "test-topic");
    assert!(data.topic_metrics.is_none());
    assert_eq!(data.partition_metrics.len(), 0);
    assert_eq!(data.consumer_group_metrics.len(), 0);
    assert!(data.measured_at.is_none());
}
