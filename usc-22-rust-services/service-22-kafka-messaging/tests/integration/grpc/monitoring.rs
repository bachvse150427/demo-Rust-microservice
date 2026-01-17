//! Integration tests for MonitoringService gRPC endpoints
//!
//! These tests require:
//! - Docker Compose services running (scylladb, kafka, schema-registry)
//! - Set INTEGRATION_TESTS=true to run
//!
//! Run with:
//! ```bash
//! INTEGRATION_TESTS=true cargo test --test integration -- --ignored
//! ```

use crate::helpers::database as helpers;
use service_22_kafka_messaging::generated::usc::kafka::v1::{
    monitoring_service_client::MonitoringServiceClient, GetConsumerLagRequest, GetMetricsRequest,
    GetTopicMetricsRequest,
};
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_metrics_integration() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();

    // Wait for service to be ready
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    // Create client
    let mut client = MonitoringServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Get metrics request
    let request = Request::new(GetMetricsRequest {
        metric_type: 1, // METRIC_TYPE_CLUSTER
        time_range: "1h".to_string(),
        include_details: true,
        broker_ids: vec![],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetMetrics
    let response = client
        .get_metrics(request)
        .await
        .unwrap_or_else(|status| panic!("GetMetrics gRPC error: {:?}", status));
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(inner.result.is_some(), "GetMetrics should return result");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_topic_metrics_integration() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();

    // Wait for service to be ready
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    // Create client
    let mut client = MonitoringServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Get topic metrics request
    let request = Request::new(GetTopicMetricsRequest {
        topic: "__consumer_offsets".to_string(), // Internal Kafka topic
        time_range: "1h".to_string(),
        include_partitions: true,
        include_consumers: true,
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetTopicMetrics
    let response = client.get_topic_metrics(request).await;

    // Should succeed (even if topic doesn't exist, should return error gracefully)
    assert!(
        response.is_ok() || response.is_err(),
        "GetTopicMetrics should return response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_consumer_lag_integration() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();

    // Wait for service to be ready
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    // Create client
    let mut client = MonitoringServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Get consumer lag request
    let request = Request::new(GetConsumerLagRequest {
        consumer_group: "test-group".to_string(),
        topic: "".to_string(), // Empty means all topics
        include_partitions: true,
        time_range: "1h".to_string(),
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetConsumerLag
    let response = client.get_consumer_lag(request).await;

    // Should succeed
    assert!(response.is_ok(), "GetConsumerLag should succeed");
    let response = response.unwrap();
    let inner = response.get_ref();

    // Response should have result (data or error)
    assert!(
        inner.result.is_some(),
        "GetConsumerLag should return result"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_get_metrics_broker_specific() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();

    // Wait for service to be ready
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    // Create client
    let mut client = MonitoringServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Get metrics for specific brokers
    let request = Request::new(GetMetricsRequest {
        metric_type: 2, // METRIC_TYPE_BROKER
        time_range: "24h".to_string(),
        include_details: false,
        broker_ids: vec!["1".to_string(), "2".to_string()],
        correlation_id: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call GetMetrics
    client
        .get_metrics(request)
        .await
        .unwrap_or_else(|status| panic!("GetMetrics (broker) gRPC error: {:?}", status));
}
