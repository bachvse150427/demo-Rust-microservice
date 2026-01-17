//! Integration tests for MessageConsumptionService gRPC endpoints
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
    message_consumption_service_client::MessageConsumptionServiceClient, CommitOffsetRequest,
    SubscribeRequest, SubscribeWithOffsetRequest,
};
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_subscribe_integration() {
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
    let mut client = MessageConsumptionServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Subscribe request
    let topic_name = format!("test-topic-subscribe-{}", uuid::Uuid::now_v7());
    let consumer_group = format!("test-group-{}", uuid::Uuid::now_v7());

    let request = Request::new(SubscribeRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: topic_name.clone(),
        consumer_group: consumer_group.clone(),
        consumer_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        auto_commit: true,
        max_messages: 10,
        timeout_ms: 5000,
        source_service: Some("test-service".to_string()), // Option<String>
        event_types: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call Subscribe
    let response = client.subscribe(request).await;

    // Assert success (streaming response)
    assert!(
        response.is_ok(),
        "Subscribe should return streaming response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_subscribe_with_offset_integration() {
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
    let mut client = MessageConsumptionServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Subscribe with offset request
    let topic_name = format!("test-topic-offset-{}", uuid::Uuid::now_v7());
    let consumer_group = format!("test-group-offset-{}", uuid::Uuid::now_v7());

    let request = Request::new(SubscribeWithOffsetRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: topic_name.clone(),
        consumer_group: consumer_group.clone(),
        consumer_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        offset: 0,          // i64, start from beginning
        auto_commit: false, // Manual commit
        max_messages: 5,
        timeout_ms: 3000,
        source_service: None, // Option<String>
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call SubscribeWithOffset
    let response = client.subscribe_with_offset(request).await;

    // Assert success (streaming response)
    assert!(
        response.is_ok(),
        "SubscribeWithOffset should return streaming response"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_commit_offset_integration() {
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
    let mut client = MessageConsumptionServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Commit offset request
    let topic_name = format!("test-topic-commit-{}", uuid::Uuid::now_v7());
    let consumer_group = format!("test-group-commit-{}", uuid::Uuid::now_v7());

    let request = Request::new(CommitOffsetRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: topic_name.clone(),
        partition: 0,
        offset: 100,
        consumer_group: consumer_group.clone(),
        consumer_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        timestamp: Some(prost_types::Timestamp {
            seconds: chrono::Utc::now().timestamp(),
            nanos: 0,
        }),
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CommitOffset
    let response = client.commit_offset(request).await;

    // Assert success
    assert!(response.is_ok(), "CommitOffset should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_subscribe_validation_error() {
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
    let mut client = MessageConsumptionServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Subscribe request with invalid data (empty topic)
    let request = Request::new(SubscribeRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: String::new(), // Invalid: empty topic
        consumer_group: "test-group".to_string(),
        consumer_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        auto_commit: true,
        max_messages: 10,
        timeout_ms: 5000,
        source_service: None, // Option<String>
        event_types: vec![],
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call Subscribe - should fail validation
    let response = client.subscribe(request).await;

    // Should return error (validation failure)
    assert!(response.is_err(), "Subscribe with invalid data should fail");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_subscribe_with_offset_validation_error() {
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
    let mut client = MessageConsumptionServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Subscribe with offset request with invalid data (negative offset)
    let request = Request::new(SubscribeWithOffsetRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: "test-topic".to_string(),
        consumer_group: "test-group".to_string(),
        consumer_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        offset: -1, // Invalid: negative offset
        auto_commit: false,
        max_messages: 10,
        timeout_ms: 5000,
        source_service: None, // Option<String>
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call SubscribeWithOffset - should fail validation
    let response = client.subscribe_with_offset(request).await;

    // Should return error (validation failure)
    assert!(
        response.is_err(),
        "SubscribeWithOffset with negative offset should fail"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_commit_offset_validation_error() {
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
    let mut client = MessageConsumptionServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to gRPC server");

    // Commit offset request with invalid data (empty consumer_group)
    let request = Request::new(CommitOffsetRequest {
        correlation_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        topic: "test-topic".to_string(),
        partition: 0,
        offset: 100,
        consumer_group: String::new(), // Invalid: empty consumer_group
        consumer_id: uuid::Uuid::now_v7().into_bytes().to_vec(),
        timestamp: None,
    });

    // Add opaque token for authentication
    let request = helpers::add_opaque_token_to_request(request).await;

    // Call CommitOffset - should fail validation
    let response = client.commit_offset(request).await;

    // Should return error (validation failure)
    assert!(
        response.is_err(),
        "CommitOffset with empty consumer_group should fail"
    );
}
